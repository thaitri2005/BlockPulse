"""Postgres connection and forward-only SQL migrations."""

import hashlib
import os
import queue
import threading
from contextlib import contextmanager
from pathlib import Path

DEFAULT_DSN = "postgresql://blockpulse:blockpulse_dev@127.0.0.1:5432/blockpulse"
MIGRATIONS_DIR = Path(__file__).parent / "migrations"
MIGRATION_LOCK_ID = 7_302_001  # arbitrary constant: stops two db-init runs from racing


def get_dsn() -> str:
    return os.environ.get("BLOCKPULSE_DSN", DEFAULT_DSN)


def connect(dsn: str | None = None):
    try:
        import psycopg
    except ImportError as error:
        raise RuntimeError('psycopg is not installed; run: pip install -e ".[m2]"') from error
    return psycopg.connect(dsn or get_dsn(), connect_timeout=5)


class ConnectionPool:
    """Small thread-safe pool of psycopg connections with health checks on reuse."""

    def __init__(self, dsn: str | None = None, *, max_size: int = 8, read_only: bool = False,
                 statement_timeout_ms: int | None = None):
        if type(max_size) is not int or max_size < 1:
            raise ValueError("max_size must be a positive integer")
        if statement_timeout_ms is not None and (type(statement_timeout_ms) is not int or statement_timeout_ms <= 0):
            raise ValueError("statement_timeout_ms must be a positive integer")
        self.dsn = dsn
        self.max_size = max_size
        self.read_only = read_only
        self.statement_timeout_ms = statement_timeout_ms
        self._idle: queue.LifoQueue = queue.LifoQueue(maxsize=max_size)
        self._lock = threading.Lock()
        self._closed = False

    def _open(self):
        connection = connect(self.dsn)
        try:
            if self.statement_timeout_ms is not None:
                connection.execute(f"SET statement_timeout = {int(self.statement_timeout_ms)}")
                connection.commit()
            if self.read_only:
                connection.read_only = True
        except Exception:
            connection.close()
            raise
        return connection

    def acquire(self):
        import psycopg
        with self._lock:
            if self._closed:
                raise RuntimeError("ConnectionPool is closed")
        while True:
            try:
                connection = self._idle.get_nowait()
            except queue.Empty:
                return self._open()
            try:
                if connection.closed or connection.broken:
                    connection.close()
                    continue
                if connection.info.transaction_status != psycopg.pq.TransactionStatus.IDLE:
                    connection.rollback()
                connection.execute("SELECT 1").fetchone()
                if connection.info.transaction_status != psycopg.pq.TransactionStatus.IDLE:
                    connection.rollback()
                return connection
            except Exception:
                try:
                    connection.close()
                except Exception:
                    pass

    def release(self, connection) -> None:
        if connection is None:
            return
        import psycopg
        try:
            if connection.closed or connection.broken:
                connection.close()
                return
            if connection.info.transaction_status != psycopg.pq.TransactionStatus.IDLE:
                connection.rollback()
        except Exception:
            try:
                connection.close()
            except Exception:
                pass
            return
        with self._lock:
            if self._closed:
                connection.close()
                return
            try:
                self._idle.put_nowait(connection)
                return
            except queue.Full:
                pass
        connection.close()

    @contextmanager
    def connection(self):
        conn = self.acquire()
        try:
            yield conn
        finally:
            self.release(conn)

    def close(self) -> None:
        with self._lock:
            self._closed = True
            while True:
                try:
                    conn = self._idle.get_nowait()
                except queue.Empty:
                    break
                try:
                    conn.close()
                except Exception:
                    pass


def create_database(dsn: str | None = None) -> bool:
    """Create the DSN's database if it is missing, by connecting to the server's `postgres` database.

    Returns True if it was created. Lets a fresh environment (an orchestrated run, CI) start from an empty server.
    """
    import psycopg
    from psycopg import sql
    info = psycopg.conninfo.conninfo_to_dict(dsn or get_dsn())
    name = info.get("dbname")
    if not name or name == "postgres":
        raise ValueError("the DSN must name an application database, not the server's postgres database")
    with psycopg.connect(psycopg.conninfo.make_conninfo(**{**info, "dbname": "postgres"}), connect_timeout=5,
                         autocommit=True) as connection:  # CREATE DATABASE can't run inside a transaction
        if connection.execute("SELECT 1 FROM pg_database WHERE datname = %s", (name,)).fetchone():
            return False
        try:
            connection.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
        except (psycopg.errors.DuplicateDatabase, psycopg.errors.UniqueViolation):
            return False  # another process created it between the check and the CREATE (found by two DAG runs)
        return True


def list_migrations(directory: Path = MIGRATIONS_DIR) -> list[tuple[str, str, str]]:
    """Return (version, sql, sha256) in filename order, e.g. ('001_initial', ...)."""
    found = []
    for path in sorted(directory.glob("*.sql")):
        sql = path.read_text(encoding="utf-8")
        found.append((path.stem, sql, hashlib.sha256(sql.encode("utf-8")).hexdigest()))
    return found


def apply_migrations(connection, directory: Path = MIGRATIONS_DIR) -> dict:
    """Apply any migration not yet recorded. Each runs in its own transaction.

    A recorded migration whose file has since changed is an error: edit history, and
    databases that already ran it silently disagree with new ones. Add a new file instead.
    """
    applied_now, already = [], []
    with connection.transaction():
        connection.execute("SELECT pg_advisory_xact_lock(%s)", (MIGRATION_LOCK_ID,))
        connection.execute(
            "CREATE TABLE IF NOT EXISTS schema_migrations ("
            "version text PRIMARY KEY, sha256 text NOT NULL, applied_at timestamptz NOT NULL DEFAULT now())"
        )
        recorded = dict(connection.execute("SELECT version, sha256 FROM schema_migrations").fetchall())
        for version, sql, digest in list_migrations(directory):
            if version in recorded:
                if recorded[version] != digest:
                    raise RuntimeError(f"Migration {version} was already applied but its file has changed")
                already.append(version)
                continue
            connection.execute(sql)
            connection.execute("INSERT INTO schema_migrations (version, sha256) VALUES (%s, %s)", (version, digest))
            applied_now.append(version)
    return {"applied": applied_now, "already_applied": already}
