-- Watermarks for incremental lake-to-Postgres synchronization (`blockpulse serving-sync`).
CREATE TABLE serving_synced_files (
    lake_source  text NOT NULL,
    table_name   text NOT NULL,
    file_path    text NOT NULL,
    file_sha256  text NOT NULL,
    rows_loaded  integer NOT NULL CHECK (rows_loaded >= 0),
    synced_at    timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (lake_source, table_name, file_path)
);
