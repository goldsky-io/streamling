CREATE TABLE IF NOT EXISTS aggregate_checkpoint_head (
  app text PRIMARY KEY, epoch bigint NOT NULL, topology text NOT NULL
);
CREATE TABLE IF NOT EXISTS aggregate_checkpoint_files (
  app text NOT NULL, path text NOT NULL, fingerprint text NOT NULL, PRIMARY KEY(app,path)
);
CREATE TABLE IF NOT EXISTS aggregate_checkpoint_offsets (
  app text NOT NULL, path text NOT NULL, fingerprint text NOT NULL,
  consumed bigint NOT NULL CHECK (consumed > 0), PRIMARY KEY(app,path)
);
CREATE TABLE IF NOT EXISTS aggregate_checkpoint_catalog (
  app text NOT NULL, tbl text NOT NULL, catalog jsonb NOT NULL, PRIMARY KEY(app,tbl)
);
CREATE TABLE IF NOT EXISTS aggregate_checkpoint_rows (
  app text NOT NULL, tbl text NOT NULL, ns text NOT NULL, key_hash bytea NOT NULL,
  part integer NOT NULL, payload bytea NOT NULL,
  digest bytea GENERATED ALWAYS AS (
    CASE WHEN part > 0 OR octet_length(payload) >= 65536 THEN sha256(payload) END
  ) STORED,
  PRIMARY KEY(app,tbl,ns,key_hash,part)
);
