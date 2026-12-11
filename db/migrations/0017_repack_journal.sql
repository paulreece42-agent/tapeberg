-- 0017_repack_journal.sql
--
-- Repack 2.0 (issue #134):
--   * tapes.reprieved excludes a tape from PickTape / PickShardTarget
--     during an in-flight repack (or manual reprieve) without altering
--     its active/full state semantics.
--   * repack_files persists per-live-file repack progress across crashes
--     (pending -> spilled -> moved -> verified).

ALTER TABLE tapes ADD COLUMN reprieved boolean DEFAULT false NOT NULL;

CREATE TABLE repack_files (
    id                 bigserial PRIMARY KEY,
    source_tape_id     bigint NOT NULL REFERENCES tapes(id),
    tape_file_id       bigint NOT NULL,
    object_id          bigint NOT NULL REFERENCES objects(id),
    part_number        integer DEFAULT 1 NOT NULL,
    shard_number       integer,
    physical_file      bigint NOT NULL,
    size_bytes         bigint NOT NULL,
    sha256             text NOT NULL,
    state              text DEFAULT 'pending'::text NOT NULL
                       CHECK (state IN ('pending','spilled','moved','verified')),
    spill_locator      text,
    dest_tape_id       bigint REFERENCES tapes(id),
    dest_archive_id    bigint,
    dest_physical_file bigint,
    error              text,
    created_at         timestamptz DEFAULT now() NOT NULL,
    updated_at         timestamptz DEFAULT now() NOT NULL,
    UNIQUE (source_tape_id, tape_file_id)
);

CREATE INDEX repack_files_source_state_idx ON repack_files(source_tape_id, state);
