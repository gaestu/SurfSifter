-- Folder evidence: how the folder was added (issue #146).
--
-- A folder (a mounted image, a logical copy) is added through a form of its
-- own. One row per evidence keeps what was chosen there, so that every later
-- File List run lists the folder the same way:
--
--   store_file_times     1: the file times of the folder are the original
--                        times and are written to the file list; 0: the
--                        times are left empty
--   writable_when_added  1: the folder could be written to when it was
--                        added; 0: it is on a read-only file system;
--                        NULL: not known
--   resolved_folder      the folder with every link in its path resolved,
--                        when it was added. A later run names the folder it
--                        reads when that differs.
--   recorded_at_utc      when the row was written
--
-- An evidence without a row was not added through the form (or is an image);
-- a folder without a row is listed without times.
--
-- Migration 0015: folder_evidence_options

CREATE TABLE IF NOT EXISTS folder_evidence_options (
    evidence_id INTEGER PRIMARY KEY,
    store_file_times INTEGER NOT NULL DEFAULT 0,
    writable_when_added INTEGER DEFAULT NULL,
    resolved_folder TEXT DEFAULT NULL,
    recorded_at_utc TEXT NOT NULL
);
