-- Profiles, installations and containers of Firefox (issues #6 and #4).
--
-- Written by the extractor firefox_profiles from four small files:
--
--   profiles.ini       the profiles and where they are
--   installs.ini       the installations and their default profile
--   compatibility.ini  the version of Firefox that used a profile last
--   containers.json    the containers (Personal, Work, ...) of a profile
--
-- firefox_profiles: one row per profile a profiles.ini names, and one per
-- profile folder with a compatibility.ini that no profiles.ini names
-- (in_profiles_ini = 0; NULL when a profiles.ini could not be read, so that it
-- is not known). folder_state tells where the folder of the profile
-- is: default (in the folders of the browser), custom (in another folder),
-- deleted (only deleted files of it are in the file list), not_found,
-- unresolved (the path names no folder of the evidence). folder_path is the
-- folder as the file list has it, without a "/" in front.
--
-- firefox_installs: one row per installation and file. The files hold a hash
-- of the installation folder, not the folder.
--
-- firefox_containers: one row per container. user_context_id is unique within
-- one profile only. name is NULL for the containers Firefox makes itself: the
-- file has l10n_id for them, or nothing from version 8 of the file on.

CREATE TABLE IF NOT EXISTS firefox_profiles (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    evidence_id INTEGER NOT NULL,
    run_id TEXT NOT NULL,
    browser TEXT NOT NULL,
    profile TEXT,
    profile_name TEXT,
    section TEXT,
    path_written TEXT,
    is_relative INTEGER,
    is_default INTEGER,
    default_of_installs TEXT,
    start_with_last INTEGER,
    store_id TEXT,
    show_selector INTEGER,
    in_profiles_ini INTEGER,
    folder_state TEXT NOT NULL,
    folder_path TEXT,
    folder_partition INTEGER,
    last_version TEXT,
    app_build_id TEXT,
    platform_build_id TEXT,
    os_abi TEXT,
    platform_dir TEXT,
    app_dir TEXT,
    encrypted_databases INTEGER,
    compatibility_path TEXT,
    source_path TEXT NOT NULL,
    partition_index INTEGER,
    fs_type TEXT,
    logical_path TEXT,
    forensic_path TEXT,
    notes TEXT,
    created_at_utc TEXT DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ', 'now'))
);

CREATE INDEX IF NOT EXISTS idx_firefox_profiles_evidence ON firefox_profiles(evidence_id);

CREATE TABLE IF NOT EXISTS firefox_installs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    evidence_id INTEGER NOT NULL,
    run_id TEXT NOT NULL,
    browser TEXT NOT NULL,
    install_hash TEXT NOT NULL,
    default_path TEXT,
    default_profile TEXT,
    is_locked INTEGER,
    file_name TEXT NOT NULL,
    source_path TEXT NOT NULL,
    partition_index INTEGER,
    fs_type TEXT,
    logical_path TEXT,
    forensic_path TEXT,
    notes TEXT,
    created_at_utc TEXT DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ', 'now'))
);

CREATE INDEX IF NOT EXISTS idx_firefox_installs_evidence ON firefox_installs(evidence_id);

CREATE TABLE IF NOT EXISTS firefox_containers (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    evidence_id INTEGER NOT NULL,
    run_id TEXT NOT NULL,
    browser TEXT NOT NULL,
    profile TEXT,
    user_context_id INTEGER NOT NULL,
    name TEXT,
    l10n_id TEXT,
    icon TEXT,
    color TEXT,
    is_public INTEGER,
    is_policy INTEGER,
    policy_id TEXT,
    access_key TEXT,
    telemetry_id INTEGER,
    site_associations TEXT,
    file_version INTEGER,
    last_user_context_id INTEGER,
    source_path TEXT NOT NULL,
    partition_index INTEGER,
    fs_type TEXT,
    logical_path TEXT,
    forensic_path TEXT,
    notes TEXT,
    created_at_utc TEXT DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ', 'now'))
);

CREATE INDEX IF NOT EXISTS idx_firefox_containers_evidence ON firefox_containers(evidence_id);
