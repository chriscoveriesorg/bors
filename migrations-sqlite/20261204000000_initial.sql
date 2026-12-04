-- Fresh-database SQLite schema for Bors.
--
-- This is a translation of the final PostgreSQL schema produced by the
-- migrations in ../migrations at 9169e5d2. The PostgreSQL migration history
-- remains authoritative for PostgreSQL deployments; SQLite starts from this
-- consolidated schema instead of replaying PostgreSQL DDL.
--
-- Conventions:
-- * Timestamps are UTC text produced by strftime('%Y-%m-%dT%H:%M:%fZ', 'now').
-- * build.duration is a non-negative integer count of microseconds. The
--   column keeps the PostgreSQL name so shared SQL can address it uniformly;
--   the Rust duration type performs the checked conversion at the boundary.
-- * Booleans are integers constrained to 0 or 1.
-- * Enum-like text columns carry the same spellings as the Rust domain types.

CREATE TABLE build (
    id INTEGER PRIMARY KEY,
    repository TEXT NOT NULL,
    branch TEXT NOT NULL,
    commit_sha TEXT NOT NULL,
    status TEXT NOT NULL CHECK (
        status IN ('pending', 'success', 'failure', 'cancelled', 'timeouted')
    ),
    parent TEXT NOT NULL,
    created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
    check_run_id INTEGER CHECK (check_run_id IS NULL OR check_run_id >= 0),
    kind TEXT NOT NULL DEFAULT 'try' CHECK (
        kind IN ('try', 'auto', 'unrolled-member')
    ),
    duration INTEGER CHECK (duration IS NULL OR duration >= 0),
    pr_number INTEGER CHECK (pr_number IS NULL OR pr_number > 0)
);

CREATE UNIQUE INDEX build_repository_branch_commit_sha_idx
    ON build (repository, branch, commit_sha);

CREATE TABLE pull_request (
    id INTEGER PRIMARY KEY,
    repository TEXT NOT NULL,
    number INTEGER NOT NULL CHECK (number > 0),
    try_build_id INTEGER REFERENCES build (id),
    created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
    approved_by TEXT,
    priority INTEGER,
    rollup TEXT CHECK (
        rollup IS NULL OR rollup IN ('always', 'iffy', 'never', 'maybe')
    ),
    approved_sha TEXT,
    base_branch TEXT NOT NULL DEFAULT 'master',
    mergeable_state TEXT NOT NULL DEFAULT 'unknown' CHECK (
        mergeable_state IN ('mergeable', 'has_conflicts', 'unknown')
    ),
    status TEXT NOT NULL DEFAULT 'open' CHECK (
        status IN ('closed', 'draft', 'merged', 'open')
    ),
    delegated_permission TEXT CHECK (
        delegated_permission IS NULL OR delegated_permission IN ('try', 'review')
    ),
    title TEXT NOT NULL DEFAULT '',
    author TEXT NOT NULL DEFAULT '',
    assignees TEXT NOT NULL DEFAULT '',
    auto_build_id INTEGER REFERENCES build (id),
    head_branch TEXT NOT NULL DEFAULT 'unknown',
    mergeable_state_is_stale INTEGER NOT NULL DEFAULT 1 CHECK (
        mergeable_state_is_stale IN (0, 1)
    ),
    delegatee_id INTEGER CHECK (delegatee_id IS NULL OR delegatee_id >= 0),
    note TEXT,
    unrolled_build_id INTEGER REFERENCES build (id),
    approval_tentative INTEGER NOT NULL DEFAULT 0 CHECK (
        approval_tentative IN (0, 1)
    ),
    CHECK (
        (approved_by IS NULL AND approved_sha IS NULL AND approval_tentative = 0)
        OR (approved_by IS NOT NULL AND approved_sha IS NOT NULL)
    ),
    CHECK ((delegatee_id IS NULL) = (delegated_permission IS NULL))
);

CREATE UNIQUE INDEX pull_request_repository_number_idx
    ON pull_request (repository, number);
CREATE INDEX pull_request_status_idx ON pull_request (status);

CREATE TABLE workflow (
    id INTEGER PRIMARY KEY,
    build_id INTEGER NOT NULL REFERENCES build (id) ON DELETE CASCADE,
    name TEXT NOT NULL,
    run_id INTEGER NOT NULL CHECK (run_id >= 0),
    url TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('pending', 'success', 'failure')),
    type TEXT NOT NULL CHECK (type IN ('github', 'external')),
    created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
);

CREATE UNIQUE INDEX workflow_build_id_url_idx ON workflow (build_id, url);

CREATE TABLE repository (
    id INTEGER PRIMARY KEY,
    name TEXT NOT NULL UNIQUE,
    tree_state INTEGER CHECK (tree_state IS NULL OR tree_state >= 0),
    treeclosed_src TEXT,
    created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
    treeclosed_reason TEXT,
    CHECK (
        (tree_state IS NULL AND treeclosed_src IS NULL)
        OR (tree_state IS NOT NULL AND treeclosed_src IS NOT NULL)
    )
);

CREATE TABLE comment (
    id INTEGER PRIMARY KEY,
    repository TEXT NOT NULL,
    pr_number INTEGER NOT NULL CHECK (pr_number > 0),
    tag TEXT NOT NULL CHECK (
        tag IN ('TryBuildStarted', 'AutoBuildStarted', 'MergeConflict', 'SquashStarted')
    ),
    node_id TEXT NOT NULL,
    created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
);

CREATE INDEX comment_repo_pr_tag_idx ON comment (repository, pr_number, tag);

CREATE TABLE rollup_member (
    rollup INTEGER NOT NULL REFERENCES pull_request (id),
    member INTEGER NOT NULL REFERENCES pull_request (id),
    rolled_up_sha TEXT NOT NULL DEFAULT '',
    rolled_up_merge_sha TEXT NOT NULL DEFAULT '',
    unroll_state TEXT CHECK (
        unroll_state IS NULL
        OR unroll_state IN ('Waiting', 'Pending', 'Finished', 'Reported')
    ),
    position INTEGER NOT NULL DEFAULT 0 CHECK (position >= 0),
    PRIMARY KEY (rollup, member)
);

CREATE INDEX rollup_member_member ON rollup_member (member);
CREATE INDEX rollup_member_unroll_state_idx ON rollup_member (unroll_state);
