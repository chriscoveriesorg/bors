//! Foundation checks for the fresh-database SQLite schema.
//!
//! These tests do not exercise the Bors database client yet. They prove that
//! the translated schema applies under SQLite's runtime configuration and
//! preserves the constraint/cascade semantics the backend port relies on.
#![cfg(feature = "sqlite")]

use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions};
use std::time::Duration;

async fn migrated_pool() -> (tempfile::TempDir, sqlx::SqlitePool) {
    let dir = tempfile::tempdir().expect("create temp dir");
    let filename = dir.path().join("bors.sqlite3");
    let options = SqliteConnectOptions::new()
        .filename(filename)
        .create_if_missing(true)
        .foreign_keys(true)
        .journal_mode(SqliteJournalMode::Wal)
        .busy_timeout(Duration::from_secs(5));
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect_with(options)
        .await
        .expect("connect SQLite");
    sqlx::migrate!("./migrations-sqlite")
        .run(&pool)
        .await
        .expect("run SQLite migrations");
    (dir, pool)
}

#[tokio::test]
async fn sqlite_schema_enables_wal_foreign_keys_and_expected_tables() {
    let (_dir, pool) = migrated_pool().await;

    let journal_mode: String = sqlx::query_scalar("PRAGMA journal_mode")
        .fetch_one(&pool)
        .await
        .expect("read journal mode");
    assert_eq!(journal_mode, "wal");

    let foreign_keys: i64 = sqlx::query_scalar("PRAGMA foreign_keys")
        .fetch_one(&pool)
        .await
        .expect("read foreign_keys");
    assert_eq!(foreign_keys, 1);

    let tables: Vec<String> = sqlx::query_scalar(
        "SELECT name FROM sqlite_master \
         WHERE type = 'table' AND name NOT LIKE 'sqlite_%' AND name <> '_sqlx_migrations' \
         ORDER BY name",
    )
    .fetch_all(&pool)
    .await
    .expect("list tables");
    assert_eq!(
        tables,
        [
            "build",
            "comment",
            "pull_request",
            "repository",
            "rollup_member",
            "workflow"
        ]
    );

    pool.close().await;
}

#[tokio::test]
async fn sqlite_schema_preserves_workflow_cascade_and_constraints() {
    let (_dir, pool) = migrated_pool().await;

    let build_id: i64 = sqlx::query_scalar(
        "INSERT INTO build (repository, branch, commit_sha, status, parent) \
         VALUES ('owner/repo', 'automation/bors/auto', 'candidate', 'pending', 'base') \
         RETURNING id",
    )
    .fetch_one(&pool)
    .await
    .expect("insert build");
    sqlx::query(
        "INSERT INTO workflow (build_id, name, run_id, url, status, type) \
         VALUES (?, 'CI', 1, 'https://example.invalid/run/1', 'pending', 'github')",
    )
    .bind(build_id)
    .execute(&pool)
    .await
    .expect("insert workflow");

    sqlx::query("DELETE FROM build WHERE id = ?")
        .bind(build_id)
        .execute(&pool)
        .await
        .expect("delete build");
    let workflows: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM workflow")
        .fetch_one(&pool)
        .await
        .expect("count workflows");
    assert_eq!(workflows, 0, "workflow rows must cascade with their build");

    let inconsistent_approval = sqlx::query(
        "INSERT INTO pull_request (repository, number, approved_by) \
         VALUES ('owner/repo', 1, 'reviewer')",
    )
    .execute(&pool)
    .await;
    assert!(inconsistent_approval.is_err());

    let invalid_status = sqlx::query(
        "INSERT INTO build (repository, branch, commit_sha, status, parent) \
         VALUES ('owner/repo', 'b', 'sha', 'unknown', 'base')",
    )
    .execute(&pool)
    .await;
    assert!(invalid_status.is_err());

    pool.close().await;
}
