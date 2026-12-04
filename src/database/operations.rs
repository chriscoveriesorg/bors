use chrono::DateTime;
use chrono::Utc;
use sqlx::Executor;
use std::collections::{HashMap, HashSet};

use super::DelegatedPermission;
use super::MergeableState;
use super::PullRequestModel;
use super::RunId;
use super::TreeState;
use super::UpsertPullRequestParams;
use super::WorkflowStatus;
use super::WorkflowType;
use super::{ApprovalInfo, ApprovalMode, Db, DbPool, PrimaryKey, UpdateBuildParams};
use super::{ApprovalStatus, RollupMember};
use super::{Assignees, RegisterRollupMemberParams};
use super::{BuildModel, UnrollState};
use super::{CommentModel, RollupMemberForUnrolling};
use crate::bors::PullRequestStatus;
use crate::bors::RollupMode;
use crate::bors::comment::CommentTag;
use crate::database::BuildKind;
use crate::database::BuildStatus;
use crate::database::DelegationStatus;
use crate::database::DbDuration;
use crate::database::RepoModel;
use crate::database::WorkflowModel;
use crate::github::CommitSha;
use crate::github::GithubRepoName;
use crate::github::PullRequestNumber;
use crate::utils::timing::measure_db_query;
use futures::TryStreamExt;

struct PullRequestRow {
    id: PrimaryKey,
    repository: GithubRepoName,
    number: PullRequestNumber,
    title: String,
    author: String,
    assignees: Assignees,
    approved_by: Option<String>,
    approved_sha: Option<String>,
    approval_tentative: bool,
    status: PullRequestStatus,
    priority: Option<i32>,
    rollup: Option<RollupMode>,
    note: Option<String>,
    delegatee_id: Option<i64>,
    delegated_permission: Option<DelegatedPermission>,
    head_branch: String,
    base_branch: String,
    mergeable_state: MergeableState,
    mergeable_state_is_stale: bool,
    created_at: DateTime<Utc>,
    try_build_id: Option<PrimaryKey>,
    try_build_repository: Option<GithubRepoName>,
    try_build_branch: Option<String>,
    try_build_commit_sha: Option<String>,
    try_build_status: Option<BuildStatus>,
    try_build_parent: Option<String>,
    try_build_created_at: Option<DateTime<Utc>>,
    try_build_check_run_id: Option<i64>,
    try_build_kind: Option<BuildKind>,
    try_build_duration: Option<DbDuration>,
    try_build_pr_number: Option<PullRequestNumber>,
    auto_build_id: Option<PrimaryKey>,
    auto_build_repository: Option<GithubRepoName>,
    auto_build_branch: Option<String>,
    auto_build_commit_sha: Option<String>,
    auto_build_status: Option<BuildStatus>,
    auto_build_parent: Option<String>,
    auto_build_created_at: Option<DateTime<Utc>>,
    auto_build_check_run_id: Option<i64>,
    auto_build_kind: Option<BuildKind>,
    auto_build_duration: Option<DbDuration>,
    auto_build_pr_number: Option<PullRequestNumber>,
    unrolled_build_id: Option<PrimaryKey>,
    unrolled_build_repository: Option<GithubRepoName>,
    unrolled_build_branch: Option<String>,
    unrolled_build_commit_sha: Option<String>,
    unrolled_build_status: Option<BuildStatus>,
    unrolled_build_parent: Option<String>,
    unrolled_build_created_at: Option<DateTime<Utc>>,
    unrolled_build_check_run_id: Option<i64>,
    unrolled_build_kind: Option<BuildKind>,
    unrolled_build_duration: Option<DbDuration>,
    unrolled_build_pr_number: Option<PullRequestNumber>,
}

#[allow(clippy::too_many_arguments)]
fn build_model_from_parts(
    id: Option<PrimaryKey>,
    repository: Option<GithubRepoName>,
    branch: Option<String>,
    commit_sha: Option<String>,
    status: Option<BuildStatus>,
    parent: Option<String>,
    created_at: Option<DateTime<Utc>>,
    check_run_id: Option<i64>,
    kind: Option<BuildKind>,
    duration: Option<DbDuration>,
    pr_number: Option<PullRequestNumber>,
) -> anyhow::Result<Option<BuildModel>> {
    let Some(id) = id else {
        return Ok(None);
    };
    let inconsistent = || anyhow::anyhow!("Inconsistent joined build row for build {id}");
    Ok(Some(BuildModel {
        id,
        repository: repository.ok_or_else(inconsistent)?,
        branch: branch.ok_or_else(inconsistent)?,
        commit_sha: commit_sha.ok_or_else(inconsistent)?,
        status: status.ok_or_else(inconsistent)?,
        parent: parent.ok_or_else(inconsistent)?,
        created_at: created_at.ok_or_else(inconsistent)?,
        check_run_id,
        kind: kind.ok_or_else(inconsistent)?,
        duration,
        pr_number,
    }))
}

impl PullRequestRow {
    fn into_model(self) -> anyhow::Result<PullRequestModel> {
        Ok(PullRequestModel {
            id: self.id,
            repository: self.repository,
            number: self.number,
            title: self.title,
            author: self.author,
            assignees: self.assignees.into(),
            status: self.status,
            head_branch: self.head_branch,
            base_branch: self.base_branch,
            mergeable_state: self.mergeable_state,
            mergeable_state_is_stale: self.mergeable_state_is_stale,
            approval_status: ApprovalStatus::from_parts(
                self.approved_by,
                self.approved_sha,
                self.approval_tentative,
            )
            .map_err(anyhow::Error::msg)?,
            delegation: DelegationStatus::from_parts(self.delegatee_id, self.delegated_permission)
                .map_err(anyhow::Error::msg)?,
            priority: self.priority,
            rollup: self.rollup,
            note: self.note,
            try_build: build_model_from_parts(
                self.try_build_id,
                self.try_build_repository,
                self.try_build_branch,
                self.try_build_commit_sha,
                self.try_build_status,
                self.try_build_parent,
                self.try_build_created_at,
                self.try_build_check_run_id,
                self.try_build_kind,
                self.try_build_duration,
                self.try_build_pr_number,
            )?,
            auto_build: build_model_from_parts(
                self.auto_build_id,
                self.auto_build_repository,
                self.auto_build_branch,
                self.auto_build_commit_sha,
                self.auto_build_status,
                self.auto_build_parent,
                self.auto_build_created_at,
                self.auto_build_check_run_id,
                self.auto_build_kind,
                self.auto_build_duration,
                self.auto_build_pr_number,
            )?,
            unrolled_build: build_model_from_parts(
                self.unrolled_build_id,
                self.unrolled_build_repository,
                self.unrolled_build_branch,
                self.unrolled_build_commit_sha,
                self.unrolled_build_status,
                self.unrolled_build_parent,
                self.unrolled_build_created_at,
                self.unrolled_build_check_run_id,
                self.unrolled_build_kind,
                self.unrolled_build_duration,
                self.unrolled_build_pr_number,
            )?,
            created_at: self.created_at,
        })
    }
}

struct WorkflowRow {
    id: PrimaryKey,
    name: String,
    url: String,
    run_id: RunId,
    workflow_type: WorkflowType,
    status: WorkflowStatus,
    created_at: DateTime<Utc>,
    build_id: Option<PrimaryKey>,
    build_repository: Option<GithubRepoName>,
    build_branch: Option<String>,
    build_commit_sha: Option<String>,
    build_status: Option<BuildStatus>,
    build_parent: Option<String>,
    build_created_at: Option<DateTime<Utc>>,
    build_check_run_id: Option<i64>,
    build_kind: Option<BuildKind>,
    build_duration: Option<DbDuration>,
    build_pr_number: Option<PullRequestNumber>,
}

impl WorkflowRow {
    fn into_model(self) -> anyhow::Result<WorkflowModel> {
        let build = build_model_from_parts(
            self.build_id,
            self.build_repository,
            self.build_branch,
            self.build_commit_sha,
            self.build_status,
            self.build_parent,
            self.build_created_at,
            self.build_check_run_id,
            self.build_kind,
            self.build_duration,
            self.build_pr_number,
        )?
        .ok_or_else(|| anyhow::anyhow!("Workflow {} has no joined build", self.id))?;
        Ok(WorkflowModel {
            id: self.id,
            build,
            name: self.name,
            url: self.url,
            run_id: self.run_id,
            workflow_type: self.workflow_type,
            status: self.status,
            created_at: self.created_at,
        })
    }
}

struct RepositoryRow {
    id: PrimaryKey,
    name: GithubRepoName,
    tree_state: Option<i32>,
    treeclosed_src: Option<String>,
    treeclosed_reason: Option<String>,
    created_at: DateTime<Utc>,
}

impl RepositoryRow {
    fn into_model(self) -> anyhow::Result<RepoModel> {
        Ok(RepoModel {
            id: self.id,
            name: self.name,
            tree_state: TreeState::from_parts(
                self.tree_state,
                self.treeclosed_src,
                self.treeclosed_reason,
            )
            .map_err(anyhow::Error::msg)?,
            created_at: self.created_at,
        })
    }
}

struct RollupMemberForUnrollingRow {
    id: PrimaryKey,
    repository: GithubRepoName,
    number: PullRequestNumber,
    title: String,
    author: String,
    assignees: Assignees,
    approved_by: Option<String>,
    approved_sha: Option<String>,
    approval_tentative: bool,
    status: PullRequestStatus,
    priority: Option<i32>,
    rollup: Option<RollupMode>,
    note: Option<String>,
    delegatee_id: Option<i64>,
    delegated_permission: Option<DelegatedPermission>,
    head_branch: String,
    base_branch: String,
    mergeable_state: MergeableState,
    mergeable_state_is_stale: bool,
    created_at: DateTime<Utc>,
    try_build_id: Option<PrimaryKey>,
    try_build_repository: Option<GithubRepoName>,
    try_build_branch: Option<String>,
    try_build_commit_sha: Option<String>,
    try_build_status: Option<BuildStatus>,
    try_build_parent: Option<String>,
    try_build_created_at: Option<DateTime<Utc>>,
    try_build_check_run_id: Option<i64>,
    try_build_kind: Option<BuildKind>,
    try_build_duration: Option<DbDuration>,
    try_build_pr_number: Option<PullRequestNumber>,
    auto_build_id: Option<PrimaryKey>,
    auto_build_repository: Option<GithubRepoName>,
    auto_build_branch: Option<String>,
    auto_build_commit_sha: Option<String>,
    auto_build_status: Option<BuildStatus>,
    auto_build_parent: Option<String>,
    auto_build_created_at: Option<DateTime<Utc>>,
    auto_build_check_run_id: Option<i64>,
    auto_build_kind: Option<BuildKind>,
    auto_build_duration: Option<DbDuration>,
    auto_build_pr_number: Option<PullRequestNumber>,
    unrolled_build_id: Option<PrimaryKey>,
    unrolled_build_repository: Option<GithubRepoName>,
    unrolled_build_branch: Option<String>,
    unrolled_build_commit_sha: Option<String>,
    unrolled_build_status: Option<BuildStatus>,
    unrolled_build_parent: Option<String>,
    unrolled_build_created_at: Option<DateTime<Utc>>,
    unrolled_build_check_run_id: Option<i64>,
    unrolled_build_kind: Option<BuildKind>,
    unrolled_build_duration: Option<DbDuration>,
    unrolled_build_pr_number: Option<PullRequestNumber>,
    rollup_id: PrimaryKey,
    member: PrimaryKey,
    rolled_up_sha: String,
    rolled_up_merge_sha: String,
    unroll_state: Option<UnrollState>,
    position: i32,
}

impl RollupMemberForUnrollingRow {
    fn into_model(self) -> anyhow::Result<RollupMemberForUnrolling> {
        let member = RollupMember {
            rollup_id: self.rollup_id,
            member: self.number,
            member_id: self.member,
            rolled_up_head_sha: CommitSha(self.rolled_up_sha.clone()),
            rolled_up_merge_sha: CommitSha(self.rolled_up_merge_sha.clone()),
            unroll_state: self.unroll_state,
            position: self.position as u32,
        };
        let pr = PullRequestRow {
            id: self.id,
            repository: self.repository,
            number: self.number,
            title: self.title,
            author: self.author,
            assignees: self.assignees,
            approved_by: self.approved_by,
            approved_sha: self.approved_sha,
            approval_tentative: self.approval_tentative,
            status: self.status,
            priority: self.priority,
            rollup: self.rollup,
            note: self.note,
            delegatee_id: self.delegatee_id,
            delegated_permission: self.delegated_permission,
            head_branch: self.head_branch,
            base_branch: self.base_branch,
            mergeable_state: self.mergeable_state,
            mergeable_state_is_stale: self.mergeable_state_is_stale,
            created_at: self.created_at,
            try_build_id: self.try_build_id,
            try_build_repository: self.try_build_repository,
            try_build_branch: self.try_build_branch,
            try_build_commit_sha: self.try_build_commit_sha,
            try_build_status: self.try_build_status,
            try_build_parent: self.try_build_parent,
            try_build_created_at: self.try_build_created_at,
            try_build_check_run_id: self.try_build_check_run_id,
            try_build_kind: self.try_build_kind,
            try_build_duration: self.try_build_duration,
            try_build_pr_number: self.try_build_pr_number,
            auto_build_id: self.auto_build_id,
            auto_build_repository: self.auto_build_repository,
            auto_build_branch: self.auto_build_branch,
            auto_build_commit_sha: self.auto_build_commit_sha,
            auto_build_status: self.auto_build_status,
            auto_build_parent: self.auto_build_parent,
            auto_build_created_at: self.auto_build_created_at,
            auto_build_check_run_id: self.auto_build_check_run_id,
            auto_build_kind: self.auto_build_kind,
            auto_build_duration: self.auto_build_duration,
            auto_build_pr_number: self.auto_build_pr_number,
            unrolled_build_id: self.unrolled_build_id,
            unrolled_build_repository: self.unrolled_build_repository,
            unrolled_build_branch: self.unrolled_build_branch,
            unrolled_build_commit_sha: self.unrolled_build_commit_sha,
            unrolled_build_status: self.unrolled_build_status,
            unrolled_build_parent: self.unrolled_build_parent,
            unrolled_build_created_at: self.unrolled_build_created_at,
            unrolled_build_check_run_id: self.unrolled_build_check_run_id,
            unrolled_build_kind: self.unrolled_build_kind,
            unrolled_build_duration: self.unrolled_build_duration,
            unrolled_build_pr_number: self.unrolled_build_pr_number,
        }
        .into_model()?;
        Ok(RollupMemberForUnrolling { pr, member })
    }
}

pub(crate) async fn get_pull_request(
    executor: impl Executor<'_, Database = Db>,
    repo: &GithubRepoName,
    pr_number: PullRequestNumber,
) -> anyhow::Result<Option<PullRequestModel>> {
    measure_db_query("get_pull_request", || async {
        let record = sqlx::query_as!(
            PullRequestRow,
            r#"
    SELECT
        pr.id,
        pr.repository as "repository: GithubRepoName",
        pr.number as "number: PullRequestNumber",
        pr.title,
        pr.author,
        pr.assignees as "assignees: Assignees",
        pr.approved_by,
        pr.approved_sha,
        pr.approval_tentative,
        pr.status as "status: PullRequestStatus",
        pr.priority,
        pr.rollup as "rollup: RollupMode",
        pr.note,
        pr.delegatee_id,
        pr.delegated_permission as "delegated_permission: DelegatedPermission",
        pr.head_branch,
        pr.base_branch,
        pr.mergeable_state as "mergeable_state: MergeableState",
        pr.mergeable_state_is_stale,
        pr.created_at as "created_at: DateTime<Utc>",
        try_build.id AS "try_build_id?",
        try_build.repository AS "try_build_repository?: GithubRepoName",
        try_build.branch AS "try_build_branch?",
        try_build.commit_sha AS "try_build_commit_sha?",
        try_build.status AS "try_build_status?: BuildStatus",
        try_build.parent AS "try_build_parent?",
        try_build.created_at AS "try_build_created_at?: DateTime<Utc>",
        try_build.check_run_id AS "try_build_check_run_id?",
        try_build.kind AS "try_build_kind?: BuildKind",
        try_build.duration AS "try_build_duration?: DbDuration",
        try_build.pr_number AS "try_build_pr_number?: PullRequestNumber",
        auto_build.id AS "auto_build_id?",
        auto_build.repository AS "auto_build_repository?: GithubRepoName",
        auto_build.branch AS "auto_build_branch?",
        auto_build.commit_sha AS "auto_build_commit_sha?",
        auto_build.status AS "auto_build_status?: BuildStatus",
        auto_build.parent AS "auto_build_parent?",
        auto_build.created_at AS "auto_build_created_at?: DateTime<Utc>",
        auto_build.check_run_id AS "auto_build_check_run_id?",
        auto_build.kind AS "auto_build_kind?: BuildKind",
        auto_build.duration AS "auto_build_duration?: DbDuration",
        auto_build.pr_number AS "auto_build_pr_number?: PullRequestNumber",
        unrolled_build.id AS "unrolled_build_id?",
        unrolled_build.repository AS "unrolled_build_repository?: GithubRepoName",
        unrolled_build.branch AS "unrolled_build_branch?",
        unrolled_build.commit_sha AS "unrolled_build_commit_sha?",
        unrolled_build.status AS "unrolled_build_status?: BuildStatus",
        unrolled_build.parent AS "unrolled_build_parent?",
        unrolled_build.created_at AS "unrolled_build_created_at?: DateTime<Utc>",
        unrolled_build.check_run_id AS "unrolled_build_check_run_id?",
        unrolled_build.kind AS "unrolled_build_kind?: BuildKind",
        unrolled_build.duration AS "unrolled_build_duration?: DbDuration",
        unrolled_build.pr_number AS "unrolled_build_pr_number?: PullRequestNumber"
    FROM pull_request as pr
    LEFT JOIN build AS try_build ON pr.try_build_id = try_build.id
    LEFT JOIN build AS auto_build ON pr.auto_build_id = auto_build.id
    LEFT JOIN build AS unrolled_build ON pr.unrolled_build_id = unrolled_build.id
    WHERE pr.repository = $1 AND
          pr.number = $2
    "#,
            repo as &GithubRepoName,
            pr_number.0 as i64
        )
        .fetch_optional(executor)
        .await?;

        record.map(PullRequestRow::into_model).transpose()
    })
    .await
}

pub(crate) async fn get_pull_request_by_id(
    executor: impl Executor<'_, Database = Db>,
    id: PrimaryKey,
) -> anyhow::Result<Option<PullRequestModel>> {
    measure_db_query("get_pull_request_by_id", || async {
        let record = sqlx::query_as!(
            PullRequestRow,
            r#"
    SELECT
        pr.id,
        pr.repository as "repository: GithubRepoName",
        pr.number as "number: PullRequestNumber",
        pr.title,
        pr.author,
        pr.assignees as "assignees: Assignees",
        pr.approved_by,
        pr.approved_sha,
        pr.approval_tentative,
        pr.status as "status: PullRequestStatus",
        pr.priority,
        pr.rollup as "rollup: RollupMode",
        pr.note,
        pr.delegatee_id,
        pr.delegated_permission as "delegated_permission: DelegatedPermission",
        pr.head_branch,
        pr.base_branch,
        pr.mergeable_state as "mergeable_state: MergeableState",
        pr.mergeable_state_is_stale,
        pr.created_at as "created_at: DateTime<Utc>",
        try_build.id AS "try_build_id?",
        try_build.repository AS "try_build_repository?: GithubRepoName",
        try_build.branch AS "try_build_branch?",
        try_build.commit_sha AS "try_build_commit_sha?",
        try_build.status AS "try_build_status?: BuildStatus",
        try_build.parent AS "try_build_parent?",
        try_build.created_at AS "try_build_created_at?: DateTime<Utc>",
        try_build.check_run_id AS "try_build_check_run_id?",
        try_build.kind AS "try_build_kind?: BuildKind",
        try_build.duration AS "try_build_duration?: DbDuration",
        try_build.pr_number AS "try_build_pr_number?: PullRequestNumber",
        auto_build.id AS "auto_build_id?",
        auto_build.repository AS "auto_build_repository?: GithubRepoName",
        auto_build.branch AS "auto_build_branch?",
        auto_build.commit_sha AS "auto_build_commit_sha?",
        auto_build.status AS "auto_build_status?: BuildStatus",
        auto_build.parent AS "auto_build_parent?",
        auto_build.created_at AS "auto_build_created_at?: DateTime<Utc>",
        auto_build.check_run_id AS "auto_build_check_run_id?",
        auto_build.kind AS "auto_build_kind?: BuildKind",
        auto_build.duration AS "auto_build_duration?: DbDuration",
        auto_build.pr_number AS "auto_build_pr_number?: PullRequestNumber",
        unrolled_build.id AS "unrolled_build_id?",
        unrolled_build.repository AS "unrolled_build_repository?: GithubRepoName",
        unrolled_build.branch AS "unrolled_build_branch?",
        unrolled_build.commit_sha AS "unrolled_build_commit_sha?",
        unrolled_build.status AS "unrolled_build_status?: BuildStatus",
        unrolled_build.parent AS "unrolled_build_parent?",
        unrolled_build.created_at AS "unrolled_build_created_at?: DateTime<Utc>",
        unrolled_build.check_run_id AS "unrolled_build_check_run_id?",
        unrolled_build.kind AS "unrolled_build_kind?: BuildKind",
        unrolled_build.duration AS "unrolled_build_duration?: DbDuration",
        unrolled_build.pr_number AS "unrolled_build_pr_number?: PullRequestNumber"
    FROM pull_request as pr
    LEFT JOIN build AS try_build ON pr.try_build_id = try_build.id
    LEFT JOIN build AS auto_build ON pr.auto_build_id = auto_build.id
    LEFT JOIN build AS unrolled_build ON pr.unrolled_build_id = unrolled_build.id
    WHERE pr.id = $1
    "#,
            id
        )
        .fetch_optional(executor)
        .await?;

        record.map(PullRequestRow::into_model).transpose()
    })
    .await
}

pub(crate) async fn set_pr_status(
    executor: impl Executor<'_, Database = Db>,
    repo: &GithubRepoName,
    pr_number: PullRequestNumber,
    pr_status: PullRequestStatus,
) -> anyhow::Result<()> {
    measure_db_query("set_pr_status", || async {
        sqlx::query!(
            "UPDATE pull_request SET status = $3 WHERE repository = $1 AND number = $2",
            repo as &GithubRepoName,
            pr_number.0 as i64,
            pr_status as PullRequestStatus,
        )
        .execute(executor)
        .await?;
        Ok(())
    })
    .await
}

#[cfg(feature = "postgres")]
pub(crate) async fn upsert_pull_request(
    executor: &DbPool,
    repo: &GithubRepoName,
    params: &UpsertPullRequestParams,
) -> anyhow::Result<PullRequestModel> {
    let UpsertPullRequestParams {
        pr_number,
        title,
        author,
        assignees,
        head_branch,
        base_branch,
        mergeable_state,
        status,
    } = params;

    let mergeable_state_is_stale = *mergeable_state == MergeableState::Unknown;

    measure_db_query("upsert_pull_request", || async {
        let record = sqlx::query_as!(
            PullRequestRow,
            r#"
            WITH upserted_pr AS (
                INSERT INTO pull_request (
                    repository,
                    number,
                    title,
                    author,
                    assignees,
                    head_branch,
                    base_branch,
                    mergeable_state,
                    mergeable_state_is_stale,
                    status
                )
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
                ON CONFLICT (repository, number)
                DO UPDATE SET
                    title = $3,
                    author = $4,
                    assignees = $5,
                    head_branch = $6,
                    base_branch = $7,
                    -- Note that we do NOT update mergeable_state here, it is updated explicitly elsewhere,
                    -- to properly handle unmergeability notifications.
                    mergeable_state_is_stale =
                          -- Only set the stale flag here, but do not clear it!
                          -- This is important for the mergeability queue to work properly, so that we can
                          -- detect whether something is stale or not.
                          CASE
                            WHEN $9 = true THEN true
                            ELSE pull_request.mergeable_state_is_stale
                          END,
                    -- The merged state is final, there is no going back from it.
                    -- Sometimes, GitHub can return inconsistent data, and claim that a merged PR
                    -- is open again.
                    -- We do not ever want to revert a merged state in the DB, as that could
                    -- break some invariants in the merge queue.
                    status =
                        CASE
                            WHEN pull_request.status = 'merged' THEN pull_request.status
                            ELSE $10
                        END
                RETURNING *
            )
            SELECT
                pr.id,
                pr.repository as "repository: GithubRepoName",
                pr.number as "number: PullRequestNumber",
                pr.title,
                pr.author,
                pr.assignees as "assignees: Assignees",
                pr.approved_by,
                pr.approved_sha,
                pr.approval_tentative,
                pr.status as "status: PullRequestStatus",
                pr.priority,
                pr.rollup as "rollup: RollupMode",
                pr.note,
                pr.delegatee_id,
                pr.delegated_permission as "delegated_permission: DelegatedPermission",
                pr.head_branch,
                pr.base_branch,
                pr.mergeable_state as "mergeable_state: MergeableState",
                pr.mergeable_state_is_stale,
                pr.created_at as "created_at: DateTime<Utc>",
                try_build.id AS "try_build_id?",
                try_build.repository AS "try_build_repository?: GithubRepoName",
                try_build.branch AS "try_build_branch?",
                try_build.commit_sha AS "try_build_commit_sha?",
                try_build.status AS "try_build_status?: BuildStatus",
                try_build.parent AS "try_build_parent?",
                try_build.created_at AS "try_build_created_at?: DateTime<Utc>",
                try_build.check_run_id AS "try_build_check_run_id?",
                try_build.kind AS "try_build_kind?: BuildKind",
                try_build.duration AS "try_build_duration?: DbDuration",
                try_build.pr_number AS "try_build_pr_number?: PullRequestNumber",
                auto_build.id AS "auto_build_id?",
                auto_build.repository AS "auto_build_repository?: GithubRepoName",
                auto_build.branch AS "auto_build_branch?",
                auto_build.commit_sha AS "auto_build_commit_sha?",
                auto_build.status AS "auto_build_status?: BuildStatus",
                auto_build.parent AS "auto_build_parent?",
                auto_build.created_at AS "auto_build_created_at?: DateTime<Utc>",
                auto_build.check_run_id AS "auto_build_check_run_id?",
                auto_build.kind AS "auto_build_kind?: BuildKind",
                auto_build.duration AS "auto_build_duration?: DbDuration",
                auto_build.pr_number AS "auto_build_pr_number?: PullRequestNumber",
                unrolled_build.id AS "unrolled_build_id?",
                unrolled_build.repository AS "unrolled_build_repository?: GithubRepoName",
                unrolled_build.branch AS "unrolled_build_branch?",
                unrolled_build.commit_sha AS "unrolled_build_commit_sha?",
                unrolled_build.status AS "unrolled_build_status?: BuildStatus",
                unrolled_build.parent AS "unrolled_build_parent?",
                unrolled_build.created_at AS "unrolled_build_created_at?: DateTime<Utc>",
                unrolled_build.check_run_id AS "unrolled_build_check_run_id?",
                unrolled_build.kind AS "unrolled_build_kind?: BuildKind",
                unrolled_build.duration AS "unrolled_build_duration?: DbDuration",
                unrolled_build.pr_number AS "unrolled_build_pr_number?: PullRequestNumber"
            FROM upserted_pr as pr
            LEFT JOIN build AS try_build ON pr.try_build_id = try_build.id
            LEFT JOIN build AS auto_build ON pr.auto_build_id = auto_build.id
            LEFT JOIN build AS unrolled_build ON pr.unrolled_build_id = unrolled_build.id
            "#,
            repo as &GithubRepoName,
            pr_number.0 as i64,
            title,
            author,
            assignees.join(","),
            head_branch,
            base_branch,
            mergeable_state as _,
            mergeable_state_is_stale,
            status as _,
        )
        .fetch_one(executor)
        .await?;
        record.into_model()
    })
    .await
}


#[cfg(feature = "sqlite")]
pub(crate) async fn upsert_pull_request(
    pool: &DbPool,
    repo: &GithubRepoName,
    params: &UpsertPullRequestParams,
) -> anyhow::Result<PullRequestModel> {
    let UpsertPullRequestParams {
        pr_number,
        title,
        author,
        assignees,
        head_branch,
        base_branch,
        mergeable_state,
        status,
    } = params;

    let mergeable_state_is_stale = *mergeable_state == MergeableState::Unknown;

    measure_db_query("upsert_pull_request", || async {
        let mut tx = pool.begin_with("BEGIN IMMEDIATE").await?;
        let id = sqlx::query_scalar!(
            r#"
            INSERT INTO pull_request (
                repository,
                number,
                title,
                author,
                assignees,
                head_branch,
                base_branch,
                mergeable_state,
                mergeable_state_is_stale,
                status
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
            ON CONFLICT (repository, number)
            DO UPDATE SET
                title = $3,
                author = $4,
                assignees = $5,
                head_branch = $6,
                base_branch = $7,
                mergeable_state_is_stale =
                    CASE
                        WHEN $9 = 1 THEN 1
                        ELSE pull_request.mergeable_state_is_stale
                    END,
                status =
                    CASE
                        WHEN pull_request.status = 'merged' THEN pull_request.status
                        ELSE $10
                    END
            RETURNING id
            "#,
            repo as &GithubRepoName,
            pr_number.0 as i64,
            title,
            author,
            assignees.join(","),
            head_branch,
            base_branch,
            mergeable_state as _,
            mergeable_state_is_stale,
            status as _,
        )
        .fetch_one(&mut *tx)
        .await?;

        let record = get_pull_request_by_id(&mut *tx, i32::try_from(id)?)
            .await?
            .ok_or_else(|| anyhow::anyhow!("upserted pull request {id} disappeared"))?;
        tx.commit().await?;
        Ok(record)
    })
    .await
}

pub(crate) async fn get_nonclosed_pull_requests(
    executor: impl Executor<'_, Database = Db>,
    repo: &GithubRepoName,
) -> anyhow::Result<Vec<PullRequestModel>> {
    measure_db_query("get_nonclosed_pull_requests", || async {
        let mut stream = sqlx::query_as!(
            PullRequestRow,
            r#"
            SELECT
                pr.id,
                pr.repository as "repository: GithubRepoName",
                pr.number as "number: PullRequestNumber",
                pr.title,
                pr.author,
                pr.assignees as "assignees: Assignees",
                pr.approved_by,
                pr.approved_sha,
                pr.approval_tentative,
                pr.status as "status: PullRequestStatus",
                pr.priority,
                pr.rollup as "rollup: RollupMode",
                pr.note,
                pr.delegatee_id,
                pr.delegated_permission as "delegated_permission: DelegatedPermission",
                pr.head_branch,
                pr.base_branch,
                pr.mergeable_state as "mergeable_state: MergeableState",
                pr.mergeable_state_is_stale,
                pr.created_at as "created_at: DateTime<Utc>",
                try_build.id AS "try_build_id?",
                try_build.repository AS "try_build_repository?: GithubRepoName",
                try_build.branch AS "try_build_branch?",
                try_build.commit_sha AS "try_build_commit_sha?",
                try_build.status AS "try_build_status?: BuildStatus",
                try_build.parent AS "try_build_parent?",
                try_build.created_at AS "try_build_created_at?: DateTime<Utc>",
                try_build.check_run_id AS "try_build_check_run_id?",
                try_build.kind AS "try_build_kind?: BuildKind",
                try_build.duration AS "try_build_duration?: DbDuration",
                try_build.pr_number AS "try_build_pr_number?: PullRequestNumber",
                auto_build.id AS "auto_build_id?",
                auto_build.repository AS "auto_build_repository?: GithubRepoName",
                auto_build.branch AS "auto_build_branch?",
                auto_build.commit_sha AS "auto_build_commit_sha?",
                auto_build.status AS "auto_build_status?: BuildStatus",
                auto_build.parent AS "auto_build_parent?",
                auto_build.created_at AS "auto_build_created_at?: DateTime<Utc>",
                auto_build.check_run_id AS "auto_build_check_run_id?",
                auto_build.kind AS "auto_build_kind?: BuildKind",
                auto_build.duration AS "auto_build_duration?: DbDuration",
                auto_build.pr_number AS "auto_build_pr_number?: PullRequestNumber",
                unrolled_build.id AS "unrolled_build_id?",
                unrolled_build.repository AS "unrolled_build_repository?: GithubRepoName",
                unrolled_build.branch AS "unrolled_build_branch?",
                unrolled_build.commit_sha AS "unrolled_build_commit_sha?",
                unrolled_build.status AS "unrolled_build_status?: BuildStatus",
                unrolled_build.parent AS "unrolled_build_parent?",
                unrolled_build.created_at AS "unrolled_build_created_at?: DateTime<Utc>",
                unrolled_build.check_run_id AS "unrolled_build_check_run_id?",
                unrolled_build.kind AS "unrolled_build_kind?: BuildKind",
                unrolled_build.duration AS "unrolled_build_duration?: DbDuration",
                unrolled_build.pr_number AS "unrolled_build_pr_number?: PullRequestNumber"
            FROM pull_request as pr
            LEFT JOIN build AS try_build ON pr.try_build_id = try_build.id
            LEFT JOIN build AS auto_build ON pr.auto_build_id = auto_build.id
            LEFT JOIN build AS unrolled_build ON pr.unrolled_build_id = unrolled_build.id
            WHERE pr.repository = $1
                AND pr.status IN ('open', 'draft')
            "#,
            repo as &GithubRepoName
        )
        .fetch(executor);
        let mut prs = Vec::new();
        while let Some(pr) = stream.try_next().await? {
            prs.push(pr.into_model()?);
        }
        Ok(prs)
    })
    .await
}

#[cfg(feature = "postgres")]
pub(crate) async fn set_pr_mergeability_state(
    executor: &DbPool,
    repo: &GithubRepoName,
    pr_number: PullRequestNumber,
    mergeability_state: MergeableState,
) -> anyhow::Result<MergeableState> {
    measure_db_query("set_pr_mergeability_state", || async {
        // The self-join is performed to be able to read the original values of the row
        // *before* the update has been performed.
        // See https://stackoverflow.com/a/7927957/1107768
        let row = sqlx::query!(
            r#"
    UPDATE pull_request AS pr1
    SET
        mergeable_state = $3,
        mergeable_state_is_stale = false
    FROM pull_request AS pr2
    WHERE pr1.id = pr2.id
      AND pr1.repository = $1
      AND pr1.number = $2
        RETURNING pr2.mergeable_state as "mergeable_state: MergeableState"
"#,
            repo as &GithubRepoName,
            pr_number.0 as i64,
            mergeability_state as _,
        )
        .fetch_one(executor)
        .await?;
        Ok(row.mergeable_state)
    })
    .await
}


#[cfg(feature = "sqlite")]
pub(crate) async fn set_pr_mergeability_state(
    pool: &DbPool,
    repo: &GithubRepoName,
    pr_number: PullRequestNumber,
    mergeability_state: MergeableState,
) -> anyhow::Result<MergeableState> {
    measure_db_query("set_pr_mergeability_state", || async {
        let mut tx = pool.begin_with("BEGIN IMMEDIATE").await?;
        let previous = sqlx::query_scalar!(
            r#"
            SELECT mergeable_state as "mergeable_state: MergeableState"
            FROM pull_request
            WHERE repository = $1 AND number = $2
            "#,
            repo as &GithubRepoName,
            pr_number.0 as i64,
        )
        .fetch_one(&mut *tx)
        .await?;

        sqlx::query!(
            r#"
            UPDATE pull_request
            SET mergeable_state = $3,
                mergeable_state_is_stale = 0
            WHERE repository = $1 AND number = $2
            "#,
            repo as &GithubRepoName,
            pr_number.0 as i64,
            mergeability_state as _,
        )
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(previous)
    })
    .await
}

pub(crate) async fn get_prs_with_stale_mergeability_or_approved(
    executor: impl Executor<'_, Database = Db>,
    repo: &GithubRepoName,
) -> anyhow::Result<Vec<PullRequestModel>> {
    measure_db_query("get_prs_with_unknown_mergeability_or_approved", || async {
        let records = sqlx::query_as!(
            PullRequestRow,
            r#"
            SELECT
                pr.id,
                pr.repository as "repository: GithubRepoName",
                pr.number as "number: PullRequestNumber",
                pr.title,
                pr.author,
                pr.assignees as "assignees: Assignees",
                pr.approved_by,
                pr.approved_sha,
                pr.approval_tentative,
                pr.status as "status: PullRequestStatus",
                pr.priority,
                pr.rollup as "rollup: RollupMode",
                pr.note,
                pr.delegatee_id,
                pr.delegated_permission as "delegated_permission: DelegatedPermission",
                pr.head_branch,
                pr.base_branch,
                pr.mergeable_state as "mergeable_state: MergeableState",
                pr.mergeable_state_is_stale,
                pr.created_at as "created_at: DateTime<Utc>",
                try_build.id AS "try_build_id?",
                try_build.repository AS "try_build_repository?: GithubRepoName",
                try_build.branch AS "try_build_branch?",
                try_build.commit_sha AS "try_build_commit_sha?",
                try_build.status AS "try_build_status?: BuildStatus",
                try_build.parent AS "try_build_parent?",
                try_build.created_at AS "try_build_created_at?: DateTime<Utc>",
                try_build.check_run_id AS "try_build_check_run_id?",
                try_build.kind AS "try_build_kind?: BuildKind",
                try_build.duration AS "try_build_duration?: DbDuration",
                try_build.pr_number AS "try_build_pr_number?: PullRequestNumber",
                auto_build.id AS "auto_build_id?",
                auto_build.repository AS "auto_build_repository?: GithubRepoName",
                auto_build.branch AS "auto_build_branch?",
                auto_build.commit_sha AS "auto_build_commit_sha?",
                auto_build.status AS "auto_build_status?: BuildStatus",
                auto_build.parent AS "auto_build_parent?",
                auto_build.created_at AS "auto_build_created_at?: DateTime<Utc>",
                auto_build.check_run_id AS "auto_build_check_run_id?",
                auto_build.kind AS "auto_build_kind?: BuildKind",
                auto_build.duration AS "auto_build_duration?: DbDuration",
                auto_build.pr_number AS "auto_build_pr_number?: PullRequestNumber",
                unrolled_build.id AS "unrolled_build_id?",
                unrolled_build.repository AS "unrolled_build_repository?: GithubRepoName",
                unrolled_build.branch AS "unrolled_build_branch?",
                unrolled_build.commit_sha AS "unrolled_build_commit_sha?",
                unrolled_build.status AS "unrolled_build_status?: BuildStatus",
                unrolled_build.parent AS "unrolled_build_parent?",
                unrolled_build.created_at AS "unrolled_build_created_at?: DateTime<Utc>",
                unrolled_build.check_run_id AS "unrolled_build_check_run_id?",
                unrolled_build.kind AS "unrolled_build_kind?: BuildKind",
                unrolled_build.duration AS "unrolled_build_duration?: DbDuration",
                unrolled_build.pr_number AS "unrolled_build_pr_number?: PullRequestNumber"
            FROM pull_request as pr
            LEFT JOIN build AS try_build ON pr.try_build_id = try_build.id
            LEFT JOIN build AS auto_build ON pr.auto_build_id = auto_build.id
            LEFT JOIN build AS unrolled_build ON pr.unrolled_build_id = unrolled_build.id
            WHERE pr.repository = $1
              AND (pr.mergeable_state = 'unknown' OR pr.mergeable_state_is_stale = true OR pr.approved_by IS NOT NULL)
              AND pr.status IN ('open', 'draft')
            "#,
            repo as &GithubRepoName
        )
        .fetch_all(executor)
        .await?;

        records.into_iter().map(PullRequestRow::into_model).collect()
    })
    .await
}

#[cfg(feature = "postgres")]
pub(crate) async fn set_stale_mergeability_status_by_base_branch(
    executor: &DbPool,
    repo: &GithubRepoName,
    base_branch: &str,
) -> anyhow::Result<Vec<PullRequestModel>> {
    measure_db_query("set_stale_mergeability_status_by_base_branch", || async {
        let result = sqlx::query_as!(
            PullRequestRow,
            r#"
            WITH pr AS (
                UPDATE pull_request
                SET mergeable_state_is_stale = true
                WHERE pull_request.repository = $1
                    AND pull_request.base_branch = $2
                    AND pull_request.status IN ('open', 'draft')
                RETURNING pull_request.*
            )
            SELECT
                pr.id,
                pr.repository as "repository: GithubRepoName",
                pr.number as "number: PullRequestNumber",
                pr.title,
                pr.author,
                pr.assignees as "assignees: Assignees",
                pr.approved_by,
                pr.approved_sha,
                pr.approval_tentative,
                pr.status as "status: PullRequestStatus",
                pr.priority,
                pr.rollup as "rollup: RollupMode",
                pr.note,
                pr.delegatee_id,
                pr.delegated_permission as "delegated_permission: DelegatedPermission",
                pr.head_branch,
                pr.base_branch,
                pr.mergeable_state as "mergeable_state: MergeableState",
                pr.mergeable_state_is_stale,
                pr.created_at as "created_at: DateTime<Utc>",
                try_build.id AS "try_build_id?",
                try_build.repository AS "try_build_repository?: GithubRepoName",
                try_build.branch AS "try_build_branch?",
                try_build.commit_sha AS "try_build_commit_sha?",
                try_build.status AS "try_build_status?: BuildStatus",
                try_build.parent AS "try_build_parent?",
                try_build.created_at AS "try_build_created_at?: DateTime<Utc>",
                try_build.check_run_id AS "try_build_check_run_id?",
                try_build.kind AS "try_build_kind?: BuildKind",
                try_build.duration AS "try_build_duration?: DbDuration",
                try_build.pr_number AS "try_build_pr_number?: PullRequestNumber",
                auto_build.id AS "auto_build_id?",
                auto_build.repository AS "auto_build_repository?: GithubRepoName",
                auto_build.branch AS "auto_build_branch?",
                auto_build.commit_sha AS "auto_build_commit_sha?",
                auto_build.status AS "auto_build_status?: BuildStatus",
                auto_build.parent AS "auto_build_parent?",
                auto_build.created_at AS "auto_build_created_at?: DateTime<Utc>",
                auto_build.check_run_id AS "auto_build_check_run_id?",
                auto_build.kind AS "auto_build_kind?: BuildKind",
                auto_build.duration AS "auto_build_duration?: DbDuration",
                auto_build.pr_number AS "auto_build_pr_number?: PullRequestNumber",
                unrolled_build.id AS "unrolled_build_id?",
                unrolled_build.repository AS "unrolled_build_repository?: GithubRepoName",
                unrolled_build.branch AS "unrolled_build_branch?",
                unrolled_build.commit_sha AS "unrolled_build_commit_sha?",
                unrolled_build.status AS "unrolled_build_status?: BuildStatus",
                unrolled_build.parent AS "unrolled_build_parent?",
                unrolled_build.created_at AS "unrolled_build_created_at?: DateTime<Utc>",
                unrolled_build.check_run_id AS "unrolled_build_check_run_id?",
                unrolled_build.kind AS "unrolled_build_kind?: BuildKind",
                unrolled_build.duration AS "unrolled_build_duration?: DbDuration",
                unrolled_build.pr_number AS "unrolled_build_pr_number?: PullRequestNumber"
            FROM pr
            LEFT JOIN build AS try_build ON pr.try_build_id = try_build.id
            LEFT JOIN build AS auto_build ON pr.auto_build_id = auto_build.id
            LEFT JOIN build AS unrolled_build ON pr.unrolled_build_id = unrolled_build.id
            "#,
            repo as &GithubRepoName,
            base_branch,
        )
        .fetch_all(executor)
        .await?;

        result.into_iter().map(PullRequestRow::into_model).collect()
    })
    .await
}


#[cfg(feature = "sqlite")]
pub(crate) async fn set_stale_mergeability_status_by_base_branch(
    pool: &DbPool,
    repo: &GithubRepoName,
    base_branch: &str,
) -> anyhow::Result<Vec<PullRequestModel>> {
    measure_db_query("set_stale_mergeability_status_by_base_branch", || async {
        let mut tx = pool.begin_with("BEGIN IMMEDIATE").await?;
        let rows = sqlx::query!(
            r#"
            SELECT id
            FROM pull_request
            WHERE repository = $1
                AND base_branch = $2
                AND status IN ('open', 'draft')
            ORDER BY id
            "#,
            repo as &GithubRepoName,
            base_branch,
        )
        .fetch_all(&mut *tx)
        .await?;

        sqlx::query!(
            r#"
            UPDATE pull_request
            SET mergeable_state_is_stale = 1
            WHERE repository = $1
                AND base_branch = $2
                AND status IN ('open', 'draft')
            "#,
            repo as &GithubRepoName,
            base_branch,
        )
        .execute(&mut *tx)
        .await?;

        let mut result = Vec::with_capacity(rows.len());
        for row in rows {
            if let Some(pr) = get_pull_request_by_id(&mut *tx, i32::try_from(row.id)?).await? {
                result.push(pr);
            }
        }
        tx.commit().await?;
        Ok(result)
    })
    .await
}

pub(crate) async fn confirm_tentative_approval(
    executor: impl Executor<'_, Database = Db>,
    pr_id: i32,
) -> anyhow::Result<()> {
    measure_db_query("confirm_tentative_approval", || async {
        sqlx::query!(
            r#"
UPDATE pull_request
SET approval_tentative = FALSE
WHERE id = $1
"#,
            pr_id,
        )
        .execute(executor)
        .await?;
        Ok(())
    })
    .await
}

pub(crate) async fn unapprove_pull_request(
    executor: impl Executor<'_, Database = Db>,
    pr_id: i32,
) -> anyhow::Result<()> {
    measure_db_query("unapprove_pull_request", || async {
        sqlx::query!(
            r#"
                UPDATE pull_request
                SET approved_by = NULL,
                    approved_sha = NULL,
                    approval_tentative = FALSE,
                    auto_build_id = NULL
                WHERE id = $1
                "#,
            pr_id,
        )
        .execute(executor)
        .await?;
        Ok(())
    })
    .await
}

pub(crate) async fn unapprove_pull_request_if_sha_changed(
    executor: impl Executor<'_, Database = Db>,
    pr_id: i32,
    sha: &CommitSha,
) -> anyhow::Result<bool> {
    measure_db_query("unapprove_pull_request_if_sha_changed", || async {
        let result = sqlx::query!(
            r#"
                UPDATE pull_request
                SET approved_by = NULL,
                    approved_sha = NULL,
                    approval_tentative = FALSE,
                    auto_build_id = NULL
                WHERE
                    id = $1 AND
                    (approved_by IS NULL OR approved_sha != $2)
                "#,
            pr_id,
            sha.0
        )
        .execute(executor)
        .await?;
        Ok(result.rows_affected() > 0)
    })
    .await
}

pub(crate) async fn delegate_pull_request(
    executor: impl Executor<'_, Database = Db>,
    pr_id: i32,
    delegatee_id: i64,
    delegated_permission: DelegatedPermission,
) -> anyhow::Result<()> {
    measure_db_query("delegate_pull_request", || async {
        sqlx::query!(
            r#"
UPDATE pull_request
SET
    delegatee_id = $1,
    delegated_permission = $2
WHERE id = $3"#,
            delegatee_id,
            delegated_permission as _,
            pr_id
        )
        .execute(executor)
        .await?;
        Ok(())
    })
    .await
}

pub(crate) async fn undelegate_pull_request(
    executor: impl Executor<'_, Database = Db>,
    pr_id: i32,
) -> anyhow::Result<()> {
    measure_db_query("undelegate_pull_request", || async {
        sqlx::query!(
            r#"
UPDATE pull_request
SET
    delegatee_id = NULL,
    delegated_permission = NULL
WHERE id = $1"#,
            pr_id
        )
        .execute(executor)
        .await?;
        Ok(())
    })
    .await
}

pub(crate) async fn find_pr_by_build(
    executor: impl Executor<'_, Database = Db>,
    build_id: i32,
) -> anyhow::Result<Option<PullRequestModel>> {
    measure_db_query("find_pr_by_build", || async {
        let record = sqlx::query_as!(
            PullRequestRow,
            r#"
SELECT
    pr.id,
    pr.repository as "repository: GithubRepoName",
    pr.number as "number: PullRequestNumber",
    pr.title,
    pr.author,
    pr.assignees as "assignees: Assignees",
    pr.approved_by,
    pr.approved_sha,
    pr.approval_tentative,
    pr.status as "status: PullRequestStatus",
    pr.delegatee_id,
    pr.delegated_permission as "delegated_permission: DelegatedPermission",
    pr.priority,
    pr.note,
    pr.head_branch,
    pr.base_branch,
    pr.mergeable_state as "mergeable_state: MergeableState",
    pr.mergeable_state_is_stale,
    pr.rollup as "rollup: RollupMode",
    pr.created_at as "created_at: DateTime<Utc>",
    try_build.id AS "try_build_id?",
    try_build.repository AS "try_build_repository?: GithubRepoName",
    try_build.branch AS "try_build_branch?",
    try_build.commit_sha AS "try_build_commit_sha?",
    try_build.status AS "try_build_status?: BuildStatus",
    try_build.parent AS "try_build_parent?",
    try_build.created_at AS "try_build_created_at?: DateTime<Utc>",
    try_build.check_run_id AS "try_build_check_run_id?",
    try_build.kind AS "try_build_kind?: BuildKind",
    try_build.duration AS "try_build_duration?: DbDuration",
    try_build.pr_number AS "try_build_pr_number?: PullRequestNumber",
    auto_build.id AS "auto_build_id?",
    auto_build.repository AS "auto_build_repository?: GithubRepoName",
    auto_build.branch AS "auto_build_branch?",
    auto_build.commit_sha AS "auto_build_commit_sha?",
    auto_build.status AS "auto_build_status?: BuildStatus",
    auto_build.parent AS "auto_build_parent?",
    auto_build.created_at AS "auto_build_created_at?: DateTime<Utc>",
    auto_build.check_run_id AS "auto_build_check_run_id?",
    auto_build.kind AS "auto_build_kind?: BuildKind",
    auto_build.duration AS "auto_build_duration?: DbDuration",
    auto_build.pr_number AS "auto_build_pr_number?: PullRequestNumber",
    unrolled_build.id AS "unrolled_build_id?",
    unrolled_build.repository AS "unrolled_build_repository?: GithubRepoName",
    unrolled_build.branch AS "unrolled_build_branch?",
    unrolled_build.commit_sha AS "unrolled_build_commit_sha?",
    unrolled_build.status AS "unrolled_build_status?: BuildStatus",
    unrolled_build.parent AS "unrolled_build_parent?",
    unrolled_build.created_at AS "unrolled_build_created_at?: DateTime<Utc>",
    unrolled_build.check_run_id AS "unrolled_build_check_run_id?",
    unrolled_build.kind AS "unrolled_build_kind?: BuildKind",
    unrolled_build.duration AS "unrolled_build_duration?: DbDuration",
    unrolled_build.pr_number AS "unrolled_build_pr_number?: PullRequestNumber"
FROM pull_request as pr
LEFT JOIN build AS try_build ON pr.try_build_id = try_build.id
LEFT JOIN build AS auto_build ON pr.auto_build_id = auto_build.id
LEFT JOIN build AS unrolled_build ON pr.unrolled_build_id = unrolled_build.id
WHERE try_build.id = $1 OR auto_build.id = $1
"#,
            build_id
        )
        .fetch_optional(executor)
        .await?;

        record.map(PullRequestRow::into_model).transpose()
    })
    .await
}

pub(crate) async fn update_pr_try_build_id(
    executor: impl Executor<'_, Database = Db>,
    pr_id: i32,
    try_build_id: i32,
) -> anyhow::Result<()> {
    measure_db_query("update_pr_try_build_id", || async {
        sqlx::query!(
            "UPDATE pull_request SET try_build_id = $1 WHERE id = $2",
            try_build_id,
            pr_id
        )
        .execute(executor)
        .await?;
        Ok(())
    })
    .await
}

pub(crate) async fn update_pr_auto_build_id(
    executor: impl Executor<'_, Database = Db>,
    pr_id: i32,
    auto_build_id: i32,
) -> anyhow::Result<()> {
    measure_db_query("update_pr_auto_build_id", || async {
        sqlx::query!(
            "UPDATE pull_request SET auto_build_id = $1 WHERE id = $2",
            auto_build_id,
            pr_id
        )
        .execute(executor)
        .await?;
        Ok(())
    })
    .await
}

pub(crate) async fn update_pr_unrolled_build_id(
    executor: impl Executor<'_, Database = Db>,
    pr_id: i32,
    unrolled_build_id: i32,
) -> anyhow::Result<()> {
    measure_db_query("update_pr_unrolled_build_id", || async {
        sqlx::query!(
            "UPDATE pull_request SET unrolled_build_id = $1 WHERE id = $2",
            unrolled_build_id,
            pr_id
        )
        .execute(executor)
        .await?;
        Ok(())
    })
    .await
}

pub(crate) async fn create_build(
    executor: impl Executor<'_, Database = Db>,
    pr: &PullRequestModel,
    branch: &str,
    kind: BuildKind,
    commit_sha: &CommitSha,
    parent: &CommitSha,
) -> anyhow::Result<i32> {
    measure_db_query("create_build", || async {
        let build_id = sqlx::query_scalar!(
            r#"
INSERT INTO build (repository, pr_number, branch, kind, commit_sha, parent, status)
VALUES ($1, $2, $3, $4, $5, $6, $7)
RETURNING id
"#,
            &pr.repository as &GithubRepoName,
            pr.number.0 as i64,
            branch,
            kind as BuildKind,
            commit_sha.0,
            parent.0,
            BuildStatus::Pending as BuildStatus
        )
        .fetch_one(executor)
        .await?;
        Ok(build_id)
    })
    .await
}

pub(crate) async fn find_build(
    executor: impl Executor<'_, Database = Db>,
    repo: &GithubRepoName,
    branch: &str,
    commit_sha: &CommitSha,
) -> anyhow::Result<Option<BuildModel>> {
    measure_db_query("find_build", || async {
        let build = sqlx::query_as!(
            BuildModel,
            r#"
SELECT
    id,
    repository as "repository: GithubRepoName",
    pr_number as "pr_number: PullRequestNumber",
    branch,
    kind as "kind: BuildKind",
    commit_sha,
    status as "status: BuildStatus",
    parent,
    created_at as "created_at: DateTime<Utc>",
    check_run_id,
    duration as "duration: DbDuration"
FROM build
WHERE repository = $1
    AND branch = $2
    AND commit_sha = $3
"#,
            repo as &GithubRepoName,
            branch,
            commit_sha.0
        )
        .fetch_optional(executor)
        .await?;
        Ok(build)
    })
    .await
}

pub(crate) async fn get_pending_builds(
    executor: impl Executor<'_, Database = Db>,
    repo: &GithubRepoName,
) -> anyhow::Result<Vec<BuildModel>> {
    measure_db_query("get_running_builds", || async {
        let builds = sqlx::query_as!(
            BuildModel,
            r#"
SELECT
    id,
    repository as "repository: GithubRepoName",
    pr_number as "pr_number: PullRequestNumber",
    branch,
    kind as "kind: BuildKind",
    commit_sha,
    status as "status: BuildStatus",
    parent,
    created_at as "created_at: DateTime<Utc>",
    check_run_id,
    duration as "duration: DbDuration"
FROM build
WHERE repository = $1
    AND status = $2
"#,
            repo as &GithubRepoName,
            BuildStatus::Pending as BuildStatus
        )
        .fetch_all(executor)
        .await?;
        Ok(builds)
    })
    .await
}

pub(crate) async fn update_build(
    executor: impl Executor<'_, Database = Db>,
    build_id: PrimaryKey,
    params: UpdateBuildParams,
) -> anyhow::Result<()> {
    let UpdateBuildParams {
        status,
        duration,
        check_run_id,
    } = params;
    let duration = duration.map(DbDuration);
    measure_db_query("update_build", || async {
        sqlx::query!(
            r#"
UPDATE build
SET
    status   = COALESCE($1, status),
    duration = COALESCE($2, duration),
    check_run_id = COALESCE($3, check_run_id)
WHERE id = $4
"#,
            status as Option<BuildStatus>,
            duration as Option<_>,
            check_run_id as Option<i64>,
            build_id
        )
        .execute(executor)
        .await?;
        Ok(())
    })
    .await
}

pub(crate) async fn create_workflow(
    executor: impl Executor<'_, Database = Db>,
    build_id: i32,
    name: &str,
    url: &str,
    run_id: RunId,
    workflow_type: WorkflowType,
    status: WorkflowStatus,
) -> anyhow::Result<()> {
    measure_db_query("create_workflow", || async {
        sqlx::query!(
            r#"
INSERT INTO workflow (build_id, name, url, run_id, type, status)
VALUES ($1, $2, $3, $4, $5, $6)
"#,
            build_id,
            name,
            url,
            run_id.0 as i64,
            workflow_type as _,
            status as _
        )
        .execute(executor)
        .await?;
        Ok(())
    })
    .await
}

pub(crate) async fn update_workflow_status(
    executor: impl Executor<'_, Database = Db>,
    run_id: u64,
    status: WorkflowStatus,
) -> anyhow::Result<()> {
    measure_db_query("update_workflow_status", || async {
        sqlx::query!(
            "UPDATE workflow SET status = $1 WHERE run_id = $2",
            status as _,
            run_id as i64
        )
        .execute(executor)
        .await?;
        Ok(())
    })
    .await
}

pub(crate) async fn set_pr_queue_properties(
    executor: impl Executor<'_, Database = Db>,
    pr_id: i32,
    approval_info: Option<ApprovalInfo>,
    approval_mode: Option<ApprovalMode>,
    rollup: Option<RollupMode>,
    priority: Option<u32>,
    note: Option<String>,
) -> anyhow::Result<()> {
    let approved_by = approval_info.as_ref().map(|info| info.approver.as_str());
    let approved_sha = approval_info.as_ref().map(|info| info.sha.as_str());
    let tentative = approval_mode.map(|mode| mode == ApprovalMode::Tentative);

    measure_db_query("set_pr_queue_properties", || async {
        sqlx::query!(
            r#"
UPDATE pull_request
SET approved_by = COALESCE($1, approved_by),
    approved_sha = COALESCE($2, approved_sha),
    approval_tentative = COALESCE($3, approval_tentative),
    priority = COALESCE($4, priority),
    rollup = COALESCE($5, rollup),
    note = COALESCE($6, note)
WHERE id = $7"#,
            approved_by,
            approved_sha,
            tentative,
            priority.map(|v| v as i32),
            rollup as Option<RollupMode>,
            note,
            pr_id
        )
        .execute(executor)
        .await?;
        Ok(())
    })
    .await
}

pub(crate) async fn set_pr_assignees(
    executor: impl Executor<'_, Database = Db>,
    repo: &GithubRepoName,
    pr_number: PullRequestNumber,
    assignees: &[String],
) -> anyhow::Result<()> {
    measure_db_query("set_pr_assignees", || async {
        sqlx::query!(
            "UPDATE pull_request SET assignees = $1 WHERE repository = $2 AND number = $3",
            assignees.join(","),
            repo as &GithubRepoName,
            pr_number.0 as i64,
        )
        .execute(executor)
        .await?;
        Ok(())
    })
    .await
}

pub(crate) async fn get_workflows_for_build(
    executor: impl Executor<'_, Database = Db>,
    build_id: i32,
) -> anyhow::Result<Vec<WorkflowModel>> {
    measure_db_query("get_workflows_for_build", || async {
        let workflows = sqlx::query_as!(
            WorkflowRow,
            r#"
SELECT
    workflow.id,
    workflow.name,
    workflow.url,
    workflow.run_id,
    workflow.type as "workflow_type: WorkflowType",
    workflow.status as "status: WorkflowStatus",
    workflow.created_at as "created_at: DateTime<Utc>",
    build.id AS "build_id?",
    build.repository AS "build_repository?: GithubRepoName",
    build.branch AS "build_branch?",
    build.commit_sha AS "build_commit_sha?",
    build.status AS "build_status?: BuildStatus",
    build.parent AS "build_parent?",
    build.created_at AS "build_created_at?: DateTime<Utc>",
    build.check_run_id AS "build_check_run_id?",
    build.kind AS "build_kind?: BuildKind",
    build.duration AS "build_duration?: DbDuration",
    build.pr_number AS "build_pr_number?: PullRequestNumber"
FROM workflow
    LEFT JOIN build ON workflow.build_id = build.id
WHERE build.id = $1
"#,
            build_id
        )
        .fetch_all(executor)
        .await?;
        workflows.into_iter().map(WorkflowRow::into_model).collect()
    })
    .await
}

pub(crate) async fn get_workflow_urls_for_build(
    executor: impl Executor<'_, Database = Db>,
    build_id: i32,
) -> anyhow::Result<Vec<String>> {
    measure_db_query("get_workflow_urls_for_build", || async {
        let results = sqlx::query!(
            r#"
SELECT url
FROM workflow
WHERE build_id = $1
"#,
            build_id
        )
        .fetch_all(executor)
        .await?;

        Ok(results.into_iter().map(|r| r.url).collect())
    })
    .await
}

#[cfg(test)]
pub(crate) async fn get_all_workflows(
    executor: impl Executor<'_, Database = Db>,
) -> anyhow::Result<Vec<WorkflowModel>> {
    measure_db_query("get_all_workflows", || async {
        let workflows = sqlx::query_as!(
            WorkflowRow,
            r#"
SELECT
    workflow.id,
    workflow.name,
    workflow.url,
    workflow.run_id,
    workflow.type as "workflow_type: WorkflowType",
    workflow.status as "status: WorkflowStatus",
    workflow.created_at as "created_at: DateTime<Utc>",
    build.id AS "build_id?",
    build.repository AS "build_repository?: GithubRepoName",
    build.branch AS "build_branch?",
    build.commit_sha AS "build_commit_sha?",
    build.status AS "build_status?: BuildStatus",
    build.parent AS "build_parent?",
    build.created_at AS "build_created_at?: DateTime<Utc>",
    build.check_run_id AS "build_check_run_id?",
    build.kind AS "build_kind?: BuildKind",
    build.duration AS "build_duration?: DbDuration",
    build.pr_number AS "build_pr_number?: PullRequestNumber"
FROM workflow
    LEFT JOIN build ON workflow.build_id = build.id
"#
        )
        .fetch_all(executor)
        .await?;
        workflows.into_iter().map(WorkflowRow::into_model).collect()
    })
    .await
}

/// Retrieves a repository from the database or creates it if it does not exist.
pub(crate) async fn get_repository(
    executor: impl Executor<'_, Database = Db>,
    repo: &GithubRepoName,
) -> anyhow::Result<Option<RepoModel>> {
    measure_db_query("get_repository", || async {
        let repo = sqlx::query_as!(
            RepositoryRow,
            r#"
        SELECT
            id,
            name as "name: GithubRepoName",
            tree_state,
            treeclosed_src,
            treeclosed_reason,
            created_at
        FROM repository
        WHERE name = $1
        "#,
            repo as &GithubRepoName
        )
        .fetch_optional(executor)
        .await?;

        repo.map(RepositoryRow::into_model).transpose()
    })
    .await
}

pub(crate) async fn insert_repo_if_not_exists(
    executor: impl Executor<'_, Database = Db>,
    repo: &GithubRepoName,
    tree_state: TreeState,
) -> anyhow::Result<()> {
    let (priority, src, reason) = match tree_state {
        TreeState::Open => (None, None, None),
        TreeState::Closed {
            priority,
            source,
            reason,
        } => (Some(priority as i32), Some(source), reason),
    };
    measure_db_query("insert_repository_if_not_exists", || async {
        sqlx::query!(
            r#"
        INSERT INTO repository (name, tree_state, treeclosed_src, treeclosed_reason)
        VALUES ($1, $2, $3, $4)
        ON CONFLICT (name) DO NOTHING
        "#,
            repo as &GithubRepoName,
            priority,
            src,
            reason
        )
        .execute(executor)
        .await?;

        Ok(())
    })
    .await
}

/// Returns the first match found for a repository by name without owner (via `/{repo_name}`).
pub(crate) async fn get_repository_by_name(
    executor: impl Executor<'_, Database = Db>,
    repo_name: &str,
) -> anyhow::Result<Option<RepoModel>> {
    measure_db_query("get_repository_by_name", || async {
        let search_pattern = format!("%/{repo_name}");
        let repo = sqlx::query_as!(
            RepositoryRow,
            r#"
        SELECT
            id,
            name as "name: GithubRepoName",
            tree_state,
            treeclosed_src,
            treeclosed_reason,
            created_at
        FROM repository
        WHERE name LIKE $1
        LIMIT 1
        "#,
            search_pattern
        )
        .fetch_optional(executor)
        .await?;

        repo.map(RepositoryRow::into_model).transpose()
    })
    .await
}

/// Updates the tree state of a repository.
pub(crate) async fn upsert_repository(
    executor: impl Executor<'_, Database = Db>,
    repo: &GithubRepoName,
    tree_state: TreeState,
) -> anyhow::Result<()> {
    let (priority, src, reason) = match tree_state {
        TreeState::Open => (None, None, None),
        TreeState::Closed {
            priority,
            source,
            reason,
        } => (Some(priority as i32), Some(source), reason),
    };
    measure_db_query("upsert_repository", || async {
        sqlx::query!(
            r#"
        INSERT INTO repository (name, tree_state, treeclosed_src, treeclosed_reason)
        VALUES ($1, $2, $3, $4)
        ON CONFLICT (name)
        DO UPDATE SET
          tree_state = EXCLUDED.tree_state,
          treeclosed_src = EXCLUDED.treeclosed_src,
          treeclosed_reason = EXCLUDED.treeclosed_reason
        "#,
            repo as &GithubRepoName,
            priority,
            src,
            reason
        )
        .execute(executor)
        .await?;

        Ok(())
    })
    .await
}

pub(crate) async fn get_tagged_bot_comments(
    executor: impl Executor<'_, Database = Db>,
    repo: &GithubRepoName,
    pr_number: PullRequestNumber,
    tag: CommentTag,
) -> anyhow::Result<Vec<CommentModel>> {
    measure_db_query("get_tagged_bot_comments", || async {
        let comments = sqlx::query_as!(
            CommentModel,
            r#"
            SELECT
                id,
                repository as "repository: GithubRepoName",
                pr_number as "pr_number: PullRequestNumber",
                tag as "tag: CommentTag",
                node_id,
                created_at as "created_at: DateTime<Utc>"
            FROM comment
            WHERE repository = $1
              AND pr_number = $2
              AND tag = $3
            ORDER BY created_at
            "#,
            repo as &GithubRepoName,
            pr_number.0 as i64,
            tag as CommentTag,
        )
        .fetch_all(executor)
        .await?;
        Ok(comments)
    })
    .await
}

pub(crate) async fn record_tagged_bot_comment(
    executor: impl Executor<'_, Database = Db>,
    repo: &GithubRepoName,
    pr_number: PullRequestNumber,
    tag: CommentTag,
    node_id: &str,
) -> anyhow::Result<()> {
    measure_db_query("record_tagged_bot_comment", || async {
        sqlx::query!(
            r#"
            INSERT INTO comment (repository, pr_number, tag, node_id)
            VALUES ($1, $2, $3, $4)
            "#,
            repo as &GithubRepoName,
            pr_number.0 as i64,
            tag as CommentTag,
            node_id
        )
        .execute(executor)
        .await?;
        Ok(())
    })
    .await
}

pub(crate) async fn delete_tagged_bot_comment(
    executor: impl Executor<'_, Database = Db>,
    id: i32,
) -> anyhow::Result<()> {
    measure_db_query("delete_tagged_bot_comment", || async {
        sqlx::query!("DELETE FROM comment WHERE id = $1", id)
            .execute(executor)
            .await?;
        Ok(())
    })
    .await
}

pub(crate) async fn clear_auto_build(
    executor: impl Executor<'_, Database = Db>,
    pr_id: i32,
) -> anyhow::Result<()> {
    measure_db_query("clear_pr_builds", || async {
        sqlx::query!(
            "UPDATE pull_request SET auto_build_id = NULL WHERE id = $1",
            pr_id
        )
        .execute(executor)
        .await?;
        Ok(())
    })
    .await
}

pub(crate) async fn register_rollup_pr_member(
    executor: impl Executor<'_, Database = Db>,
    rollup: &PullRequestModel,
    params: &RegisterRollupMemberParams,
    position: usize,
) -> anyhow::Result<()> {
    measure_db_query("register_rollup_pr_member", || async {
        sqlx::query!(
            r#"
        INSERT INTO rollup_member (rollup, member, rolled_up_sha, rolled_up_merge_sha, position)
        VALUES ($1, $2, $3, $4, $5)
        "#,
            rollup.id,
            params.member.id,
            params.rolled_up_head_sha.as_ref(),
            params.rolled_up_merge_sha.as_ref(),
            position as i32
        )
        .execute(executor)
        .await?;
        Ok(())
    })
    .await
}

pub(crate) async fn get_nonclosed_rollups(
    executor: impl Executor<'_, Database = Db>,
    repo: &GithubRepoName,
) -> anyhow::Result<HashMap<PullRequestNumber, HashSet<PullRequestNumber>>> {
    measure_db_query("get_nonclosed_rollups", || async {
        let mut stream = sqlx::query!(
            r#"
        SELECT rollup.number AS rollup_num, member.number AS member_num
        FROM rollup_member rm
            JOIN pull_request rollup ON rollup.id = rm.rollup
            JOIN pull_request member ON member.id = rm.member
        WHERE rollup.status IN ('open', 'draft') AND
              rollup.repository = $1
            "#,
            repo as &GithubRepoName
        )
        .fetch(executor);

        let mut rollups_map: HashMap<PullRequestNumber, HashSet<PullRequestNumber>> =
            HashMap::new();
        while let Some(row) = stream.try_next().await? {
            let rollup_pr = PullRequestNumber(row.rollup_num as u64);
            let member_pr = PullRequestNumber(row.member_num as u64);

            rollups_map.entry(rollup_pr).or_default().insert(member_pr);
        }

        Ok(rollups_map)
    })
    .await
}

pub(crate) async fn is_rollup(
    executor: impl Executor<'_, Database = Db>,
    id: PrimaryKey,
) -> anyhow::Result<bool> {
    measure_db_query("is_rollup", || async {
        let row = sqlx::query!(
            r#"
        SELECT 1 AS _output
        FROM rollup_member rm
        WHERE rollup = $1
        LIMIT 1
            "#,
            id
        )
        .fetch_optional(executor)
        .await?;
        Ok(row.is_some())
    })
    .await
}

pub(crate) async fn get_rollup_members(
    executor: impl Executor<'_, Database = Db>,
    rollup_pr_id: PrimaryKey,
) -> anyhow::Result<Vec<RollupMember>> {
    measure_db_query("get_rollup_members", || async {
        let rows = sqlx::query!(
            r#"
        SELECT
            rm.rollup,
            rm.member,
            pr.number AS number,
            rm.rolled_up_sha AS rolled_up_head_sha,
            rm.rolled_up_merge_sha AS rolled_up_merge_sha,
            rm.unroll_state as "unroll_state: UnrollState",
            rm.position as position
        FROM rollup_member rm
        JOIN pull_request AS pr ON pr.id = rm.member
        WHERE rm.rollup = $1
            "#,
            rollup_pr_id
        )
        .fetch_all(executor)
        .await?;
        Ok(rows
            .into_iter()
            .map(|row| RollupMember {
                rollup_id: row.rollup,
                member: PullRequestNumber(row.number as u64),
                member_id: row.member,
                rolled_up_head_sha: CommitSha(row.rolled_up_head_sha),
                rolled_up_merge_sha: CommitSha(row.rolled_up_merge_sha),
                unroll_state: row.unroll_state,
                position: row.position as u32,
            })
            .collect())
    })
    .await
}

pub(crate) async fn get_rollup_members_for_unrolling(
    executor: impl Executor<'_, Database = Db>,
    repo: &GithubRepoName,
) -> anyhow::Result<Vec<RollupMemberForUnrolling>> {
    measure_db_query("get_rollup_members_for_unrolling", || async {
        let rows = sqlx::query_as!(
            RollupMemberForUnrollingRow,
            r#"
        SELECT
            pr.id,
            pr.repository as "repository: GithubRepoName",
            pr.number as "number: PullRequestNumber",
            pr.title,
            pr.author,
            pr.assignees as "assignees: Assignees",
            pr.approved_by,
            pr.approved_sha,
            pr.approval_tentative,
            pr.status as "status: PullRequestStatus",
            pr.priority,
            pr.rollup as "rollup: RollupMode",
            pr.note,
            pr.delegatee_id,
            pr.delegated_permission as "delegated_permission: DelegatedPermission",
            pr.head_branch,
            pr.base_branch,
            pr.mergeable_state as "mergeable_state: MergeableState",
            pr.mergeable_state_is_stale,
            pr.created_at as "created_at: DateTime<Utc>",
            try_build.id AS "try_build_id?",
            try_build.repository AS "try_build_repository?: GithubRepoName",
            try_build.branch AS "try_build_branch?",
            try_build.commit_sha AS "try_build_commit_sha?",
            try_build.status AS "try_build_status?: BuildStatus",
            try_build.parent AS "try_build_parent?",
            try_build.created_at AS "try_build_created_at?: DateTime<Utc>",
            try_build.check_run_id AS "try_build_check_run_id?",
            try_build.kind AS "try_build_kind?: BuildKind",
            try_build.duration AS "try_build_duration?: DbDuration",
            try_build.pr_number AS "try_build_pr_number?: PullRequestNumber",
            auto_build.id AS "auto_build_id?",
            auto_build.repository AS "auto_build_repository?: GithubRepoName",
            auto_build.branch AS "auto_build_branch?",
            auto_build.commit_sha AS "auto_build_commit_sha?",
            auto_build.status AS "auto_build_status?: BuildStatus",
            auto_build.parent AS "auto_build_parent?",
            auto_build.created_at AS "auto_build_created_at?: DateTime<Utc>",
            auto_build.check_run_id AS "auto_build_check_run_id?",
            auto_build.kind AS "auto_build_kind?: BuildKind",
            auto_build.duration AS "auto_build_duration?: DbDuration",
            auto_build.pr_number AS "auto_build_pr_number?: PullRequestNumber",
            unrolled_build.id AS "unrolled_build_id?",
            unrolled_build.repository AS "unrolled_build_repository?: GithubRepoName",
            unrolled_build.branch AS "unrolled_build_branch?",
            unrolled_build.commit_sha AS "unrolled_build_commit_sha?",
            unrolled_build.status AS "unrolled_build_status?: BuildStatus",
            unrolled_build.parent AS "unrolled_build_parent?",
            unrolled_build.created_at AS "unrolled_build_created_at?: DateTime<Utc>",
            unrolled_build.check_run_id AS "unrolled_build_check_run_id?",
            unrolled_build.kind AS "unrolled_build_kind?: BuildKind",
            unrolled_build.duration AS "unrolled_build_duration?: DbDuration",
            unrolled_build.pr_number AS "unrolled_build_pr_number?: PullRequestNumber",
            rm.rollup AS rollup_id,
            rm.member,
            rm.rolled_up_sha,
            rm.rolled_up_merge_sha,
            rm.unroll_state AS "unroll_state: UnrollState",
            rm.position
        FROM pull_request as pr
        LEFT JOIN build AS try_build ON pr.try_build_id = try_build.id
        LEFT JOIN build AS auto_build ON pr.auto_build_id = auto_build.id
        LEFT JOIN build AS unrolled_build ON pr.unrolled_build_id = unrolled_build.id
        JOIN rollup_member AS rm ON pr.id = rm.member
        WHERE pr.repository = $1 AND
              -- These states are "active" - we need to do something about them
              rm.unroll_state IN ('Waiting', 'Pending', 'Finished')
            "#,
            repo as &GithubRepoName
        )
        .fetch_all(executor)
        .await?;
        rows.into_iter()
            .map(RollupMemberForUnrollingRow::into_model)
            .collect()
    })
    .await
}

pub(crate) async fn set_rollup_member_unrolled_state(
    executor: impl Executor<'_, Database = Db>,
    rollup_id: PrimaryKey,
    member_id: PrimaryKey,
    state: UnrollState,
) -> anyhow::Result<()> {
    measure_db_query("set_rollup_member_unrolled_state", || async {
        sqlx::query!(
            r#"
        UPDATE rollup_member
        SET unroll_state = $1
        WHERE rollup = $2 AND member = $3
            "#,
            state as UnrollState,
            rollup_id,
            member_id,
        )
        .execute(executor)
        .await?;
        Ok(())
    })
    .await
}

pub(crate) async fn set_rollup_members_unrolled_state(
    executor: impl Executor<'_, Database = Db>,
    rollup_id: PrimaryKey,
    state: UnrollState,
) -> anyhow::Result<()> {
    measure_db_query("set_rollup_members_unrolled_state", || async {
        sqlx::query!(
            r#"
        UPDATE rollup_member
        SET unroll_state = $1
        WHERE rollup = $2
            "#,
            state as UnrollState,
            rollup_id
        )
        .execute(executor)
        .await?;
        Ok(())
    })
    .await
}

pub(crate) async fn find_rollups_for_member_pr(
    executor: impl Executor<'_, Database = Db>,
    rollup_id: PrimaryKey,
) -> anyhow::Result<Vec<PullRequestModel>> {
    measure_db_query("find_rollups_for_member_pr", || async {
        let prs = sqlx::query_as!(
            PullRequestRow,
            r#"
    SELECT
        pr.id,
        pr.repository as "repository: GithubRepoName",
        pr.number as "number: PullRequestNumber",
        pr.title,
        pr.author,
        pr.assignees as "assignees: Assignees",
        pr.approved_by,
        pr.approved_sha,
        pr.approval_tentative,
        pr.status as "status: PullRequestStatus",
        pr.priority,
        pr.rollup as "rollup: RollupMode",
        pr.note,
        pr.delegatee_id,
        pr.delegated_permission as "delegated_permission: DelegatedPermission",
        pr.head_branch,
        pr.base_branch,
        pr.mergeable_state as "mergeable_state: MergeableState",
        pr.mergeable_state_is_stale,
        pr.created_at as "created_at: DateTime<Utc>",
        try_build.id AS "try_build_id?",
        try_build.repository AS "try_build_repository?: GithubRepoName",
        try_build.branch AS "try_build_branch?",
        try_build.commit_sha AS "try_build_commit_sha?",
        try_build.status AS "try_build_status?: BuildStatus",
        try_build.parent AS "try_build_parent?",
        try_build.created_at AS "try_build_created_at?: DateTime<Utc>",
        try_build.check_run_id AS "try_build_check_run_id?",
        try_build.kind AS "try_build_kind?: BuildKind",
        try_build.duration AS "try_build_duration?: DbDuration",
        try_build.pr_number AS "try_build_pr_number?: PullRequestNumber",
        auto_build.id AS "auto_build_id?",
        auto_build.repository AS "auto_build_repository?: GithubRepoName",
        auto_build.branch AS "auto_build_branch?",
        auto_build.commit_sha AS "auto_build_commit_sha?",
        auto_build.status AS "auto_build_status?: BuildStatus",
        auto_build.parent AS "auto_build_parent?",
        auto_build.created_at AS "auto_build_created_at?: DateTime<Utc>",
        auto_build.check_run_id AS "auto_build_check_run_id?",
        auto_build.kind AS "auto_build_kind?: BuildKind",
        auto_build.duration AS "auto_build_duration?: DbDuration",
        auto_build.pr_number AS "auto_build_pr_number?: PullRequestNumber",
        unrolled_build.id AS "unrolled_build_id?",
        unrolled_build.repository AS "unrolled_build_repository?: GithubRepoName",
        unrolled_build.branch AS "unrolled_build_branch?",
        unrolled_build.commit_sha AS "unrolled_build_commit_sha?",
        unrolled_build.status AS "unrolled_build_status?: BuildStatus",
        unrolled_build.parent AS "unrolled_build_parent?",
        unrolled_build.created_at AS "unrolled_build_created_at?: DateTime<Utc>",
        unrolled_build.check_run_id AS "unrolled_build_check_run_id?",
        unrolled_build.kind AS "unrolled_build_kind?: BuildKind",
        unrolled_build.duration AS "unrolled_build_duration?: DbDuration",
        unrolled_build.pr_number AS "unrolled_build_pr_number?: PullRequestNumber"
    FROM pull_request as pr
    LEFT JOIN build AS try_build ON pr.try_build_id = try_build.id
    LEFT JOIN build AS auto_build ON pr.auto_build_id = auto_build.id
    LEFT JOIN build AS unrolled_build ON pr.unrolled_build_id = unrolled_build.id
    WHERE pr.id IN (
        SELECT rollup
        FROM rollup_member
        WHERE member = $1
    )
    "#,
            rollup_id
        )
        .fetch_all(executor)
        .await?;
        prs.into_iter().map(PullRequestRow::into_model).collect()
    })
    .await
}

pub(crate) async fn get_last_n_successful_auto_builds(
    executor: impl Executor<'_, Database = Db>,
    repo: &GithubRepoName,
    n: u32,
) -> anyhow::Result<Vec<BuildModel>> {
    measure_db_query("get_last_n_successful_auto_builds", || async {
        let builds = sqlx::query_as!(
            BuildModel,
            r#"
        SELECT
            id,
            repository as "repository: GithubRepoName",
            pr_number as "pr_number: PullRequestNumber",
            branch,
            kind as "kind: BuildKind",
            commit_sha,
            status as "status: BuildStatus",
            parent,
            created_at as "created_at: DateTime<Utc>",
            check_run_id,
            duration as "duration: DbDuration"
        FROM build
        WHERE repository = $1 AND
            kind = 'auto' AND
            status = 'success'
        ORDER BY created_at DESC
        LIMIT $2
            "#,
            repo as &GithubRepoName,
            n as i32
        )
        .fetch_all(executor)
        .await?;
        Ok(builds)
    })
    .await
}

#[cfg(test)]
mod tests {
    use crate::bors::PullRequestStatus;
    use crate::database::operations::{
        set_stale_mergeability_status_by_base_branch, upsert_pull_request,
    };
    use crate::database::{MergeableState, UpsertPullRequestParams};
    use crate::github::{GithubRepoName, PullRequestNumber};
    use crate::database::DbPool;

    #[sqlx::test(migrator = "crate::MIGRATOR")]
    async fn upsert_pr_do_not_clear_mergeable_stale_flag(pool: DbPool) {
        let make_pr = |mergeable_state| UpsertPullRequestParams {
            pr_number: PullRequestNumber(1),
            title: "".to_string(),
            author: "".to_string(),
            assignees: vec![],
            head_branch: "".to_string(),
            base_branch: "base".to_string(),
            mergeable_state,
            status: PullRequestStatus::Open,
        };

        let repo = GithubRepoName::new("foo", "bar");
        // Create the PR, which should set the state
        let pr = upsert_pull_request(&pool, &repo, &make_pr(MergeableState::Mergeable))
            .await
            .unwrap();
        assert_eq!(pr.mergeable_state, MergeableState::Mergeable);
        assert!(!pr.mergeable_state_is_stale);

        // Now set the staleness flag
        set_stale_mergeability_status_by_base_branch(&pool, &repo, "base")
            .await
            .unwrap();

        // Now set the mergeability status again - this should not clear the staleness flag!
        let pr = upsert_pull_request(&pool, &repo, &make_pr(MergeableState::HasConflicts))
            .await
            .unwrap();
        // The status is not changed here!
        assert_eq!(pr.mergeable_state, MergeableState::Mergeable);
        // Nor the staleness flag
        assert!(pr.mergeable_state_is_stale);
    }
}
