//! Inspect and manage Laravel for Rust's database-backed queues from code, the service behind a
//! queue admin screen: pending jobs, failed jobs and job batches, with retry, forget, flush and
//! delete. The framework's `queue:failed|retry|forget|flush` commands cover the terminal; this
//! crate gives the same operations as functions. Tables and connections come from
//! `config.queue` (the `jobs`, `failed_jobs` and `job_batches` tables of `laravel::queue::tables!()`).

use laravel::config::queue::{ConnectionConfig, DatabaseQueue, FailedJobs};
use laravel::db::{self, AnyConnection, Builder, col, values};
use laravel::time::Timestamp;
use serde_json::Value;

fn connection(name: Option<&str>) -> laravel::Result<AnyConnection> {
    match name {
        Some(name) => db::connection(name),
        None => db::default_connection(),
    }
}

/// The `database` queue connection named `name` (the default connection when `None`).
fn database_queue(name: Option<&str>) -> laravel::Result<DatabaseQueue> {
    let config = laravel::config::config();
    let name = name.unwrap_or(&config.queue.default);
    match config.queue.connections.get(name) {
        Some(ConnectionConfig::Database(queue)) => Ok(queue.clone()),
        Some(_) => Err(laravel::Error::msg(format!(
            "queue connection `{name}` isn't a database queue; use `queue:retry` for it"
        ))),
        None => Err(laravel::Error::msg(format!(
            "there's no queue connection `{name}`"
        ))),
    }
}

fn jobs(name: Option<&str>) -> laravel::Result<Builder> {
    let queue = database_queue(name)?;
    Ok(connection(queue.connection.as_deref())?.table(queue.table.as_str()))
}

fn failed_jobs() -> laravel::Result<Builder> {
    match &laravel::config::config().queue.failed {
        FailedJobs::Database(failed) => {
            Ok(connection(failed.connection.as_deref())?.table(failed.table.as_str()))
        }
        _ => Err(laravel::Error::msg(
            "failed jobs aren't kept; `config.queue.failed` is `FailedJobs::Discard`",
        )),
    }
}

fn batches() -> laravel::Result<Builder> {
    let batches = &laravel::config::config().queue.batches;
    Ok(connection(batches.connection.as_deref())?.table(batches.table.as_str()))
}

/// The name `queue:work` shows for a payload: its `display_name`, else its `job`.
fn display_name(payload: &str) -> String {
    serde_json::from_str::<Value>(payload)
        .ok()
        .and_then(|payload| {
            let name = payload.get("display_name").or_else(|| payload.get("job"))?;
            name.as_str().map(str::to_owned)
        })
        .unwrap_or_default()
}

/// A job waiting on (or reserved from) a `database` queue connection.
#[derive(Debug, Clone, PartialEq, db::FromRow)]
pub struct PendingJob {
    pub id: i64,
    pub queue: String,
    pub payload: String,
    pub attempts: i64,
    pub reserved_at: Option<Timestamp>,
    pub available_at: Timestamp,
    pub created_at: Timestamp,
}

impl PendingJob {
    /// The job's name, from its payload.
    #[must_use]
    pub fn display_name(&self) -> String {
        display_name(&self.payload)
    }

    /// Whether a worker holds it.
    #[must_use]
    pub fn is_reserved(&self) -> bool {
        self.reserved_at.is_some()
    }
}

/// A failed job. `job_id` is the ID `queue:retry` and `queue:forget` take.
#[derive(Debug, Clone, PartialEq, db::FromRow)]
pub struct FailedJob {
    pub id: i64,
    pub job_id: String,
    pub connection: String,
    pub queue: String,
    pub payload: String,
    pub error: String,
    pub failed_at: Timestamp,
}

impl FailedJob {
    /// The job's name, from its payload.
    #[must_use]
    pub fn display_name(&self) -> String {
        display_name(&self.payload)
    }
}

/// A job batch.
#[derive(Debug, Clone, PartialEq, db::FromRow)]
pub struct JobBatch {
    pub id: String,
    pub name: Option<String>,
    pub total_jobs: i64,
    pub pending_jobs: i64,
    pub failed_jobs: i64,
    pub created_at: Timestamp,
    pub cancelled_at: Option<Timestamp>,
    pub finished_at: Option<Timestamp>,
}

impl JobBatch {
    /// How many jobs ran, successfully or not.
    #[must_use]
    pub fn processed_jobs(&self) -> i64 {
        self.total_jobs - self.pending_jobs
    }

    /// Percent of the jobs processed, 0–100.
    #[must_use]
    pub fn progress(&self) -> i64 {
        if self.total_jobs > 0 {
            self.processed_jobs() * 100 / self.total_jobs
        } else {
            0
        }
    }
}

/// Jobs of the `database` queue connection `connection` (the default when `None`), oldest
/// first; only `queue`'s when given.
///
/// # Errors
///
/// When the connection isn't a database queue, or the query fails.
pub async fn pending(
    connection: Option<&str>,
    queue: Option<&str>,
) -> laravel::Result<Vec<PendingJob>> {
    let mut query = jobs(connection)?.select([
        "id",
        "queue",
        "payload",
        "attempts",
        "reserved_at",
        "available_at",
        "created_at",
    ]);
    if let Some(queue) = queue {
        query = query.filter(col("queue").eq(queue));
    }
    query.order_by("id").get().await
}

/// Delete a pending job. Returns whether it existed.
///
/// # Errors
///
/// When the connection isn't a database queue, or the delete fails.
pub async fn delete_pending(connection: Option<&str>, id: i64) -> laravel::Result<bool> {
    Ok(jobs(connection)?.filter(col("id").eq(id)).delete().await? > 0)
}

const FAILED_COLUMNS: [&str; 7] = [
    "id",
    "job_id",
    "connection",
    "queue",
    "payload",
    "error",
    "failed_at",
];

/// Failed jobs, most recent first.
///
/// # Errors
///
/// When failed jobs aren't kept, or the query fails.
pub async fn failed() -> laravel::Result<Vec<FailedJob>> {
    failed_jobs()?
        .select(FAILED_COLUMNS)
        .order_by(col("id").desc())
        .get()
        .await
}

/// The failed job `job_id`.
///
/// # Errors
///
/// When failed jobs aren't kept, or the query fails.
pub async fn find_failed(job_id: &str) -> laravel::Result<Option<FailedJob>> {
    failed_jobs()?
        .select(FAILED_COLUMNS)
        .filter(col("job_id").eq(job_id))
        .first()
        .await
}

/// Push failed jobs back to their queue, as `queue:retry` does, and forget them. Returns how many
/// were retried; an unknown ID is skipped. Only jobs that failed on a `database` connection can be
/// retried here: others return an error (run `queue:retry`).
///
/// # Errors
///
/// When failed jobs aren't kept, a job's connection isn't a database queue, or a query fails.
pub async fn retry(job_ids: &[&str]) -> laravel::Result<u64> {
    let mut retried = 0;
    for job_id in job_ids {
        let Some(job) = find_failed(job_id).await? else {
            continue;
        };
        requeue(&job).await?;
        retried += u64::from(forget(job_id).await?);
    }
    Ok(retried)
}

/// Retry every failed job, oldest first.
///
/// # Errors
///
/// As [`retry`].
pub async fn retry_all() -> laravel::Result<u64> {
    let jobs = failed().await?;
    let ids: Vec<&str> = jobs.iter().rev().map(|job| job.job_id.as_str()).collect();
    retry(&ids).await
}

/// The failed job's payload as just dispatched: a new `dispatched_at` and no deduplication ID.
async fn requeue(job: &FailedJob) -> laravel::Result<()> {
    let mut payload: Value = serde_json::from_str(&job.payload).map_err(|error| {
        laravel::Error::msg(format!(
            "failed job `{}` has an unreadable payload: {error}",
            job.job_id
        ))
    })?;
    if let Some(fields) = payload.as_object_mut() {
        fields.insert("dispatched_at".into(), Timestamp::now().as_second().into());
        fields.remove("deduplication_id");
    }
    let now = Timestamp::now();
    jobs(Some(&job.connection))?
        .insert(values! {
            queue: job.queue.as_str(),
            payload: payload.to_string(),
            attempts: 0,
            available_at: now,
            created_at: now,
        })
        .await?;
    Ok(())
}

/// Delete the failed job `job_id`. Returns whether it existed.
///
/// # Errors
///
/// When failed jobs aren't kept, or the delete fails.
pub async fn forget(job_id: &str) -> laravel::Result<bool> {
    Ok(failed_jobs()?
        .filter(col("job_id").eq(job_id))
        .delete()
        .await?
        > 0)
}

/// Delete every failed job, or only those that failed before `before`. Returns how many.
///
/// # Errors
///
/// When failed jobs aren't kept, or the delete fails.
pub async fn flush(before: Option<Timestamp>) -> laravel::Result<u64> {
    let mut query = failed_jobs()?;
    if let Some(before) = before {
        query = query.filter(col("failed_at").lt(before));
    }
    query.delete().await
}

/// Job batches, most recent first.
///
/// # Errors
///
/// When the query fails.
pub async fn job_batches() -> laravel::Result<Vec<JobBatch>> {
    batches()?
        .select([
            "id",
            "name",
            "total_jobs",
            "pending_jobs",
            "failed_jobs",
            "created_at",
            "cancelled_at",
            "finished_at",
        ])
        .order_by(col("created_at").desc())
        .get()
        .await
}
