use std::time::Duration;

use laravel::config::Env;
use laravel::db::{self, values};
use laravel::testing::prelude::*;
use laravel::time::Timestamp;
use laravel_rust_queue_management::{
    delete_pending, failed, find_failed, flush, forget, job_batches, pending, retry, retry_all,
};

fn app() -> Application {
    Application::configure()
        .replace_env(Env::from_iter([
            ("APP_ENV", "testing"),
            ("DB_CONNECTION", "primary"),
            ("DATABASE_URL", "sqlite::memory:"),
            ("QUEUE_CONNECTION", "database"),
        ]))
        .refresh_database()
        .create()
}

/// The tables of `laravel::queue::tables!()`.
async fn tables() -> laravel::Result<()> {
    let connection = db::default_connection()?;
    connection
        .schema()
        .create("jobs", |table| {
            table.id();
            table.string("queue");
            table.long_text("payload");
            table.integer("attempts").default(0);
            table.timestamp("reserved_at").nullable();
            table.timestamp("available_at");
            table.timestamp("created_at");
        })
        .await?;
    connection
        .schema()
        .create("failed_jobs", |table| {
            table.id();
            table.string("job_id").length(36).unique();
            table.string("connection");
            table.string("queue");
            table.long_text("payload");
            table.long_text("error");
            table.timestamp("failed_at");
        })
        .await?;
    connection
        .schema()
        .create("job_batches", |table| {
            table.string("id").length(36).primary();
            table.string("name").nullable();
            table.integer("total_jobs");
            table.integer("pending_jobs");
            table.integer("failed_jobs");
            table.long_text("options");
            table.timestamp("created_at");
            table.timestamp("cancelled_at").nullable();
            table.timestamp("finished_at").nullable();
        })
        .await
}

fn payload(job: &str) -> String {
    format!(
        r#"{{"version":1,"id":"{job}","job":"app::jobs::SendInvoice","data":{{}},"dispatched_at":1,"deduplication_id":"x"}}"#
    )
}

async fn fail(job_id: &str, connection: &str, at: Timestamp) -> laravel::Result<()> {
    db::table("failed_jobs")
        .insert(values! {
            job_id: job_id,
            connection: connection,
            queue: "mail",
            payload: payload(job_id),
            error: "boom",
            failed_at: at,
        })
        .await?;
    Ok(())
}

#[tokio::test]
async fn lists_and_deletes_pending_jobs() {
    app()
        .scope(async || {
            tables().await?;
            let now = Timestamp::now();
            for queue in ["default", "mail"] {
                db::table("jobs")
                    .insert(values! { queue: queue, payload: payload(queue), attempts: 0, available_at: now, created_at: now })
                    .await?;
            }

            let jobs = pending(None, None).await?;
            assert_eq!(jobs.len(), 2);
            assert_eq!(jobs[0].display_name(), "app::jobs::SendInvoice");
            assert!(!jobs[0].is_reserved());
            assert_eq!(pending(None, Some("mail")).await?.len(), 1);

            assert!(delete_pending(None, jobs[0].id).await?);
            assert!(!delete_pending(None, jobs[0].id).await?);
            assert!(pending(Some("sync"), None).await.is_err(), "not a database queue");
            Ok::<(), laravel::Error>(())
        })
        .await
        .unwrap();
}

#[tokio::test]
async fn retries_forgets_and_flushes_failed_jobs() {
    app()
        .scope(async || {
            tables().await?;
            let now = Timestamp::now();
            fail("a", "database", now - Duration::from_secs(7200)).await?;
            fail("b", "database", now).await?;
            fail("c", "sync", now).await?;

            let jobs = failed().await?;
            let ids: Vec<&str> = jobs.iter().map(|job| job.job_id.as_str()).collect();
            assert_eq!(ids, ["c", "b", "a"], "most recent first");
            assert_eq!(jobs[0].display_name(), "app::jobs::SendInvoice");

            assert_eq!(retry(&["a", "missing"]).await?, 1);
            assert!(find_failed("a").await?.is_none());
            let requeued = pending(None, Some("mail")).await?;
            assert_eq!(requeued.len(), 1);
            let payload: serde_json::Value = serde_json::from_str(&requeued[0].payload)?;
            assert!(payload["dispatched_at"].as_i64() > Some(1));
            assert!(payload.get("deduplication_id").is_none());

            assert!(retry(&["c"]).await.is_err(), "sync isn't a database queue");
            assert!(forget("c").await?);
            assert!(!forget("c").await?);

            fail("d", "database", now - Duration::from_secs(7200)).await?;
            assert_eq!(
                flush(Some(now - Duration::from_secs(3600))).await?,
                1,
                "only d is old"
            );
            assert_eq!(retry_all().await?, 1);
            assert_eq!(flush(None).await?, 0);
            Ok::<(), laravel::Error>(())
        })
        .await
        .unwrap();
}

#[tokio::test]
async fn lists_batches_with_progress() {
    app()
        .scope(async || {
            tables().await?;
            db::table("job_batches")
                .insert(values! {
                    id: "batch-1",
                    name: Some("Import"),
                    total_jobs: 10,
                    pending_jobs: 4,
                    failed_jobs: 1,
                    options: "{}",
                    created_at: Timestamp::now(),
                    cancelled_at: None::<Timestamp>,
                    finished_at: None::<Timestamp>,
                })
                .await?;

            let batches = job_batches().await?;
            assert_eq!(batches.len(), 1);
            assert_eq!(
                (batches[0].processed_jobs(), batches[0].progress()),
                (6, 60)
            );
            Ok::<(), laravel::Error>(())
        })
        .await
        .unwrap();
}
