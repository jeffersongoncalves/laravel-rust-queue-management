![Laravel Rust Queue Management](banners/laravel-rust-queue-management.png)

# Laravel Rust Queue Management

[![Release](https://img.shields.io/github/v/release/jeffersongoncalves/laravel-rust-queue-management?style=flat-square)](https://github.com/jeffersongoncalves/laravel-rust-queue-management/releases)
[![Tests](https://img.shields.io/github/actions/workflow/status/jeffersongoncalves/laravel-rust-queue-management/tests.yml?branch=main&label=tests&style=flat-square)](https://github.com/jeffersongoncalves/laravel-rust-queue-management/actions/workflows/tests.yml)
[![License](https://img.shields.io/github/license/jeffersongoncalves/laravel-rust-queue-management?style=flat-square)](LICENSE.md)

Inspect and manage [Laravel for Rust](https://laravel.com/rust) queues from code, the service behind a queue admin screen: pending jobs, failed jobs and job batches, with retry, forget, flush and delete. The framework's `queue:failed`, `queue:retry`, `queue:forget` and `queue:flush` commands cover the terminal; this crate gives the same operations as functions.

Rust port of [jeffersongoncalves/laravel-queue-management](https://github.com/jeffersongoncalves/laravel-queue-management).

> Laravel for Rust is in beta (0.x). This crate follows it and may break with it until 1.0.

## Installation

```toml
[dependencies]
laravel-rust-queue-management = { git = "https://github.com/jeffersongoncalves/laravel-rust-queue-management" }
```

No provider to register. It reads the framework's own queue settings (`config.queue`): the `database` connections' `jobs` table, the failed jobs table and the batches table, the ones `laravel::queue::tables!()` creates. This crate adds no migration.

## Usage

```rust
use laravel_rust_queue_management as queues;

// Pending jobs of a database connection (None = the default one), optionally of one queue.
for job in queues::pending(None, Some("mail")).await? {
    println!("{} {} reserved={}", job.id, job.display_name(), job.is_reserved());
}
queues::delete_pending(None, 42).await?;

// Failed jobs, most recent first. `job_id` is the ID `queue:retry` takes.
let failed = queues::failed().await?;
queues::retry(&[&failed[0].job_id]).await?;   // push back to its queue, then forget it
queues::retry_all().await?;
queues::forget("9f1c...").await?;
queues::flush(None).await?;                    // or Some(timestamp): only older failures

// Batches with their progress.
for batch in queues::job_batches().await? {
    println!("{:?} {}%", batch.name, batch.progress());
}
```

## Errors

Every function returns `laravel::Result`. Besides query errors:

- `pending`, `delete_pending` and `retry` fail when the connection isn't a `database` queue. A job that failed on Redis or SQS can't be pushed back from here: run `queue:retry`, which goes through the connection's driver.
- The failed-job functions fail when `config.queue.failed` is `FailedJobs::Discard`.

Differences from the PHP package: no facade or singleton (free functions), failed jobs are addressed by their `job_id` (the PHP `uuid`), and `retry` writes the job back to the `jobs` table itself instead of calling Artisan, since Laravel for Rust has no way to run a command from code.

## Testing

```bash
cargo test
```

On Windows, run the database tests in Docker (`rust:1`); SQLite paths on `D:\` trip the test database.

## License

The MIT License (MIT). See [LICENSE](LICENSE.md).
