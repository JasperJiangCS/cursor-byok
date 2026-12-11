//! Initializes and configures SQLite storage.
use std::{str::FromStr, time::Duration};

use sqlx::{
    sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteSynchronous},
    Connection, SqlitePool,
};

use crate::Result;

use super::{migrations, writer::WriteCoordinator};

#[derive(Clone)]
pub struct Store {
    pub(crate) pool: SqlitePool,
    pub(crate) writes: WriteCoordinator,
}

impl Store {
    pub async fn connect(database_url: &str) -> Result<Self> {
        let options = SqliteConnectOptions::from_str(database_url)?
            .create_if_missing(true)
            .foreign_keys(true)
            .journal_mode(SqliteJournalMode::Wal)
            .synchronous(SqliteSynchronous::Full)
            .busy_timeout(Duration::from_secs(5));
        let database_path = options.get_filename().to_owned();
        let pool = pool_options()
            .max_connections(8)
            .connect_with(options)
            .await?;
        migrations::run(&pool, &database_path).await?;
        Ok(Self {
            pool,
            writes: WriteCoordinator::default(),
        })
    }

    pub fn pool(&self) -> &SqlitePool {
        &self.pool
    }
}

fn pool_options() -> SqlitePoolOptions {
    SqlitePoolOptions::new().before_acquire(|connection, _| {
        Box::pin(async move {
            // Releasing a connection flushes queued rollbacks. An automatic
            // SQLite rollback can still leave SQLx's transaction depth stale.
            if connection.is_in_transaction() {
                tracing::warn!("discarding SQLite connection with a tracked transaction");
                return Ok(false);
            }
            Ok(true)
        })
    })
}

pub fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn discards_connection_when_sqlite_rolled_back_but_sqlx_still_tracks_a_transaction() {
        let directory = tempfile::tempdir().unwrap();
        let options = SqliteConnectOptions::new()
            .filename(directory.path().join("transactions.sqlite"))
            .create_if_missing(true);
        let pool = pool_options()
            .max_connections(1)
            .connect_with(options)
            .await
            .unwrap();
        sqlx::raw_sql("CREATE TABLE items (id INTEGER PRIMARY KEY); INSERT INTO items VALUES (1);")
            .execute(&pool)
            .await
            .unwrap();
        let mut tx = pool.begin_with("BEGIN IMMEDIATE").await.unwrap();
        // SQLite rolls back the whole transaction for this conflict policy.
        assert!(sqlx::query("INSERT OR ROLLBACK INTO items VALUES (1)")
            .execute(&mut *tx)
            .await
            .unwrap_err()
            .as_database_error()
            .unwrap()
            .is_unique_violation());
        assert!(tx.rollback().await.is_err());

        let tx = pool.begin_with("BEGIN IMMEDIATE").await.unwrap();
        tx.commit().await.unwrap();
    }

    #[tokio::test]
    async fn dropping_an_in_flight_transaction_rolls_back_before_reuse() {
        let pool = pool_options()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        sqlx::query("CREATE TEMP TABLE items (id INTEGER PRIMARY KEY)")
            .execute(&pool)
            .await
            .unwrap();
        let (inserted, inserted_rx) = tokio::sync::oneshot::channel();
        let writer_pool = pool.clone();
        let writer = tokio::spawn(async move {
            let mut tx = writer_pool.begin_with("BEGIN IMMEDIATE").await.unwrap();
            sqlx::query("INSERT INTO items VALUES (1)")
                .execute(&mut *tx)
                .await
                .unwrap();
            inserted.send(()).unwrap();
            std::future::pending::<()>().await;
        });
        inserted_rx.await.unwrap();
        writer.abort();
        assert!(writer.await.unwrap_err().is_cancelled());
        let mut tx = pool.begin_with("BEGIN IMMEDIATE").await.unwrap();
        let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM items")
            .fetch_one(&mut *tx)
            .await
            .unwrap();
        assert_eq!(count, 0);
    }
}
