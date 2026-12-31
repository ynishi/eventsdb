//! What the hatch refuses because the store's own promises rest on it.
//!
//! Two of them were promised and could be walked around. A reserved name was
//! refused where a table is created and not where one is renamed or is
//! virtual, and an append then landed in the shadow. And the transaction was
//! kept from the caller by the types, which say nothing about SQL text.

use eventsdb_core::error::{Error, Result};
use eventsdb_core::position::Recorded;
use eventsdb_core::{EventLog, EventStore, Filter, Position};
use eventsdb_sqlite::{OpenOptions, Projection, SqliteEventLog, Transaction};
use serde_json::{json, Map, Value};

fn event(kind: &str) -> Map<String, Value> {
    json!({ "kind": kind }).as_object().unwrap().clone()
}

fn sql_error(e: rusqlite::Error) -> Error {
    Error::storage(e.to_string())
}

async fn kinds(log: &SqliteEventLog) -> Vec<String> {
    log.read_all(Position::BEGINNING, &Filter::all(), 100)
        .await
        .unwrap()
        .iter()
        .map(|recorded| recorded.kind().to_string())
        .collect()
}

/// Run `sql` as the whole body of a hatch transaction.
async fn hatch(log: &SqliteEventLog, sql: &'static str) -> Result<()> {
    log.with_transaction(move |tx| tx.execute_batch(sql).map_err(sql_error))
        .await
}

const COLUMNS: &str = "position INTEGER PRIMARY KEY, stream TEXT, seq INTEGER, epoch_ms INTEGER, \
                       kind TEXT, schema_version INTEGER, meta TEXT, data TEXT";

/// SQLite tells the authorizer a rename's old name and not its new one, so a
/// table made under a free name could become `temp.events` and shadow the log.
#[tokio::test]
async fn a_temp_table_cannot_be_renamed_into_a_shadow_of_the_log() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("renamed.db");
    let log = SqliteEventLog::open(&path).await.unwrap();
    let mut s = log.stream_handle("s");
    s.append(event("first")).await.unwrap();

    log.with_transaction(|tx| {
        tx.execute_batch(&format!("CREATE TEMP TABLE mine ({COLUMNS})"))
            .map_err(sql_error)
    })
    .await
    .unwrap();
    let refused = hatch(&log, "ALTER TABLE temp.mine RENAME TO events").await;
    assert!(matches!(refused, Err(Error::Unsupported(_))), "{refused:?}");

    // What was at stake: an append that says `Ok` is in the file.
    let second = s.append(event("second")).await.unwrap();
    assert_eq!(second.position, Some(Position::new(2)));
    log.close().await.unwrap();
    let reopened = SqliteEventLog::open(&path).await.unwrap();
    assert_eq!(kinds(&reopened).await, ["first", "second"]);
}

/// A virtual table is created under an action of its own.
#[tokio::test]
async fn a_virtual_table_cannot_take_a_reserved_name() {
    let log = SqliteEventLog::open_in_memory().await.unwrap();
    for sql in [
        "CREATE VIRTUAL TABLE temp.events USING fts5(stream, kind)",
        "CREATE VIRTUAL TABLE temp.Checkpoints USING fts5(consumer)",
    ] {
        let refused = hatch(&log, sql).await;
        assert!(
            matches!(refused, Err(Error::Unsupported(_))),
            "{sql}: {refused:?}"
        );
    }
    log.stream_handle("s").append(event("a")).await.unwrap();
    assert_eq!(kinds(&log).await, ["a"]);

    // Under a name of your own it is yours.
    hatch(&log, "CREATE VIRTUAL TABLE search USING fts5(body)")
        .await
        .unwrap();
}

/// The refusal is for `temp`, where a rename can shadow. A read model that
/// changes shape is ordinary.
#[tokio::test]
async fn your_own_table_can_still_be_altered() {
    let log = SqliteEventLog::open_in_memory().await.unwrap();
    hatch(
        &log,
        "CREATE TABLE mine (a TEXT);
         ALTER TABLE mine ADD COLUMN b TEXT;
         ALTER TABLE mine RENAME COLUMN a TO c;
         INSERT INTO mine (c, b) VALUES ('x', 'y');",
    )
    .await
    .unwrap();
    let rows = log.query("SELECT c, b FROM mine", vec![]).await.unwrap();
    assert_eq!(rows.len(), 1);
}

#[tokio::test]
async fn a_raw_commit_cannot_split_a_hatch_transaction() {
    let log = SqliteEventLog::open_in_memory().await.unwrap();
    for sql in [
        "COMMIT; BEGIN",
        "END; BEGIN IMMEDIATE",
        "ROLLBACK; BEGIN",
        "BEGIN",
    ] {
        let refused: Result<()> = log
            .with_transaction(move |tx| {
                tx.append("s", event("a"))?;
                tx.execute_batch(sql).map_err(sql_error)
            })
            .await;
        assert!(
            matches!(refused, Err(Error::Unsupported(_))),
            "{sql}: {refused:?}"
        );
    }

    // Nor by a caller that ignores the refusal and fails for its own reason.
    let failed: Result<()> = log
        .with_transaction(|tx| {
            tx.append("s", event("a"))?;
            let _ = tx.execute_batch("COMMIT; BEGIN");
            Err(Error::validation("the caller changed its mind"))
        })
        .await;
    assert!(matches!(failed, Err(Error::Validation(_))), "{failed:?}");
    assert!(kinds(&log).await.is_empty(), "nothing was kept");

    // And the connection is left as it was found.
    let landed = log.stream_handle("s").append(event("b")).await.unwrap();
    assert_eq!((landed.seq, landed.position), (1, Some(Position::new(1))));
}

/// A panic unwinds through the rollback, which the guard has to let past.
#[tokio::test]
async fn a_panic_in_the_body_still_rolls_back() {
    let log = SqliteEventLog::open_in_memory().await.unwrap();
    let failed: Result<()> = log
        .with_transaction(|tx| {
            tx.append("s", event("a"))?;
            panic!("the body panicked");
        })
        .await;
    assert!(failed.is_err());
    log.stream_handle("s").append(event("b")).await.unwrap();
    assert_eq!(kinds(&log).await, ["b"]);
}

/// A savepoint nests inside the unit of work and cannot end it.
#[tokio::test]
async fn a_savepoint_inside_the_transaction_is_yours() {
    let log = SqliteEventLog::open_in_memory().await.unwrap();
    hatch(
        &log,
        "CREATE TABLE notes (v TEXT);
         INSERT INTO notes VALUES ('kept');
         SAVEPOINT attempt;
         INSERT INTO notes VALUES ('undone');
         ROLLBACK TO attempt;
         RELEASE attempt;",
    )
    .await
    .unwrap();
    let rows = log.query("SELECT v FROM notes", vec![]).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["v"], json!("kept"));
}

struct Splits;

impl Projection for Splits {
    fn name(&self) -> &str {
        "splits"
    }
    fn init(&mut self, tx: &Transaction<'_>) -> Result<()> {
        tx.execute_batch("CREATE TABLE IF NOT EXISTS folded (position INTEGER)")
            .map_err(sql_error)
    }
    fn reset(&mut self, tx: &Transaction<'_>) -> Result<()> {
        tx.execute_batch("DELETE FROM folded").map_err(sql_error)
    }
    fn apply(&mut self, tx: &Transaction<'_>, _: &Recorded) -> Result<()> {
        tx.execute_batch("INSERT INTO folded VALUES (1); COMMIT; BEGIN")
            .map_err(sql_error)
    }
}

/// Exactly-once is one transaction holding the fold and the cursor.
#[tokio::test]
async fn a_raw_commit_cannot_split_a_projection_batch() {
    let log = SqliteEventLog::open_in_memory().await.unwrap();
    log.stream_handle("s").append(event("a")).await.unwrap();

    let mut runner = log.runner_now(Splits);
    runner.init().await.unwrap();
    let refused = runner.run_once().await;
    assert!(matches!(refused, Err(Error::Unsupported(_))), "{refused:?}");

    let folded = log
        .query("SELECT position FROM folded", vec![])
        .await
        .unwrap();
    assert!(folded.is_empty(), "the fold went with the batch");
    assert_eq!(runner.position().await.unwrap(), Position::BEGINNING);
}

/// SQLite calls `BEGIN` read-only, and a reader connection is kept: a
/// transaction opened on one through `query` would hold the snapshot of that
/// moment for every read that drew the connection afterwards.
#[tokio::test]
async fn a_query_cannot_leave_a_transaction_open_on_a_reader() {
    let dir = tempfile::tempdir().unwrap();
    let log = SqliteEventLog::open_with(
        dir.path().join("readers.db"),
        OpenOptions::default().readers(1),
    )
    .await
    .unwrap();
    let mut s = log.stream_handle("s");
    s.append(event("a")).await.unwrap();

    for sql in ["BEGIN", "SAVEPOINT held", "COMMIT", "ROLLBACK"] {
        let by_log = log.query(sql, vec![]).await;
        assert!(
            matches!(by_log, Err(Error::Unsupported(_))),
            "{sql}: {by_log:?}"
        );
        let by_stream = s.query(sql, vec![]).await;
        assert!(
            matches!(by_stream, Err(Error::Unsupported(_))),
            "{sql}: {by_stream:?}"
        );
    }

    assert_eq!(kinds(&log).await, ["a"]);
    s.append(event("b")).await.unwrap();
    assert_eq!(
        kinds(&log).await,
        ["a", "b"],
        "a reader sees what committed"
    );
    assert_eq!(s.read(0, 10).await.unwrap().len(), 2);
}
