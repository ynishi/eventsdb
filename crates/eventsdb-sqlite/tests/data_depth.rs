//! What an append accepts, every read can return.
//!
//! `data` used to be accepted at any depth while the reads parsed it under
//! `serde_json`'s default limit, so one deep event could be stored, could not
//! be read back, and failed every read that reached it. These tests hold both
//! halves of the fix: a new event is refused before it is written, and a log
//! that already holds a deep one reads and moves like any other.

use std::path::Path;

use eventsdb_core::error::{Error, Result};
use eventsdb_core::event::{MAX_DATA_DEPTH, MAX_STORED_DATA_DEPTH};
use eventsdb_core::position::Recorded;
use eventsdb_core::{
    EventLog, EventStore, Expected, ExportedEvent, Filter, JsonLinesSink, LogSink, MemEventStore,
    Position,
};
use eventsdb_sqlite::{Guard, Plan, Projection, SqliteEventLog, Transaction};
use futures_util::StreamExt;
use serde_json::{json, Map, Value};

/// An event whose `data` is `depth` levels deep, `data` itself included.
fn event(depth: usize) -> Map<String, Value> {
    let data = (0..depth).fold(json!(1), |inner, _| json!({ "n": inner }));
    json!({ "kind": "nested", "data": data })
        .as_object()
        .unwrap()
        .clone()
}

fn sql_error(e: rusqlite::Error) -> Error {
    Error::storage(e.to_string())
}

/// Counts what it is shown.
struct Count;

impl Projection for Count {
    fn name(&self) -> &str {
        "count"
    }
    fn init(&mut self, tx: &Transaction<'_>) -> Result<()> {
        tx.execute_batch("CREATE TABLE IF NOT EXISTS counted (position INTEGER)")
            .map_err(sql_error)
    }
    fn reset(&mut self, tx: &Transaction<'_>) -> Result<()> {
        tx.execute_batch("DELETE FROM counted").map_err(sql_error)
    }
    fn apply(&mut self, tx: &Transaction<'_>, event: &Recorded) -> Result<()> {
        tx.execute(
            "INSERT INTO counted VALUES (?1)",
            [event.position.get() as i64],
        )
        .map(|_| ())
        .map_err(sql_error)
    }
}

/// A closed log holding three events, the middle one `depth` levels deep and
/// put there the way an older version would have left it.
async fn older_log(path: &Path, depth: usize) {
    let log = SqliteEventLog::open(path).await.unwrap();
    log.stream_handle("s")
        .append_many(vec![event(1), event(1), event(1)])
        .await
        .unwrap();
    log.close().await.unwrap();

    // The trigger refuses an update, from this connection too, so the row is
    // replaced rather than changed.
    let data = format!("{}1{}", "{\"n\":".repeat(depth), "}".repeat(depth));
    let conn = rusqlite::Connection::open(path).unwrap();
    conn.execute("DELETE FROM events WHERE position = 2", [])
        .unwrap();
    conn.execute(
        "INSERT INTO events (position, stream, seq, epoch_ms, kind, schema_version, meta, data) \
         VALUES (2, 's', 2, 1, 'nested', 1, '{}', ?1)",
        [data],
    )
    .unwrap();
}

#[tokio::test]
async fn every_append_refuses_data_past_the_limit_and_leaves_no_trace() {
    let log = SqliteEventLog::open_in_memory().await.unwrap();
    let mut s = log.stream_handle("s");
    let deep = || event(MAX_DATA_DEPTH + 1);

    let refusals = [
        s.append(deep()).await.map(|_| ()),
        s.append_many(vec![event(1), deep()]).await.map(|_| ()),
        s.append_if(None, Box::new(move |_| Some(deep())))
            .await
            .map(|_| ()),
        s.append_at(1, event(MAX_DATA_DEPTH + 1)).await.map(|_| ()),
        s.append_expecting(Expected::Unwritten, event(MAX_DATA_DEPTH + 1))
            .await
            .map(|_| ()),
        s.detach_append(event(MAX_DATA_DEPTH + 1)),
        log.with_transaction(|tx| tx.append("s", event(MAX_DATA_DEPTH + 1)).map(|_| ()))
            .await,
        log.with_transaction(|tx| {
            tx.append_many("s", vec![event(1), event(MAX_DATA_DEPTH + 1)])
                .map(|_| ())
        })
        .await,
    ];
    for (index, refused) in refusals.into_iter().enumerate() {
        assert!(
            matches!(refused, Err(Error::Validation(_))),
            "append {index}: {refused:?}"
        );
    }

    let first = s.append(event(1)).await.unwrap();
    assert_eq!(first.seq, 1, "no refusal consumed a sequence number");
    assert_eq!(first.position, Some(Position::new(1)));

    // The two shipped backends agree on what an event is.
    let mut mem = MemEventStore::new("s");
    assert!(mem.append(event(MAX_DATA_DEPTH)).await.is_ok());
    assert!(mem.append(event(MAX_DATA_DEPTH + 1)).await.is_err());
}

/// The limit is where it is because of the last step here: the archived line
/// is parsed with `serde_json` as it comes.
#[tokio::test]
async fn the_deepest_accepted_event_reads_projects_and_archives() {
    let log = SqliteEventLog::open_in_memory().await.unwrap();
    let written = event(MAX_DATA_DEPTH);
    log.stream_handle("s")
        .append(written.clone())
        .await
        .unwrap();

    let read = log
        .read_all(Position::BEGINNING, &Filter::all(), 10)
        .await
        .unwrap();
    assert_eq!(read[0].event["data"], written["data"]);

    let mut runner = log.runner_now(Count);
    runner.init().await.unwrap();
    assert_eq!(runner.catch_up().await.unwrap(), 1);

    let mut sink = JsonLinesSink::new(Vec::new());
    log.archive_then_retain(Plan::Before(Position::new(1)), &mut sink, 10)
        .await
        .unwrap();
    let line = String::from_utf8(sink.into_inner()).unwrap();
    let record = ExportedEvent::from_json(serde_json::from_str(line.trim()).unwrap()).unwrap();

    let restored = SqliteEventLog::open_in_memory().await.unwrap();
    assert!(
        restored
            .import(vec![record])
            .await
            .unwrap()
            .reproduced_coordinates
    );
    let back = restored.stream_handle("s").read(0, 10).await.unwrap();
    assert_eq!(back[0]["data"], written["data"]);
}

#[tokio::test]
async fn a_deep_event_from_an_older_log_reads_folds_and_moves() {
    let dir = tempfile::tempdir().unwrap();
    for depth in [128, MAX_STORED_DATA_DEPTH] {
        let path = dir.path().join(format!("{depth}.db"));
        older_log(&path, depth).await;
        let log = SqliteEventLog::open(&path).await.unwrap();

        let read = log
            .read_all(Position::BEGINNING, &Filter::all(), 10)
            .await
            .unwrap();
        assert_eq!(read.len(), 3, "depth {depth}");
        assert_eq!(read[1].event["data"], event(depth)["data"]);

        let followed: Vec<_> = log
            .subscribe(Position::BEGINNING, Filter::all())
            .unwrap()
            .take(3)
            .map(|event| event.unwrap().position.get())
            .collect()
            .await;
        assert_eq!(followed, [1, 2, 3]);

        let mut runner = log.runner_now(Count);
        runner.init().await.unwrap();
        assert_eq!(runner.catch_up().await.unwrap(), 3);

        let mut s = log.stream_handle("s");
        let folded = s
            .append_if(
                None,
                Box::new(|seen| {
                    assert_eq!(seen.len(), 3);
                    None
                }),
            )
            .await;
        assert!(folded.unwrap().is_none());

        // Its owner can still leave with it.
        let target = SqliteEventLog::open_in_memory().await.unwrap();
        let mut sink = LogSink::new(&target);
        let report = log
            .archive_then_retain(Plan::Before(Position::new(3)), &mut sink, 10)
            .await
            .unwrap();
        assert_eq!(report.removed, 3);
        assert!(sink.reproduced_coordinates());
        let moved = target.stream_handle("s").read(2, 1).await.unwrap();
        assert_eq!(moved[0]["data"], event(depth)["data"]);
    }
}

/// Past the stored limit there is no safe parse, so the read is an error and
/// not an overflowed stack, and retention is the way past the event.
#[tokio::test]
async fn an_event_past_the_stored_limit_is_an_error_and_can_be_removed() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("very-deep.db");
    older_log(&path, 100_000).await;
    let log = SqliteEventLog::open(&path).await.unwrap();

    let error = log
        .read_all(Position::BEGINNING, &Filter::all(), 10)
        .await
        .unwrap_err();
    assert!(error.is_corruption(), "{error}");
    assert!(error.to_string().contains("position 2"), "{error}");

    log.retain(Plan::Before(Position::new(2)), Guard::Force)
        .await
        .unwrap();
    let left = log
        .read_all(Position::BEGINNING, &Filter::all(), 10)
        .await
        .unwrap();
    assert_eq!(left.len(), 1);
}
