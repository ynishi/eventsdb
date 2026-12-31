//! Calls that answered, and answered something else than they were asked.
//!
//! Each of these returned `Ok` with the wrong rows, or `Ok` having done
//! nothing. The value that provokes it is at the edge of a range or a
//! spelling, which is why the tests name the values.

use eventsdb_core::error::Error;
use eventsdb_core::{
    EventLog, EventStore, ExportedEvent, Filter, JsonLinesSink, LogSink, MemEventStore, Position,
};
use eventsdb_sqlite::{Guard, OpenOptions, Plan, SqliteEventLog};
use serde_json::{json, Map, Value};

fn event(kind: &str) -> Map<String, Value> {
    json!({ "kind": kind }).as_object().unwrap().clone()
}

fn with_meta(key: &str, value: impl Into<Value>) -> Map<String, Value> {
    json!({ "kind": "k", "meta": { key: value.into() } })
        .as_object()
        .unwrap()
        .clone()
}

async fn matching(log: &SqliteEventLog, filter: Filter) -> Vec<u64> {
    log.read_all(Position::BEGINNING, &filter, 100)
        .await
        .unwrap()
        .iter()
        .map(|recorded| recorded.position.get())
        .collect()
}

/// The `sql` of every index `index_meta` made.
async fn meta_indices(log: &SqliteEventLog) -> Vec<String> {
    log.query(
        "SELECT sql FROM sqlite_master WHERE type = 'index' AND name LIKE 'events\\_meta\\_%' \
         ESCAPE '\\' ORDER BY name",
        vec![],
    )
    .await
    .unwrap()
    .into_iter()
    .map(|row| row["sql"].as_str().unwrap().to_string())
    .collect()
}

/// Two keys are two indices, whatever their names would have in common: index
/// names ignore case and a JSON key does not, and a key can spell what another
/// key's name is encoded to.
#[tokio::test]
async fn every_key_gets_an_index_of_its_own() {
    for keys in [
        ["tenant", "Tenant", "TENANT"],
        ["a.b", "x612e62", "a_b"],
        ["x612e62", "a.b", "A.b"],
        ["tenant_2", "Tenant", "tenant"],
    ] {
        let log = SqliteEventLog::open_in_memory().await.unwrap();
        for key in keys {
            log.index_meta(key).await.unwrap();
            log.index_meta(key).await.unwrap();
        }
        let made = meta_indices(&log).await;
        assert_eq!(made.len(), 3, "{keys:?}: {made:#?}");
        for key in keys {
            let on = format!(r#"json_extract(meta, '$."{key}"')"#);
            assert_eq!(
                made.iter().filter(|sql| sql.contains(&on)).count(),
                1,
                "{key}: {made:#?}"
            );
        }
    }
}

/// A backslash starts an escape in SQLite's path labels.
#[tokio::test]
async fn a_key_with_a_backslash_can_be_filtered_and_indexed() {
    let keys = [r"back\slash", r"a\b", r"a\u0041", r"\", r"trailing\", r"\\"];
    let log = SqliteEventLog::open_in_memory().await.unwrap();
    let mut s = log.stream_handle("s");
    for key in keys {
        s.append(with_meta(key, "v")).await.unwrap();
    }
    for indexed in [false, true] {
        for (at, key) in keys.iter().enumerate() {
            if indexed {
                log.index_meta(key).await.unwrap();
            }
            assert_eq!(
                matching(&log, Filter::all().meta(*key, "v")).await,
                [at as u64 + 1],
                "{key}, indexed: {indexed}"
            );
        }
    }
}

/// SQLite has no integer that wide, and the float it would be compared as is
/// equal to its neighbours'.
#[tokio::test]
async fn a_filter_value_past_i64_is_refused_rather_than_rounded() {
    let log = SqliteEventLog::open_in_memory().await.unwrap();
    let mut s = log.stream_handle("s");
    s.append(with_meta("id", u64::MAX - 1)).await.unwrap();
    s.append(with_meta("id", i64::MAX)).await.unwrap();
    s.append(with_meta("id", 1.5)).await.unwrap();

    for past in [u64::MAX, u64::MAX - 1, i64::MAX as u64 + 1] {
        let refused = log
            .read_all(Position::BEGINNING, &Filter::all().meta("id", past), 10)
            .await;
        assert!(
            matches!(refused, Err(Error::Validation(_))),
            "{past}: {refused:?}"
        );
    }
    assert_eq!(
        matching(&log, Filter::all().meta("id", i64::MAX)).await,
        [2]
    );
    assert_eq!(matching(&log, Filter::all().meta("id", 1.5)).await, [3]);
}

/// The column is an `i64`, so a later time is stored as a negative number. It
/// reads back as what it was, and it is not older than anything.
#[tokio::test]
async fn a_time_past_i64_is_not_the_oldest_in_the_log() {
    let log = SqliteEventLog::open_in_memory().await.unwrap();
    let mut s = log.stream_handle("s");
    s.append_at(u64::MAX, event("never")).await.unwrap();
    s.append_at(1, event("old")).await.unwrap();
    s.append_at(i64::MAX as u64, event("far")).await.unwrap();

    let report = log
        .retain(Plan::OlderThan(i64::MAX as u64), Guard::Force)
        .await
        .unwrap();
    assert_eq!(report.removed, 1);
    assert_eq!(report.highest_removed, Some(Position::new(2)));

    // And it still moves to another log as it is.
    let target = SqliteEventLog::open_in_memory().await.unwrap();
    log.archive_then_retain(
        Plan::Before(Position::new(3)),
        &mut LogSink::new(&target),
        10,
    )
    .await
    .unwrap();
    let moved = target.stream_handle("s").read(0, 10).await.unwrap();
    assert_eq!(moved[0]["epoch_ms"], json!(u64::MAX));
}

#[tokio::test]
async fn a_read_from_past_the_last_possible_seq_is_empty() {
    let log = SqliteEventLog::open_in_memory().await.unwrap();
    let mut s = log.stream_handle("s");
    s.append(event("a")).await.unwrap();
    let mut mem = MemEventStore::new("s");
    mem.append(event("a")).await.unwrap();

    for from in [2, i64::MAX as u64, i64::MAX as u64 + 1, u64::MAX] {
        assert!(s.read(from, 10).await.unwrap().is_empty(), "{from}");
        assert!(s
            .read_kinds(Some(&["a"]), from, 10)
            .await
            .unwrap()
            .is_empty());
        assert!(mem.read(from, 10).await.unwrap().is_empty(), "{from}");
        let inside = log
            .with_transaction(move |tx| tx.read("s", None, from, 10).map(|read| read.len()))
            .await
            .unwrap();
        assert_eq!(inside, 0, "{from}");
    }
}

/// Every spelling SQLite has for a database no other connection can see. A
/// reader opened on one would be a second, empty database.
#[tokio::test]
async fn a_private_database_is_read_on_the_connection_that_holds_it() {
    let mut seen = Vec::new();
    for path in [":memory:", "", "file::memory:", "file:named?mode=memory"] {
        for readers in [0, 2] {
            let log = SqliteEventLog::open_with(path, OpenOptions::default().readers(readers))
                .await
                .unwrap();
            log.stream_handle("s").append(event("a")).await.unwrap();
            assert_eq!(matching(&log, Filter::all()).await, [1], "{path:?}");
            // `database` is an identity, and no two of these are the same one.
            assert!(!seen.contains(&log.database().to_string()), "{path:?}");
            seen.push(log.database().to_string());
        }
    }
}

/// What an export writes, its reader takes.
#[tokio::test]
async fn an_event_on_the_unnamed_stream_comes_back_from_a_file() {
    let log = SqliteEventLog::open_in_memory().await.unwrap();
    log.stream_handle("").append(event("a")).await.unwrap();
    let mut sink = JsonLinesSink::new(Vec::new());
    log.archive_then_retain(Plan::Before(Position::new(1)), &mut sink, 10)
        .await
        .unwrap();

    let line = String::from_utf8(sink.into_inner()).unwrap();
    let record = ExportedEvent::from_json_line(line.trim_end()).unwrap();
    assert_eq!(record.stream, "");
    let restored = SqliteEventLog::open_in_memory().await.unwrap();
    restored.import(vec![record]).await.unwrap();
    assert_eq!(
        restored.stream_handle("").read(0, 10).await.unwrap().len(),
        1
    );

    for line in [r#"{"event":{}}"#, r#"{"stream":1,"event":{}}"#] {
        let refused = ExportedEvent::from_json_line(line);
        assert!(matches!(refused, Err(Error::Validation(_))), "{line}");
    }
}
