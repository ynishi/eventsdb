//! A float in an event stays the float that was written.
//!
//! The stored text was always exact and the parse of it was not, so a read
//! could answer with a different number, and a transfer wrote that number into
//! the next log. Compared by bits throughout: the difference was in the last
//! digits, where an approximate comparison would not see it.

use eventsdb_core::{
    EventLog, EventStore, ExportedEvent, Filter, JsonLinesSink, LogSink, MemEventStore, Position,
};
use eventsdb_sqlite::{Plan, SqliteEventLog};
use serde_json::{json, Map, Value};

/// Values an approximate parse changes, or is likely to.
const FLOATS: [f64; 5] = [
    985.6906946328695,
    0.1,
    -2.2250738585072014e-308,
    1.7976931348623157e308,
    9007199254740993.0,
];

fn event() -> Map<String, Value> {
    json!({ "kind": "measured", "meta": { "first": FLOATS[0] }, "data": { "values": FLOATS } })
        .as_object()
        .unwrap()
        .clone()
}

/// Every float of the event, `meta` included, as bits.
fn bits(event: &Map<String, Value>) -> Vec<u64> {
    let values = event["data"]["values"].as_array().unwrap();
    std::iter::once(&event["meta"]["first"])
        .chain(values)
        .map(|value| value.as_f64().unwrap().to_bits())
        .collect()
}

/// The JSON columns as text, which is what a transfer has to reproduce.
async fn stored(log: &SqliteEventLog) -> Vec<Map<String, Value>> {
    log.query("SELECT meta, data FROM events ORDER BY position", vec![])
        .await
        .unwrap()
}

#[tokio::test]
async fn a_read_answers_with_the_float_that_was_written() {
    let log = SqliteEventLog::open_in_memory().await.unwrap();
    let mut stream = log.stream_handle("s");
    stream.append(event()).await.unwrap();
    let read = stream.read(0, 1).await.unwrap();
    assert_eq!(bits(&read[0]), bits(&event()));

    // The backend that never writes text agrees.
    let mut mem = MemEventStore::new("s");
    mem.append(event()).await.unwrap();
    assert_eq!(read[0]["data"], mem.read(0, 1).await.unwrap()[0]["data"]);
}

#[tokio::test]
async fn a_transfer_stores_the_text_the_source_held() {
    let source = SqliteEventLog::open_in_memory().await.unwrap();
    source.stream_handle("s").append(event()).await.unwrap();
    let original = stored(&source).await;

    // By way of a file, one line at a time.
    let mut file = JsonLinesSink::new(Vec::new());
    let page = source
        .export(Position::BEGINNING, &Filter::all(), 10)
        .await
        .unwrap();
    eventsdb_core::Sink::write(&mut file, &page).await.unwrap();
    let records = String::from_utf8(file.into_inner())
        .unwrap()
        .lines()
        .map(|line| ExportedEvent::from_json_line(line).unwrap())
        .collect();
    let restored = SqliteEventLog::open_in_memory().await.unwrap();
    restored.import(records).await.unwrap();
    assert_eq!(stored(&restored).await, original);

    // And log to log, after which the source no longer has it.
    let target = SqliteEventLog::open_in_memory().await.unwrap();
    source
        .archive_then_retain(
            Plan::Before(Position::new(1)),
            &mut LogSink::new(&target),
            10,
        )
        .await
        .unwrap();
    assert_eq!(stored(&target).await, original);
}
