//! 🔴 0.18.8 regression — a row deleted before the process left came back
//! from `query_timestamp_range` after the reopen.
//!
//! A `DELETE` writes its WAL record under the row's composite key — the table
//! id above the row id — where an `INSERT` writes the row id. Replay cut the
//! key down for the table but handed it to the timestamp index as it was:
//! the entry of the deleted row was never removed, and the index answered
//! with the id of a row that is gone.
//!
//! The session is the CLI's: the engine itself, dropped at the end — no
//! checkpoint, the log is what the next open replays. A log written before
//! the native record format (bincode records, every `DELETE` under the
//! composite key) is read by the same loop; the second test frames such a
//! record by hand.

use motedb::sql::{Lexer, Parser, QueryExecutor};
use motedb::storage::{Checksum, ChecksumType};
use motedb::txn::{WALManager, WALRecord};
use motedb::types::{Timestamp, Value};
use motedb::{MoteDB, QueryResult};
use std::io::Write;
use std::path::Path;
use std::sync::Arc;

fn us(i: i64) -> i64 {
    1_700_000_000_000_000 + i * 1_000_000
}

struct Session {
    db: Arc<MoteDB>,
    executor: QueryExecutor,
}

impl Session {
    fn start(path: &Path, create: bool) -> Self {
        let db = Arc::new(
            if create {
                MoteDB::create(path)
            } else {
                MoteDB::open(path)
            }
            .unwrap(),
        );
        let executor = QueryExecutor::new(db.clone());
        Self { db, executor }
    }

    fn run(&self, sql: &str) -> QueryResult {
        let mut lexer = Lexer::new(sql);
        let tokens = lexer.tokenize().unwrap();
        let mut parser = Parser::new(tokens);
        let statement = parser.parse().unwrap();
        self.executor
            .execute_streaming(statement)
            .unwrap()
            .materialize()
            .unwrap()
    }

    fn range(&self) -> Vec<u64> {
        self.db.query_timestamp_range(us(0), us(9)).unwrap()
    }
}

fn write(session: &Session) {
    session.run("CREATE TABLE ev (id INT PRIMARY KEY, ts TIMESTAMP, v INT)");
    for i in 1..=6 {
        session
            .db
            .insert_row_to_table(
                "ev",
                vec![
                    Value::Integer(i),
                    Value::Timestamp(Timestamp::from_micros(us(i - 1))),
                    Value::Integer(i * 10),
                ],
            )
            .unwrap();
    }
}

#[test]
fn a_deleted_row_leaves_the_timestamp_index_at_replay_too() {
    for (statement, gone) in [
        ("DELETE FROM ev WHERE id = 4", 4u64),
        ("DELETE FROM ev WHERE id IN (1, 6)", 1),
        ("UPDATE ev SET v = 99 WHERE id = 3", 0),
    ] {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("ev.mote");
        let live = {
            let session = Session::start(&path, true);
            write(&session);
            session.run(statement);
            let live = session.range();
            drop(session);
            live
        };
        let reopened = Session::start(&path, false);
        assert_eq!(reopened.range(), live, "{statement}: after the reopen");
        assert!(
            gone == 0 || !reopened.range().contains(&gone),
            "{statement}: the deleted row is still in the timestamp index"
        );
        assert_eq!(
            reopened.range().len(),
            6 - usize::from(gone == 4) - 2 * usize::from(gone == 1)
        );
        // The index agrees with what the table holds.
        assert_eq!(reopened.range(), table_ids(&reopened), "{statement}");
    }
}

fn table_ids(session: &Session) -> Vec<u64> {
    match session.run("SELECT id FROM ev ORDER BY id") {
        QueryResult::Select { rows, .. } => rows
            .iter()
            .map(|r| match &r[0] {
                Value::Integer(i) => *i as u64,
                v => panic!("not an integer: {v:?}"),
            })
            .collect(),
        _ => panic!("no rows"),
    }
}

/// A `DELETE` record the way a version before the native log format wrote
/// it — bincode, the row named by its composite key — in the log's frame
/// `[u32 total][u64 lsn][u32 crc32c][u32 record_len][record]`. The row is
/// `(id, ts, id * 10)` as `write` inserts it.
fn legacy_delete_frame(table: &str, composite: u64, partition: u8, id: i64) -> Vec<u8> {
    fn u32le(v: u32) -> Vec<u8> {
        v.to_le_bytes().to_vec()
    }
    fn u64le(v: u64) -> Vec<u8> {
        v.to_le_bytes().to_vec()
    }
    let mut record = u32le(2); // `Delete` of the legacy record enum
    record.extend(u64le(table.len() as u64));
    record.extend(table.as_bytes());
    record.extend(u64le(composite));
    record.push(partition);
    record.extend(u64le(3));
    for (variant, value) in [(0u32, id), (9, us(id - 1)), (0, id * 10)] {
        // `Value::Integer` is variant 0, `Value::Timestamp` variant 9.
        record.extend(u32le(variant));
        record.extend(&value.to_le_bytes());
    }
    record.extend(u64le(0)); // timestamp
    record.extend(u64le(0)); // no transaction
                             // The frame's length counts four bytes more than it holds.
    let mut frame = u32le(20 + record.len() as u32);
    frame.extend(u64le(1 << 20)); // lsn
    frame.extend(u32le(Checksum::compute(ChecksumType::CRC32C, &record)));
    frame.extend(u32le(record.len() as u32));
    frame.extend(record);
    frame
}

#[test]
fn a_delete_in_a_log_written_before_the_native_format() {
    const PARTITIONS: u8 = 4;
    let dir = tempfile::TempDir::new().unwrap();
    let path = dir.path().join("ev.mote");
    {
        let session = Session::start(&path, true);
        write(&session);
        session.run("DELETE FROM ev WHERE id = 5");
    }
    let wal_dir = path.join("wal");
    let read_log = || {
        let manager = WALManager::open(&wal_dir, PARTITIONS).unwrap();
        let records: Vec<WALRecord> = manager.recover().unwrap().into_values().flatten().collect();
        manager.shutdown();
        records
    };
    // The table id comes off the DELETE this database wrote: the composite
    // key is the table id above the row id.
    let table_id = {
        let deletes: Vec<u64> = read_log()
            .into_iter()
            .filter_map(|r| match r {
                WALRecord::DeleteRaw { row_id, .. } | WALRecord::Delete { row_id, .. } => {
                    Some(row_id)
                }
                _ => None,
            })
            .collect();
        assert_eq!(deletes, vec![(1_u64 << 32) | 5]);
        deletes[0] >> 32
    };
    assert_ne!(
        table_id, 0,
        "with the table id 0 the composite key is the row id"
    );

    // Row 4 is deleted by a record of the old format, under the partition
    // of its composite key.
    let composite = (table_id << 32) | 4;
    let partition = (composite % u64::from(PARTITIONS)) as u8;
    let file = wal_dir.join(format!("partition_{partition}.wal"));
    std::fs::OpenOptions::new()
        .append(true)
        .open(&file)
        .unwrap()
        .write_all(&legacy_delete_frame("ev", composite, partition, 4))
        .unwrap();
    // The frame is well formed: the log reads it back as it was written.
    match read_log()
        .into_iter()
        .find(|r| matches!(r, WALRecord::Delete { .. }))
        .expect("the record of the old format must decode")
    {
        WALRecord::Delete {
            table_name,
            row_id,
            old_data,
            ..
        } => {
            assert_eq!(table_name, "ev");
            assert_eq!(row_id, composite);
            assert_eq!(old_data[1], Value::Timestamp(Timestamp::from_micros(us(3))));
        }
        _ => unreachable!(),
    }

    let reopened = Session::start(&path, false);
    assert_eq!(
        table_ids(&reopened),
        vec![1, 2, 3, 6],
        "the DELETE of the old format must reach the table"
    );
    assert_eq!(
        reopened.range(),
        vec![1, 2, 3, 6],
        "the DELETE of the old format must reach the timestamp index"
    );
}
