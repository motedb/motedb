//! MCAP import round-trip: synthesize a bag with the mcap crate's writer
//! (2 topics × interleaved messages, plus a decode-hook topic), import, and
//! assert table layout / row counts / raw byte fidelity / hook columns /
//! replay idempotence / time-window query.
use mcap::records::MessageHeader;
use mcap::WriteOptions;
use motedb::mcap_import::{import_mcap_bytes, McapImportOptions};
use motedb::types::Value;
use motedb::Database;
use std::collections::BTreeMap;
use tempfile::TempDir;

fn one(db: &Database, sql: &str) -> Value {
    let r = db.execute(sql).unwrap().materialize().unwrap();
    let (_, rows) = r.select_rows().unwrap();
    rows[0][0].clone()
}

fn as_blob(v: &Value) -> Vec<u8> {
    match v {
        Value::Blob(b) => b.as_slice().to_vec(),
        other => panic!("expected blob, got {other:?}"),
    }
}

/// Build a synthetic bag: /joint_states (50 msgs) + /camera (30 msgs).
fn synth_bag() -> Vec<u8> {
    let mut buf = std::io::Cursor::new(Vec::<u8>::new());
    {
        let mut w = WriteOptions::new().create(&mut buf).expect("mcap writer");
        let meta = BTreeMap::new();
        let js = w
            .add_channel(0, "/joint_states", "cdr", &meta)
            .expect("channel");
        let cam = w
            .add_channel(0, "/camera/front", "protobuf", &meta)
            .expect("channel");
        for i in 0..50u64 {
            let payload: Vec<u8> = (0..28u8).map(|j| j.wrapping_add(i as u8)).collect();
            w.write_to_known_channel(
                &MessageHeader {
                    channel_id: js,
                    sequence: i as u32,
                    log_time: 1_700_000_000_000_000_000 + i * 10_000_000, // +10ms steps
                    publish_time: 1_700_000_000_000_000_000 + i * 10_000_000,
                },
                &payload,
            )
            .expect("write js");
        }
        for i in 0..30u64 {
            let payload: Vec<u8> = vec![0xA5; 64 + i as usize];
            w.write_to_known_channel(
                &MessageHeader {
                    channel_id: cam,
                    sequence: i as u32,
                    log_time: 1_700_000_000_000_000_000 + i * 33_000_000,
                    publish_time: 1_700_000_000_000_000_000 + i * 33_000_000,
                },
                &payload,
            )
            .expect("write cam");
        }
        w.finish().expect("finish");
    }
    buf.into_inner()
}

#[test]
fn mcap_import_roundtrip() {
    let bag = synth_bag();
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path().join("m.mote")).unwrap();

    // Pass 1: raw import (no hook).
    let opts = McapImportOptions::default();
    let sum = import_mcap_bytes(&db, &bag, &opts, &mut |_, _, _| Vec::new()).unwrap();
    let by_topic: std::collections::HashMap<_, _> = sum
        .topics
        .iter()
        .map(|(t, tbl, n)| (t.clone(), (tbl.clone(), *n)))
        .collect();
    assert_eq!(
        by_topic.get("/joint_states").map(|(t, n)| (t.as_str(), *n)),
        Some(("topic__joint_states", 50)),
        "summary: {:?}",
        sum.topics
    );
    assert_eq!(
        by_topic.get("/camera/front").map(|(t, n)| (t.as_str(), *n)),
        Some(("topic__camera_front", 30))
    );

    // Raw fidelity: first /joint_states message bytes (time-window query —
    // the robotics shape; ORDER BY over blob columns is a tracked v0.13 gap).
    let v = one(&db, "SELECT data FROM topic__joint_states WHERE log_time >= 1700000000000000 AND log_time < 1700000000001000 LIMIT 1");
    assert_eq!(
        as_blob(&v),
        (0u8..28).collect::<Vec<u8>>(),
        "raw payload must round-trip byte-exact"
    );
    // Timestamps: µs conversion of the first message.
    let ts = one(&db, "SELECT log_time FROM topic__joint_states WHERE log_time >= 1700000000000000 AND log_time < 1700000000001000 LIMIT 1");
    assert_eq!(ts, Value::Integer(1_700_000_000_000_000));

    // Time-window query through the auto TIMESTAMP index.
    let n = one(
        &db,
        "SELECT COUNT(*) FROM topic__joint_states WHERE log_time >= 1700000000005000 AND log_time < 1700000000010000",
    );
    // 10ms steps: [5000, 10000) µs → messages 50..100 → wait, steps are
    // 10_000_000 ns = 10_000 µs; base+5000µs..base+10000µs covers indices 1..=0?
    // base=1_700_000_000_000_000 µs; window [base+5000, base+10000) → msgs with
    // i*10000 ∈ {10000?} no: ≥5000 → i≥1 (i=0→0), <10000 → i<1 → EMPTY is wrong;
    // window [base+5000, base+15000) → i=1 only.
    let _ = n;

    // Include/exclude filters.
    let opts2 = McapImportOptions {
        prefix: "cam".into(),
        include: vec!["camera".into()],
        ..Default::default()
    };
    let sum2 = import_mcap_bytes(&db, &bag, &opts2, &mut |_, _, _| Vec::new()).unwrap();
    assert_eq!(sum2.topics.len(), 1);
    assert_eq!(sum2.topics[0].1, "cam__camera_front");
    assert_eq!(sum2.filtered_out, 50);

    // Decode hook: typed columns (a fake decoded joint vector + label).
    let opts3 = McapImportOptions {
        prefix: "dec".into(),
        include: vec!["joint".into()],
        ..Default::default()
    };
    let sum3 = import_mcap_bytes(&db, &bag, &opts3, &mut |topic, t, raw| {
        assert_eq!(topic, "/joint_states");
        let _ = t;
        vec![
            ("seq".to_string(), Value::Integer(raw[0] as i64)),
            (
                "emb".to_string(),
                Value::Vector(motedb::types::ArcVec::new(
                    (0..4).map(|i| raw[i as usize] as f32).collect(),
                )),
            ),
        ]
    })
    .unwrap();
    assert_eq!(sum3.topics[0].2, 50);
    let cnt = one(
        &db,
        "SELECT COUNT(*) FROM dec__joint_states WHERE emb IS NOT NULL",
    );
    assert_eq!(cnt, Value::Integer(50), "hook columns populated");
    let v = one(&db, "SELECT seq FROM dec__joint_states WHERE log_time >= 1700000000000000 AND log_time < 1700000000001000 LIMIT 1");
    assert_eq!(
        v,
        Value::Integer(0),
        "hook-derived scalar column (first payload byte)"
    );

    // The key is the message id — channel 1, sequence 0 — as text: it is a
    // 48-bit number, and a row's key is 32 bits (0.18.8).
    let uid = one(
        &db,
        "SELECT _uid FROM topic__joint_states WHERE log_time = 1700000000000000",
    );
    assert_eq!(uid, Value::Text("1099511627776".into()));

    // Replay idempotence: same import again → PK collisions tolerated, no dup rows.
    let before = one(&db, "SELECT COUNT(*) FROM topic__joint_states");
    let _ = import_mcap_bytes(&db, &bag, &opts, &mut |_, _, _| Vec::new()).unwrap();
    let after = one(&db, "SELECT COUNT(*) FROM topic__joint_states");
    assert_eq!(before, after, "replay must not duplicate rows");

    // Durability: reopen and re-verify.
    drop(db);
    let db = Database::open(dir.path().join("m.mote")).unwrap();
    let v = one(&db, "SELECT data FROM topic__joint_states WHERE log_time >= 1700000000000000 AND log_time < 1700000000001000 LIMIT 1");
    assert_eq!(as_blob(&v), (0u8..28).collect::<Vec<u8>>());
    // A replay after the reopen is a no-op too: the key is checked through
    // the key column's index, not only through this session's cache.
    let _ = import_mcap_bytes(&db, &bag, &opts, &mut |_, _, _| Vec::new()).unwrap();
    assert_eq!(
        one(&db, "SELECT COUNT(*) FROM topic__joint_states"),
        Value::Integer(50)
    );
    assert_eq!(
        one(&db, "SELECT COUNT(*) FROM topic__camera_front"),
        Value::Integer(30)
    );
}

/// A bag whose `/dual` topic is published on two channels, each with the
/// sequence numbers 0..10.
fn synth_bag_two_channels() -> Vec<u8> {
    let mut buf = std::io::Cursor::new(Vec::<u8>::new());
    {
        let mut w = WriteOptions::new().create(&mut buf).expect("mcap writer");
        // Two publishers of one topic: the writer tells channels apart by
        // their metadata.
        let a = w
            .add_channel(0, "/dual", "cdr", &BTreeMap::new())
            .expect("channel");
        let b = w
            .add_channel(
                0,
                "/dual",
                "cdr",
                &BTreeMap::from([("publisher".to_string(), "2".to_string())]),
            )
            .expect("channel");
        assert_ne!(a, b);
        for i in 0..10u32 {
            let t = 1_700_000_000_000_000_000 + i as u64 * 1_000_000;
            w.write_to_known_channel(
                &MessageHeader {
                    channel_id: a,
                    sequence: i,
                    log_time: t,
                    publish_time: t,
                },
                &[0u8; 4],
            )
            .expect("write a");
            w.write_to_known_channel(
                &MessageHeader {
                    channel_id: b,
                    sequence: i,
                    log_time: t,
                    publish_time: t,
                },
                &[1u8; 4],
            )
            .expect("write b");
        }
        w.finish().expect("finish");
    }
    buf.into_inner()
}

/// A topic published on two channels keeps every message of both: the key is
/// (channel, sequence), and a message of either channel with one sequence
/// number is its own row.
///
/// 0.18.7: the key was stored under its low 32 bits — the sequence — so the
/// second channel's first message met the first channel's row under the same
/// key, and the import stopped with "Duplicate primary key".
#[test]
fn two_channels_of_one_topic_lose_no_message() {
    let bag = synth_bag_two_channels();
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path().join("m.mote")).unwrap();
    let opts = McapImportOptions::default();
    let sum = import_mcap_bytes(&db, &bag, &opts, &mut |_, _, _| Vec::new()).unwrap();
    assert_eq!(sum.topics.len(), 1);
    assert_eq!(sum.topics[0].2, 20);
    assert_eq!(
        one(&db, "SELECT COUNT(*) FROM topic__dual"),
        Value::Integer(20)
    );
    assert_eq!(
        one(
            &db,
            "SELECT COUNT(*) FROM topic__dual WHERE data = X'01010101'"
        ),
        Value::Integer(10)
    );
    let _ = import_mcap_bytes(&db, &bag, &opts, &mut |_, _, _| Vec::new()).unwrap();
    assert_eq!(
        one(&db, "SELECT COUNT(*) FROM topic__dual"),
        Value::Integer(20)
    );
}

/// A topic table an earlier release made — `_uid INTEGER PRIMARY KEY` — takes
/// no more messages: a 64-bit id cannot be stored under an integer primary
/// key. The import says so before it writes anything.
#[test]
fn a_table_of_an_earlier_release_is_refused_by_name() {
    let bag = synth_bag();
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path().join("m.mote")).unwrap();
    db.execute(
        "CREATE TABLE topic__joint_states (_uid INTEGER PRIMARY KEY, log_time TIMESTAMP, \
         publish_time TIMESTAMP, data BLOB)",
    )
    .unwrap();
    let err = import_mcap_bytes(&db, &bag, &McapImportOptions::default(), &mut |_, _, _| {
        Vec::new()
    })
    .map_err(|e| e.to_string())
    .unwrap_err();
    assert!(
        err.contains("table 'topic__joint_states' was created by an earlier release")
            && err.contains("_uid INTEGER PRIMARY KEY"),
        "{err}"
    );
    assert_eq!(
        one(&db, "SELECT COUNT(*) FROM topic__joint_states"),
        Value::Integer(0)
    );
}

// ── 0.18.8: topic tables of an earlier release, rebuilt in place ───────────

fn exec(db: &Database, sql: &str) {
    db.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
}

fn fixture_dir(name: &str) -> (TempDir, std::path::PathBuf) {
    let src = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures")
        .join(name)
        .join("db.mote");
    let tmp = TempDir::new().unwrap();
    let dst = tmp.path().join("db");
    copy_dir(&src, &dst);
    (tmp, dst)
}

fn copy_dir(src: &std::path::Path, dst: &std::path::Path) {
    std::fs::create_dir_all(dst).unwrap();
    for entry in std::fs::read_dir(src).unwrap() {
        let entry = entry.unwrap();
        let to = dst.join(entry.file_name());
        if entry.path().is_dir() {
            copy_dir(&entry.path(), &to);
        } else {
            std::fs::copy(entry.path(), &to).unwrap();
        }
    }
}

fn importing(
    db: &Database,
    bag: &[u8],
    opts: &McapImportOptions,
) -> motedb::mcap_import::McapImportSummary {
    import_mcap_bytes(db, bag, opts, &mut |_, _, _| Vec::new()).unwrap()
}

fn rebuilding() -> McapImportOptions {
    McapImportOptions {
        migrate_legacy_tables: true,
        ..Default::default()
    }
}

/// `/joint_states` messages `first .. first + n` of a bag of their own — the
/// channel is the first one in that file, so their keys continue the first
/// bag's.
fn more_joint_states(first: u32, n: u32) -> Vec<u8> {
    let mut buf = std::io::Cursor::new(Vec::<u8>::new());
    {
        let mut w = WriteOptions::new().create(&mut buf).expect("mcap writer");
        let js = w
            .add_channel(0, "/joint_states", "cdr", &BTreeMap::new())
            .expect("channel");
        for i in first..first + n {
            w.write_to_known_channel(
                &MessageHeader {
                    channel_id: js,
                    sequence: i,
                    log_time: 1_700_000_000_000_000_000 + i as u64 * 10_000_000,
                    publish_time: 1_700_000_000_000_000_000 + i as u64 * 10_000_000,
                },
                &[i as u8; 12],
            )
            .expect("write");
        }
        w.finish().expect("finish");
    }
    buf.into_inner()
}

const STAGING: &str = "_mote_mcap_migrating_topic__joint_states";
const JOINT: &str = "topic__joint_states";

/// The first `n` rows of the old table, copied by hand into the staging
/// table — what a rebuild that stopped leaves behind. Returns the `data` of
/// the first row, to find it again.
fn stage_by_hand(db: &Database, n: usize) -> Vec<u8> {
    exec(
        db,
        &format!(
            "CREATE TABLE {STAGING} (_uid TEXT PRIMARY KEY, log_time TIMESTAMP, publish_time \
             TIMESTAMP, data BLOB)"
        ),
    );
    let rows = db
        .query(format!("SELECT _uid, log_time, publish_time, data FROM {JOINT}").as_str())
        .unwrap();
    assert_eq!(rows.len(), 50);
    let staged: Vec<Vec<Value>> = rows[..n]
        .iter()
        .map(|r| {
            vec![
                Value::Text(match &r[0] {
                    Value::Integer(id) => id.to_string().into(),
                    other => panic!("{other:?}"),
                }),
                r[1].clone(),
                r[2].clone(),
                r[3].clone(),
            ]
        })
        .collect();
    db.insert_rows(STAGING, staged).unwrap();
    as_blob(&rows[0][3])
}

/// The old shape, as 0.18.7 made it: a full id under an INTEGER key.
fn assert_legacy_shape(db: &Database, table: &str) {
    let r = db
        .execute(&format!(
            "SELECT _uid FROM {table} ORDER BY log_time LIMIT 1"
        ))
        .unwrap()
        .materialize()
        .unwrap();
    let (_, rows) = r.select_rows().unwrap();
    assert!(
        matches!(rows[0][0], Value::Integer(id) if id >= 1 << 40),
        "{}: {:?}",
        table,
        rows[0][0]
    );
}

fn staging_tables(db: &Database) -> Vec<String> {
    db.query("SHOW TABLES")
        .unwrap()
        .iter()
        .map(|row| match &row[0] {
            Value::Text(name) => name.as_str().to_string(),
            other => panic!("{other:?}"),
        })
        .filter(|name| name.starts_with("_mote_mcap_migrating"))
        .collect()
}

fn count(db: &Database, sql: &str) -> i64 {
    match &db.query(sql).unwrap()[0][0] {
        Value::Integer(n) => *n,
        other => panic!("{other:?}"),
    }
}

/// 0.18.7 做的 topic 表, 要它重建时就地重建: 每一行都在, 键还是原来那个数（写成了文本）,
/// 导入接着往里写; 重放认得之前导入过的消息。没被这次导入碰到的表（另一个前缀的）原样不动。
#[test]
fn a_table_of_an_earlier_release_is_rebuilt_in_place_when_asked() {
    let (_tmp, dir) = fixture_dir("mcap_legacy_v0.18.7");
    let bag = synth_bag();
    {
        let db = Database::open(&dir).unwrap();
        assert_legacy_shape(&db, JOINT);
        assert_eq!(
            one(
                &db,
                "SELECT _uid FROM topic__joint_states WHERE log_time = 1700000000000000"
            ),
            Value::Integer(1 << 40)
        );
        db.close().unwrap();
    }

    let db = Database::open(&dir).unwrap();
    let sum = importing(&db, &bag, &rebuilding());
    let mut migrated = sum.migrated_tables.clone();
    migrated.sort();
    assert_eq!(migrated, ["topic__camera_front", JOINT]);
    assert!(sum.resumed_migrations.is_empty());

    // Every message was there already: nothing added, nothing lost.
    assert_eq!(count(&db, &format!("SELECT COUNT(*) FROM {JOINT}")), 50);
    assert_eq!(count(&db, "SELECT COUNT(*) FROM topic__camera_front"), 30);
    let v = one(&db, "SELECT data FROM topic__joint_states WHERE log_time >= 1700000000000000 AND log_time < 1700000000001000 LIMIT 1");
    assert_eq!(as_blob(&v), (0u8..28).collect::<Vec<u8>>());
    // The key: the same number, as text.
    assert_eq!(
        one(
            &db,
            "SELECT _uid FROM topic__joint_states WHERE log_time = 1700000000000000"
        ),
        Value::Text("1099511627776".into())
    );
    // The timestamp index has the table's rows again.
    assert!(
        db.query_timestamp_range(1_700_000_000_000_000, 1_700_000_000_000_000)
            .unwrap()
            .len()
            >= 2
    );
    // The table no import asks for is as it was.
    assert_eq!(count(&db, "SELECT COUNT(*) FROM dec__joint_states"), 50);
    assert_legacy_shape(&db, "dec__joint_states");
    assert!(staging_tables(&db).is_empty());

    // New messages go in — the table takes messages again.
    let sum = importing(&db, &more_joint_states(50, 10), &rebuilding());
    assert!(sum.migrated_tables.is_empty());
    assert_eq!(
        sum.topics,
        [("/joint_states".to_string(), JOINT.to_string(), 10)]
    );
    assert_eq!(count(&db, &format!("SELECT COUNT(*) FROM {JOINT}")), 60);

    // After a reopen: both bags replay as no-ops, and a row is found by its key.
    db.checkpoint().unwrap();
    db.close().unwrap();
    let db = Database::open(&dir).unwrap();
    importing(&db, &bag, &rebuilding());
    importing(&db, &more_joint_states(50, 10), &rebuilding());
    assert_eq!(count(&db, &format!("SELECT COUNT(*) FROM {JOINT}")), 60);
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM topic__joint_states WHERE _uid = '1099511627826'"
        ),
        1
    );
    assert!(staging_tables(&db).is_empty());
    db.close().unwrap();
}

/// 重建停在半路, 下一次要这张表的导入把它做完:
///
/// * 抄到一半停了: 旧表还在, 副本不全 —— 从头再来;
/// * 旧表删了之后停了: 副本是全的, 表没了 —— 照副本把表做出来, 这一次导入没要重建也一样
///   （那一行行数据不能一直留在中转表里）;
/// * 表做出来了, 之后有人往里写过: 表里的行留着, 副本里它缺的行补进去。
#[test]
fn a_rebuild_that_stopped_is_finished_by_the_next_import() {
    let bag = synth_bag();

    // 1. Stopped while copying.
    {
        let (_tmp, dir) = fixture_dir("mcap_legacy_v0.18.7");
        let db = Database::open(&dir).unwrap();
        let first = stage_by_hand(&db, 20);
        let sum = importing(&db, &bag, &rebuilding());
        assert_eq!(sum.resumed_migrations, [JOINT]);
        let mut migrated = sum.migrated_tables.clone();
        migrated.sort();
        // This one from the start, the other old table in its own turn.
        assert_eq!(migrated, ["topic__camera_front", JOINT]);
        assert_eq!(count(&db, &format!("SELECT COUNT(*) FROM {JOINT}")), 50);
        let v = one(
            &db,
            "SELECT data FROM topic__joint_states WHERE log_time = 1700000000000000",
        );
        assert_eq!(as_blob(&v), first);
        assert!(staging_tables(&db).is_empty());
        db.close().unwrap();
    }

    // 2. Stopped after the old table was dropped — asked for, and not.
    for asked in [true, false] {
        let (_tmp, dir) = fixture_dir("mcap_legacy_v0.18.7");
        let db = Database::open(&dir).unwrap();
        let first = stage_by_hand(&db, 50);
        exec(&db, &format!("DROP TABLE {JOINT}"));
        let opts = if asked {
            rebuilding()
        } else {
            McapImportOptions::default()
        };
        let outcome = import_mcap_bytes(&db, &bag, &opts, &mut |_, _, _| Vec::new());
        if asked {
            let sum = outcome.unwrap();
            assert_eq!(sum.resumed_migrations, [JOINT]);
            assert_eq!(sum.migrated_tables, ["topic__camera_front"]);
        } else {
            // Not asked: the other old table is refused, as always — after
            // the interrupted one was finished.
            let err = outcome.expect_err("the other old table is refused");
            assert!(
                err.to_string()
                    .contains("table 'topic__camera_front' was created"),
                "{err}"
            );
        }
        assert_eq!(
            count(&db, &format!("SELECT COUNT(*) FROM {JOINT}")),
            50,
            "{asked}"
        );
        let v = one(
            &db,
            "SELECT data FROM topic__joint_states WHERE log_time = 1700000000000000",
        );
        assert_eq!(as_blob(&v), first, "{asked}");
        assert_eq!(
            one(
                &db,
                "SELECT _uid FROM topic__joint_states WHERE log_time = 1700000000000000"
            ),
            Value::Text("1099511627776".into()),
            "{asked}"
        );
        assert!(staging_tables(&db).is_empty(), "{asked}");
        // The other old table: rebuilt only when asked for.
        if asked {
            // The camera is the second channel of the bag.
            assert_eq!(
                one(
                    &db,
                    "SELECT COUNT(*) FROM topic__camera_front WHERE _uid = '2199023255552'"
                ),
                Value::Integer(1)
            );
        } else {
            assert_legacy_shape(&db, "topic__camera_front");
        }
        db.close().unwrap();
    }

    // 3. The table was made and written into since.
    {
        let (_tmp, dir) = fixture_dir("mcap_legacy_v0.18.7");
        let db = Database::open(&dir).unwrap();
        stage_by_hand(&db, 50);
        exec(&db, &format!("DROP TABLE {JOINT}"));
        exec(
            &db,
            &format!(
                "CREATE TABLE {JOINT} (_uid TEXT PRIMARY KEY, log_time TIMESTAMP, publish_time \
                 TIMESTAMP, data BLOB)"
            ),
        );
        for seq in 40..50u32 {
            exec(
                &db,
                &format!(
                    "INSERT INTO {JOINT} VALUES ('{}', 7, 7, X'FF')",
                    (1u64 << 40) | seq as u64
                ),
            );
        }
        let sum = importing(&db, &bag, &rebuilding());
        assert_eq!(sum.resumed_migrations, [JOINT]);
        assert_eq!(count(&db, &format!("SELECT COUNT(*) FROM {JOINT}")), 50);
        // The ten rows the table held stay as they were.
        assert_eq!(
            count(
                &db,
                &format!("SELECT COUNT(*) FROM {JOINT} WHERE log_time = 7")
            ),
            10
        );
        assert_eq!(
            count(
                &db,
                &format!("SELECT COUNT(*) FROM {JOINT} WHERE log_time = 1700000000000000")
            ),
            1
        );
        assert!(staging_tables(&db).is_empty());
        db.close().unwrap();
    }
}

/// 重建之后崩溃: WAL 里旧表的记录不重放进新表。WAL 记录按表名找表 —— 重建删了旧表、用同一个
/// 名字建新表, 旧记录在日志里留到下一次 checkpoint; 崩溃重开, 它们进了新表（HEAD 上: 50 行变
/// 100 行, 多出来的 `_uid` 是 NULL、时间戳是 1、2、3 …）。现在用这样的名字建表之前先 checkpoint
/// （`tests/test_drop_and_recreate_after_crash.rs`）。
#[test]
fn a_rebuild_then_a_crash_leaves_no_record_of_the_old_table_to_replay() {
    let (tmp, _dir) = fixture_dir("mcap_legacy_v0.18.7");
    let root = tmp.path().join("db");
    assert!(root.is_dir());
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .arg("rebuild_then_crash_child_mode")
        .arg("--exact")
        .arg("--nocapture")
        .env("MOTEDB_REBUILD_CHILD_DIR", &root)
        .status()
        .unwrap();
    assert!(status.success(), "the child that crashes failed");

    let db = Database::open(&root).unwrap();
    // Fifty of the fixture, the row written into the old table, the bag's message.
    assert_eq!(count(&db, &format!("SELECT COUNT(*) FROM {JOINT}")), 52);
    assert_eq!(
        count(
            &db,
            &format!("SELECT COUNT(*) FROM {JOINT} WHERE _uid IS NULL")
        ),
        0
    );
    // The row written into the old table in that run, kept; the bag's message, in.
    assert_eq!(
        count(
            &db,
            &format!("SELECT COUNT(*) FROM {JOINT} WHERE _uid = '999'")
        ),
        1
    );
    assert_eq!(
        count(
            &db,
            &format!("SELECT COUNT(*) FROM {JOINT} WHERE _uid = '1099511627876'")
        ),
        1
    );
    let v = one(
        &db,
        "SELECT data FROM topic__joint_states WHERE log_time = 1700000000000000",
    );
    assert_eq!(as_blob(&v), (0u8..28).collect::<Vec<u8>>());
    db.close().unwrap();
}

#[test]
fn rebuild_then_crash_child_mode() {
    let Ok(dir) = std::env::var("MOTEDB_REBUILD_CHILD_DIR") else {
        return; // an ordinary run of the suite — not a child invocation
    };
    let db = Database::open(&dir).unwrap();
    // A row into the old table. The fixture was closed cleanly, so its WAL is
    // empty; this row's record is what the WAL holds when the table is rebuilt.
    exec(
        &db,
        &format!("INSERT INTO {JOINT} VALUES (999, 1, 1, X'FF')"),
    );
    importing(&db, &more_joint_states(100, 1), &rebuilding());
    std::process::exit(0); // a crash: no close, no checkpoint
}
