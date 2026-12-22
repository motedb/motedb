//! Legacy-MCAP fixture generator (docs/21-mcap-import.md, "Upgrading from
//! 0.18.7 or earlier").
//!
//! Compiled and run inside a git worktree of the LAST release that made
//! topic tables with `_uid INTEGER PRIMARY KEY` (v0.18.7): imports a
//! synthetic bag with that release's own importer, so
//! tests/fixtures/mcap_legacy_v0.18.7/db.mote holds such tables as a real
//! database of that release has them.
//!
//!   scripts/gen_format_fixtures.sh-style, by hand:
//!     git worktree add --detach /tmp/motedb-v0187 v0.18.7
//!     cp scripts/gen_mcap_legacy_fixture.rs /tmp/motedb-v0187/examples/
//!     (cd /tmp/motedb-v0187 && cargo run --example gen_mcap_legacy_fixture \
//!         <repo>/tests/fixtures/mcap_legacy_v0.18.7)
//!
//! Content: `topic__joint_states` (50 rows) and `topic__camera_front` (30
//! rows), raw only — the bag of tests/test_mcap_import.rs — and
//! `dec__joint_states` (50 rows) with the two columns a decode hook adds.
//! Usage: gen_mcap_legacy_fixture <out_dir>   (writes <out_dir>/db.mote/)

use mcap::records::MessageHeader;
use mcap::WriteOptions;
use motedb::mcap_import::{import_mcap_bytes, McapImportOptions};
use motedb::types::{ArcVec, Value};
use motedb::Database;
use std::collections::BTreeMap;
use std::path::Path;

fn synth_bag() -> Vec<u8> {
    let mut buf = std::io::Cursor::new(Vec::<u8>::new());
    {
        let mut w = WriteOptions::new().create(&mut buf).expect("mcap writer");
        let meta = BTreeMap::new();
        let js = w.add_channel(0, "/joint_states", "cdr", &meta).expect("channel");
        let cam = w
            .add_channel(0, "/camera/front", "protobuf", &meta)
            .expect("channel");
        for i in 0..50u64 {
            let payload: Vec<u8> = (0..28u8).map(|j| j.wrapping_add(i as u8)).collect();
            w.write_to_known_channel(
                &MessageHeader {
                    channel_id: js,
                    sequence: i as u32,
                    log_time: 1_700_000_000_000_000_000 + i * 10_000_000,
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

fn main() {
    let out = std::env::args().nth(1).expect("usage: gen_mcap_legacy_fixture <out_dir>");
    let db_path = Path::new(&out).join("db.mote");
    let _ = std::fs::remove_dir_all(&db_path);
    let db = Database::create(&db_path).expect("create");
    let bag = synth_bag();

    let sum = import_mcap_bytes(&db, &bag, &McapImportOptions::default(), &mut |_, _, _| {
        Vec::new()
    })
    .expect("import");
    for (topic, table, rows) in &sum.topics {
        println!("{topic} -> {table}: {rows} rows");
    }

    // With a decode hook, under another prefix: the table keeps the two
    // columns the hook adds.
    let opts = McapImportOptions {
        prefix: "dec".into(),
        include: vec!["joint".into()],
        ..Default::default()
    };
    import_mcap_bytes(&db, &bag, &opts, &mut |topic, t, raw| {
        assert_eq!(topic, "/joint_states");
        let _ = t;
        vec![
            ("seq".to_string(), Value::Integer(raw[0] as i64)),
            (
                "emb".to_string(),
                Value::Vector(ArcVec::new(
                    (0..4).map(|i| raw[i as usize] as f32).collect(),
                )),
            ),
        ]
    })
    .expect("import dec");

    db.checkpoint().expect("checkpoint");
    drop(db);
    println!("OK {}", db_path.display());
}
