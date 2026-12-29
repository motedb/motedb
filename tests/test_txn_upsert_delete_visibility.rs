//! 🔴 0.18.9 regression — writes inside a transaction on a row this
//! transaction has already written: upserts (`INSERT OR REPLACE`, `INSERT OR
//! IGNORE`, `ON CONFLICT DO UPDATE`) and DELETEs of rows with a buffered
//! UPDATE or a buffered DELETE, the scans that read them, and ROLLBACK TO
//! SAVEPOINT across them.
//!
//! Faults of 0.18.8:
//!
//! * `UPDATE b … ; INSERT OR REPLACE INTO b (id, …)` on the same key: the
//!   replacement was dropped and the pre-UPDATE buffered version survived —
//!   every scan showed the old row, the join saw it twice, and COMMIT
//!   persisted it. A plain write to storage (the direct DELETE of the
//!   replacement) next to a buffered UPDATE of the same key: the buffer won
//!   at COMMIT, newest-wins.
//! * `UPDATE b … ; SAVEPOINT s; DELETE FROM b … ; ROLLBACK TO s`: the DELETE
//!   dropped the buffered UPDATE without recording it, so the savepoint
//!   rollback brought the row back at its PRE-UPDATE value — and COMMIT
//!   persisted that.
//! * The conflict check of an upsert looked at raw storage: a row DELETEd
//!   earlier in the transaction still counted as existing. `INSERT OR
//!   IGNORE` of that key skipped the insert (the row stayed deleted); a
//!   `DO UPDATE` of a row with a buffered UPDATE built on the storage
//!   version, losing this transaction's own earlier changes.
//! * `DELETE FROM b WHERE id = 24; INSERT … ON CONFLICT (id) DO UPDATE SET v
//!   = excluded.v; SELECT … WHERE v > 48`: with a buffered DELETE present
//!   the scan took a shortcut that read the segments unflushed — the row's
//!   new version sat in the write buffer and the scan handed back the old
//!   one (0 rows). The same statement after any other read was right.
//!
//! The expected tables agree with SQLite on the same scripts.

use motedb::types::Value;
use motedb::{Database, QueryResult};
use tempfile::TempDir;

const SETUP: [&str; 4] = [
    "CREATE TABLE b (id INTEGER PRIMARY KEY, k INT, v INT, t TEXT)",
    "CREATE TABLE a (id INTEGER PRIMARY KEY, g INT)",
    "INSERT INTO b (id, k, v, t) VALUES (1, NULL, 0, 't1'), (2, NULL, 13, 't2'), \
     (3, 1, 14, 't3'), (4, 3, 7, 't4'), (5, 1, 10, 't5'), (6, 1, 0, 't6'), \
     (7, 1, 20, 't7'), (8, 1, 12, 't8'), (9, 2, 13, 't9'), (10, 1, 16, 't10')",
    "INSERT INTO a (id, g) VALUES (1, 2), (2, 1), (3, 3), (4, 1), (9, 2), (10, 1)",
];

/// The ten rows as written by SETUP, in `id` order.
const ORIGINAL: &[&[&str]] = &[
    &["1", "NULL", "0", "t1"],
    &["2", "NULL", "13", "t2"],
    &["3", "1", "14", "t3"],
    &["4", "3", "7", "t4"],
    &["5", "1", "10", "t5"],
    &["6", "1", "0", "t6"],
    &["7", "1", "20", "t7"],
    &["8", "1", "12", "t8"],
    &["9", "2", "13", "t9"],
    &["10", "1", "16", "t10"],
];

fn setup() -> (TempDir, Database) {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    for sql in SETUP {
        db.execute(sql).unwrap();
    }
    (dir, db)
}

fn fmt(v: &Value) -> String {
    match v {
        Value::Integer(i) => i.to_string(),
        Value::Null => "NULL".to_string(),
        Value::Text(s) => s.as_str().to_string(),
        other => panic!("{other:?}"),
    }
}

fn exec(db: &Database, sql: &str) {
    db.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
}

fn rows(db: &Database, sql: &str) -> Vec<Vec<String>> {
    let result = db
        .execute(sql)
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .materialize()
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    let QueryResult::Select { rows, .. } = result else {
        panic!("{sql}: no rows");
    };
    rows.iter().map(|r| r.iter().map(fmt).collect()).collect()
}

fn table(db: &Database) -> Vec<Vec<String>> {
    rows(db, "SELECT id, k, v, t FROM b ORDER BY id")
}

/// The single cell of `SELECT COUNT(*) FROM b`.
fn count(db: &Database) -> String {
    let rows = rows(db, "SELECT COUNT(*) FROM b");
    assert_eq!(rows.len(), 1);
    rows[0][0].clone()
}

/// Expected rows, written as string literals.
fn grid(spec: &[&[&str]]) -> Vec<Vec<String>> {
    spec.iter()
        .map(|r| r.iter().map(|c| c.to_string()).collect())
        .collect()
}

#[test]
fn replace_of_an_updated_row_keeps_the_replacement() {
    let (_dir, db) = setup();
    exec(&db, "BEGIN");
    exec(&db, "UPDATE b SET v = NULL WHERE v BETWEEN 3 AND 16");
    exec(
        &db,
        "INSERT OR REPLACE INTO b (id, k, v, t) VALUES (8, 3, -5, 'x')",
    );
    // the point read, the scan and the join all see the replacement once
    assert_eq!(
        rows(&db, "SELECT id, k, v, t FROM b WHERE id = 8"),
        vec![vec!["8", "3", "-5", "x"]]
    );
    assert_eq!(
        rows(
            &db,
            "SELECT id, k, v, t FROM b WHERE id BETWEEN 7 AND 9 ORDER BY id"
        ),
        vec![
            vec!["7", "1", "20", "t7"],
            vec!["8", "3", "-5", "x"],
            vec!["9", "2", "NULL", "t9"]
        ]
    );
    assert_eq!(count(&db), "10");
    assert_eq!(
        rows(
            &db,
            "SELECT a.id, b.id FROM a JOIN b ON a.g = b.k ORDER BY a.id, b.id"
        ),
        grid(&[
            &["1", "9"],
            &["2", "3"],
            &["2", "5"],
            &["2", "6"],
            &["2", "7"],
            &["2", "10"],
            &["3", "4"],
            &["3", "8"],
            &["4", "3"],
            &["4", "5"],
            &["4", "6"],
            &["4", "7"],
            &["4", "10"],
            &["9", "9"],
            &["10", "3"],
            &["10", "5"],
            &["10", "6"],
            &["10", "7"],
            &["10", "10"],
        ])
    );
    exec(&db, "COMMIT");
    assert_eq!(
        rows(&db, "SELECT id, k, v, t FROM b WHERE id = 8"),
        vec![vec!["8", "3", "-5", "x"]]
    );
    assert_eq!(count(&db), "10");
    assert_eq!(
        table(&db),
        grid(&[
            &["1", "NULL", "0", "t1"],
            &["2", "NULL", "NULL", "t2"],
            &["3", "1", "NULL", "t3"],
            &["4", "3", "NULL", "t4"],
            &["5", "1", "NULL", "t5"],
            &["6", "1", "0", "t6"],
            &["7", "1", "20", "t7"],
            &["8", "3", "-5", "x"],
            &["9", "2", "NULL", "t9"],
            &["10", "1", "NULL", "t10"],
        ])
    );
}

#[test]
fn do_update_of_an_updated_row_builds_on_the_buffered_value() {
    let (_dir, db) = setup();
    exec(&db, "BEGIN");
    exec(&db, "UPDATE b SET v = 5, t = 'u' WHERE id = 8");
    exec(
        &db,
        "INSERT INTO b (id, k, v, t) VALUES (8, 9, 99, 'y') ON CONFLICT (id) DO UPDATE SET t = 'x'",
    );
    // the earlier UPDATE's v = 5 survives, the DO UPDATE's t wins
    assert_eq!(
        rows(&db, "SELECT id, k, v, t FROM b WHERE id = 8"),
        vec![vec!["8", "1", "5", "x"]]
    );
    assert_eq!(
        rows(&db, "SELECT id, k, v, t FROM b WHERE id = 8"),
        vec![vec!["8", "1", "5", "x"]]
    );
    assert_eq!(
        rows(&db, "SELECT id, v, t FROM b WHERE v = 5"),
        vec![vec!["8", "5", "x"]]
    );
    exec(&db, "COMMIT");
    assert_eq!(
        rows(&db, "SELECT id, k, v, t FROM b WHERE id = 8"),
        vec![vec!["8", "1", "5", "x"]]
    );
    assert_eq!(
        rows(&db, "SELECT id, v, t FROM b WHERE t = 'x'"),
        vec![vec!["8", "5", "x"]]
    );
}

#[test]
fn rollback_to_savepoint_after_delete_restores_the_update() {
    // DELETE by primary key
    let (_dir, db) = setup();
    exec(&db, "BEGIN");
    exec(&db, "UPDATE b SET v = 104 WHERE id = 4");
    exec(&db, "SAVEPOINT s1");
    exec(&db, "DELETE FROM b WHERE id = 4");
    assert_eq!(
        rows(&db, "SELECT id, k, v FROM b WHERE id = 4"),
        Vec::<Vec<String>>::new()
    );
    exec(&db, "ROLLBACK TO s1");
    assert_eq!(
        rows(&db, "SELECT id, k, v FROM b WHERE id = 4"),
        vec![vec!["4", "3", "104"]]
    );
    assert_eq!(
        rows(&db, "SELECT id, v FROM b WHERE v = 104"),
        vec![vec!["4", "104"]]
    );
    exec(&db, "COMMIT");
    assert_eq!(
        rows(&db, "SELECT id, k, v FROM b WHERE id = 4"),
        vec![vec!["4", "3", "104"]]
    );

    // DELETE by another column
    let (_dir, db) = setup();
    exec(&db, "BEGIN");
    exec(&db, "UPDATE b SET v = 105 WHERE id = 5");
    exec(&db, "SAVEPOINT s1");
    exec(&db, "DELETE FROM b WHERE t = 't5'");
    assert_eq!(count(&db), "9");
    exec(&db, "ROLLBACK TO s1");
    assert_eq!(
        rows(&db, "SELECT id, k, v FROM b WHERE id = 5"),
        vec![vec!["5", "1", "105"]]
    );
    assert_eq!(count(&db), "10");
    exec(&db, "COMMIT");
    assert_eq!(
        rows(&db, "SELECT id, k, v FROM b WHERE id = 5"),
        vec![vec!["5", "1", "105"]]
    );

    // DELETE whose WHERE holds a subquery (the buffered path records after
    // the whole statement) — same rule
    let (_dir, db) = setup();
    exec(&db, "BEGIN");
    exec(&db, "UPDATE b SET v = 107 WHERE id = 6");
    exec(&db, "SAVEPOINT s1");
    exec(
        &db,
        "DELETE FROM b WHERE id IN (SELECT id FROM b WHERE v = 107)",
    );
    exec(&db, "ROLLBACK TO s1");
    assert_eq!(
        rows(&db, "SELECT id, k, v FROM b WHERE id = 6"),
        vec![vec!["6", "1", "107"]]
    );
    exec(&db, "COMMIT");
    assert_eq!(
        rows(&db, "SELECT id, k, v FROM b WHERE id = 6"),
        vec![vec!["6", "1", "107"]]
    );

    // a prepared batch DELETE, the executemany kernel
    let (_dir, db) = setup();
    exec(&db, "BEGIN");
    exec(&db, "UPDATE b SET v = 108 WHERE id = 7");
    exec(&db, "SAVEPOINT s1");
    db.execute_prepared_many("DELETE FROM b WHERE id = ?", vec![vec![Value::Integer(7)]])
        .unwrap();
    assert_eq!(
        rows(&db, "SELECT id FROM b WHERE id = 7"),
        Vec::<Vec<String>>::new()
    );
    exec(&db, "ROLLBACK TO s1");
    assert_eq!(
        rows(&db, "SELECT id, k, v FROM b WHERE id = 7"),
        vec![vec!["7", "1", "108"]]
    );
    exec(&db, "COMMIT");
    assert_eq!(
        rows(&db, "SELECT id, k, v FROM b WHERE id = 7"),
        vec![vec!["7", "1", "108"]]
    );
}

#[test]
fn rollback_to_savepoint_after_replace_restores_the_buffered_value() {
    let (_dir, db) = setup();
    exec(&db, "BEGIN");
    exec(&db, "UPDATE b SET v = 104 WHERE id = 4");
    exec(&db, "SAVEPOINT s1");
    exec(
        &db,
        "INSERT OR REPLACE INTO b (id, k, v, t) VALUES (4, 2, -7, 'y')",
    );
    assert_eq!(
        rows(&db, "SELECT id, k, v, t FROM b WHERE id = 4"),
        vec![vec!["4", "2", "-7", "y"]]
    );
    exec(&db, "ROLLBACK TO s1");
    assert_eq!(
        rows(&db, "SELECT id, k, v FROM b WHERE id = 4"),
        vec![vec!["4", "3", "104"]]
    );
    assert_eq!(
        rows(&db, "SELECT id, v FROM b WHERE v = 104"),
        vec![vec!["4", "104"]]
    );
    exec(&db, "COMMIT");
    assert_eq!(
        rows(&db, "SELECT id, k, v FROM b WHERE id = 4"),
        vec![vec!["4", "3", "104"]]
    );

    // DO UPDATE of the same kind, then RELEASE keeps it
    let (_dir, db) = setup();
    exec(&db, "BEGIN");
    exec(&db, "UPDATE b SET v = 104 WHERE id = 4");
    exec(&db, "SAVEPOINT s1");
    exec(
        &db,
        "INSERT INTO b (id, k, v, t) VALUES (4, 2, -7, 'y') ON CONFLICT (id) DO UPDATE SET v = 9",
    );
    exec(&db, "RELEASE s1");
    assert_eq!(
        rows(&db, "SELECT id, k, v, t FROM b WHERE id = 4"),
        vec![vec!["4", "3", "9", "t4"]]
    );
    exec(&db, "COMMIT");
    assert_eq!(
        rows(&db, "SELECT id, k, v, t FROM b WHERE id = 4"),
        vec![vec!["4", "3", "9", "t4"]]
    );
}

#[test]
fn full_rollback_restores_every_row() {
    let (_dir, db) = setup();
    exec(&db, "BEGIN");
    exec(&db, "UPDATE b SET v = NULL WHERE v BETWEEN 3 AND 16");
    exec(
        &db,
        "INSERT OR REPLACE INTO b (id, k, v, t) VALUES (8, 3, -5, 'x')",
    );
    exec(&db, "DELETE FROM b WHERE id = 3");
    exec(&db, "INSERT INTO b (id, k, v, t) VALUES (11, 4, 1, 'n')");
    exec(
        &db,
        "INSERT OR REPLACE INTO b (id, k, v, t) VALUES (5, 4, 1, 'm')",
    );
    exec(&db, "ROLLBACK");
    assert_eq!(table(&db), grid(ORIGINAL));
    assert_eq!(count(&db), "10");
}

#[test]
fn upserts_treat_a_row_deleted_in_the_transaction_as_absent() {
    // INSERT OR IGNORE re-creates the key
    let (_dir, db) = setup();
    exec(&db, "BEGIN");
    exec(&db, "DELETE FROM b WHERE id = 8");
    exec(
        &db,
        "INSERT OR IGNORE INTO b (id, k, v, t) VALUES (8, 9, 2, 'o8')",
    );
    assert_eq!(
        rows(&db, "SELECT id, k, v FROM b WHERE id = 8"),
        vec![vec!["8", "9", "2"]]
    );
    assert_eq!(count(&db), "10");
    exec(&db, "COMMIT");
    assert_eq!(
        rows(&db, "SELECT id, k, v, t FROM b WHERE id = 8"),
        vec![vec!["8", "9", "2", "o8"]]
    );
    assert_eq!(count(&db), "10");

    // INSERT OR REPLACE after a DELETE by another column
    let (_dir, db) = setup();
    exec(&db, "BEGIN");
    exec(&db, "DELETE FROM b WHERE t = 't9'");
    exec(
        &db,
        "INSERT OR REPLACE INTO b (id, k, v, t) VALUES (9, 9, 4, 'n9')",
    );
    assert_eq!(
        rows(&db, "SELECT id, k, v, t FROM b WHERE id = 9"),
        vec![vec!["9", "9", "4", "n9"]]
    );
    exec(&db, "COMMIT");
    assert_eq!(
        rows(&db, "SELECT id, k, v, t FROM b WHERE id = 9"),
        vec![vec!["9", "9", "4", "n9"]]
    );
    assert_eq!(count(&db), "10");

    // DO UPDATE after a DELETE: nothing to update, the row is inserted
    let (_dir, db) = setup();
    exec(&db, "BEGIN");
    exec(&db, "DELETE FROM b WHERE id = 8");
    exec(
        &db,
        "INSERT INTO b (id, k, v, t) VALUES (8, 9, 3, 'u8') ON CONFLICT (id) DO UPDATE SET v = 99",
    );
    assert_eq!(
        rows(&db, "SELECT id, k, v FROM b WHERE id = 8"),
        vec![vec!["8", "9", "3"]]
    );
    exec(&db, "COMMIT");
    assert_eq!(
        rows(&db, "SELECT id, k, v, t FROM b WHERE id = 8"),
        vec![vec!["8", "9", "3", "u8"]]
    );

    // a plain INSERT of a key deleted by a non-PK predicate
    let (_dir, db) = setup();
    exec(&db, "BEGIN");
    exec(&db, "DELETE FROM b WHERE k = 2");
    exec(&db, "INSERT INTO b (id, k, v, t) VALUES (9, 9, 1, 'n9')");
    assert_eq!(
        rows(&db, "SELECT id, k, v FROM b WHERE id = 9"),
        vec![vec!["9", "9", "1"]]
    );
    assert_eq!(count(&db), "10");
    exec(&db, "COMMIT");
    assert_eq!(
        rows(&db, "SELECT id, k, v, t FROM b WHERE id = 9"),
        vec![vec!["9", "9", "1", "n9"]]
    );

    // INSERT OR IGNORE of a key that is still there: ignored, as before
    let (_dir, db) = setup();
    exec(&db, "BEGIN");
    exec(
        &db,
        "INSERT OR IGNORE INTO b (id, k, v, t) VALUES (8, 9, 2, 'o8')",
    );
    assert_eq!(
        rows(&db, "SELECT id, k, v FROM b WHERE id = 8"),
        vec![vec!["8", "1", "12"]]
    );
    exec(&db, "COMMIT");
    assert_eq!(
        rows(&db, "SELECT id, k, v, t FROM b WHERE id = 8"),
        vec![vec!["8", "1", "12", "t8"]]
    );
}

#[test]
fn rollback_to_savepoint_after_delete_then_replace_keeps_the_row_gone() {
    let (_dir, db) = setup();
    exec(&db, "BEGIN");
    exec(&db, "DELETE FROM b WHERE id = 8");
    exec(&db, "SAVEPOINT s1");
    exec(
        &db,
        "INSERT OR REPLACE INTO b (id, k, v, t) VALUES (8, 9, 1, 'n8')",
    );
    assert_eq!(
        rows(&db, "SELECT id, k, v FROM b WHERE id = 8"),
        vec![vec!["8", "9", "1"]]
    );
    exec(&db, "ROLLBACK TO s1");
    assert_eq!(
        rows(&db, "SELECT id, k, v FROM b WHERE id = 8"),
        Vec::<Vec<String>>::new()
    );
    assert_eq!(rows(&db, "SELECT id, k, v FROM b ORDER BY id").len(), 9);
    assert_eq!(count(&db), "9");
    exec(&db, "COMMIT");
    assert_eq!(
        rows(&db, "SELECT id, k, v FROM b WHERE id = 8"),
        Vec::<Vec<String>>::new()
    );
    assert_eq!(count(&db), "9");

    // the savepoint before the DELETE brings the row back at its old value
    let (_dir, db) = setup();
    exec(&db, "BEGIN");
    exec(&db, "SAVEPOINT s1");
    exec(&db, "DELETE FROM b WHERE id = 8");
    exec(
        &db,
        "INSERT OR REPLACE INTO b (id, k, v, t) VALUES (8, 9, 1, 'n8')",
    );
    exec(&db, "ROLLBACK TO s1");
    assert_eq!(
        rows(&db, "SELECT id, k, v, t FROM b WHERE id = 8"),
        vec![vec!["8", "1", "12", "t8"]]
    );
    exec(&db, "COMMIT");
    assert_eq!(
        rows(&db, "SELECT id, k, v, t FROM b WHERE id = 8"),
        vec![vec!["8", "1", "12", "t8"]]
    );
    assert_eq!(count(&db), "10");

    // DELETE, REPLACE, COMMIT: the replacement is the row
    let (_dir, db) = setup();
    exec(&db, "BEGIN");
    exec(&db, "DELETE FROM b WHERE id = 8");
    exec(
        &db,
        "INSERT OR REPLACE INTO b (id, k, v, t) VALUES (8, 9, 1, 'n8')",
    );
    exec(&db, "COMMIT");
    assert_eq!(
        rows(&db, "SELECT id, k, v, t FROM b WHERE id = 8"),
        vec![vec!["8", "9", "1", "n8"]]
    );
    assert_eq!(count(&db), "10");
}

#[test]
fn merge_scan_sees_a_direct_write_of_the_transaction() {
    // a buffered DELETE next to a write that went straight to storage
    let (_dir, db) = setup();
    exec(&db, "BEGIN");
    exec(&db, "DELETE FROM b WHERE id = 1");
    exec(
        &db,
        "INSERT INTO b (id, k, v, t) VALUES (8, 1, 101, 't8') ON CONFLICT (id) DO UPDATE SET v = excluded.v",
    );
    assert_eq!(
        rows(&db, "SELECT id, v FROM b WHERE v > 48"),
        vec![vec!["8", "101"]]
    );
    assert_eq!(
        rows(&db, "SELECT id, v FROM b WHERE id > 5 ORDER BY id"),
        vec![
            vec!["6", "0"],
            vec!["7", "20"],
            vec!["8", "101"],
            vec!["9", "13"],
            vec!["10", "16"],
        ]
    );
    assert_eq!(
        rows(&db, "SELECT COUNT(*) FROM b WHERE v > 48"),
        vec![vec!["1"]]
    );
    assert_eq!(
        rows(
            &db,
            "SELECT COUNT(*) FROM b WHERE id IN (SELECT id FROM b WHERE v > 48)"
        ),
        vec![vec!["1"]]
    );
    exec(&db, "COMMIT");
    assert_eq!(
        rows(&db, "SELECT id, v FROM b WHERE v > 48"),
        vec![vec!["8", "101"]]
    );

    // the direct DELETE of INSERT OR REPLACE next to a buffered UPDATE
    let (_dir, db) = setup();
    exec(&db, "BEGIN");
    exec(&db, "UPDATE b SET v = 60 WHERE id = 7");
    exec(
        &db,
        "INSERT OR REPLACE INTO b (id, k, v, t) VALUES (8, 3, -5, 'x')",
    );
    assert_eq!(
        rows(&db, "SELECT id, v FROM b WHERE v > 48"),
        vec![vec!["7", "60"]]
    );
    assert_eq!(
        rows(&db, "SELECT id, v FROM b WHERE v < 0"),
        vec![vec!["8", "-5"]]
    );
    assert_eq!(
        rows(&db, "SELECT id, k, v FROM b WHERE id = 8"),
        vec![vec!["8", "3", "-5"]]
    );
    exec(&db, "COMMIT");
    assert_eq!(
        rows(&db, "SELECT id, v FROM b WHERE v > 48"),
        vec![vec!["7", "60"]]
    );
}

#[test]
fn replace_of_a_row_inserted_in_the_transaction_still_works() {
    // 0.18.8 behaviour that must survive: the row is this transaction's own
    let (_dir, db) = setup();
    exec(&db, "BEGIN");
    exec(&db, "INSERT INTO b (id, k, v, t) VALUES (13, 1, 1, 'n13')");
    exec(&db, "SAVEPOINT s1");
    exec(
        &db,
        "INSERT OR REPLACE INTO b (id, k, v, t) VALUES (13, 2, 2, 'm13')",
    );
    assert_eq!(
        rows(&db, "SELECT id, k, v FROM b WHERE id = 13"),
        vec![vec!["13", "2", "2"]]
    );
    exec(&db, "ROLLBACK TO s1");
    assert_eq!(
        rows(&db, "SELECT id, k, v FROM b WHERE id = 13"),
        vec![vec!["13", "1", "1"]]
    );
    exec(
        &db,
        "INSERT INTO b (id, k, v, t) VALUES (13, 5, 5, 'q') ON CONFLICT (id) DO UPDATE SET v = excluded.v",
    );
    assert_eq!(
        rows(&db, "SELECT id, k, v FROM b WHERE id = 13"),
        vec![vec!["13", "1", "5"]]
    );
    exec(&db, "COMMIT");
    assert_eq!(
        rows(&db, "SELECT id, k, v, t FROM b WHERE id = 13"),
        vec![vec!["13", "1", "5", "n13"]]
    );
    assert_eq!(count(&db), "11");
}

#[test]
fn a_chain_of_writes_on_one_row_commits_the_last_one() {
    let (_dir, db) = setup();
    exec(&db, "BEGIN");
    exec(&db, "UPDATE b SET v = 1 WHERE id = 8");
    exec(
        &db,
        "INSERT OR REPLACE INTO b (id, k, v, t) VALUES (8, 2, 2, 'r')",
    );
    exec(&db, "UPDATE b SET v = 3 WHERE id = 8");
    exec(
        &db,
        "INSERT INTO b (id, k, v, t) VALUES (8, 9, 9, 'z') ON CONFLICT (id) DO UPDATE SET t = 'd'",
    );
    assert_eq!(
        rows(&db, "SELECT id, k, v, t FROM b WHERE id = 8"),
        vec![vec!["8", "2", "3", "d"]]
    );
    assert_eq!(
        rows(&db, "SELECT id, v FROM b WHERE v > 48"),
        Vec::<Vec<String>>::new()
    );
    exec(&db, "COMMIT");
    assert_eq!(
        rows(&db, "SELECT id, k, v, t FROM b WHERE id = 8"),
        vec![vec!["8", "2", "3", "d"]]
    );
    assert_eq!(count(&db), "10");

    // … and DELETE at the end removes it for good
    let (_dir, db) = setup();
    exec(&db, "BEGIN");
    exec(&db, "UPDATE b SET v = 1 WHERE id = 8");
    exec(
        &db,
        "INSERT OR REPLACE INTO b (id, k, v, t) VALUES (8, 2, 2, 'r')",
    );
    exec(&db, "DELETE FROM b WHERE v = 2");
    assert_eq!(
        rows(&db, "SELECT id FROM b WHERE id = 8"),
        Vec::<Vec<String>>::new()
    );
    exec(&db, "COMMIT");
    assert_eq!(
        rows(&db, "SELECT id FROM b WHERE id = 8"),
        Vec::<Vec<String>>::new()
    );
    assert_eq!(count(&db), "9");
}
