//! 🔴 0.18.9 regression — the batch (vectorized) paths of the default executor
//! on a table that has deleted or updated rows: the newest version of every
//! key — the row set the row path walks.
//!
//! Faults of 0.18.8:
//!
//! * `… WHERE … ORDER BY v LIMIT n` on a table of more than one segment kept,
//!   for an updated row, the OLDEST version: the cross-segment dedup of the
//!   top-k path entered the oldest segment's keys first. After `UPDATE t SET v
//!   = 99 WHERE id = 1`, `SELECT id, v FROM t WHERE g > 0 ORDER BY v DESC
//!   LIMIT 3` answered `[5, 50] [4, 40] [3, 30]`.
//! * One deleted or updated row sent every aggregate of the table down the
//!   row path until the next full merge (the batch paths declined on any
//!   tombstone): 1M rows, `SUM(v)` 0.3 → 21 ms, `GROUP BY g` 5 → 119 ms.
//!
//! The batch paths now take the visible rows of each segment (newest segment
//! wins, tombstones skipped, a few shadowed keys located one by one, many
//! walked in key order). The shapes here cover those branches: a few deleted
//! rows, a few updated rows, a bulk update, tombstones inside a single
//! segment, a table whose every row is deleted.
//!
//! The expected values agree with SQLite on the same data.

use motedb::types::Value;
use motedb::{Database, QueryResult};
use tempfile::TempDir;

const CREATE: &str = "CREATE TABLE t (id INTEGER PRIMARY KEY, g INT, v INT, s TEXT)";
const FIVE: &str = "INSERT INTO t (id, g, v, s) VALUES (1, 1, 10, 'a'), (2, 2, 20, 'b'), \
                    (3, 3, 30, 'c'), (4, 4, 40, 'd'), (5, 5, 50, 'e')";

fn setup() -> (TempDir, Database) {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    db.execute(CREATE).unwrap();
    db.execute(FIVE).unwrap();
    // one bottom segment; whatever is written next becomes a tail
    db.execute("CHECKPOINT").unwrap();
    (dir, db)
}

fn fmt(v: &Value) -> String {
    match v {
        Value::Integer(i) => i.to_string(),
        Value::Float(f) => format!("{f:?}"),
        Value::Null => "NULL".to_string(),
        Value::Text(s) => s.as_str().to_string(),
        other => panic!("{other:?}"),
    }
}

fn run(db: &Database, sql: &str) -> (Vec<String>, Vec<Vec<String>>) {
    let result = db
        .execute(sql)
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .materialize()
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    let QueryResult::Select { columns, rows } = result else {
        panic!("{sql}: no rows");
    };
    let rows: Vec<Vec<String>> = rows.iter().map(|r| r.iter().map(fmt).collect()).collect();
    (columns, rows)
}

fn rows(db: &Database, sql: &str) -> Vec<Vec<String>> {
    run(db, sql).1
}

/// The rows of a statement without an `ORDER BY`, as a set.
fn rows_set(db: &Database, sql: &str) -> Vec<Vec<String>> {
    let (_, mut rows) = run(db, sql);
    rows.sort();
    rows
}

#[test]
fn top_k_keeps_the_newest_version_of_an_updated_row() {
    let (_dir, db) = setup();
    db.execute("UPDATE t SET v = 99 WHERE id = 1").unwrap();
    assert_eq!(
        rows(
            &db,
            "SELECT id, v FROM t WHERE g > 0 ORDER BY v DESC LIMIT 3"
        ),
        [["1", "99"], ["5", "50"], ["4", "40"]]
    );
    assert_eq!(
        rows(&db, "SELECT id, v FROM t WHERE g > 0 ORDER BY v LIMIT 1"),
        [["2", "20"]]
    );
    assert_eq!(
        rows(
            &db,
            "SELECT id, v FROM t WHERE g > 0 ORDER BY v DESC LIMIT 2 OFFSET 1"
        ),
        [["5", "50"], ["4", "40"]]
    );
    assert_eq!(
        rows(
            &db,
            "SELECT id, v FROM t WHERE g > 0 ORDER BY id DESC LIMIT 2"
        ),
        [["5", "50"], ["4", "40"]]
    );
    assert_eq!(
        rows(&db, "SELECT id, v FROM t WHERE g > 0 ORDER BY v DESC"),
        [
            ["1", "99"],
            ["5", "50"],
            ["4", "40"],
            ["3", "30"],
            ["2", "20"]
        ]
    );
    assert_eq!(
        rows(&db, "SELECT id, v FROM t WHERE g > 0 LIMIT 2"),
        [["1", "99"], ["2", "20"]]
    );
    assert_eq!(
        rows(&db, "SELECT COUNT(*), SUM(v), MAX(v) FROM t WHERE g > 0"),
        [["5", "239", "99"]]
    );

    // the new value is the smallest one now
    db.execute("UPDATE t SET v = 1 WHERE id = 5").unwrap();
    assert_eq!(
        rows(&db, "SELECT id, v FROM t WHERE g > 0 ORDER BY v LIMIT 2"),
        [["5", "1"], ["2", "20"]]
    );
    assert_eq!(
        rows(
            &db,
            "SELECT id, v FROM t WHERE g > 0 ORDER BY v DESC LIMIT 2"
        ),
        [["1", "99"], ["4", "40"]]
    );
    assert_eq!(
        rows(&db, "SELECT id, v FROM t ORDER BY v"),
        [
            ["5", "1"],
            ["2", "20"],
            ["3", "30"],
            ["4", "40"],
            ["1", "99"]
        ]
    );
    assert_eq!(
        rows_set(&db, "SELECT g, SUM(v) FROM t GROUP BY g"),
        [
            ["1", "99"],
            ["2", "20"],
            ["3", "30"],
            ["4", "40"],
            ["5", "1"]
        ]
    );

    // then a delete: the deleted row leaves the top k
    db.execute("DELETE FROM t WHERE id = 3").unwrap();
    assert_eq!(
        rows(
            &db,
            "SELECT id, v FROM t WHERE g > 0 ORDER BY v DESC LIMIT 3"
        ),
        [["1", "99"], ["4", "40"], ["2", "20"]]
    );
    assert_eq!(
        rows(&db, "SELECT id, v FROM t WHERE g > 0 ORDER BY id LIMIT 3"),
        [["1", "99"], ["2", "20"], ["4", "40"]]
    );
    assert_eq!(
        rows(&db, "SELECT id FROM t WHERE v > 10 ORDER BY v DESC LIMIT 2"),
        [["1"], ["4"]]
    );
    assert_eq!(rows(&db, "SELECT COUNT(*), SUM(v) FROM t"), [["4", "160"]]);
    assert_eq!(
        rows_set(&db, "SELECT id, v FROM t WHERE v > 15 AND v < 45"),
        [["2", "20"], ["4", "40"]]
    );
}

/// The statements every shape answers the same way, on the five-row table
/// without rows 2, 3 and 4 (10 and 50 remain).
fn check_two_remaining(db: &Database) {
    assert_eq!(rows(db, "SELECT COUNT(*) FROM t"), [["2"]]);
    assert_eq!(
        rows(
            db,
            "SELECT COUNT(*), COUNT(v), COUNT(s), SUM(v), MIN(v), MAX(v), AVG(v) FROM t"
        ),
        [["2", "2", "2", "60", "10", "50", "30.0"]]
    );
    assert_eq!(rows(db, "SELECT COUNT(*) FROM t WHERE g > 1"), [["1"]]);
    assert_eq!(rows(db, "SELECT SUM(v) FROM t WHERE g < 5"), [["10"]]);
    assert_eq!(
        rows(db, "SELECT MIN(v), MAX(v) FROM t WHERE g <> 1"),
        [["50", "50"]]
    );
    assert_eq!(
        rows(db, "SELECT COUNT(*) FROM t WHERE s LIKE 'a%' OR g = 5"),
        [["2"]]
    );
    assert_eq!(
        rows(db, "SELECT g, COUNT(*), SUM(v) FROM t GROUP BY g"),
        [["1", "1", "10"], ["5", "1", "50"]]
    );
    assert_eq!(
        rows_set(db, "SELECT s, COUNT(*) FROM t GROUP BY s"),
        [["a", "1"], ["e", "1"]]
    );
    assert_eq!(
        rows(
            db,
            "SELECT id, v FROM t WHERE g > 0 ORDER BY v DESC LIMIT 1"
        ),
        [["5", "50"]]
    );
    assert_eq!(rows(db, "SELECT id FROM t"), [["1"], ["5"]]);
    assert_eq!(
        rows(db, "SELECT id, s FROM t WHERE v >= 10 ORDER BY id"),
        [["1", "a"], ["5", "e"]]
    );
    assert_eq!(rows(db, "SELECT COUNT(DISTINCT g) FROM t"), [["2"]]);
}

#[test]
fn a_few_deleted_rows() {
    let (_dir, db) = setup();
    db.execute("DELETE FROM t WHERE id IN (2, 3, 4)").unwrap();
    check_two_remaining(&db);

    // delete them all: the empty table keeps its columns
    db.execute("DELETE FROM t WHERE id > 0").unwrap();
    assert_eq!(
        rows(&db, "SELECT COUNT(*), SUM(v), MIN(v), MAX(v) FROM t"),
        [["0", "NULL", "NULL", "NULL"]]
    );
    let (columns, got) = run(&db, "SELECT g, COUNT(*) FROM t GROUP BY g");
    assert_eq!(columns, ["g", "COUNT(*)"]);
    assert!(got.is_empty(), "{got:?}");
    assert!(rows(&db, "SELECT id FROM t WHERE g > 0 ORDER BY v LIMIT 3").is_empty());
    assert!(rows(&db, "SELECT id FROM t").is_empty());

    // written again, the key is back
    db.execute("INSERT INTO t (id, g, v, s) VALUES (3, 30, 300, 'c')")
        .unwrap();
    assert_eq!(rows(&db, "SELECT COUNT(*), SUM(v) FROM t"), [["1", "300"]]);
    assert_eq!(
        rows(
            &db,
            "SELECT id, v FROM t WHERE g > 0 ORDER BY v DESC LIMIT 5"
        ),
        [["3", "300"]]
    );
}

#[test]
fn a_few_updated_rows() {
    let (_dir, db) = setup();
    // values move: 1 to the top, 5 to the bottom; rows 2 and 3 get NULLs
    db.execute("UPDATE t SET v = 99 WHERE id = 1").unwrap();
    db.execute("UPDATE t SET v = 1 WHERE id = 5").unwrap();
    db.execute("UPDATE t SET v = NULL, g = NULL WHERE id IN (2, 3)")
        .unwrap();
    assert_eq!(
        rows(
            &db,
            "SELECT COUNT(*), COUNT(v), SUM(v), MIN(v), MAX(v) FROM t"
        ),
        [["5", "3", "140", "1", "99"]]
    );
    assert_eq!(
        rows(&db, "SELECT COUNT(*), SUM(v) FROM t WHERE g IS NOT NULL"),
        [["3", "140"]]
    );
    assert_eq!(
        rows(
            &db,
            "SELECT g, COUNT(*), SUM(v) FROM t GROUP BY g ORDER BY g"
        ),
        [
            ["NULL", "2", "NULL"],
            ["1", "1", "99"],
            ["4", "1", "40"],
            ["5", "1", "1"]
        ]
    );
    assert_eq!(
        rows(
            &db,
            "SELECT id, v FROM t WHERE v IS NOT NULL ORDER BY v DESC LIMIT 3"
        ),
        [["1", "99"], ["4", "40"], ["5", "1"]]
    );
    assert_eq!(
        rows(&db, "SELECT id, v FROM t WHERE v > 20 ORDER BY id"),
        [["1", "99"], ["4", "40"]]
    );
    assert_eq!(
        rows_set(&db, "SELECT id FROM t WHERE g IS NULL"),
        [["2"], ["3"]]
    );
    // back to the bottom: the old version does not come back
    db.execute("UPDATE t SET v = 10 WHERE id = 1").unwrap();
    assert_eq!(
        rows(
            &db,
            "SELECT id, v FROM t WHERE v > 0 ORDER BY v DESC LIMIT 2"
        ),
        [["4", "40"], ["1", "10"]]
    );
    assert_eq!(rows(&db, "SELECT SUM(v) FROM t"), [["51"]]);
}

#[test]
fn a_bulk_update_then_a_small_one() {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    db.execute(CREATE).unwrap();
    let mut insert = String::from("INSERT INTO t (id, g, v, s) VALUES ");
    for id in 1..=2100 {
        if id > 1 {
            insert.push_str(", ");
        }
        insert.push_str(&format!("({id}, {}, {id}, 's{}')", id % 7, id % 3));
    }
    db.execute(&insert).unwrap();
    db.execute("CHECKPOINT").unwrap();

    // 300 rows take a new version: more shadowed keys than one lookup each
    db.execute("UPDATE t SET v = v * 10 WHERE g = 3").unwrap();
    // v of every live row, by id
    let model = |id: i64| -> i64 {
        if id % 7 == 3 {
            id * 10
        } else {
            id
        }
    };
    let sum: i64 = (1..=2100).map(model).sum();
    assert_eq!(
        rows(&db, "SELECT COUNT(*), SUM(v) FROM t"),
        [["2100", &sum.to_string()]]
    );
    let per_group: Vec<Vec<String>> = (0..7)
        .map(|g| {
            let sum: i64 = (1..=2100).filter(|id| id % 7 == g).map(model).sum();
            vec![g.to_string(), "300".to_string(), sum.to_string()]
        })
        .collect();
    assert_eq!(
        rows(&db, "SELECT g, COUNT(*), SUM(v) FROM t GROUP BY g"),
        per_group
    );
    let mut top: Vec<i64> = (1..=2100).map(model).collect();
    top.sort_unstable_by(|a, b| b.cmp(a));
    top.truncate(4);
    let top_ids: Vec<i64> = top
        .iter()
        .map(|&v| (1..=2100).find(|id| model(*id) == v).unwrap())
        .collect();
    assert_eq!(
        rows(
            &db,
            "SELECT id, v FROM t WHERE g < 7 ORDER BY v DESC LIMIT 4"
        ),
        top_ids
            .iter()
            .map(|id| vec![id.to_string(), model(*id).to_string()])
            .collect::<Vec<_>>()
    );
    let moved: i64 = (1..=2100)
        .filter(|id| id % 7 == 3 && id * 10 > 2090)
        .count() as i64;
    assert_eq!(
        rows(&db, "SELECT COUNT(*) FROM t WHERE v > 2090"),
        [[(moved + 9).to_string()]]
    );

    // one more update and one delete on top
    db.execute("UPDATE t SET v = 5 WHERE g = 3 AND id < 10")
        .unwrap();
    db.execute("DELETE FROM t WHERE id = 1").unwrap();
    let sum: i64 = (2..=2100)
        .map(|id| if id % 7 == 3 && id < 10 { 5 } else { model(id) })
        .sum();
    assert_eq!(
        rows(&db, "SELECT COUNT(*), SUM(v) FROM t"),
        [["2099", &sum.to_string()]]
    );
    assert_eq!(
        rows(&db, "SELECT id, v FROM t WHERE v < 10 ORDER BY v, id"),
        [
            ["2", "2"],
            ["4", "4"],
            ["3", "5"],
            ["5", "5"],
            ["6", "6"],
            ["7", "7"],
            ["8", "8"],
            ["9", "9"]
        ]
    );
    assert_eq!(rows(&db, "SELECT MIN(v), MAX(v) FROM t"), [["2", "20960"]]);
    assert_eq!(
        rows(&db, "SELECT COUNT(*) FROM t WHERE v >= 20960"),
        [["1"]]
    );
}

#[test]
fn tombstones_inside_one_segment() {
    // the inserts and the deletes are written before anything is read: one
    // segment, with the tombstones inside it
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    db.execute(CREATE).unwrap();
    db.execute(FIVE).unwrap();
    db.execute("DELETE FROM t WHERE id IN (2, 3, 4)").unwrap();
    check_two_remaining(&db);
}

#[test]
fn a_flush_between_the_writes_and_the_deletes() {
    // the tail is flushed before the deletes: the tombstones are a third segment
    let (_dir, db) = setup();
    db.execute("INSERT INTO t (id, g, v, s) VALUES (6, 6, 60, 'f'), (7, 7, 70, 'g')")
        .unwrap();
    db.execute("CHECKPOINT").unwrap();
    db.execute("DELETE FROM t WHERE id IN (2, 3, 4)").unwrap();
    assert_eq!(rows(&db, "SELECT COUNT(*), SUM(v) FROM t"), [["4", "190"]]);
    assert_eq!(
        rows(
            &db,
            "SELECT id, v FROM t WHERE g > 0 ORDER BY v DESC LIMIT 3"
        ),
        [["7", "70"], ["6", "60"], ["5", "50"]]
    );
    assert_eq!(
        rows(&db, "SELECT g, SUM(v) FROM t GROUP BY g"),
        [["1", "10"], ["5", "50"], ["6", "60"], ["7", "70"]]
    );
}
