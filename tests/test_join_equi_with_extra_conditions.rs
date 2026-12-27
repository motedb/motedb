//! 🔴 0.18.8 regression — a join condition that is an equality AND more.
//!
//! `ON a.k = b.k AND a.v > b.v`: the equality is one conjunct of the
//! condition, the rest names both sides. No fast path took such a statement
//! — the two-table one wants the equality alone, and the general path's hash
//! join wanted every other conjunct to be a `column op literal` of one side.
//! What was left is the nested loop: every pair of rows combined and
//! evaluated, N × M. Two 4096-row tables took twelve seconds per join, two
//! 32768-row tables did not finish in four minutes.
//!
//! The equality picks the candidate pairs now and the whole condition is
//! evaluated on each of them. The expected values agree with SQLite on the
//! same data.

use motedb::types::Value;
use motedb::{Database, QueryResult};
use std::time::Instant;
use tempfile::TempDir;

fn rows(db: &Database, sql: &str) -> Vec<Vec<String>> {
    let result = db
        .execute(sql)
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .materialize()
        .unwrap_or_else(|e| panic!("{sql}: materialize: {e}"));
    let QueryResult::Select { rows, .. } = result else {
        panic!("{sql}: no rows");
    };
    rows.iter()
        .map(|r| {
            r.iter()
                .map(|v| match v {
                    Value::Integer(i) => i.to_string(),
                    Value::Null => "NULL".to_string(),
                    Value::Text(t) => t.as_str().to_string(),
                    other => panic!("{sql}: {other:?}"),
                })
                .collect()
        })
        .collect()
}

fn s(expected: &[&[&str]]) -> Vec<Vec<String>> {
    expected
        .iter()
        .map(|r| r.iter().map(|v| v.to_string()).collect())
        .collect()
}

fn plan(db: &Database, sql: &str) -> String {
    let result = db
        .execute(&format!("EXPLAIN {sql}"))
        .unwrap_or_else(|e| panic!("EXPLAIN {sql}: {e}"))
        .materialize()
        .unwrap();
    let QueryResult::Select { rows, .. } = result else {
        panic!("EXPLAIN {sql}: no rows");
    };
    rows.iter()
        .map(|r| {
            r.iter()
                .map(|v| match v {
                    Value::Text(t) => t.as_str().to_string(),
                    other => format!("{other:?}"),
                })
                .collect::<Vec<_>>()
                .join(" ")
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// Two tables of ten rows: repeated and NULL keys, equal and unequal values.
fn setup() -> (TempDir, Database) {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    db.execute("CREATE TABLE a (id INT PRIMARY KEY, k INT, v INT, tag TEXT)")
        .unwrap();
    db.execute("CREATE TABLE b (id INT PRIMARY KEY, k INT, v INT, tag TEXT)")
        .unwrap();
    db.execute(
        "INSERT INTO a VALUES (1,1,10,'x'), (2,1,5,'y'), (3,2,7,'x'), (4,2,7,'y'), \
         (5,3,NULL,'z'), (6,NULL,1,'x'), (7,3,3,'y'), (8,4,9,'x'), (9,4,2,'z'), (10,5,4,'y')",
    )
    .unwrap();
    db.execute(
        "INSERT INTO b VALUES (1,1,5,'y'), (2,1,10,'x'), (3,2,8,'x'), (4,2,7,'y'), \
         (5,3,2,'z'), (6,3,NULL,'x'), (7,4,4,'y'), (8,4,9,'x'), (9,NULL,6,'z'), (10,6,1,'x')",
    )
    .unwrap();
    (dir, db)
}

#[test]
fn an_inner_join_with_a_condition_on_both_sides() {
    let (_d, db) = setup();
    let q =
        |on: &str| format!("SELECT a.id, b.id FROM a JOIN b ON a.k = b.k AND {on} ORDER BY 1, 2");
    assert_eq!(
        rows(&db, &q("a.v > b.v")),
        s(&[&["1", "1"], &["7", "5"], &["8", "7"]])
    );
    assert_eq!(
        rows(&db, &q("a.v <> b.v")),
        s(&[
            &["1", "1"],
            &["2", "2"],
            &["3", "3"],
            &["4", "3"],
            &["7", "5"],
            &["8", "7"],
            &["9", "7"],
            &["9", "8"],
        ])
    );
    assert_eq!(
        rows(&db, &q("a.tag = b.tag")),
        s(&[
            &["1", "2"],
            &["2", "1"],
            &["3", "3"],
            &["4", "4"],
            &["5", "5"],
            &["8", "8"],
        ])
    );
    assert_eq!(
        rows(&db, &q("a.id < b.id")),
        s(&[&["1", "2"], &["3", "4"], &["5", "6"]])
    );
    // a value computed on one side, a disjunction, a NULL in it
    assert_eq!(rows(&db, &q("a.v = b.v * 2")), s(&[&["1", "1"]]));
    assert_eq!(
        rows(&db, &q("(a.v > b.v OR a.tag = b.tag)")),
        s(&[
            &["1", "1"],
            &["1", "2"],
            &["2", "1"],
            &["3", "3"],
            &["4", "4"],
            &["5", "5"],
            &["7", "5"],
            &["8", "7"],
            &["8", "8"],
        ])
    );
    assert_eq!(
        rows(&db, &q("a.v > b.v AND b.v < 8")),
        s(&[&["1", "1"], &["7", "5"], &["8", "7"],])
    );
    // the same pair written for the other table first
    assert_eq!(
        rows(
            &db,
            "SELECT a.id, b.id FROM a JOIN b ON b.k = a.k AND b.v > a.v ORDER BY 1, 2"
        ),
        s(&[
            &["2", "2"],
            &["3", "3"],
            &["4", "3"],
            &["9", "7"],
            &["9", "8"]
        ])
    );
    // with a WHERE, a LIMIT, an OFFSET, an expression in the SELECT list
    assert_eq!(
        rows(
            &db,
            "SELECT a.id, b.id FROM a JOIN b ON a.k = b.k AND a.v > b.v \
             WHERE a.id < 8 ORDER BY 1, 2 LIMIT 5"
        ),
        s(&[&["1", "1"], &["7", "5"]])
    );
    assert_eq!(
        rows(
            &db,
            "SELECT a.id, b.id FROM a JOIN b ON a.k = b.k AND a.v > b.v \
             ORDER BY 1, 2 LIMIT 4 OFFSET 3"
        ),
        Vec::<Vec<String>>::new()
    );
    assert_eq!(
        rows(
            &db,
            "SELECT a.id, b.id FROM a JOIN b ON a.k = b.k AND a.v > b.v \
             ORDER BY 2 DESC, 1 LIMIT 100"
        ),
        s(&[&["8", "7"], &["7", "5"], &["1", "1"]])
    );
    assert_eq!(
        rows(
            &db,
            "SELECT a.id, b.v + a.v AS t, 1 FROM a JOIN b ON a.k = b.k AND a.v > b.v \
             ORDER BY t, 1"
        ),
        s(&[&["7", "5", "1"], &["8", "13", "1"], &["1", "15", "1"]])
    );
    assert_eq!(
        rows(
            &db,
            "SELECT a.id, b.id, a.v - b.v AS d FROM a JOIN b ON a.k = b.k AND a.v >= b.v \
             ORDER BY d DESC, 1, 2"
        ),
        s(&[
            &["1", "1", "5"],
            &["8", "7", "5"],
            &["7", "5", "1"],
            &["1", "2", "0"],
            &["2", "1", "0"],
            &["3", "4", "0"],
            &["4", "4", "0"],
            &["8", "8", "0"],
        ])
    );
    // the primary key is the key
    let pk =
        |on: &str| format!("SELECT a.id, b.id FROM a JOIN b ON a.id = b.id AND {on} ORDER BY 1, 2");
    assert_eq!(
        rows(&db, &pk("a.v > b.v")),
        s(&[&["1", "1"], &["10", "10"]])
    );
    assert_eq!(
        rows(&db, &pk("a.v <> b.v")),
        s(&[
            &["1", "1"],
            &["2", "2"],
            &["3", "3"],
            &["7", "7"],
            &["9", "9"],
            &["10", "10"],
        ])
    );
    assert_eq!(
        rows(&db, &pk("b.v > 3")),
        s(&[
            &["1", "1"],
            &["2", "2"],
            &["3", "3"],
            &["4", "4"],
            &["7", "7"],
            &["8", "8"],
            &["9", "9"],
        ])
    );
    assert_eq!(
        rows(
            &db,
            "SELECT a.id, b.id FROM a JOIN b ON b.id = a.id AND b.v > a.v ORDER BY 1, 2"
        ),
        s(&[&["2", "2"], &["3", "3"], &["7", "7"], &["9", "9"]])
    );
    assert_eq!(
        rows(
            &db,
            "SELECT a.id, b.id FROM a JOIN b ON a.id = b.id AND a.v > b.v WHERE b.id < 8 \
             ORDER BY 1, 2"
        ),
        s(&[&["1", "1"]])
    );
    assert_eq!(
        rows(
            &db,
            "SELECT a.id, b.id FROM a JOIN b ON a.id = b.id AND a.v > b.v ORDER BY 1 DESC \
             LIMIT 3"
        ),
        s(&[&["10", "10"], &["1", "1"]])
    );
    // the path: the equality joins, the rest is not a loop over every pair
    let text = plan(
        &db,
        "SELECT a.id, b.id FROM a JOIN b ON a.k = b.k AND a.v > b.v",
    );
    assert!(text.contains("equi join a.k = b.k"), "{text}");
    assert!(!text.contains("nested loop"), "{text}");
    let text = plan(
        &db,
        "SELECT a.id, b.id FROM a JOIN b ON a.id = b.id AND a.v > b.v ORDER BY a.id LIMIT 10",
    );
    assert!(text.contains("equi join a.id = b.id"), "{text}");
    assert!(!text.contains("nested loop"), "{text}");
}

#[test]
fn outer_joins_with_a_condition_on_both_sides() {
    let (_d, db) = setup();
    let q = |join: &str, on: &str| {
        format!("SELECT a.id, b.id FROM a {join} b ON a.k = b.k AND {on} ORDER BY 1, 2")
    };
    // LEFT: a left row with no right row that passes the condition is kept
    assert_eq!(
        rows(&db, &q("LEFT JOIN", "a.v > b.v")),
        s(&[
            &["1", "1"],
            &["2", "NULL"],
            &["3", "NULL"],
            &["4", "NULL"],
            &["5", "NULL"],
            &["6", "NULL"],
            &["7", "5"],
            &["8", "7"],
            &["9", "NULL"],
            &["10", "NULL"],
        ])
    );
    assert_eq!(
        rows(&db, &q("LEFT JOIN", "a.v <> b.v")),
        s(&[
            &["1", "1"],
            &["2", "2"],
            &["3", "3"],
            &["4", "3"],
            &["5", "NULL"],
            &["6", "NULL"],
            &["7", "5"],
            &["8", "7"],
            &["9", "7"],
            &["9", "8"],
            &["10", "NULL"],
        ])
    );
    assert_eq!(
        rows(&db, &q("LEFT JOIN", "a.tag = b.tag")),
        s(&[
            &["1", "2"],
            &["2", "1"],
            &["3", "3"],
            &["4", "4"],
            &["5", "5"],
            &["6", "NULL"],
            &["7", "NULL"],
            &["8", "8"],
            &["9", "NULL"],
            &["10", "NULL"],
        ])
    );
    assert_eq!(
        rows(&db, &q("LEFT JOIN", "(a.v > b.v OR a.tag = b.tag)")),
        s(&[
            &["1", "1"],
            &["1", "2"],
            &["2", "1"],
            &["3", "3"],
            &["4", "4"],
            &["5", "5"],
            &["6", "NULL"],
            &["7", "5"],
            &["8", "7"],
            &["8", "8"],
            &["9", "NULL"],
            &["10", "NULL"],
        ])
    );
    // RIGHT and FULL
    assert_eq!(
        rows(&db, &q("RIGHT JOIN", "a.v > b.v")),
        s(&[
            &["NULL", "2"],
            &["NULL", "3"],
            &["NULL", "4"],
            &["NULL", "6"],
            &["NULL", "8"],
            &["NULL", "9"],
            &["NULL", "10"],
            &["1", "1"],
            &["7", "5"],
            &["8", "7"],
        ])
    );
    assert_eq!(
        rows(&db, &q("FULL JOIN", "a.v <> b.v")),
        s(&[
            &["NULL", "4"],
            &["NULL", "6"],
            &["NULL", "9"],
            &["NULL", "10"],
            &["1", "1"],
            &["2", "2"],
            &["3", "3"],
            &["4", "3"],
            &["5", "NULL"],
            &["6", "NULL"],
            &["7", "5"],
            &["8", "7"],
            &["9", "7"],
            &["9", "8"],
            &["10", "NULL"],
        ])
    );
    assert_eq!(
        rows(&db, &q("FULL JOIN", "a.tag = b.tag")),
        s(&[
            &["NULL", "6"],
            &["NULL", "7"],
            &["NULL", "9"],
            &["NULL", "10"],
            &["1", "2"],
            &["2", "1"],
            &["3", "3"],
            &["4", "4"],
            &["5", "5"],
            &["6", "NULL"],
            &["7", "NULL"],
            &["8", "8"],
            &["9", "NULL"],
            &["10", "NULL"],
        ])
    );
    // with WHERE and LIMIT: the WHERE sees the NULL-extended rows
    assert_eq!(
        rows(
            &db,
            "SELECT a.id, b.id FROM a LEFT JOIN b ON a.k = b.k AND a.v > b.v \
             WHERE a.id < 8 ORDER BY 1, 2 LIMIT 5"
        ),
        s(&[
            &["1", "1"],
            &["2", "NULL"],
            &["3", "NULL"],
            &["4", "NULL"],
            &["5", "NULL"],
        ])
    );
    assert_eq!(
        rows(
            &db,
            "SELECT a.id, b.id FROM a LEFT JOIN b ON a.k = b.k AND a.v > b.v \
             WHERE b.id IS NULL ORDER BY 1, 2"
        ),
        s(&[
            &["2", "NULL"],
            &["3", "NULL"],
            &["4", "NULL"],
            &["5", "NULL"],
            &["6", "NULL"],
            &["9", "NULL"],
            &["10", "NULL"],
        ])
    );
    // the primary key is the key
    for join in ["LEFT JOIN", "RIGHT JOIN", "FULL JOIN"] {
        let expected = match join {
            "LEFT JOIN" => s(&[
                &["1", "1"],
                &["2", "NULL"],
                &["3", "NULL"],
                &["4", "NULL"],
                &["5", "NULL"],
                &["6", "NULL"],
                &["7", "NULL"],
                &["8", "NULL"],
                &["9", "NULL"],
                &["10", "10"],
            ]),
            "RIGHT JOIN" => s(&[
                &["NULL", "2"],
                &["NULL", "3"],
                &["NULL", "4"],
                &["NULL", "5"],
                &["NULL", "6"],
                &["NULL", "7"],
                &["NULL", "8"],
                &["NULL", "9"],
                &["1", "1"],
                &["10", "10"],
            ]),
            _ => s(&[
                &["NULL", "2"],
                &["NULL", "3"],
                &["NULL", "4"],
                &["NULL", "5"],
                &["NULL", "6"],
                &["NULL", "7"],
                &["NULL", "8"],
                &["NULL", "9"],
                &["1", "1"],
                &["2", "NULL"],
                &["3", "NULL"],
                &["4", "NULL"],
                &["5", "NULL"],
                &["6", "NULL"],
                &["7", "NULL"],
                &["8", "NULL"],
                &["9", "NULL"],
                &["10", "10"],
            ]),
        };
        assert_eq!(
            rows(
                &db,
                &format!(
                    "SELECT a.id, b.id FROM a {join} b ON a.id = b.id AND a.v > b.v ORDER BY 1, 2"
                )
            ),
            expected,
            "{join}"
        );
    }
    // the path
    for join in ["LEFT JOIN", "RIGHT JOIN", "FULL JOIN"] {
        let text = plan(
            &db,
            &format!("SELECT a.id, b.id FROM a {join} b ON a.k = b.k AND a.v > b.v"),
        );
        // 🚀 0.18.9: LEFT / RIGHT JOIN take the two-table positional path
        // (`tests/test_outer_join_fast_path.rs`); FULL JOIN the general one.
        let wanted = if join == "FULL JOIN" {
            "hash join a.k = b.k, then ON on each matched pair"
        } else {
            "outer equi join a.k = b.k, simple projection"
        };
        assert!(text.contains(wanted), "{join}: {text}");
    }
}

#[test]
fn the_shapes_that_take_the_general_path() {
    let (_d, db) = setup();
    // DISTINCT
    assert_eq!(
        rows(
            &db,
            "SELECT DISTINCT a.k FROM a JOIN b ON a.k = b.k AND a.v > b.v ORDER BY 1"
        ),
        s(&[&["1"], &["3"], &["4"]])
    );
    assert_eq!(
        rows(
            &db,
            "SELECT DISTINCT a.k FROM a LEFT JOIN b ON a.k = b.k AND a.v > b.v ORDER BY 1"
        ),
        s(&[&["NULL"], &["1"], &["2"], &["3"], &["4"], &["5"]])
    );
    // a subquery in WHERE
    assert_eq!(
        rows(
            &db,
            "SELECT a.id FROM a JOIN b ON a.k = b.k AND a.v > b.v \
             WHERE a.id IN (SELECT id FROM a WHERE v > 3) ORDER BY 1"
        ),
        s(&[&["1"], &["8"]])
    );
    assert_eq!(
        rows(
            &db,
            "SELECT a.id FROM a LEFT JOIN b ON a.k = b.k AND a.v > b.v \
             WHERE a.id IN (SELECT id FROM a WHERE v > 3) ORDER BY 1"
        ),
        s(&[&["1"], &["2"], &["3"], &["4"], &["8"], &["10"]])
    );
    // the same table twice
    assert_eq!(
        rows(
            &db,
            "SELECT x.id, y.id FROM a x JOIN a y ON x.k = y.k AND x.v <> y.v ORDER BY 1, 2"
        ),
        s(&[&["1", "2"], &["2", "1"], &["8", "9"], &["9", "8"]])
    );
    assert_eq!(
        rows(
            &db,
            "SELECT x.id, y.id FROM a x LEFT JOIN a y ON x.k = y.k AND x.v <> y.v ORDER BY 1, 2"
        ),
        s(&[
            &["1", "2"],
            &["2", "1"],
            &["3", "NULL"],
            &["4", "NULL"],
            &["5", "NULL"],
            &["6", "NULL"],
            &["7", "NULL"],
            &["8", "9"],
            &["9", "8"],
            &["10", "NULL"],
        ])
    );
    // aggregates
    assert_eq!(
        rows(
            &db,
            "SELECT a.tag, COUNT(*), SUM(b.v) FROM a JOIN b ON a.k = b.k AND a.v > b.v \
             GROUP BY a.tag ORDER BY 1"
        ),
        s(&[&["x", "2", "9"], &["y", "1", "2"]])
    );
    assert_eq!(
        rows(
            &db,
            "SELECT a.tag, COUNT(*) FROM a LEFT JOIN b ON a.k = b.k AND a.v > b.v \
             GROUP BY a.tag ORDER BY 1"
        ),
        s(&[&["x", "4"], &["y", "4"], &["z", "2"]])
    );
    // three tables
    assert_eq!(
        rows(
            &db,
            "SELECT a.id, b.id, c.id FROM a JOIN b ON a.k = b.k AND a.v > b.v \
             JOIN a c ON c.k = b.k AND c.v < b.v ORDER BY 1, 2, 3"
        ),
        s(&[&["8", "7", "9"]])
    );
    assert_eq!(
        rows(
            &db,
            "SELECT a.id, b.id, c.id FROM a JOIN b ON a.k = b.k AND a.v > b.v \
             JOIN a c ON c.k = b.k AND c.v < b.v WHERE a.id > 2 ORDER BY 1, 2, 3 LIMIT 6"
        ),
        s(&[&["8", "7", "9"]])
    );
    // the path of a statement the two-table path leaves alone (a subquery in
    // the SELECT list): the equality joins, the rest is no loop over every
    // pair
    let sql =
        "SELECT a.id, b.id, (SELECT MAX(id) FROM b) FROM a JOIN b ON a.k = b.k AND a.v > b.v \
              ORDER BY 1, 2";
    assert_eq!(
        rows(&db, sql),
        s(&[&["1", "1", "10"], &["7", "5", "10"], &["8", "7", "10"]])
    );
    let text = plan(&db, sql);
    assert!(
        text.contains("hash join a.k = b.k, then ON on each matched pair"),
        "{text}"
    );
    assert!(!text.contains("nested loop"), "{text}");
}

/// Two 8192-row tables; `k` repeats every 1024 rows in both, so each row of
/// one table meets eight rows of the other — and the nested loop met all
/// 8192.
fn large() -> (TempDir, Database) {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    db.execute("CREATE TABLE a (id INT PRIMARY KEY, k INT, v INT)")
        .unwrap();
    db.execute("CREATE TABLE b (id INT PRIMARY KEY, k INT, v INT)")
        .unwrap();
    db.execute("INSERT INTO a VALUES (1, 1, 1)").unwrap();
    db.execute("INSERT INTO b VALUES (1, 1, 3)").unwrap();
    let mut add = 1;
    for _ in 0..13 {
        db.execute(&format!(
            "INSERT INTO a SELECT id + {add}, (id + {add}) % 1024, (id + {add}) % 97 FROM a"
        ))
        .unwrap();
        db.execute(&format!(
            "INSERT INTO b SELECT id + {add}, (id + {add}) % 1024, ((id + {add}) * 3) % 97 FROM b"
        ))
        .unwrap();
        add *= 2;
    }
    assert_eq!(rows(&db, "SELECT COUNT(*) FROM a"), s(&[&["8192"]]));
    assert_eq!(rows(&db, "SELECT COUNT(*) FROM b"), s(&[&["8192"]]));
    (dir, db)
}

/// (rows of `a JOIN b ON a.k = b.k AND a.v > b.v`, rows of `a` that match
/// none of `b`, rows of `b` that match none of `a`), from the formulas.
fn expected() -> (usize, usize, usize) {
    // The rows of one table a row of the other can meet: those with its `k`.
    let partners = |id: i64| {
        let first = match id % 1024 {
            0 => 1024,
            k => k,
        };
        (first..=8192).step_by(1024)
    };
    let passes = |a: i64, b: i64| a % 97 > (b * 3) % 97;
    let mut inner = 0;
    let mut left = 0;
    for a in 1..=8192i64 {
        let mut any = false;
        for b in partners(a) {
            if passes(a, b) {
                inner += 1;
                any = true;
            }
        }
        if !any {
            left += 1;
        }
    }
    let mut right = 0;
    for b in 1..=8192i64 {
        if !partners(b).any(|a| passes(a, b)) {
            right += 1;
        }
    }
    (inner, left, right)
}

#[test]
fn two_tables_do_not_go_through_every_pair() {
    let (_d, db) = large();
    let (inner, left, right) = expected();
    assert!(
        inner > 3000 && left > 0 && right > 0,
        "{inner} joined rows, {left} left rows and {right} right rows without a match"
    );

    let timed = |sql: &str, expected: usize| {
        let started = Instant::now();
        let got = rows(&db, sql).len();
        let elapsed = started.elapsed();
        assert_eq!(got, expected, "{sql}");
        // 0.18.7: 12 seconds per statement for half as many rows, in a
        // release build.
        assert!(
            elapsed.as_secs() < 10,
            "{sql}: {:?} for {} joined rows",
            elapsed,
            expected
        );
    };
    let on = "ON a.k = b.k AND a.v > b.v";
    timed(&format!("SELECT a.id, b.id FROM a JOIN b {on}"), inner);
    timed(
        &format!("SELECT a.id, b.id FROM a LEFT JOIN b {on}"),
        inner + left,
    );
    timed(
        &format!("SELECT a.id, b.id FROM a RIGHT JOIN b {on}"),
        inner + right,
    );
    timed(
        &format!("SELECT a.id, b.id FROM a FULL JOIN b {on}"),
        inner + left + right,
    );
    timed(
        &format!("SELECT a.id, b.id FROM a JOIN b {on} ORDER BY a.id, b.id"),
        inner,
    );
}
