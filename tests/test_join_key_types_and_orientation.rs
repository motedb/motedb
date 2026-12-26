//! 🔴 0.18.8 regression — what a join is keyed on, how the condition is
//! written, and which path takes it.
//!
//! * A join on a **TEXT primary key** answered with no row: the two-table
//!   fast path resolved the join value as an integer key and dropped every
//!   other value (`orders JOIN customers ON orders.customer_id =
//!   customers.id` → 0 rows, 3 expected).
//! * The same for a join on a **TIMESTAMP, DATE or BLOB column**: the hash
//!   keys knew integers, floats, text and booleans — a value of any other
//!   type matched nothing. An inner join returned no row, a `LEFT JOIN` NULL
//!   on every row, a three-table chain came back empty, and a `GROUP BY`
//!   over such a join had no group.
//! * A DATE column and a TIMESTAMP column compare by the **day** of the
//!   timestamp, as everywhere else in the engine.
//! * Performance, not correctness: the two-table fast path took the pair in
//!   the order it is written for the order of the two sides — `FROM t JOIN u
//!   ON u.t_id = t.id` (the right table's column first) declined into the
//!   general path; so did every join without an `ORDER BY`, every aggregate
//!   over a self-join under two aliases, and an `ORDER BY` ordinal over a
//!   joined aggregate.
//!
//! The expected values agree with SQLite on the same data where SQLite has
//! the types.

use motedb::types::Value;
use motedb::{Database, QueryResult};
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

/// Rows of text, written as in the SQL.
fn s(expected: &[&[&str]]) -> Vec<Vec<String>> {
    expected
        .iter()
        .map(|r| r.iter().map(|v| v.to_string()).collect())
        .collect()
}

/// Whether the plan has a step on the general path's hash joins — the ones
/// that build a `SqlRow` per side. (The vectorized path's own description
/// says "batch hash join"; that one is not it.)
fn on_general_hash_join(text: &str) -> bool {
    text.contains(" join hash join ") || text.contains(" hash join on a computed key ")
}

/// Every step of a plan, for substring asserts.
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

fn setup() -> (TempDir, Database) {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    db.execute("CREATE TABLE customers (id TEXT PRIMARY KEY, name TEXT, city TEXT)")
        .unwrap();
    db.execute(
        "INSERT INTO customers VALUES ('C-1','ann','X'), ('C-2','bob','Y'), ('C-3','cy',NULL)",
    )
    .unwrap();
    db.execute("CREATE TABLE orders (id INT PRIMARY KEY, customer_id TEXT, amount INT)")
        .unwrap();
    db.execute(
        "INSERT INTO orders VALUES (1,'C-1',10), (2,'C-2',20), (3,'C-9',30), (4,'C-1',40), (5,NULL,50)",
    )
    .unwrap();
    db.execute("CREATE TABLE cities (id TEXT PRIMARY KEY, name TEXT)")
        .unwrap();
    db.execute("INSERT INTO cities VALUES ('X','xville'), ('Y','ytown'), ('Z','ztown')")
        .unwrap();
    db.execute("CREATE TABLE a (id INT PRIMARY KEY, ts TIMESTAMP, d DATE, bl BLOB, s TEXT)")
        .unwrap();
    db.execute(
        "INSERT INTO a VALUES \
         (1,'2024-01-01 10:00:00','2024-01-01',x'0102','x'), \
         (2,'2024-01-02 10:00:00','2024-01-02',x'0304','y'), \
         (3,'2024-01-01 10:00:00','2024-01-01',x'0102','x'), \
         (4,NULL,NULL,NULL,NULL)",
    )
    .unwrap();
    db.execute("CREATE TABLE b (id INT PRIMARY KEY, ts TIMESTAMP, d DATE, bl BLOB, s TEXT)")
        .unwrap();
    db.execute(
        "INSERT INTO b VALUES \
         (10,'2024-01-01 10:00:00','2024-01-01',x'0102','x'), \
         (11,'2024-01-03 10:00:00','2024-01-03',x'0304','y'), \
         (12,'2024-01-01 00:00:00','2024-01-01',NULL,'z'), \
         (13,'2024-01-02 10:00:00','2024-01-02',x'0102',NULL)",
    )
    .unwrap();
    (dir, db)
}

#[test]
fn a_join_on_a_text_primary_key() {
    let (_d, db) = setup();
    let pairs = s(&[&["1", "ann"], &["2", "bob"], &["4", "ann"]]);
    // the primary key is the right table's, the condition written either way
    for on in ["ON o.customer_id = c.id", "ON c.id = o.customer_id"] {
        assert_eq!(
            rows(
                &db,
                &format!("SELECT o.id, c.name FROM orders o JOIN customers c {on} ORDER BY o.id")
            ),
            pairs,
            "{on}"
        );
    }
    // without an ORDER BY, with a LIMIT
    assert_eq!(
        rows(
            &db,
            "SELECT o.id, c.name FROM orders o JOIN customers c ON o.customer_id = c.id LIMIT 2"
        ),
        pairs[..2].to_vec()
    );
    assert_eq!(
        rows(
            &db,
            "SELECT o.id, c.name FROM orders o JOIN customers c ON o.customer_id = c.id \
             ORDER BY o.id LIMIT 2 OFFSET 1"
        ),
        s(&[&["2", "bob"], &["4", "ann"]])
    );
    // the table with the primary key written first
    assert_eq!(
        rows(
            &db,
            "SELECT o.id, c.name FROM customers c JOIN orders o ON o.customer_id = c.id ORDER BY o.id"
        ),
        pairs
    );
    assert_eq!(
        rows(
            &db,
            "SELECT * FROM orders o JOIN customers c ON o.customer_id = c.id ORDER BY o.id"
        ),
        s(&[
            &["1", "C-1", "10", "C-1", "ann", "X"],
            &["2", "C-2", "20", "C-2", "bob", "Y"],
            &["4", "C-1", "40", "C-1", "ann", "X"],
        ])
    );
    assert_eq!(
        rows(
            &db,
            "SELECT COUNT(*) FROM orders o JOIN customers c ON o.customer_id = c.id"
        ),
        s(&[&["3"]])
    );
    // with a filter, an aggregate, a third table
    assert_eq!(
        rows(
            &db,
            "SELECT o.id, c.name FROM orders o JOIN customers c ON o.customer_id = c.id \
             WHERE c.city = 'X' ORDER BY o.id"
        ),
        s(&[&["1", "ann"], &["4", "ann"]])
    );
    assert_eq!(
        rows(
            &db,
            "SELECT c.name, COUNT(*), SUM(o.amount) FROM orders o JOIN customers c \
             ON c.id = o.customer_id GROUP BY c.name ORDER BY 1"
        ),
        s(&[&["ann", "2", "50"], &["bob", "1", "20"]])
    );
    assert_eq!(
        rows(
            &db,
            "SELECT o.id, ci.name FROM orders o JOIN customers c ON o.customer_id = c.id \
             JOIN cities ci ON c.city = ci.id ORDER BY o.id"
        ),
        s(&[&["1", "xville"], &["2", "ytown"], &["4", "xville"]])
    );
    // outer joins
    assert_eq!(
        rows(
            &db,
            "SELECT o.id, c.name FROM orders o LEFT JOIN customers c ON o.customer_id = c.id \
             ORDER BY o.id"
        ),
        s(&[
            &["1", "ann"],
            &["2", "bob"],
            &["3", "NULL"],
            &["4", "ann"],
            &["5", "NULL"],
        ])
    );
}

#[test]
fn a_join_on_a_timestamp_date_or_blob_column() {
    let (_d, db) = setup();
    // inner, the condition written either way
    let keys: [(&str, Vec<Vec<String>>); 3] = [
        ("ts", s(&[&["1", "10"], &["2", "13"], &["3", "10"]])),
        (
            "d",
            s(&[
                &["1", "10"],
                &["1", "12"],
                &["2", "13"],
                &["3", "10"],
                &["3", "12"],
            ]),
        ),
        (
            "bl",
            s(&[
                &["1", "10"],
                &["1", "13"],
                &["2", "11"],
                &["3", "10"],
                &["3", "13"],
            ]),
        ),
    ];
    for (column, want) in &keys {
        for on in [
            format!("ON a.{column} = b.{column}"),
            format!("ON b.{column} = a.{column}"),
        ] {
            assert_eq!(
                rows(
                    &db,
                    &format!("SELECT a.id, b.id FROM a JOIN b {on} ORDER BY a.id, b.id")
                ),
                *want,
                "{on}"
            );
        }
    }
    assert_eq!(
        rows(&db, "SELECT COUNT(*) FROM a JOIN b ON a.d = b.d"),
        s(&[&["5"]])
    );
    // left
    assert_eq!(
        rows(
            &db,
            "SELECT a.id, b.id FROM a LEFT JOIN b ON a.ts = b.ts ORDER BY a.id, b.id"
        ),
        s(&[&["1", "10"], &["2", "13"], &["3", "10"], &["4", "NULL"]])
    );
    assert_eq!(
        rows(
            &db,
            "SELECT a.id, b.id FROM a LEFT JOIN b ON a.d = b.d ORDER BY a.id, b.id"
        ),
        s(&[
            &["1", "10"],
            &["1", "12"],
            &["2", "13"],
            &["3", "10"],
            &["3", "12"],
            &["4", "NULL"],
        ])
    );
    assert_eq!(
        rows(
            &db,
            "SELECT a.id, b.id FROM a LEFT JOIN b ON a.bl = b.bl ORDER BY a.id, b.id"
        ),
        s(&[
            &["1", "10"],
            &["1", "13"],
            &["2", "11"],
            &["3", "10"],
            &["3", "13"],
            &["4", "NULL"],
        ])
    );
    // right and full
    assert_eq!(
        rows(
            &db,
            "SELECT a.id, b.id FROM a RIGHT JOIN b ON a.d = b.d ORDER BY a.id, b.id"
        ),
        s(&[
            &["NULL", "11"],
            &["1", "10"],
            &["1", "12"],
            &["2", "13"],
            &["3", "10"],
            &["3", "12"],
        ])
    );
    assert_eq!(
        rows(
            &db,
            "SELECT a.id, b.id FROM a FULL JOIN b ON a.bl = b.bl ORDER BY a.id, b.id"
        ),
        s(&[
            &["NULL", "12"],
            &["1", "10"],
            &["1", "13"],
            &["2", "11"],
            &["3", "10"],
            &["3", "13"],
            &["4", "NULL"],
        ])
    );
    // grouped
    for (on, want) in [
        ("ON a.ts = b.ts", s(&[&["x", "2"], &["y", "1"]])),
        ("ON a.d = b.d", s(&[&["x", "4"], &["y", "1"]])),
        ("ON a.bl = b.bl", s(&[&["x", "4"], &["y", "1"]])),
    ] {
        assert_eq!(
            rows(
                &db,
                &format!("SELECT a.s, COUNT(*) FROM a JOIN b {on} GROUP BY a.s ORDER BY 1")
            ),
            want,
            "{on}"
        );
    }
    // a third table, keyed on a DATE and on a BLOB
    assert_eq!(
        rows(
            &db,
            "SELECT a.id, b.id, c.id FROM a JOIN b ON a.ts = b.ts JOIN a c ON c.d = b.d \
             ORDER BY 1, 2, 3"
        ),
        s(&[
            &["1", "10", "1"],
            &["1", "10", "3"],
            &["2", "13", "2"],
            &["3", "10", "1"],
            &["3", "10", "3"],
        ])
    );
    assert_eq!(
        rows(
            &db,
            "SELECT a.id, b.id, c.id FROM a JOIN b ON a.s = b.s JOIN a c ON c.bl = b.bl \
             ORDER BY 1, 2, 3"
        ),
        s(&[
            &["1", "10", "1"],
            &["1", "10", "3"],
            &["2", "11", "2"],
            &["3", "10", "1"],
            &["3", "10", "3"],
        ])
    );
}

#[test]
fn a_date_column_and_a_timestamp_column_compare_by_day() {
    let (_d, db) = setup();
    // b10 and b12 are both on 2024-01-01, b13 on 2024-01-02
    let by_day = s(&[
        &["1", "10"],
        &["1", "12"],
        &["2", "13"],
        &["3", "10"],
        &["3", "12"],
    ]);
    for on in ["ON a.d = b.ts", "ON b.ts = a.d"] {
        assert_eq!(
            rows(
                &db,
                &format!("SELECT a.id, b.id FROM a JOIN b {on} ORDER BY a.id, b.id")
            ),
            by_day,
            "{on}"
        );
    }
    assert_eq!(
        rows(
            &db,
            "SELECT a.id, b.id FROM a LEFT JOIN b ON a.d = b.ts ORDER BY a.id, b.id"
        ),
        s(&[
            &["1", "10"],
            &["1", "12"],
            &["2", "13"],
            &["3", "10"],
            &["3", "12"],
            &["4", "NULL"],
        ])
    );
    assert_eq!(
        rows(
            &db,
            "SELECT a.id, b.id, c.id FROM a JOIN b ON a.s = b.s JOIN a c ON c.d = b.ts \
             ORDER BY 1, 2, 3"
        ),
        s(&[
            &["1", "10", "1"],
            &["1", "10", "3"],
            &["3", "10", "1"],
            &["3", "10", "3"],
        ])
    );
    // a timestamp and the number of its microseconds
    db.execute("CREATE TABLE n (id INT PRIMARY KEY, v INT)")
        .unwrap();
    db.execute("INSERT INTO n VALUES (2, 1704103200000000), (3, 1704189600000000)")
        .unwrap();
    assert_eq!(
        rows(
            &db,
            "SELECT n.id, b.id FROM n JOIN b ON n.v = b.ts ORDER BY 1, 2"
        ),
        s(&[&["2", "10"], &["3", "13"]])
    );
}

#[test]
fn an_int_column_takes_a_timestamp_as_its_microseconds() {
    let (_d, db) = setup();
    // 0.18.7: every row got 0 — validation accepted the timestamp for an INT
    // column, and the integer encoder had no arm for it
    db.execute("CREATE TABLE n (id INT PRIMARY KEY, v INT)")
        .unwrap();
    db.execute("INSERT INTO n SELECT id, ts FROM b WHERE ts IS NOT NULL")
        .unwrap();
    assert_eq!(
        rows(&db, "SELECT id FROM n WHERE v = 0"),
        Vec::<Vec<String>>::new()
    );
    assert_eq!(
        rows(
            &db,
            "SELECT COUNT(*) FROM n JOIN b ON n.id = b.id AND n.v = b.ts"
        ),
        s(&[&["4"]])
    );
}

#[test]
fn the_way_the_condition_is_written_does_not_choose_the_path() {
    let (_d, db) = setup();
    // the right table's column first: no step on the general path
    for on in ["ON o.customer_id = c.id", "ON c.id = o.customer_id"] {
        let text = plan(
            &db,
            &format!("SELECT o.id, c.name FROM orders o JOIN customers c {on} ORDER BY o.id"),
        );
        assert!(text.contains("simple projection"), "{on}: {text}");
        assert!(!on_general_hash_join(&text), "{on}: {text}");
    }
    for on in ["ON a.ts = b.ts", "ON b.ts = a.ts"] {
        let text = plan(
            &db,
            &format!("SELECT a.id, b.id FROM a JOIN b {on} ORDER BY a.id"),
        );
        assert!(text.contains("simple projection"), "{on}: {text}");
        assert!(!on_general_hash_join(&text), "{on}: {text}");
    }
    // an ordinal over a joined aggregate
    let sql = "SELECT c.name, COUNT(*) FROM orders o JOIN customers c ON o.customer_id = c.id \
               GROUP BY c.name ORDER BY 2 DESC, 1 LIMIT 1";
    let text = plan(&db, sql);
    assert!(
        text.contains("multi_way_inner_join") || text.contains("vec_equi_join_gb"),
        "{text}"
    );
    assert_eq!(rows(&db, sql), s(&[&["ann", "2"]]));
}

#[test]
fn a_join_without_order_by_and_a_self_join_under_two_aliases() {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    db.execute("CREATE TABLE t (id INT PRIMARY KEY, k INT, v INT)")
        .unwrap();
    db.execute("INSERT INTO t VALUES (1,1,10), (2,2,20), (3,1,30), (4,3,40), (5,NULL,50)")
        .unwrap();
    // no ORDER BY: the two-table fast path
    let text = plan(&db, "SELECT t.id, c.id FROM t JOIN t c ON c.id = t.id");
    assert!(text.contains("simple projection"), "{text}");
    assert!(!on_general_hash_join(&text), "{text}");
    assert_eq!(
        rows(&db, "SELECT t.id, c.id FROM t JOIN t c ON c.id = t.id"),
        s(&[
            &["1", "1"],
            &["2", "2"],
            &["3", "3"],
            &["4", "4"],
            &["5", "5"]
        ])
    );
    assert_eq!(
        rows(&db, "SELECT t.id, c.id FROM t JOIN t c ON c.k = t.k"),
        s(&[
            &["1", "1"],
            &["1", "3"],
            &["2", "2"],
            &["3", "1"],
            &["3", "3"],
            &["4", "4"]
        ])
    );
    assert_eq!(
        rows(
            &db,
            "SELECT t.id, c.id FROM t JOIN t c ON c.k = t.k LIMIT 3 OFFSET 1"
        ),
        s(&[&["1", "3"], &["2", "2"], &["3", "1"]])
    );
    // an aggregate over a self-join under two aliases: the multi-way path
    for sql in [
        "SELECT COUNT(*) FROM t a JOIN t b ON b.id = a.id",
        "SELECT a.k, COUNT(*) FROM t a JOIN t b ON b.id = a.id GROUP BY a.k ORDER BY 1",
        "SELECT a.k, COUNT(*) FROM t a JOIN t b ON b.id = a.id GROUP BY a.k ORDER BY 1 LIMIT 2",
    ] {
        // the vectorized executor takes the grouped shapes on its own path
        let text = plan(&db, sql);
        assert!(
            text.contains("multi_way_inner_join") || text.contains("vec_equi_join_gb"),
            "{sql}: {text}"
        );
        assert!(!on_general_hash_join(&text), "{sql}: {text}");
    }
    assert_eq!(
        rows(&db, "SELECT COUNT(*) FROM t a JOIN t b ON b.id = a.id"),
        s(&[&["5"]])
    );
    assert_eq!(
        rows(
            &db,
            "SELECT a.k, COUNT(*) FROM t a JOIN t b ON b.id = a.id GROUP BY a.k ORDER BY 1"
        ),
        s(&[&["NULL", "1"], &["1", "2"], &["2", "1"], &["3", "1"]])
    );
    assert_eq!(
        rows(
            &db,
            "SELECT a.k, COUNT(*) FROM t a JOIN t b ON b.id = a.id GROUP BY a.k ORDER BY 1 LIMIT 2"
        ),
        s(&[&["NULL", "1"], &["1", "2"]])
    );
}
