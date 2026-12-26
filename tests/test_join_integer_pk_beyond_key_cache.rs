//! 🔴 0.18.8 regression — a join into a table whose primary key is an
//! integer the user provides.
//!
//! * The two-table fast path resolved the join value in the primary-key
//!   cache. That cache is bounded (`pk_lookup_capacity`, 5000 rows by
//!   default) and a miss was taken for "no such row": past the capacity the
//!   join answered with the last rows of the table only. A table of 32768
//!   rows, `c JOIN p ON c.cid = p.id WHERE c.cid < 10` gave no row; with
//!   `ORDER BY c.cid LIMIT 5` it gave the ids from 27769 on. A table of an
//!   integer primary key keeps every row under the key itself — that is what
//!   the join reads now, whatever the size of the table.
//! * A row found under a key is the row of that key only when its key column
//!   says so. A key beyond the 32 bits a table has was matched by its low
//!   bits: `4294967306` joined the row with the primary key 10.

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

/// `p`: 16384 rows under a primary key the user provides (more than any
/// `pk_lookup_capacity`); `v` is `id % 1000`. `c`: one row per row of `p`.
fn setup() -> (TempDir, Database) {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    db.execute("CREATE TABLE p (id INT PRIMARY KEY, v INT)")
        .unwrap();
    db.execute("INSERT INTO p VALUES (1, 1)").unwrap();
    let mut add = 1;
    for _ in 0..14 {
        db.execute(&format!(
            "INSERT INTO p SELECT id + {add}, (id + {add}) % 1000 FROM p"
        ))
        .unwrap();
        add *= 2;
    }
    assert_eq!(
        rows(&db, "SELECT COUNT(*), MIN(id), MAX(id) FROM p"),
        s(&[&["16384", "1", "16384"]])
    );
    db.execute("CREATE TABLE c (cid INT, w INT)").unwrap();
    db.execute("INSERT INTO c SELECT id, id * 2 FROM p")
        .unwrap();
    (dir, db)
}

fn ids(expected: &[&str]) -> Vec<Vec<String>> {
    expected.iter().map(|i| vec![i.to_string()]).collect()
}

#[test]
fn every_row_of_a_large_table_is_found() {
    let (_d, db) = setup();
    // the rows the cache used to lose
    assert_eq!(
        rows(
            &db,
            "SELECT c.cid FROM c JOIN p ON c.cid = p.id WHERE c.cid < 10 ORDER BY 1"
        ),
        ids(&["1", "2", "3", "4", "5", "6", "7", "8", "9"])
    );
    assert_eq!(
        rows(
            &db,
            "SELECT c.cid, p.v FROM c JOIN p ON c.cid = p.id WHERE c.cid IN (2, 9000, 16000) \
             ORDER BY 1"
        ),
        s(&[&["2", "2"], &["9000", "0"], &["16000", "0"]])
    );
    // with an ORDER BY, a LIMIT, an OFFSET
    assert_eq!(
        rows(
            &db,
            "SELECT c.cid FROM c JOIN p ON c.cid = p.id ORDER BY 1 LIMIT 5"
        ),
        ids(&["1", "2", "3", "4", "5"])
    );
    assert_eq!(
        rows(
            &db,
            "SELECT c.cid FROM c JOIN p ON c.cid = p.id ORDER BY 1 DESC LIMIT 3"
        ),
        ids(&["16384", "16383", "16382"])
    );
    assert_eq!(
        rows(
            &db,
            "SELECT c.cid FROM c JOIN p ON c.cid = p.id ORDER BY c.cid LIMIT 3 OFFSET 16380"
        ),
        ids(&["16381", "16382", "16383"])
    );
    // counts
    assert_eq!(
        rows(
            &db,
            "SELECT COUNT(*) FROM c JOIN p ON c.cid = p.id WHERE c.cid < 15000"
        ),
        s(&[&["14999"]])
    );
    assert_eq!(
        rows(&db, "SELECT COUNT(*) FROM c JOIN p ON c.cid = p.id"),
        s(&[&["16384"]])
    );
    // the table with the primary key written first, the condition the other way
    assert_eq!(
        rows(
            &db,
            "SELECT p.id FROM p JOIN c ON p.id = c.cid WHERE c.cid < 4 ORDER BY 1"
        ),
        ids(&["1", "2", "3"])
    );
    assert_eq!(
        rows(
            &db,
            "SELECT c.cid FROM c JOIN p ON p.id = c.cid WHERE c.cid < 4 ORDER BY 1"
        ),
        ids(&["1", "2", "3"])
    );
    // the whole join, unordered
    assert_eq!(
        rows(
            &db,
            "SELECT COUNT(*), MIN(c.cid), MAX(p.v) FROM (SELECT c.cid, p.v FROM c JOIN p \
             ON c.cid = p.id) x"
        ),
        s(&[&["16384", "1", "999"]])
    );
}

#[test]
fn rows_deleted_and_inserted_again() {
    let (_d, db) = setup();
    db.execute("DELETE FROM p WHERE id = 3 OR id = 16000")
        .unwrap();
    assert_eq!(
        rows(
            &db,
            "SELECT c.cid FROM c JOIN p ON c.cid = p.id WHERE c.cid IN (2, 3, 4, 16000) \
             ORDER BY 1"
        ),
        ids(&["2", "4"])
    );
    db.execute("INSERT INTO p VALUES (3, 333), (16000, 1)")
        .unwrap();
    assert_eq!(
        rows(
            &db,
            "SELECT c.cid, p.v FROM c JOIN p ON c.cid = p.id \
             WHERE c.cid IN (2, 3, 4, 16000) ORDER BY 1"
        ),
        s(&[&["2", "2"], &["3", "333"], &["4", "4"], &["16000", "1"]])
    );
}

#[test]
fn only_the_row_of_the_key_counts() {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    db.execute("CREATE TABLE ai (id INT PRIMARY KEY AUTO_INCREMENT, v INT)")
        .unwrap();
    db.execute("INSERT INTO ai (id, v) VALUES (10, 100), (20, 200), (30, 300)")
        .unwrap();
    db.execute("INSERT INTO ai (v) VALUES (400)").unwrap();
    db.execute("CREATE TABLE c (cid INT, w INT)").unwrap();
    db.execute(
        "INSERT INTO c VALUES (10, 1), (20, 2), (30, 3), (40, 4), (99, 5), (4294967306, 6), \
         (-4294967286, 7)",
    )
    .unwrap();
    // 4294967306 and -4294967286 are the key 10 spelled with 2^32 too many
    // or too few: no row of the table has either.
    assert_eq!(
        rows(
            &db,
            "SELECT c.cid, ai.id, ai.v FROM c JOIN ai ON c.cid = ai.id ORDER BY 1"
        ),
        s(&[
            &["10", "10", "100"],
            &["20", "20", "200"],
            &["30", "30", "300"]
        ])
    );
    assert_eq!(
        rows(
            &db,
            "SELECT c.cid, ai.id FROM c LEFT JOIN ai ON c.cid = ai.id ORDER BY 1"
        ),
        s(&[
            &["-4294967286", "NULL"],
            &["10", "10"],
            &["20", "20"],
            &["30", "30"],
            &["40", "NULL"],
            &["99", "NULL"],
            &["4294967306", "NULL"],
        ])
    );

    // A negative key and one from 2^31 up share a place in a table: a table
    // holds one of the two. Each joins as itself.
    db.execute("CREATE TABLE neg (id INT PRIMARY KEY, v INT)")
        .unwrap();
    db.execute("INSERT INTO neg VALUES (-5, 50), (7, 70), (2147483648, 1)")
        .unwrap();
    db.execute("CREATE TABLE cn (cid INT, w INT)").unwrap();
    db.execute("INSERT INTO cn VALUES (-5, 1), (7, 2), (2147483648, 3), (5, 4), (-2147483648, 5)")
        .unwrap();
    assert_eq!(
        rows(
            &db,
            "SELECT cn.cid, neg.v FROM cn JOIN neg ON cn.cid = neg.id ORDER BY 1"
        ),
        s(&[&["-5", "50"], &["7", "70"], &["2147483648", "1"]])
    );
    assert_eq!(
        rows(
            &db,
            "SELECT cn.cid, neg.v FROM cn JOIN neg ON neg.id = cn.cid WHERE cn.cid > 0 \
             ORDER BY 1"
        ),
        s(&[&["7", "70"], &["2147483648", "1"]])
    );
}
