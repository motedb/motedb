//! 🔴 0.18.8 regression — joins of a table with itself under an alias, and
//! join conditions that name one side only.
//!
//! * `FROM t JOIN t c`: the qualifier normalization turned every `t.<col>`
//!   into `c.<col>` — `ON c.id = t.id` compared `c.id` with itself,
//!   `t LEFT JOIN t c ON c.k = t.k` answered with all-NULL rows, a three-table
//!   join with such an alias with no row, `COUNT(*)` with 0.
//! * `ON a.k = a.k` (and a `RIGHT` / `FULL` join whose condition names one
//!   side) was taken for an equi-join `a.k = c.k`: 6 pairs where the condition
//!   is true for 20, NULL-extended rows where every row matches.
//! * a column that no table of the join has, in `WHERE`, in `ON`, in `HAVING`:
//!   accepted, and answered with no row.
//! * the vectorized group-by over a join mixed the two sides' keys
//!   (`GROUP BY a.v, b.v`).
//!
//! The expected values agree with SQLite on the same data.

use motedb::types::Value;
use motedb::{Database, QueryResult};
use tempfile::TempDir;

fn setup() -> (TempDir, Database) {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    db.execute("CREATE TABLE t (id INT PRIMARY KEY, k INT, v INT)")
        .unwrap();
    db.execute("INSERT INTO t VALUES (1,1,10), (2,2,20), (3,1,30), (4,3,40), (5,NULL,50)")
        .unwrap();
    db.execute("CREATE TABLE u (id INT PRIMARY KEY, t_id INT, w INT)")
        .unwrap();
    db.execute("INSERT INTO u VALUES (1,1,100), (2,1,101), (3,2,200), (4,9,900)")
        .unwrap();
    (dir, db)
}

fn rows(db: &Database, sql: &str) -> Vec<Vec<String>> {
    let result = db
        .execute(sql)
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .materialize()
        .unwrap();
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

fn is_error(db: &Database, sql: &str, needle: &str) {
    match db.execute(sql) {
        Err(e) => assert!(
            e.to_string().contains(needle),
            "`{sql}`: expected an error mentioning {needle:?}, got {e}"
        ),
        Ok(r) => {
            let shown = format!("{:?}", r.materialize());
            panic!("`{sql}`: expected an error mentioning {needle:?}, got {shown}")
        }
    }
}

#[test]
fn a_table_joined_with_itself_under_an_alias() {
    let (_d, db) = setup();
    assert_eq!(
        rows(
            &db,
            "SELECT t.id, c.id FROM t LEFT JOIN t c ON c.k = t.k ORDER BY t.id, c.id"
        ),
        vec![
            ["1", "1"],
            ["1", "3"],
            ["2", "2"],
            ["3", "1"],
            ["3", "3"],
            ["4", "4"],
            ["5", "NULL"]
        ]
    );
    assert_eq!(
        rows(
            &db,
            "SELECT t.id, c.id FROM t JOIN t c ON c.k = t.k ORDER BY t.id, c.id"
        ),
        vec![
            ["1", "1"],
            ["1", "3"],
            ["2", "2"],
            ["3", "1"],
            ["3", "3"],
            ["4", "4"]
        ]
    );
    assert_eq!(
        rows(
            &db,
            "SELECT t.id, c.id FROM t c JOIN t ON c.id = t.id ORDER BY t.id"
        ),
        vec![["1", "1"], ["2", "2"], ["3", "3"], ["4", "4"], ["5", "5"]]
    );
    assert_eq!(
        rows(&db, "SELECT COUNT(*) FROM t JOIN t c ON c.id = t.id"),
        vec![["5"]]
    );
    assert_eq!(
        rows(&db, "SELECT COUNT(*) FROM t JOIN t c ON c.k = t.k"),
        vec![["6"]]
    );
    assert_eq!(
        rows(&db, "SELECT COUNT(*) FROM t LEFT JOIN t c ON c.k = t.k"),
        vec![["7"]]
    );
    // a third table, with the alias of the first one
    assert_eq!(
        rows(
            &db,
            "SELECT t.id, u.w FROM t JOIN u ON u.t_id = t.id JOIN t c ON c.id = t.id \
             ORDER BY t.id, u.id"
        ),
        vec![["1", "100"], ["1", "101"], ["2", "200"]]
    );
    assert_eq!(
        rows(
            &db,
            "SELECT t.id, c.id, u.w FROM t JOIN u ON u.t_id = t.id \
             JOIN t c ON c.k = t.k AND c.id <> t.id ORDER BY t.id, c.id, u.id"
        ),
        vec![["1", "3", "100"], ["1", "3", "101"]]
    );
    // the same column of both sides, selected under two names
    assert_eq!(
        rows(
            &db,
            "SELECT t.id AS a, c.id AS b FROM t JOIN t c ON c.id = t.id ORDER BY a"
        ),
        vec![["1", "1"], ["2", "2"], ["3", "3"], ["4", "4"], ["5", "5"]]
    );
    // a filter on the un-aliased side
    assert_eq!(
        rows(
            &db,
            "SELECT t.id, c.id FROM t JOIN t c ON c.id = t.id WHERE t.v > 20 ORDER BY t.id"
        ),
        vec![["3", "3"], ["4", "4"], ["5", "5"]]
    );
}

#[test]
fn a_condition_that_names_one_side_only() {
    let (_d, db) = setup();
    // true whenever a.k is not NULL: the four rows of a × all five of c
    let all_pairs: Vec<Vec<String>> = (1..=4)
        .flat_map(|a| (1..=5).map(move |c| vec![a.to_string(), c.to_string()]))
        .collect();
    assert_eq!(
        rows(
            &db,
            "SELECT a.id, c.id FROM t a JOIN t c ON a.k = a.k ORDER BY 1, 2"
        ),
        all_pairs
    );
    assert_eq!(
        rows(&db, "SELECT COUNT(*) FROM t a JOIN t b ON a.k = a.k"),
        vec![["20"]]
    );
    // LEFT / RIGHT / FULL: `a.id = a.id` holds for every row (ids are not
    // NULL) — no row is left unmatched, every pair is there
    let every_pair: Vec<Vec<String>> = (1..=5)
        .flat_map(|a| (1..=5).map(move |c| vec![a.to_string(), c.to_string()]))
        .collect();
    assert_eq!(
        rows(
            &db,
            "SELECT a.id, c.id FROM t a LEFT JOIN t c ON a.id = a.id ORDER BY 1, 2"
        ),
        every_pair
    );
    assert_eq!(
        rows(
            &db,
            "SELECT a.id, c.id FROM t a RIGHT JOIN t c ON c.v = c.v ORDER BY 1, 2"
        ),
        every_pair
    );
    assert_eq!(
        rows(
            &db,
            "SELECT a.id, c.id FROM t a FULL JOIN t c ON a.v = a.v ORDER BY 1, 2"
        ),
        every_pair
    );
    // mixed with a real condition
    assert_eq!(
        rows(
            &db,
            "SELECT a.id, c.id FROM t a JOIN t c ON a.id = c.id AND a.v < c.v ORDER BY 1, 2"
        ),
        Vec::<Vec<String>>::new()
    );
    assert_eq!(
        rows(
            &db,
            "SELECT a.id, c.id FROM t a JOIN t c ON a.k = a.k AND c.id = a.id ORDER BY 1, 2"
        ),
        vec![["1", "1"], ["2", "2"], ["3", "3"], ["4", "4"]]
    );
    // `a.k = c.k OR <true for a.k not NULL>`: the row with NULL k matches nothing
    // `a.k = c.k OR <true for a.k not NULL>`: every pair but the ones of the
    // row whose k is NULL
    assert_eq!(
        rows(
            &db,
            "SELECT a.id, c.id FROM t a JOIN t c ON a.k = c.k OR a.k = a.k ORDER BY 1, 2"
        ),
        all_pairs.clone()
    );
    // the ordinary self-join on a non-key column, as a reference
    assert_eq!(
        rows(
            &db,
            "SELECT a.id, c.id FROM t a JOIN t c ON a.k = c.k ORDER BY 1, 2"
        ),
        vec![
            ["1", "1"],
            ["1", "3"],
            ["2", "2"],
            ["3", "1"],
            ["3", "3"],
            ["4", "4"]
        ]
    );
}

#[test]
fn an_unknown_column_in_a_join_statement_is_an_error() {
    let (_d, db) = setup();
    is_error(
        &db,
        "SELECT a.id FROM t a JOIN u ON u.t_id = a.id WHERE nosuch = 1",
        "nosuch",
    );
    is_error(
        &db,
        "SELECT a.id FROM t a JOIN u ON u.t_id = nosuch",
        "nosuch",
    );
    is_error(
        &db,
        "SELECT a.id FROM t a JOIN u ON u.t_id = a.id GROUP BY a.id HAVING nosuch > 1",
        "nosuch",
    );
    is_error(
        &db,
        "SELECT a.id FROM t a JOIN u ON u.t_id = a.id ORDER BY a.id, u.nosuch",
        "nosuch",
    );
    is_error(
        &db,
        "SELECT a.id FROM t a JOIN u ON u.t_id = a.id GROUP BY a.id ORDER BY SUM(u.nosuch)",
        "nosuch",
    );
    // the same statement with the column that exists
    assert_eq!(
        rows(
            &db,
            "SELECT a.id, COUNT(*) FROM t a JOIN u ON u.t_id = a.id GROUP BY a.id ORDER BY a.id"
        ),
        vec![["1", "2"], ["2", "1"]]
    );
}

#[test]
fn group_by_over_a_join() {
    let (_d, db) = setup();
    assert_eq!(
        rows(
            &db,
            "SELECT a.v, b.v, COUNT(*) FROM t a JOIN t b ON a.id = b.id GROUP BY a.v, b.v ORDER BY 1"
        ),
        vec![
            ["10", "10", "1"],
            ["20", "20", "1"],
            ["30", "30", "1"],
            ["40", "40", "1"],
            ["50", "50", "1"]
        ]
    );
    assert_eq!(
        rows(
            &db,
            "SELECT a.k, b.k, COUNT(*) FROM t a JOIN t b ON a.k = b.k \
             GROUP BY a.k, b.k ORDER BY 1, 2"
        ),
        // k = 1 is on two rows of each side: four pairs
        vec![["1", "1", "4"], ["2", "2", "1"], ["3", "3", "1"]]
    );
    assert_eq!(
        rows(
            &db,
            "SELECT a.k, u.t_id, COUNT(*) FROM t a JOIN u ON u.t_id = a.id \
             GROUP BY a.k, u.t_id ORDER BY 1 NULLS LAST, 2"
        ),
        vec![["1", "1", "2"], ["2", "2", "1"]]
    );
    // one key from each side, a sum from one side
    assert_eq!(
        rows(
            &db,
            "SELECT a.id, u.id AS uid, SUM(u.w) FROM t a JOIN u ON u.t_id = a.id \
             GROUP BY a.id, u.id ORDER BY 1, 2"
        ),
        vec![["1", "1", "100"], ["1", "2", "101"], ["2", "3", "200"]]
    );
}

#[test]
fn group_by_with_a_key_from_each_side_on_the_vectorized_path() {
    // Text keys from both sides — the shape the vectorized equi-join group-by
    // takes; it grouped by one side's key twice (`x, x, 4` for every row)
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    db.execute("CREATE TABLE p (id INT PRIMARY KEY, k INT, v TEXT)")
        .unwrap();
    db.execute("INSERT INTO p VALUES (1,1,'x'), (2,2,'y'), (3,NULL,'z'), (4,1,'x')")
        .unwrap();
    db.execute("CREATE TABLE q (id INT PRIMARY KEY, k INT, w TEXT)")
        .unwrap();
    db.execute("INSERT INTO q VALUES (10,1,'p'), (11,1,'q'), (12,NULL,'r'), (13,4,'s')")
        .unwrap();
    for order in ["GROUP BY p.v, q.w", "GROUP BY q.w, p.v"] {
        let sql = format!(
            "SELECT p.v, q.w, COUNT(*) FROM p JOIN q ON p.k = q.k {order} ORDER BY p.v, q.w"
        );
        assert_eq!(
            rows(&db, &sql),
            vec![["x", "p", "2"], ["x", "q", "2"]],
            "{order}"
        );
    }
    // with the keys selected the other way round
    assert_eq!(
        rows(
            &db,
            "SELECT q.w, p.v, COUNT(*) FROM p JOIN q ON p.k = q.k              GROUP BY p.v, q.w ORDER BY q.w, p.v"
        ),
        vec![["p", "x", "2"], ["q", "x", "2"]]
    );
    // a third key that is on neither side of the join condition
    assert_eq!(
        rows(
            &db,
            "SELECT p.id, q.w, COUNT(*) FROM p JOIN q ON p.k = q.k              GROUP BY p.id, q.w ORDER BY p.id, q.w"
        ),
        vec![
            ["1", "p", "1"],
            ["1", "q", "1"],
            ["4", "p", "1"],
            ["4", "q", "1"]
        ]
    );
    // a filter, a HAVING, a LIMIT
    assert_eq!(
        rows(
            &db,
            "SELECT p.v, q.w, COUNT(*) AS c FROM p JOIN q ON p.k = q.k WHERE p.id < 4              GROUP BY p.v, q.w HAVING COUNT(*) > 0 ORDER BY q.w LIMIT 1"
        ),
        vec![["x", "p", "1"]]
    );
}
