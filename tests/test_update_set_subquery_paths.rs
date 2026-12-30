//! 🔴 0.18.9 — a subquery in the SET of an `UPDATE`, on every path the
//! statement takes; an alias on the target of an `UPDATE` / a `DELETE`; a
//! subquery in the `DO UPDATE SET` of an upsert.
//!
//! * `UPDATE b SET v = (SELECT COUNT(*) FROM a WHERE a.g = b.k) WHERE id = 1`
//!   — the primary-key path — failed with `Column not found: b.k`: its SET
//!   went to a materialization that runs a correlated subquery once, with
//!   the outer column unbound. The same SET without the PK predicate worked.
//!   The same was true of a row that already carried a buffered update
//!   inside a transaction (an evaluation error came out as NULL there).
//! * `UPDATE b SET v = (SELECT …) WHERE k = 1` with an index on `k` — any
//!   subquery in SET failed (`unsupported expression: Subquery`), correlated
//!   or not.
//! * `UPDATE b AS x SET … WHERE x.id = 1` and `DELETE FROM b AS x WHERE …`
//!   were a parse error (`Expected Set`).
//! * `INSERT … ON CONFLICT (id) DO UPDATE SET v = (SELECT … WHERE a.g = b.k)`
//!   failed with `Column not found: b.k` (`excluded.k` likewise).
//!
//! Every statement also runs on SQLite: the affected rows and the table
//! after it must agree.

use motedb::types::Value;
use motedb::{Database, QueryResult};

const SETUP: [&str; 3] = [
    "CREATE TABLE a (id INTEGER PRIMARY KEY, g INT, h INT)",
    "CREATE TABLE b (id INTEGER PRIMARY KEY, k INT, v INT, w INT)",
    "CREATE INDEX idx_b_k ON b(k)",
];
const ROWS_A: &str = "INSERT INTO a (id, g, h) VALUES (1, 1, 10), (2, 2, 20), (3, 1, 30), \
                      (4, NULL, 40), (5, 3, 50)";
const ROWS_B: &str = "INSERT INTO b (id, k, v, w) VALUES (1, 1, 100, 0), (2, 1, 101, 1), \
                      (3, 2, 102, 2), (4, 3, 103, 3), (5, NULL, 104, 4)";

struct Both {
    _dir: tempfile::TempDir,
    db: Database,
    conn: rusqlite::Connection,
}

fn setup() -> Both {
    let dir = tempfile::TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    let conn = rusqlite::Connection::open_in_memory().unwrap();
    for sql in SETUP.iter().chain([&ROWS_A, &ROWS_B]) {
        db.execute(sql).unwrap();
        conn.execute_batch(sql).unwrap();
    }
    Both {
        _dir: dir,
        db,
        conn,
    }
}

fn fmt(v: &Value) -> String {
    match v {
        Value::Integer(i) => i.to_string(),
        Value::Float(f) => {
            if f.trunc() == *f && f.abs() < 1e15 {
                format!("{}", *f as i64)
            } else {
                format!("{f}")
            }
        }
        Value::Bool(b) => if *b { "1" } else { "0" }.to_string(),
        Value::Null => "NULL".into(),
        Value::Text(s) => s.as_str().to_string(),
        other => panic!("{other:?}"),
    }
}

fn rows(result: QueryResult) -> Vec<Vec<String>> {
    match result {
        QueryResult::Select { rows, .. } => {
            rows.iter().map(|r| r.iter().map(fmt).collect()).collect()
        }
        QueryResult::Modification { affected_rows } => {
            vec![vec![format!("affected {affected_rows}")]]
        }
        other => vec![vec![format!("{other:?}")]],
    }
}

fn mote(db: &Database, sql: &str) -> Result<Vec<Vec<String>>, String> {
    let result = db
        .execute(sql)
        .map_err(|e| e.to_string())?
        .materialize()
        .map_err(|e| e.to_string())?;
    Ok(rows(result))
}

fn sqlite(conn: &rusqlite::Connection, sql: &str) -> Result<Vec<Vec<String>>, String> {
    use rusqlite::types::ValueRef;
    let mut st = conn.prepare(sql).map_err(|e| e.to_string())?;
    let n = st.column_count();
    if n == 0 {
        let affected = st.execute([]).map_err(|e| e.to_string())?;
        return Ok(vec![vec![format!("affected {affected}")]]);
    }
    let mut out = Vec::new();
    let mut rs = st.query([]).map_err(|e| e.to_string())?;
    while let Some(r) = rs.next().map_err(|e| e.to_string())? {
        let mut cells = Vec::with_capacity(n);
        for i in 0..n {
            cells.push(match r.get_ref(i).unwrap() {
                ValueRef::Null => "NULL".into(),
                ValueRef::Integer(i) => i.to_string(),
                ValueRef::Real(f) => fmt(&Value::Float(f)),
                ValueRef::Text(t) => String::from_utf8_lossy(t).to_string(),
                ValueRef::Blob(b) => format!("{b:?}"),
            });
        }
        out.push(cells);
    }
    Ok(out)
}

/// Run the statements on both engines; every statement must give the same
/// affected rows, and `SELECT`s the same rows (as sets unless `ordered`).
fn same_script(steps: &[&str]) {
    let Both { _dir, db, conn } = setup();
    for sql in steps {
        let m = mote(&db, sql);
        let upper = sql.trim_start().to_uppercase();
        if ["BEGIN", "COMMIT", "ROLLBACK", "SAVEPOINT", "RELEASE"]
            .iter()
            .any(|kw| upper.starts_with(kw))
        {
            m.unwrap_or_else(|e| panic!("{sql}: {e}"));
            conn.execute_batch(sql).unwrap();
            continue;
        }
        let s = sqlite(&conn, sql);
        let (m, s) = match (m, s) {
            (Ok(m), Ok(s)) => (m, s),
            (Err(e), Ok(_)) => panic!("{sql}: {e}"),
            (Ok(_), Err(e)) => panic!("{sql}: sqlite failed: {e}"),
            (Err(e1), Err(e2)) => {
                assert!(
                    !e1.is_empty() && !e2.is_empty(),
                    "{sql}: both failed: {e1} / {e2}"
                );
                continue;
            }
        };
        let ordered = sql.to_uppercase().contains("ORDER BY");
        let (mut m, mut s) = (m, s);
        if !ordered && sql.trim_start().to_uppercase().starts_with("SELECT") {
            m.sort();
            s.sort();
        }
        assert_eq!(m, s, "{sql}");
    }
}

const STATE: &str = "SELECT id, k, v, w FROM b ORDER BY id";

#[test]
fn set_subquery_on_the_primary_key_path() {
    same_script(&[
        "UPDATE b SET v = (SELECT COUNT(*) FROM a WHERE a.g = b.k) WHERE id = 1",
        "UPDATE b SET v = (SELECT COUNT(*) FROM a WHERE a.g = b.k) WHERE id = 999",
        "UPDATE b SET v = (SELECT MAX(h) FROM a) WHERE id = 3",
        "UPDATE b SET v = (SELECT COUNT(*) FROM b WHERE b.k = 3) WHERE id = 4",
        "UPDATE b SET v = (SELECT COUNT(*) FROM a WHERE a.g = b.k) + w, w = w + 1 WHERE id = 2",
        "UPDATE b SET v = COALESCE((SELECT MAX(h) FROM a WHERE a.g = b.k), -1) WHERE id IN (4, 5)",
        STATE,
    ]);
}

#[test]
fn set_subquery_with_an_indexed_predicate() {
    // outside a transaction this takes the column-index path
    same_script(&[
        "UPDATE b SET v = (SELECT COUNT(*) FROM a WHERE a.g = b.k) WHERE k = 1",
        "UPDATE b SET v = (SELECT MAX(h) FROM a) WHERE k = 2",
        "UPDATE b SET v = (SELECT COUNT(*) FROM b WHERE b.k = 3) WHERE k = 3",
        "UPDATE b SET v = (SELECT COUNT(*) FROM a WHERE a.g = b.k) WHERE k = 7",
        STATE,
    ]);
}

#[test]
fn set_subquery_inside_a_transaction() {
    // a stored row, then the same row again (a buffered update), then a row
    // the transaction inserted itself
    same_script(&[
        "BEGIN",
        "UPDATE b SET v = (SELECT COUNT(*) FROM a WHERE a.g = b.k) WHERE id = 1",
        "UPDATE b SET v = (SELECT COUNT(*) FROM a WHERE a.g = b.k) + 10 WHERE id = 1",
        "INSERT INTO b (id, k, v, w) VALUES (6, 2, 600, 6)",
        "UPDATE b SET v = (SELECT MAX(h) FROM a WHERE a.g = b.k) WHERE id = 6",
        "UPDATE b SET v = (SELECT COUNT(*) FROM a WHERE a.g = b.k) WHERE k = 3",
        STATE,
        "COMMIT",
        STATE,
    ]);
    // … and rolled back: nothing changes
    same_script(&[
        "BEGIN",
        "UPDATE b SET v = (SELECT COUNT(*) FROM a WHERE a.g = b.k) WHERE id = 1",
        "UPDATE b SET v = (SELECT MAX(h) FROM a) WHERE k = 1",
        "ROLLBACK",
        STATE,
    ]);
}

#[test]
fn alias_on_the_target_of_update_and_delete() {
    same_script(&[
        "UPDATE b AS x SET v = 99 WHERE x.id = 1",
        "UPDATE b AS x SET v = (SELECT COUNT(*) FROM a WHERE a.g = x.k) WHERE x.k = 2",
        // inside the subquery the alias is an outer reference
        "UPDATE b AS x SET v = -1 WHERE x.id IN (SELECT id FROM a WHERE a.g = x.k)",
        "UPDATE b AS X SET w = 5 WHERE x.w = 5 OR x.id = 3",
        "UPDATE b AS x SET v = CASE WHEN x.k IS NULL THEN 0 ELSE x.k END WHERE x.id >= 4",
        "DELETE FROM b AS x WHERE x.k = 3",
        "DELETE FROM b AS x WHERE EXISTS (SELECT 1 FROM a WHERE a.g = x.k)",
        // the subquery's own alias of the same name is its own
        "DELETE FROM b AS x WHERE EXISTS (SELECT 1 FROM a AS x WHERE x.g = 3)",
        STATE,
    ]);
}

#[test]
fn bare_alias_without_as() {
    // `UPDATE emp e SET …` / `DELETE FROM emp e WHERE …` without AS, as
    // PostgreSQL / MySQL write them (SQLite: a syntax error). The table must
    // end up as with the `AS` form.
    let Both { _dir, db, conn } = setup();
    for sql in [
        "UPDATE b x SET v = 98 WHERE x.id = 2",
        "UPDATE b x SET v = (SELECT COUNT(*) FROM a WHERE a.g = x.k) WHERE x.k = 1",
        "UPDATE b x SET w = x.v WHERE x.id = 4",
        "DELETE FROM b x WHERE x.k = 3",
        "DELETE FROM b x WHERE x.id IN (SELECT a.id FROM a WHERE a.g = x.k)",
    ] {
        let affected = mote(&db, sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
        let with_as = sql.replacen(" b x ", " b AS x ", 1);
        let expected = sqlite(&conn, &with_as).unwrap_or_else(|e| panic!("{with_as}: sqlite: {e}"));
        assert_eq!(affected, expected, "{sql}");
    }
    assert_eq!(mote(&db, STATE).unwrap(), sqlite(&conn, STATE).unwrap());
}

#[test]
fn alias_inside_a_transaction() {
    same_script(&[
        "BEGIN",
        "UPDATE b AS x SET v = (SELECT COUNT(*) FROM a WHERE a.g = x.k) WHERE x.id = 1",
        "DELETE FROM b AS x WHERE x.k = 2",
        "ROLLBACK",
        STATE,
        "BEGIN",
        "DELETE FROM b AS x WHERE x.id < 3",
        "COMMIT",
        STATE,
    ]);
}

#[test]
fn subquery_in_do_update_set() {
    same_script(&[
        "INSERT INTO b (id, k, v, w) VALUES (1, 7, 999, 1) \
         ON CONFLICT (id) DO UPDATE SET v = (SELECT COUNT(*) FROM a WHERE a.g = b.k)",
        "INSERT INTO b (id, k, v, w) VALUES (3, 1, 999, 1) \
         ON CONFLICT (id) DO UPDATE SET v = (SELECT MAX(h) FROM a WHERE a.g = excluded.k)",
        "INSERT INTO b (id, k, v, w) VALUES (4, 1, 999, 1) \
         ON CONFLICT (id) DO UPDATE SET v = (SELECT MAX(h) FROM a) + b.w",
        // no conflict: the row is inserted, the subquery is not evaluated
        "INSERT INTO b (id, k, v, w) VALUES (6, 1, 999, 1) \
         ON CONFLICT (id) DO UPDATE SET v = (SELECT COUNT(*) FROM a WHERE a.g = b.k)",
        STATE,
    ]);
}

#[test]
fn subquery_in_do_update_set_inside_a_transaction() {
    same_script(&[
        "BEGIN",
        "INSERT INTO b (id, k, v, w) VALUES (1, 7, 999, 1) \
         ON CONFLICT (id) DO UPDATE SET v = (SELECT COUNT(*) FROM a WHERE a.g = b.k)",
        "INSERT INTO b (id, k, v, w) VALUES (8, 2, 800, 8)",
        "INSERT INTO b (id, k, v, w) VALUES (8, 2, 801, 8) \
         ON CONFLICT (id) DO UPDATE SET v = (SELECT COUNT(*) FROM a WHERE a.g = b.k)",
        STATE,
        "COMMIT",
        STATE,
    ]);
}

#[test]
fn an_error_inside_the_subquery_is_the_statements() {
    let Both { _dir, db, conn } = setup();
    // a column that does not exist
    let bad = "UPDATE b SET v = (SELECT COUNT(*) FROM a WHERE a.nosuch = b.k) WHERE id = 1";
    assert!(mote(&db, bad).is_err(), "{bad}");
    assert!(sqlite(&conn, bad).is_err());
    // a scalar subquery with several rows
    // (SQLite takes the first row of such a subquery; MoteDB rejects it.)
    let many = "UPDATE b SET v = (SELECT h FROM a) WHERE id = 1";
    assert!(mote(&db, many).is_err(), "{many}");
    // nothing was written
    assert_eq!(mote(&db, STATE).unwrap(), sqlite(&conn, STATE).unwrap());
}
