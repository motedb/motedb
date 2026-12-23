//! 🔴 0.18.8 regression — an aggregate beside a constant over long texts.
//!
//! A column index keys a TEXT value by its first 64 bytes. Values that share
//! those bytes sit under one key, ordered by row id: the index holds every
//! candidate for `=` but cannot tell them apart, and for `>` / `<` it is not
//! even a superset of the answer. The paths that list rows always checked
//! the value afterwards. The paths that answer an aggregate did not — unless
//! the aggregate was the whole select list. So `SELECT 'x', COUNT(*) …
//! WHERE d = …` counted every row whose text began like the search value,
//! and `MAX` / `SUM` / `AVG` beside a constant were just as wrong.
//!
//! Every expectation here is worked out from the seven rows in Rust.

#[path = "common/mod.rs"]
mod common;
use common::*;
use motedb::types::Value;
use motedb::{Database, QueryResult};
use std::path::Path;

/// The bytes X, Y, Z and A share — a whole index key.
const A: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

/// X, Y, Z, A (one index key) and B (differs at the 64th byte: its own key).
fn long_values() -> [String; 5] {
    [
        format!("{A}X"),
        format!("{A}Y"),
        format!("{A}Z"),
        format!("{A}A"),
        format!("{}bX", &A[..63]),
    ]
}

/// `(id, d, v)`.
fn table_rows() -> Vec<(i64, String, i64)> {
    let [x, y, z, a, b] = long_values();
    vec![
        (1, x.clone(), 10),
        (2, y, 20),
        (3, z, 30),
        (4, "short".to_string(), 40),
        (5, b, 50),
        (6, a, 60),
        (7, x, 70),
    ]
}

type Keep = Box<dyn Fn(&str) -> bool>;

fn predicate(
    name: &'static str,
    sql: String,
    keep: impl Fn(&str) -> bool + 'static,
) -> (&'static str, String, Keep) {
    (name, sql, Box::new(keep))
}

fn predicates() -> Vec<(&'static str, String, Keep)> {
    let [x, _, z, _, _] = long_values();
    let short = String::from("short");
    vec![
        predicate("eq", format!("d = '{x}'"), {
            let x = x.clone();
            move |d| d == x.as_str()
        }),
        predicate("gt", format!("d > '{x}'"), {
            let x = x.clone();
            move |d| d > x.as_str()
        }),
        predicate("lt", format!("d < '{z}'"), {
            let z = z.clone();
            move |d| d < z.as_str()
        }),
        predicate("ge", format!("d >= '{x}'"), {
            let x = x.clone();
            move |d| d >= x.as_str()
        }),
        predicate("le", format!("d <= '{z}'"), {
            let z = z.clone();
            move |d| d <= z.as_str()
        }),
        predicate("between", format!("d BETWEEN '{x}' AND '{z}'"), {
            let (x, z) = (x.clone(), z.clone());
            move |d| d >= x.as_str() && d <= z.as_str()
        }),
        predicate("in_list", format!("d IN ('{x}', '{short}')"), {
            let (x, short) = (x.clone(), short.clone());
            move |d| d == x.as_str() || d == short.as_str()
        }),
        predicate("paren_eq", format!("(d = '{x}')"), {
            let x = x.clone();
            move |d| d == x.as_str()
        }),
        predicate("ne", format!("d <> '{x}'"), move |d| d != x.as_str()),
    ]
}

fn tag() -> String {
    text("x")
}

fn text(s: &str) -> String {
    format!("'{s}'")
}

fn int(i: i64) -> String {
    i.to_string()
}

fn sum_or_null(vs: &[i64]) -> String {
    if vs.is_empty() {
        "NULL".to_string()
    } else {
        int(vs.iter().sum())
    }
}

fn max_or_null(vs: &[i64]) -> String {
    vs.iter()
        .max()
        .map(|v| int(*v))
        .unwrap_or_else(|| "NULL".to_string())
}

fn distinct(vs: &[i64]) -> Vec<i64> {
    let mut distinct = vs.to_vec();
    distinct.sort_unstable();
    distinct.dedup();
    distinct
}

/// The cells of every result row, from the ids and the `v`s of the matching
/// rows in id order.
type Want = Box<dyn Fn(&[i64], &[i64]) -> Vec<Vec<String>>>;

fn one(cells: Vec<String>) -> Vec<Vec<String>> {
    vec![cells]
}

/// (name, SQL with `{P}` for the predicate, the result rows).
struct Shape {
    name: &'static str,
    sql: &'static str,
    want: Want,
}

fn shapes() -> Vec<Shape> {
    vec![
        Shape {
            name: "constant then count",
            sql: "SELECT 'x' AS tag, COUNT(*) AS c FROM t WHERE {P}",
            want: Box::new(|ids, _| one(vec![tag(), int(ids.len() as i64)])),
        },
        Shape {
            name: "constant then sum",
            sql: "SELECT 'x' AS tag, SUM(v) AS s FROM t WHERE {P}",
            want: Box::new(|_, vs| one(vec![tag(), sum_or_null(vs)])),
        },
        Shape {
            name: "constant, count and sum",
            sql: "SELECT 'x' AS tag, COUNT(*) AS c, SUM(v) AS s FROM t WHERE {P}",
            want: Box::new(|ids, vs| one(vec![tag(), int(ids.len() as i64), sum_or_null(vs)])),
        },
        Shape {
            name: "count then constant",
            sql: "SELECT COUNT(*) AS c, 'x' AS tag FROM t WHERE {P}",
            want: Box::new(|ids, _| one(vec![int(ids.len() as i64), tag()])),
        },
        Shape {
            name: "constant then max id",
            sql: "SELECT 'x' AS tag, MAX(id) AS m FROM t WHERE {P}",
            want: Box::new(|ids, _| one(vec![tag(), max_or_null(ids)])),
        },
        Shape {
            name: "constant then min id",
            sql: "SELECT 'x' AS tag, MIN(id) AS m FROM t WHERE {P}",
            want: Box::new(|ids, _| {
                one(vec![
                    tag(),
                    ids.iter()
                        .min()
                        .map(|i| int(*i))
                        .unwrap_or_else(|| "NULL".to_string()),
                ])
            }),
        },
        Shape {
            name: "constant then max v",
            sql: "SELECT 'x' AS tag, MAX(v) AS m FROM t WHERE {P}",
            want: Box::new(|_, vs| one(vec![tag(), max_or_null(vs)])),
        },
        Shape {
            name: "constant then count distinct",
            sql: "SELECT 'x' AS tag, COUNT(DISTINCT v) AS c FROM t WHERE {P}",
            want: Box::new(|_, vs| one(vec![tag(), int(distinct(vs).len() as i64)])),
        },
        Shape {
            name: "constant then avg",
            sql: "SELECT 'x' AS tag, AVG(v) AS a FROM t WHERE {P}",
            want: Box::new(|_, vs| {
                one(vec![
                    tag(),
                    if vs.is_empty() {
                        "NULL".to_string()
                    } else {
                        format!("{:.2}", vs.iter().sum::<i64>() as f64 / vs.len() as f64)
                    },
                ])
            }),
        },
        Shape {
            name: "expression then count",
            sql: "SELECT 1 + 1 AS two, COUNT(*) AS c FROM t WHERE {P}",
            want: Box::new(|ids, _| one(vec![int(2), int(ids.len() as i64)])),
        },
        Shape {
            name: "constant then count, no aliases",
            sql: "SELECT 'x', COUNT(*) FROM t WHERE {P}",
            want: Box::new(|ids, _| one(vec![tag(), int(ids.len() as i64)])),
        },
        Shape {
            name: "derived table",
            sql: "SELECT s.c FROM (SELECT 'x' AS tag, COUNT(*) AS c FROM t WHERE {P}) s",
            want: Box::new(|ids, _| one(vec![int(ids.len() as i64)])),
        },
        Shape {
            name: "ordered by the aggregate",
            sql: "SELECT 'x' AS tag, COUNT(*) AS c FROM t WHERE {P} ORDER BY c",
            want: Box::new(|ids, _| one(vec![tag(), int(ids.len() as i64)])),
        },
        Shape {
            name: "limited to one row",
            sql: "SELECT 'x' AS tag, COUNT(*) AS c FROM t WHERE {P} LIMIT 1",
            want: Box::new(|ids, _| one(vec![tag(), int(ids.len() as i64)])),
        },
        Shape {
            name: "window beside a constant",
            sql: "SELECT 'x' AS tag, SUM(v) OVER () AS s FROM t WHERE {P} ORDER BY id",
            want: Box::new(|_, vs| vec![vec![tag(), sum_or_null(vs)]; vs.len()]),
        },
        // Guards: these were right before and must stay so.
        Shape {
            name: "guard: count alone",
            sql: "SELECT COUNT(*) AS c FROM t WHERE {P}",
            want: Box::new(|ids, _| one(vec![int(ids.len() as i64)])),
        },
        Shape {
            name: "guard: rows",
            sql: "SELECT id, v FROM t WHERE {P} ORDER BY id",
            want: Box::new(|ids, vs| {
                ids.iter()
                    .zip(vs)
                    .map(|(i, v)| vec![int(*i), int(*v)])
                    .collect()
            }),
        },
        Shape {
            name: "guard: group by",
            sql: "SELECT v, COUNT(*) AS c FROM t WHERE {P} GROUP BY v ORDER BY v",
            want: Box::new(|_, vs| {
                distinct(vs)
                    .into_iter()
                    .map(|v| vec![int(v), int(vs.iter().filter(|x| **x == v).count() as i64)])
                    .collect()
            }),
        },
    ]
}

fn cell(v: &Value) -> String {
    match v {
        Value::Integer(i) => i.to_string(),
        Value::Float(f) => format!("{f:.2}"),
        Value::Text(s) => format!("'{s}'"),
        Value::Null => "NULL".to_string(),
        Value::Bool(b) => b.to_string(),
        other => format!("{other:?}"),
    }
}

fn query(db: &Database, sql: &str) -> Vec<Vec<String>> {
    match db.execute(sql).unwrap().materialize().unwrap() {
        QueryResult::Select { rows, .. } => {
            rows.iter().map(|r| r.iter().map(cell).collect()).collect()
        }
        _ => Vec::new(),
    }
}

/// The three states an indexed table can be in.
/// 0: rows, then the indexes (built from the table).
/// 1: indexes, then the rows (kept as the rows came).
/// 2: as 1, then closed — a checkpoint — and opened again.
fn database(state: usize, path: &Path) -> Database {
    let insert = {
        let values = table_rows()
            .iter()
            .map(|(id, d, v)| format!("({id}, '{d}', {v})"))
            .collect::<Vec<_>>()
            .join(", ");
        format!("INSERT INTO t VALUES {values}")
    };
    let indexes = ["CREATE INDEX d_idx ON t(d)", "CREATE INDEX v_idx ON t(v)"];
    let db = Database::create(path).unwrap();
    exec(&db, "CREATE TABLE t (id INT PRIMARY KEY, d TEXT, v INT)");
    if state == 0 {
        exec(&db, &insert);
        for ddl in indexes {
            exec(&db, ddl);
        }
        return db;
    }
    for ddl in indexes {
        exec(&db, ddl);
    }
    exec(&db, &insert);
    if state == 2 {
        drop(db);
        Database::open(path).unwrap()
    } else {
        db
    }
}

#[test]
fn aggregate_beside_a_constant_checks_long_texts() {
    let rows = table_rows();
    let mut wrong = Vec::new();
    let mut checked = 0usize;
    for state in 0..3 {
        let dir = tempfile::TempDir::new().unwrap();
        let db = database(state, dir.path());
        for (pred_name, pred, keep) in predicates() {
            let matching: Vec<(i64, i64)> = rows
                .iter()
                .filter(|(_, d, _)| keep(d))
                .map(|(id, _, v)| (*id, *v))
                .collect();
            let ids: Vec<i64> = matching.iter().map(|(id, _)| *id).collect();
            let vs: Vec<i64> = matching.iter().map(|(_, v)| *v).collect();
            for shape in shapes() {
                let sql = shape.sql.replace("{P}", &pred);
                let got = query(&db, &sql);
                let expected = (shape.want)(&ids, &vs);
                checked += 1;
                if got != expected {
                    wrong.push(format!(
                        "state {state}, {pred_name}, {}: got {got:?}, want {expected:?}",
                        shape.name
                    ));
                }
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "{} of {checked} queries wrong:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
}
