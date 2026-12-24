//! 🔴 0.18.8 regression — two corners of `LIKE`.
//!
//! * **An escape character outside ASCII.** `ESCAPE '§'` escaped nothing:
//!   the matcher kept the last byte of the escape character and took its
//!   first byte for a character of the pattern. A pattern then matched by
//!   accident or not at all: `c LIKE 'a§_%' ESCAPE '§'` — `a`, `_`, anything
//!   — found no row where `a_b` was expected.
//! * **`LIKE '%'` over a column with NULLs.** `COUNT(*)` took the prefix road
//!   with an empty prefix, and that road counted every row of the segment,
//!   the NULLs among them: 7 where 5 rows hold a text.
//!
//! The expected rows are SQLite's.

#[path = "common/mod.rs"]
mod common;
use common::*;
use motedb::types::Value;
use motedb::{Database, QueryResult};
use tempfile::TempDir;

const DDL: &str = "CREATE TABLE e (id INT PRIMARY KEY, c TEXT)";
const ROWS: &str = "INSERT INTO e VALUES (1, 'a_b'), (2, 'axb'), (3, 'a%b'), (4, 'ab'), \
(5, 'a§b'), (6, 'aßb'), (7, NULL), (8, 'aüb'), (9, 'a明x'), (10, 'a明'), (11, '𝄞x'), \
(12, '%x'), (13, 'x%'), (14, '_y'), (15, '𝄞'), (16, 'ß'), (17, '§'), (18, '明'), \
(19, 'a_b%'), (20, 'ax%'), (21, 'a𝄞')";

/// `(what follows the column, the ids it takes, the ids whose text it
/// leaves out)` — a row with a NULL never takes part. The escapes are two,
/// three and four bytes long.
type Case = (&'static str, &'static [i64], &'static [i64]);

const BEFORE: &[Case] = &[
    (
        "LIKE 'a§_%' ESCAPE '§'",
        &[1, 19],
        &[
            2, 3, 4, 5, 6, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 20, 21,
        ],
    ),
    (
        "LIKE 'aß_%' ESCAPE 'ß'",
        &[1, 19],
        &[
            2, 3, 4, 5, 6, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 20, 21,
        ],
    ),
    (
        "LIKE 'a明_%' ESCAPE '明'",
        &[1, 19],
        &[
            2, 3, 4, 5, 6, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 20, 21,
        ],
    ),
    (
        "LIKE 'a𝄞_%' ESCAPE '𝄞'",
        &[1, 19],
        &[
            2, 3, 4, 5, 6, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 20, 21,
        ],
    ),
    (
        "LIKE 'a§%b%' ESCAPE '§'",
        &[3],
        &[
            1, 2, 4, 5, 6, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21,
        ],
    ),
    (
        "LIKE 'aß%b' ESCAPE 'ß'",
        &[3],
        &[
            1, 2, 4, 5, 6, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21,
        ],
    ),
    (
        "LIKE 'a明%b' ESCAPE '明'",
        &[3],
        &[
            1, 2, 4, 5, 6, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21,
        ],
    ),
    (
        "LIKE '§%' ESCAPE '§'",
        &[],
        &[
            1, 2, 3, 4, 5, 6, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21,
        ],
    ),
    (
        "LIKE 'ß%' ESCAPE 'ß'",
        &[],
        &[
            1, 2, 3, 4, 5, 6, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21,
        ],
    ),
    (
        "LIKE '明%' ESCAPE '明'",
        &[],
        &[
            1, 2, 3, 4, 5, 6, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21,
        ],
    ),
    (
        "LIKE '𝄞%' ESCAPE '𝄞'",
        &[],
        &[
            1, 2, 3, 4, 5, 6, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21,
        ],
    ),
    (
        "LIKE '𝄞𝄞' ESCAPE '𝄞'",
        &[15],
        &[
            1, 2, 3, 4, 5, 6, 8, 9, 10, 11, 12, 13, 14, 16, 17, 18, 19, 20, 21,
        ],
    ),
    (
        "LIKE 'ßß' ESCAPE 'ß'",
        &[16],
        &[
            1, 2, 3, 4, 5, 6, 8, 9, 10, 11, 12, 13, 14, 15, 17, 18, 19, 20, 21,
        ],
    ),
    (
        "LIKE '§§' ESCAPE '§'",
        &[17],
        &[
            1, 2, 3, 4, 5, 6, 8, 9, 10, 11, 12, 13, 14, 15, 16, 18, 19, 20, 21,
        ],
    ),
    (
        "LIKE '明明' ESCAPE '明'",
        &[18],
        &[
            1, 2, 3, 4, 5, 6, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 19, 20, 21,
        ],
    ),
    (
        "LIKE 'a§§b' ESCAPE '§'",
        &[5],
        &[
            1, 2, 3, 4, 6, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21,
        ],
    ),
    (
        "LIKE 'aßßb' ESCAPE 'ß'",
        &[6],
        &[
            1, 2, 3, 4, 5, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21,
        ],
    ),
    (
        "LIKE 'a明明x' ESCAPE '明'",
        &[9],
        &[
            1, 2, 3, 4, 5, 6, 8, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21,
        ],
    ),
    (
        "LIKE 'xß%' ESCAPE 'ß'",
        &[13],
        &[
            1, 2, 3, 4, 5, 6, 8, 9, 10, 11, 12, 14, 15, 16, 17, 18, 19, 20, 21,
        ],
    ),
    (
        "LIKE 'ß_y' ESCAPE 'ß'",
        &[14],
        &[
            1, 2, 3, 4, 5, 6, 8, 9, 10, 11, 12, 13, 15, 16, 17, 18, 19, 20, 21,
        ],
    ),
    (
        "LIKE '§_y' ESCAPE '§'",
        &[14],
        &[
            1, 2, 3, 4, 5, 6, 8, 9, 10, 11, 12, 13, 15, 16, 17, 18, 19, 20, 21,
        ],
    ),
    (
        "LIKE '明_y' ESCAPE '明'",
        &[14],
        &[
            1, 2, 3, 4, 5, 6, 8, 9, 10, 11, 12, 13, 15, 16, 17, 18, 19, 20, 21,
        ],
    ),
    (
        "LIKE '%ß%' ESCAPE 'ß'",
        &[13, 19, 20],
        &[1, 2, 3, 4, 5, 6, 8, 9, 10, 11, 12, 14, 15, 16, 17, 18, 21],
    ),
    (
        "LIKE 'a§_' ESCAPE '§'",
        &[],
        &[
            1, 2, 3, 4, 5, 6, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21,
        ],
    ),
    (
        "LIKE 'axß%' ESCAPE 'ß'",
        &[20],
        &[
            1, 2, 3, 4, 5, 6, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 21,
        ],
    ),
    (
        "LIKE '%§b' ESCAPE '§'",
        &[1, 2, 3, 4, 5, 6, 8],
        &[9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21],
    ),
    (
        "LIKE 'a§明x' ESCAPE '§'",
        &[9],
        &[
            1, 2, 3, 4, 5, 6, 8, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21,
        ],
    ),
    (
        "LIKE 'aß𝄞' ESCAPE 'ß'",
        &[21],
        &[
            1, 2, 3, 4, 5, 6, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20,
        ],
    ),
    (
        "LIKE 'a!_%' ESCAPE '!'",
        &[1, 19],
        &[
            2, 3, 4, 5, 6, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 20, 21,
        ],
    ),
    (
        "LIKE '%' ESCAPE '§'",
        &[
            1, 2, 3, 4, 5, 6, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21,
        ],
        &[],
    ),
];

/// Row 1 is deleted, row 2 reads `a明_%`, rows 22 and 23 are new.
const AFTER: &[Case] = &[
    (
        "LIKE 'a§_%' ESCAPE '§'",
        &[19, 22],
        &[
            2, 3, 4, 5, 6, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 20, 21,
        ],
    ),
    (
        "LIKE 'aß_%' ESCAPE 'ß'",
        &[19, 22],
        &[
            2, 3, 4, 5, 6, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 20, 21,
        ],
    ),
    (
        "LIKE 'a明_%' ESCAPE '明'",
        &[19, 22],
        &[
            2, 3, 4, 5, 6, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 20, 21,
        ],
    ),
    (
        "LIKE 'a𝄞_%' ESCAPE '𝄞'",
        &[19, 22],
        &[
            2, 3, 4, 5, 6, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 20, 21,
        ],
    ),
    (
        "LIKE 'a§%b%' ESCAPE '§'",
        &[3],
        &[
            2, 4, 5, 6, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22,
        ],
    ),
    (
        "LIKE 'aß%b' ESCAPE 'ß'",
        &[3],
        &[
            2, 4, 5, 6, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22,
        ],
    ),
    (
        "LIKE 'a明%b' ESCAPE '明'",
        &[3],
        &[
            2, 4, 5, 6, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22,
        ],
    ),
    (
        "LIKE '§%' ESCAPE '§'",
        &[],
        &[
            2, 3, 4, 5, 6, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22,
        ],
    ),
    (
        "LIKE 'ß%' ESCAPE 'ß'",
        &[],
        &[
            2, 3, 4, 5, 6, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22,
        ],
    ),
    (
        "LIKE '明%' ESCAPE '明'",
        &[],
        &[
            2, 3, 4, 5, 6, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22,
        ],
    ),
    (
        "LIKE '𝄞%' ESCAPE '𝄞'",
        &[],
        &[
            2, 3, 4, 5, 6, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22,
        ],
    ),
    (
        "LIKE '𝄞𝄞' ESCAPE '𝄞'",
        &[15],
        &[
            2, 3, 4, 5, 6, 8, 9, 10, 11, 12, 13, 14, 16, 17, 18, 19, 20, 21, 22,
        ],
    ),
    (
        "LIKE 'ßß' ESCAPE 'ß'",
        &[16],
        &[
            2, 3, 4, 5, 6, 8, 9, 10, 11, 12, 13, 14, 15, 17, 18, 19, 20, 21, 22,
        ],
    ),
    (
        "LIKE '§§' ESCAPE '§'",
        &[17],
        &[
            2, 3, 4, 5, 6, 8, 9, 10, 11, 12, 13, 14, 15, 16, 18, 19, 20, 21, 22,
        ],
    ),
    (
        "LIKE '明明' ESCAPE '明'",
        &[18],
        &[
            2, 3, 4, 5, 6, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 19, 20, 21, 22,
        ],
    ),
    (
        "LIKE 'a§§b' ESCAPE '§'",
        &[5],
        &[
            2, 3, 4, 6, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22,
        ],
    ),
    (
        "LIKE 'aßßb' ESCAPE 'ß'",
        &[6],
        &[
            2, 3, 4, 5, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22,
        ],
    ),
    (
        "LIKE 'a明明x' ESCAPE '明'",
        &[9],
        &[
            2, 3, 4, 5, 6, 8, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22,
        ],
    ),
    (
        "LIKE 'xß%' ESCAPE 'ß'",
        &[13],
        &[
            2, 3, 4, 5, 6, 8, 9, 10, 11, 12, 14, 15, 16, 17, 18, 19, 20, 21, 22,
        ],
    ),
    (
        "LIKE 'ß_y' ESCAPE 'ß'",
        &[14],
        &[
            2, 3, 4, 5, 6, 8, 9, 10, 11, 12, 13, 15, 16, 17, 18, 19, 20, 21, 22,
        ],
    ),
    (
        "LIKE '§_y' ESCAPE '§'",
        &[14],
        &[
            2, 3, 4, 5, 6, 8, 9, 10, 11, 12, 13, 15, 16, 17, 18, 19, 20, 21, 22,
        ],
    ),
    (
        "LIKE '明_y' ESCAPE '明'",
        &[14],
        &[
            2, 3, 4, 5, 6, 8, 9, 10, 11, 12, 13, 15, 16, 17, 18, 19, 20, 21, 22,
        ],
    ),
    (
        "LIKE '%ß%' ESCAPE 'ß'",
        &[2, 13, 19, 20],
        &[3, 4, 5, 6, 8, 9, 10, 11, 12, 14, 15, 16, 17, 18, 21, 22],
    ),
    (
        "LIKE 'a§_' ESCAPE '§'",
        &[],
        &[
            2, 3, 4, 5, 6, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22,
        ],
    ),
    (
        "LIKE 'axß%' ESCAPE 'ß'",
        &[20],
        &[
            2, 3, 4, 5, 6, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 21, 22,
        ],
    ),
    (
        "LIKE '%§b' ESCAPE '§'",
        &[3, 4, 5, 6, 8, 22],
        &[2, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21],
    ),
    (
        "LIKE 'a§明x' ESCAPE '§'",
        &[9],
        &[
            2, 3, 4, 5, 6, 8, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22,
        ],
    ),
    (
        "LIKE 'aß𝄞' ESCAPE 'ß'",
        &[21],
        &[
            2, 3, 4, 5, 6, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 22,
        ],
    ),
    (
        "LIKE 'a!_%' ESCAPE '!'",
        &[19, 22],
        &[
            2, 3, 4, 5, 6, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 20, 21,
        ],
    ),
    (
        "LIKE '%' ESCAPE '§'",
        &[
            2, 3, 4, 5, 6, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22,
        ],
        &[],
    ),
];

fn strings(values: &[i64]) -> Vec<String> {
    values.iter().map(i64::to_string).collect()
}

/// The first column of every row.
fn ids(db: &Database, sql: &str) -> Vec<String> {
    rows(db, sql).into_iter().map(|r| r[0].clone()).collect()
}

fn rows(db: &Database, sql: &str) -> Vec<Vec<String>> {
    let result = db
        .execute(sql)
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .materialize()
        .unwrap();
    match result {
        QueryResult::Select { rows, .. } => rows
            .iter()
            .map(|r| {
                r.iter()
                    .map(|v| match v {
                        Value::Integer(i) => i.to_string(),
                        Value::Text(s) => s.to_string(),
                        Value::Bool(b) => b.to_string(),
                        Value::Null => "NULL".to_string(),
                        other => panic!("{sql}: {other:?}"),
                    })
                    .collect()
            })
            .collect(),
        _ => Vec::new(),
    }
}

fn check(db: &Database, tag: &str, cases: &[Case]) {
    for (pred, yes, no) in cases {
        let list = format!("SELECT id FROM e WHERE c {pred} ORDER BY id");
        assert_eq!(ids(db, &list), strings(yes), "{tag}: {list}");
        let count = format!("SELECT COUNT(*) FROM e WHERE c {pred}");
        assert_eq!(
            ids(db, &count),
            vec![yes.len().to_string()],
            "{tag}: {count}"
        );
        let not = format!("SELECT id FROM e WHERE c NOT {pred} ORDER BY id");
        assert_eq!(ids(db, &not), strings(no), "{tag}: {not}");
        // The first two, in the table's order and with the rows read whole.
        let some = format!("SELECT id, c FROM e WHERE c {pred} LIMIT 2");
        let got = rows(db, &some);
        assert_eq!(
            got.iter().map(|r| r[0].as_str()).collect::<Vec<_>>(),
            yes.iter()
                .take(2)
                .map(|i| i.to_string())
                .collect::<Vec<_>>(),
            "{tag}: {some}"
        );
        assert!(
            got.iter().all(|r| r.len() == 2 && r[1] != "NULL"),
            "{tag}: {some}"
        );
        // Sorted the other way, and grouped.
        let last = format!("SELECT id FROM e WHERE c {pred} ORDER BY id DESC LIMIT 1");
        assert_eq!(
            ids(db, &last),
            vec![yes.last().map(|i| i.to_string()).unwrap_or_default()]
                .into_iter()
                .filter(|s| !s.is_empty())
                .collect::<Vec<_>>(),
            "{tag}: {last}"
        );
        let groups =
            format!("SELECT COUNT(*) FROM (SELECT c FROM e WHERE c {pred}) AS t GROUP BY c");
        let n: usize = rows(db, &groups).len();
        assert_eq!(n, yes.len(), "{tag}: {groups}");
    }
}

#[test]
fn an_escape_character_outside_ascii() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("e.mote");
    {
        let db = Database::create(&path).unwrap();
        exec(&db, DDL);
        exec(&db, ROWS);
        check(&db, "same session", BEFORE);
        db.close().unwrap();
    }
    let db = Database::open(&path).unwrap();
    check(&db, "reopened", BEFORE);
    exec(&db, "DELETE FROM e WHERE id = 1");
    exec(&db, "UPDATE e SET c = 'a明_%' WHERE id = 2");
    exec(&db, "INSERT INTO e VALUES (22, 'a_b'), (23, NULL)");
    check(&db, "after the writes", AFTER);
    db.close().unwrap();
    let db = Database::open(&path).unwrap();
    check(&db, "reopened again", AFTER);
    db.close().unwrap();
}

/// The same patterns over literals, where nothing is scanned.
#[test]
fn on_literals() {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path().join("e.mote")).unwrap();
    for (sql, want) in [
        ("SELECT '_' LIKE '§_' ESCAPE '§'", "true"),
        ("SELECT '_' NOT LIKE '§_' ESCAPE '§'", "false"),
        ("SELECT 'x' LIKE '§x' ESCAPE '§'", "true"),
        ("SELECT '§' LIKE '§§' ESCAPE '§'", "true"),
        ("SELECT '%' LIKE '§%' ESCAPE '§'", "true"),
        ("SELECT 'x' LIKE '§%' ESCAPE '§'", "false"),
        ("SELECT 'a§b' LIKE 'a§b' ESCAPE '§'", "false"),
        ("SELECT 'ab' LIKE 'a§b' ESCAPE '§'", "true"),
        ("SELECT 'a%c' LIKE 'a§%c' ESCAPE '§'", "true"),
        ("SELECT 'abc' LIKE 'a§%c' ESCAPE '§'", "false"),
        ("SELECT '明' LIKE '明明' ESCAPE '明'", "true"),
        ("SELECT '_' LIKE '明_' ESCAPE '明'", "true"),
        ("SELECT 'a明x' LIKE 'a明明x' ESCAPE '明'", "true"),
        ("SELECT '𝄞' LIKE '𝄞𝄞' ESCAPE '𝄞'", "true"),
        ("SELECT 'x𝄞' LIKE '𝄞𝄞x𝄞' ESCAPE '𝄞'", "false"),
        ("SELECT 'x' LIKE '𝄞x' ESCAPE '𝄞'", "true"),
        ("SELECT 'x%' LIKE '𝄞x%' ESCAPE '𝄞'", "true"),
        ("SELECT 'ax%' LIKE 'a𝄞𝄞%' ESCAPE '𝄞'", "false"),
        ("SELECT 'ax%' LIKE 'a𝄞%' ESCAPE '𝄞'", "false"),
        ("SELECT 'axb' LIKE 'a𝄞%b' ESCAPE '𝄞'", "false"),
        ("SELECT 'ab' LIKE 'ß_b' ESCAPE 'ß'", "false"),
        ("SELECT 'a_b' LIKE 'ß_' ESCAPE 'ß'", "false"),
        ("SELECT 'a§_b' LIKE 'a§§_b' ESCAPE '§'", "true"),
        ("SELECT 'a§_b' LIKE 'a§_b' ESCAPE '§'", "false"),
    ] {
        assert_eq!(ids(&db, sql), vec![want.to_string()], "{sql}");
    }
}

/// `LIKE '%'` takes every row that holds a text and no other: not the NULLs,
/// the empty string yes.
fn percent(db: &Database, tag: &str) {
    for pattern in ["%", "%%"] {
        let count = format!("SELECT COUNT(*) FROM n WHERE c LIKE '{pattern}'");
        assert_eq!(ids(db, &count), vec!["3".to_string()], "{tag}: {count}");
        let list = format!("SELECT id FROM n WHERE c LIKE '{pattern}' ORDER BY id");
        assert_eq!(
            ids(db, &list),
            vec!["1".to_string(), "3".to_string(), "5".to_string()],
            "{tag}: {list}"
        );
        let not = format!("SELECT COUNT(*) FROM n WHERE c NOT LIKE '{pattern}'");
        assert_eq!(ids(db, &not), vec!["0".to_string()], "{tag}: {not}");
        let some = format!("SELECT id FROM n WHERE c LIKE '{pattern}' LIMIT 2");
        assert_eq!(
            ids(db, &some),
            vec!["1".to_string(), "3".to_string()],
            "{tag}: {some}"
        );
    }
    let whole = "SELECT id, c FROM n WHERE c LIKE '%' ORDER BY id";
    assert_eq!(
        rows(db, whole),
        vec![
            vec!["1".to_string(), "a".to_string()],
            vec!["3".to_string(), String::new()],
            vec!["5".to_string(), "b".to_string()],
        ],
        "{tag}: {whole}"
    );
    // The larger table: one segment on disk, every seventh row a NULL.
    let texts = (1..=30_000usize).filter(|i| i % 7 != 0).count();
    let count = "SELECT COUNT(*) FROM m WHERE c LIKE '%'";
    assert_eq!(ids(db, count), vec![texts.to_string()], "{tag}: {count}");
    let ones = (1..=30_000usize)
        .filter(|i| i % 7 != 0 && i % 10 == 1)
        .count();
    let count = "SELECT COUNT(*) FROM m WHERE c LIKE 'w1%'";
    assert_eq!(ids(db, count), vec![ones.to_string()], "{tag}: {count}");
    let count = "SELECT COUNT(*) FROM m WHERE c LIKE 'w_1%'";
    assert_eq!(ids(db, count), vec!["0".to_string()], "{tag}: {count}");
}

#[test]
fn bare_percent_leaves_the_nulls_out() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("n.mote");
    {
        let db = Database::create(&path).unwrap();
        exec(&db, "CREATE TABLE n (id INT PRIMARY KEY, c TEXT)");
        exec(
            &db,
            "INSERT INTO n VALUES (1, 'a'), (2, NULL), (3, ''), (4, NULL), (5, 'b')",
        );
        exec(&db, "CREATE TABLE m (id INT PRIMARY KEY, c TEXT)");
        let rows: Vec<Vec<Value>> = (1..=30_000usize)
            .map(|i| {
                vec![
                    Value::Integer(i as i64),
                    if i % 7 == 0 {
                        Value::Null
                    } else {
                        Value::Text(format!("w{}", i % 10).into())
                    },
                ]
            })
            .collect();
        db.insert_rows("m", rows).unwrap();
        percent(&db, "same session");
        db.close().unwrap();
    }
    let mut tag = "reopened";
    for _ in 0..2 {
        let db = Database::open(&path).unwrap();
        percent(&db, tag);
        exec(&db, "CHECKPOINT");
        percent(&db, "after CHECKPOINT");
        db.close().unwrap();
        tag = "reopened again";
    }
}
