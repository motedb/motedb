//! 🔴 0.18.8 regression — `LIKE` and the `_` wildcard.
//!
//! `_` is one character. Two things broke that:
//!
//! * The prefix scan of `LIKE 'prefix%'` took a `_` in the prefix for the
//!   character `_` — on three of its roads — where the fourth took it for any
//!   one byte. `c LIKE '_a%'` over a column holding a NULL, a deleted row or a
//!   second segment matched nothing; over a fresh column it matched by bytes,
//!   so a Chinese character (three of them) never fitted.
//! * Everywhere else the pattern was matched by bytes: `name LIKE '_明%'`
//!   never matched `小明`.
//!
//! A prefix with a `_` in it no longer takes the prefix scan; it is matched
//! like every other pattern, in characters.

#[path = "common/mod.rs"]
mod common;
use common::*;
use motedb::types::Value;
use motedb::{Database, QueryResult};
use tempfile::TempDir;

const DDL: &str = "CREATE TABLE w (id INT PRIMARY KEY, c TEXT, d INT)";
const ROWS: &str = "INSERT INTO w VALUES \
(1, 'banana', 1), (2, NULL, 2), (3, 'date', 3), (4, 'elderberry', 4), (5, 'fig', 5), \
(6, 'grape', 6), (7, 'kiwi', 7), (8, 'lemon', 8), (9, 'mango', 9), (10, 'apple', 10), \
(11, 'cust_1', 1), (12, 'custX1', 2), (13, 'customer1', 3), (14, 'a_b', 4), \
(15, '小明', 1), (16, '王大明', 2), (17, '明哥', 3), (18, '王小明', 1), (19, 'éx', 2), \
(20, '日本語', 3), (21, 'freedom', 1), (22, 'a明', 2)";

/// `(pattern, the ids whose `c` matches it)`. Row 3 (`date`) is in the `_a%`
/// matches alone; nothing else here matches row 3 or row 6.
const PATTERNS: &[(&str, &[i64])] = &[
    ("_a%", &[1, 3, 9]),
    ("ba_a%", &[1]),
    ("ki_i%", &[7]),
    ("__e%", &[21]),
    ("a_%", &[10, 14, 22]),
    // `cust_%` is `cust`, any one character, anything: `customer1` too.
    ("cust_%", &[11, 12, 13]),
    ("cust__%", &[11, 12, 13]),
    ("__", &[15, 17, 19, 22]),
    ("___", &[5, 14, 16, 18, 20]),
    ("_x", &[19]),
    ("_明%", &[15, 22]),
    ("_明", &[15, 22]),
    ("王_%", &[16, 18]),
    ("王__", &[16, 18]),
    ("_本%", &[20]),
    ("日__", &[20]),
    ("_文%", &[]),
];

/// What the state holds. `a` is the result of `c LIKE '_a%'`.
struct State {
    tag: &'static str,
    /// The ids whose `c` is not NULL.
    present: Vec<i64>,
    a: Vec<i64>,
    /// The first column of `SELECT d, COUNT(*) … GROUP BY d`.
    d: Vec<i64>,
    /// `SELECT id … ORDER BY c DESC, id DESC`.
    by_c_desc: Vec<i64>,
    /// `SELECT DISTINCT c … ORDER BY c`.
    distinct: Vec<&'static str>,
    /// The ids whose `c` starts with `b`.
    b: Vec<i64>,
}

fn strings(values: &[i64]) -> Vec<String> {
    values.iter().map(i64::to_string).collect()
}

fn create(path: &std::path::Path) {
    let db = Database::create(path).unwrap();
    exec(&db, DDL);
    exec(&db, ROWS);
    db.close().unwrap();
}

fn write(path: &std::path::Path) {
    let db = Database::open(path).unwrap();
    exec(&db, "DELETE FROM w WHERE id = 3");
    exec(&db, "UPDATE w SET c = 'ba_na' WHERE id = 6");
    exec(&db, "INSERT INTO w VALUES (23, 'mango', 1)");
    db.close().unwrap();
}

fn rows(db: &Database, sql: &str) -> Vec<Vec<String>> {
    match db.execute(sql).unwrap().materialize().unwrap() {
        QueryResult::Select { rows, .. } => rows
            .iter()
            .map(|r| {
                r.iter()
                    .map(|v| match v {
                        Value::Integer(i) => i.to_string(),
                        Value::Text(s) => s.to_string(),
                        other => panic!("{sql}: {other:?}"),
                    })
                    .collect()
            })
            .collect(),
        _ => Vec::new(),
    }
}

fn ids(db: &Database, sql: &str) -> Vec<String> {
    rows(db, sql).into_iter().map(|r| r[0].clone()).collect()
}

fn check(db: &Database, state: &State) {
    let tag = state.tag;
    for (pattern, want) in PATTERNS {
        // banana, date, mango and — once written — `ba_na` are the `_a%`
        // matches; `ba_na` has an `n` where `ba_a%` asks for an `a`.
        let want: Vec<i64> = if *pattern == "_a%" {
            state.a.clone()
        } else {
            want.to_vec()
        };
        let sql = format!("SELECT id FROM w WHERE c LIKE '{pattern}' ORDER BY id");
        assert_eq!(ids(db, &sql), strings(&want), "{tag}: {sql}");
        // The same pattern as a count.
        let count = format!("SELECT COUNT(*) FROM w WHERE c LIKE '{pattern}'");
        assert_eq!(
            ids(db, &count),
            vec![want.len().to_string()],
            "{tag}: {count}"
        );
        // And as NOT LIKE.
        let not = format!("SELECT id FROM w WHERE c NOT LIKE '{pattern}' ORDER BY id");
        let not_want: Vec<i64> = state
            .present
            .iter()
            .copied()
            .filter(|id| !want.contains(id))
            .collect();
        assert_eq!(ids(db, &not), strings(&not_want), "{tag}: {not}");
    }

    let a = strings(&state.a);
    assert_eq!(
        ids(
            db,
            "SELECT id FROM w WHERE c LIKE '_a%' OR c LIKE 'ki_i%' ORDER BY id"
        ),
        strings(&{
            let mut v = state.a.clone();
            v.push(7);
            v.sort_unstable();
            v
        }),
        "{tag}: OR"
    );
    assert_eq!(
        ids(
            db,
            "SELECT id FROM w WHERE d = 1 AND c LIKE '_a%' ORDER BY id"
        ),
        strings(
            &state
                .a
                .iter()
                .copied()
                .filter(|&id| id == 1 || id == 23)
                .collect::<Vec<_>>()
        ),
        "{tag}: AND"
    );
    assert_eq!(
        ids(
            db,
            "SELECT id FROM w WHERE c LIKE '_a%' ORDER BY id DESC LIMIT 2"
        ),
        a.iter().rev().take(2).cloned().collect::<Vec<_>>(),
        "{tag}: LIMIT"
    );
    assert_eq!(
        ids(
            db,
            "SELECT id FROM w WHERE c LIKE '_a%' ORDER BY id LIMIT 2 OFFSET 1"
        ),
        a.iter().skip(1).take(2).cloned().collect::<Vec<_>>(),
        "{tag}: LIMIT OFFSET"
    );
    assert_eq!(
        rows(
            db,
            "SELECT d, COUNT(*) FROM w WHERE c LIKE '_a%' GROUP BY d ORDER BY d"
        )
        .into_iter()
        .map(|r| r[0].clone())
        .collect::<Vec<_>>(),
        strings(&state.d),
        "{tag}: GROUP BY"
    );
    assert_eq!(
        ids(
            db,
            "SELECT id FROM w WHERE c LIKE '_a%' ORDER BY c DESC, id DESC"
        ),
        strings(&state.by_c_desc),
        "{tag}: ORDER BY c"
    );
    assert_eq!(
        rows(db, "SELECT DISTINCT c FROM w WHERE c LIKE '_a%' ORDER BY c"),
        state
            .distinct
            .iter()
            .map(|s| vec![s.to_string()])
            .collect::<Vec<_>>(),
        "{tag}: DISTINCT"
    );
    // An escaped `_` is the character.
    assert_eq!(
        ids(
            db,
            "SELECT id FROM w WHERE c LIKE 'cust!_%' ESCAPE '!' ORDER BY id"
        ),
        vec!["11".to_string()],
        "{tag}: ESCAPE"
    );
    assert!(
        ids(
            db,
            "SELECT id FROM w WHERE c LIKE '!_a%' ESCAPE '!' ORDER BY id"
        )
        .is_empty(),
        "{tag}: nothing starts with _a"
    );
    // A prefix without a `_` still goes by the prefix scan, NULL or not.
    assert_eq!(
        ids(db, "SELECT id FROM w WHERE c LIKE 'b%' ORDER BY id"),
        strings(&state.b),
        "{tag}: b%"
    );
    assert_eq!(
        ids(db, "SELECT id FROM w WHERE c LIKE 'da%' ORDER BY id"),
        strings(
            &state
                .present
                .iter()
                .copied()
                .filter(|&id| id == 3)
                .collect::<Vec<_>>()
        ),
        "{tag}: da%"
    );
    assert_eq!(
        ids(
            db,
            "SELECT id FROM w WHERE c LIKE '王_%' OR c LIKE '_本%' ORDER BY id"
        ),
        vec!["16", "18", "20"],
        "{tag}: two patterns"
    );
}

#[test]
fn underscore_is_one_character() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("w.mote");
    create(&path);
    let db = Database::open(&path).unwrap();
    check(
        &db,
        &State {
            tag: "reopened",
            present: (1..=22).filter(|id| *id != 2).collect(),
            a: vec![1, 3, 9],
            d: vec![1, 3, 9],
            by_c_desc: vec![9, 3, 1],
            distinct: vec!["banana", "date", "mango"],
            b: vec![1],
        },
    );
}

#[test]
fn in_the_session_that_wrote_the_rows() {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path().join("w.mote")).unwrap();
    exec(&db, DDL);
    exec(&db, ROWS);
    check(
        &db,
        &State {
            tag: "same session",
            present: (1..=22).filter(|id| *id != 2).collect(),
            a: vec![1, 3, 9],
            d: vec![1, 3, 9],
            by_c_desc: vec![9, 3, 1],
            distinct: vec!["banana", "date", "mango"],
            b: vec![1],
        },
    );
}

/// A deleted match, a row updated into a match and a row written after a
/// reopen: tombstones, a second segment.
#[test]
fn with_a_deleted_an_updated_and_a_new_row() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("w.mote");
    create(&path);
    write(&path);
    let state = State {
        tag: "after the writes",
        present: (1..=22)
            .filter(|id| *id != 2 && *id != 3)
            .chain([23])
            .collect(),
        a: vec![1, 6, 9, 23],
        d: vec![1, 6, 9],
        // `banana` > `ba_na`: `_` sorts below `n`.
        by_c_desc: vec![23, 9, 1, 6],
        distinct: vec!["ba_na", "banana", "mango"],
        b: vec![1, 6],
    };
    let db = Database::open(&path).unwrap();
    check(&db, &state);
    drop(db);
    // And once more after another reopen.
    let db = Database::open(&path).unwrap();
    check(
        &db,
        &State {
            tag: "reopened again",
            ..state
        },
    );
}
