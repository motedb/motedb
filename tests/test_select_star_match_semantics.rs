//! `SELECT *` together with the index-backed predicates. The full-text fast
//! path projected a lone `*` as one unrecognized expression: every row came
//! back as a single NULL while the column names were the table's columns.
//!
//! `tests/test_select_star_match_semantics.rs` fails on 0.18.6 (240a91d) for
//! the full-text tests; the vector and spatial ones are guards.

use motedb::types::Value;
use motedb::{Database, QueryResult};

fn database(tag: &str) -> (tempfile::TempDir, std::path::PathBuf) {
    let dir = tempfile::TempDir::new().unwrap();
    let path = dir.path().join(format!("{tag}.mote"));
    (dir, path)
}

fn select(db: &Database, sql: &str) -> (Vec<String>, Vec<Vec<Value>>) {
    match db.execute(sql).unwrap().materialize().unwrap() {
        QueryResult::Select { columns, rows } => (columns, rows),
        other => panic!("{sql} -> {other:?}"),
    }
}

fn text(v: &Value) -> String {
    match v {
        Value::Text(t) => t.to_string(),
        other => format!("{other:?}"),
    }
}

fn articles(db: &Database) {
    db.execute("CREATE TABLE articles (id INT PRIMARY KEY, content TEXT, cat TEXT)")
        .unwrap();
    db.execute(
        "INSERT INTO articles VALUES
            (1, 'rust database', 'a'),
            (2, 'rust compiler', 'b'),
            (3, 'python web', 'a'),
            (4, 'database design', 'b')",
    )
    .unwrap();
    db.execute("CREATE TEXT INDEX articles_content ON articles(content)")
        .unwrap();
}

/// Every row is the table's row: three cells, the id first.
fn ids_and_width(db: &Database, sql: &str) -> Vec<(i64, usize)> {
    let (columns, rows) = select(db, sql);
    assert_eq!(columns, vec!["id", "content", "cat"], "{sql}");
    rows.iter()
        .map(|row| match &row[0] {
            Value::Integer(id) => (*id, row.len()),
            other => panic!("{sql}: first cell is {other:?}"),
        })
        .collect()
}

#[test]
fn select_star_with_match_in_where_returns_the_whole_rows() {
    let (dir, path) = database("star_match");
    let db = Database::create(&path).unwrap();
    articles(&db);

    assert_eq!(
        ids_and_width(
            &db,
            "SELECT * FROM articles WHERE MATCH(content, 'rust database')"
        ),
        vec![(1, 3)]
    );
    assert_eq!(
        ids_and_width(
            &db,
            "SELECT * FROM articles WHERE MATCH(content, 'database')"
        ),
        vec![(1, 3), (4, 3)]
    );
    assert_eq!(
        ids_and_width(
            &db,
            "SELECT * FROM articles WHERE MATCH(content, 'database') LIMIT 1"
        ),
        vec![(1, 3)]
    );
    assert_eq!(
        ids_and_width(
            &db,
            "SELECT * FROM articles WHERE MATCH(content, 'database') ORDER BY id DESC"
        ),
        vec![(4, 3), (1, 3)]
    );
    assert_eq!(
        ids_and_width(
            &db,
            "SELECT * FROM articles WHERE MATCH(content, '\"rust database\"')"
        ),
        vec![(1, 3)]
    );

    // The cells are the row's values, not just the right count of them
    let (_, rows) = select(
        &db,
        "SELECT * FROM articles WHERE MATCH(content, 'compiler')",
    );
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0], Value::Integer(2));
    assert_eq!(text(&rows[0][1]), "rust compiler");
    assert_eq!(text(&rows[0][2]), "b");

    // No hit: the column names, and no row
    let (columns, rows) = select(&db, "SELECT * FROM articles WHERE MATCH(content, 'cobol')");
    assert_eq!(columns, vec!["id", "content", "cat"]);
    assert!(rows.is_empty());

    // `db.query` goes through the same path
    let rows = db
        .query("SELECT * FROM articles WHERE MATCH(content, 'compiler')")
        .unwrap();
    assert_eq!(
        rows,
        vec![vec![
            Value::Integer(2),
            Value::Text("rust compiler".into()),
            Value::Text("b".into())
        ]]
    );
    db.close().unwrap();
    drop(dir);
}

#[test]
fn select_star_with_match_sees_the_transactions_writes() {
    let (dir, path) = database("star_match_txn");
    let db = Database::create(&path).unwrap();
    articles(&db);
    let tx = db.begin_transaction().unwrap();
    db.execute("INSERT INTO articles VALUES (5, 'new database row', 'a')")
        .unwrap();
    db.execute("UPDATE articles SET content = 'database, updated' WHERE id = 2")
        .unwrap();
    db.execute("DELETE FROM articles WHERE id = 4").unwrap();
    assert_eq!(
        ids_and_width(
            &db,
            "SELECT * FROM articles WHERE MATCH(content, 'database')"
        ),
        vec![(1, 3), (2, 3), (5, 3)]
    );
    let (_, rows) = select(
        &db,
        "SELECT * FROM articles WHERE MATCH(content, 'updated')",
    );
    assert_eq!(text(&rows[0][1]), "database, updated");
    assert_eq!(rows[0].len(), 3);
    db.rollback_transaction(tx).unwrap();
    assert_eq!(
        ids_and_width(
            &db,
            "SELECT * FROM articles WHERE MATCH(content, 'database')"
        ),
        vec![(1, 3), (4, 3)]
    );
    db.close().unwrap();
    drop(dir);
}

#[test]
fn select_star_with_match_after_a_reopen() {
    let (dir, path) = database("star_match_reopen");
    {
        let db = Database::create(&path).unwrap();
        articles(&db);
        db.close().unwrap();
    }
    let db = Database::open(&path).unwrap();
    assert_eq!(
        ids_and_width(
            &db,
            "SELECT * FROM articles WHERE MATCH(content, 'database')"
        ),
        vec![(1, 3), (4, 3)]
    );
    db.close().unwrap();
    drop(dir);
}

#[test]
fn select_star_with_the_vector_and_spatial_predicates() {
    let (dir, path) = database("star_other");
    let db = Database::create(&path).unwrap();
    db.execute("CREATE TABLE docs (id INT PRIMARY KEY, t TEXT, emb VECTOR(2))")
        .unwrap();
    db.execute(
        "INSERT INTO docs VALUES (1, 'a', [1, 0]), (2, 'b', [0, 1]), (3, 'c', [1, 1]), (4, 'd', [5, 5])",
    )
    .unwrap();
    db.execute("CREATE VECTOR INDEX docs_emb ON docs(emb)")
        .unwrap();
    let ids = |sql: &str| -> Vec<i64> {
        select(&db, sql)
            .1
            .iter()
            .map(|row| match &row[0] {
                Value::Integer(n) => *n,
                other => panic!("{sql}: {other:?}"),
            })
            .collect()
    };
    // With the index, then without it
    for _ in 0..2 {
        assert_eq!(
            ids("SELECT * FROM docs WHERE KNN_SEARCH(emb, [1, 0], 2)"),
            vec![1, 3]
        );
        assert_eq!(
            ids("SELECT * FROM docs ORDER BY emb <-> [1, 0] LIMIT 2"),
            vec![1, 3]
        );
        assert_eq!(
            ids("SELECT * FROM docs ORDER BY emb <#> [1, 0] DESC LIMIT 2"),
            vec![4, 1]
        );
        if db.execute("DROP INDEX docs_emb").is_err() {
            break;
        }
    }

    db.execute("CREATE TABLE loc (id INT PRIMARY KEY, n TEXT, c GEOMETRY)")
        .unwrap();
    db.execute(
        "INSERT INTO loc VALUES
            (1, 'a', POINT3D(0, 0, 0)),
            (2, 'b', POINT3D(1, 0, 0)),
            (3, 'c', POINT3D(5, 5, 5))",
    )
    .unwrap();
    for _ in 0..2 {
        assert_eq!(
            ids("SELECT * FROM loc WHERE ST_KNN_3D(c, 0, 0, 0, 2)"),
            vec![1, 2]
        );
        assert_eq!(
            ids("SELECT * FROM loc WHERE ST_RADIUS_3D(c, 0, 0, 0, 2)"),
            vec![1, 2]
        );
        assert_eq!(
            ids("SELECT * FROM loc ORDER BY c <-> POINT3D(1, 0, 0) LIMIT 2"),
            vec![2, 1]
        );
        if db.execute("CREATE SPATIAL INDEX loc_c ON loc(c)").is_err() {
            break;
        }
    }
    db.close().unwrap();
    drop(dir);
}
