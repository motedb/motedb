//! Indexes created through the Rust API (`db.create_column_index`,
//! `db.create_vector_index`, `db.create_text_index`) are indexes like the ones
//! `CREATE … INDEX` makes: listed by `SHOW INDEXES`, removable with
//! `DROP INDEX`, removed together with their table, rebuilt after a crash, and
//! — for full-text — filled with the rows the table already has.
//!
//! Eleven of the fourteen tests fail on 0.18.6 (240a91d): those three APIs built
//! the index without registering it. The three that pass there are guards —
//! nothing is registered for a name without a table or a missing table, and
//! the SQL-made column index is not built twice.

use motedb::types::{Point3D, Value};
use motedb::{Database, MoteDB, QueryResult};
use std::path::{Path, PathBuf};

fn database(tag: &str) -> (tempfile::TempDir, PathBuf) {
    let dir = tempfile::TempDir::new().unwrap();
    let path = dir.path().join(format!("{tag}.mote"));
    (dir, path)
}

/// The rows of `SHOW INDEXES FROM <table>`: (table, index, column, type).
fn listed_indexes(db: &Database, table: &str) -> Vec<(String, String, String, String)> {
    let QueryResult::Select { rows, .. } = db
        .execute(&format!("SHOW INDEXES FROM {table}"))
        .unwrap()
        .materialize()
        .unwrap()
    else {
        panic!("SHOW INDEXES returned no rows");
    };
    rows.iter()
        .map(|row| {
            let text = |v: &Value| match v {
                Value::Text(t) => t.to_string(),
                other => format!("{other:?}"),
            };
            (text(&row[0]), text(&row[1]), text(&row[2]), text(&row[3]))
        })
        .collect()
}

/// Everything under `<db>.mote/indexes/`, as paths relative to it.
fn index_files(db_path: &Path) -> Vec<String> {
    fn walk(dir: &Path, base: &Path, out: &mut Vec<String>) {
        let Ok(entries) = std::fs::read_dir(dir) else {
            return;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                walk(&path, base, out);
            } else {
                out.push(
                    path.strip_prefix(base)
                        .unwrap()
                        .to_string_lossy()
                        .to_string(),
                );
            }
        }
    }
    let base = db_path.join("indexes");
    let mut out = Vec::new();
    walk(&base, &base, &mut out);
    out.sort();
    out
}

fn count(db: &Database, sql: &str) -> i64 {
    let Value::Integer(n) = &db.query(sql).unwrap()[0][0] else {
        panic!("not a count: {sql}");
    };
    *n
}

fn ids(db: &Database, sql: &str) -> Vec<i64> {
    db.query(sql)
        .unwrap()
        .iter()
        .map(|row| match &row[0] {
            Value::Integer(n) => *n,
            other => panic!("not an id: {other:?}"),
        })
        .collect()
}

fn text(value: &str) -> Value {
    Value::Text(value.into())
}

/// A table `t (id INT PRIMARY KEY, c TEXT)` with `rows` rows `('v{i}', i)`.
fn table_with_texts(db: &Database, rows: i64) {
    db.execute("CREATE TABLE t (id INT PRIMARY KEY, c TEXT)")
        .unwrap();
    let mut sql = String::from("INSERT INTO t VALUES ");
    for i in 0..rows {
        if i > 0 {
            sql.push(',');
        }
        sql.push_str(&format!("({i}, 'v{i}')"));
    }
    db.execute(&sql).unwrap();
}

/// A table `docs (id INT PRIMARY KEY, embedding VECTOR(4))` with `rows` rows.
fn table_with_vectors(db: &Database, rows: i64) {
    db.execute("CREATE TABLE docs (id INT PRIMARY KEY, embedding VECTOR(4))")
        .unwrap();
    let mut sql = String::from("INSERT INTO docs VALUES ");
    for i in 0..rows {
        if i > 0 {
            sql.push(',');
        }
        sql.push_str(&format!(
            "({i}, [{}, {}, {}, {}])",
            i % 5,
            i % 7,
            i % 3,
            i % 11
        ));
    }
    db.execute(&sql).unwrap();
}

/// What `query_by_column` answers for `value`, as far as it answers: a table
/// without an index on the column gives an error, which is `None` here. It
/// must never name a row that does not hold the value.
fn ids_that_hold(db: &Database, table: &str, column: &str, value: &str) -> Option<Vec<u64>> {
    let ids = db.query_by_column(table, column, &text(value)).ok()?;
    Some(
        ids.iter()
            .filter(|id| match db.get_row_map(table, **id) {
                Ok(Some(row)) => row.get(column) == Some(&text(value)),
                _ => false,
            })
            .copied()
            .collect(),
    )
}

/// `lookup` answered nothing for the value, or exactly `expected`.
fn answered(db: &Database, table: &str, column: &str, value: &str, expected: &[u64]) -> bool {
    match ids_that_hold(db, table, column, value) {
        None => true,
        Some(ids) => ids == expected,
    }
}

// ---------------------------------------------------------------- column

#[test]
fn a_column_index_made_by_the_rust_api_is_listed_and_can_be_dropped() {
    let (dir, path) = database("col_drop");
    let db = Database::create(&path).unwrap();
    table_with_texts(&db, 30);
    db.create_column_index("t", "c").unwrap();

    assert_eq!(
        listed_indexes(&db, "t"),
        vec![("t".into(), "t.c".into(), "c".into(), "column".into())]
    );
    assert_eq!(db.query_by_column("t", "c", &text("v7")).unwrap(), vec![7]);
    assert!(index_files(&path).contains(&"column_t.c.idx".to_string()));

    db.execute("DROP INDEX \"t.c\"").unwrap();
    assert!(listed_indexes(&db, "t").is_empty());
    assert!(index_files(&path).is_empty(), "{:?}", index_files(&path));
    assert!(db.query_by_column("t", "c", &text("v7")).is_err());
    // The table is untouched
    assert_eq!(ids(&db, "SELECT id FROM t WHERE c = 'v7'"), vec![7]);

    // And the index can be built again under the same name
    db.create_column_index("t", "c").unwrap();
    assert_eq!(db.query_by_column("t", "c", &text("v7")).unwrap(), vec![7]);
    db.close().unwrap();
    drop(dir);
}

#[test]
fn a_column_index_made_by_the_rust_api_survives_reopen() {
    let (dir, path) = database("col_reopen");
    {
        let db = Database::create(&path).unwrap();
        table_with_texts(&db, 30);
        db.create_column_index("t", "c").unwrap();
        db.close().unwrap();
    }
    let db = Database::open(&path).unwrap();
    assert_eq!(
        listed_indexes(&db, "t"),
        vec![("t".into(), "t.c".into(), "c".into(), "column".into())]
    );
    assert_eq!(db.query_by_column("t", "c", &text("v7")).unwrap(), vec![7]);
    db.close().unwrap();
    drop(dir);
}

#[test]
fn a_column_index_made_by_the_rust_api_is_removed_with_its_table() {
    let (dir, path) = database("col_table");
    let db = Database::create(&path).unwrap();
    table_with_texts(&db, 30);
    db.create_column_index("t", "c").unwrap();

    db.execute("DROP TABLE t").unwrap();
    assert!(index_files(&path).is_empty(), "{:?}", index_files(&path));

    // A new table under the same name: nothing of the old index may answer
    db.execute("CREATE TABLE t (id INT PRIMARY KEY, c TEXT)")
        .unwrap();
    db.execute("INSERT INTO t VALUES (1, 'new a'), (2, 'new b')")
        .unwrap();
    assert!(
        answered(&db, "t", "c", "v7", &[]),
        "the dropped table's index answered: {:?}",
        ids_that_hold(&db, "t", "c", "v7")
    );
    assert!(answered(&db, "t", "c", "new a", &[1]));

    // … in the same session and after a reopen
    db.close().unwrap();
    let db = Database::open(&path).unwrap();
    assert!(
        answered(&db, "t", "c", "v7", &[]),
        "stale entry from the dropped table: {:?}",
        ids_that_hold(&db, "t", "c", "v7")
    );
    assert!(answered(&db, "t", "c", "new a", &[1]));
    assert!(listed_indexes(&db, "t").is_empty());
    db.close().unwrap();
    drop(dir);
}

#[test]
fn a_column_index_made_by_the_rust_api_is_rebuilt_after_a_crash() {
    const CHILD: &str = "MOTE_TEST_CRASH_CHILD";
    if std::env::var_os(CHILD).is_some() {
        // The child: build the index, write more rows, die without closing
        let path = PathBuf::from(std::env::var("MOTE_TEST_CRASH_DB").unwrap());
        let db = Database::create(&path).unwrap();
        table_with_texts(&db, 200);
        db.create_column_index("t", "c").unwrap();
        db.execute("INSERT INTO t VALUES (201, 'v201'), (202, 'v202'), (203, 'v203')")
            .unwrap();
        std::process::exit(0);
    }

    let (dir, path) = database("col_crash");
    let exe = std::env::current_exe().unwrap();
    let status = std::process::Command::new(&exe)
        .args([
            "--exact",
            "a_column_index_made_by_the_rust_api_is_rebuilt_after_a_crash",
        ])
        .env(CHILD, "1")
        .env("MOTE_TEST_CRASH_DB", &path)
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .unwrap();
    assert!(status.success());

    let db = Database::open(&path).unwrap();
    assert_eq!(count(&db, "SELECT COUNT(*) FROM t"), 203);
    // Rows written after the index was built are in the rebuilt index
    assert_eq!(db.query_by_column("t", "c", &text("v5")).unwrap(), vec![5]);
    assert_eq!(
        db.query_by_column("t", "c", &text("v202")).unwrap(),
        vec![202]
    );
    db.close().unwrap();
    drop(dir);
}

#[test]
fn calling_create_column_index_again_leaves_the_sql_index_alone() {
    let (dir, path) = database("col_again");
    let db = Database::create(&path).unwrap();
    table_with_texts(&db, 30);
    db.execute("CREATE INDEX ix_c ON t(c)").unwrap();

    // The column already has an index: nothing is built, nothing replaced
    db.create_column_index("t", "c").unwrap();
    assert_eq!(
        listed_indexes(&db, "t"),
        vec![("t".into(), "ix_c".into(), "c".into(), "column".into())]
    );

    // Later rows reach the one index both names point at
    db.execute("INSERT INTO t VALUES (100, 'hundred')").unwrap();
    assert_eq!(
        db.query_by_column("t", "c", &text("hundred")).unwrap(),
        vec![100]
    );
    assert_eq!(db.query_by_column("t", "c", &text("v3")).unwrap(), vec![3]);
    db.close().unwrap();
    drop(dir);
}

// ---------------------------------------------------------------- vector

#[test]
fn a_vector_index_made_by_the_rust_api_is_listed_and_can_be_dropped() {
    let (dir, path) = database("vec_drop");
    let db = Database::create(&path).unwrap();
    table_with_vectors(&db, 200);
    db.create_vector_index("docs_embedding", 4).unwrap();

    assert_eq!(
        listed_indexes(&db, "docs"),
        vec![(
            "docs".into(),
            "docs_embedding".into(),
            "embedding".into(),
            "vector".into()
        )]
    );
    assert_eq!(
        db.vector_index_stats("docs_embedding")
            .unwrap()
            .total_vectors,
        200
    );
    assert!(index_files(&path)
        .iter()
        .all(|f| f.starts_with("vector_docs_embedding/")));

    db.execute("DROP INDEX docs_embedding").unwrap();
    assert!(listed_indexes(&db, "docs").is_empty());
    assert!(index_files(&path).is_empty(), "{:?}", index_files(&path));
    assert!(db.vector_index_stats("docs_embedding").is_err());
    // The query works without the index
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM docs WHERE KNN_SEARCH(embedding, [1, 2, 0, 3], 20)"
        ),
        20
    );
    db.close().unwrap();
    drop(dir);
}

#[test]
fn a_vector_index_made_by_the_rust_api_is_removed_with_its_table() {
    let (dir, path) = database("vec_table");
    let db = Database::create(&path).unwrap();
    table_with_vectors(&db, 200);
    db.create_vector_index("docs_embedding", 4).unwrap();
    db.execute("DROP TABLE docs").unwrap();
    assert!(index_files(&path).is_empty(), "{:?}", index_files(&path));

    // … also when the index was built in an earlier session
    db.execute("CREATE TABLE docs (id INT PRIMARY KEY, embedding VECTOR(4))")
        .unwrap();
    db.execute("INSERT INTO docs VALUES (1, [1, 0, 0, 0])")
        .unwrap();
    db.create_vector_index("docs_embedding", 4).unwrap();
    db.close().unwrap();
    let db = Database::open(&path).unwrap();
    assert_eq!(
        listed_indexes(&db, "docs"),
        vec![(
            "docs".into(),
            "docs_embedding".into(),
            "embedding".into(),
            "vector".into()
        )]
    );
    db.execute("DROP TABLE docs").unwrap();
    assert!(index_files(&path).is_empty(), "{:?}", index_files(&path));
    db.close().unwrap();
    drop(dir);
}

#[test]
fn a_vector_index_finds_its_column_when_the_table_name_has_an_underscore() {
    let (dir, path) = database("vec_underscore");
    let db = Database::create(&path).unwrap();
    db.execute("CREATE TABLE my_docs (id INT PRIMARY KEY, embedding VECTOR(4))")
        .unwrap();
    let mut sql = String::from("INSERT INTO my_docs VALUES ");
    for i in 0..200 {
        if i > 0 {
            sql.push(',');
        }
        sql.push_str(&format!(
            "({i}, [{}, {}, {}, {}])",
            i % 5,
            i % 7,
            i % 3,
            i % 11
        ));
    }
    db.execute(&sql).unwrap();

    // "my_docs_embedding" is table `my_docs`, column `embedding` — not table `my`
    db.create_vector_index("my_docs_embedding", 4).unwrap();
    assert_eq!(
        db.vector_index_stats("my_docs_embedding")
            .unwrap()
            .total_vectors,
        200
    );
    assert_eq!(
        listed_indexes(&db, "my_docs"),
        vec![(
            "my_docs".into(),
            "my_docs_embedding".into(),
            "embedding".into(),
            "vector".into()
        )]
    );
    db.close().unwrap();
    drop(dir);
}

#[test]
fn a_cosine_vector_index_keeps_its_metric_after_reopen() {
    let (dir, path) = database("vec_metric");
    // `[10, 1]` points in the same direction as the query, `[1, 0]` is nearer
    // by euclidean distance
    let nearest = |engine: &MoteDB| -> Vec<u64> {
        engine
            .vector_search("e_embedding", &[1.0, 1.0], 2)
            .unwrap()
            .into_iter()
            .map(|(row_id, _distance)| row_id)
            .collect()
    };
    {
        let db = Database::create(&path).unwrap();
        db.execute("CREATE TABLE e (id INT PRIMARY KEY, embedding VECTOR(2))")
            .unwrap();
        db.execute("INSERT INTO e VALUES (1, [1, 0]), (2, [10, 1])")
            .unwrap();
        db.close().unwrap();

        let engine = MoteDB::open(&path).unwrap();
        engine
            .create_vector_index_with("e_embedding", 2, Some("cosine"), &[])
            .unwrap();
        assert_eq!(nearest(&engine), vec![2, 1], "cosine before the reopen");
        engine.flush().unwrap();
    }
    let engine = MoteDB::open(&path).unwrap();
    assert_eq!(nearest(&engine), vec![2, 1], "cosine after the reopen");
    drop(engine);
    drop(dir);
}

// ---------------------------------------------------------------- text

#[test]
fn a_text_index_made_by_the_rust_api_indexes_the_rows_that_are_already_there() {
    let (dir, path) = database("fts_backfill");
    let db = Database::create(&path).unwrap();
    db.execute("CREATE TABLE articles (id INT PRIMARY KEY, content TEXT)")
        .unwrap();
    let mut sql = String::from("INSERT INTO articles VALUES ");
    for i in 0..300 {
        if i > 0 {
            sql.push(',');
        }
        sql.push_str(&format!("({i}, 'rust document number {i}')"));
    }
    db.execute(&sql).unwrap();

    db.create_text_index("articles_content").unwrap();
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM articles WHERE MATCH(content, 'rust')"
        ),
        300
    );
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM articles WHERE MATCH(content, 'number 42')"
        ),
        1
    );
    assert_eq!(
        listed_indexes(&db, "articles"),
        vec![(
            "articles".into(),
            "articles_content".into(),
            "content".into(),
            "text".into()
        )]
    );

    // Rows written afterwards are indexed too
    db.execute("INSERT INTO articles VALUES (300, 'rust after the index')")
        .unwrap();
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM articles WHERE MATCH(content, 'after')"
        ),
        1
    );

    db.execute("DROP INDEX articles_content").unwrap();
    assert!(listed_indexes(&db, "articles").is_empty());
    assert!(index_files(&path).is_empty(), "{:?}", index_files(&path));
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM articles WHERE MATCH(content, 'after')"
        ),
        1
    );
    db.close().unwrap();
    drop(dir);
}

#[test]
fn a_text_index_made_by_the_rust_api_is_removed_with_its_table() {
    let (dir, path) = database("fts_table");
    let db = Database::create(&path).unwrap();
    db.execute("CREATE TABLE articles (id INT PRIMARY KEY, content TEXT)")
        .unwrap();
    db.execute("INSERT INTO articles VALUES (1, 'hello world')")
        .unwrap();
    db.create_text_index("articles_content").unwrap();
    assert!(!index_files(&path).is_empty());

    db.execute("DROP TABLE articles").unwrap();
    assert!(index_files(&path).is_empty(), "{:?}", index_files(&path));
    db.close().unwrap();
    drop(dir);
}

// ---------------------------------------------------------------- standalone names stay standalone

#[test]
fn a_text_index_whose_name_names_no_table_is_not_registered() {
    let (dir, path) = database("fts_standalone");
    {
        let db = Database::create(&path).unwrap();
        db.execute("CREATE TABLE articles (id INT PRIMARY KEY, content TEXT)")
            .unwrap();
        db.execute("INSERT INTO articles VALUES (1, 'hello world')")
            .unwrap();
        db.close().unwrap();

        // A name of its own: maintained by hand through insert_text / delete_text
        let engine = MoteDB::open(&path).unwrap();
        engine.create_text_index("notes").unwrap();
        engine.insert_text(1, "notes", "hand written note").unwrap();
        assert_eq!(
            engine
                .text_search_ranked("notes", "hand", 10)
                .unwrap()
                .len(),
            1
        );
    }
    let db = Database::open(&path).unwrap();
    assert!(listed_indexes(&db, "articles").is_empty());
    db.close().unwrap();
    drop(dir);
}

#[test]
fn an_index_on_a_missing_table_or_column_is_refused_and_not_registered() {
    let (dir, path) = database("missing_table");
    let db = Database::create(&path).unwrap();
    db.execute("CREATE TABLE t (id INT PRIMARY KEY, c TEXT)")
        .unwrap();
    db.execute("INSERT INTO t VALUES (1, 'one')").unwrap();

    // 0.18.7: an error, not a silent Ok that left nothing behind.
    let err = db.create_column_index("no_such_table", "c").unwrap_err();
    assert!(err.to_string().contains("no_such_table"), "{err}");
    let err = db.create_column_index("t", "no_such_column").unwrap_err();
    assert!(err.to_string().contains("no_such_column"), "{err}");
    assert!(listed_indexes(&db, "t").is_empty());
    assert!(!path
        .join("indexes")
        .join("column_no_such_table.c.idx")
        .exists());
    assert!(!path
        .join("indexes")
        .join("column_t.no_such_column.idx")
        .exists());
    // The real column can still be indexed
    db.create_column_index("t", "c").unwrap();
    assert_eq!(db.query_by_column("t", "c", &text("one")).unwrap(), vec![1]);
    db.close().unwrap();
    drop(dir);
}

// ---------------------------------------------------------------- adopted at open

/// Copies a directory tree.
fn copy_tree(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap().flatten() {
        let target = to.join(entry.file_name());
        if entry.path().is_dir() {
            copy_tree(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).unwrap();
        }
    }
}

#[test]
fn an_index_adopted_at_open_is_rebuilt_from_its_table() {
    let (dir, path) = database("adopted");
    {
        let db = Database::create(&path).unwrap();
        db.execute("CREATE TABLE v_src (id INT PRIMARY KEY, emb VECTOR(2))")
            .unwrap();
        db.execute(
            "INSERT INTO v_src VALUES (1, [10, 10]), (2, [11, 11]), (3, [12, 12]), (4, [13, 13])",
        )
        .unwrap();
        db.execute("CREATE TABLE v_dst (id INT PRIMARY KEY, emb VECTOR(2))")
            .unwrap();
        db.execute("INSERT INTO v_dst VALUES (1, [1, 0]), (2, [0, 1]), (3, [1, 1]), (4, [5, 5])")
            .unwrap();
        db.execute("CREATE TABLE p_src (id INT PRIMARY KEY, loc GEOMETRY)")
            .unwrap();
        db.execute(
            "INSERT INTO p_src VALUES
                (1, POINT3D(100, 100, 100)), (2, POINT3D(101, 101, 101)),
                (3, POINT3D(102, 102, 102)), (4, POINT3D(103, 103, 103))",
        )
        .unwrap();
        db.execute("CREATE TABLE p_dst (id INT PRIMARY KEY, loc GEOMETRY)")
            .unwrap();
        db.execute(
            "INSERT INTO p_dst VALUES
                (1, POINT3D(1, 0, 0)), (2, POINT3D(0, 1, 0)),
                (3, POINT3D(1, 1, 0)), (4, POINT3D(5, 5, 5))",
        )
        .unwrap();
        db.execute("CREATE TABLE d_src (id INT PRIMARY KEY, body TEXT)")
            .unwrap();
        db.execute(
            "INSERT INTO d_src VALUES
                (1, 'old table text one'), (2, 'old table text two'),
                (3, 'old table text three'), (4, 'old table text four')",
        )
        .unwrap();
        db.execute("CREATE TABLE d_dst (id INT PRIMARY KEY, body TEXT)")
            .unwrap();
        db.execute(
            "INSERT INTO d_dst VALUES
                (1, 'new table text one'), (2, 'new table text two'),
                (3, 'new table text three'), (4, 'new table text four')",
        )
        .unwrap();
        db.close().unwrap();
    }
    // Indexes on the `*_src` tables, then their files copied under the names
    // of the `*_dst` tables — files that no registry entry names, as 0.18.6
    // and earlier left behind
    {
        let engine = MoteDB::open(&path).unwrap();
        engine.create_vector_index("v_src_emb", 2, None).unwrap();
        engine.create_ioctree_index("p_src_loc").unwrap();
        engine.create_text_index("d_src_body").unwrap();
        engine.flush().unwrap();
    }
    let indexes = path.join("indexes");
    copy_tree(
        &indexes.join("vector_v_src_emb"),
        &indexes.join("vector_v_dst_emb"),
    );
    copy_tree(
        &indexes.join("ioctree_p_src_loc"),
        &indexes.join("ioctree_p_dst_loc"),
    );
    copy_tree(
        &indexes.join("text_d_src_body.fts.d"),
        &indexes.join("text_d_dst_body.fts.d"),
    );
    copy_tree(
        &indexes.join("text_d_src_body.dict.d"),
        &indexes.join("text_d_dst_body.dict.d"),
    );

    let names = |db: &Database, table: &str| -> Vec<String> {
        listed_indexes(db, table)
            .into_iter()
            .map(|(_, index, _, _)| index)
            .collect()
    };
    let vector_nearest = |db: &Database, index: &str, k: usize| -> Vec<u64> {
        db.vector_search(index, &[1.0, 0.0], k)
            .unwrap()
            .into_iter()
            .map(|(row_id, _)| row_id)
            .collect()
    };
    let check = |db: &Database, phase: &str| {
        assert_eq!(names(db, "v_dst"), vec!["v_dst_emb".to_string()], "{phase}");
        assert_eq!(names(db, "p_dst"), vec!["p_dst_loc".to_string()], "{phase}");
        assert_eq!(
            names(db, "d_dst"),
            vec!["d_dst_body".to_string()],
            "{phase}"
        );

        // Nearest to [1, 0]: rows 1, 3, 2 of v_dst — the files came from v_src,
        // whose nearest rows are 1, 2, 3
        assert_eq!(vector_nearest(db, "v_dst_emb", 3), vec![1, 3, 2], "{phase}");
        assert_eq!(
            db.vector_index_stats("v_dst_emb").unwrap().total_vectors,
            4,
            "{phase}"
        );
        let point_nearest: Vec<u64> = db
            .ioctree_knn_search("p_dst_loc", &Point3D::new(1.0, 0.0, 0.0), 3)
            .unwrap()
            .into_iter()
            .map(|(row_id, _)| row_id)
            .collect();
        assert_eq!(point_nearest, vec![1, 3, 2], "{phase}");
        assert_eq!(
            ids(db, "SELECT id FROM p_dst WHERE ST_KNN_3D(loc, 1, 0, 0, 3)"),
            vec![1, 3, 2],
            "{phase}"
        );
        assert_eq!(
            ids(db, "SELECT id FROM d_dst WHERE MATCH(body, 'new')"),
            vec![1, 2, 3, 4],
            "{phase}"
        );
        assert!(
            ids(db, "SELECT id FROM d_dst WHERE MATCH(body, 'old')").is_empty(),
            "{phase}"
        );

        // The indexes the files were copied from are untouched
        assert_eq!(vector_nearest(db, "v_src_emb", 3), vec![1, 2, 3], "{phase}");
        assert_eq!(
            ids(db, "SELECT id FROM d_src WHERE MATCH(body, 'old')"),
            vec![1, 2, 3, 4],
            "{phase}"
        );
    };
    let db = Database::open(&path).unwrap();
    check(&db, "after the open that adopted them");
    db.close().unwrap();
    let db = Database::open(&path).unwrap();
    check(&db, "after another open");
    db.close().unwrap();
    drop(dir);
}
