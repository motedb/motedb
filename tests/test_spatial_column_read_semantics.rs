//! Reading a GEOMETRY column row by row.
//!
//! One cell of a spatial column was looked up by scanning the decoded column
//! from its start until the row id turned up: linear in the segment's row
//! count for every cell, quadratic for a segment read row by row. Every
//! merge paid it — on 0.18.6 the checkpoint that merges two segments of
//! 32,000 points took 3.3 s where the same checkpoint of a text table took
//! 0.17 s, and close to four times that per doubling (debug build).
//!
//! The lookup is a binary search now. The decoded column is written in row
//! order and the rows of a segment are in key order, so it is ordered by row
//! id — that is what the first two tests pin, with NULL cells, updated and
//! deleted rows, several segments, keys inserted out of order and rows
//! without an integer key. The third pins the cost: merging a spatial table
//! costs what merging a text table costs.
//!
//! On 0.18.6 (240a91d) the third test fails (19x at this size). The first
//! two pass there: the scan was correct, only slow — a read merged the table
//! into one segment before decoding whole columns.

use motedb::types::{Geometry, Point3D, SqlRow, Value};
use motedb::{DBConfig, Database, MoteDB, QueryResult};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

type Point = (f64, f64, f64);

fn database(tag: &str) -> (tempfile::TempDir, PathBuf) {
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

fn integer(v: &Value) -> i64 {
    match v {
        Value::Integer(n) => *n,
        other => panic!("not an integer: {other:?}"),
    }
}

fn text(v: &Value) -> String {
    match v {
        Value::Text(t) => t.to_string(),
        other => panic!("not text: {other:?}"),
    }
}

fn point_value(p: Point) -> Value {
    Value::Spatial(Box::new(Geometry::Point3D(Point3D::new(p.0, p.1, p.2))))
}

/// The coordinates of a 3D point cell; `None` for a NULL cell.
fn point_of(v: &Value) -> Option<Point> {
    match v {
        Value::Null => None,
        Value::Spatial(g) => match &**g {
            Geometry::Point3D(p) => Some((p.x, p.y, p.z)),
            other => panic!("not a 3D point: {other:?}"),
        },
        other => panic!("not a geometry cell: {other:?}"),
    }
}

/// How many segment files table `table` has on disk.
fn segments(path: &Path, table: &str) -> usize {
    let Ok(dir) = std::fs::read_dir(path.join("columnar_ms").join(table)) else {
        return 0;
    };
    dir.filter_map(|e| e.ok())
        .filter(|e| e.path().extension().is_some_and(|x| x == "sst"))
        .count()
}

/// `ids` in a deterministic shuffled order.
fn shuffled(mut ids: Vec<i64>) -> Vec<i64> {
    let mut state = 0x9E37_79B9_7F4A_7C15_u64;
    for i in (1..ids.len()).rev() {
        state ^= state >> 12;
        state ^= state << 25;
        state ^= state >> 27;
        ids.swap(i, (state % (i as u64 + 1)) as usize);
    }
    ids
}

fn insert_points(db: &Database, ids: &[i64], point: impl Fn(i64) -> Option<Point>) {
    let rows: Vec<SqlRow> = ids
        .iter()
        .map(|id| {
            let mut row = SqlRow::new();
            row.insert("id".to_string(), Value::Integer(*id));
            row.insert("name".to_string(), Value::Text(format!("n{id}").into()));
            row.insert(
                "loc".to_string(),
                point(*id).map(point_value).unwrap_or(Value::Null),
            );
            row
        })
        .collect();
    db.batch_insert_map("pts", rows).unwrap();
}

/// What `pts` holds: name and point of every live row, by id. `None` is a
/// NULL cell.
#[derive(Default)]
struct Model {
    rows: Vec<(i64, String, Option<Point>)>,
}

impl Model {
    /// The point `insert_points` writes for a row: `(id, 2 id, 3 id)`, NULL in
    /// every seventh row.
    fn point(id: i64) -> Option<Point> {
        (id % 7 != 0).then_some((id as f64, 2.0 * id as f64, 3.0 * id as f64))
    }

    /// Rows as [`Model::point`] writes them.
    fn load(&mut self, ids: &[i64]) {
        for id in ids {
            let id = *id;
            self.rows.push((id, format!("n{id}"), Self::point(id)));
        }
        self.rows.sort_by_key(|row| row.0);
    }

    fn get(&mut self, id: i64) -> &mut (i64, String, Option<Point>) {
        self.rows.iter_mut().find(|row| row.0 == id).unwrap()
    }

    fn remove(&mut self, id: i64) {
        self.rows.retain(|row| row.0 != id);
    }
}

fn assert_row(row: &[Value], expected: &(i64, String, Option<Point>), phase: &str) {
    assert_eq!(row.len(), 3, "{phase}");
    assert_eq!(integer(&row[0]), expected.0, "{phase}: id");
    assert_eq!(
        text(&row[1]),
        expected.1,
        "{phase}: name of row {}",
        expected.0
    );
    assert_eq!(
        point_of(&row[2]),
        expected.2,
        "{phase}: point of row {}",
        expected.0
    );
}

fn check_table(db: &Database, model: &Model, phase: &str) {
    // every row in one pass
    let (columns, rows) = select(db, "SELECT id, name, loc FROM pts ORDER BY id");
    assert_eq!(columns, vec!["id", "name", "loc"], "{phase}");
    assert_eq!(rows.len(), model.rows.len(), "{phase}: row count");
    for (row, expected) in rows.iter().zip(&model.rows) {
        assert_row(row, expected, phase);
    }

    // one row at a time: by key, and by another column
    for expected in &model.rows {
        let (_, rows) = select(
            db,
            &format!("SELECT id, name, loc FROM pts WHERE id = {}", expected.0),
        );
        assert_eq!(
            rows.len(),
            1,
            "{phase}: id {} -> {} rows",
            expected.0,
            rows.len()
        );
        assert_row(&rows[0], expected, phase);

        let (_, rows) = select(
            db,
            &format!(
                "SELECT id, name, loc FROM pts WHERE name = '{}'",
                expected.1
            ),
        );
        assert_eq!(
            rows.len(),
            1,
            "{phase}: name {} -> {} rows",
            expected.1,
            rows.len()
        );
        assert_row(&rows[0], expected, phase);
    }

    // the deleted rows are gone
    for id in [11, 305] {
        let (_, rows) = select(db, &format!("SELECT id FROM pts WHERE id = {id}"));
        assert!(
            rows.is_empty(),
            "{phase}: row {id} was deleted, got {rows:?}"
        );
    }
    let (_, rows) = select(db, "SELECT COUNT(*) FROM pts");
    assert_eq!(
        rows[0][0],
        Value::Integer(model.rows.len() as i64),
        "{phase}: COUNT(*)"
    );
}

fn check_streaming(path: &Path, model: &Model, phase: &str) {
    let engine = MoteDB::open(path).unwrap();
    let mut rows: Vec<(i64, String, Option<Point>)> = Vec::new();
    for item in engine.scan_table_rows_streaming("pts").unwrap() {
        let (_row_id, row) = item.unwrap();
        rows.push((integer(&row[0]), text(&row[1]), point_of(&row[2])));
    }
    drop(engine);
    rows.sort_by_key(|row| row.0);
    assert_eq!(rows, model.rows, "{phase}: scan_table_rows_streaming");
}

fn distance(a: Point, b: Point) -> f64 {
    ((a.0 - b.0).powi(2) + (a.1 - b.1).powi(2) + (a.2 - b.2).powi(2)).sqrt()
}

fn expected_within(model: &Model, q: Point, r: f64) -> Vec<i64> {
    let mut ids: Vec<i64> = model
        .rows
        .iter()
        .filter(|(_, _, loc)| loc.is_some_and(|p| distance(p, q) <= r))
        .map(|row| row.0)
        .collect();
    ids.sort_unstable();
    ids
}

/// Radius and k-nearest queries against a brute force over the model. The
/// points on integer coordinates and the query points are chosen so that no
/// two rows are at the same distance.
fn check_spatial_queries(db: &Database, model: &Model, phase: &str) {
    for (q, r) in [
        ((150.0, 300.0, 450.0), 1.0),
        ((5.0, 10.0, 15.0), 400.0),
        ((0.0, 0.0, 0.0), 700.0),
        ((1005.0, -5.0, 0.5), 2.0),
        ((-4.0, -8.0, -12.0), 40.0),
    ] {
        let (_, rows) = select(
            db,
            &format!(
                "SELECT id FROM pts WHERE ST_RADIUS_3D(loc, {}, {}, {}, {})",
                q.0, q.1, q.2, r
            ),
        );
        let mut ids: Vec<i64> = rows.iter().map(|row| integer(&row[0])).collect();
        ids.sort_unstable();
        assert_eq!(
            ids,
            expected_within(model, q, r),
            "{phase}: within {r} of {q:?}"
        );
    }

    let q: Point = (100.9, 201.8, 302.7);
    let mut nearest: Vec<(f64, i64)> = model
        .rows
        .iter()
        .filter_map(|(id, _, loc)| loc.map(|p| (distance(p, q), *id)))
        .collect();
    nearest.sort_by(|a, b| a.0.total_cmp(&b.0).then(a.1.cmp(&b.1)));
    let expected: Vec<i64> = nearest.iter().take(5).map(|(_, id)| *id).collect();
    let (_, rows) = select(
        db,
        &format!(
            "SELECT id FROM pts WHERE ST_KNN_3D(loc, {}, {}, {}, 5)",
            q.0, q.1, q.2
        ),
    );
    let got: Vec<i64> = rows.iter().map(|row| integer(&row[0])).collect();
    assert_eq!(
        got, expected,
        "{phase}: the five nearest rows of {q:?}, nearest first"
    );
}

#[test]
fn every_row_reads_its_own_point_whatever_the_layout() {
    let (dir, path) = database("spatial_rows");
    let mut model = Model::default();
    let db = Database::create(&path).unwrap();
    db.execute("CREATE TABLE pts (id INT PRIMARY KEY, name TEXT, loc GEOMETRY)")
        .unwrap();

    // 300 rows whose keys arrive out of order, a NULL point in every seventh
    // row; 50 more rows after a checkpoint
    let order = shuffled((1..=300).collect());
    insert_points(&db, &order, Model::point);
    model.load(&order);
    db.execute("CHECKPOINT").unwrap();
    let order = shuffled((301..=350).collect());
    insert_points(&db, &order, Model::point);
    model.load(&order);
    db.execute("CHECKPOINT").unwrap();

    // a new point for three rows, a NULL where a point was and a point where
    // NULL was, another column of one row, two rows deleted
    for id in [5i64, 77, 230] {
        db.execute(&format!(
            "UPDATE pts SET loc = POINT3D({}, {}, 0.5) WHERE id = {id}",
            1000 + id,
            -id
        ))
        .unwrap();
        model.get(id).2 = Some((1000.0 + id as f64, -(id as f64), 0.5));
    }
    db.execute("UPDATE pts SET loc = NULL WHERE id = 40")
        .unwrap();
    model.get(40).2 = None;
    db.execute("UPDATE pts SET loc = POINT3D(21, 42, 63) WHERE id = 21")
        .unwrap();
    model.get(21).2 = Some((21.0, 42.0, 63.0));
    db.execute("UPDATE pts SET name = 'renamed' WHERE id = 120")
        .unwrap();
    model.get(120).1 = "renamed".to_string();
    for id in [11i64, 305] {
        db.execute(&format!("DELETE FROM pts WHERE id = {id}"))
            .unwrap();
        model.remove(id);
    }

    // the newest versions are in the write buffer
    check_table(&db, &model, "before the checkpoint");

    // … in a segment of their own
    db.execute("CHECKPOINT").unwrap();
    check_table(&db, &model, "after the checkpoint");
    db.close().unwrap();

    // … by the streaming scan, and after a reopen
    check_streaming(&path, &model, "streaming");
    let db = Database::open(&path).unwrap();
    check_table(&db, &model, "after a reopen");
    check_spatial_queries(&db, &model, "without a spatial index");

    // … and through a spatial index built from the same cells
    db.execute("CREATE SPATIAL INDEX pts_loc ON pts(loc)")
        .unwrap();
    check_table(&db, &model, "with a spatial index");
    check_spatial_queries(&db, &model, "with a spatial index");
    db.close().unwrap();
    drop(dir);
}

/// A row of `tags` as the test expects it: key, `n`, point.
type Tag = (String, i64, Option<Point>);

fn tag_row(n: i64, loc: Option<Point>) -> SqlRow {
    let mut row = SqlRow::new();
    row.insert("k".to_string(), Value::Text(format!("k{n:03}").into()));
    row.insert("n".to_string(), Value::Integer(n));
    row.insert(
        "loc".to_string(),
        loc.map(point_value).unwrap_or(Value::Null),
    );
    row
}

fn check_tags(db: &Database, expected: &[Tag], phase: &str) {
    let (columns, rows) = select(db, "SELECT k, n, loc FROM tags ORDER BY k");
    assert_eq!(columns, vec!["k", "n", "loc"], "{phase}");
    assert_eq!(rows.len(), expected.len(), "{phase}: row count");
    for (row, (key, n, loc)) in rows.iter().zip(expected) {
        assert_eq!(text(&row[0]), *key, "{phase}");
        assert_eq!(integer(&row[1]), *n, "{phase}: n of {key}");
        assert_eq!(point_of(&row[2]), *loc, "{phase}: point of {key}");
    }
    // one row at a time: by the text key, and by the integer column
    for (key, n, loc) in expected {
        let (_, rows) = select(db, &format!("SELECT k, n, loc FROM tags WHERE k = '{key}'"));
        assert_eq!(rows.len(), 1, "{phase}: {key} -> {} rows", rows.len());
        assert_eq!(point_of(&rows[0][2]), *loc, "{phase}: point of {key}");

        let (_, rows) = select(db, &format!("SELECT k, n, loc FROM tags WHERE n = {n}"));
        assert_eq!(rows.len(), 1, "{phase}: n = {n} -> {} rows", rows.len());
        assert_eq!(text(&rows[0][0]), *key, "{phase}: n = {n}");
        assert_eq!(point_of(&rows[0][2]), *loc, "{phase}: point of n = {n}");
    }
}

#[test]
fn rows_without_an_integer_key_read_their_own_points() {
    let (dir, path) = database("spatial_text_key");
    let db = Database::create(&path).unwrap();
    db.execute("CREATE TABLE tags (k TEXT PRIMARY KEY, n INT, loc GEOMETRY)")
        .unwrap();

    // The key order says nothing about the row order: 120 rows in a shuffled
    // order, a NULL point in every ninth row …
    let order = shuffled((0..120).collect());
    let mut expected: Vec<Tag> = Vec::new();
    let mut rows = Vec::new();
    for i in &order {
        let loc = (i % 9 != 0).then_some((*i as f64, *i as f64 + 0.5, -(*i as f64)));
        rows.push(tag_row(*i, loc));
        expected.push((format!("k{i:03}"), *i, loc));
    }
    db.batch_insert_map("tags", rows).unwrap();
    db.execute("CHECKPOINT").unwrap();

    // … and 30 more after a checkpoint
    let order = shuffled((120..150).collect());
    let mut rows = Vec::new();
    for i in &order {
        let loc = Some((*i as f64, *i as f64 + 0.5, -(*i as f64)));
        rows.push(tag_row(*i, loc));
        expected.push((format!("k{i:03}"), *i, loc));
    }
    db.batch_insert_map("tags", rows).unwrap();
    expected.sort_by(|a, b| a.0.cmp(&b.0));
    db.execute("CHECKPOINT").unwrap();

    // a new point for three rows, two rows deleted
    for i in [3i64, 44, 101] {
        db.execute(&format!(
            "UPDATE tags SET loc = POINT3D({}, 7.25, -9.5) WHERE k = 'k{i:03}'",
            500 + i
        ))
        .unwrap();
        let row = expected
            .iter_mut()
            .find(|row| row.0 == format!("k{i:03}"))
            .unwrap();
        row.2 = Some((500.0 + i as f64, 7.25, -9.5));
    }
    for i in [9i64, 133] {
        db.execute(&format!("DELETE FROM tags WHERE k = 'k{i:03}'"))
            .unwrap();
        let key = format!("k{i:03}");
        expected.retain(|row| row.0 != key);
    }

    check_tags(&db, &expected, "before the checkpoint");
    db.execute("CHECKPOINT").unwrap();
    check_tags(&db, &expected, "after the checkpoint");
    db.close().unwrap();

    // by the streaming scan, and after a reopen
    let engine = MoteDB::open(&path).unwrap();
    let mut rows: Vec<Tag> = Vec::new();
    for item in engine.scan_table_rows_streaming("tags").unwrap() {
        let (_, row) = item.unwrap();
        rows.push((text(&row[0]), integer(&row[1]), point_of(&row[2])));
    }
    drop(engine);
    rows.sort_by(|a, b| a.0.cmp(&b.0));
    assert_eq!(rows, expected, "scan_table_rows_streaming");
    let db = Database::open(&path).unwrap();
    check_tags(&db, &expected, "after a reopen");
    db.close().unwrap();
    drop(dir);
}

/// A table `(id INT PRIMARY KEY, cell <type>)` of two segments of
/// `per_batch` rows — one `batch_insert_map` call and a checkpoint each —
/// and the time of the checkpoint that merges the two. No checkpoint runs
/// in the background: the layout is the test's to decide.
fn merge_time(
    path: &Path,
    col_type: &str,
    per_batch: usize,
    cell: impl Fn(usize) -> Value,
) -> Duration {
    let config = DBConfig {
        auto_checkpoint: None,
        ..DBConfig::default()
    };
    let db = Database::create_with_config(path, config).unwrap();
    db.execute(&format!(
        "CREATE TABLE t (id INT PRIMARY KEY, cell {col_type})"
    ))
    .unwrap();
    for first in [0, per_batch] {
        let rows: Vec<SqlRow> = (first..first + per_batch)
            .map(|id| {
                let mut row = SqlRow::new();
                row.insert("id".to_string(), Value::Integer(id as i64));
                row.insert("cell".to_string(), cell(id));
                row
            })
            .collect();
        db.batch_insert_map("t", rows).unwrap();
        if first == 0 {
            db.execute("CHECKPOINT").unwrap();
        }
    }
    assert_eq!(
        segments(path, "t"),
        2,
        "{col_type}: each batch that was checkpointed is one segment"
    );
    let start = Instant::now();
    db.execute("CHECKPOINT").unwrap();
    let merge = start.elapsed();
    assert_eq!(
        segments(path, "t"),
        1,
        "{col_type}: the checkpoint merged the two segments"
    );
    println!("checkpoint merging two segments of {per_batch} {col_type} cells: {merge:?}");
    db.close().unwrap();
    merge
}

#[test]
fn merging_a_spatial_table_costs_what_merging_a_text_table_costs() {
    const PER_BATCH: usize = 32_000;
    let (text_dir, text_path) = database("spatial_merge_text");
    let text = merge_time(&text_path, "TEXT", PER_BATCH, |id| {
        Value::Text(format!("n{id}").into())
    });
    let (spatial_dir, spatial_path) = database("spatial_merge_points");
    let spatial = merge_time(&spatial_path, "GEOMETRY", PER_BATCH, |id| {
        point_value((id as f64, 2.0 * id as f64, 3.0 * id as f64))
    });
    drop(text_dir);
    drop(spatial_dir);

    // Decoding a geometry cell costs a little more than a text cell. The
    // lookup from the start of the column cost 19x here on 0.18.6, and four
    // times that per doubling.
    assert!(
        spatial.as_secs_f64() <= 5.0 * text.as_secs_f64() + 0.3,
        "merging the spatial table took {spatial:?}, merging the text table {text:?}"
    );
}
