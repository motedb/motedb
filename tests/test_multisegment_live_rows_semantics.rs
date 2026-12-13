//! 多段的表上每个活行只看一次、只看最新版本 —— 没有索引时的 `MATCH` 与空间近邻、不带子句的
//! SELECT、`close()`
//!
//! checkpoint 只合并尾巴、查询不再合并之后, 表里长期是"一段大的底 + 一小段尾巴": 改过的行在
//! 底里留着旧版本, 删掉的行在底里留着旧行、墓碑在尾巴里。逐段扫"每一个版本"的读路径于是给出
//! 旧数据:
//!
//! * 没有全文索引时, 聚合 / 复合谓词下面的 `MATCH(s, 'x1')` 先把命中行集一次算出来
//!   （`text_match_row_ids`）: 改成 `zz` 的行照样在集合里, 删掉的行也在;
//! * 没有空间索引时的近邻（`spatial_knn_row_ids`）拿旧的位置算距离, 删掉的行也在候选里;
//! * 不带 WHERE / ORDER BY / LIMIT 的 `SELECT … FROM t` 为了走零拷贝路径, 先把整张表合并成一段;
//! * `close()` 把每张有两个以上段的表整表重写、并成一段。
//!
//! 对照表（`r`、`pr`）是同样的内容、合并成一段的表: 每条语句在两边的结果必须一样, 并且多段
//! 的那张表底段的段号、行数不能变。期望值另有一份按数据的定义在 Rust 里算出来, 不只靠对照。

use motedb::sql::{Lexer, Parser, QueryExecutor};
use motedb::types::Value;
use motedb::{Database, MoteDB, QueryResult};
use std::sync::Arc;
use tempfile::TempDir;

const BASE: i64 = 1200;
const TAIL: i64 = 60;
/// 底 + 尾巴两批之后的行数; 之后还有 `BUF` 行留在写缓冲里
const N: i64 = BASE + TAIL;
const BUF: i64 = 5;

fn deleted(id: i64) -> bool {
    id < BASE && id % 11 == 5
}
/// 建表时写入的文本
fn initial_text(id: i64) -> Option<&'static str> {
    if id >= BASE {
        return Some("x1");
    }
    if id % 9 == 0 {
        None
    } else {
        Some(["x0", "x1", "x2"][id.rem_euclid(3) as usize])
    }
}
/// 两次 UPDATE 之后的文本
fn text(id: i64) -> Option<&'static str> {
    if id < BASE && id % 7 == 0 {
        Some("zz")
    } else {
        initial_text(id)
    }
}
fn g(id: i64) -> i64 {
    if id < BASE && id % 13 == 0 {
        id % 5 + 100
    } else {
        id % 5
    }
}
fn v(id: i64) -> i64 {
    id % 97
}
/// 建表时写入的点
fn initial_pt(id: i64) -> (f64, f64, f64) {
    (id as f64, (id * 2) as f64, (id * 3) as f64)
}
/// UPDATE 之后的点
fn pt(id: i64) -> (f64, f64, f64) {
    if id < BASE && id % 6 == 0 {
        (-(id as f64), 0.0, 0.0)
    } else {
        initial_pt(id)
    }
}
fn dist2(a: (f64, f64, f64), b: (f64, f64, f64)) -> f64 {
    (a.0 - b.0).powi(2) + (a.1 - b.1).powi(2) + (a.2 - b.2).powi(2)
}
fn live(top: i64) -> Vec<i64> {
    (0..top).filter(|id| !deleted(*id)).collect()
}

fn exec(db: &Arc<MoteDB>, sql: &str) -> QueryResult {
    let stmt = Parser::new(Lexer::new(sql).tokenize().unwrap())
        .parse()
        .unwrap();
    QueryExecutor::new(db.clone())
        .execute_streaming_ref(&stmt)
        .unwrap()
        .materialize()
        .unwrap()
}

fn rows(db: &Arc<MoteDB>, sql: &str) -> Vec<Vec<Value>> {
    match exec(db, sql) {
        QueryResult::Select { rows, .. } => rows,
        other => panic!("{sql}: {other:?}"),
    }
}

fn line(row: &[Value]) -> String {
    row.iter()
        .map(|x| format!("{x:?}"))
        .collect::<Vec<_>>()
        .join(",")
}

/// 一条语句的结果: 每行一个字符串; 不带 ORDER BY 的按内容排序（这里比的是行集）
fn canonical(db: &Arc<MoteDB>, sql: &str) -> Vec<String> {
    let mut out: Vec<String> = rows(db, sql).iter().map(|r| line(r)).collect();
    if !sql.contains("ORDER BY") {
        out.sort();
    }
    out
}

fn ids(db: &Arc<MoteDB>, sql: &str) -> Vec<i64> {
    rows(db, sql)
        .iter()
        .map(|r| match &r[0] {
            Value::Integer(i) => *i,
            other => panic!("{sql}: not an id: {other:?}"),
        })
        .collect()
}

fn count(db: &Arc<MoteDB>, sql: &str) -> i64 {
    match &rows(db, sql)[0][0] {
        Value::Integer(n) => *n,
        other => panic!("{sql}: {other:?}"),
    }
}

fn segments(db: &Arc<MoteDB>, table: &str) -> Vec<(u64, usize)> {
    db.get_col_segment_store(table)
        .unwrap()
        .segments_snapshot()
        .iter()
        .map(|s| (s.id, s.row_count))
        .collect()
}

fn text_values(id: i64) -> String {
    let t = match initial_text(id) {
        Some(t) => format!("'{t}'"),
        None => "NULL".to_string(),
    };
    format!("({id}, {}, {}, {t})", g(id), v(id))
}

/// 同一串写入: 一批（checkpoint 之后是底段）, 然后改、删、再改、再插入（flush 之后是尾巴段）
fn write_text(db: &Arc<MoteDB>, table: &str) {
    exec(
        db,
        &format!("CREATE TABLE {table} (id INT PRIMARY KEY, g INT, v INT, s TEXT)"),
    );
    for chunk in (0..BASE).collect::<Vec<_>>().chunks(200) {
        let values: Vec<String> = chunk.iter().map(|id| text_values(*id)).collect();
        exec(
            db,
            &format!("INSERT INTO {table} VALUES {}", values.join(", ")),
        );
    }
    MoteDB::checkpoint(db).unwrap();
    exec(db, &format!("UPDATE {table} SET s = 'zz' WHERE id % 7 = 0"));
    exec(db, &format!("DELETE FROM {table} WHERE id % 11 = 5"));
    exec(
        db,
        &format!("UPDATE {table} SET g = g + 100 WHERE id % 13 = 0"),
    );
    for chunk in (BASE..N).collect::<Vec<_>>().chunks(100) {
        let values: Vec<String> = chunk.iter().map(|id| text_values(*id)).collect();
        exec(
            db,
            &format!("INSERT INTO {table} VALUES {}", values.join(", ")),
        );
    }
    MoteDB::flush(db).unwrap();
}

fn pt_values(id: i64) -> String {
    let (x, y, z) = initial_pt(id);
    format!("({id}, {}, POINT3D({x}, {y}, {z}))", id % 4)
}

fn write_pts(db: &Arc<MoteDB>, table: &str) {
    exec(
        db,
        &format!("CREATE TABLE {table} (id INT PRIMARY KEY, g INT, pt GEOMETRY)"),
    );
    for chunk in (0..BASE).collect::<Vec<_>>().chunks(200) {
        let values: Vec<String> = chunk.iter().map(|id| pt_values(*id)).collect();
        exec(
            db,
            &format!("INSERT INTO {table} VALUES {}", values.join(", ")),
        );
    }
    MoteDB::checkpoint(db).unwrap();
    // POINT3D(…) 里只能写字面量: 逐行改
    for id in (0..BASE).step_by(6) {
        exec(
            db,
            &format!("UPDATE {table} SET pt = POINT3D(-{id}, 0, 0) WHERE id = {id}"),
        );
    }
    exec(db, &format!("DELETE FROM {table} WHERE id % 11 = 5"));
    for chunk in (BASE..N).collect::<Vec<_>>().chunks(100) {
        let values: Vec<String> = chunk.iter().map(|id| pt_values(*id)).collect();
        exec(
            db,
            &format!("INSERT INTO {table} VALUES {}", values.join(", ")),
        );
    }
    MoteDB::flush(db).unwrap();
}

struct Tables {
    db: Arc<MoteDB>,
    /// 开头量到的底段: 整个测试里必须原样不动
    base_t: (u64, usize),
    base_pt: (u64, usize),
}

/// 对照表先建、并成一段（VACUUM 作用于整库的表, 多段的表这时还不存在）; 再建多段的 `t`、`pt`
fn open() -> (Tables, TempDir) {
    let dir = TempDir::new().unwrap();
    let db = Arc::new(MoteDB::create(dir.path().join("m.mote")).unwrap());
    write_text(&db, "r");
    write_pts(&db, "pr");
    MoteDB::vacuum(&db).unwrap();
    assert_eq!(segments(&db, "r").len(), 1);
    assert_eq!(segments(&db, "pr").len(), 1);
    write_text(&db, "t");
    write_pts(&db, "pt");
    assert!(segments(&db, "t").len() >= 2, "{:?}", segments(&db, "t"));
    assert!(segments(&db, "pt").len() >= 2, "{:?}", segments(&db, "pt"));
    let tables = Tables {
        base_t: segments(&db, "t")[0],
        base_pt: segments(&db, "pt")[0],
        db,
    };
    // 表里的数据本身是对的
    assert_eq!(ids(&tables.db, "SELECT id FROM t ORDER BY id"), live(N));
    assert_eq!(ids(&tables.db, "SELECT id FROM pt ORDER BY id"), live(N));
    (tables, dir)
}

impl Tables {
    /// 同一条语句: `{t}` 换成多段的表、再换成对照表, 两边结果必须一样; 多段的表底段必须原样不动
    fn same(&self, what: &str, tables: (&str, &str), sql: &str) {
        let (multi, reference) = tables;
        let got = canonical(&self.db, &sql.replace("{t}", multi));
        let want = canonical(&self.db, &sql.replace("{t}", reference));
        assert_eq!(got, want, "{what}: {sql}");
        let base = if multi == "pt" {
            self.base_pt
        } else {
            self.base_t
        };
        assert_eq!(
            segments(&self.db, multi)[0],
            base,
            "{what}: the base segment of {multi} was rewritten: {:?}",
            segments(&self.db, multi)
        );
    }

    fn same_text(&self, what: &str, sql: &str) {
        self.same(what, ("t", "r"), sql);
    }

    fn same_pts(&self, what: &str, sql: &str) {
        self.same(what, ("pt", "pr"), sql);
    }
}

const MATCH_SHAPES: &[&str] = &[
    "SELECT id FROM {t} WHERE MATCH(s, 'x1') ORDER BY id",
    "SELECT id, s FROM {t} WHERE MATCH(s, 'x1') ORDER BY id",
    "SELECT COUNT(*) FROM {t} WHERE MATCH(s, 'x1')",
    "SELECT g, COUNT(*) FROM {t} WHERE MATCH(s, 'x1') GROUP BY g",
    "SELECT g, SUM(v), MAX(v) FROM {t} WHERE MATCH(s, 'x1') GROUP BY g",
    "SELECT MAX(v), COUNT(*) FROM {t} WHERE MATCH(s, 'x1')",
    "SELECT id, s FROM {t} WHERE MATCH(s, 'x1') LATEST BY g",
    "SELECT id FROM {t} WHERE g = 1 AND MATCH(s, 'x1') ORDER BY id",
    "SELECT id FROM {t} WHERE v > 50 OR MATCH(s, 'x1') ORDER BY id",
    "SELECT COUNT(*) FROM {t} WHERE v > 10 UNION ALL SELECT COUNT(*) FROM {t} WHERE MATCH(s, 'x1')",
    "SELECT id FROM {t} WHERE MATCH(s, 'x1 OR zz') ORDER BY id",
    "SELECT id FROM {t} WHERE MATCH(s, 'zz') ORDER BY id",
    "SELECT COUNT(*) FROM {t} WHERE MATCH(s, 'zz')",
    "SELECT COUNT(*) FROM {t} WHERE MATCH(s, 'zz') AND v < 10",
    "SELECT id FROM {t} x WHERE MATCH(s, 'x1') ORDER BY id",
    "SELECT t.id FROM {t} t WHERE MATCH(t.s, 'x1') ORDER BY id",
];

#[test]
fn match_without_an_index_sees_the_current_text() {
    let (t, _dir) = open();
    // 改过的行: 文本已经是 zz; 它们的旧文本在底段里
    for sql in MATCH_SHAPES {
        t.same_text("MATCH on a multi-segment table", sql);
    }
    let want: Vec<i64> = live(N)
        .into_iter()
        .filter(|id| text(*id) == Some("x1"))
        .collect();
    assert!(!want.is_empty() && want.len() < N as usize);
    assert_eq!(
        ids(&t.db, "SELECT id FROM t WHERE MATCH(s, 'x1') ORDER BY id"),
        want
    );
    assert_eq!(
        count(&t.db, "SELECT COUNT(*) FROM t WHERE MATCH(s, 'x1')"),
        want.len() as i64
    );
    let zz: Vec<i64> = live(N)
        .into_iter()
        .filter(|id| text(*id) == Some("zz"))
        .collect();
    assert_eq!(
        ids(&t.db, "SELECT id FROM t WHERE MATCH(s, 'zz') ORDER BY id"),
        zz
    );

    // 只在写缓冲里的行（还没 flush）也要算进去
    for id in N..N + BUF {
        exec(&t.db, &format!("INSERT INTO t VALUES {}", text_values(id)));
        exec(&t.db, &format!("INSERT INTO r VALUES {}", text_values(id)));
    }
    for sql in MATCH_SHAPES {
        t.same_text("MATCH with rows in the write buffer", sql);
    }
    let want: Vec<i64> = live(N + BUF)
        .into_iter()
        .filter(|id| text(*id) == Some("x1"))
        .collect();
    assert_eq!(
        ids(&t.db, "SELECT id FROM t WHERE MATCH(s, 'x1') ORDER BY id"),
        want
    );
    assert_eq!(
        count(&t.db, "SELECT COUNT(*) FROM t WHERE MATCH(s, 'x1')"),
        want.len() as i64
    );

    // 新版本只在写缓冲里: 旧行在底段里仍是 x1, 这一行不该再命中
    exec(&t.db, "UPDATE t SET s = 'qq' WHERE id = 1");
    exec(&t.db, "UPDATE r SET s = 'qq' WHERE id = 1");
    exec(&t.db, "UPDATE t SET s = 'x1' WHERE id = 0");
    exec(&t.db, "UPDATE r SET s = 'x1' WHERE id = 0");
    for sql in MATCH_SHAPES {
        t.same_text("MATCH after an update that is still buffered", sql);
    }
    assert!(!ids(&t.db, "SELECT id FROM t WHERE MATCH(s, 'x1') ORDER BY id").contains(&1));
    assert!(ids(&t.db, "SELECT id FROM t WHERE MATCH(s, 'x1') ORDER BY id").contains(&0));
}

#[test]
fn spatial_queries_without_an_index_see_the_current_points() {
    let (t, _dir) = open();
    // 查询点是 id 603 当前的点: 600、606 已经挪走, 599 已经删掉
    let q = "POINT3D(603, 1206, 1809)";
    let knn_pred = |k: i64| format!("ST_KNN_3D(pt, 603, 1206, 1809, {k})");
    for sql in [
        format!("SELECT id FROM {{t}} WHERE pt <-> {q} < 40 ORDER BY id"),
        format!("SELECT COUNT(*) FROM {{t}} WHERE pt <-> {q} < 40"),
        format!("SELECT COUNT(*) FROM {{t}} WHERE pt <-> {q} < 1e9"),
        format!("SELECT id FROM {{t}} ORDER BY pt <-> {q} LIMIT 12"),
        format!("SELECT id, pt <-> {q} AS d FROM {{t}} ORDER BY d, id LIMIT 12"),
        format!("SELECT id FROM {{t}} WHERE {}", knn_pred(7)),
        format!("SELECT id FROM {{t}} WHERE {} ORDER BY id", knn_pred(7)),
        format!("SELECT COUNT(*) FROM {{t}} WHERE {}", knn_pred(25)),
        format!(
            "SELECT g, COUNT(*) FROM {{t}} WHERE {} GROUP BY g",
            knn_pred(200)
        ),
        "SELECT id FROM {t} WHERE ST_RADIUS_3D(pt, 603, 1206, 1809, 20) ORDER BY id".to_string(),
        "SELECT id, ST_KNN_3D(pt, 603, 1206, 1809, 3) AS near FROM {t} ORDER BY id".to_string(),
    ] {
        t.same_pts("spatial query on a multi-segment table", &sql);
    }
    let target = pt(603);
    let mut by_dist: Vec<(f64, i64)> = live(N)
        .into_iter()
        .map(|id| (dist2(pt(id), target), id))
        .collect();
    by_dist.sort_by(|a, b| a.0.total_cmp(&b.0).then(a.1.cmp(&b.1)));
    let near: Vec<i64> = live(N)
        .into_iter()
        .filter(|id| dist2(pt(*id), target) < 1600.0)
        .collect();
    // 593..=613 里原位置上的行: 挪走的 594 / 600 / 606 / 612 和删掉的 599 / 610 不在
    assert_eq!(near.len(), 15);
    assert_eq!(
        ids(
            &t.db,
            "SELECT id FROM pt WHERE pt <-> POINT3D(603, 1206, 1809) < 40 ORDER BY id"
        ),
        near
    );
    // 6 个最近的没有并列（第 6 近的 607 与第 7 近的差得远）; 挪走的 600、606 按旧位置本该排第 4、5
    let mut knn = ids(
        &t.db,
        "SELECT id FROM pt WHERE ST_KNN_3D(pt, 603, 1206, 1809, 6)",
    );
    knn.sort_unstable();
    let mut want: Vec<i64> = by_dist[..6].iter().map(|(_, id)| *id).collect();
    want.sort_unstable();
    assert_eq!(want, vec![601, 602, 603, 604, 605, 607]);
    assert_eq!(knn, want);
    assert!(!knn.contains(&600) && !knn.contains(&606));

    // 只在写缓冲里的行: 离查询点最近的一行刚插进去
    let (x, y, z) = pt(604);
    exec(
        &t.db,
        &format!("INSERT INTO pt VALUES (5000, 0, POINT3D({x}, {y}, {z}))"),
    );
    exec(
        &t.db,
        &format!("INSERT INTO pr VALUES (5000, 0, POINT3D({x}, {y}, {z}))"),
    );
    for sql in [
        format!("SELECT id FROM {{t}} WHERE pt <-> {q} < 40 ORDER BY id"),
        format!("SELECT id FROM {{t}} WHERE {} ORDER BY id", knn_pred(7)),
        format!("SELECT COUNT(*) FROM {{t}} WHERE pt <-> {q} < 1e9"),
    ] {
        t.same_pts("spatial query with a row in the write buffer", &sql);
    }
    assert!(ids(
        &t.db,
        "SELECT id FROM pt WHERE ST_KNN_3D(pt, 603, 1206, 1809, 7) ORDER BY id"
    )
    .contains(&5000));
}

#[test]
fn a_select_without_clauses_does_not_merge_the_table() {
    let (t, _dir) = open();
    // 表里没有向量 / 几何列: 这几种写法走的是"只有一段才用零拷贝"的那条路
    for sql in [
        "SELECT id, v, s FROM {t}",
        "SELECT * FROM {t}",
        "SELECT s FROM {t}",
        "SELECT id FROM {t}",
        "SELECT s, g FROM {t}",
    ] {
        t.same_text("SELECT without clauses on a multi-segment table", sql);
    }
    assert_eq!(
        ids(&t.db, "SELECT id FROM t ORDER BY id"),
        live(N),
        "the table is intact"
    );
    // 不带子句的 SELECT 之后再写一点: 对照表同样
    exec(&t.db, "INSERT INTO t VALUES (9000, 1, 1, 'x1')");
    exec(&t.db, "INSERT INTO r VALUES (9000, 1, 1, 'x1')");
    for sql in ["SELECT id, v, s FROM {t}", "SELECT * FROM {t}"] {
        t.same_text("SELECT without clauses after a small write", sql);
    }
    assert_eq!(
        count(&t.db, "SELECT COUNT(*) FROM t"),
        live(N).len() as i64 + 1
    );
}

/// 库目录里所有段文件 (名字, 大小)
fn segment_files(root: &std::path::Path) -> Vec<(u64, u64)> {
    fn walk(dir: &std::path::Path, out: &mut Vec<(u64, u64)>) {
        for entry in std::fs::read_dir(dir).unwrap() {
            let entry = entry.unwrap();
            let path = entry.path();
            if path.is_dir() {
                walk(&path, out);
            } else if path.extension().is_some_and(|e| e == "sst") {
                let name: u64 = path.file_stem().unwrap().to_string_lossy().parse().unwrap();
                out.push((name, entry.metadata().unwrap().len()));
            }
        }
    }
    let mut out = Vec::new();
    walk(root, &mut out);
    out.sort();
    out
}

/// `close()`（`Database` 的, 不是只做 checkpoint）之后重开: 写了两行, 底段文件必须原样还在
#[test]
fn close_after_a_small_write_keeps_the_base_segment() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("c.mote");
    let db = Database::create(&path).unwrap();
    db.execute("CREATE TABLE t (id INT PRIMARY KEY, v INT)")
        .unwrap();
    for chunk in (0..BASE).collect::<Vec<_>>().chunks(200) {
        let values: Vec<String> = chunk.iter().map(|i| format!("({i}, {})", v(*i))).collect();
        db.execute(&format!("INSERT INTO t VALUES {}", values.join(", ")))
            .unwrap();
    }
    db.execute("CHECKPOINT").unwrap();
    let before = segment_files(dir.path());
    assert_eq!(before.len(), 1, "one segment after the first checkpoint");
    let base = before[0];
    db.execute("INSERT INTO t VALUES (5000, 1), (5001, 2)")
        .unwrap();
    db.close().unwrap();

    let after = segment_files(dir.path());
    assert!(
        after.contains(&base),
        "close() rewrote the base segment: before {before:?}, after {after:?}"
    );
    let db = Database::open(&path).unwrap();
    let n = db.query("SELECT COUNT(*) FROM t").unwrap()[0][0].clone();
    assert_eq!(format!("{n:?}"), format!("Integer({})", BASE + 2));
    assert_eq!(
        db.query("SELECT v FROM t WHERE id = 5001").unwrap()[0][0],
        Value::Integer(2)
    );
    let ids = db.query("SELECT id FROM t ORDER BY id LIMIT 3").unwrap();
    assert_eq!(line(&ids[0]), "Integer(0)");
}
