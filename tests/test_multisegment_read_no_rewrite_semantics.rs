//! 表里有不止一段时, 读它的语句不再重写整张表
//!
//! 0.18.6: `scan_table_rows_streaming`（JOIN、带子查询的 DML、`INSERT … SELECT`、
//! ALTER、导出……三十多处调用）和聚合的"最后一条路"都先调
//! `sync_col_segment_to_sstables`。旧的读路径只认"一个 SSTable = 整张表", 这个函数
//! 为了凑出这样的视图, 表里一有两个段就 `force_compact_all` —— 把整张表合并重写。
//! 于是表是 [底, 小尾巴] 的时候（checkpoint 之后有过一点写入就是这个形状）:
//!
//! ```text
//! SELECT SUM(v * 2) FROM t                          115 ms（10 万行）, 整张表重写
//! SELECT COUNT(*) FROM t a JOIN t b ON b.id = a.id  311 ms（10 万行）, 整张表重写
//! ```
//!
//! 100 万行是十几秒。
//!
//! 现在: 这些语句直接按段读 —— key 升序、每个 key 只取最新版本、跳过墓碑, 与合并成
//! 一段之后读到的一样。旧的整表快路径只在表确实只有一段时才走。整表合并只发生在
//! 显式的回收点（`VACUUM`）和 checkpoint 自己的整理里。
//!
//! 每种写法在同一份数据的两张表上各跑一遍: `t` 是两段的, `r` 是同样的内容、
//! `VACUUM` 成一段的。结果必须一样, `t` 的底段必须原样不动。
//!
//! `MOTE_VEC_INDEX_MIN_ROWS=1`: 默认门槛（20,000 行）之上带 LIMIT 的近邻查询才用
//! 向量索引, 这里要让"建向量索引"那条路真的走一遍。

use motedb::sql::{Lexer, Parser, QueryExecutor};
use motedb::types::Value;
use motedb::{MoteDB, QueryResult};
use std::sync::Arc;
use tempfile::TempDir;

/// 底段 1,200 行; 尾巴要长到它的一半（600 行）`prepare_for_query` 才会整表合并 ——
/// 那是合摊的整理, 不是这里要抓的"一条语句重写整张表"。测试里改动的行数远不到这个数。
const BASE: i64 = 1200;
const TAIL: i64 = 60;

/// 第 `i` 行的向量: 4 个分量由 id 经 SplitMix64 派生（同
/// `test_vector_order_by_null_semantics`）
fn emb(i: i64) -> String {
    let mut z = (i as u64).wrapping_add(0x9E37_79B9_7F4A_7C15);
    let out: Vec<String> = (0..4)
        .map(|_| {
            z = z.wrapping_add(0x9E37_79B9_7F4A_7C15);
            let mut x = z;
            x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            x ^= x >> 31;
            format!("{:.4}", (x >> 40) as f64 / 16_777_216.0 - 1.0)
        })
        .collect();
    format!("[{}]", out.join(", "))
}

fn no_vector(i: i64) -> bool {
    i % 10 == 0
}

/// `write()` 之后的表: 删掉的是 id % 11 = 5 的行; 名字改成 upd 的是 id % 7 = 0 的行;
/// v 改成 -1 的是 id % 23 = 0 的行（两次 UPDATE 都碰到的行是后一次的值）
fn named_upd(id: i64) -> bool {
    id % 7 == 0
}
fn reset(id: i64) -> bool {
    id % 23 == 0
}
fn live() -> Vec<i64> {
    (0..BASE + TAIL).filter(|id| *id % 11 != 5).collect()
}

/// 一行的字面量。列的类型各不相同: 整数、浮点、布尔、文本、BLOB、时间戳、日期、向量、
/// 几何, 带 NULL
fn row(i: i64) -> String {
    let name = if i % 9 == 0 {
        "NULL".to_string()
    } else {
        format!("'n{}'", i % 5)
    };
    let flag = if i % 17 == 0 {
        "NULL".to_string()
    } else {
        format!("{}", i % 3 == 0)
    };
    let note = if i % 4 == 0 {
        "X'00fffe0a0b'".to_string()
    } else {
        "NULL".to_string()
    };
    let ts = format!(
        "'2024-06-{:02}T{:02}:{:02}:{:02}'",
        1 + i % 28,
        i % 24,
        i % 60,
        i % 60
    );
    let date = format!("'2024-{:02}-{:02}'", 1 + i % 12, 1 + i % 28);
    let vector = if no_vector(i) {
        "NULL".to_string()
    } else {
        format!("'{}'", emb(i))
    };
    let point = if no_vector(i) {
        "NULL".to_string()
    } else {
        format!("POINT3D({}, {}, {})", i, i * 2, i * 3)
    };
    format!(
        "({}, {}, {}, {name}, {}, {flag}, {note}, {ts}, {date}, {vector}, {point})",
        i,
        i % 97,
        i % 13,
        i as f64 / 4.0
    )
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

/// 一行的内容（与行序无关的比较用）
fn line(row: &[Value]) -> String {
    row.iter()
        .map(|v| format!("{v:?}"))
        .collect::<Vec<_>>()
        .join(",")
}

/// 结果按内容排序: 没有 ORDER BY 的语句在两张表上走的路径不同, 行序可以不同
fn canonical(db: &Arc<MoteDB>, sql: &str) -> Vec<String> {
    let mut out: Vec<String> = rows(db, sql).iter().map(|r| line(r)).collect();
    out.sort();
    out
}

/// (段 id, 行数), 由老到新
fn segments(db: &Arc<MoteDB>, table: &str) -> Vec<(u64, usize)> {
    db.get_col_segment_store(table)
        .unwrap()
        .segments_snapshot()
        .iter()
        .map(|s| (s.id, s.row_count))
        .collect()
}

fn affected(db: &Arc<MoteDB>, sql: &str) -> usize {
    exec(db, sql).affected_rows()
}

/// 同一串写入: 先灌一批、checkpoint（一段）, 再插入新行、改旧行、删旧行 —— 新版本和
/// 墓碑都落在后面的段里。最后 `flush` 把缓冲落成段, 不经 checkpoint。
fn write(db: &Arc<MoteDB>, table: &str) {
    exec(
        db,
        &format!(
            "CREATE TABLE {table} (id INT PRIMARY KEY, v INT, g INT, name TEXT, score FLOAT, \
             flag BOOLEAN, note BLOB, ts TIMESTAMP, d DATE, emb VECTOR(4), pt GEOMETRY)"
        ),
    );
    for (first, last, is_base) in [(0, BASE, true), (BASE, BASE + TAIL, false)] {
        for chunk in (first..last).collect::<Vec<_>>().chunks(100) {
            let values: Vec<String> = chunk.iter().map(|i| row(*i)).collect();
            exec(
                db,
                &format!("INSERT INTO {table} VALUES {}", values.join(", ")),
            );
        }
        if is_base {
            MoteDB::checkpoint(db).unwrap();
        }
    }
    exec(
        db,
        &format!("UPDATE {table} SET v = v + 1000, name = 'upd' WHERE id % 7 = 0"),
    );
    exec(db, &format!("DELETE FROM {table} WHERE id % 11 = 5"));
    exec(
        db,
        &format!("UPDATE {table} SET v = -1, emb = NULL WHERE id % 23 = 0"),
    );
    MoteDB::flush(db).unwrap();
}

struct Tables {
    db: Arc<MoteDB>,
    /// 开头量到的段: `t` 的底段在整个测试里必须原样不动
    base: (u64, usize),
}

fn open() -> (Tables, TempDir) {
    std::env::set_var("MOTE_VEC_INDEX_MIN_ROWS", "1");
    let dir = TempDir::new().unwrap();
    let db = Arc::new(MoteDB::create(dir.path().join("m.mote")).unwrap());
    // 先建对照表、并成一段, 再建 `t`（VACUUM 作用于整库的表, `t` 这时还不存在）
    write(&db, "r");
    MoteDB::vacuum(&db).unwrap();
    assert_eq!(segments(&db, "r").len(), 1, "the reference is one segment");
    write(&db, "t");
    let segs = segments(&db, "t");
    assert!(segs.len() >= 2, "t starts out multi-segment: {segs:?}");
    let base = segs[0];
    let n = format!("Integer({})", live().len());
    assert_eq!(scalar(&db, "SELECT COUNT(*) FROM t"), n);
    // 名字改成 upd 的行 = id % 7 = 0、没被删掉的
    assert_eq!(
        scalar(&db, "SELECT COUNT(*) FROM t WHERE name = 'upd'"),
        format!(
            "Integer({})",
            live().iter().filter(|id| named_upd(**id)).count()
        )
    );
    // v 改成 -1 的行 = id % 23 = 0、没被删掉的
    assert_eq!(
        scalar(&db, "SELECT COUNT(*) FROM t WHERE v = -1"),
        format!(
            "Integer({})",
            live().iter().filter(|id| reset(**id)).count()
        )
    );
    assert_eq!(
        canonical(&db, "SELECT * FROM t ORDER BY id"),
        canonical(&db, "SELECT * FROM r ORDER BY id"),
        "the two tables hold the same rows before the test starts"
    );
    (Tables { db, base }, dir)
}

fn scalar(db: &Arc<MoteDB>, sql: &str) -> String {
    let rows = rows(db, sql);
    assert_eq!(rows.len(), 1, "{sql}");
    line(&rows[0])
}

impl Tables {
    /// 一条语句在两张表上结果相同, 且 `t` 的底段没动
    fn same(&self, what: &str, template: &str) {
        let sql_t = template.replace("{t}", "t");
        let sql_r = template.replace("{t}", "r");
        let got = canonical(&self.db, &sql_t);
        let want = canonical(&self.db, &sql_r);
        assert!(!got.is_empty(), "{what}\n{sql_t}: no rows");
        assert_eq!(got, want, "{what}\n{sql_t}");
        self.base_untouched(what);
    }

    fn base_untouched(&self, what: &str) {
        let now = segments(&self.db, "t");
        assert_eq!(
            now[0], self.base,
            "{what}: the base segment was rewritten (segments: {now:?})"
        );
        assert!(
            now.len() >= 2,
            "{what}: the table was merged into one segment (segments: {now:?})"
        );
    }
}

const READS: &[&str] = &[
    "SELECT id, v, name FROM {t} ORDER BY id",
    "SELECT * FROM {t} ORDER BY id",
    "SELECT COUNT(*), SUM(v), MIN(v), MAX(v) FROM {t}",
    "SELECT SUM(v * 2) FROM {t}",
    "SELECT AVG(v + 1) FROM {t}",
    "SELECT COUNT(DISTINCT v % 7) FROM {t}",
    "SELECT STDDEV(v) FROM {t}",
    "SELECT g, SUM(v * 2), COUNT(*) FROM {t} GROUP BY g",
    "SELECT name, COUNT(*) FROM {t} GROUP BY name",
    "SELECT flag, AVG(score) FROM {t} GROUP BY flag",
    "SELECT COUNT(*) FROM {t} a JOIN {t} b ON b.id = a.id",
    "SELECT a.id, b.name FROM {t} a JOIN {t} b ON b.id = a.id WHERE a.id < 40",
    "SELECT a.g, COUNT(*) FROM {t} a LEFT JOIN {t} b ON b.id = a.id + 1 GROUP BY a.g",
    "SELECT id FROM {t} WHERE id IN (SELECT id FROM {t} WHERE v > 90)",
    "SELECT COUNT(*) FROM {t} WHERE v < (SELECT AVG(v) FROM {t})",
    "SELECT id FROM {t} x WHERE EXISTS (SELECT 1 FROM {t} y WHERE y.id = x.id + 2)",
    "SELECT id, score, flag, note, ts, d FROM {t} ORDER BY id LIMIT 25",
    "SELECT id, emb <-> '{q}' AS dist FROM {t} ORDER BY dist, id LIMIT 12",
    "SELECT id FROM {t} ORDER BY pt <-> POINT3D(3, 6, 9), id LIMIT 12",
    "SELECT COUNT(*) FROM {t} WHERE emb IS NOT NULL",
    "SELECT DISTINCT name FROM {t}",
    "SELECT id FROM {t} WHERE name LIKE 'n%' ORDER BY id",
    "SELECT COUNT(*) FROM (SELECT g FROM {t} WHERE v > 50) x",
];

#[test]
fn reads_of_a_two_segment_table_match_the_merged_table_and_do_not_rewrite_it() {
    let (t, _dir) = open();
    for template in READS {
        t.same(template, &template.replace("{q}", &emb(37)));
    }
}

#[test]
fn statement_writes_match_and_do_not_rewrite_the_base() {
    let (t, _dir) = open();
    // 先写 `t` 再写 `r`（对照表自己也会被改掉, 所以每种写法之后马上比）
    exec(&t.db, "CREATE TABLE u (id INT PRIMARY KEY, v INT)");
    // 每条语句只动几行: 尾巴长到 底段的一半时 `prepare_for_query` 会整表合并 ——
    // 那是合摊的整理, 不是这里要抓的"一条语句重写整张表"
    for template in [
        "UPDATE {t} SET v = v + 1 WHERE g = 3 AND id < 100",
        "DELETE FROM {t} WHERE name = 'n2' AND id % 3 = 0 AND id < 60",
        "UPDATE {t} SET name = name || 'x' WHERE id IN (SELECT id FROM {t} WHERE v > 1090)",
        "DELETE FROM {t} WHERE id IN (SELECT id FROM {t} WHERE g = 5 AND id < 100)",
        "UPDATE {t} SET score = score * 2 WHERE EXISTS (SELECT 1 FROM {t} y WHERE y.id = {t}.id AND y.v < 20) AND id < 150",
    ] {
        let sql_t = template.replace("{t}", "t");
        let sql_r = template.replace("{t}", "r");
        let n_t = affected(&t.db, &sql_t);
        let n_r = affected(&t.db, &sql_r);
        assert_eq!(n_t, n_r, "{sql_t}");
        assert!(n_t > 0, "{sql_t}: changed nothing");
        assert_eq!(
            canonical(&t.db, "SELECT * FROM t ORDER BY id"),
            canonical(&t.db, "SELECT * FROM r ORDER BY id"),
            "{sql_t}"
        );
        t.base_untouched(&sql_t);
    }
    // INSERT … SELECT
    let mut counts = Vec::new();
    for table in ["t", "r"] {
        exec(&t.db, "DELETE FROM u");
        affected(
            &t.db,
            &format!("INSERT INTO u SELECT id, v FROM {table} WHERE v > 1090"),
        );
        counts.push(scalar(&t.db, "SELECT COUNT(*) FROM u"));
    }
    assert_ne!(counts[0], "Integer(0)", "INSERT … SELECT read nothing");
    assert_eq!(counts[0], counts[1], "INSERT … SELECT");
    t.base_untouched("INSERT … SELECT");
}

#[test]
fn index_builds_see_every_segment() {
    let (t, _dir) = open();
    let q = emb(37);
    // 向量索引: 尾巴里的行、底里改过的行都要在
    exec(&t.db, "CREATE VECTOR INDEX vi_t ON t (emb)");
    exec(&t.db, "CREATE VECTOR INDEX vi_r ON r (emb)");
    for sql in [
        format!("SELECT id FROM {{t}} ORDER BY emb <-> '{q}' LIMIT 12"),
        format!("SELECT id FROM {{t}} WHERE emb <-> '{q}' < 2 ORDER BY id"),
        format!("SELECT id FROM {{t}} WHERE KNN_SEARCH(emb, {q}, 20) ORDER BY id"),
    ] {
        t.same("vector index", &sql);
    }
    // 空间索引
    exec(&t.db, "CREATE SPATIAL INDEX si_t ON t (pt)");
    exec(&t.db, "CREATE SPATIAL INDEX si_r ON r (pt)");
    for sql in [
        "SELECT id FROM {t} WHERE pt <-> POINT3D(603, 1206, 1809) < 40 ORDER BY id".to_string(),
        "SELECT COUNT(*) FROM {t} WHERE pt <-> POINT3D(600, 1200, 1800) < 1e9".to_string(),
    ] {
        t.same("spatial index", &sql);
    }
    // 全文索引
    exec(&t.db, "CREATE TEXT INDEX ti_t ON t (name)");
    exec(&t.db, "CREATE TEXT INDEX ti_r ON r (name)");
    for sql in [
        "SELECT id FROM {t} WHERE MATCH(name, 'upd') ORDER BY id".to_string(),
        "SELECT id FROM {t} WHERE MATCH(name, 'n2') ORDER BY id".to_string(),
    ] {
        t.same("text index", &sql);
    }
    // B 树索引
    exec(&t.db, "CREATE INDEX bi_t ON t (v)");
    exec(&t.db, "CREATE INDEX bi_r ON r (v)");
    for sql in [
        "SELECT id FROM {t} WHERE v = 5 ORDER BY id".to_string(),
        "SELECT id FROM {t} WHERE v = -1 ORDER BY id".to_string(),
    ] {
        t.same("b-tree index", &sql);
    }
}

#[test]
fn the_streaming_row_scan_reads_every_segment_newest_version_wins() {
    let (t, _dir) = open();
    let scan = |table: &str| -> Vec<(u64, Vec<Value>)> {
        t.db.scan_table_rows_streaming(table)
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap()
    };
    let got = scan("t");
    let want = scan("r");
    assert_eq!(got.len(), live().len());
    assert_eq!(want.len(), live().len(), "the reference is merged");
    let id_of = |row: &[Value]| match &row[0] {
        Value::Integer(i) => *i,
        other => panic!("not an id: {other:?}"),
    };
    // 行号升序; 整数主键的行号就是主键值
    for (i, (row_id, row)) in got.iter().enumerate() {
        assert_eq!(*row_id as i64, id_of(row), "row {i}");
        if i > 0 {
            assert!(got[i - 1].0 < *row_id, "row ids are not ascending at {i}");
        }
    }
    let fmt = |rows: &[(u64, Vec<Value>)]| -> Vec<String> {
        rows.iter()
            .map(|(id, row)| format!("{id} {}", line(row)))
            .collect()
    };
    assert_eq!(fmt(&got), fmt(&want));
    // 删掉的行不出现; 改过的行只出现一次、是新值（两次 UPDATE 都碰到的行是后一次的）
    assert!(got.iter().all(|(_, row)| id_of(row) % 11 != 5));
    let count_named_upd = |rows: &[(u64, Vec<Value>)]| {
        rows.iter()
            .filter(|(_, row)| row[3] == Value::text_from("upd"))
            .count()
    };
    let want_upd = live().iter().filter(|id| named_upd(**id)).count();
    assert_eq!(count_named_upd(&got), want_upd);
    assert_eq!(count_named_upd(&want), want_upd);
    for (row_id, row) in &got {
        let id = *row_id as i64;
        let v = match &row[1] {
            Value::Integer(v) => *v,
            other => panic!("v of row {id}: {other:?}"),
        };
        if id % 23 == 0 {
            assert_eq!(v, -1, "row {id}");
        } else if id % 7 == 0 {
            assert_eq!(v, id % 97 + 1000, "row {id}");
        } else {
            assert_eq!(v, id % 97, "row {id}");
        }
    }
    // 几何列、向量列照常读出来; 向量置空的那批行（id % 23 = 0）向量是 NULL
    assert_eq!(
        got.iter()
            .filter(|(_, row)| matches!(&row[10], Value::Spatial(_)))
            .count(),
        live().iter().filter(|id| !no_vector(**id)).count()
    );
    for (row_id, row) in &got {
        assert_eq!(
            matches!(&row[9], Value::Vector(_)),
            !no_vector(*row_id as i64) && !reset(*row_id as i64),
            "vector of row {row_id}"
        );
    }
    t.base_untouched("scan_table_rows_streaming");
}

#[test]
fn adding_a_column_and_vacuum_still_rewrite_on_purpose() {
    let (t, _dir) = open();
    let n = format!("Integer({})", live().len());
    // ALTER TABLE ADD COLUMN … DEFAULT 给每一行补上默认值: 段要重写 —— 这是有意的
    exec(&t.db, "ALTER TABLE t ADD COLUMN extra INT DEFAULT 7");
    exec(&t.db, "ALTER TABLE r ADD COLUMN extra INT DEFAULT 7");
    assert_eq!(
        canonical(&t.db, "SELECT id, extra FROM t"),
        canonical(&t.db, "SELECT id, extra FROM r")
    );
    assert_eq!(scalar(&t.db, "SELECT COUNT(*) FROM t WHERE extra = 7"), n);
    // VACUUM: 显式回收点, 整张表并成一段
    MoteDB::vacuum(&t.db).unwrap();
    let now = segments(&t.db, "t");
    assert_eq!(now.len(), 1, "segments: {now:?}");
    assert_eq!(
        now[0].1,
        live().len(),
        "dead rows and old versions are gone"
    );
    assert_eq!(scalar(&t.db, "SELECT COUNT(*) FROM t"), n);
}
