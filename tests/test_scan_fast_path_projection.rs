//! 🔴 几条扫描快路径各自解析 SELECT / ORDER BY / WHERE，漏掉的形状不是报错
//! 而是直接给错数据（两种执行器模式下都有，已发布的 0.18.5 上同样复现）：
//!
//! * **ORDER BY 列 + LIMIT 的 top-k 路径、TEXT 列 `IN (子查询)` 路径**: SELECT 里
//!   有计算表达式（`UPPER(s)`、`v * 2`）时返回整行 —— 列名 2 个、每行 4 个值，
//!   表达式根本没求值
//! * **聚合 + ORDER BY + LIMIT**: `SELECT g, COUNT(*) FROM t ORDER BY id LIMIT 3`
//!   落进聚合下推路径里一段不检查语句形状的 "ORDER BY + LIMIT" 分支，返回 3 行
//!   原始数据（WHERE 也被忽略）
//! * **`WHERE col IN (SELECT …)`**: 子查询物化成 InHashset 之后，"需要解码的列"
//!   清单不再包含 IN 左侧的列 —— 该列恒为 NULL，聚合返回 NULL / 0 行（左列恰好
//!   就是聚合列时碰巧正确）
//! * **`ORDER BY <别名>`**: top-k 路径按同名的表列取前 k 行，
//!   `SELECT g AS id FROM t ORDER BY id LIMIT 3` 与不带 LIMIT 的结果不同
//!
//! 现在：这些路径要么按 SELECT 列表投影、要么把形状让给通用路径；ORDER BY 的
//! 名字先按输出列解析，带表名限定的名字（`ORDER BY t.g`）指表列。

use motedb::types::Value;
use motedb::Database;
use tempfile::TempDir;

type Rows = Vec<Vec<Value>>;

#[derive(Clone, Copy, Debug)]
struct Rec {
    id: i64,
    g: i64,
    v: i64,
    s: Option<&'static str>,
}

/// 与建表数据逐行对应的 Rust 侧副本（期望值全部从这里算，不用数据库自己的输出）。
const DATA: [Rec; 40] = {
    let mut rows = [Rec {
        id: 0,
        g: 0,
        v: 0,
        s: None,
    }; 40];
    let mut id = 0;
    while id < 40 {
        rows[id as usize] = Rec {
            id: id as i64,
            g: (id % 5) as i64,
            v: ((id * 7) % 40) as i64,
            s: if id % 4 == 0 {
                None
            } else if id % 3 == 0 {
                Some("x0")
            } else if id % 3 == 1 {
                Some("x1")
            } else {
                Some("x2")
            },
        };
        id += 1;
    }
    rows
};

fn text(s: &str) -> Value {
    Value::Text(s.to_string().into())
}

fn upper(r: &Rec) -> Value {
    r.s.map(|s| text(&s.to_uppercase())).unwrap_or(Value::Null)
}

fn query(db: &Database, sql: &str) -> (Vec<String>, Rows) {
    let r = db
        .execute(sql)
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .materialize()
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    let (columns, rows) = r
        .select_rows()
        .unwrap_or_else(|| panic!("{sql}: not a row result"));
    (columns.to_vec(), rows.to_vec())
}

fn setup() -> (TempDir, Database) {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    db.execute("CREATE TABLE t (id INT PRIMARY KEY, g INT, v INT, s TEXT)")
        .unwrap();
    let mut chunk = String::new();
    for r in DATA.iter() {
        if !chunk.is_empty() {
            chunk.push_str(", ");
        }
        let s = match r.s {
            Some(s) => format!("'{s}'"),
            None => "NULL".to_string(),
        };
        chunk.push_str(&format!("({}, {}, {}, {s})", r.id, r.g, r.v));
    }
    db.execute(&format!("INSERT INTO t VALUES {chunk}"))
        .unwrap();
    (dir, db)
}

/// 在两种存储布局上各跑一遍：写入还在缓冲区里、以及 CHECKPOINT 之后。
fn both_layouts(f: impl Fn(&Database)) {
    let (_dir, db) = setup();
    f(&db);
    db.execute("CHECKPOINT").unwrap();
    f(&db);
}

fn fmt(x: impl std::fmt::Debug) -> String {
    format!("{x:?}")
}

/// 排序键的全序（与方向无关）：NULL 最小，其余按值升序。
fn key_sort_key(v: &Value) -> (u8, String) {
    match v {
        Value::Null => (0, String::new()),
        Value::Integer(n) => (1, format!("{n:020}")),
        Value::Text(s) => (1, format!("T{}", s.as_str())),
        other => panic!("unexpected key {other:?}"),
    }
}

/// 源记录的键按语句的方向排好序（NULL 在 ASC 时最前、DESC 时最后）。
fn sorted_keys(mut keys: Vec<Value>, asc: bool) -> Vec<Value> {
    keys.sort_by_key(key_sort_key);
    if !asc {
        keys.reverse();
    }
    keys
}

/// 一条 SELECT 的完整期望：输出列名、过滤条件、每条源记录的输出行与排序键。
/// 并列的行次序不定，所以比较的是"排序键序列 == 全量排序后截出的那一页"，
/// 外加每个输出行都是某条满足 WHERE 的源记录的投影。
struct Shape {
    sql: &'static str,
    cols: &'static [&'static str],
    keep: fn(&Rec) -> bool,
    project: fn(&Rec) -> Vec<Value>,
    key: fn(&Rec) -> Value,
    asc: bool,
    limit: usize,
    offset: usize,
}

fn check_shape(db: &Database, sh: &Shape) {
    let (columns, rows) = query(db, sh.sql);
    assert_eq!(columns, sh.cols, "{}", sh.sql);
    let kept: Vec<&Rec> = DATA.iter().filter(|r| (sh.keep)(r)).collect();
    // 每个输出行反推源记录（投影相同的记录排序键必须相同）。
    let locate = |row: &[Value]| -> Value {
        let mut found: Option<Value> = None;
        for rec in &kept {
            let projected = (sh.project)(rec);
            if projected.len() == row.len() && fmt(&projected) == fmt(row) {
                let k = (sh.key)(rec);
                if let Some(prev) = &found {
                    assert_eq!(
                        fmt(prev),
                        fmt(&k),
                        "{}: test bug — rows that project alike must share a key",
                        sh.sql
                    );
                }
                found = Some(k);
            }
        }
        found.unwrap_or_else(|| {
            panic!(
                "{}: {row:?} is not a projection of any row that satisfies the WHERE clause",
                sh.sql
            )
        })
    };
    let row_keys: Vec<Value> = rows.iter().map(|r| locate(r)).collect();
    let page_keys: Vec<Value> = sorted_keys(kept.iter().map(|r| (sh.key)(r)).collect(), sh.asc)
        .into_iter()
        .skip(sh.offset)
        .take(sh.limit)
        .collect();
    assert_eq!(
        fmt(&row_keys),
        fmt(&page_keys),
        "{}: rows (sorted keys) vs the page cut out of the full order",
        sh.sql
    );
}

const KEEP_ALL: fn(&Rec) -> bool = |_| true;
const KEEP_ID_GT_3: fn(&Rec) -> bool = |r| r.id > 3;
const KEEP_G_POS: fn(&Rec) -> bool = |r| r.g > 0;
const KEEP_ID_GT_10: fn(&Rec) -> bool = |r| r.id > 10;
const KEEP_S_X1: fn(&Rec) -> bool = |r| r.s == Some("x1");
const KEEP_V_GT_30: fn(&Rec) -> bool = |r| r.v > 30;

fn id(r: &Rec) -> Value {
    Value::Integer(r.id)
}
fn v(r: &Rec) -> Value {
    Value::Integer(r.v)
}
fn g(r: &Rec) -> Value {
    Value::Integer(r.g)
}

fn p_id_upper(r: &Rec) -> Vec<Value> {
    vec![id(r), upper(r)]
}
fn p_id_v2_upper_g(r: &Rec) -> Vec<Value> {
    vec![id(r), Value::Integer(r.v * 2), upper(r), g(r)]
}
fn p_id_v1(r: &Rec) -> Vec<Value> {
    vec![id(r), Value::Integer(r.v + 1)]
}
fn p_g(r: &Rec) -> Vec<Value> {
    vec![g(r)]
}
fn p_id_v(r: &Rec) -> Vec<Value> {
    vec![id(r), v(r)]
}

/// top-k 路径与 TEXT IN-set 路径上的投影：SELECT 里的计算表达式必须求值，
/// 每行的值个数等于列名个数。
#[test]
fn order_by_limit_paths_project_computed_select_items() {
    let shapes: Vec<Shape> = vec![
        Shape {
            sql: "SELECT id, UPPER(s) FROM t ORDER BY id LIMIT 3",
            cols: &["id", "expr_1"],
            keep: KEEP_ALL,
            project: p_id_upper,
            key: id,
            asc: true,
            limit: 3,
            offset: 0,
        },
        Shape {
            sql: "SELECT id, v * 2, UPPER(s), g FROM t ORDER BY id LIMIT 3",
            cols: &["id", "expr_1", "expr_2", "g"],
            keep: KEEP_ALL,
            project: p_id_v2_upper_g,
            key: id,
            asc: true,
            limit: 3,
            offset: 0,
        },
        Shape {
            sql: "SELECT id, v + 1 FROM t ORDER BY v LIMIT 3",
            cols: &["id", "expr_1"],
            keep: KEEP_ALL,
            project: p_id_v1,
            key: v,
            asc: true,
            limit: 3,
            offset: 0,
        },
        Shape {
            sql: "SELECT id, v + 1 FROM t ORDER BY id DESC LIMIT 3 OFFSET 1",
            cols: &["id", "expr_1"],
            keep: KEEP_ALL,
            project: p_id_v1,
            key: id,
            asc: false,
            limit: 3,
            offset: 1,
        },
        // 序号指向计算表达式。
        Shape {
            sql: "SELECT id, UPPER(s) FROM t ORDER BY 2 DESC LIMIT 3",
            cols: &["id", "expr_1"],
            keep: KEEP_ALL,
            project: p_id_upper,
            key: upper,
            asc: false,
            limit: 3,
            offset: 0,
        },
        // TEXT 列 IN (子查询) 的零分配路径（集合 = id < 20 的全部非 NULL s）。
        Shape {
            sql: "SELECT id, UPPER(s) FROM t WHERE s IN (SELECT s FROM t WHERE id < 20) LIMIT 3",
            cols: &["id", "expr_1"],
            keep: |r| r.s.is_some(),
            project: p_id_upper,
            key: id,
            asc: true,
            limit: 3,
            offset: 0,
        },
        Shape {
            sql: "SELECT id, UPPER(s) FROM t WHERE s IN (SELECT s FROM t WHERE id < 20) LIMIT 50 OFFSET 2",
            cols: &["id", "expr_1"],
            keep: |r| r.s.is_some(),
            project: p_id_upper,
            key: id,
            asc: true,
            limit: 50,
            offset: 2,
        },
        // 非 TOP-k 的通用扫描排序：别名是表达式时 ORDER BY 别名 / 序号。
        Shape {
            sql: "SELECT id, v * 2 AS d FROM t WHERE g = 1 ORDER BY d DESC LIMIT 3",
            cols: &["id", "d"],
            keep: |r| r.g == 1,
            project: |r| vec![id(r), Value::Integer(r.v * 2)],
            key: |r| Value::Integer(r.v * 2),
            asc: false,
            limit: 3,
            offset: 0,
        },
        Shape {
            sql: "SELECT id, v * 2 AS d FROM t ORDER BY 2 DESC LIMIT 3",
            cols: &["id", "d"],
            keep: KEEP_ALL,
            project: |r| vec![id(r), Value::Integer(r.v * 2)],
            key: |r| Value::Integer(r.v * 2),
            asc: false,
            limit: 3,
            offset: 0,
        },
        // 显式 NULLS LAST 的数值排序键。
        Shape {
            sql: "SELECT id, v FROM t ORDER BY v NULLS LAST LIMIT 3",
            cols: &["id", "v"],
            keep: KEEP_ALL,
            project: p_id_v,
            key: v,
            asc: true,
            limit: 3,
            offset: 0,
        },
    ];
    both_layouts(|db| {
        for sh in &shapes {
            check_shape(db, sh);
        }
    });
}

/// `ORDER BY <别名>` 排的是输出列：别名与某个表列同名时，带不带 LIMIT、带不带
/// WHERE 都按别名排。此前 top-k 路径按同名的表列 id 取前 k 行。
#[test]
fn order_by_alias_sorts_by_the_output_column() {
    let shapes: Vec<Shape> = vec![
        Shape {
            sql: "SELECT g AS id FROM t ORDER BY id LIMIT 3",
            cols: &["id"],
            keep: KEEP_ALL,
            project: p_g,
            key: g,
            asc: true,
            limit: 3,
            offset: 0,
        },
        Shape {
            sql: "SELECT g AS id, v FROM t ORDER BY id DESC LIMIT 3",
            cols: &["id", "v"],
            keep: KEEP_ALL,
            project: |r| vec![g(r), v(r)],
            key: g,
            asc: false,
            limit: 3,
            offset: 0,
        },
        // 简单比较 WHERE（top-k 的 text-eq 分支 / 批过滤 top-k）。
        Shape {
            sql: "SELECT g AS id FROM t WHERE id > 10 ORDER BY id LIMIT 3",
            cols: &["id"],
            keep: KEEP_ID_GT_10,
            project: p_g,
            key: g,
            asc: true,
            limit: 3,
            offset: 0,
        },
        Shape {
            sql: "SELECT g AS id FROM t WHERE s = 'x1' ORDER BY id LIMIT 3",
            cols: &["id"],
            keep: KEEP_S_X1,
            project: p_g,
            key: g,
            asc: true,
            limit: 3,
            offset: 0,
        },
        Shape {
            sql: "SELECT g AS id FROM t WHERE v > 30 ORDER BY id LIMIT 3",
            cols: &["id"],
            keep: KEEP_V_GT_30,
            project: p_g,
            key: g,
            asc: true,
            limit: 3,
            offset: 0,
        },
        // 表达式谓词。
        Shape {
            sql: "SELECT g AS id FROM t WHERE id % 2 = 0 ORDER BY id LIMIT 3",
            cols: &["id"],
            keep: |r| r.id % 2 == 0,
            project: p_g,
            key: g,
            asc: true,
            limit: 3,
            offset: 0,
        },
        // 两个输出列互为对方的表列名。
        Shape {
            sql: "SELECT g AS id, v AS g FROM t ORDER BY g, id LIMIT 3",
            cols: &["id", "g"],
            keep: KEEP_ALL,
            project: |r| vec![g(r), v(r)],
            key: v,
            asc: true,
            limit: 3,
            offset: 0,
        },
    ];
    both_layouts(|db| {
        for sh in &shapes {
            check_shape(db, sh);
        }
        // 别名排序键的前三行全是 g = 0，不是表列 id 最小的三行（g = 0, 1, 2）。
        let (_, rows) = query(db, "SELECT g AS id FROM t ORDER BY id LIMIT 3");
        assert_eq!(fmt(&rows), fmt(&[vec![i(0)], vec![i(0)], vec![i(0)]]));
    });
}

/// 带表名限定的 `ORDER BY t.g` 指表列 g，不被同名的输出别名（v AS g）顶掉。
#[test]
fn qualified_order_by_name_is_the_table_column() {
    let shapes: Vec<Shape> = vec![
        Shape {
            sql: "SELECT id, v AS g FROM t ORDER BY t.g LIMIT 3",
            cols: &["id", "g"],
            keep: KEEP_ALL,
            project: p_id_v,
            key: g,
            asc: true,
            limit: 3,
            offset: 0,
        },
        Shape {
            sql: "SELECT id, v AS g FROM t WHERE id > 3 ORDER BY t.g LIMIT 3",
            cols: &["id", "g"],
            keep: KEEP_ID_GT_3,
            project: p_id_v,
            key: g,
            asc: true,
            limit: 3,
            offset: 0,
        },
        Shape {
            sql: "SELECT id, v AS g FROM t WHERE id % 2 = 0 ORDER BY t.g LIMIT 3",
            cols: &["id", "g"],
            keep: |r| r.id % 2 == 0,
            project: p_id_v,
            key: g,
            asc: true,
            limit: 3,
            offset: 0,
        },
        Shape {
            sql: "SELECT id, v AS g FROM t WHERE s = 'x1' ORDER BY t.g LIMIT 3",
            cols: &["id", "g"],
            keep: KEEP_S_X1,
            project: p_id_v,
            key: g,
            asc: true,
            limit: 3,
            offset: 0,
        },
        Shape {
            sql: "SELECT id, v AS g FROM t AS x ORDER BY x.g LIMIT 3",
            cols: &["id", "g"],
            keep: KEEP_ALL,
            project: p_id_v,
            key: g,
            asc: true,
            limit: 3,
            offset: 0,
        },
    ];
    both_layouts(|db| {
        for sh in &shapes {
            check_shape(db, sh);
        }
        let (_, rows) = query(db, "SELECT id, v AS g FROM t ORDER BY t.g LIMIT 3");
        assert_eq!(
            fmt(&rows),
            fmt(&[vec![i(0), i(0)], vec![i(5), i(35)], vec![i(10), i(30)]])
        );
    });
}

fn i(n: i64) -> Value {
    Value::Integer(n)
}

/// 聚合 + ORDER BY + LIMIT：LIMIT 作用于聚合之后的一行，不是原始行。
#[test]
fn aggregate_with_order_by_limit_is_still_an_aggregate() {
    both_layouts(|db| {
        for sql in [
            "SELECT g, COUNT(*) FROM t ORDER BY id LIMIT 3",
            "SELECT g, COUNT(*) FROM t WHERE g > 0 ORDER BY id LIMIT 3",
            "SELECT MAX(v) FROM t ORDER BY id LIMIT 3",
        ] {
            let (columns, rows) = query(db, sql);
            assert_eq!(rows.len(), 1, "{sql}: {rows:?}");
            assert_eq!(columns.len(), rows[0].len(), "{sql}: {columns:?} {rows:?}");
        }
        let (_, rows) = query(
            db,
            "SELECT g, COUNT(*) FROM t WHERE g > 0 ORDER BY id LIMIT 3",
        );
        assert_eq!(rows[0][1], i(32), "{rows:?}");
        let (_, rows) = query(db, "SELECT MAX(v) FROM t ORDER BY id LIMIT 3");
        assert_eq!(rows[0][0], i(39), "{rows:?}");
    });
}

/// `WHERE col IN (SELECT …)`：IN 左侧的列必须被解码。此前只有左列恰好就是聚合列
/// 时结果才对。
#[test]
fn in_subquery_column_is_decoded_for_aggregates() {
    // (查询, 期望行)；期望值由 DATA 直接算出。
    let sum =
        |keep: &dyn Fn(&Rec) -> bool| -> i64 { DATA.iter().filter(|r| keep(r)).map(|r| r.v).sum() };
    let cases: Vec<(&str, Rows)> = vec![
        (
            "SELECT SUM(v) FROM t WHERE id IN (SELECT id FROM t)",
            vec![vec![i(sum(&KEEP_ALL))]],
        ),
        (
            "SELECT SUM(v) FROM t WHERE id NOT IN (SELECT id FROM t WHERE id > 100)",
            vec![vec![i(sum(&KEEP_ALL))]],
        ),
        (
            "SELECT SUM(v), COUNT(*), MIN(v), MAX(v), AVG(v) FROM t WHERE id IN (SELECT id FROM t)",
            vec![vec![
                i(sum(&KEEP_ALL)),
                i(40),
                i(0),
                i(39),
                Value::Float(sum(&KEEP_ALL) as f64 / 40.0),
            ]],
        ),
        // AND 的另一侧也要求值；IN 的两侧各自是不同的表列。
        (
            "SELECT SUM(v) FROM t WHERE id IN (SELECT id FROM t) AND g > 0",
            vec![vec![i(sum(&KEEP_G_POS))]],
        ),
        (
            "SELECT SUM(v) FROM t WHERE id IN (SELECT g FROM t)",
            vec![vec![i(sum(&|r| r.id <= 4))]],
        ),
        (
            "SELECT SUM(v) FROM t WHERE g IN (SELECT id FROM t WHERE id < 3)",
            vec![vec![i(sum(&|r| r.g < 3))]],
        ),
        (
            "SELECT COUNT(*) FROM t WHERE v IN (SELECT v FROM t WHERE v < 10)",
            vec![vec![i(DATA.iter().filter(|r| r.v < 10).count() as i64)]],
        ),
    ];
    both_layouts(|db| {
        for (sql, expected) in &cases {
            let (_, rows) = query(db, sql);
            assert_eq!(fmt(&rows), fmt(expected), "{sql}");
        }
        // 行级查询：IN 左列不在 SELECT 里时同样要过滤。
        let (_, rows) = query(
            db,
            "SELECT id, s FROM t WHERE v IN (SELECT v FROM t WHERE v < 10) ORDER BY id",
        );
        let expected: Rows = DATA
            .iter()
            .filter(|r| r.v < 10)
            .map(|r| vec![i(r.id), r.s.map(text).unwrap_or(Value::Null)])
            .collect();
        assert_eq!(fmt(&rows), fmt(&expected));

        // 分组：每组 8 行。
        let (_, rows) = query(
            db,
            "SELECT g, SUM(v) FROM t WHERE id IN (SELECT id FROM t) GROUP BY g",
        );
        let expected: Rows = (0..5)
            .map(|gv| vec![i(gv), i(sum(&|r| r.g == gv))])
            .collect();
        assert_eq!(fmt(&rows), fmt(&expected));
        let (_, rows) = query(
            db,
            "SELECT g, COUNT(*) FROM t WHERE id IN (SELECT id FROM t) GROUP BY g",
        );
        let expected: Rows = (0..5).map(|gv| vec![i(gv), i(8)]).collect();
        assert_eq!(fmt(&rows), fmt(&expected));
    });
}

/// `SELECT *` / `t.*` / 与其他项并列的 `*` 配 ORDER BY + LIMIT：星号展开出来的
/// 每一列都是可以排序的输出列。通用排序计划里星号项此前给的是常量 NULL 键
/// —— 所有行的键相等，等于没排序，LIMIT 取到的是任意 n 行（没有 LIMIT 时碰巧
/// 看不出来：扫描本来就是 key 序）。这条守卫在已发布的 0.18.5 上本来是通过的。
#[test]
fn star_select_with_order_by_limit_still_sorts() {
    /// 一条源记录的整行（id, g, v, s）
    fn full(r: &Rec) -> Vec<Value> {
        vec![
            Value::Integer(r.id),
            Value::Integer(r.g),
            Value::Integer(r.v),
            r.s.map(text).unwrap_or(Value::Null),
        ]
    }
    /// 源记录按键排好序（NULL 在 ASC 时最前、DESC 时最后），取出一页
    fn page(mut rows: Vec<Rec>, key: impl Fn(&Rec) -> Value, asc: bool, limit: usize) -> Vec<Rec> {
        rows.sort_by(|a, b| {
            let (ka, kb) = (key_sort_key(&key(a)), key_sort_key(&key(b)));
            if asc {
                ka.cmp(&kb)
            } else {
                kb.cmp(&ka)
            }
        });
        rows.truncate(limit);
        rows
    }
    let ids = |rows: &[Rec]| -> Vec<Value> { rows.iter().map(|r| Value::Integer(r.id)).collect() };

    both_layouts(|db| {
        // 单键降序 + LIMIT
        let (_, got) = query(db, "SELECT * FROM t ORDER BY id DESC LIMIT 7");
        let want: Rows = page(DATA.to_vec(), |r| Value::Integer(r.id), false, 7)
            .iter()
            .map(full)
            .collect();
        assert_eq!(got, want);

        // 按别的列排 + LIMIT
        let (_, got) = query(db, "SELECT * FROM t ORDER BY v DESC LIMIT 5");
        let want: Rows = page(DATA.to_vec(), |r| Value::Integer(r.v), false, 5)
            .iter()
            .map(full)
            .collect();
        assert_eq!(got, want);

        // 多键（并列由第二键定序）+ WHERE
        let (_, got) = query(
            db,
            "SELECT * FROM t WHERE g > 1 ORDER BY v DESC, id DESC LIMIT 6",
        );
        let src: Vec<Rec> = DATA.iter().filter(|r| r.g > 1).cloned().collect();
        let mut want_rows = page(src.clone(), |r| Value::Integer(r.v), false, src.len());
        // 稳定排序：v 并列的按 id 降序 —— 先按次要键排，再按主要键排
        want_rows.sort_by(|a, b| b.id.cmp(&a.id));
        want_rows.sort_by_key(|r| std::cmp::Reverse(key_sort_key(&Value::Integer(r.v))));
        let want: Rows = want_rows[..6].iter().map(full).collect();
        assert_eq!(got, want);

        // t.* + 序号 ORDER BY + OFFSET
        let (_, got) = query(db, "SELECT t.* FROM t ORDER BY 1 DESC LIMIT 3 OFFSET 2");
        let want: Rows = page(DATA.to_vec(), |r| Value::Integer(r.id), false, 5)
            .iter()
            .skip(2)
            .map(full)
            .collect();
        assert_eq!(got, want);

        // 与其他项并列的 `*`：ORDER BY 指向星号后面的表达式列（别名 / 序号）
        let plus = |r: &Rec| vec![Value::Integer(r.id + 1)];
        let (_, got) = query(db, "SELECT *, id + 1 AS n FROM t ORDER BY n DESC LIMIT 3");
        let want: Rows = page(DATA.to_vec(), |r| Value::Integer(r.id), false, 3)
            .iter()
            .map(|r| {
                let mut row = full(r);
                row.extend(plus(r));
                row
            })
            .collect();
        assert_eq!(got, want);
        // 序号指数出列: 星号展开成 4 列之后 `n` 是第 5 列
        let (_, got) = query(db, "SELECT *, id + 1 AS n FROM t ORDER BY 5 DESC LIMIT 3");
        assert_eq!(got, want);
        // `ORDER BY 2` 是星号展开后的第 2 列（g）; 并列项次序不定，只看 g
        let (_, got) = query(db, "SELECT *, id + 1 AS n FROM t ORDER BY 2 DESC LIMIT 3");
        let gs: Vec<Value> = got.iter().map(|r| r[1].clone()).collect();
        assert_eq!(
            gs,
            vec![Value::Integer(4), Value::Integer(4), Value::Integer(4)]
        );
        // ORDER BY 指向星号展开出来的一列
        let (_, got) = query(
            db,
            "SELECT *, id + 1 AS n FROM t ORDER BY g ASC, id ASC LIMIT 4",
        );
        let mut src = page(DATA.to_vec(), |r| Value::Integer(r.id), true, DATA.len());
        src.sort_by_key(|r| key_sort_key(&Value::Integer(r.g)));
        let want: Rows = src[..4]
            .iter()
            .map(|r| {
                let mut row = full(r);
                row.extend(plus(r));
                row
            })
            .collect();
        assert_eq!(got, want);

        // 带 LIKE 前缀谓词（投影扫描的前缀快路径）+ 降序 + LIMIT
        let (_, got) = query(
            db,
            "SELECT id FROM t WHERE s LIKE 'x%' ORDER BY id DESC LIMIT 7",
        );
        let src: Vec<Rec> = DATA
            .iter()
            .filter(|r| r.s.is_some_and(|s| s.starts_with('x')))
            .cloned()
            .collect();
        assert_eq!(got.len(), 7);
        let mut want_ids = ids(&page(src, |r| Value::Integer(r.id), false, 7));
        want_ids.sort_by_key(|v| std::cmp::Reverse(key_sort_key(v)));
        let mut got_ids: Vec<Value> = got.iter().map(|r| r[0].clone()).collect();
        got_ids.sort_by_key(|v| std::cmp::Reverse(key_sort_key(v)));
        assert_eq!(got_ids, want_ids);
        assert_eq!(got[0], vec![Value::Integer(39)], "DESC 的第一行是最大的 id");
    });
}
