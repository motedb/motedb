//! 文本分组键的 GROUP BY 下推（`col_segment_group_by`: `SELECT g, COUNT(*) [, 聚合] FROM
//! t GROUP BY g`，没有 WHERE / HAVING / ORDER BY / LIMIT）的值与列名。
//!
//! 这条快路径在两种执行器模式下都排在最前面接手，**默认配置下即可复现**，已发布
//! 的 0.18.5 上同样复现:
//!
//! * **列名是函数名、别名被丢掉**: `SELECT g, COUNT(*) AS n FROM t GROUP BY g` 的第二
//!   列叫 `COUNT`，`COUNT(*)` / `SUM(v)` 也都叫 `COUNT` / `SUM`; 两个聚合并列时
//!   两列同名。按列名取值的查询随之报 "Column not found"
//! * **整数先转 f64 再累加**: 和超过 2^53 丢精度（3 × 9007199254740993 得
//!   …976，精确值 …979）; `MIN(ts)` / `MAX(ts)` 返回 Integer 而不是 Timestamp
//! * **按原始值里的 i64::MIN 判断 NULL**: 真实的 `i64::MIN` 被当成 NULL，从
//!   `SUM` / `COUNT` / `MIN` 里丢掉
//! * **SELECT 里的其他项静默给错**: 别的列被填上分组键的值（`SELECT g, h,
//!   COUNT(*) … GROUP BY g` 的 h 是 g 的值）; 标量函数与这里不认识的聚合输出
//!   NULL（`ABS(-1)`、`FIRST(v, id)`）
//!
//! 现在: 列名按约定（起了别名就是别名，否则是 SQL 文本）; 整数按 i64 精确累加、
//! MIN / MAX 保留列类型、NULL 以空值位图为准（`GbAcc`）; 只认"分组列本身，
//! 加 COUNT(*) 与 INT / FLOAT / TIMESTAMP 列上的 COUNT / SUM / AVG / MIN / MAX"，
//! 其余形状让给后面的路径。
//!
//! 期望值由测试里的 Rust 代码从原始行算出; 另外逐条对比"同一查询带 COUNT(*)"
//! （本路径）与"不带 COUNT(*)"（其余路径）的结果。写缓冲 / CHECKPOINT 之后 /
//! 多段且有 UPDATE、DELETE / 十万行以上（并行内核）四种布局都要一致。

use motedb::types::{Timestamp, Value};
use motedb::Database;
use tempfile::TempDir;

#[derive(Clone, Debug)]
struct Rec {
    id: i64,
    g: Option<&'static str>,
    h: Option<&'static str>,
    v: Option<i64>,
    big: Option<i64>,
    /// 微秒
    ts: Option<i64>,
    f: Option<f64>,
}

/// 公历日期 → 当天该时刻的微秒数（Howard Hinnant 的 days_from_civil）
fn micros(y: i32, m: u32, d: u32, hh: u32, mm: u32, ss: u32) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let mp = (m as i64 + 9) % 12;
    let doy = (153 * mp + 2) / 5 + d as i64 - 1;
    let doe = yoe as i64 * 365 + (yoe / 4 - yoe / 100) as i64 + doy;
    let days = era as i64 * 146_097 + doe - 719_468;
    days * 86_400_000_000
        + hh as i64 * 3_600_000_000
        + mm as i64 * 60_000_000
        + ss as i64 * 1_000_000
}

const BIG: i64 = 9_007_199_254_740_993; // 2^53 + 1

fn base_rows() -> Vec<Rec> {
    let r = |id, g, h, v, big, ts: Option<i64>, f| Rec {
        id,
        g,
        h,
        v,
        big,
        ts,
        f,
    };
    vec![
        r(
            1,
            Some("a"),
            Some("x"),
            Some(1),
            Some(BIG),
            Some(micros(2024, 1, 1, 0, 0, 0)),
            Some(1.5),
        ),
        r(
            2,
            Some("a"),
            Some("y"),
            None,
            Some(BIG),
            Some(micros(2024, 1, 2, 0, 0, 0)),
            Some(2.5),
        ),
        // 真实的 i64::MIN（不是 NULL）
        r(
            3,
            Some("a"),
            Some("x"),
            Some(i64::MIN),
            Some(BIG),
            None,
            None,
        ),
        // NULL 分组键
        r(
            4,
            None,
            Some("x"),
            Some(7),
            Some(-BIG),
            Some(micros(2024, 3, 1, 0, 0, 0)),
            Some(0.5),
        ),
        r(5, None, None, None, Some(BIG), None, Some(-1.5)),
        r(
            6,
            Some("b"),
            Some("x"),
            Some(10),
            Some(1),
            Some(micros(2024, 2, 1, 0, 0, 0)),
            Some(3.25),
        ),
        r(7, Some("b"), Some("y"), Some(-4), Some(2), None, None),
        // big 两个 i64::MIN: 和溢出 i64
        r(
            8,
            Some("c"),
            Some("z"),
            Some(0),
            Some(i64::MIN),
            Some(micros(2024, 5, 5, 5, 5, 5)),
            Some(1.0e300),
        ),
        r(
            9,
            Some("c"),
            Some("z"),
            Some(5),
            Some(i64::MIN),
            Some(micros(2024, 5, 6, 5, 5, 5)),
            Some(-1.0e300),
        ),
        r(
            10,
            Some("a"),
            Some("w"),
            Some(3),
            Some(4),
            Some(micros(2024, 1, 3, 0, 0, 0)),
            Some(0.0),
        ),
        // 空串分组键
        r(11, Some(""), Some(""), None, Some(0), None, None),
        r(
            12,
            Some("b"),
            Some("x"),
            Some(10),
            Some(0),
            Some(micros(2024, 2, 2, 0, 0, 0)),
            None,
        ),
        // v 两个 i64::MAX: 和溢出 i64
        r(
            13,
            Some("d"),
            Some("q"),
            Some(i64::MAX),
            Some(i64::MAX),
            Some(micros(2024, 6, 1, 0, 0, 0)),
            Some(7.0),
        ),
        r(
            14,
            Some("d"),
            Some("q"),
            Some(i64::MAX),
            Some(i64::MAX),
            Some(micros(2024, 6, 2, 0, 0, 0)),
            None,
        ),
    ]
}

// ───── 把模型写进库 ─────

fn lit(v: Option<&str>) -> String {
    v.map(|s| format!("'{}'", s.replace('\'', "''")))
        .unwrap_or_else(|| "NULL".into())
}
fn il(v: Option<i64>) -> String {
    v.map(|v| v.to_string()).unwrap_or_else(|| "NULL".into())
}
fn tsl(v: Option<i64>) -> String {
    v.map(|v| format!("'{}'", Timestamp::from_micros(v).to_iso()))
        .unwrap_or_else(|| "NULL".into())
}
fn fl(v: Option<f64>) -> String {
    v.map(|v| format!("{v}")).unwrap_or_else(|| "NULL".into())
}

fn values_clause(r: &Rec) -> String {
    format!(
        "({}, {}, {}, {}, {}, {}, {})",
        r.id,
        lit(r.g),
        lit(r.h),
        il(r.v),
        il(r.big),
        tsl(r.ts),
        fl(r.f)
    )
}

fn create(db: &Database) {
    db.execute(
        "CREATE TABLE t (id INT PRIMARY KEY, g TEXT, h TEXT, v INT, big INT, ts TIMESTAMP, f FLOAT)",
    )
    .unwrap();
}

fn insert(db: &Database, rows: &[Rec]) {
    db.execute(&format!(
        "INSERT INTO t VALUES {}",
        rows.iter()
            .map(values_clause)
            .collect::<Vec<_>>()
            .join(", ")
    ))
    .unwrap_or_else(|e| panic!("insert: {e}"));
}

// ───── oracle ─────

/// 分组: NULL 键在最前，其余按键升序（引擎无 ORDER BY 时的默认分组序）
fn groups(model: &[Rec]) -> Vec<(Option<&'static str>, Vec<&Rec>)> {
    let mut keys: Vec<Option<&'static str>> = model.iter().map(|r| r.g).collect();
    keys.sort();
    keys.dedup();
    keys.into_iter()
        .map(|k| (k, model.iter().filter(|r| r.g == k).collect()))
        .collect()
}

type ColFn = Box<dyn Fn(&Rec) -> Value>;

fn iv(r: &Rec) -> Value {
    r.v.map(Value::Integer).unwrap_or(Value::Null)
}
fn ibig(r: &Rec) -> Value {
    r.big.map(Value::Integer).unwrap_or(Value::Null)
}
fn its(r: &Rec) -> Value {
    r.ts.map(Value::Integer).unwrap_or(Value::Null)
}
fn ifl(r: &Rec) -> Value {
    r.f.map(Value::Float).unwrap_or(Value::Null)
}

fn num(v: &Value) -> f64 {
    match v {
        Value::Integer(x) => *x as f64,
        Value::Float(x) => *x,
        _ => panic!("numeric expected, got {v:?}"),
    }
}

/// 整数列的 SUM: i64 精确累加，溢出才落到 f64（同 ValueAgg / VecAcc）
fn sum_int(vals: &[i64]) -> Value {
    if vals.is_empty() {
        return Value::Null;
    }
    let mut acc: i64 = 0;
    let mut moved = 0.0f64;
    let mut overflowed = false;
    for &x in vals {
        match acc.checked_add(x) {
            Some(s) => acc = s,
            None => {
                overflowed = true;
                moved += acc as f64;
                moved += x as f64;
                acc = 0;
            }
        }
    }
    if overflowed {
        Value::Float(moved + acc as f64)
    } else {
        Value::Integer(acc)
    }
}

fn expect_agg(func: &str, col: &ColFn, rows: &[&Rec], ts: bool) -> Value {
    let vals: Vec<Value> = rows
        .iter()
        .map(|r| col(r))
        .filter(|v| !matches!(v, Value::Null))
        .collect();
    let ints = |vals: &[Value]| -> Vec<i64> {
        vals.iter()
            .map(|v| match v {
                Value::Integer(x) => *x,
                _ => panic!("integer expected, got {v:?}"),
            })
            .collect()
    };
    let is_float = vals.first().is_some_and(|v| matches!(v, Value::Float(_)));
    match func {
        "COUNT" => Value::Integer(vals.len() as i64),
        "SUM" => {
            if vals.is_empty() {
                Value::Null
            } else if is_float {
                Value::Float(vals.iter().map(num).sum())
            } else {
                sum_int(&ints(&vals))
            }
        }
        "AVG" => {
            if vals.is_empty() {
                Value::Null
            } else if is_float {
                Value::Float(vals.iter().map(num).sum::<f64>() / vals.len() as f64)
            } else {
                let s = sum_int(&ints(&vals));
                match s {
                    Value::Integer(x) => Value::Float(x as f64 / vals.len() as f64),
                    Value::Float(x) => Value::Float(x / vals.len() as f64),
                    _ => unreachable!(),
                }
            }
        }
        "MIN" | "MAX" => {
            if vals.is_empty() {
                return Value::Null;
            }
            let mut best = 0usize;
            for (i, v) in vals.iter().enumerate().skip(1) {
                let (x, b) = (num(v), num(&vals[best]));
                if (func == "MIN" && x < b) || (func == "MAX" && x > b) {
                    best = i;
                }
            }
            if ts {
                Value::Timestamp(Timestamp::from_micros(num(&vals[best]) as i64))
            } else {
                vals[best].clone()
            }
        }
        _ => unreachable!(),
    }
}

// ───── 查询与比较 ─────

fn cell(v: &Value) -> String {
    match v {
        Value::Null => "NULL".into(),
        Value::Integer(i) => i.to_string(),
        Value::Float(f) => format!("{f}"),
        Value::Text(t) => t.to_string(),
        Value::Timestamp(t) => t.to_iso(),
        other => format!("{other:?}"),
    }
}

fn show(rows: &[Vec<Value>]) -> Vec<String> {
    rows.iter()
        .map(|r| r.iter().map(cell).collect::<Vec<_>>().join("|"))
        .collect()
}

fn rows_of(db: &Database, sql: &str) -> (Vec<String>, Vec<Vec<Value>>) {
    let r = db
        .execute(sql)
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .materialize()
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    let (cols, rows) = r
        .select_rows()
        .unwrap_or_else(|| panic!("{sql}: not a select"));
    (cols.to_vec(), rows.to_vec())
}

/// 浮点按相对误差 1e-12 比较，其余要求完全相等
fn same(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Float(x), Value::Float(y)) => {
            (x - y).abs() <= 1e-12 * x.abs().max(y.abs()).max(1.0)
        }
        _ => a == b,
    }
}

/// 一个 SELECT 项: 分组列，或 COUNT(*)，或 `<函数>(<列>)`
struct Item {
    sql: &'static str,
    name: String,
    /// "KEY" = 分组列; 其余是聚合函数名
    func: &'static str,
    col: ColFn,
    ts: bool,
    star: bool,
}

/// `spec` 里的每一项: "g" 或一个聚合的 SQL 文本（见 `AGG_SQL`）
fn build_items(spec: &[&'static str], alias: bool) -> (String, Vec<Item>) {
    fn null_col() -> ColFn {
        Box::new(|_| Value::Null)
    }
    let mut parts = Vec::new();
    let mut items = Vec::new();
    for (i, sp) in spec.iter().enumerate() {
        let (func, col, ts, star) = match *sp {
            "g" => ("KEY", null_col(), false, false),
            "COUNT(*)" => ("COUNT", null_col(), false, true),
            "COUNT(v)" => ("COUNT", Box::new(iv) as ColFn, false, false),
            "SUM(v)" => ("SUM", Box::new(iv) as ColFn, false, false),
            "MIN(v)" => ("MIN", Box::new(iv) as ColFn, false, false),
            "MAX(v)" => ("MAX", Box::new(iv) as ColFn, false, false),
            "AVG(v)" => ("AVG", Box::new(iv) as ColFn, false, false),
            "SUM(big)" => ("SUM", Box::new(ibig) as ColFn, false, false),
            "MIN(big)" => ("MIN", Box::new(ibig) as ColFn, false, false),
            "MAX(big)" => ("MAX", Box::new(ibig) as ColFn, false, false),
            "AVG(big)" => ("AVG", Box::new(ibig) as ColFn, false, false),
            "COUNT(ts)" => ("COUNT", Box::new(its) as ColFn, true, false),
            "MIN(ts)" => ("MIN", Box::new(its) as ColFn, true, false),
            "MAX(ts)" => ("MAX", Box::new(its) as ColFn, true, false),
            "SUM(ts)" => ("SUM", Box::new(its) as ColFn, true, false),
            "AVG(ts)" => ("AVG", Box::new(its) as ColFn, true, false),
            "COUNT(f)" => ("COUNT", Box::new(ifl) as ColFn, false, false),
            "SUM(f)" => ("SUM", Box::new(ifl) as ColFn, false, false),
            "MIN(f)" => ("MIN", Box::new(ifl) as ColFn, false, false),
            "MAX(f)" => ("MAX", Box::new(ifl) as ColFn, false, false),
            "AVG(f)" => ("AVG", Box::new(ifl) as ColFn, false, false),
            other => panic!("unknown item {other}"),
        };
        let name = if alias {
            format!("c{i}")
        } else {
            sp.to_string()
        };
        parts.push(if alias {
            format!("{sp} AS {name}")
        } else {
            sp.to_string()
        });
        items.push(Item {
            sql: sp,
            name,
            func,
            col,
            ts,
            star,
        });
    }
    (parts.join(", "), items)
}

const AGG_SQL: [&str; 19] = [
    "COUNT(*)",
    "COUNT(v)",
    "SUM(v)",
    "MIN(v)",
    "MAX(v)",
    "AVG(v)",
    "SUM(big)",
    "MIN(big)",
    "MAX(big)",
    "AVG(big)",
    "COUNT(ts)",
    "MIN(ts)",
    "MAX(ts)",
    "SUM(ts)",
    "AVG(ts)",
    "COUNT(f)",
    "SUM(f)",
    "MIN(f)",
    "MAX(f)",
];

fn check_shape(db: &Database, model: &[Rec], phase: &str, spec: &[&'static str]) {
    for alias in [false, true] {
        let (items_sql, items) = build_items(spec, alias);
        let sql = format!("SELECT {items_sql} FROM t GROUP BY g");
        let (cols, got) = rows_of(db, &sql);
        assert_eq!(
            cols,
            items.iter().map(|i| i.name.clone()).collect::<Vec<_>>(),
            "[{phase}] column names: {sql}"
        );
        // A. 对 Rust oracle
        let want: Vec<Vec<Value>> = groups(model)
            .iter()
            .map(|(k, rows)| {
                items
                    .iter()
                    .map(|it| {
                        if it.func == "KEY" {
                            k.map(|s| Value::text(s.to_string())).unwrap_or(Value::Null)
                        } else if it.star {
                            Value::Integer(rows.len() as i64)
                        } else {
                            expect_agg(it.func, &it.col, rows, it.ts)
                        }
                    })
                    .collect()
            })
            .collect();
        assert_eq!(
            got.len(),
            want.len(),
            "[{phase}] {sql}\n got {:?}\nwant {:?}",
            show(&got),
            show(&want)
        );
        for (a, b) in got.iter().zip(&want) {
            assert_eq!(a.len(), b.len(), "[{phase}] {sql}");
            for (x, y) in a.iter().zip(b) {
                assert!(same(x, y), "[{phase}] {sql}: got {x:?}, want {y:?}");
            }
        }

        // B. 与"不带 COUNT(*)"的同一查询（其余路径）逐列一致
        let cp = items.iter().position(|i| i.star);
        let others: Vec<&str> = items
            .iter()
            .enumerate()
            .filter(|(i, _)| Some(*i) != cp)
            .map(|(_, it)| it.sql)
            .collect();
        // 只有 COUNT(*) 时没有可对照的查询
        if let Some(cp) = cp.filter(|_| !others.is_empty()) {
            let sql2 = format!("SELECT {} FROM t GROUP BY g", others.join(", "));
            let (_, got2) = rows_of(db, &sql2);
            assert_eq!(got.len(), got2.len(), "[{phase}] {sql} vs {sql2}");
            for (a, b) in got.iter().zip(&got2) {
                for (x, y) in a
                    .iter()
                    .enumerate()
                    .filter(|(i, _)| *i != cp)
                    .map(|(_, v)| v)
                    .zip(b.iter())
                {
                    assert!(
                        same(x, y),
                        "[{phase}] {sql} gives {:?} but {sql2} gives {:?}",
                        show(std::slice::from_ref(a)),
                        show(std::slice::from_ref(b))
                    );
                }
            }
        }
    }
}

/// 所有聚合列一起，三种布局: 写缓冲 / CHECKPOINT 之后 / 多段且有 UPDATE、DELETE
#[test]
fn text_group_by_pushdown_matches_oracle_all_layouts() {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    create(&db);
    let mut model = base_rows();
    insert(&db, &model);

    let mut spec: Vec<&'static str> = vec!["g"];
    spec.extend(AGG_SQL);

    for phase in ["buffer", "checkpoint", "dirty"] {
        if phase == "checkpoint" {
            db.execute("CHECKPOINT").unwrap();
        }
        if phase == "dirty" {
            // 行 1 从 a 挪到 b、v 改大; 行 6 删除; 新增 e 组（全 NULL 的聚合值）
            db.execute("UPDATE t SET g = 'b', v = 1000000 WHERE id = 1")
                .unwrap();
            db.execute("DELETE FROM t WHERE id = 6").unwrap();
            db.execute("INSERT INTO t VALUES (15, 'e', 'r', NULL, NULL, NULL, NULL)")
                .unwrap();
            model[0].g = Some("b");
            model[0].v = Some(1_000_000);
            model.retain(|r| r.id != 6);
            model.push(Rec {
                id: 15,
                g: Some("e"),
                h: Some("r"),
                v: None,
                big: None,
                ts: None,
                f: None,
            });
        }
        check_shape(&db, &model, phase, &spec);
    }
}

/// 每个聚合单独成形状; COUNT(*) 在最前 / 在最后; 分组列在中间
#[test]
fn text_group_by_pushdown_each_aggregate() {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    create(&db);
    let model = base_rows();
    insert(&db, &model);
    db.execute("CHECKPOINT").unwrap();

    for a in AGG_SQL.iter().skip(1) {
        check_shape(&db, &model, "single", &["g", "COUNT(*)", a]);
        check_shape(&db, &model, "single", &["COUNT(*)", a, "g"]);
        check_shape(&db, &model, "single", &[a, "g", "COUNT(*)"]);
        // 同一个聚合出现两次
        check_shape(&db, &model, "twice", &["g", a, "COUNT(*)", a]);
    }
    // 只有分组列与 COUNT(*)
    check_shape(&db, &model, "count-only", &["g", "COUNT(*)"]);
    check_shape(&db, &model, "count-only", &["COUNT(*)", "g"]);
    check_shape(&db, &model, "count-only", &["COUNT(*)"]);
}

/// 十万行以上走并行内核（按 morsel 分块、partial → merge）
#[test]
fn text_group_by_pushdown_parallel_kernel() {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    create(&db);
    let n = 101_000i64;
    let base = base_rows();
    let mut model: Vec<Rec> = Vec::with_capacity(n as usize);
    for id in 0..n {
        let b = &base[(id % 14) as usize];
        model.push(Rec {
            id,
            g: b.g,
            h: b.h,
            v: b.v,
            // 大整数只占少数几行: 每组的和留在 i64 范围内（溢出后的浮点结果取决于
            // 累加次序，不拿来逐位比较）
            big: Some(if id % 50 == 0 {
                BIG + id % 7
            } else {
                id % 1000
            }),
            // 极大浮点同理换成 NULL
            ts: b.ts,
            f: b.f.filter(|x| x.abs() < 1e100),
        });
    }
    for rows in model.chunks(2000) {
        insert(&db, rows);
    }
    let mut spec: Vec<&'static str> = vec!["g"];
    spec.extend(AGG_SQL);
    check_shape(&db, &model, "parallel", &spec);
    for a in [
        "SUM(big)", "MIN(v)", "MAX(v)", "SUM(v)", "COUNT(v)", "MIN(ts)", "SUM(f)",
    ] {
        check_shape(&db, &model, "parallel-single", &["g", "COUNT(*)", a]);
    }
}

/// 这条路径不认的形状让给后面的路径 —— 值与列名要对
#[test]
fn shapes_the_pushdown_declines() {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    create(&db);
    let model = base_rows();
    insert(&db, &model);

    // 别的列: 是组内某一行的值，不是分组键
    let (cols, got) = rows_of(&db, "SELECT g, h, COUNT(*) AS n FROM t GROUP BY g");
    assert_eq!(cols, vec!["g", "h", "n"]);
    for (k, rows) in groups(&model) {
        let row = got
            .iter()
            .find(|r| {
                same(
                    &r[0],
                    &k.map(|s| Value::text(s.to_string())).unwrap_or(Value::Null),
                )
            })
            .unwrap_or_else(|| panic!("group {k:?} missing: {:?}", show(&got)));
        let hs: Vec<Value> = rows
            .iter()
            .filter_map(|r| r.h.map(|s| Value::text(s.to_string())))
            .collect();
        // 组内没有非空值时是 NULL
        assert!(
            matches!(row[1], Value::Null) || hs.contains(&row[1]),
            "h of group {k:?} is {:?}, not one of {hs:?}",
            row[1]
        );
        assert_eq!(row[2], Value::Integer(rows.len() as i64));
    }
    // 标量函数不再输出 NULL
    let (cols, got) = rows_of(
        &db,
        "SELECT g, ABS(-1) AS x, COUNT(*) AS n FROM t GROUP BY g",
    );
    assert_eq!(cols, vec!["g", "x", "n"]);
    assert!(
        got.iter().all(|r| r[1] == Value::Integer(1)),
        "{:?}",
        show(&got)
    );
    let (cols, got) = rows_of(
        &db,
        "SELECT g, FIRST(v, id) AS fv, COUNT(*) AS n FROM t GROUP BY g",
    );
    assert_eq!(cols, vec!["g", "fv", "n"]);
    // FIRST(v, id): 组内 id 最小的行的 v
    for (k, rows) in groups(&model) {
        let mut sorted = rows.clone();
        sorted.sort_by_key(|r| r.id);
        let want = sorted[0].v.map(Value::Integer).unwrap_or(Value::Null);
        let row = got
            .iter()
            .find(|r| {
                same(
                    &r[0],
                    &k.map(|s| Value::text(s.to_string())).unwrap_or(Value::Null),
                )
            })
            .unwrap();
        assert_eq!(row[1], want, "FIRST(v, id) of group {k:?}");
    }
    // 不在 SELECT 里的分组键
    let (cols, got) = rows_of(&db, "SELECT COUNT(*) AS n FROM t GROUP BY g");
    assert_eq!(cols, vec!["n"]);
    assert_eq!(got.len(), groups(&model).len());
    let total: i64 = got
        .iter()
        .map(|r| match &r[0] {
            Value::Integer(x) => *x,
            _ => 0,
        })
        .sum();
    assert_eq!(total, model.len() as i64);
}
