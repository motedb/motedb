//! `ORDER BY <距离>`: 没有向量的行排在有向量的行后面
//!
//! 0.18.6 里只有一种写法做到这一点 —— 没有 WHERE、升序、带 LIMIT 的
//! `SELECT … FROM t ORDER BY emb <-> q LIMIT k`, 它走向量计划, 自己取近邻。其余写法
//! 都交给通用的排序: 按输出别名排（`ORDER BY d`）、不带 LIMIT、带 WHERE 过滤、多个
//! 排序键、降序、事务里、JOIN、派生表、CTE。通用排序把 `emb <-> q` 当普通
//! 表达式, 没有向量的行算出来是 NULL, 而 `ORDER BY` 的缺省规则是升序 NULL 在前 ——
//! 于是近邻查询返回的全是没有向量的行: 600 行里 60 行没有向量, `WHERE id > 500 ORDER
//! BY emb <-> q LIMIT 4` 返回 590（没有向量）、510、520、530, 而不是 501、502、503、504。
//! 几何距离（`pt <-> POINT3D(…)`）同样。
//!
//! 规则: 排序键是距离（`<->`、`<=>`、`ST_DISTANCE`）时, 没有向量（点）的行没有距离,
//! 升序、降序都排在所有有距离的行之后 —— 语句里显式写了 `NULLS FIRST` / `NULLS LAST`
//! 的照语句。`emb <-> q` 本身的值不变, 仍是 NULL。
//!
//! 认的是排序键本身: 直接写的距离表达式, 或者同一句 SELECT 里的别名 / 序号
//! （`SELECT emb <-> q AS d … ORDER BY d`）。距离先在派生表里算成列、外层再按列名排
//! （`SELECT … FROM (SELECT emb <-> q AS d …) x ORDER BY d`）, 或者 `UNION` 之后按输出
//! 列排的, 外层看到的只是一列普通的值, 不在此列。
//!
//! `<#>` 是内积本身（越大越近）, 不是距离, 不在此列: 它照 `ORDER BY` 的缺省规则。
//!
//! 每种写法在带 NULL 的表和没有 NULL 的表上各跑一遍: 结果的前段必须完全一样, 多出来
//! 的行只能是没有向量的行, 而且都在最后。有索引、没索引各一遍。
//!
//! `MOTE_VEC_INDEX_MIN_ROWS=1`: 默认门槛（20,000 行）之上带 LIMIT 的写法才走向量计划。

use motedb::types::Value;
use motedb::{Database, QueryResult};
use std::collections::BTreeSet;
use tempfile::TempDir;

const N: i64 = 600;

fn no_vector(i: i64) -> bool {
    i % 10 == 0
}

/// 第 `i` 行的向量: 4 个分量由 id 经 SplitMix64 派生, 散在 [-1, 1) 里。同一个 id 永远
/// 是同一个向量, 自己离自己是 0; 随机向量上图搜索找得到每一行（一条直线上的点不是:
/// 600 行里偶尔有一行拿自己的向量查不到）。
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

/// `t`（每 10 行一个没有向量的行）和 `r`（只有带向量的行, 向量相同）; `s` / `p` 是
/// 几何的同一对
fn setup(db: &Database) {
    for sql in [
        "CREATE TABLE t (id INT PRIMARY KEY, emb VECTOR(4))",
        "CREATE TABLE r (id INT PRIMARY KEY, emb VECTOR(4))",
        "CREATE TABLE s (id INT PRIMARY KEY, pt GEOMETRY)",
        "CREATE TABLE p (id INT PRIMARY KEY, pt GEOMETRY)",
    ] {
        db.execute(sql).unwrap();
    }
    let point = |i: i64| format!("POINT3D({}, {}, {})", i, i * 2, i * 3);
    let tables: [(&str, Vec<String>); 4] = [
        (
            "t",
            (0..N)
                .map(|i| {
                    if no_vector(i) {
                        format!("({i}, NULL)")
                    } else {
                        format!("({i}, '{}')", emb(i))
                    }
                })
                .collect(),
        ),
        (
            "r",
            (0..N)
                .filter(|i| !no_vector(*i))
                .map(|i| format!("({i}, '{}')", emb(i)))
                .collect(),
        ),
        (
            "s",
            (0..N)
                .map(|i| {
                    if no_vector(i) {
                        format!("({i}, NULL)")
                    } else {
                        format!("({i}, {})", point(i))
                    }
                })
                .collect(),
        ),
        (
            "p",
            (0..N)
                .filter(|i| !no_vector(*i))
                .map(|i| format!("({i}, {})", point(i)))
                .collect(),
        ),
    ];
    for (table, rows) in tables {
        for chunk in rows.chunks(100) {
            db.execute(&format!("INSERT INTO {table} VALUES {}", chunk.join(", ")))
                .unwrap();
        }
    }
}

fn first_column(db: &Database, sql: &str) -> Vec<i64> {
    match db.execute(sql).unwrap().materialize().unwrap() {
        QueryResult::Select { rows, .. } => rows
            .iter()
            .map(|r| match &r[0] {
                Value::Integer(i) => *i,
                other => panic!("not an id: {other:?}"),
            })
            .collect(),
        other => panic!("unexpected: {other:?}"),
    }
}

/// 一种写法: 在带 NULL 的表 (`null_table`) 和不带 NULL 的表 (`plain_table`) 上各一句
struct Form {
    name: &'static str,
    null_table: &'static str,
    plain_table: &'static str,
    sql: &'static str,
}

fn forms() -> Vec<Form> {
    let v = |name, sql| Form {
        name,
        null_table: "t",
        plain_table: "r",
        sql,
    };
    vec![
        v(
            "no WHERE, LIMIT (the vector plan)",
            "SELECT id FROM {t} ORDER BY emb <-> '{q}' LIMIT 5",
        ),
        v(
            "no LIMIT",
            "SELECT id FROM {t} ORDER BY emb <-> '{q}'",
        ),
        v(
            "alias key",
            "SELECT id, emb <-> '{q}' AS d FROM {t} ORDER BY d LIMIT 5",
        ),
        v(
            "WHERE filter",
            "SELECT id FROM {t} WHERE id > 500 ORDER BY emb <-> '{q}' LIMIT 5",
        ),
        v(
            "WHERE filter, no LIMIT",
            "SELECT id FROM {t} WHERE id > 500 ORDER BY emb <-> '{q}'",
        ),
        v(
            "second sort key",
            "SELECT id FROM {t} ORDER BY id % 2, emb <-> '{q}' LIMIT 5",
        ),
        v(
            "LIMIT past the rows with vectors",
            "SELECT id FROM {t} ORDER BY emb <-> '{q}' LIMIT 700",
        ),
        v(
            "descending",
            "SELECT id FROM {t} ORDER BY emb <-> '{q}' DESC LIMIT 5",
        ),
        v(
            "cosine distance",
            "SELECT id FROM {t} WHERE id > 500 ORDER BY emb <=> '{q}' LIMIT 5",
        ),
        v(
            "derived table",
            "SELECT id FROM (SELECT id, emb FROM {t} WHERE id > 500) x ORDER BY emb <-> '{q}' LIMIT 5",
        ),
        v(
            "CTE",
            "WITH c AS (SELECT id, emb FROM {t} WHERE id > 500) SELECT id FROM c ORDER BY emb <-> '{q}' LIMIT 5",
        ),
        Form {
            name: "geometry distance",
            null_table: "s",
            plain_table: "p",
            sql: "SELECT id FROM {t} WHERE id > 500 ORDER BY pt <-> POINT3D(1, 2, 3) LIMIT 5",
        },
    ]
}

/// 带 NULL 的表上的结果 = 不带 NULL 的表上的结果, 后面跟着没有向量的行（都在最后）。
/// 两张表的 LIMIT 相同, 所以共同前缀取到两边较短的那个为止。
fn check(db: &Database, form: &Form) {
    let sql = |table: &str| form.sql.replace("{t}", table).replace("{q}", &emb(1));
    let with_null = first_column(db, &sql(form.null_table));
    let without_null = first_column(db, &sql(form.plain_table));
    let plain_len = without_null.len();
    // 没带 NULL 的表全量时有 540 行; 少了就是被 LIMIT 截的
    let plain_total = (0..N).filter(|i| !no_vector(*i)).count();
    assert!(
        plain_len <= plain_total,
        "{}: the plain table has at most {plain_total} rows",
        form.name
    );
    let shared = with_null.len().min(plain_len);
    assert_eq!(
        &with_null[..shared],
        &without_null[..shared],
        "{}: rows without a vector came before rows with one",
        form.name
    );
    let tail: BTreeSet<i64> = with_null[plain_len..].iter().copied().collect();
    let allowed: BTreeSet<i64> = (0..N).filter(|i| no_vector(*i)).collect();
    assert!(
        tail.is_subset(&allowed),
        "{}: unexpected rows after the ones the plain table returns: {tail:?}",
        form.name
    );
}

fn open(indexed: bool) -> (Database, TempDir) {
    std::env::set_var("MOTE_VEC_INDEX_MIN_ROWS", "1");
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path().join(if indexed { "i.mote" } else { "p.mote" })).unwrap();
    setup(&db);
    if indexed {
        db.execute("CREATE VECTOR INDEX ti ON t (emb)").unwrap();
        db.execute("CREATE VECTOR INDEX ri ON r (emb)").unwrap();
        db.execute("CREATE SPATIAL INDEX si ON s (pt)").unwrap();
        db.execute("CREATE SPATIAL INDEX pi ON p (pt)").unwrap();
    }
    assert_eq!(
        first_column(&db, "SELECT id FROM t WHERE emb IS NULL").len(),
        (0..N).filter(|i| no_vector(*i)).count()
    );
    (db, dir)
}

fn check_all(db: &Database) {
    for form in forms() {
        check(db, &form);
    }
}

#[test]
fn rows_without_a_vector_sort_last_without_an_index() {
    let (db, _dir) = open(false);
    check_all(&db);
}

#[test]
fn rows_without_a_vector_sort_last_with_an_index() {
    let (db, _dir) = open(true);
    check_all(&db);
}

#[test]
fn rows_without_a_vector_sort_last_in_a_transaction() {
    let (db, _dir) = open(true);
    check_all(&db);
    db.execute("BEGIN").unwrap();
    check_all(&db);
    // 事务里自己的写入: 新的带向量的行（向量就是查询向量, 距离 0）排最前, 新的不带
    // 向量的行排在最后
    let q = emb(1);
    db.execute(&format!("INSERT INTO t VALUES (9000, '{q}'), (9001, NULL)"))
        .unwrap();
    for sql in [
        format!("SELECT id FROM t WHERE id > 500 ORDER BY emb <-> '{q}' LIMIT 6"),
        format!("SELECT id, emb <-> '{q}' AS d FROM t WHERE id > 500 ORDER BY d LIMIT 6"),
    ] {
        let got = first_column(&db, &sql);
        assert_eq!(got.first(), Some(&9000), "{sql}");
        assert_eq!(got.len(), 6, "{sql}");
        assert!(
            got[1..].iter().all(|id| !no_vector(*id)),
            "{sql}: a row without a vector came before rows with one: {got:?}"
        );
    }
    db.execute("ROLLBACK").unwrap();
}

#[test]
fn rows_without_a_vector_sort_last_in_a_join() {
    let (db, _dir) = open(true);
    let q = emb(1);
    db.execute("CREATE TABLE g (id INT PRIMARY KEY, note TEXT)")
        .unwrap();
    let values: Vec<String> = (0..N).map(|i| format!("({i}, 'n{i}')")).collect();
    for chunk in values.chunks(100) {
        db.execute(&format!("INSERT INTO g VALUES {}", chunk.join(", ")))
            .unwrap();
    }
    db.execute("CREATE TABLE h (id INT PRIMARY KEY, note TEXT)")
        .unwrap();
    // 没有 NULL 的表（r）上三种写法给出的 5 行
    let want: Vec<Vec<i64>> = [
        format!("SELECT a.id FROM r a JOIN g ON g.id = a.id WHERE a.id > 500 ORDER BY a.emb <-> '{q}' LIMIT 5"),
        format!("SELECT g.id FROM g JOIN r a ON g.id = a.id WHERE g.id > 500 ORDER BY a.emb <-> '{q}' LIMIT 5"),
        format!("SELECT a.id FROM r a LEFT JOIN h ON h.id = a.id WHERE a.id > 500 ORDER BY a.emb <-> '{q}' LIMIT 5"),
    ]
    .iter()
    .map(|sql| first_column(&db, sql))
    .collect();
    for (sql, want) in [
        format!("SELECT a.id FROM t a JOIN g ON g.id = a.id WHERE a.id > 500 ORDER BY a.emb <-> '{q}' LIMIT 5"),
        format!("SELECT g.id FROM g JOIN t a ON g.id = a.id WHERE g.id > 500 ORDER BY a.emb <-> '{q}' LIMIT 5"),
        format!("SELECT a.id FROM t a LEFT JOIN h ON h.id = a.id WHERE a.id > 500 ORDER BY a.emb <-> '{q}' LIMIT 5"),
    ]
    .into_iter()
    .zip(want)
    {
        let got = first_column(&db, &sql);
        assert_eq!(
            got, want,
            "{sql}: rows without a vector came before rows with one"
        );
    }
}

#[test]
fn explicit_nulls_first_is_the_statements_choice() {
    let (db, _dir) = open(true);
    let q = emb(1);
    let got = first_column(
        &db,
        &format!("SELECT id FROM t WHERE id > 500 ORDER BY emb <-> '{q}' NULLS FIRST LIMIT 3"),
    );
    assert_eq!(got.len(), 3);
    assert!(
        got.iter().all(|id| no_vector(*id) && *id > 500),
        "NULLS FIRST: {got:?}"
    );
    // 没有 NULL 的表上同一个查询的前 5 行
    let want = first_column(
        &db,
        &format!("SELECT id FROM r WHERE id > 500 ORDER BY emb <-> '{q}' LIMIT 5"),
    );
    let got = first_column(
        &db,
        &format!("SELECT id FROM t WHERE id > 500 ORDER BY emb <-> '{q}' NULLS LAST LIMIT 610"),
    );
    assert_eq!(&got[..5], &want[..]);
    assert!(got[95..].iter().all(|id| no_vector(*id)));
}

#[test]
fn inner_product_keeps_the_default_null_placement() {
    let (db, _dir) = open(true);
    let q = emb(1);
    // `<#>` 是内积本身: 升序 NULL 在前, 降序 NULL 在后 —— 与别的表达式一样
    let ascending = first_column(
        &db,
        &format!("SELECT id FROM t ORDER BY emb <#> '{q}' LIMIT 2"),
    );
    assert_eq!(ascending.len(), 2);
    assert!(
        ascending.iter().all(|id| no_vector(*id)),
        "ascending: {ascending:?}"
    );
    // 没有 NULL 的表上同一个查询的前 5 行
    let want = first_column(
        &db,
        &format!("SELECT id FROM r ORDER BY emb <#> '{q}' DESC LIMIT 5"),
    );
    let got = first_column(
        &db,
        &format!("SELECT id FROM t ORDER BY emb <#> '{q}' DESC LIMIT 700"),
    );
    assert_eq!(&got[..5], &want[..]);
    assert!(got[540..].iter().all(|id| no_vector(*id)));
}

#[test]
fn the_distance_itself_is_still_null() {
    let (db, _dir) = open(false);
    let q = emb(1);
    let rows = match db
        .execute(&format!(
            "SELECT id, emb <-> '{q}' AS d FROM t ORDER BY id LIMIT 1"
        ))
        .unwrap()
        .materialize()
        .unwrap()
    {
        QueryResult::Select { rows, .. } => rows,
        other => panic!("unexpected: {other:?}"),
    };
    assert_eq!(
        rows[0][1],
        Value::Null,
        "a row without a vector has no distance"
    );
    assert_eq!(
        first_column(
            &db,
            &format!("SELECT id FROM t WHERE emb <-> '{q}' IS NULL")
        ),
        (0..N).filter(|i| no_vector(*i)).collect::<Vec<_>>()
    );
    // 过滤条件里还是三值逻辑: 没有距离的行既不满足 `< 5`, 也不满足它的否定
    for sql in [
        format!("SELECT id FROM t WHERE emb <-> '{q}' < 5"),
        format!("SELECT id FROM t WHERE NOT (emb <-> '{q}' < 5)"),
    ] {
        let got = first_column(&db, &sql);
        assert!(
            got.iter().all(|id| !no_vector(*id)),
            "{sql}: a row without a vector matched"
        );
    }
}
