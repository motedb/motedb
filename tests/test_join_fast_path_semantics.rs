//! 两表 INNER JOIN 快路径（`try_positional_inner_join` → `finalize_join_result`）
//! 的子句语义：这条路径自己实现 WHERE / 投影 / ORDER BY / DISTINCT / 分页，不经
//! 通用路径的收尾逻辑。此前它只认"合并行里唯一命中的列名"这一种 ORDER BY 键：
//!
//! * `DISTINCT` 整个子句被丢掉 —— `SELECT DISTINCT t.g, u.g FROM t JOIN u …`
//!   返回全部 join 行；
//! * `LIMIT n OFFSET m` 凑够 n 行就早停，分页后只剩 n - m 行；
//! * `ORDER BY a.v + b.w`、`ORDER BY 2` 这类键被静默跳过，结果根本不排序；
//! * 显式 `NULLS FIRST/LAST` 被忽略；
//! * 别名与表列同名时按表列排（`SELECT b.w AS v … ORDER BY v` 排的是 a.v）；
//! * `WHERE EXISTS (…)` / 标量子查询按位置求值失败后被当成"不匹配"；
//! * `LATEST BY` 被丢掉。
//!
//! 每个用例的结果都由测试里按同一份数据算出来的期望值对比（Rust 侧手写 join）。
//! 哈希路径（连接列不是主键）和主键点查路径（右表连接列是主键）都要走到。
#![allow(clippy::type_complexity, clippy::too_many_arguments)]

use motedb::types::Value;
use motedb::Database;
use tempfile::TempDir;

const NA: i64 = 12;
const NB: i64 = 9;

/// `a`: id, k = id % 4, v = id * 10
fn a_row(id: i64) -> (i64, i64, i64) {
    (id, id % 4, id * 10)
}
/// `b`: id, k = id % 3, w = id
fn b_row(id: i64) -> (i64, i64, i64) {
    (id, id % 3, id)
}

fn s(v: &Value) -> String {
    match v {
        Value::Null => "NULL".to_string(),
        Value::Integer(i) => i.to_string(),
        Value::Float(f) => format!("{f}"),
        Value::Text(t) => t.to_string(),
        other => format!("{other:?}"),
    }
}

/// 查询结果按 `"v1|v2|…"` 一行一个字符串返回，方便与手写期望值比较。
fn rows_of(db: &Database, sql: &str) -> Vec<String> {
    let r = db
        .execute(sql)
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .materialize()
        .unwrap_or_else(|e| panic!("{sql}: materialize: {e}"));
    let (_, rows) = r.select_rows().unwrap();
    rows.iter()
        .map(|r| r.iter().map(s).collect::<Vec<_>>().join("|"))
        .collect()
}

fn cols_of(db: &Database, sql: &str) -> Vec<String> {
    let r = db
        .execute(sql)
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .materialize()
        .unwrap_or_else(|e| panic!("{sql}: materialize: {e}"));
    let (cols, _) = r.select_rows().unwrap();
    cols.iter()
        .map(|c| c.rsplit('.').next().unwrap_or(c).to_string())
        .collect()
}

fn setup() -> (Database, TempDir) {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    db.execute("CREATE TABLE a (id INT PRIMARY KEY, k INT, v INT)")
        .unwrap();
    db.execute("CREATE TABLE b (id INT PRIMARY KEY, k INT, w INT)")
        .unwrap();
    db.execute("CREATE TABLE c (id INT PRIMARY KEY, k INT, v INT)")
        .unwrap();
    for id in 0..NA {
        let (_, k, v) = a_row(id);
        db.execute(&format!("INSERT INTO a VALUES ({id}, {k}, {v})"))
            .unwrap();
    }
    for id in 0..NB {
        let (_, k, w) = b_row(id);
        db.execute(&format!("INSERT INTO b VALUES ({id}, {k}, {w})"))
            .unwrap();
    }
    // c.k 带 NULL：k = 1, NULL, 0, 1, NULL, 2；v = 5 … 0
    let ck: [Option<i64>; 6] = [Some(1), None, Some(0), Some(1), None, Some(2)];
    for id in 0..6i64 {
        let k = ck[id as usize]
            .map(|k| k.to_string())
            .unwrap_or_else(|| "NULL".into());
        db.execute(&format!("INSERT INTO c VALUES ({id}, {k}, {})", 5 - id))
            .unwrap();
    }
    (db, dir)
}

#[test]
fn distinct_is_applied_on_the_join_result() {
    let (db, _dir) = setup();
    // 连接列不是主键 → 哈希路径；两表的 k 都有重复，join 行是 27 行（k = 0/1/2 各 3×3）
    let pairs: Vec<((i64, i64, i64), (i64, i64, i64))> = (0..NA)
        .map(a_row)
        .flat_map(|x| {
            (0..NB)
                .map(b_row)
                .filter(move |y| x.1 == y.1)
                .map(move |y| (x, y))
        })
        .collect();
    let mut expected: Vec<String> = Vec::new();
    for (x, y) in &pairs {
        let k = format!("{}|{}", x.1, y.1);
        if !expected.contains(&k) {
            expected.push(k);
        }
    }
    assert_eq!(
        expected.len(),
        3,
        "oracle: a.k == b.k only gives (0,0),(1,1),(2,2)"
    );
    assert_eq!(pairs.len(), 27, "oracle: k = 0/1/2 各 3 × 3 行");
    let sql = "SELECT DISTINCT a.k, b.k FROM a JOIN b ON a.k = b.k";
    assert_eq!(rows_of(&db, sql), expected, "{sql}");

    // SELECT 列表里的表达式 + DISTINCT
    let mut expected_expr: Vec<String> = Vec::new();
    for (x, y) in &pairs {
        let k = format!("{}|{}", x.2 % 20, y.1);
        if !expected_expr.contains(&k) {
            expected_expr.push(k);
        }
    }
    let sql = "SELECT DISTINCT a.v % 20, b.k FROM a JOIN b ON a.k = b.k";
    assert_eq!(rows_of(&db, sql), expected_expr, "{sql}");

    // DISTINCT + LIMIT：早停必须在去重之后 —— 凑够 LIMIT 行就停的话
    // `LIMIT 3` 拿到的是三个重复的 0
    let sql = "SELECT DISTINCT a.k FROM a JOIN b ON a.k = b.k LIMIT 3";
    assert_eq!(rows_of(&db, sql), vec!["0", "1", "2"], "{sql}");

    // DISTINCT + ORDER BY + LIMIT
    let sql = "SELECT DISTINCT a.k, b.k FROM a JOIN b ON a.k = b.k ORDER BY a.k DESC, b.k LIMIT 3";
    assert_eq!(rows_of(&db, sql), vec!["2|2", "1|1", "0|0"], "{sql}");
    // DISTINCT + ORDER BY 没选的列（去重后每组取排序里的第一行，顺序确定）
    let sql = "SELECT DISTINCT a.k FROM a JOIN b ON a.k = b.k ORDER BY b.k DESC, a.k";
    assert_eq!(rows_of(&db, sql), vec!["2", "1", "0"], "{sql}");

    // DISTINCT + WHERE
    let sql = "SELECT DISTINCT a.k FROM a JOIN b ON a.k = b.k WHERE b.w > 3";
    assert_eq!(rows_of(&db, sql), vec!["0", "1", "2"], "{sql}");

    // 右表连接列是主键 → 主键点查路径。id 对 id 没有重复，但 v % 3 有
    let sql = "SELECT DISTINCT a.id, b.id FROM a JOIN b ON b.id = a.id";
    assert_eq!(
        rows_of(&db, sql),
        (0..NB).map(|i| format!("{i}|{i}")).collect::<Vec<_>>(),
        "{sql}"
    );
    let sql = "SELECT DISTINCT a.v % 3 FROM a JOIN b ON b.id = a.id";
    assert_eq!(rows_of(&db, sql), vec!["0", "1", "2"], "{sql}");
    let sql = "SELECT DISTINCT a.v % 3, b.w % 2 FROM a JOIN b ON b.id = a.id ORDER BY 1, 2 LIMIT 4";
    assert_eq!(rows_of(&db, sql), vec!["0|0", "0|1", "1|0", "1|1"], "{sql}");

    // 自连接
    let sql = "SELECT DISTINCT x.k, y.k FROM a x JOIN a y ON x.k = y.k";
    assert_eq!(rows_of(&db, sql), vec!["0|0", "1|1", "2|2", "3|3"], "{sql}");
    let sql = "SELECT DISTINCT x.k, y.v FROM a x JOIN a y ON y.id = x.id";
    assert_eq!(
        rows_of(&db, sql),
        (0..NA)
            .map(|i| format!("{}|{}", i % 4, i * 10))
            .collect::<Vec<_>>(),
        "{sql}"
    );
}

#[test]
fn limit_with_offset_keeps_offset_plus_limit_join_rows() {
    let (db, _dir) = setup();
    // 哈希路径：不排序时的行序 = 左表行序 × 每个左行的匹配右行行序
    let jk: Vec<String> = (0..NA)
        .map(a_row)
        .flat_map(|x| {
            (0..NB)
                .map(b_row)
                .filter(move |y| x.1 == y.1)
                .map(move |y| format!("{}|{}", x.0, y.0))
        })
        .collect();
    assert_eq!(jk.len(), 27);
    for (sql, expected) in [
        (
            "SELECT a.id, b.id FROM a JOIN b ON a.k = b.k LIMIT 5 OFFSET 3",
            jk.iter().skip(3).take(5).cloned().collect::<Vec<_>>(),
        ),
        // 只带 OFFSET
        (
            "SELECT a.id, b.id FROM a JOIN b ON a.k = b.k OFFSET 30",
            jk.iter().skip(30).cloned().collect::<Vec<_>>(),
        ),
        // DISTINCT 的去重之后才是 OFFSET / LIMIT
        (
            "SELECT DISTINCT a.k FROM a JOIN b ON a.k = b.k LIMIT 2 OFFSET 1",
            vec!["1".to_string(), "2".to_string()],
        ),
    ] {
        assert_eq!(rows_of(&db, sql), expected, "{sql}");
    }
    // 主键点查路径
    let jid: Vec<String> = (0..NB).map(|i| format!("{i}|{i}")).collect();
    let sql = "SELECT a.id, b.id FROM a JOIN b ON b.id = a.id LIMIT 5 OFFSET 3";
    assert_eq!(
        rows_of(&db, sql),
        jid.iter().skip(3).take(5).cloned().collect::<Vec<_>>(),
        "{sql}"
    );
    let sql = "SELECT a.id, b.id FROM a JOIN b ON b.id = a.id LIMIT 5 OFFSET 7";
    assert_eq!(
        rows_of(&db, sql),
        vec!["7|7".to_string(), "8|8".to_string()],
        "{sql}"
    );
    // 纯 LIMIT 早停仍然成立（不多不少）
    let sql = "SELECT a.id, b.id FROM a JOIN b ON a.k = b.k LIMIT 5";
    assert_eq!(
        rows_of(&db, sql),
        jk.iter().take(5).cloned().collect::<Vec<_>>(),
        "{sql}"
    );
}

#[test]
fn order_by_expressions_and_ordinals_sort_the_join_result() {
    let (db, _dir) = setup();
    // 主键点查路径：join 行 = (a_i, b_i)，i < 9
    let mut sums: Vec<i64> = (0..NB).map(|i| i * 10 + i).collect();
    sums.sort_unstable_by(|x, y| y.cmp(x));
    let top3: Vec<String> = sums.iter().take(3).map(|v| v.to_string()).collect();
    assert_eq!(top3, vec!["88", "77", "66"]);
    for sql in [
        "SELECT a.v + b.w AS s FROM a JOIN b ON b.id = a.id ORDER BY a.v + b.w DESC LIMIT 3",
        "SELECT a.v + b.w FROM a JOIN b ON b.id = a.id ORDER BY a.v + b.w DESC LIMIT 3",
        // 键与 SELECT 里的表达式写法不同
        "SELECT a.v + b.w AS s FROM a JOIN b ON b.id = a.id ORDER BY b.w + a.v DESC LIMIT 3",
    ] {
        assert_eq!(rows_of(&db, sql), top3, "{sql}");
    }
    // 序号
    let sql = "SELECT a.v + b.w AS s FROM a JOIN b ON b.id = a.id ORDER BY 1 DESC LIMIT 3";
    assert_eq!(rows_of(&db, sql), top3, "{sql}");
    let sql = "SELECT a.v + b.w AS s, a.id FROM a JOIN b ON b.id = a.id ORDER BY 2 DESC LIMIT 2";
    assert_eq!(rows_of(&db, sql), vec!["88|8", "77|7"], "{sql}");

    // 哈希路径：没选的列做键 + 表达式键 + 序号混合
    let pairs: Vec<((i64, i64, i64), (i64, i64, i64))> = (0..NA)
        .map(a_row)
        .flat_map(|x| {
            (0..NB)
                .map(b_row)
                .filter(move |y| x.1 == y.1)
                .map(move |y| (x, y))
        })
        .collect();
    let mut e: Vec<(i64, i64, i64, i64)> =
        pairs.iter().map(|(x, y)| (y.2, x.0, y.0, x.1)).collect();
    e.sort_by(|p, q| q.0.cmp(&p.0).then(p.1.cmp(&q.1)).then(p.2.cmp(&q.2)));
    let expected: Vec<String> = e
        .iter()
        .take(4)
        .map(|p| format!("{}|{}", p.3, p.0))
        .collect();
    let sql = "SELECT a.k, b.w FROM a JOIN b ON a.k = b.k ORDER BY b.w DESC, a.id, b.id LIMIT 4";
    assert_eq!(rows_of(&db, sql), expected, "{sql}");

    let mut e: Vec<(i64, i64, i64, i64)> =
        pairs.iter().map(|(x, y)| (y.1, x.1, x.0, y.0)).collect();
    e.sort_by(|p, q| {
        q.0.cmp(&p.0)
            .then(p.1.cmp(&q.1))
            .then(p.2.cmp(&q.2))
            .then(p.3.cmp(&q.3))
    });
    let expected: Vec<String> = e
        .iter()
        .take(4)
        .map(|p| format!("{}|{}", p.1, p.0))
        .collect();
    let sql = "SELECT a.k, b.k FROM a JOIN b ON a.k = b.k ORDER BY 2 DESC, 1 LIMIT 4";
    assert_eq!(rows_of(&db, sql), expected, "{sql}");

    let mut e: Vec<(i64, i64, i64)> = pairs.iter().map(|(x, y)| (x.2 + y.2, x.0, y.0)).collect();
    e.sort_by(|p, q| q.0.cmp(&p.0).then(p.1.cmp(&q.1)).then(p.2.cmp(&q.2)));
    let expected: Vec<String> = e.iter().take(5).map(|p| p.0.to_string()).collect();
    let sql = "SELECT a.v + b.w FROM a JOIN b ON a.k = b.k ORDER BY a.v + b.w DESC LIMIT 5";
    assert_eq!(rows_of(&db, sql), expected, "{sql}");

    // SELECT *（整体）+ 序号
    assert_eq!(
        rows_of(
            &db,
            "SELECT * FROM a JOIN b ON b.id = a.id ORDER BY 1 DESC, 3 LIMIT 2"
        ),
        vec!["8|0|80|8|2|8", "7|3|70|7|1|7"],
    );
}

#[test]
fn order_by_alias_wins_over_same_named_table_column() {
    let (db, _dir) = setup();
    // `v` 既是 b.w 的别名，又是 a 的列：按输出列（b.w）排
    let sql = "SELECT b.w AS v, a.k FROM a JOIN b ON a.k = b.k ORDER BY v, a.id, b.id LIMIT 5";
    assert_eq!(
        rows_of(&db, sql),
        vec!["0|0", "0|0", "0|0", "1|1", "1|1"],
        "{sql}"
    );
    // 别名降序 + LIMIT
    let sql = "SELECT a.v AS x, b.w FROM a JOIN b ON b.id = a.id ORDER BY x DESC LIMIT 3";
    assert_eq!(rows_of(&db, sql), vec!["80|8", "70|7", "60|6"], "{sql}");
    // 别名指向 SELECT 里的表达式
    let sql = "SELECT a.v + b.w AS s FROM a JOIN b ON b.id = a.id ORDER BY s DESC LIMIT 3";
    assert_eq!(rows_of(&db, sql), vec!["88", "77", "66"], "{sql}");
    // 限定名指向没选的列
    let sql = "SELECT a.v FROM a JOIN b ON b.id = a.id WHERE b.w % 2 = 0 ORDER BY a.v DESC LIMIT 2";
    assert_eq!(rows_of(&db, sql), vec!["80", "60"], "{sql}");
}

#[test]
fn explicit_nulls_first_last_is_honored() {
    let (db, _dir) = setup();
    // c.v = b.w：c0↔b5, c1↔b4, c2↔b3, c3↔b2, c4↔b1, c5↔b0；c1 / c4 的 k 是 NULL
    assert_eq!(
        rows_of(&db, "SELECT c.id FROM c JOIN b ON c.v = b.w ORDER BY c.id").len(),
        6
    );
    for (sql, expected) in [
        (
            "SELECT c.id, c.k FROM c JOIN b ON c.v = b.w ORDER BY c.k NULLS LAST, c.id",
            vec!["2|0", "0|1", "3|1", "5|2", "1|NULL", "4|NULL"],
        ),
        (
            "SELECT c.id, c.k FROM c JOIN b ON c.v = b.w ORDER BY c.k NULLS FIRST, c.id",
            vec!["1|NULL", "4|NULL", "2|0", "0|1", "3|1", "5|2"],
        ),
        (
            "SELECT c.id, c.k FROM c JOIN b ON c.v = b.w ORDER BY c.k DESC NULLS LAST, c.id",
            vec!["5|2", "0|1", "3|1", "2|0", "1|NULL", "4|NULL"],
        ),
        (
            "SELECT c.id, c.k FROM c JOIN b ON c.v = b.w ORDER BY c.k DESC NULLS FIRST, c.id",
            vec!["1|NULL", "4|NULL", "5|2", "0|1", "3|1", "2|0"],
        ),
        // 缺省：升序 NULL 在前、降序 NULL 在后
        (
            "SELECT c.id, c.k FROM c JOIN b ON c.v = b.w ORDER BY c.k, c.id",
            vec!["1|NULL", "4|NULL", "2|0", "0|1", "3|1", "5|2"],
        ),
        (
            "SELECT c.id, c.k FROM c JOIN b ON c.v = b.w ORDER BY c.k DESC, c.id",
            vec!["5|2", "0|1", "3|1", "2|0", "1|NULL", "4|NULL"],
        ),
        // 哈希路径 + 别名 + NULLS LAST + LIMIT：LIMIT 取的是排好序之后的两行
        (
            "SELECT c.k AS kk FROM c JOIN b ON c.v = b.w ORDER BY c.k NULLS LAST, c.id LIMIT 2",
            vec!["0", "1"],
        ),
        (
            "SELECT c.k AS kk FROM c JOIN b ON c.v = b.w ORDER BY c.k NULLS FIRST, c.id LIMIT 2",
            vec!["NULL", "NULL"],
        ),
    ] {
        let expected: Vec<String> = expected.iter().map(|s| s.to_string()).collect();
        assert_eq!(rows_of(&db, sql), expected, "{sql}");
    }
}

#[test]
fn where_subqueries_evaluate_instead_of_matching_nothing() {
    let (db, _dir) = setup();
    let ids: Vec<String> = (0..6).map(|i| i.to_string()).collect();
    for sql in [
        "SELECT a.id FROM a JOIN b ON b.id = a.id WHERE EXISTS (SELECT 1 FROM c WHERE c.id = a.id) ORDER BY a.id",
        "SELECT a.id FROM a JOIN b ON b.id = a.id WHERE a.id IN (SELECT id FROM c) ORDER BY a.id",
    ] {
        assert_eq!(rows_of(&db, sql), ids, "{sql}");
    }
    let sql = "SELECT a.id FROM a JOIN b ON b.id = a.id WHERE NOT EXISTS (SELECT 1 FROM c WHERE c.id = a.id) ORDER BY a.id";
    assert_eq!(rows_of(&db, sql), vec!["6", "7", "8"], "{sql}");
    // 标量子查询
    let sql =
        "SELECT a.id FROM a JOIN b ON b.id = a.id WHERE a.v < (SELECT MAX(v) FROM c) ORDER BY a.id";
    assert_eq!(rows_of(&db, sql), vec!["0"], "{sql}");
    // SELECT 列表里的标量子查询
    let sql = "SELECT a.id, (SELECT MAX(v) FROM c) AS m FROM a JOIN b ON b.id = a.id ORDER BY a.id LIMIT 2";
    assert_eq!(rows_of(&db, sql), vec!["0|5", "1|5"], "{sql}");
    // 哈希路径同样
    let sql = "SELECT a.id FROM a JOIN b ON a.k = b.k WHERE EXISTS (SELECT 1 FROM c WHERE c.id = a.id) ORDER BY a.id, b.id LIMIT 3";
    assert_eq!(rows_of(&db, sql), vec!["0", "0", "0"], "{sql}");
}

#[test]
fn latest_by_on_a_join_is_not_dropped() {
    let (db, _dir) = setup();
    // 每个 a.k 只留最新的一行（a8 / a9 / a10）
    let sql = "SELECT a.id, a.k FROM a JOIN b ON a.k = b.k LATEST BY a.k";
    let rows = rows_of(&db, sql);
    assert_eq!(rows.len(), 3, "{sql}: {rows:?}");
    let mut ids: Vec<&str> = rows.iter().map(|r| r.split('|').next().unwrap()).collect();
    ids.sort_unstable();
    assert_eq!(ids, vec!["10", "8", "9"], "{sql}: {rows:?}");
}

#[test]
fn output_columns_keep_the_join_convention() {
    let (db, _dir) = setup();
    // JOIN 的约定：列按裸名输出，不带表前缀；`a.*` 展开成 a 的列
    assert_eq!(
        cols_of(&db, "SELECT a.id, b.id FROM a JOIN b ON b.id = a.id"),
        vec!["id", "id"]
    );
    assert_eq!(
        cols_of(&db, "SELECT * FROM a JOIN b ON b.id = a.id"),
        vec!["id", "k", "v", "id", "k", "w"]
    );
    assert_eq!(
        rows_of(
            &db,
            "SELECT a.*, b.w FROM a JOIN b ON b.id = a.id ORDER BY a.id LIMIT 2"
        ),
        vec!["0|0|0|0", "1|1|10|1"]
    );
    assert_eq!(
        rows_of(
            &db,
            "SELECT b.w, a.* FROM a JOIN b ON b.id = a.id ORDER BY a.id LIMIT 2"
        ),
        vec!["0|0|0|0", "1|1|1|10"]
    );
    // DISTINCT 之后列名不变
    assert_eq!(
        cols_of(
            &db,
            "SELECT DISTINCT a.k AS kk, b.w FROM a JOIN b ON a.k = b.k"
        ),
        vec!["kk", "w"]
    );
}

#[test]
fn where_and_projection_still_work_on_both_paths() {
    let (db, _dir) = setup();
    // 哈希路径：单表谓词下推 + join 后的跨表谓词
    let sql = "SELECT a.id, b.id FROM a JOIN b ON a.k = b.k WHERE a.v > 40 AND b.w > 3 ORDER BY a.id, b.id";
    let mut expected = Vec::new();
    for x in (0..NA).map(a_row).filter(|x| x.2 > 40) {
        for y in (0..NB).map(b_row).filter(|y| y.2 > 3) {
            if x.1 == y.1 {
                expected.push(format!("{}|{}", x.0, y.0));
            }
        }
    }
    assert!(!expected.is_empty());
    assert_eq!(rows_of(&db, sql), expected, "{sql}");
    // 跨表谓词（无法下推到单侧）
    let sql =
        "SELECT a.id, b.id FROM a JOIN b ON a.k = b.k WHERE a.v < b.w * 10 ORDER BY a.id, b.id";
    let mut expected = Vec::new();
    for x in (0..NA).map(a_row) {
        for y in (0..NB).map(b_row) {
            if x.1 == y.1 && x.2 < y.2 * 10 {
                expected.push(format!("{}|{}", x.0, y.0));
            }
        }
    }
    assert_eq!(rows_of(&db, sql), expected, "{sql}");
    // SELECT 里的表达式引用两张表
    let sql = "SELECT a.v + b.w, a.k * b.k FROM a JOIN b ON b.id = a.id ORDER BY a.id LIMIT 3";
    assert_eq!(rows_of(&db, sql), vec!["0|0", "11|1", "22|4"], "{sql}");
    // 没有匹配行
    assert!(rows_of(
        &db,
        "SELECT a.id FROM a JOIN b ON b.id = a.id WHERE b.w > 100"
    )
    .is_empty());
}
