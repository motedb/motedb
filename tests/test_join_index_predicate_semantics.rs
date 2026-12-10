//! JOIN 里带"近邻 / 全文命中是哪些行"这类索引谓词（`KNN_SEARCH`、`ST_KNN_3D`、`MATCH`）
//! 的查询返回 0 行。**默认配置下即可复现**，向量化执行器开 / 关都一样，已发布的
//! 0.18.6 上同样复现（有没有索引都一样; 事务里、事务外都一样）。
//!
//! * `KNN_SEARCH` / `ST_KNN_3D` 只能按行号查索引求值。JOIN 的快路径按位置求值，求值器
//!   对它们只会报错 —— 被当成"不匹配"。`SELECT … FROM v JOIN g … WHERE
//!   KNN_SEARCH(v.emb, …)` 是 0 行，`COUNT(*)` 是 0。
//! * 通用 JOIN 路径把两侧的行并成一行，不带限定的 `__row_id__` / `__table__` 是右侧
//!   的: `MATCH(d.body, …)` 拿右表的表名和行号去查全文索引，列名还带着限定（索引按
//!   裸列名登记）—— 同样是 0 行; ON 写成 `右表.列 = 左表.列` 时 `SELECT d.id, g.label
//!   … WHERE MATCH(d.body, …)` 就是这条路。裸列名的 `MATCH(body, …)` 在位置求值器
//!   里取不到值。
//! * 带 MATCH 的 JOIN 语句整个被排除在事务叠加之外，看不到本事务的写入。
//!
//! 现在 JOIN 的每一侧带自己的行号与来源表，谓词按引用的列找回那一侧判定成员; 谓词
//! 引用的那一侧在外连接里补了 NULL 时不算任何行号集合的成员; 这类 JOIN 在事务里同样
//! 改在叠加了本事务写入的行集上执行。

use motedb::Database;
use tempfile::TempDir;

fn rows(db: &Database, sql: &str) -> Vec<Vec<String>> {
    let r = db
        .execute(sql)
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .materialize()
        .unwrap_or_else(|e| panic!("{sql}: materialize: {e}"));
    let (_, rows) = r
        .select_rows()
        .unwrap_or_else(|| panic!("{sql}: not a select"));
    rows.iter()
        .map(|r| {
            r.iter()
                .map(|v| match v {
                    motedb::types::Value::Integer(i) => i.to_string(),
                    motedb::types::Value::Text(t) => t.as_str().to_string(),
                    other => format!("{other:?}"),
                })
                .collect()
        })
        .collect()
}

fn columns(db: &Database, sql: &str) -> Vec<String> {
    let r = db.execute(sql).unwrap().materialize().unwrap();
    r.select_rows()
        .unwrap()
        .0
        .iter()
        .map(|s| s.as_str().to_string())
        .collect()
}

fn setup(indexed: bool) -> (Database, TempDir) {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    // v.emb 到 [1, 0] 的距离随 id 减小; g = id % 3
    db.execute("CREATE TABLE v (id INT PRIMARY KEY, g INT, emb VECTOR(2))")
        .unwrap();
    let values: Vec<String> = (0..40)
        .map(|i| {
            let x = i as f64 / 40.0;
            format!("({}, {}, '[{}, {}]')", i, i % 3, x, 1.0 - x)
        })
        .collect();
    db.execute(&format!("INSERT INTO v VALUES {}", values.join(", ")))
        .unwrap();
    db.execute("CREATE TABLE g (gid INT PRIMARY KEY, label TEXT)")
        .unwrap();
    db.execute("INSERT INTO g VALUES (0, 'a'), (1, 'b'), (2, 'c'), (9, 'z')")
        .unwrap();
    db.execute("CREATE TABLE h (hid INT PRIMARY KEY, name TEXT)")
        .unwrap();
    db.execute("INSERT INTO h VALUES (0, 'h0'), (1, 'h1'), (2, 'h2')")
        .unwrap();
    // q: 到原点的距离 1 → 0.1、2 → 0.2、4 → 0.3、3 → 8.66
    db.execute("CREATE TABLE q (id INT PRIMARY KEY, g INT, loc GEOMETRY)")
        .unwrap();
    db.execute(
        "INSERT INTO q VALUES (1, 0, POINT3D(0.1, 0, 0)), (2, 1, POINT3D(0.2, 0, 0)), (3, 2, POINT3D(5, 5, 5)), (4, 0, POINT3D(0.3, 0, 0))",
    )
    .unwrap();
    // d: 'x1' 命中 1、2
    db.execute("CREATE TABLE d (id INT PRIMARY KEY, g INT, body TEXT)")
        .unwrap();
    db.execute(
        "INSERT INTO d VALUES (1, 0, 'x1 alpha'), (2, 1, 'x1 beta'), (3, 2, 'y gamma'), (4, 0, 'x2 delta')",
    )
    .unwrap();
    if indexed {
        db.execute("CREATE VECTOR INDEX vi ON v(emb)").unwrap();
        db.execute("CREATE TEXT INDEX ti ON d(body)").unwrap();
        db.execute("CREATE SPATIAL INDEX qi ON q(loc)").unwrap();
        std::thread::sleep(std::time::Duration::from_secs(3));
    }
    (db, dir)
}

macro_rules! eq {
    ($got:expr, $want:expr, $what:expr) => {
        assert_eq!($got, $want, "{}", $what)
    };
}

fn r2(a: &str, b: &str) -> Vec<Vec<String>> {
    vec![vec![a.to_string(), b.to_string()]]
}

/// 到 [1, 0] 最近的两行是 39（组 0 → a）、38（组 2 → c）
#[test]
fn knn_search_in_join_finds_the_referenced_side() {
    for indexed in [false, true] {
        let (db, _d) = setup(indexed);
        let t = format!("[indexed={indexed}]");
        // ON 的两种书写顺序、谓词在左 / 右侧、列带限定 / 不带限定、两侧都起别名
        let knn2 = vec![
            vec!["38".to_string(), "c".to_string()],
            vec!["39".to_string(), "a".to_string()],
        ];
        let forms = [
            "SELECT v.id, g.label FROM v JOIN g ON v.g = g.gid WHERE KNN_SEARCH(v.emb, [1.0, 0.0], 2) ORDER BY v.id",
            "SELECT v.id, g.label FROM v JOIN g ON g.gid = v.g WHERE KNN_SEARCH(v.emb, [1.0, 0.0], 2) ORDER BY v.id",
            "SELECT v.id, g.label FROM v JOIN g ON v.g = g.gid WHERE KNN_SEARCH(emb, [1.0, 0.0], 2) ORDER BY v.id",
            "SELECT g.label, v.id FROM g JOIN v ON g.gid = v.g WHERE KNN_SEARCH(v.emb, [1.0, 0.0], 2) ORDER BY v.id",
            "SELECT g.label, v.id FROM g JOIN v ON v.g = g.gid WHERE KNN_SEARCH(v.emb, [1.0, 0.0], 2) ORDER BY v.id",
            "SELECT g.label, v.id FROM g JOIN v ON g.gid = v.g WHERE KNN_SEARCH(emb, [1.0, 0.0], 2) ORDER BY v.id",
        ];
        for sql in &forms[0..3] {
            eq!(rows(&db, sql), knn2, format!("{t} {sql}"));
        }
        eq!(
            columns(&db, forms[0]),
            vec!["id", "label"],
            format!("{t} 输出列名不带前缀")
        );
        let swapped = vec![
            vec!["c".to_string(), "38".to_string()],
            vec!["a".to_string(), "39".to_string()],
        ];
        for sql in &forms[3..6] {
            eq!(rows(&db, sql), swapped, format!("{t} {sql}"));
        }
        let knn3 = vec![
            vec!["37".to_string(), "b".to_string()],
            vec!["38".to_string(), "c".to_string()],
            vec!["39".to_string(), "a".to_string()],
        ];
        eq!(
            rows(&db, "SELECT a.id, b.label FROM v AS a JOIN g AS b ON b.gid = a.g WHERE KNN_SEARCH(a.emb, [1.0, 0.0], 3) ORDER BY a.id"),
            knn3,
            format!("{t} 两侧都起别名")
        );
        eq!(
            rows(&db, "SELECT a.id, b.label FROM v a JOIN g b ON b.gid = a.g WHERE KNN_SEARCH(A.emb, [1.0, 0.0], 2) ORDER BY a.id"),
            knn2,
            format!("{t} 限定名的大小写")
        );
        // 聚合 / 分组 / 复合条件 / SELECT 列表里的谓词
        for sql in [
            "SELECT COUNT(*) FROM v JOIN g ON v.g = g.gid WHERE KNN_SEARCH(v.emb, [1.0, 0.0], 2)",
            "SELECT COUNT(*) FROM g JOIN v ON g.gid = v.g WHERE KNN_SEARCH(v.emb, [1.0, 0.0], 2)",
        ] {
            eq!(
                rows(&db, sql),
                vec![vec!["2".to_string()]],
                format!("{t} {sql}")
            );
        }
        eq!(
            rows(&db, "SELECT g.label, COUNT(*) FROM v JOIN g ON v.g = g.gid WHERE KNN_SEARCH(v.emb, [1.0, 0.0], 2) GROUP BY g.label ORDER BY g.label"),
            vec![vec!["a".to_string(), "1".to_string()], vec!["c".to_string(), "1".to_string()]],
            format!("{t} 按右表的列分组")
        );
        eq!(
            rows(&db, "SELECT COUNT(*) FROM v JOIN g ON g.gid = v.g WHERE KNN_SEARCH(v.emb, [1.0, 0.0], 2) AND g.label <> 'c'"),
            vec![vec!["1".to_string()]],
            format!("{t} 与右表上的条件 AND")
        );
        eq!(
            rows(&db, "SELECT v.id FROM v JOIN g ON g.gid = v.g WHERE NOT KNN_SEARCH(v.emb, [1.0, 0.0], 38) ORDER BY v.id"),
            vec![vec!["0".to_string()], vec!["1".to_string()]],
            format!("{t} NOT")
        );
        eq!(
            rows(&db, "SELECT v.id, g.label, KNN_SEARCH(v.emb, [1.0, 0.0], 2) AS k FROM v JOIN g ON g.gid = v.g WHERE v.id >= 37 ORDER BY v.id"),
            vec![
                vec!["37".to_string(), "b".to_string(), "Bool(false)".to_string()],
                vec!["38".to_string(), "c".to_string(), "Bool(true)".to_string()],
                vec!["39".to_string(), "a".to_string(), "Bool(true)".to_string()],
            ],
            format!("{t} SELECT 列表里的谓词")
        );
        // 三表: 组 0 / 1 / 2 各有一行 h
        eq!(
            rows(&db, "SELECT v.id, g.label, h.name FROM v JOIN g ON g.gid = v.g JOIN h ON h.hid = g.gid WHERE KNN_SEARCH(v.emb, [1.0, 0.0], 2) ORDER BY v.id"),
            vec![
                vec!["38".to_string(), "c".to_string(), "h2".to_string()],
                vec!["39".to_string(), "a".to_string(), "h0".to_string()],
            ],
            format!("{t} 三表")
        );
        eq!(
            rows(&db, "SELECT v.id, h.name FROM v JOIN g ON g.gid = v.g JOIN h ON h.hid = g.gid WHERE KNN_SEARCH(v.emb, [1.0, 0.0], 3) ORDER BY v.id"),
            vec![
                vec!["37".to_string(), "h1".to_string()],
                vec!["38".to_string(), "h2".to_string()],
                vec!["39".to_string(), "h0".to_string()],
            ],
            format!("{t} 三表，最近 3 个")
        );
        // 自连接: 谓词引用哪一侧就按哪一侧算
        let diag = vec![
            vec!["38".to_string(), "38".to_string()],
            vec!["39".to_string(), "39".to_string()],
        ];
        for sql in [
            "SELECT a.id, b.id FROM v a JOIN v b ON a.g = b.g WHERE KNN_SEARCH(a.emb, [1.0, 0.0], 2) AND b.id = a.id ORDER BY a.id",
            "SELECT a.id, b.id FROM v a JOIN v b ON a.g = b.g WHERE KNN_SEARCH(b.emb, [1.0, 0.0], 2) AND a.id = b.id ORDER BY a.id",
        ] {
            eq!(rows(&db, sql), diag, format!("{t} {sql}"));
        }
        // 两侧各带一个谓词: 39（组 0）配 q 的 1
        for sql in [
            "SELECT v.id, q.id FROM v JOIN q ON v.g = q.g WHERE KNN_SEARCH(v.emb, [1.0, 0.0], 2) AND ST_KNN_3D(q.loc, 0, 0, 0, 2) ORDER BY v.id",
            "SELECT v.id, q.id FROM q JOIN v ON q.g = v.g WHERE ST_KNN_3D(q.loc, 0, 0, 0, 2) AND KNN_SEARCH(v.emb, [1.0, 0.0], 2) ORDER BY v.id",
        ] {
            eq!(rows(&db, sql), r2("39", "1"), format!("{t} {sql}"));
        }
        // 另一侧是派生表
        eq!(
            rows(&db, "SELECT v.id, x.label FROM v JOIN (SELECT gid, label FROM g) x ON v.g = x.gid WHERE KNN_SEARCH(v.emb, [1.0, 0.0], 2) ORDER BY v.id"),
            knn2,
            format!("{t} 右侧是派生表")
        );
    }
}

/// 外连接补了 NULL 的那一侧没有行号 —— 不是任何近邻集合的成员，`NOT` 之后照常放行。
#[test]
fn outer_join_padded_side_is_not_a_member() {
    let (db, _d) = setup(true);
    let cases = [
        ("SELECT g.gid, v.id FROM g LEFT JOIN v ON v.g = g.gid AND v.id >= 37 WHERE KNN_SEARCH(v.emb, [1.0, 0.0], 2) ORDER BY g.gid, v.id", vec![vec!["0", "39"], vec!["2", "38"]]),
        ("SELECT g.gid, v.id FROM v RIGHT JOIN g ON v.g = g.gid AND v.id >= 37 WHERE KNN_SEARCH(v.emb, [1.0, 0.0], 2) ORDER BY g.gid, v.id", vec![vec!["0", "39"], vec!["2", "38"]]),
        // g.gid 0 / 1 / 2 / 9 对应 v 的 0 / 1 / 2 / 9 行，都不是近邻
        ("SELECT g.gid, v.id FROM g LEFT JOIN v ON v.id = g.gid WHERE KNN_SEARCH(v.emb, [1.0, 0.0], 2) ORDER BY g.gid", vec![]),
        ("SELECT COUNT(*) FROM g LEFT JOIN v ON v.id = g.gid WHERE KNN_SEARCH(v.emb, [1.0, 0.0], 2)", vec![vec!["0"]]),
        ("SELECT g.gid FROM g LEFT JOIN v ON v.id = g.gid WHERE NOT KNN_SEARCH(v.emb, [1.0, 0.0], 2) ORDER BY g.gid", vec![vec!["0"], vec!["1"], vec!["2"], vec!["9"]]),
        // 38 在组 2: g.gid < 2 时右表补 NULL，谓词照常按左侧行算
        ("SELECT v.id, g.gid FROM v LEFT JOIN g ON g.gid = v.g AND g.gid < 2 WHERE KNN_SEARCH(v.emb, [1.0, 0.0], 2) ORDER BY v.id", vec![vec!["38", "Null"], vec!["39", "0"]]),
    ];
    for (sql, want) in cases {
        let want: Vec<Vec<String>> = want
            .into_iter()
            .map(|r| r.into_iter().map(|s| s.to_string()).collect())
            .collect();
        eq!(rows(&db, sql), want, sql.to_string());
    }
}

/// 'x1' 命中 d 的 1（组 0 → a）、2（组 1 → b）
#[test]
fn match_in_join_finds_the_referenced_side() {
    for indexed in [false, true] {
        let (db, _d) = setup(indexed);
        let t = format!("[indexed={indexed}]");
        let hit = r2("1", "a");
        let both = vec![hit[0].clone(), vec!["2".to_string(), "b".to_string()]];
        let forms = [
            "SELECT d.id, g.label FROM d JOIN g ON d.g = g.gid WHERE MATCH(d.body, 'x1') ORDER BY d.id",
            "SELECT d.id, g.label FROM d JOIN g ON g.gid = d.g WHERE MATCH(d.body, 'x1') ORDER BY d.id",
            "SELECT d.id, g.label FROM d JOIN g ON g.gid = d.g WHERE MATCH(body, 'x1') ORDER BY d.id",
            "SELECT g.label, d.id FROM g JOIN d ON g.gid = d.g WHERE MATCH(d.body, 'x1') ORDER BY d.id",
            "SELECT g.label, d.id FROM g JOIN d ON d.g = g.gid WHERE MATCH(body, 'x1') ORDER BY d.id",
        ];
        for sql in &forms[0..3] {
            eq!(rows(&db, sql), both, format!("{t} {sql}"));
        }
        // 列的次序随 SELECT 列表
        let swapped = vec![
            vec!["a".to_string(), "1".to_string()],
            vec!["b".to_string(), "2".to_string()],
        ];
        for sql in &forms[3..5] {
            eq!(rows(&db, sql), swapped, format!("{t} {sql}"));
        }
        eq!(
            rows(&db, "SELECT a.label, b.id FROM g a JOIN d b ON a.gid = b.g WHERE MATCH(b.body, 'x1') ORDER BY b.id"),
            swapped,
            format!("{t} 两侧都起别名")
        );
        // 表起了别名: 列用别名 / 表名 / 不带限定
        for sql in [
            "SELECT t.id, g.label FROM d t JOIN g ON t.g = g.gid WHERE MATCH(t.body, 'x1') ORDER BY t.id",
            "SELECT t.id, g.label FROM d t JOIN g ON t.g = g.gid WHERE MATCH(body, 'x1') ORDER BY t.id",
            "SELECT d.id, g.label FROM d t JOIN g ON t.g = g.gid WHERE MATCH(t.body, 'x1') ORDER BY d.id",
        ] {
            eq!(rows(&db, sql), both, format!("{t} {sql}"));
        }
        // 聚合 / 分组 / 复合条件 / SELECT 列表里的谓词
        eq!(
            rows(
                &db,
                "SELECT COUNT(*) FROM d JOIN g ON g.gid = d.g WHERE MATCH(d.body, 'x1')"
            ),
            vec![vec!["2".to_string()]],
            format!("{t} COUNT")
        );
        eq!(
            rows(
                &db,
                "SELECT COUNT(*) FROM d JOIN g ON d.g = g.gid WHERE MATCH(body, 'x1')"
            ),
            vec![vec!["2".to_string()]],
            format!("{t} COUNT")
        );
        eq!(
            rows(&db, "SELECT g.label, COUNT(*) FROM d JOIN g ON d.g = g.gid WHERE MATCH(body, 'x1') GROUP BY g.label ORDER BY g.label"),
            vec![vec!["a".to_string(), "1".to_string()], vec!["b".to_string(), "1".to_string()]],
            format!("{t} 分组")
        );
        eq!(
            rows(&db, "SELECT d.id, g.label FROM d JOIN g ON d.g = g.gid WHERE MATCH(d.body, 'alpha') OR g.gid = 2 ORDER BY d.id"),
            vec![vec!["1".to_string(), "a".to_string()], vec!["3".to_string(), "c".to_string()]],
            format!("{t} OR")
        );
        eq!(
            rows(&db, "SELECT d.id, g.label, MATCH(d.body, 'x1') AS m FROM d JOIN g ON g.gid = d.g ORDER BY d.id"),
            vec![
                vec!["1".to_string(), "a".to_string(), "Bool(true)".to_string()],
                vec!["2".to_string(), "b".to_string(), "Bool(true)".to_string()],
                vec!["3".to_string(), "c".to_string(), "Bool(false)".to_string()],
                vec!["4".to_string(), "a".to_string(), "Bool(false)".to_string()],
            ],
            format!("{t} SELECT 列表里的谓词")
        );
    }
}

/// 到原点最近的两行是 q 的 1（组 0 → a）、2（组 1 → b）; 最近 3 个再加 4（组 0 → a）
#[test]
fn st_knn_in_join_finds_the_referenced_side() {
    for indexed in [false, true] {
        let (db, _d) = setup(indexed);
        let t = format!("[indexed={indexed}]");
        let knn2 = r2("1", "a");
        let both = vec![knn2[0].clone(), vec!["2".to_string(), "b".to_string()]];
        let forms = [
            "SELECT q.id, g.label FROM q JOIN g ON q.g = g.gid WHERE ST_KNN_3D(q.loc, 0, 0, 0, 2) ORDER BY q.id",
            "SELECT q.id, g.label FROM g JOIN q ON g.gid = q.g WHERE ST_KNN_3D(q.loc, 0, 0, 0, 2) ORDER BY q.id",
            "SELECT q.id, g.label FROM g JOIN q ON q.g = g.gid WHERE ST_KNN_3D(loc, 0, 0, 0, 2) ORDER BY q.id",
            "SELECT q.id, g.label FROM q JOIN g ON g.gid = q.g WHERE ST_KNN_3D(q.loc, 0, 0, 0, 2) ORDER BY q.id",
        ];
        for sql in forms {
            eq!(rows(&db, sql), both, format!("{t} {sql}"));
        }
        let mut knn3 = both.clone();
        knn3.push(vec!["4".to_string(), "a".to_string()]);
        eq!(
            rows(&db, "SELECT a.id, b.label FROM q a JOIN g b ON b.gid = a.g WHERE ST_KNN_3D(a.loc, 0, 0, 0, 3) ORDER BY a.id"),
            knn3,
            format!("{t} 两侧都起别名")
        );
        eq!(
            rows(
                &db,
                "SELECT COUNT(*) FROM q JOIN g ON q.g = g.gid WHERE ST_KNN_3D(q.loc, 0, 0, 0, 2)"
            ),
            vec![vec!["2".to_string()]],
            format!("{t} COUNT")
        );
        // 半径 / 包围盒按行值判定，一直是对的 —— 照旧
        for sql in [
            "SELECT q.id, g.label FROM g JOIN q ON q.g = g.gid WHERE ST_RADIUS_3D(q.loc, 0, 0, 0, 0.25) ORDER BY q.id",
            "SELECT q.id, g.label FROM g JOIN q ON q.g = g.gid WHERE ST_RADIUS_3D(loc, 0, 0, 0, 0.25) ORDER BY q.id",
        ] {
            eq!(rows(&db, sql), both, format!("{t} {sql}"));
        }
        eq!(
            rows(&db, "SELECT q.id, g.label FROM g JOIN q ON q.g = g.gid WHERE ST_WITHIN_3D(q.loc, -1, -1, -1, 1, 1, 1) ORDER BY q.id"),
            knn3,
            format!("{t} ST_WITHIN_3D")
        );
        // 表起了别名
        eq!(
            rows(&db, "SELECT q.id, g.label FROM q t JOIN g ON t.g = g.gid WHERE ST_KNN_3D(t.loc, 0, 0, 0, 2) ORDER BY q.id"),
            both,
            format!("{t} 左侧起别名")
        );
    }
}

/// 事务里: 谓词引用的那一侧、另一侧有未提交写入时，结果与 COMMIT 之后一致。
#[test]
fn join_with_index_predicates_inside_transaction_sees_own_writes() {
    let v_knn = "SELECT v.id, g.label FROM v JOIN g ON g.gid = v.g WHERE KNN_SEARCH(v.emb, [1.0, 0.0], 2) ORDER BY v.id";
    let v_knn_swapped = "SELECT v.id, g.label FROM g JOIN v ON g.gid = v.g WHERE KNN_SEARCH(v.emb, [1.0, 0.0], 2) ORDER BY v.id";
    let v_count =
        "SELECT COUNT(*) FROM v JOIN g ON g.gid = v.g WHERE KNN_SEARCH(v.emb, [1.0, 0.0], 2)";
    let three = "SELECT v.id, g.label, h.name FROM v JOIN g ON g.gid = v.g JOIN h ON h.hid = g.gid WHERE KNN_SEARCH(v.emb, [1.0, 0.0], 2) ORDER BY v.id";
    let s_knn = "SELECT q.id, g.label FROM q JOIN g ON g.gid = q.g WHERE ST_KNN_3D(q.loc, 0, 0, 0, 2) ORDER BY q.id";
    let m =
        "SELECT d.id, g.label FROM d JOIN g ON g.gid = d.g WHERE MATCH(d.body, 'x1') ORDER BY d.id";
    let m_bare =
        "SELECT d.id, g.label FROM g JOIN d ON d.g = g.gid WHERE MATCH(body, 'x1') ORDER BY d.id";
    // (说明, 写入, KNN 的行, 三表的行, ST_KNN_3D 的行, MATCH 的行)
    #[allow(clippy::type_complexity)]
    let scenarios: Vec<(
        &str,
        Vec<&str>,
        Vec<Vec<&str>>,
        Vec<Vec<&str>>,
        Vec<Vec<&str>>,
        Vec<Vec<&str>>,
    )> = vec![
        (
            "只写 v: 100（组 9 → z）落在查询点上",
            vec!["INSERT INTO v VALUES (100, 9, '[1.0, 0.0]')"],
            vec![vec!["39", "a"], vec!["100", "z"]],
            vec![vec!["39", "a", "h0"]],
            vec![vec!["1", "a"], vec!["2", "b"]],
            vec![vec!["1", "a"], vec!["2", "b"]],
        ),
        (
            "只写 g: 组 0 改名 A",
            vec![
                "INSERT INTO g VALUES (3, 'w')",
                "UPDATE g SET label = 'A' WHERE gid = 0",
            ],
            vec![vec!["38", "c"], vec!["39", "A"]],
            vec![vec!["38", "c", "h2"], vec!["39", "A", "h0"]],
            vec![vec!["1", "A"], vec!["2", "b"]],
            vec![vec!["1", "A"], vec!["2", "b"]],
        ),
        (
            "两侧都写: 另删掉 g 的组 2",
            vec![
                "INSERT INTO v VALUES (100, 9, '[1.0, 0.0]')",
                "INSERT INTO g VALUES (3, 'w')",
                "UPDATE g SET label = 'A' WHERE gid = 0",
                "DELETE FROM g WHERE gid = 2",
            ],
            vec![vec!["39", "A"], vec!["100", "z"]],
            vec![vec!["39", "A", "h0"]],
            vec![vec!["1", "A"], vec!["2", "b"]],
            vec![vec!["1", "A"], vec!["2", "b"]],
        ),
        (
            "删掉 39、把 38 改远; q / d 各插一行",
            vec![
                "DELETE FROM v WHERE id = 39",
                "UPDATE v SET emb = '[0.0, 1.0]' WHERE id = 38",
                "INSERT INTO q VALUES (5, 9, POINT3D(0.01, 0, 0))",
                "INSERT INTO d VALUES (5, 9, 'x1 epsilon')",
            ],
            vec![vec!["36", "a"], vec!["37", "b"]],
            vec![vec!["36", "a", "h0"], vec!["37", "b", "h1"]],
            vec![vec!["1", "a"], vec!["5", "z"]],
            vec![vec!["1", "a"], vec!["2", "b"], vec!["5", "z"]],
        ),
    ];
    let strs = |v: &[Vec<&str>]| -> Vec<Vec<String>> {
        v.iter()
            .map(|r| r.iter().map(|s| s.to_string()).collect())
            .collect()
    };
    for indexed in [false, true] {
        for (name, writes, knn, three_rows, s_rows, m_rows) in &scenarios {
            let (db, _d) = setup(indexed);
            let t = format!("[indexed={indexed}] {name}");
            let count = vec![vec![knn.len().to_string()]];
            let check = |db: &Database, phase: &str| {
                for (sql, want) in [
                    (v_knn, strs(knn)),
                    (v_knn_swapped, strs(knn)),
                    (three, strs(three_rows)),
                    (s_knn, strs(s_rows)),
                    (m, strs(m_rows)),
                    (m_bare, strs(m_rows)),
                ] {
                    assert_eq!(rows(db, sql), want, "[{t} {phase}] {sql}");
                }
                assert_eq!(rows(db, v_count), count, "[{t} {phase}] {v_count}");
            };
            db.execute("BEGIN").unwrap();
            for w in writes {
                db.execute(w).unwrap();
            }
            check(&db, "in txn");
            db.execute("COMMIT").unwrap();
            check(&db, "after commit");
        }
    }
}
