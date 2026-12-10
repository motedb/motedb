//! `LIMIT n OFFSET m` 的一致性: 任何查询的分页都等于它的完整结果跳过 m 行再取 n 行;
//! `LIMIT 0` 是 0 行且列名照常。**默认配置下即可复现**，向量化执行器开 / 关都一样，
//! 已发布的 0.18.6 上同样复现（有没有索引都复现，具体是哪条路径随索引而不同）。
//!
//! 0.18.6 上同一份查询清单（见 [`PAGING_QUERIES`]）有 99 处分页对不上，事务里另有
//! 65 处。逐类:
//!
//! * **OFFSET 被整条路径丢掉**: 有空间索引时 `ORDER BY ST_DISTANCE_3D(…) LIMIT k`
//!   只取最近的 k 行; `WHERE ST_KNN_3D / ST_RADIUS_3D / ST_WITHIN_3D(…)`、
//!   `WHERE KNN_SEARCH(…)` 的近邻路径只认 LIMIT —— `LIMIT 2 OFFSET 10` 返回的还是
//!   最近 / 最前面的 2 行。
//! * **不分组的聚合不看 OFFSET**: `SELECT COUNT(*) FROM v LIMIT 5 OFFSET 1` 照旧返回
//!   那一行（应为 0 行）; `SELECT COUNT(*) … LIMIT 0` 也一样。带全文索引时
//!   `SELECT COUNT(*) … WHERE MATCH(…)` 同理。
//! * **SELECT 里带相关标量子查询时，一加分页就报错**: `SELECT id, (SELECT …) FROM v
//!   ORDER BY v.id LIMIT 1` 报 "unsupported expression: Subquery"，而不带 LIMIT 的
//!   同一个查询是对的（事务里连不带 LIMIT 的也报错）。
//! * **单表 SELECT 列表里的 `KNN_SEARCH(…)` / `ST_KNN_3D(…)`** 报 "must be evaluated
//!   by executor"（按距离排序的路径上则是整列 NULL）。
//! * 全文检索没有命中行时结果连列名都没有。

use motedb::Database;
use tempfile::TempDir;

fn run(db: &Database, sql: &str) -> (Vec<String>, Vec<Vec<String>>) {
    let r = db
        .execute(sql)
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .materialize()
        .unwrap_or_else(|e| panic!("{sql}: materialize: {e}"));
    let (cols, rows) = r
        .select_rows()
        .unwrap_or_else(|| panic!("{sql}: not a select"));
    (
        cols.iter().map(|s| s.as_str().to_string()).collect(),
        rows.iter()
            .map(|r| {
                r.iter()
                    .map(|v| match v {
                        motedb::types::Value::Integer(i) => i.to_string(),
                        motedb::types::Value::Float(f) => format!("{f:.4}"),
                        other => format!("{other:?}"),
                    })
                    .collect()
            })
            .collect(),
    )
}

fn s2(v: &[&str]) -> Vec<String> {
    v.iter().map(|x| x.to_string()).collect()
}

fn setup(indexed: bool) -> (Database, TempDir) {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    db.execute("CREATE TABLE v (id INT PRIMARY KEY, g INT, emb VECTOR(2))")
        .unwrap();
    // 到 [1, 0] 的距离随 id 减小: sqrt(2) · (1 − id/40)
    let values: Vec<String> = (0..40)
        .map(|i| {
            let x = i as f64 / 40.0;
            format!("({}, {}, '[{}, {}]')", i, i % 3, x, 1.0 - x)
        })
        .collect();
    db.execute(&format!("INSERT INTO v VALUES {}", values.join(", ")))
        .unwrap();
    // 点都在 x 轴上，到原点的距离就是 id/40
    db.execute("CREATE TABLE p (id INT PRIMARY KEY, g INT, loc GEOMETRY)")
        .unwrap();
    let values: Vec<String> = (0..40)
        .map(|i| format!("({}, {}, POINT3D({}, 0, 0))", i, i % 3, i as f64 / 40.0))
        .collect();
    db.execute(&format!("INSERT INTO p VALUES {}", values.join(", ")))
        .unwrap();
    db.execute("CREATE TABLE d (id INT PRIMARY KEY, g INT, body TEXT)")
        .unwrap();
    // 每篇都有 alpha、beta; id 是 3 的倍数的有 gamma，其余有 delta
    let docs: Vec<String> = (0..20)
        .map(|i| {
            format!(
                "({}, {}, 'doc {} alpha beta {}')",
                i,
                i % 2,
                i,
                if i % 3 == 0 { "gamma" } else { "delta" }
            )
        })
        .collect();
    db.execute(&format!("INSERT INTO d VALUES {}", docs.join(", ")))
        .unwrap();
    db.execute("CREATE TABLE g (gid INT PRIMARY KEY, label TEXT)")
        .unwrap();
    db.execute("INSERT INTO g VALUES (0, 'a'), (1, 'b'), (2, 'c')")
        .unwrap();
    if indexed {
        db.execute("CREATE VECTOR INDEX vi ON v(emb)").unwrap();
        db.execute("CREATE SPATIAL INDEX pi ON p(loc)").unwrap();
        db.execute("CREATE TEXT INDEX di ON d(body)").unwrap();
        std::thread::sleep(std::time::Duration::from_secs(3));
    }
    (db, dir)
}

/// 带确定顺序的查询（ORDER BY，或者近邻 / 全文路径自己的出序）。每条都按
/// `Q LIMIT n OFFSET m` 与 `Q` 的完整结果比对。
const PAGING_QUERIES: &[&str] = &[
    // 普通扫描
    "SELECT id FROM v ORDER BY id",
    "SELECT id FROM v ORDER BY id DESC",
    "SELECT id, g FROM v ORDER BY g, id",
    "SELECT id FROM v WHERE g = 1 ORDER BY id",
    "SELECT * FROM v ORDER BY id",
    "SELECT v.id FROM v ORDER BY v.id",
    "SELECT id AS n FROM v ORDER BY n",
    "SELECT id FROM v WHERE id IN (1, 2, 3, 4, 5) ORDER BY id",
    "SELECT id FROM v WHERE id BETWEEN 10 AND 20 ORDER BY id",
    "SELECT id FROM v WHERE emb IS NOT NULL ORDER BY id",
    "SELECT id FROM v ORDER BY g DESC, id DESC",
    "SELECT id, g FROM v WHERE g <> 1 ORDER BY g, id",
    "SELECT id FROM v t WHERE t.g = 1 ORDER BY t.id",
    "SELECT t.id FROM v AS t WHERE t.g = 1 ORDER BY t.id",
    "SELECT id FROM d WHERE body LIKE '%gamma%' ORDER BY id",
    // 向量距离排序与近邻
    "SELECT id FROM v ORDER BY emb <-> '[1, 0]'",
    "SELECT id FROM v ORDER BY emb <=> '[1, 0]'",
    "SELECT id FROM v ORDER BY emb <-> '[1, 0]' DESC",
    "SELECT id FROM v WHERE g = 1 ORDER BY emb <-> '[1, 0]'",
    "SELECT id, emb <-> '[1, 0]' AS d FROM v ORDER BY d",
    "SELECT id FROM v WHERE emb <-> '[1, 0]' < 0.5 ORDER BY id",
    "SELECT id FROM v WHERE KNN_SEARCH(emb, [1.0, 0.0], 6) ORDER BY id",
    // 近邻由近到远（不带 ORDER BY）
    "SELECT id FROM v WHERE KNN_SEARCH(emb, [1.0, 0.0], 6)",
    "SELECT id FROM v WHERE VECTOR_SEARCH(emb, [1.0, 0.0], 6) ORDER BY id",
    "SELECT id FROM v t WHERE KNN_SEARCH(t.emb, [1.0, 0.0], 6) ORDER BY t.id",
    "SELECT id FROM v t ORDER BY t.emb <-> '[1, 0]'",
    "SELECT id FROM v t WHERE t.g = 1 ORDER BY t.emb <-> '[1, 0]'",
    "SELECT id FROM v ORDER BY KNN_DISTANCE(emb, [1.0, 0.0])",
    "SELECT id FROM v WHERE KNN_SEARCH(emb, [1.0, 0.0], 6) ORDER BY KNN_DISTANCE(emb, [1.0, 0.0])",
    // 空间距离排序与近邻
    "SELECT id FROM p ORDER BY ST_DISTANCE_3D(loc, 0, 0, 0)",
    "SELECT id FROM p ORDER BY ST_DISTANCE_3D(loc, 0, 0, 0) DESC",
    "SELECT id FROM p ORDER BY loc <-> POINT3D(0, 0, 0)",
    "SELECT id, ST_DISTANCE_3D(loc, 0, 0, 0) AS d FROM p ORDER BY d",
    "SELECT id FROM p t ORDER BY ST_DISTANCE_3D(t.loc, 0, 0, 0)",
    "SELECT id FROM p WHERE g = 1 ORDER BY ST_DISTANCE_3D(loc, 0, 0, 0)",
    "SELECT id FROM p WHERE ST_KNN_3D(loc, 0, 0, 0, 6) ORDER BY id",
    "SELECT id FROM p WHERE ST_KNN_3D(loc, 0, 0, 0, 6) ORDER BY id DESC",
    "SELECT id FROM p WHERE ST_KNN_3D(loc, 0, 0, 0, 6) ORDER BY ST_DISTANCE_3D(loc, 0, 0, 0)",
    "SELECT id FROM p WHERE ST_KNN_3D(loc, 0, 0, 0, 6)",
    "SELECT id FROM p WHERE ST_RADIUS_3D(loc, 0, 0, 0, 0.5) ORDER BY id",
    "SELECT id FROM p WHERE ST_RADIUS_3D(loc, 0, 0, 0, 0.5) ORDER BY id DESC",
    "SELECT id FROM p WHERE ST_RADIUS_3D(loc, 0, 0, 0, 0.5)",
    "SELECT id FROM p WHERE ST_WITHIN_3D(loc, -1, -1, -1, 0.5, 1, 1) ORDER BY id",
    "SELECT id FROM p WHERE ST_WITHIN_3D(loc, -1, -1, -1, 0.5, 1, 1)",
    "SELECT id FROM p WHERE loc <-> POINT3D(0, 0, 0) < 0.5 ORDER BY id",
    "SELECT id FROM p t WHERE ST_KNN_3D(t.loc, 0, 0, 0, 6) ORDER BY t.id",
    // 全文
    "SELECT id FROM d WHERE MATCH(body, 'alpha') ORDER BY id",
    "SELECT id FROM d WHERE MATCH(body, 'alpha')",
    "SELECT id FROM d WHERE MATCH(body, 'alpha gamma') ORDER BY id",
    "SELECT id, MATCH(body, 'gamma') AS m FROM d ORDER BY id",
    "SELECT id FROM d t WHERE MATCH(t.body, 'alpha') ORDER BY t.id",
    "SELECT * FROM d WHERE MATCH(body, 'gamma') ORDER BY id",
    "SELECT id FROM d WHERE MATCH(body, 'alpha') AND g = 0 ORDER BY id",
    "SELECT id FROM d WHERE MATCH(body, 'nomatch') ORDER BY id",
    // 聚合 / 分组 / 去重
    "SELECT g, COUNT(*) FROM v GROUP BY g ORDER BY g",
    "SELECT g, COUNT(*) FROM v GROUP BY g ORDER BY COUNT(*) DESC, g",
    "SELECT g FROM v GROUP BY g HAVING COUNT(*) > 10 ORDER BY g",
    "SELECT g FROM v GROUP BY g HAVING COUNT(*) > 13 ORDER BY g",
    "SELECT COUNT(*) FROM v",
    "SELECT MAX(id) FROM v",
    "SELECT COUNT(*) FROM v WHERE KNN_SEARCH(emb, [1.0, 0.0], 6)",
    "SELECT COUNT(*) FROM d WHERE MATCH(body, 'alpha')",
    "SELECT g, COUNT(*) FROM d WHERE MATCH(body, 'alpha') GROUP BY g ORDER BY g",
    "SELECT g, SUM(id) FROM v GROUP BY g ORDER BY g",
    "SELECT g, MAX(id) FROM v GROUP BY g ORDER BY g",
    "SELECT g, COUNT(*) FROM v WHERE KNN_SEARCH(emb, [1.0, 0.0], 6) GROUP BY g ORDER BY g",
    "SELECT DISTINCT g FROM v ORDER BY g",
    "SELECT DISTINCT g % 2 FROM v ORDER BY 1",
    // 窗口函数
    "SELECT id, ROW_NUMBER() OVER (ORDER BY id) AS rn FROM v",
    "SELECT id, ROW_NUMBER() OVER (PARTITION BY g ORDER BY id) AS rn FROM v ORDER BY id",
    // JOIN
    "SELECT v.id, g.label FROM v JOIN g ON g.gid = v.g ORDER BY v.id",
    "SELECT v.id FROM v JOIN g ON v.g = g.gid WHERE KNN_SEARCH(v.emb, [1.0, 0.0], 5) ORDER BY v.id",
    "SELECT v.id, p.id FROM v JOIN p ON p.id = v.id WHERE ST_KNN_3D(p.loc, 0, 0, 0, 5) ORDER BY v.id",
    "SELECT a.id, b.id FROM v a JOIN v b ON a.id = b.id ORDER BY a.id",
    "SELECT v.id FROM v LEFT JOIN g ON g.gid = v.g AND g.gid = 1 ORDER BY v.id",
    // 子查询 / 派生表 / 集合运算
    "SELECT v.id, (SELECT label FROM g WHERE gid = v.g) AS l FROM v ORDER BY v.id",
    "SELECT id FROM v WHERE g IN (SELECT gid FROM g WHERE gid < 2) ORDER BY id",
    "SELECT id FROM (SELECT id FROM v WHERE g = 1) x ORDER BY id",
    "SELECT x.id FROM (SELECT id, emb FROM v) x ORDER BY x.id",
    "SELECT id FROM v WHERE EXISTS (SELECT 1 FROM g WHERE g.gid = v.g AND g.gid = 1) ORDER BY id",
    "SELECT id FROM v WHERE id < 3 UNION SELECT id FROM v WHERE id > 36 ORDER BY id",
];

/// 不分组、没有窗口函数的聚合: 结果至多一行，`LIMIT n OFFSET m`（m ≥ 1）与 `LIMIT 0`
/// 都是 0 行 —— 有没有 WHERE、走不走索引快路径都一样。
const SINGLE_ROW_AGGREGATES: &[&str] = &[
    "SELECT COUNT(*) FROM v",
    "SELECT MAX(id) FROM v",
    "SELECT COUNT(*) FROM v WHERE KNN_SEARCH(emb, [1.0, 0.0], 6)",
    "SELECT COUNT(*) FROM p WHERE ST_KNN_3D(loc, 0, 0, 0, 6)",
    "SELECT COUNT(*) FROM d WHERE MATCH(body, 'alpha')",
    "SELECT COUNT(*) FROM d WHERE MATCH(body, 'nomatch')",
];

const PAGES: &[(usize, usize)] = &[
    (1, 0),
    (2, 1),
    (3, 2),
    (5, 3),
    (2, 10),
    (100, 1),
    (4, 0),
    (2, 38),
    (3, 39),
    (1, 100),
];

fn page(full: &[Vec<String>], n: usize, m: usize) -> Vec<Vec<String>> {
    full.iter().skip(m).take(n).cloned().collect()
}

/// 清单里的每条查询: 各页等于完整结果的对应片段; `LIMIT 0` 是 0 行、列名相同。
fn check_paging(db: &Database, phase: &str) {
    for q in PAGING_QUERIES {
        let tag = |n: usize, m: usize| format!("[{phase}] {q} LIMIT {n} OFFSET {m}");
        let (cols, full) = run(db, q);
        assert!(!cols.is_empty(), "[{phase}] {q}: 没有列名");
        for &(n, m) in PAGES {
            let (page_cols, got) = run(db, &format!("{q} LIMIT {n} OFFSET {m}"));
            assert_eq!(page_cols, cols, "{}: 列名", tag(n, m));
            assert_eq!(got, page(&full, n, m), "{}", tag(n, m));
        }
        let (zero_cols, zero) = run(db, &format!("{q} LIMIT 0"));
        assert_eq!(zero_cols, cols, "[{phase}] {q} LIMIT 0: 列名");
        assert!(zero.is_empty(), "[{phase}] {q} LIMIT 0: {zero:?}");
    }
    for q in SINGLE_ROW_AGGREGATES {
        let (cols, full) = run(db, q);
        assert_eq!(full.len(), 1, "[{phase}] {q}: {full:?}");
        let (got_cols, got) = run(db, &format!("{q} LIMIT 5 OFFSET 1"));
        assert!(got.is_empty(), "[{phase}] {q} LIMIT 5 OFFSET 1: {got:?}");
        assert_eq!(got_cols, cols, "[{phase}] {q} LIMIT 5 OFFSET 1: 列名");
        let (_, got) = run(db, &format!("{q} LIMIT 0"));
        assert!(got.is_empty(), "[{phase}] {q} LIMIT 0: {got:?}");
    }
}

#[test]
fn limit_and_offset_page_through_the_full_result() {
    for indexed in [false, true] {
        let (db, _d) = setup(indexed);
        let t = if indexed { "有索引" } else { "没有索引" };
        check_paging(&db, &format!("{t} 事务外"));
        // 事务里: 三张表都有未提交写入
        db.execute("BEGIN").unwrap();
        db.execute("INSERT INTO v VALUES (100, 0, '[0.99, 0.01]')")
            .unwrap();
        db.execute("INSERT INTO p VALUES (100, 0, POINT3D(0.99, 0, 0))")
            .unwrap();
        db.execute("INSERT INTO d VALUES (50, 0, 'doc 50 alpha beta')")
            .unwrap();
        db.execute("UPDATE v SET g = 1 WHERE id = 39").unwrap();
        db.execute("DELETE FROM v WHERE id = 0").unwrap();
        check_paging(&db, &format!("{t} 事务里"));
        db.execute("COMMIT").unwrap();
        check_paging(&db, &format!("{t} COMMIT 之后"));
    }
}

/// SELECT 列表里的子查询与近邻谓词: 带 LIMIT / OFFSET 也照常求值，事务里一样。
#[test]
fn select_list_subqueries_and_knn_flags_with_paging() {
    let row = |id: &str, v: &str| vec![id.to_string(), v.to_string()];
    // 与事务写入无关的形状
    let common: Vec<(&str, Vec<Vec<String>>)> = vec![
        (
            "SELECT v.id, (SELECT label FROM g WHERE gid = v.g) AS l FROM v ORDER BY v.id LIMIT 2",
            vec![row("0", "Text(ArcString(\"a\"))"), row("1", "Text(ArcString(\"b\"))")],
        ),
        (
            "SELECT v.id, (SELECT label FROM g WHERE gid = v.g) AS l FROM v WHERE v.id < 6 ORDER BY v.g DESC, v.id LIMIT 2 OFFSET 1",
            // g = 2: 2、5; g = 1: 1、4; g = 0: 0、3
            vec![row("5", "Text(ArcString(\"c\"))"), row("1", "Text(ArcString(\"b\"))")],
        ),
        (
            // g = id % 3: 只有 id = 1、4、7 … 的行为真
            "SELECT id, EXISTS (SELECT 1 FROM g WHERE g.gid = v.g AND g.gid = 1) AS e FROM v ORDER BY id LIMIT 5",
            vec![
                row("0", "Bool(false)"),
                row("1", "Bool(true)"),
                row("2", "Bool(false)"),
                row("3", "Bool(false)"),
                row("4", "Bool(true)"),
            ],
        ),
        (
            "SELECT id, KNN_SEARCH(emb, [1.0, 0.0], 3) AS k FROM v WHERE g = 2 ORDER BY id LIMIT 3",
            vec![row("2", "Bool(false)"), row("5", "Bool(false)"), row("8", "Bool(false)")],
        ),
        (
            "SELECT COUNT(*) FROM v WHERE KNN_SEARCH(emb, [1.0, 0.0], 3)",
            vec![s2(&["3"])],
        ),
        // 星号与谓词并列: 星号按真实表展开
        (
            "SELECT *, KNN_SEARCH(emb, [1.0, 0.0], 3) AS k FROM v WHERE g = 1 ORDER BY id LIMIT 2",
            vec![
                s2(&["1", "1", "Vector(ArcVec([0.025, 0.975]))", "Bool(false)"]),
                s2(&["4", "1", "Vector(ArcVec([0.1, 0.9]))", "Bool(false)"]),
            ],
        ),
    ];
    // 到 [1, 0] 最近的 3 个向量、到原点最近的 2 个点随事务写入变化
    let knn_flags = |desc4: &[(&str, &str); 4],
                     by_dist4: &[(&str, &str); 4],
                     spatial3: &[(&str, &str); 3]|
     -> Vec<(&str, Vec<Vec<String>>)> {
        vec![
            (
                "SELECT id, KNN_SEARCH(emb, [1.0, 0.0], 3) AS k FROM v ORDER BY id DESC LIMIT 4",
                desc4.iter().map(|(i, k)| row(i, k)).collect(),
            ),
            (
                "SELECT id, KNN_SEARCH(emb, [1.0, 0.0], 3) AS k FROM v ORDER BY emb <-> '[1, 0]' LIMIT 4",
                by_dist4.iter().map(|(i, k)| row(i, k)).collect(),
            ),
            (
                "SELECT id, ST_KNN_3D(loc, 0, 0, 0, 2) AS k FROM p ORDER BY id LIMIT 3",
                spatial3.iter().map(|(i, k)| row(i, k)).collect(),
            ),
        ]
    };
    let b = |v: bool| if v { "Bool(true)" } else { "Bool(false)" };
    let check = |db: &Database, tag: &str, cases: &[(&str, Vec<Vec<String>>)]| {
        for (sql, want) in cases {
            let (cols, got) = run(db, sql);
            assert!(!cols.is_empty(), "{tag} {sql}: 没有列名");
            assert_eq!(&got, want, "{tag} {sql}");
        }
    };
    for indexed in [false, true] {
        let (db, _d) = setup(indexed);
        let tag = |phase: &str| format!("[indexed={indexed} {phase}]");
        // 事务外: 最近的 3 个是 39、38、37; 最近的 2 个点是 0、1
        let mut outside = common.clone();
        outside.push((
            "SELECT id, (SELECT MAX(label) FROM g) AS m FROM v ORDER BY id DESC LIMIT 1 OFFSET 1",
            vec![row("38", "Text(ArcString(\"c\"))")],
        ));
        // 最近的 6 个: 39（g=0）、38（2）、37（1）、36（0）、35（2）、34（1）
        outside.push((
            "SELECT g, COUNT(*) FROM v WHERE KNN_SEARCH(emb, [1.0, 0.0], 6) GROUP BY g ORDER BY g LIMIT 2",
            vec![s2(&["0", "2"]), s2(&["1", "2"])],
        ));
        outside.extend(knn_flags(
            &[
                ("39", b(true)),
                ("38", b(true)),
                ("37", b(true)),
                ("36", b(false)),
            ],
            &[
                ("39", b(true)),
                ("38", b(true)),
                ("37", b(true)),
                ("36", b(false)),
            ],
            &[("0", b(true)), ("1", b(true)), ("2", b(false))],
        ));
        check(&db, &tag("事务外"), &outside);

        db.execute("BEGIN").unwrap();
        db.execute("INSERT INTO v VALUES (100, 9, '[1.0, 0.0]')")
            .unwrap();
        db.execute("INSERT INTO p VALUES (100, 9, POINT3D(0.01, 0, 0))")
            .unwrap();
        db.execute("UPDATE v SET emb = '[0.0, 1.0]' WHERE id = 39")
            .unwrap();
        // 最近的 3 个: 100、38、37（39 改远了）; 最近的 2 个点: 100、0
        let mut written = common.clone();
        // 新插入的 100 排在最前面
        written.push((
            "SELECT id, (SELECT MAX(label) FROM g) AS m FROM v ORDER BY id DESC LIMIT 1 OFFSET 1",
            vec![row("39", "Text(ArcString(\"c\"))")],
        ));
        // 最近的 6 个: 100（g=9）、38（2）、37（1）、36（0）、35（2）、34（1）
        written.push((
            "SELECT g, COUNT(*) FROM v WHERE KNN_SEARCH(emb, [1.0, 0.0], 6) GROUP BY g ORDER BY g LIMIT 2",
            vec![s2(&["0", "1"]), s2(&["1", "2"])],
        ));
        written.extend(knn_flags(
            &[
                ("100", b(true)),
                ("39", b(false)),
                ("38", b(true)),
                ("37", b(true)),
            ],
            &[
                ("100", b(true)),
                ("38", b(true)),
                ("37", b(true)),
                ("36", b(false)),
            ],
            &[("0", b(true)), ("1", b(false)), ("2", b(false))],
        ));
        check(&db, &tag("事务里"), &written);
        db.execute("COMMIT").unwrap();
        check(&db, &tag("COMMIT 之后"), &written);
    }
}
