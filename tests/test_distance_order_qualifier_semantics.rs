//! 按距离排序 / 索引谓词的语句里，列名带表名或别名限定（`t.emb`、`v.emb`）、或者表
//! 起了别名而限定名写的是表名（`SELECT q.id FROM q t`）时的结果。
//!
//! 0.18.6 上: 向量距离排序只认裸列名 —— `ORDER BY t.emb <-> '[1, 0]'` 返回 0 行，或者
//! 行数对了而 `SELECT t.id` 整列 NULL; 有空间索引时带别名的 `ST_DISTANCE_3D(t.loc, …)`
//! 排序同样出 NULL。索引谓词（`ST_KNN_3D(t.loc, …)`、`MATCH(t.body, …)`、
//! `KNN_SEARCH(t.emb, …)`）带上别名就找不到列，0 行。表起别名后用表名限定 SELECT /
//! GROUP BY 的列，投影成 NULL 或者报列不存在。
//!
//! 同一类问题还出在三处（0.18.6）: `ST_RADIUS_3D(t.loc, …)` / `ST_WITHIN_3D(t.loc, …)`
//! 取列时只认裸列名，列一带限定就当作 NULL、整行不匹配（取反则全匹配）; SELECT 列表
//! 里这两个谓词报 "Column not found: t.loc"; `KNN_DISTANCE(col, vec)` 没接进表达式
//! 求值器，报 "unsupported expression: KnnDistance"。
//!
//! 现在语句入口把限定名统一成别名，各条路径只见到一种写法; 空间半径 / 范围谓词与
//! `KNN_DISTANCE` 走和其它表达式相同的列解析（`KNN_DISTANCE(col, vec)` 就是
//! `col <-> vec`）; 输出列名照旧（单表照书写，JOIN 不带前缀）。期望值由测试里的行
//! 模型算出。

use motedb::Database;
use tempfile::TempDir;

/// 一行向量表的模型
#[derive(Clone, Copy, Debug)]
struct V {
    id: i64,
    g: i64,
    x: f64,
    y: f64,
}

fn vec_model() -> Vec<V> {
    (0..40)
        .map(|i| V {
            id: i,
            g: i % 3,
            x: i as f64 / 40.0,
            y: 1.0 - i as f64 / 40.0,
        })
        .collect()
}

fn l2(v: &V, qx: f64, qy: f64) -> f64 {
    ((v.x - qx).powi(2) + (v.y - qy).powi(2)).sqrt()
}

fn cosine(v: &V, qx: f64, qy: f64) -> f64 {
    let dot = v.x * qx + v.y * qy;
    let n = (v.x * v.x + v.y * v.y).sqrt() * (qx * qx + qy * qy).sqrt();
    1.0 - dot / n
}

fn nearest(rows: &[&V], d: impl Fn(&V) -> f64, n: usize) -> Vec<i64> {
    let mut v: Vec<&V> = rows.to_vec();
    v.sort_by(|a, b| d(a).partial_cmp(&d(b)).unwrap());
    v.iter().take(n).map(|r| r.id).collect()
}

/// 一行空间表的模型
#[derive(Clone, Copy, Debug)]
struct P {
    id: i64,
    g: i64,
    x: f64,
}

fn spatial_model() -> Vec<P> {
    (0..40)
        .map(|i| P {
            id: i,
            g: i % 3,
            x: i as f64 / 40.0,
        })
        .collect()
}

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
                        motedb::types::Value::Text(t) => t.as_str().to_string(),
                        other => format!("{other:?}"),
                    })
                    .collect()
            })
            .collect(),
    )
}

fn ids(db: &Database, sql: &str) -> Vec<i64> {
    run(db, sql)
        .1
        .iter()
        .map(|r| {
            r[0].parse::<i64>()
                .unwrap_or_else(|e| panic!("{sql}: first column {:?} is not an integer: {e}", r[0]))
        })
        .collect()
}

fn setup_vec(indexed: bool) -> (Database, TempDir) {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    db.execute("CREATE TABLE v (id INT PRIMARY KEY, g INT, emb VECTOR(2))")
        .unwrap();
    let values: Vec<String> = vec_model()
        .iter()
        .map(|v| format!("({}, {}, '[{}, {}]')", v.id, v.g, v.x, v.y))
        .collect();
    db.execute(&format!("INSERT INTO v VALUES {}", values.join(", ")))
        .unwrap();
    if indexed {
        db.execute("CREATE VECTOR INDEX vi ON v(emb)").unwrap();
        std::thread::sleep(std::time::Duration::from_secs(3));
    }
    (db, dir)
}

fn setup_spatial(indexed: bool) -> (Database, TempDir) {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    db.execute("CREATE TABLE p (id INT PRIMARY KEY, g INT, loc GEOMETRY)")
        .unwrap();
    let values: Vec<String> = spatial_model()
        .iter()
        .map(|p| format!("({}, {}, POINT3D({}, 0, 0))", p.id, p.g, p.x))
        .collect();
    db.execute(&format!("INSERT INTO p VALUES {}", values.join(", ")))
        .unwrap();
    if indexed {
        db.execute("CREATE SPATIAL INDEX si ON p(loc)").unwrap();
        std::thread::sleep(std::time::Duration::from_secs(2));
    }
    (db, dir)
}

macro_rules! eq {
    ($got:expr, $want:expr, $what:expr) => {
        assert_eq!($got, $want, "{}", $what)
    };
}

/// 向量距离排序: 限定名 / 别名的各种写法与裸列名的写法同一个结果。
#[test]
fn vector_distance_order_with_qualified_or_aliased_column() {
    let rows = vec_model();
    let refs: Vec<&V> = rows.iter().collect();
    let asc = nearest(&refs, |v| l2(v, 1.0, 0.0), 3);
    eq!(asc, vec![39, 38, 37], "模型的近 3 个");
    for indexed in [false, true] {
        let (db, _d) = setup_vec(indexed);
        for phase in ["buffer", "checkpoint"] {
            if phase == "checkpoint" {
                db.execute("CHECKPOINT").unwrap();
            }
            let tag = format!("[indexed={indexed} {phase}]");
            let forms = [
                // (SQL, 期望的 id)
                (
                    "SELECT id FROM v ORDER BY emb <-> '[1, 0]' LIMIT 3",
                    asc.clone(),
                ),
                (
                    "SELECT t.id FROM v t ORDER BY t.emb <-> '[1, 0]' LIMIT 3",
                    asc.clone(),
                ),
                (
                    "SELECT id FROM v t ORDER BY t.emb <-> '[1, 0]' LIMIT 3",
                    asc.clone(),
                ),
                (
                    "SELECT v.id FROM v ORDER BY v.emb <-> '[1, 0]' LIMIT 3",
                    asc.clone(),
                ),
                (
                    "SELECT id FROM v ORDER BY v.emb <-> '[1, 0]' LIMIT 3",
                    asc.clone(),
                ),
                (
                    "SELECT t.id FROM v AS t ORDER BY emb <-> '[1, 0]' LIMIT 3",
                    asc.clone(),
                ),
                // 表起了别名，SELECT 里用表名限定
                (
                    "SELECT v.id FROM v t ORDER BY t.emb <-> '[1, 0]' LIMIT 3",
                    asc.clone(),
                ),
                (
                    "SELECT V.id FROM v t ORDER BY T.emb <-> '[1, 0]' LIMIT 3",
                    asc.clone(),
                ),
                (
                    "SELECT t.id FROM v t ORDER BY t.emb <=> '[1, 0]' LIMIT 3",
                    nearest(&refs, |v| cosine(v, 1.0, 0.0), 3),
                ),
                (
                    "SELECT t.id FROM v t ORDER BY t.emb <-> '[0, 1]' LIMIT 2",
                    nearest(&refs, |v| l2(v, 0.0, 1.0), 2),
                ),
                (
                    "SELECT t.id, t.g FROM v t WHERE t.g = 0 ORDER BY t.emb <-> '[1, 0]' LIMIT 3",
                    nearest(
                        &(refs
                            .iter()
                            .copied()
                            .filter(|v| v.g == 0)
                            .collect::<Vec<_>>()),
                        |v| l2(v, 1.0, 0.0),
                        3,
                    ),
                ),
            ];
            for (sql, want) in &forms {
                eq!(ids(&db, sql), *want, format!("{tag} {sql}"));
            }
            let (cols, got) = run(
                &db,
                "SELECT g, t.id FROM v t ORDER BY t.emb <-> '[1, 0]' LIMIT 3",
            );
            let want: Vec<Vec<String>> = asc
                .iter()
                .map(|&id| {
                    let v = rows.iter().find(|v| v.id == id).unwrap();
                    vec![v.g.to_string(), id.to_string()]
                })
                .collect();
            eq!(got, want, format!("{tag} SELECT g, t.id"));
            eq!(cols, vec!["g", "t.id"], format!("{tag} 输出列名"));
            eq!(
                run(
                    &db,
                    "SELECT t.id FROM v t ORDER BY t.emb <-> '[1, 0]' LIMIT 3"
                )
                .0,
                vec!["t.id"],
                format!("{tag} 别名限定的输出列名")
            );
            eq!(
                run(
                    &db,
                    "SELECT v.id FROM v t ORDER BY t.emb <-> '[1, 0]' LIMIT 3"
                )
                .0,
                vec!["v.id"],
                format!("{tag} 表名限定的输出列名照书写")
            );
        }
    }
}

/// 空间距离排序: 同上。
#[test]
fn spatial_distance_order_with_qualified_or_aliased_column() {
    let rows = spatial_model();
    // 到原点的距离就是 x（点都在 x 轴上）
    let mut by_dist: Vec<&P> = rows.iter().collect();
    by_dist.sort_by(|a, b| a.x.partial_cmp(&b.x).unwrap());
    let asc: Vec<i64> = by_dist.iter().take(3).map(|p| p.id).collect();
    let far: Vec<i64> = by_dist.iter().rev().take(3).map(|p| p.id).collect();
    for indexed in [false, true] {
        let (db, _d) = setup_spatial(indexed);
        let tag = format!("[indexed={indexed}]");
        let forms = [
            (
                "SELECT id FROM p ORDER BY loc <-> POINT3D(0, 0, 0) LIMIT 3",
                asc.clone(),
            ),
            (
                "SELECT id FROM p ORDER BY ST_DISTANCE_3D(loc, 0, 0, 0) LIMIT 3",
                asc.clone(),
            ),
            (
                "SELECT t.id FROM p t ORDER BY ST_DISTANCE_3D(t.loc, 0, 0, 0) LIMIT 3",
                asc.clone(),
            ),
            (
                "SELECT id FROM p t ORDER BY ST_DISTANCE_3D(t.loc, 0, 0, 0) LIMIT 3",
                asc.clone(),
            ),
            (
                "SELECT p.id FROM p ORDER BY p.loc <-> POINT3D(0, 0, 0) LIMIT 3",
                asc.clone(),
            ),
            (
                "SELECT t.id FROM p t ORDER BY t.loc <-> POINT3D(0, 0, 0) LIMIT 3",
                asc.clone(),
            ),
            (
                "SELECT t.id FROM p AS t ORDER BY ST_DISTANCE_3D(loc, 0, 0, 0) LIMIT 3",
                asc.clone(),
            ),
            (
                "SELECT t.id FROM p t ORDER BY ST_DISTANCE_3D(t.loc, 1, 0, 0) LIMIT 3",
                far.clone(),
            ),
            (
                "SELECT p.id, p.g FROM p t ORDER BY ST_DISTANCE_3D(t.loc, 0, 0, 0) LIMIT 2",
                vec![0, 1],
            ),
            (
                "SELECT p.id, p.g FROM p t ORDER BY t.loc <-> POINT3D(0, 0, 0) LIMIT 2",
                vec![0, 1],
            ),
        ];
        for (sql, want) in &forms {
            eq!(ids(&db, sql), *want, format!("{tag} {sql}"));
        }
        let (_, got) = run(
            &db,
            "SELECT p.id, p.g FROM p t ORDER BY t.loc <-> POINT3D(0, 0, 0) LIMIT 2",
        );
        eq!(
            got,
            vec![
                vec!["0".to_string(), "0".to_string()],
                vec!["1".to_string(), "1".to_string()]
            ],
            format!("{tag} SELECT p.id, p.g")
        );
        // 输出列名: 表名限定的照书写，别名限定的也是
        eq!(
            run(
                &db,
                "SELECT t.id FROM p t ORDER BY ST_DISTANCE_3D(t.loc, 0, 0, 0) LIMIT 3"
            )
            .0,
            vec!["t.id"],
            format!("{tag} 列名")
        );
        eq!(
            run(
                &db,
                "SELECT p.id FROM p t ORDER BY ST_DISTANCE_3D(t.loc, 0, 0, 0) LIMIT 3"
            )
            .0,
            vec!["p.id"],
            format!("{tag} 列名")
        );
    }
}

/// 表起别名后，索引谓词 / 投影 / 分组里用表名或别名限定列。
#[test]
fn index_predicates_and_groups_with_aliased_table() {
    for indexed in [false, true] {
        let dir = TempDir::new().unwrap();
        let db = Database::create(dir.path()).unwrap();
        db.execute("CREATE TABLE q (id INT PRIMARY KEY, g INT, loc GEOMETRY)")
            .unwrap();
        db.execute(
            "INSERT INTO q VALUES (1, 0, POINT3D(0.1, 0, 0)), (2, 1, POINT3D(0.2, 0, 0)), (3, 2, POINT3D(5, 5, 5)), (4, 0, POINT3D(0.3, 0, 0))",
        )
        .unwrap();
        db.execute("CREATE TABLE d (id INT PRIMARY KEY, g INT, body TEXT)")
            .unwrap();
        db.execute(
            "INSERT INTO d VALUES (1, 0, 'x1 alpha'), (2, 1, 'x1 beta'), (3, 2, 'y gamma'), (4, 0, 'x2 delta')",
        )
        .unwrap();
        let values: Vec<String> = vec_model()
            .iter()
            .map(|v| format!("({}, {}, '[{}, {}]')", v.id, v.g, v.x, v.y))
            .collect();
        db.execute("CREATE TABLE v (id INT PRIMARY KEY, g INT, emb VECTOR(2))")
            .unwrap();
        db.execute(&format!("INSERT INTO v VALUES {}", values.join(", ")))
            .unwrap();
        if indexed {
            db.execute("CREATE SPATIAL INDEX qi ON q(loc)").unwrap();
            db.execute("CREATE TEXT INDEX ti ON d(body)").unwrap();
            db.execute("CREATE VECTOR INDEX vi ON v(emb)").unwrap();
            std::thread::sleep(std::time::Duration::from_secs(3));
        }
        let tag = format!("[indexed={indexed}]");
        let knn2 = vec![1, 2];
        let forms = [
            // 对照: 简单查询里表名限定一直是对的
            ("SELECT q.id FROM q t WHERE id IN (1, 2)", vec![1, 2]),
            ("SELECT q.id, q.g FROM q t WHERE g <= 1 ORDER BY q.id", vec![1, 2, 4]),
            // 空间谓词，列带别名 / 表名 / 不带限定
            ("SELECT t.id FROM q WHERE ST_KNN_3D(q.loc, 0, 0, 0, 2)", knn2.clone()),
            ("SELECT q.id FROM q t WHERE ST_KNN_3D(t.loc, 0, 0, 0, 2) ORDER BY q.id", knn2.clone()),
            ("SELECT q.id FROM q t WHERE ST_KNN_3D(q.loc, 0, 0, 0, 2) ORDER BY q.id", knn2.clone()),
            ("SELECT q.id FROM q t WHERE ST_KNN_3D(loc, 0, 0, 0, 2) ORDER BY q.id", knn2.clone()),
            ("SELECT t.id FROM q WHERE ST_RADIUS_3D(t.loc, 0, 0, 0, 0.25) ORDER BY t.id", knn2.clone()),
            (
                "SELECT q.id FROM q t WHERE ST_WITHIN_3D(t.loc, -1, -1, -1, 1, 1, 1) ORDER BY q.id",
                vec![1, 2, 4],
            ),
            (
                "SELECT q.id FROM q t WHERE ST_WITHIN_3D(t.loc, -1, -1, -1, 0.25, 1, 1) ORDER BY q.id",
                knn2.clone(),
            ),
            (
                "SELECT q.id FROM q t WHERE NOT ST_RADIUS_3D(t.loc, 0, 0, 0, 0.25) ORDER BY q.id",
                vec![3, 4],
            ),
            // 限定名与 FROM 对不上（FROM 没起别名）: 与其它表达式一样剥掉限定名解析，
            // 不静默返回 0 行
            (
                "SELECT id FROM q WHERE ST_WITHIN_3D(t.loc, -1, -1, -1, 1, 1, 1) ORDER BY id",
                vec![1, 2, 4],
            ),
            // 全文谓词
            ("SELECT d.id FROM d t WHERE MATCH(t.body, 'x1') ORDER BY d.id", knn2.clone()),
            ("SELECT d.id FROM d t WHERE MATCH(d.body, 'x1') ORDER BY d.id", knn2.clone()),
            ("SELECT d.id FROM d t WHERE MATCH(body, 'x1') ORDER BY d.id", knn2.clone()),
            // 向量谓词
            (
                "SELECT v.id FROM v t WHERE KNN_SEARCH(t.emb, [1.0, 0.0], 2) ORDER BY v.id",
                vec![38, 39],
            ),
            (
                "SELECT v.id FROM v t WHERE KNN_SEARCH(v.emb, [1.0, 0.0], 2) ORDER BY v.id",
                vec![38, 39],
            ),
            // 聚合 / 分组
            ("SELECT COUNT(*) FROM q t WHERE ST_KNN_3D(t.loc, 0, 0, 0, 2)", vec![2]),
            ("SELECT COUNT(*) FROM d t WHERE MATCH(body, 'x1')", vec![2]),
            (
                "SELECT q.g FROM q t WHERE ST_KNN_3D(t.loc, 0, 0, 0, 3) GROUP BY q.g ORDER BY q.g",
                vec![0, 1],
            ),
            ("SELECT d.g FROM d t WHERE MATCH(body, 'x1') GROUP BY d.g ORDER BY d.g", vec![0, 1]),
            (
                "SELECT v.g FROM v t WHERE KNN_SEARCH(t.emb, [1.0, 0.0], 3) GROUP BY v.g ORDER BY v.g",
                vec![0, 1, 2],
            ),
            ("SELECT q.g FROM q t GROUP BY q.g ORDER BY q.g", vec![0, 1, 2]),
            ("SELECT q.id FROM q t GROUP BY q.id, q.g HAVING q.id <= 2 ORDER BY q.id", vec![1, 2]),
            (
                "SELECT COUNT(*) FROM q t WHERE ST_RADIUS_3D(t.loc, 0, 0, 0, 0.25)",
                vec![2],
            ),
            (
                "SELECT q.g FROM q t WHERE ST_RADIUS_3D(t.loc, 0, 0, 0, 0.25) GROUP BY q.g ORDER BY q.g",
                vec![0, 1],
            ),
            // KNN_DISTANCE(col, [vec]) 与 col <-> [vec] 是同一个表达式
            (
                "SELECT id FROM v WHERE KNN_DISTANCE(emb, [1.0, 0.0]) < 0.2 ORDER BY id",
                vec![35, 36, 37, 38, 39],
            ),
            (
                "SELECT v.id FROM v t WHERE KNN_DISTANCE(t.emb, '[1.0, 0.0]') < 0.2 ORDER BY v.id",
                vec![35, 36, 37, 38, 39],
            ),
            (
                "SELECT id FROM v WHERE KNN_DISTANCE(v.emb, [1.0, 0.0]) < 0.2 ORDER BY id",
                vec![35, 36, 37, 38, 39],
            ),
            ("SELECT COUNT(*) FROM v WHERE KNN_DISTANCE(emb, [1.0, 0.0]) < 0.2", vec![5]),
            (
                "SELECT id FROM v ORDER BY KNN_DISTANCE(emb, [1.0, 0.0]) LIMIT 2",
                vec![39, 38],
            ),
            // SELECT 里的距离表达式 + 按别名排序
            (
                "SELECT t.id, ST_DISTANCE_3D(t.loc, 0, 0, 0) AS dd FROM q t ORDER BY dd",
                vec![1, 2, 4, 3],
            ),
            (
                "SELECT q.id, ST_DISTANCE_3D(t.loc, 0, 0, 0) AS dd FROM q t ORDER BY dd",
                vec![1, 2, 4, 3],
            ),
            ("SELECT q.id FROM q t ORDER BY t.loc <-> POINT3D(0, 0, 0) LIMIT 2", knn2.clone()),
            // 限定名的大小写与别名 / 表名不同
            ("SELECT Q.id, Q.g FROM q T WHERE T.g <= 1 ORDER BY Q.id", vec![1, 2, 4]),
            // 派生表里的同一条查询
            (
                "SELECT id FROM (SELECT q.id FROM q t WHERE ST_KNN_3D(t.loc, 0, 0, 0, 2)) x ORDER BY id",
                knn2.clone(),
            ),
        ];
        for (sql, want) in &forms {
            eq!(ids(&db, sql), *want, format!("{tag} {sql}"));
        }
        let (_, got) = run(
            &db,
            "SELECT d.id, d.body FROM d t WHERE MATCH(body, 'x1') ORDER BY d.id",
        );
        eq!(
            got,
            vec![
                vec!["1".to_string(), "x1 alpha".to_string()],
                vec!["2".to_string(), "x1 beta".to_string()]
            ],
            format!("{tag} SELECT d.id, d.body")
        );
        // SELECT 列表里的空间谓词 / 距离（0.18.6: "Column not found: t.loc"、
        // "unsupported expression: KnnDistance"）
        let (cols, got) = run(
            &db,
            "SELECT t.id, ST_RADIUS_3D(t.loc, 0, 0, 0, 0.25) AS r, ST_WITHIN_3D(t.loc, -1, -1, -1, 1, 1, 1) AS w FROM q t ORDER BY t.id",
        );
        eq!(cols, vec!["t.id", "r", "w"], format!("{tag} 列名"));
        let b = |v: bool| format!("Bool({v})");
        eq!(
            got,
            vec![
                vec!["1".to_string(), b(true), b(true)],
                vec!["2".to_string(), b(true), b(true)],
                vec!["3".to_string(), b(false), b(false)],
                vec!["4".to_string(), b(false), b(true)],
            ],
            format!("{tag} SELECT 里的 ST_RADIUS_3D / ST_WITHIN_3D")
        );
        let (cols, got) = run(
            &db,
            "SELECT t.id, KNN_DISTANCE(t.emb, [1.0, 0.0]) AS d FROM v t WHERE t.id = 39",
        );
        eq!(cols, vec!["t.id", "d"], format!("{tag} KNN_DISTANCE 列名"));
        eq!(
            got,
            vec![vec!["39".to_string(), "0.0354".to_string()]],
            format!("{tag} SELECT 里的 KNN_DISTANCE")
        );
        let (_, got) = run(
            &db,
            "SELECT t.id, ST_RADIUS_3D(t.loc, 0, 0, 0, 0.25) AS r FROM q t WHERE NOT ST_RADIUS_3D(t.loc, 0, 0, 0, 0.25) ORDER BY t.id",
        );
        eq!(
            got,
            vec![
                vec!["3".to_string(), b(false)],
                vec!["4".to_string(), b(false)]
            ],
            format!("{tag} WHERE 里取反")
        );
        let (cols, got) = run(
            &db,
            "SELECT q.g, COUNT(*) FROM q t GROUP BY q.g ORDER BY q.g",
        );
        eq!(cols, vec!["q.g", "COUNT(*)"], format!("{tag} 分组列名"));
        eq!(
            got,
            [vec!["0", "2"], vec!["1", "1"], vec!["2", "1"]]
                .iter()
                .map(|r| r.iter().map(|s| s.to_string()).collect::<Vec<String>>())
                .collect::<Vec<_>>(),
            format!("{tag} 按表名限定的列分组")
        );
        let (cols, got) = run(
            &db,
            "SELECT q.g, COUNT(*) FROM q t WHERE ST_KNN_3D(t.loc, 0, 0, 0, 3) GROUP BY q.g ORDER BY q.g",
        );
        eq!(
            got,
            vec![vec!["0", "2"], vec!["1", "1"]],
            format!("{tag} 近 3 个按 g 分组")
        );
        eq!(cols, vec!["q.g", "COUNT(*)"], format!("{tag} 列名"));

        // 事务里: 新插入的点最近
        db.execute("BEGIN").unwrap();
        db.execute("INSERT INTO q VALUES (5, 9, POINT3D(0.01, 0, 0))")
            .unwrap();
        db.execute("INSERT INTO d VALUES (5, 9, 'x1 epsilon')")
            .unwrap();
        db.execute("INSERT INTO v VALUES (100, 9, '[1.0, 0.0]')")
            .unwrap();
        let txn_forms = [
            (
                "SELECT q.id FROM q t WHERE ST_KNN_3D(t.loc, 0, 0, 0, 2) ORDER BY q.id",
                vec![1, 5],
            ),
            (
                "SELECT q.id FROM q t WHERE ST_RADIUS_3D(t.loc, 0, 0, 0, 0.25) ORDER BY q.id",
                vec![1, 2, 5],
            ),
            (
                "SELECT d.id FROM d t WHERE MATCH(t.body, 'x1') ORDER BY d.id",
                vec![1, 2, 5],
            ),
            (
                "SELECT v.id FROM v t WHERE KNN_SEARCH(t.emb, [1.0, 0.0], 2) ORDER BY v.id",
                vec![39, 100],
            ),
            (
                "SELECT v.id FROM v t ORDER BY t.emb <-> '[1, 0]' LIMIT 3",
                vec![100, 39, 38],
            ),
            (
                "SELECT v.id FROM v t WHERE t.g = 0 ORDER BY t.emb <-> '[1, 0]' LIMIT 3",
                vec![39, 36, 33],
            ),
        ];
        for (sql, want) in &txn_forms {
            eq!(ids(&db, sql), *want, format!("{tag} [txn] {sql}"));
        }
        db.execute("COMMIT").unwrap();
        for (sql, want) in &txn_forms {
            eq!(ids(&db, sql), *want, format!("{tag} [after commit] {sql}"));
        }
    }
}
