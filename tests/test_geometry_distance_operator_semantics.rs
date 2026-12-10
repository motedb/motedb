//! 几何列上的距离运算符 `loc <-> POINT3D(x, y, z)` 在 SELECT / WHERE / 按 DESC 排序里
//! 求值成 NULL。**默认配置下即可复现**，向量化执行器开 / 关都一样，已发布的 0.18.6
//! 上同样复现（有没有空间索引都一样）。
//!
//! 按距离升序排序由空间索引的路径接手，结果是对的; 其余形状走按位置求值的路径，那里
//! 的 `<->` 只认向量 —— 同一个表达式:
//!
//! * `SELECT id, loc <-> POINT3D(0, 0, 0) AS d FROM q` 整列 NULL;
//! * `WHERE loc <-> POINT3D(0, 0, 0) < 1` 一行不剩;
//! * `ORDER BY loc <-> POINT3D(0, 0, 0) DESC` 的排序键全是 NULL，排出来的是扫描序 ——
//!   `… WHERE g = 0 ORDER BY loc <-> POINT3D(0, 0, 0) DESC LIMIT 1` 取到的是**最近**的
//!   那一行。
//!
//! 现在按位置求值的 `<->` 与完整求值器同一个算法（点几何之间的欧氏距离，2D 点抬到
//! z = 0），与 `ST_DISTANCE_3D` 的结果逐行相同。

use motedb::Database;
use tempfile::TempDir;

fn run(db: &Database, sql: &str) -> (Vec<String>, Vec<Vec<f64>>) {
    let r = db
        .execute(sql)
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .materialize()
        .unwrap_or_else(|e| panic!("{sql}: materialize: {e}"));
    let (cols, rows) = r
        .select_rows()
        .unwrap_or_else(|| panic!("{sql}: not a select"));
    let out = rows
        .iter()
        .map(|r| {
            r.iter()
                .map(|v| match v {
                    motedb::types::Value::Integer(i) => *i as f64,
                    motedb::types::Value::Float(f) => *f,
                    other => panic!("{sql}: {other:?} is not a number"),
                })
                .collect()
        })
        .collect();
    (cols.iter().map(|s| s.as_str().to_string()).collect(), out)
}

fn setup(indexed: bool) -> (Database, TempDir) {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    // 到原点的距离: 1 → 0.1、2 → 0.2、3 → 8.66、4 → 0.3
    db.execute("CREATE TABLE q (id INT PRIMARY KEY, g INT, loc GEOMETRY)")
        .unwrap();
    db.execute(
        "INSERT INTO q VALUES (1, 0, POINT3D(0.1, 0, 0)), (2, 1, POINT3D(0.2, 0, 0)), (3, 2, POINT3D(5, 5, 5)), (4, 0, POINT3D(0.3, 0, 0))",
    )
    .unwrap();
    if indexed {
        db.execute("CREATE SPATIAL INDEX qi ON q(loc)").unwrap();
        std::thread::sleep(std::time::Duration::from_secs(2));
    }
    (db, dir)
}

fn close(a: f64, b: f64) -> bool {
    (a - b).abs() < 1e-5
}

fn firsts(v: &[Vec<f64>]) -> Vec<f64> {
    v.iter().map(|r| r[0]).collect()
}

#[test]
fn geometry_distance_operator_in_select_and_where() {
    for indexed in [false, true] {
        let (db, _d) = setup(indexed);
        let t = format!("[indexed={indexed}]");
        let dists = [0.1, 0.2, 8.660254, 0.3];
        // SELECT: 与 ST_DISTANCE_3D 逐行相同
        let (_, got) = run(
            &db,
            "SELECT id, loc <-> POINT3D(0, 0, 0) AS d FROM q ORDER BY id",
        );
        for (r, d) in got.iter().zip(dists) {
            assert!(close(r[1], d), "{t} SELECT loc <-> POINT3D: {r:?}");
        }
        let (_, want) = run(
            &db,
            "SELECT id, ST_DISTANCE_3D(loc, 0, 0, 0) AS d FROM q ORDER BY id",
        );
        assert_eq!(got, want, "{t} `<->` 与 ST_DISTANCE_3D 的结果不同");
        // WHERE
        assert_eq!(
            firsts(
                &run(
                    &db,
                    "SELECT id FROM q WHERE loc <-> POINT3D(0, 0, 0) < 1 ORDER BY id"
                )
                .1
            ),
            vec![1.0, 2.0, 4.0],
            "{t} < 1"
        );
        assert_eq!(
            firsts(
                &run(
                    &db,
                    "SELECT id FROM q WHERE (loc <-> POINT3D(0, 0, 0)) < 1 ORDER BY id"
                )
                .1
            ),
            vec![1.0, 2.0, 4.0],
            "{t} 加括号"
        );
        assert_eq!(
            firsts(
                &run(
                    &db,
                    "SELECT id FROM q WHERE loc <-> POINT3D(0.1, 0, 0) = 0 ORDER BY id"
                )
                .1
            ),
            vec![1.0],
            "{t} = 0"
        );
        assert_eq!(
            firsts(
                &run(
                    &db,
                    "SELECT id FROM q WHERE loc <-> POINT3D(0, 0, 0) IS NOT NULL ORDER BY id"
                )
                .1
            ),
            vec![1.0, 2.0, 3.0, 4.0],
            "{t} IS NOT NULL"
        );
        assert_eq!(
            firsts(
                &run(
                    &db,
                    "SELECT COUNT(*) FROM q WHERE loc <-> POINT3D(0, 0, 0) < 1"
                )
                .1
            ),
            vec![3.0],
            "{t} COUNT(*)"
        );
        // 表起了别名
        assert_eq!(
            firsts(
                &run(
                    &db,
                    "SELECT q.id FROM q t WHERE t.loc <-> POINT3D(0, 0, 0) < 1 ORDER BY q.id"
                )
                .1
            ),
            vec![1.0, 2.0, 4.0],
            "{t} 带别名"
        );
        assert_eq!(
            firsts(
                &run(
                    &db,
                    "SELECT q.id, t.loc <-> POINT3D(0, 0, 0) AS d FROM q t ORDER BY q.id"
                )
                .1
            ),
            vec![1.0, 2.0, 3.0, 4.0],
            "{t} 带别名 SELECT"
        );
    }
}

#[test]
fn geometry_distance_operator_orders_descending() {
    for indexed in [false, true] {
        let (db, _d) = setup(indexed);
        let t = format!("[indexed={indexed}]");
        let cases = [
            (
                "SELECT id FROM q WHERE g = 0 ORDER BY loc <-> POINT3D(0, 0, 0) DESC",
                vec![4.0, 1.0],
            ),
            (
                "SELECT id FROM q WHERE g = 0 ORDER BY loc <-> POINT3D(0, 0, 0) DESC LIMIT 1",
                vec![4.0],
            ),
            (
                "SELECT id FROM q WHERE g = 0 ORDER BY ST_DISTANCE_3D(loc, 0, 0, 0) DESC",
                vec![4.0, 1.0],
            ),
            (
                "SELECT id FROM q ORDER BY loc <-> POINT3D(0, 0, 0) DESC",
                vec![3.0, 4.0, 2.0, 1.0],
            ),
            (
                "SELECT id FROM q ORDER BY loc <-> POINT3D(0, 0, 0) DESC LIMIT 1",
                vec![3.0],
            ),
            (
                "SELECT id FROM q ORDER BY loc <-> POINT3D(0, 0, 0), id",
                vec![1.0, 2.0, 4.0, 3.0],
            ),
            (
                "SELECT id FROM q ORDER BY loc <-> POINT3D(1, 0, 0) DESC LIMIT 2",
                vec![3.0, 1.0],
            ),
        ];
        for (sql, want) in cases {
            assert_eq!(firsts(&run(&db, sql).1), want, "{t} {sql}");
        }
        // 表起了别名
        assert_eq!(
            firsts(
                &run(
                    &db,
                    "SELECT q.id FROM q t WHERE t.g = 0 ORDER BY t.loc <-> POINT3D(0, 0, 0) DESC"
                )
                .1
            ),
            vec![4.0, 1.0],
            "{t} 带别名 DESC"
        );
    }
}

/// z 参与距离: `ST_POINT(x, y)` 抬到 z = 0（与 docs/10 的说法一致）。
#[test]
fn geometry_distance_operator_is_3d() {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    db.execute("CREATE TABLE r (id INT PRIMARY KEY, loc GEOMETRY)")
        .unwrap();
    db.execute(
        "INSERT INTO r VALUES (1, POINT3D(0, 0, 2)), (2, POINT3D(1, 0, 0)), (3, POINT(3, 4))",
    )
    .unwrap();
    let (_, got) = run(&db, "SELECT id, loc <-> POINT3D(0, 0, 0) AS d, ST_DISTANCE_3D(loc, 0, 0, 0) AS e FROM r ORDER BY id");
    let want = [[1.0, 2.0, 2.0], [2.0, 1.0, 1.0], [3.0, 5.0, 5.0]];
    for (r, w) in got.iter().zip(want.iter()) {
        for (g, wv) in r.iter().zip(w) {
            assert!(close(*g, *wv), "{r:?} vs {w:?}");
        }
    }
    assert_eq!(
        firsts(
            &run(
                &db,
                "SELECT id FROM r WHERE loc <-> POINT3D(0, 0, 0) <= 2 ORDER BY id"
            )
            .1
        ),
        vec![1.0, 2.0]
    );
    // 两列之间的距离（JOIN 上）一直是对的 —— 照旧
    let (db2, _d) = setup(false);
    assert_eq!(
        run(&db2, "SELECT a.id, b.id FROM q a JOIN q b ON a.id < b.id WHERE a.loc <-> b.loc < 0.5 ORDER BY a.id, b.id").1,
        vec![vec![1.0, 2.0], vec![1.0, 4.0], vec![2.0, 4.0]],
        "JOIN 里两列之间的距离"
    );
}

#[test]
fn geometry_distance_operator_inside_transaction_sees_own_writes() {
    for indexed in [false, true] {
        let (db, _d) = setup(indexed);
        let sqls = [
            "SELECT id FROM q WHERE loc <-> POINT3D(0, 0, 0) < 0.15 ORDER BY id",
            "SELECT id FROM q WHERE g = 0 ORDER BY loc <-> POINT3D(0, 0, 0) DESC",
            "SELECT id, loc <-> POINT3D(0, 0, 0) AS d FROM q WHERE id = 5",
        ];
        db.execute("BEGIN").unwrap();
        db.execute("INSERT INTO q VALUES (5, 0, POINT3D(0.05, 0, 0))")
            .unwrap();
        let in_txn: Vec<Vec<Vec<f64>>> = sqls.iter().map(|s| run(&db, s).1).collect();
        db.execute("COMMIT").unwrap();
        for (s, got) in sqls.iter().zip(in_txn.iter()) {
            assert_eq!(
                *got,
                run(&db, s).1,
                "[indexed={indexed}] 事务里的结果与 COMMIT 之后不同: {s}"
            );
        }
        assert_eq!(
            in_txn[0],
            vec![vec![1.0], vec![5.0]],
            "[indexed={indexed}] < 0.15"
        );
        assert_eq!(
            in_txn[1],
            vec![vec![4.0], vec![1.0], vec![5.0]],
            "[indexed={indexed}] DESC"
        );
        assert!(
            in_txn[2][0][1] > 0.0499 && in_txn[2][0][1] < 0.0501,
            "[indexed={indexed}] 新插入行的距离"
        );
    }
}
