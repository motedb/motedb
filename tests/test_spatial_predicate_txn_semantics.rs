//! 事务里的空间谓词（`ST_KNN_3D` / `ST_WITHIN_3D` / `ST_RADIUS_3D`）看不到本事务的
//! 写入: 这类语句此前留在直接读存储 / 空间索引的路径上 —— 新插入的点不参与、改过
//! 位置的点还按旧位置算、删掉的行还在。**默认配置下即可复现**，向量化执行器开 / 关
//! 都一样，已发布的 0.18.5 上同样复现（有无空间索引都一样）。
//!
//! 现在它们和 `KNN_SEARCH` / `MATCH` 一样改在"叠加了本事务写入的行集"上求值: 半径与
//! 包围盒按行值判定，近邻集合在叠加行集上精确算。期望值由测试自己维护的行模型
//! （行号 → 点）算出，事务里的结果与 COMMIT 之后的一致。

use motedb::Database;
use tempfile::TempDir;

/// 一行的模型: 行号、组、点
#[derive(Clone, Copy, Debug)]
struct P {
    id: i64,
    g: i64,
    x: f64,
    y: f64,
    z: f64,
}

fn dist2(p: &P, x: f64, y: f64, z: f64) -> f64 {
    (p.x - x).powi(2) + (p.y - y).powi(2) + (p.z - z).powi(2)
}

fn model() -> Vec<P> {
    // 各方向都不同的布局 —— 距离没有对称的并列
    (0..40)
        .map(|i| P {
            id: i,
            g: i % 3,
            x: (i as f64 / 39.0) * 4.0 - 2.0,
            y: ((i * 7) % 13) as f64 / 6.0 - 1.0,
            z: ((i * 5) % 11) as f64 / 5.0 - 1.0,
        })
        .collect()
}

fn after_writes(mut rows: Vec<P>) -> Vec<P> {
    // 39 挪到原点、改成组 9; 20 删掉; 100 插在离原点 0.2 处
    for p in rows.iter_mut() {
        if p.id == 39 {
            p.g = 9;
            p.x = 0.0;
            p.y = 0.0;
            p.z = 0.0;
        }
    }
    rows.retain(|p| p.id != 20);
    rows.push(P {
        id: 100,
        g: 9,
        x: 0.2,
        y: 0.0,
        z: 0.0,
    });
    rows
}

fn literal(p: &P) -> String {
    format!("({}, {}, POINT3D({}, {}, {}))", p.id, p.g, p.x, p.y, p.z)
}

fn ids(db: &Database, sql: &str) -> Vec<i64> {
    let r = db
        .execute(sql)
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .materialize()
        .unwrap_or_else(|e| panic!("{sql}: materialize: {e}"));
    let (_, rows) = r
        .select_rows()
        .unwrap_or_else(|| panic!("{sql}: not a select"));
    let mut v: Vec<i64> = rows
        .iter()
        .map(|r| match &r[0] {
            motedb::types::Value::Integer(i) => *i,
            other => panic!("{sql}: first column is {other:?}"),
        })
        .collect();
    v.sort_unstable();
    v
}

fn scalar(db: &Database, sql: &str) -> String {
    let r = db
        .execute(sql)
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .materialize()
        .unwrap_or_else(|e| panic!("{sql}: materialize: {e}"));
    let (_, rows) = r
        .select_rows()
        .unwrap_or_else(|| panic!("{sql}: not a select"));
    assert_eq!(rows.len(), 1, "{sql}");
    rows[0]
        .iter()
        .map(|v| format!("{v:?}"))
        .collect::<Vec<_>>()
        .join(", ")
}

fn sorted_ids(mut v: Vec<i64>) -> Vec<i64> {
    v.sort_unstable();
    v
}

fn check(db: &Database, phase: &str, rows: &[P]) {
    let radius = sorted_ids(
        rows.iter()
            .filter(|p| dist2(p, 0.0, 0.0, 0.0) <= 1.0)
            .map(|p| p.id)
            .collect(),
    );
    let mut by_dist: Vec<&P> = rows.iter().collect();
    by_dist.sort_by(|a, b| {
        dist2(a, 0.0, 0.0, 0.0)
            .partial_cmp(&dist2(b, 0.0, 0.0, 0.0))
            .unwrap()
            .then(a.id.cmp(&b.id))
    });
    let knn3 = sorted_ids(by_dist.iter().take(3).map(|p| p.id).collect());
    let knn6 = sorted_ids(by_dist.iter().take(6).map(|p| p.id).collect());
    let within = sorted_ids(
        rows.iter()
            .filter(|p| {
                (-0.5..=0.5).contains(&p.x)
                    && (-0.5..=0.5).contains(&p.y)
                    && (-0.5..=0.5).contains(&p.z)
            })
            .map(|p| p.id)
            .collect(),
    );
    macro_rules! eq {
        ($got:expr, $want:expr, $what:expr) => {
            assert_eq!($got, $want, "[{phase}] {}", $what)
        };
    }
    eq!(
        ids(db, "SELECT id FROM v WHERE ST_RADIUS_3D(loc, 0, 0, 0, 1.0)"),
        radius,
        "ST_RADIUS_3D"
    );
    eq!(
        ids(
            db,
            "SELECT id FROM v WHERE ST_RADIUS_3D(loc, 0, 0, 0, 1.0) AND g = 9"
        ),
        sorted_ids(
            rows.iter()
                .filter(|p| p.g == 9 && dist2(p, 0.0, 0.0, 0.0) <= 1.0)
                .map(|p| p.id)
                .collect(),
        ),
        "ST_RADIUS_3D AND g = 9"
    );
    eq!(
        scalar(
            db,
            "SELECT COUNT(*) FROM v WHERE ST_RADIUS_3D(loc, 0, 0, 0, 1.0)"
        ),
        format!("Integer({})", radius.len()),
        "COUNT(*) over ST_RADIUS_3D"
    );
    eq!(
        ids(
            db,
            "SELECT id FROM v WHERE ST_WITHIN_3D(loc, -0.5, -0.5, -0.5, 0.5, 0.5, 0.5)"
        ),
        within,
        "ST_WITHIN_3D"
    );
    eq!(
        ids(db, "SELECT id FROM v WHERE ST_KNN_3D(loc, 0, 0, 0, 3)"),
        knn3,
        "ST_KNN_3D k = 3"
    );
    eq!(
        ids(
            db,
            "SELECT id FROM v WHERE ST_KNN_3D(loc, 0, 0, 0, 3) ORDER BY id"
        ),
        knn3,
        "ST_KNN_3D k = 3 ORDER BY id"
    );
    eq!(
        ids(db, "SELECT id FROM v WHERE ST_KNN_3D(loc, 0, 0, 0, 6)"),
        knn6,
        "ST_KNN_3D k = 6"
    );
    eq!(
        ids(
            db,
            "SELECT id FROM v WHERE ST_KNN_3D(loc, 0, 0, 0, 6) AND g = 9"
        ),
        sorted_ids(
            by_dist
                .iter()
                .take(6)
                .filter(|p| p.g == 9)
                .map(|p| p.id)
                .collect()
        ),
        "ST_KNN_3D AND g = 9"
    );
    eq!(
        scalar(
            db,
            "SELECT COUNT(*) FROM v WHERE NOT ST_KNN_3D(loc, 0, 0, 0, 3)"
        ),
        format!("Integer({})", rows.len() - 3),
        "NOT ST_KNN_3D"
    );
    eq!(
        ids(
            db,
            "SELECT id FROM v WHERE ST_KNN_3D(loc, 0, 0, 0, 6) ORDER BY id LIMIT 2 OFFSET 1"
        ),
        knn6[1..3].to_vec(),
        "ST_KNN_3D ORDER BY id LIMIT 2 OFFSET 1"
    );
    eq!(
        scalar(
            db,
            "SELECT COUNT(*), SUM(id) FROM v WHERE ST_RADIUS_3D(loc, 0, 0, 0, 1.0)"
        ),
        format!(
            "Integer({}), Integer({})",
            radius.len(),
            radius.iter().sum::<i64>()
        ),
        "COUNT / SUM over ST_RADIUS_3D"
    );
    eq!(
        scalar(
            db,
            "SELECT g, COUNT(*) AS n FROM v WHERE ST_KNN_3D(loc, 0, 0, 0, 6) GROUP BY g ORDER BY g LIMIT 1"
        ),
        {
            let first_g = by_dist.iter().take(6).map(|p| p.g).min().unwrap();
            let n = by_dist.iter().take(6).filter(|p| p.g == first_g).count();
            format!("Integer({first_g}), Integer({n})")
        },
        "GROUP BY over ST_KNN_3D"
    );
    // 不带 ORDER BY 的裸 ST_KNN_3D: 最近的一行先出
    let r = db
        .execute("SELECT id FROM v WHERE ST_KNN_3D(loc, 0, 0, 0, 3)")
        .unwrap()
        .materialize()
        .unwrap();
    let (_, first) = r.select_rows().unwrap();
    assert_eq!(first.len(), 3, "[{phase}] bare ST_KNN_3D returns k rows");
    assert_eq!(
        ids(
            db,
            "SELECT id FROM v WHERE ST_KNN_3D(loc, 0, 0, 0, 3) LIMIT 2"
        ),
        sorted_ids(by_dist.iter().take(2).map(|p| p.id).collect()),
        "ST_KNN_3D LIMIT 2"
    );
}

fn setup(indexed: bool) -> (Database, TempDir) {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    db.execute("CREATE TABLE v (id INT PRIMARY KEY, g INT, loc GEOMETRY)")
        .unwrap();
    let m = model();
    let values: Vec<String> = m.iter().map(literal).collect();
    db.execute(&format!("INSERT INTO v VALUES {}", values.join(", ")))
        .unwrap();
    if indexed {
        db.execute("CREATE SPATIAL INDEX si ON v(loc)").unwrap();
        // 异步建索引
        std::thread::sleep(std::time::Duration::from_secs(2));
    }
    (db, dir)
}

/// 事务里的空间谓词看到本事务的 UPDATE / DELETE / INSERT，结果与 COMMIT 之后一致。
#[test]
fn spatial_predicates_see_the_transaction_s_own_writes() {
    for indexed in [true, false] {
        let (db, _dir) = setup(indexed);
        let phase = if indexed { "indexed" } else { "no index" };
        db.execute("CHECKPOINT").unwrap();
        let before = model();
        check(&db, &format!("{phase}/before"), &before);

        db.execute("BEGIN").unwrap();
        db.execute("UPDATE v SET g = 9, loc = POINT3D(0, 0, 0) WHERE id = 39")
            .unwrap();
        db.execute("DELETE FROM v WHERE id = 20").unwrap();
        db.execute("INSERT INTO v VALUES (100, 9, POINT3D(0.2, 0, 0))")
            .unwrap();
        check(&db, &format!("{phase}/in txn"), &after_writes(model()));
        db.execute("COMMIT").unwrap();
        check(
            &db,
            &format!("{phase}/after COMMIT"),
            &after_writes(model()),
        );
    }
}

/// 刚写入、还没刷盘时就开始事务（表里只有写缓冲，叠加行集照样成立）。
#[test]
fn spatial_predicates_in_a_transaction_before_any_flush() {
    let (db, _dir) = setup(false);
    db.execute("BEGIN").unwrap();
    db.execute("INSERT INTO v VALUES (100, 9, POINT3D(0, 0, 0))")
        .unwrap();
    check(&db, "buffered/in txn", &{
        let mut m = model();
        m.push(P {
            id: 100,
            g: 9,
            x: 0.0,
            y: 0.0,
            z: 0.0,
        });
        m
    });
    db.execute("ROLLBACK").unwrap();
    check(&db, "buffered/after ROLLBACK", &model());
}
