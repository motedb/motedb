//! 事务里按距离排序的查询看不到本事务的写入。**默认配置下即可复现**，向量化执行器
//! 开 / 关都一样，已发布的 0.18.6 上同样复现（行在写缓冲里、CHECKPOINT 之后、建了
//! 向量 / 空间索引都一样）。
//!
//! * `ORDER BY emb <-> '[1, 0]' LIMIT 3`、`ORDER BY emb <=> …`、`ORDER BY loc <->
//!   POINT3D(…)`、`ORDER BY ST_DISTANCE_3D(…)` 升序带 LIMIT（含 SELECT 里起别名
//!   `… AS d` 再 `ORDER BY d` 的写法）: 由向量 / 空间索引的快路径接手，查的是已提交
//!   的索引与段 —— 新插入的行不参与近邻、删掉的行还在、改过的行按旧值排。
//! * 不带 WHERE 的 `ORDER BY <距离> DESC [LIMIT n]`: 落在通用物化路径上，那里的取行
//!   只读已落盘的段。
//!
//! 现在这类语句改在"叠加了本事务写入的行集"上按距离精确排序（见
//! `needs_txn_overlay_route`），通用物化路径的单表取行在事务里也叠加写入。期望值由
//! 测试里的行模型算出，事务里的结果与 COMMIT 之后的一致。

use motedb::Database;
use tempfile::TempDir;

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

/// 39 的向量改到离查询点最远的地方（余弦距离也最大）; 38 删掉; 100 插在查询点上
fn vec_after_writes(mut rows: Vec<V>) -> Vec<V> {
    for v in rows.iter_mut() {
        if v.id == 39 {
            v.x = -0.1;
            v.y = 1.2;
        }
    }
    rows.retain(|v| v.id != 38);
    rows.push(V {
        id: 100,
        g: 9,
        x: 1.0,
        y: 0.0,
    });
    rows
}

fn v_l2(v: &V) -> f64 {
    ((v.x - 1.0).powi(2) + v.y * v.y).sqrt()
}

fn v_cosine(v: &V) -> f64 {
    let n = (v.x * v.x + v.y * v.y).sqrt();
    1.0 - v.x / n
}

#[derive(Clone, Copy, Debug)]
struct P {
    id: i64,
    g: i64,
    xyz: [f64; 3],
}

fn spatial_model() -> Vec<P> {
    (0..40)
        .map(|i| P {
            id: i,
            g: i % 3,
            xyz: [i as f64 / 40.0, 0.0, 0.0],
        })
        .collect()
}

/// 1 挪到 (9, 9, 9); 2 删掉; 100 插在离原点 0.01 处
fn spatial_after_writes(mut rows: Vec<P>) -> Vec<P> {
    for p in rows.iter_mut() {
        if p.id == 1 {
            p.xyz = [9.0, 9.0, 9.0];
        }
    }
    rows.retain(|p| p.id != 2);
    rows.push(P {
        id: 100,
        g: 9,
        xyz: [0.01, 0.0, 0.0],
    });
    rows
}

fn p_dist(p: &P) -> f64 {
    p.xyz.iter().map(|c| c * c).sum::<f64>().sqrt()
}

/// 按距离排好序的 id（`desc` 为真时从远到近）。距离两两不同 —— 并列的次序引擎不保证。
fn ordered<T: Copy>(
    rows: &[T],
    dist: impl Fn(&T) -> f64,
    id_of: impl Fn(&T) -> i64,
    desc: bool,
) -> Vec<i64> {
    let mut ds: Vec<f64> = rows.iter().map(&dist).collect();
    ds.sort_by(|a, b| a.partial_cmp(b).unwrap());
    for w in ds.windows(2) {
        assert!(w[0] != w[1], "测试数据里距离有并列: {ds:?}");
    }
    let mut v: Vec<&T> = rows.iter().collect();
    v.sort_by(|a, b| dist(a).partial_cmp(&dist(b)).unwrap());
    if desc {
        v.reverse();
    }
    v.iter().map(|r| id_of(r)).collect()
}

fn v_id(v: &V) -> i64 {
    v.id
}

fn p_id(p: &P) -> i64 {
    p.id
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
    rows.iter()
        .map(|r| match &r[0] {
            motedb::types::Value::Integer(i) => *i,
            other => panic!("{sql}: first column is {other:?}"),
        })
        .collect()
}

fn floats(db: &Database, sql: &str, col: usize) -> Vec<f64> {
    let r = db
        .execute(sql)
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .materialize()
        .unwrap_or_else(|e| panic!("{sql}: materialize: {e}"));
    let (_, rows) = r.select_rows().unwrap();
    rows.iter()
        .map(|r| match &r[col] {
            motedb::types::Value::Float(f) => *f,
            other => panic!("{sql}: column {col} is {other:?}"),
        })
        .collect()
}

fn setup(indexed: bool, spatial: bool) -> (Database, TempDir) {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    if spatial {
        db.execute("CREATE TABLE p (id INT PRIMARY KEY, g INT, loc GEOMETRY)")
            .unwrap();
        let values: Vec<String> = spatial_model()
            .iter()
            .map(|p| {
                format!(
                    "({}, {}, POINT3D({}, {}, {}))",
                    p.id, p.g, p.xyz[0], p.xyz[1], p.xyz[2]
                )
            })
            .collect();
        db.execute(&format!("INSERT INTO p VALUES {}", values.join(", ")))
            .unwrap();
    } else {
        db.execute("CREATE TABLE v (id INT PRIMARY KEY, g INT, emb VECTOR(2))")
            .unwrap();
        let values: Vec<String> = vec_model()
            .iter()
            .map(|v| format!("({}, {}, '[{}, {}]')", v.id, v.g, v.x, v.y))
            .collect();
        db.execute(&format!("INSERT INTO v VALUES {}", values.join(", ")))
            .unwrap();
    }
    if indexed {
        let sql = if spatial {
            "CREATE SPATIAL INDEX si ON p(loc)"
        } else {
            "CREATE VECTOR INDEX vi ON v(emb)"
        };
        db.execute(sql).unwrap();
        std::thread::sleep(std::time::Duration::from_secs(3));
    }
    (db, dir)
}

fn page(v: &[i64], offset: usize, n: usize) -> Vec<i64> {
    v.iter().skip(offset).take(n).copied().collect()
}

#[test]
fn vector_distance_order_inside_transaction_sees_own_writes() {
    let before = vec_model();
    let after = vec_after_writes(vec_model());
    for layout in ["buffer", "checkpoint", "indexed"] {
        let (db, _d) = setup(layout == "indexed", false);
        if layout != "buffer" {
            db.execute("CHECKPOINT").unwrap();
        }
        let check = |db: &Database, rows: &[V], phase: &str| {
            let asc = ordered(rows, v_l2, v_id, false);
            let cos = ordered(rows, v_cosine, v_id, false);
            let desc = ordered(rows, v_l2, v_id, true);
            let g0: Vec<V> = rows.iter().copied().filter(|v| v.g == 0).collect();
            let cases: Vec<(&str, Vec<i64>)> = vec![
                (
                    "SELECT id FROM v ORDER BY emb <-> '[1, 0]' LIMIT 3",
                    page(&asc, 0, 3),
                ),
                (
                    "SELECT id FROM v ORDER BY emb <-> '[1, 0]' LIMIT 5 OFFSET 1",
                    page(&asc, 1, 5),
                ),
                (
                    "SELECT id FROM v ORDER BY emb <=> '[1, 0]' LIMIT 3",
                    page(&cos, 0, 3),
                ),
                (
                    "SELECT id FROM v ORDER BY emb <-> '[1, 0]' DESC",
                    desc.clone(),
                ),
                (
                    "SELECT id FROM v ORDER BY emb <-> '[1, 0]' DESC LIMIT 2",
                    page(&desc, 0, 2),
                ),
                (
                    "SELECT id FROM v ORDER BY emb <-> '[1, 0]' DESC LIMIT 40 OFFSET 1",
                    page(&desc, 1, 40),
                ),
                (
                    "SELECT t.id FROM v t ORDER BY t.emb <-> '[1, 0]' LIMIT 3",
                    page(&asc, 0, 3),
                ),
                (
                    "SELECT v.id FROM v t ORDER BY t.emb <-> '[1, 0]' LIMIT 3",
                    page(&asc, 0, 3),
                ),
                (
                    "SELECT t.id FROM v t WHERE t.g = 0 ORDER BY t.emb <-> '[1, 0]' LIMIT 3",
                    page(&ordered(&g0, v_l2, v_id, false), 0, 3),
                ),
                (
                    "SELECT t.id FROM v t WHERE t.g = 0 ORDER BY t.emb <-> '[1, 0]' DESC LIMIT 2",
                    page(&ordered(&g0, v_l2, v_id, true), 0, 2),
                ),
            ];
            for (sql, want) in &cases {
                assert_eq!(ids(db, sql), *want, "[{layout} {phase}] {sql}");
            }
            // SELECT 里起别名、按别名排序: id 与距离都要是本事务的
            let near2 = page(&asc, 0, 2);
            let sql = "SELECT id, emb <-> '[1, 0]' AS d FROM v ORDER BY d LIMIT 2";
            assert_eq!(ids(db, sql), near2, "[{layout} {phase}] {sql}");
            let want_d: Vec<f64> = near2
                .iter()
                .map(|&id| v_l2(rows.iter().find(|v| v.id == id).unwrap()))
                .collect();
            let got_d = floats(db, sql, 1);
            for (g, w) in got_d.iter().zip(want_d.iter()) {
                assert!(
                    (g - w).abs() < 1e-4,
                    "[{layout} {phase}] {sql}: distance {g} vs {w}"
                );
            }
            // 带 WHERE 的等值过滤 + 距离过滤 + 按距离排序
            let sql = "SELECT id FROM v WHERE g = 0 AND emb <-> '[1, 0]' < 0.3 ORDER BY emb <-> '[1, 0]' LIMIT 2";
            let g0_near: Vec<V> = g0.iter().copied().filter(|v| v_l2(v) < 0.3).collect();
            assert_eq!(
                ids(db, sql),
                page(&ordered(&g0_near, v_l2, v_id, false), 0, 2),
                "[{layout} {phase}] {sql}"
            );
        };
        check(&db, &before, "before txn");
        db.execute("BEGIN").unwrap();
        db.execute("INSERT INTO v VALUES (100, 9, '[1.0, 0.0]')")
            .unwrap();
        db.execute("UPDATE v SET emb = '[-0.1, 1.2]' WHERE id = 39")
            .unwrap();
        db.execute("DELETE FROM v WHERE id = 38").unwrap();
        check(&db, &after, "in txn");
        db.execute("COMMIT").unwrap();
        check(&db, &after, "after commit");
    }
}

#[test]
fn spatial_distance_order_inside_transaction_sees_own_writes() {
    let before = spatial_model();
    let after = spatial_after_writes(spatial_model());
    for layout in ["buffer", "checkpoint", "indexed"] {
        let (db, _d) = setup(layout == "indexed", true);
        if layout != "buffer" {
            db.execute("CHECKPOINT").unwrap();
        }
        let check = |db: &Database, rows: &[P], phase: &str| {
            let asc = ordered(rows, p_dist, p_id, false);
            let desc = ordered(rows, p_dist, p_id, true);
            let g1: Vec<P> = rows.iter().copied().filter(|p| p.g == 1).collect();
            let cases: Vec<(&str, Vec<i64>)> = vec![
                ("SELECT id FROM p ORDER BY loc <-> POINT3D(0, 0, 0) LIMIT 3", page(&asc, 0, 3)),
                ("SELECT id FROM p ORDER BY ST_DISTANCE_3D(loc, 0, 0, 0) LIMIT 3", page(&asc, 0, 3)),
                ("SELECT id FROM p ORDER BY ST_DISTANCE_3D(loc, 0, 0, 0) LIMIT 5 OFFSET 1", page(&asc, 1, 5)),
                // OFFSET 大（有空间索引时这条排序由索引路径接手，此前 OFFSET 被丢掉）
                ("SELECT id FROM p ORDER BY ST_DISTANCE_3D(loc, 0, 0, 0) LIMIT 5 OFFSET 35", page(&asc, 35, 5)),
                ("SELECT id FROM p ORDER BY ST_DISTANCE_3D(loc, 0, 0, 0) LIMIT 5 OFFSET 40", page(&asc, 40, 5)),
                ("SELECT id FROM p t ORDER BY ST_DISTANCE_3D(t.loc, 0, 0, 0) LIMIT 3 OFFSET 1", page(&asc, 1, 3)),
                (
                    "SELECT id FROM p WHERE g = 1 ORDER BY ST_DISTANCE_3D(loc, 0, 0, 0) LIMIT 3",
                    page(&ordered(&g1, p_dist, p_id, false), 0, 3),
                ),
                ("SELECT id FROM p ORDER BY ST_DISTANCE_3D(loc, 0, 0, 0) DESC", desc.clone()),
                (
                    "SELECT id FROM p ORDER BY ST_DISTANCE_3D(loc, 0, 0, 0) DESC LIMIT 2",
                    page(&desc, 0, 2),
                ),
                (
                    "SELECT id FROM p ORDER BY ST_DISTANCE_3D(loc, 0, 0, 0) DESC LIMIT 3 OFFSET 1",
                    page(&desc, 1, 3),
                ),
                (
                    "SELECT id FROM p ORDER BY loc <-> POINT3D(0, 0, 0) DESC LIMIT 2",
                    page(&desc, 0, 2),
                ),
                (
                    "SELECT id FROM p WHERE id >= 0 ORDER BY ST_DISTANCE_3D(loc, 0, 0, 0) DESC LIMIT 2",
                    page(&desc, 0, 2),
                ),
                (
                    "SELECT t.id FROM p t ORDER BY ST_DISTANCE_3D(t.loc, 0, 0, 0) LIMIT 3",
                    page(&asc, 0, 3),
                ),
                (
                    "SELECT p.id FROM p t ORDER BY t.loc <-> POINT3D(0, 0, 0) LIMIT 3",
                    page(&asc, 0, 3),
                ),
                // 几何距离运算符出现在 WHERE 里（`<->` 对点几何是距离）
                (
                    "SELECT id FROM p WHERE loc <-> POINT3D(0, 0, 0) < 0.1 ORDER BY id",
                    {
                        let mut v: Vec<i64> = rows
                            .iter()
                            .filter(|p| p_dist(p) < 0.1)
                            .map(|p| p.id)
                            .collect();
                        v.sort_unstable();
                        v
                    },
                ),
            ];
            for (sql, want) in &cases {
                assert_eq!(ids(db, sql), *want, "[{layout} {phase}] {sql}");
            }
            let sql = "SELECT id FROM p ORDER BY id";
            let mut want: Vec<i64> = rows.iter().map(|p| p.id).collect();
            want.sort_unstable();
            assert_eq!(ids(db, sql), want, "[{layout} {phase}] {sql}");
            let sql = "SELECT id, ST_DISTANCE_3D(loc, 0, 0, 0) AS d FROM p ORDER BY d DESC LIMIT 3";
            assert_eq!(ids(db, sql), page(&desc, 0, 3), "[{layout} {phase}] {sql}");
            let sql = "SELECT id, loc <-> POINT3D(0, 0, 0) AS d FROM p ORDER BY id";
            let got = floats(db, sql, 1);
            let want_ids = ids(db, sql);
            let want: Vec<f64> = want_ids
                .iter()
                .map(|&id| p_dist(rows.iter().find(|p| p.id == id).unwrap()))
                .collect();
            assert_eq!(got.len(), want.len(), "[{layout} {phase}] {sql}");
            for (g, w) in got.iter().zip(want.iter()) {
                assert!(
                    (g - w).abs() < 1e-4,
                    "[{layout} {phase}] {sql}: distance {g} vs {w}"
                );
            }
        };
        check(&db, &before, "before txn");
        db.execute("BEGIN").unwrap();
        db.execute("INSERT INTO p VALUES (100, 9, POINT3D(0.01, 0, 0))")
            .unwrap();
        db.execute("UPDATE p SET loc = POINT3D(9, 9, 9) WHERE id = 1")
            .unwrap();
        db.execute("DELETE FROM p WHERE id = 2").unwrap();
        check(&db, &after, "in txn");
        db.execute("COMMIT").unwrap();
        check(&db, &after, "after commit");
    }
}
