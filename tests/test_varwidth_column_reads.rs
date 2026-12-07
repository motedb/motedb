//! GEOMETRY / VECTOR / BLOB 三种变长列在各种读路径上读回 NULL、别的行的值，
//! 或者被 UPDATE 抹掉。每一条都在 0.18.5 上存在，默认配置下即可复现，向量化
//! 执行器开 / 关都一样:
//!
//! * **写缓冲里的行点查为 NULL** —— `INSERT` 之后立刻 `SELECT … WHERE id = k`，
//!   GEOMETRY 列是 NULL（整表扫描是对的）。缓冲行的解码器没有 SPATIAL 分支。
//!   更糟的是 UPDATE / DELETE 重写前也走这条读路径: 给一个还没刷盘的行改任何
//!   别的列，它的几何体就被永久写成 NULL。
//! * **UPDATE 之后几何体换成别的行的** —— 行已刷盘、段的 key 数组尚未载入时点查，
//!   SPATIAL 点读用 `row_map.key()` 取行号，而它此时回退到 fence 估计（块首行的
//!   key），于是 `WHERE id = 2` 读到第 1 行的点; UPDATE 把这个点写了回去。CHECKPOINT、
//!   合并、重开数据库之后依然是错的。
//! * **墓碑行之后的所有行顺移一位** —— 段里删掉一行之后再插入的行，几何体逐行
//!   后移: 第 1 行读到 NULL、第 2 行读到第 1 行的点。`read_spatial` 对墓碑行直接
//!   跳过、不跨过它的字节。合并重写走同一个读取器，错值被写回段文件。
//! * **按文本过滤时变长列全是 NULL** —— `WHERE s = 'x1'` 把 GEOMETRY 投影成 NULL、
//!   把 BLOB 读成 TEXT; `WHERE s LIKE 'x1%'` 把 VECTOR / BLOB / GEOMETRY 全部
//!   投影成 NULL; `ORDER BY … LIMIT` 的 top-k 路径把 BLOB 投影成 NULL。
//!
//! 表里三种变长列各一列，期望值由行号直接算出（`emb(i)`、`bin(i)`、`loc(i)`），
//! 每个读路径的输出都与之逐行比对。

use motedb::types::{Geometry, Value};
use motedb::Database;
use tempfile::TempDir;

fn cell(v: &Value) -> String {
    match v {
        Value::Spatial(g) => match &**g {
            Geometry::Point3D(p) => format!("pt({},{},{})", p.x, p.y, p.z),
            _ => "pt-other".into(),
        },
        Value::Vector(v) => format!(
            "vec[{}]",
            v.iter()
                .map(|f| format!("{f}"))
                .collect::<Vec<_>>()
                .join(",")
        ),
        Value::Blob(b) => format!(
            "blob[{}]",
            b.as_slice()
                .iter()
                .map(|x| format!("{x:02x}"))
                .collect::<String>()
        ),
        Value::Integer(i) => format!("{i}"),
        Value::Text(t) => format!("'{t}'"),
        other => format!("{other:?}"),
    }
}

/// 查询结果压成每行一个字符串，按行号排序（结果顺序不在本套件考核范围内）。
fn rows(db: &Database, sql: &str) -> Result<Vec<String>, String> {
    let r = db
        .execute(sql)
        .map_err(|e| format!("{sql}: {e}"))?
        .materialize()
        .map_err(|e| format!("{sql}: materialize: {e}"))?;
    let (_, rs) = r
        .select_rows()
        .ok_or_else(|| format!("{sql}: not a select"))?;
    let mut out: Vec<String> = rs
        .iter()
        .map(|r| r.iter().map(cell).collect::<Vec<_>>().join("|"))
        .collect();
    out.sort_by_key(|l| {
        l.split('|')
            .find_map(|f| f.parse::<i64>().ok())
            .unwrap_or(i64::MIN)
    });
    Ok(out)
}

/// 后来插入的行（100 以上）各带一组自己的值
fn emb(i: i64) -> String {
    match i {
        100 => "vec[1,0]".into(),
        101 => "vec[0.5,0.5]".into(),
        102 => "vec[0.2,0.8]".into(),
        _ => format!(
            "vec[{},{}]",
            (i as f64 / 40.0) as f32,
            (1.0 - i as f64 / 40.0) as f32
        ),
    }
}

fn bin(i: i64) -> String {
    match i {
        100 => "blob[aa]".into(),
        101 => "blob[bbcc]".into(),
        102 => "blob[0a0b0c]".into(),
        _ => {
            // 长度 1..=5 逐行不同，串行了才看得出来
            let n = (i % 5 + 1) as usize;
            format!(
                "blob[{}]",
                (0..n)
                    .map(|k| format!("{:02x}", (i as usize * 7 + k * 3) % 256))
                    .collect::<String>()
            )
        }
    }
}

fn loc(i: i64) -> String {
    match i {
        100 => "pt(0,0,0)".into(),
        101 => "pt(0.5,0.5,0.5)".into(),
        102 => "pt(1,2,0)".into(),
        _ => {
            let x = i as f64 / 40.0;
            format!("pt({},{},0)", x * 4.0 - 2.0, (1.0 - x) * 4.0 - 2.0)
        }
    }
}

fn row(i: i64) -> String {
    format!("{i}|{}|{}|{}", emb(i), bin(i), loc(i))
}

fn create(dir: &std::path::Path) -> Database {
    let db = Database::create(dir).unwrap();
    db.execute(
        "CREATE TABLE v (id INT PRIMARY KEY, g INT, s TEXT, emb VECTOR(2), bin BLOB, loc GEOMETRY)",
    )
    .unwrap();
    let mut vals = Vec::new();
    for i in 0..40i64 {
        let n = (i % 5 + 1) as usize;
        let hex: String = (0..n)
            .map(|k| format!("{:02X}", (i as usize * 7 + k * 3) % 256))
            .collect();
        let fx = i as f64 / 40.0;
        vals.push(format!(
            "({}, {}, 'x{}', '[{}, {}]', X'{hex}', POINT3D({}, {}, 0))",
            i,
            i % 3,
            i % 3,
            fx,
            1.0 - fx,
            fx * 4.0 - 2.0,
            (1.0 - fx) * 4.0 - 2.0
        ));
    }
    db.execute(&format!("INSERT INTO v VALUES {}", vals.join(", ")))
        .unwrap();
    // TEXT IN (子查询) 的集合来源
    db.execute("CREATE TABLE names (k TEXT PRIMARY KEY)")
        .unwrap();
    db.execute("INSERT INTO names VALUES ('x1'), ('x2')")
        .unwrap();
    db
}

/// 一组读路径 × 当前行集的比对。`live` 给出仍在表里的行号。
fn check(db: &Database, phase: &str, live: &dyn Fn(i64) -> bool) {
    let mut bad: Vec<String> = Vec::new();
    let mut run_exact = |sql: String, expect: Vec<String>| match rows(db, &sql) {
        Ok(got) => {
            if got != expect {
                let first = got.iter().zip(expect.iter()).position(|(g, e)| g != e);
                bad.push(format!(
                    "[{phase}] {sql}\n        got  {got:?}\n        want {expect:?}{}",
                    first
                        .map(|p| format!("\n        first difference at row {p}"))
                        .unwrap_or_default()
                ));
            }
        }
        Err(e) => bad.push(format!("[{phase}] {e}")),
    };
    let mut run = |sql: String, ids: &[i64], reordered: bool| {
        let expect: Vec<String> = ids
            .iter()
            .map(|&i| {
                if reordered {
                    format!("{}|{}|{}|{i}", emb(i), bin(i), loc(i))
                } else {
                    row(i)
                }
            })
            .collect();
        run_exact(sql, expect)
    };
    let all: Vec<i64> = (0..110).filter(|&i| live(i)).collect();
    let sel = |tail: &str| format!("SELECT id, emb, bin, loc FROM v {tail}");
    for &i in &all {
        run(sel(&format!("WHERE id = {i}")), &[i], false);
        run(sel(&format!("WHERE id = {i} LIMIT 1")), &[i], false);
        run(
            format!("SELECT emb, bin, loc, id FROM v WHERE id = {i} AND g >= 0"),
            &[i],
            true,
        );
        run(
            format!("SELECT v.id, v.emb, v.bin, v.loc FROM v WHERE v.id = {i}"),
            &[i],
            false,
        );
    }
    run(sel(""), &all, false);
    run(sel("WHERE id >= 0"), &all, false);
    run(sel("ORDER BY id"), &all, false);
    run(sel("ORDER BY id LIMIT 3"), &all[..3.min(all.len())], false);
    run(sel("WHERE id <> -5"), &all, false);
    run(sel("WHERE id BETWEEN 0 AND 200"), &all, false);
    run(sel("WHERE g >= 0"), &all, false);
    run(sel("WHERE g >= 0 ORDER BY id"), &all, false);
    run(sel("WHERE s <> 'zzz'"), &all, false);
    run(
        sel("WHERE id IN (0, 1, 2, 3, 4, 5, 100)"),
        &all.iter()
            .copied()
            .filter(|i| (0..6).contains(i) || *i == 100)
            .collect::<Vec<_>>(),
        false,
    );
    run(
        sel("WHERE id >= 0 ORDER BY id LIMIT 3"),
        &all[..3.min(all.len())],
        false,
    );
    let mut desc: Vec<i64> = all.iter().rev().copied().take(3).collect();
    desc.sort();
    run(sel("WHERE id >= 0 ORDER BY id DESC LIMIT 3"), &desc, false);
    run(
        sel("WHERE id >= 0 ORDER BY id LIMIT 3 OFFSET 2"),
        &all[2.min(all.len())..5.min(all.len())],
        false,
    );
    run(sel("ORDER BY g, id"), &all, false);
    run(
        "SELECT id, emb, bin, loc FROM (SELECT * FROM v WHERE id >= 0) x ORDER BY id".to_string(),
        &all,
        false,
    );
    run(sel("WHERE ST_RADIUS_3D(loc, 0, 0, 0, 3.0)"), &all, false);
    run(
        sel("WHERE ST_WITHIN_3D(loc, -3, -3, -1, 3, 3, 1)"),
        &all,
        false,
    );
    run(sel("WHERE ST_KNN_3D(loc, 0, 0, 0, 60)"), &all, false);
    run(sel("WHERE emb <-> '[1.0, 0.0]' < 5.0"), &all, false);
    run(sel("WHERE bin IS NOT NULL"), &all, false);
    run(sel("WHERE emb IS NOT NULL"), &all, false);
    run(sel("WHERE id >= 0 GROUP BY id"), &all, false);
    // 文本等值 / 前缀: 等值过滤、top-k、LIKE 前缀三条路径
    for k in 0..3 {
        let xk: Vec<i64> = all
            .iter()
            .copied()
            .filter(|i| i % 3 == k && *i < 100)
            .collect();
        run(sel(&format!("WHERE s = 'x{k}'")), &xk, false);
        run(sel(&format!("WHERE s LIKE 'x{k}%'")), &xk, false);
        let mut xkd: Vec<i64> = xk.iter().rev().copied().take(4).collect();
        xkd.sort();
        run(
            sel(&format!("WHERE s = 'x{k}' ORDER BY id DESC LIMIT 4")),
            &xkd,
            false,
        );
        run(
            sel(&format!("WHERE s LIKE 'x{k}%' ORDER BY id DESC LIMIT 4")),
            &xkd,
            false,
        );
    }
    let nine: Vec<i64> = all.iter().copied().filter(|i| *i == 100).collect();
    run(sel("WHERE s = 'nine'"), &nine, false);
    let two: Vec<i64> = all
        .iter()
        .copied()
        .filter(|i| i % 3 >= 1 && *i < 100)
        .collect();
    run(sel("WHERE s = 'x1' OR s = 'x2'"), &two, false);
    // TEXT IN (子查询): 集合物化之后的零分配扫描路径，命中行带全部三种变长列
    run(
        "SELECT id, emb, bin, loc FROM v WHERE s IN (SELECT k FROM names)".to_string(),
        &two,
        false,
    );
    // BLOB 经过连接、子查询、集合运算、窗口、聚合与比较各条路径都还是那几个字节
    // （段读取器对 BLOB 列不做"已经是 UTF-8"的假设: 这些值多半不是合法的 UTF-8）
    let id_blob: Vec<String> = all.iter().map(|&i| format!("{i}|{}", bin(i))).collect();
    run_exact(
        "SELECT a.id, a.bin FROM v a JOIN v b ON a.id = b.id WHERE a.id >= 0".to_string(),
        id_blob.clone(),
    );
    run_exact(
        "SELECT id, bin FROM v WHERE id IN (SELECT id FROM v WHERE id >= 0)".to_string(),
        id_blob.clone(),
    );
    run_exact(
        "SELECT id, bin FROM v WHERE id < 3 UNION ALL SELECT id, bin FROM v WHERE id >= 3"
            .to_string(),
        id_blob,
    );
    run_exact(
        "SELECT id, bin, ROW_NUMBER() OVER (ORDER BY id) FROM v".to_string(),
        all.iter()
            .enumerate()
            .map(|(n, &i)| format!("{i}|{}|{}", bin(i), n + 1))
            .collect(),
    );
    run_exact(
        "SELECT id FROM v WHERE bin = X'23'".to_string(),
        all.iter()
            .filter(|&&i| i == 5)
            .map(|&i| i.to_string())
            .collect(),
    );
    run_exact(
        "SELECT id FROM v WHERE bin <> X'23'".to_string(),
        all.iter()
            .filter(|&&i| i != 5)
            .map(|&i| i.to_string())
            .collect(),
    );
    run_exact("SELECT bin FROM v WHERE id = 5".to_string(), vec![bin(5)]);
    // 行 5 的 BLOB 是单个字节 0x23; 其余各行的字节数 1..=5 不等
    assert_eq!(bin(5), "blob[23]", "test data");
    assert!(
        bad.is_empty(),
        "{} read paths returned wrong values:\n{}",
        bad.len(),
        bad.join("\n")
    );
}

/// 刚写入、还在写缓冲里的行，按主键点查时三种变长列都要读得回来。
#[test]
fn point_lookup_of_rows_still_in_the_write_buffer() {
    let dir = TempDir::new().unwrap();
    let db = create(dir.path());
    for i in 0..40i64 {
        assert_eq!(
            rows(
                &db,
                &format!("SELECT id, emb, bin, loc FROM v WHERE id = {i}")
            )
            .unwrap(),
            vec![row(i)],
            "row {i} right after INSERT"
        );
    }
}

/// 给一行改别的列，它的几何体 / 向量 / BLOB 原样保留 —— 行还在写缓冲里、已经刷盘、
/// CHECKPOINT 与合并之后、重开数据库之后都一样。
#[test]
fn update_keeps_the_variable_width_columns() {
    for flushed_first in [false, true] {
        let dir = TempDir::new().unwrap();
        let db = create(dir.path());
        if flushed_first {
            db.execute("CHECKPOINT").unwrap();
        }
        // 每种写法的第一条语句都是点查 —— 段的 key 数组此刻尚未载入
        db.execute("UPDATE v SET g = 7 WHERE id = 2").unwrap();
        assert_eq!(
            rows(&db, "SELECT id, emb, bin, loc FROM v WHERE id = 2").unwrap(),
            vec![row(2)],
            "[flushed_first={flushed_first}] right after UPDATE"
        );
        db.execute("UPDATE v SET s = 'two' WHERE id = 2").unwrap();
        db.execute("CHECKPOINT").unwrap();
        assert_eq!(
            rows(&db, "SELECT id, emb, bin, loc FROM v WHERE id = 2").unwrap(),
            vec![row(2)],
            "[flushed_first={flushed_first}] after CHECKPOINT"
        );
        // 一行事务里的 UPDATE（读己之写走叠加行集）
        db.execute("BEGIN").unwrap();
        db.execute("UPDATE v SET g = 8 WHERE id = 2").unwrap();
        assert_eq!(
            rows(&db, "SELECT id, emb, bin, loc FROM v WHERE id = 2").unwrap(),
            vec![row(2)],
            "[flushed_first={flushed_first}] inside the transaction"
        );
        db.execute("COMMIT").unwrap();
        for k in 50..56 {
            db.execute(&format!(
                "INSERT INTO v VALUES ({k}, 0, 'z{k}', '[0.1, 0.9]', X'0102', POINT3D(9, 9, 9))"
            ))
            .unwrap();
            db.execute("CHECKPOINT").unwrap();
        }
        let want: Vec<String> = (0..40)
            .map(row)
            .chain((50..56).map(|k| format!("{k}|vec[0.1,0.9]|blob[0102]|pt(9,9,9)")))
            .collect();
        let got = rows(&db, "SELECT id, emb, bin, loc FROM v WHERE id >= 0").unwrap();
        assert_eq!(got.len(), want.len());
        assert_eq!(
            got.iter().find(|r| r.starts_with("2|")),
            Some(&row(2)),
            "[flushed_first={flushed_first}] after several merges"
        );
        drop(db);
        let db = Database::open(dir.path()).unwrap();
        assert_eq!(
            rows(&db, "SELECT id, emb, bin, loc FROM v WHERE id = 2").unwrap(),
            vec![row(2)],
            "[flushed_first={flushed_first}] first query after reopen"
        );
        assert_eq!(
            rows(&db, "SELECT id, emb, bin, loc FROM v WHERE id = 2").unwrap(),
            vec![row(2)],
            "[flushed_first={flushed_first}] after reopen"
        );
    }
}

/// 删掉一行之后再插入的行，与同一个 delta 段里墓碑之后的每个值都还是自己的。
#[test]
fn rows_after_a_tombstone_keep_their_own_values() {
    let dir = TempDir::new().unwrap();
    let db = create(dir.path());
    db.execute("CHECKPOINT").unwrap();
    db.execute("DELETE FROM v WHERE id = 0").unwrap();
    db.execute("INSERT INTO v VALUES (100, 9, 'nine', '[1.0, 0.0]', X'AA', POINT3D(0, 0, 0))")
        .unwrap();
    db.execute(
        "INSERT INTO v VALUES (101, 7, 'seven', '[0.5, 0.5]', X'BBCC', POINT3D(0.5, 0.5, 0.5))",
    )
    .unwrap();
    let live = |i: i64| (1..40).contains(&i) || i == 100 || i == 101;
    check(&db, "after delete + inserts", &live);
    db.execute("CHECKPOINT").unwrap();
    check(&db, "after CHECKPOINT", &live);
    // 同一段里再删一行 —— 墓碑夹在活行中间
    db.execute("DELETE FROM v WHERE id = 100").unwrap();
    db.execute("INSERT INTO v VALUES (102, 0, 'zz', '[0.2, 0.8]', X'0A0B0C', POINT3D(1, 2, 0))")
        .unwrap();
    let live = |i: i64| (1..40).contains(&i) || i == 101 || i == 102;
    check(&db, "tombstone between live rows", &live);
    db.execute("CHECKPOINT").unwrap();
    check(&db, "… after CHECKPOINT", &live);
}

/// 读路径 × 行集的整张矩阵: 载入之后，插入、更新、删除、CHECKPOINT、更多写入各一步。
#[test]
fn every_read_path_decodes_variable_width_columns() {
    let dir = TempDir::new().unwrap();
    let db = create(dir.path());
    check(&db, "loaded", &|i| (0..40).contains(&i));
    db.execute("INSERT INTO v VALUES (100, 9, 'nine', '[1.0, 0.0]', X'AA', POINT3D(0, 0, 0))")
        .unwrap();
    check(&db, "+ insert", &|i| (0..40).contains(&i) || i == 100);
    db.execute("UPDATE v SET g = 9 WHERE id = 39").unwrap();
    check(&db, "+ update", &|i| (0..40).contains(&i) || i == 100);
    db.execute("DELETE FROM v WHERE id = 0").unwrap();
    check(&db, "+ delete", &|i| (1..40).contains(&i) || i == 100);
    db.execute("CHECKPOINT").unwrap();
    check(&db, "+ CHECKPOINT", &|i| (1..40).contains(&i) || i == 100);
    db.execute("BEGIN").unwrap();
    db.execute("UPDATE v SET g = 7 WHERE id = 5").unwrap();
    db.execute(
        "INSERT INTO v VALUES (101, 7, 'seven', '[0.5, 0.5]', X'BBCC', POINT3D(0.5, 0.5, 0.5))",
    )
    .unwrap();
    db.execute("DELETE FROM v WHERE id = 20").unwrap();
    db.execute("COMMIT").unwrap();
    let live = |i: i64| (1..40).contains(&i) && i != 20 || i == 100 || i == 101;
    check(&db, "+ more writes", &live);
    db.execute("CHECKPOINT").unwrap();
    check(&db, "+ more writes, CHECKPOINT", &live);
}

/// 没有文本索引时的 MATCH 逐行扫段文件，行号取自段的 key 数组 —— 重开数据库之后
/// 的第一条查询就要准。
#[test]
fn text_match_without_an_index_right_after_reopen() {
    let dir = TempDir::new().unwrap();
    let db = create(dir.path());
    db.execute("DELETE FROM v WHERE id = 0").unwrap();
    for k in 100..106 {
        db.execute(&format!(
            "INSERT INTO v VALUES ({k}, 0, 'w{k}', '[0.3, 0.7]', X'FF', POINT3D(7, 7, 7))"
        ))
        .unwrap();
        db.execute("CHECKPOINT").unwrap();
    }
    let want = |ids: &[i64]| -> Vec<String> { ids.iter().map(|i| i.to_string()).collect() };
    drop(db);
    let db = Database::open(dir.path()).unwrap();
    assert_eq!(
        rows(&db, "SELECT id FROM v WHERE MATCH(s, 'w103')").unwrap(),
        want(&[103]),
        "first query after reopen"
    );
    assert_eq!(
        rows(&db, "SELECT id FROM v WHERE MATCH(s, 'w105')").unwrap(),
        want(&[105])
    );
    assert_eq!(
        rows(&db, "SELECT id FROM v WHERE MATCH(s, 'x1')").unwrap(),
        want(
            &(0..40)
                .filter(|i| i % 3 == 1 && *i != 0)
                .collect::<Vec<_>>()
        )
    );
}
