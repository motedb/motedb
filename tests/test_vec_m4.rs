//! VEC M4 集成回归：批投影（try_vec_projection）与批过滤 top-k
//! （try_vec_filter_topk）直接调用（绕过 MOTE_VEC 环境门），与完整 SQL
//! 执行器输出（旧路径权威语义）逐行对拍，覆盖 NULL/分页/多段去重/三值。
use motedb::sql::ast::SelectStmt;
use motedb::sql::{Lexer, Parser, QueryExecutor};
use motedb::types::Value;
use motedb::MoteDB;
use std::sync::Arc;

fn parse(sql: &str) -> SelectStmt {
    match Parser::new(Lexer::new(sql).tokenize().unwrap())
        .parse()
        .unwrap()
    {
        motedb::sql::ast::Statement::Select { stmt, .. } => stmt,
        _ => panic!("expected select statement"),
    }
}

/// 进程内先于任何 vec_enabled() 调用置 MOTE_VEC=on（OnceLock 首调即锁存；
/// 本测试二进制只含 vec-M4 用例，所有测试都先经过此守卫）。
static ENABLE_VEC: std::sync::Once = std::sync::Once::new();
fn enable_vec() {
    ENABLE_VEC.call_once(|| {
        std::env::set_var("MOTE_VEC", "on");
    });
}

fn ex(db: &Arc<MoteDB>, sql: &str) -> motedb::QueryResult {
    let stmt = Parser::new(Lexer::new(sql).tokenize().unwrap())
        .parse()
        .unwrap();
    QueryExecutor::new(db.clone()).execute(stmt).unwrap()
}

fn sql_rows(db: &Arc<MoteDB>, sql: &str) -> Vec<Vec<Value>> {
    match ex(db, sql) {
        motedb::QueryResult::Select { rows, .. } => rows,
        o => panic!("expected select: {:?}", o),
    }
}

/// 建表：500 行，周期 NULL（val/qty/ts），8 个设备，checkpoint 成段。
fn seed(db: &Arc<MoteDB>) {
    ex(
        db,
        "CREATE TABLE t (id INT PRIMARY KEY, ts TIMESTAMP, dev TEXT, val REAL, qty INT)",
    );
    for i in 1..=500i64 {
        let (v, q) = if i % 9 == 0 {
            ("NULL".into(), "NULL".into())
        } else {
            (
                format!("{:.3}", i as f64 * 1.37 - 350.0),
                (i % 13 - 6).to_string(),
            )
        };
        let ts = if i % 17 == 0 {
            "NULL".to_string()
        } else {
            (1_700_000_000_000_000 + i * 777).to_string()
        };
        ex(
            db,
            &format!(
                "INSERT INTO t VALUES ({}, {}, 'dev-{:02}', {}, {})",
                i,
                ts,
                i % 8,
                v,
                q
            ),
        );
    }
    db.checkpoint().unwrap();
}

fn vec_projection(db: &Arc<MoteDB>, sql: &str) -> Vec<Vec<Value>> {
    enable_vec();
    let stmt = parse(sql);
    let store = db.get_col_segment_store("t").expect("store");
    let schema = db.get_table_schema("t").unwrap();
    motedb::sql::vector_exec::try_vec_projection(
        &store,
        &schema,
        &stmt.columns,
        stmt.where_clause.as_ref(),
        stmt.limit,
        stmt.offset.unwrap_or(0),
    )
    .unwrap()
    .expect("vec projection should handle this shape")
}

fn vec_filter_topk(db: &Arc<MoteDB>, sql: &str) -> Vec<Vec<Value>> {
    enable_vec();
    let stmt = parse(sql);
    let store = db.get_col_segment_store("t").expect("store");
    let schema = db.get_table_schema("t").unwrap();
    motedb::sql::vector_exec::try_vec_filter_topk(&store, &schema, &stmt, None)
        .unwrap()
        .expect("vec filter topk should handle this shape")
}

/// 批投影 == SQL（含 NULL/全列/过滤/LIMIT/OFFSET）。行序也一致
/// （分页语义依赖顺序 — 与 scan_projected_filtered 复刻）。
#[test]
fn vec_projection_matches_sql() {
    enable_vec();
    let tmp = tempfile::tempdir().unwrap();
    let db = Arc::new(MoteDB::create(tmp.path().join("m4a.mote")).unwrap());
    seed(&db);

    for q in [
        "SELECT id, ts, dev, val, qty FROM t",
        "SELECT id, val FROM t",
        "SELECT dev, qty FROM t WHERE qty > 0",
        "SELECT id, ts FROM t WHERE val BETWEEN -100 AND 100 AND dev = 'dev-03'",
        "SELECT id FROM t LIMIT 7",
        "SELECT id FROM t LIMIT 7 OFFSET 100",
        "SELECT id, dev FROM t WHERE dev = 'dev-05' OR qty IS NULL",
        "SELECT id FROM t WHERE NOT (val > 0)",
    ] {
        let expect = sql_rows(&db, q);
        let got = vec_projection(&db, q);
        assert_eq!(expect.len(), got.len(), "row count: {q}");
        for (i, (a, b)) in expect.iter().zip(got.iter()).enumerate() {
            assert_eq!(a, b, "{q} row {i}");
        }
    }
}

/// Timestamp 列必须还原 Value::Timestamp（非 Integer）。
#[test]
fn vec_projection_timestamp_type() {
    enable_vec();
    let tmp = tempfile::tempdir().unwrap();
    let db = Arc::new(MoteDB::create(tmp.path().join("m4ts.mote")).unwrap());
    seed(&db);
    let got = vec_projection(&db, "SELECT ts FROM t WHERE id = 1");
    assert!(matches!(got[0][0], Value::Timestamp(_)), "{:?}", got);
}

/// 多段 + UPDATE / DELETE 之后的 newest-wins: 批投影、批 top-k 每个 key 只给最新版本、
/// 不给删掉的行。0.18.9 之前两条批路径一见墓碑就 decline（top-k 的跨段去重还留着被
/// 更新行的旧版本）; 现在它们按每段的可见行取（见
/// `ColSegmentStore::visible_rows_per_segment`）。期望值按数据的定义写在这里。
#[test]
fn vec_paths_keep_the_newest_version_after_update_and_delete() {
    enable_vec();
    let tmp = tempfile::tempdir().unwrap();
    let db = Arc::new(MoteDB::create(tmp.path().join("m4tomb.mote")).unwrap());
    seed(&db);
    // 🔑 不 checkpoint：UPDATE / DELETE 留在写缓冲里，批路径自己 flush 出带墓碑的
    // 尾巴段（checkpoint 会合并清掉墓碑）。
    ex(&db, "UPDATE t SET val = 999.0 WHERE id <= 50");
    ex(&db, "DELETE FROM t WHERE id > 450");
    let val_of = |i: i64| -> Value {
        if i <= 50 {
            return Value::Float(999.0);
        }
        if i % 9 == 0 {
            return Value::Null;
        }
        Value::Float(
            format!("{:.3}", i as f64 * 1.37 - 350.0)
                .parse::<f64>()
                .unwrap(),
        )
    };
    let id_of = |row: &[Value]| match &row[0] {
        Value::Integer(i) => *i,
        other => panic!("not an id: {other:?}"),
    };

    // 投影：450 行，每行一个版本，改过的行是新值
    let got = vec_projection(&db, "SELECT id, val FROM t");
    assert_eq!(got.len(), 450);
    for (i, row) in (1i64..=450).zip(got.iter()) {
        assert_eq!(row[0], Value::Integer(i));
        assert_eq!(row[1], val_of(i), "id {i}");
    }
    // 分页从可见行里取
    let got = vec_projection(&db, "SELECT id FROM t LIMIT 7 OFFSET 440");
    assert_eq!(
        got.iter().map(|r| id_of(r)).collect::<Vec<_>>(),
        (441..=447).collect::<Vec<_>>()
    );
    assert_eq!(
        vec_projection(&db, "SELECT id FROM t WHERE id > 450").len(),
        0
    );

    // top-k：改过的 45 行（qty 非 NULL 的）并列在最前面，取哪 10 行没有规定
    let got = vec_filter_topk(
        &db,
        "SELECT id, val FROM t WHERE qty IS NOT NULL ORDER BY val DESC LIMIT 10",
    );
    assert_eq!(got.len(), 10);
    for row in &got {
        assert_eq!(row[1], Value::Float(999.0), "{row:?}");
        assert!(id_of(row) <= 50);
    }
    // 最小的几个值在第 50 行之后；删掉的行（最大的 id）不在 DESC 的前面
    let got = vec_filter_topk(
        &db,
        "SELECT id, val FROM t WHERE qty IS NOT NULL ORDER BY val ASC LIMIT 5",
    );
    let want: Vec<(i64, Value)> = [51, 52, 53, 55, 56]
        .into_iter()
        .map(|i| (i, val_of(i)))
        .collect();
    for (row, (i, v)) in got.iter().zip(want) {
        assert_eq!(row[0], Value::Integer(i));
        assert_eq!(row[1], v);
    }
    let got = vec_filter_topk(
        &db,
        "SELECT id, val FROM t WHERE id > 100 ORDER BY val DESC LIMIT 3",
    );
    let ids: Vec<i64> = got.iter().map(|r| id_of(r)).collect();
    assert_eq!(ids, [449, 448, 447]);

    // 一张新区间不重叠的尾巴里再删一行：各段 key 区间不重叠时投影走直通路径，
    // 那一行同样不出现
    let db = Arc::new(MoteDB::create(tmp.path().join("m4tomb2.mote")).unwrap());
    seed(&db);
    for i in 501..=510 {
        ex(
            &db,
            &format!("INSERT INTO t VALUES ({i}, 1700000000000777, 'dev-01', 1.5, 1)"),
        );
    }
    ex(&db, "DELETE FROM t WHERE id = 505");
    let got = vec_projection(&db, "SELECT id FROM t WHERE id > 495");
    let ids: Vec<i64> = got.iter().map(|r| id_of(r)).collect();
    let mut want: Vec<i64> = (496..=504).collect();
    want.extend(506..=510);
    assert_eq!(ids, want);
    assert_eq!(vec_projection(&db, "SELECT id FROM t").len(), 509);
}

/// 批过滤 top-k == SQL（ORDER BY 数值/Timestamp 键 + LIMIT/OFFSET + WHERE）。
#[test]
fn vec_filter_topk_matches_sql() {
    enable_vec();
    let tmp = tempfile::tempdir().unwrap();
    let db = Arc::new(MoteDB::create(tmp.path().join("m4b.mote")).unwrap());
    seed(&db);

    for q in [
        "SELECT id, ts FROM t WHERE qty > 0 ORDER BY ts DESC LIMIT 10",
        "SELECT id, ts FROM t WHERE ts >= 1700000000000777 ORDER BY ts ASC LIMIT 25",
        "SELECT id, val FROM t WHERE val > -100.0 AND val < 100.0 ORDER BY val DESC LIMIT 40 OFFSET 10",
        "SELECT id, qty FROM t WHERE dev = 'dev-02' ORDER BY qty DESC LIMIT 15",
        // NULL 键排序：NULLs first ASC / last DESC（引擎级语义）
        "SELECT id, ts FROM t WHERE id <= 100 ORDER BY ts ASC LIMIT 12",
        "SELECT id, ts FROM t WHERE id <= 100 ORDER BY ts DESC LIMIT 12",
        "SELECT id, val FROM t WHERE id <= 200 ORDER BY val ASC LIMIT 20 OFFSET 5",
        // 深分页
        "SELECT id, ts, dev FROM t WHERE qty IS NOT NULL ORDER BY id ASC LIMIT 30 OFFSET 400",
    ] {
        let expect = sql_rows(&db, q);
        let got = vec_filter_topk(&db, q);
        assert_eq!(expect.len(), got.len(), "row count: {q}");
        for (i, (a, b)) in expect.iter().zip(got.iter()).enumerate() {
            assert_eq!(a, b, "{q} row {i}");
        }
    }
}

/// 🔴 0.18.9: 一个 BOOLEAN 排序键上 NULL 与数值键同一规矩 —— 升序排最前、降序
/// 排最后。此前批 top-k 把它折成与 false 相同的键: `… ORDER BY b LIMIT 4` 里 4 个
/// NULL 行只有两个进得来, 另两个让给了 false 行; 降序时 NULL 行挤进最前面。打平
/// 的行按（段, 行）定序。
#[test]
fn topk_boolean_key_nulls_first_and_last() {
    enable_vec();
    let tmp = tempfile::tempdir().unwrap();
    let db = Arc::new(MoteDB::create(tmp.path().join("m4bool.mote")).unwrap());
    ex(&db, "CREATE TABLE t (id INT PRIMARY KEY, b BOOLEAN, v INT)");
    ex(
        &db,
        "INSERT INTO t VALUES (1, NULL, 1), (2, FALSE, 2), (3, TRUE, 3), (4, NULL, 4), \
         (5, FALSE, 5), (6, NULL, 6), (7, TRUE, 7), (8, NULL, 8), (9, NULL, 9), (10, FALSE, 10)",
    );
    let ids = |sql: &str| -> Vec<Value> {
        vec_filter_topk(&db, sql)
            .into_iter()
            .map(|r| r[0].clone())
            .collect()
    };
    let n = |xs: &[i64]| xs.iter().map(|&x| Value::Integer(x)).collect::<Vec<_>>();
    assert_eq!(
        ids("SELECT id FROM t WHERE v > 0 ORDER BY b LIMIT 4"),
        n(&[1, 4, 6, 8])
    );
    assert_eq!(
        ids("SELECT id FROM t WHERE v > 0 ORDER BY b ASC LIMIT 6"),
        n(&[1, 4, 6, 8, 9, 2])
    );
    assert_eq!(
        ids("SELECT id FROM t WHERE v > 0 ORDER BY b DESC LIMIT 3"),
        n(&[3, 7, 2])
    );
    assert_eq!(
        ids("SELECT id FROM t WHERE v > 0 ORDER BY b DESC LIMIT 4 OFFSET 3"),
        n(&[5, 10, 1, 4])
    );
}
