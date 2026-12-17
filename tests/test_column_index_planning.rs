//! 有列索引时, 等值查询的计划按"实际命中多少行"来选。
//!
//! 0.18.6 及更早: 规划器估行数用的"基数"是索引的条目数（不是不同值的个数）, 等值查询
//! 的估算行数恒为 0、代价恒等于一次查找。于是只要列上有索引就选它, 也不管命中多少行;
//! `cat = 'c500' AND n = 3` 选了命中多的那一列（`cat`）, 再按行号把 1,000 行一行一行
//! 取出来 —— 比没有索引、直接扫表还慢一倍。

use motedb::types::Value;
use motedb::Database;
use std::time::Instant;

const ROWS: usize = 300_000;
const CATS: usize = 1_000;
const NS: usize = 30_000;

fn exec(db: &Database, sql: &str) {
    db.execute(sql).unwrap().materialize().unwrap();
}

fn ids(db: &Database, sql: &str) -> Vec<i64> {
    match db.execute(sql).unwrap().materialize().unwrap() {
        motedb::QueryResult::Select { rows, .. } => rows
            .iter()
            .map(|r| match r[0] {
                Value::Integer(i) => i,
                ref other => panic!("{other:?}"),
            })
            .collect(),
        other => panic!("{other:?}"),
    }
}

fn best_of(db: &Database, sql: &str) -> (std::time::Duration, Vec<i64>) {
    let mut best = std::time::Duration::MAX;
    let mut result = Vec::new();
    for _ in 0..5 {
        let start = Instant::now();
        result = ids(db, sql);
        best = best.min(start.elapsed());
    }
    (best, result)
}

fn build(db: &Database) {
    exec(
        db,
        "CREATE TABLE big (id INT PRIMARY KEY, cat TEXT, n INT, f FLOAT)",
    );
    for start in (0..ROWS).step_by(20_000) {
        let values: Vec<String> = (start..start + 20_000)
            .map(|i| {
                format!(
                    "({}, 'c{}', {}, {})",
                    i + 1,
                    i % CATS,
                    i % NS,
                    (i % 977) as f64 / 3.0
                )
            })
            .collect();
        exec(db, &format!("INSERT INTO big VALUES {}", values.join(",")));
    }
}

/// `cat == 'c{cat}'` 且 `n == n` 的行: 第 `i` 行（从 0 数）的 id 是 `i + 1`
fn expected(cat: usize, n: usize) -> Vec<i64> {
    (0..ROWS)
        .filter(|i| i % CATS == cat && i % NS == n)
        .map(|i| i as i64 + 1)
        .collect()
}

/// `cat` 上有 1,000 个值（每个 300 行）, `n` 上有 30,000 个值（每个 10 行）。
/// `cat = 'c500' AND n = 500` 命中 10 行: 两个索引各查一次、取交集, 再只取这 10 行 ——
/// 比扫表快一个数量级以上。参照是没有索引可用的等值查询, 它只能扫表。
#[test]
fn indexed_and_query_beats_the_scan_whichever_column_comes_first() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::create(dir.path().join("c.mote")).unwrap();
    build(&db);
    exec(&db, "CREATE INDEX ix_cat ON big(cat)");
    exec(&db, "CREATE INDEX ix_n ON big(n)");

    let (scan, _) = best_of(&db, "SELECT id FROM big WHERE f = 64.66666666666667");
    let want = expected(500, 500);
    for sql in [
        "SELECT id FROM big WHERE cat = 'c500' AND n = 500",
        "SELECT id FROM big WHERE n = 500 AND cat = 'c500'",
    ] {
        let (indexed, got) = best_of(&db, sql);
        assert_eq!(got, want, "{sql}");
        eprintln!(
            "{sql}: 走索引 {indexed:?}, 扫表 {scan:?}（{} 行）",
            got.len()
        );
        assert!(
            indexed * 5 < scan,
            "{sql}: 走索引 {indexed:?}, 扫表 {scan:?} —— 走索引的应该快得多"
        );
    }
}

/// 多出来一个等值谓词、或者 AND 嵌套着写, 结果与没有索引时相同
#[test]
fn and_queries_answer_the_same_with_and_without_indexes() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::create(dir.path().join("c.mote")).unwrap();
    build(&db);
    let queries = [
        "SELECT id FROM big WHERE cat = 'c7' AND n = 7",
        "SELECT id FROM big WHERE cat = 'c7' AND n = 8",
        "SELECT id FROM big WHERE n = 7 AND cat = 'c8'",
        "SELECT id FROM big WHERE cat = 'c7' AND n = 30007",
        "SELECT id FROM big WHERE cat = 'c7' AND n = 30007 AND f = 1",
        "SELECT id FROM big WHERE (cat = 'c7' AND n = 30007) AND f = 1",
        "SELECT id FROM big WHERE cat = 'c7' AND (n = 30007 AND f = 1)",
        "SELECT id FROM big WHERE cat = 'c7' AND cat = 'c8'",
        "SELECT id FROM big WHERE cat = 'c7' AND n = 7 ORDER BY f DESC LIMIT 3",
        "SELECT * FROM big WHERE cat = 'c7' AND n = 30007",
        "SELECT cat, COUNT(*) FROM big WHERE cat = 'c7' AND n = 30007 GROUP BY cat",
    ];
    let without: Vec<Vec<Vec<Value>>> = queries
        .iter()
        .map(|q| match db.execute(q).unwrap().materialize().unwrap() {
            motedb::QueryResult::Select { rows, .. } => rows,
            other => panic!("{other:?}"),
        })
        .collect();
    exec(&db, "CREATE INDEX ix_cat ON big(cat)");
    exec(&db, "CREATE INDEX ix_n ON big(n)");
    exec(&db, "CREATE INDEX ix_f ON big(f)");
    for (q, want) in queries.iter().zip(&without) {
        let got = match db.execute(q).unwrap().materialize().unwrap() {
            motedb::QueryResult::Select { rows, .. } => rows,
            other => panic!("{other:?}"),
        };
        assert_eq!(&got, want, "{q}");
    }
    assert_eq!(without[0].len(), 10);
    assert_eq!(without[1], Vec::<Vec<Value>>::new());
    assert_eq!(without[2], Vec::<Vec<Value>>::new());
    assert_eq!(without[7], Vec::<Vec<Value>>::new());
    db.close().unwrap();
    // 重开之后一样
    let db = Database::open(dir.path().join("c.mote")).unwrap();
    for (q, want) in queries.iter().zip(&without) {
        let got = match db.execute(q).unwrap().materialize().unwrap() {
            motedb::QueryResult::Select { rows, .. } => rows,
            other => panic!("{other:?}"),
        };
        assert_eq!(&got, want, "after reopen: {q}");
    }
}

/// 索引上的等值谓词之外还有别的条件（范围、`<>`、`OR`、没有索引的列、表达式、分页）:
/// 索引取回候选行, 其余条件照常过滤。参照是没有索引时的扫描。
#[test]
fn an_indexed_equality_with_other_predicates_answers_like_the_scan() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::create(dir.path().join("c.mote")).unwrap();
    build(&db);
    let queries = [
        "SELECT id FROM big WHERE cat = 'c7' AND n > 20000",
        "SELECT id FROM big WHERE cat = 'c7' AND n > 29000",
        "SELECT id FROM big WHERE cat = 'c7' AND f > 300",
        "SELECT id, n FROM big WHERE cat = 'c7' AND n BETWEEN 7 AND 10007",
        "SELECT id FROM big WHERE cat = 'c7' AND (n = 7 OR n = 10007)",
        "SELECT id FROM big WHERE cat = 'c7' AND cat <> 'c7'",
        "SELECT id FROM big WHERE cat = 'c7' AND cat <> 'c8'",
        "SELECT id FROM big WHERE cat = 'c7' AND f = 1",
        "SELECT id FROM big WHERE cat = 'c7' AND n > 0 ORDER BY id DESC LIMIT 5",
        "SELECT id FROM big WHERE cat = 'c7' AND n > 0 LIMIT 4 OFFSET 3",
        "SELECT id FROM big WHERE cat = 'c7' AND n > 29000 LIMIT 3 OFFSET 2",
        "SELECT id FROM big WHERE cat = 'c7' AND n > 29000 LIMIT 3 OFFSET 10",
        "SELECT id, n + 1 FROM big WHERE cat = 'c7' AND n > 20000",
        "SELECT COUNT(*) FROM big WHERE cat = 'c7' AND n > 20000",
        "SELECT id FROM big WHERE n = 7 AND cat <> 'c8'",
        "SELECT id FROM big WHERE n = 7 AND f < 300",
        "SELECT id FROM big WHERE n = 7 AND cat = 'c7' AND f < 300",
    ];
    let run = |db: &Database, q: &str| match db.execute(q).unwrap().materialize().unwrap() {
        motedb::QueryResult::Select { rows, .. } => rows,
        other => panic!("{other:?}"),
    };
    let without: Vec<Vec<Vec<Value>>> = queries.iter().map(|q| run(&db, q)).collect();
    // 参照不是空的: 每种形状都确实选到了行（或者按定义就该是空的）。`cat = 'c7'` 的 300 行里
    // `n` 取 {7, 1007, …, 29007} 各 10 行
    assert_eq!(without[0].len(), 100);
    assert_eq!(without[1].len(), 10);
    assert!(!without[2].is_empty() && without[2].len() < 300);
    assert_eq!(without[3].len(), 110);
    assert_eq!(without[4].len(), 20);
    assert_eq!(without[5], Vec::<Vec<Value>>::new());
    assert_eq!(without[6].len(), 300);
    assert_eq!(without[8].len(), 5);
    assert_eq!(without[9].len(), 4);
    assert_eq!(without[10].len(), 3);
    assert_eq!(without[11], Vec::<Vec<Value>>::new());
    assert_eq!(without[12].len(), 100);
    assert_eq!(without[14].len(), 10);
    assert!(!without[15].is_empty() && without[15].len() < 10);
    assert_eq!(without[16], without[15]);
    exec(&db, "CREATE INDEX ix_cat ON big(cat)");
    exec(&db, "CREATE INDEX ix_n ON big(n)");
    for (q, want) in queries.iter().zip(&without) {
        assert_eq!(&run(&db, q), want, "indexes on cat and n: {q}");
    }
    exec(&db, "CREATE INDEX ix_f ON big(f)");
    for (q, want) in queries.iter().zip(&without) {
        assert_eq!(&run(&db, q), want, "indexes on cat, n and f: {q}");
    }
    db.close().unwrap();
    let db = Database::open(dir.path().join("c.mote")).unwrap();
    for (q, want) in queries.iter().zip(&without) {
        assert_eq!(&run(&db, q), want, "after reopen: {q}");
    }
}

/// `g = 7`（200 行）与 `g = 7 AND f > 0`（同样的 200 行）取回的是同一批行: 耗时应当相近
/// （此前后者把同一批行取了两遍）, 带 LIMIT 时与不带其他条件的查询一样只取一页（此前先把
/// 200 行全取回来）。200 行在规划器的取舍线以内: 30 万行上走索引比扫表便宜。
#[test]
fn other_predicates_do_not_double_the_row_fetches() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::create(dir.path().join("c.mote")).unwrap();
    exec(&db, "CREATE TABLE mid (id INT PRIMARY KEY, g INT, f FLOAT)");
    for start in (0..ROWS).step_by(20_000) {
        let values: Vec<String> = (start..start + 20_000)
            .map(|i| format!("({}, {}, {})", i + 1, i % 1_500, (i % 977) as f64 / 3.0))
            .collect();
        exec(&db, &format!("INSERT INTO mid VALUES {}", values.join(",")));
    }
    exec(&db, "CREATE INDEX ix_g ON mid(g)");
    let want: Vec<i64> = (0..ROWS)
        .filter(|i| i % 1_500 == 7)
        .map(|i| i as i64 + 1)
        .collect();
    assert_eq!(want.len(), 200);

    let (plain, got) = best_of(&db, "SELECT id FROM mid WHERE g = 7");
    let (mixed, got2) = best_of(&db, "SELECT id FROM mid WHERE g = 7 AND f > 0");
    assert_eq!(got, want);
    assert_eq!(got2, want);
    eprintln!("plain {plain:?}, with another predicate {mixed:?}");
    assert!(
        mixed < plain.mul_f64(1.8) + std::time::Duration::from_micros(300),
        "plain {plain:?}, with another predicate {mixed:?}: the rows should be fetched once"
    );

    let (plain, got) = best_of(&db, "SELECT id FROM mid WHERE g = 7 LIMIT 5");
    let (mixed, got2) = best_of(&db, "SELECT id FROM mid WHERE g = 7 AND f > 0 LIMIT 5");
    assert_eq!(got.len(), 5);
    assert_eq!(got2, got);
    eprintln!("LIMIT 5: plain {plain:?}, with another predicate {mixed:?}");
    assert!(
        mixed < plain * 4 + std::time::Duration::from_micros(300),
        "LIMIT 5: plain {plain:?}, with another predicate {mixed:?}: only one page should be fetched"
    );
}

/// 交集计划的代价按"两个值互不相关"估: 期望是 `|A| × |B| / 行数`, 真值却可以一直大到
/// `min(|A|, |B|)` —— 两列的值相同（相关）时, `g1 = 7 AND g2 = 7` 的交集就是 `g1 = 7`
/// 自己那 7,500 行, 逐行取回比扫表慢得多。规划器在"期望值划算、上界不划算"的时候把交集
/// 真的数一遍, 按确切的行数定代价: 这一条与没有索引时一样走扫描; 同一个区间里交集确实
/// 很小的那一条（`g1 = 7 AND k = 3`, 22 行）照旧走两个索引。三个等值条件时每一对都是
/// 候选: `g1 = 7 AND g2 = 7 AND k = 3` 取的是 `g1` 与 `k` 的交集, 相邻的那一对不看。
#[test]
fn a_correlated_pair_is_not_fetched_row_by_row() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::create(dir.path().join("c.mote")).unwrap();
    exec(
        &db,
        "CREATE TABLE corr (id INT PRIMARY KEY, g1 INT, g2 INT, k INT)",
    );
    for start in (0..ROWS).step_by(20_000) {
        let values: Vec<String> = (start..start + 20_000)
            .map(|i| format!("({}, {}, {}, {})", i + 1, i % 40, i % 40, i % 333))
            .collect();
        exec(
            &db,
            &format!("INSERT INTO corr VALUES {}", values.join(",")),
        );
    }
    // (SQL, 参照: 各列的 (模数, 值)); 第 i 行（从 0 数）的 g1、g2 是 i % 40, k 是 i % 333
    let sqls: [(&str, &[(usize, usize)]); 5] = [
        (
            "SELECT id FROM corr WHERE g1 = 7 AND g2 = 7",
            &[(40, 7), (40, 7)],
        ),
        (
            "SELECT id FROM corr WHERE g1 = 7 AND k = 3",
            &[(40, 7), (333, 3)],
        ),
        (
            "SELECT id FROM corr WHERE g1 = 7 AND g2 = 7 AND k = 3",
            &[(40, 7), (40, 7), (333, 3)],
        ),
        (
            "SELECT id FROM corr WHERE (g1 = 7 AND g2 = 7) AND k = 3",
            &[(40, 7), (40, 7), (333, 3)],
        ),
        (
            "SELECT id FROM corr WHERE g1 = 7 AND (g2 = 7 AND k = 3)",
            &[(40, 7), (40, 7), (333, 3)],
        ),
    ];
    let without: Vec<(std::time::Duration, Vec<i64>)> =
        sqls.iter().map(|(q, _)| best_of(&db, q)).collect();
    assert_eq!(without[0].1.len(), ROWS / 40);
    assert!(!without[1].1.is_empty() && without[1].1.len() < 40);
    exec(&db, "CREATE INDEX ix_g1 ON corr(g1)");
    exec(&db, "CREATE INDEX ix_g2 ON corr(g2)");
    exec(&db, "CREATE INDEX ix_k ON corr(k)");
    for ((q, conds), (scan, want)) in sqls.iter().zip(&without) {
        let expected: Vec<i64> = (0..ROWS)
            .filter(|i| conds.iter().all(|&(m, v)| i % m == v))
            .map(|i| i as i64 + 1)
            .collect();
        assert_eq!(want, &expected, "{q}");
        let (indexed, got) = best_of(&db, q);
        assert_eq!(&got, want, "{q}");
        eprintln!("{q}: 扫表 {scan:?}, 有索引 {indexed:?}（{} 行）", got.len());
        assert!(
            // 阈值放到 3 倍: debug 构建下规划本身（四次索引探测、数一遍交集）就要十几毫秒,
            // 与扫描同量级; 逐行取回 7,500 行是扫描的 4–6 倍
            indexed < scan.mul_f64(3.0) + std::time::Duration::from_micros(300),
            "{q}: 扫表 {scan:?}, 有索引 {indexed:?} —— 有索引时不该更慢"
        );
    }
}

/// `SELECT … FROM t WHERE col = value`（只有这一个条件、没有别的子句）有一条不经解析器的快路径,
/// 它不走规划器。此前只要列上有索引就把命中的行逐行取回来, 与表的大小无关: 命中超过 10,000 行
/// 时改走的那条逐行过滤的扫描, 比没有索引时的扫描还慢 3 倍。现在它与规划器是同一条取舍 ——
/// 30 万行上命中 15,000 行的值走扫描, 有索引与没有索引一样快。
#[test]
fn the_parserless_equality_path_scans_when_many_rows_match() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::create(dir.path().join("c.mote")).unwrap();
    exec(&db, "CREATE TABLE wide (id INT PRIMARY KEY, g TEXT, n INT)");
    for start in (0..ROWS).step_by(20_000) {
        let values: Vec<String> = (start..start + 20_000)
            .map(|i| format!("({}, 'g{}', {})", i + 1, i % 20, i % 5_000))
            .collect();
        exec(
            &db,
            &format!("INSERT INTO wide VALUES {}", values.join(",")),
        );
    }
    let want: Vec<i64> = (0..ROWS)
        .filter(|i| i % 20 == 3)
        .map(|i| i as i64 + 1)
        .collect();
    let (scan, got) = best_of(&db, "SELECT id FROM wide WHERE g = 'g3'");
    assert_eq!(got, want);
    exec(&db, "CREATE INDEX ix_g ON wide(g)");
    let (indexed, got) = best_of(&db, "SELECT id FROM wide WHERE g = 'g3'");
    assert_eq!(got, want);
    eprintln!("15,000 of 300,000 rows: 扫表 {scan:?}, 有索引 {indexed:?}");
    assert!(
        indexed < scan.mul_f64(2.0) + std::time::Duration::from_micros(300),
        "扫表 {scan:?}, 有索引 {indexed:?} —— 有索引时不该更慢"
    );
}

/// 索引说"没有这个值"就是没有: 命中 0 行的等值、范围查询不再回落到扫表。
///
/// 0.18.6 及更早: 后台建索引的流水线开着的时候（开库期间一直开着）, 列索引给出空结果就当作
/// "索引还没建完", 去扫整张表 —— 查一个不存在的值比查一个存在的值慢两个数量级。
/// 现在只有正在回填的索引（`CREATE INDEX` 还没返回）说了不算。
#[test]
fn a_miss_on_an_index_costs_no_more_than_a_hit() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::create(dir.path().join("c.mote")).unwrap();
    build(&db);
    exec(&db, "CREATE INDEX ix_cat ON big(cat)");
    exec(&db, "CREATE INDEX ix_n ON big(n)");
    // 没有索引可用的一列: 只能扫表, 作为参照
    let (scan, _) = best_of(&db, "SELECT id FROM big WHERE f = -1");
    let (hit, _) = best_of(&db, "SELECT id FROM big WHERE cat = 'c500'");
    eprintln!("30 万行: 扫表 {scan:?}, 走索引命中 300 行 {hit:?}");
    for sql in [
        "SELECT id FROM big WHERE cat = 'nobody'",
        "SELECT id FROM big WHERE n = -1",
        "SELECT * FROM big WHERE cat = 'nobody'",
        "SELECT * FROM big WHERE n BETWEEN -5 AND -1",
        "SELECT * FROM big WHERE n < -1",
        "SELECT id FROM big WHERE cat = 'c500' AND n = -1",
    ] {
        let (miss, got) = best_of(&db, sql);
        eprintln!("{sql}: {miss:?}");
        assert_eq!(got, Vec::<i64>::new(), "{sql}");
        assert!(
            miss * 5 < scan,
            "{sql}: {miss:?}, 扫表 {scan:?} —— 没有的值不该扫表"
        );
    }
    // Right, too: an aggregate over no rows.
    assert_eq!(
        best_of(&db, "SELECT COUNT(*) FROM big WHERE cat = 'nobody'").1,
        vec![0]
    );
}

fn n_of(i: usize) -> i64 {
    (i % NS) as i64
}

fn f_of(i: usize) -> f64 {
    (i % 977) as f64 / 3.0
}

/// 有索引的范围查询走索引, 结果与没有索引时相同。
///
/// 0.18.6 及更早: 列存的表上范围计划一律改走扫描, 有索引的范围查询从头到尾没有用过索引 ——
/// 30 万行上 `n BETWEEN 5000 AND 5010`（110 行）也是整表扫描; `BETWEEN` 和负数边界
/// （`n < 0`）根本没有范围计划。宽范围仍然走扫描: 按行号取回的行多到一定程度就不如扫描。
#[test]
fn a_range_on_an_indexed_column_is_answered_from_the_index() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("c.mote");
    let db = Database::create(&root).unwrap();
    build(&db);
    exec(&db, "CREATE INDEX ix_cat ON big(cat)");
    exec(&db, "CREATE INDEX ix_n ON big(n)");

    let expected = |pred: &dyn Fn(usize) -> bool| -> Vec<i64> {
        (0..ROWS)
            .filter(|&i| pred(i))
            .map(|i| i as i64 + 1)
            .collect()
    };
    let in_range = |i: usize| (5000..=5010).contains(&n_of(i));
    let mut cases: Vec<(&str, Vec<i64>)> = Vec::new();
    for sql in [
        "SELECT id FROM big WHERE n BETWEEN 5000 AND 5010",
        "SELECT id FROM big WHERE n >= 5000 AND n <= 5010",
        "SELECT * FROM big WHERE n BETWEEN 5000 AND 5010",
    ] {
        cases.push((sql, expected(&in_range)));
    }
    for sql in [
        "SELECT id FROM big WHERE n BETWEEN 5000 AND 5010 AND f > 300",
        "SELECT id FROM big WHERE f > 300 AND n BETWEEN 5000 AND 5010",
    ] {
        cases.push((sql, expected(&|i| in_range(i) && f_of(i) > 300.0)));
    }
    cases.push((
        "SELECT id FROM big WHERE cat = 'c500' AND n BETWEEN 5000 AND 5010",
        expected(&|i| i % CATS == 500 && in_range(i)),
    ));
    cases.push((
        "SELECT id FROM big WHERE n > 29990",
        expected(&|i| n_of(i) > 29990),
    ));
    cases.push(("SELECT id FROM big WHERE n < 5", expected(&|i| n_of(i) < 5)));
    cases.push(("SELECT id FROM big WHERE n < 0", vec![]));
    cases.push(("SELECT id FROM big WHERE n BETWEEN -5 AND -1", vec![]));

    let check = |db: &Database, when: &str| {
        // What a scan of this table costs: a predicate no index can answer.
        let scan = best_of(db, "SELECT id FROM big WHERE f = -1").0;
        for (sql, want) in &cases {
            let (took, got) = best_of(db, sql);
            assert_eq!(got, *want, "{when}: {sql}");
            eprintln!("{when}: {sql} -> {} rows in {took:?}", got.len());
            assert!(
                took * 5 < scan,
                "{when}: {sql} took {took:?}; a scan of the table takes {scan:?}"
            );
        }
    };
    check(&db, "before checkpoint");
    db.checkpoint().unwrap();
    check(&db, "after checkpoint");
    db.close().unwrap();
    let db = Database::open(&root).unwrap();
    check(&db, "after reopen");

    // A range that holds half the table is a scan, and costs about half of one.
    let all = best_of(&db, "SELECT id FROM big").0;
    let (wide, got) = best_of(&db, "SELECT id FROM big WHERE n < 15000");
    assert_eq!(got.len(), 150_000);
    eprintln!("wide range (150,000 rows): {wide:?}; all rows (300,000): {all:?}");
    assert!(
        wide < all * 2,
        "a wide range took {wide:?}; reading every row takes {all:?}"
    );
    let _ = db.close();
}
