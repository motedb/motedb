//! `CREATE TEXT INDEX` 在多段的表上只索引每一行的当前文本
//!
//! 0.18.6: 建索引时一个段一个段地扫, 段里每个没打删除标记的行都拿去索引。可是
//! UPDATE 不改老的段 —— 新版本写在后面的段里, 老版本原地不动、也没有删除标记。
//! 于是表里有两个段、又有行被改过的时候, 同一行的新旧两个文本都进了索引:
//! `UPDATE d SET body = 'beta' …` 之后建索引, `MATCH(body, 'alpha')` 仍然命中这些行。
//! DELETE 的行同样: 墓碑在新段里, 老段里的那一行照旧被索引。
//!
//! 行改成什么, 索引里就只有什么。表合并成一段之后再建索引本来就是对的 —— 这里拿
//! 它当对照。

use motedb::sql::{Lexer, Parser, QueryExecutor};
use motedb::types::Value;
use motedb::{MoteDB, QueryResult};
use std::sync::Arc;
use tempfile::TempDir;

const N: i64 = 600;

fn exec(db: &Arc<MoteDB>, sql: &str) -> QueryResult {
    let stmt = Parser::new(Lexer::new(sql).tokenize().unwrap())
        .parse()
        .unwrap();
    QueryExecutor::new(db.clone())
        .execute_streaming_ref(&stmt)
        .unwrap()
        .materialize()
        .unwrap()
}

fn ids(db: &Arc<MoteDB>, sql: &str) -> Vec<i64> {
    match exec(db, sql) {
        QueryResult::Select { rows, .. } => rows
            .iter()
            .map(|r| match &r[0] {
                Value::Integer(i) => *i,
                other => panic!("{sql}: not an id: {other:?}"),
            })
            .collect(),
        other => panic!("{sql}: {other:?}"),
    }
}

fn segments(db: &Arc<MoteDB>, table: &str) -> Vec<(u64, usize)> {
    db.get_col_segment_store(table)
        .unwrap()
        .segments_snapshot()
        .iter()
        .map(|s| (s.id, s.row_count))
        .collect()
}

/// 改成 beta 的行（没被删的）; 删掉的行; 改成 gamma 的行
fn beta(id: i64) -> bool {
    id % 7 == 0 && id % 49 != 0
}
fn deleted(id: i64) -> bool {
    id % 11 == 5
}
fn gamma(id: i64) -> bool {
    id % 49 == 0
}

/// 同一串写入: 两批各一次 `flush`（两个段）, 然后改、删、再改 —— 新版本和墓碑落在
/// 后面的段里。不经 checkpoint。
fn write(db: &Arc<MoteDB>, table: &str) {
    exec(
        db,
        &format!("CREATE TABLE {table} (id INT PRIMARY KEY, body TEXT)"),
    );
    for (first, last) in [(0, N / 2), (N / 2, N)] {
        for chunk in (first..last).collect::<Vec<_>>().chunks(150) {
            let values: Vec<String> = chunk
                .iter()
                .map(|i| format!("({i}, 'alpha doc {}')", i % 9))
                .collect();
            exec(
                db,
                &format!("INSERT INTO {table} VALUES {}", values.join(", ")),
            );
        }
        MoteDB::flush(db).unwrap();
    }
    exec(
        db,
        &format!("UPDATE {table} SET body = 'beta doc' WHERE id % 7 = 0"),
    );
    exec(db, &format!("DELETE FROM {table} WHERE id % 11 = 5"));
    exec(
        db,
        &format!("UPDATE {table} SET body = 'gamma doc' WHERE id % 49 = 0"),
    );
    MoteDB::flush(db).unwrap();
}

struct Fixture {
    db: Arc<MoteDB>,
    /// 库的目录: 放在这里让它活到测试结束（`TempDir` 一_drop 就把库删了）
    _dir: TempDir,
    path: std::path::PathBuf,
    alpha: Vec<i64>,
    beta: Vec<i64>,
    gamma: Vec<i64>,
}

fn open() -> Fixture {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("fts.mote");
    let db = Arc::new(MoteDB::create(&path).unwrap());
    // 对照: 同样的内容, 一段（VACUUM 作用于整库的表, `d` 这时还不存在）
    write(&db, "m");
    MoteDB::vacuum(&db).unwrap();
    assert_eq!(segments(&db, "m").len(), 1);
    write(&db, "d");
    assert!(
        segments(&db, "d").len() >= 2,
        "d is multi-segment: {:?}",
        segments(&db, "d")
    );
    let alpha: Vec<i64> = (0..N)
        .filter(|id| !deleted(*id) && !beta(*id) && !gamma(*id))
        .collect();
    let beta: Vec<i64> = (0..N).filter(|id| !deleted(*id) && beta(*id)).collect();
    let gamma: Vec<i64> = (0..N).filter(|id| !deleted(*id) && gamma(*id)).collect();
    // 表里的数据本身是对的（建索引之前）
    for (term, want) in [("alpha", &alpha), ("beta", &beta), ("gamma", &gamma)] {
        let like = ids(
            &db,
            &format!("SELECT id FROM d WHERE body LIKE '{term}%' ORDER BY id"),
        );
        assert_eq!(&like, want, "rows whose text starts with {term}");
    }
    Fixture {
        db,
        _dir: dir,
        path,
        alpha,
        beta,
        gamma,
    }
}

impl Fixture {
    fn check(&self, what: &str) {
        for (term, _want) in [
            ("alpha", &self.alpha),
            ("beta", &self.beta),
            ("gamma", &self.gamma),
        ] {
            for template in [
                "SELECT id FROM d WHERE MATCH(body, '{term}') ORDER BY id",
                "SELECT id FROM d WHERE MATCH(body, '{term} doc') ORDER BY id",
                "SELECT COUNT(*) FROM d WHERE MATCH(body, '{term}')",
                "SELECT id, body FROM d WHERE MATCH(body, '{term}') ORDER BY id",
            ] {
                let sql = template.replace("{term}", term);
                let got = exec(&self.db, &sql);
                let want = exec(&self.db, &sql.replace(" FROM d", " FROM m"));
                let fmt = |r: &QueryResult| match r {
                    QueryResult::Select { rows, .. } => rows
                        .iter()
                        .map(|row| {
                            row.iter()
                                .map(|v| format!("{v:?}"))
                                .collect::<Vec<_>>()
                                .join(",")
                        })
                        .collect::<Vec<_>>(),
                    other => panic!("{other:?}"),
                };
                assert_eq!(fmt(&got), fmt(&want), "{what}: {sql}");
            }
        }
        // 绝对值（不只是对照）: 按当前文本 LIKE 出来的行集合
        for (term, want) in [
            ("alpha", &self.alpha),
            ("beta", &self.beta),
            ("gamma", &self.gamma),
        ] {
            let got = ids(
                &self.db,
                &format!("SELECT id FROM d WHERE MATCH(body, '{term}') ORDER BY id"),
            );
            assert_eq!(&got, want, "{what}: MATCH(body, '{term}')");
            let got = ids(
                &self.db,
                &format!(
                    "SELECT id FROM d WHERE MATCH(body, '{term}') AND body LIKE '{term}%' ORDER BY id"
                ),
            );
            assert_eq!(&got, want, "{what}: MATCH + LIKE on '{term}'");
        }
        // 删掉的行不会被 MATCH 带回来
        assert!(!self
            .alpha
            .iter()
            .chain(&self.beta)
            .chain(&self.gamma)
            .any(|id| deleted(*id)));
    }
}

#[test]
fn a_text_index_built_after_updates_and_deletes_matches_the_current_text() {
    let f = open();
    exec(&f.db, "CREATE TEXT INDEX di ON d (body)");
    exec(&f.db, "CREATE TEXT INDEX mi ON m (body)");
    f.check("CREATE TEXT INDEX on a multi-segment table");
    // 建好索引之后再改几行: 增量维护那条路本来就是对的, 一起看
    exec(&f.db, "UPDATE d SET body = 'delta doc' WHERE id = 3");
    exec(&f.db, "UPDATE m SET body = 'delta doc' WHERE id = 3");
    exec(&f.db, "DELETE FROM d WHERE id = 4");
    exec(&f.db, "DELETE FROM m WHERE id = 4");
    for term in ["alpha", "beta", "gamma", "delta"] {
        let got = ids(
            &f.db,
            &format!("SELECT id FROM d WHERE MATCH(body, '{term}') ORDER BY id"),
        );
        let want = ids(
            &f.db,
            &format!("SELECT id FROM m WHERE MATCH(body, '{term}') ORDER BY id"),
        );
        assert_eq!(got, want, "after later writes: {term}");
    }
}

#[test]
fn the_index_survives_reopen() {
    let f = open();
    exec(&f.db, "CREATE TEXT INDEX di ON d (body)");
    exec(&f.db, "CREATE TEXT INDEX mi ON m (body)");
    f.check("before close");
    let path = f.path.clone();
    // `Database::close` 在引擎上做的最后一步就是这一次全量 checkpoint
    f.db.checkpoint_full().unwrap();
    drop(f.db);
    let db = Arc::new(MoteDB::open(&path).unwrap());
    let f = Fixture {
        db,
        _dir: f._dir,
        path,
        alpha: f.alpha,
        beta: f.beta,
        gamma: f.gamma,
    };
    f.check("after reopen");
}
