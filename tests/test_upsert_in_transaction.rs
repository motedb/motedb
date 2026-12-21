//! 事务里对"本事务刚插进去的行"做 upsert —— 那一行还只在 write_set 里。
//!
//! 0.18.7 及以前, upsert 把更新后的行直接写进存储, 没有回滚记录:
//!
//! * 回滚之后那一行留在表里 —— 一个被回滚的事务的行;
//! * `DO UPDATE SET id = <别的号>`: 旧键下和新键下各一行, 同一个主键, 旧键从此插不进去;
//! * `INSERT OR REPLACE`: 报 "Duplicate primary key"（撞上了自己缓冲的那一行）; 回滚时
//!   撤回记录把旧行插回表里。
//!
//! 现在 upsert 碰到的是本事务自己的行, 更新就留在 write_set 里（改了整数主键的搬家）,
//! 提交时一起落盘, 回滚时一起丢。这里每一条都先在未修改的 0.18.7 上复现。

use motedb::types::Value;
use motedb::Database;
use tempfile::TempDir;

/// The three spellings of an upsert against row 4, and what they leave.
const UPSERTS: [(&str, (i64, i64)); 3] = [
    (
        "INSERT INTO g VALUES (4, 44) ON CONFLICT (id) DO UPDATE SET v = 44",
        (4, 44),
    ),
    (
        "INSERT INTO g VALUES (4, 44) ON CONFLICT (id) DO UPDATE SET v = 44, id = 200",
        (200, 44),
    ),
    ("INSERT OR REPLACE INTO g VALUES (4, 44)", (4, 44)),
];

fn exec(db: &Database, sql: &str) {
    db.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
}

/// `g (id INT PRIMARY KEY, v INT)` with the rows 0, 1, 2.
fn fresh() -> (Database, TempDir) {
    let dir = TempDir::new().unwrap();
    let db = Database::create(dir.path()).unwrap();
    exec(&db, "CREATE TABLE g (id INT PRIMARY KEY, v INT)");
    for i in 0..3 {
        exec(&db, &format!("INSERT INTO g VALUES ({i}, {i})"));
    }
    (db, dir)
}

fn rows(db: &Database) -> Vec<(i64, i64)> {
    db.query("SELECT id, v FROM g ORDER BY id")
        .unwrap()
        .iter()
        .map(|r| match (&r[0], &r[1]) {
            (Value::Integer(i), Value::Integer(v)) => (*i, *v),
            other => panic!("{other:?}"),
        })
        .collect()
}

fn base() -> Vec<(i64, i64)> {
    vec![(0, 0), (1, 1), (2, 2)]
}

/// 回滚之后表里什么都没多 —— 三种写法都一样。
#[test]
fn a_rolled_back_upsert_leaves_nothing_behind() {
    for (upsert, _) in UPSERTS {
        let (db, _dir) = fresh();
        exec(&db, "BEGIN");
        exec(&db, "INSERT INTO g VALUES (4, 4)");
        exec(&db, upsert);
        exec(&db, "ROLLBACK");
        assert_eq!(rows(&db), base(), "{upsert}");
        // The key of the row the transaction inserted is free again.
        exec(&db, "INSERT INTO g VALUES (4, 5)");
        assert_eq!(rows(&db), [base(), vec![(4, 5)]].concat(), "{upsert}");
        db.close().unwrap();
    }
}

/// 提交之后只有一行: 改了号的在新号下, 旧号空出来了。
#[test]
fn a_committed_upsert_leaves_one_row() {
    for (upsert, left) in UPSERTS {
        let (db, _dir) = fresh();
        exec(&db, "BEGIN");
        exec(&db, "INSERT INTO g VALUES (4, 4)");
        exec(&db, upsert);
        exec(&db, "COMMIT");
        let mut expected = base();
        expected.push(left);
        assert_eq!(rows(&db), expected, "{upsert}");
        assert_eq!(
            db.query(&format!("SELECT v FROM g WHERE id = {}", left.0))
                .unwrap(),
            vec![vec![Value::Integer(left.1)]],
            "{upsert}"
        );
        if left.0 != 4 {
            exec(&db, "INSERT INTO g VALUES (4, 5)");
            assert_eq!(rows(&db).len(), 5, "{upsert}");
        }
        db.close().unwrap();
    }
}

/// 回到保存点: 保存点之后的事务里的 upsert 跟着插入一起回去。
#[test]
fn rollback_to_a_savepoint_takes_the_upsert_back() {
    for (upsert, _) in UPSERTS {
        let (db, _dir) = fresh();
        exec(&db, "BEGIN");
        exec(&db, "SAVEPOINT a");
        exec(&db, "INSERT INTO g VALUES (4, 4)");
        exec(&db, upsert);
        exec(&db, "ROLLBACK TO a");
        exec(&db, "COMMIT");
        assert_eq!(rows(&db), base(), "{upsert}");
        db.close().unwrap();
    }
}

/// 冲突的行是事务开始之前就在表里的: 写在存储上, 回滚撤得回来 —— 改了号的搬回去
/// （0.18.7: 旧键恢复了, 新键下那一份留着）。
#[test]
fn an_upsert_on_a_stored_row_is_undone_by_a_rollback() {
    for (upsert, _) in UPSERTS {
        let (db, _dir) = fresh();
        exec(&db, "INSERT INTO g VALUES (4, 4)");
        exec(&db, "BEGIN");
        exec(&db, upsert);
        exec(&db, "ROLLBACK");
        let mut expected = base();
        expected.push((4, 4));
        assert_eq!(rows(&db), expected, "{upsert}");
        db.close().unwrap();
    }
}
