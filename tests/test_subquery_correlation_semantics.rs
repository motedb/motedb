//! UPDATE / DELETE / SELECT 里的子查询: 相关的按行求值, 看到的是语句开始时的表
//!
//! 0.18.6 的 UPDATE 和 DELETE 把 WHERE 交给不执行子查询的求值器。不相关的子查询
//! （`IN (SELECT …)`、`v < (SELECT AVG(v) FROM t)`）在求值之前已经换成了常数, 所以没
//! 事; 留有子查询节点的形状则每一行都算成 false:
//!
//! ```text
//! SELECT COUNT(*) FROM t WHERE EXISTS (SELECT 1 FROM t y WHERE y.id = t.id AND y.v < 3)   18
//! UPDATE t SET s = 1 WHERE EXISTS (SELECT 1 FROM t y WHERE y.id = t.id AND y.v < 3)      改了 0 行
//! DELETE FROM t WHERE EXISTS (SELECT 1 FROM t y WHERE y.id = t.id AND y.v < 3)           删了 0 行
//! ```
//!
//! 相关的标量子查询更隐蔽 —— 它被当成不相关的先算成了一个常数（`v < (SELECT AVG(y.v)
//! FROM t y WHERE y.g = t.g)` 改了 18 行, 应当是 20 行）。SET 里同理: `SET s = (SELECT
//! MAX(y.v) FROM t y WHERE y.g = t.g)` 给每一行写同一个常数, 引用别的表时报 "Column not
//! found: t.g"。SELECT 列表里嵌在算式中的相关子查询也按不相关的算。
//!
//! 规则: WHERE / SET 里留着子查询节点的语句, 每一行都先把外层列绑进子查询再执行;
//! 子查询看到的是**这条语句开始时的表**（SQL 的语义）—— 自动提交下写入本来就在所有行
//! 求值之后才落盘; 事务里也先求值完再记。
//!
//! 没有改的（0.18.6 与现在相同, SELECT 和 DML 一致）: 相关的 `IN (SELECT …)` 仍按不相关的
//! 子查询处理 —— 子查询只执行一次, 外层列绑不上。
//!
//! 期望值在 Rust 里按同一份数据的定义算出来（`v`、`g`、分组统计）, 不靠引擎自己。

use motedb::sql::{Lexer, Parser, QueryExecutor};
use motedb::types::Value;
use motedb::{MoteDB, QueryResult};
use std::sync::Arc;
use tempfile::TempDir;

fn v(id: i64) -> i64 {
    id % 7
}
fn g(id: i64) -> i64 {
    id % 4
}
/// 第二种分组: 连续 4 行一组。`g` 的每一组都恰好覆盖 v 的全部取值（组最大值都是 6）,
/// 分不出"按组算"和"把整张表当成一组"; `h` 的各组最大值不同
fn h(id: i64) -> i64 {
    id / 4
}
fn u_m(k: i64) -> Option<i64> {
    (0..4).contains(&k).then(|| 100 + k)
}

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

fn affected(db: &Arc<MoteDB>, sql: &str) -> usize {
    exec(db, sql).affected_rows()
}

fn rows(db: &Arc<MoteDB>, sql: &str) -> Vec<Vec<Value>> {
    match exec(db, sql) {
        QueryResult::Select { rows, .. } => rows,
        other => panic!("{sql}: {other:?}"),
    }
}

fn ids(db: &Arc<MoteDB>, sql: &str) -> Vec<i64> {
    rows(db, sql)
        .iter()
        .map(|r| match &r[0] {
            Value::Integer(i) => *i,
            other => panic!("{sql}: not an id: {other:?}"),
        })
        .collect()
}

fn line(row: &[Value]) -> String {
    row.iter()
        .map(|x| format!("{x:?}"))
        .collect::<Vec<_>>()
        .join(",")
}

/// 建库: 表 `u`, 再建表 `{t}`（`ids` 这些行, `s` 都是 0）
fn open(t: &str, ids: &[i64]) -> (Arc<MoteDB>, TempDir) {
    let dir = TempDir::new().unwrap();
    let db = Arc::new(MoteDB::create(dir.path().join("q.mote")).unwrap());
    exec(&db, "CREATE TABLE u (k INT, m INT)");
    for k in 0..4 {
        exec(
            &db,
            &format!("INSERT INTO u VALUES ({k}, {})", u_m(k).unwrap()),
        );
    }
    exec(
        &db,
        &format!("CREATE TABLE {t} (id INT PRIMARY KEY, v INT, g INT, h INT, s INT)"),
    );
    for id in ids {
        exec(
            &db,
            &format!(
                "INSERT INTO {t} VALUES ({id}, {}, {}, {}, 0)",
                v(*id),
                g(*id),
                h(*id)
            ),
        );
    }
    (db, dir)
}

/// 一组统计量, 按语句开始时的行算
struct Stat {
    ids: Vec<i64>,
}
impl Stat {
    fn group(&self, gid: i64) -> Vec<i64> {
        self.ids
            .iter()
            .copied()
            .filter(|id| g(*id) == gid)
            .collect()
    }
    fn avg_all(&self) -> f64 {
        let sum: i64 = self.ids.iter().map(|id| v(*id)).sum();
        sum as f64 / self.ids.len() as f64
    }
    fn avg_group(&self, gid: i64) -> f64 {
        let sum: i64 = self.group(gid).iter().map(|id| v(*id)).sum();
        sum as f64 / self.group(gid).len() as f64
    }
    fn group_h(&self, hid: i64) -> Vec<i64> {
        self.ids
            .iter()
            .copied()
            .filter(|id| h(*id) == hid)
            .collect()
    }
    fn max_group_h(&self, hid: i64) -> i64 {
        self.group_h(hid).iter().map(|id| v(*id)).max().unwrap()
    }
    fn sum_group_h(&self, hid: i64) -> i64 {
        self.group_h(hid).iter().map(|id| v(*id)).sum()
    }
    fn max_group(&self, gid: i64) -> i64 {
        self.group(gid).iter().map(|id| v(*id)).max().unwrap()
    }
    fn sum_group(&self, gid: i64) -> i64 {
        self.group(gid).iter().map(|id| v(*id)).sum()
    }
}

/// 一种 WHERE 写法: SQL（`{t}` 换成表名）+ 按模型判断一行是否满足
struct Shape {
    name: &'static str,
    sql: &'static str,
    matches: fn(&Stat, i64) -> bool,
}

fn corr_exists(st: &Stat, id: i64) -> bool {
    st.ids.iter().any(|y| *y == id && v(*y) < 3)
}
fn group_has_small(st: &Stat, id: i64) -> bool {
    st.group(g(id)).iter().any(|y| v(*y) < 3)
}
fn shapes() -> Vec<Shape> {
    vec![
        Shape {
            name: "correlated EXISTS",
            sql: "EXISTS (SELECT 1 FROM {t} y WHERE y.id = {t}.id AND y.v < 3)",
            matches: corr_exists,
        },
        Shape {
            name: "correlated NOT EXISTS",
            sql: "NOT EXISTS (SELECT 1 FROM {t} y WHERE y.id = {t}.id AND y.v < 3)",
            matches: |st, id| !corr_exists(st, id),
        },
        Shape {
            name: "uncorrelated EXISTS",
            sql: "EXISTS (SELECT 1 FROM {t} y WHERE y.v < 3)",
            matches: |st, _| st.ids.iter().any(|y| v(*y) < 3),
        },
        Shape {
            name: "uncorrelated NOT EXISTS",
            sql: "NOT EXISTS (SELECT 1 FROM {t} y WHERE y.v < 3)",
            matches: |st, _| !st.ids.iter().any(|y| v(*y) < 3),
        },
        Shape {
            name: "EXISTS against another table",
            sql: "EXISTS (SELECT 1 FROM u WHERE u.k = {t}.g)",
            matches: |_, id| u_m(g(id)).is_some(),
        },
        Shape {
            name: "EXISTS inside AND",
            sql: "EXISTS (SELECT 1 FROM {t} y WHERE y.id = {t}.id AND y.v < 3) AND v <> 99",
            matches: corr_exists,
        },
        Shape {
            name: "EXISTS inside OR",
            sql: "v < 3 OR EXISTS (SELECT 1 FROM {t} y WHERE y.id = {t}.id AND y.v > 5)",
            matches: |_, id| v(id) < 3 || v(id) > 5,
        },
        Shape {
            name: "EXISTS on the group",
            sql: "EXISTS (SELECT 1 FROM {t} y WHERE y.g = {t}.g AND y.v < 3)",
            matches: group_has_small,
        },
        Shape {
            name: "uncorrelated scalar",
            sql: "v < (SELECT AVG(v) FROM {t})",
            matches: |st, id| (v(id) as f64) < st.avg_all(),
        },
        Shape {
            name: "correlated scalar on the right",
            sql: "v < (SELECT AVG(y.v) FROM {t} y WHERE y.g = {t}.g)",
            matches: |st, id| (v(id) as f64) < st.avg_group(g(id)),
        },
        Shape {
            name: "correlated scalar on the left",
            sql: "(SELECT MAX(y.v) FROM {t} y WHERE y.g = {t}.g) >= v",
            matches: |st, id| st.max_group(g(id)) >= v(id),
        },
        Shape {
            name: "correlated COUNT",
            sql: "(SELECT COUNT(*) FROM {t} y WHERE y.g = {t}.g) >= 10",
            matches: |st, id| st.group(g(id)).len() >= 10,
        },
        Shape {
            name: "uncorrelated IN",
            sql: "id IN (SELECT id FROM {t} WHERE v < 3)",
            matches: |_, id| v(id) < 3,
        },
        Shape {
            name: "uncorrelated NOT IN",
            sql: "id NOT IN (SELECT y.id FROM {t} y WHERE y.v < 3)",
            matches: |_, id| v(id) >= 3,
        },
        Shape {
            name: "scalar against another table",
            sql: "{t}.v < (SELECT MAX(k) FROM u)",
            matches: |_, id| v(id) < 3,
        },
    ]
}

const N: i64 = 40;

fn expected(shape: &Shape, st: &Stat) -> Vec<i64> {
    st.ids
        .iter()
        .copied()
        .filter(|id| (shape.matches)(st, *id))
        .collect()
}

/// 一次自动提交的 UPDATE、一次自动提交的 DELETE: 动的行 = 模型算出来的行（也 = SELECT 的行）
fn check_autocommit(shape: &Shape) {
    let st = Stat {
        ids: (0..N).collect(),
    };
    let want = expected(shape, &st);
    let where_t = shape.sql.replace("{t}", "t");

    let (db, _dir) = open("t", &st.ids);
    let select = ids(
        &db,
        &format!("SELECT id FROM t WHERE {where_t} ORDER BY id"),
    );
    assert_eq!(
        select, want,
        "{}: SELECT disagrees with the model",
        shape.name
    );
    let n = affected(&db, &format!("UPDATE t SET s = 1 WHERE {where_t}"));
    assert_eq!(n, want.len(), "{}: UPDATE touched {n} rows", shape.name);
    assert_eq!(
        ids(&db, "SELECT id FROM t WHERE s = 1 ORDER BY id"),
        want,
        "{}: UPDATE touched the wrong rows",
        shape.name
    );

    let (db, _dir) = open("t", &st.ids);
    let n = affected(&db, &format!("DELETE FROM t WHERE {where_t}"));
    assert_eq!(n, want.len(), "{}: DELETE touched {n} rows", shape.name);
    let left: Vec<i64> = st
        .ids
        .iter()
        .copied()
        .filter(|id| !want.contains(id))
        .collect();
    assert_eq!(
        ids(&db, "SELECT id FROM t ORDER BY id"),
        left,
        "{}: DELETE removed the wrong rows",
        shape.name
    );
}

#[test]
fn update_and_delete_touch_the_same_rows_as_select() {
    for shape in shapes() {
        check_autocommit(&shape);
    }
}

/// 事务里（含事务内插入、还没落盘的行）: 动的行 = 模型按语句开始时的行算出来的行
fn check_in_transaction(shape: &Shape) {
    let ids0: Vec<i64> = (0..N).collect();
    let extra: Vec<i64> = (N..N + 5).collect();
    let all: Vec<i64> = ids0.iter().chain(&extra).copied().collect();
    let values: Vec<String> = extra
        .iter()
        .map(|id| format!("({id}, {}, {}, {}, 0)", v(*id), g(*id), h(*id)))
        .collect();
    let where_t = shape.sql.replace("{t}", "t");
    let want = expected(shape, &Stat { ids: all.clone() });
    let left: Vec<i64> = all
        .iter()
        .copied()
        .filter(|id| !want.contains(id))
        .collect();

    let (db, _dir) = open("t", &ids0);
    exec(&db, "BEGIN");
    exec(&db, &format!("INSERT INTO t VALUES {}", values.join(", ")));
    let select = ids(
        &db,
        &format!("SELECT id FROM t WHERE {where_t} ORDER BY id"),
    );
    assert_eq!(select, want, "{}: SELECT in a transaction", shape.name);
    let n = affected(&db, &format!("UPDATE t SET s = 1 WHERE {where_t}"));
    assert_eq!(
        n,
        want.len(),
        "{}: UPDATE in a transaction touched {n} rows",
        shape.name
    );
    assert_eq!(
        ids(&db, "SELECT id FROM t WHERE s = 1 ORDER BY id"),
        want,
        "{}: UPDATE in a transaction touched the wrong rows",
        shape.name
    );
    exec(&db, "ROLLBACK");

    let (db, _dir) = open("t", &ids0);
    exec(&db, "BEGIN");
    exec(&db, &format!("INSERT INTO t VALUES {}", values.join(", ")));
    let n = affected(&db, &format!("DELETE FROM t WHERE {where_t}"));
    assert_eq!(
        n,
        want.len(),
        "{}: DELETE in a transaction touched {n} rows",
        shape.name
    );
    assert_eq!(
        ids(&db, "SELECT id FROM t ORDER BY id"),
        left,
        "{}: DELETE in a transaction removed the wrong rows",
        shape.name
    );
    exec(&db, "COMMIT");
    assert_eq!(
        ids(&db, "SELECT id FROM t ORDER BY id"),
        left,
        "{}: after COMMIT",
        shape.name
    );
}

#[test]
fn the_same_inside_a_transaction_including_uncommitted_rows() {
    for shape in shapes() {
        check_in_transaction(&shape);
    }
}

/// 子查询依赖的正好是这条语句自己在改的数据: 每一行仍按语句开始时的表判断
#[test]
fn subqueries_see_the_table_as_it_was_when_the_statement_started() {
    // 三种写法在语句开始时对每一行都成立 —— 40 行都该动。它们依赖的正好是这条语句自己在改的
    // 数据: 后面几行的子查询如果看到了自己前面写进去的行, 就不再成立（删掉一些之后组里
    // 不足 10 行; 一行改成 106 之后组里的最大值不再是 6; 组里 v < 3 的行删光之后 EXISTS
    // 变假）。
    let ids0: Vec<i64> = (0..N).collect();
    let count_shape = "(SELECT COUNT(*) FROM {t} y WHERE y.g = {t}.g) >= 10";
    // 每组的最大值都是 6: 40 行都该改
    let max_shape = "(SELECT MAX(y.v) FROM {t} y WHERE y.g = {t}.g) = 6";
    let exists_shape = "EXISTS (SELECT 1 FROM {t} y WHERE y.g = {t}.g AND y.v < 3)";
    for (shape, want) in [(count_shape, 40), (max_shape, 40), (exists_shape, 40)] {
        // 自动提交的 DELETE / UPDATE: 写入在所有行求值之后
        let (db, _dir) = open("t", &ids0);
        let n = affected(
            &db,
            &format!("DELETE FROM t WHERE {}", shape.replace("{t}", "t")),
        );
        assert_eq!(n, want, "{shape}: autocommit DELETE");
        let (db, _dir) = open("t", &ids0);
        let n = affected(
            &db,
            &format!(
                "UPDATE t SET v = v + 100 WHERE {}",
                shape.replace("{t}", "t")
            ),
        );
        assert_eq!(n, want, "{shape}: autocommit UPDATE");

        // 事务里也一样
        let (db, _dir) = open("t", &ids0);
        exec(&db, "BEGIN");
        let n = affected(
            &db,
            &format!("DELETE FROM t WHERE {}", shape.replace("{t}", "t")),
        );
        assert_eq!(n, want, "{shape}: DELETE in a transaction");
        assert_eq!(
            ids(&db, "SELECT COUNT(*) FROM t"),
            vec![N - want as i64],
            "{shape}: DELETE in a transaction, rows left"
        );
        exec(&db, "ROLLBACK");
        let (db, _dir) = open("t", &ids0);
        exec(&db, "BEGIN");
        let n = affected(
            &db,
            &format!(
                "UPDATE t SET v = v + 100 WHERE {}",
                shape.replace("{t}", "t")
            ),
        );
        assert_eq!(n, want, "{shape}: UPDATE in a transaction");
        assert_eq!(
            ids(&db, "SELECT COUNT(*) FROM t WHERE v >= 100"),
            vec![want as i64],
            "{shape}: UPDATE in a transaction, rows changed"
        );
        exec(&db, "COMMIT");
    }
}

/// 一种 SET 写法的模型: 按语句开始时的行, 给出一行该写进去的值
type SetModel = Box<dyn Fn(&Stat, i64) -> Value>;

/// SET 里的子查询: 相关的每行一个值
#[test]
fn set_with_a_correlated_subquery_computes_a_value_per_row() {
    let ids0: Vec<i64> = (0..N).collect();
    let extra: Vec<i64> = (N..N + 5).collect();
    let sets: Vec<(&str, SetModel)> = vec![
        (
            "(SELECT MAX(y.v) FROM {t} y WHERE y.g = {t}.g)",
            Box::new(|st, id| Value::Integer(st.max_group(g(id)))),
        ),
        (
            "(SELECT MAX(y.v) FROM {t} y WHERE y.h = {t}.h)",
            Box::new(|st, id| Value::Integer(st.max_group_h(h(id)))),
        ),
        (
            "(SELECT m FROM u WHERE u.k = {t}.g)",
            Box::new(|_st, id| match u_m(g(id)) {
                Some(m) => Value::Integer(m),
                None => Value::Null,
            }),
        ),
        (
            "(SELECT m FROM u WHERE u.k = {t}.g + 9)",
            Box::new(|_, _| Value::Null),
        ),
        (
            "(SELECT MAX(y.v) FROM {t} y WHERE y.g = {t}.g) + v",
            Box::new(|st, id| Value::Integer(st.max_group(g(id)) + v(id))),
        ),
        (
            "(SELECT SUM(y.v) FROM {t} y WHERE y.g = {t}.g) + 1000",
            Box::new(|st, id| Value::Integer(st.sum_group(g(id)) + 1000)),
        ),
        (
            "(SELECT SUM(y.v) FROM {t} y WHERE y.h = {t}.h) + 1000",
            Box::new(|st, id| Value::Integer(st.sum_group_h(h(id)) + 1000)),
        ),
        (
            "(SELECT MAX(v) FROM {t})",
            Box::new(|st, _| Value::Integer(st.ids.iter().map(|id| v(*id)).max().unwrap())),
        ),
    ];
    for (set, model) in &sets {
        // 自动提交; 事务里（含事务内插入的行）
        for in_txn in [false, true] {
            let (db, _dir) = open("t", &ids0);
            let st = if in_txn {
                exec(&db, "BEGIN");
                let values: Vec<String> = extra
                    .iter()
                    .map(|id| format!("({id}, {}, {}, {}, 0)", v(*id), g(*id), h(*id)))
                    .collect();
                exec(&db, &format!("INSERT INTO t VALUES {}", values.join(", ")));
                Stat {
                    ids: ids0.iter().chain(&extra).copied().collect(),
                }
            } else {
                Stat { ids: ids0.clone() }
            };
            let n = affected(
                &db,
                &format!("UPDATE t SET s = {}", set.replace("{t}", "t")),
            );
            assert_eq!(n, st.ids.len(), "{set}: affected rows (txn {in_txn})");
            let mut want: Vec<String> = st
                .ids
                .iter()
                .map(|id| line(&[Value::Integer(*id), model(&st, *id)]))
                .collect();
            want.sort();
            let mut got: Vec<String> = rows(&db, "SELECT id, s FROM t")
                .iter()
                .map(|r| line(r))
                .collect();
            got.sort();
            assert_eq!(got, want, "{set}: values written (txn {in_txn})");
            if in_txn {
                exec(&db, "COMMIT");
            }
            let mut got: Vec<String> = rows(&db, "SELECT id, s FROM t")
                .iter()
                .map(|r| line(r))
                .collect();
            got.sort();
            assert_eq!(got, want, "{set}: values after commit (txn {in_txn})");
        }
    }
}

/// SELECT 列表里嵌在算式中的相关子查询按行求值
#[test]
fn select_list_nested_correlated_subquery_is_evaluated_per_row() {
    let ids0: Vec<i64> = (0..N).collect();
    let (db, _dir) = open("t", &ids0);
    let st = Stat { ids: ids0 };
    let sub = "(SELECT MAX(y.v) FROM t y WHERE y.h = t.h)";
    // 每一行自己的值: 所在组（h）的最大值 + v —— 各组的最大值不同
    let value = |id: i64| Value::Integer(st.max_group_h(h(id)) + v(id));
    let all: Vec<i64> = st.ids.clone();
    let over_one: Vec<i64> = st.ids.iter().copied().filter(|id| v(*id) > 1).collect();
    let group_one: Vec<i64> = st.ids.iter().copied().filter(|id| g(*id) == 1).collect();
    let mut descending = all.clone();
    descending.reverse();
    let first_four: Vec<i64> = all[..4].to_vec();
    for (sql, ids) in [
        (
            format!("SELECT id, {sub} + v FROM t ORDER BY id"),
            all.clone(),
        ),
        (
            format!("SELECT id, {sub} + v FROM t WHERE v > 1 ORDER BY id"),
            over_one,
        ),
        (
            format!("SELECT id, {sub} + v FROM t WHERE g = 1 ORDER BY id"),
            group_one,
        ),
        (
            format!("SELECT id, {sub} + v FROM t ORDER BY id DESC"),
            descending,
        ),
        (
            format!("SELECT id, ({sub} + v) * 1 FROM t ORDER BY id LIMIT 4"),
            first_four,
        ),
    ] {
        let want: Vec<String> = ids
            .iter()
            .map(|id| line(&[Value::Integer(*id), value(*id)]))
            .collect();
        let got: Vec<String> = rows(&db, &sql).iter().map(|r| line(r)).collect();
        assert_eq!(got, want, "{sql}");
    }
    // 按别名排序用的是每一行自己的值
    let mut keyed: Vec<(i64, i64)> = all
        .iter()
        .map(|id| (st.max_group_h(h(*id)) + v(*id), *id))
        .collect();
    keyed.sort_by(|a, b| b.0.cmp(&a.0).then(a.1.cmp(&b.1)));
    let got: Vec<(i64, i64)> = rows(
        &db,
        &format!("SELECT id, {sub} + v AS s FROM t ORDER BY s DESC, id"),
    )
    .iter()
    .map(|r| match (&r[0], &r[1]) {
        (Value::Integer(a), Value::Integer(b)) => (*b, *a),
        other => panic!("{other:?}"),
    })
    .collect();
    assert_eq!(got, keyed, "ORDER BY the aliased value");
}
