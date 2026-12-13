//! `DROP INDEX` / `DROP TABLE` 把索引删干净: 内存里的、登记项、磁盘上的文件; 用同一个
//! 名字再建的索引从空开始
//!
//! 0.18.6 的 `DROP INDEX` 只摘掉内存里的索引和登记项, 文件留在 `indexes/` 下; `DROP TABLE`
//! 按名字猜哪些索引属于这张表（"`表.`" 开头, 或名字里含 "`_表名`"）, 文件从来不删:
//!
//! * 空间不回收 —— 向量索引的图、全文索引的倒排都还在盘上; 重开时按目录加载回来;
//! * 用同一个名字再建全文索引: 新索引直接接着用目录里上一次落盘的倒排。落盘之后表里
//!   改过、删过的行, 旧文本照样搜得到;
//! * 自定义名字的索引不随表删掉; 别的表名字里恰好带 `_表名` 的索引反而被摘掉。
//!
//! 对照表（`r`）是同样的内容、索引从来没删过的表: 两边的结果必须一样。期望值另有一份按
//! 数据的定义在 Rust 里算出来。

use motedb::types::Value;
use motedb::Database;
use std::path::{Path, PathBuf};
use tempfile::TempDir;

const BASE: i64 = 400;
const SCHEMA: &str = "(id INT PRIMARY KEY, v INT, txt TEXT, emb VECTOR(4), pt GEOMETRY)";
const INSERTED: [i64; 3] = [1000, 1001, 1003];

#[derive(Clone, Copy, Debug, PartialEq)]
enum Kind {
    Column,
    Text,
    Vector,
    Spatial,
}

impl Kind {
    const ALL: [Kind; 4] = [Kind::Column, Kind::Text, Kind::Vector, Kind::Spatial];

    fn create(self, name: &str, table: &str) -> String {
        match self {
            Kind::Column => format!("CREATE INDEX {name} ON {table} (v)"),
            Kind::Text => format!("CREATE TEXT INDEX {name} ON {table} (txt)"),
            Kind::Vector => format!("CREATE VECTOR INDEX {name} ON {table} (emb)"),
            Kind::Spatial => format!("CREATE SPATIAL INDEX {name} ON {table} (pt)"),
        }
    }

    /// 这个索引在 `indexes/` 下的文件 / 目录名的开头
    fn file_prefix(self, name: &str) -> String {
        match self {
            Kind::Column => format!("column_{name}.idx"),
            Kind::Text => format!("text_{name}."),
            Kind::Vector => format!("vector_{name}/"),
            Kind::Spatial => format!("ioctree_{name}/"),
        }
    }

    fn label(self) -> &'static str {
        match self {
            Kind::Column => "column index",
            Kind::Text => "text index",
            Kind::Vector => "vector index",
            Kind::Spatial => "spatial index",
        }
    }
}

/// 建表之后被 UPDATE 挪走的行（值、文本、向量、点都换了）
fn moved(id: i64) -> bool {
    id < BASE && id % 7 == 0
}

fn deleted(id: i64) -> bool {
    id < BASE && id % 11 == 3
}

fn live_ids() -> Vec<i64> {
    (0..BASE)
        .chain(INSERTED)
        .filter(|id| !deleted(*id))
        .collect()
}

fn v(id: i64) -> i64 {
    match id {
        1000 | 1003 => 5,
        1001 => -1,
        _ if moved(id) => -1,
        _ => id % 13,
    }
}

fn txt(id: i64) -> String {
    match id {
        1000 | 1003 => "w3 fresh".to_string(),
        1001 => "zzz fresh".to_string(),
        _ if moved(id) => "zzz".to_string(),
        _ => format!("w{} common", id % 5),
    }
}

fn emb(id: i64) -> [f64; 4] {
    match id {
        1000 => [9000.0, 0.0, 0.0, 0.0],
        1001 => [9001.0, 0.0, 0.0, 0.0],
        1003 => [9003.0, 0.0, 0.0, 0.0],
        _ if moved(id) => [5000.0 + id as f64, 0.0, 0.0, 0.0],
        _ => [id as f64, ((id % 3) * 100) as f64, 0.0, 0.0],
    }
}

fn pt(id: i64) -> (f64, f64, f64) {
    match id {
        1000 => (9000.0, 0.0, 0.0),
        1001 => (9001.0, 0.0, 0.0),
        1003 => (9003.0, 0.0, 0.0),
        _ if moved(id) => (5000.0 + id as f64, 0.0, 0.0),
        _ => (id as f64, id as f64, id as f64),
    }
}

fn vec_lit(v: [f64; 4]) -> String {
    format!(
        "[{}, {}, {}, {}]",
        v[0] as i64, v[1] as i64, v[2] as i64, v[3] as i64
    )
}

fn pt_lit(p: (f64, f64, f64)) -> String {
    format!("POINT3D({}, {}, {})", p.0 as i64, p.1 as i64, p.2 as i64)
}

/// `ORDER BY <向量列 | 几何列> <-> <字面量>`: 向量是带引号的 `'[…]'`, 点是不带引号的 `POINT3D(…)`
fn point_query(table: &str, col: &str, lit: &str) -> String {
    let operand = if col == "emb" {
        format!("'{lit}'")
    } else {
        lit.to_string()
    };
    format!("SELECT id FROM {table} ORDER BY {col} <-> {operand}, id LIMIT 1")
}

fn exec(db: &Database, sql: &str) {
    db.execute(sql)
        .unwrap()
        .materialize()
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
}

fn ids(db: &Database, sql: &str) -> Vec<i64> {
    db.query(sql)
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .into_iter()
        .map(|row| match &row[0] {
            Value::Integer(i) => *i,
            other => panic!("{sql}: not an id: {other:?}"),
        })
        .collect()
}

fn open_db(dir: &Path) -> Database {
    Database::create(dir.join("x.mote")).unwrap()
}

/// 建表并写入初始的行
fn create_table(db: &Database, table: &str) {
    exec(db, &format!("CREATE TABLE {table} {SCHEMA}"));
    let rows: Vec<String> = (0..BASE)
        .map(|id| {
            format!(
                "({id}, {}, '{}', '{}', {})",
                id % 13,
                txt(id),
                vec_lit(emb(id)),
                pt_lit(pt(id))
            )
        })
        .collect();
    exec(
        db,
        &format!("INSERT INTO {table} VALUES {}", rows.join(", ")),
    );
}

/// 改动: 一部分行改了值 / 文本 / 向量 / 点, 一部分删掉, 再插三行
fn change(db: &Database, table: &str) {
    for id in (0..BASE).filter(|id| moved(*id)) {
        exec(
            db,
            &format!(
                "UPDATE {table} SET v = {}, txt = '{}', emb = '{}', pt = {} WHERE id = {id}",
                v(id),
                txt(id),
                vec_lit(emb(id)),
                pt_lit(pt(id))
            ),
        );
    }
    exec(db, &format!("DELETE FROM {table} WHERE id % 11 = 3"));
    let rows: Vec<String> = INSERTED
        .iter()
        .map(|id| {
            format!(
                "({id}, {}, '{}', '{}', {})",
                v(*id),
                txt(*id),
                vec_lit(emb(*id)),
                pt_lit(pt(*id))
            )
        })
        .collect();
    exec(
        db,
        &format!("INSERT INTO {table} VALUES {}", rows.join(", ")),
    );
}

/// 经索引查出来的行 = 对照表上的 = 按数据算出来的
fn check(db: &Database, kind: Kind, t: &str, r: &str) {
    let mut problems = Vec::new();
    let mut both = |what: String, sql_t: String, sql_r: String, want: Vec<i64>| {
        let (got_t, got_r) = (ids(db, &sql_t), ids(db, &sql_r));
        if got_t != want || got_r != want {
            problems.push(format!(
                "{what}: got {:?} (control {:?}), want {want:?}",
                got_t, got_r
            ));
        }
    };
    match kind {
        Kind::Column => {
            for k in [-1, 0, 3, 5] {
                both(
                    format!("WHERE v = {k}"),
                    format!("SELECT id FROM {t} WHERE v = {k} ORDER BY id"),
                    format!("SELECT id FROM {r} WHERE v = {k} ORDER BY id"),
                    live_ids().into_iter().filter(|id| v(*id) == k).collect(),
                );
            }
        }
        Kind::Text => {
            for term in ["w0", "w3", "zzz", "fresh"] {
                both(
                    format!("MATCH(txt, '{term}')"),
                    format!("SELECT id FROM {t} WHERE MATCH(txt, '{term}') ORDER BY id"),
                    format!("SELECT id FROM {r} WHERE MATCH(txt, '{term}') ORDER BY id"),
                    live_ids()
                        .into_iter()
                        .filter(|id| txt(*id).split(' ').any(|w| w == term))
                        .collect(),
                );
            }
        }
        Kind::Vector | Kind::Spatial => {
            let col = if kind == Kind::Vector { "emb" } else { "pt" };
            // 每个活行拿自己现在的向量 / 点查, 最近的是自己。向量索引是近似的, 只抽
            // 一部分行（含挪走的行和新插的行）; 空间索引全查。
            let sample: Vec<i64> = live_ids()
                .into_iter()
                .filter(|id| kind == Kind::Spatial || id % 9 == 1 || *id >= 1000)
                .collect();
            assert!(sample.iter().any(|id| moved(*id)));
            for id in &sample {
                let lit = if kind == Kind::Vector {
                    vec_lit(emb(*id))
                } else {
                    pt_lit(pt(*id))
                };
                let sql = |table: &str| point_query(table, col, &lit);
                both(
                    format!("nearest to row {id}'s current {col}"),
                    sql(t),
                    sql(r),
                    vec![*id],
                );
            }
            // 挪走的行: 拿它原来的向量 / 位置查, 不能再查到它
            let old = if kind == Kind::Vector {
                vec_lit([105.0, 0.0, 0.0, 0.0])
            } else {
                pt_lit((105.0, 105.0, 105.0))
            };
            for table in [t, r] {
                let got = ids(db, &point_query(table, col, &old));
                if got.first() == Some(&105) {
                    problems.push(format!(
                        "{table}: the old position of moved row 105 still finds it"
                    ));
                }
            }
        }
    }
    assert!(
        problems.is_empty(),
        "{}:\n  {}",
        kind.label(),
        problems.join("\n  ")
    );
}

fn index_dir(dir: &Path) -> PathBuf {
    let mut found = None;
    let mut stack = vec![dir.to_path_buf()];
    while let Some(d) = stack.pop() {
        for e in std::fs::read_dir(&d).unwrap().flatten() {
            if e.path().is_dir() {
                if e.file_name() == "indexes" {
                    found = Some(e.path());
                } else {
                    stack.push(e.path());
                }
            }
        }
    }
    found.unwrap_or_else(|| panic!("no indexes/ directory under {}", dir.display()))
}

/// `indexes/` 下的全部文件（相对 `indexes/` 的路径）
fn index_files(dir: &Path) -> Vec<String> {
    fn walk(dir: &Path, root: &Path, out: &mut Vec<String>) {
        for e in std::fs::read_dir(dir).unwrap().flatten() {
            if e.path().is_dir() {
                walk(&e.path(), root, out);
            } else {
                out.push(
                    e.path()
                        .strip_prefix(root)
                        .unwrap()
                        .to_string_lossy()
                        .to_string(),
                );
            }
        }
    }
    let root = index_dir(dir);
    let mut out = Vec::new();
    walk(&root, &root, &mut out);
    out.sort();
    out
}

fn copy_dir(src: &Path, dst: &Path) {
    std::fs::create_dir_all(dst).unwrap();
    for e in std::fs::read_dir(src).unwrap().flatten() {
        let to = dst.join(e.file_name());
        if e.path().is_dir() {
            copy_dir(&e.path(), &to);
        } else {
            std::fs::copy(e.path(), to).unwrap();
        }
    }
}

fn files_of(dir: &Path, kind: Kind, name: &str) -> Vec<String> {
    let prefix = kind.file_prefix(name);
    index_files(dir)
        .into_iter()
        .filter(|f| f.starts_with(&prefix))
        .collect()
}

/// 两张一样的表 `t`、`r`, 各建一个这种索引; 索引落盘、重开之后表里再改。`t` 上的索引
/// DROP 之后用同一个名字再建; `r` 上的从没删过。
///
/// `restore_files`: DROP 之后把这个索引的文件原样放回去 —— 0.18.6 及更早的 DROP INDEX
/// 留在目录里的就是这一份, 新索引不能接着用它。
fn drop_and_create_again(kind: Kind, restore_files: bool) {
    let dir = TempDir::new().unwrap();
    let db = open_db(dir.path());
    create_table(&db, "t");
    create_table(&db, "r");
    exec(&db, &kind.create("ix_t", "t"));
    exec(&db, &kind.create("ix_r", "r"));
    // 先让索引在盘上落一份（VACUUM）, 再关库重开: 之后的改动只进内存里的索引, 不再
    // 落盘 —— DROP 丢掉的是内存里的这一份, 目录里留着的是改动之前的那一份
    exec(&db, "VACUUM");
    let path = dir.path().join("x.mote");
    db.close().unwrap();
    let db = Database::open(&path).unwrap();
    change(&db, "t");
    change(&db, "r");
    // 对照表上的索引从没删过: 它自己先得是对的
    check(&db, kind, "r", "r");

    let files = files_of(dir.path(), kind, "ix_t");
    assert!(
        !files.is_empty(),
        "{}: no files under indexes/ ({:?})",
        kind.label(),
        index_files(dir.path())
    );
    // DROP 之前把索引文件留一份在库目录外面
    let aside = TempDir::new().unwrap();
    if restore_files {
        copy_dir(&index_dir(dir.path()), &aside.path().join("indexes"));
    }
    exec(&db, "DROP INDEX ix_t");
    if restore_files {
        copy_dir(&aside.path().join("indexes"), &index_dir(dir.path()));
    } else {
        assert!(
            files_of(dir.path(), kind, "ix_t").is_empty(),
            "files left under indexes/ by DROP INDEX (had {files:?})"
        );
    }
    exec(&db, &kind.create("ix_t", "t"));
    check(&db, kind, "t", "r");
    db.close().unwrap();
}

#[test]
fn column_index_created_again_under_a_dropped_name_is_built_from_the_current_rows() {
    drop_and_create_again(Kind::Column, false);
}

#[test]
fn text_index_created_again_under_a_dropped_name_is_built_from_the_current_rows() {
    drop_and_create_again(Kind::Text, false);
}

#[test]
fn vector_index_created_again_under_a_dropped_name_is_built_from_the_current_rows() {
    drop_and_create_again(Kind::Vector, false);
}

#[test]
fn spatial_index_created_again_under_a_dropped_name_is_built_from_the_current_rows() {
    drop_and_create_again(Kind::Spatial, false);
}

#[test]
fn a_new_column_index_does_not_pick_up_files_left_by_an_earlier_version() {
    drop_and_create_again(Kind::Column, true);
}

#[test]
fn a_new_text_index_does_not_pick_up_files_left_by_an_earlier_version() {
    drop_and_create_again(Kind::Text, true);
}

#[test]
fn a_new_vector_index_does_not_pick_up_files_left_by_an_earlier_version() {
    drop_and_create_again(Kind::Vector, true);
}

#[test]
fn a_new_spatial_index_does_not_pick_up_files_left_by_an_earlier_version() {
    drop_and_create_again(Kind::Spatial, true);
}

/// 全文索引落盘、重开之后表里改过: `DROP INDEX`, 同名再建 —— 新索引里只有每一行现在的
/// 文本。0.18.6 上新索引接着用目录里改动之前的那份倒排: 改过、删过的行, 旧文本照样搜得到
/// （2000 行的表, `some3` 命中 230 行, 应当 153 行）, 再落盘重开也不会自己好。
///
/// `restore_files`: DROP 之后把索引文件原样放回去 —— 0.18.6 及更早的 DROP INDEX 留在
/// 目录里的就是这一份（升级之后用原来的名字再建索引）, 新索引不能接着用它。
/// `some3` 现在在哪些行里: 建表时是 `id % 7 == 3` 的行, 其中 `id % 3 == 0` 的改成了
/// 'changed text'、`id % 5 == 1` 的删掉了; 另有新插的 6000
fn some3_rows() -> Vec<i64> {
    let mut want: Vec<i64> = (0..2000)
        .filter(|i| i % 7 == 3 && i % 3 != 0 && i % 5 != 1)
        .chain([6000])
        .collect();
    want.sort_unstable();
    want
}

/// 2000 行的表 `a`, 全文索引 `a_txt` 建好、落盘、重开; 之后表里改过 —— 这些改动只在
/// 内存里的索引里, 还没有落盘
fn text_index_with_unflushed_updates(path: &Path) -> Database {
    {
        let db = Database::create(path).unwrap();
        exec(&db, "CREATE TABLE a (id INT PRIMARY KEY, txt TEXT)");
        let rows: Vec<String> = (0..2000)
            .map(|i| format!("({i}, 'word{} some{}')", i % 5, i % 7))
            .collect();
        exec(&db, &format!("INSERT INTO a VALUES {}", rows.join(", ")));
        exec(&db, "CHECKPOINT");
        exec(&db, "CREATE TEXT INDEX a_txt ON a (txt)");
        db.close().unwrap();
    }
    let db = Database::open(path).unwrap();
    exec(&db, "UPDATE a SET txt = 'changed text' WHERE id % 3 = 0");
    exec(&db, "DELETE FROM a WHERE id % 5 = 1");
    exec(&db, "INSERT INTO a VALUES (6000, 'some3 fresh')");
    db
}

/// 索引给出的行 = 表里现在的文本给出的行（`some3`、`changed` 两项; 后者按 LIKE 算）
fn check_stale_texts(db: &Database) {
    let got = ids(db, "SELECT id FROM a WHERE MATCH(txt, 'some3') ORDER BY id");
    assert_eq!(
        got,
        some3_rows(),
        "MATCH(txt, 'some3'): {} rows, want {}",
        got.len(),
        some3_rows().len()
    );
    let want = ids(
        db,
        "SELECT id FROM a WHERE txt LIKE '%changed%' ORDER BY id",
    );
    let got = ids(
        db,
        "SELECT id FROM a WHERE MATCH(txt, 'changed') ORDER BY id",
    );
    assert_eq!(got, want, "MATCH(txt, 'changed')");
}

fn stale_texts_flow(restore_files: bool) {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("x.mote");
    let query = "SELECT id FROM a WHERE MATCH(txt, 'some3') ORDER BY id";
    let want = some3_rows();
    let db = text_index_with_unflushed_updates(&path);
    let model = ids(&db, "SELECT id FROM a WHERE txt LIKE '%some3%' ORDER BY id");
    assert_eq!(model, want);
    assert_eq!(ids(&db, query), want);
    let aside = TempDir::new().unwrap();
    if restore_files {
        copy_dir(&index_dir(dir.path()), &aside.path().join("indexes"));
    }
    exec(&db, "DROP INDEX a_txt");
    if restore_files {
        copy_dir(&aside.path().join("indexes"), &index_dir(dir.path()));
    }
    exec(&db, "CREATE TEXT INDEX a_txt ON a (txt)");
    assert_eq!(
        ids(&db, query),
        want,
        "the new index kept the texts the rows had before the UPDATE / DELETE"
    );
    db.close().unwrap();
    let db = Database::open(&path).unwrap();
    assert_eq!(ids(&db, query), want, "after another reopen");
}

#[test]
fn a_text_index_created_again_under_a_dropped_name_does_not_keep_the_previous_texts() {
    stale_texts_flow(false);
}

/// 名字已经有索引了: `CREATE … INDEX` 报 "already exists", 在动任何东西之前 —— 0.18.6 上
/// 全文索引是"先建一遍、最后登记时才报错", 建的这一遍把内存里的索引换成按落盘的那一份
/// 重新打开: 语句报了错, 索引却少了上次落盘之后的更新、多出它们的旧文本
#[test]
fn create_index_on_an_existing_name_fails_without_touching_the_index() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("x.mote");
    let db = text_index_with_unflushed_updates(&path);
    check_stale_texts(&db);
    let err = match db.execute("CREATE TEXT INDEX a_txt ON a (txt)") {
        Ok(_) => panic!("CREATE TEXT INDEX on an existing name succeeded"),
        Err(e) => format!("{e}"),
    };
    assert!(err.contains("already exists"), "{err}");
    check_stale_texts(&db);
    // IF NOT EXISTS: 跳过, 索引原样
    exec(&db, "CREATE TEXT INDEX IF NOT EXISTS a_txt ON a (txt)");
    check_stale_texts(&db);

    // 其余三种索引同一个规矩
    create_table(&db, "t");
    for kind in Kind::ALL {
        let name = format!("ix_{kind:?}");
        exec(&db, &kind.create(&name, "t"));
        let err = match db.execute(&kind.create(&name, "t")) {
            Ok(_) => panic!("{}: CREATE on an existing name succeeded", kind.label()),
            Err(e) => format!("{e}"),
        };
        assert!(err.contains("already exists"), "{}: {err}", kind.label());
        exec(
            &db,
            &kind
                .create(&name, "t")
                .replacen("INDEX", "INDEX IF NOT EXISTS", 1),
        );
    }
    // `t` 只有建表时的行（没有改过）: v = id % 13
    assert_eq!(
        ids(&db, "SELECT COUNT(*) FROM t WHERE v = 5"),
        vec![(0..BASE).filter(|id| id % 13 == 5).count() as i64]
    );
}

/// Rust API 的 `create_text_index` 遇到已有的同名索引: 什么都不做。0.18.6 上它照新建一遍,
/// 把内存里的索引换掉 —— `MATCH(txt, 'changed')` 从 667 行变成 0, 落盘重开之后还是 0
#[test]
fn calling_create_text_index_again_leaves_the_index_alone() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("x.mote");
    let db = text_index_with_unflushed_updates(&path);
    check_stale_texts(&db);
    assert_eq!(
        ids(&db, "SELECT COUNT(*) FROM a WHERE MATCH(txt, 'changed')"),
        vec![534]
    );
    db.create_text_index("a_txt").unwrap();
    check_stale_texts(&db);
    db.flush().unwrap();
    db.close().unwrap();
    let db = Database::open(&path).unwrap();
    check_stale_texts(&db);
}

#[test]
fn a_text_index_created_over_the_files_an_earlier_version_left_behind_sees_the_current_texts() {
    stale_texts_flow(true);
}

/// 名字里带点的全文索引（要带引号才写得出来）与不带点的那个落在同一个目录上 ——
/// `text_ta.x` 和 `text_ta` 换掉后缀之后都是 `text_ta.fts.d`。删掉其中一个, 另一个还在
/// 用的文件不能删（两个索引共用一份倒排是既有问题, 这里只守住删除这一侧）
#[test]
fn dropping_one_of_two_text_indexes_that_share_a_directory_keeps_their_files() {
    let dir = TempDir::new().unwrap();
    let db = open_db(dir.path());
    exec(&db, "CREATE TABLE ta (id INT PRIMARY KEY, x TEXT)");
    exec(&db, "INSERT INTO ta VALUES (1, 'alpha'), (2, 'beta')");
    exec(&db, "CREATE TABLE tb (id INT PRIMARY KEY, y TEXT)");
    exec(&db, "INSERT INTO tb VALUES (1, 'gamma'), (2, 'delta')");
    exec(&db, "CREATE TEXT INDEX \"ta.x\" ON ta (x)");
    exec(&db, "CREATE TEXT INDEX ta ON tb (y)");
    let files = files_of(dir.path(), Kind::Text, "ta");
    assert!(
        !files.is_empty(),
        "no files for text_ta: {:?}",
        index_files(dir.path())
    );
    exec(&db, "DROP INDEX ta");
    assert_eq!(
        files_of(dir.path(), Kind::Text, "ta"),
        files,
        "the directory is still in use by \"ta.x\""
    );
    assert_eq!(
        ids(&db, "SELECT id FROM ta WHERE MATCH(x, 'beta')"),
        vec![2]
    );
    // 连表一起删（DROP TABLE）时同理
    exec(&db, "CREATE TEXT INDEX IF NOT EXISTS ta ON tb (y)");
    exec(&db, "DROP TABLE tb");
    assert_eq!(files_of(dir.path(), Kind::Text, "ta"), files);
    assert_eq!(
        ids(&db, "SELECT id FROM ta WHERE MATCH(x, 'beta')"),
        vec![2]
    );
}

/// 四种索引: DROP INDEX 之后 `indexes/` 下不留这个索引的文件
#[test]
fn dropping_an_index_removes_its_files() {
    let dir = TempDir::new().unwrap();
    let db = open_db(dir.path());
    create_table(&db, "t");
    let mut left = Vec::new();
    for kind in Kind::ALL {
        let name = format!("ix_{kind:?}");
        exec(&db, &kind.create(&name, "t"));
        let mine = files_of(dir.path(), kind, &name);
        assert!(
            !mine.is_empty(),
            "{}: no file under indexes/ starts with {:?}",
            kind.label(),
            kind.file_prefix(&name)
        );
        exec(&db, &format!("DROP INDEX {name}"));
        let after = files_of(dir.path(), kind, &name);
        if !after.is_empty() {
            left.push(format!("{}: {after:?}", kind.label()));
        }
    }
    assert!(
        left.is_empty(),
        "files left under indexes/ by DROP INDEX: {}",
        left.join("; ")
    );
    db.close().unwrap();
}

/// DROP 之后重开: 索引不会从盘上回来, 文件也没有再写出来
#[test]
fn a_dropped_index_stays_dropped_after_reopen() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("x.mote");
    {
        let db = Database::create(&path).unwrap();
        create_table(&db, "t");
        create_table(&db, "r");
        for kind in Kind::ALL {
            exec(&db, &kind.create(&format!("ix_{kind:?}"), "t"));
        }
        exec(&db, &Kind::Text.create("kept_text", "r"));
        exec(&db, &Kind::Vector.create("kept_vec", "r"));
        db.flush().unwrap();
        for kind in Kind::ALL {
            exec(&db, &format!("DROP INDEX ix_{kind:?}"));
        }
        let left: Vec<String> = index_files(dir.path())
            .into_iter()
            .filter(|f| f.starts_with("ix_"))
            .collect();
        assert!(left.is_empty(), "files left by DROP INDEX: {left:?}");
        db.close().unwrap();
    }
    let db = Database::open(&path).unwrap();
    assert!(
        db.vector_index_stats("ix_Vector").is_err(),
        "the dropped vector index was loaded back from disk"
    );
    assert!(db.vector_index_stats("kept_vec").is_ok());
    let left = |msg: String| {
        let left: Vec<String> = index_files(dir.path())
            .into_iter()
            .filter(|f| f.starts_with("ix_"))
            .collect();
        assert!(left.is_empty(), "{msg}: {left:?}");
    };
    left("after reopen".to_string());
    db.flush().unwrap();
    left("after flush".to_string());
    db.close().unwrap();
    left("after close".to_string());
    // 没有索引的表照常查（这张表没有改动过: BASE 行都在）
    let db = Database::open(&path).unwrap();
    assert_eq!(ids(&db, "SELECT COUNT(*) FROM t"), vec![BASE]);
    assert_eq!(
        ids(&db, "SELECT id FROM t WHERE v = 5 ORDER BY id LIMIT 1"),
        vec![5]
    );
    assert_eq!(
        ids(
            &db,
            "SELECT id FROM r ORDER BY emb <-> '[37, 100, 0, 0]', id LIMIT 1"
        ),
        vec![37]
    );
}

/// 建表 `ta`、`tb`, `ta` 上四种索引（名字里都不含表名）, `tb` 上两个向量索引（一个名字里
/// 恰好带 "_ta"）; 索引落盘之后 `DROP TABLE ta`
fn setup_drop_table(path: &Path) {
    let dir = path.parent().unwrap();
    let db = Database::create(path).unwrap();
    create_table(&db, "ta");
    create_table(&db, "tb");
    for (kind, name) in [
        (Kind::Vector, "vi"),
        (Kind::Text, "tx"),
        (Kind::Column, "bi"),
        (Kind::Spatial, "si"),
    ] {
        exec(&db, &kind.create(name, "ta"));
    }
    exec(&db, &Kind::Vector.create("k_ta", "tb"));
    exec(&db, &Kind::Vector.create("vec_tb", "tb"));
    // 索引在盘上落一份, 之后表里再改
    exec(&db, "VACUUM");
    change(&db, "ta");
    change(&db, "tb");
    let files = index_files(dir);
    for p in DROPPED.iter().chain(KEPT.iter()) {
        assert!(
            files.iter().any(|f| f.starts_with(p)),
            "no file under indexes/ starts with {p} ({files:?})"
        );
    }
    exec(&db, "DROP TABLE ta");
    db.close().unwrap();
}

const DROPPED: [&str; 4] = ["vector_vi/", "text_tx.", "column_bi.idx", "ioctree_si/"];
const KEPT: [&str; 2] = ["vector_k_ta/", "vector_vec_tb/"];

fn no_dropped_files(dir: &Path, when: &str) {
    let after = index_files(dir);
    let left: Vec<&String> = after
        .iter()
        .filter(|f| DROPPED.iter().any(|p| f.starts_with(p)))
        .collect();
    assert!(
        left.is_empty(),
        "{when}: files left by DROP TABLE: {left:?}"
    );
    for p in KEPT {
        assert!(
            after.iter().any(|f| f.starts_with(p)),
            "{when}: tb's index {p} lost its files: {after:?}"
        );
    }
}

/// `DROP TABLE`: 这张表的索引（内存、登记项、文件）都删掉, 别的表的不受影响
#[test]
fn dropping_a_table_removes_its_indexes_and_leaves_other_tables_indexes_alone() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("x.mote");
    {
        let db = Database::create(&path).unwrap();
        create_table(&db, "ta");
        create_table(&db, "tb");
        for (kind, name) in [
            (Kind::Vector, "vi"),
            (Kind::Text, "tx"),
            (Kind::Column, "bi"),
            (Kind::Spatial, "si"),
        ] {
            exec(&db, &kind.create(name, "ta"));
        }
        exec(&db, &Kind::Vector.create("k_ta", "tb"));
        exec(&db, &Kind::Vector.create("vec_tb", "tb"));
        change(&db, "ta");
        change(&db, "tb");
        exec(&db, "DROP TABLE ta");

        no_dropped_files(dir.path(), "after DROP TABLE");
        assert!(
            db.vector_index_stats("k_ta").is_ok(),
            "an index of another table was evicted from memory"
        );
        assert!(
            db.vector_index_stats("vi").is_err(),
            "an index of the dropped table is still loaded"
        );
        // tb 的索引照常可用: 挪走的行 210 按它现在的向量查到的是它自己
        assert_eq!(
            ids(
                &db,
                "SELECT id FROM tb ORDER BY emb <-> '[5210, 0, 0, 0]', id LIMIT 1"
            ),
            vec![210]
        );
        db.close().unwrap();
    }
    let db = Database::open(&path).unwrap();
    no_dropped_files(dir.path(), "after reopen");
    assert!(db.vector_index_stats("vi").is_err());
    assert!(db.vector_index_stats("k_ta").is_ok());
    let listed = format!("{:?}", db.query("SHOW INDEXES FROM tb").unwrap());
    assert!(
        listed.contains("k_ta") && listed.contains("vec_tb"),
        "{listed}"
    );
}

/// 表和索引用原来的名字重建: 查出来的是新表的数据 —— 旧表的索引不留在盘上等着被新索引
/// 接着用
#[test]
fn a_table_and_its_indexes_created_again_under_dropped_names_hold_the_new_rows() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("x.mote");
    setup_drop_table(&path);
    let db = Database::open(&path).unwrap();
    exec(
        &db,
        "CREATE TABLE ta (id INT PRIMARY KEY, v INT, txt TEXT, emb VECTOR(4), pt GEOMETRY)",
    );
    // 行号与旧表的行重合: 旧表里 id = 5 是 'w0 common'、v = 5、点 (5, 5, 5)
    exec(
        &db,
        "INSERT INTO ta VALUES (7, 7, 'brand new', '[7, 700, 0, 0]', POINT3D(7, 7, 7)), \
         (5, 9, 'unrelated', '[9, 900, 0, 0]', POINT3D(9, 9, 9))",
    );
    exec(&db, &Kind::Text.create("tx", "ta"));
    exec(&db, &Kind::Vector.create("vi", "ta"));
    exec(&db, &Kind::Column.create("bi", "ta"));
    exec(&db, &Kind::Spatial.create("si", "ta"));
    assert_eq!(
        ids(&db, "SELECT id FROM ta WHERE MATCH(txt, 'brand')"),
        vec![7]
    );
    assert_eq!(
        ids(&db, "SELECT id FROM ta WHERE MATCH(txt, 'common')"),
        Vec::<i64>::new(),
        "postings of the dropped table's index leaked into the new one"
    );
    assert_eq!(
        ids(
            &db,
            "SELECT id FROM ta ORDER BY emb <-> '[7, 700, 0, 0]', id LIMIT 1"
        ),
        vec![7]
    );
    assert_eq!(ids(&db, "SELECT id FROM ta WHERE v = 7"), vec![7]);
    assert_eq!(
        ids(&db, "SELECT id FROM ta WHERE v = 5"),
        Vec::<i64>::new(),
        "entries of the dropped table's index leaked into the new one"
    );
    assert_eq!(
        ids(
            &db,
            "SELECT id FROM ta ORDER BY pt <-> POINT3D(7, 7, 7), id LIMIT 1"
        ),
        vec![7]
    );
}
