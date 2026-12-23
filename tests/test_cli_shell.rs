//! CLI（`motedb-cli`）的 SQL shell: 输完就退出, 显示得了中文, 列出的是表现在的样子。
//!
//! 这里每一条（除了标了"守着"的）都先在未修改的 0.18.7 的二进制上复现:
//!
//! - 管道输完（stdin 读到 EOF, 交互模式下按 Ctrl-D）shell 不退出: 读到空行当普通空行, 回到循环
//!   开头再读 —— `motedb-cli db.mote < script.sql` 永远不结束, 一个 CPU 核跑满, 库也一直锁着
//! - 表格列宽按字节算、打印按字符补空格: 中文的列宽出三倍; 时间戳按 19 算、打出的是
//!   `<微秒> μs` —— 行比边框宽
//! - 文本超过 50 字节截到 47 字节: `&s[..47]` 切在汉字中间 —— panic, 进程以 101 退出, 库没有关
//! - `.schema t` 列出已经 `DROP COLUMN` 的列（`SELECT` 它却报 Column not found）
//!
//! 现在: EOF 就退出（库正常关上）; 列宽按终端列宽算（汉字、emoji 占两列）, 用的正是要打印的
//! 那个字符串; 截断切在字符边界上; `.schema` 与 `DESCRIBE` 只列还在的列。

use std::io::Write;
use std::process::{Command, ExitStatus, Stdio};
use std::time::{Duration, Instant};

use tempfile::TempDir;

fn cli(db: &std::path::Path) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_motedb-cli"));
    cmd.arg(db)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    cmd
}

/// A fresh database path.
fn database() -> (TempDir, std::path::PathBuf) {
    let dir = TempDir::new().unwrap();
    let root = dir.path().join("db.mote");
    (dir, root)
}

/// The shell with `sql` on stdin and `.exit` after it; its exit status and all it printed.
fn run(db: &std::path::Path, sql: &str) -> (ExitStatus, String) {
    let mut child = cli(db).spawn().unwrap();
    {
        let mut stdin = child.stdin.take().unwrap();
        stdin.write_all(sql.as_bytes()).unwrap();
    } // EOF
    let out = child.wait_with_output().unwrap();
    let mut text = String::from_utf8_lossy(&out.stdout).into_owned();
    text.push_str(&String::from_utf8_lossy(&out.stderr));
    (out.status, text)
}

/// The shell with `sql` on stdin, then EOF — no `.exit`. It must exit on its own.
fn run_to_eof(db: &std::path::Path, sql: &str) -> ExitStatus {
    let mut child = cli(db).spawn().unwrap();
    let mut stdin = child.stdin.take().unwrap();
    // Fed from a thread: a shell that never reads again must not hold this test.
    let fed = sql.to_string();
    let feeder = std::thread::spawn(move || {
        let _ = stdin.write_all(fed.as_bytes());
        drop(stdin); // EOF
    });
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        match child.try_wait() {
            Ok(Some(status)) => {
                feeder.join().unwrap();
                return status;
            }
            Ok(None) => {}
            Err(e) => panic!("{e}"),
        }
        if Instant::now() > deadline {
            let _ = child.kill();
            let _ = child.wait();
            panic!("the shell did not exit on EOF (sql: {sql:?})");
        }
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// Display width of one line of a table: a CJK character or an emoji takes two columns.
fn width(line: &str) -> usize {
    line.chars()
        .map(|c| {
            let c = c as u32;
            usize::from(
                (0x1100..=0x115F).contains(&c)
                    || (0x2E80..=0x303E).contains(&c)
                    || (0x3041..=0x33FF).contains(&c)
                    || (0x4E00..=0x9FFF).contains(&c)
                    || (0xAC00..=0xD7A3).contains(&c)
                    || (0xF900..=0xFAFF).contains(&c)
                    || (0xFF00..=0xFF60).contains(&c)
                    || (0x1F300..=0x1F64F).contains(&c)
                    || (0x1F680..=0x1F6C5).contains(&c)
                    || (0x20000..=0x2FFFD).contains(&c),
            ) + 1
        })
        .sum()
}

/// Every line of the first result table in `out`, up to the blank line after it.
fn table(out: &str) -> Vec<&str> {
    let mut lines = out.lines().skip_while(|l| !l.contains('┌'));
    let mut block = Vec::new();
    for line in lines.by_ref() {
        let line = line.trim_start_matches("motedb> ").trim_end();
        if line.is_empty() {
            break;
        }
        block.push(line);
    }
    assert!(block.len() >= 5, "no table in {out}");
    block
}

#[test]
fn the_shell_exits_when_its_input_ends() {
    let (_dir, root) = database();
    let status = run_to_eof(
        &root,
        "CREATE TABLE t (id INT PRIMARY KEY, v INT);\n\
         INSERT INTO t VALUES (1, 10), (2, 20);\n\
         SELECT * FROM t ORDER BY id;\n\
         SELECT 'last' AS x;\n",
    );
    assert!(status.success(), "exit {status}");
    // Everything before the EOF ran, and the database was closed on the way out.
    let db = motedb::Database::open(&root).unwrap();
    let rows = db.query("SELECT id FROM t ORDER BY id").unwrap();
    assert_eq!(rows.len(), 2);
    db.close().unwrap();
}

#[test]
fn a_long_text_of_wide_characters_is_shown_not_panicked() {
    let (_dir, root) = database();
    let (status, out) = run(
        &root,
        "CREATE TABLE t (id INT PRIMARY KEY, s TEXT);\n\
         INSERT INTO t VALUES (1, '一二三四五六七八九十一二三四五六七八九十'), \
         (2, 'abcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyz');\n\
         SELECT * FROM t ORDER BY id;\n\
         SELECT 'after' AS x;\n\
         .exit\n",
    );
    assert!(status.success(), "exit {status}: {out}");
    assert!(out.contains('一'), "{out}");
    assert!(out.contains("abcdef"), "{out}");
    assert!(
        out.contains("after"),
        "the statement after it did not run: {out}"
    );
}

#[test]
fn a_table_is_aligned_for_wide_characters_and_timestamps() {
    let (_dir, root) = database();
    let (status, out) = run(
        &root,
        "CREATE TABLE t (id INT PRIMARY KEY, s TEXT, ts TIMESTAMP, f FLOAT);\n\
         INSERT INTO t VALUES (1, '你好, 世界', '2026-12-22T10:20:30.123456', 1.5), \
         (2, 'emoji 🚀🚀 end', '1969-12-31T23:59:59.5', 9223372036854775808.0), \
         (3, 'plain', NULL, -0.125);\n\
         SELECT * FROM t ORDER BY id;\n\
         .exit\n",
    );
    assert!(status.success(), "exit {status}: {out}");
    let block = table(&out);
    let widths: Vec<usize> = block.iter().map(|l| width(l)).collect();
    let first = widths[0];
    for (line, w) in block.iter().zip(&widths) {
        assert_eq!(
            *w, first,
            "line {line:?} is {w} columns wide, the top border {first}"
        );
    }
    assert!(out.contains("你好, 世界"), "{out}");
    assert!(out.contains("🚀"), "{out}");
}

/// 守着: 普通的结果此前就对齐。
#[test]
fn a_table_of_plain_values_is_aligned() {
    let (_dir, root) = database();
    let (status, out) = run(
        &root,
        "CREATE TABLE t (id INT PRIMARY KEY, name TEXT);\n\
         INSERT INTO t VALUES (1, 'alice'), (2, NULL);\n\
         SELECT * FROM t ORDER BY id;\n\
         .exit\n",
    );
    assert!(status.success(), "exit {status}: {out}");
    let block = table(&out);
    let first = width(block[0]);
    for line in &block {
        assert_eq!(width(line), first, "line {line:?}");
    }
}

#[test]
fn schema_lists_the_columns_the_table_has() {
    let (_dir, root) = database();
    let (status, out) = run(
        &root,
        "CREATE TABLE t (id INT PRIMARY KEY, a INT, b TEXT);\n\
         INSERT INTO t VALUES (1, 10, 'x');\n\
         ALTER TABLE t DROP COLUMN b;\n\
         .schema t\n\
         SELECT a FROM t ORDER BY id;\n\
         .exit\n",
    );
    assert!(status.success(), "exit {status}: {out}");
    let schema = out
        .split("📋 Table: t")
        .nth(1)
        .expect(".schema printed nothing");
    let schema = schema.split("motedb> ").next().unwrap();
    assert!(schema.contains("│ a "), "no column a in {schema}");
    assert!(
        !schema.contains("│ b "),
        "the dropped column b is listed: {schema}"
    );
    assert!(out.contains("│ 10"), "{out}");
}

#[test]
fn describe_lists_the_columns_the_table_has() {
    let dir = TempDir::new().unwrap();
    let db = motedb::Database::create(dir.path()).unwrap();
    db.execute("CREATE TABLE t (id INT PRIMARY KEY, a INT, b TEXT)")
        .unwrap();
    db.execute("INSERT INTO t VALUES (1, 10, 'x')").unwrap();
    db.execute("ALTER TABLE t DROP COLUMN b").unwrap();
    let rows = db.query("DESCRIBE t").unwrap();
    let names: Vec<String> = rows.iter().map(|r| format!("{:?}", r[0])).collect();
    assert_eq!(names, ["Text(ArcString(\"id\"))", "Text(ArcString(\"a\"))"]);
}
