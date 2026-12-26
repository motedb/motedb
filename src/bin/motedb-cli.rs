#!/usr/bin/env rust
//! MoteDB 主程序 - 默认启动交互式 CLI
//!
//! 这是 motedb 的主入口点,直接调用 motedb-cli 的功能

use motedb::sql::{Lexer, Parser, QueryExecutor}; // ✅ 使用流式 API
use motedb::*;
use std::env;
use std::io::{self, BufRead, Write};
use std::path::PathBuf;
use std::sync::Arc;

const VERSION: &str = env!("CARGO_PKG_VERSION");

fn main() {
    if let Err(e) = run() {
        eprintln!("❌ Error: {}", e);
        std::process::exit(1);
    }
}

fn run() -> Result<()> {
    let args: Vec<String> = env::args().collect();

    match args.len() {
        1 => {
            // 默认: 交互式模式
            interactive_mode(None)?;
        }
        2 => {
            match args[1].as_str() {
                "--version" | "-v" => {
                    println!("MoteDB v{}", VERSION);
                    println!("高性能嵌入式数据库引擎");
                }
                "--help" | "-h" => {
                    print_help();
                }
                path => {
                    // 打开指定数据库
                    interactive_mode(Some(PathBuf::from(path)))?;
                }
            }
        }
        _ if args.len() >= 3 && args[1] == "doctor" => {
            doctor_command(&args[2..])?;
        }
        _ if args.len() >= 4 && args[1] == "import" && args[2] == "mcap" => {
            import_mcap_command(&args[3..])?;
        }
        _ => {
            print_help();
            return Err(StorageError::InvalidData("Invalid arguments".to_string()));
        }
    }

    Ok(())
}

/// `motedb doctor <path> [--verify-segments] [--json]`
fn doctor_command(args: &[String]) -> Result<()> {
    use motedb::database::doctor::{DoctorOptions, DoctorStatus};
    let verify_segment_files = args.iter().any(|a| a == "--verify-segments");
    let json = args.iter().any(|a| a == "--json");
    let path = args
        .iter()
        .find(|a| !a.starts_with("--"))
        .ok_or_else(|| StorageError::InvalidData("doctor: missing <path>".to_string()))?;
    let db = MoteDB::open(path)?;
    let report = db.doctor_with_options(&DoctorOptions {
        verify_segment_files,
    });
    if json {
        println!("{}", report.format_json());
    } else {
        print!("{}", report.format_text());
    }
    drop(db);
    match report.worst() {
        DoctorStatus::Fail => std::process::exit(2),
        DoctorStatus::Warn => std::process::exit(1),
        DoctorStatus::Pass => Ok(()),
    }
}

/// `motedb import mcap <db> <file.mcap> [--include substr]... [--exclude substr]... [--prefix p]
/// [--migrate-legacy-tables]`
fn import_mcap_command(args: &[String]) -> Result<()> {
    let mut db_path: Option<&String> = None;
    let mut file_path: Option<&String> = None;
    let mut opts = motedb::mcap_import::McapImportOptions::default();
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--include" if i + 1 < args.len() => {
                opts.include.push(args[i + 1].clone());
                i += 2;
            }
            "--exclude" if i + 1 < args.len() => {
                opts.exclude.push(args[i + 1].clone());
                i += 2;
            }
            "--prefix" if i + 1 < args.len() => {
                opts.prefix = args[i + 1].clone();
                i += 2;
            }
            // 🔴 0.18.8: rebuild a topic table an earlier release made, in place.
            "--migrate-legacy-tables" => {
                opts.migrate_legacy_tables = true;
                i += 1;
            }
            _ if db_path.is_none() => {
                db_path = Some(&args[i]);
                i += 1;
            }
            _ if file_path.is_none() => {
                file_path = Some(&args[i]);
                i += 1;
            }
            _ => {
                return Err(StorageError::InvalidData(format!(
                    "unexpected arg: {}",
                    args[i]
                )));
            }
        }
    }
    let (Some(db_path), Some(file_path)) = (db_path, file_path) else {
        return Err(StorageError::InvalidData(
            "usage: motedb import mcap <db> <file.mcap> [--include s] [--exclude s] [--prefix p] \
             [--migrate-legacy-tables]"
                .into(),
        ));
    };
    let db = Database::create(db_path).or_else(|_| Database::open(db_path))?;
    let summary = motedb::mcap_import::import_mcap_file(
        &db,
        std::path::Path::new(file_path),
        &opts,
        |_, _, _| Vec::new(),
    )?;
    println!("MCAP import: {}", file_path);
    for (topic, table, rows) in &summary.topics {
        println!("  {topic:<40} → {table} ({rows} rows)");
    }
    if summary.filtered_out > 0 {
        println!("  ({} messages filtered out)", summary.filtered_out);
    }
    for table in &summary.migrated_tables {
        println!("  rebuilt in place (made by an earlier release): {table}");
    }
    for table in &summary.resumed_migrations {
        println!("  rebuild finished — a rebuild that had stopped: {table}");
    }
    Ok(())
}

fn print_help() {
    println!(
        r#"
MoteDB v{} - 高性能嵌入式数据库引擎

用法:
  motedb                启动交互式 SQL shell (默认数据库: ./motedb_data)
  motedb <db_path>      打开指定数据库
  motedb doctor <path> [--json]  运维自检（表布局/内存/索引覆盖/磁盘），退出码 0/1/2；--json 输出一个 JSON 对象
          [--verify-segments]  再把每个段文件逐块对一遍校验和（读整个文件; 0.18.8 之前写的
                              文件没有校验和, 报为未核对）
  motedb import mcap <db> <file> [--include s] [--exclude s] [--prefix p]
                        导入 MCAP 机器人数据包（每 topic 一表，raw BLOB + 时间戳）
  motedb --version      显示版本信息
  motedb --help         显示此帮助信息

提示:
  使用 'motedb-cli' 可访问更多命令行选项

示例:
  # 启动交互式 shell
  motedb

  # 打开指定数据库
  motedb /path/to/database

支持的索引类型:
  • 列索引 (B+-Tree: 列值 → 行号)
  • 向量索引 (DiskANN)
  • 全文搜索索引 (BM25)
  • 空间索引 (i-Octree)
  TIMESTAMP 列上的范围查询不需要索引。

更多信息: https://github.com/motedb/motedb
"#,
        VERSION
    );
}

fn interactive_mode(db_path: Option<PathBuf>) -> Result<()> {
    let path = db_path.unwrap_or_else(|| PathBuf::from("./motedb_data"));

    println!("🚀 MoteDB v{}", VERSION);
    println!("📂 Database: {}", path.display());
    println!("💡 Type '.help' for help, '.exit' to quit\n");

    // 打开或创建数据库
    let db = Arc::new(if path.exists() {
        MoteDB::open(&path)?
    } else {
        println!("✨ Creating new database...\n");
        MoteDB::create(&path)?
    });

    let stdin = io::stdin();
    let mut buffer = String::new();
    let mut multiline_sql = String::new();

    loop {
        // 显示提示符
        if multiline_sql.is_empty() {
            print!("motedb> ");
        } else {
            print!("     -> ");
        }
        io::stdout().flush().unwrap();

        // 读取输入
        buffer.clear();
        // 🔴 0.18.8: the end of the input ends the shell — a read error, and
        // EOF too (`read_line` returns Ok(0) for it). EOF used to read as an
        // empty line and go round again: `motedb-cli db.mote < script.sql`
        // and Ctrl-D in a terminal spun here at a full core, printing prompts,
        // with the database open — until killed.
        match stdin.lock().read_line(&mut buffer) {
            Ok(0) | Err(_) => break,
            Ok(_) => {}
        }

        let input = buffer.trim();

        // 特殊命令
        if input.starts_with('.') {
            if !multiline_sql.is_empty() {
                eprintln!("⚠️  Warning: Incomplete SQL statement discarded");
                multiline_sql.clear();
            }

            match input {
                ".exit" | ".quit" => {
                    println!("👋 Goodbye!");
                    break;
                }
                ".help" => {
                    print_interactive_help();
                }
                ".tables" => {
                    list_tables(&db)?;
                }
                ".doctor" => {
                    print!("{}", db.doctor().format_text());
                }
                ".schema" => {
                    show_all_schemas(&db)?;
                }
                cmd if cmd.starts_with(".schema ") => {
                    let table = &cmd[8..];
                    show_table_schema(&db, table)?;
                }
                _ => {
                    eprintln!("❌ Unknown command: {}", input);
                    println!("💡 Type '.help' for available commands");
                }
            }
            continue;
        }

        // 跳过空行
        if input.is_empty() {
            continue;
        }

        // 累积多行 SQL
        multiline_sql.push_str(input);
        multiline_sql.push(' ');

        // 检查是否是完整的 SQL 语句 (以分号结尾)
        if input.ends_with(';') {
            // 执行 SQL
            let sql = multiline_sql.trim_end_matches(';').trim();

            // 🔑 CHECKPOINT/VACUUM are DB operations, not parser statements —
            // the api::Database facade intercepts them; this shell talks to
            // the core MoteDB + QueryExecutor, so intercept here (they used
            // to be hard parse errors in the shell).
            // 🔑 `sql` still carries its ';' (the trim above runs before the
            // appended ' ' is removed) — strip it for the keyword match.
            let result = match sql
                .trim_matches(|c: char| c.is_whitespace() || c == ';')
                .to_ascii_uppercase()
                .as_str()
            {
                "CHECKPOINT" => db.checkpoint().map(|_| sql::QueryResult::Definition {
                    message: "checkpoint complete".to_string(),
                }),
                "VACUUM" => db.vacuum().map(|_| sql::QueryResult::Definition {
                    message: "vacuum complete".to_string(),
                }),
                _ => (|| -> Result<_> {
                    let mut lexer = Lexer::new(sql);
                    let tokens = lexer.tokenize()?;
                    let mut parser = Parser::new(tokens);
                    let statement = parser.parse()?;
                    let executor = QueryExecutor::new(db.clone());
                    let streaming_result = executor.execute_streaming(statement)?;
                    streaming_result.materialize()
                })(),
            };

            match result {
                Ok(result) => {
                    display_result(result);
                }
                Err(e) => {
                    eprintln!("❌ Error: {}", e);
                }
            }

            multiline_sql.clear();
        }
    }

    Ok(())
}

fn display_result(result: sql::QueryResult) {
    use sql::QueryResult;

    match result {
        QueryResult::Definition { message } => {
            println!("✅ {}", message);
        }
        QueryResult::Modification { affected_rows } => {
            println!("✅ {} row(s) affected", affected_rows);
        }
        QueryResult::Select { columns, rows } => {
            display_table(&columns, &rows);
        }
        // QueryResult is #[non_exhaustive]: future variants are handled here.
        _ => {}
    }
}

/// The most columns one value is shown in; a longer one is cut and ends in `...`.
const DISPLAY_WIDTH: usize = 50;

/// Terminal columns of one character: the wide ones of East Asian scripts and
/// the emoji take two, everything else one.
fn char_width(c: char) -> usize {
    let c = c as u32;
    usize::from(
        (0x1100..=0x115F).contains(&c)
            || (0x2E80..=0x303E).contains(&c)
            || (0x3041..=0x33FF).contains(&c)
            || (0x3400..=0x4DBF).contains(&c)
            || (0x4E00..=0x9FFF).contains(&c)
            || (0xA000..=0xA4CF).contains(&c)
            || (0xA960..=0xA97F).contains(&c)
            || (0xAC00..=0xD7A3).contains(&c)
            || (0xF900..=0xFAFF).contains(&c)
            || (0xFE10..=0xFE19).contains(&c)
            || (0xFE30..=0xFE6F).contains(&c)
            || (0xFF00..=0xFF60).contains(&c)
            || (0xFFE0..=0xFFE6).contains(&c)
            || (0x16FE0..=0x16FE4).contains(&c)
            || (0x17000..=0x18CD5).contains(&c)
            || (0x1B000..=0x1B2FB).contains(&c)
            || c == 0x1F004
            || c == 0x1F0CF
            || c == 0x1F18E
            || (0x1F191..=0x1F19A).contains(&c)
            || (0x1F200..=0x1F320).contains(&c)
            || (0x1F32D..=0x1F335).contains(&c)
            || (0x1F337..=0x1F37C).contains(&c)
            || (0x1F37E..=0x1F393).contains(&c)
            || (0x1F3A0..=0x1F3CA).contains(&c)
            || (0x1F3CF..=0x1F3D3).contains(&c)
            || (0x1F3E0..=0x1F3F0).contains(&c)
            || c == 0x1F3F4
            || (0x1F3F8..=0x1F43E).contains(&c)
            || c == 0x1F440
            || (0x1F442..=0x1F4FC).contains(&c)
            || (0x1F4FF..=0x1F53D).contains(&c)
            || (0x1F54B..=0x1F54E).contains(&c)
            || (0x1F550..=0x1F567).contains(&c)
            || c == 0x1F57A
            || (0x1F595..=0x1F596).contains(&c)
            || c == 0x1F5A4
            || (0x1F5FB..=0x1F64F).contains(&c)
            || (0x1F680..=0x1F6C5).contains(&c)
            || c == 0x1F6CC
            || (0x1F6D0..=0x1F6D2).contains(&c)
            || (0x1F6D5..=0x1F6D7).contains(&c)
            || (0x1F6EB..=0x1F6EC).contains(&c)
            || (0x1F6F4..=0x1F6FC).contains(&c)
            || (0x1F7E0..=0x1F7EB).contains(&c)
            || (0x1F90C..=0x1F93A).contains(&c)
            || (0x1F93C..=0x1F945).contains(&c)
            || (0x1F947..=0x1F978).contains(&c)
            || (0x1F97A..=0x1F9CB).contains(&c)
            || (0x1F9CD..=0x1F9FF).contains(&c)
            || (0x1FA70..=0x1FA74).contains(&c)
            || (0x1FA78..=0x1FA7A).contains(&c)
            || (0x1FA80..=0x1FA86).contains(&c)
            || (0x1FA90..=0x1FAA8).contains(&c)
            || (0x1FAB0..=0x1FAB6).contains(&c)
            || (0x1FAC0..=0x1FAC2).contains(&c)
            || (0x1FAD0..=0x1FAD6).contains(&c)
            || (0x20000..=0x2FFFD).contains(&c)
            || (0x30000..=0x3FFFD).contains(&c),
    ) + 1
}

fn display_width(s: &str) -> usize {
    s.chars().map(char_width).sum()
}

/// `s` cut to `DISPLAY_WIDTH` columns; what is cut off is marked with `...`.
fn clip(s: String) -> String {
    if display_width(&s) <= DISPLAY_WIDTH {
        return s;
    }
    let mut kept = String::new();
    let mut width = 0;
    for c in s.chars() {
        let w = char_width(c);
        if width + w > DISPLAY_WIDTH - 3 {
            break;
        }
        kept.push(c);
        width += w;
    }
    kept.push_str("...");
    kept
}

/// One value as the table shows it — and as its column is sized by.
fn render_value(value: &types::Value) -> String {
    use types::Value;
    match value {
        Value::Null => "NULL".to_string(),
        Value::Integer(n) => n.to_string(),
        Value::Float(f) => format!("{f:.2}"),
        Value::Text(s) => s.to_string(),
        Value::Bool(b) => b.to_string(),
        // Hex preview, e.g. X'0aff…'.
        Value::Blob(b) => {
            let n = b.len().min(24);
            let hex: String = b.as_slice()[..n]
                .iter()
                .map(|x| format!("{x:02x}"))
                .collect();
            if b.len() > n {
                format!("X'{hex}…'")
            } else {
                format!("X'{hex}'")
            }
        }
        Value::Vector(_) => "<vector>".to_string(),
        Value::Tensor(_) => "<tensor>".to_string(),
        Value::Spatial(_) => "<geometry>".to_string(),
        Value::TextDoc(_) => "<textdoc>".to_string(),
        Value::Timestamp(ts) => format!("{} μs", ts.as_micros()),
        Value::Date(d) => d.to_iso(),
        _ => "<value>".to_string(),
    }
}

fn display_table(columns: &[String], rows: &[Vec<types::Value>]) {
    if rows.is_empty() {
        println!("📊 No results");
        return;
    }

    // 每一格先画出来, 再按终端列宽定列宽 —— 此前列宽另算（文本按字节、时间戳按
    // 19）, 与打出来的不是同一个字符串: 汉字的列宽出三倍, 时间戳的行比边框宽。
    // 🔴 0.18.8: 文本按字符截断, 切在字符边界上（`&s[..47]` 切在汉字中间时 panic）。
    let cells: Vec<Vec<String>> = rows
        .iter()
        .map(|row| row.iter().map(|v| clip(render_value(v))).collect())
        .collect();
    let mut widths: Vec<usize> = columns.iter().map(|col| display_width(col)).collect();

    for row in &cells {
        for (i, cell) in row.iter().enumerate() {
            if i < widths.len() {
                widths[i] = widths[i].max(display_width(cell));
            }
        }
    }

    let border = |left: &str, mid: &str, right: &str| {
        let mut line = String::from(left);
        for (i, width) in widths.iter().enumerate() {
            line.push_str(&"─".repeat(width + 2));
            if i < widths.len() - 1 {
                line.push_str(mid);
            }
        }
        line.push_str(right);
        println!("{line}");
    };
    // A cell is padded by what it takes on the terminal, not by its bytes.
    let emit = |line: &str, cells: &[String]| {
        let mut out = String::from(line);
        for (i, cell) in cells.iter().enumerate() {
            let pad = widths
                .get(i)
                .copied()
                .unwrap_or(10)
                .saturating_sub(display_width(cell));
            out.push(' ');
            out.push_str(cell);
            out.push_str(&" ".repeat(pad));
            out.push(' ');
            if i < cells.len() - 1 {
                out.push('│');
            }
        }
        out.push('│');
        println!("{out}");
    };

    border("┌", "┬", "┐");
    emit("│", columns);
    border("├", "┼", "┤");
    for row in &cells {
        emit("│", row);
    }
    border("└", "┴", "┘");

    println!("\n📊 {} row(s) returned", rows.len());
}

fn print_interactive_help() {
    println!(
        r#"
特殊命令:
  .help              显示此帮助
  .exit, .quit       退出程序
  .tables            列出所有表
  .schema            显示所有表的结构
  .schema <table>    显示指定表的结构

SQL 示例:
  CREATE TABLE users (id INTEGER, name TEXT, email TEXT);
  CREATE INDEX idx_email ON users(email) USING COLUMN_VALUE;
  INSERT INTO users VALUES (1, 'Alice', 'alice@example.com');
  SELECT * FROM users WHERE email = 'alice@example.com';
  UPDATE users SET name = 'Bob' WHERE id = 1;
  DELETE FROM users WHERE id = 1;

支持的索引类型:
  COLUMN_VALUE    列值索引 (快速等值查询)
  FTS             全文搜索索引
  VECTOR          向量索引 (相似度搜索)
  SPATIAL         空间索引 (地理位置)
  TIMESTAMP       时间序列索引
"#
    );
}

fn list_tables(db: &MoteDB) -> Result<()> {
    let tables = db.list_tables()?;

    if tables.is_empty() {
        println!("📊 No tables found");
    } else {
        println!("📋 Tables:");
        for table in tables {
            println!("  • {}", table);
        }
    }

    Ok(())
}

fn show_all_schemas(db: &MoteDB) -> Result<()> {
    let tables = db.list_tables()?;

    if tables.is_empty() {
        println!("📊 No tables found");
        return Ok(());
    }

    for table in tables {
        show_table_schema(db, &table)?;
        println!();
    }

    Ok(())
}

fn show_table_schema(db: &MoteDB, table_name: &str) -> Result<()> {
    let schema = db.get_table_schema(table_name)?;

    println!("📋 Table: {}", table_name);
    println!("┌─────────────────┬──────────────┬──────────┐");
    println!("│ Column          │ Type         │ Nullable │");
    println!("├─────────────────┼──────────────┼──────────┤");

    // 🔴 0.18.8: a dropped column is a NULL placeholder that nothing reads —
    // it was listed here as if `SELECT` could reach it.
    for col in schema.visible_columns() {
        let type_str = format!("{:?}", col.col_type);
        let nullable = if col.nullable { "YES" } else { "NO" };
        println!("│ {:15} │ {:12} │ {:8} │", col.name, type_str, nullable);
    }

    println!("└─────────────────┴──────────────┴──────────┘");

    Ok(())
}
