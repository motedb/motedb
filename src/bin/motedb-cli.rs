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

/// `motedb doctor <path> [--verify-segments]`
fn doctor_command(args: &[String]) -> Result<()> {
    use motedb::database::doctor::{DoctorOptions, DoctorStatus};
    let verify_segment_files = args[1..].iter().any(|a| a == "--verify-segments");
    let db = MoteDB::open(&args[0])?;
    let report = db.doctor_with_options(&DoctorOptions {
        verify_segment_files,
    });
    print!("{}", report.format_text());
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
  motedb doctor <path>  运维自检（表布局/内存/索引覆盖/磁盘），退出码 0/1/2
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
        if stdin.lock().read_line(&mut buffer).is_err() {
            break;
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

fn display_table(columns: &[String], rows: &[Vec<types::Value>]) {
    use types::Value;

    if rows.is_empty() {
        println!("📊 No results");
        return;
    }

    // 计算列宽
    let mut widths: Vec<usize> = columns.iter().map(|col| col.len()).collect();

    for row in rows {
        for (i, value) in row.iter().enumerate() {
            let len = match value {
                Value::Null => 4,
                Value::Integer(n) => n.to_string().len(),
                Value::Float(f) => format!("{:.2}", f).len(),
                Value::Text(s) => s.len().min(50),
                Value::Bool(b) => b.to_string().len(),
                Value::Blob(b) => (b.len() * 2).min(50),
                Value::Vector(_) => 12,
                Value::Tensor(_) => 12,
                Value::Spatial(_) => 12,
                Value::TextDoc(_) => 12,
                Value::Timestamp(_) => 19,
                Value::Date(d) => d.to_iso().len(),
                _ => 12,
            };
            if i < widths.len() {
                widths[i] = widths[i].max(len);
            }
        }
    }

    // 打印表头
    print!("┌");
    for (i, width) in widths.iter().enumerate() {
        print!("{}", "─".repeat(width + 2));
        if i < widths.len() - 1 {
            print!("┬");
        }
    }
    println!("┐");

    print!("│");
    for (i, col) in columns.iter().enumerate() {
        let width = widths.get(i).unwrap_or(&10);
        print!(" {:width$} ", col, width = width);
        if i < columns.len() - 1 {
            print!("│");
        }
    }
    println!("│");

    print!("├");
    for (i, width) in widths.iter().enumerate() {
        print!("{}", "─".repeat(width + 2));
        if i < widths.len() - 1 {
            print!("┼");
        }
    }
    println!("┤");

    // 打印数据行
    for row in rows {
        print!("│");
        for (i, value) in row.iter().enumerate() {
            let width = widths.get(i).unwrap_or(&10);
            let s = match value {
                Value::Blob(b) => {
                    // Hex preview, e.g. X'0aff…' (truncated for display).
                    let n = b.len().min(24);
                    let hex: String = b.as_slice()[..n]
                        .iter()
                        .map(|x| format!("{x:02x}"))
                        .collect();
                    if b.len() > n {
                        format!("X'{}…'", hex)
                    } else {
                        format!("X'{}'", hex)
                    }
                }
                Value::Null => "NULL".to_string(),
                Value::Integer(n) => n.to_string(),
                Value::Float(f) => format!("{:.2}", f),
                Value::Text(s) => {
                    if s.len() > 50 {
                        format!("{}...", &s[..47])
                    } else {
                        s.to_string()
                    }
                }
                Value::Bool(b) => b.to_string(),
                Value::Vector(_) => "<vector>".to_string(),
                Value::Tensor(_) => "<tensor>".to_string(),
                Value::Spatial(_) => "<geometry>".to_string(),
                Value::TextDoc(_) => "<textdoc>".to_string(),
                Value::Timestamp(ts) => {
                    format!("{} μs", ts.as_micros())
                }
                Value::Date(d) => d.to_iso(),
                _ => "<value>".to_string(),
            };
            print!(" {:width$} ", s, width = width);
            if i < row.len() - 1 {
                print!("│");
            }
        }
        println!("│");
    }

    print!("└");
    for (i, width) in widths.iter().enumerate() {
        print!("{}", "─".repeat(width + 2));
        if i < widths.len() - 1 {
            print!("┴");
        }
    }
    println!("┘");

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

    for col in &schema.columns {
        let type_str = format!("{:?}", col.col_type);
        let nullable = if col.nullable { "YES" } else { "NO" };
        println!("│ {:15} │ {:12} │ {:8} │", col.name, type_str, nullable);
    }

    println!("└─────────────────┴──────────────┴──────────┘");

    Ok(())
}
