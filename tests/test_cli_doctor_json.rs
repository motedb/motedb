//! `motedb-cli doctor --json`: one JSON object built from the same report the
//! text mode prints, with the exit codes unchanged.

use motedb::{DBConfig, Database};
use std::process::Command;
use tempfile::TempDir;

fn doctor_json(args: &[&str]) -> (Option<i32>, serde_json::Value) {
    let out = Command::new(env!("CARGO_BIN_EXE_motedb-cli"))
        .arg("doctor")
        .args(args)
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&out.stdout);
    let value: serde_json::Value = serde_json::from_str(stdout.trim())
        .unwrap_or_else(|e| panic!("stdout is not one JSON object ({e}): {stdout}"));
    (out.status.code(), value)
}

#[test]
fn doctor_json_has_status_and_named_checks() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("db.mote");
    {
        let db = Database::create_with_config(&path, DBConfig::for_testing()).unwrap();
        db.execute("CREATE TABLE t (id INT PRIMARY KEY, v INT)")
            .unwrap();
        db.execute("INSERT INTO t VALUES (1, 10), (2, 20)").unwrap();
        db.execute("CHECKPOINT").unwrap();
    }
    let path_str = path.to_str().unwrap();

    // The flag may come before or after the path; both give the same object.
    let (code_after, after) = doctor_json(&[path_str, "--json"]);
    let (code_before, before) = doctor_json(&["--json", path_str]);
    assert_eq!(after, before);
    assert_eq!(code_after, code_before);

    let status = after["status"].as_str().unwrap();
    assert!(
        matches!(status, "PASS" | "WARN" | "FAIL"),
        "status: {status}"
    );
    let checks = after["checks"].as_array().unwrap();
    assert!(!checks.is_empty());
    for c in checks {
        assert!(c["name"].is_string());
        assert!(c["detail"].is_string());
        let s = c["status"].as_str().unwrap();
        assert!(matches!(s, "PASS" | "WARN" | "FAIL"), "check status: {s}");
    }
    let pass = checks.iter().filter(|c| c["status"] == "PASS").count();
    let warn = checks.iter().filter(|c| c["status"] == "WARN").count();
    let fail = checks.iter().filter(|c| c["status"] == "FAIL").count();
    assert_eq!(after["summary"]["pass"], pass);
    assert_eq!(after["summary"]["warn"], warn);
    assert_eq!(after["summary"]["fail"], fail);

    // Exit code follows the verdict, as in text mode: 0 PASS, 1 WARN, 2 FAIL.
    let expected = match status {
        "PASS" => 0,
        "WARN" => 1,
        _ => 2,
    };
    assert_eq!(code_after, Some(expected));
}
