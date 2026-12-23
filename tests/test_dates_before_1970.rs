//! 1970 年之前的时间戳: 日期函数和 TIME_BUCKET 都差一。
//!
//! `YEAR` / `MONTH` / `DAY` / `HOUR` / `MINUTE` / `SECOND` / `DAY_OF_WEEK` / `TIME_BUCKET` 把微秒换成
//! 秒、天时用的是向零截断的除法。1970 之前的时间戳是负数: 带小数秒（微秒不是整秒）的负时间戳
//! 被截掉一秒 —— 午夜之后不到一秒里的, 日期成了第二天; TIME_BUCKET 把它归到后一个桶。
//! 0.18.7 和此后的 HEAD 都如此:
//!
//!     SELECT YEAR('1969-12-31T23:59:59.5'), MONTH(t), DAY(t)   → 1970, 1, 1   （应是 1969, 12, 31）
//!     SELECT HOUR(t), MINUTE(t), SECOND(t)                      → 0, 0, 0      （应是 23, 59, 59）
//!     SELECT DAY_OF_WEEK('1969-06-15T08:09:10.75')              → 1            （那天是星期天: 7）
//!     SELECT TIME_BUCKET('1m', '1969-12-31T23:59:59.5')         → 0            （应是 1969-12-31T23:59）
//!
//! `Timestamp::to_iso`、列索引、`query_timestamp_range` 对负时间戳都是对的（向下取整）; 这些函数
//! 现在也一样。`DATE_DIFF` 的差按秒向零截断, 不在这次改动里。
//!
//! 这里每一条都先在未修改的 0.18.7 上复现。

use motedb::Database;
use tempfile::TempDir;

/// The timestamps below, one row each. `one` returns the text of a single value.
struct Q {
    db: Database,
    _dir: TempDir, // dropped after the database
}

/// (id, literal): before the epoch with a fraction, before the epoch on a whole second,
/// and after it.
const ROWS: [(i64, &str); 5] = [
    (1, "1969-12-31T23:59:59.5"),
    (2, "1969-06-15T08:09:10.75"),
    (3, "1968-02-29T23:59:59.999999"),
    (4, "1969-12-31T00:00:00"),
    (5, "2026-12-22T08:09:10.75"),
];

const MIN: i64 = 60_000_000;
const HOUR: i64 = 60 * MIN;
const DAY: i64 = 24 * HOUR;

impl Q {
    fn new() -> Self {
        let dir = TempDir::new().unwrap();
        let db = Database::create(dir.path()).unwrap();
        db.execute("CREATE TABLE ts (id INT PRIMARY KEY, t TIMESTAMP)")
            .unwrap();
        for (id, literal) in ROWS {
            db.execute(&format!("INSERT INTO ts VALUES ({id}, '{literal}')"))
                .unwrap_or_else(|e| panic!("{literal}: {e}"));
        }
        Self { db, _dir: dir }
    }

    /// The text of the one value `SELECT <expr> FROM ts WHERE id = <id>` returns.
    fn at(&self, id: i64, expr: &str) -> String {
        let sql = format!("SELECT {expr} FROM ts WHERE id = {id}");
        let rows = self.db.query(&sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert_eq!(rows.len(), 1, "{sql}: {rows:?}");
        format!("{:?}", rows[0][0])
    }

    fn int_at(&self, id: i64, expr: &str, want: i64) {
        assert_eq!(
            self.at(id, expr),
            format!("Integer({want})"),
            "id {id}: {expr}"
        );
    }

    /// `expr` is a timestamp: compared as micros.
    fn micros_at(&self, id: i64, expr: &str, want: i64) {
        let got = self.at(id, &format!("TO_MICROS({expr})"));
        assert_eq!(got, format!("Integer({want})"), "id {id}: {expr}");
    }
}

#[test]
fn year_month_day_of_a_time_before_the_epoch() {
    let q = Q::new();
    q.int_at(1, "YEAR(t)", 1969);
    q.int_at(1, "MONTH(t)", 12);
    q.int_at(1, "DAY(t)", 31);
    q.int_at(2, "YEAR(t)", 1969);
    q.int_at(2, "MONTH(t)", 6);
    q.int_at(2, "DAY(t)", 15);
    q.int_at(3, "YEAR(t)", 1968);
    q.int_at(3, "MONTH(t)", 2);
    q.int_at(3, "DAY(t)", 29);
    // A whole second was right before, and after the epoch it still is.
    q.int_at(4, "YEAR(t)", 1969);
    q.int_at(4, "DAY(t)", 31);
    q.int_at(5, "YEAR(t)", 2026);
    q.int_at(5, "DAY(t)", 22);
}

#[test]
fn hour_minute_second_of_a_time_before_the_epoch() {
    let q = Q::new();
    q.int_at(1, "HOUR(t)", 23);
    q.int_at(1, "MINUTE(t)", 59);
    q.int_at(1, "SECOND(t)", 59);
    q.int_at(2, "HOUR(t)", 8);
    q.int_at(2, "MINUTE(t)", 9);
    q.int_at(2, "SECOND(t)", 10);
    q.int_at(3, "HOUR(t)", 23);
    q.int_at(3, "SECOND(t)", 59);
    q.int_at(4, "HOUR(t)", 0);
    q.int_at(5, "SECOND(t)", 10);
}

#[test]
fn day_of_week_of_a_time_before_the_epoch() {
    let q = Q::new();
    // 1969-12-31 was a Wednesday, 1969-06-15 a Sunday, 1968-02-29 a Thursday.
    q.int_at(1, "DAY_OF_WEEK(t)", 3);
    q.int_at(2, "DAY_OF_WEEK(t)", 7);
    q.int_at(3, "DAY_OF_WEEK(t)", 4);
    q.int_at(4, "DAY_OF_WEEK(t)", 3);
}

#[test]
fn time_bucket_of_a_time_before_the_epoch() {
    let q = Q::new();
    // The last minute, hour and day before the epoch.
    q.micros_at(1, "TIME_BUCKET('1m', t)", -MIN);
    q.micros_at(1, "TIME_BUCKET('1h', t)", -HOUR);
    q.micros_at(1, "TIME_BUCKET('1d', t)", -DAY);
    q.micros_at(1, "TIME_BUCKET('5m', t)", -5 * MIN);
    // 1969-06-15T08:09:10.75 is 200 days and 8 h 9 m before the epoch.
    let then = -200 * DAY + 8 * HOUR + 9 * MIN;
    q.micros_at(2, "TIME_BUCKET('1m', t)", then);
    q.micros_at(2, "TIME_BUCKET('1h', t)", then - 9 * MIN);
    q.micros_at(2, "TIME_BUCKET('1d', t)", then - 9 * MIN - 8 * HOUR);
    // A time on a bucket's edge is its own bucket.
    q.micros_at(4, "TIME_BUCKET('1d', t)", -DAY);
}
