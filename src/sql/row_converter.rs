use crate::error::Result;
/// Row conversion utilities - converts between storage Row and SQL SqlRow
use crate::types::{ColumnType, Row, SqlRow, TableSchema, Value};

/// Convert storage Row (Vec<Value>) to SQL SqlRow (HashMap<String, Value>)
pub fn row_to_sql_row(row: &Row, schema: &TableSchema) -> Result<SqlRow> {
    row_values_to_sql_row(row, schema)
}

/// [`row_to_sql_row`] for a row that is only borrowed as a slice (位置行)
pub(crate) fn row_values_to_sql_row(row: &[Value], schema: &TableSchema) -> Result<SqlRow> {
    let mut sql_row = SqlRow::with_capacity(schema.columns.len());
    for (i, col_def) in schema.columns.iter().enumerate() {
        let value = row.get(i).cloned().unwrap_or(Value::Null);
        // 🔑 Coerce Integer → Timestamp for TIMESTAMP columns: the columnar
        // store decodes TIMESTAMP columns as Integer (shared 8-byte fixed-width
        // storage). Without this, date functions (YEAR/MONTH/DAY/etc.) that
        // check for Value::Timestamp fail on column references (return NULL),
        // even though they work on integer literals.
        let coerced = match (&col_def.col_type, &value) {
            (ColumnType::Timestamp, Value::Integer(i)) => {
                Value::Timestamp(crate::types::Timestamp::from_micros(*i))
            }
            _ => value,
        };
        sql_row.insert(col_def.name.clone(), coerced);
    }
    Ok(sql_row)
}

/// Convert SQL SqlRow (HashMap<String, Value>) to storage Row (Vec<Value>)
pub fn sql_row_to_row(sql_row: &SqlRow, schema: &TableSchema) -> Result<Row> {
    let mut row = Vec::with_capacity(schema.columns.len());

    for col_def in &schema.columns {
        let value = sql_row.get(&col_def.name).cloned().unwrap_or(Value::Null);

        // Enforce NOT NULL constraint (skip for AUTO_INCREMENT — system fills value)
        if !col_def.nullable && !col_def.auto_increment && matches!(value, Value::Null) {
            return Err(crate::error::MoteDBError::InvalidArgument(format!(
                "Column '{}' cannot be null",
                col_def.name
            )));
        }

        // Type coercion for INSERT statements
        let coerced_value = match (&col_def.col_type, &value) {
            // Integer to Timestamp conversion
            (ColumnType::Timestamp, Value::Integer(i)) => {
                use crate::types::Timestamp;
                Value::Timestamp(Timestamp::from_micros(*i))
            }
            // Integer to Float conversion
            // 🔴 VECTOR 同族（求值方向）: 表达式求值产出的 '[…]' 文本
            // （UPDATE SET emb = '[…]' 等形状）在此转成真向量，与 INSERT
            // 转换器的强转语义一致（维度不符保持 Text 交给 validate 报错）。
            (ColumnType::Tensor(dim), Value::Text(t)) => {
                match Value::parse_bracketed_vector(t.as_str()) {
                    Some(Value::Vector(v)) if v.len() == *dim => Value::Vector(v),
                    _ => Value::Text(t.clone()),
                }
            }
            (ColumnType::Float, Value::Integer(i)) => Value::Float(*i as f64),
            // 🚨 Float to Integer: convert whole-number floats (prevents f64
            // bit-pattern corruption when stored). Fractional floats fall
            // through unchanged and are rejected by validate_row downstream.
            (ColumnType::Integer, Value::Float(f))
                if f.is_finite()
                    && f.fract() == 0.0
                    && *f < 9223372036854775808.0
                    && *f > -9223372036854775809.0 =>
            {
                Value::Integer(*f as i64)
            }
            // 🚨 Float to Timestamp (micros): same whole-number coercion.
            (ColumnType::Timestamp, Value::Float(f))
                if f.is_finite()
                    && f.fract() == 0.0
                    && *f < 9223372036854775808.0
                    && *f > -9223372036854775809.0 =>
            {
                use crate::types::Timestamp;
                Value::Timestamp(Timestamp::from_micros(*f as i64))
            }
            // Pass through
            _ => value,
        };

        row.push(coerced_value);
    }

    Ok(row)
}

/// Convert a batch of storage rows to SQL rows
pub fn rows_to_sql_rows(rows: Vec<(u64, Row)>, schema: &TableSchema) -> Result<Vec<(u64, SqlRow)>> {
    // Pre-extract column names (avoid cloning String per row per column).
    let col_names: Vec<&String> = schema.columns.iter().map(|c| &c.name).collect();
    rows.into_iter()
        .map(|(row_id, row)| {
            let mut sql_row = SqlRow::with_capacity(col_names.len());
            for (i, name) in col_names.iter().enumerate() {
                let value = row.get(i).cloned().unwrap_or(Value::Null);
                sql_row.insert((*name).clone(), value);
            }
            Ok((row_id, sql_row))
        })
        .collect()
}

/// Build a storage Row directly from resolved values, using column names to map into schema order.
/// Skips the HashMap intermediary when the caller has already resolved expressions to Values.
pub fn values_to_row_by_columns(
    values: &[Value],
    columns: &[String],
    schema: &TableSchema,
) -> Result<Row> {
    // 🔑 Initialize all columns to their DEFAULT value (if specified) instead
    // of NULL. Columns not in the INSERT column list retain their default.
    // This makes `INSERT INTO t (id) VALUES (1)` correctly populate other
    // columns with their CREATE TABLE DEFAULT values.
    let mut row: Vec<Value> = schema
        .columns
        .iter()
        .map(|c| c.default_value.clone().unwrap_or(Value::Null))
        .collect();

    for (i, col_name) in columns.iter().enumerate() {
        let val = values.get(i).cloned().unwrap_or(Value::Null);
        // Find the column position in schema
        let Some(col_def) = schema.get_column(col_name) else {
            return Err(crate::error::MoteDBError::ColumnNotFound(col_name.clone()));
        };
        // 🔑 Keep explicit AUTO_INCREMENT values (mirrors
        // values_to_row_schema_order): `INSERT INTO t (id, v) VALUES
        // (100, 'x')` stores id=100 — insert_row_to_table's explicit-PK
        // branch then honors it (and bumps the counter past it). Only an
        // omitted/NULL pk falls through for the system to allocate.
        if col_def.auto_increment && matches!(val, Value::Null) {
            continue;
        }
        // Enforce NOT NULL (but allow DEFAULT to satisfy it)
        if !col_def.nullable && matches!(val, Value::Null) && col_def.default_value.is_none() {
            return Err(crate::error::MoteDBError::InvalidArgument(format!(
                "Column '{}' cannot be null",
                col_name
            )));
        }
        // Type coercion
        let coerced = match (&col_def.col_type, &val) {
            (ColumnType::Timestamp, Value::Integer(ts)) => {
                Value::Timestamp(crate::types::Timestamp::from_micros(*ts))
            }
            // 🔑 ISO text → Timestamp. The schema-order INSERT path gets
            // this via a different route; the column-list path stored the
            // raw Text into the Timestamp column, which encoded as 0
            // (`INSERT INTO t (id, ts) VALUES (1, '2024-01-15 10:30:00')`
            // read back ts=0).
            (ColumnType::Timestamp, Value::Text(s)) => crate::types::Timestamp::parse_iso(s)
                .map(Value::Timestamp)
                .unwrap_or_else(|| Value::Text(s.clone())),
            // 🔴 DATE 同族: 列清单 INSERT / INSERT OR REPLACE 路径此前
            // 无 Date 臂，'YYYY-MM-DD' 文本原样落库被列式 writer 兜成 0
            // （1970-01-01 静默数据损坏）。
            (ColumnType::Date, Value::Text(s)) => crate::types::Date::parse(s)
                .map(Value::Date)
                .unwrap_or_else(|| Value::Text(s.clone())),
            (ColumnType::Date, Value::Timestamp(t)) => Value::Date(crate::types::Date::from_days(
                t.as_micros().div_euclid(86_400_000_000) as i32,
            )),
            (ColumnType::Date, Value::Integer(days)) => {
                Value::Date(crate::types::Date::from_days(*days as i32))
            }
            // 🔴 VECTOR 同族: 引号字面量 '[…]' 此前只在 autocommit 路径
            // 被 coerce_row_to_schema 补救——事务路径裸 validate 直接报
            // "Type mismatch: expected Tensor"，同一条 INSERT 在事务内外
            // 行为互补不一致。转换器源头统一强转（维度不符保持 Text
            // 让 validate 给出明确错误）。
            (ColumnType::Tensor(dim), Value::Text(t)) => {
                match Value::parse_bracketed_vector(t.as_str()) {
                    Some(Value::Vector(v)) if v.len() == *dim => Value::Vector(v),
                    _ => Value::Text(t.clone()),
                }
            }
            (ColumnType::Float, Value::Integer(i)) => Value::Float(*i as f64),
            // 🚨 Float to Integer: convert whole-number floats (prevents
            // f64 bit-pattern corruption). Fractional floats fall through
            // and are rejected by validate_row.
            (ColumnType::Integer, Value::Float(f))
                if f.is_finite()
                    && f.fract() == 0.0
                    && *f < 9223372036854775808.0
                    && *f > -9223372036854775809.0 =>
            {
                Value::Integer(*f as i64)
            }
            (ColumnType::Timestamp, Value::Float(f))
                if f.is_finite()
                    && f.fract() == 0.0
                    && *f < 9223372036854775808.0
                    && *f > -9223372036854775809.0 =>
            {
                Value::Timestamp(crate::types::Timestamp::from_micros(*f as i64))
            }
            _ => val,
        };
        row[col_def.position] = coerced;
    }

    Ok(row)
}

/// Build a storage Row directly from values already in schema order.
/// Used by fast INSERT path where column list matches schema exactly.
pub fn values_to_row_schema_order(values: &[Value], schema: &TableSchema) -> Result<Row> {
    let mut row = Vec::with_capacity(schema.columns.len());

    for (i, col_def) in schema.columns.iter().enumerate() {
        if col_def.auto_increment {
            // 🔑 If the user provided an explicit value for the AUTO_INCREMENT
            // column, keep it (e.g. INSERT INTO t VALUES (100, 'x') on an
            // AUTO_INCREMENT PK table should store id=100, not NULL).
            let val = values.get(i).cloned().unwrap_or(Value::Null);
            if !matches!(val, Value::Null) {
                row.push(val);
            } else {
                row.push(Value::Null);
            }
            continue;
        }
        let val = values.get(i).cloned().unwrap_or(Value::Null);
        // Enforce NOT NULL
        if !col_def.nullable && matches!(val, Value::Null) {
            return Err(crate::error::MoteDBError::InvalidArgument(format!(
                "Column '{}' cannot be null",
                col_def.name
            )));
        }
        // Type coercion
        let coerced = match (&col_def.col_type, &val) {
            (ColumnType::Timestamp, Value::Integer(ts)) => {
                Value::Timestamp(crate::types::Timestamp::from_micros(*ts))
            }
            (ColumnType::Timestamp, Value::Text(s)) => {
                // Parse ISO 8601 date/datetime strings into microseconds.
                match parse_datetime(s.as_str()) {
                    Some(ts) => ts,
                    None => {
                        return Err(crate::error::MoteDBError::InvalidArgument(format!(
                            "Cannot parse '{}' as TIMESTAMP (expected YYYY-MM-DD or YYYY-MM-DD HH:MM:SS)", s
                        )));
                    }
                }
            }
            // 🔴 DATE 同族（见 values_to_row_by_columns 注释）: 文本 /
            // Timestamp / Integer 天数 → Date。解析失败走报错（本函数的
            // Timestamp 臂同风格），不让 Text 漏到列式 writer 兜底。
            (ColumnType::Date, Value::Text(s)) => match crate::types::Date::parse(s) {
                Some(d) => Value::Date(d),
                None => {
                    return Err(crate::error::MoteDBError::InvalidArgument(format!(
                        "Cannot parse '{}' as DATE (expected YYYY-MM-DD)",
                        s
                    )));
                }
            },
            (ColumnType::Date, Value::Timestamp(t)) => Value::Date(crate::types::Date::from_days(
                t.as_micros().div_euclid(86_400_000_000) as i32,
            )),
            (ColumnType::Date, Value::Integer(days)) => {
                Value::Date(crate::types::Date::from_days(*days as i32))
            }
            // 🔴 VECTOR 同族: 引号字面量 '[…]' 此前只在 autocommit 路径
            // 被 coerce_row_to_schema 补救——事务路径裸 validate 直接报
            // "Type mismatch: expected Tensor"，同一条 INSERT 在事务内外
            // 行为互补不一致。转换器源头统一强转（维度不符保持 Text
            // 让 validate 给出明确错误）。
            (ColumnType::Tensor(dim), Value::Text(t)) => {
                match Value::parse_bracketed_vector(t.as_str()) {
                    Some(Value::Vector(v)) if v.len() == *dim => Value::Vector(v),
                    _ => Value::Text(t.clone()),
                }
            }
            (ColumnType::Float, Value::Integer(i)) => Value::Float(*i as f64),
            _ => val,
        };
        row.push(coerced);
    }

    Ok(row)
}

/// Parse an ISO 8601 date/datetime string into a Timestamp (microseconds since epoch).
/// Supports: "2024-01-15", "2024-01-15 10:30:00", "2024-01-15T10:30:00",
/// "2024-01-15 10:30:00.123456" (fractional seconds, µs precision).
/// Returns None if the string doesn't match a known format (caller falls back).
/// 🔴 round-21: delegates to [`Timestamp::parse_iso`] — this hand-rolled
/// duplicate dropped fractional seconds (".5" vanished on schema-order
/// INSERTs), the exact bug fixed once in parse_iso and re-fixed here when
/// the copies drifted. One parser, one behavior.
fn parse_datetime(s: &str) -> Option<Value> {
    crate::types::Timestamp::parse_iso(s).map(Value::Timestamp)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{ArcString, ColumnDef, ColumnType};
    use std::sync::Arc;

    #[test]
    fn test_row_to_sql_row() {
        let schema = TableSchema::new(
            "users".to_string(),
            vec![
                ColumnDef::new("id".to_string(), ColumnType::Integer, 0),
                ColumnDef::new("name".to_string(), ColumnType::Text, 1),
            ],
        );

        let row = vec![
            Value::Integer(1),
            Value::Text(ArcString(Arc::from("Alice"))),
        ];

        let sql_row = row_to_sql_row(&row, &schema).unwrap();

        assert_eq!(sql_row.get("id"), Some(&Value::Integer(1)));
        assert_eq!(
            sql_row.get("name"),
            Some(&Value::Text(ArcString(Arc::from("Alice"))))
        );
    }

    #[test]
    fn test_sql_row_to_row() {
        let schema = TableSchema::new(
            "users".to_string(),
            vec![
                ColumnDef::new("id".to_string(), ColumnType::Integer, 0),
                ColumnDef::new("name".to_string(), ColumnType::Text, 1),
            ],
        );

        let mut sql_row = SqlRow::new();
        sql_row.insert("id".to_string(), Value::Integer(1));
        sql_row.insert(
            "name".to_string(),
            Value::Text(ArcString(Arc::from("Alice"))),
        );

        let row = sql_row_to_row(&sql_row, &schema).unwrap();

        assert_eq!(row.len(), 2);
        assert_eq!(row[0], Value::Integer(1));
        assert_eq!(row[1], Value::Text(ArcString(Arc::from("Alice"))));
    }

    #[test]
    fn test_round_trip() {
        let schema = TableSchema::new(
            "users".to_string(),
            vec![
                ColumnDef::new("id".to_string(), ColumnType::Integer, 0),
                ColumnDef::new("name".to_string(), ColumnType::Text, 1),
                ColumnDef::new("age".to_string(), ColumnType::Integer, 2),
            ],
        );

        let original_row = vec![
            Value::Integer(42),
            Value::Text(ArcString(Arc::from("Bob"))),
            Value::Integer(30),
        ];

        let sql_row = row_to_sql_row(&original_row, &schema).unwrap();
        let converted_row = sql_row_to_row(&sql_row, &schema).unwrap();

        assert_eq!(original_row, converted_row);
    }
}
