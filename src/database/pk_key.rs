//! 🔴 0.18.8: how an integer primary key becomes the key its row is stored
//! under — said once, here.
//!
//! A row's key is `(table id << 32) | row id`, and the table of an integer
//! primary key uses the key itself as the row id: a non-negative one as it
//! is, a negative one in the upper half (`0x8000_0000 |` its low 31 bits). A
//! table therefore has 2^32 keys, while `INT` is 64 bits wide. Until 0.18.8
//! nothing said so: 4294967296 and 0 were the same row, so were 2147483648
//! and -2147483648, and a lookup for 4294967298 found the row with key 2 —
//! on a table that held no such key at all.
//!
//! Since 0.18.8 a row is written only under a key that can be stored
//! ([`check_rows`]), and a lookup by key counts only when the row it fetched
//! has that key ([`row_has_pk`]). A negative key and a non-negative one from
//! 2^31 up are kept in the same place: a table cannot hold both, and whichever
//! comes second is refused.
//!
//! The check costs a read of the key column on a lookup that does not select
//! it. A table created by 0.18.8 or later says so in the catalog
//! (`TableSchema::keys_guarded`): every row of it went through the check, so
//! below 2^31 — where a key has one spelling — the row under a key is its row
//! without looking ([`place_is_the_key`]).

use crate::types::{Row, RowId, TableSchema, Value};
use crate::{Result, StorageError};

/// The keys a table has.
pub(crate) const KEY_COUNT: i64 = 1 << 32;

/// The row id an integer primary key is stored under.
#[inline]
pub(crate) fn pk_row_id(pk: i64) -> RowId {
    if pk >= 0 {
        pk as RowId
    } else {
        0x8000_0000 | (pk as u64 & 0x7FFF_FFFF)
    }
}

/// 🔴 0.18.8: where an updated row is stored once its integer primary key
/// changed — the key it moves to, in the table of `old_key`. `None` when the
/// row stays where it is (no integer primary key, or the same key). An
/// UPDATE moves the row to the key of its new primary key; until 0.18.8 the
/// replay of its WAL record put the new version under the old one instead.
pub(crate) fn moved_key(schema: &TableSchema, row: &[Value], old_key: u64) -> Option<u64> {
    let pos = integer_pk_position(schema)?;
    let Value::Integer(pk) = row.get(pos)? else {
        return None;
    };
    let place = pk_row_id(*pk);
    (place != old_key & 0xFFFF_FFFF).then_some((old_key & !0xFFFF_FFFFu64) | place)
}

/// Whether a row with this integer primary key can be stored: a non-negative
/// key below 2^32, or a negative one down to -2^31.
#[inline]
pub(crate) fn pk_is_storable(pk: i64) -> bool {
    (-(1i64 << 31)..KEY_COUNT).contains(&pk)
}

/// The error of a key that cannot be stored.
pub(crate) fn pk_out_of_range(table: &str, pk: i64) -> StorageError {
    StorageError::InvalidData(format!(
        "primary key {pk} of table '{table}' is out of range: an integer primary key is stored \
         under 32 bits — a non-negative key must be below 4294967296, a negative one at least \
         -2147483648"
    ))
}

/// The error of an AUTO_INCREMENT id past the last key a table has.
pub(crate) fn auto_increment_exhausted(table: &str, id: i64) -> StorageError {
    StorageError::InvalidData(format!(
        "table '{table}': the AUTO_INCREMENT primary key reached {id} — an integer primary key \
         is stored under 32 bits, and no key above 4294967295 can be stored"
    ))
}

/// The error of an internal row id (a table without an integer primary key)
/// past the last one there is. Ids are not reused within a run; opening the
/// database starts the counter above the highest id in use — which leaves
/// nothing when that is the last id. `doctor` says how many are left
/// (`row_ids.space`).
pub(crate) fn row_ids_exhausted(table: &str, id: RowId) -> StorageError {
    StorageError::InvalidData(format!(
        "table '{table}': row ids exhausted at {id} — a row's key is stored under 32 bits, and \
         this run has handed out every id. Ids are not reused within a run: close and open the \
         database, which starts above the highest id in use; when that is the last id, the \
         tables that keep their rows under internal ids are full (doctor: row_ids.space)"
    ))
}

/// 🔴 0.18.8: said after an internal row id was taken from the counter and
/// before the row is written. The counter has 2^32 ids; past the last one it
/// went round and the row took the key of another.
#[inline]
pub(crate) fn check_internal_row_id(table: &str, id: RowId) -> Result<()> {
    if id >= KEY_COUNT as u64 {
        return Err(row_ids_exhausted(table, id));
    }
    Ok(())
}

/// The position of the table's primary key when it is an Integer column —
/// the tables whose rows are stored under the key itself.
pub(crate) fn integer_pk_position(schema: &TableSchema) -> Option<usize> {
    let pk = schema.get_column(schema.primary_key()?)?;
    matches!(pk.col_type, crate::types::ColumnType::Integer).then_some(pk.position)
}

/// 🔴 0.18.8: the position of the table's primary key when the table is NOT
/// stored under it — the primary key is not an Integer column — and a column
/// index can hold the column. Such a table checks its key through a column
/// index on the key column: every path that refuses a duplicate asks it when
/// the primary-key cache misses (the cache is empty after every `open()` and
/// bounded). The table has the index from `CREATE TABLE` on
/// (`MoteDB::ensure_primary_key_indexes`); until 0.18.8 it had none — the
/// code relied on the row map's binary search, which finds a row by its key
/// only when the key is the row id — so a lookup by key scanned after a
/// reopen, and a duplicate key went in.
pub(crate) fn indexed_pk_position(schema: &TableSchema) -> Option<usize> {
    let pk = schema.get_column(schema.primary_key()?)?;
    (pk.col_type != crate::types::ColumnType::Integer
        && crate::database::indexes::column::column_is_indexable(&pk.col_type))
    .then_some(pk.position)
}

/// Whether `row` is the row of integer primary key `pk`: the value in the
/// key column is `pk` itself. A row written by an earlier release under a key
/// beyond the range, or one written as the other spelling of the same 32-bit
/// key, fails this — it is not the row that was asked for.
#[inline]
pub(crate) fn row_has_pk(row: &[Value], pk_pos: usize, pk: i64) -> bool {
    matches!(row.get(pk_pos), Some(Value::Integer(v)) if *v == pk)
}

/// 🔴 0.18.8: whether the row stored under the key of `pk` is the row of `pk`
/// without looking at the key column. True of a table created by 0.18.8 or
/// later — no row of it was ever written under a key that is not its own,
/// nor without one ([`check_rows`]) — and of a key below 2^31, which has one
/// spelling. From 2^31 up a negative key shares the place, so the key column
/// is read all the same.
#[inline]
pub(crate) fn place_is_the_key(schema: &TableSchema, pk: i64) -> bool {
    schema.keys_guarded && (0..1i64 << 31).contains(&pk)
}

/// 🔴 0.18.8: refuse, before anything is written, a row whose integer primary
/// key cannot be stored, and — on a table that does not assign its keys — a
/// row without one. Until now such a row went in under its low 32 bits, and
/// every read, update and delete by another key with those bits found it; a
/// row without a key went in under an internal row id, which is a number a
/// key spells all the same.
pub(crate) fn check_rows(table_name: &str, schema: &TableSchema, rows: &[Row]) -> Result<()> {
    check_rows_with(table_name, schema, rows, false)
}

/// 🔴 0.18.8: [`check_rows`] for the new version of a row — an UPDATE. A NULL
/// key is refused on an AUTO_INCREMENT table here too: on INSERT it asks for
/// a key, and an UPDATE that sets it leaves the row where it is, without one.
pub(crate) fn check_updated_rows(
    table_name: &str,
    schema: &TableSchema,
    rows: &[Row],
) -> Result<()> {
    check_rows_with(table_name, schema, rows, true)
}

fn check_rows_with(
    table_name: &str,
    schema: &TableSchema,
    rows: &[Row],
    updated: bool,
) -> Result<()> {
    let Some(pos) = integer_pk_position(schema) else {
        return Ok(());
    };
    let key_may_be_assigned = !updated && schema.is_primary_key_auto_increment();
    for row in rows {
        match row.get(pos) {
            Some(Value::Integer(pk)) => {
                if !pk_is_storable(*pk) {
                    return Err(pk_out_of_range(table_name, *pk));
                }
            }
            _ if !key_may_be_assigned => {
                return Err(StorageError::InvalidData(format!(
                    "NULL primary key is not allowed for table '{table_name}'"
                )));
            }
            _ => {}
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn storable_keys_map_one_to_one_onto_the_32_bit_key_space() {
        // A non-negative key is its own place; nothing outside is storable.
        for pk in [0i64, 1, 2147483647, 2147483648, 4294967295] {
            assert!(pk_is_storable(pk));
            assert_eq!(pk_row_id(pk), pk as u64, "{pk}");
        }
        for pk in [4294967296i64, 1 << 40, -2147483649, i64::MIN] {
            assert!(!pk_is_storable(pk), "{pk}");
        }
        // A negative key sits in the upper half — which is where the
        // non-negative key with the same low 31 bits sits: a table holds one
        // of the two, never both.
        for pk in [-1i64, -2, -2147483647, -2147483648] {
            assert!(pk_is_storable(pk));
            assert_eq!(
                pk_row_id(pk),
                0x8000_0000 | (pk as u64 & 0x7FFF_FFFF),
                "{pk}"
            );
        }
        assert_eq!(pk_row_id(-1), pk_row_id(4294967295));
        assert_eq!(pk_row_id(-2), pk_row_id(4294967294));
        assert_eq!(pk_row_id(-2147483648), pk_row_id(2147483648));
    }

    #[test]
    fn an_updated_row_moves_to_the_key_of_its_new_primary_key() {
        let mut schema = crate::types::TableSchema::new(
            "t".to_string(),
            vec![
                crate::types::ColumnDef::new(
                    "id".to_string(),
                    crate::types::ColumnType::Integer,
                    0,
                ),
                crate::types::ColumnDef::new("v".to_string(), crate::types::ColumnType::Integer, 1),
            ],
        );
        schema.primary_key_column = Some("id".to_string());
        let key_of = |place: u64| (7u64 << 32) | place;
        let row = |pk: i64| vec![Value::Integer(pk), Value::Integer(1)];
        // Same key: the row stays.
        assert_eq!(moved_key(&schema, &row(5), key_of(5)), None);
        // Another key: the row moves, inside its own table.
        assert_eq!(moved_key(&schema, &row(9), key_of(5)), Some(key_of(9)));
        assert_eq!(
            moved_key(&schema, &row(-1), key_of(5)),
            Some(key_of(0xFFFF_FFFF))
        );
        // No integer primary key, or none in the row: nothing to move by.
        let text = crate::types::TableSchema::new(
            "t".to_string(),
            vec![
                crate::types::ColumnDef::new("id".to_string(), crate::types::ColumnType::Text, 0),
                crate::types::ColumnDef::new("v".to_string(), crate::types::ColumnType::Integer, 1),
            ],
        );
        assert_eq!(
            moved_key(
                &text,
                &[Value::Text("b".into()), Value::Integer(1)],
                key_of(1)
            ),
            None
        );
        assert_eq!(
            moved_key(&schema, &[Value::Null, Value::Integer(1)], key_of(1)),
            None
        );
    }
}
