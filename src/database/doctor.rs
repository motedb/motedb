//! `doctor` — operational self-check for a running MoteDB instance.
//!
//! One structured report: table layout, memory budgets, index coverage,
//! build errors, disk breakdown — each as a named PASS/WARN check, plus an
//! overall verdict. Exposed as `Database::doctor()` (Rust), `motedb-cli
//! doctor <path>` and `PyDatabase.doctor()`.

use crate::database::core::MoteDB;
use crate::storage::col_segment::UnopenableKind;
use std::path::Path;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DoctorStatus {
    Pass,
    Warn,
    Fail,
}

/// What [`crate::MoteDB::doctor_with_options`] does beyond [`crate::MoteDB::doctor`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DoctorOptions {
    /// 🔴 0.18.8: read every segment file of every table and check each block
    /// against its checksum — the checks a read makes when it gets there,
    /// made for the whole file at once. Reads as many bytes as the tables
    /// hold; a file written before 0.18.8 has no checksums and is reported as
    /// unchecked. Without it, only what a read already found is reported.
    /// Reads the primary key column of every table with an integer primary key
    /// too, and reports the rows no lookup by primary key finds
    /// (`table.<table>.keys`).
    pub verify_segment_files: bool,
}

impl DoctorStatus {
    pub fn label(&self) -> &'static str {
        match self {
            DoctorStatus::Pass => "PASS",
            DoctorStatus::Warn => "WARN",
            DoctorStatus::Fail => "FAIL",
        }
    }
}

#[derive(Debug, Clone)]
pub struct DoctorCheck {
    pub name: String,
    pub status: DoctorStatus,
    pub detail: String,
}

#[derive(Debug, Clone)]
pub struct DoctorReport {
    pub version: String,
    pub db_path: String,
    pub checks: Vec<DoctorCheck>,
}

impl DoctorReport {
    pub fn worst(&self) -> DoctorStatus {
        if self.checks.iter().any(|c| c.status == DoctorStatus::Fail) {
            DoctorStatus::Fail
        } else if self.checks.iter().any(|c| c.status == DoctorStatus::Warn) {
            DoctorStatus::Warn
        } else {
            DoctorStatus::Pass
        }
    }

    /// Human-readable report (what the CLI prints).
    pub fn format_text(&self) -> String {
        let mut out = format!("MoteDB doctor v{} — {}\n", self.version, self.db_path);
        let mut pass = 0;
        let mut warn = 0;
        let mut fail = 0;
        for c in &self.checks {
            out.push_str(&format!(
                "[{}] {}: {}\n",
                c.status.label(),
                c.name,
                c.detail
            ));
            match c.status {
                DoctorStatus::Pass => pass += 1,
                DoctorStatus::Warn => warn += 1,
                DoctorStatus::Fail => fail += 1,
            }
        }
        out.push_str(&format!(
            "verdict: {} ({} pass, {} warn, {} fail)\n",
            self.worst().label(),
            pass,
            warn,
            fail
        ));
        out
    }

    /// Machine-readable report (what `motedb-cli doctor --json` prints): one
    /// object with the same statuses and names as [`Self::format_text`].
    /// `status` is the verdict; `checks` keeps the report's order.
    pub fn format_json(&self) -> String {
        let count = |s: DoctorStatus| self.checks.iter().filter(|c| c.status == s).count();
        let value = serde_json::json!({
            "status": self.worst().label(),
            "version": self.version,
            "db_path": self.db_path,
            "checks": self.checks.iter().map(|c| serde_json::json!({
                "name": c.name,
                "status": c.status.label(),
                "detail": c.detail,
            })).collect::<Vec<_>>(),
            "summary": {
                "pass": count(DoctorStatus::Pass),
                "warn": count(DoctorStatus::Warn),
                "fail": count(DoctorStatus::Fail),
            },
        });
        value.to_string()
    }
}

fn dir_size(p: &Path) -> u64 {
    let mut total = 0u64;
    if let Ok(rd) = std::fs::read_dir(p) {
        for e in rd.flatten() {
            let path = e.path();
            if path.is_dir() {
                total += dir_size(&path);
            } else if let Ok(m) = e.metadata() {
                total += m.len();
            }
        }
    }
    total
}

impl MoteDB {
    /// Run all health checks and return a structured report. Read-only:
    /// no locks held beyond momentary cache reads; safe on a live database.
    pub fn doctor(&self) -> DoctorReport {
        self.doctor_with_options(&DoctorOptions::default())
    }

    /// [`Self::doctor`] with options — see [`DoctorOptions`].
    pub fn doctor_with_options(&self, options: &DoctorOptions) -> DoctorReport {
        let mut checks: Vec<DoctorCheck> = Vec::new();

        // ── Per-table layout: rows, segments, write buffer, col-cache ──
        let mut total_cache = 0usize;
        let mut total_rows = 0usize;
        for e in self.col_segment_stores.iter() {
            let (table, store) = (e.key(), e.value());
            // 🔴 0.18.8: with `verify_segment_files` every block of every file is
            // checked now; what that finds is handled like what a read finds.
            let mut not_what_was_written: Vec<(u64, String)> = Vec::new();
            if options.verify_segment_files {
                for seg in store.segments_snapshot().iter() {
                    if let Err(e) = seg.sst.verify_checksums() {
                        not_what_was_written.push((seg.id, e.to_string()));
                    }
                }
            }
            // Notes the damage a read found since the last look, and takes
            // unplaceable segments out — so the snapshot comes after it.
            let unopenable = store.unopenable_segments();
            let segs = store.segments_snapshot();
            let rows: usize = segs.iter().map(|s| s.sst.num_rows).sum();
            let buffered = store.buffered_row_count();
            let mut cache_bytes = 0usize;
            for seg in segs.iter() {
                let (c, ..) = seg.debug_resident_bytes();
                cache_bytes += c;
            }
            let budget = store.col_cache_budget();
            total_cache += cache_bytes;
            total_rows += rows;

            checks.push(DoctorCheck {
                name: format!("table.{table}.layout"),
                status: if segs.len() > 8 {
                    DoctorStatus::Warn
                } else {
                    DoctorStatus::Pass
                },
                detail: format!(
                    "storage_records={} (physical, pre-compaction) segments={} write_buffer={} \
                     unflushed rows checksummed={} unchecked={}",
                    rows,
                    segs.len(),
                    buffered,
                    segs.iter().filter(|s| s.sst.has_checksums()).count(),
                    segs.iter().filter(|s| !s.sst.has_checksums()).count()
                ),
            });

            if options.verify_segment_files {
                let unchecked: Vec<String> = segs
                    .iter()
                    .filter(|s| !s.sst.has_checksums())
                    .map(|s| format!("{:010}.sst", s.id))
                    .collect();
                // A file that could not be opened was checked as far as it
                // could be — it is not intact either.
                for s in unopenable.iter().filter(|s| s.kind.is_damage()) {
                    if !not_what_was_written.iter().any(|(id, _)| *id == s.id) {
                        not_what_was_written.push((s.id, s.reason.clone()));
                    }
                }
                not_what_was_written.sort_by_key(|(id, _)| *id);
                let mut detail = format!(
                    "{} segment file(s) checked block by block against their checksums",
                    segs.len() - unchecked.len()
                );
                let status = if !not_what_was_written.is_empty() {
                    let list: Vec<String> = not_what_was_written
                        .iter()
                        .map(|(id, why)| format!("{id:010}.sst ({why})"))
                        .collect();
                    detail.push_str(&format!(
                        "; {} {} not what was written: {} — handled like damage a read finds \
                         (see table.{table}.segments)",
                        not_what_was_written.len(),
                        if not_what_was_written.len() == 1 {
                            "is"
                        } else {
                            "are"
                        },
                        list.join("; ")
                    ));
                    DoctorStatus::Fail
                } else if unchecked.is_empty() {
                    DoctorStatus::Pass
                } else {
                    detail.push_str(&format!(
                        "; {} {} written before 0.18.8 and carry no checksums, so nothing can \
                         say whether {} what was written: {} — checkpoint and VACUUM rewrite \
                         them with checksums as they are merged",
                        unchecked.len(),
                        if unchecked.len() == 1 { "was" } else { "were" },
                        if unchecked.len() == 1 {
                            "it is"
                        } else {
                            "they are"
                        },
                        unchecked.join(", ")
                    ));
                    DoctorStatus::Warn
                };
                checks.push(DoctorCheck {
                    name: format!("table.{table}.checksums"),
                    status,
                    detail,
                });
            }

            // 🔴 0.18.7: a segment file that could not be opened at recovery is
            // in none of the numbers above — its rows are simply not there.
            if !unopenable.is_empty() {
                let damaged: Vec<&_> = unopenable
                    .iter()
                    .filter(|s| s.kind == UnopenableKind::Damaged)
                    .collect();
                let missing: Vec<&_> = unopenable
                    .iter()
                    .filter(|s| s.kind == UnopenableKind::Missing)
                    .collect();
                // 🔴 0.18.8: a segment that opened and is loaded, and that a
                // read found not to be what was written.
                let corrupt: Vec<&_> = unopenable
                    .iter()
                    .filter(|s| s.kind == UnopenableKind::Corrupt)
                    .collect();
                // … and the worst of it: the row map's keys.
                let unplaceable: Vec<&_> = unopenable
                    .iter()
                    .filter(|s| s.kind == UnopenableKind::Unplaceable)
                    .collect();
                let mut detail = String::new();
                if !unplaceable.is_empty() {
                    let list: Vec<String> = unplaceable
                        .iter()
                        .map(|s| format!("{:010}.sst ({})", s.id, s.reason))
                        .collect();
                    detail.push_str(&format!(
                        "{} segment file(s) {} damaged where the row map keeps its keys: {}. \
                         {} rows cannot be placed, so {} not read and no index answers from \
                         {}; the table takes no new rows and VACUUM fails until the file is \
                         restored or given up",
                        unplaceable.len(),
                        if unplaceable.len() == 1 { "is" } else { "are" },
                        list.join("; "),
                        if unplaceable.len() == 1 {
                            "Its"
                        } else {
                            "Their"
                        },
                        if unplaceable.len() == 1 {
                            "it is"
                        } else {
                            "they are"
                        },
                        if unplaceable.len() == 1 { "it" } else { "them" }
                    ));
                }
                if !corrupt.is_empty() {
                    if !detail.is_empty() {
                        detail.push_str(" — ");
                    }
                    let list: Vec<String> = corrupt
                        .iter()
                        .map(|s| format!("{:010}.sst ({})", s.id, s.reason))
                        .collect();
                    detail.push_str(&format!(
                        "{} segment file(s) {} damaged — a read found {} not what was written: \
                         {}. The values affected read as NULL; the table takes no new rows and \
                         VACUUM fails until the file is restored, or removed and given up with \
                         ALTER TABLE {table} FORGET MISSING SEGMENTS",
                        corrupt.len(),
                        if corrupt.len() == 1 { "is" } else { "are" },
                        if corrupt.len() == 1 {
                            "it is"
                        } else {
                            "they are"
                        },
                        list.join("; ")
                    ));
                }
                if !damaged.is_empty() {
                    if !detail.is_empty() {
                        detail.push_str(" — ");
                    }
                    let list: Vec<String> = damaged
                        .iter()
                        .map(|s| format!("{:010}.sst ({})", s.id, s.reason))
                        .collect();
                    detail.push_str(&format!(
                        "{} segment file(s) cannot be opened, so their rows are not loaded: {}. \
                         The table takes no new rows and VACUUM fails until each file is restored, \
                         or removed and given up with ALTER TABLE {table} FORGET MISSING SEGMENTS",
                        damaged.len(),
                        list.join("; ")
                    ));
                }
                if !missing.is_empty() {
                    if !detail.is_empty() {
                        detail.push_str(" — ");
                    }
                    let list: Vec<String> = missing
                        .iter()
                        .map(|s| format!("{:010}.sst", s.id))
                        .collect();
                    // 🔴 0.18.8: such a table takes no new rows, and the segment can
                    // be settled.
                    detail.push_str(&format!(
                        "{} segment file(s) {} in the manifest but missing, so {} rows are \
                         not read: {}. The table takes no new rows and VACUUM fails until each \
                         file is put back and the database reopened, or each segment is given up \
                         with ALTER TABLE {table} FORGET MISSING SEGMENTS",
                        missing.len(),
                        if missing.len() == 1 { "is" } else { "are" },
                        if missing.len() == 1 { "its" } else { "their" },
                        list.join(", ")
                    ));
                }
                checks.push(DoctorCheck {
                    name: format!("table.{table}.segments"),
                    status: DoctorStatus::Fail,
                    detail,
                });
            }

            // 🔴 0.18.8: a file that is back for a segment the table gave up
            // (`ALTER TABLE … FORGET MISSING SEGMENTS`). It is not the table's
            // any more: never taken back, never removed by the database.
            let back = store.given_up_files_back();
            if !back.is_empty() {
                let one = back.len() == 1;
                let list: Vec<String> = back.iter().map(|id| format!("{id:010}.sst")).collect();
                checks.push(DoctorCheck {
                    name: format!("table.{table}.given_up"),
                    status: DoctorStatus::Warn,
                    detail: format!(
                        "{} segment file(s) {} back after {} given up: {}. {} not part of the \
                         table and {} not read; the database leaves {} where {} — remove {} or \
                         leave {}",
                        back.len(),
                        if one { "is" } else { "are" },
                        if one { "it was" } else { "they were" },
                        list.join(", "),
                        if one { "It is" } else { "They are" },
                        if one { "is" } else { "are" },
                        if one { "it" } else { "them" },
                        if one { "it is" } else { "they are" },
                        if one { "it" } else { "them" },
                        if one { "it" } else { "them" },
                    ),
                });
            }

            if buffered > 10_000 {
                checks.push(DoctorCheck {
                    name: format!("durability.{table}.write_buffer"),
                    status: DoctorStatus::Warn,
                    detail: format!(
                        "{buffered} rows ({} KB) only in the write buffer — CHECKPOINT to make them durable",
                        store.buffered_bytes() / 1024
                    ),
                });
            }

            if budget > 0 && cache_bytes >= budget * 9 / 10 {
                checks.push(DoctorCheck {
                    name: format!("memory.{table}.col_cache"),
                    status: DoctorStatus::Warn,
                    detail: format!(
                        "column cache at {:.1}/{:.1} MB — near the trim threshold, expect eviction churn",
                        cache_bytes as f64 / 1048576.0,
                        budget as f64 / 1048576.0
                    ),
                });
            }
        }

        // ── Vector index coverage: index entries vs table rows ──
        for index_name in self
            .index_registry
            .list_by_type(crate::database::index_metadata::IndexType::Vector)
        {
            let (table, column) = match self.index_registry.resolve_index_name(&index_name) {
                Some(tc) => tc,
                None => continue,
            };
            let entries = self
                .vector_indexes
                .get(&index_name)
                .map(|r| r.value().read().len())
                .unwrap_or(0);
            let table_rows = self
                .col_segment_stores
                .get(&table)
                .map(|s| {
                    s.value()
                        .segments_snapshot()
                        .iter()
                        .map(|g| g.sst.num_rows)
                        .sum::<usize>()
                        + s.value().buffered_row_count()
                })
                .unwrap_or(0);
            let covered = table_rows == 0 || entries >= table_rows.saturating_sub(table_rows / 20);
            checks.push(DoctorCheck {
                name: format!("index.{index_name}.coverage"),
                status: if covered {
                    DoctorStatus::Pass
                } else {
                    DoctorStatus::Warn
                },
                detail: format!(
                    "{} entries vs {} storage records on {}.{} ({:.0}%){}",
                    entries,
                    table_rows,
                    table,
                    column,
                    if table_rows > 0 {
                        entries as f64 / table_rows as f64 * 100.0
                    } else {
                        100.0
                    },
                    if covered {
                        ""
                    } else {
                        " — index is behind; ANN falls back to the exact scan (correct, slower at scale)"
                    },
                ),
            });
        }

        // ── Index build errors ──
        let build_errors = self
            .index_build_errors
            .load(std::sync::atomic::Ordering::Relaxed);
        checks.push(DoctorCheck {
            name: "index.build_errors".into(),
            status: if build_errors > 0 {
                DoctorStatus::Warn
            } else {
                DoctorStatus::Pass
            },
            detail: format!("{build_errors} background index build errors"),
        });

        // ── On-disk index file integrity (B+Tree page table + overflow
        // classification + tree walkability). 🔑 External review: an FTS
        // index that logged "skipping corrupt page during flush" still
        // reported PASS because no check looked at the index files.
        let mut idx_fail = 0usize;
        let mut idx_warn = 0usize;
        let mut idx_checked = 0usize;
        for e in self.text_indexes.iter() {
            idx_checked += 1;
            let r = e.value().read().verify_integrity();
            if !r.problems.is_empty() {
                idx_fail += 1;
                checks.push(DoctorCheck {
                    name: format!("index.{}.integrity", e.key()),
                    status: DoctorStatus::Fail,
                    detail: format!(
                        "{} problem(s): {}",
                        r.problems.len(),
                        r.problems.first().cloned().unwrap_or_default()
                    ),
                });
            } else if r.orphan_pages > 0 {
                idx_warn += 1;
                checks.push(DoctorCheck {
                    name: format!("index.{}.integrity", e.key()),
                    status: DoctorStatus::Warn,
                    detail: format!(
                        "healthy tree ({} pages reachable, {} overflow) with {} orphan page(s) — residue of deleted subtrees; queries never touch them, they only cost disk space (rebuild the index to reclaim)",
                        r.reachable_pages, r.overflow_pages, r.orphan_pages
                    ),
                });
            }
        }
        for e in self.column_indexes.iter() {
            idx_checked += 1;
            let r = e.value().verify_integrity();
            if !r.problems.is_empty() {
                idx_fail += 1;
                checks.push(DoctorCheck {
                    name: format!("index.{}.integrity", e.key()),
                    status: DoctorStatus::Fail,
                    detail: format!(
                        "{} problem(s): {}",
                        r.problems.len(),
                        r.problems.first().cloned().unwrap_or_default()
                    ),
                });
            } else if r.orphan_pages > 0 {
                idx_warn += 1;
                checks.push(DoctorCheck {
                    name: format!("index.{}.integrity", e.key()),
                    status: DoctorStatus::Warn,
                    detail: format!(
                        "healthy tree ({} pages reachable, {} overflow) with {} orphan page(s) — residue of deleted subtrees; queries never touch them, they only cost disk space (rebuild the index to reclaim)",
                        r.reachable_pages, r.overflow_pages, r.orphan_pages
                    ),
                });
            }
        }
        checks.push(DoctorCheck {
            name: "index.files_integrity".into(),
            status: if idx_fail > 0 {
                DoctorStatus::Fail
            } else if idx_warn > 0 {
                DoctorStatus::Warn
            } else {
                DoctorStatus::Pass
            },
            detail: format!(
                "{idx_checked} on-disk index file(s) audited: {idx_fail} structural failure(s), {idx_warn} with orphans"
            ),
        });

        // ── 🔴 0.18.8 (with `verify_segment_files`): every row under the key of
        // its integer primary key. A lookup by primary key reads that key and
        // counts the row only if its primary key is the one asked for; a row
        // elsewhere, or one written under the low bits of a key beyond 32
        // bits by an earlier release, is a row no lookup finds. And: one
        // primary key value on more than one row of a table that is not
        // stored under its key — such a table did not check its key after a
        // reopen before 0.18.8. Reads the primary key column of every such
        // table — which is why it is part of the deep check and not of
        // `doctor()`.
        if options.verify_segment_files {
            for table in self.table_registry.list_tables().unwrap_or_default() {
                let Ok(schema) = self.table_registry.get_table(&table) else {
                    continue;
                };
                let keyed = crate::database::pk_key::integer_pk_position(&schema);
                let Some(pos) =
                    keyed.or_else(|| crate::database::pk_key::indexed_pk_position(&schema))
                else {
                    continue;
                };
                // 🔒 An Arc, not the map's guard: the scan below is long.
                let Some(store) = self
                    .col_segment_stores
                    .get(&table)
                    .map(|e| std::sync::Arc::clone(e.value()))
                else {
                    continue;
                };
                let Some(pos) = keyed else {
                    let mut seen: std::collections::HashSet<crate::database::pk_cache::PkKey> =
                        std::collections::HashSet::new();
                    let mut twice: Vec<crate::types::Value> = Vec::new();
                    for (_, row) in store.scan_projected_filtered(None, &[pos], &|_| true) {
                        let Some(value) = row.first() else {
                            continue;
                        };
                        if matches!(value, crate::types::Value::Null) {
                            continue;
                        }
                        if !seen.insert(crate::database::pk_cache::PkKey::from_value(value)) {
                            twice.push(value.clone());
                        }
                    }
                    if twice.is_empty() {
                        continue;
                    }
                    let shown = twice
                        .iter()
                        .take(3)
                        .map(|v| format!("{v:?}"))
                        .collect::<Vec<_>>()
                        .join(", ");
                    checks.push(DoctorCheck {
                        name: format!("table.{table}.keys"),
                        status: DoctorStatus::Fail,
                        detail: format!(
                            "{} primary key value(s) are on more than one row ({}): before \
                             0.18.8 a table whose primary key is not an Integer column did not \
                             check the key after a reopen; such rows are found by a scan, and \
                             only one of them by the key — copy them out, delete the extras, \
                             insert them again",
                            twice.len(),
                            shown
                        ),
                    });
                    continue;
                };
                let mut beyond: Vec<(i64, u64)> = Vec::new();
                let mut elsewhere: Vec<(i64, u64)> = Vec::new();
                for (key, row) in store.scan_projected_filtered(None, &[pos], &|_| true) {
                    let Some(crate::types::Value::Integer(pk)) = row.first() else {
                        continue;
                    };
                    let place = key & 0xFFFF_FFFF;
                    if !crate::database::pk_key::pk_is_storable(*pk) {
                        beyond.push((*pk, place));
                    } else if crate::database::pk_key::pk_row_id(*pk) != place {
                        elsewhere.push((*pk, place));
                    }
                }
                if beyond.is_empty() && elsewhere.is_empty() {
                    continue;
                }
                let rows = |found: &[(i64, u64)]| -> String {
                    found
                        .iter()
                        .take(3)
                        .map(|(pk, place)| format!("row stored under {place} has primary key {pk}"))
                        .collect::<Vec<_>>()
                        .join("; ")
                };
                let mut detail = String::new();
                if !beyond.is_empty() {
                    detail.push_str(&format!(
                        "{} row(s) have an integer primary key beyond 32 bits — an earlier \
                         release stored them under the key's low bits, and a lookup by such a key \
                         does not find them: {}",
                        beyond.len(),
                        rows(&beyond)
                    ));
                }
                if !elsewhere.is_empty() {
                    if !detail.is_empty() {
                        detail.push_str("; ");
                    }
                    detail.push_str(&format!(
                        "{} row(s) are stored under a key that is not their primary key's — an \
                         UPDATE of an AUTO_INCREMENT id in 0.18.7 left them so, and a lookup by \
                         primary key does not find them: {}",
                        elsewhere.len(),
                        rows(&elsewhere)
                    ));
                }
                detail.push_str(
                    "; such rows are read by a table scan (SELECT without WHERE on the key): \
                     copy them out and insert them again under their primary key",
                );
                checks.push(DoctorCheck {
                    name: format!("table.{table}.keys"),
                    status: DoctorStatus::Fail,
                    detail,
                });
            }
        }

        // ── 🔴 0.18.8: the row id space of the tables that keep their rows under
        // internal ids — the tables without an integer primary key. They share
        // one counter of 2^32 ids; ids are not reused within a run, and a
        // reopen starts above the highest one in use. Said here before it runs
        // out (`pk_key::row_ids_exhausted`), while there is room to act.
        let mut internal_tables = 0usize;
        let mut highest_internal_id = 0u64;
        for e in self.col_segment_stores.iter() {
            let keeps_internal_ids = self
                .table_registry
                .get_table(e.key())
                .map(|s| crate::database::pk_key::integer_pk_position(&s).is_none())
                .unwrap_or(true);
            if keeps_internal_ids {
                internal_tables += 1;
                highest_internal_id = highest_internal_id.max(e.value().max_row_id());
            }
        }
        checks.push(row_id_space(
            internal_tables,
            highest_internal_id,
            self.next_row_id.load(std::sync::atomic::Ordering::Relaxed),
        ));

        // ── Memory rollup ──
        checks.push(DoctorCheck {
            name: "memory.col_cache_total".into(),
            status: DoctorStatus::Pass,
            detail: format!(
                "{:.1} MB decoded column cache across {} table(s), {} total storage records",
                total_cache as f64 / 1048576.0,
                self.col_segment_stores.len(),
                total_rows
            ),
        });

        // ── Disk breakdown ──
        let wal = dir_size(&self.path.join("wal"));
        let lsm = dir_size(&self.path.join("lsm"));
        let indexes = dir_size(&self.path.join("indexes"));
        let colms = dir_size(&self.path.join("columnar_ms"));
        let total = wal + lsm + indexes + colms;
        checks.push(DoctorCheck {
            name: "disk.layout".into(),
            status: DoctorStatus::Pass,
            detail: format!(
                "total {:.1} MB (columnar {:.1}, wal {:.1}, lsm {:.1}, indexes {:.1})",
                total as f64 / 1048576.0,
                colms as f64 / 1048576.0,
                wal as f64 / 1048576.0,
                lsm as f64 / 1048576.0,
                indexes as f64 / 1048576.0,
            ),
        });

        DoctorReport {
            version: env!("CARGO_PKG_VERSION").to_string(),
            db_path: self.path.display().to_string(),
            checks,
        }
    }
}

/// 🔴 0.18.8: the `row_ids.space` check — `tables` tables keep their rows
/// under internal ids, the highest id in use is `highest`, the counter is at
/// `counter`. WARN when under a twentieth of the ids is left, FAIL when the
/// highest id in use is the last one: a reopen hands out nothing then.
fn row_id_space(tables: usize, highest: u64, counter: u64) -> DoctorCheck {
    let space = crate::database::pk_key::KEY_COUNT as u64;
    let left = space.saturating_sub(highest.saturating_add(1));
    let said = format!(
        "{tables} table(s) keep their rows under internal ids — no integer primary key — and \
         share one counter of {space} ids; the highest id in use is {highest} ({:.2} %), the \
         counter is at {counter}. Ids are not reused within a run; a reopen starts above the \
         highest id in use, which leaves {left}",
        highest as f64 * 100.0 / space as f64
    );
    let (status, detail) = if left == 0 {
        (
            DoctorStatus::Fail,
            format!("{said} — none: after a reopen these tables take no more rows"),
        )
    } else if left < space / 20 {
        (
            DoctorStatus::Warn,
            format!("{said} — under a twentieth of the space"),
        )
    } else {
        (DoctorStatus::Pass, said)
    };
    DoctorCheck {
        name: "row_ids.space".into(),
        status,
        detail,
    }
}

#[cfg(test)]
mod row_id_space_tests {
    use super::*;

    /// 🔴 0.18.8: said while there is room, WARN under a twentieth, FAIL when
    /// the highest id in use is the last one.
    #[test]
    fn the_row_id_space_is_said_before_it_runs_out() {
        let space = crate::database::pk_key::KEY_COUNT as u64;
        let empty = row_id_space(0, 0, 1);
        assert_eq!(empty.status, DoctorStatus::Pass);
        assert!(empty.detail.contains("0 table(s)"), "{}", empty.detail);

        let room = row_id_space(2, 1_000, 1_001);
        assert_eq!(room.status, DoctorStatus::Pass);
        assert!(room.detail.contains("2 table(s)"), "{}", room.detail);
        assert!(
            room.detail.contains("which leaves 4294966295"),
            "{}",
            room.detail
        );

        let near = row_id_space(1, space - 1 - space / 40, space);
        assert_eq!(near.status, DoctorStatus::Warn);

        let full = row_id_space(1, space - 1, space);
        assert_eq!(full.status, DoctorStatus::Fail);
        assert!(full.detail.contains("which leaves 0"), "{}", full.detail);
    }
}
