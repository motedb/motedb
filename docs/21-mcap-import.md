# MCAP Import (Robotics Data On-ramp)

[MCAP](https://mcap.dev) is the container format used by `ros2 bag` and
Foxglove. MoteDB imports MCAP recordings so the "worth remembering" slice of
a robot's data — sightings, state transitions, decoded signals — becomes
queryable next to your other tables. Bags stay the system of record for
full-rate capture and replay; the database is for asking questions.

## What you get

One table per topic:

```sql
CREATE TABLE topic__joint_states (
    _uid         TEXT PRIMARY KEY,     -- MCAP message id (dedup key), as text
    log_time     TIMESTAMP,            -- auto time index
    publish_time TIMESTAMP,
    data         BLOB                  -- raw message bytes
    -- + any extra columns your decode callback returns
)
```

- `_uid` is the MCAP message id, `(channel_id << 40) | sequence` as text:
  **re-importing the same file is a no-op** (crash-safe resumes — an
  interrupted import can simply be re-run), after a reopen as well, and a
  topic published on two channels keeps the messages of both. It is `TEXT`
  since 0.18.8: the id is a 48-bit number and a row's key is 32 bits — until
  0.18.7 it was declared `INTEGER` and stored under its low 32 bits, the
  sequence alone, so a topic published on two channels could not be imported
  ("Duplicate primary key"). The number is the same; write it in quotes:
  `WHERE _uid = '1099511627776'`.
- `log_time` gets an automatic time index: `WHERE log_time BETWEEN …` is a
  range scan, not a full read.
- `data` keeps the raw payload; decode typed fields at import time (Python,
  below) or in SQL via `LENGTH(data)`-style BLOB functions.

**Upgrading from 0.18.7 or earlier.** A topic table made by an earlier release
has `_uid INTEGER PRIMARY KEY`; no message id fits under an integer primary
key since 0.18.8, so that table takes no more messages and the import stops
with an error naming it. Three ways on:

- Ask for the table to be rebuilt in place — `--migrate-legacy-tables` (CLI),
  `migrate_legacy_tables=True` (Python), `McapImportOptions {
  migrate_legacy_tables: true, .. }` (Rust). Every row stays, and its key is
  the same number as text, so a file imported before is recognised by a
  replay. There is no `RENAME TABLE`, so the rows of the table are copied
  twice: on a large table that takes time, and twice the disk in between.
  A rebuild that is interrupted loses nothing — the copy is made whole before
  the old table is dropped — and the next import that touches the table
  finishes it; `resumed_migrations` in the summary names such tables. A
  column index of the table is made again; a full-text, vector or spatial
  index cannot be (its tokenizer, its metric, are not in the catalog), so a
  table with one is not rebuilt until the index is dropped — make it again
  after the import.
- Import into a new table (another `--prefix`), keeping the old table as it
  is.
- Drop the table and import the files again — when the ids do not have to
  continue.

The old `_uid` values are 64-bit numbers stored under their low 32 bits, so a
topic that two channels published lost the second channel's messages already
in the earlier release; a rebuild keeps what the table holds.

## CLI

```bash
motedb import mcap robot.mote recording.mcap \
  --include joint_states --include /tf \
  --exclude diagnostics \
  --prefix topic
```

| Option | Meaning |
|---|---|
| `--include SUBSTR` | import only topics whose name contains SUBSTR (repeatable) |
| `--exclude SUBSTR` | drop matching topics (wins over include) |
| `--prefix P` | table-name prefix (default `topic` → `topic__<name>`) |
| `--migrate-legacy-tables` | rebuild a topic table made by a release before 0.18.8 in place, keeping every row |

## Python (with typed decode)

```python
import motedb

db = motedb.Database("robot.mote")

def decode_joint(ts_ns: int, raw: bytes) -> dict:
    # ROS2 CDR / protobuf decoding stays at the Python boundary
    return {"pos": [0.0, 1.5, -0.2], "effort": 3.25}

summary = db.import_mcap(
    "recording.mcap",
    include=["joint_states"],   # substring filter, optional
    exclude=["diagnostics"],
    prefix="topic",
    decode={"/joint_states": decode_joint},  # topic-substring → callable
    migrate_legacy_tables=True,  # 0.18.8: rebuild tables of earlier releases
)
for t in summary["topics"]:
    print(t["topic"], "->", t["table"], t["rows"], "rows")
print(summary["migrated_tables"])        # rebuilt by this import
print(summary["resumed_migrations"])     # a rebuild that had stopped, finished
```

The `decode` callback receives `(log_time_ns, raw_bytes)` and returns a dict
of extra columns (values: `int` / `float` / `str` / `bytes` /
`list[float]` — lists land in a `VECTOR` column, so decoded embeddings are
KNN-queryable right away).

## Rust

```rust
use motedb::mcap_import::{import_mcap_file, McapImportOptions};

let opts = McapImportOptions {
    prefix: "topic".into(),
    include: vec!["joint_states".into()],
    exclude: vec![],
    batch_rows: 1000,
    migrate_legacy_tables: false, // true: rebuild tables of earlier releases
};
// The 4th argument is a per-message decode hook (like Python's):
// FnMut(topic: &str, log_time_ns: u64, raw: &[u8]) -> HookColumns.
// Return empty HookColumns to keep just the raw BLOB row.
let summary = import_mcap_file(&db, "recording.mcap".as_ref(), &opts,
                               |_topic, _ts, _raw| Default::default())?;
```

## Bags record, the database remembers

The intended split:

| | rosbag / MCAP | MoteDB |
|---|---|---|
| Full-rate sensor streams | ✅ | — |
| Replay & visualization (Foxglove) | ✅ | — |
| "Where was the cup at 10:02?" | — | ✅ |
| FTS + vector + spatial + time in one query | — | ✅ |

Import the topics worth querying, keep bagging the rest.

---

- Previous: [20 MCP Server](./20-mcp.md)
- Next: [Benchmark Methodology](./benchmark_methodology.md)
