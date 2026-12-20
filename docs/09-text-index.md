# Text Index

A full-text search engine based on a custom BM25 implementation with pluggable tokenizers, supporting Chinese, English, and n-gram tokens.

## Feature Overview

- BM25 ranking + TF/IDF statistics
- Tokenizer plugins: Whitespace, N-Gram, Jieba (extensible via the `tokenizers` module)
- Syntax: `MATCH(column, 'query')` + `BM25_SCORE`
- Supports combination with SQL conditions (WHERE, ORDER BY, LIMIT)

## Table Creation and Indexing

```sql
CREATE TABLE articles (
    id INT PRIMARY KEY,
    title TEXT,
    content TEXT,
    tags TEXT,
    published_at TIMESTAMP
);

CREATE TEXT INDEX articles_content ON articles(content);
```

Or through the API, with a name made of the table and the column:

```rust
db.create_text_index("articles_content")?;
```

The index is built over the rows that are in the table at that point; rows
written later are indexed as they are written. Before 0.18.7 an index made
this way indexed only the rows written after its creation, so `MATCH` did not
find the older rows. Regression: `tests/test_rust_index_api_semantics.rs`.

`CREATE TEXT INDEX` on a table that already has rows — and the rebuild at
open after a crash — indexes the **current** text of every live row: a row
that was updated contributes its new text only, a deleted row is not indexed.
Building the index does not merge the table's segments. Before 0.18.7 a
table with several segments (writes since the last merge, updates, deletes)
had every stored version indexed: `MATCH(content, 'alpha')` still found rows
whose text had since been changed to `beta`. Regression:
`tests/test_text_index_multisegment_semantics.rs`.

An index file that is shorter than its page table — a rewrite cut short by a
crash — is rebuilt from the table when it is opened. A full-text index that
cannot be read while the database is open (a failing disk, a truncated file)
makes the query fail with an error rather than return fewer rows. Before
0.18.7 such a `MATCH` returned 0 rows and no error. Regression:
`tests/test_index_crash_semantics.rs`.

`DROP INDEX` removes the index together with its files, so an index created
again under the same name starts empty. Before 0.18.7 the files stayed and the
new index went on using the postings it had when they were last written: rows
updated since then were still found by their old text (on a table of 2000 rows,
`MATCH` returned 230 rows for a term that is in 153). Regression:
`tests/test_drop_index_semantics.rs`.

## Query Patterns

```sql
SELECT id, title, BM25_SCORE(content, 'rust database') AS score
FROM articles
WHERE MATCH(content, 'rust database')
ORDER BY score DESC
LIMIT 20;
```

API style:

```rust
let hits = db.text_search_ranked("articles_content", "rust database", 20)?;
for (row_id, score) in hits {
    println!("row_id={} score={:.4}", row_id, score);
}
```

### MATCH as a projection expression

```sql
-- WHERE-side MATCH uses the index; a MATCH in the SELECT list is
-- evaluated per row as a boolean (whitespace-token AND, explicit OR
-- union, quoted phrases match verbatim; works without an index too).
SELECT id, MATCH(content, 'database') AS m FROM art ORDER BY id;
```

Regression: `tests/test_bug_hunt_v104.rs::probe_match_projection_bool`.

### CJK MATCH / AutoTokenizer

The default tokenizer policy is **AutoTokenizer**: text containing CJK
characters tokenizes with Jieba (Precise mode; requires the
`tokenizer-jieba` feature, on by default), everything else uses the
whitespace tokenizer. The FTS index (`CREATE TEXT INDEX`) and the
row-local MATCH share this policy.

```sql
-- A space-free Chinese sentence used to tokenize as ONE token, so
-- MATCH(body) AGAINST('训练') never matched '深度学习模型训练'.
INSERT INTO docs VALUES (2, '深度学习模型训练流程');
SELECT id FROM docs WHERE MATCH(body) AGAINST('训练');  -- -> 2
```

Regression: `tests/test_bug_hunt_v113.rs::chinese_match_search`.

## Data Import and Refresh

- Standard `INSERT` / `batch_insert_map()` works; the full-text index listens for WAL updates and merges incrementally
- For large-scale imports:
  1. `batch_insert_map()` — every row is indexed as it is written
  2. `db.flush()?` — the new rows are then found after a reopen as well
- There is no `REBUILD TEXT INDEX` statement. To build an index from scratch again,
  `DROP INDEX` it and run `CREATE TEXT INDEX` again (the same name is fine): the new
  index is built from the rows that are in the table at that point, and dropping
  removes the old index's files
- `CREATE TEXT INDEX IF NOT EXISTS …` creates the index only when it does not exist
  yet. Without `IF NOT EXISTS`, creating an index that already exists fails with
  "already exists" and leaves the existing index as it is
- Give a full-text index a name without a dot. Its directory is derived from the
  name, and `"a.b"` and `a` end up in the same directory — one postings file for
  two indexes

## Tokenizer Configuration

```sql
CREATE TEXT INDEX articles_content
ON articles(content)
USING TOKENIZER ngram(2);
```

Available options:
- `ngram(n)`, 1 ≤ n ≤ 16: overlapping n-grams — a `MATCH` finds a substring
- `whitespace`: runs of letters and digits are tokens
- without the clause: the default tokenizer — CJK text with Jieba (with the
  `tokenizer-jieba` feature, on by default), everything else the way
  `whitespace` does it

Any other name is an error (`Unknown tokenizer '…' (whitespace | ngram(n))`).
The same choice is open to the API:
`db.create_text_index_with_tokenizer("articles_content", Some(("ngram".into(), Some(2))))?`.

The tokenizer is part of the index: it is stored beside the postings
(`indexes/<name>.tokenizer`) and every `open()` loads the index with it, as
does every rebuild at `open()` — after a crash, or when the index is behind
its table. Rows written later are indexed with it and `MATCH` tokenizes the
query with it, for as long as the index exists.

Before 0.18.8 the tokenizer existed for the run that created the index. After
a reopen the index was loaded with the default tokenizer whatever it had been
built with, and so was every index rebuilt at `open()` — after a crash, or
when the index was behind its table: the postings were still cut by
`ngram(2)` while the query and the rows written since were cut by the default
tokenizer. On a table holding Chinese text, `CREATE TEXT INDEX … USING
TOKENIZER ngram(2)`: a `MATCH` for a term of it returned its row before a
reopen and nothing after it; a row written after the reopen was the only one
such a `MATCH` found. The Rust `create_text_index_with_tokenizer` behaved the
same way. Regression: `tests/test_text_index_tokenizer.rs`.

**Upgrading.** An index made by 0.18.7 or an earlier release carries no record
of its tokenizer, and 0.18.8 cannot tell which one it was made with: it is
loaded with the default tokenizer, as those releases loaded it after every
reopen. 0.18.7 also stamped every index as made with the default tokenizer
and rebuilt some of them that way; an index that says so is built again at
the first `open()` under 0.18.8 with its own tokenizer (a downgrade followed
by an upgrade puts it right by itself — regression:
`tests/test_text_index_tokenizer_downgrade.rs`). To have an index work in the
tokenizer it was created with before 0.18.8, drop it and create it again:

```sql
DROP INDEX articles_content;
CREATE TEXT INDEX articles_content ON articles(content) USING TOKENIZER ngram(2);
```

A tokenizer of your own takes part in this by saying what it is
(`Tokenizer::spec`); one that does not is not recorded, and its index is
loaded with the default tokenizer after a reopen.

## Performance Metrics

100,000 documents of 80 words each (44 MB of text, 8 million tokens) drawn
from a 10,000-word vocabulary with a skewed distribution, the whitespace
tokenizer, 200 two-word `MATCH` queries that match about 220 documents each.
Release build on an Apple M4.

| | Latency p50 / p95 | `CREATE TEXT INDEX` | Index on disk |
|---|---|---|---|
| No text index: 20 of the queries, matched row by row | 450 ms / 550 ms | — | — |
| 0.18.6, with the index | 0.55 ms / 1.8 ms | 10 s | 800 MB |
| 0.18.7, with the index | 0.58 ms / 1.9 ms | 7.5 s | 80 MB |

The index used to take far more disk than the text: 14–16 times on three
corpora of 100,000 documents (570 MB for 37 MB, 610 MB for 44 MB, 2.0 GB for
137 MB) and 18 times on the corpus above. Since 0.18.7 it is about twice the
text: 1.8 times here, 1.2 times on 4,000 documents and 1.3 times after a
further tenth of the documents were added. Query latency is unchanged.

What changed: a word's positions were fixed ten-byte records stored as one
value per word, so a word that occurs more than about a hundred times had a
value over the B-tree's 1 KB overflow threshold and took a whole 4 KB page.
They are varints now — three bytes for a single occurrence — and a flush
keeps only the overflow pages that a leaf still points to; it used to write a
new overflow chain for every large value on every write and never reclaimed
the old ones.

A text index written by 0.18.7 holds the new position records. Do not open
that database with 0.18.6 again: the old release reads them as the old
layout, so phrase queries return wrong rows.

## Sorting and Filtering

```sql
SELECT id, title
FROM articles
WHERE MATCH(content, 'vector database')
  AND tags LIKE '%Rust%'
ORDER BY published_at DESC
LIMIT 10;
```

## Tuning Recommendations

- **Prioritize recall**: increase n-gram size, keep stop words
- **Keep the index small**: index only the columns you search; an `ngram` index stores an entry for every n-gram of every text, so it is larger than a word-based one. There is no `VACUUM TEXT INDEX` statement — a statement that starts with `VACUUM` runs the whole-database `VACUUM`, which rewrites tables
- **Multi-language**: register custom tokenizers via the `tokenizers` module

## Troubleshooting

| Symptom | Solution |
|---------|----------|
| No query results | The query words have to be tokens of the column as the index's tokenizer splits them; `MATCH` on a column without a text index matches per row instead |
| Index size too large | Index only the columns you search; a word-based tokenizer makes a smaller index than `ngram` |
| Incorrect tokenization | Switch tokenizer, or update the plugin dictionary |

---

- Previous: [08 Vector Index](./08-vector-index.md)
- Next: [10 Spatial Index](./10-spatial-index.md)
