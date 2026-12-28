# Frequently Asked Questions (FAQ)

## Writes & Transactions

**Q: Why is batch insertion faster?**
A: One call writes all the rows and syncs the write-ahead log once, where a statement per row syncs it once per statement. For 10,000 rows: 38 s as single-row statements, 15 ms as one statement with 10,000 value tuples, 12 ms through `batch_insert_map()` (Apple M4, release build).

**Q: What should I do if a transaction is stuck?**
A: `db.transaction_stats().active_transactions` counts them; roll one back with `db.rollback_transaction(tx_id)`. A transaction that overlaps another one's writes is rolled back at commit time — retry it.

**Q: `INSERT` failed with "primary key … is out of range … stored under 32 bits" — `INT` is 64 bits?**
A: A row of a table with an `INT PRIMARY KEY` is stored under its key, and a table has 2^32 keys: 0 to 4294967295, or -2147483648 to -1 in the same places as 2147483648 to 4294967295. A wider integer is refused before anything is written (v0.18.8; before, it went in under its low 32 bits and was the same row as another key). Keep such keys below 4294967296, or use a `TEXT` primary key. The ids of an `AUTO_INCREMENT` column stop there too.

**Q: `INSERT` failed with "row ids exhausted" — the table has an `INT` primary key?**
A: The message names a table that keeps its rows under ids the database hands out — no `INT` primary key, or one that is not an `INT` column. Every such table draws from one counter of 4294967296 ids, and an id is not reused while the database is open: close and open it, which starts the counter above the highest id in use. `doctor()` says how far that is (`row_ids.space`). An `INT PRIMARY KEY` table is stored under its keys and never draws from the counter — since 0.18.8. Before, the counter counted the keys of those tables too, so after a reopen it started at the largest key anywhere, and a table next to a large key was out of ids at once (0.18.7 wrapped round and wrote over its first rows).

**Q: A `TIMESERIES` table with a TTL refuses an insert with "Duplicate primary key" for a key that is not in the table.**
A: The key's old row expired and was purged at a checkpoint. Before 0.18.8 the purge wrote the tombstones and nothing else: the row stayed in the row cache and in the primary-key cache, so a point read gave it back and an insert of its key was refused until the database was reopened. Since 0.18.8 the purge deletes the way `DELETE` does — caches and indexes included. On an earlier release, reopen the database.

**Q: A `DELETE` of many rows, or the checkpoint of a TTL table, takes minutes — and the table has a column index.**
A: Before 0.18.8 every deleted row rewrote the leaf page of its entry in each column index (the tree drops an entry by rewriting its page, about 4 KB appended per row), and on macOS each of those writes waited behind the log's fsync. Deleting 10,000 rows took 11.6 s with an index on the column (0.12 s without), the TTL purge of 50,000 rows 65 s. Since 0.18.8 a statement — a purge batch, the commit of a transactional `DELETE` too — hands each leaf its entries once and writes the page once: the same `DELETE` takes as long as without the index, the purge of 50,000 rows 0.6 s.

**Q: After `DROP TABLE` and `CREATE TABLE` under the same name, a prepared `SELECT` returns the wrong column.**
A: Before 0.18.8 `execute_prepared` kept what it had worked out about the table — column positions, the schema — for as long as the statement stayed in its cache, whichever table went by that name since. Since 0.18.8 that is worked out again whenever the catalog changes (a table made or dropped, a column added, dropped or renamed). On an earlier release, close and open the database.

**Q: A query with a very long `OR` list aborts the process ("has overflowed its stack").**
A: Before 0.18.8 a chain of operators built a tree one level deeper per term, and a few hundred terms exhausted the stack. Since 0.18.8 `AND` / `OR` chains of any length are balanced; a chain of another operator (`+`, `||`, …) is limited to 50 per level and a longer one is an error (`Expression nesting too deep`), not a crash. Write long value lists as `IN (…)`.

**Q: `motedb-cli db.mote < script.sql` never finishes, or the shell crashed on a Chinese text.**
A: Both before 0.18.8: the shell read the end of its input as an empty line and looped at a full core, and a text value over 50 bytes was cut in the middle of a character. Since 0.18.8 the shell exits on the end of its input (releasing the database; its log is replayed at the next open) and shows every text.

**Q: I dropped a table, created it again under the same name, and after a crash the new table had rows I never wrote into it.**
A: Before 0.18.8 the write-ahead log kept the dropped table's records until the next checkpoint, and a record finds its table by name: a crash in between replayed them into the new table — the dropped rows came back, or came back as garbage under other columns. Since 0.18.8 `CREATE TABLE` runs a checkpoint first when the name was dropped since the log was last cut — and so does the first `CREATE CONTINUOUS VIEW` after the system table `_mote_continuous_views` was dropped. On an earlier release, run `CHECKPOINT` between `DROP TABLE` and `CREATE TABLE`.

**Q: I opened my database with 0.18.8 and now 0.18.7 will not open it.**
A: 0.18.8 changed the shape of the catalog — a table now says whether every row of it sits under its own primary key, which is what lets a lookup by key skip reading the key column. A catalog written by 0.18.8 is no shape 0.18.7 knows: it refuses to open and writes nothing. 0.18.8 writes the catalog at the first `CREATE` / `ALTER` / `DROP TABLE`, or at a checkpoint that has something to persist; until then 0.18.7 still opens the database. Take a copy before upgrading: going back means going back to that copy, and whatever was written since is lost.

**Q: A lookup by primary key that does not select the key column — does it still read the key?**
A: On a table created by 0.18.8 or later, no: no row of such a table was ever written under a key that is not its own, nor without one, so below 2147483648 — where a key has one spelling — the row under the key is the row of the key. On a table of an earlier release the key column is read beside the answer: such a table may hold a row that an earlier release stored under the low bits of another key. `SELECT id, …` reads the key either way, and from 2147483648 up the key is read on every table, because a negative key shares the place.

**Q: After a reopen my `AUTO_INCREMENT` table handed out an id that was already in use / a multi-row `INSERT` wrote over a row.**
A: That was a bug in releases before 0.18.8: the counter was recovered from the value the last checkpoint persisted, which multi-row inserts, bulk loads and rows the WAL brought back after a crash never told. Since 0.18.8 the counter is always above the highest key a row holds at `open()`, and a counter that is behind anyway skips the keys in use. On an earlier release, run `ALTER TABLE t AUTO_INCREMENT = <highest id + 1>` after every reopen. Since 0.18.8 the same statement can also be used to set the counter on a fresh table, and a value below a key in use is raised above it.

**Q: After a reopen, rows I deleted from a multi-row `INSERT` are back — or an `UPDATE` of one of them was undone.**
A: Before 0.18.8 a multi-row `INSERT` wrote all of its log records to partition 0 while the `DELETE` of one of its rows went to the row's own partition, and the log was replayed in an order that changed from open to open: whenever partition 0 came last, the inserted row was on top. It showed after a process that did not call `close()` — `motedb-cli`, a crash, an application that holds a `MoteDB` — and one open in four was right. Since 0.18.8 each record sits under its own partition and the replay order is the same at every open; a log written by 0.18.7 replays with the batch `INSERT` first, so those rows stay deleted. The one case such a log cannot settle: a row deleted and then inserted again by a multi-row `INSERT` with no `CHECKPOINT` in between is missing after the open — it replays as deleted last. See "WAL partitions and the order of a replay" in [Transactions](./05-transactions.md#wal-partitions-and-the-order-of-a-replay).

**Q: A small multi-row `INSERT` takes a few milliseconds longer since 0.18.8.**
A: Its records now go to the partition of each of its rows, and every partition it touches is synced — in parallel — before the statement returns; before, the whole batch went into one file and one sync, which is what let the deletes above come back. On macOS with the default durability: two rows 4.0 → 4.1 ms, three rows 4.0 → 7.2 ms; statements of 100 rows and more did not change, nor did a single-row `INSERT` (3 ms). `Periodic` and `NoSync` sync nothing per statement. A database that is written only by small multi-row statements can be created with `num_partitions: 1` or `2`, which leaves fewer files to sync; the setting can be lowered later only after a checkpoint (see "`open_with_config` fails with …" under Persistence). A transaction whose rows fall in several partitions commits faster than before: 19 ms → 11 ms for eight rows over four partitions.

## Indexes

**Q: Queries are still slow after creating an index?**
A: A column index is used only when the equality or the range matches few rows — about 0.08% of the table, 790 rows in a million — because fetching a row by its id costs about a thousand times what meeting it in a scan does; past that the scan is the cheaper plan and is chosen ([Column Index](./07-column-index.md)). Run `SHOW INDEXES FROM <table>` to confirm the index exists, and check that the `WHERE` compares the indexed column with a literal: `n = 5`, `n BETWEEN 3 AND 5` and `n < 0` qualify, `n + 1 = 5` does not. There is no `ANALYZE` statement: the planner looks the value up in the index before choosing.

**Q: Low recall from vector index?**
A: Ensure the `Vector` dimensions match those used at index creation time. Increase `R/L` parameters or add a reranking step at the SQL layer.

**Q: Full-text index is too large?**
A: Index only the columns you search. An `ngram` index stores an entry for every n-gram of every text, so it is larger than a word-based one; use it only for text that has no word boundaries. There is no `VACUUM TEXT INDEX` statement — any statement that starts with `VACUUM` runs the whole-database `VACUUM`, which rewrites tables.

**Q: I dropped an index and created it again under the same name — why did `MATCH` still find rows by their old text?**
A: That was a bug in releases before 0.18.7: `DROP INDEX` left the index's files on disk and the new index opened them, together with the postings it had when they were last written. Since 0.18.7 dropping an index removes its files and an index created under that name starts empty. On an earlier release, create the index under a new name.

**Q: `COUNT(*)` beside a constant is too large — or `MAX` is `NULL` — on an indexed `TEXT` column.**
A: The key of a text in a column index is its first 64 bytes. Before 0.18.8 a query with an aggregate beside a constant or an expression in its select list took every row under the search value's key and never checked the value: rows whose text began like the search value were counted too, and `>` / `<` came back with rows from the wrong side. Since 0.18.8 the value is checked; `>` / `<` on a text of 64 bytes or more scan the table, because the index cannot answer them. See "Long text values" in [Column Index](./07-column-index.md#long-text-values).

## Queries

**Q: In what order do rows come back without ORDER BY?**
A: In ascending order of the internal row key; for a table with an `INTEGER PRIMARY KEY` that is primary-key order. Since 0.18.6 this holds whether the table is stored in one segment or several, and it does not change across a restart, a checkpoint or an `UPDATE` — `LIMIT`/`OFFSET` therefore select the same rows every time. Grouped queries follow the same convention: `GROUP BY` without `ORDER BY` returns its rows in ascending order of the grouping columns (NULL first), including after a join, so `GROUP BY … LIMIT n` selects the same groups every time — the result is row-for-row what `ORDER BY <grouping columns>` gives. These guarantees cover plain queries and grouping only: add `ORDER BY` whenever the order or the exact set of rows matters for `DISTINCT` and for joins without `GROUP BY` — without `ORDER BY` those come back in an unspecified order.

**Q: Is `_` in `LIKE` one character or one byte?**
A: One character, in a `WHERE` and on literal values alike: `name LIKE '_x'` matches `éx`, and `c LIKE 'a_%'` matches any `a` followed by one character of any width. Before 0.18.8 a `WHERE` counted bytes, so `_` never stood for a character of more than one byte, and a pattern with a `_` before its final `%` matched nothing once the column held a NULL, a deleted row or a second segment. `LIKE '%'` takes every row whose value is a text and no row with a NULL.

**Q: Why does `LIKE 'cust_%'` cost more than `LIKE 'cust%'`?**
A: The second is a prefix: the column is scanned by comparing bytes, and the scan stops at the `LIMIT`. The first has a `_` in its text, which no prefix stands for: the rows starting with `cust` are picked out the same way, and the pattern is then matched on each of them, character by character. On a table of 400,000 rows that is about 2 ms for 40,000 candidates against 1.4 ms for the whole column.

**Q: `ESCAPE` with a character outside ASCII, such as `§`, matched nothing. Why?**
A: Before 0.18.8 the escape character was cut down to its last byte, and the first byte was taken for a character of the pattern: `c LIKE 'a§_%' ESCAPE '§'` found no row. Since 0.18.8 any single character escapes, as in SQLite; `ESCAPE ''` and a longer escape are still a parse error.

**Q: Does `ORDER BY` work on a column the SELECT list does not carry?**
A: Yes. `SELECT id FROM t ORDER BY name` sorts by `name`, with `NULLS FIRST` / `NULLS LAST` honored — also next to a window function, on a join, and on a `UNION`. Before 0.18.8 such a key was dropped without a word as soon as the clause wrote `NULLS FIRST` / `NULLS LAST` out (`ORDER BY name NULLS LAST, id` sorted by `id` alone), and with a window function in the query the same statement was an error. A key that names no column at all raises `ColumnNotFound` rather than being ignored, and so does `ORDER BY 5` on a list of four items. A `SELECT` alias can be used inside an expression of `ORDER BY` (`ORDER BY x + 1`).

**Q: How do values of different types order, and what do `MIN` and `MAX` pick over them?**
A: Numbers (and booleans) first, then timestamps and dates, text, blobs, vectors, tensors, spatial values, text documents, and NULLs last on `ASC` (first on `DESC`, as with every other value). `MIN` / `MAX` over a column that holds values of two types follow the same order; before 0.18.8 a value that did not compare with the one held so far was passed over.

**Q: `SELECT SUM(nosuch)` returned 0 and `HAVING nosuch > 1` was accepted. Is that right?**
A: Not any more. Before 0.18.8 a column that does not exist was checked only in the `WHERE` of a single table and in the plain SELECT list; inside an aggregate (`COUNT(nosuch)` counted every row), in `HAVING`, in `ORDER BY`, in the `ON` of a join and in the SELECT list of a window query it was read as NULL — a wrong number, no rows, or NULL, without a word. Since 0.18.8 each of these raises `ColumnNotFound`, as in SQLite and PostgreSQL. A bare name in `GROUP BY` / `HAVING` / `ORDER BY` may still be an output column of the SELECT list (`HAVING c > 1` for `COUNT(*) AS c`); a table qualifier is not checked, `SELECT t.id FROM t AS x` keeps working.

**Q: A query with `STDDEV` or `VARIANCE` aborted the process ("has overflowed its stack").**
A: Before 0.18.8 the two were computed on the positional paths only. Any other shape — `STDDEV(x)` next to a constant (`SELECT region, STDDEV(price), 1 … GROUP BY region`), `STDDEV(x) * 2`, a value column that is not a group key — reached the general aggregate evaluator, which had no rule for them and called itself until the stack ran out. Since 0.18.8 they are evaluated there too, with the same two-pass sample statistics as elsewhere (NULL for fewer than two values). `STDDEV(x, y)` is an error, like any aggregate given the wrong number of arguments (`SUM(x, y)` used to sum `x` alone, `MIN(a, b)` returned the minimum of `a`).

**Q: Where can a window function be written?**
A: Wherever a window function belongs: in the top-level statement, in a derived table, a CTE, a subquery, a branch of `UNION` / `INTERSECT` / `EXCEPT`, in `INSERT … SELECT`, under `EXPLAIN`; inside an expression (`RANK() OVER (…) + 1`, a `CASE`); and in the outer `ORDER BY`. Over `GROUP BY` the window sees the groups: an aggregate is a valid argument or key (`SUM(COUNT(*)) OVER ()`, `RANK() OVER (ORDER BY SUM(x) DESC)` — also when `SUM(x)` is not in the SELECT list), and an `ORDER BY` key may be any expression of the columns (`OVER (ORDER BY x + 1)`, `OVER (ORDER BY -x)`). Before 0.18.8 only the top-level statement with the window function directly in the SELECT list worked: every nested position failed with "Window functions must be evaluated by executor", an aggregate over the groups came out NULL, an expression key ordered by nothing, and the statement's `LIMIT` / `OFFSET` / `ORDER BY` were applied to the groups before the window saw them. `ORDER BY` / `LIMIT` / `OFFSET` of the statement apply after the window. A window key that names no column of the source (`OVER (ORDER BY k)` where `k` is a SELECT alias) is an error, as in SQLite and PostgreSQL; `PARTITION BY` takes column names only.

**Q: `SELECT …, ROW_NUMBER() OVER (…) FROM a JOIN b ON …` failed with "Window query needs FROM table"; `SELECT DISTINCT g, RANK() OVER (PARTITION BY g …)` returned every row; `SELECT id AS a, ROW_NUMBER() OVER (…) … ORDER BY a` named the column `id` and came back unsorted. Why?**
A: All before 0.18.9, on the window path alone. The source of a window could be a table, a CTE or a derived table — a `JOIN` is one now, with the join's rule for column names (`d.name` exact, a bare name that exists on one side only, a bare name that exists on both an error); `DISTINCT` is applied after the window, as on every other path; `PARTITION BY t.g` parses; `NTILE(n)` is there; the alias of a column is its output name, so `ORDER BY a` sorts (with `LIMIT` it used to return the wrong rows); a qualified `ORDER BY` key names the column it spells, not an output column with the same bare name (`ORDER BY d.name` next to `e.name` sorted by the employee's name); and over `GROUP BY` a window argument the SELECT list does not carry is read like a column of a grouped query (`COUNT(e.id) OVER (PARTITION BY d.name)` gave 0 on every row, `SUM` / `MIN` / `MAX` / `LAG` NULL).

**Q: `WHERE x NOT IN (SELECT …)` returned nothing although the subquery was empty, and `WHERE x NOT BETWEEN 5 AND NULL` returned nothing at all. Why?**
A: Both before 0.18.8. `NOT IN` an empty set is true for every row — the set holds no NULL to make it unknown — and was false for every row, also in `COUNT(*)`; `IN` an empty set matched every row. With a NULL bound, `BETWEEN` is unknown whenever the other bound is satisfied (`10 NOT BETWEEN 5 AND NULL` is NULL, `1 NOT BETWEEN 5 AND NULL` is true), and was NULL for every row. Both follow SQL's three-valued logic now. `LIMIT` / `OFFSET` in the subquery of an `IN` are honored as well: before, the set was the subquery's result without them.

**Q: `WHERE id IN (SELECT n.id FROM n WHERE n.g = o.g)` gave the same rows as without `n.g = o.g`; `SELECT o.id, (SELECT MAX(n.v) FROM n WHERE n.g = o.g) FROM o JOIN t ON …` gave one value for every row. Why?**
A: Before 0.18.9. A correlated `IN (SELECT …)` — a documented gap since 0.18.7 — was run once, with the outer column unbound; the inner query then read it as its own column of that name. In the `SELECT` list of a `JOIN` (of a derived table), and under a function such as `COALESCE`, a correlated subquery was run once as well. Both run per outer row now, in `SELECT`, `UPDATE` and `DELETE`; the outer column is also bound inside `BETWEEN`, an `IN` list, `LIKE`, `CASE`, `IS NULL` and the `SELECT` list of the subquery; and an error inside a correlated subquery fails the statement instead of coming out as NULL or as no row. Still not supported: `ORDER BY (SELECT … WHERE inner.k = outer.k)` when no SELECT item carries the expression — give it an alias.

**Q: `HAVING` on a query without `GROUP BY` — allowed?**
A: Only with an aggregate function in the SELECT list: `SELECT COUNT(*) FROM t HAVING COUNT(*) > 10` is one implicit group. `SELECT g FROM t HAVING 1 = 0` raises `HAVING clause on a non-aggregate query`, the SQLite message; before 0.18.8 the clause was ignored and every row came back (`SELECT DISTINCT x FROM t HAVING COUNT(*) > 0` came back with the integers turned into tiny floats). An aggregate in `WHERE` or in the `ON` of a join is an error too (`misuse of aggregate function SUM()`); before, `WHERE SUM(x) > 0` returned no row.

**Q: A column of a grouped query is called `expr_2` where it used to be called `1`. Why?**
A: An item of the SELECT list that has no alias and is neither a column nor an aggregate is named `expr_<position>` on every path since 0.18.8 (`SELECT g, SUM(x), 1 FROM t GROUP BY g` → `g`, `SUM(x)`, `expr_2`). Before, the grouped and aggregate paths named such an item by its SQL text (`1`, `x + 1`, `UPPER(g)`) while every other path used the position — and a compound aggregate next to one of them (`SELECT SUM(x) + 1, 1 FROM t`) failed with `Column not found: expr_0`. An expression that is itself one of the `GROUP BY` keys keeps its SQL text, as before (`SELECT id % 3, COUNT(*) FROM t GROUP BY id % 3` → `id % 3`); a compound aggregate next to such a key failed the same way (`SELECT g, SUM(x) + 1, x % 2 FROM t GROUP BY g, x % 2` → `Column not found: expr_1`) and works now. Give the item an alias when a program reads the result by column name. A window function without an alias is named by its SQL text, `OVER (…)` included (`ROW_NUMBER() OVER (ORDER BY x DESC)`); before, the `OVER (` was missing and operators were printed as `Add`, `UnaryOp { … }`.

**Q: `FROM t JOIN t c ON c.k = t.k` gave rows of NULLs, or nothing; `ON a.k = a.k` gave the rows of an equi-join. Why?**
A: Both before 0.18.8. A table joined with itself under an alias had every `t.<column>` of the statement rewritten to `c.<column>`: `ON c.id = t.id` compared `c.id` with itself, the `LEFT JOIN` above answered with NULLs and `COUNT(*)` with 0, and a third table joined to `t` found no row. A condition that names one side only (`a.k = a.k`, `c.v = c.v` on a `RIGHT JOIN`) was taken for an equi-join of the two sides; it is true whenever `a.k` is not NULL — every pair of rows with a non-NULL `a.k`, where `a.k = c.k` keeps only the pairs that share a value.

**Q: `orders JOIN customers ON orders.customer_id = customers.id` returned no row — the customers' primary key is `TEXT`. Why?**
A: Before 0.18.8 the two-table fast path resolved the join value as an integer key and dropped every other value, and the hash keys of the other join paths knew integers, floats, text and booleans only. A join on a `TEXT` primary key, or on a `TIMESTAMP`, `DATE` or `BLOB` column, answered with no row — NULL on every row for a `LEFT JOIN`, nothing for a three-table chain, no group for a `GROUP BY` over it. Since 0.18.8 a value of every column type is a join key; a `DATE` column joined with a `TIMESTAMP` column compares by the day of the timestamp, as in `WHERE`.

**Q: Is `… JOIN u ON u.t_id = t.id` slower than `… JOIN u ON t.id = u.t_id`?**
A: Not any more. Before 0.18.8 the two-table fast path read the pair in the order it is written as the order of the two sides: the second form, with the right table's column first, found no `t_id` in `t` and declined into the general path (215 ms against 20 ms for a 100K × 100K join). The same happened to every join without an `ORDER BY` (a self-join on `id`: 347 ms against 20 ms; on a non-key column: 2.2 s against 0.27 s), to aggregates over a self-join under two aliases (`SELECT COUNT(*) FROM t a JOIN t b ON b.id = a.id`: 330 ms against 25 ms), and to an `ORDER BY` ordinal over a joined aggregate. `EXPLAIN` shows the difference: the general path has a `hash join` step.

**Q: `flags f JOIN codes c ON f.flag = c.n` returned nothing (`f.flag` is `BOOLEAN`, `c.n` is `INT`), and so did `… ON a.f = b.g` where some rows hold `-0.0`. Why?**
A: Both before 0.18.8. A join pairs rows by a hash key, and each join path built its keys by rules of its own instead of the rule of `=`: a boolean was a key of its own kind, so it never met the `1` or `0` it equals; the two-table path keyed a float by its bit pattern, so `-0.0` never met `0.0`; an integer above 2^53 never met the float it exactly is (`9007199254740994` and `9007199254740994.0`). The same comparison in a `WHERE` was right (`WHERE f.flag = c.n`), and one path could disagree with another about the same statement — a `LEFT JOIN` found the `-0.0` rows its inner join missed. A `TEXT` column joined with a `TIMESTAMP` column never matched either, although `WHERE ts = '2024-01-02'` reads the text as a timestamp. Since 0.18.8 one key function serves every join path and follows `=`; a `DATE` column still does not join an `INT` column (`d = n` is false).

**Q: `c JOIN p ON c.cid = p.id` misses rows of a large table whose primary key is filled by the application. Why?**
A: Before 0.18.8 the two-table fast path resolved the join value in the primary-key cache of such a table — bounded to the last `pk_lookup_capacity` keys (5000 by default) — and took a miss for "no such row": with 32768 rows in `p`, only the rows from id 27769 on were found, and `… WHERE c.cid < 10` returned nothing. A key with more than 32 bits was matched by its low 32 bits (`c.cid = 4294967306` joined the row with the primary key 10). Since 0.18.8 the join reads each row under its key, whatever the size of the table, and counts a row only when its key column says it is the row of that key.

**Q: `… JOIN b ON a.k = b.k AND a.v > b.v` took seconds. Is an `ON` with more than the equality supported?**
A: It is. Before 0.18.8 no fast path took an `ON` that is an equality and other conditions naming both sides, unless every other conjunct was a `column op literal` of one side; the statement went through a nested loop that paired every row of one table with every row of the other — 12 seconds for two 4096-row tables, and more than four minutes for two 32768-row tables. Since 0.18.8 the equality picks the pairs and the rest of the condition is evaluated on each of them: the first statement takes 35 ms, and a `LEFT JOIN` of the same tables 0.24 s (it has no positional path yet); two 32768-row tables with 512 candidate rows per row take 2.3 s and 17 s.

**Q: `a LEFT JOIN b ON a.k = b.k` took eight times as long as `a JOIN b ON a.k = b.k`. Why?**
A: Before 0.18.9 only `INNER JOIN` had the two-table fast path that works on plain rows; `LEFT` / `RIGHT JOIN` always took the general path, which builds a row map per row of both tables and one per joined row. They take the fast path now (an equi-join of two tables, with a `WHERE`, `ORDER BY`, `LIMIT`, expressions): 32768 × 32768 rows went from 90–100 ms to 10–15 ms on one machine, the same as the inner join.

**Q: I dropped a column with `ALTER TABLE t DROP COLUMN f`. Why did a JOIN still return it — and did `DELETE … WHERE f > 1` use it?**
A: Before 0.18.9 a dropped column was refused in one place only: the SELECT list of a single-table statement. `SELECT * FROM t` left it out, but `WHERE f > 1`, `COUNT(f)` and `ORDER BY f` read the values the column held before the drop, `DELETE FROM t WHERE f > 1` deleted rows by them, and every join path listed the column in `SELECT *` (`id, g, s, f, b, …`) and answered `SELECT t.f`, `WHERE t.f > 1`, `ORDER BY t.f` and `GROUP BY t.f` with those values. Since 0.18.9 a dropped column is a column that does not exist, everywhere: naming it is `Column not found`, and `SELECT *` over a join leaves it out. The rows themselves were never touched — a dropped column is a logical delete.

**Q: `… FROM c JOIN p ON c.cid = p.id WHERE p.g = 1 AND EXISTS (SELECT 1 FROM p)` returned fewer rows than the same statement without `EXISTS`, and with three tables it returned nothing. Why?**
A: Both before 0.18.9. A subquery in the WHERE takes a join to the general path, which reads each row's columns by position from the schema of the joined row — and the right table's columns carried the positions of their own table there, the same numbers as the left table's columns: `p.g` was read as `c.g`, `p.v` as `c.w`, `p.id IS NOT NULL` as `c.cid IS NOT NULL` (the padded rows of a `LEFT JOIN` came through), and a correlated subquery in the SELECT list was given `c.g` for `p.g`. A join of three tables — or two with a `GROUP BY` — with a subquery in its WHERE took a path that reads the WHERE without running subqueries, and took the failure for "no row". Since 0.18.9 each column is the one of the table it names, on every path.

**Q: `SELECT c.cid, p.v FROM c JOIN p ON c.cid = p.id WHERE c.cid BETWEEN 1 AND 2000` looked up every row of `c`. Does a join read both tables whole?**
A: Before 0.18.9 the two-table join applied a WHERE condition before joining only when it was `alias.column op literal`; an `IN`, a `BETWEEN`, an `OR`, a negation, a function or a bare column name was read after the join — on the primary-key route every row of the left table was looked up by key before it was seen (32768 lookups for 2000 rows), and both tables were decoded in full, a `VECTOR` or long `TEXT` column included, for a statement that selected two columns. Since 0.18.9 every condition of the WHERE that names one table's columns alone is applied to that table's rows first, and only the columns the statement names are decoded. On the side a `LEFT` / `RIGHT JOIN` pads with NULLs a condition is taken before the join only when it is not TRUE on NULLs, so `WHERE p.id IS NULL` still finds the rows without a match.

**Q: `INSERT INTO t SELECT id, ts FROM events` wrote 0 into an `INT` column. Why?**
A: Before 0.18.8 a `TIMESTAMP` value was accepted for an `INT` column and the integer encoder, which has no arm for a timestamp, wrote 0. Since 0.18.8 it stores the microseconds — the number a timestamp compares equal to (`WHERE v = ts`).

## Data Types

**Q: How do I insert a timestamp?**
A: Use `Value::Timestamp(Timestamp::from_secs(...))` or an integer epoch value in SQL. Internally, all values are normalized to microseconds.

**Q: What type should I use for coordinates?**
A: A `GEOMETRY` column holding 3D points (`Value::Spatial(Box::new(Geometry::Point3D(…)))`), with `CREATE SPATIAL INDEX name ON table (column)`. The spatial index is an i-Octree for 3D points; a `VECTOR` column is rejected with "requires SPATIAL column".

## Persistence

**Q: What is the difference between flush and checkpoint?**
A: `db.flush()` writes the rows that are still in the write buffer out to the tables' files. `CHECKPOINT` does that for the whole database, lets the old WAL files go, and merges the tail segments of each table (see "What a checkpoint rewrites" in [Transactions](./05-transactions.md)).

**Q: Does a checkpoint rewrite the whole table?**
A: No. A checkpoint merges only the segments written since the last merge; the bulk of a large table stays as it is, so the cost of a checkpoint after a small write does not grow with the size of the table. Superseded row versions and delete tombstones in that bulk are reclaimed when the newer segments grow to half its size, or by `VACUUM` (which rewrites each table into one segment). Queries do not rewrite the table either, and `close()` does what a checkpoint does. Before 0.18.7 a checkpoint, `close()` and many kinds of query rewrote every segment of the table. See "What a checkpoint rewrites" in [Transactions](./05-transactions.md).

**Q: Does a checkpoint or `close()` rewrite my indexes?**
A: Only the ones written to since their last full write; a checkpoint with nothing to flush does not touch an index file, and neither does `close()`. Opening the database uses each column index file as it is when it agrees with the table — its entry count against the table's number of values — and rebuilds it otherwise. Before 0.18.7 every `open()` rebuilt every column index and every `close()` wrote each of them again. See "What happens to an index at open" in [Transactions](./05-transactions.md).

**Q: `VACUUM` failed with "the merge was stopped and the old segments were kept — … cannot be read". Is my data lost?**
A: Not by that statement. A merge copies every value of the old segments into the new one; this one stopped at the first value it could not read, before writing anything. The old segments are as they were and the table keeps answering queries. The damaged column is whatever its file still holds: a value that cannot be read comes back as `NULL`, and `MATCH` or a spatial nearest-neighbour query on that column returns an error. Restore the segment files from a backup. Until then every `VACUUM` returns the same error, `ALTER TABLE … ADD COLUMN` fails, and checkpoints log a warning and leave the table as it is (see "A value that cannot be read" in [Transactions](./05-transactions.md#a-value-that-cannot-be-read)). Before 0.18.7 the merge wrote `NULL` over every value it could not read and then retired the old segments — the column was lost for good, and `VACUUM` reported success.

**Q: `doctor` reports `table.<name>.segments` as `FAIL`: a segment file cannot be opened. What happens to the table, and what do I do?**
A: The file is left as it is and its rows are not loaded; everything else in the table is readable. While the file exists the table takes no new rows — `INSERT` / `UPDATE` / `DELETE`, `CREATE INDEX` of every kind, `ALTER TABLE … ADD COLUMN` and `VACUUM` fail with `segment … cannot be opened` — because a primary key that lives in that file would be accepted again and, once the file is back, the new row would take the old one's place. A write that is refused leaves nothing behind, not in the WAL. Close the database and put the file back from a backup to get its rows and the writes back. To give the rows up: close the database, delete the file, open it and run `ALTER TABLE t FORGET MISSING SEGMENTS`. See "A segment file that cannot be opened" in [Transactions](./05-transactions.md).

**Q: `doctor` reports `table.<name>.segments` as `FAIL`: a segment file is in the manifest but missing. What do I do?**
A: Put the file back — a good copy of that same file — and reopen the database: its rows are back and nothing else changed. Until then the table takes no new rows, for the same reason as above, and a shared read-only open refuses the database. If the file is gone for good, run `ALTER TABLE t FORGET MISSING SEGMENTS` (v0.18.8; in Rust `db.forget_missing_segments("t")`): those rows are no longer the table's, the report is clean again and the table takes writes. Do not put such a file back afterwards; one that turns up anyway is reported as `table.<t>.given_up` and never read — remove it. Before 0.18.8 there was no way to settle this: the report failed on every `open()` for good. See "A segment file that is missing" in [Transactions](./05-transactions.md).

**Q: A flipped bit in a segment file — how would I know?**
A: Since 0.18.8 every segment file carries a checksum per 4 KiB block, and a read checks each block the first time it reaches it: a bad block makes the values it covers unreadable (`NULL` to a `SELECT`) instead of another value, the segment is reported as damaged from then on (`table.<name>.segments`, FAIL), and the table takes no new rows until a good copy of the file is put back. A file up to 8 MiB is checked whole when it is opened. `motedb-cli doctor <path> --verify-segments` (or `db.doctor_with_options`) reads every block of every file, so a bad block nobody has read yet is found as well. Files written before 0.18.8 carry no checksums and are read unchecked; `table.<t>.checksums` names them. Before 0.18.8 such a byte was read as another value with no error. See "Checksums" in [Transactions](./05-transactions.md#checksums).

**Q: `MATCH` on my `ngram` text index returned nothing after a reopen.**
A: Before 0.18.8 the tokenizer was not stored with the index: after a reopen the index was loaded with the default tokenizer whatever it had been built with, so the query was cut one way and the postings another. Since 0.18.8 each index keeps the tokenizer it was created with. An index created by 0.18.7 or earlier has no record of it — drop it and create it again with `USING TOKENIZER`. See [Text Index](./09-text-index.md#tokenizer-configuration).

**Q: Can I disable WAL?**
A: No — there is no switch for it; every write goes to `<database>/wal`. What you can choose is when it is synced, with `wal_config.durability_level`: `GroupCommit` (the default) fsyncs before a write is acknowledged, `Periodic` every `interval_ms`, and `NoSync` never fsyncs — benchmarks only.

**Q: `open_with_config` fails with "the write-ahead log holds partition files up to partition 3, beyond num_partitions = 2".**
A: The database is being opened with fewer write partitions than it was written with, and no checkpoint has cut the log since. Before 0.18.8 that open went through and never replayed the files beyond the setting: after a crash the rows they held were gone, without an error. Since 0.18.8 the open is refused and the message names the smallest setting that opens the database — open it with that and `close()` it, then use the lower setting. It comes up when presets change on one database: the default has 4 partitions, `for_robotics()` 2, `for_edge()` 1.

**Q: `query_timestamp_range` returned ids of rows I gave up with `FORGET MISSING SEGMENTS` / of a table I dropped.**
A: Before 0.18.8 the timestamp index kept those entries for good, and after a reopen — when the row ids were handed out again — it answered with the new rows. Since 0.18.8 `DROP TABLE` takes the table's entries out, and `FORGET MISSING SEGMENTS` takes out the entries of the rows it gave up once no table has a segment that cannot be read; run it on every such table. On an earlier release, check every id the call returns with `get_row` before using it.

**Q: My table has a `TEXT` / `TIMESTAMP` primary key and two rows with the same key — or its second `INSERT` was refused as a duplicate of the first.**
A: Before 0.18.8 a table whose primary key is not an `INT` column checked the key against an in-memory cache only, which every reopen emptied: a duplicate went in after a reopen, and `INSERT OR IGNORE` inserted instead of ignoring. A `TIMESTAMP` or `DATE` key could not even be told apart in that cache, so the second row of such a table was refused. Since 0.18.8 the table has a column index on the key column (built at `open()` for tables made earlier) and every write asks it. Duplicates that went in before are listed by `db.doctor_with_options(&DoctorOptions { verify_segment_files: true })` as `table.<t>.keys`; copy them out, delete the extras and insert them again.

**Q: After the process was killed, `query_timestamp_range` returned the id of a row I had deleted. Was the row back?**
A: No. The table was right — the log was replayed — but before 0.18.8 the replay handed the timestamp index the key under which the log names a deleted row instead of the row id, so the entry of that row was never taken out of the index. 0.18.8 takes it out at replay, including from logs written by earlier releases. An entry an earlier release already left in the index file stays until the index is built again; read the rows with `get_row`, which returns `None` for an id without a row.


## Debugging

**Q: How can I verify that an index is being used?**
A: `SHOW INDEXES FROM <table>` lists the indexes. `EXPLAIN SELECT …` replays the statement on the row-by-row path and reports what that path does; `execute()` streams the statement and may answer it from an index without `EXPLAIN` showing it. To tell which one answered a query, time it with and without the index ([Column Index](./07-column-index.md)).

**Q: How can I check a database for damage?**
A: `db.doctor()` returns one report — PASS / WARN / FAIL per check, `motedb-cli doctor <path>` prints it. It names segment files that could not be opened, are damaged or are missing (`table.<name>.segments`, FAIL), files written before 0.18.8 that carry no checksums (`table.<name>.checksums`, WARN), values an index could not be built from (`index.build_errors`), an index that is behind its table, a write buffer left unflushed and a column cache near its budget. A bad block inside a segment is listed once a read has reached it; `motedb-cli doctor <path> --verify-segments` reads every block of every file to find the rest. A value inside a file written before 0.18.8 that cannot be read is not listed: it reads as `NULL`, and `VACUUM` reports it when it reaches it.

**Q: How can I check current memory and index status?**
A: `db.vector_index_stats(name)` returns the number of vectors, the dimension, the cache hit rate and the memory and disk usage of a vector index; `db.transaction_stats()` returns the transaction counters. There is no statistics call for spatial, full-text or column indexes.

## Deployment

**Q: What is the recommended deployment approach?**
A: For single-machine setups, embed MoteDB directly in your application. For HA requirements, use an upper-layer replication framework. Memory <10MB is sufficient to start; organize disk by table directories.

**Q: How do I back up?**
A: Quiesce the application -> `db.flush()?` -> copy the entire `.mote` directory + `manifest` + `wal/`.

---

If your question is not covered here, please open an issue with reproduction steps or refer to the `examples/` directory.
