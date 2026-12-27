/// Abstract Syntax Tree for SQL statements
use crate::types::Value;

/// Top-level SQL statement
#[allow(clippy::large_enum_variant)]
#[derive(serde::Serialize, serde::Deserialize, Debug, Clone)]
pub enum Statement {
    Select {
        stmt: SelectStmt,
        /// WITH clause common table expressions (empty if no WITH).
        /// Visible to `stmt` (including all UNION branches when `stmt` is the
        /// left side of a top-level SetOp assembled by the parser).
        ctes: Vec<CteDef>,
        /// WITH **RECURSIVE** marker. Required for CTE bodies that reference
        /// their own name (self-reference without the marker is an error,
        /// matching SQLite).
        with_recursive: bool,
    },
    /// UNION / UNION ALL / INTERSECT / EXCEPT
    SetOp {
        /// Left operand — either a SelectStmt or a nested SetOp (for chaining).
        left: Box<Statement>,
        /// Right operand — either a SelectStmt or a nested SetOp (e.g. an
        /// INTERSECT chain, which binds tighter than UNION/EXCEPT).
        right: Box<Statement>,
        op: SetOp,
        all: bool,
        /// WITH clause CTEs — visible to both `left` and `right`.
        ctes: Vec<CteDef>,
        /// WITH RECURSIVE marker (see [`Statement::Select`]).
        with_recursive: bool,
        /// Trailing ORDER BY / LIMIT / OFFSET that apply to the entire set
        /// result (only on the outermost SetOp). Per SQL standard these clauses
        /// belong to the whole query, not to the rightmost SELECT.
        order_by: Option<Vec<OrderByExpr>>,
        limit: Option<usize>,
        offset: Option<usize>,
    },
    Insert(InsertStmt),
    /// EXPLAIN <statement> — return the query plan instead of executing.
    /// v1 supports SELECT; the plan reports scan strategy and row estimates.
    Explain(Box<Statement>),
    Update(UpdateStmt),
    Delete(DeleteStmt),
    CreateTable(CreateTableStmt),
    /// 🔖 B5（0.18）: CREATE CONTINUOUS VIEW cv AS SELECT ...（时序连续
    /// 聚合。v1 = 惰性刷新: 查询 cv 时全量重算视图体并注册为物化 CTE，
    /// 外层投影/聚合/排序正常求值; 定义存系统表 `_mote_continuous_views`，
    /// watermark 记录上次刷新时点。桶级增量顺延 0.19）。
    CreateContinuousView {
        name: String,
        select: Box<SelectStmt>,
    },
    CreateIndex(CreateIndexStmt),
    DropTable(DropTableStmt),
    DropIndex(DropIndexStmt),
    AlterTable(AlterTableStmt),
    ShowTables,
    /// 🔖 SHOW INDEXES [FROM table] — index catalog as rows.
    ShowIndexes {
        table: Option<String>,
    },
    DescribeTable(String), // table name
    BeginTransaction,
    CommitTransaction,
    /// 🔖 COMMIT DATASET 'name' [NOTE '…'] — pin current segments as a
    /// named snapshot.
    CommitDataset {
        name: String,
        note: String,
    },
    /// 🔖 DROP DATASET 'name' — release a snapshot pin.
    DropDataset {
        name: String,
        if_exists: bool,
    },
    /// 🔖 EXPORT DATASET 'name' TO 'path' — materialize into a fresh DB.
    ExportDataset {
        name: String,
        path: String,
    },
    /// 🔖 EXPORT DB TO 'path' [COMPRESSED] — single-file MOTESNAP snapshot.
    ExportDb {
        path: String,
        compressed: bool,
    },
    /// 🔖 EXPORT TABLE t TO 'path.parquet' — parquet dump via Arrow.
    ExportTable {
        table: String,
        path: String,
    },
    /// 🔖 EXPORT LEROBOT t TO 'dir' [FPS n] [TASKS col] — LeRobot v3 dataset.
    ExportLerobot {
        table: String,
        path: String,
        fps: Option<u32>,
        task_column: Option<String>,
    },
    /// 🔖 IMPORT PARQUET 'path' INTO t — batch-load parquet columns by name.
    ImportParquet {
        path: String,
        table: String,
    },
    RollbackTransaction,
    /// SAVEPOINT name
    Savepoint(String),
    /// ROLLBACK TO [SAVEPOINT] name
    RollbackToSavepoint(String),
    /// RELEASE [SAVEPOINT] name
    ReleaseSavepoint(String),
}

/// Common Table Expression definition (`WITH name [(cols)] AS ( SELECT ... )`).
///
/// The body is a `Statement` — a plain SELECT or a UNION/UNION ALL chain
/// (v1 stored only a SelectStmt, so even non-recursive `WITH x AS (a UNION
/// b)` failed to parse). A body that references the CTE's own name is a
/// recursive CTE: the statement must carry `with_recursive` (WITH RECURSIVE)
/// and is evaluated by fixed-point iteration in the executor.
#[derive(serde::Serialize, serde::Deserialize, Debug, Clone)]
pub struct CteDef {
    pub name: String,
    /// Optional explicit column aliases: `WITH x(a, b) AS (...)`.
    /// When present, overrides the body's projected column names.
    pub columns: Option<Vec<String>>,
    pub body: Statement,
}

/// Set operations for combining query results.
#[derive(serde::Serialize, serde::Deserialize, Debug, Clone, PartialEq)]
pub enum SetOp {
    Union,
    Intersect,
    Except,
}

/// SELECT statement
#[derive(serde::Serialize, serde::Deserialize, Debug, Clone)]
pub struct SelectStmt {
    pub distinct: bool, // SELECT DISTINCT
    pub columns: Vec<SelectColumn>,
    pub from: Option<TableRef>, // Optional FROM clause (for SELECT without tables)
    pub where_clause: Option<Expr>,
    pub group_by: Option<Vec<String>>, // GROUP BY column_list
    pub having: Option<Expr>,          // HAVING condition
    pub order_by: Option<Vec<OrderByExpr>>,
    pub limit: Option<usize>,
    pub offset: Option<usize>,
    /// 🔑 J4: 1-based parameter index for `LIMIT ?` — resolved from bound
    /// params in substitute_params_stmt (the prepared-statement gate looks
    /// at these too). None for literal/absent LIMIT.
    pub limit_param: Option<usize>,
    pub offset_param: Option<usize>,
    pub latest_by: Option<Vec<String>>, // LATEST BY column_list
}

/// Table reference in FROM clause (supports JOINs and subqueries)
#[derive(serde::Serialize, serde::Deserialize, Debug, Clone)]
pub enum TableRef {
    /// Single table: table_name [AS alias]
    Table { name: String, alias: Option<String> },
    /// JOIN: left_table JOIN_TYPE right_table ON condition
    Join {
        left: Box<TableRef>,
        right: Box<TableRef>,
        join_type: JoinType,
        on_condition: Expr,
    },
    /// Subquery in FROM: (SELECT ...) AS alias
    ///
    /// Example: FROM (SELECT id, name FROM users WHERE age > 18) AS adults
    Subquery {
        /// v2: holds any query `Statement` — a plain SELECT or a UNION /
        /// UNION ALL chain (CTE bodies with set operators are inlined here).
        query: Box<Statement>,
        alias: String, // Alias is required for subqueries in FROM
    },
    /// Table function in FROM: `RRF((SELECT …), (SELECT …)[, k = n]…)`.
    /// Currently the only supported function is `rrf` (Reciprocal Rank
    /// Fusion over 2..=4 ranked single-column subqueries).
    TableFn { name: String, args: Vec<TableFnArg> },
}

/// One argument of a FROM table function.
#[derive(serde::Serialize, serde::Deserialize, Debug, Clone)]
pub enum TableFnArg {
    /// Parenthesized subquery (a ranked candidate list).
    Subquery(Box<Statement>),
    /// Bare identifier — a table name (EPISODES(teleop)).
    Table(String),
    /// `name = literal` parameter (RRF: k, rrk, w1..w4 — numeric).
    Named(String, Value),
}

/// JOIN types
#[derive(serde::Serialize, serde::Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
pub enum JoinType {
    Inner,
    Left,
    Right,
    Full,
    /// 🔖 ASOF JOIN — for each left row, the latest right row whose ts is
    /// ≤ the left ts (per equality key). ON must be `key = key AND
    /// right_ts <= left_ts`.
    AsOf,
    /// 🔖 LEFT ASOF JOIN — unmatched left rows are kept with NULL right side.
    LeftAsOf,
}

#[derive(serde::Serialize, serde::Deserialize, Debug, Clone)]
pub enum SelectColumn {
    Star, // *
    /// `tbl.*` — every column of that table or alias. Expanded to plain
    /// `Column` items before execution (`QueryExecutor::expand_stars`), the
    /// same as a `*` that shares the SELECT list with other items.
    QualifiedStar(String), // tbl.*
    Column(String), // column_name
    ColumnWithAlias(String, String), // column_name AS alias
    Expr(Expr, Option<String>), // expression [AS alias]
}

#[derive(serde::Serialize, serde::Deserialize, Debug, Clone)]
pub struct OrderByExpr {
    pub expr: Expr,
    pub asc: bool, // true = ASC, false = DESC
    /// `NULLS FIRST` / `NULLS LAST`. `None` = dialect default (the engine's
    /// SQLite-like convention: NULLs sort FIRST ascending, LAST descending).
    pub nulls_first: Option<bool>,
}

/// INSERT statement
#[derive(serde::Serialize, serde::Deserialize, Debug, Clone)]
pub struct InsertStmt {
    pub table: String,
    pub columns: Option<Vec<String>>, // None means all columns
    pub values: Vec<Vec<Expr>>,       // Multiple rows
    /// `INSERT INTO t ... SELECT ...`: 数据源为子查询 (与 values 互斥)。
    /// 执行时先物化 SELECT 行, 再按 columns (或 schema 序) 走同一插入管线。
    pub select: Option<Box<SelectStmt>>,
    /// Upsert clause: `ON CONFLICT ...` / `INSERT OR IGNORE` / `INSERT OR REPLACE`
    pub on_conflict: Option<OnConflict>,
}

/// ON CONFLICT clause for INSERT (upsert)
#[derive(serde::Serialize, serde::Deserialize, Debug, Clone)]
pub struct OnConflict {
    /// Explicit conflict target: `ON CONFLICT (col, ...)`. `None` for the
    /// targetless forms (`INSERT OR ...` / bare `ON CONFLICT DO ...`).
    /// Only the table's single primary key is a valid target today — other
    /// columns are rejected with a clear error (no secondary unique indexes).
    pub target: Option<Vec<String>>,
    pub action: ConflictAction,
}

#[derive(serde::Serialize, serde::Deserialize, Debug, Clone)]
pub enum ConflictAction {
    /// `INSERT OR IGNORE` — skip rows whose primary key already exists
    Ignore,
    /// `INSERT OR REPLACE` — delete the existing row, then insert the new one
    Replace,
    /// `ON CONFLICT DO NOTHING` — same runtime behavior as Ignore
    DoNothing,
    /// `ON CONFLICT DO UPDATE SET col = expr, ...`
    /// In `expr`, an unqualified column refers to the existing row and
    /// `excluded.col` refers to the proposed (new) row.
    DoUpdate { assignments: Vec<(String, Expr)> },
}

/// UPDATE statement
#[derive(serde::Serialize, serde::Deserialize, Debug, Clone)]
pub struct UpdateStmt {
    pub table: String,
    pub assignments: Vec<(String, Expr)>, // column = expr
    pub where_clause: Option<Expr>,
}

/// DELETE statement
#[derive(serde::Serialize, serde::Deserialize, Debug, Clone)]
pub struct DeleteStmt {
    pub table: String,
    pub where_clause: Option<Expr>,
}

/// CREATE TABLE statement
#[derive(serde::Serialize, serde::Deserialize, Debug, Clone)]
pub struct CreateTableStmt {
    pub table: String,
    pub columns: Vec<ColumnDef>,
    /// Table type: Standard or TimeSeries
    pub table_type: crate::types::TableType,
    /// Designated timestamp column for TimeSeries tables
    pub timeseries_column: Option<String>,
    /// TTL retention policy
    pub ttl: Option<crate::types::TTLDuration>,
    /// 🆕 `CREATE TABLE IF NOT EXISTS` — if true, silently no-op when the
    /// table already exists instead of erroring.
    pub if_not_exists: bool,
    /// 🔖 `EPISODE BY (key_col, ts_col) GAP d` — episode-segmented table.
    pub episode: Option<EpisodeCfg>,
}

/// Episode segmentation config: rows sharing `key_col` form episodes split
/// whenever consecutive `ts_col` values gap more than `gap_micros`.
#[derive(serde::Serialize, serde::Deserialize, Debug, Clone)]
pub struct EpisodeCfg {
    pub key_col: String,
    pub ts_col: String,
    pub gap_micros: i64,
}

#[derive(serde::Serialize, serde::Deserialize, Debug, Clone)]
pub struct ColumnDef {
    pub name: String,
    pub data_type: DataType,
    pub nullable: bool,
    pub primary_key: bool,
    /// 🚀 AUTO_INCREMENT flag
    pub auto_increment: bool,
    /// 🚀 Phase 5: AUTO_INCREMENT starting value (e.g., AUTO_INCREMENT = 100)
    pub auto_increment_start: Option<i64>,
    /// DEFAULT value for the column (CREATE TABLE / ALTER TABLE).
    pub default_value: Option<crate::types::Value>,
}

#[derive(serde::Serialize, serde::Deserialize, Debug, Clone, PartialEq)]
pub enum DataType {
    Integer,
    /// 🚀 Phase 4: BIGINT for 64-bit integers (supports up to i64::MAX)
    BigInt,
    Float,
    Text,
    Boolean,
    Timestamp,
    Vector(Option<usize>), // Vector dimension
    Geometry,
    /// Binary large object — raw bytes (X'0aff' literals, sensor payloads).
    Blob,
    /// DATE — calendar days ('2026-10-22' literals coerced on insert).
    Date,
}

/// CREATE INDEX statement
#[derive(serde::Serialize, serde::Deserialize, Debug, Clone)]
pub struct CreateIndexStmt {
    pub index_name: String,
    /// `CREATE INDEX IF NOT EXISTS …` — a no-op (with a notice) when the
    /// index already exists instead of an error. Idempotent migrations.
    pub if_not_exists: bool,
    pub table: String,
    pub column: String,
    pub index_type: IndexType,
    /// Distance metric for vector indexes ("l2" or "cosine")
    pub metric: Option<String>,
    /// Text-index tokenizer: None = default whitespace, Some((name, param))
    /// e.g. ("ngram", Some(2)) — `USING TOKENIZER ngram(2)`.
    pub tokenizer: Option<(String, Option<usize>)>,
    /// 🔖 Vector-index build/query knobs from `WITH (max_degree=…,
    /// build_search_list=…, search_list=…)` — (key, value) pairs, applied
    /// by create_vector_index onto VamanaConfig. Empty = defaults.
    pub vector_opts: Vec<(String, f64)>,
}

#[derive(serde::Serialize, serde::Deserialize, Debug, Clone)]
pub enum IndexType {
    BTree,
    Column, // 🆕 Column value index (same as BTree but explicit name)
    Text,
    Vector,
    Octree, // i-Octree for 3D point cloud (embodied intelligence)
    Timestamp,
}

/// DROP TABLE statement
#[derive(serde::Serialize, serde::Deserialize, Debug, Clone)]
pub struct DropTableStmt {
    pub table: String,
    pub if_exists: bool,
}

/// DROP INDEX statement
#[derive(serde::Serialize, serde::Deserialize, Debug, Clone)]
pub struct DropIndexStmt {
    pub index_name: String,
}

/// 🆕 ALTER TABLE statement
#[derive(serde::Serialize, serde::Deserialize, Debug, Clone)]
pub struct AlterTableStmt {
    pub table: String,
    pub action: AlterTableAction,
}

/// 🆕 ALTER TABLE actions
#[derive(serde::Serialize, serde::Deserialize, Debug, Clone)]
pub enum AlterTableAction {
    /// ALTER TABLE table_name AUTO_INCREMENT = value
    SetAutoIncrement(i64),
    /// ALTER TABLE table_name ADD COLUMN name type [DEFAULT value] [NOT NULL]
    AddColumn {
        name: String,
        data_type: super::ast::DataType,
        default_value: Option<crate::types::Value>,
        nullable: bool,
    },
    /// 🔖 B2（0.18）: ALTER TABLE t DROP COLUMN name —— 逻辑删除（物理
    /// 宽度不变，段按位置存列; 该位置续写 NULL 占位），物理回收留给
    /// 未来的 vacuum 变体。
    DropColumn { name: String },
    /// 🔖 B2（0.18）: ALTER TABLE t RENAME COLUMN a TO b —— 纯 schema 层
    /// （列按位置存储）; 有索引的列 v1 直接拒绝（索引命名 table_col 联动
    /// 单独处理）。
    RenameColumn { old_name: String, new_name: String },
    /// 🔴 0.18.8: ALTER TABLE t FORGET MISSING SEGMENTS —— 清单里有、文件不在的段从此
    /// 算丢了: 只写清单, 不动任何文件, 表上的索引按剩下的行重建。
    ForgetMissingSegments,
}

/// Expression
#[derive(serde::Serialize, serde::Deserialize, Debug, Clone)]
pub enum Expr {
    /// Column reference
    Column(String),

    /// Literal value
    Literal(Value),

    /// Bind variable (? or ?1, ?2, ...)
    Parameter(usize),

    /// Binary operation
    BinaryOp {
        left: Box<Expr>,
        op: BinaryOperator,
        right: Box<Expr>,
    },

    /// Unary operation
    UnaryOp { op: UnaryOperator, expr: Box<Expr> },

    /// Function call
    FunctionCall {
        name: String,
        args: Vec<Expr>,
        distinct: bool, // For COUNT(DISTINCT column)
    },

    /// 🆕 Window function call
    ///
    /// Syntax: function_name(args) OVER ([PARTITION BY ...] [ORDER BY ...])
    ///
    /// Examples:
    /// - ROW_NUMBER() OVER (ORDER BY id)
    /// - RANK() OVER (PARTITION BY category ORDER BY score DESC)
    /// - LAG(price, 1) OVER (PARTITION BY product_id ORDER BY date)
    WindowFunction {
        func: WindowFunc,
        partition_by: Option<Vec<String>>,  // PARTITION BY columns
        order_by: Option<Vec<OrderByExpr>>, // ORDER BY in window
        /// Explicit frame: `ROWS/RANGE BETWEEN b1 AND b2` (or single-bound
        /// shorthand). None ⇒ SQL default frame (RANGE UNBOUNDED PRECEDING TO
        /// CURRENT ROW when ORDER BY present, whole partition otherwise).
        frame: Option<Box<WindowFrame>>,
    },

    /// IN expression: column IN (val1, val2, ...) or column IN (SELECT ...)
    ///
    /// Examples:
    /// - WHERE id IN (1, 2, 3)  -> list contains literal expressions
    /// - WHERE id IN (SELECT user_id FROM orders)  -> list contains a single Subquery expression
    In {
        expr: Box<Expr>,
        list: Vec<Expr>, // Either multiple literals OR a single Subquery
        negated: bool,
    },

    /// IN with a pre-built HashSet (from subquery materialization).
    ///
    /// Produced by `materialize_subqueries` when an IN-subquery is resolved.
    /// Carries the pre-built `HashSet<Value>` end-to-end so every consumer
    /// does O(1) per-row lookup instead of rebuilding the set from a
    /// `Vec<Expr::Literal>` and/or iterating the full list per row.
    ///
    /// Without this, `WHERE x IN (SELECT ...)` over 300K rows × 100K-element
    /// list took 25.5s (the Vec→HashSet round-trip + O(list_len) per row).
    InHashset {
        expr: Box<Expr>,
        set: std::collections::HashSet<crate::types::Value>,
        negated: bool,
        /// True if the subquery result contained any NULL. Per SQL standard,
        /// `x NOT IN (subquery)` returns no rows when the subquery has a NULL.
        has_null: bool,
    },

    /// BETWEEN expression: column BETWEEN low AND high
    Between {
        expr: Box<Expr>,
        low: Box<Expr>,
        high: Box<Expr>,
        negated: bool,
    },

    /// EXISTS (subquery) — true iff the subquery yields ≥1 row.
    /// NOT EXISTS is represented as UnaryOp::Not around this.
    Exists(Box<Statement>),

    /// LIKE expression: `column LIKE pattern [ESCAPE 'c']`
    Like {
        expr: Box<Expr>,
        pattern: Box<Expr>,
        negated: bool,
        /// 🔖 Optional single-char escape (`LIKE 'a$_b' ESCAPE '$'`): the
        /// escaped byte (including `%`, `_` and the escape itself) matches
        /// literally. None = SQL default (no escape, `%`/`_` wildcards only).
        escape: Option<char>,
    },

    /// IS NULL expression
    IsNull { expr: Box<Expr>, negated: bool },

    /// Subquery expression
    ///
    /// Used in multiple contexts:
    /// - WHERE x IN (SELECT ...)
    /// - WHERE x = (SELECT ...)  (scalar subquery)
    /// - SELECT (SELECT ...) AS col (scalar subquery in projection)
    Subquery(Box<SelectStmt>),

    /// MATCH...AGAINST full-text search
    ///
    /// Syntax: MATCH(column) AGAINST(query_string)
    /// Returns: BM25 relevance score (Float)
    ///
    /// Examples:
    /// - WHERE MATCH(content) AGAINST('rust database')
    /// - ORDER BY MATCH(content) AGAINST('search query') DESC
    /// - SELECT MATCH(content) AGAINST('keyword') AS score
    Match {
        column: String,
        query: String,
        /// If true, the query is an exact phrase (wrapped in double quotes)
        phrase: bool,
    },

    /// KNN_SEARCH vector similarity search
    ///
    /// Syntax: KNN_SEARCH(vector_column, query_vector, k)
    /// Returns: Bool (true if in top-k results)
    ///
    /// Examples:
    /// - WHERE KNN_SEARCH(embedding, [0.1, 0.2], 10)
    /// - Used with KNN_DISTANCE() for scoring
    KnnSearch {
        column: String,
        query_vector: crate::types::ArcVec,
        k: usize,
    },

    /// KNN_DISTANCE vector distance function
    ///
    /// Syntax: KNN_DISTANCE(vector_column, query_vector)
    /// Returns: Float (distance/similarity score)
    ///
    /// Examples:
    /// - SELECT KNN_DISTANCE(embedding, [0.1, 0.2]) AS distance
    /// - ORDER BY KNN_DISTANCE(embedding, [0.1, 0.2])
    KnnDistance {
        column: String,
        query_vector: crate::types::ArcVec,
    },

    // ---- 3D Spatial expressions (i-Octree) ----
    /// ST_WITHIN_3D: 3D bounding box range query
    /// Syntax: WHERE ST_WITHIN_3D(column, min_x, min_y, min_z, max_x, max_y, max_z)
    StWithin3D {
        column: String,
        min_x: f64,
        min_y: f64,
        min_z: f64,
        max_x: f64,
        max_y: f64,
        max_z: f64,
    },

    /// ST_DISTANCE_3D: 3D Euclidean distance
    /// Syntax: ST_DISTANCE_3D(column, x, y, z)
    StDistance3D {
        column: String,
        x: f64,
        y: f64,
        z: f64,
    },

    /// ST_KNN_3D: 3D k-nearest neighbors
    /// Syntax: WHERE ST_KNN_3D(column, x, y, z, k)
    StKnn3D {
        column: String,
        x: f64,
        y: f64,
        z: f64,
        k: usize,
    },

    /// ST_RADIUS_3D: 3D radius search
    /// Syntax: WHERE ST_RADIUS_3D(column, x, y, z, radius)
    StRadius3D {
        column: String,
        x: f64,
        y: f64,
        z: f64,
        radius: f64,
    },

    /// CASE WHEN expression
    /// Syntax: CASE WHEN cond1 THEN val1 [WHEN cond2 THEN val2 ...] [ELSE default] END
    Case {
        whens: Vec<(Expr, Expr)>, // (condition, result)
        else_expr: Option<Box<Expr>>,
    },
}

#[derive(serde::Serialize, serde::Deserialize, Debug, Clone, PartialEq)]
pub enum BinaryOperator {
    // Comparison
    Eq, // =
    Ne, // !=
    Lt, // <
    Gt, // >
    Le, // <=
    Ge, // >=

    // Logical
    And,
    Or,

    // Arithmetic
    Add, // +
    Sub, // -
    Mul, // *
    Div, // /
    Mod, // %
    /// String concatenation `||` (SQL standard).
    Concat,

    // E-SQL Vector Distance Operators
    L2Distance,     // <-> (Euclidean distance)
    CosineDistance, // <=> (Cosine distance)
    DotProduct,     // <#> (Inner product)
}

#[derive(serde::Serialize, serde::Deserialize, Debug, Clone, PartialEq)]
pub enum UnaryOperator {
    Not,
    Minus,
    Plus,
}

impl BinaryOperator {
    /// Get operator precedence (higher = tighter binding)
    pub fn precedence(&self) -> u8 {
        match self {
            BinaryOperator::Or => 1,
            BinaryOperator::And => 2,
            BinaryOperator::Eq
            | BinaryOperator::Ne
            | BinaryOperator::Lt
            | BinaryOperator::Gt
            | BinaryOperator::Le
            | BinaryOperator::Ge => 3,
            // Vector distance operators have same precedence as comparison
            BinaryOperator::L2Distance
            | BinaryOperator::CosineDistance
            | BinaryOperator::DotProduct => 3,
            BinaryOperator::Add | BinaryOperator::Sub => 4,
            BinaryOperator::Mul | BinaryOperator::Div | BinaryOperator::Mod => 5,
            // 🔑 || concatenation binds tighter than comparison (3) so
            // `a || b = 'xy'` parses as `(a || b) = 'xy'`.
            BinaryOperator::Concat => 5,
        }
    }
}

/// 🆕 Window function types
#[derive(serde::Serialize, serde::Deserialize, Debug, Clone)]
pub enum WindowFunc {
    /// ROW_NUMBER() - sequential number of row within partition
    RowNumber,
    /// RANK() - rank with gaps for ties
    Rank,
    /// DENSE_RANK() - rank without gaps for ties
    DenseRank,
    /// LAG(expr, offset, default) - value from previous row
    Lag {
        expr: Box<Expr>,
        offset: Option<usize>,      // Default: 1
        default: Option<Box<Expr>>, // Default: NULL
    },
    /// LEAD(expr, offset, default) - value from next row
    Lead {
        expr: Box<Expr>,
        offset: Option<usize>,      // Default: 1
        default: Option<Box<Expr>>, // Default: NULL
    },
    /// FIRST_VALUE(expr) — first row of the partition (in window order)
    FirstValue { expr: Box<Expr> },

    /// `NTILE(n)`: the rows of the partition, in window order, go into `n`
    /// buckets as equal as possible — the first `rows % n` buckets get one
    /// more row. A frame does not apply to it.
    Ntile {
        buckets: usize, // >= 1
    },
    /// LAST_VALUE(expr) — last row of the partition (in window order)
    LastValue { expr: Box<Expr> },
    /// Aggregate as a window function: SUM/COUNT/AVG/MIN/MAX over the frame.
    /// `arg` is None only for COUNT(*). `distinct` mirrors
    /// COUNT(DISTINCT v) / SUM(DISTINCT v).
    ///
    /// Frame semantics: with no explicit frame, no ORDER BY → the whole
    /// partition for every row; with ORDER BY → running aggregate over rows
    /// from the partition start through the current row's PEER GROUP
    /// (RANGE UNBOUNDED PRECEDING TO CURRENT ROW), matching SQLite/PostgreSQL
    /// defaults. An explicit ROWS/RANGE frame overrides both.
    Agg {
        func: WindowAggFunc,
        arg: Option<Box<Expr>>,
        distinct: bool,
    },
}

/// Aggregate kinds usable with `OVER ()`.
#[derive(serde::Serialize, serde::Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
pub enum WindowAggFunc {
    Sum,
    Count,
    Avg,
    Min,
    Max,
}

/// Explicit window frame: `ROWS|RANGE BETWEEN <start> AND <end>`, or the
/// single-bound shorthand `ROWS <start>` (end defaults to CURRENT ROW).
///
/// - ROWS: bounds count physical rows.
/// - RANGE: UNBOUNDED/CURRENT ROW follow peer-group semantics; numeric
///   offsets (N PRECEDING/FOLLOWING) are value intervals on the single
///   ORDER BY key (requires exactly one numeric/timestamp key). Offset
///   units: the key's NATIVE engine unit — plain numbers for
///   INT/FLOAT keys, MICROseconds for TIMESTAMP keys, days for DATE
///   (INTERVAL syntax is not supported yet).
#[derive(serde::Serialize, serde::Deserialize, Debug, Clone, PartialEq)]
pub struct WindowFrame {
    pub units: FrameUnits,
    pub start: FrameBound,
    pub end: FrameBound,
}

#[derive(serde::Serialize, serde::Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
pub enum FrameUnits {
    Rows,
    Range,
}

/// One frame boundary.
#[derive(serde::Serialize, serde::Deserialize, Debug, Clone, Copy, PartialEq, Eq)]
pub enum FrameBound {
    UnboundedPreceding,
    Preceding(i64),
    CurrentRow,
    Following(i64),
    UnboundedFollowing,
}

impl WindowFrame {
    /// SQL-validity: start may not be UNBOUNDED FOLLOWING, end may not be
    /// UNBOUNDED PRECEDING, and start must not be "after" end.
    pub fn validate(&self) -> Result<(), String> {
        use FrameBound::*;
        if self.start == UnboundedFollowing {
            return Err("frame start cannot be UNBOUNDED FOLLOWING".into());
        }
        if self.end == UnboundedPreceding {
            return Err("frame end cannot be UNBOUNDED PRECEDING".into());
        }
        // Ordinal rank with Preceding/Following magnitudes folded in:
        // larger rank = later position in the partition.
        let rank = |b: &FrameBound| -> Option<(i32, i64)> {
            match b {
                UnboundedPreceding => Some((0, 0)),
                Preceding(n) => Some((1, -*n)),
                CurrentRow => Some((2, 0)),
                Following(n) => Some((3, *n)),
                UnboundedFollowing => Some((4, 0)),
            }
        };
        let (sr, sm) = rank(&self.start).unwrap();
        let (er, em) = rank(&self.end).unwrap();
        if (sr, sm) > (er, em) {
            return Err("frame start bound cannot be after its end bound".into());
        }
        Ok(())
    }

    /// True when any bound carries a numeric offset (RANGE value-interval
    /// semantics kick in only then).
    pub fn has_offset(&self) -> bool {
        matches!(
            self.start,
            FrameBound::Preceding(_) | FrameBound::Following(_)
        ) || matches!(
            self.end,
            FrameBound::Preceding(_) | FrameBound::Following(_)
        )
    }
}
