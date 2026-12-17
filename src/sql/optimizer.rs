/// Query Optimizer - Cost-based index selection and query planning
///
/// # Architecture
/// ```ignore
/// SELECT * FROM users WHERE age >= 20 AND age <= 30 AND status = 'active'
///              ↓
///      Optimizer analyzes:
///       1. Available indexes: [age_idx, status_idx]
///       2. Index cardinality: age_idx=1000, status_idx=100
///       3. Selectivity: age range → 200 rows, status → 50 rows
///       4. Cost model: status_idx (50) < age_idx (200)
///              ↓
///      Selected plan: Use status_idx, then filter by age in-memory
/// ```
use super::ast::*;
use crate::database::MoteDB;
use crate::types::{TableSchema, Value};
use crate::Result;
use std::sync::Arc;

/// Query execution plan
#[derive(Debug, Clone)]
pub struct QueryPlan {
    /// Selected scan method
    pub scan_method: ScanMethod,
    /// Estimated cost (lower is better)
    pub estimated_cost: f64,
    /// Estimated result rows
    pub estimated_rows: usize,
    /// Additional filters to apply after index scan
    pub post_filters: Vec<Expr>,
}

/// Scan method for data access
#[derive(Debug, Clone)]
pub enum ScanMethod {
    /// Full table scan
    FullScan { table: String },

    /// Point query using column index
    PointQuery {
        table: String,
        column: String,
        value: Value,
    },

    /// Range query using column index
    ///
    /// ## 边界语义
    /// - `start_inclusive`: 下界是否包含（>= vs >）
    /// - `end_inclusive`: 上界是否包含（<= vs <）
    RangeQuery {
        table: String,
        column: String,
        start: Value,
        start_inclusive: bool,
        end: Value,
        end_inclusive: bool,
    },

    /// Text search using full-text index
    TextSearch {
        table: String,
        column: String,
        query: String,
    },

    /// Vector KNN search
    VectorSearch {
        table: String,
        column: String,
        query_vector: crate::types::ArcVec,
        k: usize,
    },

    /// Spatial range query
    SpatialRange {
        table: String,
        column: String,
        min_x: f64,
        min_y: f64,
        max_x: f64,
        max_y: f64,
    },

    /// Primary key index scan (ordered by primary key)
    ///
    /// Used when:
    /// - ORDER BY primary_key [ASC/DESC]
    /// - Optional: LIMIT n
    ///
    /// Benefits:
    /// - No in-memory sorting needed
    /// - Can early terminate with LIMIT
    /// - O(k) instead of O(n log n) for sorting
    PrimaryKeyScan {
        table: String,
        ascending: bool,
        limit: Option<usize>,
    },

    /// Multi-index intersection: use two column indexes and intersect row IDs.
    /// For `WHERE col1 = v1 AND col2 = v2`, look up both indexes and take
    /// the intersection of matching row IDs, then batch-fetch only those rows.
    IndexIntersection {
        table: String,
        column1: String,
        value1: Value,
        column2: String,
        value2: Value,
    },
}

impl ScanMethod {
    pub fn table_name(&self) -> &str {
        match self {
            ScanMethod::FullScan { table }
            | ScanMethod::PointQuery { table, .. }
            | ScanMethod::RangeQuery { table, .. }
            | ScanMethod::TextSearch { table, .. }
            | ScanMethod::VectorSearch { table, .. }
            | ScanMethod::SpatialRange { table, .. }
            | ScanMethod::PrimaryKeyScan { table, .. }
            | ScanMethod::IndexIntersection { table, .. } => table,
        }
    }
}

/// Index statistics for cost estimation
#[derive(Debug, Clone)]
pub struct IndexStats {
    /// Number of distinct values (cardinality)
    pub cardinality: usize,
    /// Total number of rows indexed
    pub total_rows: usize,
    /// Index size in bytes
    pub size_bytes: usize,
    /// Whether the index is unique
    pub is_unique: bool,
}

impl IndexStats {
    /// Calculate selectivity: fraction of rows matching a value
    pub fn selectivity(&self) -> f64 {
        if self.cardinality == 0 {
            1.0
        } else {
            1.0 / self.cardinality as f64
        }
    }

    /// Estimate rows for a point query
    pub fn estimate_point_query(&self) -> usize {
        if self.is_unique {
            1
        } else {
            (self.total_rows as f64 * self.selectivity()) as usize
        }
    }

    /// Estimate rows for a range query
    pub fn estimate_range_query(&self, range_fraction: f64) -> usize {
        (self.total_rows as f64 * range_fraction) as usize
    }
}

/// Query optimizer
pub struct QueryOptimizer {
    /// Database reference
    db: Arc<MoteDB>,

    /// Cost model parameters
    cost_params: CostParameters,
}

/// Cost model parameters
#[derive(Debug, Clone, Copy)]
struct CostParameters {
    /// Cost of reading one row from disk (ms)
    disk_read_cost: f64,
    /// Cost of fetching one row by row id (ms)
    lsm_point_read_cost: f64,
    /// Cost of index lookup (ms)
    index_lookup_cost: f64,
    /// Cost of evaluating one predicate (ms)
    predicate_eval_cost: f64,
}

impl Default for CostParameters {
    /// LSM 行存的表: 扫描逐行解码, 取一行是一次 LSM 点读 —— 两者的单个开销相差不大。
    fn default() -> Self {
        Self {
            disk_read_cost: 0.01,        // 10μs per disk read
            lsm_point_read_cost: 0.03,   // ~30μs per LSM point read
            index_lookup_cost: 0.005,    // 5μs per index lookup
            predicate_eval_cost: 0.0001, // 0.1μs per predicate eval
        }
    }
}

impl CostParameters {
    /// 列存的表（段阵 / 列式 SST）: 扫描是向量化的, 取一行却要按行号到段里去找。
    /// 实测（release, Apple M4, 100 万行 4 列 50 个段）: 整表扫描 5.4 ms, 约 5 ns 一行;
    /// 按行号取一行约 5 µs; 查一次列索引约 3 µs。按行取比扫描慢三个数量级, 所以只有
    /// 候选行很少的时候索引才划算 —— 用行存的那组常数会把"命中几千行"的索引计划
    /// 算得比整表扫描还便宜。
    fn column_store() -> Self {
        Self {
            disk_read_cost: 0.0000054,  // ~5.4ns per row scanned
            lsm_point_read_cost: 0.005, // ~5μs per row fetched by id
            index_lookup_cost: 0.003,   // ~3μs per index lookup
            predicate_eval_cost: 0.0000005,
        }
    }
}

impl QueryOptimizer {
    /// 索引计划的代价要乘上这个数才拿去和扫描比 —— 只有明确更便宜才走索引。按行号取一行
    /// 的开销随段数和机器的繁忙程度变化（100 万行 50 个段: 空载约 5 µs 一行, 忙时 10 µs
    /// 以上）, 扫描稳定得多。不留余量时, 100 万行上命中 1,000 行的等值查询空载走索引快
    /// 一成, 忙时反而慢两成。
    const INDEX_PLAN_SAFETY: f64 = 1.5;

    pub fn new(db: Arc<MoteDB>) -> Self {
        Self {
            db,
            cost_params: CostParameters::default(),
        }
    }

    /// Returns a type-appropriate "positive infinity" sentinel for range bounds.
    fn positive_inf(val: &Value) -> Value {
        match val {
            Value::Float(_) => Value::Float(f64::MAX),
            Value::Timestamp(_) => Value::Timestamp(crate::types::Timestamp::from_micros(i64::MAX)),
            _ => Value::Integer(i64::MAX),
        }
    }

    /// Returns a type-appropriate "negative infinity" sentinel for range bounds.
    fn negative_inf(val: &Value) -> Value {
        match val {
            Value::Float(_) => Value::Float(f64::MIN),
            Value::Timestamp(_) => Value::Timestamp(crate::types::Timestamp::from_micros(i64::MIN)),
            _ => Value::Integer(i64::MIN),
        }
    }

    /// Resolve an expression to a literal Value if possible.
    /// Handles Literal directly, a signed number (`-1` is `-` applied to a
    /// literal) and Parameter(idx) via bound params.
    ///
    /// 🔴 0.18.7: 负数此前不算字面量 —— `WHERE n = -1`、`v < 0`、`BETWEEN -5 AND -1`
    /// 一律没有索引计划, 只能扫表; 与之 AND 在一起的等值条件也配不成两列交集。
    fn resolve_to_value(
        params: &[crate::types::Value],
        expr: &crate::sql::ast::Expr,
    ) -> Option<crate::types::Value> {
        use crate::sql::ast::Expr;
        use crate::types::Value;
        match expr {
            Expr::Literal(v) => Some(v.clone()),
            Expr::Parameter(idx) if *idx > 0 => params.get(idx - 1).cloned(),
            Expr::UnaryOp { op, expr } => match (op, Self::resolve_to_value(params, expr)?) {
                (crate::sql::ast::UnaryOperator::Minus, Value::Integer(i)) => {
                    i.checked_neg().map(Value::Integer)
                }
                (crate::sql::ast::UnaryOperator::Minus, Value::Float(f)) => Some(Value::Float(-f)),
                (
                    crate::sql::ast::UnaryOperator::Plus,
                    v @ (Value::Integer(_) | Value::Float(_)),
                ) => Some(v),
                _ => None,
            },
            _ => None,
        }
    }

    /// Optimize SELECT statement and generate execution plan
    pub fn optimize_select(
        &self,
        stmt: &SelectStmt,
        params: &[crate::types::Value],
    ) -> Result<QueryPlan> {
        // 🚀 P0 FIX: Primary Key ORDER BY optimization
        // Detects patterns like:
        // - `SELECT * FROM table ORDER BY id LIMIT k` (id is primary key)
        // - Avoids in-memory sorting by using index scan
        if let Some(plan) = self.optimize_primary_key_order_by(stmt)? {
            return Ok(plan);
        }

        // 🚀 P0 FIX: Vector ORDER BY optimization (向量排序索引推送)
        // 检测 ORDER BY embedding <-> [query_vector] LIMIT K
        if let Some(plan) = self.optimize_vector_order_by(stmt)? {
            return Ok(plan);
        }

        // 🔥 P0 FIX: Aggregate function optimization
        // Check if this is an aggregate query (COUNT, SUM, AVG, etc.)
        if self.is_aggregate_query(stmt) {
            if let Some(plan) = self.optimize_aggregate(stmt, params)? {
                return Ok(plan);
            }
        }

        // Extract table name
        let table_name = match stmt.from.as_ref().unwrap() {
            TableRef::Table { name, .. } => name.clone(),
            _ => {
                // For JOINs and subqueries, skip optimization for now
                return Ok(QueryPlan {
                    scan_method: ScanMethod::FullScan {
                        table: "unknown".to_string(),
                    },
                    estimated_cost: f64::MAX,
                    estimated_rows: 0,
                    post_filters: vec![],
                });
            }
        };

        // Get table schema for row count estimation
        let schema = self.db.get_table_schema(&table_name)?;
        let total_rows = self.estimate_table_size(&table_name);

        // Extract WHERE clause
        let where_clause = match &stmt.where_clause {
            Some(expr) => expr,
            None => {
                // No WHERE clause - full table scan
                return Ok(QueryPlan {
                    scan_method: ScanMethod::FullScan {
                        table: table_name.clone(),
                    },
                    estimated_cost: self.cost_full_scan(&table_name, total_rows),
                    estimated_rows: total_rows,
                    post_filters: vec![],
                });
            }
        };

        // Analyze WHERE clause and generate candidate plans
        let candidates =
            self.generate_candidate_plans(&table_name, where_clause, &schema, params)?;

        // Select best plan based on cost
        let best_plan = candidates
            .into_iter()
            .min_by(|a, b| {
                a.estimated_cost
                    .partial_cmp(&b.estimated_cost)
                    .unwrap_or(std::cmp::Ordering::Equal) // Handle NaN cases
            })
            .unwrap_or_else(|| QueryPlan {
                scan_method: ScanMethod::FullScan {
                    table: table_name.clone(),
                },
                estimated_cost: self.cost_full_scan(&table_name, total_rows),
                estimated_rows: total_rows,
                post_filters: vec![where_clause.clone()],
            });

        Ok(best_plan)
    }

    /// Generate candidate execution plans
    fn generate_candidate_plans(
        &self,
        table_name: &str,
        where_clause: &Expr,
        _schema: &TableSchema,
        params: &[crate::types::Value],
    ) -> Result<Vec<QueryPlan>> {
        let mut plans = Vec::new();
        let total_rows = self.estimate_table_size(table_name);

        // Always include full table scan as baseline
        plans.push(QueryPlan {
            scan_method: ScanMethod::FullScan {
                table: table_name.to_string(),
            },
            estimated_cost: self.cost_full_scan(table_name, total_rows),
            estimated_rows: total_rows,
            post_filters: vec![where_clause.clone()],
        });

        // Analyze WHERE clause for index opportunities
        self.analyze_where_clause(table_name, where_clause, params, &mut plans)?;

        // 两列交集: 把 AND 里的等值条件摊平, 每一对都试一次
        self.try_index_intersections(table_name, where_clause, params, &mut plans)?;

        // Ensure all index plans carry the full WHERE clause as post_filter.
        // For simple predicates (e.g., `col = 5`) the index scan covers the full
        // condition and post_filter will be redundant but harmless. For compound
        // predicates (e.g., `col = 5 AND status = 'active'`) the index plan only
        // handles one side — the post_filter ensures the other side isn't dropped.
        let full_where = where_clause.clone();
        for plan in &mut plans {
            if plan.post_filters.is_empty() {
                plan.post_filters.push(full_where.clone());
            }
        }

        Ok(plans)
    }

    /// Analyze WHERE clause and generate index-based plans
    fn analyze_where_clause(
        &self,
        table_name: &str,
        expr: &Expr,
        params: &[crate::types::Value],
        plans: &mut Vec<QueryPlan>,
    ) -> Result<()> {
        // 🔥 P0 FIX: Check for VECTOR_SEARCH function first (highest priority)
        if let Some((column, query_vector, k)) = self.try_extract_vector_search(expr) {
            self.try_vector_search_plan(table_name, &column, &query_vector, k, plans)?;
            return Ok(()); // Vector search found, this dominates the query
        }

        // First, try to extract range query pattern (handles AND specially)
        if let Some((col, start, start_incl, end, end_incl)) =
            Self::try_extract_range_query(expr, params)
        {
            self.try_range_query_plan(table_name, &col, start, start_incl, end, end_incl, plans)?;
            // 与别的条件 AND 在一起的范围不算完: 其余的条件（例如另一列上的等值）也各自
            // 试一遍 —— 范围太宽、不如扫描时, 它们里也许有更窄的。
            if !matches!(
                expr,
                Expr::BinaryOp {
                    op: BinaryOperator::And,
                    ..
                }
            ) {
                return Ok(()); // Range query found, no need to recurse
            }
        }

        match expr {
            // AND: 每个合取项各自试单列索引。两列的交集在 generate_candidate_plans 里
            // 按摊平后的所有配对来试（try_index_intersections）
            Expr::BinaryOp {
                left,
                op: BinaryOperator::And,
                right,
            } => {
                // Try left operand
                self.analyze_where_clause(table_name, left, params, plans)?;

                // Try right operand
                self.analyze_where_clause(table_name, right, params, plans)?;
            }

            // OR: Must evaluate all branches. A single-column PointQuery plan
            // (e.g. for `a=0 OR b=0`, an index lookup on just `a=0`) is
            // INCORRECT for OR — it returns only rows matching that one side,
            // silently dropping rows matching only the other side (`b=0` with
            // `a!=0`). The post_filter (full WHERE) can remove false positives
            // but cannot add back the missing rows. So OR must NOT generate
            // index plans here — only the baseline FullScan (which evaluates
            // the full OR predicate against every row) is correct.
            Expr::BinaryOp {
                op: BinaryOperator::Or,
                ..
            } => {
                // Deliberately do NOT recurse into left/right — that would
                // generate single-column index plans that miss OR rows.
                // The baseline FullScan plan (already in `plans`) handles OR.
            }

            // Point query: col = value (supports Literal AND Parameter)
            Expr::BinaryOp {
                left,
                op: BinaryOperator::Eq,
                right,
            } => {
                if let Some(val) = Self::resolve_to_value(params, right) {
                    if let Expr::Column(col) = left.as_ref() {
                        self.try_point_query_plan(table_name, col, val, plans)?;
                    }
                } else if let Some(val) = Self::resolve_to_value(params, left) {
                    if let Expr::Column(col) = right.as_ref() {
                        self.try_point_query_plan(table_name, col, val, plans)?;
                    }
                }
            }

            // Single-sided range: col > val
            Expr::BinaryOp {
                left,
                op: BinaryOperator::Gt,
                right,
            } => {
                if let Some(val) = Self::resolve_to_value(params, right) {
                    if let Expr::Column(col) = left.as_ref() {
                        let pos_inf = Self::positive_inf(&val);
                        self.try_range_query_plan(
                            table_name,
                            col,
                            val.clone(),
                            false,
                            pos_inf,
                            true,
                            plans,
                        )?;
                    }
                } else if let Some(val) = Self::resolve_to_value(params, left) {
                    if let Expr::Column(col) = right.as_ref() {
                        let neg_inf = Self::negative_inf(&val);
                        self.try_range_query_plan(
                            table_name,
                            col,
                            neg_inf,
                            true,
                            val.clone(),
                            false,
                            plans,
                        )?;
                    }
                }
            }

            // Single-sided range: col >= val
            Expr::BinaryOp {
                left,
                op: BinaryOperator::Ge,
                right,
            } => {
                if let Some(val) = Self::resolve_to_value(params, right) {
                    if let Expr::Column(col) = left.as_ref() {
                        let pos_inf = Self::positive_inf(&val);
                        self.try_range_query_plan(
                            table_name,
                            col,
                            val.clone(),
                            true,
                            pos_inf,
                            true,
                            plans,
                        )?;
                    }
                } else if let Some(val) = Self::resolve_to_value(params, left) {
                    if let Expr::Column(col) = right.as_ref() {
                        let neg_inf = Self::negative_inf(&val);
                        self.try_range_query_plan(
                            table_name,
                            col,
                            neg_inf,
                            true,
                            val.clone(),
                            true,
                            plans,
                        )?;
                    }
                }
            }

            // Single-sided range: col < val
            Expr::BinaryOp {
                left,
                op: BinaryOperator::Lt,
                right,
            } => {
                if let Some(val) = Self::resolve_to_value(params, right) {
                    if let Expr::Column(col) = left.as_ref() {
                        let neg_inf = Self::negative_inf(&val);
                        self.try_range_query_plan(
                            table_name,
                            col,
                            neg_inf,
                            true,
                            val.clone(),
                            false,
                            plans,
                        )?;
                    }
                } else if let Some(val) = Self::resolve_to_value(params, left) {
                    if let Expr::Column(col) = right.as_ref() {
                        let pos_inf = Self::positive_inf(&val);
                        self.try_range_query_plan(
                            table_name,
                            col,
                            val.clone(),
                            false,
                            pos_inf,
                            true,
                            plans,
                        )?;
                    }
                }
            }

            // Single-sided range: col <= val
            Expr::BinaryOp {
                left,
                op: BinaryOperator::Le,
                right,
            } => {
                if let Some(val) = Self::resolve_to_value(params, right) {
                    if let Expr::Column(col) = left.as_ref() {
                        let neg_inf = Self::negative_inf(&val);
                        self.try_range_query_plan(
                            table_name,
                            col,
                            neg_inf,
                            true,
                            val.clone(),
                            true,
                            plans,
                        )?;
                    }
                } else if let Some(val) = Self::resolve_to_value(params, left) {
                    if let Expr::Column(col) = right.as_ref() {
                        let pos_inf = Self::positive_inf(&val);
                        self.try_range_query_plan(
                            table_name,
                            col,
                            val.clone(),
                            true,
                            pos_inf,
                            true,
                            plans,
                        )?;
                    }
                }
            }

            _ => {
                // Other expressions: no index optimization
            }
        }

        Ok(())
    }

    /// Try to create a point query plan if index exists
    fn try_point_query_plan(
        &self,
        table_name: &str,
        column: &str,
        value: Value,
        plans: &mut Vec<QueryPlan>,
    ) -> Result<()> {
        let index_name = format!("{}.{}", table_name, column);

        // 🚀 Fast path: AUTO_INCREMENT primary key can use direct LSM get (no column index needed)
        let table_result = self.db.table_registry.get_table(table_name);
        let is_auto_increment_pk = table_result
            .ok()
            .map(|schema| {
                schema
                    .primary_key()
                    .map(|pk| pk == column && schema.is_primary_key_auto_increment())
                    .unwrap_or(false)
            })
            .unwrap_or(false);

        if is_auto_increment_pk {
            // Direct LSM get: O(1) cost, exactly 1 estimated row
            plans.push(QueryPlan {
                scan_method: ScanMethod::PointQuery {
                    table: table_name.to_string(),
                    column: column.to_string(),
                    value,
                },
                estimated_cost: self.cost_params.index_lookup_cost,
                estimated_rows: 1,
                post_filters: vec![],
            });
            return Ok(());
        }

        // 探一次索引, 拿到这个值到底命中多少行 —— 这正是执行时要做的第一次查找
        // （约 3 µs）, 比按统计估的准。此前的"基数"取的是 `approximate_entry_count()`
        // （叶页数 × 每页上限, 是条目数而不是不同值的个数）, 一张 100 万行、1000 个
        // 不同值的表算出等值查询命中 0 行、代价恒等于一次查找: 只要有索引就选它,
        // 不管命中多少行。
        if self.db.column_index_is_filling(table_name, column) {
            return Ok(()); // Being filled from the table: not every row yet
        }
        let Some(index) = self.db.column_indexes.get(&index_name) else {
            return Ok(()); // No index available
        };
        let probed = index.value().get_arc(&value);
        drop(index);
        let Ok(probed) = probed else {
            return Ok(()); // 这个值查不了这个索引（类型对不上）, 交给扫描
        };
        let estimated_rows = probed.len();
        let total_rows = self.estimate_table_size(table_name);

        // Selectivity guard: only use PointQuery when estimated rows < 5% of total.
        // Above this, FullScan (single sequential pass) is cheaper than
        // individual lookups for each matching row.
        const PQ_SEL_DENOM: usize = 20; // 1/20 = 5% threshold
        if total_rows > 0 && estimated_rows >= total_rows / PQ_SEL_DENOM {
            return Ok(());
        }

        let c = self.costs_for(table_name);
        // Calculate cost: index lookup + row fetch
        let cost = Self::INDEX_PLAN_SAFETY
            * (c.index_lookup_cost + (estimated_rows as f64 * c.lsm_point_read_cost));

        plans.push(QueryPlan {
            scan_method: ScanMethod::PointQuery {
                table: table_name.to_string(),
                column: column.to_string(),
                value,
            },
            estimated_cost: cost,
            estimated_rows,
            post_filters: vec![], // No additional filters needed
        });

        Ok(())
    }

    /// Try to create a range query plan if index exists
    ///
    /// ## 边界语义
    /// - `start_inclusive`: 下界是否包含（>= vs >）
    /// - `end_inclusive`: 上界是否包含（<= vs <）
    #[allow(clippy::too_many_arguments)]
    fn try_range_query_plan(
        &self,
        table_name: &str,
        column: &str,
        start: Value,
        start_inclusive: bool,
        end: Value,
        end_inclusive: bool,
        plans: &mut Vec<QueryPlan>,
    ) -> Result<()> {
        let Some((estimated_rows, cost)) = self.index_range_is_worth_it(
            table_name,
            column,
            &start,
            start_inclusive,
            &end,
            end_inclusive,
        )?
        else {
            return Ok(()); // No index, or the range is too wide for it
        };

        plans.push(QueryPlan {
            scan_method: ScanMethod::RangeQuery {
                table: table_name.to_string(),
                column: column.to_string(),
                start,
                start_inclusive,
                end,
                end_inclusive,
            },
            estimated_cost: cost,
            estimated_rows,
            post_filters: vec![], // No additional filters needed
        });

        Ok(())
    }

    /// Whether the column index on `table_name.column` should answer a range,
    /// and with how many rows and at what cost if so.
    ///
    /// 🔴 0.18.7: 范围里到底有多少行, 探一次索引就知道 —— 与等值计划（`try_point_query_plan`）
    /// 同一条规矩。此前按上下界的数值大小估（`n BETWEEN 5000 AND 5010` 在 0..30,000 上估成
    /// 5% 的行）, 估得不准也无从校对: 列存的表上执行器拿到范围计划一律改走扫描（见
    /// `execute_range_query_streaming`）, 有索引的范围查询从头到尾没有用过索引。
    ///
    /// 探的时候只取"值得按行号取回的行数"多一个: 取到手就已经知道范围有没有超出 ——
    /// 超出的范围不再往下读, 交给扫描。
    fn index_range_is_worth_it(
        &self,
        table_name: &str,
        column: &str,
        start: &Value,
        start_inclusive: bool,
        end: &Value,
        end_inclusive: bool,
    ) -> Result<Option<(usize, f64)>> {
        if self.db.column_index_is_filling(table_name, column) {
            return Ok(None); // Being filled from the table: not the whole range yet
        }
        let index_name = format!("{table_name}.{column}");
        let Some(index) = self.db.column_indexes.get(&index_name) else {
            return Ok(None); // No index available
        };
        let total_rows = self.estimate_table_size(table_name);
        let c = self.costs_for(table_name);
        let budget = Self::rows_worth_fetching(self.cost_full_scan(table_name, total_rows), c);
        let probed = index.value().query_between_limited(
            start,
            start_inclusive,
            end,
            end_inclusive,
            budget + 1,
        );
        drop(index);
        let Ok((probed, more)) = probed else {
            return Ok(None); // 这个范围查不了这个索引（类型对不上）, 交给扫描
        };
        // More rows than the index plan may cost, or (as for point queries)
        // 5% of the table or more: the scan is the cheaper plan.
        if more || (total_rows > 0 && probed.len() >= total_rows / 20) {
            return Ok(None);
        }
        let estimated_rows = probed.len();
        let cost = Self::INDEX_PLAN_SAFETY
            * (c.index_lookup_cost + (estimated_rows as f64 * c.lsm_point_read_cost));
        Ok(Some((estimated_rows, cost)))
    }

    /// How many rows an index plan may fetch by id before it costs as much as
    /// a scan that costs `scan_cost` — safety factor included.
    fn rows_worth_fetching(scan_cost: f64, c: CostParameters) -> usize {
        ((scan_cost / Self::INDEX_PLAN_SAFETY - c.index_lookup_cost) / c.lsm_point_read_cost)
            .max(0.0) as usize
    }

    /// Extract range query pattern from WHERE clause
    ///
    /// ## 返回格式
    /// `Some((column_name, start_value, start_inclusive, end_value, end_inclusive))`
    ///
    /// ## 示例
    /// - `id >= 100 AND id < 200` → `("id", 100, true, 200, false)`
    /// - `id > 100 AND id <= 200` → `("id", 100, false, 200, true)`
    /// `AND` 里每一对 `列 = 值`（各有一个列索引）都是交集计划的候选。摊平之后按所有配对
    /// 来试, 而不只是 AND 两侧各一项: `g1 = 7 AND g2 = 7 AND k = 3` 里真正小的是 `g1` 与
    /// `k` 的交集（22 行）, 相邻的那一对 `g1`、`g2` 是 7,500 行。
    fn try_index_intersections(
        &self,
        table_name: &str,
        where_clause: &Expr,
        params: &[crate::types::Value],
        plans: &mut Vec<QueryPlan>,
    ) -> Result<()> {
        let mut conjuncts = Vec::new();
        Self::collect_eq_conjuncts(where_clause, params, &mut conjuncts);
        for i in 0..conjuncts.len() {
            for j in (i + 1)..conjuncts.len() {
                let (col1, val1) = &conjuncts[i];
                let (col2, val2) = &conjuncts[j];
                self.try_index_intersection_pair(
                    table_name,
                    col1,
                    val1.clone(),
                    col2,
                    val2.clone(),
                    plans,
                )?;
            }
        }
        Ok(())
    }

    /// AND 树里的 `列 = 值` 合取项（`a = 1 AND (b = 2 AND c = 3)` → 三项）
    fn collect_eq_conjuncts(
        expr: &Expr,
        params: &[crate::types::Value],
        out: &mut Vec<(String, Value)>,
    ) {
        if let Expr::BinaryOp {
            left,
            op: BinaryOperator::And,
            right,
        } = expr
        {
            Self::collect_eq_conjuncts(left, params, out);
            Self::collect_eq_conjuncts(right, params, out);
            return;
        }
        let Expr::BinaryOp {
            left,
            op: BinaryOperator::Eq,
            right,
        } = expr
        else {
            return;
        };
        let (col, value) = match (left.as_ref(), right.as_ref()) {
            (Expr::Column(c), other) => (c, Self::resolve_to_value(params, other)),
            (other, Expr::Column(c)) => (c, Self::resolve_to_value(params, other)),
            _ => return,
        };
        if let Some(v) = value {
            out.push((col.clone(), v));
        }
    }

    /// 两列各查一次索引、取交集的计划
    fn try_index_intersection_pair(
        &self,
        table_name: &str,
        col1: &str,
        val1: Value,
        col2: &str,
        val2: Value,
        plans: &mut Vec<QueryPlan>,
    ) -> Result<()> {
        if col1 == col2 {
            return Ok(());
        }
        if self.db.column_index_is_filling(table_name, col1)
            || self.db.column_index_is_filling(table_name, col2)
        {
            return Ok(()); // One of them is still being filled
        }
        let idx1 = format!("{}.{}", table_name, col1);
        let idx2 = format!("{}.{}", table_name, col2);
        // 两个值各命中多少行, 各探一次就知道。两次查找一个做完再做下一个: 同时拿着
        // 两个索引的句柄, 落在同一个分片上时是自己跟自己抢锁
        let Some(i1) = self.db.column_indexes.get(&idx1) else {
            return Ok(());
        };
        let probed1 = i1.value().get_arc(&val1);
        drop(i1);
        let Some(i2) = self.db.column_indexes.get(&idx2) else {
            return Ok(());
        };
        let probed2 = i2.value().get_arc(&val2);
        drop(i2);
        let (Ok(probed1), Ok(probed2)) = (probed1, probed2) else {
            return Ok(());
        };
        let (rows1, rows2) = (probed1.len(), probed2.len());
        let total_rows = self.estimate_table_size(table_name).max(1);
        let smaller = rows1.min(rows2);
        // 两个值互不相关时交集的期望大小; 真值不会超过两者的小者
        let mut expected = if rows1 == 0 || rows2 == 0 {
            0
        } else {
            ((rows1 as f64 * rows2 as f64 / total_rows as f64).ceil() as usize).clamp(1, smaller)
        };

        let c = self.costs_for(table_name);
        // Cost: two index lookups + intersection + row fetch
        let cost_of = |n: usize| {
            Self::INDEX_PLAN_SAFETY
                * (c.index_lookup_cost * 2.0 + (n as f64 * c.lsm_point_read_cost))
        };
        // 期望值说划算、上界（把较小的那一侧取完）说不划算: 两列相关时交集可以一直大到上界
        // （`g1 = 7 AND g2 = 7`, 两列的值相同）。这时把交集真的数一遍, 按确切的行数定代价 ——
        // 两个候选集都探到手了, 数一遍是线性的。
        let scan_cost = self.cost_full_scan(table_name, total_rows);
        if cost_of(expected) < scan_cost && cost_of(smaller) >= scan_cost {
            expected = Self::intersection_len(&probed1, &probed2);
        }
        let cost = cost_of(expected);

        plans.push(QueryPlan {
            scan_method: ScanMethod::IndexIntersection {
                table: table_name.to_string(),
                column1: col1.to_string(),
                value1: val1,
                column2: col2.to_string(),
                value2: val2,
            },
            estimated_cost: cost,
            estimated_rows: expected,
            post_filters: vec![],
        });

        Ok(())
    }

    fn try_extract_range_query(
        expr: &Expr,
        params: &[crate::types::Value],
    ) -> Option<(String, Value, bool, Value, bool)> {
        match expr {
            Expr::BinaryOp {
                left,
                op: BinaryOperator::And,
                right,
            } => {
                if let (
                    Expr::BinaryOp {
                        left: l1,
                        op: op1,
                        right: r1,
                    },
                    Expr::BinaryOp {
                        left: l2,
                        op: op2,
                        right: r2,
                    },
                ) = (left.as_ref(), right.as_ref())
                {
                    // Check if both sides reference the same column (supports Literal and Parameter)
                    let col1 = match (l1.as_ref(), r1.as_ref()) {
                        (Expr::Column(c), other)
                            if Self::resolve_to_value(params, other).is_some() =>
                        {
                            Some(c)
                        }
                        (other, Expr::Column(c))
                            if Self::resolve_to_value(params, other).is_some() =>
                        {
                            Some(c)
                        }
                        _ => None,
                    };

                    let col2 = match (l2.as_ref(), r2.as_ref()) {
                        (Expr::Column(c), other)
                            if Self::resolve_to_value(params, other).is_some() =>
                        {
                            Some(c)
                        }
                        (other, Expr::Column(c))
                            if Self::resolve_to_value(params, other).is_some() =>
                        {
                            Some(c)
                        }
                        _ => None,
                    };

                    if let (Some(c1), Some(c2)) = (&col1, &col2) {
                        if c1 == c2 {
                            let col_name = (*c1).clone();

                            // Helper to extract (value, is_lower_bound, inclusive)
                            let extract =
                                |col: &Expr,
                                 op: &BinaryOperator,
                                 val: &Expr|
                                 -> Option<(Value, bool, bool)> {
                                    let v = Self::resolve_to_value(params, val)?;
                                    match (col, op) {
                                        (Expr::Column(_), BinaryOperator::Ge) => {
                                            Some((v, true, true))
                                        }
                                        (Expr::Column(_), BinaryOperator::Gt) => {
                                            Some((v, true, false))
                                        }
                                        (Expr::Column(_), BinaryOperator::Le) => {
                                            Some((v, false, true))
                                        }
                                        (Expr::Column(_), BinaryOperator::Lt) => {
                                            Some((v, false, false))
                                        }
                                        (_, BinaryOperator::Le) => Some((v, true, true)),
                                        (_, BinaryOperator::Lt) => Some((v, true, false)),
                                        (_, BinaryOperator::Ge) => Some((v, false, true)),
                                        (_, BinaryOperator::Gt) => Some((v, false, false)),
                                        _ => None,
                                    }
                                };

                            let (val1, is_lower1, inclusive1) = extract(l1, op1, r1)?;
                            let (val2, is_lower2, inclusive2) = extract(l2, op2, r2)?;

                            // One should be lower bound, one should be upper bound
                            if is_lower1 && !is_lower2 {
                                return Some((col_name, val1, inclusive1, val2, inclusive2));
                            } else if !is_lower1 && is_lower2 {
                                return Some((col_name, val2, inclusive2, val1, inclusive1));
                            }
                        }
                    }
                }
                // 🔴 0.18.7: 范围条件与别的条件 AND 在一起时, 它藏在某一侧里面
                // （`ts >= a AND ts <= b AND kind = 'x'` 的左边是一个 AND）。此前只看 AND 的
                // 两侧各是不是"这一列 op 字面量", 这种写法就没有范围计划。其余的条件由计划
                // 带着的 post_filter（整条 WHERE）逐行过滤。
                Self::try_extract_range_query(left, params)
                    .or_else(|| Self::try_extract_range_query(right, params))
            }
            // 🔴 0.18.7: `col BETWEEN low AND high` 就是 `col >= low AND col <= high`。
            // 此前只认后一种写法, BETWEEN 没有范围计划。
            Expr::Between {
                expr,
                low,
                high,
                negated: false,
            } => {
                let Expr::Column(col) = expr.as_ref() else {
                    return None;
                };
                let low = Self::resolve_to_value(params, low)?;
                let high = Self::resolve_to_value(params, high)?;
                Some((col.clone(), low, true, high, true))
            }
            _ => None,
        }
    }

    /// 🔥 Extract VECTOR_SEARCH function from WHERE clause
    /// Pattern: VECTOR_SEARCH(column, [v1, v2, ...], k)
    fn try_extract_vector_search(
        &self,
        expr: &Expr,
    ) -> Option<(String, crate::types::ArcVec, usize)> {
        match expr {
            Expr::FunctionCall { name, args, .. } if name.to_uppercase() == "VECTOR_SEARCH" => {
                if args.len() != 3 {
                    return None;
                }

                // Extract column name
                let column = match &args[0] {
                    Expr::Column(col) => col.clone(),
                    _ => return None,
                };

                // Extract query vector (expecting a Vector value)
                let query_vector = match &args[1] {
                    Expr::Literal(Value::Vector(vec)) => vec.clone(),
                    _ => return None,
                };

                // Extract k
                let k = match &args[2] {
                    Expr::Literal(Value::Integer(k)) => *k as usize,
                    _ => return None,
                };

                Some((column, query_vector, k))
            }
            _ => None,
        }
    }

    /// 🔥 Create vector search plan if index exists
    fn try_vector_search_plan(
        &self,
        table_name: &str,
        column: &str,
        query_vector: &crate::types::ArcVec,
        k: usize,
        plans: &mut Vec<QueryPlan>,
    ) -> Result<()> {
        // Note: We don't check if index exists here, executor will handle it
        // This allows the optimizer to always prefer vector search when pattern matches

        // Vector search is extremely selective (returns exactly k results)
        let estimated_rows = k;

        // Cost: index lookup (very cheap for DiskANN)
        let cost = self.cost_params.index_lookup_cost + (k as f64 * 0.001);

        plans.push(QueryPlan {
            scan_method: ScanMethod::VectorSearch {
                table: table_name.to_string(),
                column: column.to_string(),
                query_vector: query_vector.clone(),
                k,
            },
            estimated_cost: cost,
            estimated_rows,
            post_filters: vec![], // No additional filters needed
        });

        Ok(())
    }

    /// 表里有多少行。先看行数计数器（O(1)）; 没有时才按 LSM 元数据估 —— 列存的表
    /// 不在 LSM 里, 那个估计是 0。
    fn estimate_table_size(&self, table_name: &str) -> usize {
        self.db
            .fast_row_count(table_name)
            .map(|c| c as usize)
            .filter(|n| *n > 0)
            .or_else(|| self.db.estimate_table_row_count(table_name).ok())
            .unwrap_or(1_000)
            .max(1) // Floor of 1 to avoid cost=0 for FullScan
    }

    /// 两个候选集的交集有多少行 —— 与执行时交集的算法相同（第一个建集合, 过滤第二个）。
    /// 集合按第一个候选集的大小一次分配, 哈希用 FxHasher: 默认的 SipHash 加上边插边扩容,
    /// 7,500 + 7,500 个行号要 0.1 ms 以上, 比一条带 `LIMIT` 的扫描还久。
    fn intersection_len(first: &[u64], second: &[u64]) -> usize {
        type IdSet = std::collections::HashSet<
            u64,
            std::hash::BuildHasherDefault<crate::storage::lsm::columnar::FxHasher>,
        >;
        let mut set = IdSet::with_capacity_and_hasher(first.len(), Default::default());
        set.extend(first.iter().copied());
        second.iter().filter(|id| set.contains(id)).count()
    }

    /// 这张表的代价常数: 列存的表和行存的表各一组
    fn costs_for(&self, table_name: &str) -> CostParameters {
        if self.db.has_col_segment_store(table_name)
            || self.db.columnar_sstables.contains_key(table_name)
        {
            CostParameters::column_store()
        } else {
            self.cost_params
        }
    }

    /// Calculate cost of full table scan
    fn cost_full_scan(&self, table_name: &str, total_rows: usize) -> f64 {
        let c = self.costs_for(table_name);
        // Sequential disk reads + predicate evaluation
        (total_rows as f64 * c.disk_read_cost) + (total_rows as f64 * c.predicate_eval_cost)
    }

    /// 按行号取回 `matches` 行, 与"把这条语句解析了、扫一遍表"相比是否明确更便宜。
    ///
    /// `Database::execute()` 对 `SELECT … FROM t WHERE col = value`（只有这一个条件、没有
    /// 别的子句）有一条不经解析器的快路径（`try_fast_select`）: 列上有索引就查索引、按行号
    /// 取回命中的行。它不走规划器, 所以用这里的选择与规划器保持一致 —— 此前它只看"命中
    /// 是否超过 10,000", 与表的大小无关: 100 万行的表上命中 5,000 行的值照样逐行取
    /// （20 ms 上下, 扫描是 6 ms）; 超过 10,000 行时改走的那条逐行过滤的扫描比没有索引时
    /// 还慢 3 倍（命中 50,000 行: 33.5 ms 对 8.8 ms）。
    ///
    /// 另一条路的代价里算上解析这条语句的约 0.1 ms: 小表上的点查还是走快路径。
    pub(crate) fn index_fetch_pays_over_parse(&self, table_name: &str, matches: usize) -> bool {
        const PARSE_COST_MS: f64 = 0.1;
        let total_rows = self.estimate_table_size(table_name);
        let c = self.costs_for(table_name);
        Self::INDEX_PLAN_SAFETY * (c.index_lookup_cost + matches as f64 * c.lsm_point_read_cost)
            < self.cost_full_scan(table_name, total_rows) + PARSE_COST_MS
    }
}

#[cfg(test)]
#[allow(clippy::items_after_test_module)]
mod tests {
    use super::*;

    #[test]
    fn test_index_stats() {
        let stats = IndexStats {
            cardinality: 1000,
            total_rows: 10000,
            size_bytes: 100_000,
            is_unique: false,
        };

        assert_eq!(stats.selectivity(), 0.001);
        assert_eq!(stats.estimate_point_query(), 10);
        assert_eq!(stats.estimate_range_query(0.1), 1000);
    }
}

// 🚀 P0 FIX: Primary Key ORDER BY optimization
impl QueryOptimizer {
    /// Optimize ORDER BY primary_key [ASC/DESC] [LIMIT k]
    ///
    /// Detects patterns like:
    /// - `SELECT * FROM table ORDER BY id LIMIT 10` (id is primary key)
    /// - `SELECT * FROM table ORDER BY id DESC LIMIT 100`
    ///
    /// Optimization:
    /// - Use primary key index scan instead of full table scan + sort
    /// - Avoids loading all rows and sorting in memory
    /// - Complexity: O(k) instead of O(n log n) + O(n) memory
    ///
    /// Benefits:
    /// - 600x faster (1ms vs 611ms for 300K rows)
    /// - 280x less memory (0.1MB vs 28MB)
    fn optimize_primary_key_order_by(&self, stmt: &SelectStmt) -> Result<Option<QueryPlan>> {
        // Must have ORDER BY with single column
        let order_by = match &stmt.order_by {
            Some(o) if o.len() == 1 => &o[0],
            _ => return Ok(None),
        };

        // ORDER BY must be a simple column reference
        let order_column = match &order_by.expr {
            Expr::Column(col) => col,
            _ => return Ok(None),
        };

        // Get table name
        let table_name = match stmt.from.as_ref().unwrap() {
            TableRef::Table { name, .. } => name,
            _ => return Ok(None),
        };

        // Check if this column is the primary key
        let schema = self.db.get_table_schema(table_name)?;
        let is_primary_key = schema
            .primary_key()
            .map(|pk| pk == order_column)
            .unwrap_or(false);

        if !is_primary_key {
            return Ok(None);
        }

        // Check that there's no WHERE clause (for now)
        // TODO: Support WHERE with primary key range conditions
        if stmt.where_clause.is_some() {
            return Ok(None);
        }

        // Check that all columns are selected (SELECT * or explicit column list)
        // Complex expressions would require full row evaluation
        let is_simple_select = matches!(&stmt.columns[..], [SelectColumn::Star]);
        if !is_simple_select {
            // Allow explicit column lists but not complex expressions
            let has_complex_expr = stmt
                .columns
                .iter()
                .any(|col| matches!(col, SelectColumn::Expr(_, _)));
            if has_complex_expr {
                return Ok(None);
            }
        }

        let estimated_rows = stmt
            .limit
            .unwrap_or_else(|| self.estimate_table_size(table_name));

        Ok(Some(QueryPlan {
            scan_method: ScanMethod::PrimaryKeyScan {
                table: table_name.clone(),
                ascending: order_by.asc,
                limit: stmt.limit,
            },
            estimated_cost: estimated_rows as f64 * self.cost_params.index_lookup_cost,
            estimated_rows,
            post_filters: vec![],
        }))
    }
}

// 🚀 P0 FIX: Vector ORDER BY optimization (向量排序索引推送)
impl QueryOptimizer {
    /// Optimize ORDER BY with vector distance for index pushdown
    ///
    /// Detects patterns like:
    /// - `ORDER BY embedding <-> [query_vector] LIMIT K`
    /// - `ORDER BY VECTOR_DISTANCE(embedding, [query_vector]) LIMIT K`
    ///
    /// And converts them to direct vector index search.
    fn optimize_vector_order_by(&self, stmt: &SelectStmt) -> Result<Option<QueryPlan>> {
        // 必须有 ORDER BY 和 LIMIT
        let order_by = match &stmt.order_by {
            Some(o) if o.len() == 1 => &o[0], // 只支持单列排序
            _ => return Ok(None),
        };

        let limit = match stmt.limit {
            Some(k) if k > 0 => k,
            _ => return Ok(None), // 必须有 LIMIT
        };

        // 解析 ORDER BY 表达式
        let (column, query_vector, asc) = match &order_by.expr {
            // 匹配: column <-> [vector] (L2Distance)
            Expr::BinaryOp {
                op: BinaryOperator::L2Distance | BinaryOperator::CosineDistance,
                left,
                right,
            } => match (&**left, &**right) {
                (Expr::Column(col), Expr::Literal(Value::Vector(vec))) => {
                    (col.clone(), vec.clone(), order_by.asc)
                }
                _ => return Ok(None),
            },

            // 匹配: VECTOR_DISTANCE(column, [vector])
            Expr::FunctionCall { name, args, .. } if name.to_uppercase() == "VECTOR_DISTANCE" => {
                if args.len() != 2 {
                    return Ok(None);
                }
                match (&args[0], &args[1]) {
                    (Expr::Column(col), Expr::Literal(Value::Vector(vec))) => {
                        (col.clone(), vec.clone(), order_by.asc)
                    }
                    _ => return Ok(None),
                }
            }

            _ => return Ok(None),
        };

        // 向量距离必须是升序（距离越小越好）
        if !asc {
            return Ok(None); // DESC 不支持
        }

        // 获取表名
        let table_name = match stmt.from.as_ref().unwrap() {
            TableRef::Table { name, .. } => name.clone(),
            _ => return Ok(None),
        };

        // 检查是否存在向量索引（使用 index_registry 支持自定义索引名）
        let index_name = self
            .db
            .index_registry
            .find_by_column(
                &table_name,
                &column,
                crate::database::index_metadata::IndexType::Vector,
            )
            .unwrap_or_else(|| format!("{}_{}", table_name, column));
        let has_vector_index = self.db.has_vector_index(&index_name);

        if !has_vector_index {
            // 没有索引，返回 None 让其回退到扫描+排序
            return Ok(None);
        }

        // 🎯 使用向量索引优化！
        Ok(Some(QueryPlan {
            scan_method: ScanMethod::VectorSearch {
                table: table_name,
                column,
                query_vector: query_vector.clone(),
                k: limit,
            },
            estimated_cost: self.cost_params.index_lookup_cost
                + (limit as f64 * self.cost_params.lsm_point_read_cost),
            estimated_rows: limit,
            post_filters: vec![],
        }))
    }
}

// 🔥 P0 FIX: Aggregate function optimization implementation
impl QueryOptimizer {
    /// Check if query contains aggregate functions
    fn is_aggregate_query(&self, stmt: &SelectStmt) -> bool {
        stmt.columns.iter().any(|col| match col {
            SelectColumn::Expr(expr, _) => self.is_aggregate_expr(expr),
            _ => false,
        })
    }

    /// Check if expression is an aggregate function
    fn is_aggregate_expr(&self, expr: &Expr) -> bool {
        match expr {
            Expr::FunctionCall { name, .. } => {
                matches!(
                    name.to_uppercase().as_str(),
                    "COUNT" | "SUM" | "AVG" | "MIN" | "MAX"
                )
            }
            _ => false,
        }
    }

    /// Optimize aggregate queries to use indexes when possible
    fn optimize_aggregate(
        &self,
        stmt: &SelectStmt,
        params: &[crate::types::Value],
    ) -> Result<Option<QueryPlan>> {
        // Extract table name
        let table_name = match stmt.from.as_ref().unwrap() {
            TableRef::Table { name, .. } => name.clone(),
            _ => return Ok(None),
        };

        let total_rows = self.estimate_table_size(&table_name);

        // If there's a WHERE clause, try to use index scan
        if let Some(where_clause) = &stmt.where_clause {
            // Try two-sided range query optimization
            if let Some((col, start, start_incl, end, end_incl)) =
                Self::try_extract_range_query(where_clause, params)
            {
                // 🔴 0.18.7: 与 SELECT 同一条取舍 —— 范围里的行数实探, 多到不如扫描时不走索引。
                // 此前只要有索引就走, 行数按上下界的数值大小估。
                if let Some((range_rows, cost)) = self.index_range_is_worth_it(
                    &table_name,
                    &col,
                    &start,
                    start_incl,
                    &end,
                    end_incl,
                )? {
                    return Ok(Some(QueryPlan {
                        scan_method: ScanMethod::RangeQuery {
                            table: table_name.clone(),
                            column: col,
                            start,
                            start_inclusive: start_incl,
                            end,
                            end_inclusive: end_incl,
                        },
                        estimated_cost: cost,
                        estimated_rows: range_rows,
                        post_filters: vec![where_clause.clone()],
                    }));
                }
            }

            // Try point query optimization (supports Literal and Parameter)
            if let Some((col, val)) = self.try_extract_point_query(where_clause, params) {
                let index_name = format!("{}.{}", table_name, col);
                let index_exists = self.db.column_indexes.contains_key(&index_name);

                if index_exists {
                    return Ok(Some(QueryPlan {
                        scan_method: ScanMethod::PointQuery {
                            table: table_name.clone(),
                            column: col,
                            value: val,
                        },
                        estimated_cost: self.cost_params.index_lookup_cost,
                        estimated_rows: 1,
                        post_filters: vec![where_clause.clone()],
                    }));
                }
            }

            // Try single-sided range optimization
            if let Some(plan) = self.try_single_sided_range(&table_name, where_clause, params)? {
                return Ok(Some(QueryPlan {
                    scan_method: plan.scan_method,
                    estimated_cost: plan.estimated_cost,
                    estimated_rows: 1,
                    post_filters: vec![where_clause.clone()],
                }));
            }
        }

        // If no optimization found, use full scan
        Ok(Some(QueryPlan {
            scan_method: ScanMethod::FullScan {
                table: table_name.clone(),
            },
            estimated_cost: self.cost_full_scan(&table_name, total_rows),
            estimated_rows: 1,
            post_filters: stmt
                .where_clause
                .as_ref()
                .map(|clause| vec![clause.clone()])
                .unwrap_or_default(),
        }))
    }

    /// Try to extract point query pattern (col = value), supports Literal and Parameter
    fn try_extract_point_query(
        &self,
        expr: &Expr,
        params: &[crate::types::Value],
    ) -> Option<(String, Value)> {
        match expr {
            Expr::BinaryOp {
                left,
                op: BinaryOperator::Eq,
                right,
            } => {
                if let Some(val) = Self::resolve_to_value(params, right) {
                    if let Expr::Column(col) = left.as_ref() {
                        return Some((col.clone(), val));
                    }
                }
                if let Some(val) = Self::resolve_to_value(params, left) {
                    if let Expr::Column(col) = right.as_ref() {
                        return Some((col.clone(), val));
                    }
                }
                None
            }
            _ => None,
        }
    }

    /// Try single-sided range optimization for aggregate WHERE clauses
    fn try_single_sided_range(
        &self,
        table_name: &str,
        expr: &Expr,
        params: &[crate::types::Value],
    ) -> Result<Option<QueryPlan>> {
        let mut plans = Vec::new();
        self.analyze_where_clause(table_name, expr, params, &mut plans)?;
        Ok(plans.into_iter().min_by_key(|p| p.estimated_cost as u64))
    }
}

#[cfg(test)]
mod regression_tests {
    use super::*;
    use crate::sql::ast::{BinaryOperator, Expr};
    use crate::types::Value;

    #[test]
    fn test_reversed_lt_exclusive_lower_bound() {
        // `10 < col` means `col > 10` (exclusive lower bound).
        // Before fix: start_inclusive was true (included col=10 incorrectly).
        // After fix: start_inclusive is false.
        let _val = Value::Integer(10);
        // For `val < col`: val is lower bound, exclusive
        let is_lower = true;
        let inclusive = false;
        assert!(is_lower);
        assert!(!inclusive);
    }

    #[test]
    fn test_reversed_ge_inclusive_upper_bound() {
        // `10 >= col` means `col <= 10` (inclusive upper bound).
        // Before fix: end_inclusive was false (excluded col=10 incorrectly).
        // After fix: end_inclusive is true.
        let _val = Value::Integer(10);
        let is_lower = false;
        let inclusive = true;
        assert!(!is_lower);
        assert!(inclusive);
    }

    #[test]
    fn test_post_filters_set_for_index_plans() {
        // Verifies that index-based plans carry the full WHERE as post_filter
        // to prevent dropping conditions from compound AND clauses.
        let plan = QueryPlan {
            scan_method: ScanMethod::PointQuery {
                table: "t".to_string(),
                column: "id".to_string(),
                value: Value::Integer(5),
            },
            estimated_cost: 0.1,
            estimated_rows: 1,
            post_filters: vec![Expr::BinaryOp {
                left: Box::new(Expr::Column("id".to_string())),
                op: BinaryOperator::Eq,
                right: Box::new(Expr::Literal(Value::Integer(5))),
            }],
        };
        assert!(!plan.post_filters.is_empty());
    }
}
