use super::ast::*;
/// SQL Parser - converts tokens into AST
use super::token::{Token, TokenType};
use crate::error::{MoteDBError, Result};
use crate::types::{ArcBytes, Value};

pub struct Parser {
    tokens: Vec<Token>,
    position: usize,
    /// Auto-increment counter for unnamed ? parameters
    next_param_idx: usize,
    /// Recursion depth guard for expression parsing (prevents stack overflow)
    recursion_depth: usize,
}

/// Maximum recursion depth for parenthesized / unary expressions. Kept low
/// because each level consumes several parser stack frames and test/runtime
/// threads often have small stacks (~512KB). 64 levels covers any realistic
/// SQL expression while bounding worst-case stack usage to a few hundred KB.
/// 表达式嵌套深度上限。每层守卫计数对应 parse_expr → parse_prefix →
/// (向量字面量/CASE/子查询) 一条约 40KB 栈帧的递归链 —— 10 层 ≈ 400KB,
/// 在 macOS CI 的 512KB 测试线程栈内安全(v0.12.3 在 CI 上以 64 层上限
/// 栈溢出 SIGABRT 实抓; 真实 SQL 的表达式嵌套极少超过 5 层)。
const MAX_RECURSION_DEPTH: usize = 10;

/// 🔴 0.18.8: the most operators one chain may have at one level of an
/// expression (`MAX_RECURSION_DEPTH` guards parentheses, unary operators and
/// CASE; a chain of binary operators recursed nowhere while parsing, so no
/// guard saw it). Every operator nests the tree one level deeper and every walk
/// of the tree recurses per level: in a debug build a thousand terms ran out
/// of an 8 MB stack, and a 150-term AND chain out of a 2 MB one. Fifty with up
/// to ten parentheses around it stays under a megabyte. AND and OR chains are
/// balanced and are not subject to it.
const MAX_OPERATOR_CHAIN: usize = 50;

/// `(a OR b) OR c` for three operands — as left-leaning as before — and
/// `((a OR b) OR (c OR d)) OR e` for five: each pass pairs neighbours.
fn balance_logical_chain(op: BinaryOperator, operands: Vec<Expr>) -> Expr {
    let mut level = operands;
    debug_assert!(!level.is_empty());
    while level.len() > 1 {
        let mut next = Vec::with_capacity(level.len().div_ceil(2));
        let mut rest = level.into_iter();
        while let Some(left) = rest.next() {
            match rest.next() {
                Some(right) => next.push(Expr::BinaryOp {
                    left: Box::new(left),
                    op: op.clone(),
                    right: Box::new(right),
                }),
                None => next.push(left),
            }
        }
        level = next;
    }
    level.pop().expect("a chain has its first operand")
}
/// Maximum identifier length (table/column names) — prevents DoS via memory exhaustion
const MAX_IDENTIFIER_LENGTH: usize = 4096;

/// Precedence of postfix operators (IS NULL, IN, LIKE, BETWEEN). Per SQL
/// standard these bind at the same level as comparison operators (=, <, >),
/// lower than arithmetic (Add/Sub=4, Mul/Div/Mod=5) and higher than NOT/AND/OR.
/// This makes `a + b IS NULL` parse as `(a + b) IS NULL`, not `a + (b IS NULL)`.
const POSTFIX_PRECEDENCE: u8 = 3;

/// MATCH query text → (query, is_phrase). A query wrapped in double quotes
/// (`"machine learning"`) is a phrase: the quotes are stripped and the
/// executor verifies adjacency via positions. Shared by both MATCH forms.
fn split_match_phrase(query: String) -> (String, bool) {
    let phrase = query.len() >= 2 && query.starts_with('"') && query.ends_with('"');
    if phrase {
        (query[1..query.len() - 1].to_string(), true)
    } else {
        (query, false)
    }
}

impl Parser {
    pub fn new(tokens: Vec<Token>) -> Self {
        Self {
            tokens,
            position: 0,
            next_param_idx: 1,
            recursion_depth: 0,
        }
    }

    /// Parse a SQL statement
    pub fn parse(&mut self) -> Result<Statement> {
        // 🆕 WITH clause — parsed once at the top so the CTEs are visible to
        // both halves of a UNION. Returns (ctes, is_recursive_marker).
        let (mut ctes, with_recursive) = if matches!(self.current().token_type, TokenType::With) {
            self.parse_with_clause()?
        } else {
            (Vec::new(), false)
        };

        let stmt = match &self.current().token_type {
            TokenType::Select => {
                // 🔑 SQL set-op precedence: INTERSECT binds tighter than
                // UNION/EXCEPT. So `A UNION B INTERSECT C` parses as
                // `A UNION (B INTERSECT C)`, not `(A UNION B) INTERSECT C`.
                //
                // Strategy: parse the first operand as an INTERSECT-chain
                // (parse_intersect_seq handles `SELECT [INTERSECT SELECT]*`),
                // then left-associatively fold UNION/EXCEPT over it, where each
                // right operand is again an INTERSECT-chain. Trailing ORDER BY /
                // LIMIT / OFFSET are attached to the outermost node.
                let first = self.parse_intersect_seq()?;
                if matches!(
                    self.current().token_type,
                    TokenType::Union | TokenType::Except
                ) {
                    let mut left_stmt: Statement = first;
                    loop {
                        let (op, all) = match self.current().token_type {
                            TokenType::Union => {
                                self.advance();
                                let all = if matches!(self.current().token_type, TokenType::All) {
                                    self.advance();
                                    true
                                } else {
                                    false
                                };
                                (SetOp::Union, all)
                            }
                            TokenType::Except => {
                                self.advance();
                                (SetOp::Except, false)
                            }
                            _ => break,
                        };
                        // Right operand: an INTERSECT chain (higher precedence).
                        let right = self.parse_intersect_seq()?;
                        left_stmt = Statement::SetOp {
                            left: Box::new(left_stmt),
                            right: Box::new(right),
                            op,
                            all,
                            ctes: Vec::new(),
                            with_recursive: false,
                            order_by: None,
                            limit: None,
                            offset: None,
                        };
                    }
                    // Attach CTEs + trailing clauses to the outermost SetOp.
                    let (order_by, limit, offset, lp, op) = self.parse_trailing_clauses()?;
                    if lp.is_some() || op.is_some() {
                        return Err(self.error(
                            "parameterized LIMIT/OFFSET is not supported on UNION/EXCEPT/INTERSECT results",
                        ));
                    }
                    if let Statement::SetOp {
                        ctes: ref mut c,
                        order_by: ref mut o,
                        limit: ref mut l,
                        offset: ref mut off,
                        ..
                    } = &mut left_stmt
                    {
                        *c = std::mem::take(&mut ctes);
                        *o = order_by;
                        *l = limit;
                        *off = offset;
                    }
                    left_stmt
                } else if let Statement::Select { stmt, .. } = &first {
                    // No UNION/EXCEPT followed. If the first was just a plain
                    // SELECT (no INTERSECT), attach trailing clauses to it.
                    let mut select = stmt.clone();
                    let (order_by, limit, offset, lp, op) = self.parse_trailing_clauses()?;
                    select.order_by = order_by;
                    select.limit = limit;
                    select.offset = offset;
                    select.limit_param = lp;
                    select.offset_param = op;
                    Statement::Select {
                        stmt: select,
                        ctes: std::mem::take(&mut ctes),
                        with_recursive,
                    }
                } else {
                    // First was an INTERSECT chain (no UNION/EXCEPT): attach
                    // CTEs + trailing clauses to the outermost INTERSECT SetOp.
                    let (order_by, limit, offset, lp, op) = self.parse_trailing_clauses()?;
                    if lp.is_some() || op.is_some() {
                        return Err(self.error(
                            "parameterized LIMIT/OFFSET is not supported on UNION/EXCEPT/INTERSECT results",
                        ));
                    }
                    let mut left_stmt = first;
                    if let Statement::SetOp {
                        ctes: ref mut c,
                        order_by: ref mut o,
                        limit: ref mut l,
                        offset: ref mut off,
                        ..
                    } = &mut left_stmt
                    {
                        *c = std::mem::take(&mut ctes);
                        *o = order_by;
                        *l = limit;
                        *off = offset;
                    }
                    left_stmt
                }
            }
            TokenType::Insert => Statement::Insert(self.parse_insert()?),
            // EXPLAIN <statement>: recursively parse the explained statement.
            TokenType::Explain => {
                self.advance();
                let inner = self.parse()?;
                Statement::Explain(Box::new(inner))
            }
            TokenType::Update => Statement::Update(self.parse_update()?),
            TokenType::Delete => Statement::Delete(self.parse_delete()?),
            TokenType::Create => self.parse_create()?,
            TokenType::Drop => self.parse_drop()?,
            TokenType::Alter => Statement::AlterTable(self.parse_alter_table()?),
            TokenType::Begin => self.parse_begin()?,
            TokenType::Commit => self.parse_commit()?,
            TokenType::Rollback => self.parse_rollback()?,
            TokenType::Savepoint => self.parse_savepoint()?,
            TokenType::Release => self.parse_release()?,
            TokenType::Show => self.parse_show()?,
            TokenType::Describe | TokenType::Desc => self.parse_describe()?,
            TokenType::Identifier(ref w) if w.eq_ignore_ascii_case("EXPORT") => {
                // 🔖 EXPORT DATASET 'name' TO 'path' | EXPORT DB TO 'path' [COMPRESSED]
                self.advance();
                if matches!(&self.current().token_type, TokenType::Identifier(ref d) if d.eq_ignore_ascii_case("DB")) {
                    self.advance();
                    if !matches!(&self.current().token_type, TokenType::Identifier(ref t) if t.eq_ignore_ascii_case("TO"))
                    {
                        return Err(self.error("Expected TO after EXPORT DB"));
                    }
                    self.advance();
                    let path = match self.current().token_type.clone() {
                        TokenType::String(p) => {
                            self.advance();
                            p
                        }
                        _ => {
                            return Err(
                                self.error("Expected destination path string after EXPORT DB TO")
                            )
                        }
                    };
                    let compressed = if matches!(&self.current().token_type, TokenType::Identifier(ref c) if c.eq_ignore_ascii_case("COMPRESSED"))
                    {
                        self.advance();
                        true
                    } else {
                        false
                    };
                    Statement::ExportDb { path, compressed }
                } else if matches!(&self.current().token_type, TokenType::Identifier(ref d) if d.eq_ignore_ascii_case("DATASET"))
                {
                    self.advance();
                    let name = match self.current().token_type.clone() {
                        TokenType::String(n) => {
                            self.advance();
                            n
                        }
                        TokenType::Identifier(n) => {
                            self.advance();
                            n
                        }
                        _ => {
                            return Err(self.error("Expected dataset name after EXPORT DATASET"))
                        }
                    };
                    if !matches!(&self.current().token_type, TokenType::Identifier(ref t) if t.eq_ignore_ascii_case("TO"))
                    {
                        return Err(self.error("Expected TO after EXPORT DATASET name"));
                    }
                    self.advance();
                    let path = match self.current().token_type.clone() {
                        TokenType::String(p) => {
                            self.advance();
                            p
                        }
                        _ => return Err(self.error("Expected destination path string after TO")),
                    };
                    Statement::ExportDataset { name, path }
                } else if matches!(&self.current().token_type, TokenType::Identifier(ref l) if l.eq_ignore_ascii_case("LEROBOT"))
                {
                    // 🔖 EXPORT LEROBOT t TO 'dir' [FPS n] [TASKS col]
                    self.advance();
                    let table = match self.current().token_type.clone() {
                        TokenType::Identifier(t) => {
                            self.advance();
                            t
                        }
                        _ => {
                            return Err(
                                self.error("Expected table name after EXPORT LEROBOT")
                            )
                        }
                    };
                    if !matches!(&self.current().token_type, TokenType::Identifier(ref t) if t.eq_ignore_ascii_case("TO"))
                    {
                        return Err(self.error("Expected TO after EXPORT LEROBOT table"));
                    }
                    self.advance();
                    let path = match self.current().token_type.clone() {
                        TokenType::String(p) => {
                            self.advance();
                            p
                        }
                        _ => {
                            return Err(
                                self.error("Expected destination directory string after TO")
                            )
                        }
                    };
                    let mut fps = None;
                    let mut task_column = None;
                    loop {
                        if matches!(&self.current().token_type, TokenType::Identifier(ref k) if k.eq_ignore_ascii_case("FPS"))
                        {
                            self.advance();
                            fps = Some(match self.current().token_type.clone() {
                                TokenType::PureInteger(n) => {
                                    self.advance();
                                    if n <= 0 {
                                        return Err(self.error("FPS expects a positive integer"));
                                    }
                                    n as u32
                                }
                                _ => {
                                    return Err(
                                        self.error("Expected integer after FPS")
                                    )
                                }
                            });
                        } else if matches!(&self.current().token_type, TokenType::Identifier(ref k) if k.eq_ignore_ascii_case("TASKS"))
                        {
                            self.advance();
                            task_column = Some(match self.current().token_type.clone() {
                                TokenType::Identifier(c) => {
                                    self.advance();
                                    c
                                }
                                _ => {
                                    return Err(
                                        self.error("Expected column name after TASKS")
                                    )
                                }
                            });
                        } else {
                            break;
                        }
                    }
                    Statement::ExportLerobot { table, path, fps, task_column }
                } else if matches!(&self.current().token_type, TokenType::Table)
                    || matches!(&self.current().token_type, TokenType::Identifier(ref t) if t.eq_ignore_ascii_case("TABLE"))
                {
                    // 🔖 EXPORT TABLE t TO 'path.parquet' (parquet dump).
                    // TABLE is a keyword token, but accept a plain identifier
                    // too in case tokenization rules change.
                    self.advance();
                    let table = match self.current().token_type.clone() {
                        TokenType::Identifier(t) => {
                            self.advance();
                            t
                        }
                        _ => return Err(self.error("Expected table name after EXPORT TABLE")),
                    };
                    if !matches!(&self.current().token_type, TokenType::Identifier(ref t) if t.eq_ignore_ascii_case("TO"))
                    {
                        return Err(self.error("Expected TO after EXPORT TABLE name"));
                    }
                    self.advance();
                    let path = match self.current().token_type.clone() {
                        TokenType::String(p) => {
                            self.advance();
                            p
                        }
                        _ => return Err(self.error("Expected destination path string after TO")),
                    };
                    Statement::ExportTable { table, path }
                } else {
                    return Err(self.error("Expected TABLE, DATASET or DB after EXPORT"));
                }
            }
            TokenType::Identifier(ref w) if w.eq_ignore_ascii_case("IMPORT") => {
                // 🔖 IMPORT PARQUET 'path' INTO table
                self.advance();
                if !matches!(&self.current().token_type, TokenType::Identifier(ref f) if f.eq_ignore_ascii_case("PARQUET"))
                {
                    return Err(self.error("Expected PARQUET after IMPORT"));
                }
                self.advance();
                let path = match self.current().token_type.clone() {
                    TokenType::String(p) => {
                        self.advance();
                        p
                    }
                    _ => return Err(self.error("Expected source path string after IMPORT PARQUET")),
                };
                if !matches!(&self.current().token_type, TokenType::Into)
                    && !matches!(&self.current().token_type, TokenType::Identifier(ref t) if t.eq_ignore_ascii_case("INTO"))
                {
                    return Err(self.error("Expected INTO after IMPORT PARQUET path"));
                }
                self.advance();
                let table = match self.current().token_type.clone() {
                    TokenType::Identifier(t) => {
                        self.advance();
                        t
                    }
                    _ => return Err(self.error("Expected table name after INTO")),
                };
                Statement::ImportParquet { path, table }
            }
            _ => return Err(self.error("Expected SELECT, INSERT, UPDATE, DELETE, CREATE, DROP, ALTER, SHOW, DESCRIBE, BEGIN, COMMIT, or ROLLBACK")),
        };

        // Reject WITH attached to a non-query statement. (Also catches the
        // case where the parser advanced past WITH but didn't consume ctes.)
        if !ctes.is_empty() {
            return Err(
                self.error("WITH clause is only valid before SELECT (or SELECT ... UNION ...)")
            );
        }

        // Optionally consume semicolon
        if matches!(self.current().token_type, TokenType::Semicolon) {
            self.advance();
        }

        // Reject multiple statements (security: prevents silent truncation)
        if !matches!(self.current().token_type, TokenType::Eof) {
            return Err(self
                .error("Multiple statements are not supported; unexpected input after statement"));
        }

        Ok(stmt)
    }

    /// Parse SELECT statement (without trailing ORDER BY/LIMIT/OFFSET — those
    /// are handled by parse_select which calls this then appends trailing
    /// clauses). Splitting lets the set-op parser consume the trailing clauses
    /// once at the outermost level (per SQL standard) instead of attaching them
    /// to the rightmost branch.
    fn parse_select_core(&mut self) -> Result<SelectStmt> {
        self.expect(TokenType::Select)?;

        // Parse DISTINCT (optional)
        let distinct = self.match_token(TokenType::Distinct);

        // Parse columns
        let columns = self.parse_select_columns()?;

        // FROM clause (optional - for queries like SELECT LAST_INSERT_ID())
        let from = if self.match_token(TokenType::From) {
            Some(self.parse_table_ref()?)
        } else {
            None
        };

        // WHERE clause (optional)
        let where_clause = if self.match_token(TokenType::Where) {
            Some(self.parse_expr(0)?)
        } else {
            None
        };

        // GROUP BY clause (optional). Items may be column names, SELECT
        // aliases, or full expressions (`GROUP BY sid, TIME_BUCKET('5s', ts)`)
        // — non-column items are stored under the expression's canonical name
        // (same form the SELECT list uses), which the executor resolves back
        // to the projected expression.
        let group_by = if self.match_token(TokenType::Group) {
            self.expect(TokenType::By)?;
            Some(self.parse_group_by_items()?)
        } else {
            None
        };

        // HAVING clause (optional, requires GROUP BY)
        let having = if self.match_token(TokenType::Having) {
            Some(self.parse_expr(0)?)
        } else {
            None
        };

        // LATEST BY clause (optional)
        let latest_by = if self.match_token(TokenType::Latest) {
            self.expect(TokenType::By)?;
            Some(self.parse_column_list()?)
        } else {
            None
        };

        Ok(SelectStmt {
            distinct,
            columns,
            from,
            where_clause,
            group_by,
            having,
            order_by: None,
            limit: None,
            offset: None,
            limit_param: None,
            offset_param: None,
            latest_by,
        })
    }

    /// Parse a SELECT including its trailing ORDER BY / LIMIT / OFFSET.
    /// Used for standalone SELECTs (no set operator).
    fn parse_select(&mut self) -> Result<SelectStmt> {
        let mut s = self.parse_select_core()?;
        let (order_by, limit, offset, lp, op) = self.parse_trailing_clauses()?;
        s.order_by = order_by;
        s.limit = limit;
        s.offset = offset;
        s.limit_param = lp;
        s.offset_param = op;
        Ok(s)
    }

    /// Parse a single INTERSECT chain as a right operand for UNION/EXCEPT.
    /// Returns a Statement that is either a plain SelectStmt or a nested
    /// SetOp (INTERSECT chain). INTERSECT binds tighter than UNION/EXCEPT, so
    /// it is parsed as the operand of the UNION/EXCEPT loop rather than at the
    /// same level. Trailing ORDER BY/LIMIT/OFFSET are NOT consumed here (they
    /// belong to the outermost node).
    fn parse_intersect_seq(&mut self) -> Result<Statement> {
        if !matches!(self.current().token_type, TokenType::Select) {
            return Err(self.error("Expected SELECT after set operator"));
        }
        let mut right: Statement = Statement::Select {
            stmt: self.parse_select_core()?,
            ctes: Vec::new(),
            with_recursive: false,
        };
        // INTERSECT is left-associative within its own precedence level.
        while matches!(self.current().token_type, TokenType::Intersect) {
            self.advance();
            if !matches!(self.current().token_type, TokenType::Select) {
                return Err(self.error("Expected SELECT after INTERSECT"));
            }
            let next = self.parse_select_core()?;
            right = Statement::SetOp {
                left: Box::new(right),
                right: Box::new(Statement::Select {
                    stmt: next,
                    ctes: Vec::new(),
                    with_recursive: false,
                }),
                op: SetOp::Intersect,
                all: false,
                with_recursive: false,
                ctes: Vec::new(),
                order_by: None,
                limit: None,
                offset: None,
            };
        }
        Ok(right)
    }

    /// Parse the trailing ORDER BY / LIMIT / OFFSET clauses (each optional).
    /// Returns (order_by, limit, offset). Used both by parse_select (standalone
    /// SELECT) and by the set-op parser (to attach these to the outermost node).
    fn parse_trailing_clauses(
        &mut self,
    ) -> Result<(
        Option<Vec<OrderByExpr>>,
        Option<usize>,
        Option<usize>,
        Option<usize>,
        Option<usize>,
    )> {
        let order_by = if self.match_token(TokenType::Order) {
            self.expect(TokenType::By)?;
            Some(self.parse_order_by()?)
        } else {
            None
        };
        // 🔑 J4: `LIMIT ?` / `OFFSET ?` — a Parameter token stores its 1-based
        // index; resolution happens in substitute_params_stmt (SELECT only).
        let limit = if self.match_token(TokenType::Limit) {
            if let TokenType::Parameter(raw) = self.current().token_type {
                self.advance();
                // Same auto-numbering as the expr path: unnamed ? takes the
                // next sequential 1-based index.
                let idx = if raw == 0 {
                    let next = self.next_param_idx;
                    self.next_param_idx += 1;
                    next
                } else {
                    raw
                };
                (None, Some(idx))
            } else {
                (Some(self.parse_usize()?), None)
            }
        } else {
            (None, None)
        };
        let offset = if self.match_token(TokenType::Offset) {
            if let TokenType::Parameter(raw) = self.current().token_type {
                self.advance();
                let idx = if raw == 0 {
                    let next = self.next_param_idx;
                    self.next_param_idx += 1;
                    next
                } else {
                    raw
                };
                (None, Some(idx))
            } else {
                (Some(self.parse_usize()?), None)
            }
        } else {
            (None, None)
        };
        Ok((order_by, limit.0, offset.0, limit.1, offset.1))
    }

    /// Parse a WITH clause: `WITH [RECURSIVE] name [(col, ...)] AS ( SELECT ... ), ...`
    ///
    /// Returns `(Vec<CteDef>, is_recursive)`. The caller is responsible for
    /// attaching the CTEs to the following SELECT/SetOp statement.
    ///
    /// RECURSIVE is accepted syntactically (matches SQL standard) but v1 of
    /// the executor rejects any CTE body that self-references — see
    /// `QueryExecutor::apply_ctes`.
    /// Parse OVER (...) for window functions. Converts FunctionCall → WindowFunction.
    fn parse_window_spec(&mut self, fc: Expr) -> Result<Expr> {
        let (name, args, fc_distinct) = match &fc {
            Expr::FunctionCall {
                name,
                args,
                distinct,
                ..
            } => (name.clone(), args.clone(), *distinct),
            _ => return Ok(fc),
        };
        let func = match name.to_uppercase().as_str() {
            "ROW_NUMBER" => crate::sql::ast::WindowFunc::RowNumber,
            "RANK" => crate::sql::ast::WindowFunc::Rank,
            "DENSE_RANK" => crate::sql::ast::WindowFunc::DenseRank,
            // 🔴 0.18.9: listed in README since the window functions arrived,
            // refused as unsupported until now.
            "NTILE" => {
                if args.len() != 1 {
                    return Err(self.error("NTILE requires exactly 1 argument"));
                }
                // the number of buckets: an integer literal, at least 1 (a
                // whole number written as a float is the number, as in SQLite)
                let buckets = match &args[0] {
                    Expr::Literal(Value::Integer(n)) if *n >= 1 => Some(*n as usize),
                    Expr::Literal(Value::Float(f)) if *f >= 1.0 && f.is_finite() => {
                        Some(*f as usize)
                    }
                    Expr::Literal(_) => {
                        return Err(self.error("NTILE requires a positive integer argument"));
                    }
                    _ => {
                        return Err(self.error("NTILE argument must be an integer literal"));
                    }
                };
                crate::sql::ast::WindowFunc::Ntile {
                    buckets: buckets.unwrap_or(1),
                }
            }
            // 🔑 LAG(expr [, offset [, default]]) — offset defaults to 1,
            // default defaults to NULL. LEAD is the mirror (next row).
            "LAG" | "LEAD" => {
                if args.is_empty() {
                    return Err(self.error(&format!(
                        "{} requires at least 1 argument (expr)", name
                    )));
                }
                let expr = Box::new(args[0].clone());
                let offset = if args.len() >= 2 {
                    // offset must be an integer literal
                    match &args[1] {
                        Expr::Literal(Value::Integer(i)) => Some(*i as usize),
                        _ => return Err(self.error(&format!(
                            "{} offset must be an integer literal", name
                        ))),
                    }
                } else {
                    None
                };
                let default = if args.len() >= 3 {
                    Some(Box::new(args[2].clone()))
                } else {
                    None
                };
                if name.eq_ignore_ascii_case("LAG") {
                    crate::sql::ast::WindowFunc::Lag { expr, offset, default }
                } else {
                    crate::sql::ast::WindowFunc::Lead { expr, offset, default }
                }
            }
            "SUM" | "TOTAL" => Self::parse_window_agg(&args, crate::sql::ast::WindowAggFunc::Sum, fc_distinct),
            "COUNT" => Self::parse_window_agg(&args, crate::sql::ast::WindowAggFunc::Count, fc_distinct),
            "AVG" | "MEAN" => Self::parse_window_agg(&args, crate::sql::ast::WindowAggFunc::Avg, fc_distinct),
            "MIN" => Self::parse_window_agg(&args, crate::sql::ast::WindowAggFunc::Min, fc_distinct),
            "MAX" => Self::parse_window_agg(&args, crate::sql::ast::WindowAggFunc::Max, fc_distinct),
            "FIRST_VALUE" => {
                if args.len() != 1 {
                    return Err(self.error("FIRST_VALUE requires exactly 1 argument"));
                }
                crate::sql::ast::WindowFunc::FirstValue {
                    expr: Box::new(args[0].clone()),
                }
            }
            "LAST_VALUE" => {
                if args.len() != 1 {
                    return Err(self.error("LAST_VALUE requires exactly 1 argument"));
                }
                crate::sql::ast::WindowFunc::LastValue {
                    expr: Box::new(args[0].clone()),
                }
            }
            other => return Err(self.error(&format!(
                "Unsupported window function '{}' (supported: ROW_NUMBER, RANK, DENSE_RANK, NTILE, LAG, LEAD, FIRST_VALUE, LAST_VALUE, SUM, COUNT, AVG, MIN, MAX)", other
            ))),
        };
        self.expect(TokenType::Over)?;
        self.expect(TokenType::LParen)?;
        let mut partition_by = None;
        let mut order_by = None;
        // PARTITION BY col1, col2
        if matches!(self.current().token_type, TokenType::Partition) {
            self.advance();
            self.expect(TokenType::By)?;
            let mut cols = Vec::new();
            loop {
                if let TokenType::Identifier(col) = self.current().token_type.clone() {
                    self.advance();
                    // 🔴 0.18.9: `t.col` / `alias.col` — a column name with its
                    // table. `PARTITION BY t.g` did not parse ("Expected
                    // RParen"); only a bare name did.
                    let col = if matches!(self.current().token_type, TokenType::Dot) {
                        self.advance();
                        match self.current().token_type.clone() {
                            TokenType::Identifier(c) => {
                                self.advance();
                                format!("{col}.{c}")
                            }
                            _ => return Err(self.error("Expected column name after '.'")),
                        }
                    } else {
                        col
                    };
                    cols.push(col);
                    if matches!(self.current().token_type, TokenType::Comma) {
                        self.advance();
                    } else {
                        break;
                    }
                } else {
                    return Err(self.error("Expected column after PARTITION BY"));
                }
            }
            partition_by = Some(cols);
        }
        // ORDER BY expr [ASC|DESC]
        if matches!(self.current().token_type, TokenType::Order) {
            self.advance();
            self.expect(TokenType::By)?;
            let mut ords = Vec::new();
            loop {
                let expr = self.parse_expr(0)?;
                let asc = if matches!(self.current().token_type, TokenType::Desc) {
                    self.advance();
                    false
                } else {
                    if matches!(self.current().token_type, TokenType::Asc) {
                        self.advance();
                    }
                    true
                };
                let nulls_first = self.parse_nulls_preference()?;
                ords.push(crate::sql::ast::OrderByExpr {
                    expr,
                    asc,
                    nulls_first,
                });
                if matches!(self.current().token_type, TokenType::Comma) {
                    self.advance();
                } else {
                    break;
                }
            }
            order_by = Some(ords);
        }
        // ROWS / RANGE frame clause. ROWS/RANGE are not lexer keywords —
        // they arrive as Identifiers (case-preserving), matched
        // case-insensitively. Grammar:
        //   ROWS  BETWEEN b1 AND b2 | ROWS  b1 (end = CURRENT ROW)
        //   RANGE BETWEEN b1 AND b2 | RANGE b1
        let mut frame = None;
        if let TokenType::Identifier(w) = self.current().token_type.clone() {
            let units = match w.to_uppercase().as_str() {
                "ROWS" => crate::sql::ast::FrameUnits::Rows,
                "RANGE" => crate::sql::ast::FrameUnits::Range,
                // GROUPS is a standard frame unit we don't support yet —
                // surface a clear error instead of "expected )".
                "GROUPS" => {
                    return Err(self.error("GROUPS frames are not supported (use ROWS or RANGE)"))
                }
                _ => {
                    self.expect(TokenType::RParen)?;
                    return Ok(Expr::WindowFunction {
                        func,
                        partition_by,
                        order_by,
                        frame: None,
                    });
                }
            };
            self.advance();
            let (start, end) = if self.match_token(TokenType::Between) {
                let s = self.parse_frame_bound()?;
                self.expect(TokenType::And)?;
                let e = self.parse_frame_bound()?;
                (s, e)
            } else {
                (
                    self.parse_frame_bound()?,
                    crate::sql::ast::FrameBound::CurrentRow,
                )
            };
            let f = crate::sql::ast::WindowFrame { units, start, end };
            f.validate().map_err(|e| self.error(&e))?;
            // RANGE with numeric offsets is a value interval on the single
            // ORDER BY key — require that key at parse time.
            if matches!(units, crate::sql::ast::FrameUnits::Range) && f.has_offset() {
                let n_keys = order_by.as_ref().map(|o| o.len()).unwrap_or(0);
                if n_keys != 1 {
                    return Err(
                        self.error("RANGE frame with offset requires exactly one ORDER BY key")
                    );
                }
            }
            frame = Some(Box::new(f));
        }
        self.expect(TokenType::RParen)?;
        Ok(Expr::WindowFunction {
            func,
            partition_by,
            order_by,
            frame,
        })
    }

    /// One frame boundary: UNBOUNDED PRECEDING | UNBOUNDED FOLLOWING |
    /// N PRECEDING | N FOLLOWING | CURRENT ROW. N must be a non-negative
    /// integer literal (INTERVAL offsets are not supported yet). The bound
    /// words stay unreserved — matched via `match_keyword_ident` so a column
    /// named `rows`/`range`/`current` still lexes normally elsewhere.
    fn parse_frame_bound(&mut self) -> Result<crate::sql::ast::FrameBound> {
        if self.match_keyword_ident("UNBOUNDED") {
            if self.match_keyword_ident("PRECEDING") {
                return Ok(crate::sql::ast::FrameBound::UnboundedPreceding);
            }
            self.expect_keyword_ident("FOLLOWING")?;
            return Ok(crate::sql::ast::FrameBound::UnboundedFollowing);
        }
        if self.match_keyword_ident("CURRENT") {
            self.expect_keyword_ident("ROW")?;
            return Ok(crate::sql::ast::FrameBound::CurrentRow);
        }
        match self.current().token_type.clone() {
            TokenType::PureInteger(n) => {
                if n < 0 {
                    return Err(self.error("frame offset must be non-negative"));
                }
                self.advance();
                if self.match_keyword_ident("PRECEDING") {
                    Ok(crate::sql::ast::FrameBound::Preceding(n))
                } else {
                    self.expect_keyword_ident("FOLLOWING")?;
                    Ok(crate::sql::ast::FrameBound::Following(n))
                }
            }
            TokenType::Identifier(w) if w.eq_ignore_ascii_case("interval") => Err(self.error(
                "INTERVAL frame offsets are not supported yet (use an integer offset)",
            )),
            _ => Err(self.error(
                "expected frame bound: UNBOUNDED PRECEDING|FOLLOWING, N PRECEDING|FOLLOWING, or CURRENT ROW",
            )),
        }
    }

    fn parse_with_clause(&mut self) -> Result<(Vec<CteDef>, bool)> {
        self.expect(TokenType::With)?; // consume WITH
        let is_recursive = self.match_token(TokenType::Recursive);

        let mut ctes = Vec::new();
        loop {
            // CTE name
            let name = self.parse_identifier()?;
            // Optional column list: ( col1, col2, ... )
            let columns = if self.match_token(TokenType::LParen) {
                let cols = self.parse_identifier_list()?;
                self.expect(TokenType::RParen)?;
                Some(cols)
            } else {
                None
            };
            // AS
            self.expect(TokenType::As)?;
            // ( SELECT ... [UNION [ALL] SELECT ...] )
            self.expect(TokenType::LParen)?;
            if !matches!(self.current().token_type, TokenType::Select) {
                return Err(self.error("Expected SELECT inside CTE body"));
            }
            // 🔓 v2 CTE bodies may be a UNION/EXCEPT chain, not just a bare
            // SELECT (`WITH x AS (a UNION ALL b)` previously failed to parse
            // with "Expected RParen"). Same precedence folding as the
            // top-level statement parser.
            let body = self.parse_cte_body()?;
            self.expect(TokenType::RParen)?;

            ctes.push(CteDef {
                name,
                columns,
                body,
            });

            // Another CTE?
            if !self.match_token(TokenType::Comma) {
                break;
            }
        }

        Ok((ctes, is_recursive))
    }

    /// Window-aggregate argument parsing: SUM(v) / MIN(v) / COUNT(*) /
    /// COUNT(DISTINCT v) etc. `distinct` mirrors the parsed function call's
    /// own flag (v1 dropped it — COUNT(DISTINCT v) OVER () silently counted
    /// duplicates).
    fn parse_window_agg(
        args: &[Expr],
        func: crate::sql::ast::WindowAggFunc,
        distinct: bool,
    ) -> crate::sql::ast::WindowFunc {
        // COUNT(*) has no argument — args.first() is None.
        let arg = args.first().map(|e| Box::new(e.clone()));
        crate::sql::ast::WindowFunc::Agg {
            func,
            arg,
            distinct,
        }
    }

    /// Parse a CTE body: a SELECT / INTERSECT chain, optionally folded with
    /// left-associative UNION [ALL] / EXCEPT, plus trailing ORDER BY / LIMIT /
    /// OFFSET that belong to the body itself (inside the parens).
    fn parse_cte_body(&mut self) -> Result<Statement> {
        let first = self.parse_intersect_seq()?;
        if !matches!(
            self.current().token_type,
            TokenType::Union | TokenType::Except | TokenType::Order | TokenType::Limit
        ) {
            return Ok(first);
        }
        let mut left_stmt = first;
        while matches!(
            self.current().token_type,
            TokenType::Union | TokenType::Except
        ) {
            let (op, all) = match self.current().token_type {
                TokenType::Union => {
                    self.advance();
                    let all = if matches!(self.current().token_type, TokenType::All) {
                        self.advance();
                        true
                    } else {
                        false
                    };
                    (SetOp::Union, all)
                }
                TokenType::Except => {
                    self.advance();
                    (SetOp::Except, false)
                }
                _ => unreachable!(),
            };
            let right = self.parse_intersect_seq()?;
            left_stmt = Statement::SetOp {
                left: Box::new(left_stmt),
                right: Box::new(right),
                op,
                all,
                ctes: Vec::new(),
                with_recursive: false,
                order_by: None,
                limit: None,
                offset: None,
            };
        }
        // Trailing clauses inside the CTE body parens attach to the body.
        let (order_by, limit, offset, lp, op) = self.parse_trailing_clauses()?;
        if lp.is_some() || op.is_some() {
            return Err(self.error("parameterized LIMIT/OFFSET is not supported inside a CTE body"));
        }
        match &mut left_stmt {
            Statement::Select { stmt, .. } => {
                stmt.order_by = order_by;
                stmt.limit = limit;
                stmt.offset = offset;
            }
            Statement::SetOp {
                order_by: o,
                limit: l,
                offset: off,
                ..
            } => {
                *o = order_by;
                *l = limit;
                *off = offset;
            }
            _ => {}
        }
        Ok(left_stmt)
    }

    fn parse_column_list(&mut self) -> Result<Vec<String>> {
        let mut columns = Vec::new();
        loop {
            columns.push(self.parse_qualified_column_name()?);
            if !self.match_token(TokenType::Comma) {
                break;
            }
        }
        Ok(columns)
    }

    /// Parse a GROUP BY item: a (possibly qualified) column name, or a full
    /// expression stored under its canonical name.
    fn parse_group_by_items(&mut self) -> Result<Vec<String>> {
        let mut items = Vec::new();
        loop {
            // 🔑 三种形态: ①函数调用 (TIME_BUCKET('5s', ts)) ②plain 列
            // (ident / ident.ident) ③一般表达式 (b % 3, UPPER(a), …)。
            // 全部统一转 canonical name — executor 的 apply_group_by 按
            // canonical name 匹配 SELECT 表达式 (`GROUP BY b % 3` 对上
            // SELECT `b % 3 AS m`)。此前表达式项直接 parse 失败
            // ("Multiple statements", % 把语句截断)。
            let is_function = matches!(self.current().token_type, TokenType::Identifier(_))
                && matches!(self.peek_token_type(), TokenType::LParen);
            let item = if is_function {
                let expr = self.parse_expr(0)?;
                crate::sql::executor::QueryExecutor::expr_to_column_name(&expr)
            } else {
                // 尝试 plain 列名; 若后面还有表达式 token, 回退重解析为完整表达式。
                let save = self.position;
                if let Ok(name) = self.parse_qualified_column_name() {
                    if self.group_by_item_ends() {
                        items.push(name);
                        if !self.match_token(TokenType::Comma) {
                            break;
                        }
                        continue;
                    }
                    self.position = save; // 回溯, 按完整表达式重解析
                }
                let expr = self.parse_expr(0)?;
                crate::sql::executor::QueryExecutor::expr_to_column_name(&expr)
            };
            items.push(item);
            if !self.match_token(TokenType::Comma) {
                break;
            }
        }
        Ok(items)
    }

    /// 🔴 0.18.9: whether the GROUP BY item just read as a column name is
    /// complete — the next token separates the items, ends the clause or
    /// closes the enclosing query. Anything else continues the expression
    /// (`g IS NULL`, `g IN (…)`, `g BETWEEN … AND …`, `g = 1`, `NOT g` …).
    /// The old test listed the arithmetic operators and literals only, so
    /// `GROUP BY g IS NULL` stopped after `g` and the statement died with
    /// "Multiple statements are not supported" (`IS` / `IN` / `BETWEEN` work
    /// in the SELECT list, in HAVING and in ORDER BY).
    fn group_by_item_ends(&self) -> bool {
        matches!(
            self.current().token_type,
            TokenType::Comma
                | TokenType::Having
                | TokenType::Order
                | TokenType::Limit
                | TokenType::Offset
                | TokenType::Latest
                | TokenType::Union
                | TokenType::Intersect
                | TokenType::Except
                | TokenType::RParen
                | TokenType::Semicolon
                | TokenType::Eof
        )
    }

    /// Parse a column reference that may be table-qualified: `name` or `tbl.name`.
    /// Used by GROUP BY / ORDER BY column lists where bare identifiers
    /// (`parse_identifier`) would stop at the dot.
    fn parse_qualified_column_name(&mut self) -> Result<String> {
        let first = self.parse_identifier()?;
        // Optional `.col` suffix for table-qualified references.
        if matches!(self.current().token_type, TokenType::Dot) {
            self.advance(); // consume '.'
            let second = self.parse_identifier()?;
            Ok(format!("{}.{}", first, second))
        } else {
            Ok(first)
        }
    }

    fn parse_select_columns(&mut self) -> Result<Vec<SelectColumn>> {
        let mut columns = Vec::new();

        loop {
            if matches!(self.current().token_type, TokenType::Star) {
                self.advance();
                columns.push(SelectColumn::Star);
            } else if matches!(self.current().token_type, TokenType::Identifier(_))
                && matches!(self.peek_token_type(), TokenType::Dot)
                && self.position + 2 < self.tokens.len()
                && matches!(self.tokens[self.position + 2].token_type, TokenType::Star)
            {
                // `tbl.*` — every column of that table / alias (the executor
                // expands it, see `QueryExecutor::expand_stars`). Previously a
                // parse error ("Expected identifier").
                if let TokenType::Identifier(table) = &self.current().token_type {
                    columns.push(SelectColumn::QualifiedStar(table.clone()));
                }
                self.advance();
                self.advance();
                self.advance();
            } else {
                // Try to parse as expression
                let expr = self.parse_expr(0)?;

                // Check for AS alias
                let alias = if self.match_token(TokenType::As) {
                    Some(self.parse_identifier()?)
                } else if matches!(self.current().token_type, TokenType::Identifier(_)) {
                    // 🔴 round-20: implicit alias — `SELECT v x`,
                    // `SELECT COUNT(*) c`, `SELECT v + 1 total`. Every clause
                    // boundary (FROM/WHERE/GROUP/.../UNION/OFFSET) is a real
                    // keyword token and `ASOF`/`CROSS` never follow a select
                    // item, so a bare Identifier here can only be an alias.
                    // Before this, such queries died with the misleading
                    // "Multiple statements are not supported" parse error.
                    Some(self.parse_identifier()?)
                } else {
                    None
                };

                // If it's a simple column reference, use Column variant
                if let Expr::Column(name) = expr {
                    if let Some(alias) = alias {
                        columns.push(SelectColumn::ColumnWithAlias(name, alias));
                    } else {
                        columns.push(SelectColumn::Column(name));
                    }
                } else {
                    columns.push(SelectColumn::Expr(expr, alias));
                }
            }

            if !self.match_token(TokenType::Comma) {
                break;
            }
        }

        if columns.is_empty() {
            return Err(self.error("Expected at least one column in SELECT"));
        }

        Ok(columns)
    }

    /// Parse optional `NULLS FIRST` / `NULLS LAST` after ASC/DESC.
    fn parse_nulls_preference(&mut self) -> Result<Option<bool>> {
        // NULLS / FIRST / LAST are plain identifiers (not registered keywords)
        if let TokenType::Identifier(id) = &self.current().token_type {
            if id.eq_ignore_ascii_case("NULLS") {
                self.advance();
                match &self.current().token_type {
                    TokenType::Identifier(f) if f.eq_ignore_ascii_case("FIRST") => {
                        self.advance();
                        return Ok(Some(true));
                    }
                    TokenType::Identifier(l) if l.eq_ignore_ascii_case("LAST") => {
                        self.advance();
                        return Ok(Some(false));
                    }
                    _ => return Err(self.error("Expected FIRST or LAST after NULLS")),
                }
            }
        }
        Ok(None)
    }

    fn parse_order_by(&mut self) -> Result<Vec<OrderByExpr>> {
        let mut order_by = Vec::new();

        loop {
            let expr = self.parse_expr(0)?;
            let asc = if self.match_token(TokenType::Desc) {
                false
            } else {
                self.match_token(TokenType::Asc); // Optional
                true
            };
            let nulls_first = self.parse_nulls_preference()?;

            order_by.push(OrderByExpr {
                expr,
                asc,
                nulls_first,
            });

            if !self.match_token(TokenType::Comma) {
                break;
            }
        }

        Ok(order_by)
    }

    /// Parse table reference with JOIN support
    /// Syntax: table1 [AS alias1] [JOIN table2 [AS alias2] ON condition]
    fn parse_table_ref(&mut self) -> Result<TableRef> {
        // Parse left table
        let mut left = self.parse_single_table()?;

        // Parse JOINs (can chain multiple JOINs)
        while self.is_join_keyword() {
            // 🔖 CROSS JOIN (round-19): cartesian product — no ON clause.
            // Equivalent to INNER JOIN ... ON TRUE. Standard SQL; previously
            // rejected with a confusing "Expected On".
            if matches!(
                &self.current().token_type,
                TokenType::Identifier(w) if w.eq_ignore_ascii_case("CROSS")
            ) && matches!(self.peek_token_type(), TokenType::Join)
            {
                self.advance(); // CROSS
                self.advance(); // JOIN
                let right = self.parse_single_table()?;
                left = TableRef::Join {
                    left: Box::new(left),
                    right: Box::new(right),
                    join_type: JoinType::Inner,
                    on_condition: Expr::Literal(Value::Bool(true)),
                };
                continue;
            }
            let join_type = self.parse_join_type()?;
            let right = self.parse_single_table()?;

            // Expect ON condition
            self.expect(TokenType::On)?;
            let on_condition = self.parse_expr(0)?;

            left = TableRef::Join {
                left: Box::new(left),
                right: Box::new(right),
                join_type,
                on_condition,
            };
        }

        // 🔖 Comma join (round-19): `FROM a, b` — implicit cartesian product,
        // the classic SQL spelling. Previously rejected as "Multiple
        // statements". Mapped to CROSS JOIN (ON TRUE) unless a WHERE filters
        // it later (which the optimizer handles as a normal join predicate).
        while self.match_token(TokenType::Comma) {
            let right = self.parse_single_table()?;
            left = TableRef::Join {
                left: Box::new(left),
                right: Box::new(right),
                join_type: JoinType::Inner,
                on_condition: Expr::Literal(Value::Bool(true)),
            };
        }

        Ok(left)
    }

    /// Parse a single table reference: table_name [AS alias] or (SELECT ...) AS alias
    fn parse_single_table(&mut self) -> Result<TableRef> {
        // Check for subquery: (SELECT ...)
        if matches!(self.current().token_type, TokenType::LParen) {
            self.advance(); // consume '('

            // Expect SELECT
            if !matches!(self.current().token_type, TokenType::Select) {
                return Err(self.error("Expected SELECT in subquery"));
            }

            let subquery = self.parse_select()?;
            self.expect(TokenType::RParen)?;

            // Alias is REQUIRED for subqueries in FROM
            let alias = if self.match_token(TokenType::As) {
                self.parse_identifier()?
            } else if matches!(self.current().token_type, TokenType::Identifier(ref w) if !w.eq_ignore_ascii_case("ASOF"))
            {
                // Allow implicit alias (without AS keyword)
                self.parse_identifier()?
            } else {
                return Err(self.error("Subquery in FROM clause must have an alias"));
            };

            return Ok(TableRef::Subquery {
                query: Box::new(crate::sql::ast::Statement::Select {
                    stmt: subquery,
                    ctes: Vec::new(),
                    with_recursive: false,
                }),
                alias,
            });
        }

        // 🔖 Table functions: RRF((sub1),(sub2)[, k = n]…) — hybrid-search
        // rank fusion; EPISODES(table) — episode segmentation view.
        if let TokenType::Identifier(name) = &self.current().token_type {
            let fname = name.to_ascii_uppercase();
            if matches!(fname.as_str(), "RRF" | "EPISODES")
                && matches!(self.peek_token_type(), TokenType::LParen)
            {
                self.advance();
                return self.parse_table_fn(&fname);
            }
        }

        // Regular table
        let name = self.parse_identifier()?;

        // Check for optional AS alias
        // 🔖 ASOF is never an implicit alias: `fr ASOF JOIN jt` must parse
        // as a join, not as fr{alias:"ASOF"} + Inner join (silently 0 rows).
        let alias = if self.match_token(TokenType::As) {
            Some(self.parse_identifier()?)
        } else if matches!(self.current().token_type, TokenType::Identifier(ref w)
            if !(w.eq_ignore_ascii_case("ASOF")
                || w.eq_ignore_ascii_case("CROSS") && matches!(*self.peek_token_type(), TokenType::Join)))
        {
            // Allow implicit alias (without AS keyword)
            Some(self.parse_identifier()?)
        } else {
            None
        };

        Ok(TableRef::Table { name, alias })
    }

    /// Check if current token is a JOIN keyword
    fn is_join_keyword(&self) -> bool {
        if matches!(self.current().token_type, TokenType::Identifier(ref w) if w.eq_ignore_ascii_case("ASOF"))
        {
            return true;
        }
        // 🔖 CROSS (round-19): not a keyword token — arrives as Identifier.
        if matches!(self.current().token_type, TokenType::Identifier(ref w) if w.eq_ignore_ascii_case("CROSS"))
        {
            return true;
        }
        matches!(
            self.current().token_type,
            TokenType::Join
                | TokenType::Inner
                | TokenType::Left
                | TokenType::Right
                | TokenType::Full
        )
    }

    /// Parse JOIN type
    fn parse_join_type(&mut self) -> Result<JoinType> {
        let join_type = match self.current().token_type {
            TokenType::Inner => {
                self.advance();
                self.expect(TokenType::Join)?;
                JoinType::Inner
            }
            TokenType::Left => {
                self.advance();
                // 🔖 LEFT ASOF JOIN — left-outer as-of semantics.
                if matches!(&self.current().token_type, TokenType::Identifier(ref w) if w.eq_ignore_ascii_case("ASOF"))
                {
                    self.advance();
                    self.expect(TokenType::Join)?;
                    JoinType::LeftAsOf
                } else {
                    self.match_token(TokenType::Outer); // OUTER is optional
                    self.expect(TokenType::Join)?;
                    JoinType::Left
                }
            }
            TokenType::Identifier(ref w) if w.eq_ignore_ascii_case("ASOF") => {
                // 🔖 ASOF JOIN — latest-match per key.
                self.advance();
                self.expect(TokenType::Join)?;
                JoinType::AsOf
            }
            TokenType::Right => {
                self.advance();
                self.match_token(TokenType::Outer); // OUTER is optional
                self.expect(TokenType::Join)?;
                JoinType::Right
            }
            TokenType::Full => {
                self.advance();
                self.match_token(TokenType::Outer); // OUTER is optional
                self.expect(TokenType::Join)?;
                JoinType::Full
            }
            TokenType::Join => {
                self.advance();
                JoinType::Inner // Default to INNER JOIN
            }
            _ => return Err(self.error("Expected JOIN keyword")),
        };

        Ok(join_type)
    }

    /// Parse INSERT statement
    fn parse_insert(&mut self) -> Result<InsertStmt> {
        self.expect(TokenType::Insert)?;

        // SQLite-style upsert prefix: INSERT OR IGNORE / INSERT OR REPLACE
        // (the OR clause sits BETWEEN INSERT and INTO). `ignore`/`replace`
        // are matched context-sensitively (as identifiers) so they stay
        // usable as column/function names elsewhere.
        let mut on_conflict: Option<OnConflict> = None;
        if self.match_token(TokenType::Or) {
            if self.match_keyword_ident("ignore") {
                on_conflict = Some(OnConflict {
                    target: None,
                    action: ConflictAction::Ignore,
                });
            } else if self.match_keyword_ident("replace") {
                on_conflict = Some(OnConflict {
                    target: None,
                    action: ConflictAction::Replace,
                });
            } else {
                return Err(self.error("Expected IGNORE or REPLACE after INSERT OR"));
            }
        }

        self.expect(TokenType::Into)?;
        let table = self.parse_identifier()?;

        // Optional column list
        let columns = if matches!(self.current().token_type, TokenType::LParen) {
            self.advance();
            let cols = self.parse_identifier_list()?;
            self.expect(TokenType::RParen)?;
            Some(cols)
        } else {
            None
        };

        // 🆕 INSERT ... SELECT: 数据源为子查询 (与 VALUES 互斥)。
        let select = if matches!(self.current().token_type, TokenType::Select) {
            Some(Box::new(self.parse_select()?))
        } else {
            None
        };

        let mut values = Vec::new();
        if select.is_none() {
            self.expect(TokenType::Values)?;
            // Parse value rows
            loop {
                self.expect(TokenType::LParen)?;
                let row = self.parse_expr_list()?;
                self.expect(TokenType::RParen)?;
                values.push(row);

                if !self.match_token(TokenType::Comma) {
                    break;
                }
            }
        }

        // SQL-standard upsert suffix:
        //   ON CONFLICT [(col, ...)] DO NOTHING
        //   ON CONFLICT (col, ...) DO UPDATE SET col = expr [, ...]
        // `conflict`/`do`/`nothing` are matched context-sensitively to avoid
        // reserving them as keywords (they remain valid identifiers).
        if self.match_token(TokenType::On) {
            self.expect_keyword_ident("conflict")?;
            let target = if matches!(self.current().token_type, TokenType::LParen) {
                self.advance();
                let cols = self.parse_identifier_list()?;
                self.expect(TokenType::RParen)?;
                Some(cols)
            } else {
                None
            };
            self.expect_keyword_ident("do")?;
            let action = if self.match_keyword_ident("nothing") {
                ConflictAction::DoNothing
            } else {
                self.expect(TokenType::Update)?;
                self.expect(TokenType::Set)?;
                let mut assignments = Vec::new();
                loop {
                    let column = self.parse_identifier()?;
                    self.expect(TokenType::Eq)?;
                    let expr = self.parse_expr(0)?;
                    assignments.push((column, expr));
                    if !self.match_token(TokenType::Comma) {
                        break;
                    }
                }
                ConflictAction::DoUpdate { assignments }
            };
            on_conflict = Some(OnConflict { target, action });
        }

        Ok(InsertStmt {
            table,
            columns,
            values,
            select,
            on_conflict,
        })
    }

    /// Parse UPDATE statement
    fn parse_update(&mut self) -> Result<UpdateStmt> {
        self.expect(TokenType::Update)?;
        let table = self.parse_identifier()?;
        let alias = self.parse_target_alias()?;
        self.expect(TokenType::Set)?;

        // Parse assignments
        let mut assignments = Vec::new();
        loop {
            let mut column = self.parse_identifier()?;
            self.expect(TokenType::Eq)?;
            let mut expr = self.parse_expr(0)?;
            if let Some(a) = &alias {
                Self::rename_qualified(&mut column, a, &table);
                Self::rename_target_alias(&mut expr, a, &table);
            }
            assignments.push((column, expr));

            if !self.match_token(TokenType::Comma) {
                break;
            }
        }

        // WHERE clause (optional)
        let mut where_clause = if self.match_token(TokenType::Where) {
            Some(self.parse_expr(0)?)
        } else {
            None
        };
        if let (Some(a), Some(w)) = (&alias, &mut where_clause) {
            Self::rename_target_alias(w, a, &table);
        }

        Ok(UpdateStmt {
            table,
            assignments,
            where_clause,
        })
    }

    /// Parse DELETE statement
    fn parse_delete(&mut self) -> Result<DeleteStmt> {
        self.expect(TokenType::Delete)?;
        self.expect(TokenType::From)?;
        let table = self.parse_identifier()?;
        let alias = self.parse_target_alias()?;

        // WHERE clause (optional)
        let mut where_clause = if self.match_token(TokenType::Where) {
            Some(self.parse_expr(0)?)
        } else {
            None
        };
        if let (Some(a), Some(w)) = (&alias, &mut where_clause) {
            Self::rename_target_alias(w, a, &table);
        }

        Ok(DeleteStmt {
            table,
            where_clause,
        })
    }

    /// 🔴 0.18.9: `AS <alias>` after the target table of an `UPDATE` / a
    /// `DELETE` (`UPDATE t AS x SET … WHERE x.id = 1`, as in SQLite and
    /// PostgreSQL) — a parse error before ("Expected Set"). The statements
    /// carry the table name only, so a column written with the alias is
    /// renamed to the table here (`rename_target_alias`).
    fn parse_target_alias(&mut self) -> Result<Option<String>> {
        if self.match_token(TokenType::As) {
            return Ok(Some(self.parse_identifier()?));
        }
        // `DELETE FROM emp e …` / `UPDATE emp e SET …`: the clause that
        // follows the table (`WHERE` / `SET`) is a keyword token, so a bare
        // Identifier here can only be the alias.
        if matches!(self.current().token_type, TokenType::Identifier(_)) {
            return Ok(Some(self.parse_identifier()?));
        }
        Ok(None)
    }

    /// `alias.col` → `table.col` in a SET column, a SET expression or a WHERE
    /// — at this level only, not inside a subquery: there the reference is an
    /// outer one, which the executor binds by its column name.
    fn rename_qualified(name: &mut String, alias: &str, table: &str) {
        if let Some((qual, col)) = name.split_once('.') {
            if qual.eq_ignore_ascii_case(alias) {
                *name = format!("{table}.{col}");
            }
        }
    }

    fn rename_target_alias(expr: &mut Expr, alias: &str, table: &str) {
        if let Expr::Column(name) = expr {
            Self::rename_qualified(name, alias, table);
        }
        match expr {
            Expr::BinaryOp { left, right, .. } => {
                Self::rename_target_alias(left, alias, table);
                Self::rename_target_alias(right, alias, table);
            }
            Expr::UnaryOp { expr, .. } | Expr::IsNull { expr, .. } => {
                Self::rename_target_alias(expr, alias, table)
            }
            Expr::FunctionCall { args, .. } => {
                for a in args {
                    Self::rename_target_alias(a, alias, table);
                }
            }
            Expr::In { expr, list, .. } => {
                Self::rename_target_alias(expr, alias, table);
                for e in list {
                    Self::rename_target_alias(e, alias, table);
                }
            }
            Expr::Between {
                expr, low, high, ..
            } => {
                Self::rename_target_alias(expr, alias, table);
                Self::rename_target_alias(low, alias, table);
                Self::rename_target_alias(high, alias, table);
            }
            Expr::Like { expr, pattern, .. } => {
                Self::rename_target_alias(expr, alias, table);
                Self::rename_target_alias(pattern, alias, table);
            }
            Expr::Case { whens, else_expr } => {
                for (c, v) in whens {
                    Self::rename_target_alias(c, alias, table);
                    Self::rename_target_alias(v, alias, table);
                }
                if let Some(e) = else_expr {
                    Self::rename_target_alias(e, alias, table);
                }
            }
            _ => {}
        }
    }

    /// 当前 token 为标识符且等于关键字（大小写不敏感）。
    fn peek_is_kw(&self, kw: &str) -> bool {
        match self.peek_token_type() {
            TokenType::Identifier(ref w) => w.eq_ignore_ascii_case(kw),
            _ => false,
        }
    }

    /// Parse CREATE statement
    fn parse_create(&mut self) -> Result<Statement> {
        self.expect(TokenType::Create)?;

        match &self.current().token_type {
            TokenType::Table => Ok(Statement::CreateTable(self.parse_create_table()?)),
            TokenType::Index => Ok(Statement::CreateIndex(self.parse_create_index()?)),
            TokenType::Text | TokenType::Vector | TokenType::Geometry | TokenType::Timestamp => {
                // Index type keywords: TEXT INDEX, VECTOR INDEX, etc.
                Ok(Statement::CreateIndex(self.parse_create_index()?))
            }
            TokenType::Identifier(id) => {
                // Check for SPATIAL/OCTREE keywords (GEOMETRY is already handled above)
                let id_upper = id.to_uppercase();
                if id_upper == "SPATIAL" || id_upper == "OCTREE" {
                    Ok(Statement::CreateIndex(self.parse_create_index()?))
                } else if id_upper == "EPISODE"
                    && matches!(self.peek_token_type(), TokenType::Table)
                {
                    // 🔖 CREATE EPISODE TABLE … EPISODE BY (col, ts) GAP '5s'
                    self.advance(); // EPISODE
                    Ok(Statement::CreateTable(self.parse_create_table()?))
                } else if id_upper == "CONTINUOUS" && self.peek_is_kw("VIEW") {
                    // 🔖 B5: CREATE CONTINUOUS VIEW cv AS SELECT …
                    self.advance(); // CONTINUOUS
                    self.advance(); // VIEW
                    let name = self.parse_identifier()?;
                    self.expect(TokenType::As)?;
                    let select = self.parse_select()?;
                    Ok(Statement::CreateContinuousView {
                        name,
                        select: Box::new(select),
                    })
                } else {
                    Err(self.error("Expected TABLE or INDEX after CREATE"))
                }
            }
            _ => Err(self.error("Expected TABLE or INDEX after CREATE")),
        }
    }

    fn parse_create_table(&mut self) -> Result<CreateTableStmt> {
        self.expect(TokenType::Table)?;

        // 🆕 Optional IF NOT EXISTS (must come BEFORE the table name in SQL
        // standard syntax: `CREATE TABLE IF NOT EXISTS name (...)`).
        // Parse "IF NOT EXISTS" — IF and EXISTS are identifiers (not
        // registered keywords), NOT is the Not keyword.
        let mut if_not_exists = false;
        if let TokenType::Identifier(id) = &self.current().token_type {
            if id.eq_ignore_ascii_case("IF") {
                self.advance();
                // Expect NOT (which is a registered keyword)
                if !self.match_token(TokenType::Not) {
                    return Err(self.error("Expected NOT after IF"));
                }
                // Expect EXISTS (keyword since the EXISTS-subquery grammar
                // landed; keep the identifier form for backwards compat).
                if self.match_token(TokenType::Exists) {
                    if_not_exists = true;
                } else if let TokenType::Identifier(id3) = &self.current().token_type {
                    if id3.eq_ignore_ascii_case("EXISTS") {
                        self.advance();
                        if_not_exists = true;
                    } else {
                        return Err(self.error("Expected EXISTS after NOT"));
                    }
                } else {
                    return Err(self.error("Expected EXISTS after NOT"));
                }
            }
        }

        let table = self.parse_identifier()?;

        self.expect(TokenType::LParen)?;
        let columns = self.parse_column_defs()?;
        self.expect(TokenType::RParen)?;

        // Parse optional TIMESERIES(ts_column) clause
        let mut table_type = crate::types::TableType::Standard;
        let mut timeseries_column = None;

        if self.match_token(TokenType::Timeseries) {
            table_type = crate::types::TableType::TimeSeries;
            self.expect(TokenType::LParen)?;
            timeseries_column = Some(self.parse_identifier()?);
            self.expect(TokenType::RParen)?;
        }

        // Parse optional TTL clause: TTL 7d / TTL 24h / TTL 30m / TTL 3600s
        let mut ttl = None;
        if self.match_token(TokenType::Ttl) {
            ttl = Some(self.parse_ttl_duration()?);
        }

        // 🔖 Optional EPISODE BY (key_col, ts_col) GAP '5s' — declares the
        // table episode-segmented: rows sharing the key column form episodes
        // split whenever ts gaps exceed the duration.
        let mut episode = None;
        if let TokenType::Identifier(id) = &self.current().token_type {
            if id.eq_ignore_ascii_case("EPISODE") && matches!(self.peek_token_type(), TokenType::By)
            {
                self.advance(); // EPISODE
                self.expect(TokenType::By)?;
                self.expect(TokenType::LParen)?;
                let key_col = self.parse_identifier()?;
                self.expect(TokenType::Comma)?;
                let ts_col = self.parse_identifier()?;
                self.expect(TokenType::RParen)?;
                if !self.match_token(TokenType::Identifier("GAP".into())) {
                    return Err(self.error("Expected GAP after EPISODE BY (...)"));
                }
                let gap = self.parse_gap_duration()?;
                episode = Some(crate::sql::ast::EpisodeCfg {
                    key_col,
                    ts_col,
                    gap_micros: gap,
                });
            }
        }

        Ok(CreateTableStmt {
            table,
            columns,
            table_type,
            timeseries_column,
            ttl,
            episode,
            if_not_exists,
        })
    }

    /// GAP duration: '5s' / '100ms' / '2min' / '1h' string literal, or a bare
    /// NUMBER (microseconds).
    fn parse_gap_duration(&mut self) -> Result<i64> {
        let value: i64;
        let unit: String;
        match self.current().token_type.clone() {
            TokenType::String(s) => {
                self.advance();
                // Split numeric prefix + unit suffix.
                let digits: String = s.chars().take_while(|c| c.is_ascii_digit()).collect();
                unit = s[digits.len()..].to_ascii_lowercase();
                value = digits
                    .parse()
                    .map_err(|_| self.error("GAP duration must start with digits, e.g. '5s'"))?;
            }
            TokenType::PureInteger(i) => {
                self.advance();
                return Ok(i); // bare number = microseconds
            }
            _ => return Err(self.error("Expected GAP duration ('5s' / '100ms' / microseconds)")),
        }
        let micros = match unit.as_str() {
            "us" | "µs" => value,
            "ms" => value * 1_000,
            "s" | "" => value * 1_000_000,
            "m" | "min" => value * 60_000_000,
            "h" => value * 3_600_000_000,
            "d" => value * 86_400_000_000,
            _ => return Err(self.error("GAP unit: us/ms/s/min/h/d")),
        };
        Ok(micros)
    }

    /// Parse TTL duration: NUMBER followed by s/m/h/d suffix
    /// Examples: 7d, 24h, 30m, 3600s
    fn parse_ttl_duration(&mut self) -> Result<crate::types::TTLDuration> {
        let value = self.parse_i64()?;
        if value <= 0 {
            return Err(self.error("TTL duration must be positive"));
        }

        // Look for a unit suffix as an identifier
        let unit = if let TokenType::Identifier(ref id) = self.current().token_type {
            let u = id.to_lowercase();
            self.advance();
            u
        } else {
            // Default to seconds if no unit specified
            "s".to_string()
        };

        let duration = match unit.as_str() {
            "s" | "sec" | "secs" | "second" | "seconds" => {
                crate::types::TTLDuration::from_secs(value as u64)
            }
            "m" | "min" | "mins" | "minute" | "minutes" => {
                crate::types::TTLDuration::from_mins(value as u64)
            }
            "h" | "hr" | "hrs" | "hour" | "hours" => {
                crate::types::TTLDuration::from_hours(value as u64)
            }
            "d" | "day" | "days" => crate::types::TTLDuration::from_days(value as u64),
            _ => return Err(self.error(&format!("Unknown TTL unit: '{}'", unit))),
        };

        Ok(duration)
    }

    fn parse_column_defs(&mut self) -> Result<Vec<ColumnDef>> {
        let mut columns = Vec::new();

        loop {
            let name = self.parse_identifier()?;
            let data_type = self.parse_data_type()?;

            // Parse constraints in any order
            let mut nullable = true;
            let mut primary_key = false;
            let mut auto_increment = false;
            let mut auto_increment_start: Option<i64> = None;
            let mut default_value: Option<crate::types::Value> = None;

            loop {
                // NOT NULL
                if self.match_token(TokenType::Not) {
                    self.expect(TokenType::Null)?;
                    nullable = false;
                    continue;
                }

                // NULL (explicit nullable)
                if self.match_token(TokenType::Null) {
                    nullable = true;
                    continue;
                }

                // PRIMARY KEY
                if self.match_token(TokenType::Primary) {
                    self.expect(TokenType::Key)?;
                    primary_key = true;
                    nullable = false;
                    continue;
                }

                // AUTO_INCREMENT
                if self.match_token(TokenType::AutoIncrement) {
                    auto_increment = true;
                    if !primary_key {
                        return Err(self.error("AUTO_INCREMENT can only be used with PRIMARY KEY"));
                    }
                    if data_type != DataType::Integer && data_type != DataType::BigInt {
                        return Err(self.error(
                            "AUTO_INCREMENT can only be used with INTEGER or BIGINT columns",
                        ));
                    }
                    if self.match_token(TokenType::Eq) {
                        let start = self.parse_i64()?;
                        if start < 0 {
                            return Err(self.error("AUTO_INCREMENT start must be non-negative"));
                        }
                        auto_increment_start = Some(start);
                    }
                    continue;
                }

                // 🔑 DEFAULT value (CREATE TABLE column constraint)
                if self.match_token(TokenType::Default) {
                    let val = match &self.current().token_type {
                        TokenType::PureInteger(i) => {
                            let v = crate::types::Value::Integer(*i);
                            self.advance();
                            v
                        }
                        TokenType::Number(n) => {
                            let v = crate::types::Value::Float(*n);
                            self.advance();
                            v
                        }
                        TokenType::String(s) => {
                            let v = crate::types::Value::Text(s.clone().into());
                            self.advance();
                            v
                        }
                        TokenType::True => {
                            self.advance();
                            crate::types::Value::Bool(true)
                        }
                        TokenType::False => {
                            self.advance();
                            crate::types::Value::Bool(false)
                        }
                        TokenType::Null => {
                            self.advance();
                            crate::types::Value::Null
                        }
                        _ => return Err(self.error("Expected literal value for DEFAULT")),
                    };
                    default_value = Some(val);
                    continue;
                }

                break;
            }

            columns.push(ColumnDef {
                name,
                data_type,
                nullable,
                primary_key,
                auto_increment,
                auto_increment_start,
                default_value,
            });

            // Check for duplicate column names
            if columns.len() > 1 {
                let new_name = &columns.last().unwrap().name;
                if columns[..columns.len() - 1]
                    .iter()
                    .any(|c| c.name == *new_name)
                {
                    return Err(self.error(&format!("Duplicate column name '{}'", new_name)));
                }
            }

            // 🚨 Reject multiple PRIMARY KEY columns (SQL standard: at most one).
            if primary_key && columns[..columns.len() - 1].iter().any(|c| c.primary_key) {
                return Err(self.error("Multiple PRIMARY KEY columns are not allowed"));
            }

            if !self.match_token(TokenType::Comma) {
                break;
            }
        }

        Ok(columns)
    }

    /// Table-function args: (SELECT …) subqueries | bare identifier (table
    /// name) | name = literal. Subqueries need NO alias (unlike bare derived
    /// tables).
    fn parse_table_fn(&mut self, fname: &str) -> Result<TableRef> {
        self.expect(TokenType::LParen)?;
        let mut args: Vec<crate::sql::ast::TableFnArg> = Vec::new();
        loop {
            if matches!(self.current().token_type, TokenType::RParen) {
                break;
            }
            if matches!(self.current().token_type, TokenType::LParen) {
                self.advance();
                if !matches!(self.current().token_type, TokenType::Select) {
                    return Err(self.error("Expected SELECT in table-function subquery argument"));
                }
                let sub = self.parse_select()?;
                self.expect(TokenType::RParen)?;
                args.push(crate::sql::ast::TableFnArg::Subquery(Box::new(
                    crate::sql::ast::Statement::Select {
                        stmt: sub,
                        ctes: Vec::new(),
                        with_recursive: false,
                    },
                )));
            } else if let TokenType::Identifier(name) = &self.current().token_type {
                // Bare identifier BEFORE `=` = table name; otherwise a named
                // parameter `k = 10` / `w1 = 0.5`.
                let is_named = matches!(self.peek_token_type(), TokenType::Eq);
                if is_named {
                    let key = name.to_ascii_lowercase();
                    self.advance();
                    self.expect(TokenType::Eq)?;
                    let val = match self.current().token_type.clone() {
                        TokenType::Number(n) => {
                            self.advance();
                            Value::Float(n)
                        }
                        TokenType::PureInteger(i) => {
                            self.advance();
                            Value::Integer(i)
                        }
                        TokenType::String(sv) => {
                            self.advance();
                            Value::text(sv)
                        }
                        _ => {
                            return Err(
                                self.error("Expected numeric or string literal in named argument")
                            )
                        }
                    };
                    args.push(crate::sql::ast::TableFnArg::Named(key, val));
                } else {
                    let t = name.clone();
                    self.advance();
                    args.push(crate::sql::ast::TableFnArg::Table(t));
                }
            } else {
                return Err(self.error(
                    "Expected (SELECT …), table name, or name = value in table-function args",
                ));
            }
            if !self.match_token(TokenType::Comma) {
                break;
            }
        }
        self.expect(TokenType::RParen)?;
        Ok(TableRef::TableFn {
            name: fname.to_lowercase(),
            args,
        })
    }

    fn parse_data_type(&mut self) -> Result<DataType> {
        let data_type = match &self.current().token_type {
            TokenType::Integer => DataType::Integer,
            TokenType::BigInt => DataType::BigInt,
            TokenType::Float => DataType::Float,
            TokenType::Text => DataType::Text,
            TokenType::Boolean => DataType::Boolean,
            TokenType::Timestamp => DataType::Timestamp,
            TokenType::Identifier(name) if name.to_uppercase() == "DATE" => DataType::Date,
            TokenType::Geometry => DataType::Geometry,
            TokenType::Identifier(name) if name.to_uppercase() == "POINT3D" => DataType::Geometry,
            TokenType::Identifier(name) if name.to_uppercase() == "BLOB" => DataType::Blob,
            TokenType::Vector => {
                self.advance();
                if self.match_token(TokenType::LParen) {
                    let dim = self.parse_usize()?;
                    self.expect(TokenType::RParen)?;
                    return Ok(DataType::Vector(Some(dim)));
                } else {
                    return Ok(DataType::Vector(None));
                }
            }
            _ => return Err(self.error("Expected data type")),
        };

        self.advance();
        Ok(data_type)
    }

    fn parse_create_index(&mut self) -> Result<CreateIndexStmt> {
        // Parse optional index type: TEXT/VECTOR/SPATIAL/TIMESTAMP
        let tokenizer: Option<(String, Option<usize>)> = None;
        let index_type = match &self.current().token_type {
            TokenType::Text => {
                self.advance();
                IndexType::Text
            }
            TokenType::Vector => {
                self.advance();
                IndexType::Vector
            }
            TokenType::Geometry => {
                self.advance();
                IndexType::Octree
            }
            TokenType::Timestamp => {
                self.advance();
                IndexType::Timestamp
            }
            TokenType::Identifier(ref id) => {
                // Also check for SPATIAL/OCTREE keywords (not a data type)
                let id_upper = id.to_uppercase();
                match id_upper.as_str() {
                    "SPATIAL" => {
                        self.advance();
                        IndexType::Octree
                    }
                    "OCTREE" => {
                        self.advance();
                        IndexType::Octree
                    }
                    _ => IndexType::BTree, // Default
                }
            }
            _ => IndexType::BTree, // Default
        };

        self.expect(TokenType::Index)?;
        // 🆕 Optional IF NOT EXISTS (idempotent migrations). IF/EXISTS are
        // plain identifiers here (same shape as parse_create_table).
        let mut if_not_exists = false;
        if let TokenType::Identifier(id) = &self.current().token_type {
            if id.eq_ignore_ascii_case("IF") {
                self.advance();
                self.expect(TokenType::Not)?;
                // EXISTS is a registered keyword token (parse_create_table
                // handles the Identifier case; indexes hit the keyword).
                match self.current().token_type {
                    TokenType::Identifier(ref e) if e.eq_ignore_ascii_case("EXISTS") => {
                        self.advance();
                    }
                    TokenType::Exists => {
                        self.advance();
                    }
                    _ => return Err(self.error("Expected EXISTS after IF NOT")),
                }
                if_not_exists = true;
            }
        }
        let index_name = self.parse_identifier()?;
        self.expect(TokenType::On)?;
        let table = self.parse_identifier()?;
        self.expect(TokenType::LParen)?;
        let column = self.parse_identifier()?;
        self.expect(TokenType::RParen)?;

        // 🆕 Parse optional USING clause: USING COLUMN|BTREE|...
        let final_index_type = if self.current().token_type == TokenType::Using {
            self.advance(); // consume USING

            // `USING TOKENIZER ngram(2)` / `whitespace` — text-index
            // tokenizer (docs/09-text-index.md). Must run before the generic
            // Identifier arm below, which would reject TOKENIZER as an index
            // type.
            if let TokenType::Identifier(ref id) = self.current().token_type {
                if id.to_uppercase() == "TOKENIZER" {
                    self.advance();
                    let name = match &self.current().token_type {
                        TokenType::Identifier(id) => id.to_lowercase(),
                        _ => {
                            return Err(MoteDBError::ParseError(
                                "Expected tokenizer name after TOKENIZER".to_string(),
                            ))
                        }
                    };
                    self.advance();
                    let mut param = None;
                    if self.match_token(TokenType::LParen) {
                        param = Some(self.parse_i64()? as usize);
                        self.expect(TokenType::RParen)?;
                    }
                    return Ok(CreateIndexStmt {
                        index_name,
                        if_not_exists,
                        table,
                        column,
                        index_type: IndexType::Text,
                        metric: None,
                        tokenizer: Some((name, param)),
                        vector_opts: Vec::new(),
                    });
                }
            }

            // Clone the identifier to avoid borrow issues
            let token_type = self.current().token_type.clone();

            match token_type {
                TokenType::Identifier(id) => {
                    let id_upper = id.to_uppercase();
                    self.advance();
                    match id_upper.as_str() {
                        "COLUMN" => IndexType::Column,
                        "BTREE" => IndexType::BTree,
                        "TEXT" => IndexType::Text,
                        "VECTOR" => IndexType::Vector,
                        "SPATIAL" => IndexType::Octree,
                        "OCTREE" => IndexType::Octree,
                        "TIMESTAMP" => IndexType::Timestamp,
                        _ => {
                            return Err(MoteDBError::ParseError(format!(
                                "Unknown index type: {}",
                                id
                            )))
                        }
                    }
                }
                TokenType::Text => {
                    self.advance();
                    IndexType::Text
                }
                TokenType::Vector => {
                    self.advance();
                    IndexType::Vector
                }
                TokenType::Timestamp => {
                    self.advance();
                    IndexType::Timestamp
                }
                _ => {
                    return Err(MoteDBError::ParseError(
                        "Expected index type after USING".to_string(),
                    ))
                }
            }
        } else {
            // No USING clause, use the index_type determined at the beginning
            index_type
        };

        // Parse optional WITH clause: WITH (metric = 'l2' | 'cosine',
        // max_degree = 64, build_search_list = 80, search_list = 300)
        let mut metric = None;
        let mut vector_opts: Vec<(String, f64)> = Vec::new();
        // 🔑 WITH is a KEYWORD token (TokenType::With, shared with CTEs) —
        // the old Identifier("WITH") match never fired, making the whole
        // WITH clause (incl. metric) unreachable dead code.
        if matches!(self.current().token_type, TokenType::With) {
            {
                self.advance(); // consume WITH
                self.expect(TokenType::LParen)?;

                // Parse key = value pairs
                loop {
                    let key = self.parse_identifier()?;
                    let key_upper = key.to_uppercase();
                    self.expect(TokenType::Eq)?;

                    match key_upper.as_str() {
                        "METRIC" => {
                            // 🔑 metric values are STRING literals ('l2') —
                            // the old parse_identifier() expected bare words
                            // (dead code, never exercised until WITH became
                            // reachable).
                            let value = match self.current().token_type.clone() {
                                TokenType::String(s) => {
                                    self.advance();
                                    s
                                }
                                _ => self.parse_identifier()?,
                            };
                            let value_lower = value.to_lowercase();
                            match value_lower.as_str() {
                                "l2" | "euclidean" => metric = Some("l2".to_string()),
                                "cosine" => metric = Some("cosine".to_string()),
                                _ => {
                                    return Err(MoteDBError::ParseError(format!(
                                        "Unknown metric '{}'. Use 'l2' or 'cosine'",
                                        value
                                    )))
                                }
                            }
                        }
                        "MAX_DEGREE" | "BUILD_SEARCH_LIST" | "SEARCH_LIST" => {
                            let value = match self.current().token_type.clone() {
                                TokenType::PureInteger(n) => {
                                    self.advance();
                                    n as f64
                                }
                                TokenType::Number(n) => {
                                    self.advance();
                                    n
                                }
                                _ => {
                                    return Err(MoteDBError::ParseError(format!(
                                        "WITH option '{}' expects a number",
                                        key
                                    )))
                                }
                            };
                            vector_opts.push((key.to_lowercase(), value));
                        }
                        _ => {
                            return Err(MoteDBError::ParseError(format!(
                                "Unknown WITH option '{}'. Supported: metric, max_degree, build_search_list, search_list",
                                key
                            )))
                        }
                    }

                    if !self.match_token(TokenType::Comma) {
                        break;
                    }
                }

                self.expect(TokenType::RParen)?;
            }
        }

        Ok(CreateIndexStmt {
            index_name,
            if_not_exists,
            table,
            column,
            index_type: final_index_type,
            metric,
            tokenizer,
            vector_opts,
        })
    }

    /// Parse DROP statement
    fn parse_drop(&mut self) -> Result<Statement> {
        self.expect(TokenType::Drop)?;

        match &self.current().token_type {
            TokenType::Table => {
                self.advance();
                // Optional IF EXISTS clause (parsed as two identifiers).
                let if_exists = if matches!(&self.current().token_type, TokenType::Identifier(ref w) if w.eq_ignore_ascii_case("IF"))
                {
                    self.advance();
                    match &self.current().token_type {
                        TokenType::Identifier(ref w) if w.eq_ignore_ascii_case("EXISTS") => {
                            self.advance();
                            true
                        }
                        TokenType::Exists => {
                            self.advance();
                            true
                        }
                        _ => return Err(self.error("Expected EXISTS after IF")),
                    }
                } else {
                    false
                };
                let table = self.parse_identifier()?;
                Ok(Statement::DropTable(DropTableStmt { table, if_exists }))
            }
            TokenType::Index => {
                self.advance();
                let index_name = self.parse_identifier()?;
                // Optionally consume ON table_name (MySQL-compatible syntax)
                if self.match_token(TokenType::On) {
                    let _ = self.parse_identifier()?;
                }
                Ok(Statement::DropIndex(DropIndexStmt { index_name }))
            }
            TokenType::Identifier(ref w) if w.eq_ignore_ascii_case("DATASET") => {
                // 🔖 DROP DATASET 'name' [IF EXISTS]
                self.advance();
                let if_exists = matches!(
                    &self.current().token_type,
                    TokenType::Identifier(ref x) if x.eq_ignore_ascii_case("IF")
                );
                if if_exists {
                    self.advance();
                    match &self.current().token_type {
                        TokenType::Identifier(ref x) if x.eq_ignore_ascii_case("EXISTS") => {
                            self.advance();
                        }
                        TokenType::Exists => {
                            self.advance();
                        }
                        _ => return Err(self.error("Expected EXISTS after IF")),
                    }
                }
                let name = match self.current().token_type.clone() {
                    TokenType::String(n) => {
                        self.advance();
                        n
                    }
                    TokenType::Identifier(n) => {
                        self.advance();
                        n
                    }
                    _ => return Err(self.error("Expected dataset name after DROP DATASET")),
                };
                Ok(Statement::DropDataset { name, if_exists })
            }
            _ => Err(self.error("Expected TABLE or INDEX after DROP")),
        }
    }

    /// Parse BEGIN [TRANSACTION]
    fn parse_begin(&mut self) -> Result<Statement> {
        self.expect(TokenType::Begin)?;
        // Optionally consume "TRANSACTION" keyword (not reserved, so it's an Identifier token)
        if matches!(&self.current().token_type, TokenType::Identifier(ref s) if s.eq_ignore_ascii_case("transaction"))
        {
            self.advance();
        }
        Ok(Statement::BeginTransaction)
    }

    /// Parse COMMIT TRANSACTION — or COMMIT DATASET 'name' [NOTE '…'].
    fn parse_commit(&mut self) -> Result<Statement> {
        self.expect(TokenType::Commit)?;
        if let TokenType::Identifier(id) = &self.current().token_type {
            if id.eq_ignore_ascii_case("DATASET") {
                self.advance();
                let name = match self.current().token_type.clone() {
                    TokenType::String(s) => {
                        self.advance();
                        s
                    }
                    TokenType::Identifier(n) => {
                        self.advance();
                        n
                    }
                    _ => return Err(self.error("Expected dataset name after COMMIT DATASET")),
                };
                let mut note = String::new();
                if let TokenType::Identifier(w) = &self.current().token_type {
                    if w.eq_ignore_ascii_case("NOTE") {
                        self.advance();
                        match self.current().token_type.clone() {
                            TokenType::String(n) => {
                                self.advance();
                                note = n;
                            }
                            _ => return Err(self.error("Expected string after NOTE")),
                        }
                    }
                }
                return Ok(Statement::CommitDataset { name, note });
            }
        }
        Ok(Statement::CommitTransaction)
    }

    /// Parse ROLLBACK [TRANSACTION] or ROLLBACK TO [SAVEPOINT] name
    fn parse_rollback(&mut self) -> Result<Statement> {
        self.expect(TokenType::Rollback)?;
        // ROLLBACK TO [SAVEPOINT] name — partial rollback to a savepoint.
        if let TokenType::Identifier(word) = &self.current().token_type {
            if word.eq_ignore_ascii_case("to") {
                self.advance();
                // optional SAVEPOINT keyword
                if let TokenType::Identifier(w2) = &self.current().token_type {
                    if w2.eq_ignore_ascii_case("savepoint") {
                        self.advance();
                    }
                }
                let name = self.parse_identifier()?;
                return Ok(Statement::RollbackToSavepoint(name));
            }
        }
        Ok(Statement::RollbackTransaction)
    }

    /// Parse SAVEPOINT name
    fn parse_savepoint(&mut self) -> Result<Statement> {
        self.expect(TokenType::Savepoint)?;
        let name = self.parse_identifier()?;
        Ok(Statement::Savepoint(name))
    }

    /// Parse RELEASE [SAVEPOINT] name
    fn parse_release(&mut self) -> Result<Statement> {
        self.expect(TokenType::Release)?;
        let name = self.parse_identifier()?;
        Ok(Statement::ReleaseSavepoint(name))
    }

    /// Parse SHOW statement
    fn parse_show(&mut self) -> Result<Statement> {
        self.expect(TokenType::Show)?;

        if self.match_token(TokenType::Tables) {
            Ok(Statement::ShowTables)
        } else if matches!(&self.current().token_type, TokenType::Identifier(ref w) if w.eq_ignore_ascii_case("INDEXES"))
        {
            // 🔖 SHOW INDEXES [FROM table]
            self.advance();
            let table = if matches!(&self.current().token_type, TokenType::From)
                || matches!(&self.current().token_type, TokenType::Identifier(ref w) if w.eq_ignore_ascii_case("FROM"))
            {
                self.advance();
                match self.current().token_type.clone() {
                    TokenType::Identifier(t) => {
                        self.advance();
                        Some(t)
                    }
                    _ => return Err(self.error("Expected table name after SHOW INDEXES FROM")),
                }
            } else {
                None
            };
            Ok(Statement::ShowIndexes { table })
        } else {
            Err(self.error("Expected TABLES or INDEXES after SHOW"))
        }
    }

    /// Parse DESCRIBE statement
    fn parse_describe(&mut self) -> Result<Statement> {
        // Accept both DESC and DESCRIBE
        if !matches!(
            self.current().token_type,
            TokenType::Describe | TokenType::Desc
        ) {
            return Err(self.error("Expected DESCRIBE or DESC"));
        }
        self.advance();

        let table_name = self.parse_identifier()?;
        Ok(Statement::DescribeTable(table_name))
    }

    /// Parse expression using Pratt parsing (handles operator precedence elegantly)
    fn parse_expr(&mut self, min_precedence: u8) -> Result<Expr> {
        // Parse prefix (unary operators, literals, identifiers, etc.)
        let mut left = self.parse_prefix_expr()?;
        // 🔴 0.18.8: operators taken one after another in this call — a chain. The
        // tree it builds is one level deeper per operator (`a + b + c` is
        // `(a + b) + c`, and a thousand terms a thousand levels deep), and every
        // later walk of it recurses per level. Counted against
        // `MAX_OPERATOR_CHAIN`; AND and OR chains are balanced instead and count
        // as one level.
        let mut chain: usize = 0;

        loop {
            // Try infix binary operators first
            if let Some(op) = self.try_parse_binary_op() {
                let precedence = op.precedence();
                if precedence < min_precedence {
                    break;
                }

                self.advance(); // consume operator
                if matches!(op, BinaryOperator::And | BinaryOperator::Or) {
                    left = self.parse_logical_chain(left, op, precedence)?;
                    chain += 1;
                } else {
                    let right = self.parse_expr(precedence + 1)?;

                    left = Expr::BinaryOp {
                        left: Box::new(left),
                        op,
                        right: Box::new(right),
                    };
                    chain += 1;
                }
                if chain > MAX_OPERATOR_CHAIN {
                    return Err(self.error("Expression nesting too deep"));
                }
                continue;
            }

            // Try postfix operators (IS NULL, IN, LIKE, BETWEEN, NOT IN/LIKE/BETWEEN).
            // 🔑 These bind at comparison precedence (3) — same as =, <, >, etc.
            // and LOWER than arithmetic (Add/Sub=4, Mul/Div/Mod=5). Without this
            // precedence check, `a + b IS NULL` would parse as `a + (b IS NULL)`
            // (the IS NULL postfix gets consumed inside the right operand of `+`)
            // instead of the correct `(a + b) IS NULL`.
            if self.can_parse_postfix() && POSTFIX_PRECEDENCE >= min_precedence {
                left = self.parse_single_postfix(left)?;
                continue;
            }

            break;
        }

        Ok(left)
    }

    /// 🔴 0.18.8: `first OR x OR y …` — the rest of a chain of one logical
    /// operator, as far as it goes at this precedence — collected whole and
    /// built into a balanced tree. A chain is associative, so the shape is
    /// free to choose; the left-leaning one put a thousand terms a thousand
    /// levels deep, and the walks of it (planning, evaluation, the vectorized
    /// executor, dropping it) ran out of stack on a few hundred. Balanced, a
    /// thousand terms nest ten levels.
    fn parse_logical_chain(
        &mut self,
        first: Expr,
        op: BinaryOperator,
        precedence: u8,
    ) -> Result<Expr> {
        let mut operands = vec![first];
        loop {
            operands.push(self.parse_expr(precedence + 1)?);
            if !matches!(self.try_parse_binary_op(), Some(next) if next == op) {
                break;
            }
            self.advance(); // consume operator
        }
        Ok(balance_logical_chain(op, operands))
    }

    fn parse_prefix_expr(&mut self) -> Result<Expr> {
        match &self.current().token_type {
            // EXISTS (SELECT ...) — boolean subquery test. Also covers the
            // prefix position of NOT EXISTS's inner expression (the parser's
            // NOT handling wraps whatever parse_expr returns in UnaryOp::Not).
            TokenType::Exists => {
                self.advance();
                self.expect(TokenType::LParen)?;
                if !matches!(self.current().token_type, TokenType::Select) {
                    return Err(self.error("Expected SELECT after EXISTS("));
                }
                let sub = self.parse_select()?;
                self.expect(TokenType::RParen)?;
                Ok(Expr::Exists(Box::new(crate::sql::ast::Statement::Select {
                    stmt: sub,
                    ctes: Vec::new(),
                    with_recursive: false,
                })))
            }
            // CASE WHEN ... THEN ... [WHEN ... THEN ...] [ELSE ...] END
            //   (searched form)
            // CASE expr WHEN val THEN ... [WHEN val THEN ...] [ELSE ...] END
            //   (simple form — equivalent to CASE WHEN expr = val THEN ...)
            TokenType::Case => {
                self.advance(); // consume CASE
                                // 🚨 Depth guard: `CASE CASE CASE ...` recurses via the
                                // test expression below — same overflow class the
                                // fuzzer found via `[[[[...` (crash-d4ff16a9).
                self.recursion_depth += 1;
                if self.recursion_depth > MAX_RECURSION_DEPTH {
                    self.recursion_depth -= 1;
                    return Err(self.error("Expression nesting too deep"));
                }
                // 🚨 Simple CASE: if the next token isn't WHEN, parse the test
                // expression and rewrite each `WHEN val THEN res` into the
                // searched form `WHEN test_expr = val THEN res`.
                let test_expr = if !matches!(self.current().token_type, TokenType::When) {
                    Some(self.parse_expr(0)?)
                } else {
                    None
                };
                let mut whens = Vec::new();
                while matches!(self.current().token_type, TokenType::When) {
                    self.advance(); // consume WHEN
                    let val = self.parse_expr(0)?;
                    // For simple CASE, build `test_expr = val` as the condition.
                    let cond = if let Some(ref te) = test_expr {
                        Expr::BinaryOp {
                            left: Box::new(te.clone()),
                            op: BinaryOperator::Eq,
                            right: Box::new(val),
                        }
                    } else {
                        val
                    };
                    // expect() already calls advance() — don't double-advance.
                    self.expect(TokenType::Then)?;
                    let result = self.parse_expr(0)?;
                    whens.push((cond, result));
                }
                let else_expr = if matches!(self.current().token_type, TokenType::Else) {
                    self.advance(); // consume ELSE
                    Some(Box::new(self.parse_expr(0)?))
                } else {
                    None
                };
                self.expect(TokenType::End)?; // consumes END
                self.recursion_depth -= 1;
                Ok(Expr::Case { whens, else_expr })
            }
            // Unary operators (with depth guard to prevent stack overflow on chained NOT/-)
            TokenType::Not => {
                self.advance();
                self.recursion_depth += 1;
                if self.recursion_depth > MAX_RECURSION_DEPTH {
                    self.recursion_depth -= 1;
                    return Err(self.error("Expression nesting too deep"));
                }
                // 🔑 SQL precedence: NOT binds tighter than AND(2)/OR(1) but
                // looser than comparisons(3)/arithmetic(4,5). Use min_precedence=3
                // so `NOT v > 20` parses as `NOT (v > 20)` (not `(NOT v) > 20`).
                // Previously this was 10, which stopped before the comparison
                // operator, producing wrong results (NOT v > 20 matched nothing).
                let expr = self.parse_expr(3)?;
                self.recursion_depth -= 1;
                Ok(Expr::UnaryOp {
                    op: UnaryOperator::Not,
                    expr: Box::new(expr),
                })
            }
            TokenType::Minus => {
                self.advance();
                // 🔑 `-9223372036854775808` (i64::MIN): the lexer emits this as
                // Minus + OverflowInteger(9223372036854775808). Fold the whole
                // literal to i64::MIN. (Without this, OverflowInteger alone is
                // out of i64 range as a positive value, and negating i64::MAX
                // gives i64::MIN+1.)
                if let TokenType::OverflowInteger(big) = &self.current().token_type {
                    if *big == 9223372036854775808_i128 {
                        self.advance();
                        return Ok(Expr::Literal(Value::Integer(i64::MIN)));
                    }
                }
                self.recursion_depth += 1;
                if self.recursion_depth > MAX_RECURSION_DEPTH {
                    self.recursion_depth -= 1;
                    return Err(self.error("Expression nesting too deep"));
                }
                let expr = self.parse_expr(10)?;
                self.recursion_depth -= 1;
                Ok(Expr::UnaryOp {
                    op: UnaryOperator::Minus,
                    expr: Box::new(expr),
                })
            }
            TokenType::Plus => {
                self.advance();
                self.recursion_depth += 1;
                if self.recursion_depth > MAX_RECURSION_DEPTH {
                    self.recursion_depth -= 1;
                    return Err(self.error("Expression nesting too deep"));
                }
                let expr = self.parse_expr(10)?;
                self.recursion_depth -= 1;
                Ok(Expr::UnaryOp {
                    op: UnaryOperator::Plus,
                    expr: Box::new(expr),
                })
            }

            // Parenthesized expression OR subquery
            TokenType::LParen => {
                self.advance();

                // Guard against stack overflow on deeply nested parens. Each
                // nesting level adds several parser stack frames (parse_expr ->
                // parse_prefix_expr -> ...), so the limit must stay well below
                // the per-thread stack size (~512KB for test threads). 64 levels
                // is ample for any real SQL and bounds the worst-case stack to
                // a few hundred KB.
                self.recursion_depth += 1;
                if self.recursion_depth > MAX_RECURSION_DEPTH {
                    self.recursion_depth -= 1;
                    return Err(self.error("Expression nesting too deep"));
                }

                // Check if this is a subquery (SELECT ...)
                let result = if matches!(self.current().token_type, TokenType::Select) {
                    let subquery = self.parse_select()?;
                    self.expect(TokenType::RParen)?;
                    Ok(Expr::Subquery(Box::new(subquery)))
                } else {
                    // Otherwise, it's a regular parenthesized expression
                    let expr = self.parse_expr(0)?;
                    self.expect(TokenType::RParen)?;
                    Ok(expr)
                };

                self.recursion_depth -= 1;
                result
            }

            // 🔖 BLOB hex literal X'0aff00' (SQLite-compatible): the lexer
            // emits Identifier("X") + String — consume the pair here.
            TokenType::Identifier(name)
                if name.eq_ignore_ascii_case("X")
                    && matches!(self.peek_token_type(), TokenType::String(_)) =>
            {
                self.advance(); // X
                let hex = match self.current().token_type.clone() {
                    TokenType::String(s) => s,
                    _ => return Err(self.error("Expected hex string after X")),
                };
                self.advance();
                let bytes = decode_hex_literal(&hex)
                    .map_err(|e| self.error(&format!("Invalid hex blob literal: {e}")))?;
                Ok(Expr::Literal(Value::Blob(ArcBytes::new(bytes))))
            }
            // Literals
            TokenType::OverflowInteger(big) => {
                // A pure-integer literal that overflowed i64 (e.g. 2^63).
                // Positive → out of INTEGER range, keep as Float. The i64::MIN
                // case (-2^63) is folded in the Minus prefix branch below.
                let big = *big;
                self.advance();
                Ok(Expr::Literal(Value::Float(big as f64)))
            }
            TokenType::PureInteger(i) => {
                let i = *i;
                self.advance();
                Ok(Expr::Literal(Value::Integer(i)))
            }
            TokenType::Number(n) => {
                let n = *n;
                self.advance();
                // 🔑 The lexer already determined whether this is a pure integer
                // (no '.' or 'e' in the source) via is_pure_int, and emitted it
                // as Number(i as f64) for integers or Number(f64) for floats.
                // For pure integers, the lexer stored i as f64 — recover the
                // Integer type. For floats (7.0, 1e15), keep as Float.
                //
                // Detection: the lexer stores pure integers as exact i64→f64
                // casts. We can distinguish them from genuine float literals by
                // checking if the f64 round-trips exactly through i64 and is
                // in range — BUT only for values that don't have a fractional
                // part (fract() == 0). The key insight: the lexer already
                // separated them; pure-int Number tokens have their value set
                // via `i as f64` (exact for |i| < 2^53), while float tokens
                // have the raw parse. We can't tell them apart by value alone.
                //
                // Solution: rely on the lexer's OverflowInteger for large ints,
                // and for Number tokens, convert to Integer only if the value
                // fits i64 and is an exact integer (no fractional part). This
                // means 7.0 stays Float (correct — user wrote a float literal),
                // while 42 (pure int from lexer) becomes Integer.
                //
                // But wait — the lexer already did `i as f64` for pure ints.
                // Both 42 and 7.0 arrive as Number(f64). We can't distinguish.
                //
                // The real fix: change the lexer to emit a distinct token for
                // pure integers vs floats. But that's a large change. Instead,
                // accept that 7.0 == 42.0 are both stored as Float here, and
                // let downstream integer coercion (row_converter) handle INT
                // column storage. This matches Postgres behavior: SELECT 7.0
                // returns numeric/float, not integer.
                Ok(Expr::Literal(Value::Float(n)))
            }
            TokenType::String(s) => {
                let s = s.clone();
                self.advance();
                Ok(Expr::Literal(Value::text(s)))
            }
            TokenType::True => {
                self.advance();
                Ok(Expr::Literal(Value::Bool(true)))
            }
            TokenType::False => {
                self.advance();
                Ok(Expr::Literal(Value::Bool(false)))
            }
            TokenType::Null => {
                self.advance();
                Ok(Expr::Literal(Value::Null))
            }

            // Bind variable (? or ?1, ?2, ...)
            TokenType::Parameter(idx) => {
                let idx = if *idx == 0 {
                    // Unnamed ?: auto-assign sequential 1-based index
                    let next = self.next_param_idx;
                    self.next_param_idx += 1;
                    next
                } else {
                    *idx
                };
                self.advance();
                Ok(Expr::Parameter(idx))
            }

            // ARRAY[...] literal for vectors
            TokenType::Array => {
                self.advance();
                self.expect(TokenType::LBracket)?;

                // Parse array elements
                let mut elements = Vec::new();
                if !matches!(self.current().token_type, TokenType::RBracket) {
                    loop {
                        // Parse numeric literal
                        let elem = match &self.current().token_type {
                            TokenType::Number(n) => {
                                let n = *n;
                                self.advance();
                                n as f32
                            }
                            TokenType::PureInteger(i) => {
                                let i = *i;
                                self.advance();
                                i as f32
                            }
                            TokenType::Minus => {
                                self.advance();
                                if let TokenType::PureInteger(i) = self.current().token_type {
                                    self.advance();
                                    -(i as f32)
                                } else if let TokenType::Number(n) = self.current().token_type {
                                    self.advance();
                                    -(n as f32)
                                } else {
                                    return Err(
                                        self.error("Expected number after minus sign in ARRAY")
                                    );
                                }
                            }
                            _ => return Err(self.error("ARRAY elements must be numeric literals")),
                        };
                        elements.push(elem);

                        if !self.match_token(TokenType::Comma) {
                            break;
                        }
                    }
                }

                self.expect(TokenType::RBracket)?;
                Ok(Expr::Literal(Value::Vector(crate::types::ArcVec::new(
                    elements,
                ))))
            }

            // Identifier or function call or qualified column
            TokenType::Identifier(_) => {
                let name = self.parse_identifier()?;

                // Check for qualified column name (table.column)
                if matches!(self.current().token_type, TokenType::Dot) {
                    self.advance(); // consume the dot
                    let column_name = self.parse_identifier()?;
                    let qualified_name = format!("{}.{}", name, column_name);
                    return Ok(Expr::Column(qualified_name));
                }

                // Check for function call
                if matches!(self.current().token_type, TokenType::LParen) {
                    self.advance();

                    // Check for DISTINCT keyword (COUNT(DISTINCT column))
                    let distinct = self.match_token(TokenType::Distinct);

                    // 🔑 CAST(expr AS type) — standard SQL syntax. Parse the
                    // value expression, expect AS, then read the type name, and
                    // lower to the existing cast(value, 'TYPE') function form.
                    // The 2-arg function form cast(value, 'TYPE') (comma-separated)
                    // is handled by the generic function-call path below.
                    if name.eq_ignore_ascii_case("CAST") && !distinct {
                        let value = self.parse_expr(0)?;
                        // AS keyword → standard CAST syntax.
                        // Comma → legacy cast(value, type) function form.
                        if self.match_token(TokenType::As) {
                            // The target type is a keyword token (Integer/Float/...)
                            // in the lexer, so we can't use parse_identifier here.
                            let type_name = match self.current().token_type {
                                TokenType::Integer => "INTEGER".to_string(),
                                TokenType::BigInt => "BIGINT".to_string(),
                                TokenType::Float => "FLOAT".to_string(),
                                TokenType::Text => "TEXT".to_string(),
                                TokenType::Boolean => "BOOLEAN".to_string(),
                                TokenType::Timestamp => "TIMESTAMP".to_string(),
                                TokenType::Identifier(ref s) => s.to_uppercase(),
                                _ => return Err(self.error("Expected type name in CAST")),
                            };
                            self.advance();
                            self.expect(TokenType::RParen)?;
                            return Ok(Expr::FunctionCall {
                                name: "cast".to_string(),
                                args: vec![value, Expr::Literal(Value::text(type_name))],
                                distinct: false,
                            });
                        } else if self.match_token(TokenType::Comma) {
                            // Legacy function form: cast(value, 'TYPE').
                            let type_arg = self.parse_expr(0)?;
                            self.expect(TokenType::RParen)?;
                            return Ok(Expr::FunctionCall {
                                name: "cast".to_string(),
                                args: vec![value, type_arg],
                                distinct: false,
                            });
                        } else {
                            return Err(self.error("Expected AS or ',' in CAST(expr AS type)"));
                        }
                    }

                    let args = if matches!(self.current().token_type, TokenType::RParen) {
                        Vec::new()
                    } else if matches!(self.current().token_type, TokenType::Star) {
                        // Special case: COUNT(*), support * as argument
                        self.advance();
                        vec![Expr::Column("*".to_string())]
                    } else {
                        self.parse_expr_list()?
                    };
                    // 🔑 Standard SQL SUBSTRING form (round-12):
                    // SUBSTRING(expr FROM start [FOR len]) — the comma form
                    // was already supported; the standard form only parsed
                    // the first arg then failed on FROM with a confusing
                    // "Expected RParen". Rewritten into the existing
                    // FunctionCall("substr", [expr, start, len?]) shape.
                    let (name, args) = if name.eq_ignore_ascii_case("substring")
                        && matches!(self.current().token_type, TokenType::From)
                        && args.len() == 1
                    {
                        self.advance(); // FROM
                        let start = self.parse_expr(0)?;
                        let len = if matches!(
                            &self.current().token_type,
                            TokenType::Identifier(w) if w.eq_ignore_ascii_case("FOR")
                        ) {
                            self.advance();
                            Some(self.parse_expr(0)?)
                        } else {
                            None
                        };
                        self.expect(TokenType::RParen)?;
                        let mut sargs = Vec::with_capacity(3);
                        sargs.push(args.into_iter().next().unwrap());
                        sargs.push(start);
                        if let Some(l) = len {
                            sargs.push(l);
                        }
                        ("substr".to_string(), sargs)
                    } else {
                        self.expect(TokenType::RParen)?;
                        (name, args)
                    };

                    // Special handling for POINT(x, y) constructor — auto-converts to 3D (z=0)
                    if name.to_uppercase() == "POINT" {
                        if args.len() != 2 {
                            return Err(self.error("POINT() requires exactly 2 arguments (x, y)"));
                        }

                        // Evaluate arguments to get numeric values (supports negatives)
                        let x = Self::eval_num(&args[0]).map_err(|_| {
                            self.error("POINT() arguments must be numeric literals")
                        })?;
                        let y = Self::eval_num(&args[1]).map_err(|_| {
                            self.error("POINT() arguments must be numeric literals")
                        })?;

                        use crate::types::{Geometry, Point3D};
                        Ok(Expr::Literal(Value::spatial(Geometry::Point3D(
                            Point3D::new(x, y, 0.0),
                        ))))
                    } else if name.to_uppercase() == "POINT3D" {
                        if args.len() != 3 {
                            return Err(
                                self.error("POINT3D() requires exactly 3 arguments (x, y, z)")
                            );
                        }
                        let x = Self::eval_num(&args[0]).map_err(|_| {
                            self.error("POINT3D() arguments must be numeric literals")
                        })?;
                        let y = Self::eval_num(&args[1]).map_err(|_| {
                            self.error("POINT3D() arguments must be numeric literals")
                        })?;
                        let z = Self::eval_num(&args[2]).map_err(|_| {
                            self.error("POINT3D() arguments must be numeric literals")
                        })?;
                        use crate::types::{Geometry as G3, Point3D};
                        Ok(Expr::Literal(Value::spatial(G3::Point3D(Point3D::new(
                            x, y, z,
                        )))))
                    } else if name.to_uppercase() == "MATCH"
                        || name.to_uppercase() == "MATCH_AGAINST"
                    {
                        // MATCH(column) AGAINST(query) or MATCH(column, query)
                        if args.len() == 2 {
                            // Short form: MATCH(column, query_text)
                            let column = match &args[0] {
                                Expr::Column(col_name) => col_name.clone(),
                                _ => {
                                    return Err(
                                        self.error("MATCH() first argument must be a column name")
                                    )
                                }
                            };
                            let query = match &args[1] {
                                Expr::Literal(Value::Text(s)) => s.to_string(),
                                // 🔑 Parameterized MATCH: encode as a sentinel
                                // the executor's substitute_params_stmt resolves
                                // against the bound params (must be Text).
                                Expr::Parameter(idx) => format!("\x00?{idx}"),
                                _ => {
                                    return Err(self.error(
                                        "MATCH() second argument must be a string or parameter",
                                    ))
                                }
                            };
                            // Same quoted-phrase detection as MATCH … AGAINST:
                            // the short form used to force `phrase: false`, so
                            // `MATCH(body, '"a b"')` silently ran as `a AND b`.
                            let (query, phrase) = split_match_phrase(query);
                            Ok(Expr::Match {
                                column,
                                query,
                                phrase,
                            })
                        } else if args.len() == 1 {
                            // Long form: MATCH(column) AGAINST(query)
                            let column = match &args[0] {
                                Expr::Column(col_name) => col_name.clone(),
                                _ => {
                                    return Err(self.error("MATCH() argument must be a column name"))
                                }
                            };

                            // Expect AGAINST keyword
                            if !self.match_keyword("AGAINST") {
                                return Err(self.error("Expected AGAINST after MATCH(column)"));
                            }

                            // Expect (query_string)
                            self.expect(TokenType::LParen)?;
                            let query = match self.current().token_type {
                                TokenType::String(ref s) => s.clone(),
                                TokenType::Parameter(idx) => {
                                    // 🔑 Parameterized AGAINST(?) — sentinel,
                                    // resolved by substitute_params_stmt. (No
                                    // advance here — the shared one below runs
                                    // for every branch.)
                                    let idx = if idx == 0 {
                                        let next = self.next_param_idx;
                                        self.next_param_idx += 1;
                                        next
                                    } else {
                                        idx
                                    };
                                    format!("\x00?{idx}")
                                }
                                _ => {
                                    return Err(self
                                        .error("AGAINST() requires a string literal or parameter"))
                                }
                            };
                            self.advance();
                            self.expect(TokenType::RParen)?;

                            let (query, phrase) = split_match_phrase(query);

                            Ok(Expr::Match {
                                column,
                                query,
                                phrase,
                            })
                        } else {
                            Err(self.error("MATCH() requires 1 or 2 arguments"))
                        }
                    } else if matches!(name.to_uppercase().as_str(), "KNN_SEARCH" | "VECTOR_SEARCH")
                    {
                        // KNN_SEARCH(vector_column, query_vector, k)
                        // 🔴 `VECTOR_SEARCH(col, [...], k)` 是同一个谓词的旧写法，解析成
                        // 同一个节点。此前它是一个普通的函数调用，只有一条"直接查向量索引"
                        // 的快路径认它: 没有可用索引的时候（表小、图还没建好、行还在写缓冲
                        // 里）静默返回 0 行，事务里报 "Unknown function: VECTOR_SEARCH"，
                        // 与其他子句组合时子句被丢掉。现在与 KNN_SEARCH 同一套语义:
                        // 没有索引时全表精确近邻，事务里看得到本事务的写入。
                        let fname = name.to_uppercase();
                        if args.len() != 3 {
                            return Err(self.error(&format!(
                                "{fname}() requires 3 arguments: column, query_vector, k"
                            )));
                        }

                        // Extract column name
                        let column = match &args[0] {
                            Expr::Column(col_name) => col_name.clone(),
                            _ => {
                                return Err(self.error(&format!(
                                    "{fname}() first argument must be a column name"
                                )))
                            }
                        };

                        // Extract query vector. Accept both the bare literal
                        // (`[1.0, 2.0]`) and the quoted form (`'[1.0, 2.0]'`) —
                        // the `<->` ordering path coerces quoted text the same
                        // way, and the asymmetry rejected SQL that differed from
                        // the ORDER BY spelling only in quotes.
                        let query_vector = match &args[1] {
                            Expr::Literal(Value::Vector(vec)) => vec.clone(),
                            Expr::Literal(Value::Text(s)) => {
                                match Value::parse_bracketed_vector(s.as_str()) {
                                    Some(Value::Vector(vec)) => vec,
                                    _ => {
                                        return Err(self.error(&format!(
                                        "{fname}() second argument must be a vector literal [...]"
                                    )))
                                    }
                                }
                            }
                            _ => {
                                return Err(self.error(&format!(
                                    "{fname}() second argument must be a vector literal [...]"
                                )))
                            }
                        };

                        // Extract k
                        let k = match &args[2] {
                            Expr::Literal(Value::Integer(i)) if *i > 0 => *i as usize,
                            _ => {
                                return Err(self.error(&format!(
                                    "{fname}() third argument must be a positive integer"
                                )))
                            }
                        };

                        Ok(Expr::KnnSearch {
                            column,
                            query_vector,
                            k,
                        })
                    } else if name.to_uppercase() == "KNN_DISTANCE" {
                        // KNN_DISTANCE(vector_column, query_vector)
                        if args.len() != 2 {
                            return Err(self.error(
                                "KNN_DISTANCE() requires 2 arguments: column, query_vector",
                            ));
                        }

                        // Extract column name
                        let column = match &args[0] {
                            Expr::Column(col_name) => col_name.clone(),
                            _ => {
                                return Err(self
                                    .error("KNN_DISTANCE() first argument must be a column name"))
                            }
                        };

                        // Extract query vector（裸字面量与带引号的写法都认，同 KNN_SEARCH）
                        let query_vector = match &args[1] {
                            Expr::Literal(Value::Vector(vec)) => vec.clone(),
                            Expr::Literal(Value::Text(s)) => {
                                match Value::parse_bracketed_vector(s.as_str()) {
                                    Some(Value::Vector(vec)) => vec,
                                    _ => {
                                        return Err(self.error(
                                            "KNN_DISTANCE() second argument must be a vector literal [...]",
                                        ))
                                    }
                                }
                            }
                            _ => {
                                return Err(self.error(
                                    "KNN_DISTANCE() second argument must be a vector literal [...]",
                                ))
                            }
                        };

                        // 🔴 `KNN_DISTANCE(列, [向量])` 就是"这一行的向量到查询向量的 L2
                        // 距离"，与 `列 <-> [向量]` 是同一个表达式，直接解析成它。此前它
                        // 是独立的节点，只有物化路径上的一个求值分支认它: WHERE 里一律
                        // 0 行（列存扫描 / JOIN 的按位置求值器不认，出错被当成"不匹配"），
                        // SELECT 里报 "unsupported expression"。
                        Ok(Expr::BinaryOp {
                            left: Box::new(Expr::Column(column)),
                            op: BinaryOperator::L2Distance,
                            right: Box::new(Expr::Literal(Value::Vector(query_vector))),
                        })
                    } else if name.to_uppercase() == "ST_WITHIN" {
                        // ST_WITHIN(point_column, min_x, min_y, max_x, max_y)
                        if args.len() != 5 {
                            return Err(self.error("ST_WITHIN() requires 5 arguments: column, min_x, min_y, max_x, max_y"));
                        }

                        let column = match &args[0] {
                            Expr::Column(col_name) => col_name.clone(),
                            _ => {
                                return Err(
                                    self.error("ST_WITHIN() first argument must be a column name")
                                )
                            }
                        };

                        let min_x = Self::eval_num(&args[1])
                            .map_err(|_| self.error("ST_WITHIN() min_x must be a number"))?;

                        let min_y = Self::eval_num(&args[2])
                            .map_err(|_| self.error("ST_WITHIN() min_y must be a number"))?;

                        let max_x = Self::eval_num(&args[3])
                            .map_err(|_| self.error("ST_WITHIN() max_x must be a number"))?;

                        let max_y = Self::eval_num(&args[4])
                            .map_err(|_| self.error("ST_WITHIN() max_y must be a number"))?;

                        // 2D ST_WITHIN: the z range is unbounded (±∞) so it does
                        // not filter out any point based on z. Using z∈[0,0] would
                        // wrongly exclude points whose stored z ≠ 0.
                        Ok(Expr::StWithin3D {
                            column,
                            min_x,
                            min_y,
                            min_z: f64::NEG_INFINITY,
                            max_x,
                            max_y,
                            max_z: f64::INFINITY,
                        })
                    } else if name.to_uppercase() == "ST_DISTANCE" {
                        // ST_DISTANCE(point_column, x, y)
                        if args.len() != 3 {
                            return Err(
                                self.error("ST_DISTANCE() requires 3 arguments: column, x, y")
                            );
                        }

                        let column = match &args[0] {
                            Expr::Column(col_name) => col_name.clone(),
                            _ => {
                                return Err(self
                                    .error("ST_DISTANCE() first argument must be a column name"))
                            }
                        };

                        let x = Self::eval_num(&args[1])
                            .map_err(|_| self.error("ST_DISTANCE() x must be a number"))?;
                        let y = Self::eval_num(&args[2])
                            .map_err(|_| self.error("ST_DISTANCE() y must be a number"))?;

                        Ok(Expr::StDistance3D {
                            column,
                            x,
                            y,
                            z: 0.0,
                        })
                    } else if name.to_uppercase() == "ST_KNN" {
                        // ST_KNN(point_column, x, y, k)
                        if args.len() != 4 {
                            return Err(
                                self.error("ST_KNN() requires 4 arguments: column, x, y, k")
                            );
                        }

                        let column = match &args[0] {
                            Expr::Column(col_name) => col_name.clone(),
                            _ => {
                                return Err(
                                    self.error("ST_KNN() first argument must be a column name")
                                )
                            }
                        };

                        let x = Self::eval_num(&args[1])
                            .map_err(|_| self.error("ST_KNN() x must be a number"))?;

                        let y = Self::eval_num(&args[2])
                            .map_err(|_| self.error("ST_KNN() y must be a number"))?;

                        let k = match &args[3] {
                            Expr::Literal(Value::Integer(i)) if *i > 0 => *i as usize,
                            _ => return Err(self.error("ST_KNN() k must be a positive integer")),
                        };

                        Ok(Expr::StKnn3D {
                            column,
                            x,
                            y,
                            z: 0.0,
                            k,
                        })
                    } else if name.to_uppercase() == "ST_WITHIN_3D" {
                        if args.len() != 7 {
                            return Err(self.error("ST_WITHIN_3D() requires 7 arguments: column, min_x, min_y, min_z, max_x, max_y, max_z"));
                        }
                        let column = match &args[0] {
                            Expr::Column(n) => n.clone(),
                            _ => {
                                return Err(
                                    self.error("ST_WITHIN_3D() first argument must be a column")
                                )
                            }
                        };
                        let nums: Result<Vec<f64>> = args[1..]
                            .iter()
                            .map(|a| {
                                Self::eval_num(a).map_err(|_| {
                                    self.error("ST_WITHIN_3D() bounds must be numeric literals")
                                })
                            })
                            .collect();
                        let nums = nums?;
                        Ok(Expr::StWithin3D {
                            column,
                            min_x: nums[0],
                            min_y: nums[1],
                            min_z: nums[2],
                            max_x: nums[3],
                            max_y: nums[4],
                            max_z: nums[5],
                        })
                    } else if name.to_uppercase() == "ST_DISTANCE_3D" {
                        if args.len() != 4 {
                            return Err(self
                                .error("ST_DISTANCE_3D() requires 4 arguments: column, x, y, z"));
                        }
                        let column = match &args[0] {
                            Expr::Column(n) => n.clone(),
                            _ => {
                                return Err(
                                    self.error("ST_DISTANCE_3D() first argument must be a column")
                                )
                            }
                        };
                        let x = Self::eval_num(&args[1])
                            .map_err(|_| self.error("x must be numeric"))?;
                        let y = Self::eval_num(&args[2])
                            .map_err(|_| self.error("y must be numeric"))?;
                        let z = Self::eval_num(&args[3])
                            .map_err(|_| self.error("z must be numeric"))?;
                        Ok(Expr::StDistance3D { column, x, y, z })
                    } else if name.to_uppercase() == "ST_KNN_3D" {
                        if args.len() != 5 {
                            return Err(
                                self.error("ST_KNN_3D() requires 5 arguments: column, x, y, z, k")
                            );
                        }
                        let column = match &args[0] {
                            Expr::Column(n) => n.clone(),
                            _ => {
                                return Err(
                                    self.error("ST_KNN_3D() first argument must be a column")
                                )
                            }
                        };
                        let x = Self::eval_num(&args[1])
                            .map_err(|_| self.error("x must be numeric"))?;
                        let y = Self::eval_num(&args[2])
                            .map_err(|_| self.error("y must be numeric"))?;
                        let z = Self::eval_num(&args[3])
                            .map_err(|_| self.error("z must be numeric"))?;
                        let k = match &args[4] {
                            Expr::Literal(Value::Integer(i)) if *i > 0 => *i as usize,
                            _ => return Err(self.error("ST_KNN_3D() k must be a positive integer")),
                        };
                        Ok(Expr::StKnn3D { column, x, y, z, k })
                    } else if name.to_uppercase() == "ST_RADIUS_3D" {
                        if args.len() != 5 {
                            return Err(self.error(
                                "ST_RADIUS_3D() requires 5 arguments: column, x, y, z, radius",
                            ));
                        }
                        let column = match &args[0] {
                            Expr::Column(n) => n.clone(),
                            _ => {
                                return Err(
                                    self.error("ST_RADIUS_3D() first argument must be a column")
                                )
                            }
                        };
                        let x = Self::eval_num(&args[1])
                            .map_err(|_| self.error("x must be numeric"))?;
                        let y = Self::eval_num(&args[2])
                            .map_err(|_| self.error("y must be numeric"))?;
                        let z = Self::eval_num(&args[3])
                            .map_err(|_| self.error("z must be numeric"))?;
                        let radius = Self::eval_num(&args[4])
                            .map_err(|_| self.error("radius must be numeric"))?;
                        Ok(Expr::StRadius3D {
                            column,
                            x,
                            y,
                            z,
                            radius,
                        })
                    } else {
                        let fc = Expr::FunctionCall {
                            name,
                            args,
                            distinct,
                        };
                        // Check for OVER (window function)
                        if matches!(self.current().token_type, TokenType::Over) {
                            return self.parse_window_spec(fc);
                        }
                        Ok(fc)
                    }
                } else {
                    Ok(Expr::Column(name))
                }
            }

            // Vector literal [1.0, 2.0, 3.0]
            TokenType::LBracket => {
                self.advance();
                // 🚨 Depth guard (fuzzer-found crash-d4ff16a9): `[[[[...`
                // recurses parse_expr_list → parse_expr → parse_prefix_expr
                // once per byte with no bound — stack overflow under ASAN.
                self.recursion_depth += 1;
                if self.recursion_depth > MAX_RECURSION_DEPTH {
                    self.recursion_depth -= 1;
                    return Err(self.error("Expression nesting too deep"));
                }
                let values = self.parse_expr_list();
                self.recursion_depth -= 1;
                let values = values?;
                self.expect(TokenType::RBracket)?;

                // Convert to Value::Vector
                let floats: Vec<f32> = values
                    .into_iter()
                    .enumerate()
                    .map(|(idx, e)| {
                        match e {
                            Expr::Literal(Value::Float(f)) => Ok(f as f32),
                            Expr::Literal(Value::Integer(i)) => Ok(i as f32),
                            // 🔧 支持负数：-1.0 会被解析成 UnaryOp
                            Expr::UnaryOp {
                                op: UnaryOperator::Minus,
                                expr,
                            } => match *expr {
                                Expr::Literal(Value::Float(f)) => Ok(-(f as f32)),
                                Expr::Literal(Value::Integer(i)) => Ok(-(i as f32)),
                                _ => {
                                    Err(self
                                        .error(&format!("Invalid vector element at index {}", idx)))
                                }
                            },
                            _ => {
                                debug_log!("🔍 向量解析失败 at index {}: expr = {:?}", idx, e);
                                Err(self.error(&format!(
                                    "Vector elements must be numbers (found {:?} at index {})",
                                    e, idx
                                )))
                            }
                        }
                    })
                    .collect::<Result<Vec<f32>>>()?;

                Ok(Expr::Literal(Value::Vector(crate::types::ArcVec::new(
                    floats,
                ))))
            }

            _ => Err(self.error("Expected expression")),
        }
    }

    /// Check if the current token starts a postfix operator.
    fn can_parse_postfix(&self) -> bool {
        match &self.current().token_type {
            TokenType::Is => true,
            TokenType::Not => {
                matches!(
                    self.peek_token_type(),
                    TokenType::In | TokenType::Like | TokenType::Between
                )
            }
            TokenType::Like | TokenType::In | TokenType::Between => true,
            _ => false,
        }
    }

    /// Parse a single postfix operator (IS NULL, IN, LIKE, BETWEEN, NOT IN/LIKE/BETWEEN).
    fn parse_single_postfix(&mut self, expr: Expr) -> Result<Expr> {
        match &self.current().token_type {
            TokenType::Is => {
                self.advance();
                let negated = self.match_token(TokenType::Not);
                self.expect(TokenType::Null)?;
                Ok(Expr::IsNull {
                    expr: Box::new(expr),
                    negated,
                })
            }
            TokenType::Not => {
                self.advance(); // consume NOT

                match &self.current().token_type {
                    TokenType::In => {
                        self.advance();
                        self.expect(TokenType::LParen)?;

                        let list = if matches!(self.current().token_type, TokenType::Select) {
                            let subquery = self.parse_select()?;
                            vec![Expr::Subquery(Box::new(subquery))]
                        } else {
                            self.parse_expr_list()?
                        };

                        self.expect(TokenType::RParen)?;
                        Ok(Expr::In {
                            expr: Box::new(expr),
                            list,
                            negated: true,
                        })
                    }
                    TokenType::Like => {
                        self.advance();
                        let pattern = self.parse_expr(4)?;
                        let escape = self.parse_like_escape()?;
                        Ok(Expr::Like {
                            expr: Box::new(expr),
                            pattern: Box::new(pattern),
                            negated: true,
                            escape,
                        })
                    }
                    TokenType::Between => {
                        self.advance();
                        let low = self.parse_expr(4)?;
                        self.expect(TokenType::And)?;
                        let high = self.parse_expr(4)?;
                        Ok(Expr::Between {
                            expr: Box::new(expr),
                            low: Box::new(low),
                            high: Box::new(high),
                            negated: true,
                        })
                    }
                    _ => Err(self.error("Expected IN, LIKE, or BETWEEN after NOT")),
                }
            }
            TokenType::Like => {
                self.advance();
                let pattern = self.parse_expr(4)?;
                let escape = self.parse_like_escape()?;
                Ok(Expr::Like {
                    expr: Box::new(expr),
                    pattern: Box::new(pattern),
                    negated: false,
                    escape,
                })
            }
            TokenType::In => {
                self.advance();
                self.expect(TokenType::LParen)?;

                let list = if matches!(self.current().token_type, TokenType::Select) {
                    let subquery = self.parse_select()?;
                    vec![Expr::Subquery(Box::new(subquery))]
                } else {
                    self.parse_expr_list()?
                };

                self.expect(TokenType::RParen)?;
                Ok(Expr::In {
                    expr: Box::new(expr),
                    list,
                    negated: false,
                })
            }
            TokenType::Between => {
                self.advance();
                let low = self.parse_expr(4)?;
                self.expect(TokenType::And)?;
                let high = self.parse_expr(4)?;
                Ok(Expr::Between {
                    expr: Box::new(expr),
                    low: Box::new(low),
                    high: Box::new(high),
                    negated: false,
                })
            }
            _ => unreachable!("can_parse_postfix should prevent this"),
        }
    }

    fn try_parse_binary_op(&self) -> Option<BinaryOperator> {
        match &self.current().token_type {
            TokenType::Eq => Some(BinaryOperator::Eq),
            TokenType::Ne => Some(BinaryOperator::Ne),
            TokenType::Lt => Some(BinaryOperator::Lt),
            TokenType::Gt => Some(BinaryOperator::Gt),
            TokenType::Le => Some(BinaryOperator::Le),
            TokenType::Ge => Some(BinaryOperator::Ge),
            TokenType::And => Some(BinaryOperator::And),
            TokenType::Or => Some(BinaryOperator::Or),
            TokenType::Plus => Some(BinaryOperator::Add),
            TokenType::Minus => Some(BinaryOperator::Sub),
            TokenType::Star => Some(BinaryOperator::Mul),
            TokenType::Slash => Some(BinaryOperator::Div),
            TokenType::Percent => Some(BinaryOperator::Mod),
            // 🔑 SQL string concatenation operator.
            TokenType::DoublePipe => Some(BinaryOperator::Concat),
            // E-SQL Vector Distance Operators
            TokenType::L2Distance => Some(BinaryOperator::L2Distance),
            TokenType::CosineDistance => Some(BinaryOperator::CosineDistance),
            TokenType::DotProduct => Some(BinaryOperator::DotProduct),
            _ => None,
        }
    }

    // Helper methods

    fn parse_identifier(&mut self) -> Result<String> {
        if let TokenType::Identifier(name) = &self.current().token_type {
            if name.len() > MAX_IDENTIFIER_LENGTH {
                return Err(self.error("Identifier too long"));
            }
            let name = name.clone();
            self.advance();
            Ok(name)
        } else {
            Err(self.error("Expected identifier"))
        }
    }

    /// Context-sensitive keyword match: consumes the current token if it is an
    /// identifier spelled `kw` (case-insensitive). Used for words like
    /// `CONFLICT` / `REPLACE` that must NOT become reserved keywords because
    /// they are also valid column names or function names elsewhere.
    fn match_keyword_ident(&mut self, kw: &str) -> bool {
        if let TokenType::Identifier(s) = &self.current().token_type {
            if s.eq_ignore_ascii_case(kw) {
                self.advance();
                return true;
            }
        }
        false
    }

    /// 🔖 Optional `ESCAPE '<single char>'` after a LIKE pattern. `ESCAPE`
    /// stays an unreserved word (matched case-insensitively as an
    /// identifier) so a column named escape keeps working.
    fn parse_like_escape(&mut self) -> Result<Option<char>> {
        if !self.match_keyword_ident("ESCAPE") {
            return Ok(None);
        }
        match self.current().token_type.clone() {
            TokenType::PureInteger(_) | TokenType::Identifier(_) => {
                Err(self.error("ESCAPE requires a single-character string literal"))
            }
            TokenType::String(lit) => {
                self.advance();
                let mut it = lit.chars();
                match (it.next(), it.next()) {
                    (Some(c), None) => Ok(Some(c)),
                    _ => Err(self.error("ESCAPE requires a SINGLE character (e.g. ESCAPE '$')")),
                }
            }
            _ => Err(self.error("Expected string literal after ESCAPE")),
        }
    }

    /// `match_keyword_ident` with a descriptive error on mismatch.
    fn expect_keyword_ident(&mut self, kw: &str) -> Result<()> {
        if self.match_keyword_ident(kw) {
            Ok(())
        } else {
            Err(self.error(&format!("Expected {}", kw.to_uppercase())))
        }
    }

    fn parse_identifier_list(&mut self) -> Result<Vec<String>> {
        let mut list = Vec::new();
        loop {
            list.push(self.parse_identifier()?);
            if !self.match_token(TokenType::Comma) {
                break;
            }
        }
        Ok(list)
    }

    fn parse_expr_list(&mut self) -> Result<Vec<Expr>> {
        let mut list = Vec::new();
        loop {
            list.push(self.parse_expr(0)?);
            if !self.match_token(TokenType::Comma) {
                break;
            }
        }
        Ok(list)
    }

    fn eval_num(expr: &Expr) -> std::result::Result<f64, ()> {
        match expr {
            Expr::Literal(Value::Float(f)) => Ok(*f),
            Expr::Literal(Value::Integer(i)) => Ok(*i as f64),
            Expr::UnaryOp { op, expr, .. } => {
                let v = Self::eval_num(expr)?;
                match op {
                    UnaryOperator::Minus => Ok(-v),
                    UnaryOperator::Plus => Ok(v),
                    _ => Err(()),
                }
            }
            _ => Err(()),
        }
    }

    fn parse_usize(&mut self) -> Result<usize> {
        if let TokenType::PureInteger(i) = self.current().token_type {
            if i < 0 {
                return Err(self.error("Expected non-negative integer"));
            }
            self.advance();
            Ok(i as usize)
        } else if let TokenType::Number(n) = self.current().token_type {
            if n < 0.0 || n.fract() != 0.0 {
                return Err(self.error("Expected non-negative integer"));
            }
            if n > usize::MAX as f64 {
                return Err(self.error("Number too large for usize"));
            }
            let v = n as usize;
            if (v as f64 - n).abs() > 0.5 {
                return Err(self.error("Number too large for usize (precision loss)"));
            }
            self.advance();
            Ok(v)
        } else {
            Err(self.error("Expected number"))
        }
    }

    /// 🚀 Phase 4: Parse i64 (支持负数)
    fn parse_i64(&mut self) -> Result<i64> {
        if let TokenType::PureInteger(i) = self.current().token_type {
            self.advance();
            Ok(i)
        } else if let TokenType::Number(n) = self.current().token_type {
            if n.fract() != 0.0 {
                return Err(self.error("Expected integer"));
            }
            if n > i64::MAX as f64 || n < i64::MIN as f64 {
                return Err(self.error("Integer out of range"));
            }
            let v = n as i64;
            if (v as f64 - n).abs() > 0.5 {
                return Err(self.error("Integer out of range (precision loss)"));
            }
            self.advance();
            Ok(v)
        } else {
            Err(self.error("Expected number"))
        }
    }

    fn current(&self) -> &Token {
        self.tokens.get(self.position).unwrap_or_else(|| {
            static EOF: Token = Token {
                token_type: TokenType::Eof,
                line: 0,
                column: 0,
            };
            &EOF
        })
    }

    fn peek_token_type(&self) -> &TokenType {
        if self.position + 1 < self.tokens.len() {
            &self.tokens[self.position + 1].token_type
        } else {
            &TokenType::Eof
        }
    }

    fn advance(&mut self) {
        if !self.tokens.is_empty() && self.position < self.tokens.len() - 1 {
            self.position += 1;
        }
    }

    fn match_token(&mut self, token_type: TokenType) -> bool {
        if std::mem::discriminant(&self.current().token_type) == std::mem::discriminant(&token_type)
        {
            self.advance();
            true
        } else {
            false
        }
    }

    fn match_keyword(&mut self, keyword: &str) -> bool {
        if let TokenType::Identifier(ref id) = self.current().token_type {
            if id.to_uppercase() == keyword.to_uppercase() {
                self.advance();
                return true;
            }
        }
        false
    }

    fn expect(&mut self, token_type: TokenType) -> Result<()> {
        if std::mem::discriminant(&self.current().token_type) == std::mem::discriminant(&token_type)
        {
            self.advance();
            Ok(())
        } else {
            Err(self.error(&format!("Expected {:?}", token_type)))
        }
    }

    fn error(&self, msg: &str) -> MoteDBError {
        let token = self.current();
        MoteDBError::ParseError(format!(
            "{} at line {} column {}",
            msg, token.line, token.column
        ))
    }

    /// 🆕 Parse ALTER TABLE statement
    ///
    /// Syntax: ALTER TABLE table_name AUTO_INCREMENT = value
    ///      |  ALTER TABLE table_name ADD [COLUMN] name type [DEFAULT value]
    ///      |  ALTER TABLE table_name FORGET MISSING SEGMENTS
    fn parse_alter_table(&mut self) -> Result<AlterTableStmt> {
        self.expect(TokenType::Alter)?;
        self.expect(TokenType::Table)?;

        let table = self.parse_identifier()?;

        // Branch on ADD vs AUTO_INCREMENT
        if matches!(self.current().token_type, TokenType::Add) {
            self.advance();
            // Optional COLUMN keyword (parsed as identifier since it's not a
            // registered keyword — avoids breaking USING COLUMN in CREATE INDEX).
            if let TokenType::Identifier(name) = &self.current().token_type {
                if name.eq_ignore_ascii_case("COLUMN") {
                    self.advance();
                }
            }
            let col_name = self.parse_identifier()?;
            let data_type = self.parse_data_type()?;
            // 🔑 Parse column constraints in any order: DEFAULT, NULL, NOT NULL.
            // Accepts e.g. `INT DEFAULT 0 NOT NULL`, `INT NOT NULL DEFAULT 0`,
            // `TEXT DEFAULT 'x'`, `INT NOT NULL`.
            let mut default_value: Option<crate::types::Value> = None;
            let mut nullable = true;
            loop {
                if matches!(self.current().token_type, TokenType::Default) {
                    self.advance();
                    let val = match &self.current().token_type {
                        TokenType::PureInteger(i) => {
                            let v = crate::types::Value::Integer(*i);
                            self.advance();
                            v
                        }
                        TokenType::Number(n) => {
                            let v = crate::types::Value::Float(*n);
                            self.advance();
                            v
                        }
                        TokenType::String(s) => {
                            let v = crate::types::Value::Text(s.clone().into());
                            self.advance();
                            v
                        }
                        TokenType::True => {
                            self.advance();
                            crate::types::Value::Bool(true)
                        }
                        TokenType::False => {
                            self.advance();
                            crate::types::Value::Bool(false)
                        }
                        TokenType::Null => {
                            self.advance();
                            crate::types::Value::Null
                        }
                        _ => return Err(self.error("Expected literal value for DEFAULT")),
                    };
                    default_value = Some(val);
                } else if matches!(self.current().token_type, TokenType::Not) {
                    self.advance();
                    if !matches!(self.current().token_type, TokenType::Null) {
                        return Err(self.error("Expected NULL after NOT"));
                    }
                    self.advance();
                    nullable = false;
                } else if matches!(self.current().token_type, TokenType::Null) {
                    self.advance();
                    nullable = true;
                } else {
                    break;
                }
            }
            Ok(AlterTableStmt {
                table,
                action: AlterTableAction::AddColumn {
                    name: col_name,
                    data_type,
                    default_value,
                    nullable,
                },
            })
        } else if matches!(self.current().token_type, TokenType::Drop) {
            // 🔖 B2: ALTER TABLE t DROP COLUMN name
            self.advance();
            if let TokenType::Identifier(name) = &self.current().token_type {
                if name.eq_ignore_ascii_case("COLUMN") {
                    self.advance();
                }
            }
            let col_name = self.parse_identifier()?;
            Ok(AlterTableStmt {
                table,
                action: AlterTableAction::DropColumn { name: col_name },
            })
        } else if let TokenType::Identifier(w) = &self.current().token_type {
            // 🔴 0.18.8: ALTER TABLE t FORGET MISSING SEGMENTS (no registered
            // keywords: matched as identifiers, like RENAME … TO above and
            // below).
            if w.eq_ignore_ascii_case("FORGET") {
                self.advance();
                for word in ["MISSING", "SEGMENTS"] {
                    match &self.current().token_type {
                        TokenType::Identifier(x) if x.eq_ignore_ascii_case(word) => {
                            self.advance();
                        }
                        _ => {
                            return Err(
                                self.error("Expected MISSING SEGMENTS after ALTER TABLE … FORGET")
                            );
                        }
                    }
                }
                return Ok(AlterTableStmt {
                    table,
                    action: AlterTableAction::ForgetMissingSegments,
                });
            }
            if !w.eq_ignore_ascii_case("RENAME") {
                return Err(self.error(
                    "Expected ADD, DROP, RENAME, FORGET, or AUTO_INCREMENT after ALTER TABLE",
                ));
            }
            // 🔖 B2: ALTER TABLE t RENAME COLUMN a TO b
            self.advance();
            if let TokenType::Identifier(name) = &self.current().token_type {
                if name.eq_ignore_ascii_case("COLUMN") {
                    self.advance();
                }
            }
            let old_name = self.parse_identifier()?;
            // TO 关键字（未注册为 token，按标识符匹配）
            match &self.current().token_type {
                TokenType::Identifier(w) if w.eq_ignore_ascii_case("TO") => {
                    self.advance();
                }
                _ => return Err(self.error("Expected TO in RENAME COLUMN")),
            }
            let new_name = self.parse_identifier()?;
            Ok(AlterTableStmt {
                table,
                action: AlterTableAction::RenameColumn { old_name, new_name },
            })
        } else {
            // AUTO_INCREMENT = value
            self.expect(TokenType::AutoIncrement)?;
            self.expect(TokenType::Eq)?;

            let value = match &self.current().token_type {
                TokenType::PureInteger(i) => {
                    let value = *i;
                    self.advance();
                    value
                }
                TokenType::Number(n) => {
                    let f = *n;
                    if f < 0.0 || f > i64::MAX as f64 || f.fract() != 0.0 {
                        return Err(
                            self.error("AUTO_INCREMENT value must be a non-negative integer")
                        );
                    }
                    let value = f as i64;
                    self.advance();
                    value
                }
                _ => return Err(self.error("Expected integer value for AUTO_INCREMENT")),
            };

            Ok(AlterTableStmt {
                table,
                action: AlterTableAction::SetAutoIncrement(value),
            })
        }
    }
}

/// Decode a hex string (X'0aff00' body) into bytes. Accepts an even number
/// of hex digits; empty is a valid zero-length blob.
fn decode_hex_literal(s: &str) -> std::result::Result<Vec<u8>, String> {
    let s = s.trim();
    if !s.len().is_multiple_of(2) {
        return Err("odd number of hex digits".into());
    }
    let mut out = Vec::with_capacity(s.len() / 2);
    let b = s.as_bytes();
    for i in (0..b.len()).step_by(2) {
        let hi = (b[i] as char).to_digit(16).ok_or("non-hex digit")?;
        let lo = (b[i + 1] as char).to_digit(16).ok_or("non-hex digit")?;
        out.push((hi * 16 + lo) as u8);
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sql::lexer::Lexer;

    fn parse_sql(sql: &str) -> Result<Statement> {
        let mut lexer = Lexer::new(sql);
        let tokens = lexer.tokenize()?;
        let mut parser = Parser::new(tokens);
        parser.parse()
    }

    #[test]
    fn test_parse_simple_select() {
        let stmt = parse_sql("SELECT * FROM users").unwrap();
        match stmt {
            Statement::Select { stmt: s, .. } => {
                match &s.from {
                    Some(TableRef::Table { name, .. }) => assert_eq!(name, "users"),
                    _ => panic!("Expected simple table reference"),
                }
                assert!(matches!(s.columns[0], SelectColumn::Star));
            }
            _ => panic!("Expected SELECT statement"),
        }
    }

    #[test]
    fn test_parse_select_with_where() {
        let stmt = parse_sql("SELECT id, name FROM users WHERE age > 18").unwrap();
        match stmt {
            Statement::Select { stmt: s, .. } => {
                match &s.from {
                    Some(TableRef::Table { name, .. }) => assert_eq!(name, "users"),
                    _ => panic!("Expected simple table reference"),
                }
                assert_eq!(s.columns.len(), 2);
                assert!(s.where_clause.is_some());
            }
            _ => panic!("Expected SELECT statement"),
        }
    }

    #[test]
    fn test_parse_insert() {
        let stmt = parse_sql("INSERT INTO users (id, name) VALUES (1, 'John')").unwrap();
        match stmt {
            Statement::Insert(i) => {
                assert_eq!(i.table, "users");
                assert_eq!(i.columns.as_ref().unwrap().len(), 2);
                assert_eq!(i.values.len(), 1);
            }
            _ => panic!("Expected INSERT statement"),
        }
    }

    #[test]
    fn test_parse_update() {
        let stmt = parse_sql("UPDATE users SET name = 'Jane' WHERE id = 1").unwrap();
        match stmt {
            Statement::Update(u) => {
                assert_eq!(u.table, "users");
                assert_eq!(u.assignments.len(), 1);
                assert!(u.where_clause.is_some());
            }
            _ => panic!("Expected UPDATE statement"),
        }
    }

    #[test]
    fn test_parse_delete() {
        let stmt = parse_sql("DELETE FROM users WHERE age < 18").unwrap();
        match stmt {
            Statement::Delete(d) => {
                assert_eq!(d.table, "users");
                assert!(d.where_clause.is_some());
            }
            _ => panic!("Expected DELETE statement"),
        }
    }

    #[test]
    fn test_parse_create_table() {
        let stmt = parse_sql("CREATE TABLE users (id INTEGER, name TEXT)").unwrap();
        match stmt {
            Statement::CreateTable(c) => {
                assert_eq!(c.table, "users");
                assert_eq!(c.columns.len(), 2);
            }
            _ => panic!("Expected CREATE TABLE statement"),
        }
    }
}
