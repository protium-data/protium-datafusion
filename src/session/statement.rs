//! Statements that DataFusion 56 answers wrongly or refuses, although it can answer another form of
//! them.

use std::collections::HashMap;
use std::ops::ControlFlow;
use std::sync::Arc;

use ::datafusion::common::tree_node::{Transformed, TreeNode};
use ::datafusion::common::{internal_datafusion_err, not_impl_datafusion_err};
use ::datafusion::error::{DataFusionError, Result as DfResult};
use ::datafusion::execution::SessionState;
use ::datafusion::logical_expr::{AggregateUDF, DdlStatement, LogicalPlan};
use ::datafusion::sql::parser::{CopyToSource, Statement};
use ::datafusion::sql::sqlparser::ast::{
    Distinct, Expr, GroupByExpr, Ident, JoinConstraint, JoinOperator, OrderBy, OrderByExpr,
    OrderByKind, PipeOperator, Query, Select, SelectFlavor, SelectItem, SetExpr, TableFactor,
    TableWithJoins, Value, ValueWithSpan, VisitMut, VisitorMut, WildcardAdditionalOptions,
};
use ::datafusion::sql::unparser::ast::SelectBuilder;

use super::using::{
    Marker, WithTable, for_each_name, normalized, takes_names_from_outside, with_plain_names,
    without_marks,
};

/// Plans a SQL statement for a session of [`session_context`](crate::session_context).
///
/// [`SessionContext::sql`](::datafusion::prelude::SessionContext::sql) has more errors, because it
/// does not change the statement:
///
/// - After `a FULL JOIN b USING (k)` or a `RIGHT JOIN`, `k` is null in the rows that only `b` has,
///   and `*` can show the wrong one of the two columns, also after a `LEFT JOIN`.
/// - `SELECT -x AS x … ORDER BY -x` is not in this order.
/// - `GROUP BY` with `ORDER BY 2` is an error if the second column is a calculation.
/// - `FROM t` without `SELECT` has no columns.
/// - `PREWHERE`, `CONNECT BY`, and `GROUP BY k GROUPING SETS (…)` are ignored. They are errors here.
/// - A piped aggregate can drop keys from an earlier `GROUP BY`. A piped `RIGHT` or `FULL JOIN`
///   with `USING` or `NATURAL` can lose keys, so write it in `FROM` instead.
///
/// Run the plan with
/// [`SessionContext::execute_logical_plan`](::datafusion::prelude::SessionContext::execute_logical_plan):
///
/// ```rust,no_run
/// # async fn example() -> datafusion::error::Result<()> {
/// use datafusion::prelude::*;
/// use protium_datafusion::{create_logical_plan, session_context};
///
/// let ctx = session_context(SessionConfig::new());
/// let plan = create_logical_plan(&ctx.state(), "SELECT 1 AS x ORDER BY 1").await?;
/// ctx.execute_logical_plan(plan).await?.show().await?;
/// # Ok(())
/// # }
/// ```
pub async fn create_logical_plan(state: &SessionState, query: &str) -> DfResult<LogicalPlan> {
    let dialect = state.config_options().sql_parser.dialect;
    let statement = state.sql_to_statement(query, &dialect)?;
    let mut tried = Vec::new();
    let mut error_of_joins = None;
    let tables = [Tables::InSubqueries, Tables::Everywhere, Tables::Nowhere];
    let keys = [Keys::Numbers, Keys::OfResult, Keys::OnlyNumbers];
    let forms = tables.map(|tables| keys.map(|keys| (tables, keys)));
    for (tables, keys) in forms.into_iter().flatten() {
        let mut form = statement.clone();
        let mut changes = Changes {
            aggregates: state.aggregate_functions(),
            keys,
            tables,
            joins: Marker {
                normalizes: state.config_options().sql_parser.enable_ident_normalization,
                count: 0,
            },
            depth: 0,
        };
        changes.apply(&mut form)?;
        if tried.contains(&form) {
            continue;
        }
        match state.statement_to_plan(form.clone()).await {
            Ok(plan) if tables != Tables::Nowhere || !takes_names_from_outside(&plan)? => {
                return complete(plan, &statement);
            }
            Err(error) if changes.joins.count > 0 => {
                error_of_joins.get_or_insert(error);
            }
            _ => {}
        }
        tried.push(form);
    }
    // The message is about the statement as it is written.
    let plan = state.statement_to_plan(statement).await?;
    // Without the marks, the answer can be wrong.
    error_of_joins.map_or(Ok(plan), Err)
}

fn complete(plan: LogicalPlan, statement: &Statement) -> DfResult<LogicalPlan> {
    let mut plan = match without_marks(plan)? {
        plan @ (LogicalPlan::Analyze(_)
        | LogicalPlan::Copy(_)
        | LogicalPlan::Ddl(_)
        | LogicalPlan::Dml(_)
        | LogicalPlan::Explain(_)
        | LogicalPlan::Statement(_)) => {
            plan.map_children(|query| with_plain_names(query).map(Transformed::yes))?
                .data
        }
        query => with_plain_names(query)?,
    };
    if let LogicalPlan::Ddl(DdlStatement::CreateView(view)) = &mut plan {
        view.definition = Some(statement.to_string());
    }
    Ok(plan)
}

/// How `ORDER BY` names the columns of a query. All forms mean the same, but for every form there are
/// queries that DataFusion refuses or sorts wrongly.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Keys {
    /// By numbers instead of the same expression, but as it is written if there is a `GROUP BY`.
    Numbers,
    /// By numbers and names of the result: `(SELECT …) ORDER BY 2`. If the result does not have all
    /// columns for them, by names and expressions instead of numbers.
    OfResult,
    /// The same, but if the result does not have all columns, by numbers instead of the same
    /// expression, with `GROUP BY` too.
    OnlyNumbers,
}

/// In which queries all names of merged columns get a table.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Tables {
    /// Those in subqueries, where `k` is the column of the query around them if that has one.
    InSubqueries,
    /// All, because DataFusion does not find `k` in `-k`, `NOT k`, `k || 'x'` and `k[1]`.
    Everywhere,
    /// None, because `k` and `a.k` are not the same with a table, also after `a JOIN b USING (k)`.
    Nowhere,
}

struct Changes<'a> {
    aggregates: &'a HashMap<String, Arc<AggregateUDF>>,
    keys: Keys,
    tables: Tables,
    joins: Marker,
    /// How many expressions and `LATERAL` there are around the current query.
    depth: usize,
}

impl Changes<'_> {
    fn apply(&mut self, statement: &mut Statement) -> DfResult<()> {
        let result = match statement {
            Statement::Statement(statement) => statement.visit(self),
            Statement::CopyTo(copy) => match &mut copy.source {
                CopyToSource::Query(query) => query.visit(self),
                CopyToSource::Relation(_) => ControlFlow::Continue(()),
            },
            Statement::Explain(explain) => return self.apply(&mut explain.statement),
            _ => ControlFlow::Continue(()),
        };
        result.break_value().map_or(Ok(()), Err)
    }

    /// Another form of a key of `ORDER BY`, if there is one. `columns` are those before the first `*`.
    fn other_key(&self, key: &Expr, columns: &[Column], is_grouped: bool) -> Option<Expr> {
        match key {
            Expr::Identifier(_) => None,
            Expr::Value(ValueWithSpan {
                value: Value::Number(number, _),
                ..
            }) => {
                let place = number.parse::<usize>().ok()?.checked_sub(1)?;
                let column = columns.get(place).filter(|_| self.keys == Keys::OfResult)?;
                let name = column.name.cloned().map(Expr::Identifier);
                name.or_else(|| column.repeated())
            }
            _ if is_grouped && self.keys != Keys::OnlyNumbers => None,
            _ => self.place(key, columns).map(number),
        }
    }

    /// A key of `ORDER BY` for the result of the query, if that has all columns for it.
    fn key_of_result(&self, key: &Expr, columns: &[Column]) -> Option<Expr> {
        if let Some(place) = self.place(key, columns) {
            return Some(number(place));
        }
        let mut key = key.clone();
        let mut names = NamesOfResult {
            columns,
            changes: self,
        };
        key.visit(&mut names).is_continue().then_some(key)
    }

    /// Where the column is that a name or an expression in `ORDER BY` means.
    fn place(&self, key: &Expr, columns: &[Column]) -> Option<usize> {
        let normalizes = self.joins.normalizes;
        let of_name = match key {
            Expr::Identifier(name) => columns.iter().position(|column| {
                let is_same =
                    |it: &Ident| normalized(it, normalizes) == normalized(name, normalizes);
                column.name.is_some_and(is_same)
            }),
            _ => None,
        };
        of_name.or_else(|| columns.iter().position(|column| column.expr == key))
    }

    /// Whether a key is one of the columns and has a name that DataFusion takes for another one: the
    /// last `y` in `max(y) AS y … ORDER BY max(y)`.
    fn has_alias(&self, key: &Expr, columns: &[Column]) -> bool {
        let mut has_alias = false;
        for_each_name(&mut key.clone(), &mut |name| {
            let column = self
                .place(name, columns)
                .and_then(|place| columns.get(place));
            has_alias |= column.is_some_and(|column| column.name.is_some());
        });
        has_alias && !matches!(key, Expr::Identifier(_)) && self.place(key, columns).is_some()
    }

    /// Whether it is a function of several rows.
    fn is_aggregate(&self, expr: &Expr) -> bool {
        let Expr::Function(function) = expr else {
            return false;
        };
        let name = function.name.0.last().and_then(|name| name.as_ident());
        let is_known =
            |name: &Ident| (self.aggregates).contains_key(&name.value.to_ascii_lowercase());
        function.over.is_some() || name.is_some_and(is_known)
    }
}

/// Writes `m` instead of `max(y)` after `max(y) AS m`. It stops at what is not a column of the result.
struct NamesOfResult<'a> {
    columns: &'a [Column<'a>],
    changes: &'a Changes<'a>,
}

impl VisitorMut for NamesOfResult<'_> {
    type Break = ();

    fn pre_visit_query(&mut self, _: &mut Query) -> ControlFlow<()> {
        ControlFlow::Break(())
    }

    fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
        let is_name = matches!(expr, Expr::Identifier(_) | Expr::CompoundIdentifier(_));
        let place = self.changes.place(expr, self.columns);
        match place.and_then(|place| self.columns.get(place)) {
            Some(Column {
                name: Some(name), ..
            }) => *expr = Expr::Identifier((*name).clone()),
            Some(_) if is_name => {}
            _ if is_name || self.changes.is_aggregate(expr) => return ControlFlow::Break(()),
            _ => {}
        }
        ControlFlow::Continue(())
    }
}

/// The number of the column at this place.
fn number(place: usize) -> Expr {
    Expr::value(Value::Number((place + 1).to_string(), false))
}

/// A column of a query.
struct Column<'a> {
    expr: &'a Expr,
    name: Option<&'a Ident>,
}

impl Column<'_> {
    /// Its expression, if that has the same value everywhere in a row.
    fn repeated(&self) -> Option<Expr> {
        let text = self.expr.to_string().to_lowercase();
        let is_random = text.contains("random") || text.contains("uuid");
        (!is_random).then(|| self.expr.clone())
    }
}

impl VisitorMut for Changes<'_> {
    type Break = DataFusionError;

    fn pre_visit_expr(&mut self, _: &mut Expr) -> ControlFlow<DataFusionError> {
        self.depth += 1;
        ControlFlow::Continue(())
    }

    fn post_visit_expr(&mut self, _: &mut Expr) -> ControlFlow<DataFusionError> {
        self.depth -= 1;
        ControlFlow::Continue(())
    }

    fn pre_visit_table_factor(&mut self, relation: &mut TableFactor) -> ControlFlow<Self::Break> {
        self.depth += usize::from(is_lateral(relation));
        ControlFlow::Continue(())
    }

    fn post_visit_table_factor(&mut self, relation: &mut TableFactor) -> ControlFlow<Self::Break> {
        self.depth -= usize::from(is_lateral(relation));
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, query: &mut Query) -> ControlFlow<DataFusionError> {
        self.change(&mut query.body, &mut query.order_by)?;
        for step in &query.pipe_operators {
            if let PipeOperator::Join(join) = step
                && let JoinOperator::Right(condition)
                | JoinOperator::RightOuter(condition)
                | JoinOperator::FullOuter(condition) = &join.join_operator
                && matches!(
                    condition,
                    JoinConstraint::Using(_) | JoinConstraint::Natural
                )
            {
                return ControlFlow::Break(not_impl_datafusion_err!(
                    "A piped RIGHT or FULL JOIN with USING or NATURAL can lose keys. \
                     Write the join in FROM instead"
                ));
            }
        }
        if let SetExpr::Select(select) = query.body.as_mut()
            && !matches!(&select.group_by, GroupByExpr::Expressions(keys, _) if keys.is_empty())
            && query
                .pipe_operators
                .iter()
                .any(|op| matches!(op, PipeOperator::Aggregate { .. }))
            && let Err(error) = group_in_subquery(select)
        {
            return ControlFlow::Break(error);
        }
        ControlFlow::Continue(())
    }
}

/// A piped aggregate uses keys from its input before the analyzer corrects them.
/// A derived table goes through `RightKeys` during planning, so a second grouping
/// keeps all its keys even when a join duplicated rows of the first group.
fn group_in_subquery(select: &mut Select) -> DfResult<()> {
    let outer = SelectBuilder::default()
        .projection(vec![SelectItem::Wildcard(
            WildcardAdditionalOptions::default(),
        )])
        .group_by(GroupByExpr::Expressions(vec![], vec![]))
        .build()
        .map_err(|error| internal_datafusion_err!("Cannot wrap grouped query: {error}"))?;
    let inner = std::mem::replace(select, outer);
    select.from.push(TableWithJoins {
        relation: TableFactor::Derived {
            lateral: false,
            subquery: Box::new(only(SetExpr::Select(Box::new(inner)))),
            alias: None,
            sample: None,
        },
        joins: vec![],
    });
    Ok(())
}

fn is_lateral(relation: &TableFactor) -> bool {
    matches!(relation, TableFactor::Derived { lateral, .. } if *lateral)
}

impl Changes<'_> {
    fn change(
        &mut self,
        body: &mut SetExpr,
        order: &mut Option<OrderBy>,
    ) -> ControlFlow<DataFusionError> {
        let select = match body {
            SetExpr::Select(select) => select,
            SetExpr::SetOperation { left, right, .. } => {
                self.change(left, &mut None)?;
                return self.change(right, &mut None);
            }
            _ => return ControlFlow::Continue(()),
        };
        let (GroupByExpr::All(others) | GroupByExpr::Expressions(_, others)) = &select.group_by;
        let ignored = [
            (select.prewhere.is_some(), "PREWHERE".to_string()),
            (!select.connect_by.is_empty(), "CONNECT BY".to_string()),
            (!others.is_empty(), select.group_by.to_string()),
        ];
        if let Some((_, clause)) = ignored.into_iter().find(|(is_there, _)| *is_there) {
            return ControlFlow::Break(not_impl_datafusion_err!("{clause} is not supported"));
        }
        if select.flavor == SelectFlavor::FromFirstNoSelect {
            select.flavor = SelectFlavor::Standard;
            let all = SelectItem::Wildcard(WildcardAdditionalOptions::default());
            select.projection = vec![all];
        }
        // `DISTINCT ON (x)` needs `ORDER BY x`.
        let is_of_result = match order.as_mut().map(|order| &mut order.kind) {
            Some(OrderByKind::Expressions(keys))
                if !matches!(select.distinct, Some(Distinct::On(_))) =>
            {
                self.change_keys(select, keys)
            }
            _ => false,
        };
        let names = match self.tables {
            Tables::InSubqueries if self.depth == 0 => WithTable::NotOfResult,
            Tables::InSubqueries | Tables::Everywhere => WithTable::All,
            Tables::Nowhere => WithTable::OfConditions,
        };
        self.joins.mark(select, order, names);
        if is_of_result {
            *body = SetExpr::Query(Box::new(only(body.clone())));
        }
        ControlFlow::Continue(())
    }

    /// Whether the keys are those of the result now.
    fn change_keys(&self, select: &Select, keys: &mut [OrderByExpr]) -> bool {
        let columns = select.projection.iter().map_while(|item| match item {
            SelectItem::UnnamedExpr(expr) => Some(Column { expr, name: None }),
            SelectItem::ExprWithAlias { expr, alias } => Some(Column {
                expr,
                name: Some(alias),
            }),
            _ => None,
        });
        let columns: Vec<_> = columns.collect();
        let is_grouped = !matches!(&select.group_by,
            GroupByExpr::Expressions(groups, _) if groups.is_empty());
        let sorts_result = self.keys != Keys::Numbers
            || is_grouped && keys.iter().any(|key| self.has_alias(&key.expr, &columns));
        if sorts_result && select.into.is_none() {
            let of_result = keys
                .iter()
                .map(|key| self.key_of_result(&key.expr, &columns));
            if let Some(of_result) = of_result.collect::<Option<Vec<_>>>() {
                for (key, expr) in keys.iter_mut().zip(of_result) {
                    key.expr = expr;
                }
                return true;
            }
        }
        for OrderByExpr { expr, .. } in keys {
            if let Some(key) = self.other_key(expr, &columns, is_grouped) {
                *expr = key;
            }
        }
        false
    }
}

/// A query without `ORDER BY` and `LIMIT`.
fn only(body: SetExpr) -> Query {
    Query {
        with: None,
        body: Box::new(body),
        order_by: None,
        limit_clause: None,
        fetch: None,
        locks: Vec::new(),
        for_clause: None,
        settings: None,
        format_clause: None,
        pipe_operators: Vec::new(),
    }
}
