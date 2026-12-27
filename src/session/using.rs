//! Joins with `USING` and `NATURAL`.
//!
//! `a FULL JOIN b USING (k)` has one column `k` with the keys of both tables. DataFusion 56 takes `a.k`
//! for it, which is null in the rows that only `b` has. After a `RIGHT JOIN` it is the same, and `*`
//! shows the key of the table whose name is the first in the alphabet, also after a `LEFT JOIN`. In
//! `WHERE` and in the condition of the next join, `k` is an error. In a subquery it is worse: `k` is
//! the column of the query around it if that has one.
//!
//! So [`create_logical_plan`](super::statement::create_logical_plan) writes these joins as
//! `(a FULL JOIN b USING (k)) AS " merged1"`, because the planner of relations gets a join only if it is
//! in parentheses. [`MergedColumns`] adds the merged column to it. In the places where DataFusion does
//! not find this column, `k` becomes `" merged1".k`.

use std::collections::{HashMap, HashSet};
use std::ops::ControlFlow;
use std::sync::Arc;

use ::datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use ::datafusion::common::{
    Column, JoinConstraint, JoinType, SchemaError, TableReference, schema_err,
};
use ::datafusion::error::Result as DfResult;
use ::datafusion::functions::core::expr_fn::coalesce;
use ::datafusion::logical_expr::planner::{
    PlannedRelation, RelationPlanner, RelationPlannerContext, RelationPlanning,
};
use ::datafusion::logical_expr::type_coercion::binary::comparison_coercion_with_session_timezone;
use ::datafusion::logical_expr::utils::expand_wildcard;
use ::datafusion::logical_expr::{
    Expr, ExprSchemable, Join, LogicalPlan, Projection, SubqueryAlias, cast,
};
use ::datafusion::sql::sqlparser::ast::{
    self, Ident, JoinOperator, OrderBy, OrderByKind, Query, Select, TableAlias,
    TableAliasColumnDef, TableFactor, TableWithJoins, VisitMut, VisitorMut,
};

use super::keys::without_relations;

/// The start of the name of a join with merged columns. `*` shows only one of the columns that are
/// merged: the one whose table is the first in the alphabet.
const MERGED: &str = " merged";

fn is_own(alias: &TableAlias) -> bool {
    alias.name.value.starts_with(MERGED)
}

/// Which names of merged columns get their table.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) enum WithTable {
    /// Those in `WHERE` and in conditions of joins.
    OfConditions,
    /// Also those in `HAVING`, `QUALIFY` and `ORDER BY` that would otherwise be the column `a.k` of
    /// the result.
    NotOfResult,
    All,
}

/// Marks the joins of a statement that merge columns.
pub(super) struct Marker {
    /// Whether names without quotes are written in small letters.
    pub(super) normalizes: bool,
    /// How many joins are marked.
    pub(super) count: usize,
}

impl Marker {
    /// Marks the joins of a query.
    pub(super) fn mark(
        &mut self,
        select: &mut Select,
        order: &mut Option<OrderBy>,
        names: WithTable,
    ) {
        let normalizes = self.normalizes;
        let mut used = HashSet::new();
        let mut collect = |name: &mut ast::Expr| {
            if let ast::Expr::Identifier(name) = name {
                used.insert(normalized(name, normalizes));
            }
        };
        for_each_name(&mut select.from, &mut collect);
        names.for_each(select, order, normalizes, &mut collect);
        let count = self.count;
        let from = std::mem::take(&mut select.from).into_iter();
        let from = from.map(|tables| self.mark_joins(tables, &used));
        let from: Vec<_> = from.collect();
        if self.count > count {
            let joins: Vec<_> = from.iter().flat_map(names_in).collect();
            let mut write = |name: &mut ast::Expr| write_name(name, &joins, normalizes);
            names.for_each(select, order, normalizes, &mut write);
        }
        select.from = from;
    }

    fn mark_joins(&mut self, tables: TableWithJoins, used: &HashSet<String>) -> TableWithJoins {
        let only = |relation| TableWithJoins {
            relation,
            joins: Vec::new(),
        };
        let mut marked = only(self.mark_relation(tables.relation, used));
        for mut join in tables.joins {
            join.relation = self.mark_relation(join.relation, used);
            let (constraint, merges) = match &mut join.join_operator {
                JoinOperator::Join(constraint)
                | JoinOperator::Inner(constraint)
                | JoinOperator::Left(constraint)
                | JoinOperator::LeftOuter(constraint)
                | JoinOperator::Right(constraint)
                | JoinOperator::RightOuter(constraint)
                | JoinOperator::FullOuter(constraint) => (constraint, true),
                JoinOperator::Semi(constraint)
                | JoinOperator::LeftSemi(constraint)
                | JoinOperator::RightSemi(constraint)
                | JoinOperator::Anti(constraint)
                | JoinOperator::LeftAnti(constraint)
                | JoinOperator::RightAnti(constraint) => (constraint, false),
                _ => {
                    marked.joins.push(join);
                    continue;
                }
            };
            let columns = match constraint {
                ast::JoinConstraint::On(condition) => {
                    let mut names = names_in(&marked);
                    names.extend(names_of(&join.relation));
                    write_names(condition, &names, self.normalizes);
                    None
                }
                ast::JoinConstraint::Using(columns) if merges => {
                    let columns = columns.iter().filter_map(|name| name.0.last()?.as_ident());
                    let columns = columns.map(|name| normalized(name, self.normalizes));
                    Some(columns.filter(|name| used.contains(name)).collect())
                }
                ast::JoinConstraint::Natural if merges => Some(Vec::new()),
                _ => None,
            };
            marked.joins.push(join);
            if let Some(columns) = columns {
                self.count += 1;
                let alias = alias(format!("{MERGED}{}", self.count), columns);
                marked = only(in_parentheses(marked, Some(alias)));
            }
        }
        marked
    }

    fn mark_relation(&mut self, relation: TableFactor, used: &HashSet<String>) -> TableFactor {
        match relation {
            TableFactor::NestedJoin {
                table_with_joins,
                alias,
            } => in_parentheses(self.mark_joins(*table_with_joins, used), alias),
            relation => relation,
        }
    }
}

fn in_parentheses(tables: TableWithJoins, alias: Option<TableAlias>) -> TableFactor {
    TableFactor::NestedJoin {
        table_with_joins: Box::new(tables),
        alias,
    }
}

/// The name of a join, with those of its merged columns that the query uses.
fn alias(name: String, columns: Vec<String>) -> TableAlias {
    let columns = columns.into_iter().map(|name| TableAliasColumnDef {
        name: Ident::with_quote('"', name),
        data_type: None,
    });
    TableAlias {
        explicit: true,
        name: Ident::with_quote('"', name),
        columns: columns.collect(),
        at: None,
    }
}

/// The merged columns of marked joins, each with the name of its join.
fn names_in(tables: &TableWithJoins) -> Vec<(String, String)> {
    let mut names = names_of(&tables.relation);
    for join in &tables.joins {
        match join.join_operator {
            // These have the columns of one side only.
            JoinOperator::Semi(_)
            | JoinOperator::LeftSemi(_)
            | JoinOperator::Anti(_)
            | JoinOperator::LeftAnti(_) => {}
            JoinOperator::RightSemi(_) | JoinOperator::RightAnti(_) => {
                names = names_of(&join.relation);
            }
            _ => names.extend(names_of(&join.relation)),
        }
    }
    names
}

fn names_of(relation: &TableFactor) -> Vec<(String, String)> {
    match relation {
        TableFactor::NestedJoin {
            table_with_joins,
            alias: None,
        } => names_in(table_with_joins),
        TableFactor::NestedJoin {
            table_with_joins,
            alias: Some(alias),
        } if is_own(alias) => {
            let columns = alias.columns.iter().map(|column| &column.name.value);
            let own: Vec<_> = columns
                .map(|name| (name.clone(), alias.name.value.clone()))
                .collect();
            let mut names = names_in(table_with_joins);
            names.retain(|(name, _)| own.iter().all(|(other, _)| other != name));
            names.extend(own);
            names
        }
        _ => Vec::new(),
    }
}

/// Writes the table of merged columns before their names.
fn write_names(part: &mut impl VisitMut, names: &[(String, String)], normalizes: bool) {
    for_each_name(part, &mut |name| write_name(name, names, normalizes));
}

fn write_name(expr: &mut ast::Expr, names: &[(String, String)], normalizes: bool) {
    let ast::Expr::Identifier(name) = expr else {
        return;
    };
    let text = normalized(name, normalizes);
    let mut joins = names.iter().filter(|(name, _)| *name == text);
    // With two of them, the name is ambiguous.
    if let (Some((_, join)), None) = (joins.next(), joins.next()) {
        let join = Ident::with_quote('"', join.as_str());
        *expr = ast::Expr::CompoundIdentifier(vec![join, name.clone()]);
    }
}

impl WithTable {
    /// Calls `action` for these names in a query without its `FROM`.
    fn for_each(
        self,
        select: &mut Select,
        order: &mut Option<OrderBy>,
        normalizes: bool,
        action: &mut dyn FnMut(&mut ast::Expr),
    ) {
        if self != WithTable::All {
            for_each_name(&mut select.selection, action);
        }
        if self == WithTable::OfConditions {
            return;
        }
        let (mut having, mut qualify) = (select.having.take(), select.qualify.take());
        if self == WithTable::All {
            for_each_name(select, action);
        }
        let mut action = |expr: &mut ast::Expr| {
            if let ast::Expr::Identifier(name) = expr {
                let name = normalized(name, normalizes);
                let is_other = self == WithTable::All || shows_other(select, &name, normalizes);
                if is_other && !has_alias(select, &name, normalizes) {
                    action(expr);
                }
            }
        };
        for_each_name(&mut having, &mut action);
        for_each_name(&mut qualify, &mut action);
        if let Some(OrderByKind::Expressions(keys)) = order.as_mut().map(|order| &mut order.kind) {
            for key in keys {
                // `ORDER BY k` is always the column of the result.
                if self == WithTable::All || !matches!(key.expr, ast::Expr::Identifier(_)) {
                    for_each_name(key, &mut action);
                }
            }
        }
        (select.having, select.qualify) = (having, qualify);
    }
}

pub(super) fn normalized(name: &Ident, normalizes: bool) -> String {
    match name.quote_style {
        None if normalizes => name.value.to_ascii_lowercase(),
        _ => name.value.clone(),
    }
}

fn has_alias(select: &Select, name: &str, normalizes: bool) -> bool {
    select.projection.iter().any(|item| {
        matches!(item, ast::SelectItem::ExprWithAlias { alias, .. }
            if normalized(alias, normalizes) == name)
    })
}

/// Whether the result has a column with this name that need not be the merged one.
fn shows_other(select: &Select, name: &str, normalizes: bool) -> bool {
    select.projection.iter().any(|item| match item {
        ast::SelectItem::UnnamedExpr(ast::Expr::CompoundIdentifier(names)) => names
            .last()
            .is_some_and(|it| normalized(it, normalizes) == name),
        ast::SelectItem::QualifiedWildcard(..) => true,
        _ => false,
    })
}

/// Calls `action` for all names without a table, but not for those in subqueries.
pub(super) fn for_each_name(part: &mut impl VisitMut, action: &mut dyn FnMut(&mut ast::Expr)) {
    // It is never broken off.
    let _ = part.visit(&mut Names { action, depth: 0 });
}

struct Names<'a> {
    action: &'a mut dyn FnMut(&mut ast::Expr),
    depth: usize,
}

impl VisitorMut for Names<'_> {
    type Break = ();

    fn pre_visit_query(&mut self, _: &mut Query) -> ControlFlow<()> {
        self.depth += 1;
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _: &mut Query) -> ControlFlow<()> {
        self.depth -= 1;
        ControlFlow::Continue(())
    }

    fn post_visit_expr(&mut self, expr: &mut ast::Expr) -> ControlFlow<()> {
        if self.depth == 0 && matches!(expr, ast::Expr::Identifier(_)) {
            (self.action)(expr);
        }
        ControlFlow::Continue(())
    }
}

/// Plans the joins that [`Marker`] has marked.
#[derive(Debug)]
pub(super) struct MergedColumns;

impl RelationPlanner for MergedColumns {
    fn plan_relation(
        &self,
        relation: TableFactor,
        context: &mut dyn RelationPlannerContext,
    ) -> DfResult<RelationPlanning> {
        let (tables, alias) = match relation {
            TableFactor::NestedJoin {
                table_with_joins,
                alias: Some(alias),
            } => (*table_with_joins, alias),
            relation => return Ok(RelationPlanning::Original(Box::new(relation))),
        };
        let plan = without_relations(context.plan(in_parentheses(tables, None))?)?;
        let relation = if is_own(&alias) {
            let options = context.context_provider().options();
            let time_zone = options.execution.time_zone.as_ref().map(|it| it.as_str());
            PlannedRelation::new(merge_keys(plan, &alias, time_zone)?, None)
        } else {
            // Under a new name, the columns that are merged would be `k`, `k:1` and so on.
            let columns = expand_wildcard(plan.schema(), &plan, None)?;
            let plan = Projection::try_new(columns, plan.into())?;
            PlannedRelation::new(LogicalPlan::Projection(plan), Some(alias))
        };
        Ok(RelationPlanning::Planned(Box::new(relation)))
    }
}

/// Adds the merged columns of a join.
///
/// A name such as `k` means the first column `k`, if [`LogicalPlan::using_columns`] has all columns
/// with this name for one join. This takes them from its conditions, so conditions such as `a.k = a.k`
/// tell it of other ones. [`without_marks`] takes these away again.
fn merge_keys(
    plan: LogicalPlan,
    alias: &TableAlias,
    time_zone: Option<&str>,
) -> DfResult<LogicalPlan> {
    let mut join = match plan {
        LogicalPlan::Join(join) if join.join_constraint == JoinConstraint::Using => join,
        // `NATURAL JOIN` of tables without a common column.
        plan => return Ok(plan),
    };
    let columns = join.schema.columns().into_iter();
    let mut items: Vec<Expr> = columns.map(Expr::Column).collect();
    let is_inner = join.join_type == JoinType::Inner;
    let mut names: Vec<&str> = Vec::new();
    for (left, right) in &join.on {
        let (Expr::Column(left_column), Expr::Column(right_column)) = (left, right) else {
            continue;
        };
        let name = left_column.name.as_str();
        if names.contains(&name) {
            continue;
        }
        names.push(name);
        let is_used = alias.columns.iter().any(|it| it.name.value == name);
        let value = match join.join_type {
            JoinType::Right => right.clone(),
            JoinType::Full => {
                let types = [left.get_type(&join.schema)?, right.get_type(&join.schema)?];
                // The join compares values of this type.
                let data_type =
                    comparison_coercion_with_session_timezone(&types[0], &types[1], time_zone);
                let key = |key: &Expr| match &data_type {
                    Some(data_type) => cast(key.clone(), data_type.clone()),
                    None => key.clone(),
                };
                coalesce(vec![key(left), key(right)])
            }
            // The first column with this name is the right one, and `*` shows its values.
            _ if !is_used && (is_inner || left_column <= right_column) => continue,
            _ => left.clone(),
        };
        // `*` shows it where it is without a condition.
        let place = if is_inner && right_column < left_column {
            right
        } else {
            left
        };
        let table = TableReference::bare(alias.name.value.as_str());
        let merged = value.alias_qualified(Some(table), name);
        let is_first = matches!(join.join_type, JoinType::Right | JoinType::Full);
        let merge = |item: Expr| {
            let is_merged = matches!(&item, Expr::Column(it) if it.name == name && is_merged(it));
            match (item == *place, is_merged) {
                (true, true) => vec![merged.clone()],
                (true, false) if is_first => vec![merged.clone(), item],
                (true, false) => vec![item, merged.clone()],
                (false, true) => Vec::new(),
                (false, false) => vec![item],
            }
        };
        items = items.into_iter().flat_map(merge).collect();
    }
    let is_same = items.iter().all(|item| matches!(item, Expr::Column(_)));
    let same_names: Vec<_> = items
        .iter()
        .map(|item| item.qualified_name())
        .filter(|(_, name)| names.contains(&name.as_str()))
        .map(|(table, name)| Expr::Column(Column::new(table, name)))
        .map(|column| (column.clone(), column))
        .collect();
    join.on.extend(same_names);
    let join = LogicalPlan::Join(join);
    if is_same {
        return Ok(join);
    }
    Projection::try_new(items, join.into()).map(LogicalPlan::Projection)
}

fn is_merged(column: &Column) -> bool {
    let table = column.relation.as_ref().map(TableReference::table);
    table.is_some_and(|table| table.starts_with(MERGED))
}

/// The joins whose merged columns the query around a relation does not know.
pub(super) fn unknown_outside(relation: &TableFactor) -> fn(JoinType) -> bool {
    match relation {
        TableFactor::NestedJoin { alias, .. } if alias.as_ref().is_none_or(is_own) => |_| false,
        // DataFusion knows them, and is right for these.
        TableFactor::Derived { alias: None, .. } => |join_type| join_type != JoinType::Inner,
        _ => |_| true,
    }
}

/// Forgets which columns are merged. Otherwise, two columns `a.k` and `b.k` of a subquery would be one
/// in the query around it, and `DISTINCT` would leave out one of them.
pub(super) fn without_merged_names(
    plan: LogicalPlan,
    forget: fn(JoinType) -> bool,
) -> DfResult<LogicalPlan> {
    change_joins(plan, |join| {
        let forget = join.join_constraint == JoinConstraint::Using && forget(join.join_type);
        if forget {
            join.join_constraint = JoinConstraint::On;
        }
        forget
    })
}

/// Leaves the names of joins out of those of the result: `max(k)` and not `max( merged1.k)`.
pub(super) fn with_plain_names(plan: LogicalPlan) -> DfResult<LogicalPlan> {
    let columns = plan.schema().columns();
    if columns
        .iter()
        .all(|column| plain_name(&column.name) == column.name)
    {
        return Ok(plan);
    }
    // The planner of `LATERAL` needs the name of the relation at the top.
    if let LogicalPlan::SubqueryAlias(alias) = plan {
        let input = with_plain_names(Arc::unwrap_or_clone(alias.input))?;
        return SubqueryAlias::try_new(input.into(), alias.alias).map(LogicalPlan::SubqueryAlias);
    }
    let columns = columns.into_iter().map(|column| {
        let (table, name) = (column.relation.clone(), plain_name(&column.name));
        match name == column.name {
            true => Expr::from(column),
            false => Expr::from(column).alias_qualified(table, name),
        }
    });
    // A name can be there already.
    let named = Projection::try_new(columns.collect(), plan.clone().into());
    Ok(named.map_or(plan, LogicalPlan::Projection))
}

fn plain_name(name: &str) -> String {
    let mut parts = name.split(MERGED);
    let mut plain = parts.next().unwrap_or_default().to_string();
    for part in parts {
        let column = part.trim_start_matches(|it: char| it.is_ascii_digit());
        match column.strip_prefix('.') {
            Some(column) if column.len() + 1 < part.len() => plain += column,
            _ => plain.extend([MERGED, part]),
        }
    }
    plain
}

/// Takes the conditions away that [`merge_keys`] has added.
///
/// This refuses `k` for a merged column if a table outside of the join has a column `k` too. Only a
/// name of the statement has a place in it, and not the columns of `*`.
pub(super) fn without_marks(plan: LogicalPlan) -> DfResult<LogicalPlan> {
    let mut joined: HashMap<Column, HashSet<Column>> = HashMap::new();
    let plan = change_joins(plan, |join| {
        if !can_have_marks(join) {
            return false;
        }
        let keys = join.on.iter().flat_map(|(left, right)| [left, right]);
        let keys: HashSet<_> = keys.flat_map(Expr::column_refs).cloned().collect();
        for key in keys.iter().filter(|key| is_merged(key)) {
            let joined = joined.entry(key.clone()).or_default();
            joined.extend(keys.iter().cloned());
        }
        let count = join.on.len();
        join.on.retain(|(left, right)| left != right);
        join.on.len() < count
    })?;
    plan.apply_with_subqueries(|part| {
        let inputs = part.inputs().into_iter();
        let inputs: Vec<_> = inputs.flat_map(|input| input.schema().columns()).collect();
        part.apply_expressions(|expr| {
            for column in expr.column_refs() {
                let joined = joined
                    .get(column)
                    .filter(|_| column.spans.first().is_some());
                let Some(joined) = joined else {
                    continue;
                };
                let is_other = |it: &Column| it.name == column.name && !joined.contains(it);
                if inputs.iter().any(is_other) {
                    let field = Box::new(Column::new_unqualified(&column.name));
                    return schema_err!(SchemaError::AmbiguousReference { field });
                }
            }
            Ok(TreeNodeRecursion::Continue)
        })
    })?;
    Ok(plan)
}

/// Whether `a.k = a.k` comes from [`merge_keys`]. In `a LEFT SEMI JOIN (SELECT k FROM a) USING (k)`,
/// it is the condition of the query.
fn can_have_marks(join: &Join) -> bool {
    matches!(
        join.join_type,
        JoinType::Inner | JoinType::Left | JoinType::Right | JoinType::Full
    )
}

/// Whether a subquery uses a column of the query around it that has the name of a merged one. For
/// DataFusion, that is also the meaning of a name without a table.
pub(super) fn takes_names_from_outside(plan: &LogicalPlan) -> DfResult<bool> {
    let mut merged = HashSet::new();
    let mut outside = HashSet::new();
    plan.apply_with_subqueries(|part| {
        if let LogicalPlan::Join(join) = part
            && can_have_marks(join)
        {
            let marks = join.on.iter().filter(|(left, right)| left == right);
            let columns = marks.flat_map(|(key, _)| key.column_refs());
            merged.extend(columns.map(|column| column.name.clone()));
        }
        part.apply_expressions(|expr| {
            expr.apply(|expr| {
                if let Expr::OuterReferenceColumn(_, column) = expr {
                    outside.insert(column.name.clone());
                }
                Ok(TreeNodeRecursion::Continue)
            })
        })
    })?;
    Ok(!merged.is_disjoint(&outside))
}

/// Calls `change` for all joins. It tells whether it has changed one.
fn change_joins(
    plan: LogicalPlan,
    mut change: impl FnMut(&mut Join) -> bool,
) -> DfResult<LogicalPlan> {
    let plan = plan.transform_down_with_subqueries(|part| match part {
        LogicalPlan::Join(mut join) => {
            let is_changed = change(&mut join);
            Ok(Transformed::new_transformed(
                LogicalPlan::Join(join),
                is_changed,
            ))
        }
        part => Ok(Transformed::no(part)),
    })?;
    Ok(plan.data)
}
