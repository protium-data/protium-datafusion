//! SQL queries with DataFusion.

mod command;
mod correctness;
mod dynamic_filters;
mod keys;
mod orders;
mod pruning_equivalence;
mod pushdown;
mod pushdown_equality;
mod queries;
mod random_queries;
mod refused;
mod samples;
mod session;
mod set_operations;
mod statement;
mod statistics;
mod subqueries;
#[path = "../common/table.rs"]
#[allow(dead_code)]
mod table;
mod using;
mod values;
