mod error;
mod fold;
mod memory;
mod schema;
pub mod sim;
mod sql;
mod store;

pub use error::LogQueryError;
pub use fold::{
    DefaultClassifier, EventRow, PrefixClassifier, ProjectedBatch, ScopeClassifier, ScopeMeta,
    ScopeRow, SessionDelta, TurnDelta, fold_records, fold_stored_rows,
};
pub use memory::MemoryLogIndex;
pub use schema::{SCHEMA, TABLES_SUMMARY, rls_migration_sql, trigram_migration_sql};
pub use sql::{
    AllowAll, QueryBounds, QueryContext, QueryResult, ReadOnlySql, ReadPolicy, SessionSetup,
    StaticSetup, TenantContext, TenantPolicy, quote_identifier, validate_identifier,
    validate_readonly_sql,
};
pub use store::LogIndexWriter;
