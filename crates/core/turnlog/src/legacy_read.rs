//! Read-only legacy migration reader.
//!
//! This module provides exactly what the migrators need to decode old OneLog
//! rows, turnlog layouts and nanocode_log Postgres rows, without depending on
//! the writer. It re-exports the reading API so that:
//!
//!   - **PR A** (delete the writers) leaves this module and the migrators
//!     compiling unchanged.
//!   - **PR B** (delete legacy_read and the migrators) is a clean removal of
//!     every file this module touches.
//!
//! Migrators should import from `nanocode_turnlog::legacy_read` rather than
//! reaching into `legacy`, `host` or `writer` directly.

pub use crate::host::{LogHost, SqlLog};
pub use crate::legacy::{migration_facts, open};
