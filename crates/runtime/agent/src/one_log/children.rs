use std::sync::Arc;

use nanocode_turnlog::LayoutError;

use super::{OneLog, OneLogStore, ParentStore};
use crate::durability::{
    ChildPlace, ChildScopes, Committed, FactLogs, OwnedState, OwnerId, OwnerToken, StateCommit,
    StateStore, StoreError, StoreFuture, StoreRecord, StoredState,
};

const CHILD_SCOPES: &str = "child_scopes";

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ChildScope {
    Own,
    #[default]
    Parent,
}

impl ChildScope {
    #[must_use]
    pub const fn setting(self) -> &'static str {
        match self {
            Self::Own => "own",
            Self::Parent => "parent",
        }
    }

    pub const fn checked(self) -> Result<Self, LayoutError> {
        match self {
            Self::Own => Err(LayoutError::Removed { name: CHILD_SCOPES }),
            Self::Parent => Ok(self),
        }
    }
}

#[must_use]
pub fn child_scope(parent: &str, state: &str) -> String {
    let scope = nanocode_turnlog::child_scope_key(parent, state);
    assert_ne!(scope, parent, "a child's scope is not its parent's");
    assert_ne!(scope, state, "a child's scope is not its state");
    scope
}

impl OneLog {
    #[must_use]
    pub const fn child_scope(&self) -> ChildScope {
        ChildScope::Parent
    }

    pub const fn set_child_scope(&self, setting: ChildScope) -> Result<(), LayoutError> {
        match setting.checked() {
            Ok(_) => Ok(()),
            Err(error) => Err(error),
        }
    }

    #[must_use]
    pub const fn spawned_children(&self) -> Vec<String> {
        Vec::new()
    }

    pub(crate) async fn spawn_child(&self) -> Result<ChildPlace, StoreError> {
        self.appends(|_| Box::pin(std::future::ready(Ok::<_, StoreError>(ChildPlace::Parent))))
            .await
    }
}

struct Spawns(Arc<OneLog>);

impl ChildScopes for Spawns {
    fn spawn<'a>(&'a self, _state_id: &'a str) -> StoreFuture<'a, Result<ChildPlace, StoreError>> {
        Box::pin(self.0.spawn_child())
    }
}

impl OneLogStore {
    fn parent(&self) -> ParentStore {
        ParentStore(Arc::clone(&self.0))
    }
}

impl StateStore for OneLogStore {
    fn child_scopes(&self) -> Option<Arc<dyn ChildScopes>> {
        Some(Arc::new(Spawns(Arc::clone(&self.0))))
    }

    fn memory_budgeted(&self) -> Option<Arc<dyn crate::durability::MemoryBudgeted>> {
        Some(Arc::clone(&self.0) as Arc<dyn crate::durability::MemoryBudgeted>)
    }

    fn facts(&self) -> Option<Arc<dyn FactLogs>> {
        self.parent().facts()
    }

    fn read_record<'a>(
        &'a mut self,
        state_id: &'a str,
        key: &'a str,
    ) -> StoreFuture<'a, Result<Option<String>, StoreError>> {
        Box::pin(async move { self.parent().read_record(state_id, key).await })
    }

    fn read_records<'a>(
        &'a mut self,
        state_id: &'a str,
        keys: &'a [String],
    ) -> StoreFuture<'a, Result<Vec<Option<String>>, StoreError>> {
        Box::pin(async move { self.parent().read_records(state_id, keys).await })
    }

    fn peek<'a>(
        &'a mut self,
        state_id: &'a str,
    ) -> StoreFuture<'a, Result<StoredState, StoreError>> {
        Box::pin(async move { self.parent().peek(state_id).await })
    }

    fn list_states<'a>(
        &'a mut self,
        limit: usize,
    ) -> StoreFuture<'a, Result<Vec<String>, StoreError>> {
        Box::pin(async move { self.parent().list_states(limit).await })
    }

    fn list_records<'a>(
        &'a mut self,
        state_id: &'a str,
    ) -> StoreFuture<'a, Result<Vec<String>, StoreError>> {
        Box::pin(async move { self.parent().list_records(state_id).await })
    }

    fn owner<'a>(
        &'a mut self,
        state_id: &'a str,
    ) -> StoreFuture<'a, Result<Option<OwnerToken>, StoreError>> {
        Box::pin(async move { self.parent().owner(state_id).await })
    }

    fn acquire<'a>(
        &'a mut self,
        state_id: &'a str,
        owner_id: OwnerId,
    ) -> StoreFuture<'a, Result<OwnedState, StoreError>> {
        Box::pin(async move { self.parent().acquire(state_id, owner_id).await })
    }

    fn replace<'a>(
        &'a mut self,
        state_id: &'a str,
        owner: &'a OwnerToken,
        expected_revision: u64,
        payload: &'a str,
        records: &'a [StoreRecord],
    ) -> StoreFuture<'a, Result<u64, StoreError>> {
        Box::pin(async move {
            self.parent()
                .replace(state_id, owner, expected_revision, payload, records)
                .await
        })
    }

    fn commit<'a>(
        &'a mut self,
        state_id: &'a str,
        owner: &'a OwnerToken,
        expected_revision: u64,
        commit: StateCommit<'a>,
    ) -> StoreFuture<'a, Result<Committed, StoreError>> {
        Box::pin(async move {
            self.parent()
                .commit(state_id, owner, expected_revision, commit)
                .await
        })
    }

    fn collect_unreachable<'a>(
        &'a mut self,
        state_id: &'a str,
    ) -> StoreFuture<'a, Result<(), StoreError>> {
        Box::pin(async move { self.parent().collect_unreachable(state_id).await })
    }

    fn flush(&mut self) -> StoreFuture<'_, Result<(), StoreError>> {
        Box::pin(async move { self.parent().flush().await })
    }

    fn put_records<'a>(
        &'a mut self,
        state_id: &'a str,
        records: &'a [StoreRecord],
    ) -> StoreFuture<'a, Result<bool, StoreError>> {
        Box::pin(async move { self.parent().put_records(state_id, records).await })
    }
}
