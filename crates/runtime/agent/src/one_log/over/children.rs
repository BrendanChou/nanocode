use std::sync::Arc;

use nanocode_turnlog::LayoutError;

use super::{OneLogOver, Serving, refused};
use crate::{
    durability::{ChildPlace, ChildScopes, StoreError, StoreFuture},
    one_log::ChildScope,
};

impl OneLogOver {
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

    pub async fn spawned_children(&self) -> Result<Vec<String>, StoreError> {
        Ok(Vec::new())
    }

    async fn spawn_child(&self) -> Result<ChildPlace, StoreError> {
        self.retried(|serving| async move {
            match serving {
                Serving::Legacy(old) => old.log.spawn_child().await,
                Serving::Resident(bound) => bound
                    .log
                    .job(|_| Ok(ChildPlace::Parent))
                    .await
                    .map_err(refused),
            }
        })
        .await
    }
}

pub(super) struct Spawns(pub(super) Arc<OneLogOver>);

impl ChildScopes for Spawns {
    fn spawn<'a>(&'a self, _state_id: &'a str) -> StoreFuture<'a, Result<ChildPlace, StoreError>> {
        Box::pin(self.0.spawn_child())
    }
}
