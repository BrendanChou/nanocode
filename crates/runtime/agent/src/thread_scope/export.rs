use super::{ThreadStore, facts::refused, store::records_of};
use crate::{
    durability::{StoreError, StoreRecord},
    log_common::{Exported, shared},
};

impl ThreadStore {
    pub async fn export_state(&self, state_id: &str) -> Result<Option<Exported>, StoreError> {
        let log = self
            .retried(|log| async move { log.flush(None).await.map(|_| log) })
            .await
            .map_err(refused)?;
        let state = log.state().ok_or_else(|| {
            refused(nanocode_scope::ScopeError::Routed {
                holder: log.holder().unwrap_or_default().to_owned(),
            })
        })?;
        let Some(checkpoint) = state.checkpoint(state_id) else {
            return Ok(None);
        };
        let records = records_of(&state, state_id)
            .map(|(key, value)| {
                Ok(StoreRecord {
                    key: key.to_owned(),
                    value: shared::whole(&*state, state_id, key, value.to_owned())?.into(),
                })
            })
            .collect::<Result<_, StoreError>>()?;
        Ok(Some(Exported {
            revision: checkpoint.revision,
            payload: checkpoint.payload.clone(),
            records,
        }))
    }
}
