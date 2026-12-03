pub use crate::dlog::*;

pub(crate) async fn parts(
    host: std::sync::Arc<dyn nanocode::turnlog::LogHost>,
    scope: &str,
    policy: nanocode::turnlog::Policy,
) -> nanocode::durability::Result<nanocode::turnlog::Parts> {
    let log = nanocode::turnlog::thread_scope_sim::open(host, scope, policy).await?;
    let store = nanocode::session_store(log.store())?.with_logged_prompts();
    let journals = log.journals().await?;
    Ok(nanocode::turnlog::Parts {
        gate: log.gate(),
        journals,
        log,
        store,
    })
}
