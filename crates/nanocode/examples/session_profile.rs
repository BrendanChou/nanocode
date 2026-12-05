//! One durable session as a host runs it, for scripts/text-order to profile: create (SESSION -) or reopen a
//! session on a gate store, send one prompt with a machine hand's tools, and shut down, which closes the session
//! and writes its snapshot. STORE is a directory (its gates.sqlite, as the CLI keeps) or a postgres:// URL (the
//! gate log on Postgres, as hosted sessions keep). BACKEND is claude or codex.
//!
//! cargo run --locked --profile dist -p nanocode --example session_profile -- BACKEND STORE SESSION|- PROMPT...
//! NANOCODE_EXAMPLE_API_BASE, OPENAI_API_KEY and ANTHROPIC_API_KEY point both clients at a local endpoint.
//! Models call their tools from Code Mode cells, or directly with NANOCODE_EXAMPLE_DIRECT=1: Codex as the CLI's
//! --codex-orchestration direct, Claude with only Claude's own hand tools (it installs freeform tools only in Code
//! Mode), as a host that gives Claude function tools runs it.

#[cfg(not(target_family = "wasm"))]
#[path = "support/agents.rs"]
mod agents;
#[cfg(not(target_family = "wasm"))]
#[path = "support/stream.rs"]
mod stream;
#[cfg(not(target_family = "wasm"))]
mod support;

#[cfg(not(target_family = "wasm"))]
async fn gates(store: &str) -> support::Result<nanocode::gates::SharedGates> {
    use std::sync::Arc;
    if store.starts_with("postgres://") || store.starts_with("postgresql://") {
        use nanocode_store_sql::{PgOptions, PgPool, PgSql};
        let pool = PgPool::new(PgOptions::parse(store)?, 2);
        let host = Arc::new(PgSql::reading(pool.clone(), pool));
        return Ok(Arc::new(
            nanocode::gates::log::SqlGates::log(host)
                .await?
                .with_snapshots(),
        ));
    }
    Ok(nanocode::gates::home_gates(std::path::Path::new(store)).await?)
}

#[cfg(not(target_family = "wasm"))]
fn runtime(tools: nanocode::Tools) -> support::Result<nanocode::NanocodeBuilder> {
    use nanocode::{ClaudeClient, ClaudeHarness, CodexHarness, Nanocode, OpenAi, Thinking};
    let base = std::env::var("NANOCODE_EXAMPLE_API_BASE")?;
    let base = base.trim_end_matches('/');
    let direct = std::env::var_os("NANOCODE_EXAMPLE_DIRECT").is_some();
    let openai = OpenAi::builder(std::env::var("OPENAI_API_KEY")?)
        .api_base_url(base)
        .transport(nanocode::oai::transport::ResponsesTransport::Https)
        .websocket_warmup(false)
        .build()?;
    let claude = ClaudeClient::with_api_key(
        format!("{base}/messages"),
        std::env::var("ANTHROPIC_API_KEY")?,
    );
    Ok(Nanocode::builder()
        .openai(CodexHarness::new(openai).direct_tools_for(move |_| direct))
        .claude(ClaudeHarness::new(claude).direct_tools_for(move |_| direct))
        .tools(tools)
        .without_cua()
        .runner_management(false)
        .thinking(Thinking::Low))
}

#[cfg(not(target_family = "wasm"))]
async fn run() -> support::Result<()> {
    use nanocode::{PromptRequest, gates};

    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.len() < 4 {
        return Err("expected BACKEND STORE SESSION|- PROMPT...".into());
    }
    let (store, logs) = gates::gate_sessions(
        gates(&args[1]).await?,
        std::sync::Arc::new(gates::ClaudeExtract::new(Vec::new())),
    );
    let store = nanocode::session_store(store)?;
    let directory = std::env::current_dir()?;
    let tools = if args[0] == "claude" && std::env::var_os("NANOCODE_EXAMPLE_DIRECT").is_some() {
        nanocode::claude::hand_tools(directory)?
    } else {
        nanocode::hand::tools(directory)?
    };
    let runtime = runtime(tools)?
        .durability(store.clone())
        .gate_turns(std::sync::Arc::clone(logs.facts()))
        .build_async()
        .await?;
    let outcome: support::Result<()> = async {
        let (agent, mut events) = if args[2] == "-" {
            agents::spawn(&runtime, &args[0]).await?
        } else {
            runtime.open_session(&args[2]).await?
        };
        eprintln!("session {}", agent.session_id());
        stream::prompt(&agent, &mut events, PromptRequest::new(args[3..].join(" "))).await?;
        agent.flush().await?;
        Ok(())
    }
    .await;
    let shutdown = runtime.shutdown().await;
    outcome?;
    shutdown?;
    Ok(())
}

#[cfg(not(target_family = "wasm"))]
fn main() {
    // Commands run through psh, as in the CLI and nc-lite: this process serves psh when spawned as it.
    #[cfg(unix)]
    {
        if let Some(code) =
            nanocode_psh::serve_if_requested(|arguments| psh::run_with(arguments, &[]))
        {
            std::process::exit(i32::from(code != std::process::ExitCode::SUCCESS));
        }
        let chosen = nanocode_psh::shell().map(nanocode_home::shell::choose);
        if !matches!(chosen, Ok(Ok(()))) || nanocode_psh_embedded::embed().is_err() {
            eprintln!("session_profile: failed to make psh the shell: {chosen:?}");
            std::process::exit(1);
        }
    }
    support::main(run());
}

#[cfg(target_family = "wasm")]
fn main() {}
