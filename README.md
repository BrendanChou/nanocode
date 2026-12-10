<h1 align="center">nanocode</h1>

<p align="center">
  <a href="https://nanocode.xyz">Site</a> · <a href="https://nanocode.xyz/docs/introduction/getting-started">Docs</a> · <a href="https://nanocode.xyz/experiments">Experiments</a> · <a href="https://nanocode.xyz/cloudflare">Cloudflare Demo</a> · <a href="https://nanocode.xyz/vercel">Vercel Demo</a>
</p>

SDK for frontier embedded agents, in Rust. One runtime for the Codex and Claude harnesses, with their own prompts and tools, that runs in a terminal, a server, a Worker, a browser tab, or an app.

<p align="center">
  <img alt="nc in a terminal: a question about this workspace, one Code Mode cell that reads it, and the answer after 10.5 seconds" src="assets/nc.gif" width="100%" />
</p>

- **Durable.** Every model call and tool call is journaled, so a turn finishes after its process dies.
- **Code Mode.** The model writes one program that calls every tool, and only its result enters the context.
- **Hands.** No sandbox per session. A turn reaches a laptop, a server, or a browser tab only for the calls that need one.
- **Subagents.** A cell spawns children, each a durable session of its own.
- **Any payer.** A ChatGPT or Claude subscription, an API key, or Machine Payments from a Tempo account you sign in to with Tempo ID.

## The CLI

```sh
curl -fsSL https://nanocode.xyz/install | sh
nc
```

`nc` shadows netcat. To keep netcat, install with `curl -fsSL https://nanocode.xyz/install | NANOCODE_NC=0 sh` (Nix: `nanocode-no-nc`) and run `nanocode`.

`nc default` saves the harness, model, thinking and tier every new session starts with: `nc default claude opus high fast`. `nc default` alone shows them and where they come from, and `nc default reset` clears them. `--model`, `--harness`, `--thinking`, `--tier` and `NANOCODE_MODEL` still win for one run.

In the terminal UI, `/default` saves the selected settings for future launches. `/default show` displays the saved settings.

### Stop a run

On Unix, a single `nanocode exec` run stops its managed commands on SIGTERM,
SIGINT, or SIGHUP. Deliberately detached commands can outlive the run.

SIGKILL cannot run cleanup. On Linux, supervisors can run nanocode in a dedicated
cgroup and stop that cgroup to stop the entire local process tree.

### Pair a hand

Start with two terminals on one machine. In the nanocode session, enter `/hands listen 127.0.0.1:0` to open a listener on an available port.

In the other terminal, substitute the printed URL and token. `--name` sets the hand's name, and `-C` sets its starting directory.

```sh
NANOCODE_RUNNER_TOKEN='<printed-token>' nanocode hand '<printed-url>' --name dev -C "$PWD"
```

Use `/hands` to check the connection, then `/hands select dev` to run the session's exec cells on that hand. `/hands select` switches back to local execution.

The listener uses loopback. For a hand on another machine, use a `wss://` endpoint through a TLS proxy. To pair a browser tab, start with `nanocode --tab` and open the printed link.

## The SDK

```toml
[dependencies]
nanocode = { git = "https://github.com/nanocodexyz/nanocode" }
```

The same code runs in other languages:

| Language | Repository |
| --- | --- |
| TypeScript, as one WebAssembly module | [nanocode-ts](https://github.com/nanocodexyz/nanocode-ts) |
| Swift, for macOS and iOS | [nanocode-swift](https://github.com/nanocodexyz/nanocode-swift) |
| C, for a game engine or any other host | [libnanocode](https://github.com/nanocodexyz/libnanocode) |

[The crate layout](crates/README.md) describes the workspace; git history records what each change established.

## License

[MIT](LICENSE-MIT) or [Apache-2.0](LICENSE-APACHE).
