pub mod assets;
pub mod cli;
mod consensus_key_provider;
pub mod control;
mod diagnostics_port;
mod jsonrpc_proxy;
pub mod mcp;
mod node_launcher;
mod print_output;
pub mod process;
mod proxy;
mod sse;
pub mod state;

pub async fn run() -> anyhow::Result<()> {
    cli::run().await
}
