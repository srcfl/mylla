use std::{net::SocketAddr, path::PathBuf};

use anyhow::Context;
use clap::Parser;
use mylla_relay::{Public, serve, serve_plain};
use tokio::signal::unix::{SignalKind, signal};
use tracing_subscriber::EnvFilter;

/// The server of Mylla: an iroh relay, where devices meet that cannot reach each other directly. It
/// keeps no files. Devices need the token in MYLLA_RELAY_TOKEN, except to pair with one that has it
/// and waits with a code.
#[derive(Parser)]
#[command(name = "mylla-relay", version)]
struct Args {
    /// The name that devices find the relay by. It has a certificate from Let's Encrypt.
    #[arg(long, env = "MYLLA_RELAY_HOSTNAME", required_unless_present = "plain")]
    hostname: Option<String>,
    /// The address that Let's Encrypt asks for. `hostmaster@<hostname>` if not given.
    #[arg(long, env = "MYLLA_RELAY_CONTACT")]
    contact: Option<String>,
    /// Where the certificate is kept: the only place that the relay writes to.
    #[arg(long, default_value = "/certs")]
    certs: PathBuf,
    /// Where to say how much went through, such as `127.0.0.1:9090`.
    #[arg(long)]
    metrics: Option<SocketAddr>,
    /// Plain HTTP at this address instead, to try it on one machine.
    #[arg(long, conflicts_with = "hostname")]
    plain: Option<SocketAddr>,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // Errors only, and so nothing about who connects.
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("error"));
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .init();
    let args = Args::parse();
    // Not an argument, which others on the machine could see.
    let token = std::env::var("MYLLA_RELAY_TOKEN")
        .context("set MYLLA_RELAY_TOKEN to what devices show to use the relay")?;
    let mut server = match (args.plain, args.hostname) {
        (Some(at), _) => serve_plain(&token, at).await?,
        (None, hostname) => {
            let hostname = hostname.unwrap_or_default();
            let public = Public {
                contact: args
                    .contact
                    .unwrap_or_else(|| format!("hostmaster@{hostname}")),
                hostname,
                certs: args.certs,
                metrics: args.metrics,
            };
            serve(&token, &public).await?
        }
    };
    let mut stop = signal(SignalKind::terminate())?;
    tokio::select! {
        _ = tokio::signal::ctrl_c() => {}
        _ = stop.recv() => {}
        ended = server.join() => {
            ended??;
            anyhow::bail!("the relay stopped");
        }
    }
    server.shutdown().await?;
    Ok(())
}
