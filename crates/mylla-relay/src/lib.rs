//! The server of Mylla: an [iroh relay](iroh_relay), where devices that cannot reach each other
//! directly meet, and its [`Door`], which says who may use it. It keeps no file, encrypted or not:
//! it passes on what it gets and writes nothing but its own certificate.

mod door;

use std::{
    net::{IpAddr, Ipv6Addr, SocketAddr},
    path::PathBuf,
    sync::Arc,
};

use anyhow::{Context, ensure};
use iroh_relay::server::{
    AcmeConfig, CertConfig, QuicConfig, RelayConfig, ServerConfig, TlsConfig,
};

pub use door::Door;
pub use iroh_relay::server::Server;

/// The shortest token. `openssl rand -hex 32` gives 64 characters.
const MIN_TOKEN: usize = 32;

/// Where Let's Encrypt gives the certificate from, and for what.
#[derive(Clone, Debug)]
pub struct Public {
    pub hostname: String,
    /// The address that Let's Encrypt asks for. It need not be a person's.
    pub contact: String,
    /// The only place that the relay writes to.
    pub certs: PathBuf,
    /// How much went through, for this machine only.
    pub metrics: Option<SocketAddr>,
}

/// Starts the relay on the ports that devices expect: 443 and 80 over TCP, 7842 over UDP.
pub async fn serve(token: &str, public: &Public) -> anyhow::Result<Server> {
    let any = |port| SocketAddr::new(IpAddr::V6(Ipv6Addr::UNSPECIFIED), port);
    let tls = rustls::ServerConfig::builder_with_provider(iroh_relay::tls::default_provider())
        .with_safe_default_protocol_versions()?
        .with_no_client_auth();
    let cert = CertConfig::LetsEncrypt {
        acme_config: AcmeConfig::letsencrypt(true)
            .domains(vec![public.hostname.clone()])
            .contact(vec![format!("mailto:{}", public.contact)])
            .cache_path(public.certs.clone()),
        server_config_builder: tls,
    };
    let mut relay = RelayConfig::new(any(iroh_relay::defaults::DEFAULT_HTTP_PORT));
    relay.tls = Some(TlsConfig::new(
        any(iroh_relay::defaults::DEFAULT_HTTPS_PORT),
        cert,
    ));
    let mut config = ServerConfig::default();
    // Tells devices how others see their address, so that they can connect directly.
    config.quic = Some(QuicConfig::new(any(
        iroh_relay::defaults::DEFAULT_RELAY_QUIC_PORT,
    )));
    config.metrics_addr = public.metrics;
    start(token, config, relay).await
}

/// Starts the relay at one address over plain HTTP, for tests and for trying it on one machine.
pub async fn serve_plain(token: &str, at: SocketAddr) -> anyhow::Result<Server> {
    start(token, ServerConfig::default(), RelayConfig::new(at)).await
}

async fn start(
    token: &str,
    mut config: ServerConfig,
    mut relay: RelayConfig,
) -> anyhow::Result<Server> {
    ensure!(
        token.len() >= MIN_TOKEN,
        "the token is shorter than {MIN_TOKEN} characters; make one with `openssl rand -hex 32`"
    );
    let door = Arc::new(Door::new(token));
    relay.access = door.clone();
    config.relay = Some(relay);
    let server = Server::spawn(config)
        .await
        .context("cannot start the relay")?;
    door.keeps(server.relay_service().context("the relay did not start")?);
    Ok(server)
}
