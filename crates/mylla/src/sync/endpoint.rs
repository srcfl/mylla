//! The iroh endpoint: the key of this device, and how it is found and reached.

use iroh::{
    Endpoint, RelayMode, SecretKey,
    address_lookup::{DnsAddressLookup, PkarrPublisher, PkarrResolver, memory::MemoryLookup},
    endpoint::{PortmapperConfig, QuicTransportConfig, VarInt, presets},
};
use mylla_core::{
    op::DeviceKey,
    proto::{ALPN, OLD_ALPNS},
};

use super::{SyncError, fetch};
use crate::config::{Config, Lookup, Relay};

/// How much a device can send before we have read it, on one connection. Enough for a gigabit line
/// with an answer after 130 ms, and a bound on what a broken one can make us hold (decision D13).
const RECEIVE_WINDOW: u32 = 16 * 1024 * 1024;

/// Opens the endpoint. It looks for devices in `known` first.
pub(super) async fn bind(
    key: &DeviceKey,
    config: &Config,
    known: MemoryLookup,
) -> Result<Endpoint, SyncError> {
    let failed = |error: &dyn std::fmt::Display| SyncError::Endpoint(error.to_string());
    let relay = match &config.relay {
        Relay::Default => RelayMode::Default,
        Relay::Off => RelayMode::Disabled,
        Relay::Url(url) => RelayMode::custom([url.clone()]),
    };
    let transport = QuicTransportConfig::builder()
        .max_concurrent_bidi_streams(VarInt::from_u32(fetch::MAX_STREAMS))
        .max_concurrent_uni_streams(VarInt::from_u32(0))
        .receive_window(VarInt::from_u32(RECEIVE_WINDOW));
    let mut builder = Endpoint::builder(presets::Minimal)
        .secret_key(SecretKey::from_bytes(&key.to_bytes()))
        // Of these, the first that the other device knows as well is the one. So one that knows
        // only an older one is told why it is refused.
        .alpns(
            [ALPN]
                .iter()
                .chain(&OLD_ALPNS)
                .map(|alpn| alpn.to_vec())
                .collect(),
        )
        .relay_mode(relay)
        .transport_config(transport.build())
        .address_lookup(known);
    builder = match &config.lookup {
        Lookup::N0 => builder
            .address_lookup(PkarrPublisher::n0_dns())
            .address_lookup(PkarrResolver::n0_dns())
            .address_lookup(DnsAddressLookup::n0_dns()),
        Lookup::Off => builder,
        Lookup::Url(url) => builder
            .address_lookup(PkarrPublisher::builder(url.clone().into()))
            .address_lookup(PkarrResolver::builder(url.clone().into())),
    };
    if let Some(address) = config.bind {
        builder = builder
            .clear_ip_transports()
            .bind_addr(address)
            .map_err(|error| failed(&error))?;
        if address.ip().is_loopback() {
            builder = builder.portmapper_config(PortmapperConfig::Disabled);
        }
    }
    builder.bind().await.map_err(|error| failed(&error))
}
