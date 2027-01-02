//! Host and link setup for supplemental library and filesystem reads.

use std::collections::BTreeMap;
use std::path::Path;

use collective_host::{CachePolicy, Host, HostCapabilities, HostConfig};
use collective_sim::{HostConfig as SimHostConfig, HostContext};
use collective_transport::{PeerTransport, TransportKind};

use crate::config::LoadedLinkProfile;
use crate::json::JsonValue as Json;

type Error = Box<dyn std::error::Error + Send + Sync>;

pub(crate) const COHORT: &str = "broadband";
pub(crate) const PROFILES: [(&str, TransportKind); 2] =
    [("direct", TransportKind::Sim), ("tor", TransportKind::Tor)];

pub(crate) fn host(ctx: &HostContext, retries: u32, cache: CachePolicy) -> Result<Host, Error> {
    host_with_transport(ctx, retries, cache, ctx.transport_arc())
}

pub(crate) fn host_with_transport(
    ctx: &HostContext,
    retries: u32,
    cache: CachePolicy,
    transport: std::sync::Arc<dyn PeerTransport>,
) -> Result<Host, Error> {
    let capabilities = HostCapabilities::new(
        ctx.clock_arc(),
        ctx.rng_source_arc(),
        ctx.tasks().child_group(),
        transport,
        ctx.store_arc(),
    );
    let config = HostConfig::new(ctx.peer_id().clone())
        .with_max_retries_per_peer(retries)
        .with_cache_policy(cache);
    let host = Host::new(config, capabilities);
    host.start()?;
    Ok(host)
}

/// Pin both inputs once for all policies, seeds and replay passes.
pub(crate) struct Links(BTreeMap<&'static str, LoadedLinkProfile>);

impl Links {
    pub(crate) fn profile(&self, name: &str) -> Result<&LoadedLinkProfile, Error> {
        self.0
            .get(name)
            .ok_or_else(|| "unknown read fixture link profile".into())
    }

    pub(crate) fn only(&self, name: &'static str) -> Result<Self, Error> {
        Ok(Self(BTreeMap::from([(name, self.profile(name)?.clone())])))
    }

    pub(crate) fn profiles(&self) -> impl Iterator<Item = (&'static str, TransportKind)> {
        PROFILES
            .into_iter()
            .filter(|(name, _)| self.0.contains_key(name))
    }

    pub(crate) fn load() -> Result<Self, Error> {
        Self::from_dir(Path::new("scenarios/profiles"))
    }

    pub(crate) fn from_dir(dir: &Path) -> Result<Self, Error> {
        let mut profiles = BTreeMap::new();
        for (name, _) in PROFILES {
            let path = dir.join(format!("{name}.json"));
            let profile = LoadedLinkProfile::from_path(&path)?;
            if profile.config.name != name {
                return Err(format!("expected profile {name} in '{}'", path.display()).into());
            }
            profiles.insert(name, profile);
        }
        Ok(Self(profiles))
    }

    pub(crate) fn broadband(
        &self,
        name: &str,
        budget: u64,
    ) -> Result<(&str, SimHostConfig), Error> {
        let profile = self.profile(name)?;
        let (link, reachability) = profile.config.resolve_cohort(Some(COHORT), None)?;
        let config = SimHostConfig::new(budget)
            .with_network_profile(link)
            .with_reachability(reachability);
        Ok((&profile.sha256, config))
    }

    pub(crate) fn hashes(&self) -> Json {
        Json::Object(
            self.0
                .iter()
                .map(|(&name, profile)| (name.into(), Json::string(&profile.sha256)))
                .collect(),
        )
    }
}
