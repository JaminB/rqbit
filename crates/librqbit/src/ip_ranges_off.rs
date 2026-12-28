// Added by JaminB, 2026: in place of `ip_ranges.rs` without the feature `blocklist`.

use std::net::IpAddr;

/// No list can be loaded, so there is never one that is passed over.
#[derive(Default)]
pub struct IpRanges(());

impl IpRanges {
    pub fn len(&self) -> usize {
        0
    }

    pub fn has(&self, _: IpAddr) -> bool {
        false
    }

    /// Not reached: the session refuses the option first.
    pub async fn load_from_url(_: &reqwest::Client, _: &str) -> anyhow::Result<Self> {
        anyhow::bail!("librqbit was built without its feature `blocklist`")
    }
}
