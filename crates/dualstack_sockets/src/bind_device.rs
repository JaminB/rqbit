// Modified by JaminB, 2026: carries the way out, and works on Windows.

#[cfg(test)]
pub(crate) mod tests;

use crate::{Tie, WayOut, adapter};
use std::str::FromStr;

/// What a socket is made with: upstream's device by name, and the way out.
#[derive(Debug, Clone)]
pub struct BindDevice {
    named: Option<String>,
    way: WayOut,
    dont_fragment: bool,
}

impl BindDevice {
    pub fn new_from_name(name: &str) -> crate::Result<Self> {
        adapter::index_of(name).map_err(crate::Error::BindDeviceInvalidError)?;
        Ok(Self {
            named: Some(name.to_owned()),
            way: WayOut::open(Tie::None),
            dont_fragment: false,
        })
    }

    /// By upstream's name, not by a way out that its holder can shut.
    pub fn is_named(&self) -> bool {
        self.named.is_some()
    }

    pub fn way(&self) -> &WayOut {
        &self.way
    }

    /// For uTP, which sets this only on the socket it is given first, and by the family that was asked for.
    pub fn dont_fragment(self) -> Self {
        Self {
            dont_fragment: true,
            ..self
        }
    }

    pub(crate) fn must_not_fragment(&self) -> bool {
        self.dont_fragment
    }

    pub(crate) fn is_on(&self, nic: &network_interface::NetworkInterface) -> bool {
        self.named.as_ref().is_none_or(|name| *name == nic.name)
    }

    /// To upstream's device, if it is one: any address of it, and either family.
    pub(crate) fn tie_named(&self, sock: &socket2::Socket, is_v6: bool) -> crate::Result<()> {
        if let Some(name) = &self.named {
            adapter::tie_to(sock, name, is_v6)?;
        }
        Ok(())
    }
}

impl From<WayOut> for BindDevice {
    fn from(way: WayOut) -> Self {
        Self {
            named: None,
            way,
            dont_fragment: false,
        }
    }
}

impl FromStr for BindDevice {
    type Err = crate::Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::new_from_name(s)
    }
}
