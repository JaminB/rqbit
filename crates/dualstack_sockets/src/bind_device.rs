// Modified by JaminB, 2026: carries the way out.

#[cfg(test)]
pub(crate) mod tests;

use crate::{Error, Tie, Tied, WayOut};
use std::{ffi::CString, num::NonZeroU32, str::FromStr};

/// What a socket is made with: upstream's device by name, and the way out.
#[derive(Debug, Clone)]
pub struct BindDevice {
    named: Option<Named>,
    way: WayOut,
}

#[derive(Debug, Clone)]
struct Named {
    #[allow(unused)]
    index: NonZeroU32,
    #[allow(unused)]
    name: CString,
}

impl BindDevice {
    #[cfg(not(windows))]
    pub fn new_from_name(name: &str) -> crate::Result<Self> {
        let name = CString::new(name).map_err(|_| Error::BindDeviceInvalid)?;

        let index = unsafe { libc::if_nametoindex(name.as_ptr()) };
        let index = NonZeroU32::new(index)
            .ok_or_else(|| Error::BindDeviceInvalidError(std::io::Error::last_os_error()))?;
        Ok(Self {
            named: Some(Named { index, name }),
            way: WayOut::open(Tie::None),
        })
    }

    #[cfg(windows)]
    pub fn new_from_name(name: &str) -> crate::Result<Self> {
        Err(Error::BindDeviceNotSupported)
    }

    /// By upstream's name, not by a way out that its holder can shut.
    pub fn is_named(&self) -> bool {
        self.named.is_some()
    }

    pub fn way(&self) -> &WayOut {
        &self.way
    }

    pub(crate) fn is_on(&self, nic: &network_interface::NetworkInterface) -> bool {
        match (&self.named, self.way.tie()) {
            (Some(named), _) => named.index.get() == nic.index,
            (None, Tie::Device { name, .. }) => name == nic.name,
            (None, _) => true,
        }
    }

    /// Ties the socket as the way out says now. If that cannot be done the socket is mute. So it is on macOS too: an
    /// option for one family would leave the other free to go by any adapter.
    pub(crate) fn tie(&self, sref: &socket2::Socket, is_v6: bool) -> crate::Result<Tied> {
        let mut tie = self.way.tie();
        self.bind_sref(sref, is_v6)?;
        if let Tie::Device { name, .. } = &tie
            && let Err(e) = if cfg!(target_os = "macos") {
                Err(Error::BindDeviceNotSupported)
            } else {
                Self::new_from_name(name).and_then(|device| device.bind_sref(sref, is_v6))
            }
        {
            tracing::debug!("a socket could not be tied: {e:#}");
            tie = Tie::Pending;
        }
        Ok(self.way.tied_as(tie))
    }

    #[cfg(target_os = "macos")]
    fn bind_sref(&self, sref: &socket2::Socket, is_v6: bool) -> crate::Result<()> {
        let Some(named) = &self.named else {
            return Ok(());
        };
        if is_v6 {
            sref.bind_device_by_index_v6(Some(named.index))
                .map_err(Error::BindDeviceSetDeviceError)
        } else {
            sref.bind_device_by_index_v4(Some(named.index))
                .map_err(Error::BindDeviceSetDeviceError)
        }
    }

    #[cfg(not(any(target_os = "macos", windows)))]
    fn bind_sref(&self, sref: &socket2::Socket, _is_v6: bool) -> crate::Result<()> {
        let Some(named) = &self.named else {
            return Ok(());
        };
        let name = named.name.as_bytes_with_nul();
        sref.bind_device(Some(name))
            .map_err(Error::BindDeviceSetDeviceError)
    }

    #[cfg(windows)]
    fn bind_sref(&self, _sref: &socket2::Socket, _is_v6: bool) -> crate::Result<()> {
        match self.named {
            Some(_) => Err(Error::BindDeviceNotSupported),
            None => Ok(()),
        }
    }
}

impl From<WayOut> for BindDevice {
    fn from(way: WayOut) -> Self {
        Self { named: None, way }
    }
}

impl FromStr for BindDevice {
    type Err = crate::Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::new_from_name(s)
    }
}
