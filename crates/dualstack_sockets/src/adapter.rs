// Added by JaminB, 2026: a socket held to one network adapter, on every system.

use std::{
    io,
    num::NonZeroU32,
    sync::atomic::{AtomicBool, Ordering::Relaxed},
};

use socket2::Socket;

use crate::{Error, Result};

/// The adapter a socket is held to, by the number it had then.
#[derive(Debug)]
pub(crate) struct Adapter {
    name: String,
    pub(crate) index: NonZeroU32,
    gone: AtomicBool,
}

impl Adapter {
    pub(crate) fn holding(sock: &Socket, name: &str, is_v6: bool) -> Result<Self> {
        Ok(Self {
            name: name.to_owned(),
            index: tie_to(sock, name, is_v6)?,
            gone: AtomicBool::new(false),
        })
    }

    /// Asked at an error. An error alone says nothing: some destinations give the same ones as an adapter that is gone.
    /// On macOS a socket follows the number, which another adapter may have by now.
    pub(crate) fn look(&self) {
        if index_of(&self.name).ok() != Some(self.index) {
            self.gone.store(true, Relaxed);
        }
    }

    pub(crate) fn is_gone(&self) -> bool {
        self.gone.load(Relaxed)
    }
}

/// The number the system knows the adapter by. It is never kept to make a socket with: on Windows and macOS the very
/// next adapter gets the number of one that is gone.
pub(crate) fn index_of(name: &str) -> io::Result<NonZeroU32> {
    #[cfg(test)]
    LOOKUPS.set(LOOKUPS.get() + 1);
    // The system would read up to there, and find another name.
    if name.contains('\0') {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    NonZeroU32::new(sys::index_of(name)?).ok_or_else(|| io::ErrorKind::NotFound.into())
}

// Of one thread, as each of the tests that read it has.
#[cfg(test)]
thread_local!(pub(crate) static LOOKUPS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) });

/// Before the socket's `bind` or `connect`. `is_v6`: an IPv6 socket, which may speak IPv4 too.
pub(crate) fn tie_to(sock: &Socket, name: &str, is_v6: bool) -> Result<NonZeroU32> {
    let index = index_of(name).map_err(Error::BindDeviceInvalidError)?;
    sys::tie_to(sock, name, index, is_v6).map_err(Error::BindDeviceSetDeviceError)?;
    Ok(index)
}

#[cfg(not(windows))]
mod sys {
    use super::*;
    use std::ffi::CString;

    pub(super) fn index_of(name: &str) -> io::Result<u32> {
        let name = CString::new(name)?;
        match unsafe { libc::if_nametoindex(name.as_ptr()) } {
            0 => Err(io::Error::last_os_error()),
            index => Ok(index),
        }
    }

    /// A socket for both families takes only the IPv6 option, which holds IPv4 too.
    #[cfg(target_os = "macos")]
    pub(super) fn tie_to(sock: &Socket, _: &str, index: NonZeroU32, is_v6: bool) -> io::Result<()> {
        if is_v6 {
            sock.bind_device_by_index_v6(Some(index))
        } else {
            sock.bind_device_by_index_v4(Some(index))
        }
    }

    #[cfg(not(target_os = "macos"))]
    pub(super) fn tie_to(sock: &Socket, name: &str, _: NonZeroU32, _: bool) -> io::Result<()> {
        sock.bind_device(Some(CString::new(name)?.as_bytes_with_nul()))
    }
}

#[cfg(windows)]
mod sys {
    use super::*;
    use std::os::windows::io::AsRawSocket;
    use windows_sys::Win32::{
        NetworkManagement::{
            IpHelper::{ConvertInterfaceAliasToLuid, ConvertInterfaceLuidToIndex},
            Ndis::NET_LUID_LH,
        },
        Networking::WinSock::{
            IP_UNICAST_IF, IPPROTO_IP, IPPROTO_IPV6, IPV6_UNICAST_IF, setsockopt,
        },
    };

    /// (`if_nametoindex` does not know the names people see.)
    pub(super) fn index_of(name: &str) -> io::Result<u32> {
        let check = |e: u32| match e {
            0 => Ok(()),
            e => Err(io::Error::from_raw_os_error(e as i32)),
        };
        let name: Vec<u16> = name.encode_utf16().chain([0]).collect();
        let mut luid = NET_LUID_LH { Value: 0 };
        let mut index = 0;
        check(unsafe { ConvertInterfaceAliasToLuid(name.as_ptr(), &mut luid) })?;
        check(unsafe { ConvertInterfaceLuidToIndex(&luid, &mut index) })?;
        Ok(index)
    }

    /// With the IPv6 option alone a socket for both families lets IPv4 go by any adapter.
    pub(super) fn tie_to(sock: &Socket, _: &str, index: NonZeroU32, is_v6: bool) -> io::Result<()> {
        // In network byte order, the other one is not.
        set(sock, IPPROTO_IP, IP_UNICAST_IF, index.get().to_be())?;
        if is_v6 {
            set(sock, IPPROTO_IPV6, IPV6_UNICAST_IF, index.get())?;
        }
        Ok(())
    }

    fn set(sock: &Socket, level: i32, name: i32, value: u32) -> io::Result<()> {
        let value = value.to_ne_bytes();
        let len = value.len() as i32;
        match unsafe { setsockopt(sock.as_raw_socket() as _, level, name, value.as_ptr(), len) } {
            0 => Ok(()),
            _ => Err(io::Error::last_os_error()),
        }
    }
}
