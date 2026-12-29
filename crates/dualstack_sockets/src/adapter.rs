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
    index: NonZeroU32,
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
    /// On macOS a socket follows the number, which another adapter may have by now. True if it is found gone just now.
    pub(crate) fn look(&self) -> bool {
        let is_gone = match index_of(&self.name) {
            Ok(index) => index != self.index,
            Err(e) => is_no_such_adapter(&e),
        };
        is_gone && !self.gone.swap(true, Relaxed)
    }

    pub(crate) fn is_gone(&self) -> bool {
        self.gone.load(Relaxed)
    }
}

/// Any other error says nothing of the adapter: Linux needs a file handle to look, and there may be none left.
fn is_no_such_adapter(e: &io::Error) -> bool {
    e.kind() == io::ErrorKind::NotFound
        || e.raw_os_error().is_some_and(|e| sys::NO_SUCH.contains(&e))
}

/// The number the system knows the adapter by. It is never kept to make a socket with: on Windows and macOS the very
/// next adapter gets the number of one that is gone.
pub(crate) fn index_of(name: &str) -> io::Result<NonZeroU32> {
    #[cfg(test)]
    {
        LOOKUPS.set(LOOKUPS.get() + 1);
        if ARE_GONE.get() {
            return Err(io::ErrorKind::NotFound.into());
        }
    }
    // The system would read up to there, and find another name.
    if name.contains('\0') {
        return Err(io::ErrorKind::InvalidInput.into());
    }
    NonZeroU32::new(sys::index_of(name)?).ok_or_else(|| io::ErrorKind::NotFound.into())
}

// Of one thread, as each of the tests that use them has.
#[cfg(test)]
thread_local! {
    pub(crate) static LOOKUPS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    pub(crate) static ARE_GONE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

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

    pub(super) const NO_SUCH: [i32; 2] = [libc::ENXIO, libc::ENODEV];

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

    /// ERROR_INVALID_PARAMETER for the name, ERROR_FILE_NOT_FOUND for the number.
    pub(super) const NO_SUCH: [i32; 2] = [87, 2];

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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_no_such_adapter_is_gone() {
        assert!(is_no_such_adapter(
            &index_of("no such adapter").unwrap_err()
        ));
        // No file handle left, and not allowed.
        for e in if cfg!(windows) { [10024, 5] } else { [24, 1] } {
            assert!(!is_no_such_adapter(&io::Error::from_raw_os_error(e)));
        }
    }
}
