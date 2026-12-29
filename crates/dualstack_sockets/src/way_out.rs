// Added by JaminB, 2026: a way out that can be shut, for every socket made with it.

#[cfg(test)]
mod tests;

use std::{
    future::poll_fn,
    net::{Ipv4Addr, Ipv6Addr},
    pin::pin,
    sync::{Arc, PoisonError, RwLock},
    task::{Poll, ready},
};

use tokio::sync::watch;

use crate::{Error, Result, adapter::Adapter};

/// What a socket is held to.
///
/// Held to an adapter, it is an IPv4 socket bound to `v4`, whatever address was asked for, and tied to the adapter by the
/// system's option. Neither is enough alone.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Tie {
    /// Any adapter.
    None,
    /// To an adapter that is not known yet: never sends.
    Pending,
    /// To an adapter and its own address. The adapter's number is looked up by name for each socket: systems give
    /// it to another adapter soon after.
    Device {
        name: String,
        v4: Ipv4Addr,
        /// Not read yet: IPv6 destinations are refused.
        v6: Option<Ipv6Addr>,
        /// Counts the adapter's appearances: a socket from before it was gone is under another tie.
        seen: u64,
    },
}

#[derive(Debug)]
pub(crate) struct State {
    number: u64,
    open: bool,
    tie: Tie,
    aside: u64,
    gone: u64,
    not_held: u64,
}

impl State {
    fn is_open(&self) -> bool {
        self.open && self.tie != Tie::Pending
    }
}

/// Whether sockets may send, and by what. While it is shut they can be made and bound, and send nothing.
#[derive(Clone, Debug)]
pub struct WayOut(Arc<watch::Sender<State>>);

impl WayOut {
    /// Sockets made now are already tied as `intended`.
    pub fn shut(intended: Tie) -> Self {
        Self::new(false, intended)
    }

    pub fn open(tie: Tie) -> Self {
        Self::new(true, tie)
    }

    fn new(open: bool, tie: Tie) -> Self {
        let state = State {
            number: 0,
            open,
            tie,
            aside: 0,
            gone: 0,
            not_held: 0,
        };
        Self(Arc::new(watch::Sender::new(state)))
    }

    /// The tie stays. Once this has returned, no datagram goes out.
    pub fn set_shut(&self) {
        self.set(false, None);
    }

    pub fn set_shut_as(&self, intended: Tie) {
        self.set(false, Some(intended));
    }

    pub fn set_open(&self, tie: Tie) {
        self.set(true, Some(tie));
    }

    fn set(&self, open: bool, tie: Option<Tie>) {
        self.0.send_modify(|s| {
            s.number += 1;
            s.open = open;
            if let Some(tie) = tie {
                s.tie = tie;
            }
        });
    }

    /// Another one after every call of a `set_…`.
    pub fn number(&self) -> u64 {
        self.0.borrow().number
    }

    /// Never under `Tie::Pending`.
    pub fn is_open(&self) -> bool {
        self.0.borrow().is_open()
    }

    /// Also while shut: what a new socket is tied as.
    pub fn tie(&self) -> Tie {
        self.0.borrow().tie.clone()
    }

    pub(crate) fn number_and_tie(&self) -> (u64, Tie) {
        let s = self.0.borrow();
        (s.number, s.tie.clone())
    }

    /// How many connections had another address than that of the adapter they were held to: another program turned them
    /// round. Each was closed at once.
    pub fn aside(&self) -> u64 {
        self.0.borrow().aside
    }

    /// How many sockets found, after an error, that their adapter is gone or has another number. Each sends nothing until
    /// the next change. An adapter that is back before anybody looked shows here only.
    pub fn gone(&self) -> u64 {
        self.0.borrow().gone
    }

    /// How many sockets could not be held to the adapter of a tie, or not be made for one. Each sends nothing until the next
    /// change. An address may refuse a socket for a moment just after its adapter came up.
    pub fn not_held(&self) -> u64 {
        self.0.borrow().not_held
    }

    pub(crate) fn count_aside(&self) {
        self.count(|s| s.aside += 1);
    }

    pub(crate) fn count_gone(&self) {
        self.count(|s| s.gone += 1);
    }

    pub(crate) fn count_not_held(&self) {
        self.count(|s| s.not_held += 1);
    }

    /// Nobody who waits for a change is woken.
    fn count(&self, count: impl FnOnce(&mut State)) {
        self.0.send_if_modified(|s| {
            count(s);
            false
        });
    }

    /// Returns at once when the number is no longer `n`: take `n` before the first step, and no change is missed.
    pub async fn changed_since(&self, n: u64) -> u64 {
        self.wait(|s| s.number != n).await
    }

    /// Returns at once when open.
    pub async fn opened(&self) -> u64 {
        self.wait(State::is_open).await
    }

    async fn wait(&self, until: impl FnMut(&State) -> bool) -> u64 {
        let mut state = self.0.subscribe();
        let number = state.wait_for(until).await.map(|s| s.number);
        match number {
            Ok(n) => n,
            // The sender is in `self`.
            Err(_) => std::future::pending().await,
        }
    }

    /// For something no tie was applied to: it may send only while there is none.
    pub fn untied(&self) -> Tied {
        self.tied_as(Tie::None)
    }

    /// For something that makes its sockets when it sends.
    pub fn any(&self) -> Tied {
        Tied {
            way: self.clone(),
            tie: None,
            adapter: None,
            made: None,
        }
    }

    /// For something that sends by a socket that is made again at each new tie.
    pub(crate) fn following(&self, made: Arc<Made>) -> Tied {
        Tied {
            made: Some(made),
            ..self.any()
        }
    }

    /// For a socket that was tied so.
    pub(crate) fn tied_as(&self, tie: Tie) -> Tied {
        Tied {
            way: self.clone(),
            tie: Some(tie),
            adapter: None,
            made: None,
        }
    }
}

/// The way out, as a thing sees it that remembers its tie: shut also while the way has another one.
#[derive(Clone, Debug)]
pub struct Tied {
    way: WayOut,
    tie: Option<Tie>,
    /// Of a socket under a `Tie::Device`.
    pub(crate) adapter: Option<Arc<Adapter>>,
    made: Option<Arc<Made>>,
}

/// The newest of a line of sockets, each made for a new tie: under which number it was made or found fit, and how it sees
/// the way out. Its lock is never held while the way out is asked, which would be the other way round in `fits`.
#[derive(Debug)]
pub(crate) struct Made(RwLock<(u64, Tied)>);

impl Made {
    pub(crate) fn new(number: u64, tied: Tied) -> Self {
        Self(RwLock::new((number, tied)))
    }

    pub(crate) fn set(&self, number: u64, tied: Tied) {
        *self.0.write().unwrap_or_else(PoisonError::into_inner) = (number, tied);
    }

    pub(crate) fn number(&self) -> u64 {
        self.0.read().unwrap_or_else(PoisonError::into_inner).0
    }

    /// Under another number the next send or receive makes a socket first.
    fn fits(&self, s: &State) -> bool {
        let g = self.0.read().unwrap_or_else(PoisonError::into_inner);
        g.0 != s.number || g.1.fits(s)
    }
}

/// Always open.
impl Default for Tied {
    fn default() -> Self {
        WayOut::open(Tie::None).any()
    }
}

impl Tied {
    fn fits(&self, s: &State) -> bool {
        s.is_open()
            && self
                .tie
                .as_ref()
                .is_none_or(|t| self.is_held_as(t) && *t == s.tie)
            && self.made.as_ref().is_none_or(|m| m.fits(s))
    }

    /// The thing was tied so, and its adapter is still there.
    pub(crate) fn is_held_as(&self, tie: &Tie) -> bool {
        self.tie.as_ref() == Some(tie) && !self.adapter.as_ref().is_some_and(|a| a.is_gone())
    }

    /// While the answer is held, nobody can shut the way: hold it over one system call, never over an `await`.
    pub(crate) fn hold(&self) -> Result<watch::Ref<'_, State>> {
        let s = self.way.0.borrow();
        if self.fits(&s) {
            Ok(s)
        } else {
            Err(Error::Shut)
        }
    }

    /// `hold`, if the number is still `n`.
    pub(crate) fn hold_at(&self, n: u64) -> Result<watch::Ref<'_, State>> {
        let s = self.hold()?;
        if s.number == n {
            Ok(s)
        } else {
            Err(Error::Shut)
        }
    }

    /// The number, or that it is shut.
    pub fn now(&self) -> Result<u64> {
        Ok(self.hold()?.number)
    }

    /// That of the way out, not that of the thing.
    pub fn tie(&self) -> Tie {
        self.way.tie()
    }

    pub(crate) fn count_gone(&self) {
        self.way.count_gone();
    }

    /// Before the socket's `bind`, if the tie is an adapter.
    pub(crate) fn hold_to_adapter(&mut self, sock: &socket2::Socket, is_v6: bool) -> Result<()> {
        if let Some(Tie::Device { name, .. }) = &self.tie {
            self.adapter = Some(Arc::new(Adapter::holding(sock, name, is_v6)?));
        }
        Ok(())
    }

    pub fn number(&self) -> u64 {
        self.way.number()
    }

    /// Returns at once when open.
    pub async fn ready(&self) -> u64 {
        self.way.wait(|s| self.fits(s)).await
    }

    /// `fut`, dropped when the number is no longer `n`.
    pub async fn race<F: Future>(&self, n: u64, fut: F) -> Result<F::Output> {
        let mut changed = pin!(self.way.changed_since(n));
        let mut fut = pin!(fut);
        poll_fn(|cx| {
            if self.number() != n || changed.as_mut().poll(cx).is_ready() {
                return Poll::Ready(Err(Error::Shut));
            }
            let out = ready!(fut.as_mut().poll(cx));
            Poll::Ready(if self.number() == n {
                Ok(out)
            } else {
                Err(Error::Shut)
            })
        })
        .await
    }

    /// `fut` if it is open, dropped at the next change.
    pub async fn once<F: Future>(&self, fut: F) -> Result<F::Output> {
        self.race(self.now()?, fut).await
    }

    /// `work` while it is open, dropped at every change and begun anew at the next opening. So shut is a wait for
    /// `work`, not a failure, and it begins with no back-off grown.
    pub async fn while_open<F: Future>(&self, mut work: impl FnMut() -> F) -> F::Output {
        loop {
            let n = self.ready().await;
            if let Ok(out) = self.race(n, work()).await {
                return out;
            }
        }
    }
}
