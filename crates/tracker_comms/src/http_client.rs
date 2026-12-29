// Added by JaminB, 2026: the HTTP client, made again when the way out has another tie.

use librqbit_dualstack_sockets::{Tie, Tied};
use parking_lot::Mutex;

type Make = Box<dyn Fn(&Tie) -> anyhow::Result<reqwest::Client> + Send + Sync>;

/// `reqwest` ties its sockets as its client was told, so each tie needs a client of its own.
pub struct HttpClient {
    make: Make,
    way: Tied,
    last: Mutex<(Tie, reqwest::Client)>,
}

impl HttpClient {
    /// `way`: as the sockets of these clients see it. The first client is made now, so a wrong option is told of now.
    pub fn new(
        way: Tied,
        make: impl Fn(&Tie) -> anyhow::Result<reqwest::Client> + Send + Sync + 'static,
    ) -> anyhow::Result<Self> {
        let tie = way.tie();
        let last = Mutex::new((tie.clone(), make(&tie)?));
        Ok(Self {
            make: Box::new(make),
            way,
            last,
        })
    }

    /// Ask it before a request, and drop the request at a change.
    pub fn way(&self) -> &Tied {
        &self.way
    }

    /// For one request: the next one may need another.
    pub fn get(&self) -> anyhow::Result<reqwest::Client> {
        let tie = self.way.tie();
        let mut last = self.last.lock();
        if last.0 != tie {
            *last = (tie.clone(), (self.make)(&tie)?);
        }
        Ok(last.1.clone())
    }
}
