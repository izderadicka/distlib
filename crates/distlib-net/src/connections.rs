//! Open connections to peers, shared by every protocol on this node: one per
//! peer and protocol.
//!
//! Per protocol, because the ALPN is negotiated for a whole connection, and the
//! remote hands all its streams to that protocol's handler. iroh keeps the path
//! to a peer, so a second connection to it costs only a handshake.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex, MutexGuard},
};

use distlib_core::{MemberId, lock};
use iroh::{Endpoint, EndpointAddr, endpoint::Connection};

use crate::error::{NetError, Result};

/// One connection per peer per protocol.
type Key = (MemberId, Vec<u8>);

/// The connections this node holds open. Every clone shares the same set, so
/// all of the node reuses one connection to a peer.
#[derive(Debug, Clone, Default)]
pub struct Connections {
    open: Arc<Mutex<HashMap<Key, Connection>>>,
}

impl Connections {
    /// An empty set.
    pub fn new() -> Self {
        Self::default()
    }

    /// The connection to `peer` for `alpn`, dialling if there is not one.
    ///
    /// A cached connection that has since closed is replaced rather than
    /// returned: expulsion closes connections without going through whoever
    /// opened them (§4.4), so "in the map" does not mean "usable".
    pub async fn get_or_connect(
        &self,
        endpoint: &Endpoint,
        peer: MemberId,
        addr: EndpointAddr,
        alpn: &[u8],
    ) -> Result<Connection> {
        if let Some(connection) = self.cached(peer, alpn) {
            return Ok(connection);
        }

        // The lock is not held across the dial: one mutex covers every peer, so
        // an unreachable member would stall dials to all the others. Two
        // callers racing for one peer may both dial, and one result is dropped.
        let connection = endpoint
            .connect(addr, alpn)
            .await
            .map_err(|error| NetError::peer(peer, error))?;

        self.lock()
            .insert((peer, alpn.to_vec()), connection.clone());
        Ok(connection)
    }

    /// Drops the connection to `peer` for `alpn`, so the next call redials.
    ///
    /// For a caller whose RPC failed on it: the connection may be half-open,
    /// and one that is never replaced would fail every later call to that peer.
    pub fn forget(&self, peer: MemberId, alpn: &[u8]) {
        self.lock().remove(&(peer, alpn.to_vec()));
    }

    /// Drops every connection to `peer`, whatever the protocol.
    pub fn forget_peer(&self, peer: MemberId) {
        self.lock().retain(|(held, _), _| *held != peer);
    }

    /// How many connections are held. For diagnostics and tests.
    pub fn len(&self) -> usize {
        self.lock().len()
    }

    /// Whether none are held.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// The cached connection, if there is one and it is still usable.
    pub fn cached(&self, peer: MemberId, alpn: &[u8]) -> Option<Connection> {
        let mut open = self.lock();
        let key = (peer, alpn.to_vec());

        match open.get(&key) {
            Some(connection) if is_live(connection) => Some(connection.clone()),
            // Closed since it was cached. Forget it here so the caller dials a
            // fresh one rather than being handed something already dead.
            Some(_) => {
                open.remove(&key);
                None
            }
            None => None,
        }
    }

    /// A poison-tolerant lock: nothing here panics while holding it.
    ///
    /// `std::sync::Mutex` and not tokio's, so that holding it across an await,
    /// as while dialling, does not compile: one unreachable member would stall
    /// dials to all the others.
    fn lock(&self) -> MutexGuard<'_, HashMap<Key, Connection>> {
        lock(&self.open)
    }
}

/// Whether a connection is still usable.
///
/// The single definition, because getting it wrong is not obvious: a handle can
/// look alive long after the connection is finished. `close_reason` is what
/// actually reports it is over.
pub(crate) fn is_live(connection: &Connection) -> bool {
    connection.close_reason().is_none()
}
