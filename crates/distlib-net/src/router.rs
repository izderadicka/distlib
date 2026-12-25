//! Assembling the router from the handlers a node serves.
//!
//! Kept here rather than in whichever crate owns the handlers, because from
//! phase 2 on no one crate owns them all: consensus authors three, iroh-gossip
//! one, and iroh-docs and iroh-blobs more still. Each owner says what it
//! serves; this puts the answers together in the one place that knows the
//! endpoint.

use iroh::{
    Endpoint,
    protocol::{DynProtocolHandler, Router},
};

/// What a subsystem serves: each of its ALPNs, and the handler for it.
///
/// Boxed because the handlers have no common type — [`iroh`] boxes them into
/// the router anyway, so this is the shape they end up in regardless.
pub type Protocols = Vec<(Vec<u8>, Box<dyn DynProtocolHandler>)>;

/// Starts accepting `protocols` on `endpoint`, which has to advertise each of
/// their ALPNs already, for the time before this is called.
///
/// An ALPN given twice keeps the last handler, silently, so each protocol must
/// come from one caller only.
pub fn serve(endpoint: Endpoint, protocols: Protocols) -> Router {
    protocols
        .into_iter()
        .fold(Router::builder(endpoint), |builder, (alpn, handler)| {
            builder.accept(alpn, handler)
        })
        .spawn()
}
