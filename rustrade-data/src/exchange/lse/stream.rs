//! The London Strategic Edge market stream.

use super::{connection::LseAttachment, transformer::LseTransformer};
use crate::subscriber::shared_stream::SharedStream;

/// The market stream every London Strategic Edge subscription kind is served over: a
/// [`SharedStream`] reading an [`LseAttachment`], its view of the subscriber's shared connection
/// to the connector's socket, and decoding it with an [`LseTransformer`].
pub type LseStream<Exchange, InstrumentKey, Kind> =
    SharedStream<LseAttachment, LseTransformer<Exchange, InstrumentKey, Kind>>;
