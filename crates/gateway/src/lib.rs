//! Platform-neutral Pintle request handling shared by every deployment: Connect
//! unary transport checks, authentication, routing, Protobuf decoding and
//! encoding, and error mapping. Adapters supply headers, configuration, request
//! bodies, storage transactions, clocks and timers. No platform APIs here.
pub mod error;
pub mod lease;
pub mod routing;
pub mod singleflight;
pub mod transport;

pub use error::{RpcError, RpcResult, check_deadline, expired, invalid, unavailable};
