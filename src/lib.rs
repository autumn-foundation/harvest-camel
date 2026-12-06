//! Bridge [rust-camel](https://crates.io/crates/camel-core) and
//! [autumn-harvest](https://crates.io/crates/autumn-harvest):
//! **camel handles the edges, harvest the middle.**
//!
//! camel supplies connector breadth (Kafka, JMS, SQL, HTTP, file, …) and
//! stateless routing; harvest owns everything that must survive a crash. The
//! durability boundaries are:
//!
//! * **Inbound** — the `harvest:` camel producer ([`HarvestComponent`]) feeds
//!   a harvest [`EventSource`](autumn_harvest_plugin::connector::EventSource)
//!   ([`CamelSource`]). The producer returns `Ok` only after harvest has made
//!   the dispatch durable, so camel's at-least-once consumers commit only
//!   what harvest holds, and harvest dedupes redeliveries by the message's
//!   coordinates.
//! * **Outbound** — activities call camel routes with [`call_route`] /
//!   [`call_route_from_activity`]; harvest owns the retries.
//! * **Request/reply** — a workflow parks on a harvest *external activity*;
//!   `harvest-external:` dispatches it into a camel route and
//!   `harvest-complete:` / `harvest-fail:` settle it when the reply arrives
//!   ([`external`], [`ExternalTasks`]).
//!
//! Nothing between these boundaries is durable: a camel `Exchange` is not
//! serializable and an in-flight pipeline dies with the process.
//!
//! # Backends
//!
//! The `postgres` feature (on by default) builds the request/reply bridge,
//! `external`. The `sqlite` feature builds `sqlite`, which feeds the
//! inbound bridge into a caller-owned `autumn_harvest_sqlite::SqliteRuntime`.
//! The outbound bridge needs neither. Request/reply needs external
//! activities, which the SQLite engine does not support yet.
//!
//! See the README for the wiring, the dedupe rules and the required route
//! configuration ([`check_route`]).
// camel `CamelError` is large (168 bytes in 0.57). The camel traits and this API take
// and return it by value, so a box does not fit.
#![allow(clippy::result_large_err)]

mod check;
#[cfg(feature = "postgres")]
pub mod external;
mod route;
mod source;
#[cfg(feature = "sqlite")]
pub mod sqlite;

pub use check::{RouteCheckError, check_error_handler, check_route};
#[cfg(feature = "postgres")]
pub use external::{
    COMPLETE_SCHEME, EXTERNAL_SCHEME, ExternalTasks, FAIL_SCHEME, HEADER_EXTERNAL_TOKEN,
    HarvestExternalComponent, HarvestSettleComponent,
};
pub use route::{
    CamelHandle, HEADER_ACTIVITY_TYPE, HEADER_ATTEMPT, HEADER_IDEMPOTENCY_KEY, HEADER_WORKFLOW_ID,
    call_route, call_route_from_activity, is_retryable, to_activity_failure,
};
pub use source::{
    BridgeConfig, CamelSource, DEFAULT_ACK_TIMEOUT, DEFAULT_CHANNEL_CAPACITY,
    DEFAULT_MAX_BODY_BYTES, HarvestBridge, HarvestComponent, KAFKA_KEY, KAFKA_OFFSET,
    KAFKA_PARTITION, KAFKA_TOPIC, SCHEME, UNSETTLED_MARKER, is_unsettled,
};
