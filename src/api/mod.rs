//! HTTP API surface.

pub mod health;
pub mod routes;
pub mod stream;
pub mod broadcasts;

pub use routes::{build_router, AppState};
