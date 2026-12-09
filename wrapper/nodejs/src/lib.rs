pub mod config;
pub mod dataset;
pub mod dictionary;
pub mod errors;
pub mod filter;
pub mod index_struct;
pub mod query;
pub mod queue;
pub mod store;
pub mod types;

use napi_derive::napi;

#[napi]
pub fn version() -> String {
    env!("CARGO_PKG_VERSION").to_string()
}
