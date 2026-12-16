//! MCP server that routes LLM completions across multiple backends.

pub mod backend;
pub mod breaker;
pub mod budget;
pub mod cache;
pub mod config;
pub mod console;
pub mod events;
pub mod job_schema;
pub mod metrics;
pub mod router;
pub mod scoring;
pub mod server;
pub mod store;
pub mod structured;
pub mod telemetry;
