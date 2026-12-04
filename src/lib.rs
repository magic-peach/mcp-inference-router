//! MCP server that routes LLM completions across multiple backends.

pub mod backend;
pub mod breaker;
pub mod config;
pub mod metrics;
pub mod scoring;
pub mod store;
