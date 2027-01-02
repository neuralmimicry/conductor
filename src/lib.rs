pub mod agent_api;
pub mod agent_runs;
pub mod app;
pub mod approvals;
pub mod auth;
pub mod breaker;
pub mod challenge_analysis;
pub mod challenges;
pub mod child;
pub mod config;
pub mod dashboard;
pub mod discovery;
pub mod error;
pub mod evidence_refuter;
pub mod executor;
pub mod failure_cause;
pub mod findings;
pub mod host_recovery;
pub mod host_resources;
pub mod improvement_catalog;
pub mod intake;
pub mod integrations;
pub mod maintenance;
pub mod metrics;
pub mod models;
pub mod planner;
pub mod policy;
mod product_catalog;
pub mod recovery;
pub mod release;
pub mod repository;
pub mod reset_rca;
pub mod service;
pub mod session_reader;
pub mod storage;
pub mod trends;
pub mod validation;
pub mod version_drift;

/// Output budget for Gail calls that answer with a small JSON object
/// (planner actions, approval verdicts): room for reasoning and the answer.
///
/// Gail reserves `max_tokens` out of the provider's context window and
/// compacts the prompt into what is left, never below 2,048 tokens. The
/// local llama.cpp pool runs 16,384-token windows, so asking for 16,384 here
/// left the prompt only that floor and cut the estate summary or work item in
/// the middle. 8,192 leaves about 8,000 tokens of prompt.
pub const GAIL_JSON_MAX_OUTPUT_TOKENS: u32 = 8_192;

// Checked at compile time against the local 16,384-token window: the
// planner's estate summary runs to about 4,000 tokens, and a 256/512-token
// cap once truncated reasoning before the JSON.
const _: () = {
    assert!(16_384 - GAIL_JSON_MAX_OUTPUT_TOKENS >= 6_000);
    assert!(GAIL_JSON_MAX_OUTPUT_TOKENS >= 4_096);
};
