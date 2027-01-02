//! Shows the agents of a running coding-agent session on the agents page.
//!
//! Follows the transcript of the session and reports names, kinds, sizes and
//! times to Conductor, never a text (see `session_reader`).  The run is only
//! observed: nothing here can stop or steer an agent.

use std::{path::PathBuf, time::Duration};

use anyhow::{Context, Result, bail};
use chrono::Utc;
use clap::Parser;
use conductor::{
    agent_runs::{EVENT_SCHEMA, EventReport, MAX_EVENTS_PER_REPORT, NewAgentRun, RunMode},
    session_reader::{ReportSize, SessionFiles},
};
use reqwest::{Client, StatusCode};

#[derive(Parser)]
#[command(about = "Report the agents of a coding-agent session to Conductor")]
struct Options {
    /// The transcript of the session (`<session>.jsonl`).
    #[arg(long)]
    session: PathBuf,
    /// Address of Conductor.
    #[arg(long, default_value = "http://127.0.0.1:8091")]
    conductor: String,
    /// Bearer token of an identity that may report agent runs.
    #[arg(long, env = "CONDUCTOR_REPORT_TOKEN", hide_env_values = true)]
    token: Option<String>,
    /// Name of the run on the page.
    #[arg(long, default_value = "session")]
    label: String,
    /// A name for an agent that has none: `<agent identifier>=<name>`.
    #[arg(long = "name", value_name = "AGENT=NAME")]
    names: Vec<String>,
    /// How many minutes before now the reading starts.
    #[arg(long, default_value_t = 15, value_parser = clap::value_parser!(i64).range(0..=1440))]
    minutes: i64,
}

struct Reporter {
    client: Client,
    runs: String,
    token: Option<String>,
}

impl Reporter {
    async fn post(&self, url: &str, body: &impl serde::Serialize) -> Result<(StatusCode, String)> {
        let mut request = self.client.post(url).json(body);
        if let Some(token) = &self.token {
            request = request.bearer_auth(token);
        }
        let response = request.send().await?;
        let status = response.status();
        Ok((status, response.text().await.unwrap_or_default()))
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let options = Options::parse();
    let since = Utc::now() - chrono::Duration::minutes(options.minutes);
    let (mut files, mut session) = SessionFiles::new(&options.session, since)?;
    for given in &options.names {
        let (agent, name) = given.split_once('=').context("--name takes AGENT=NAME")?;
        session.give_name(agent, name)?;
    }
    let run_id = session.run_id();
    let reporter = Reporter {
        client: Client::builder().timeout(Duration::from_secs(10)).build()?,
        runs: format!(
            "{}/api/v1/agent-runs",
            options.conductor.trim_end_matches('/')
        ),
        token: options.token,
    };
    let run = NewAgentRun {
        run_id,
        label: options.label,
        source: "session-reader".to_string(),
        mode: RunMode::Lab,
        stoppable: false,
        work_item_id: None,
        started_at: Some(since),
    };
    let (status, answer) = reporter
        .post(&reporter.runs, &run)
        .await
        .context("Conductor does not answer")?;
    if !status.is_success() {
        bail!("Conductor refused the run ({status}): {answer}");
    }

    let events_url = format!("{}/{run_id}/events", reporter.runs);
    let mut tick = tokio::time::interval(Duration::from_secs(1));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut rounds = 0_u64;
    let mut told = (0, 0, 0);
    let mut size = ReportSize::new(MAX_EVENTS_PER_REPORT);
    let mut refused = 0_u64;
    loop {
        tokio::select! {
            _ = tick.tick() => {}
            _ = tokio::signal::ctrl_c() => return Ok(()),
        }
        if rounds.is_multiple_of(5) {
            files.look_for_agents(&mut session)?;
        }
        rounds += 1;
        files.read(&mut session)?;
        session.settle(Utc::now());
        loop {
            let events = session.next_events(size.now());
            if events.is_empty() {
                break;
            }
            let count = events.len();
            let report = EventReport {
                schema: EVENT_SCHEMA.to_string(),
                events,
            };
            match reporter.post(&events_url, &report).await {
                Ok((status, _)) if status.is_success() => {
                    session.sent(count);
                    size.taken();
                }
                // One of the events cannot be taken, now or later.
                Ok((StatusCode::BAD_REQUEST | StatusCode::CONFLICT, answer)) => {
                    if size.refused(count) {
                        // The answer names a field or a task, never a value.
                        eprintln!("an event was refused and left out: {answer}");
                        session.sent(1);
                        refused += 1;
                    }
                }
                Ok((StatusCode::GONE, _)) => bail!("somebody ended this run in Conductor"),
                Ok((status, answer))
                    if status.is_client_error() && status != StatusCode::TOO_MANY_REQUESTS =>
                {
                    bail!("Conductor refused the report ({status}): {answer}");
                }
                // Away or overloaded: the events wait for the next round.
                Ok(_) | Err(_) => break,
            }
        }
        let lost = (session.unread_lines, session.dropped_events, refused);
        if lost != told {
            eprintln!(
                "so far {} lines were passed over, {} events dropped and {} events refused",
                lost.0, lost.1, lost.2
            );
            told = lost;
        }
    }
}
