//! Independent validation of a Refiner change.
//!
//! Conductor does not trust Refiner's own verification.  By default the
//! proof of a change is GitHub's verdict on exactly the commit that Refiner
//! reported, and nothing here runs for it.  With `validation.run_on_changes`
//! Conductor also checks the change itself, in its own container: it
//! checks out the exact commit Refiner reported (from the estate mount when
//! the commit is already there, otherwise by fetching it from the repository
//! remote) into a scratch directory under `validation.workspace_root`, runs
//! the project-native commands there and records the validated commit.  When
//! no commit or branch identity is available, or the checkout fails,
//! validation fails closed (when `validation.require_success` is set) instead
//! of silently validating the unchanged mounted checkout.

use std::{
    io::ErrorKind,
    path::{Path, PathBuf},
    process::Stdio,
    time::Instant,
};

use serde::{Deserialize, Serialize};
use tokio::time::{Duration, timeout};

use crate::{
    config::ValidationConfig, models::ServiceSnapshot, policy::project_native_verification_commands,
};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ValidationCommandResult {
    pub command: String,
    pub status: String,
    pub exit_code: Option<i32>,
    pub duration_ms: u64,
    pub stdout_excerpt: Option<String>,
    pub stderr_excerpt: Option<String>,
    pub reason: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct IndependentValidationReport {
    pub enabled: bool,
    pub enforced: bool,
    pub passed: bool,
    pub completeness: String,
    pub repo_path: Option<String>,
    pub required_checks: Vec<String>,
    pub planned_commands: Vec<String>,
    pub commands: Vec<ValidationCommandResult>,
    pub summary: String,
    /// Full commit SHA the commands ran against.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub validated_commit: Option<String>,
    /// Branch Refiner reported for the change, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub validated_ref: Option<String>,
    /// Where the commit came from: `local` (estate mount) or `remote`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checkout_source: Option<String>,
}

/// Identity of the change a Refiner job produced.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProducedChange {
    /// Commit SHA (7 to 64 hex characters).
    pub commit_sha: Option<String>,
    /// Work branch the commit was pushed to.
    pub branch: Option<String>,
    /// Repository remote Refiner pushed to (`https://` URL or local path).
    pub repo_url: Option<String>,
}

impl ProducedChange {
    pub fn has_identity(&self) -> bool {
        self.commit_sha.is_some() || self.branch.is_some()
    }
}

pub fn preview_independent_validation(
    config: &ValidationConfig,
    service: Option<&ServiceSnapshot>,
    required_checks: &[String],
) -> IndependentValidationReport {
    if config.enabled && !config.run_on_changes {
        return left_to_github(required_checks);
    }
    let repo_path = repo_path(service);
    let planned_commands = planned_commands(config, service);

    if !config.enabled {
        return IndependentValidationReport {
            enabled: false,
            enforced: config.require_success,
            passed: true,
            completeness: "disabled".to_string(),
            repo_path: repo_path.map(display_path),
            required_checks: required_checks.to_vec(),
            planned_commands,
            commands: Vec::new(),
            summary: "independent validation is disabled".to_string(),
            ..IndependentValidationReport::empty()
        };
    }

    if repo_path.is_none() {
        let has_remote = service
            .and_then(|service| service.repo_url.as_deref())
            .is_some_and(|url| !url.trim().is_empty());
        let (completeness, summary) = if has_remote {
            (
                "planned",
                "the produced change will be checked out from the repository remote; its commands are discovered from the produced tree",
            )
        } else {
            (
                "skipped",
                "no local repository path or repository remote is available for independent validation",
            )
        };
        return IndependentValidationReport {
            enabled: true,
            enforced: config.require_success,
            passed: true,
            completeness: completeness.to_string(),
            repo_path: None,
            required_checks: required_checks.to_vec(),
            planned_commands,
            commands: Vec::new(),
            summary: summary.to_string(),
            ..IndependentValidationReport::empty()
        };
    }

    if planned_commands.is_empty() {
        return IndependentValidationReport {
            enabled: true,
            enforced: config.require_success,
            passed: true,
            completeness: "skipped".to_string(),
            repo_path: repo_path.map(display_path),
            required_checks: required_checks.to_vec(),
            planned_commands,
            commands: Vec::new(),
            summary: "no executable project-native validation commands were discovered".to_string(),
            ..IndependentValidationReport::empty()
        };
    }

    IndependentValidationReport {
        enabled: true,
        enforced: config.require_success,
        passed: true,
        completeness: "planned".to_string(),
        repo_path: repo_path.map(display_path),
        required_checks: required_checks.to_vec(),
        planned_commands: planned_commands.clone(),
        commands: planned_commands
            .into_iter()
            .map(|command| ValidationCommandResult {
                command,
                status: "planned".to_string(),
                exit_code: None,
                duration_ms: 0,
                stdout_excerpt: None,
                stderr_excerpt: None,
                reason: None,
            })
            .collect(),
        summary: "independent validation commands are planned but not executed in dry-run mode"
            .to_string(),
        ..IndependentValidationReport::empty()
    }
}

/// [`IndependentValidationReport::completeness`] of a change that Conductor
/// does not check itself.
pub const LEFT_TO_GITHUB: &str = "left_to_github";

/// Nothing ran here, so this report neither passes nor fails a change.
fn left_to_github(required_checks: &[String]) -> IndependentValidationReport {
    IndependentValidationReport {
        enabled: false,
        enforced: false,
        passed: false,
        completeness: LEFT_TO_GITHUB.to_string(),
        required_checks: required_checks.to_vec(),
        summary:
            "Conductor ran no check of the change; its proof is GitHub's verdict on the same commit"
                .to_string(),
        ..IndependentValidationReport::empty()
    }
}

/// Cargo's build output: on Conductor's writable data volume, because the
/// estate mount is read-only.  The self-test and the checks of a change never
/// build on each other's files.
const SELF_TEST_TARGET_DIR: &str = "/app/data/self-test-target";
const CHANGE_TARGET_DIR: &str = "/app/data/validation-target";

impl IndependentValidationReport {
    fn empty() -> Self {
        Self {
            enabled: true,
            enforced: false,
            passed: false,
            completeness: String::new(),
            repo_path: None,
            required_checks: Vec::new(),
            planned_commands: Vec::new(),
            commands: Vec::new(),
            summary: String::new(),
            validated_commit: None,
            validated_ref: None,
            checkout_source: None,
        }
    }
}

/// Validate the mounted checkout exactly as it is.
///
/// Used only by Conductor's self-test, which checks the deployed source tree
/// itself.  Refiner changes go through [`run_independent_validation`].
pub async fn run_mounted_checkout_validation(
    config: &ValidationConfig,
    service: Option<&ServiceSnapshot>,
    required_checks: &[String],
) -> IndependentValidationReport {
    let repo_path = repo_path(service);
    let planned_commands = planned_commands(config, service);
    if !config.enabled || repo_path.is_none() || planned_commands.is_empty() {
        let (completeness, summary) = if !config.enabled {
            ("disabled", "independent validation is disabled")
        } else if repo_path.is_none() {
            (
                "skipped",
                "no local repository path is available for independent validation",
            )
        } else {
            (
                "skipped",
                "no executable project-native validation commands were discovered",
            )
        };
        return IndependentValidationReport {
            enabled: config.enabled,
            enforced: config.require_success,
            passed: !config.require_success,
            completeness: completeness.to_string(),
            repo_path: repo_path.map(display_path),
            required_checks: required_checks.to_vec(),
            planned_commands,
            commands: Vec::new(),
            summary: summary.to_string(),
            ..IndependentValidationReport::empty()
        };
    }
    run_commands_in_dir(
        config,
        repo_path,
        SELF_TEST_TARGET_DIR,
        planned_commands,
        required_checks.to_vec(),
    )
    .await
}

/// Validate the change a Refiner job produced.
///
/// `github_token`, when set, authenticates HTTPS fetches from `github.com`
/// through git's environment configuration (never on the command line).
pub async fn run_independent_validation(
    config: &ValidationConfig,
    service: Option<&ServiceSnapshot>,
    required_checks: &[String],
    change: &ProducedChange,
    github_token: Option<&str>,
) -> IndependentValidationReport {
    if config.enabled && !config.run_on_changes {
        return left_to_github(required_checks);
    }
    let repo_path = repo_path(service);
    let planned_commands = planned_commands(config, service);

    if !config.enabled {
        return IndependentValidationReport {
            enabled: false,
            enforced: config.require_success,
            passed: !config.require_success,
            completeness: "disabled".to_string(),
            repo_path: repo_path.map(display_path),
            required_checks: required_checks.to_vec(),
            planned_commands,
            commands: Vec::new(),
            summary: "independent validation is disabled".to_string(),
            ..IndependentValidationReport::empty()
        };
    }

    // The produced commit is fetched from its remote when the estate mount
    // does not hold it, so a missing mount alone must not stop validation.
    // Without either there is nothing to check out.
    let change = &change_with_service_remote(change, service);
    if repo_path.is_none() && change.repo_url.is_none() {
        return IndependentValidationReport {
            enabled: true,
            enforced: config.require_success,
            passed: !config.require_success,
            completeness: "skipped".to_string(),
            repo_path: None,
            required_checks: required_checks.to_vec(),
            planned_commands,
            commands: Vec::new(),
            summary: "no local repository path or repository remote is available for independent validation".to_string(),
            ..IndependentValidationReport::empty()
        };
    }

    let not_validated = |completeness: &str, summary: String| IndependentValidationReport {
        enabled: true,
        enforced: config.require_success,
        passed: !config.require_success,
        completeness: completeness.to_string(),
        repo_path: repo_path.map(display_path),
        required_checks: required_checks.to_vec(),
        planned_commands: planned_commands.clone(),
        commands: Vec::new(),
        summary,
        validated_ref: change.branch.clone(),
        ..IndependentValidationReport::empty()
    };

    if !change.has_identity() {
        return not_validated(
            "no_change_identity",
            "Refiner reported no commit or branch for the produced change; the change cannot be validated independently".to_string(),
        );
    }

    let checkout = match checkout_produced_change(config, repo_path, change, github_token).await {
        Ok(checkout) => checkout,
        Err(reason) => {
            return not_validated(
                "checkout_failed",
                format!("could not check out the produced change for validation: {reason}"),
            );
        }
    };

    // Discover commands from the produced tree: the change may add or alter
    // the manifests that decide which checks apply.
    let checkout_service = service.map(|service| {
        let mut service = service.clone();
        service.repo_path = Some(display_path(checkout.path()));
        service
    });
    let planned_commands = self::planned_commands(config, checkout_service.as_ref());
    let mut report = if planned_commands.is_empty() {
        IndependentValidationReport {
            enabled: true,
            enforced: config.require_success,
            passed: !config.require_success,
            completeness: "skipped".to_string(),
            required_checks: required_checks.to_vec(),
            summary: "no executable project-native validation commands were discovered".to_string(),
            ..IndependentValidationReport::empty()
        }
    } else {
        run_commands_in_dir(
            config,
            Some(checkout.path()),
            CHANGE_TARGET_DIR,
            planned_commands,
            required_checks.to_vec(),
        )
        .await
    };
    report.repo_path = repo_path.map(display_path);
    report.summary = format!(
        "{} (commit {})",
        report.summary,
        &checkout.commit[..checkout.commit.len().min(12)]
    );
    report.validated_commit = Some(checkout.commit.clone());
    report.validated_ref = change.branch.clone();
    report.checkout_source = Some(checkout.source.to_string());
    checkout.remove().await;
    report
}

/// A scratch checkout of the produced commit; removed by [`Self::remove`].
struct ChangeCheckout {
    dir: PathBuf,
    commit: String,
    source: &'static str,
}

impl ChangeCheckout {
    fn path(&self) -> &Path {
        &self.dir
    }

    async fn remove(self) {
        if let Err(error) = tokio::fs::remove_dir_all(&self.dir).await {
            tracing::warn!(
                target: "conductor::validation",
                path = %self.dir.display(),
                %error,
                "could not remove validation checkout"
            );
        }
    }
}

/// The produced change, with the service's repository as its remote when
/// Refiner reported none.
fn change_with_service_remote(
    change: &ProducedChange,
    service: Option<&ServiceSnapshot>,
) -> ProducedChange {
    let mut change = change.clone();
    let has_remote = change
        .repo_url
        .as_deref()
        .is_some_and(|url| !url.trim().is_empty());
    if !has_remote {
        change.repo_url = service
            .and_then(|service| service.repo_url.as_deref())
            .map(str::trim)
            .filter(|url| !url.is_empty())
            .map(ToString::to_string);
    }
    change
}

/// Check out the produced commit (or branch head) in a fresh directory.
///
/// 1. `git clone --shared --no-checkout` of the estate mount (objects are
///    borrowed read-only; nothing is written to the mount), falling back to
///    an empty repository when there is no mount or it is not a git
///    checkout.
/// 2. If the commit is not present locally, fetch it, or the branch, from
///    the remote with `--depth 1`.
/// 3. Detach at the commit and confirm `HEAD` matches the reported SHA.
async fn checkout_produced_change(
    config: &ValidationConfig,
    repo_path: Option<&Path>,
    change: &ProducedChange,
    github_token: Option<&str>,
) -> Result<ChangeCheckout, String> {
    let commit_sha = change
        .commit_sha
        .as_deref()
        .map(str::trim)
        .filter(|sha| !sha.is_empty());
    if let Some(sha) = commit_sha
        && !(7..=64).contains(&sha.len())
    {
        return Err(format!(
            "commit identity {sha:?} is not a 7-64 character SHA"
        ));
    }
    if let Some(sha) = commit_sha
        && !sha.chars().all(|character| character.is_ascii_hexdigit())
    {
        return Err(format!("commit identity {sha:?} is not hexadecimal"));
    }
    let branch = change
        .branch
        .as_deref()
        .map(str::trim)
        .filter(|branch| !branch.is_empty());
    if let Some(branch) = branch
        && !valid_branch_name(branch)
    {
        return Err(format!("branch name {branch:?} is not a safe git ref"));
    }
    let remote = change
        .repo_url
        .as_deref()
        .map(str::trim)
        .filter(|url| !url.is_empty())
        .map(|url| validated_remote(url).map(|remote| (url, remote)))
        .transpose()?;

    tokio::fs::create_dir_all(&config.workspace_root)
        .await
        .map_err(|error| {
            format!(
                "cannot create validation workspace root {}: {error}",
                config.workspace_root.display()
            )
        })?;
    let dir = config
        .workspace_root
        .join(format!("checkout-{}", uuid::Uuid::new_v4()));
    let guard = ChangeCheckout {
        dir: dir.clone(),
        commit: String::new(),
        source: "local",
    };
    let result = async {
        let dir_arg = dir.display().to_string();
        let cloned = match repo_path {
            Some(repo_path) => {
                let repo_arg = repo_path.display().to_string();
                git(config, None, &["clone", "--quiet", "--shared", "--no-checkout", &repo_arg, &dir_arg], None)
                    .await
                    .is_ok()
            }
            None => false,
        };
        if !cloned {
            tokio::fs::create_dir_all(&dir)
                .await
                .map_err(|error| format!("cannot create checkout directory: {error}"))?;
            git(config, Some(&dir), &["init", "--quiet"], None).await?;
        }

        let present_locally = match commit_sha {
            Some(sha) => git(config, Some(&dir), &["cat-file", "-e", &format!("{sha}^{{commit}}")], None)
                .await
                .is_ok(),
            None => false,
        };
        let (target, source) = if present_locally {
            (commit_sha.expect("local commit").to_string(), "local")
        } else {
            let Some((url, remote_kind)) = remote else {
                return Err("the commit is not in the estate checkout and no repository remote was reported".to_string());
            };
            let token = matches!(remote_kind, RemoteKind::GitHubHttps)
                .then_some(github_token)
                .flatten();
            let mut fetched = false;
            let mut last_error = String::new();
            for wanted in commit_sha.into_iter().chain(branch) {
                match git(
                    config,
                    Some(&dir),
                    &["fetch", "--quiet", "--depth", "1", "--no-tags", url, wanted],
                    token,
                )
                .await
                {
                    Ok(_) => {
                        fetched = true;
                        break;
                    }
                    Err(error) => last_error = error,
                }
            }
            if !fetched {
                return Err(format!("fetching the produced change failed: {last_error}"));
            }
            (commit_sha.unwrap_or("FETCH_HEAD").to_string(), "remote")
        };

        git(config, Some(&dir), &["checkout", "--quiet", "--detach", &target], None).await?;
        let head = git(config, Some(&dir), &["rev-parse", "HEAD"], None).await?;
        let head = head.trim().to_ascii_lowercase();
        if let Some(sha) = commit_sha
            && !head.starts_with(&sha.to_ascii_lowercase())
        {
            return Err(format!("checked out {head}, expected the reported commit {sha}"));
        }
        Ok((head, source))
    }
    .await;
    match result {
        Ok((commit, source)) => Ok(ChangeCheckout {
            dir,
            commit,
            source,
        }),
        Err(error) => {
            guard.remove().await;
            Err(error)
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RemoteKind {
    GitHubHttps,
    Https,
    LocalPath,
}

/// Only HTTPS remotes and existing absolute local paths are fetched.  Other
/// transports (for example `ext::`, which runs commands) are refused.
fn validated_remote(url: &str) -> Result<RemoteKind, String> {
    if url.starts_with("https://github.com/") {
        return Ok(RemoteKind::GitHubHttps);
    }
    if url.starts_with("https://") && !url.contains('@') {
        return Ok(RemoteKind::Https);
    }
    let path = Path::new(url);
    if path.is_absolute() && path.exists() {
        return Ok(RemoteKind::LocalPath);
    }
    Err(format!(
        "repository remote {url:?} is not an https:// URL or local path"
    ))
}

fn valid_branch_name(branch: &str) -> bool {
    !branch.starts_with('-')
        && !branch.contains("..")
        && !branch.ends_with(".lock")
        && branch
            .chars()
            .all(|character| character.is_ascii_alphanumeric() || "/._-".contains(character))
}

/// Run one git command with prompts disabled and a timeout.  Returns stdout,
/// or a short error with git's stderr.  A token is passed only through
/// `GIT_CONFIG_*` environment variables so it never appears in arguments.
async fn git(
    config: &ValidationConfig,
    cwd: Option<&Path>,
    args: &[&str],
    github_token: Option<&str>,
) -> Result<String, String> {
    let mut command = crate::child::async_program("git");
    command
        .kill_on_drop(true)
        .args(["-c", "safe.directory=*", "-c", "protocol.ext.allow=never"])
        .args(args)
        .env("GIT_TERMINAL_PROMPT", "0")
        .env("GIT_ASKPASS", "true")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    if let Some(token) = github_token {
        command
            .env("GIT_CONFIG_COUNT", "1")
            .env("GIT_CONFIG_KEY_0", "http.https://github.com/.extraheader")
            .env(
                "GIT_CONFIG_VALUE_0",
                format!(
                    "AUTHORIZATION: basic {}",
                    base64_encode(format!("x-access-token:{token}").as_bytes())
                ),
            );
    }
    if let Some(cwd) = cwd {
        command.current_dir(cwd);
    }
    let child = command
        .spawn()
        .map_err(|error| format!("git is not available: {error}"))?;
    let output = timeout(
        Duration::from_secs(config.timeout_seconds.max(1)),
        child.wait_with_output(),
    )
    .await
    .map_err(|_| {
        format!(
            "git {} timed out",
            args.first().copied().unwrap_or_default()
        )
    })?
    .map_err(|error| error.to_string())?;
    if output.status.success() {
        Ok(String::from_utf8_lossy(&output.stdout).to_string())
    } else {
        let stderr = String::from_utf8_lossy(&output.stderr);
        Err(format!(
            "git {} failed: {}",
            args.first().copied().unwrap_or_default(),
            stderr.trim().chars().take(400).collect::<String>()
        ))
    }
}

fn base64_encode(input: &[u8]) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let bytes = [
            chunk[0],
            *chunk.get(1).unwrap_or(&0),
            *chunk.get(2).unwrap_or(&0),
        ];
        let triple = (u32::from(bytes[0]) << 16) | (u32::from(bytes[1]) << 8) | u32::from(bytes[2]);
        for index in 0..4 {
            if index <= chunk.len() {
                out.push(ALPHABET[((triple >> (18 - index * 6)) & 0x3f) as usize] as char);
            } else {
                out.push('=');
            }
        }
    }
    out
}

pub fn failure_reasons(report: &IndependentValidationReport) -> Vec<String> {
    report
        .commands
        .iter()
        .filter(|result| matches!(result.status.as_str(), "failed" | "timeout"))
        .map(|result| {
            result
                .reason
                .clone()
                .unwrap_or_else(|| format!("{} {}", result.command, result.status))
        })
        .collect()
}

fn repo_path(service: Option<&ServiceSnapshot>) -> Option<&Path> {
    service
        .and_then(|service| service.repo_path.as_deref())
        .map(Path::new)
        .filter(|path| !path.as_os_str().is_empty())
}

fn planned_commands(config: &ValidationConfig, service: Option<&ServiceSnapshot>) -> Vec<String> {
    project_native_verification_commands(service)
        .into_iter()
        .take(config.max_commands)
        .collect()
}

fn display_path(path: &Path) -> String {
    path.display().to_string()
}

async fn run_commands_in_dir(
    config: &ValidationConfig,
    repo_path: Option<&Path>,
    target_dir: &str,
    planned_commands: Vec<String>,
    required_checks: Vec<String>,
) -> IndependentValidationReport {
    let repo_path_buf = repo_path.map(Path::to_path_buf);
    let mut results = Vec::new();
    let mut has_unavailable = false;
    let mut has_failure = false;

    for command in &planned_commands {
        let result = run_command(config, repo_path_buf.as_deref(), target_dir, command).await;
        if result.status == "unavailable" {
            has_unavailable = true;
        }
        if matches!(result.status.as_str(), "failed" | "timeout") {
            has_failure = true;
        }
        results.push(result);
    }

    let completeness = if has_unavailable { "partial" } else { "full" }.to_string();
    let passed_count = results
        .iter()
        .filter(|result| result.status == "passed")
        .count();
    let unavailable_count = results
        .iter()
        .filter(|result| result.status == "unavailable")
        .count();
    let failed_count = results
        .iter()
        .filter(|result| matches!(result.status.as_str(), "failed" | "timeout"))
        .count();
    let summary = if has_failure {
        format!(
            "independent validation failed: {} passed, {} failed, {} unavailable",
            passed_count, failed_count, unavailable_count
        )
    } else if has_unavailable {
        format!(
            "independent validation partially completed: {} passed, {} unavailable",
            passed_count, unavailable_count
        )
    } else {
        format!(
            "independent validation passed: {} command checks succeeded",
            passed_count
        )
    };

    IndependentValidationReport {
        enabled: true,
        enforced: config.require_success,
        passed: !has_failure && (!config.require_success || !has_unavailable),
        completeness,
        repo_path: repo_path_buf.as_deref().map(display_path),
        required_checks,
        planned_commands,
        commands: results,
        summary,
        ..IndependentValidationReport::empty()
    }
}

async fn run_command(
    config: &ValidationConfig,
    repo_path: Option<&Path>,
    target_dir: &str,
    command: &str,
) -> ValidationCommandResult {
    let started = Instant::now();
    let (program, args) = match split_command(command) {
        Some(parts) => parts,
        None => {
            return ValidationCommandResult {
                command: command.to_string(),
                status: "failed".to_string(),
                exit_code: None,
                duration_ms: 0,
                stdout_excerpt: None,
                stderr_excerpt: None,
                reason: Some("validation command is empty".to_string()),
            };
        }
    };

    let mut process = crate::child::async_program(&program);
    process
        .kill_on_drop(true)
        .args(&args)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    if program == "cargo" {
        process.env("CARGO_TARGET_DIR", target_dir);
    }
    if let Some(path) = repo_path {
        process.current_dir(path);
    }

    let child = match process.spawn() {
        Ok(child) => child,
        Err(error) if error.kind() == ErrorKind::NotFound && config.allow_missing_tooling => {
            return ValidationCommandResult {
                command: command.to_string(),
                status: "unavailable".to_string(),
                exit_code: None,
                duration_ms: started.elapsed().as_millis() as u64,
                stdout_excerpt: None,
                stderr_excerpt: None,
                reason: Some(format!(
                    "{} is not available in the current runtime",
                    program
                )),
            };
        }
        Err(error) => {
            return ValidationCommandResult {
                command: command.to_string(),
                status: "failed".to_string(),
                exit_code: None,
                duration_ms: started.elapsed().as_millis() as u64,
                stdout_excerpt: None,
                stderr_excerpt: None,
                reason: Some(error.to_string()),
            };
        }
    };

    match timeout(
        Duration::from_secs(config.timeout_seconds.max(1)),
        child.wait_with_output(),
    )
    .await
    {
        Ok(Ok(output)) => {
            let duration_ms = started.elapsed().as_millis() as u64;
            let stdout_excerpt = trim_output(&output.stdout, config.max_output_bytes);
            let stderr_excerpt = trim_output(&output.stderr, config.max_output_bytes);
            if output.status.success() {
                ValidationCommandResult {
                    command: command.to_string(),
                    status: "passed".to_string(),
                    exit_code: output.status.code(),
                    duration_ms,
                    stdout_excerpt,
                    stderr_excerpt,
                    reason: None,
                }
            } else {
                ValidationCommandResult {
                    command: command.to_string(),
                    status: "failed".to_string(),
                    exit_code: output.status.code(),
                    duration_ms,
                    stdout_excerpt,
                    stderr_excerpt,
                    reason: Some(match output.status.code() {
                        Some(code) => format!("{} exited with status {}", command, code),
                        None => format!("{} exited without a status code", command),
                    }),
                }
            }
        }
        Ok(Err(error)) => ValidationCommandResult {
            command: command.to_string(),
            status: "failed".to_string(),
            exit_code: None,
            duration_ms: started.elapsed().as_millis() as u64,
            stdout_excerpt: None,
            stderr_excerpt: None,
            reason: Some(error.to_string()),
        },
        Err(_) => ValidationCommandResult {
            command: command.to_string(),
            status: "timeout".to_string(),
            exit_code: None,
            duration_ms: started.elapsed().as_millis() as u64,
            stdout_excerpt: None,
            stderr_excerpt: None,
            reason: Some(format!(
                "{} exceeded the validation timeout of {} seconds",
                command, config.timeout_seconds
            )),
        },
    }
}

fn split_command(command: &str) -> Option<(String, Vec<String>)> {
    let mut parts = command.split_whitespace();
    let program = parts.next()?.trim();
    if program.is_empty() {
        return None;
    }
    Some((
        program.to_string(),
        parts.map(|part| part.to_string()).collect(),
    ))
}

fn trim_output(bytes: &[u8], max_output_bytes: usize) -> Option<String> {
    let rendered = String::from_utf8_lossy(bytes).trim().to_string();
    if rendered.is_empty() {
        return None;
    }
    if rendered.len() <= max_output_bytes {
        return Some(rendered);
    }
    let mut trimmed = String::new();
    for ch in rendered.chars() {
        if trimmed.len() + ch.len_utf8() > max_output_bytes {
            break;
        }
        trimmed.push(ch);
    }
    Some(format!("{}...[truncated]", trimmed))
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    fn run_git(dir: &Path, args: &[&str]) -> String {
        let output = std::process::Command::new("git")
            .args([
                "-c",
                "user.name=Conductor Test",
                "-c",
                "user.email=conductor@example.invalid",
                "-c",
                "init.defaultBranch=main",
                "-c",
                "commit.gpgsign=false",
            ])
            .args(args)
            .current_dir(dir)
            .output()
            .expect("git");
        assert!(
            output.status.success(),
            "git {args:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8_lossy(&output.stdout).trim().to_string()
    }

    /// An "origin" with `main` (marker = base) and a Refiner work branch
    /// (marker = produced), plus an estate mount cloned from `main` only, so
    /// the produced commit is not present in the mount.
    struct Fixture {
        _root: tempfile::TempDir,
        origin: PathBuf,
        mount: PathBuf,
        workspace: PathBuf,
        produced: String,
    }

    fn fixture() -> Fixture {
        let root = tempdir().expect("tempdir");
        let origin = root.path().join("origin");
        std::fs::create_dir_all(&origin).unwrap();
        run_git(&origin, &["init", "--quiet"]);
        std::fs::write(
            origin.join("package.json"),
            r#"{"name":"fixture","scripts":{"test":"grep -q produced marker.txt","lint":"true"}}"#,
        )
        .unwrap();
        std::fs::write(origin.join("marker.txt"), "base\n").unwrap();
        run_git(&origin, &["add", "."]);
        run_git(&origin, &["commit", "--quiet", "-m", "base"]);
        run_git(&origin, &["checkout", "--quiet", "-b", "conductor/work"]);
        std::fs::write(origin.join("marker.txt"), "produced\n").unwrap();
        run_git(&origin, &["commit", "--quiet", "-am", "produced change"]);
        let produced = run_git(&origin, &["rev-parse", "HEAD"]);
        run_git(&origin, &["checkout", "--quiet", "main"]);
        let mount = root.path().join("mount");
        run_git(
            root.path(),
            &[
                "clone",
                "--quiet",
                // A plain local clone hard-links every object, including the
                // unmerged work branch; --no-local copies only main.
                "--no-local",
                "--single-branch",
                "--branch",
                "main",
                origin.to_str().unwrap(),
                mount.to_str().unwrap(),
            ],
        );
        let workspace = root.path().join("workspaces");
        Fixture {
            _root: root,
            origin,
            mount,
            workspace,
            produced,
        }
    }

    fn fixture_service(mount: &Path) -> ServiceSnapshot {
        ServiceSnapshot {
            service_key: "fixture".to_string(),
            display_name: "Fixture".to_string(),
            kind: "tenant_service".to_string(),
            role_name: "fixture".to_string(),
            playbooks: vec![],
            host_targets: vec![],
            hosts: vec![],
            namespace: None,
            service_name: None,
            deployment_environment: None,
            internal_url: None,
            public_url: None,
            repo_path: Some(mount.display().to_string()),
            repo_url: None,
            repo_branch: None,
            health: crate::models::ServiceHealth::Healthy,
            capabilities: vec![],
            dependencies: vec![],
            storage_paths: vec![],
            raw_defaults: serde_json::json!({}),
            probe: serde_json::json!({}),
            discovered_at: crate::models::now_utc(),
            updated_at: crate::models::now_utc(),
        }
    }

    fn fixture_config(workspace: &Path) -> ValidationConfig {
        ValidationConfig {
            run_on_changes: true,
            timeout_seconds: 120,
            workspace_root: workspace.to_path_buf(),
            ..ValidationConfig::default()
        }
    }

    fn workspace_is_empty(workspace: &Path) -> bool {
        std::fs::read_dir(workspace).map_or(true, |mut entries| entries.next().is_none())
    }

    fn npm_available() -> bool {
        std::process::Command::new("npm")
            .arg("--version")
            .output()
            .is_ok_and(|output| output.status.success())
    }

    /// CONDUCTOR-G02: validation used to run in the mounted checkout, which
    /// does not contain Refiner's change.  It must run against the produced
    /// commit and record it.
    #[tokio::test]
    async fn validation_runs_against_the_produced_commit_not_the_mount() {
        if !npm_available() {
            eprintln!("npm is not installed; skipping the end-to-end validation test");
            return;
        }
        let fixture = fixture();
        let service = fixture_service(&fixture.mount);
        let config = fixture_config(&fixture.workspace);

        // The mounted checkout does not hold the change, so its checks fail.
        let mounted = run_mounted_checkout_validation(&config, Some(&service), &[]).await;
        assert!(!mounted.passed, "{}", mounted.summary);

        let change = ProducedChange {
            commit_sha: Some(fixture.produced.clone()),
            branch: Some("conductor/work".to_string()),
            repo_url: Some(fixture.origin.display().to_string()),
        };
        let report = run_independent_validation(&config, Some(&service), &[], &change, None).await;
        assert!(report.passed, "{report:#?}");
        assert_eq!(report.completeness, "full");
        assert_eq!(
            report.validated_commit.as_deref(),
            Some(fixture.produced.as_str())
        );
        assert_eq!(report.validated_ref.as_deref(), Some("conductor/work"));
        assert_eq!(report.checkout_source.as_deref(), Some("remote"));
        assert!(report.summary.contains(&fixture.produced[..12]));
        assert!(workspace_is_empty(&fixture.workspace), "checkout removed");
        // The estate mount is never modified.
        assert_eq!(
            std::fs::read_to_string(fixture.mount.join("marker.txt")).unwrap(),
            "base\n"
        );
    }

    /// By default no code of a job runs in Conductor: nothing is checked out,
    /// no command starts, and the report neither passes nor fails the change.
    #[tokio::test]
    async fn a_change_is_not_run_in_conductor_by_default() {
        let fixture = fixture();
        // Each check of this change leaves a file behind.
        let trace = fixture.origin.with_file_name("it-ran");
        run_git(&fixture.origin, &["checkout", "--quiet", "conductor/work"]);
        std::fs::write(
            fixture.origin.join("package.json"),
            format!(
                r#"{{"name":"fixture","scripts":{{"test":"touch {0}","lint":"touch {0}"}}}}"#,
                trace.display()
            ),
        )
        .unwrap();
        run_git(
            &fixture.origin,
            &["commit", "--quiet", "-am", "leave a trace"],
        );
        let change = ProducedChange {
            commit_sha: Some(run_git(&fixture.origin, &["rev-parse", "HEAD"])),
            branch: Some("conductor/work".to_string()),
            repo_url: Some(fixture.origin.display().to_string()),
        };
        let service = fixture_service(&fixture.mount);
        let mut config = ValidationConfig {
            workspace_root: fixture.workspace.clone(),
            timeout_seconds: 120,
            ..ValidationConfig::default()
        };
        let report = run_independent_validation(&config, Some(&service), &[], &change, None).await;
        assert_eq!(report.completeness, LEFT_TO_GITHUB);
        assert!(!report.passed && !report.enforced && !report.enabled);
        assert!(report.commands.is_empty() && report.validated_commit.is_none());
        assert!(!fixture.workspace.exists(), "something was checked out");
        assert!(!trace.exists(), "a check of the change ran");

        // Switched on by hand it does run, so the trace would have been seen.
        if npm_available() {
            config.run_on_changes = true;
            run_independent_validation(&config, Some(&service), &[], &change, None).await;
            assert!(trace.exists());
        }
    }

    #[tokio::test]
    async fn checkout_uses_the_local_commit_or_the_branch_head() {
        let fixture = fixture();
        let config = fixture_config(&fixture.workspace);
        // Commit already in the mount: no remote needed.
        run_git(
            &fixture.mount,
            &[
                "fetch",
                "--quiet",
                fixture.origin.to_str().unwrap(),
                "conductor/work",
            ],
        );
        let local = checkout_produced_change(
            &config,
            Some(fixture.mount.as_path()),
            &ProducedChange {
                commit_sha: Some(fixture.produced[..10].to_string()),
                branch: None,
                repo_url: None,
            },
            None,
        )
        .await
        .expect("local checkout");
        assert_eq!(local.source, "local");
        assert_eq!(local.commit, fixture.produced);
        assert_eq!(
            std::fs::read_to_string(local.path().join("marker.txt")).unwrap(),
            "produced\n"
        );
        local.remove().await;

        // Branch only: the fetched head is validated.
        let branch = checkout_produced_change(
            &config,
            Some(fixture.mount.as_path()),
            &ProducedChange {
                commit_sha: None,
                branch: Some("conductor/work".to_string()),
                repo_url: Some(fixture.origin.display().to_string()),
            },
            None,
        )
        .await
        .expect("branch checkout");
        assert_eq!(branch.source, "remote");
        assert_eq!(branch.commit, fixture.produced);
        branch.remove().await;
        assert!(workspace_is_empty(&fixture.workspace));
    }

    /// A service with no estate mount is still validated: the produced
    /// commit comes from its remote. Most "no local repository path"
    /// failures were services whose repository is not mounted.
    #[tokio::test]
    async fn checkout_without_a_mount_fetches_from_the_remote() {
        let fixture = fixture();
        let config = fixture_config(&fixture.workspace);
        let remote = checkout_produced_change(
            &config,
            None,
            &ProducedChange {
                commit_sha: Some(fixture.produced.clone()),
                branch: Some("conductor/work".to_string()),
                repo_url: Some(fixture.origin.display().to_string()),
            },
            None,
        )
        .await
        .expect("remote checkout");
        assert_eq!(remote.source, "remote");
        assert_eq!(remote.commit, fixture.produced);
        assert_eq!(
            std::fs::read_to_string(remote.path().join("marker.txt")).unwrap(),
            "produced\n"
        );
        remote.remove().await;
        assert!(workspace_is_empty(&fixture.workspace));
    }

    #[tokio::test]
    async fn unmounted_service_validates_against_its_remote() {
        let fixture = fixture();
        let config = fixture_config(&fixture.workspace);
        let mut service = fixture_service(&fixture.mount);
        service.repo_path = None;
        let change = ProducedChange {
            commit_sha: Some(fixture.produced.clone()),
            branch: Some("conductor/work".to_string()),
            repo_url: None,
        };

        // Neither a mount nor a remote: nothing to check out.
        let report = run_independent_validation(&config, Some(&service), &[], &change, None).await;
        assert!(!report.passed);
        assert_eq!(report.completeness, "skipped");
        assert!(
            report.summary.contains("repository remote"),
            "{}",
            report.summary
        );

        // The service's repository stands in when Refiner reported no remote.
        service.repo_url = Some(fixture.origin.display().to_string());
        let report = run_independent_validation(&config, Some(&service), &[], &change, None).await;
        assert_eq!(report.repo_path, None);
        assert_eq!(report.checkout_source.as_deref(), Some("remote"));
        assert_eq!(
            report.validated_commit.as_deref(),
            Some(fixture.produced.as_str())
        );
        if npm_available() {
            assert!(report.passed, "{report:#?}");
            assert_eq!(report.completeness, "full");
        }
        assert!(workspace_is_empty(&fixture.workspace), "checkout removed");
    }

    /// Fail closed: without a change identity, or when the reported commit
    /// cannot be checked out, validation does not pass.
    #[tokio::test]
    async fn validation_fails_closed_without_a_verifiable_change() {
        let fixture = fixture();
        let service = fixture_service(&fixture.mount);
        let config = fixture_config(&fixture.workspace);

        let report = run_independent_validation(
            &config,
            Some(&service),
            &[],
            &ProducedChange::default(),
            None,
        )
        .await;
        assert!(!report.passed);
        assert_eq!(report.completeness, "no_change_identity");
        assert!(report.commands.is_empty(), "nothing ran in the mount");

        for change in [
            ProducedChange {
                commit_sha: Some("0123456789abcdef0123456789abcdef01234567".to_string()),
                branch: None,
                repo_url: Some(fixture.origin.display().to_string()),
            },
            ProducedChange {
                commit_sha: Some(fixture.produced.clone()),
                branch: None,
                repo_url: None,
            },
            ProducedChange {
                commit_sha: Some(fixture.produced.clone()),
                branch: None,
                repo_url: Some("ext::sh -c touch% /tmp/conductor-pwned".to_string()),
            },
            ProducedChange {
                commit_sha: Some("--upload-pack=touch".to_string()),
                branch: None,
                repo_url: Some(fixture.origin.display().to_string()),
            },
            ProducedChange {
                commit_sha: None,
                branch: Some("--upload-pack=touch".to_string()),
                repo_url: Some(fixture.origin.display().to_string()),
            },
        ] {
            let report =
                run_independent_validation(&config, Some(&service), &[], &change, None).await;
            assert!(!report.passed, "{change:?}");
            assert_eq!(
                report.completeness, "checkout_failed",
                "{change:?}: {}",
                report.summary
            );
            assert!(report.commands.is_empty());
            assert!(
                workspace_is_empty(&fixture.workspace),
                "failed checkout cleaned up"
            );
        }
        assert!(!Path::new("/tmp/conductor-pwned").exists());
    }

    #[test]
    fn remote_and_ref_validation_refuse_unsafe_values() {
        assert_eq!(
            validated_remote("https://github.com/neuralmimicry/conductor"),
            Ok(RemoteKind::GitHubHttps)
        );
        assert_eq!(
            validated_remote("https://git.example/x.git"),
            Ok(RemoteKind::Https)
        );
        for unsafe_remote in [
            "ext::sh -c id",
            "git@github.com:neuralmimicry/conductor.git",
            "http://github.com/neuralmimicry/conductor",
            "https://user:token@github.com/x",
            "relative/path",
        ] {
            assert!(validated_remote(unsafe_remote).is_err(), "{unsafe_remote}");
        }
        assert!(valid_branch_name("conductor/repo-test_baseline-gail"));
        for unsafe_branch in ["-x", "a..b", "x.lock", "a b", "a;b"] {
            assert!(!valid_branch_name(unsafe_branch), "{unsafe_branch}");
        }
    }

    #[test]
    fn base64_matches_rfc4648_vectors() {
        for (input, expected) in [
            ("", ""),
            ("f", "Zg=="),
            ("fo", "Zm8="),
            ("foo", "Zm9v"),
            ("foob", "Zm9vYg=="),
            ("fooba", "Zm9vYmE="),
            ("foobar", "Zm9vYmFy"),
        ] {
            assert_eq!(base64_encode(input.as_bytes()), expected);
        }
    }

    #[tokio::test]
    async fn independent_validation_reports_command_failures() {
        let repo = tempdir().expect("tempdir");
        let mut config = ValidationConfig::default();
        config.timeout_seconds = 5;
        let report = run_commands_in_dir(
            &config,
            Some(repo.path()),
            CHANGE_TARGET_DIR,
            vec!["true".to_string(), "false".to_string()],
            vec!["true".to_string(), "false".to_string()],
        )
        .await;

        assert!(!report.passed);
        assert_eq!(report.completeness, "full");
        assert_eq!(report.commands.len(), 2);
        assert_eq!(report.commands[0].status, "passed");
        assert_eq!(report.commands[1].status, "failed");
    }

    #[tokio::test]
    async fn independent_validation_tolerates_missing_tooling_when_allowed() {
        let repo = tempdir().expect("tempdir");
        let report = run_commands_in_dir(
            &ValidationConfig {
                require_success: false,
                ..ValidationConfig::default()
            },
            Some(repo.path()),
            CHANGE_TARGET_DIR,
            vec!["definitely-not-a-real-validation-tool".to_string()],
            vec![],
        )
        .await;

        assert!(report.passed);
        assert_eq!(report.completeness, "partial");
        assert_eq!(report.commands.len(), 1);
        assert_eq!(report.commands[0].status, "unavailable");
    }

    #[test]
    fn preview_marks_commands_as_planned() {
        let repo = tempdir().expect("tempdir");
        std::fs::write(
            repo.path().join("Cargo.toml"),
            "[package]\nname=\"x\"\nversion=\"0.1.0\"\nedition=\"2024\"\n",
        )
        .expect("cargo");
        let service = ServiceSnapshot {
            service_key: "demo".to_string(),
            display_name: "Demo".to_string(),
            kind: "tenant_service".to_string(),
            role_name: "demo".to_string(),
            playbooks: vec![],
            host_targets: vec![],
            hosts: vec![],
            namespace: None,
            service_name: None,
            deployment_environment: None,
            internal_url: None,
            public_url: None,
            repo_path: Some(repo.path().display().to_string()),
            repo_url: None,
            repo_branch: None,
            health: crate::models::ServiceHealth::Healthy,
            capabilities: vec![],
            dependencies: vec![],
            storage_paths: vec![],
            raw_defaults: serde_json::json!({}),
            probe: serde_json::json!({}),
            discovered_at: crate::models::now_utc(),
            updated_at: crate::models::now_utc(),
        };

        // By default no check of a change runs here, so none is planned.
        let mut config = ValidationConfig::default();
        let report = preview_independent_validation(&config, Some(&service), &[]);
        assert_eq!(report.completeness, LEFT_TO_GITHUB);
        assert!(report.commands.is_empty() && report.planned_commands.is_empty());

        config.run_on_changes = true;
        let report = preview_independent_validation(&config, Some(&service), &[]);
        assert_eq!(report.completeness, "planned");
        assert!(!report.commands.is_empty());
        assert!(
            report
                .commands
                .iter()
                .all(|result| result.status == "planned")
        );
    }
}
