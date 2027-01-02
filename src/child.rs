//! Programs that Conductor starts.
//!
//! Conductor's own environment holds the settings of every integration.  A
//! program it starts gets only the variables it needs to run at all
//! ([`PASSED_ON`]), and nothing else unless the caller names it.  Start every
//! program through [`program`] or [`async_program`].

use std::{
    ffi::{OsStr, OsString},
    process::Command,
};

/// The variables of Conductor's environment that a program it starts gets:
/// where programs and their files are, the language, the time zone, the
/// certificates, and where the Rust tools live.
pub const PASSED_ON: [&str; 15] = [
    "PATH",
    "HOME",
    "USER",
    "LOGNAME",
    "LANG",
    "LC_ALL",
    "LC_CTYPE",
    "TZ",
    "TMPDIR",
    "SSL_CERT_FILE",
    "SSL_CERT_DIR",
    "CARGO_HOME",
    "RUSTUP_HOME",
    "CARGO_BUILD_JOBS",
    "CARGO_INCREMENTAL",
];

/// A program with the variables in [`PASSED_ON`] and no others.
pub fn program(name: impl AsRef<OsStr>) -> Command {
    let mut command = Command::new(name);
    command
        .env_clear()
        .envs(passed_on(|name| std::env::var_os(name)));
    command
}

/// [`program`] for code that waits without blocking.
pub fn async_program(name: impl AsRef<OsStr>) -> tokio::process::Command {
    program(name).into()
}

fn passed_on(value: impl Fn(&str) -> Option<OsString>) -> Vec<(&'static str, OsString)> {
    PASSED_ON
        .into_iter()
        .filter_map(|name| value(name).map(|value| (name, value)))
        .collect()
}

/// From now on other programs of the same user cannot read this process's
/// environment or memory (`/proc/<pid>/environ`, `/proc/<pid>/mem`), and it
/// leaves no core dump.  Programs it starts are not affected.
#[cfg(target_os = "linux")]
pub fn hide_this_process() -> std::io::Result<()> {
    // SAFETY: this option takes one number and touches no memory of ours.
    if unsafe { libc::prctl(libc::PR_SET_DUMPABLE, 0, 0, 0, 0) } == 0 {
        Ok(())
    } else {
        Err(std::io::Error::last_os_error())
    }
}

#[cfg(not(target_os = "linux"))]
pub fn hide_this_process() -> std::io::Result<()> {
    Ok(())
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;
    use std::{
        collections::BTreeMap,
        io::{BufRead, BufReader, Write},
        path::Path,
        process::{Child, Stdio},
    };

    /// Settings as Conductor's own environment holds them.  Made up.
    const PLANTED: [(&str, &str); 8] = [
        (
            "CONDUCTOR_DATABASE_URL",
            "postgres://u:planted@db.example.invalid/c",
        ),
        ("CONDUCTOR_ADMIN_TOKEN", "planted-admin"),
        ("GITHUB_TOKEN", "planted-github"),
        ("GAIL_BEARER_TOKEN", "planted-gail"),
        ("REFINER_PASSWORD", "planted-refiner"),
        ("SOME_CLIENT_SECRET", "planted-client"),
        ("SOME_API_KEY", "planted-key"),
        ("SOMETHING_NEW", "planted-new"),
    ];

    /// Starts this test program again with the planted settings, to do `role`.
    fn start_as(role: &str) -> Child {
        Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "child::tests::role", "--nocapture"])
            .env("CONDUCTOR_TEST_ROLE", role)
            .envs(PLANTED)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .expect("start the test program")
    }

    /// Not a test of its own: what the started copy does.
    #[test]
    fn role() {
        let role = std::env::var("CONDUCTOR_TEST_ROLE").unwrap_or_default();
        match role.as_str() {
            "start_programs" => {
                for (kind, output) in [
                    ("std", program("/usr/bin/env").output()),
                    (
                        "tokio",
                        tokio::runtime::Runtime::new()
                            .unwrap()
                            .block_on(async { async_program("/usr/bin/env").output().await }),
                    ),
                ] {
                    for line in String::from_utf8(output.expect("env").stdout)
                        .unwrap()
                        .lines()
                    {
                        println!("SEEN {kind} {line}");
                    }
                }
            }
            "stay" | "hide_and_stay" => {
                if role == "hide_and_stay" {
                    hide_this_process().expect("hide");
                }
                println!("READY");
                std::io::stdout().flush().unwrap();
                // Until the other side has looked.
                let _ = std::io::stdin().read_line(&mut String::new());
            }
            _ => {}
        }
    }

    #[test]
    fn a_started_program_sees_only_what_it_needs() {
        let output = start_as("start_programs").wait_with_output().unwrap();
        assert!(output.status.success());
        let output = String::from_utf8(output.stdout).unwrap();
        for kind in ["std", "tokio"] {
            let seen = output
                .lines()
                .filter_map(|line| line.split_once(&format!("SEEN {kind} ")))
                .map(|(_, variable)| variable.split_once('=').unwrap_or((variable, "")))
                .collect::<BTreeMap<_, _>>();
            assert!(seen.contains_key("PATH"), "{kind} saw {seen:?}");
            for (name, value) in &seen {
                assert!(PASSED_ON.contains(name), "{kind} saw {name}");
                let lowered = name.to_ascii_lowercase();
                for word in ["token", "password", "passwd", "secret", "key", "credential"] {
                    assert!(!lowered.contains(word), "{kind} saw {name}");
                }
                assert!(
                    !value.contains("://") && !value.contains("planted"),
                    "{kind} saw an address or a planted value in {name}"
                );
            }
        }
    }

    /// Every program is started through this module.  The places listed here
    /// are tests, which start their own.
    #[test]
    fn no_program_is_started_past_this_module() {
        fn count(folder: &Path, found: &mut BTreeMap<String, usize>) {
            for entry in std::fs::read_dir(folder).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    count(&path, found);
                } else if path.extension().is_some_and(|extension| extension == "rs") {
                    let places = std::fs::read_to_string(&path)
                        .unwrap()
                        .matches(concat!("Command", "::new("))
                        .count();
                    if places > 0 {
                        let source = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
                        let name = path.strip_prefix(source).unwrap().display().to_string();
                        found.insert(name, places);
                    }
                }
            }
        }
        let mut found = BTreeMap::new();
        count(
            &Path::new(env!("CARGO_MANIFEST_DIR")).join("src"),
            &mut found,
        );
        let expected = [("child.rs", 2), ("main.rs", 1), ("validation.rs", 2)];
        assert_eq!(
            found,
            expected
                .map(|(name, places)| (name.to_string(), places))
                .into()
        );
    }

    #[test]
    fn a_hidden_process_keeps_its_environment_to_itself() {
        // Root may read everything; the rule is about programs of one user.
        let root = unsafe { libc::geteuid() } == 0;
        for (role, hidden) in [("stay", false), ("hide_and_stay", true)] {
            let mut child = start_as(role);
            let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
            assert!(
                lines.any(|line| line.unwrap().contains("READY")),
                "{role} ended early"
            );
            let environment = std::fs::read(format!("/proc/{}/environ", child.id()));
            let memory = std::fs::File::open(format!("/proc/{}/mem", child.id()));
            child.stdin.take().unwrap().write_all(b"\n").unwrap();
            child.wait().unwrap();
            if hidden && !root {
                assert!(environment.is_err(), "the environment can be read");
                assert!(memory.is_err(), "the memory can be read");
            } else if !hidden {
                // Without this the other half would prove nothing.
                let environment = environment.expect("readable while it is not hidden");
                assert!(String::from_utf8_lossy(&environment).contains("planted-admin"));
            }
        }
    }
}
