//! Runs the real `ember` binary.

use std::path::Path;
use std::process::{Command, Output};

use tempfile::tempdir;

fn ember(dir: &Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_ember"))
        .arg("--dir")
        .arg(dir)
        .args(args)
        .output()
        .unwrap()
}

fn stdout(output: &Output) -> String {
    String::from_utf8(output.stdout.clone()).unwrap()
}

fn stderr(output: &Output) -> String {
    String::from_utf8(output.stderr.clone()).unwrap()
}

#[test]
fn set_get_and_delete_work_across_processes() {
    let dir = tempdir().unwrap();
    assert!(ember(dir.path(), &["set", "lang", "rust"]).status.success());

    let got = ember(dir.path(), &["get", "lang"]);
    assert!(got.status.success());
    assert_eq!(stdout(&got), "rust\n");

    assert!(ember(dir.path(), &["delete", "lang"]).status.success());
    assert_eq!(ember(dir.path(), &["get", "lang"]).status.code(), Some(1));
}

/// Scripts need to tell "not there" (1) apart from "something broke" (2).
#[test]
fn a_missing_key_exits_with_1_and_prints_nothing_to_stdout() {
    let dir = tempdir().unwrap();
    for command in ["get", "delete"] {
        let output = ember(dir.path(), &[command, "nope"]);
        assert_eq!(output.status.code(), Some(1), "{command}");
        assert_eq!(stdout(&output), "");
        assert_eq!(stderr(&output), "key not found\n");
    }
}

#[test]
fn errors_exit_with_2_and_explain_themselves() {
    let dir = tempdir().unwrap();
    let output = ember(dir.path(), &["set", "", "v"]);
    assert_eq!(output.status.code(), Some(2));
    assert_eq!(stderr(&output), "error: key must not be empty\n");
}

#[test]
fn values_may_start_with_a_dash() {
    let dir = tempdir().unwrap();
    assert!(ember(dir.path(), &["set", "n", "-5"]).status.success());
    assert_eq!(stdout(&ember(dir.path(), &["get", "n"])), "-5\n");
}

#[test]
fn stats_describe_the_store() {
    let dir = tempdir().unwrap();
    ember(dir.path(), &["set", "a", "1"]);
    let output = stdout(&ember(dir.path(), &["stats"]));
    assert!(output.contains("keys          1\n"), "{output}");
    assert!(output.contains("segments      1\n"), "{output}");
}

#[test]
fn compact_shrinks_the_log() {
    let dir = tempdir().unwrap();
    let big = "x".repeat(10_000);
    for _ in 0..3 {
        ember(dir.path(), &["set", "k", &big]);
    }
    let output = ember(dir.path(), &["compact"]);
    assert!(output.status.success());
    assert!(stdout(&output).starts_with("compacted 30"), "{output:?}");
    assert_eq!(
        stdout(&ember(dir.path(), &["get", "k"])),
        format!("{big}\n")
    );
}

#[test]
fn a_corrupt_store_points_to_repair_which_fixes_it() {
    let dir = tempdir().unwrap();
    for key in ["a", "b", "c"] {
        ember(dir.path(), &["set", key, "value"]);
    }
    let log = dir.path().join("0000000001.log");
    let mut bytes = std::fs::read(&log).unwrap();
    bytes[34] ^= 1; // inside the first record
    std::fs::write(&log, bytes).unwrap();

    let broken = ember(dir.path(), &["get", "c"]);
    assert_eq!(broken.status.code(), Some(2));
    assert!(stderr(&broken).contains("ember repair"), "{broken:?}");

    let repaired = ember(dir.path(), &["repair"]);
    assert!(
        stdout(&repaired).contains("dropped 19 damaged bytes"),
        "{repaired:?}"
    );
    assert_eq!(stdout(&ember(dir.path(), &["get", "c"])), "value\n");
}

/// Starts `ember serve` and returns it with the address it listens on.
fn serve(dir: &Path) -> (std::process::Child, String) {
    use std::io::{BufRead, BufReader};
    let mut server = Command::new(env!("CARGO_BIN_EXE_ember"))
        .args(["serve", "--addr", "127.0.0.1:0", "--sync", "50ms", "--dir"])
        .arg(dir)
        .stdout(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let mut line = String::new();
    let stdout = server.stdout.take().unwrap();
    BufReader::new(stdout).read_line(&mut line).unwrap();
    let addr = line.trim().strip_prefix("listening on ").expect(&line);
    (server, addr.to_string())
}

#[test]
fn commands_can_be_sent_to_a_running_server() {
    let dir = tempdir().unwrap();
    let (mut server, addr) = serve(dir.path());
    let remote = |args: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_ember"))
            .args(["--connect", &addr])
            .args(args)
            .output()
            .unwrap()
    };
    assert!(remote(&["set", "k", "v"]).status.success());
    assert_eq!(stdout(&remote(&["get", "k"])), "v\n");
    assert!(stdout(&remote(&["stats"])).contains("keys          1\n"));
    assert!(remote(&["compact"]).status.success());
    assert!(remote(&["delete", "k"]).status.success());
    assert_eq!(remote(&["get", "k"]).status.code(), Some(1));
    assert_eq!(remote(&["set", "", "v"]).status.code(), Some(2));

    // Meanwhile, the directory belongs to the server.
    let local = ember(dir.path(), &["get", "k"]);
    assert_eq!(local.status.code(), Some(2));
    assert!(stderr(&local).contains("--connect"), "{local:?}");

    // SIGTERM is how service managers ask for a clean exit.
    let pid = server.id().to_string();
    assert!(Command::new("kill").arg(pid).status().unwrap().success());
    assert!(server.wait().unwrap().success());
}

#[test]
fn an_invalid_sync_policy_is_explained() {
    let dir = tempdir().unwrap();
    let output = ember(dir.path(), &["serve", "--sync", "sometimes"]);
    assert_eq!(output.status.code(), Some(2));
    assert!(
        stderr(&output).contains("always, never, or an interval"),
        "{output:?}"
    );
}
