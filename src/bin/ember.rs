//! The `ember` command.

use std::error::Error;
use std::ffi::OsString;
use std::io::{self, Write};
use std::os::unix::ffi::OsStrExt;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::time::Duration;

use clap::{Parser, Subcommand};
use emberkv::client::Client;
use emberkv::{Options, Store, SyncPolicy, server};
use tokio::net::TcpListener;
use tokio::signal::unix::{SignalKind, signal};

type Result<T> = std::result::Result<T, Box<dyn Error>>;

/// A small persistent key-value store.
#[derive(Parser)]
#[command(version, arg_required_else_help = true)]
struct Cli {
    /// Directory that holds the data.
    #[arg(long, global = true, env = "EMBER_DIR", default_value = "ember-data")]
    dir: PathBuf,

    /// Talk to a running server instead of opening the directory.
    #[arg(long, global = true, value_name = "ADDR")]
    connect: Option<String>,

    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Print the value of a key.
    Get {
        #[arg(allow_hyphen_values = true)]
        key: OsString,
    },
    /// Store a value under a key, replacing any previous one.
    Set {
        #[arg(allow_hyphen_values = true)]
        key: OsString,
        #[arg(allow_hyphen_values = true)]
        value: OsString,
    },
    /// Remove a key.
    Delete {
        #[arg(allow_hyphen_values = true)]
        key: OsString,
    },
    /// Show how much is stored and how much of it is garbage.
    Stats,
    /// Rewrite the log without overwritten and deleted data.
    Compact,
    /// Rescue the intact records of a store that is corrupt.
    ///
    /// Damaged files are backed up first. If the latest version of a key was
    /// damaged, its previous version comes back.
    Repair,
    /// Serve the store over TCP, using the Redis protocol.
    ///
    /// There is no authentication: only listen on addresses you trust.
    Serve {
        #[arg(long, default_value = "127.0.0.1:6379")]
        addr: String,
        /// When to fsync: "always" (before confirming a write), "never", or an
        /// interval such as "100ms" or "1s".
        #[arg(long, default_value = "always", value_parser = parse_sync_policy)]
        sync: SyncPolicy,
        #[arg(long, default_value_t = server::DEFAULT_MAX_CONNECTIONS)]
        max_connections: usize,
    },
}

/// What the everyday commands need, whether the data is here or on a server.
trait Kv {
    fn get(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>>;
    fn set(&mut self, key: &[u8], value: &[u8]) -> Result<()>;
    fn delete(&mut self, key: &[u8]) -> Result<bool>;
    fn compact(&mut self) -> Result<()>;
    /// Statistics as `name:value` lines.
    fn stats(&mut self) -> Result<String>;
}

impl Kv for Store {
    fn get(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        Ok(Store::get(self, key)?)
    }
    fn set(&mut self, key: &[u8], value: &[u8]) -> Result<()> {
        Ok(Store::set(self, key, value)?)
    }
    fn delete(&mut self, key: &[u8]) -> Result<bool> {
        Ok(Store::delete(self, key)?)
    }
    fn compact(&mut self) -> Result<()> {
        Ok(Store::compact(self)?)
    }
    fn stats(&mut self) -> Result<String> {
        Ok(Store::stats(self).to_string())
    }
}

impl Kv for Client {
    fn get(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        Ok(Client::get(self, key)?)
    }
    fn set(&mut self, key: &[u8], value: &[u8]) -> Result<()> {
        Ok(Client::set(self, key, value)?)
    }
    fn delete(&mut self, key: &[u8]) -> Result<bool> {
        Ok(Client::delete(self, key)?)
    }
    fn compact(&mut self) -> Result<()> {
        Ok(Client::compact(self)?)
    }
    fn stats(&mut self) -> Result<String> {
        Ok(Client::info(self)?)
    }
}

/// Exit codes: 0 for success, 1 for "key not found", 2 for errors.
fn main() -> ExitCode {
    match run(Cli::parse()) {
        Ok(true) => ExitCode::SUCCESS,
        Ok(false) => {
            eprintln!("key not found");
            ExitCode::from(1)
        }
        Err(error) => {
            eprintln!("error: {error}");
            match error.downcast_ref() {
                Some(emberkv::Error::Corrupt { .. }) => {
                    eprintln!("hint: `ember repair` rescues what is still intact");
                }
                Some(emberkv::Error::Locked { .. }) => {
                    eprintln!("hint: use `--connect ADDR` to go through a running server");
                }
                _ => {}
            }
            ExitCode::from(2)
        }
    }
}

/// Returns whether the key, if the command takes one, was found.
fn run(cli: Cli) -> Result<bool> {
    let mut kv: Box<dyn Kv> = match (&cli.command, &cli.connect) {
        (Command::Repair | Command::Serve { .. }, Some(_)) => {
            return Err("this command works on a directory, not on a server".into());
        }
        (Command::Repair, None) => return repair(&cli.dir).map(|()| true),
        #[rustfmt::skip]
        (Command::Serve { addr, sync, max_connections }, None) => {
            return serve(&cli.dir, addr, *sync, *max_connections).map(|()| true);
        }
        (_, Some(addr)) => Box::new(Client::connect(addr)?),
        (_, None) => Box::new(Store::open(&cli.dir)?),
    };
    match cli.command {
        Command::Get { key } => {
            let Some(mut value) = kv.get(key.as_bytes())? else {
                return Ok(false);
            };
            value.push(b'\n');
            io::stdout().write_all(&value)?;
        }
        Command::Set { key, value } => kv.set(key.as_bytes(), value.as_bytes())?,
        Command::Delete { key } => return kv.delete(key.as_bytes()),
        Command::Stats => {
            for (name, value) in kv.stats()?.lines().filter_map(|line| line.split_once(':')) {
                println!("{:<13} {value}", name.replace('_', " "));
            }
        }
        Command::Compact => {
            let before = kv.stats()?;
            kv.compact()?;
            let after = kv.stats()?;
            println!(
                "compacted {} bytes to {}",
                total_bytes(&before),
                total_bytes(&after)
            );
        }
        Command::Repair | Command::Serve { .. } => unreachable!("handled above"),
    }
    Ok(true)
}

fn total_bytes(stats: &str) -> &str {
    stats
        .lines()
        .find_map(|line| line.strip_prefix("total_bytes:"))
        .unwrap_or("?")
}

fn repair(dir: &Path) -> Result<()> {
    let repairs = emberkv::repair(dir)?;
    if repairs.is_empty() {
        println!("nothing to repair");
    }
    for repair in repairs {
        println!(
            "dropped {} damaged bytes, original kept as {}",
            repair.lost_bytes,
            repair.backup.display()
        );
    }
    Ok(())
}

#[tokio::main]
async fn serve(dir: &Path, addr: &str, sync: SyncPolicy, max_connections: usize) -> Result<()> {
    let options = Options {
        sync,
        ..Options::default()
    };
    let store = Store::open_with(dir, options)?;
    let listener = TcpListener::bind(addr).await?;
    // Installed before announcing the address, so that no signal is missed.
    let mut terminate = signal(SignalKind::terminate())?;
    let mut interrupt = signal(SignalKind::interrupt())?;
    println!("listening on {}", listener.local_addr()?);

    let shutdown = async {
        tokio::select! {
            _ = terminate.recv() => {}
            _ = interrupt.recv() => {}
        }
        eprintln!("shutting down");
    };
    server::serve(listener, store, max_connections, shutdown).await?;
    Ok(())
}

fn parse_sync_policy(text: &str) -> std::result::Result<SyncPolicy, String> {
    let parse = |number: &str, unit: fn(u64) -> Duration| {
        let number = number.parse().ok().filter(|&n| n > 0)?;
        Some(SyncPolicy::Interval(unit(number)))
    };
    let policy = match text {
        "always" => Some(SyncPolicy::Always),
        "never" => Some(SyncPolicy::Never),
        _ => match (text.strip_suffix("ms"), text.strip_suffix('s')) {
            (Some(number), _) => parse(number, Duration::from_millis),
            (None, Some(number)) => parse(number, Duration::from_secs),
            (None, None) => None,
        },
    };
    policy.ok_or_else(|| "expected always, never, or an interval like 100ms".into())
}
