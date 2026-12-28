//! The `ember` command.

use std::ffi::OsString;
use std::io::{self, Write};
use std::os::unix::ffi::OsStrExt;
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use clap::{Parser, Subcommand};
use emberkv::{Error, Store};

/// A small persistent key-value store.
#[derive(Parser)]
#[command(version, arg_required_else_help = true)]
struct Cli {
    /// Directory that holds the data.
    #[arg(long, global = true, env = "EMBER_DIR", default_value = "ember-data")]
    dir: PathBuf,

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
            if let Error::Corrupt { .. } = error {
                eprintln!("hint: `ember repair` rescues what is still intact");
            }
            ExitCode::from(2)
        }
    }
}

/// Returns whether the key, if the command takes one, was found.
fn run(cli: Cli) -> emberkv::Result<bool> {
    if let Command::Repair = cli.command {
        repair(&cli.dir)?;
        return Ok(true);
    }
    let store = Store::open(&cli.dir)?;
    match cli.command {
        Command::Get { key } => {
            let Some(mut value) = store.get(key.as_bytes())? else {
                return Ok(false);
            };
            value.push(b'\n');
            io::stdout().write_all(&value)?;
        }
        Command::Set { key, value } => store.set(key.as_bytes(), value.as_bytes())?,
        Command::Delete { key } => return store.delete(key.as_bytes()),
        Command::Stats => {
            let stats = store.stats();
            println!("keys          {}", stats.keys);
            println!("segments      {}", stats.segments);
            println!("live bytes    {}", stats.live_bytes);
            println!("total bytes   {}", stats.total_bytes);
        }
        Command::Compact => {
            let before = store.stats().total_bytes;
            store.compact()?;
            println!("compacted {before} bytes to {}", store.stats().total_bytes);
        }
        Command::Repair => unreachable!("handled above"),
    }
    Ok(true)
}

fn repair(dir: &Path) -> emberkv::Result<()> {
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
