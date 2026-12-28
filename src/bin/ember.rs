//! The `ember` command.

use std::ffi::OsString;
use std::io::{self, Write};
use std::os::unix::ffi::OsStrExt;
use std::path::PathBuf;
use std::process::ExitCode;

use clap::{Parser, Subcommand};
use emberkv::Store;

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
            ExitCode::from(2)
        }
    }
}

/// Returns whether the key, if the command takes one, was found.
fn run(cli: Cli) -> emberkv::Result<bool> {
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
    }
    Ok(true)
}
