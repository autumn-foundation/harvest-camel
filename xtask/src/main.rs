//! `cargo xtask`: the automation entry point of harvest-camel.
//!
//! Every CI step runs through this binary, so a local run and a CI run
//! take the same path. The alias in `.cargo/config.toml` maps
//! `cargo xtask <command>` to `cargo run -p xtask -- <command>`.
//! `cargo xtask --help` lists each command from its doc comment. Do not
//! add a shell script: add a command here.

use std::path::{Path, PathBuf};
use std::process::ExitCode;

use smop::prelude::*;

/// Repository automation for harvest-camel.
#[derive(Debug, Parser)]
#[command(name = "xtask", about)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

/// The commands of `cargo xtask`.
#[derive(Debug, Clone, Copy, Subcommand)]
enum Command {
    /// Check the format of every crate.
    Fmt,
    /// Run clippy with warnings denied on each feature set: the default
    /// features, all features, and the SQLite bridge alone.
    Clippy,
    /// Run the tests and doctests on all features, then the tests of the
    /// SQLite bridge alone. The Postgres tests run only when
    /// `HARVEST_CAMEL_TEST_DATABASE_URL` is set.
    Test,
    /// Run the `order_flow` example as a user does. Needs `DATABASE_URL`
    /// or `HARVEST_CAMEL_TEST_DATABASE_URL`.
    Example,
    /// Check every target with the `rust-version` toolchain of the
    /// manifest and the locked dependencies. Needs that toolchain in
    /// rustup.
    Msrv,
    /// Run fmt, clippy and test, in that order. The pre-push gate.
    Ci,
}

/// The repository root: the parent of this crate's manifest directory.
fn repo_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .map_or_else(|| PathBuf::from("."), Path::to_path_buf)
}

/// Runs `cargo` with `args` at the repository root.
fn cargo(args: &[&str]) -> Result<()> {
    sh::cargo().args(args).dir(repo_root()).echo().run()
}

/// The format check.
const FMT: &[&str] = &["fmt", "--all", "--check"];

/// One clippy run for each feature set that CI checks.
const CLIPPY: &[&[&str]] = &[
    &[
        "clippy",
        "--workspace",
        "--all-targets",
        "--",
        "-D",
        "warnings",
    ],
    &[
        "clippy",
        "--workspace",
        "--all-targets",
        "--all-features",
        "--",
        "-D",
        "warnings",
    ],
    &[
        "clippy",
        "--all-targets",
        "--no-default-features",
        "--features",
        "sqlite",
        "--",
        "-D",
        "warnings",
    ],
];

/// The test runs. The last one builds the SQLite bridge with no Postgres
/// code of this crate.
const TEST: &[&[&str]] = &[
    &["test", "--all-targets", "--all-features"],
    &["test", "--doc", "--all-features"],
    &[
        "test",
        "--all-targets",
        "--no-default-features",
        "--features",
        "sqlite",
    ],
    &["test", "--package", "xtask"],
];

/// The variable of the Postgres tests. The example falls back to it.
const TEST_DATABASE_URL: &str = "HARVEST_CAMEL_TEST_DATABASE_URL";

fn run_all(runs: &[&[&str]]) -> Result<()> {
    runs.iter().try_for_each(|args| cargo(args))
}

/// Runs the `order_flow` example. The example fails without `DATABASE_URL`,
/// so the command takes the test URL when `DATABASE_URL` is not set.
fn example() -> Result<()> {
    let url = match env::var_opt::<String>("DATABASE_URL")? {
        Some(url) => url,
        None => env::var_opt::<String>(TEST_DATABASE_URL)?.with_context(|| {
            format!("set DATABASE_URL or {TEST_DATABASE_URL} to a Postgres database")
        })?,
    };
    sh::cargo()
        .args(["run", "--example", "order_flow"])
        .env("DATABASE_URL", url)
        .dir(repo_root())
        .echo()
        .run()
}

/// Reads `rust-version` from the root manifest.
fn rust_version(manifest: &str) -> Result<&str> {
    manifest
        .lines()
        .find_map(|line| {
            let (key, value) = line.split_once('=')?;
            (key.trim() == "rust-version").then(|| value.trim().trim_matches('"'))
        })
        .context("the root Cargo.toml has no rust-version")
}

/// Checks the crate with its `rust-version` toolchain.
///
/// `cargo run` sets `RUSTUP_TOOLCHAIN` for this process. The `+toolchain`
/// argument of the rustup proxy loses to it, so the command removes it.
fn msrv() -> Result<()> {
    let manifest = std::fs::read_to_string(repo_root().join("Cargo.toml"))
        .context("read the root Cargo.toml")?;
    let version = rust_version(&manifest)?;
    sh::cmd("cargo")
        .arg(format!("+{version}"))
        .args(["check", "--all-targets", "--all-features", "--locked"])
        .env_remove("RUSTUP_TOOLCHAIN")
        .dir(repo_root())
        .echo()
        .run()
}

fn run(command: Command) -> Result<()> {
    match command {
        Command::Fmt => cargo(FMT),
        Command::Clippy => run_all(CLIPPY),
        Command::Test => run_all(TEST),
        Command::Example => example(),
        Command::Msrv => msrv(),
        Command::Ci => {
            cargo(FMT)?;
            run_all(CLIPPY)?;
            run_all(TEST)
        }
    }
}

fn main() -> ExitCode {
    match run(Cli::parse().command) {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("xtask: {err:#}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rust_version_reads_the_package_key() -> Result<()> {
        let manifest = "[package]\nname = \"x\"\nrust-version = \"1.97\"\n";
        assert_eq!(rust_version(manifest)?, "1.97");
        Ok(())
    }

    #[test]
    fn rust_version_fails_without_the_key() {
        assert!(rust_version("[package]\nname = \"x\"\n").is_err());
    }

    #[test]
    fn the_root_manifest_names_a_rust_version() -> Result<()> {
        let manifest = std::fs::read_to_string(repo_root().join("Cargo.toml"))?;
        assert!(!rust_version(&manifest)?.is_empty());
        Ok(())
    }

    #[test]
    fn every_clippy_run_denies_warnings() {
        for args in CLIPPY {
            assert_eq!(args[args.len() - 2..], ["-D", "warnings"]);
        }
    }

    #[test]
    fn the_cli_parses() {
        use clap::CommandFactory;
        Cli::command().debug_assert();
    }
}
