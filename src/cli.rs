//! The command-line surface: the clap argument tree and the self-contained
//! subcommand handlers (token minting, healthcheck, origin release, bucket
//! migration) plus the pypiron.toml merge helpers that only rearrange parsed
//! args. Anything that builds an [`crate::app::AppState`] — `run_serve`,
//! `run_rebuild_index`, the `cli_main` dispatcher — stays in `app.rs`; the
//! dispatcher there calls into these handlers.

use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, bail, Context, Result};
use clap::{Args as ClapArgs, Parser, Subcommand};

use crate::app::{AccessLogFormat, ArtifactDelivery, RequireRepo, VERSION};
use crate::{
    bucket_health, buckets, config, names, observed_storage, origin, replicate, storage, sync,
    transparency, verify,
};
use buckets::{BucketHandle, BucketSet};
use names::{checked_pkg_name, PrivateNames, PrivatePattern};
use storage::{Storage, StorageArgs};

// Bare `pypiron` (no args) prints help (arg_required_else_help). Every verb is a
// subcommand — serving is `pypiron serve`. Only genuinely cross-cutting flags
// (`--log-format`) live at the top level; everything serve-specific is under
// `serve`, so the top-level help stays a short front door instead of dumping
// every server flag.

/// PypIron — a fast single-binary PyPI server: index, upload, mirror, on-demand proxy.
#[derive(Parser, Debug)]
#[command(author, version = VERSION, about, long_about = None, arg_required_else_help = true)]
pub struct Cli {
    /// Subcommands: `serve`, `sync`, `verify-index`, `rebuild-index`, `healthcheck`.
    #[command(subcommand)]
    pub(crate) command: Option<Commands>,

    /// Path to a pypiron.toml (defaults to ./pypiron.toml when present). Read by
    /// every subcommand: `serve`/`sync` use the full file, and the maintenance
    /// commands (`verify-index`/`rebuild-index`) read the `[serve]` storage
    /// selection so they target the same backend the server does. CLI/env
    /// values take precedence over the file. `global` so it may sit before or
    /// after the subcommand.
    #[arg(long, env = "PYPIRON_CONFIG", global = true)]
    pub(crate) config: Option<std::path::PathBuf>,

    /// Log output format: `text` (human-readable) or `json` (one object per
    /// line, for log pipelines). Applies to every subcommand; `global` so it
    /// may sit before or after the subcommand.
    #[arg(
        long,
        env = "PYPIRON_LOG_FORMAT",
        value_enum,
        default_value_t = LogFormat::Text,
        global = true
    )]
    pub(crate) log_format: LogFormat,
}

#[derive(Subcommand, Debug)]
pub enum Commands {
    /// Run the PypIron server (the primary, day-to-day command)
    Serve(Box<ServeArgs>),
    /// Mirror packages from PyPI (or another source) into a PypIron instance
    Sync(Box<sync::SyncArgs>),
    /// Server maintenance: recompute every index from truth and diff against
    /// what storage serves (read-only); exits nonzero on any divergence
    ///
    /// Run on a server node against the same storage backend `serve` uses (it
    /// reads the `[serve]` storage config from --config / pypiron.toml).
    /// Whole-corpus scan: cost scales with corpus, not churn. S3 rule of thumb:
    /// ~$0.5 and ~20 min per million files (single node, default concurrency;
    /// read-only). The daily `serve` audit stays seconds/pennies via fingerprints.
    VerifyIndex(Box<verify::VerifyArgs>),
    /// Server maintenance: rebuild every materialized view from truth,
    /// unconditionally. Run after restoring a backup or editing storage
    /// out-of-band.
    ///
    /// Run on a server node against the same storage backend `serve` uses (it
    /// reads the `[serve]` storage config from --config / pypiron.toml).
    /// Whole-corpus scan and rewrite: cost scales with corpus, not churn. S3
    /// rule of thumb: ~$1-1.5 and ~20-30 min per million files (single node,
    /// default concurrency). To only check for drift, use read-only `verify-index`.
    /// Appends no transparency-chain link; the server's next audit commits
    /// whatever changed.
    RebuildIndex(Box<RebuildIndexArgs>),
    /// Server maintenance: replay the tamper-evident checkpoint chain against
    /// storage and report any artifact that was rewritten or vanished
    /// out-of-band (read-only); exits nonzero on any violation
    ///
    /// Run on a server node against the same storage backend `serve` uses (it
    /// reads the `[serve]` storage config from --config / pypiron.toml). Catches
    /// an attacker with your storage credentials rewriting an artifact and its
    /// recorded sha256 together — as `hash-changed` (fatal) until the next
    /// audit, which re-commits the new sha; after that it is a
    /// `fingerprint-changed` finding (non-fatal unless --strict), the same shape
    /// as a legitimate supersede, and the audit logs an error and counts
    /// `pypiron_audit_hash_changes_total` as it re-commits. Files present in
    /// storage but not yet committed to the chain are fine — the chain lags
    /// truth by at most one audit.
    VerifyChain(Box<transparency::VerifyChainArgs>),
    /// Probe a running server's `/health` and exit 0 (healthy) or 1
    /// (unreachable / unhealthy).
    ///
    /// Self-contained — no `curl`/`wget` — so the slim container image can use it
    /// as its `HEALTHCHECK` and orchestrators can reuse it as a liveness probe.
    Healthcheck(HealthcheckArgs),
    /// Mint a short-lived (5-minute) install token from a running server,
    /// stamped with auto-detected repo/commit/user for attribution.
    ///
    /// Prints the token to stdout (everything else to stderr), so it pipes:
    /// `export UV_INDEX_PYPIRON_PASSWORD=$(pypiron create-token --url …)` with
    /// username `__token__`. Default role is reader.
    CreateToken(CreateTokenArgs),
    /// Work with pypiron.toml — currently just `config init`.
    Config(ConfigArgs),
    /// Deliberate package-origin maintenance.
    Origin(Box<OriginArgs>),
    /// Deliberate multi-bucket topology maintenance.
    Buckets(Box<BucketsArgs>),
}

#[derive(ClapArgs, Debug)]
pub struct BucketsArgs {
    #[command(subcommand)]
    pub(crate) command: BucketsCommand,
}

#[derive(Subcommand, Debug)]
pub enum BucketsCommand {
    /// Bump the topology generation and conditionally re-stamp every reachable
    /// configured bucket after adding, removing, or reordering buckets.
    Migrate(BucketsMigrateArgs),
}

#[derive(ClapArgs, Debug)]
pub struct BucketsMigrateArgs {
    #[command(flatten)]
    pub(crate) storage: StorageArgs,

    /// Drop a bucket even when it holds artifacts no surviving bucket has —
    /// **permanent data loss**. Without it, migrate refuses to remove a bucket
    /// that is the fleet's only copy of some content (back the corpus up onto a
    /// surviving bucket first, e.g. by adding the survivor and letting
    /// replication converge, then remove the old one). Also proceeds past
    /// pending `_repl/` repairs: a surviving bucket's are still retried, a
    /// removed bucket's are abandoned.
    #[arg(long, env = "PYPIRON_MIGRATE_FORCE")]
    pub(crate) force: bool,
}

#[derive(ClapArgs, Debug)]
pub struct OriginArgs {
    #[command(subcommand)]
    pub(crate) command: OriginCommand,
}

#[derive(Subcommand, Debug)]
pub enum OriginCommand {
    /// Release an empty package claim for deliberate private/mirror repurposing.
    /// Every configured bucket must be reachable and empty.
    Release(OriginReleaseArgs),
}

#[derive(ClapArgs, Debug)]
pub struct OriginReleaseArgs {
    /// Package name to release (PEP 503 normalization is applied).
    package: String,
    #[command(flatten)]
    pub(crate) storage: StorageArgs,
}

#[derive(ClapArgs, Debug)]
pub struct ConfigArgs {
    #[command(subcommand)]
    pub(crate) command: ConfigCommand,
}

#[derive(Subcommand, Debug)]
pub enum ConfigCommand {
    /// Print an annotated pypiron.toml to stdout. Every knob is present,
    /// commented out with its default, so you `> pypiron.toml` and uncomment
    /// the lines you want.
    Init,
}

#[derive(ClapArgs, Debug)]
pub struct CreateTokenArgs {
    /// Server base URL, e.g. `http://localhost:8080`.
    #[arg(long, env = "PYPIRON_URL")]
    url: String,

    /// Role to request: `reader` (default), `uploader`, or `admin`. Cannot
    /// exceed what `--auth` grants.
    #[arg(long, default_value = "reader")]
    role: String,

    /// Credential to authenticate the mint request, as `user:pass`. Omit on an
    /// open (public-read) server when requesting a reader token.
    #[arg(long, env = "PYPIRON_AUTH", hide_env_values = true)]
    auth: Option<String>,

    /// Override the auto-detected repository URL (`git remote get-url origin`).
    #[arg(long)]
    repo: Option<String>,

    /// Override the auto-detected commit (`git rev-parse --short HEAD`).
    #[arg(long)]
    commit: Option<String>,

    /// Override the auto-detected user (`$USER`, else `id -un`).
    #[arg(long)]
    user: Option<String>,
}

#[derive(ClapArgs, Debug)]
pub struct HealthcheckArgs {
    /// URL to probe. Defaults to `http://127.0.0.1:<port>/health`, where the port
    /// comes from `PYPIRON_BIND_ADDR`, else the config file's `[serve] bind-addr`,
    /// else 8080. The probe cannot see the server's command-line flags: if the
    /// port is set by `serve --bind-addr` or in a file passed with `--config`,
    /// set this.
    #[arg(long, env = "PYPIRON_HEALTHCHECK_URL")]
    url: Option<String>,
}

#[derive(ClapArgs, Debug)]
pub struct RebuildIndexArgs {
    #[command(flatten)]
    pub(crate) storage: StorageArgs,
}

/// Loopback `/health` URL for the port `serve` would bind. `bind` is the raw
/// `bind-addr` value (`0.0.0.0:8080`, `localhost:9000`); unset is the default
/// 8080. A value with no readable port is an error, never a silent 8080: the
/// probe would then report a healthy server on another port as down. Always
/// loopback — the probe runs inside the container, regardless of which
/// interface the server binds to.
fn loopback_health_url(bind: Option<&str>) -> Result<String> {
    let port = match bind {
        None => 8080,
        Some(addr) => addr
            .rsplit_once(':')
            .and_then(|(_, port)| port.parse::<u16>().ok())
            .with_context(|| {
                format!("cannot read a port from bind address '{addr}'; pass --url or set PYPIRON_HEALTHCHECK_URL")
            })?,
    };
    Ok(format!("http://127.0.0.1:{port}/health"))
}

/// One-shot probe for container/orchestrator health checks: GET `/health` and
/// map the result onto the process exit code (2xx → 0, anything else → nonzero;
/// the returned `Err` becomes exit 1). Self-contained over the binary's existing
/// HTTP client, so the slim runtime image needs no `curl`/`wget`.
pub async fn run_healthcheck(
    args: HealthcheckArgs,
    config_path: Option<&std::path::Path>,
) -> Result<()> {
    let url = match (args.url, std::env::var("PYPIRON_BIND_ADDR").ok()) {
        (Some(url), _) => url,
        (None, Some(bind)) => loopback_health_url(Some(&bind))?,
        (None, None) => loopback_health_url(config::load(config_path)?.serve.bind_addr.as_deref())?,
    };
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .context("building healthcheck client")?;
    let status = client
        .get(&url)
        .send()
        .await
        .with_context(|| format!("health probe could not reach {url}"))?
        .status();
    if status.is_success() {
        Ok(())
    } else {
        anyhow::bail!("health probe {url} returned HTTP {}", status.as_u16());
    }
}

/// Run a command and return its trimmed stdout, or None on any failure (missing
/// binary, nonzero exit, empty output) — auto-detection is best-effort.
fn run_trimmed(cmd: &str, args: &[&str]) -> Option<String> {
    let out = std::process::Command::new(cmd).args(args).output().ok()?;
    if !out.status.success() {
        return None;
    }
    let s = String::from_utf8(out.stdout).ok()?.trim().to_string();
    (!s.is_empty()).then_some(s)
}

/// Drop any `user:password@` from a git remote URL. A token minted from this
/// carries `repo` in its payload, and that payload is base64url with an HMAC
/// appended — signed, *not* encrypted, so anyone holding the token can read it
/// back. A remote cloned with an embedded credential
/// (`https://user:ghp_…@github.com/o/r`) would otherwise ship that credential
/// inside every token, and unlike the 300-second token it does not expire.
/// Input that is not a URL — the scp-style `git@host:org/repo`, or a bare path —
/// has no userinfo to strip and is returned unchanged.
fn strip_url_userinfo(remote: &str) -> String {
    let remote = remote.trim();
    let Ok(mut url) = url::Url::parse(remote) else {
        return remote.to_string();
    };
    // A cannot-be-a-base URL (`mailto:`, and anything else without an authority)
    // has no userinfo slot; `set_username` reports that by erroring.
    if url.set_username("").is_err() || url.set_password(None).is_err() {
        return remote.to_string();
    }
    url.to_string()
}

/// Best-effort current user: `$USER`/`$LOGNAME`, falling back to `id -un`.
fn detect_user() -> Option<String> {
    std::env::var("USER")
        .ok()
        .or_else(|| std::env::var("LOGNAME").ok())
        .filter(|s| !s.is_empty())
        .or_else(|| run_trimmed("id", &["-un"]))
}

/// Mint a token from a running server and print it to stdout. Repo/commit/user
/// are auto-detected from the working tree unless overridden; the actual
/// gather-vs-route decision lives server-side, so we just submit what we find.
pub async fn run_create_token(args: CreateTokenArgs) -> Result<()> {
    let repo = args
        .repo
        .or_else(|| run_trimmed("git", &["remote", "get-url", "origin"]))
        .map(|r| strip_url_userinfo(&r));
    let commit = args
        .commit
        .or_else(|| run_trimmed("git", &["rev-parse", "--short", "HEAD"]));
    let user = args.user.or_else(detect_user);

    let url = format!("{}/tokens", args.url.trim_end_matches('/'));
    let body = serde_json::json!({
        "role": args.role,
        "repo": repo,
        "commit": commit,
        "user": user,
    });
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(15))
        .build()
        .context("building token client")?;
    let mut request = client.post(&url).json(&body);
    if let Some(auth) = args.auth.as_deref() {
        let (u, p) = auth.split_once(':').unwrap_or((auth, ""));
        request = request.basic_auth(u, Some(p));
    }
    let resp = request
        .send()
        .await
        .with_context(|| format!("requesting a token from {url}"))?;
    let status = resp.status();
    let text = resp.text().await.unwrap_or_default();
    if !status.is_success() {
        anyhow::bail!(
            "token request failed (HTTP {}): {}",
            status.as_u16(),
            text.trim()
        );
    }
    let parsed: serde_json::Value =
        serde_json::from_str(&text).context("parsing token response")?;
    let token = parsed
        .get("token")
        .and_then(|t| t.as_str())
        .ok_or_else(|| anyhow!("token response missing `token` field"))?;
    if let Some(exp) = parsed.get("expires_at").and_then(|t| t.as_str()) {
        eprintln!(
            "minted {} token (expires {exp}); install with username __token__",
            args.role
        );
    }
    println!("{token}");
    Ok(())
}

/// Point a maintenance command (verify-index, rebuild-index) at the same
/// storage the server uses, by folding the `[serve]` storage config from
/// pypiron.toml under its CLI/env args. Without this, `--config` would be a
/// silent no-op on these commands and a file-only operator would audit the
/// default `./data` disk store instead of their real (e.g. S3) backend — a
/// false "converged" for the exact backup-recovery case they exist for. Echoes
/// the resolved backend so an operator can see what they're pointed at.
pub fn apply_maintenance_config(
    storage: &mut StorageArgs,
    config_path: Option<&std::path::Path>,
    matches: &clap::ArgMatches,
    subcommand: &str,
) -> Result<()> {
    let file = config::load(config_path)?;
    let m = matches
        .subcommand_matches(subcommand)
        .expect("dispatched subcommand always matches");
    merge_storage_file(storage, &file.serve, m)?;
    eprintln!("{subcommand}: storage backend {}", storage.describe());
    Ok(())
}

pub fn apply_nested_maintenance_config(
    storage: &mut StorageArgs,
    config_path: Option<&std::path::Path>,
    matches: &clap::ArgMatches,
    command: &str,
    subcommand: &str,
) -> Result<()> {
    let file = config::load(config_path)?;
    let command_matches = matches
        .subcommand_matches(command)
        .and_then(|parent| parent.subcommand_matches(subcommand))
        .expect("dispatched nested subcommand always matches");
    merge_storage_file(storage, &file.serve, command_matches)?;
    eprintln!(
        "{command} {subcommand}: storage backend {}",
        storage.describe()
    );
    Ok(())
}

pub async fn run_origin_release(args: OriginReleaseArgs) -> Result<()> {
    let pkg = checked_pkg_name(&args.package)
        .ok_or_else(|| anyhow!("invalid package name '{}'", args.package))?;
    let storages = args.storage.build_all_for_write().await?;
    let buckets: Vec<BucketHandle> = storages
        .into_iter()
        .zip(args.storage.bucket_names())
        .map(|(storage, name)| BucketHandle { storage, name })
        .collect();
    let result = release_origin_everywhere(&pkg, &buckets).await;
    if result.is_err() {
        // A failed or interrupted run can leave buckets disagreeing; show what
        // each one holds now, read fresh, so the operator is not guessing.
        for handle in &buckets {
            let state = match origin::read_origin_observation(handle.storage.as_ref(), &pkg).await {
                Ok(Some(observed)) => observed.state.as_str().to_string(),
                Ok(None) => "no claim".to_string(),
                Err(error) => format!("unknown ({error:#})"),
            };
            eprintln!("origin release '{pkg}': bucket '{}': {state}", handle.name);
        }
    }
    result
}

async fn release_origin_everywhere(pkg: &str, buckets: &[BucketHandle]) -> Result<()> {
    // Preflight every bucket before the first CAS. Without this, discovering an
    // artifact or outage on bucket B after releasing A would create exactly the
    // partial-origin window this maintenance command exists to avoid.
    let mut targets = Vec::new();
    let mut already_released = false;
    for handle in buckets {
        match origin::releasable_for_repurpose(handle.storage.as_ref(), pkg)
            .await
            .with_context(|| format!("bucket '{}'", handle.name))?
        {
            Some(observed) if observed.state == origin::OriginState::Unclaimed => {
                already_released = true
            }
            Some(observed) => targets.push((handle, observed)),
            None => {}
        }
    }
    // A re-run after an interrupted (or completed) release finishes the job:
    // only buckets still claimed are released, and none left is success.
    if targets.is_empty() {
        if already_released {
            eprintln!("origin claim for '{pkg}' is already released on every bucket");
            return Ok(());
        }
        bail!("package '{pkg}' has no live origin claim to release");
    }

    let mut completed = Vec::new();
    for (handle, observed) in targets {
        let outcome =
            origin::release_observed_for_repurpose(handle.storage.as_ref(), pkg, &observed).await;
        match outcome {
            Ok(Some(unclaimed)) => completed.push((handle, observed.state, unclaimed)),
            Ok(None) => {
                rollback_origin_releases(pkg, &completed).await?;
                bail!("package '{pkg}' changed during origin release; no claims released");
            }
            Err(error) => {
                rollback_origin_releases(pkg, &completed).await?;
                return Err(error).context(format!(
                    "release origin for '{pkg}' on bucket '{}'; earlier bucket releases were \
                     rolled back",
                    handle.name
                ));
            }
        }
    }
    eprintln!(
        "released origin claim for '{pkg}' on {} bucket(s)",
        completed.len()
    );
    Ok(())
}

async fn rollback_origin_releases(
    pkg: &str,
    completed: &[(
        &BucketHandle,
        origin::OriginState,
        origin::OriginObservation,
    )],
) -> Result<()> {
    let mut failures = Vec::new();
    for (handle, original, unclaimed) in completed.iter().rev() {
        if let Err(error) = origin::restore_released_for_repurpose(
            handle.storage.as_ref(),
            pkg,
            *original,
            unclaimed,
        )
        .await
        {
            failures.push(format!("bucket '{}': {error:#}", handle.name));
        }
    }
    if failures.is_empty() {
        Ok(())
    } else {
        bail!(
            "origin release failed and rollback was incomplete ({}). Stop writes, then run \
             `pypiron origin release {pkg}` again: it releases only the buckets still claimed",
            failures.join("; ")
        )
    }
}

/// How many sole-copy artifacts the removal gate names before it stops scanning.
/// Enough to make the refusal concrete without walking a fully-diverged tree.
const MIGRATE_UNIQUE_SAMPLE: usize = 5;

pub async fn run_buckets_migrate(args: BucketsMigrateArgs) -> Result<()> {
    let storages = args.storage.build_all_for_write().await?;
    let names = args.storage.bucket_names();
    let handles = storages
        .into_iter()
        .zip(names)
        .map(|(storage, name)| BucketHandle { storage, name })
        .collect();
    let buckets = BucketSet::new(handles);
    if !buckets.is_multi() {
        bail!(
            "`buckets migrate` applies only to a list of two or more buckets; single-bucket \
             mode does not read or write topology stamps. To run on one bucket, stop the fleet \
             and restart it with that bucket (no only-copy check is made for the buckets left out)."
        );
    }
    let is_availability = |error: &anyhow::Error| {
        bucket_health::classify(observed_storage::signal_for_error(error))
            == bucket_health::SignalClass::AvailabilityFailure
    };
    // Buckets this migration adds to an existing fleet — a freshly-added bucket
    // holds none of the corpus yet, so it must serve no region reads until a
    // clean reconcile proves it caught up. Identified by diffing the previous
    // stamped member list, or (single-bucket → multi-bucket, where no prior stamp
    // exists to diff) by which buckets are still empty of corpus. Each is fenced
    // with a backfill sentinel seeded *before* the re-stamp commits (see below).
    let mut added_indices: Vec<usize> = Vec::new();
    // Buckets this migration drops, kept so their notes are checked again once
    // the new list is committed.
    let mut removed_buckets: Vec<BucketHandle> = Vec::new();
    // Refuse to change the topology while any reachable bucket still holds
    // undrained `_repl/` repair notes: a stranded note may be the sole copy of a
    // record not yet replicated, and shrinking/reordering could remove the
    // bucket it points at. Let the sweep drain first. Surviving buckets that are
    // unreachable are skipped — migrate itself tolerates them, and we cannot
    // inspect them. A note the sweep can never deliver (a damaged record) would
    // wedge this forever, so the refusal names it and `--force` proceeds: on a
    // surviving bucket the note stays and keeps being retried.
    // Kept buckets this pre-check could not inspect: a note found on one later
    // may be old, so the post-commit re-check cannot blame a running node for it.
    let mut unchecked: Vec<usize> = Vec::new();
    if buckets.is_multi() {
        for (index, handle) in buckets.handles().iter().enumerate() {
            match replicate::first_undrained_repl_note(handle.storage.as_ref()).await {
                Ok(None) => {}
                Ok(Some(note)) if args.force => eprintln!(
                    "migrate: --force: bucket '{}' still holds repair note '{note}'; it stays \
                     and the server keeps retrying it",
                    handle.name
                ),
                Ok(Some(note)) => bail!(
                    "bucket '{}' holds undrained repair note '{note}' (maybe among others); a \
                     pending repair may be a record's only copy. A running server delivers it \
                     on its next sweep. If it cannot (pypiron_replication_marker_failures is \
                     above 0 and the server log names this note), repair that file's record and \
                     the sweep finishes it — or pass --force to change the list anyway.",
                    handle.name
                ),
                Err(error) if is_availability(&error) => {
                    eprintln!(
                        "migrate: bucket '{}' unreachable while checking for repair notes; skipping",
                        handle.name
                    );
                    unchecked.push(index);
                }
                Err(error) => {
                    return Err(error).with_context(|| {
                        format!("check bucket '{}' for undrained repair notes", handle.name)
                    })
                }
            }
        }

        // A bucket being *removed* from the list is the dangerous case the
        // surviving-bucket loop above cannot see: it holds `_repl/` notes as a
        // fan-out source, and a stranded note there can be a record's sole copy.
        // Read the previous topology from the reachable new-list buckets, then
        // check every member the new list drops. Unlike a surviving bucket, a
        // removed bucket we cannot reach is a refusal: we must not drop a bucket
        // we could not prove note-free.
        let (previous, stamp_unreachable) = buckets
            .stamped_member_names_with(|_, error| is_availability(error))
            .await
            .context("read the previous topology to find buckets being removed")?;
        // No stamp answered, but a bucket stayed silent: it may hold the current
        // list, and without that list the buckets being removed cannot be found
        // or checked. Treating it as a first-ever migration would skip them.
        if previous.is_none() && !stamp_unreachable.is_empty() {
            bail!(
                "no reachable bucket carries a topology stamp and bucket(s) '{}' did not answer, \
                 so the current list (and any bucket being removed) cannot be learned; bring \
                 it back and retry",
                stamp_unreachable.join("', '")
            );
        }
        match previous {
            // Buckets in the new list but absent from the previous stamped
            // topology are the ones this migration adds.
            Some(previous) => {
                for (index, handle) in buckets.handles().iter().enumerate() {
                    if !previous.iter().any(|name| name == &handle.name) {
                        added_indices.push(index);
                    }
                }
                let new_names: std::collections::HashSet<&str> = buckets
                    .handles()
                    .iter()
                    .map(|handle| handle.name.as_str())
                    .collect();
                let survivors: Vec<Arc<dyn Storage>> = buckets
                    .handles()
                    .iter()
                    .map(|handle| handle.storage.clone())
                    .collect();
                for removed in previous
                    .iter()
                    .filter(|name| !new_names.contains(name.as_str()))
                {
                    let storage = args
                        .storage
                        .build_one_by_identity(removed)
                        .await
                        .with_context(|| format!("connect to removed bucket '{removed}'"))?;
                    removed_buckets.push(BucketHandle {
                        storage: storage.clone(),
                        name: removed.clone(),
                    });
                    match replicate::first_undrained_repl_note(storage.as_ref()).await {
                        Ok(None) => {}
                        Ok(Some(note)) if args.force => eprintln!(
                            "migrate: --force: dropping bucket '{removed}' abandons its pending \
                             repair note '{note}' (maybe among others); a record that existed \
                             only there is lost"
                        ),
                        Ok(Some(note)) => bail!(
                            "bucket '{removed}' is being removed but still holds undrained repair \
                             note '{note}' (maybe among others); a pending repair there may be a \
                             record's only copy. Let the running server's sweep deliver it, then \
                             retry. If it cannot (pypiron_replication_marker_failures is above 0 \
                             and the server log names this note), repair that file's record, or \
                             pass --force to accept the loss."
                        ),
                        Err(error) if is_availability(&error) => bail!(
                        "bucket '{removed}' is being removed but is unreachable, so its _repl/ \
                         repair notes cannot be verified drained; refusing to drop a bucket that \
                         may hold a record's only copy. Bring it back, let the sweep drain, then \
                         retry `pypiron buckets migrate`. ({error:#})"
                    ),
                        Err(error) => {
                            return Err(error).with_context(|| {
                                format!(
                                    "check removed bucket '{removed}' for undrained repair notes"
                                )
                            })
                        }
                    }

                    // An empty `_repl/` tree proves nothing about content the fleet
                    // never fanned out — a snapshot seeded out-of-band, or a bucket
                    // whose backfill has not converged. Diff its `packages/` against
                    // every surviving bucket and refuse the drop if it is the sole
                    // copy of any artifact or fence (a delete or freeze the survivors never saw).
                    // `--force` accepts the loss.
                    if !args.force {
                        let samples = replicate::artifacts_unique_to_removed(
                            storage.as_ref(),
                            &survivors,
                            MIGRATE_UNIQUE_SAMPLE,
                        )
                        .await
                        .with_context(|| {
                            format!(
                            "diff removed bucket '{removed}' against surviving buckets; a survivor \
                             that could not be inspected is treated as a refusal, never a drop"
                        )
                        })?;
                        if !samples.is_empty() {
                            let examples = samples.join(", ");
                            bail!(
                                "bucket '{removed}' is being removed but is the only copy of \
                             {}{} artifact(s), e.g. {examples}. Dropping it loses that content. \
                             Back the corpus up onto a surviving bucket first (add the survivor, \
                             let replication converge, then remove this one), or pass --force to \
                             accept the data loss.",
                                samples.len(),
                                if samples.len() >= MIGRATE_UNIQUE_SAMPLE {
                                    "+"
                                } else {
                                    ""
                                }
                            );
                        }
                    }
                }
            }
            // No reachable bucket carries a topology stamp: the source is
            // single-bucket mode (which never stamps) or a first-ever multi-bucket
            // migration. There is no previous member list to diff, so identify the
            // freshly-added buckets by content — a bucket already holding
            // `packages/` is the established source and keeps serving region
            // reads, while every bucket still empty of corpus is fenced until a
            // clean reconcile proves it caught up. This is the primary
            // single-bucket → multi-bucket expansion path.
            None => {
                for (index, handle) in buckets.handles().iter().enumerate() {
                    match replicate::bucket_is_corpus_empty(handle.storage.as_ref()).await {
                        Ok(true) => added_indices.push(index),
                        Ok(false) => {}
                        Err(error) if is_availability(&error) => {
                            // Cannot prove it already holds corpus, so fence it
                            // fail-closed; the sentinel lands on its reachable
                            // peers, so an unreachable dest is still gated.
                            eprintln!(
                                "migrate: bucket '{}' unreachable while checking for existing \
                                 corpus; fencing it until a clean reconcile",
                                handle.name
                            );
                            added_indices.push(index);
                        }
                        Err(error) => {
                            return Err(error).with_context(|| {
                                format!("check bucket '{}' for existing corpus", handle.name)
                            })
                        }
                    }
                }
            }
        }

        // Seed each freshly-added bucket's backfill sentinel *before* committing
        // the topology stamp (write-ahead gate). The stamp is what a retry reads
        // back as the "previous" topology and what makes the new buckets live; if
        // seeding ran only after it, a crash — or every peer seed failing once —
        // between the two would leave an empty bucket serving region reads
        // forever, because the retry would see previous == the new list and seed
        // nothing. Seeding first, and refusing to stamp when a new bucket cannot
        // be gated on any reachable peer, keeps it fenced until reconcile drains
        // it. Sentinels orphaned by a later bail are empty and harmless — the next
        // clean reconcile drains them.
        for &dest in &added_indices {
            let mut seeded_any = false;
            let dest_tag = crate::counters::bucket_tag(&buckets.handles()[dest].name);
            for (peer, handle) in buckets.handles().iter().enumerate() {
                if peer == dest {
                    continue;
                }
                match replicate::seed_backfill_sentinel(handle.storage.as_ref(), &dest_tag).await {
                    Ok(()) => seeded_any = true,
                    Err(error) if is_availability(&error) => {
                        eprintln!(
                            "migrate: peer '{}' unreachable while gating new bucket '{}'; \
                             skipping this peer",
                            handle.name,
                            buckets.handles()[dest].name
                        );
                    }
                    Err(error) => {
                        return Err(error).with_context(|| {
                            format!(
                                "seed the backfill sentinel for new bucket '{}' on peer '{}'; \
                                 refusing to commit a topology that would expose an ungated, \
                                 empty bucket to region reads",
                                buckets.handles()[dest].name,
                                handle.name
                            )
                        });
                    }
                }
            }
            if !seeded_any {
                bail!(
                    "could not seed the backfill sentinel for new bucket '{}' on any reachable \
                     peer; refusing to commit a topology that would let an unconverged bucket \
                     serve region reads. Bring a peer back, then retry `pypiron buckets migrate`.",
                    buckets.handles()[dest].name
                );
            }
        }
    }
    // Membership is inferred by diffing the previous stamp, so say what was
    // inferred: a bucket dropped from the list by accident passes every check
    // above when it is fully replicated.
    let added: Vec<&str> = added_indices
        .iter()
        .filter_map(|&index| buckets.handles().get(index))
        .map(|handle| handle.name.as_str())
        .collect();
    let removed: Vec<&str> = removed_buckets
        .iter()
        .map(|handle| handle.name.as_str())
        .collect();
    for (verb, names) in [("adding", &added), ("removing", &removed)] {
        if !names.is_empty() {
            eprintln!("migrate: {verb} bucket(s): {}", names.join(", "));
        }
    }
    let report = buckets
        .migrate_topology_with(|_, error| is_availability(error))
        .await
        .context(
            "some buckets may already carry the new list; fix the error, then run the same \
             `pypiron buckets migrate` again",
        )?;
    let generation = report
        .generation
        .ok_or_else(|| anyhow!("no reachable bucket was available to migrate"))?;
    eprintln!(
        "topology generation {generation}: re-stamped {} bucket(s), {} unreachable",
        report.stamped_indices.len(),
        report.unreachable_indices.len()
    );

    // Every node should be stopped, so no note can appear after the pre-check.
    // One that did means a node is still writing under the old list. The new
    // list stays committed — undoing it would be the riskier move — but the
    // command fails so the operator sees it and acts.
    if !args.force {
        let problems = repl_notes_after_commit(
            buckets.handles(),
            &unchecked,
            &removed_buckets,
            &is_availability,
        )
        .await;
        if !problems.is_empty() {
            bail!(
                "the new bucket list is committed (topology generation {generation}), but \
                 repair notes appeared while migrating, so a node is still running: {}. Stop \
                 every node. A note on a bucket that stays in the list is retried once nodes \
                 restart. A note on a removed bucket may be a record's only copy: run \
                 `pypiron buckets migrate --force` with the previous list (the removed bucket \
                 back in; --force only gets past that bucket's own pending notes), restart the \
                 fleet, let replication drain, then remove it again.",
                problems.join("; ")
            );
        }
    }

    // The backfill sentinels were already seeded above, before the stamp
    // committed, so a freshly-added bucket is fenced the moment its topology is
    // live — no crash window between the stamp and the gate.
    if !added_indices.is_empty() {
        eprintln!(
            "seeded backfill sentinels for {} newly-added bucket(s); they serve no region reads \
             until a reconcile pass confirms the corpus converged",
            added_indices.len()
        );
    }
    Ok(())
}

/// Repair notes found after `buckets migrate` committed its new list, one line
/// per problem. The pre-check refused any, so a hit means a node kept writing.
/// A kept bucket that cannot be reached is only warned about, as the pre-check
/// skipped it too; so is a note on a kept bucket the pre-check could not reach
/// (`unchecked`, indices into `kept`), since it may predate the migration. A
/// removed bucket that cannot be re-checked is a problem, because a note there
/// may be a record's only copy.
async fn repl_notes_after_commit(
    kept: &[BucketHandle],
    unchecked: &[usize],
    removed: &[BucketHandle],
    is_availability: &impl Fn(&anyhow::Error) -> bool,
) -> Vec<String> {
    let mut problems = Vec::new();
    let all = kept
        .iter()
        .enumerate()
        .map(|(index, h)| (h, false, unchecked.contains(&index)))
        .chain(removed.iter().map(|h| (h, true, false)));
    for (handle, is_removed, was_unchecked) in all {
        let role = if is_removed {
            "removed bucket"
        } else {
            "bucket"
        };
        match replicate::first_undrained_repl_note(handle.storage.as_ref()).await {
            Ok(None) => {}
            Ok(Some(note)) if was_unchecked => eprintln!(
                "migrate: bucket '{}' holds repair note '{note}'; it was unreachable before the \
                 migration, so the note may be old. It is retried once nodes restart.",
                handle.name
            ),
            Ok(Some(note)) => {
                problems.push(format!("{role} '{}' holds note '{note}'", handle.name))
            }
            Err(error) if !is_removed && is_availability(&error) => eprintln!(
                "migrate: could not re-check bucket '{}' for repair notes: it is unreachable",
                handle.name
            ),
            Err(error) => problems.push(format!(
                "could not re-check {role} '{}' for repair notes ({error:#})",
                handle.name
            )),
        }
    }
    problems
}

/// Log output format.
#[derive(clap::ValueEnum, Debug, Clone, Copy, PartialEq, Eq)]
pub enum LogFormat {
    /// Human-readable lines (default).
    Text,
    /// One JSON object per line, for log pipelines.
    Json,
}

/// The reserved private names — one surface, flattened into both `serve` and
/// `sync`, so the dependency-confusion control is one knob in one place: the
/// server refuses to proxy or mirror a reserved name and gates new private
/// packages to the reserved set; `sync` refuses to mirror one and, for a
/// pypicloud migration, discovers its private work list from the same rules.
/// The file form is the top-level `private-prefix` / `private-patterns` /
/// `private-patterns-from` keys in pypiron.toml.
#[derive(ClapArgs, Debug, Clone, Default)]
pub struct PrivateArgs {
    /// Reserve a private namespace: `<prefix>` and `<prefix>-*` (PEP
    /// 503-normalized) are yours alone — never proxied or mirrored, and new
    /// private packages must land on a reserved name
    #[arg(long, env = "PYPIRON_PRIVATE_PREFIX", value_name = "PREFIX")]
    pub(crate) private_prefix: Option<String>,

    /// Reserve private names by whole-name pattern: `*` matches any substring
    /// of the PEP 503-normalized name (`blueowl-*`, `bolt`). Repeatable;
    /// comma-separated in the env var. A bare `*` is refused. Any pattern
    /// given here (or via --private-patterns-from) replaces the config file's
    /// list rather than merging with it
    #[arg(
        long = "private-pattern",
        env = "PYPIRON_PRIVATE_PATTERN",
        value_name = "PATTERN",
        value_delimiter = ','
    )]
    pub(crate) private_pattern: Vec<String>,

    /// File of private-name patterns, one per line. Blank lines and lines
    /// beginning with `#` are ignored
    #[arg(
        long = "private-patterns-from",
        env = "PYPIRON_PRIVATE_PATTERNS_FROM",
        value_name = "FILE"
    )]
    pub(crate) private_patterns_from: Option<std::path::PathBuf>,
}

impl PrivateArgs {
    /// Layer the file under CLI/env: the prefix falls back to the file's, and a
    /// pattern list from the command line (inline or a file) replaces the config
    /// file's list wholesale — never a union, so one layer can't quietly widen
    /// another. A configured-but-empty list is refused for the same reason.
    pub(crate) fn resolve(&self, file: &config::ConfigFile) -> Result<PrivateNames> {
        let prefix = self
            .private_prefix
            .as_deref()
            .or(file.private_prefix.as_deref());
        let (inline, from_file, configured) =
            if !self.private_pattern.is_empty() || self.private_patterns_from.is_some() {
                (
                    self.private_pattern.as_slice(),
                    self.private_patterns_from.as_deref(),
                    true,
                )
            } else {
                (
                    file.private_patterns.as_deref().unwrap_or_default(),
                    file.private_patterns_from.as_deref(),
                    file.private_patterns.is_some() || file.private_patterns_from.is_some(),
                )
            };
        // Only the file has a comment/blank-line syntax. An inline or TOML entry
        // is parsed as given: one that would be refused must refuse startup,
        // never vanish, or a name the operator believes is reserved isn't.
        let mut patterns = Vec::new();
        if let Some(path) = from_file {
            let text = std::fs::read_to_string(path)
                .with_context(|| format!("reading {}", path.display()))?;
            for (lineno, raw) in text.lines().enumerate() {
                let line = raw.trim();
                if line.is_empty() || line.starts_with('#') {
                    continue;
                }
                patterns.push(PrivatePattern::parse(line).with_context(|| {
                    format!(
                        "private pattern {}:{} ('{line}')",
                        path.display(),
                        lineno + 1
                    )
                })?);
            }
        }
        for (i, raw) in inline.iter().enumerate() {
            patterns.push(
                PrivatePattern::parse(raw)
                    .with_context(|| format!("private pattern entry {} ({raw:?})", i + 1))?,
            );
        }
        if configured && patterns.is_empty() {
            bail!(
                "private patterns were configured but list no names; omit the setting or provide at least one pattern"
            );
        }
        PrivateNames::new(prefix, patterns)
    }
}

/// `PypIron` - A fast, reliable, and scalable `PyPI` server
#[derive(ClapArgs, Debug, Clone)]
pub struct ServeArgs {
    #[command(flatten)]
    pub(crate) storage: StorageArgs,

    /// Uploader credential username — may publish (ordinary uploads). With no
    /// credential of any kind configured, the server is read-only.
    #[arg(long, env = "PYPIRON_UPLOADER_USER")]
    pub(crate) uploader_user: Option<String>,

    /// Uploader credential password (see --uploader-user).
    #[arg(long, env = "PYPIRON_UPLOADER_PASS", hide_env_values = true)]
    pub(crate) uploader_pass: Option<String>,

    /// Admin credential username — may do everything an uploader can, plus the
    /// privileged operations: mirror uploads (backdating + `mirror` origin),
    /// deletion, and yank. Configuring a password is what enables those
    /// operations; the username defaults to `admin` when only the password is
    /// set.
    #[arg(long, env = "PYPIRON_ADMIN_USER")]
    pub(crate) admin_user: Option<String>,

    /// Admin credential password (see --admin-user).
    #[arg(long, env = "PYPIRON_ADMIN_PASS", hide_env_values = true)]
    pub(crate) admin_pass: Option<String>,

    /// The reserved private names (prefix and/or patterns).
    #[command(flatten)]
    pub(crate) private: PrivateArgs,

    /// How artifact bytes reach clients. `stream`: proxy through this node
    /// (URL-keyed HTTP caches like pip's stay effective). `redirect`: 302 to
    /// presigned S3 URLs so this node never touches wheel bytes. `auto`
    /// (default): per-client — redirect clients whose caches are immune to
    /// presigned-URL churn (uv), stream everyone else. Disk backend always
    /// streams. See dev/DESIGN.md for the tradeoffs.
    #[arg(
        long,
        env = "PYPIRON_ARTIFACT_DELIVERY",
        value_enum,
        default_value_t = ArtifactDelivery::Auto
    )]
    pub(crate) artifact_delivery: ArtifactDelivery,

    /// Require installs to say which repo they are for: a `repo=` tag in the
    /// index username (`ci+repo=org/repo`) or an install token minted with a
    /// repo. `report` serves everyone and counts index requests that name none
    /// (`pypiron_repo_missing_total`); `enforce` refuses index and artifact
    /// reads that name none with 428. Roll out with `report` first.
    #[arg(
        long,
        env = "PYPIRON_REQUIRE_REPO",
        value_enum,
        default_value_t = RequireRepo::Off
    )]
    pub(crate) require_repo: RequireRepo,

    /// Also log reads (index listings, downloads) — the full access log. By
    /// default only mutations (uploads, deletes, yanks, status changes) are
    /// logged, since reads can become the workload at high rps. Either way
    /// `/health` and `/metrics` log only at debug. Each line carries method,
    /// path, status, latency, size, client IP, username tags, and User-Agent on
    /// the `pypiron::access` target (tunable via `RUST_LOG`).
    #[arg(long, env = "PYPIRON_ACCESS_LOG")]
    pub(crate) access_log: bool,

    /// Access-log rendering when `--access-log` is on: `structured` (default;
    /// key=value in text mode, JSON under `--log-format json`) or `clf` (Combined
    /// Log Format on stdout, for GoAccess/lnav/awstats).
    #[arg(
        long,
        env = "PYPIRON_ACCESS_LOG_FORMAT",
        value_enum,
        default_value_t = AccessLogFormat::Structured
    )]
    pub(crate) access_log_format: AccessLogFormat,

    /// Honor `X-Forwarded-For`/`X-Real-IP` for the logged client IP. Off by
    /// default: those headers are client-settable, so trusting them ungated lets
    /// a direct caller forge its audit-logged address. Enable only when pypiron
    /// sits behind a reverse proxy that sets them.
    #[arg(long, env = "PYPIRON_TRUSTED_PROXY")]
    pub(crate) trusted_proxy: bool,

    /// Failed-login cooldown in seconds. An address that fails login five
    /// times, each within this window of the last, is refused further
    /// credential-bearing requests (429 with Retry-After) until the window
    /// passes. Guesses sent at the same time share the five tries. Successful
    /// logins are never counted and anonymous requests are never throttled.
    /// Enforced per instance. 0 disables (rely on an edge rate limit instead).
    #[arg(
        long,
        env = "PYPIRON_LOGIN_COOLDOWN_SECS",
        default_value_t = crate::auth::DEFAULT_LOGIN_COOLDOWN_SECS
    )]
    pub(crate) login_cooldown_secs: u64,

    /// Worker interval in seconds. The nudge path makes same-process writes
    /// visible at rebuild speed regardless; this is the marker-poll cadence
    /// for peer nodes' writes. 1s costs ~$0.45/month in S3 LISTs.
    #[arg(long, env = "PYPIRON_WORKER_INTERVAL_SECS", default_value = "1")]
    pub(crate) worker_interval_secs: u64,

    /// Consecutive availability failures before leaving the selected bucket.
    /// Only timeouts, connection failures, and 5xx count; auth/CAS/KMS/quota/
    /// config errors alarm without changing selection.
    #[arg(long, env = "PYPIRON_BUCKET_LEAVE_FAILURES", default_value = "3")]
    pub(crate) bucket_leave_failures: u32,

    /// Continuous healthy seconds required before returning to a recovered,
    /// more-preferred bucket. The long return window prevents flap oscillation.
    #[arg(
        long,
        env = "PYPIRON_BUCKET_RETURN_HEALTHY_SECS",
        default_value = "300"
    )]
    pub(crate) bucket_return_healthy_secs: u64,

    /// This node's region label. Cloud nodes auto-detect it from the platform
    /// (environment then instance metadata); set this to override detection,
    /// e.g. for on-prem or MinIO fleets. Region only steers reads to a near
    /// bucket — it never changes where writes go.
    #[arg(long, env = "PYPIRON_NODE_REGION")]
    pub(crate) node_region: Option<String>,

    /// Grace period a synchronous multi-bucket fan-out gives each secondary
    /// bucket, measured from the moment the selected bucket's write completed.
    /// A secondary that cannot converge within it gets a durable `_repl/` repair
    /// note (drained by the sweep) instead of blocking the ack further, so one
    /// slow or hung bucket adds at most this much upload latency.
    #[arg(long, env = "PYPIRON_FANOUT_GRACE_SECS", default_value = "30")]
    pub(crate) fanout_grace_secs: u64,

    /// Seconds an in-flight write may hold off its package's rebuild before
    /// the worker assumes the writer crashed and rebuilds anyway. Must exceed
    /// the slowest expected upload.
    #[arg(long, env = "PYPIRON_INTENT_GRACE_SECS", default_value = "900")]
    pub(crate) intent_grace_secs: u64,

    /// Run an audit sweep as soon as this node becomes leader (heals a
    /// restored backup or a crashed predecessor without waiting an interval).
    /// On by default; disable with `--audit-on-boot false` (or
    /// `PYPIRON_AUDIT_ON_BOOT=false`).
    #[arg(long, env = "PYPIRON_AUDIT_ON_BOOT", default_value_t = true, action = clap::ArgAction::Set)]
    pub(crate) audit_on_boot: bool,

    /// Write tamper-evident checkpoints: each audit appends a hash-chained link
    /// under `_transparency/chain/` committing the sha256 of every changed
    /// package's files, so `pypiron verify-chain` can later catch an out-of-band
    /// artifact rewrite. On by default; disable with `--transparency false` (or
    /// `PYPIRON_TRANSPARENCY=false`). Off only stops new links — verify-chain
    /// still checks whatever chain exists.
    #[arg(long, env = "PYPIRON_TRANSPARENCY", default_value_t = true, action = clap::ArgAction::Set)]
    pub(crate) transparency: bool,

    /// Seconds between audit sweeps. Day-to-day freshness rides the event
    /// markers; the audit only catches out-of-band storage changes, so daily
    /// is plenty. Fingerprint shards make an unchanged corpus cost a flat
    /// listing and nothing else.
    #[arg(long, env = "PYPIRON_RECONCILE_INTERVAL_SECS", default_value = "86400")]
    pub(crate) reconcile_interval_secs: u64,

    /// Seconds between checks of the shared PEP 792 quarantined set. This is how
    /// long a project quarantined on one node takes to be refused by the rest of
    /// the fleet; the node that received the quarantine refuses immediately. Every node
    /// also checks for a new advisory snapshot on this cadence. Two 1-key
    /// listings per node per interval, so raising it only matters on very large
    /// fleets. Kept separate from the audit sweep, which runs on
    /// `--reconcile-interval-secs` and can sit behind a 32 MB advisory refetch.
    #[arg(long, env = "PYPIRON_QUARANTINE_POLL_SECS", default_value = "30")]
    pub(crate) quarantine_poll_secs: u64,

    /// Seconds between periodic `_repl/` repair-note sweeps (multi-bucket only).
    /// Decoupled from `--worker-interval-secs`: notes exist only after a fan-out
    /// failure, and the sweep also fires immediately when an unhealthy bucket
    /// heals, so the 1 s tick never has to drive `_repl/` LISTs.
    #[arg(long, env = "PYPIRON_REPL_SWEEP_INTERVAL_SECS", default_value = "300")]
    pub(crate) repl_sweep_interval_secs: u64,

    /// Leader lease TTL in seconds (multi-node S3 only; sloppy by design)
    #[arg(long, env = "PYPIRON_LEASE_TTL_SECS", default_value = "30")]
    pub(crate) lease_ttl_secs: u64,

    /// Count per-package/version downloads per day into the S3-backed counter
    /// store (`_counters/`). A best-effort derived analytic — lossy by design,
    /// never truth. Adds a periodic small PUT per node (see
    /// docs/reference/configuration.md). On by default; disable with
    /// `--download-stats false` (or `PYPIRON_DOWNLOAD_STATS=false`).
    #[arg(long, env = "PYPIRON_DOWNLOAD_STATS", default_value_t = true, action = clap::ArgAction::Set)]
    pub(crate) download_stats: bool,

    /// Counter resolution (intra-day bucket width): a whole number of minutes
    /// dividing a day, e.g. `1d`, `1h`, `30m`, `2h`. Coarser is cheaper; changing
    /// it is non-destructive (old days keep their granularity).
    #[arg(long, env = "PYPIRON_COUNTERS_RESOLUTION", default_value = "1d")]
    pub(crate) counters_resolution: String,

    /// Seconds between counter flushes (every node). Lower = fresher and less
    /// loss on crash, at more S3 PUTs. The dominant cost knob.
    #[arg(
        long,
        env = "PYPIRON_COUNTERS_FLUSH_INTERVAL_SECS",
        default_value = "300"
    )]
    pub(crate) counters_flush_interval_secs: u64,

    /// Seconds between leader compaction passes (freeze finished days, prune).
    #[arg(
        long,
        env = "PYPIRON_COUNTERS_ROLLUP_INTERVAL_SECS",
        default_value = "3600"
    )]
    pub(crate) counters_rollup_interval_secs: u64,

    /// Staleness bound on the in-memory index/page caches, in seconds. Only
    /// matters multi-node: a node's own writes invalidate its caches exactly, so
    /// the TTL bounds how long ANOTHER node's index write can go unseen here.
    /// Single-node deployments can raise it freely to drop the once-per-TTL
    /// revalidation read.
    #[arg(long, env = "PYPIRON_INDEX_CACHE_TTL_SECS", default_value = "1")]
    pub(crate) index_cache_ttl_secs: u64,

    /// Days of per-day counter history to keep before deletion.
    #[arg(long, env = "PYPIRON_COUNTERS_RETENTION_DAYS", default_value = "90")]
    pub(crate) counters_retention_days: i64,

    /// Wait for the uploaded file to appear in the index before returning
    /// 200 (publish-then-install CI pipelines)
    #[arg(long, env = "PYPIRON_WAIT_ON_UPLOAD")]
    pub(crate) wait_on_upload: bool,

    /// Bound on the wait-on-upload poll, in seconds
    #[arg(long, env = "PYPIRON_WAIT_ON_UPLOAD_SECS", default_value = "10")]
    pub(crate) wait_on_upload_secs: u64,

    /// RAM budget for uploads in flight, in 64 MiB units. On an object-store
    /// backend an artifact at or under the 64 MiB single-PUT ceiling is read
    /// fully into memory before the conditional PUT (a larger one holds a ~41 MiB
    /// multipart window), so unbounded concurrent uploads can OOM a small node.
    /// Each upload is charged its own footprint, so the default of 4 (~256 MiB)
    /// admits four 64 MiB uploads or ~40 6 MiB ones at once. Only object-store
    /// backends are gated — disk hardlinks the spool and is never serialized.
    /// `0` means unbounded.
    #[arg(
        long,
        env = "PYPIRON_MAX_CONCURRENT_ARTIFACT_WRITES",
        default_value_t = crate::app::DEFAULT_MAX_CONCURRENT_ARTIFACT_WRITES
    )]
    pub(crate) max_concurrent_artifact_writes: u64,

    /// Accept uploads whose version string is not valid PEP 440 (legacy
    /// versions). Off by default: an unparseable version is refused at upload
    /// with a clear error, keeping malformed versions out of the store. It keys
    /// on the version string, not the file type — an .egg/.exe/.msi (or any
    /// wheel/sdist) with a valid PEP 440 version is still accepted; only a
    /// non-PEP-440 version is refused, and every modern build tool emits PEP 440.
    /// Turn this on to store legacy versions as before. Mirror uploads bypass
    /// this gate; they are governed by the syncing client's own
    /// `--allow-legacy-versions`.
    #[arg(long, env = "PYPIRON_ALLOW_LEGACY_VERSIONS")]
    pub(crate) allow_legacy_versions: bool,

    /// Address to bind the server to
    #[arg(long, env = "PYPIRON_BIND_ADDR", default_value = "0.0.0.0:8080")]
    pub(crate) bind_addr: String,

    /// Directory for upload spool files (defaults to the system temp dir).
    /// Point this at real disk on distros where /tmp is a RAM-backed tmpfs —
    /// otherwise large uploads spool into memory and defeat streaming.
    #[arg(long, env = "PYPIRON_SPOOL_DIR")]
    pub(crate) spool_dir: Option<std::path::PathBuf>,

    /// Read credential username — when set, the simple indexes and artifact
    /// downloads require basic auth (this credential, the uploader, or the
    /// admin all work). When unset, reads are public. A username may carry
    /// tags after a `+` (e.g. `reader+repo=org/repo`) that attribute traffic
    /// in /metrics and the request logs.
    #[arg(long, env = "PYPIRON_READ_USER")]
    pub(crate) read_user: Option<String>,

    /// Read credential password (see --read-user).
    #[arg(long, env = "PYPIRON_READ_PASS", hide_env_values = true)]
    pub(crate) read_pass: Option<String>,

    /// Secret key for signing short-lived install tokens. When set, clients may
    /// `POST /tokens` to mint a 5-minute bearer token (presented as basic-auth
    /// username `__token__`); when unset, token minting and verification are
    /// disabled. Tokens are stateless — the key must be identical across nodes,
    /// like the other credentials. At least 32 bytes, or startup refuses;
    /// generate one with `openssl rand -hex 32`.
    #[arg(long, env = "PYPIRON_TOKEN_SIGNING_KEY", hide_env_values = true)]
    pub(crate) token_signing_key: Option<String>,

    /// Serve unknown (non-private) packages on demand from this upstream
    /// simple index (e.g. https://pypi.org): package pages are answered from
    /// upstream metadata and artifacts are downloaded, verified, and cached
    /// in storage as `mirror`-origin packages on first request. Names claimed
    /// `private` (or reserved by --private-prefix / --private-pattern) never
    /// fall through. When a package
    /// scope is set (`--include-package`/`[mirror].include-packages`), only those names
    /// fall through and the rest are 404'd (fail-closed). Off by default.
    #[arg(long, env = "PYPIRON_PROXY_UPSTREAM")]
    pub(crate) proxy_upstream: Option<String>,

    /// Allow a plaintext `http://` proxy upstream. Off by default: over http a
    /// network MITM controls both the artifact bytes and the sha256 we verify
    /// them against, so the hash check stops being a security control.
    #[arg(long, env = "PYPIRON_ALLOW_INSECURE_UPSTREAM")]
    pub(crate) allow_insecure_upstream: bool,

    /// Start sending an uncached artifact this size or larger to the client
    /// while it is still downloading from upstream, instead of waiting for the
    /// whole file. The last bytes are held back until the sha256 check passes,
    /// so a complete download is always a verified one. Accepts sizes like
    /// `64MB` or `1GiB`; `off` waits for every file.
    #[arg(long, env = "PYPIRON_PROXY_STREAM_THRESHOLD", default_value = "16MiB")]
    pub(crate) proxy_stream_threshold: String,

    /// PEM bundle of extra CA certificates to trust for **upstream** TLS — the
    /// private root a corporate forwarding TLS proxy (a MITM appliance) presents.
    /// Augments the built-in roots (a direct fetch of public PyPI keeps working);
    /// it does not replace them. Applied to the proxy upstream fetch and the
    /// advisory feed/probe. Loaded fail-closed at startup: a missing or
    /// unparseable bundle refuses to start.
    #[arg(
        long = "upstream-ca-cert",
        env = "PYPIRON_UPSTREAM_CA_CERT",
        value_name = "PEM"
    )]
    pub(crate) upstream_ca_cert: Option<std::path::PathBuf>,

    /// Emit per-client `repo` attribution labels on `/metrics`
    /// (`pypiron_repo_requests_total`). Off by default: `/metrics` is
    /// unauthenticated, and the label is the repo a client names in its basic-auth
    /// username, so exposing it lets any scraper enumerate internal repo
    /// names.
    #[arg(long, env = "PYPIRON_METRICS_REPO_LABELS")]
    pub(crate) metrics_repo_labels: bool,

    /// Permit the proxy to fetch listing-derived URLs (artifact, `.metadata`,
    /// `.provenance`, redirect targets) whose host matches this exact value, even
    /// if it resolves to a private/internal address. Repeatable; comma-separated
    /// in the env var. Empty by default: only the configured upstream host is
    /// exempt. For a fully-internal deployment whose files live on a different
    /// private host than the index.
    #[arg(long, env = "PYPIRON_PROXY_ALLOW_HOST", value_delimiter = ',')]
    pub(crate) proxy_allow_host: Vec<String>,

    /// Permit the proxy to fetch listing-derived URLs whose IP falls in this
    /// CIDR (e.g. `10.0.0.0/8`), even though it is otherwise private. Repeatable;
    /// comma-separated in the env var. Empty by default. Same escape hatch as
    /// `--proxy-allow-host`, keyed by address range instead of host name.
    #[arg(long, env = "PYPIRON_PROXY_ALLOW_CIDR", value_delimiter = ',')]
    pub(crate) proxy_allow_cidr: Vec<String>,

    /// Advisory feed (OSV PyPI export): a URL or a local path. Powers malware
    /// blocking and the org audit. Defaults to the OSV PyPI export URL (the
    /// startup log names the URL it will poll); `""` disables the feature
    /// entirely. `Option` with no clap default so startup can tell an explicit
    /// setting (fail-closed if it can't produce a snapshot) from the default.
    #[arg(long, env = "PYPIRON_ADVISORY_FEED")]
    pub(crate) advisory_feed: Option<String>,

    /// Refuse to serve or cache artifacts whose (name, version) is in the feed's
    /// malware block set. Default true. An explicit `true` requires a snapshot
    /// source at startup — the feed, or a previously delivered `_advisories/`
    /// copy; `false` never does. `Option` with no clap default so an explicit
    /// `--malware-block true` is distinguishable from the default.
    #[arg(long, env = "PYPIRON_MALWARE_BLOCK", action = clap::ArgAction::Set)]
    pub(crate) malware_block: Option<bool>,

    /// How often (seconds) each node probes OSV's per-advisory feed to block a
    /// newly-published malware advisory within minutes, ahead of the daily feed
    /// refresh. Near-zero bandwidth (a conditional CSV GET that 304s most polls)
    /// and no persisted state. `0` disables; inert unless the feed is the OSV
    /// `all.zip` URL. Default 120.
    #[arg(long, env = "PYPIRON_MALWARE_PROBE_SECS", default_value_t = 120)]
    pub(crate) malware_probe_secs: u64,

    /// The slice of PyPI the proxy serves and caches — names included. The same
    /// mirror-selection surface as `sync`, set once and shared: a `[mirror]` table
    /// in pypiron.toml governs both. With a package scope, the proxy serves only
    /// those names (and matching versions) from upstream.
    #[command(flatten)]
    pub(crate) mirror: sync::MirrorArgs,
}

/// Did this arg come from the command line or an env var (as opposed to sitting
/// at its clap default)? This is how `[serve]` layers *under* CLI/env without
/// dropping clap's `[default: …]` hints: the file fills a knob only when the
/// user left it untouched. Panics only on a typo'd id — every id below is a real
/// `ServeArgs`/`StorageArgs` field.
pub fn arg_from_cli_or_env(m: &clap::ArgMatches, id: &str) -> bool {
    matches!(
        m.value_source(id),
        Some(clap::parser::ValueSource::CommandLine) | Some(clap::parser::ValueSource::EnvVariable)
    )
}

/// Parse a `[serve]` string into a clap value-enum, naming the table key on
/// error so a bad `storage = "s4"` reads clearly.
fn serve_value_enum<T: clap::ValueEnum>(key: &str, v: &str) -> Result<T> {
    <T as clap::ValueEnum>::from_str(v, true).map_err(|e| anyhow::anyhow!("[serve].{key}: {e}"))
}

/// Fold the `[serve]` table into the parsed CLI args. Defaulted/bool/enum knobs
/// take the file value only when the CLI/env didn't set them; `Option` knobs use
/// CLI/env-or-file. Secrets (credentials, the Azure access key) are never here —
/// they stay CLI/env only.
pub fn merge_serve_file(
    cli: &mut ServeArgs,
    f: &config::ServeConfig,
    m: &clap::ArgMatches,
) -> Result<()> {
    // Exhaustive on purpose: a `[serve]` key added to the struct does not
    // compile until it is folded in below (or handed to the storage helper), so
    // one can never parse cleanly and then be ignored.
    let config::ServeConfig {
        bind_addr,
        artifact_delivery,
        require_repo,
        access_log,
        access_log_format,
        trusted_proxy,
        login_cooldown_secs,
        proxy_upstream,
        allow_insecure_upstream,
        proxy_stream_threshold,
        proxy_allow_host,
        proxy_allow_cidr,
        upstream_ca_cert,
        node_region,
        advisory_feed,
        malware_block,
        malware_probe_secs,
        metrics_repo_labels,
        spool_dir,
        wait_on_upload,
        wait_on_upload_secs,
        max_concurrent_artifact_writes,
        allow_legacy_versions,
        worker_interval_secs,
        bucket_leave_failures,
        bucket_return_healthy_secs,
        fanout_grace_secs,
        intent_grace_secs,
        audit_on_boot,
        transparency,
        reconcile_interval_secs,
        quarantine_poll_secs,
        repl_sweep_interval_secs,
        lease_ttl_secs,
        download_stats,
        counters_resolution,
        counters_flush_interval_secs,
        counters_rollup_interval_secs,
        counters_retention_days,
        index_cache_ttl_secs,
        // Folded by `merge_storage_file`.
        data_dir: _,
        storage_prefix: _,
        buckets: _,
        s3_endpoint_url: _,
        s3_force_path_style: _,
        gcs_service_account_path: _,
        gcs_endpoint_url: _,
        azure_account: _,
        azure_endpoint_url: _,
        azure_use_emulator: _,
        bucket: _,
    } = f;
    macro_rules! fill {
        ($field:expr, $id:literal, $val:expr) => {
            if !arg_from_cli_or_env(m, $id) {
                if let Some(v) = $val {
                    $field = v;
                }
            }
        };
    }
    // Like `fill!`, but the file value is a string parsed into a value-enum
    // (`$key` names the table key in a parse error).
    macro_rules! fill_enum {
        ($field:expr, $id:literal, $key:literal, $val:expr) => {
            if !arg_from_cli_or_env(m, $id) {
                if let Some(v) = $val {
                    $field = serve_value_enum($key, v)?;
                }
            }
        };
    }

    // Server knobs (defaulted scalars / bools / enums).
    fill!(cli.bind_addr, "bind_addr", bind_addr.clone());
    fill_enum!(
        cli.artifact_delivery,
        "artifact_delivery",
        "artifact-delivery",
        artifact_delivery
    );
    fill_enum!(
        cli.require_repo,
        "require_repo",
        "require-repo",
        require_repo
    );
    fill!(cli.access_log, "access_log", *access_log);
    fill!(cli.trusted_proxy, "trusted_proxy", *trusted_proxy);
    fill!(
        cli.login_cooldown_secs,
        "login_cooldown_secs",
        *login_cooldown_secs
    );
    fill_enum!(
        cli.access_log_format,
        "access_log_format",
        "access-log-format",
        access_log_format
    );
    fill!(cli.wait_on_upload, "wait_on_upload", *wait_on_upload);
    fill!(
        cli.wait_on_upload_secs,
        "wait_on_upload_secs",
        *wait_on_upload_secs
    );
    fill!(
        cli.max_concurrent_artifact_writes,
        "max_concurrent_artifact_writes",
        *max_concurrent_artifact_writes
    );
    fill!(
        cli.allow_legacy_versions,
        "allow_legacy_versions",
        *allow_legacy_versions
    );
    fill!(
        cli.worker_interval_secs,
        "worker_interval_secs",
        *worker_interval_secs
    );
    fill!(
        cli.bucket_leave_failures,
        "bucket_leave_failures",
        *bucket_leave_failures
    );
    fill!(
        cli.bucket_return_healthy_secs,
        "bucket_return_healthy_secs",
        *bucket_return_healthy_secs
    );
    fill!(
        cli.fanout_grace_secs,
        "fanout_grace_secs",
        *fanout_grace_secs
    );
    fill!(
        cli.intent_grace_secs,
        "intent_grace_secs",
        *intent_grace_secs
    );
    fill!(cli.audit_on_boot, "audit_on_boot", *audit_on_boot);
    fill!(cli.transparency, "transparency", *transparency);
    fill!(
        cli.allow_insecure_upstream,
        "allow_insecure_upstream",
        *allow_insecure_upstream
    );
    fill!(
        cli.proxy_stream_threshold,
        "proxy_stream_threshold",
        proxy_stream_threshold.clone()
    );
    fill!(
        cli.metrics_repo_labels,
        "metrics_repo_labels",
        *metrics_repo_labels
    );
    fill!(
        cli.reconcile_interval_secs,
        "reconcile_interval_secs",
        *reconcile_interval_secs
    );
    fill!(
        cli.quarantine_poll_secs,
        "quarantine_poll_secs",
        *quarantine_poll_secs
    );
    fill!(
        cli.malware_probe_secs,
        "malware_probe_secs",
        *malware_probe_secs
    );
    fill!(
        cli.repl_sweep_interval_secs,
        "repl_sweep_interval_secs",
        *repl_sweep_interval_secs
    );
    fill!(cli.lease_ttl_secs, "lease_ttl_secs", *lease_ttl_secs);
    fill!(cli.download_stats, "download_stats", *download_stats);
    fill!(
        cli.counters_resolution,
        "counters_resolution",
        counters_resolution.clone()
    );
    fill!(
        cli.counters_flush_interval_secs,
        "counters_flush_interval_secs",
        *counters_flush_interval_secs
    );
    fill!(
        cli.counters_rollup_interval_secs,
        "counters_rollup_interval_secs",
        *counters_rollup_interval_secs
    );
    fill!(
        cli.index_cache_ttl_secs,
        "index_cache_ttl_secs",
        *index_cache_ttl_secs
    );
    fill!(
        cli.counters_retention_days,
        "counters_retention_days",
        *counters_retention_days
    );

    // Server-only Option knobs: CLI/env wins when present, else the file.
    cli.proxy_upstream = cli.proxy_upstream.take().or(proxy_upstream.clone());
    cli.spool_dir = cli.spool_dir.take().or(spool_dir.clone());
    cli.advisory_feed = cli.advisory_feed.take().or(advisory_feed.clone());
    cli.malware_block = cli.malware_block.or(*malware_block);
    cli.upstream_ca_cert = cli.upstream_ca_cert.take().or(upstream_ca_cert.clone());
    cli.node_region = cli.node_region.take().or(node_region.clone());
    // Lists: like `buckets`, the file fills in only when CLI/env gave none.
    if cli.proxy_allow_host.is_empty() {
        if let Some(list) = proxy_allow_host {
            cli.proxy_allow_host = list.clone();
        }
    }
    if cli.proxy_allow_cidr.is_empty() {
        if let Some(list) = proxy_allow_cidr {
            cli.proxy_allow_cidr = list.clone();
        }
    }

    // Storage selection is shared with the maintenance commands, so it lives in
    // its own helper.
    merge_storage_file(&mut cli.storage, f, m)
}

/// Fold the storage-selection knobs from `[serve]` into a [`StorageArgs`]. The
/// `[serve]` table is the one place storage is configured; the server *and* the
/// maintenance commands (verify-index, rebuild-index) read it from here, so a
/// `pypiron.toml`-only operator points all of them at the same backend. CLI/env
/// still wins over the file. Credentials/cloud keys never live in the file.
fn merge_storage_file(
    storage: &mut StorageArgs,
    f: &config::ServeConfig,
    m: &clap::ArgMatches,
) -> Result<()> {
    if !arg_from_cli_or_env(m, "s3_force_path_style") {
        if let Some(v) = f.s3_force_path_style {
            storage.s3_force_path_style = v;
        }
    }
    if !arg_from_cli_or_env(m, "azure_use_emulator") {
        if let Some(v) = f.azure_use_emulator {
            storage.azure_use_emulator = v;
        }
    }
    storage.data_dir = storage.data_dir.take().or(f.data_dir.clone());
    storage.storage_prefix = storage.storage_prefix.take().or(f.storage_prefix.clone());
    // The `buckets` list comes from the file only when CLI/env supplied none —
    // CLI/env always wins.
    if storage.buckets.is_empty() {
        if let Some(list) = &f.buckets {
            storage.buckets = list.clone();
        }
    }
    storage.s3_endpoint_url = storage.s3_endpoint_url.take().or(f.s3_endpoint_url.clone());
    storage.gcs_service_account_path = storage
        .gcs_service_account_path
        .take()
        .or(f.gcs_service_account_path.clone());
    storage.gcs_endpoint_url = storage
        .gcs_endpoint_url
        .take()
        .or(f.gcs_endpoint_url.clone());
    storage.azure_account = storage.azure_account.take().or(f.azure_account.clone());
    storage.azure_endpoint_url = storage
        .azure_endpoint_url
        .take()
        .or(f.azure_endpoint_url.clone());
    // Per-bucket overrides are TOML-only (no CLI/env form), so they come from the
    // file whenever the file has them. All six `StorageArgs` embeds fold the same
    // `[serve]` table here, so serve and the maintenance commands resolve the
    // identical per-bucket config.
    if storage.overrides.is_empty() {
        if let Some(map) = &f.bucket {
            storage.overrides = map.clone();
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Only the pattern *file* has a comment/blank-line syntax. An inline or
    /// TOML entry that would be refused by `PrivatePattern::parse` must refuse
    /// startup, never vanish: a reserved name that silently isn't is the
    /// dependency-confusion hole the knob exists to close.
    #[test]
    fn inline_and_toml_private_patterns_are_parsed_strictly() {
        let file = config::ConfigFile::default();
        for bad in ["#bolt", "", "  "] {
            let args = PrivateArgs {
                private_pattern: vec!["acme-*".into(), bad.into()],
                ..PrivateArgs::default()
            };
            assert!(args.resolve(&file).is_err(), "inline {bad:?}");
        }
        for bad in ["#bolt", ""] {
            let file = config::ConfigFile {
                private_patterns: Some(vec!["acme-*".into(), bad.into()]),
                ..config::ConfigFile::default()
            };
            assert!(
                PrivateArgs::default().resolve(&file).is_err(),
                "toml {bad:?}"
            );
        }
    }

    #[test]
    fn loopback_health_url_defaults_and_follows_bind_port() {
        let url = |bind| loopback_health_url(bind).unwrap();
        // Unset → default port.
        assert_eq!(url(None), "http://127.0.0.1:8080/health");
        // The bind port is honored; the bind host is ignored (always loopback).
        assert_eq!(url(Some("0.0.0.0:9000")), "http://127.0.0.1:9000/health");
        assert_eq!(url(Some("[::]:7000")), "http://127.0.0.1:7000/health");
        assert_eq!(url(Some("localhost:9000")), "http://127.0.0.1:9000/health");
        // No readable port is an error, never a silent probe of 8080.
        assert!(loopback_health_url(Some("not-an-addr")).is_err());
    }

    #[test]
    fn git_remote_userinfo_never_reaches_the_token_payload() {
        // A credential embedded in the remote outlives the 300s token; the
        // payload is signed, not encrypted, so it must not be in there.
        let stripped = strip_url_userinfo("https://someone:ghp_secret@github.com/o/r.git");
        assert_eq!(stripped, "https://github.com/o/r.git");
        assert!(!stripped.contains("ghp_secret") && !stripped.contains('@'));
        assert_eq!(
            strip_url_userinfo("https://x-access-token:ghs_tok@gitlab.com/g/p"),
            "https://gitlab.com/g/p"
        );
        // A username with no password goes too — it is still an identity leak.
        assert_eq!(
            strip_url_userinfo("ssh://git@github.com/o/r.git"),
            "ssh://github.com/o/r.git"
        );
        // Credential-free URLs survive intact.
        assert_eq!(
            strip_url_userinfo("  https://github.com/o/r.git  "),
            "https://github.com/o/r.git"
        );
        // scp-style and plain paths are not URLs: returned unchanged, no panic.
        assert_eq!(
            strip_url_userinfo("git@github.com:o/r.git"),
            "git@github.com:o/r.git"
        );
        assert_eq!(strip_url_userinfo("/srv/git/r.git"), "/srv/git/r.git");
        assert_eq!(strip_url_userinfo(""), "");
    }

    #[tokio::test]
    async fn migrate_recheck_reports_notes_planted_after_the_precheck() {
        use crate::storage::test_support::InMemStorage;
        let kept = Arc::new(InMemStorage::default());
        let gone = Arc::new(InMemStorage::default());
        let handle = |name: &str, storage: &Arc<InMemStorage>| BucketHandle {
            storage: storage.clone(),
            name: name.to_string(),
        };
        let kept_list = [handle("a", &kept)];
        let removed_list = [handle("c", &gone)];
        let never = |_: &anyhow::Error| false;
        assert!(
            repl_notes_after_commit(&kept_list, &[], &removed_list, &never)
                .await
                .is_empty()
        );

        // A node still running under the old list writes a note on each side.
        let tag = crate::counters::bucket_tag("a");
        kept.insert(&format!("_repl/{tag}/p/p-1.whl!x"), Vec::new());
        gone.insert(&format!("_repl/{tag}/q/q-1.whl!y"), Vec::new());
        let problems = repl_notes_after_commit(&kept_list, &[], &removed_list, &never).await;
        assert_eq!(problems.len(), 2, "{problems:?}");
        assert!(
            problems[0].starts_with("bucket 'a' holds note"),
            "{problems:?}"
        );
        assert!(
            problems[1].starts_with("removed bucket 'c' holds note"),
            "{problems:?}"
        );

        // A removed bucket that cannot be re-checked is a problem, never a pass.
        gone.fail_lists_of("_repl/");
        let all_down = |_: &anyhow::Error| true;
        let problems = repl_notes_after_commit(&[], &[], &removed_list, &all_down).await;
        assert_eq!(problems.len(), 1, "{problems:?}");
        assert!(
            problems[0].contains("could not re-check removed bucket 'c'"),
            "{problems:?}"
        );

        // A kept bucket the pre-check could not reach may hold an old note: it
        // is no evidence of a running node.
        assert!(repl_notes_after_commit(&kept_list, &[0], &[], &never)
            .await
            .is_empty());
    }

    fn parse_serve(args: &[&str]) -> ServeArgs {
        let mut full = vec!["pypiron", "serve"];
        full.extend_from_slice(args);
        match Cli::try_parse_from(full).expect("serve args parse").command {
            Some(Commands::Serve(serve)) => *serve,
            other => panic!("expected serve, got {other:?}"),
        }
    }

    #[test]
    fn max_concurrent_artifact_writes_defaults_to_four_and_takes_an_override() {
        assert_eq!(
            parse_serve(&[]).max_concurrent_artifact_writes,
            crate::app::DEFAULT_MAX_CONCURRENT_ARTIFACT_WRITES
        );
        assert_eq!(
            parse_serve(&["--max-concurrent-artifact-writes", "16"]).max_concurrent_artifact_writes,
            16
        );
        // `0` is accepted and means unbounded (resolved in app::artifact_write_semaphore).
        assert_eq!(
            parse_serve(&["--max-concurrent-artifact-writes", "0"]).max_concurrent_artifact_writes,
            0
        );
    }
}
