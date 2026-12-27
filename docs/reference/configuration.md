---
description: Every pypiron flag, PYPIRON_ environment variable, and pypiron.toml setting for running a self-hosted PyPI server, with defaults and precedence.
---

# Configuration

Configure pypiron with flags, `PYPIRON_*` environment variables, or
`pypiron.toml`.

Precedence: **CLI > environment > file > defaults**.

## Global

| Flag | Env | Default | Meaning |
| --- | --- | --- | --- |
| `--config PATH` | `PYPIRON_CONFIG` | `./pypiron.toml` when present | Config file. Read by every command. |
| `--log-format text\|json` | `PYPIRON_LOG_FORMAT` | `text` | Human logs or one JSON object per line. Also top-level `log-format`. |

## `pypiron.toml`

```bash
pypiron config init > pypiron.toml
```

The generated file is fully commented. A small real config looks like this:

```toml
private-prefix = "acme"

[serve]
bind-addr = "0.0.0.0:8080"
buckets = ["s3://acme-pypiron@us-east-1"]
proxy-upstream = "https://pypi.org"

[mirror]
exclude-newer = "7 days"
include-format = ["wheel"]

[sync]
to = "http://localhost:8080"
```

Sections:

| Section | Owns |
| --- | --- |
| top level | `log-format`, `private-prefix`, `private-patterns`, `private-patterns-from` |
| `[serve]` | server, proxy, storage, counters, logs |
| `[mirror]` | package and file selection shared by proxy and sync |
| `[sync]` | destination and sync worker settings |

Every `serve` and `sync` flag below is also a `[serve]` or `[sync]` key with
the same name, minus the `--`. The exceptions stay in CLI/env: the serve
credentials (`--admin-user`, `--admin-pass`, `--uploader-user`,
`--uploader-pass`, `--read-user`, `--read-pass`, `--token-signing-key`,
`--azure-access-key`), `--config` itself, and the one-shot sync switches
`--dry-run`, `--full`, `--list-legacy-skips`, `--no-progress`, and `--repair-upload-times`.
`sync.admin-pass` exists for closed deployment files, but env is cleaner:
`PYPIRON_SYNC_ADMIN_PASS`.

## Storage

Disk is the default. Use `--buckets` for S3, GCS, Azure, or compatible object
storage. Buckets must already exist.

| Flag | Env | Default | Meaning |
| --- | --- | --- | --- |
| `--buckets URI,...` | `PYPIRON_BUCKETS` | none (disk) | One or more bucket URIs, any mix of backends, in preference order. Unset means disk. |
| `--data-dir PATH` | `PYPIRON_DATA_DIR` | `~/.pypiron/packages` | Disk root. Ignored when `--buckets` is set. |
| `--storage-prefix PREFIX` | `PYPIRON_STORAGE_PREFIX` | none | Keep everything under one subtree, so pypiron can share a bucket. |

### One bucket

```
pypiron serve --buckets s3://acme-pypiron
```

Credentials come from the backend's native chain. The file form is:

```toml
[serve]
buckets = ["s3://acme-pypiron"]
```

Each URI has a scheme and may include `@region`:

- `s3://name` or `s3://name@region` — S3 bucket.
- `gs://name` or `gs://name@region` — GCS bucket.
- `az://container` or `az://container@region` — Azure blob container.

On S3, `@region` selects the signing region. With several buckets, it also
selects the nearest read bucket.

### Credentials by backend

Half-configured credentials make startup fail.

- **S3** — the standard AWS chain: env vars, web identity, instance role, task
  role.
- **GCS** — a service-account key (`--gcs-service-account-path`) enables
  presigned redirects; without one, pypiron uses Application Default Credentials
  and downloads stream through the node.
- **Azure** — the account access key (`--azure-access-key`) enables presigned
  (SAS) redirects.

### Backend-wide settings

These apply to every bucket of the same backend:

| Flag | Env | Default | Meaning |
| --- | --- | --- | --- |
| `--s3-endpoint-url URL` | `PYPIRON_S3_ENDPOINT_URL` | none | S3-compatible endpoint (MinIO et al.); every `s3://` bucket. The store must enforce conditional writes (`If-None-Match`, `If-Match`); the server checks at startup and refuses one that ignores them. A store it cannot write to at startup (read-only, over quota, briefly away) still starts and serves, with a warning. Set `AWS_DISABLE_BULK_DELETE=true` if the store lacks multi-object delete. |
| `--s3-force-path-style` | `PYPIRON_S3_FORCE_PATH_STYLE` | `false` | Path-style addressing; every `s3://` bucket. |
| `--gcs-service-account-path PATH` | `PYPIRON_GCS_SERVICE_ACCOUNT_PATH` | none | GCS service-account JSON key. Enables presigned redirects. |
| `--gcs-endpoint-url URL` | `PYPIRON_GCS_ENDPOINT_URL` | none | GCS local emulator or custom endpoint. |
| `--azure-account NAME` | `PYPIRON_AZURE_ACCOUNT` | none | Azure storage account. |
| `--azure-access-key KEY` | `PYPIRON_AZURE_ACCESS_KEY` | none | Azure account key; enables signed (SAS) URLs. CLI/env only, never in the file. |
| `--azure-endpoint-url URL` | `PYPIRON_AZURE_ENDPOINT_URL` | none | Azurite or custom endpoint. |
| `--azure-use-emulator` | `PYPIRON_AZURE_USE_EMULATOR` | `false` | Use Azurite defaults. |

### Per-bucket overrides

Use `[serve.bucket."URI"]` when buckets need different endpoints or
credentials. These overrides are TOML-only.

```toml
[serve]
buckets = ["s3://iron-east@us-east-1", "s3://minio-cache"]

[serve.bucket."s3://minio-cache"]
endpoint-url = "http://minio.internal:9000"
force-path-style = true
env-prefix = "MINIO_CACHE_"   # reads MINIO_CACHE_AWS_ACCESS_KEY_ID / ..._AWS_SECRET_ACCESS_KEY
```

The key matches `scheme://name`; any `@region` is ignored.

| Field | Schemes | Meaning |
| --- | --- | --- |
| `endpoint-url` | any | Endpoint for this bucket, overriding the backend-wide flag. An `http://` value allows plaintext. |
| `force-path-style` | s3 | Path-style addressing for this bucket. |
| `env-prefix` | s3, azure | Names the env vars holding this bucket's credentials (below). |
| `service-account-path` | gcs | Service-account JSON key for this bucket. Also enables presigned redirects for it. |
| `account` | azure | Storage account for this bucket. |

`env-prefix` names environment variables; it does not store a secret:

- **S3** — `<PREFIX>AWS_ACCESS_KEY_ID`, `<PREFIX>AWS_SECRET_ACCESS_KEY`, and
  optional `<PREFIX>AWS_SESSION_TOKEN`.
- **Azure** — `<PREFIX>AZURE_ACCESS_KEY`.
- **GCS** has no `env-prefix`: its credential is a key file, so use
  `service-account-path` instead.

pypiron refuses startup when:

- An override keyed to a bucket not in `--buckets` fails, listing the valid
  buckets (typo protection).
- An `env-prefix` with only one credential half set — or neither — fails: a
  scoped credential was promised and isn't fully there.
- A field used on the wrong scheme fails, naming the field and bucket.

### Sharing a bucket

`--storage-prefix pypi` keeps all keys under `pypi/`. This lets pypiron share a
bucket and lets separate servers use different prefixes. On disk, it creates a
subdirectory under `--data-dir`. Choose the prefix before loading packages;
changing it points the server at a different, initially empty key space.

### Multiple regions and clouds

| Flag | Env | Default | Meaning |
| --- | --- | --- | --- |
| `--buckets URI,...` | `PYPIRON_BUCKETS` | none | Bucket URIs in preference order, any mix of backends. Enables cross-region and cross-cloud replication and failover. |

Give every node the same ordered bucket list. The first bucket is preferred:

```
pypiron serve --buckets s3://iron-east@us-east-1,s3://iron-west@us-west-2
PYPIRON_BUCKETS=s3://iron-east@us-east-1,s3://iron-west@us-west-2
```

`@region` keeps reads local; on S3 it also selects the signing region. Mixed
backends are supported. With more than one bucket:

- Private uploads, synced packages, and proxy-cached packages replicate to
  every bucket. Budget the stored corpus once per bucket.
- An upload waits for every healthy bucket. A failed bucket catches up from a
  repair record after it recovers. If pypiron cannot save that record, it
  returns `503`.
- Compatible buckets use their provider's server-side copy operation. Other
  pairs stream through the node. Startup logs `transport=copy` or
  `transport=stream` for each pair.
- Keep encryption modes consistent to preserve server-side copy. Mixed modes
  fall back to verified streaming.
- Deleting a proxy-cached or synced file returns `409`; distributed cache
  eviction is not supported.

[Multi-region deployment and recovery](../guides/multi-region.md)

## Server

| Flag | Env | Default | Meaning |
| --- | --- | --- | --- |
| `--bind-addr ADDR` | `PYPIRON_BIND_ADDR` | `0.0.0.0:8080` | Listen address. |
| `--admin-user USER` | `PYPIRON_ADMIN_USER` | `admin` | Admin username. |
| `--admin-pass PASS` | `PYPIRON_ADMIN_PASS` | none | Enables publish, mirror, delete, yank. |
| `--uploader-user USER` | `PYPIRON_UPLOADER_USER` | none | Upload-only username. |
| `--uploader-pass PASS` | `PYPIRON_UPLOADER_PASS` | none | Upload-only password. |
| `--read-user USER` | `PYPIRON_READ_USER` | none | Optional read username. |
| `--read-pass PASS` | `PYPIRON_READ_PASS` | none | Optional read password. |
| `--private-prefix PREFIX` | `PYPIRON_PRIVATE_PREFIX` | none | Reserve `PREFIX` and `PREFIX-*` for private packages. [Details](#reserved-private-names). |
| `--private-pattern PATTERN` | `PYPIRON_PRIVATE_PATTERN` | none | Reserve every name matching `PATTERN` for private packages. Repeatable; comma-separated in the env var. Also top-level `private-patterns`. |
| `--private-patterns-from FILE` | `PYPIRON_PRIVATE_PATTERNS_FROM` | none | Read patterns from `FILE`, one per line. Blank lines and `#` comments are ignored. Also top-level `private-patterns-from`, resolved next to the config file. |
| `--proxy-upstream URL` | `PYPIRON_PROXY_UPSTREAM` | none | On-demand mirror source, usually `https://pypi.org`. |
| `--allow-insecure-upstream` | `PYPIRON_ALLOW_INSECURE_UPSTREAM` | `false` | Permit a plaintext `http://` proxy upstream. This exposes both bytes and their claimed hash to interception. |
| `--proxy-stream-threshold SIZE` | `PYPIRON_PROXY_STREAM_THRESHOLD` | `16MiB` | Stream an uncached file at or above this size while fetching it. The last `64KiB` waits for hash verification. Accepts `64MB`, `1GiB`, etc.; minimum `64KiB`; `off` buffers every file. |
| `--proxy-allow-host HOST` | `PYPIRON_PROXY_ALLOW_HOST` | none | Permit the proxy to fetch listing-derived URLs (artifact, `.metadata`, `.provenance`, redirect targets) whose host matches `HOST` exactly, even if it resolves to a private address. Repeatable; comma-separated in the env var. Only the configured upstream host is exempt otherwise. |
| `--proxy-allow-cidr CIDR` | `PYPIRON_PROXY_ALLOW_CIDR` | none | Like `--proxy-allow-host`, but permits any target IP inside `CIDR` (e.g. `10.0.0.0/8`). Repeatable; comma-separated in the env var. |
| `--upstream-ca-cert PEM` | `PYPIRON_UPSTREAM_CA_CERT` | none | Extra CA certificates for proxy, sync-source, and advisory TLS. Adds to built-in roots. A missing or invalid bundle refuses startup. [Proxy setup](#behind-a-forward-proxy-or-tls-interception). |
| `--advisory-feed URL\|PATH` | `PYPIRON_ADVISORY_FEED` | OSV PyPI export | Feed for malware blocking and the org audit: a URL or local path to the [OSV](https://osv.dev) PyPI advisory export. Defaults to `https://osv-vulnerabilities.storage.googleapis.com/PyPI/all.zip` (named in the startup log); a URL fetch honors `HTTP(S)_PROXY`. `""` disables both features. |
| `--malware-block true\|false` | `PYPIRON_MALWARE_BLOCK` | `true` | Refuse public files named by OSV `MAL-*` advisories. The binary includes a first-boot block set; a live or synced snapshot replaces it. An explicit `true`, or an explicit `--advisory-feed` with blocking on, refuses startup until a live or stored snapshot loads; `false` never waits on one. Does not control PEP 792 quarantine. |
| `--malware-probe-secs N` | `PYPIRON_MALWARE_PROBE_SECS` | `120` | Check OSV for new malware between daily snapshots. `0` disables. Requires malware blocking and the standard OSV `all.zip` feed. |
| `--metrics-repo-labels` | `PYPIRON_METRICS_REPO_LABELS` | `false` | Attach per-client `repo` labels to `/metrics`. Off by default: `/metrics` is unauthenticated and the label is the repo from [username tags](#username-tags) or an [install token](#install-tokens), so exposing it lets any scraper list internal repo names. |
| `--spool-dir PATH` | `PYPIRON_SPOOL_DIR` | system temp | Upload/proxy spool directory. Spool files a crash left behind are removed once they are a day old. A first proxy download that would leave less than 1 GiB free here (5% on a disk under 20 GiB), counting downloads already running, gets a `503` with `Retry-After`, which pip and uv retry. |
| `--artifact-delivery auto\|redirect\|stream` | `PYPIRON_ARTIFACT_DELIVERY` | `auto` | Redirect object-store downloads for compatible clients or stream through the server. A first uncached proxy download may stream under `--proxy-stream-threshold`. A client can [ask to be streamed](#clients-that-cannot-reach-the-bucket). |
| `--require-repo off\|report\|enforce` | `PYPIRON_REQUIRE_REPO` | `off` | Require installs to [name their repo](#requiring-a-repo). `report` counts index requests that name none; `enforce` refuses them with `428`. |
| `--wait-on-upload` | `PYPIRON_WAIT_ON_UPLOAD` | `false` | Wait for index visibility before upload returns. An upload the index will not list (a quarantined project, an excluded release) returns at once. |
| `--wait-on-upload-secs N` | `PYPIRON_WAIT_ON_UPLOAD_SECS` | `10` | Bound for that wait. |
| `--max-concurrent-artifact-writes N` | `PYPIRON_MAX_CONCURRENT_ARTIFACT_WRITES` | `4` | Memory for object-store uploads in progress, in `64MiB` units. The default of `4` caps it at about `256MiB`: four `64MiB` files at once, or about 40 files of `6MiB`. Uploads beyond it wait their turn. Disk storage has no limit; `0` removes it. |
| `--allow-legacy-versions` | `PYPIRON_ALLOW_LEGACY_VERSIONS` | `false` | Accept direct uploads with non-PEP-440 versions. File type is irrelevant. Sync has a separate flag below. |
| `--access-log` | `PYPIRON_ACCESS_LOG` | `false` | Log reads too, not only mutations. |
| `--access-log-format structured\|clf` | `PYPIRON_ACCESS_LOG_FORMAT` | `structured` | Structured logs or Combined Log Format. |
| `--trusted-proxy` | `PYPIRON_TRUSTED_PROXY` | `false` | Honor `X-Forwarded-For`/`X-Real-IP`. Enable only behind a proxy that replaces these headers; otherwise callers can forge their logged address. One proxy hop only: pypiron uses the last `X-Forwarded-For` address, so behind two proxies every client shares the outer proxy's address. [Login throttling](../security.md#login-throttling). |
| `--login-cooldown-secs N` | `PYPIRON_LOGIN_COOLDOWN_SECS` | `300` | Lock one address for this long after five failed logins, including ones sent at the same time; returns `429` with `Retry-After`. Per instance; IPv6 groups by `/64`; `0` disables. |
| `--worker-interval-secs N` | `PYPIRON_WORKER_INTERVAL_SECS` | `1` | Index, replication, and bucket-health poll cadence. |
| `--bucket-leave-failures N` | `PYPIRON_BUCKET_LEAVE_FAILURES` | `3` | Consecutive timeout (including 408), connection, or 5xx failures before selecting the next bucket. |
| `--bucket-return-healthy-secs N` | `PYPIRON_BUCKET_RETURN_HEALTHY_SECS` | `300` | Healthy time required before returning to a preferred bucket. Startup warns when this may be shorter than catch-up confirmation. |
| `--node-region LABEL` | `PYPIRON_NODE_REGION` | detected | This node's region, matched against bucket `@region` labels to choose the bucket it reads from. Cloud nodes detect it automatically (AWS/GCP/Azure); set it for on-prem or MinIO. Steers reads only, never writes. Multi-bucket only. |
| `--fanout-grace-secs N` | `PYPIRON_FANOUT_GRACE_SECS` | `30` | Grace a lagging secondary bucket gets on upload before pypiron records a repair and returns. One slow bucket adds at most this to a publish. Multi-bucket only. |
| `--repl-sweep-interval-secs N` | `PYPIRON_REPL_SWEEP_INTERVAL_SECS` | `300` | Backstop interval for draining pending cross-bucket repairs. Repairs also drain the moment a bucket recovers. Multi-bucket only. |
| `--intent-grace-secs N` | `PYPIRON_INTENT_GRACE_SECS` | `900` | Grace for an upload or cross-bucket package operation. Minimum `3`; maximum `9223372036854775807`. |
| `--audit-on-boot true\|false` | `PYPIRON_AUDIT_ON_BOOT` | `true` | Run the consistency check on boot: indexes against stored files, buckets against each other. |
| `--reconcile-interval-secs N` | `PYPIRON_RECONCILE_INTERVAL_SECS` | `86400` | How often that check repeats. |
| `--quarantine-poll-secs N` | `PYPIRON_QUARANTINE_POLL_SECS` | `30` | Maximum delay before other nodes adopt a project quarantine or a new advisory snapshot. The receiving node refuses immediately. Two small listings per node per interval. |
| `--transparency true\|false` | `PYPIRON_TRANSPARENCY` | `true` | Record each audit's file hashes under `_transparency/`; `pypiron verify-chain` reads the records. Off stops new records only. |
| `--lease-ttl-secs N` | `PYPIRON_LEASE_TTL_SECS` | `30` | Multi-node leader lease TTL. |
| `--download-stats true\|false` | `PYPIRON_DOWNLOAD_STATS` | `true` | Count package downloads. |
| `--counters-resolution DUR` | `PYPIRON_COUNTERS_RESOLUTION` | `1d` | Counter bucket width: `1d`, `1h`, `30m`, `2h`, etc. |
| `--counters-flush-interval-secs N` | `PYPIRON_COUNTERS_FLUSH_INTERVAL_SECS` | `300` | Counter flush cadence. Keep it well under a day: counts written after their day is totalled are discarded. |
| `--counters-rollup-interval-secs N` | `PYPIRON_COUNTERS_ROLLUP_INTERVAL_SECS` | `3600` | Finished-day compaction cadence. |
| `--counters-retention-days N` | `PYPIRON_COUNTERS_RETENTION_DAYS` | `90` | Counter retention. |
| `--index-cache-ttl-secs N` | `PYPIRON_INDEX_CACHE_TTL_SECS` | `1` | Refresh interval for in-memory index/page caches. Local rebuilds clear cached entries. An index read already in progress can restore older results for another TTL, even on a single node; keep this short when new releases must appear promptly. |
| `--token-signing-key KEY` | `PYPIRON_TOKEN_SIGNING_KEY` | none | Enables 5-minute install tokens. Must be at least 32 bytes, or startup fails; generate one with `openssl rand -hex 32`. |

No write credential means read-only. No read credential means installs are open
to the network. Half-configured credentials refuse startup.

### Username tags

A client can tell pypiron about itself in the index username. Everything after
a `+` is a comma-separated list of `key=value` tags; the part before it is the
username that authenticates.

```sh
export UV_INDEX_CORP_USERNAME="ci+repo=acme/billing-api,delivery=stream"
```

`CORP` is the index's `name` in `pyproject.toml`, upper-cased. No password is
needed on a server with open reads. The tags reach every request and never
appear in `uv.lock`, so a shared lockfile keeps working with
`uv sync --locked`.

| Tag | Effect |
|---|---|
| `repo=acme/billing-api` | Attributes the traffic to a repo: in the access log and, with `--metrics-repo-labels`, in `/metrics`. |
| `commit=eb35ed7` | Recorded in the access log. |
| `delivery=stream` | Downloads come from pypiron instead of a redirect to object storage. |
| `x-<name>=<value>` | Your own metadata, recorded in the access log. |

Keys use letters, digits, `-` and `_`; values also allow `.` and `/`. A
username cannot contain `:`, so write a repo URL without its scheme:
`repo=github.com/acme/billing-api`. The whole list is limited to 256 bytes.

A misspelt key, a key that is neither listed above nor starts with `x-`, or a
bad value is refused with `400` and the reason in the status line, which uv
prints:

```text
HTTP status client error (400 Bad index username: unknown key delivry (custom keys start with x-))
```

Behind a proxy that speaks HTTP/2 to clients the reason is not shown; it is
always in the response body.

pip takes the tags from the index URL, with `/` written as `%2F`:

```sh
pip install --index-url "https://ci+repo=acme%2Fbilling-api@pypi.example.com/simple" requests
```

pip sends them on every request. It reports a refusal (this `400`, or the
`428` below) as "No matching distribution found"; run it with `-vv` to see the
reason.

In CI, fill the tags from the job's environment:

```sh
export UV_INDEX_CORP_USERNAME="ci+repo=github.com/$GITHUB_REPOSITORY,commit=$GITHUB_SHA"
```

When reads require a credential, `/metrics` counts a repo only on requests
whose credential is accepted.

### Requiring a repo

`--require-repo` makes every install say which repo it is for, so traffic can
be attributed. Roll it out in three steps.

1. **Add the repo to each project.** One committed line covers every developer
   and CI job. Write `/` as `%2F` inside a URL:

    ```toml
    [[tool.uv.index]]
    name = "corp"
    url = "https://ci+repo=acme%2Fbilling-api@pypi.example.com/simple"
    ```

    The `UV_INDEX_CORP_USERNAME` form above works too, and an
    [install token](#install-tokens) minted inside a repo already carries it.

2. **Run with `--require-repo report`.** Nothing is refused.
   `pypiron_repo_missing_total` counts index requests that name no repo; with
   `--access-log`, those are the `/simple/` lines with no `repo=` in `tags`.

3. **Switch to `--require-repo enforce`** once the count stops rising. An
   install that names no repo now fails at once, and uv prints why:

    ```text
    HTTP status client error (428 Repo required: add repo= to the index username)
    ```

Only index and file downloads are checked. Uploads, the web pages, `/health`
and `/metrics` are not. On a server whose reads need a credential, a request
without a valid one still gets `401` first.

With the repo in the index URL, uv sends it on a file download only after the
server has refused that download once, so under `enforce` each one shows up as
a `428` followed by a `200`. Expect the `4xx` count for `route="files"` in
`pypiron_http_requests_total` to rise accordingly; clients that use the
environment variable do not cause it.

The repo is what the client says it is. Only an install token's repo is
checked by the server.

### Clients that cannot reach the bucket

With `auto` or `redirect` delivery, uv downloads wheels straight from object
storage. A machine that can reach pypiron but not the bucket resolves
dependencies and then fails on the first download. Add `delivery=stream` to
the index username on that machine to get the bytes from pypiron instead:

```sh
export UV_INDEX_CORP_USERNAME="ci+delivery=stream"
```

Every other client keeps downloading from the bucket.

Use the environment variable, not a username inside the index URL: uv does not
send a URL's username on wheel downloads from a server with open reads.

`pypiron_storage_ops_total` reports backend reads, writes, lists, and deletes.
With the advisory feed enabled, use
`pypiron_advisory_snapshot_age_seconds`,
`pypiron_advisory_last_refresh_age_seconds`, and
`pypiron_malware_probe_age_seconds` to alert on stale data or failed polling.
Until a server loads its first live feed, the snapshot age reports how old the
block list bundled in the binary is, so the same alert fires for a server that
never gets a feed. Give that alert a `for:` window of at least 15 minutes so a
restart doesn't page while the first feed downloads.
`pypiron_blocked_downloads_total` counts refused malware downloads.
`pypiron_malware_probe_skipped_total` counts new malware advisories a node
could not read after several tries; each is blocked once OSV updates it or a
newer daily snapshot includes it. An outage at OSV (timeouts, `5xx`, `429`)
never counts as a try: the node keeps retrying, and while no advisory reads,
the probe age keeps rising.
`pypiron_counter_segments_discarded_total` counts batches of download counts
that reached storage after their day had already been totalled, so `/stats`
never includes them. A server that could not write its counts to storage for
over a day causes this. A one-off rise after a crash during a rollup
is harmless: those counts were already included.

### Reserved private names

Reserved names are private by declaration. pypiron never fetches them from an
upstream or accepts them from `sync`, and when anything is reserved, a new
private package must use a reserved name. Reserve them before enabling
`proxy-upstream`: the first install of an unclaimed name claims it as public,
and a public name cannot be made private in place.

`private-prefix` reserves one namespace: `acme` and `acme-*`. `private-patterns`
reserves any set of names, including unprefixed ones and names that also exist
on PyPI:

```toml
private-prefix = "acme"
private-patterns = ["blueowl-*", "quanata-*", "hipy-comply", "bolt"]
private-patterns-from = "private-packages.txt"
```

A pattern matches the whole name after normalization, so `blueowl-*` covers
`blueowl_auth` but not `blueowltool`, and `bolt` does not cover `bolt-on`. `*`
is the only wildcard; a bare `*` is refused, and so is any entry that is not a
valid pattern. Only the file form allows blank lines and `#` comments. The
prefix and the patterns combine. Patterns on the command line (`--private-pattern`,
`--private-patterns-from`) replace the file's list rather than adding to it.
Private packages that existed before a name was reserved keep working.

`sync` reads the same keys: it refuses to mirror a reserved name, and a
[pypicloud migration](../guides/migrate.md#pypicloud-select-only-private-projects)
copies the projects that match.

### Behind a forward proxy or TLS interception

Sync, proxy fetches, and advisory polling honor `HTTPS_PROXY`, `HTTP_PROXY`,
`ALL_PROXY`, and `NO_PROXY`. Cloud instance-metadata detection always uses its
link-local address directly.

Use `--upstream-ca-cert` when the proxy re-signs TLS with a private CA. The
bundle adds to the built-in roots and must parse at startup.

pypiron still rejects forbidden non-routable destinations in their IPv4, IPv6,
and NAT64 forms. Public IPv6 addresses are allowed. The forward proxy resolves
hostnames, so its egress policy must enforce hostname restrictions.

## Mirror selection

`serve --proxy-upstream` and `pypiron sync` share `[mirror]`.

| TOML key | Flag | Env |
| --- | --- | --- |
| `include-packages` | `--include-package SPEC` | `PYPIRON_INCLUDE_PACKAGE` |
| `include-packages-from` | `--include-packages-from FILE` | `PYPIRON_INCLUDE_PACKAGES_FROM` |
| `include-dependencies` | `--include-dependencies` | `PYPIRON_INCLUDE_DEPENDENCIES` |
| `exclude-packages` | `--exclude-package SPEC` | `PYPIRON_EXCLUDE_PACKAGE` |
| `exclude-packages-from` | `--exclude-packages-from FILE` | `PYPIRON_EXCLUDE_PACKAGES_FROM` |
| `include-format` | `--include-format VALUE` | `PYPIRON_INCLUDE_FORMAT` |
| `include-python-tag` | `--include-python-tag TAG` | `PYPIRON_INCLUDE_PYTHON_TAG` |
| `include-abi-tag` | `--include-abi-tag TAG` | `PYPIRON_INCLUDE_ABI_TAG` |
| `include-platform-tag` | `--include-platform-tag TAG` | `PYPIRON_INCLUDE_PLATFORM_TAG` |
| `exclude-python-tag` | `--exclude-python-tag TAG` | `PYPIRON_EXCLUDE_PYTHON_TAG` |
| `exclude-abi-tag` | `--exclude-abi-tag TAG` | `PYPIRON_EXCLUDE_ABI_TAG` |
| `exclude-platform-tag` | `--exclude-platform-tag TAG` | `PYPIRON_EXCLUDE_PLATFORM_TAG` |
| `exclude-python-below` | `--exclude-python-below X.Y` | `PYPIRON_EXCLUDE_PYTHON_BELOW` |
| `exclude-larger` | `--exclude-larger SIZE` | `PYPIRON_EXCLUDE_LARGER` |
| `exclude-newer` | `--exclude-newer WHEN` | `PYPIRON_EXCLUDE_NEWER` |
| `exclude-older` | `--exclude-older WHEN` | `PYPIRON_EXCLUDE_OLDER` |
| `exclude-dev` | `--exclude-dev` | `PYPIRON_EXCLUDE_DEV` |
| `exclude-windows` | `--exclude-windows` | `PYPIRON_EXCLUDE_WINDOWS` |
| `exclude-prereleases` | `--exclude-prereleases` | `PYPIRON_EXCLUDE_PRERELEASES` |
| `include-yanked` | `--include-yanked` | `PYPIRON_INCLUDE_YANKED` |
| `security-fixes-skip-cooldown` | `--security-fixes-skip-cooldown true\|false` | `PYPIRON_SECURITY_FIXES_SKIP_COOLDOWN` |
| `security-fix-settle-secs` | `--security-fix-settle-secs N` | `PYPIRON_SECURITY_FIX_SETTLE_SECS` |

Rules:

- Package specs are names with optional PEP 440 specifiers:
  `requests`, `six==1.16.0`, `requests>=2.20,<3`.
- `sync` normally requires an include list. A pypicloud private migration may
  use the [reserved private names](#reserved-private-names) as its work list
  instead. Proxy without an include list is open for any non-private package.
- Omit a list to leave that filter unset. An explicit empty list or environment
  value is refused because it could erase a stricter value from another config
  layer.
- Excludes win.
- `include-dependencies = true` also includes everything the included packages
  need, so any included release installs with any of its extras on any kept
  platform. Each dependency takes every version some requirement allows. Your
  filters and excludes still apply, and a package you include keeps its own
  version range. Platform filters and `exclude-python-below` also narrow what
  is followed: a dependency only Windows or Python 3.7 needs is skipped when
  you keep neither. `sync` copies the dependencies; the proxy serves them on
  request. The proxy works out the dependencies in the background. Until it
  has (on its first start, or just after an included package publishes a
  release with a new dependency), a request for a dependency waits up to
  20 seconds and then gets a 503 to retry. Dependencies come from the
  metadata file of every wheel you keep, which PyPI provides for wheels. Old releases that
  only have an sdist are skipped, and `sync` counts them in its summary.
- `include-format` accepts `wheel`, `sdist`, and `other`.
- Tag filters match wheel tags and support `*`. A filter must match the whole
  tag: `linux_*` matches `linux_x86_64` but not `manylinux_2_17_x86_64`; write
  `*linux*` for every Linux wheel. They never drop sdists; use
  `include-format = ["wheel"]` for a wheels-only mirror.
- An exclude tag filter drops a wheel only when none of its tags survive. A
  universal2 macOS wheel stays under `exclude-platform-tag = ["macosx_*_x86_64"]`
  because arm64 Macs still install it.
- `exclude-platform-tag = ["win*", "macosx_*"]` is the usual Linux CI filter.
- `exclude-python-below = "3.9"` drops wheels built only for older Pythons but
  keeps sdists, `py3`, and `abi3`.
- `exclude-newer` sets the dependency cooldown; defaults to `7`, a sliding 7-day
  hold. `""` disables it.
- `security-fixes-skip-cooldown` (default `true`) lets a release skip a sliding
  cooldown when a vulnerability advisory names it as the fix and the advisory
  has been unchanged for `security-fix-settle-secs` (default `3600`; any edit
  restarts the clock, `0` skips the wait). Only that version skips. A fixed-date
  `exclude-newer` is never lifted. `sync` needs an advisory feed to see fixes.
- `WHEN` accepts an RFC 3339 timestamp, bare date, bare day count, friendly
  duration (`"30 days"`), or ISO 8601 duration (`P30D`).
- Yanked files are not fetched unless `include-yanked = true`. Files already
  cached remain listed as yanked so pinned installs work.

`exclude-packages` removes matching names or versions from package listings,
including content already cached. Under a version-pinned entry such as
`foo<2.0`, a file whose version pypiron can't read from its name (an `.egg`, an
`.exe` installer, a non-standard version) is removed too. It takes effect after restart. Stored bytes
remain available by direct file URL until an admin deletes them; mirrored-file
deletion is refused with multiple buckets.

Other content filters control future fetches. They do not purge files already
stored.

## Sync

`sync` mirrors over HTTP into a running pypiron server. It never writes storage
directly.

Preserving private-package upload dates and using `--repair-upload-times`
require pypiron 0.0.23 or newer on both the sync client and destination server.

| Flag | Env | Default | Meaning |
| --- | --- | --- | --- |
| `--from URL` | `PYPIRON_SYNC_FROM` | `https://pypi.org` | Source index. Name a Simple endpoint in full when it lives off `/simple` (devpi: `.../<user>/<index>/+simple`). With `--source-kind pypicloud`, use the pypicloud application root instead. |
| `--source-kind simple\|pypicloud` | `PYPIRON_SOURCE_KIND` | `simple` | Source protocol. `pypicloud` reads `/api/package/`, requires `--as-private`, and supports private-name patterns. |
| `--source-user USER` | `PYPIRON_SYNC_SOURCE_USER` | none | Authenticated-source username. Sent only to the same scheme, host, and port. Requires `--source-pass`. |
| `--source-pass PASS` | `PYPIRON_SYNC_SOURCE_PASS` | none | Password for an authenticated source. Requires `--source-user`. |
| `--allow-insecure-source` | `PYPIRON_ALLOW_INSECURE_SOURCE` | `false` | Send source credentials over plaintext HTTP. Unauthenticated HTTP sources need no flag. |
| `--upstream-ca-cert PEM` | `PYPIRON_UPSTREAM_CA_CERT` | none | Extra CA certificates for source TLS. Adds to built-in roots and must parse at startup. [Proxy setup](#behind-a-forward-proxy-or-tls-interception). |
| `--to URL` | `PYPIRON_SYNC_TO` | required | Destination pypiron URL. |
| `--admin-user USER` | `PYPIRON_SYNC_ADMIN_USER` | none | Destination admin user. |
| `--admin-pass PASS` | `PYPIRON_SYNC_ADMIN_PASS` | none | Destination admin password. |
| `--private-prefix PREFIX` | `PYPIRON_PRIVATE_PREFIX` | none | Refuse to mirror `PREFIX` and `PREFIX-*`. Also top-level `private-prefix`. |
| `--as-private` | `PYPIRON_SYNC_AS_PRIVATE` | `false` | Import as private packages. Preserves source upload dates when available; missing dates use migration time. Does not preserve yank state. Public-owned names require emptying and `origin release`. [Migration guide](../guides/migrate.md). |
| `--repair-upload-times` | `PYPIRON_SYNC_REPAIR_UPLOAD_TIMES` | `false` | With `--as-private`, repair dates of existing private files after SHA-256 comparison. Copies no new files; ignores sync cursors and leaves the advisory feed unchanged. Supports `--dry-run`. CLI/env only. Upgrade both client and server. [Procedure](../guides/migrate.md#repair-upload-dates). |
| `--private-pattern PATTERN` | `PYPIRON_PRIVATE_PATTERN` | none | Refuse to mirror names matching `PATTERN`; with `--source-kind pypicloud --as-private`, migrate the matching projects instead. Repeatable; comma-separated in the env var. Also top-level `private-patterns`. [Details](#reserved-private-names). |
| `--private-patterns-from FILE` | `PYPIRON_PRIVATE_PATTERNS_FROM` | none | Read patterns from `FILE`, one per line. Blank lines and `#` comments are ignored. Also top-level `private-patterns-from`. |
| `--advisory-feed URL\|PATH` | `PYPIRON_ADVISORY_FEED` | relay from `--from` | Deliver an advisory snapshot to the destination. A URL or path overrides the source feed; `""` disables. Failure warns but does not stop package sync. |
| `--concurrency N` | `PYPIRON_SYNC_CONCURRENCY` | `16` | Files transferring at once, across all packages; within a package, the largest start first. Through v0.0.23 it counted per package: multiply an old value by `--package-concurrency` to keep the same parallelism. |
| `--package-concurrency N` | `PYPIRON_SYNC_PACKAGE_CONCURRENCY` | `16` | Packages checked in parallel. Each completed package frees a slot for the next, even while another package is stalled. |
| `--spool-dir PATH` | `PYPIRON_SYNC_SPOOL_DIR` | system temp | Download spool directory. Spool files a crash left behind are removed at startup once they are a day old. |
| `--dry-run` | `PYPIRON_SYNC_DRY_RUN` | `false` | Print work, write nothing. |
| `--full` | `PYPIRON_SYNC_FULL` | `false` | Ignore cursors and reconcile every selected project. |
| `--no-progress` | `PYPIRON_SYNC_NO_PROGRESS` | `false` | Hide the live progress line (packages, bytes, rate, time left). |
| `--allow-legacy-versions` | `PYPIRON_ALLOW_LEGACY_VERSIONS` | `false` | Mirror files without an inferable PEP 440 version. Otherwise they are skipped and counted in the run summary. Applies in sync, because the destination accepts mirror uploads. |
| `--list-legacy-skips` | `PYPIRON_SYNC_LIST_LEGACY_SKIPS` | `false` | Log each file skipped for a non-PEP-440 version, not just the count. |

Re-running sync is normal. Existing files stay; yanks, removals, and project
status reconcile from upstream. Changing file-selection settings, including
`--allow-legacy-versions`, takes effect on the next run without `--full`.

The destination accepts files up to 5 GiB from sync (1 GiB from an uploader
credential). Sync reports a larger file as failed without downloading it; add
`--exclude-larger 5000MB` to skip such files quietly.

## Install tokens

Enable with `--token-signing-key`, using the same key on every server:

```bash
export PYPIRON_TOKEN_SIGNING_KEY=$(openssl rand -hex 32)
```

A key shorter than 32 bytes makes startup fail: anyone holding one token could
recover it offline and sign admin tokens. Mint with:

```bash
export UV_INDEX_COMPANY_USERNAME=__token__
export UV_INDEX_COMPANY_PASSWORD=$(
  pypiron create-token --url http://pypiron:8080 --auth reader:secret
)
```

| Flag | Env | Default | Meaning |
| --- | --- | --- | --- |
| `--url URL` | `PYPIRON_URL` | required | Server URL. |
| `--role reader\|uploader\|admin` | none | `reader` | Requested role. |
| `--auth user:pass` | `PYPIRON_AUTH` | none | Credential used to mint the token. |
| `--repo VALUE` | none | git remote | Attribution override. |
| `--commit VALUE` | none | git commit | Attribution override. |
| `--user VALUE` | none | local user | Attribution override. |

Tokens live for 5 minutes and cannot outrank the credential that minted them.
Verified tokens record their `repo`, `commit`, and `user` claims in access
logs, and feed `pypiron_repo_requests_total` when `--metrics-repo-labels` is
enabled.
When reads are public, a reader token needs no credential, but a wrong
credential gets `401` and counts as a failed login.
A server with no write credential stays read-only for every token, including
ones minted by another server that shares its signing key. Likewise, a server
that requires a read credential refuses a token minted without one on a
public-read server that shares its key.
Keep server clocks in sync (NTP): a server refuses a token issued more than a
minute in its future, so tokens minted on a server whose clock runs fast fail
with 401 on the others.

Changing a password does not revoke tokens already minted with it; they keep
working until they expire, within 5 minutes. To revoke every token at once,
set a new `--token-signing-key` on every server.

## Health and maintenance

| Command | Use |
| --- | --- |
| `pypiron healthcheck` | Probe `/health` on the port from `PYPIRON_BIND_ADDR` or the config file, else 8080. The probe cannot see the server's command-line flags: if you set the port with `serve --bind-addr`, or in a file passed with `--config` rather than `PYPIRON_CONFIG`, set `--url` / `PYPIRON_HEALTHCHECK_URL` too (in a container, `PYPIRON_HEALTHCHECK_URL`), or a healthy server is reported unhealthy. |
| `pypiron verify-index` | Read-only full index check across every configured bucket (or `--data-dir`). `--deep` re-hashes every stored file too. |
| `pypiron rebuild-index` | Rebuild every index across every configured bucket (or `--data-dir`) from stored files. It records no `_transparency/` entry; the server's next audit does. |
| `pypiron buckets migrate` | Apply a changed `--buckets` list across every reachable bucket. |
| `pypiron origin release PACKAGE` | Release an empty package name for deliberate private/public repurposing — the only way to flip a mirror-owned name to private; there is no in-place reclaim. Every configured bucket must be reachable and empty for that package. Safe to run again: it releases only buckets still claimed, and succeeds when all are already released. |

Maintenance commands use the same storage flags and `[serve]` configuration as
the server. A data directory takes one writer at a time: stop the server before
running `rebuild-index` or `origin release` against its `--data-dir`, or the
command refuses to start. `verify-index` and `verify-chain` only read and can
run beside it. Buckets have no such limit. Like the server, `verify-index` and `rebuild-index` hide malware-blocked
public files from listings, using the stored advisory snapshot; they read
`--malware-block` and `--advisory-feed` from `PYPIRON_MALWARE_BLOCK`,
`PYPIRON_ADVISORY_FEED`, or `[serve]`. `rebuild-index` reads `--intent-grace-secs`
from `PYPIRON_INTENT_GRACE_SECS` or `[serve]` the same way. A value passed to
the server only as a command-line flag is not visible to these commands.

`verify-index` compares indexes with stored files and checks recorded sizes.
`--deep` also hashes every artifact, which reads the full corpus. A clean check
exits `0`; mismatches exit `1`. Storage read failures exit `2`: the check could
not complete, so no clean verdict is reported.

Each mismatch is one `kind`, package, detail row. Two groups need different
action, and a closing note counts each:

| Kind | Meaning | Fix |
| --- | --- | --- |
| `stale-view`, `missing-view`, `orphan-view`, `stale-global-index`, `missing-global-index` | An index is out of date. | `pypiron rebuild-index`, or wait for the server's next audit. |
| `missing-body`, `body-mismatch`, `size-mismatch`, `missing-sidecar`, `corrupt-sidecar`, `bad-package-dir` | A stored file is missing or altered. | `rebuild-index` cannot repair it. Restore the file from a backup or another bucket. |

A row marked `dirty marker pending` belongs to a package the server has not
finished indexing; rerun the check before acting on it.

`verify-chain` checks the `_transparency/` records against storage. Changed or
missing content exits `1`. A filename recorded under two hashes is reported as
`fingerprint-changed` but is non-fatal because a deliberate public-to-private
replacement has the same shape. `--strict` makes it fatal. A file rewritten
directly in storage shows as changed only until the server's next audit records
the new hash; that audit logs an error and counts
`pypiron_audit_hash_changes_total`, so alert on any increase.

The records live in the same storage they describe, so someone who can write to
storage can rewrite both. To catch that, keep the newest record's hash somewhere
else: every run prints `head <seq> <sha256>`, and the server logs the same pair
(`transparency: checkpoint written`) each time it adds a record. Save it outside
storage and pass it to the next run:

```bash
pypiron verify-chain --expect-head 41:9f2c…
```

The run exits `1` with `head-mismatch` if that record no longer has that hash.
The guarantee starts from the last head you recorded: history before it cannot
change unnoticed, and anything rewritten before your first recording is not
covered. Object Lock in COMPLIANCE mode on `_transparency/` prevents the rewrite
outright.

`buckets migrate` refuses to drop the only copy of a file or run while repairs
are pending. Add the replacement, wait for replication, then remove the old
bucket. `--force` can discard content permanently. If it stops partway, run
the same command again. If it reports repairs that appeared while it ran, a
node is still running and the new list is already in place; see
[Change the list](../guides/multi-region.md#change-the-list-with-stop-migrate-restart).

| Flag | Env | Default | Use |
| --- | --- | --- | --- |
| `--force` | `PYPIRON_MIGRATE_FORCE` | `false` | On `buckets migrate`, drop a bucket even when it holds the fleet's only copy of some content, and proceed past pending repairs. **Permanent data loss** — back the corpus up onto a surviving bucket first. |
| `--deep` | `PYPIRON_VERIFY_DEEP` | `false` | On `verify-index`, re-hash every stored file against the SHA-256 its record publishes. Reads the whole corpus once. |
| `--strict` | `PYPIRON_VERIFY_CHAIN_STRICT` | `false` | On `verify-chain`, treat any `fingerprint-changed` result as a failure. |
| `--expect-head` | `PYPIRON_VERIFY_CHAIN_EXPECT_HEAD` | none | On `verify-chain`, a `<seq>:<sha256>` head printed by an earlier run. Exits `1` unless that record still has that hash. |

Stop writes before `origin release`. It refuses a package with any stored file
except `.origin`, or with pending write/replication work, and conditionally
releases the claim on each configured bucket. If it stops partway, it prints
what each bucket holds; run it again.

## Multi-bucket metrics

These series appear only when you configure two or more buckets:

| Metric | Meaning |
| --- | --- |
| `pypiron_replication_objects_total` | Artifact records copied into another bucket. |
| `pypiron_replication_bytes_total` | Artifact bytes copied into other buckets; companion metadata is not included. |
| `pypiron_replication_freezes_total` | Same-name, different-byte upload collisions where the loser was frozen (or both frozen when the arrival order was too close to call). A frozen file leaves every index and its name cannot be reused; this is not a project quarantine, which an admin or the upstream sets on purpose. Needs a human. Any increase needs attention. |
| `pypiron_replication_conflict_quarantines_total` | The collisions above where the earlier upload was kept and the later one frozen. An upload that got `200` may be the frozen one: check the log line naming the file. |
| `pypiron_replication_marker_backlog{dest}` | Pending cross-bucket repairs (fan-out failures awaiting drain) found on reachable source buckets, including failing ones. During a source outage this is a lower bound. |
| `pypiron_replication_marker_failures{dest}` | Pending repairs whose last attempt failed for a reason other than an unreachable bucket, such as a damaged file record. These do not clear on their own. Alert when this stays above `0` for two sweeps; see [A repair that keeps failing](../guides/multi-region.md#a-repair-that-keeps-failing). |
| `pypiron_reconcile_diff_duration_seconds` | Wall time of the last pairwise full comparison. |
| `pypiron_bucket_health_state{bucket,index}` | Per-node view: healthy `1`, unknown `0`, unhealthy `-1`. |
| `pypiron_bucket_selected{bucket,index}` | Per-node selected bucket for writes: selected `1`, all others `0`. |
| `pypiron_bucket_read_selected{bucket,index}` | Per-node bucket serving reads: the region bucket while it is healthy and caught up, otherwise the same as `pypiron_bucket_selected`. |
| `pypiron_bucket_health_alarms_total{bucket,index}` | Storage errors that do not prove an outage, including credentials, permissions, CAS, KMS, quota, and configuration. |
| `pypiron_bucket_selection_generation` | Number that changes when this node selects another bucket. |
| `pypiron_bucket_topology_write_fenced` | `1` when a runtime topology mismatch has stopped writes on this node: uploads and admin changes return `503`, and the proxy stops caching new files and recording upstream project status. Reads continue and `/ready` stays `200`. Restart with the correct bucket list to clear it. |

Alert on any upload collision (`pypiron_replication_freezes_total`), a non-zero topology fence, persistent health alarms, or a
backlog that keeps growing after its destination recovers. The backlog counts
pending repairs, not bytes.

## Endpoints

| Endpoint | Auth | Meaning |
| --- | --- | --- |
| `/simple/` | read | Package index. |
| `/files/<pkg>/<file>` | read | Artifact bytes. |
| `/files/<pkg>/<filename>/upload-time` | admin | `POST` JSON with `sha256` and RFC 3339 `upload-time` to repair a private file's date. Refuses hash mismatches and mirrored files. Otherwise answers `404`, `409`, and `503` as yank does. |
| `/legacy/` | uploader/admin | Upload API. `POST /simple/`, `POST /simple`, and `POST /` upload too, so publishers configured for pypicloud keep working. |
| `/health` | open | Liveness: the process is up. Always `200` while serving (a Kubernetes `livenessProbe`). |
| `/ready` | open | Readiness: this node can serve reads. Point your load balancer and a Kubernetes `readinessProbe` here. |
| `/metrics` | open | Prometheus metrics. |
| `/stats/downloads` | read | Global download stats. |
| `/stats/downloads/<pkg>` | read | Per-package download stats. |
| `/audit` | admin | Org audit: hosted packages a known advisory affects, ranked by downloads over the last 30 days (HTML). |
| `/audit.json` | admin | The same audit report as JSON. |
| `/advisories/feed` | read (GET), admin (PUT) | Advisory snapshot: readers pull it (etag-conditioned); an admin pushes a delivered one. A zip that names no PyPI advisory (empty, or another ecosystem's export) is refused with 400 and the current snapshot stays. |
| `/tokens` | read/uploader/admin, or open reader token | Mint install tokens. |
| `/files/.../yank` | admin | `POST` yanks a file, with the body as the reason; `DELETE` un-yanks it. A yank with no reason keeps a reason already recorded. On a file that came from an upstream, the upstream's yank state replaces yours at the next sync or proxy refresh; to keep a mirrored release away from installs, exclude it or set the project status. `404` if there is no such file. `409` if the file exists but no index lists it: deleted, frozen, or a cached upstream copy under a name that is now private; the message says which. `409` also while a replication repair is rewriting the file's details, and `503` if storage could not be read; retry both. |
| `DELETE /files/<pkg>/<file>` | admin | Delete a file. Refused for mirrored files — anything that came from an upstream, cached on demand or pulled by `sync` — when you run more than one bucket. |
| `/project/<pkg>/status` | admin | `POST` JSON `{"status": "quarantined", "reason": "why"}` sets the project status; `DELETE` clears it. `status` is `active`, `archived`, `deprecated`, or `quarantined`, and `reason` is optional. `quarantined` empties the project's index and refuses its downloads; `archived` and `deprecated` only label it for installers. Status set directly on this endpoint takes precedence over upstream `sync` and proxy refreshes. The `200` body is empty, or a note when the name holds no files here: check it for a typo. |

File deletion returns `204` after the artifact is removed. A storage or
replication failure returns `503` or `500`, sometimes after the file is already
gone; correct the problem and retry. A `404` on the retry means the delete had
already finished.
