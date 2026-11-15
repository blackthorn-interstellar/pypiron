# Design

The one-sentence version is in [VISION.md](VISION.md). This document is the long-form
reasoning: why the architecture works, what its load-bearing properties are, and the
honest accounting of what it gives up.

## The core insight: a static site generator wearing a PyPI costume

A PyPI index has maybe the most favorable read/write ratio of any service in
existence. pypi.org itself proves the model — virtually all of its traffic is served
by Fastly as cached static content; the dynamic app is a tiny island behind a CDN.
PypIron skips the dynamic island entirely. That's not a hack, it's the honest
architecture.

Framed as a static site generator:

- **Truth** lives in the `packages/` tree: artifacts plus write-time metadata
  sidecars (hashes, name/version, yank flags, extracted core metadata).
- **Views** live under `simple/`: the PEP 503 HTML and PEP 691 JSON indexes,
  materialized files derivable from a storage listing at any time.

Every design question answers itself from that framing. Any state that cannot be
derived from the packages tree (e.g. a yank flag) must *live in* the packages tree
as a sidecar file — otherwise it isn't truth, and the system can't heal.

## The load-bearing property: idempotent rebuilds

Index rebuilds are pure regenerations from a listing. Any node can rebuild any index
at any time and get the same answer. This single property does most of the
architectural work:

- **Split-brain is harmless.** Two workers rebuilding the same package index do
  redundant work and converge — with one machine-checked precision (the
  event-protocol model, tests/model_event_protocol.rs): rebuilds from
  *identical* truth snapshots converge outright, while *staggered* concurrent
  rebuilds of one package can leave a stale view standing until the periodic
  audit's fingerprint diff repairs it (the audit certifies a view only when
  its listing, size and read-back bytes all match its own render —
  tests/model_audit_fingerprint.rs; a stale view of exactly the fresh view's
  length is the one residual). So leader election can be *sloppy* — a
  brief dual-leader window costs at worst duplicate work plus an
  audit-healed view, never lost truth — and remains a cost optimization
  (avoid duplicate LISTs/PUTs), not a correctness requirement.
- **Events cannot be lost.** Markers are unique create-only keys written around
  every truth change (intent before, commit after) and only consumed after the
  work they announce is done. At-least-once processing is free because rebuilds
  derive from truth; kill the process anywhere and the replay converges. Proven
  by the crash-point sweep in tests/test_crash_consistency.py. That is process
  death, not power loss: the disk backend does not fsync sidecars, markers, or
  directories, so a power cut or kernel panic inside the writeback window can
  lose an acked write. `pypiron verify-index` reports what it finds; a
  zero-length sidecar is repaired by re-uploading the same file.
- **Recovery is trivial.** Worst case, `pypiron rebuild-index` regenerates every view
  from truth.

## Ordering invariant: views may lag truth, but must never lead it

- Upload: write artifact, then sidecar, then index.
- Delete: remove from index, then delete artifact.

An unlisted-but-present file is invisible (harmless). A listed-but-missing file is a
broken `pip install` (harmful). The reconciler therefore only ever repairs in the
harmless direction.

## Write path: dirty markers, not a queue

Queue semantics (pending/, processing/, claim-by-copy) buy nothing here, because the
job payload is redundant — the truth is the storage listing. Instead:

1. A writer drops a unique, create-only **intent** marker
   (`_dirty/<pkg>!<nonce>.intent`) *before* touching truth, and a paired
   **commit** marker (`...<nonce>.commit`) *after*. Every event is its own
   key — nothing is ever overwritten. A cross-bucket operation holds one
   unique root on each bucket and rotates through `root~<seq>` family members
   while it runs, creating the next pair before committing the old pair.
2. The worker lists `_dirty/`, rebuilds each marked package from a fresh
   listing, updates the global index, and only **then** deletes exactly the
   marker keys it observed. Rebuild-before-delete is race-free because keys
   are unique: an event arriving during the rebuild is a new key and
   survives. A crash anywhere before the delete replays the tick — rebuilds
   are idempotent, so the only cost is repeated work, never a lost update.
   A failed rebuild consumes nothing: the observed markers are its retry, so
   a multi-bucket rebuild's own maintenance intent is cleared on failure
   rather than paired, and a package that keeps failing adds no keys.
3. A commit (or an intent whose pair arrived) rebuilds immediately. An
   unpaired intent younger than the grace period (`--intent-grace-secs`)
   means a writer is in flight — skip. Older means the writer crashed —
   rebuild anyway. Age comes from the object's storage timestamp; a missing or
   malformed timestamp stays live rather than licensing an unsafe takeover.
   Either way the package heals without any sweep.
4. Duplicate markers for the same package collapse into one rebuild for free.

No claim races are possible because there is nothing to claim. This deletes a whole
class of distributed-systems problems.

The **global index** (`/simple/`) only changes when the *set of package names*
changes — a new name appears or the last file of a package is deleted. The
leader keeps the name set in memory (a membership check must not cost a
corpus-sized GET), batches changes per tick, and writes back under S3
conditional writes (`If-Match`) so racing nodes reload-and-retry instead of
clobbering each other.

The precondition for such a write comes from a HEAD, GET, or the previous PUT —
never from a listing. On GCS the precondition is the object *generation*, and
the list response omits it (its ETag is a content digest GCS will not accept as
a precondition at all), so a listed ETag is a change detector only: comparable
with another listing, and with nothing else.

## Events are the backbone; the audit is the safety net

Markers carry all day-to-day freshness. What they cannot see is change pypiron
didn't make: a restored backup, manual bucket surgery, another tool writing.
For that, a periodic **audit** (leader only, default daily, plus one on boot)
flat-lists the corpus — 1,000 keys per S3 request, no per-directory listing —
and compares each package's (key, size, etag) fingerprint against the one
stored at its last rebuild in `_state/fp-*.json`. Unchanged packages cost
zero reads; only the diff gets rebuilt. Audit cost scales with churn, not
corpus size: a full-PyPI-sized tree (17M files) audits for ~$0.25 of LIST
requests instead of ~$11 of GETs per old-style sweep. `pypiron rebuild-index` is the
same pass with fingerprints ignored — the rebuild-the-world button.
A stored fingerprint certifies the audit's own render of truth that did not
move: a rebuild whose truth listing changed under it, or whose views no longer
hold what it wrote (the tick or a second leader got there too), stores none
and re-arms the package's dirty marker — otherwise the audit, racing the tick,
could bless its own stale view for good. `pypiron
verify` is its read-only twin: recompute everything, diff, exit nonzero.

The fingerprint is salted with `render::RENDER_VERSION`. A change to the bytes
a package view renders to bumps it (a unit test pins the output), so the boot
audit after an upgrade or rollback re-renders every package once. Without the
salt an unchanged package would keep the previous binary's render forever.

## Tamper-evident checkpoints

Every integrity check the server runs — audit fingerprints, `verify-index`,
sidecar hashes — lives in the same bucket an attacker with storage credentials
controls. A consistent rewrite of artifact + sidecar + fingerprint passes all
of them: each check re-reads the doctored bytes and finds them self-consistent.
The checkpoint chain is the one artifact designed to sit *outside* that blast
radius — an append-only witness whose history a later rewrite cannot silently
edit.

Each leader audit (daily plus one on boot) additionally writes
`_transparency/chain/<seq>.json` — create-only, CAS-allocated (`If-None-Match`
on the next `seq`, against the **arbiter**: the first bucket in config order of
those the pass reconciled. Every node picks the same one, so two leaders racing a
seq are separated by the store, not by whoever wrote last. No new coordination is
introduced).

That candidate set exists at all only if **every eligible bucket** was listed and
reconciled this pass. A bucket whose chain could not be listed, or one whose
links could not be copied onto the write pin, means this node cannot say its own
head is the fleet head — and appending on a head nobody vouched for is how the
same seq gets spent twice under different bytes, which is permanent (`verify-chain`
reports `chain-diverged`, and no later pass merges the branches). So the pass
appends nothing, leaves its delta for the next audit, and counts
`pypiron_chain_checkpoint_deferrals_total`. **Deferral is the normal failure
mode of this path**; a count that climbs every audit means the chain has stopped
advancing and some bucket needs attention. Eligibility is the bound: buckets the
health tracker evicted are not in the fleet, so a permanently broken one stops
blocking once it is evicted — and, being unconsulted, is also the one way a fork
can still be written (see `private/ROADMAP.md`).

Immediately before the CAS the leader re-reads the arbiter's own head: at or past
the seq it was about to write, or holding different bytes at seq-1, means that
bucket moved since the reconcile, and the pass defers rather than races. The
link may also only chain onto the head the audit's walk *began* from. A link
that landed while the walk ran came from an audit that may have observed newer
bytes, and chaining after it would commit this pass's older sha over them; so a
moved head defers, and so does a lost CAS. Links therefore land in the order
their walks observed storage.

Deferring never loses a delta, because none is held anywhere: **a package's
audit fingerprint advances only after the checkpoint committing it lands.** The
shard write keeps a rebuilt package's previous fingerprint, and the audit
records the new one once the link is on the arbiter. Any pass that ends without
a checkpoint — a deferral, a failed package elsewhere in the sweep, a crash, a
lease handoff to another node — leaves the package looking changed, so whichever
node audits next rebuilds it and commits the delta from storage. A crash between
the append and the fingerprint write costs a duplicate commitment of identical
maps, which replays the same. While the chain is stalled, each audit rebuilds
every package that churned since the stall began; the deferral counter is the
alarm for that. A checkpoint carries `seq`, the sha256 of
the previous checkpoint, and a churn-sized delta: for each package whose
fingerprint changed since the last checkpoint, the per-file map filename →
artifact sha256, taken from the sidecar. Genesis commits the whole corpus.
Replaying the chain from genesis reconstructs the full expected
`(pkg, filename, sha256)` state — the same churn economics as the audit it rides
on, cost scaling with what changed, not what exists.

What v1 commits is artifact **identity** only, the sidecar sha256. Yank flips,
project status, and metadata companions are deliberately *not* committed: they
change legitimately and are not the supply-chain surface. That keeps the
violation definition sharp. A violation is exactly one of two things: a
committed filename's sha256 changed, or a committed filename vanished with no
marker authorizing it. Two markers authorize a disappearance: a tombstone (a
legitimate private delete) and `.mirror-quarantined` (an operator's own
mirror→private supersede). Neither is tamper.

`pypiron verify-chain` walks the chain (checking the hash links), replays it,
re-lists storage, and reports violations, exiting nonzero. Anyone with bucket
read access can run it — the check does not depend on the server's own good
behavior. In a multi-bucket fleet it walks **every** bucket: it verifies each
bucket's chain internally, requires every bucket's chain to be a prefix of the
longest one (a shorter chain is *lagging* — reported, not a fault; a divergent or
restarted chain is a violation), then replays that longest chain and diffs its
expected state against **each** bucket's sidecars — so a tamper on any single
bucket is caught, not just the preferred one. The walk stays metadata-only: chain
links and sidecar reads, never artifact bytes.

The trust anchor, stated honestly: the chain is only as append-only as the
storage is. In-bucket and unsigned, it catches the *naive* content-rewrite — an
attacker who rewrites an artifact's bytes and its sidecar sha but leaves the
sealed checkpoint alone is caught by the replay-vs-storage diff (`hash-changed`),
because the historical checkpoint still commits the original hash and cannot be
*consistently* rewritten without breaking a link below it — **but only until the
next audit**. The chain commits what the audit observes: the rewrite changed the
package's listing, so the server's own next audit rebuilds it and re-commits the
filename under the new sha, and from then on the tamper reads exactly like the
forged append below. That audit does flag it as it goes: when the index it is
replacing named a different sha for the file — no pypiron write rendered the
change first, as a legitimate supersede's own rebuild does — it logs at error and
counts `pypiron_audit_hash_changes_total`. Alert on that counter. It costs no
I/O (the old index is the one the rebuild already reads to skip an unchanged
PUT), and an attacker who also rewrites the index views evades it, which is why
verify-chain stays the authority. Files the `--exclude-package` denylist delists
are not committed at all: the chain covers what the index lists.

What it does **not** auto-defeat is a forged *append*. An attacker holding
storage credentials can add a new link that re-commits an already-committed
filename under the new bytes, matching sidecar and all. Replay then reconstructs
the new sha, storage agrees, and `hash-changed` stays silent — the only durable
trace is that the chain now holds two shas for one filename at two seqs. And that
is exactly what a legitimate mirror→private supersede also produces (`M` at one
seq, `P` at a later one, storage serving `P`): the two are the same chain shape,
and nothing durable in storage tells them apart — every candidate witness (the
demotion fence, the `_quarantine/` copy) is an object the credential-holding
attacker writes as cheaply as the re-commit. So `verify-chain` does not try to
auto-decide. It **surfaces every in-chain fingerprint change as a first-class,
counted finding** — reviewable, non-fatal by default (`--strict` /
`PYPIRON_VERIFY_CHAIN_STRICT` promotes it to a hard failure), summarized as a
`N fingerprint-change(s)` count a CI can gate on — for the operator to reconcile
against the supersedes they expect. Reported, never silently blessed and never
silently faulted.

Rollback or truncation of the chain itself is the other case in-bucket storage
alone does not close, and it is closed by object-store retention on
`_transparency/` — specifically **Object Lock in COMPLIANCE mode**. GOVERNANCE
mode is removable by anyone holding the same storage credentials (the very
attacker this module models), so only COMPLIANCE-mode retention actually stops a
truncation. Server-assigned timestamps plus COMPLIANCE WORM are the anchor — the
same mechanism enterprises already accept for SEC 17a-4 record-keeping — and it
is one bucket setting, no key ceremony. Operator signing for auditor-portable
evidence is a deferred additive layer.

Without the lock, the same attacker can also rewrite the links *consistently* —
swap the sha in every link that names the file, recompute each later
`prev-sha256` — and every in-storage check stays green, because all of them
compare stored objects to each other. The keyless anchor for that is a head
held **outside** storage: `verify-chain` prints `head <seq> <sha256>`, each
append logs the same pair (`transparency: checkpoint written`, so it lands in
the log pipeline), and `--expect-head <seq>:<sha256>` fails with `head-mismatch`
unless the link at that seq still hashes to the recorded value. The guarantee
runs from the last head the operator recorded; the manual says so plainly.

The chain is a third kind of state, and the taxonomy should be honest about it:
not truth, not a regenerable view, but an append-only **witness**. Deleting the
whole tree never breaks the server — the chain simply restarts at a new genesis
and the tamper-evidence history resets — and it is never lifecycle-expired.
Across a fleet it is a **singleton-replicated** control record (the storage-layout
manifest, `src/layout.rs`), and the fleet is reconciled **before** the audit
appends, not after. Every pass compares each bucket's link set with the write
pin's and copies the difference in whichever direction lacks it — pushing what a
lagging peer never received and *pulling* what a peer that led while this bucket
lagged already holds. Only then is a link appended. That ordering is what closes
the failover hole: the pin's head is the fleet head by the time anything is
written, so a leader that just failed over onto a lagging bucket continues the one
chain instead of restarting at genesis *or* spending a seq a peer already used
under different bytes. Either would launder the very history the chain exists to
protect. Copies are set differences, so a hole below a bucket's head is backfilled
rather than skipped forever.

Two buckets holding different links at the same seq are a **fork**, and pypiron
never resolves one: nothing is copied in either direction, that bucket cannot
arbitrate an append, and `verify-chain` reports `chain-diverged` naming both
branch heads for an out-of-band operator decision. Splicing across a divergence
would graft one branch's suffix onto the other's prefix — a recoverable split
turned into a permanently broken chain — and picking a winner is exactly the
laundering a tamper witness must refuse. It is on by default, and the audit's
cost philosophy carries over intact: checkpoint size scales with churn, not corpus
size, and the reconcile is one LIST per bucket plus a couple of GETs.

## Write-time metadata capture: never compute at read or rebuild time

The upload request already provides `name`, `version`, and `sha256_digest` as form
fields (twine and uv send them). Verify the hash on ingest, then persist it in a
small sidecar next to the artifact. Rebuilds then only LIST and read sidecars —
O(files), not O(bytes). This also avoids inferring names from filenames, which is
genuinely unreliable for pre-PEP-625 sdists.

The same applies to PEP 658: extract `METADATA` from the wheel at upload time and
store it as `<filename>.metadata` — another static file. uv and modern pip use it to
resolve dependencies without downloading wheels.

**The sidecar is authoritative for `upload-time`**, with storage last-modified
(disk mtime, S3 `LastModified`) as the fallback. "mtime = upload time" is correct
by construction for direct uploads, but fragile: an rsync without `-t`, a bucket
migration, or a backup restore silently rewrites history for every package.
Sidecars make the timestamp part of the truth tree — durable and copyable. It also
makes mirrored timestamps possible (below).

Ordinary uploads never get to claim a timestamp — only receipt time.
`--exclude-newer` is a supply-chain control; letting any uploader backdate a
package would let them sneak under a cutoff. Backdating requires one of exactly
two things: storage credentials, or the *admin* credential on a server whose
operator configured one (`--admin-user`/`--admin-pass`). PypIron has two roles
— **uploader** (publish private packages) and **admin** (everything an uploader
can, plus mirror uploads, deletion, and yank); admin is a strict superset.
Backdating is an admin privilege, so the people who publish private packages
are not, by default, the people who can rewrite history. Both boundaries are
operator-controlled; neither is reachable from a default deployment.

## Mirroring: carry forward true timestamps

A mirrored package must serve *PyPI's* upload time, not the mirror time —
otherwise every mirrored file looks brand-new and `--exclude-newer` is useless.
PyPI publishes the true timestamp per file (`upload-time` in its PEP 700 JSON), so
the data is free; the design question is where it enters the system.

Mirroring is **over HTTP**: `sync --to <server>` POSTs each file to `/legacy/`
with `mirror=true` plus PyPI's `upload_time` and yank state as form fields,
authenticated against the admin credential. The server — and only the server —
writes storage: it claims the package `mirror`-origin, persists the provided
timestamp in the sidecar, and extracts PEP 658 metadata from the wheel like any
other upload. Sync is a pure HTTP client, which keeps deployment simple (it
needs a URL and the admin credential, nothing else), keeps the storage layout a
server-internal concern (no version coupling between a fleet of sync clients
and the server), and keeps one writer. There is no direct-to-storage mode: the
server is the single writer, always.

Mirror uploads are an admin operation: a `mirror=true` request must
authenticate as admin (`--admin-user`/`--admin-pass`), so an ordinary uploader
cannot backdate. With no admin credential configured, mirror uploads — like
deletion and yank — are disabled, so a stock server never accepts a client
timestamp.

Private migration uses `migration=true` instead of `mirror=true`, also requiring
admin credentials. It carries `upload_time` when the source reports one;
pypicloud's `last_modified` Unix seconds are converted to RFC 3339. Missing dates
use receive time. Ordinary uploads still reject historical dates, and private
migration never imports yank state. `sync --as-private --repair-upload-times`
uses the admin `POST /files/<pkg>/<filename>/upload-time` with a source SHA-256
and historical date: the server checks the private record and digest again
before a metadata-only CAS. The repair bypasses cursors, does not push feeds,
and neither uploads nor deletes artifacts.

A re-sync also *reconciles* what the destination already holds: it drives the
server's yank endpoint to bring yank state in line with upstream (and to flag
files gone upstream `removed upstream`), and its status endpoint
(`POST`/`DELETE /project/<pkg>/status`) to relay PEP 792 project status. Both
are admin operations the server enforces, so the same single-writer guarantee
covers reconcile as well as the initial mirror.

## Private + mirrored packages: dependency confusion

Mixing private packages with mirrored PyPI packages is the classic dependency
confusion surface (Birsan, 2021): if resolution can ever consult public PyPI for a
name you use privately, an attacker publishes that name — or a higher version of
it — publicly and wins. Defense in four layers, ordered by importance:

1. **Closed-world resolution.** Clients point at this registry *only*
   (`--index-url`, never `--extra-index-url https://pypi.org/simple` — pip merges
   extra indexes by version with no priority, which is exactly the vulnerability).
   The registry decides what exists: mirror allowlist + private uploads. uv shops
   can add client-side pinning via `tool.uv.index` with `explicit = true`.
2. **Origin exclusivity (the mechanism).** Every package directory carries an
   origin claim — `packages/<pkg>/.origin` — claimed by first write. Private
   uploads to a mirror-owned name are
   rejected; sync refuses names that are private-owned. Collisions are hard
   errors, never merges. This closes the hole a prefix policy alone leaves open:
   without it, adding a private package's name to the mirror list would merge
   public files into the private package's index — pulling an attacker's
   PyPI-published version in through our own mirror. Exclusivity means each
   package belongs to exactly one world, so indexes never merge origins. The
   claim is **durable**: deleting every artifact of a package does *not* release
   `.origin`, because that would let a credentialed client empty a mirror-owned
   public name and re-upload it as private (the dependency-confusion direction).
   Re-purposing a name across worlds requires an empty package and the explicit
   `pypiron origin release <pkg>` command. It conditionally rewrites the claim;
   deleting `.origin` directly is forbidden because absence authorizes a proxy
   fill. Only for an empty name, though: a package that holds artifacts but no claim
   (a restore that skipped dotfiles) is never proxied — nothing proves it public.
3. **Namespace prefix policy (the guardrail).** Optionally require private uploads
   to match a configured prefix (e.g. `acme-*`) and forbid sync from touching it.
   Makes intent auditable and prevents accidentally publishing an internal package
   under a name that later collides with public PyPI. Matching is on PEP 503
   *normalized* names (`acme_foo` ≡ `acme.foo` ≡ `acme-foo`). Same concept as PEP
   752's reserved namespaces.
4. **Defensive public registration (hygiene, outside the server).** Register your
   private names or prefix stem on pypi.org itself — some laptop somewhere will
   always run `pip install` against the defaults.

All of this is one marker file and two rejection checks. No database, naturally.

## Immutability of filenames

PyPI's rule: once a filename is uploaded, it can never be replaced. PypIron adopts
it (re-uploads of an existing filename are rejected). This buys two things at once:

- **Supply-chain safety** — nobody can swap bytes under an existing version.
- **Perfect cacheability** — artifacts can be served with
  `Cache-Control: public, max-age=31536000, immutable`.

## Cache-correctness is the scale story

The server should be *cache-correct*, not *cache-dependent*:

- Artifacts: immutable, cache forever.
- Indexes: `no-cache` + ETag revalidation (or a few seconds of max-age).

The biggest "cache" is the client itself: pip and uv have local HTTP caches, so
`immutable` means a client downloads a given wheel exactly once, ever, and repeat
resolves are 304s. Corporate proxies and CI-runner caches respect the same headers
for free. A CDN is *optional* leverage for specific situations (geo-distributed
offices, a public artifact index, fronting S3 to cut egress) and bolts on with zero
changes — but the architecture claim is that one node is enough.

## Read path: zero coordination

Reads are stateless file serving and scale horizontally trivially. Per backend:

- **Disk**: stream with sendfile semantics, support Range requests.
- **Cloud (S3 / GCS / Azure)**: redirect artifact downloads (302 to a presigned
  URL) so the node only ever serves kilobytes of index while the object store
  serves the megabytes — with Range support for free. The node never holds wheel
  bytes in memory. Signing needs a credential that can mint URLs (S3 always; GCS
  with a service-account key; Azure with an account key); without one the backend
  streams instead.

Redirects collide with client caching, though. Each 302 carries a freshly
signed URL (`X-Amz-Date`/`X-Amz-Signature` differ per request), and the
redirect itself is `no-cache` because the signature expires. pip's HTTP cache
(CacheControl) keys on the per-hop URL — the final 200 gets cached under a
presigned URL that will never be requested again, so blanket redirects defeat
pip's wheel cache entirely: every fresh-venv install re-downloads everything.
uv keys its artifact cache by index + filename and is indifferent to URL
churn. Hence `--artifact-delivery` (default `auto`): redirect only clients on
a verified redirect-safe User-Agent list (uv), stream everyone else under the
stable `/files/` URL with `immutable` headers. The polarity is deliberate —
misclassifying a client as *stream* costs this node bandwidth; misclassifying
it as *redirect* silently breaks its cache. Grow the list by verified cache
behavior, not popularity. Index pages always embed the stable `/files/` URLs;
anything else would bake expiring signatures into lockfiles and cached index
pages.

One client-side override: a `delivery=stream` tag in the Basic-auth username
(`ci+repo=org/repo,delivery=stream`) streams that request in every mode, for
clients on a network that reaches the node but not the bucket. The node cannot
detect that case itself — the client retries the signed URL and never comes
back — so the client has to say it.

**Username tags.** The username is `user+key=value,key=value`. It is the
channel because it is the only one uv offers that reaches `/files/` and stays
out of `uv.lock`: no custom headers, no User-Agent control, and a different
index URL or path is recorded in the lock and fails `--locked` for everyone
else. uv carries it unprompted only from `UV_INDEX_<NAME>_USERNAME`; a
username embedded in the index URL is sent on file requests only after the
server refuses one. Keys are a closed set — `repo`, `commit`, `delivery` —
plus `x-*` for a client's own metadata, and a malformed list is refused with
400 on every route, the reason in the HTTP/1.1 status line (the one part of a
refusal uv prints). Strictness is the point: a misspelt `delivery` that was
ignored would fail late and look exactly like the setting was never there.
It also means every bare key is reserved, so adding one later breaks nobody.
The whole list goes to the access log as `tags`; only `repo` may become a
metrics label, because the others are unbounded.

`--require-repo report|enforce` asks every install to name one, by tag or by
an install token's `repo` claim. It gates index and artifact reads only, after
authentication (a request due a 401 still gets it, so challenge-driven clients
work). `enforce` answers 428 with the instruction as the reason phrase:
401/403 make uv report a failed resolution and pip prompt for a password,
while any refusal — 428 included — makes uv retry a file request with the
index URL's username, which is what lets a repo committed in `pyproject.toml`
reach `/files/`. Artifacts must be gated because a lockfile install never
touches the index; `report` and `pypiron_repo_missing_total` judge index
requests alone because an artifact request without a username says nothing
about a URL-form client.

The redirect path does no artifact-existence check — presigning is local HMAC
math. In single-bucket mode, the visibility hardening adds zero storage calls.
In multi-bucket mode, the request first applies the same origin and visibility
fences as a streamed read; those control-object reads are not an artifact
existence probe. A request for a missing artifact (a stale index race, or a
hand-typed URL) gets a signed URL that S3 answers with its own 404. That
404-not-403 depends on the server's credentials carrying `s3:ListBucket`, which
they must anyway: index rebuilds, dirty-marker processing, and the reconcile
sweep are all built on listing.

## Multi-node: sloppy leader election

Only the index writer needs to be singular, and only as an optimization. A lease
object in the bucket with a TTL, heartbeat, and conditional writes
(`If-None-Match` / `If-Match` on PUT — native to GCS and Azure, supported by S3
since late 2024) is ~100 lines. No Raft, no fencing tokens, no correctness
proofs — because rebuilds are idempotent, dual leadership for a few seconds
merely duplicates work.

Disk backend is explicitly single-node; multi-node implies a cloud backend.

## Multi-bucket: synchronous fan-out, local selection

**The totality principle.** Every byte of durable state in one bucket belongs in
every bucket. Replication may lag — minutes of divergence while fan-out, notes,
and sweeps converge is the accepted cost of availability — but a state class that
never converges **by design** is a bug, not a trade-off, no matter how defensible
the carve-out sounds in isolation (that reasoning is exactly how the air-gapped
mirror gap of 2026-07 shipped). Only two exemptions exist, and both must satisfy
a test: *derived* state (indexes, audit reports) converges by recomputation from
converged truth — losing it loses nothing; *coordination scratch* (leases,
`_repl/` notes, topology stamps) is per-bucket by definition — losing it may cost
work, never data. Narrow, explicitly-annotated loss windows are permitted where
totality would be absurd (the current day's live download tallies before rollup;
the losing byte-set of a conflict or demotion the bucket itself resolved, whose
*fence* replicates even though the preserved body does not), and each must be
declared in `src/layout.rs` with its loss bound. The
acceptance test for all of it: **any single surviving bucket rebuilds the whole
service** — enforced by the layout-manifest test and the single-survivor blackbox
test, which every new feature's state must pass through.

**And it converges on a clock.** "Eventually" is not something anyone can
operate against, so the number is **five minutes**: after the last write lands
and the faults clear, every bucket agrees within five minutes of healthy
operation. That is the cadence the fast path already runs on —
`--worker-interval-secs` polls markers every second and
`--repl-sweep-interval-secs` sweeps `_repl/` notes every 300 — so it is a
statement about the loop that exists, not an aspiration bolted onto it.

A fleet holding exceptional debt is forgiven **proportionally, and only
proportionally**. Twenty thousand records queued behind a healed partition
cannot move in the same five minutes as three. So the deadline is affine in the
work outstanding at the moment the storm ended:

```
deadline = 5 min
         + 1 fast cycle     per REPL_SWEEP_PAGE of queued `_repl/` notes and `_dirty/` markers
         + 1 backstop cycle per REPL_SWEEP_PAGE of divergence no marker covers
```

Two terms because two loops do the work, on deliberately different cadences:
breadcrumbed debt drains on the sweep, and divergence nothing wrote down is
found only by `reconcile`'s pairwise tree diff, which runs on
`--reconcile-interval-secs` — a day, by default. A page is a page because the
sweep works what it lists (`REPL_SWEEP_PAGE`, `src/replicate.rs`), so a backlog
deeper than one is a backlog that needs another cycle.

Affine and no faster, for a reason: a deadline that grew superlinearly in the
backlog would excuse precisely the failure it exists to catch — a fleet whose
per-record cost rises with its own queue depth. And the debt is measured **once,
before the first repair**. An allowance recomputed from live debt would grow
every time the fleet re-created a marker it had failed to consume, which is what
a livelock looks like from the inside, so the bound would chase the bug instead
of firing on it.

`examples/vopr.rs` asserts this as the `STALENESS` oracle against simulated
time and prints the tightest margin any seed left on every run; dev/TESTING.md
carries the census the constants were measured from.

An ordered list of two or more bucket URIs — any mix of S3, GCS, and Azure —
turns every non-selected bucket into a warm writable copy. Each node
independently selects the first bucket its health view calls healthy. A request
pins one immutable `(storage, generation)` at entry; a selection change affects
only new work. A selection switch drops every lease manager and starts fresh
ones, and audit re-checks the pinned generation before every write batch, so
authority never crosses a bucket switch.

**An upload is durable on every reachable bucket before it is acknowledged.**
The node's selected bucket is the serialization point — duplicate-filename 409s,
tombstone/frozen checks, and the origin claim happen there once — then the record
streams to every other healthy bucket concurrently (`replicate::fanout_sync`),
under one grace deadline (`--fanout-grace-secs`, default 30) measured from the
selected write's completion. A secondary that fails, times out, or is ineligible
gets one durable `_repl/` repair note in the selected bucket **before the ack**;
notes are the failure path only, so a healthy fleet acks with every bucket
holding the record and no note written. The note is not best-effort: it is the
fleet's only record that a peer is owed the file, and nothing else re-derives one
(`_dirty/` markers drive index rebuilds, not replication) — which is also why
a note the sweep cannot deliver for a non-availability reason is kept and alarmed
(`pypiron_replication_marker_failures`, an error log naming it) rather than
dead-lettered: moving it aside after N attempts would open the read-return and
migrate gates over a record whose only copy may be the source. A note write that
fails is retried once and then **refuses the ack** — 503, with a body saying the
change is durable here but the gap could not be recorded — rather than returning
200 over the one state the totality principle forbids. Deletes, yanks, and status
changes fan out the same way. Because every bucket holds everything at ack time, reads pin
one bucket and serve with no replication-lag windows.

Beside the fleet-wide write selection, each node holds a per-node **read
selection** (regional read-affinity): its region bucket when one is labeled and
matched, otherwise the write selection. A bucket carries an optional `@region`
label on any scheme (on S3 it also picks the signing region); a node learns its
own region once at boot, off the request path — `--node-region`, then AWS
environment, then instance metadata (AWS/GCP/Azure). Reads — package index,
artifact bytes, companion cache, presign, streaming — pin the read selection;
the two pins share one selection generation so the caches do not thrash. Bytes
come from the near bucket, judgment from the write bucket: every decision that
could reach upstream (proxy fill, an unclaimed-name denial, the origin claim that
gates serving) is settled on the write pin, and the root index, counters, leases,
and sync cursors stay on the write pin too. Presence on the read bucket is
trusted; a dangerous absence is confirmed on the write pin before any 404 or
fall-through; a bounded absence (a not-yet-copied artifact, a missed yank) reads
through to the write pin or is briefly accepted. The read pin leaves its bucket
on the same availability streak the write pin uses and returns only after the
full return window *and* a worker-confirmed caught-up check (no other bucket
holds an undrained `_repl/<region>/` note). Reads either follow the write pin
or are pinned to the region bucket after earning it; following the write pin onto
the region bucket during a failover earns nothing, and those reads leave with it.
A node that matches no region reads from the write
selection — misdetection costs latency, never correctness — and writes never
move off the write selection.

Real traffic feeds the health view. A dedicated multi-only loop GETs the tiny,
guaranteed topology stamp from every bucket, with a one-second deadline and no
overlapping sweep. Startup, runtime revalidation, and migration bound each
control operation too, at five seconds: their connections are cold, and DNS, TLS,
and a provider token exchange on a slow link or a slow board can take more than a
second without the bucket being down. GET is required because a body-less HEAD
404 cannot distinguish a missing object from a deleted bucket (`NoSuchBucket`).
The loop is independent of index, counter, and replication work, so a dead
bucket's retries cannot stall publishes or selection. Probes are traffic-gated: full cadence only
with recent traffic or an unhealthy bucket (re-probing unhealthy buckets is the
only way heal-back happens), decaying when idle. Classification is backend-neutral
and fail-closed: only timeouts (including HTTP 408), connection failures, and 5xx
are availability failures; authentication, permission, CAS, KMS, quota, and
configuration failures alarm without changing selection. Leaving is fast (three
consecutive failures by default); returning to a more-preferred bucket requires
five continuous healthy minutes. A switch invalidates generation-tagged caches
and schedules an audit of the newly selected bucket.

Repair notes drain on a bucket's unhealthy→healthy transition and on a slow
periodic backstop (`--repl-sweep-interval-secs`, default 300, decoupled from the
1 s worker tick). The periodic pairwise tree diff (sha256 comparisons, never
etags) is the lost-note backstop. Every node may sweep and diff — both paths are
conditional and idempotent, and selected-bucket leadership must not discard a
different node's only working path to a warm bucket. Per-bucket leases still
deduplicate index/audit work. `sync --to` mirror uploads replicate as truth on the same three tiers as
private — the operator's chosen corpus. Proxy-cache fills replicate too, but **asynchronously**: the fill is served the instant it commits
to the write bucket, then — after the response, off the request's critical path —
one durable `_repl/<peer>/…` note per peer is written in that bucket, and the
ordinary sweep drains it over the same copy path. A crash before the note is
written is healed by the tier-3 diff, which now copies a mirror cache to an absent
peer. There is no pre-ack fan-out for a fill (zero added download latency). Only
indexes, counters, and leases never copy. Which mechanism a mirror record takes
(pre-ack fan-out vs async note) is decided by the code path that writes it;
nothing in the sidecar records it.

The artifact leg of every copy (fan-out, sweep, reconcile) runs a stateless
transport ladder: a boot-computed matrix says whether the destination can pull
the source server-side (same provider, same credential identity, matching custom
endpoint — real AWS cross-region qualifies, two MinIO endpoints do not), and if
so it issues a signed CopyObject/rewrite/Copy Blob (zero bytes through the node)
before falling back to streaming and then the `_repl/` note. The matrix is
verified once at boot by copying the topology stamp per pair; `decide` and the
merge algebra never see the transport, so convergence is transport-invariant.

Every pair the matrix refuses — multi-cloud, two endpoints of one cloud, two
credential identities — moves its bytes *through* the node, which is the common
case, not a fallback. That leg streams: the source body is hashed chunk by chunk
as it arrives and staged past the multipart threshold (64 MiB) to a temp file
(the upload spool, reused), and the destination write takes that file. Resident
memory per in-flight copy is therefore `min(artifact size, that threshold)`:
anything smaller is held once and PUT in one request, anything larger streams to
disk and then out in multipart parts. The sweep's sixteen-copies-per-destination
fan-out peaks at 16 × 64 MiB per destination, which is what makes it safe on a
corpus with 900 MB wheels in it. The threshold is shared with the upload path on
purpose — staging earlier would only add a disk round-trip, since a body at or
under it is read back into memory to issue the one conditional PUT. The sha256 is compared against the source sidecar before the first
destination write, so a source that cannot be verified never puts a byte on a
peer — the streaming transport's equivalent of the copy transport's
content-checksum check, and the reason its ordering can be body-first.

**Ordering within a copy: the body, then the sidecar that names it.** A sidecar
is a bucket's assertion that a filename is truth with a given sha256, and nothing
downstream re-derives it — `decide` compares sidecar shas, the renderer copies
the sha into `simple/`, no audit re-hashes a stored body — so a sidecar standing
over a key whose body is not (yet) the one it names is a lie no reader on a hot
path can catch. Published in that order a crash is also *unhealable*: a bare
artifact gets a real sidecar from `records::backfill_sidecar`, while a bare
sidecar has no repairer and simply waits for the next writer to take the still-
free immutable key with different bytes. So every writer that owns the artifact
key's conditional create lands the bytes first: both upload origins and the
streaming replication copy. The server-side copy transport is one exemption
and stays sidecar-first, because its copy verb has no create-if-absent and a
pre-check is the only gate it can have. The proxy cache fill is the other: it
types the record before its bytes, because an untyped orphan body could later be
backfilled as private truth, and it publishes the body only after its sidecar
stands. A sidecar already standing there (a crashed, cancelled or refused fill,
a peer's copy whose body never landed) is adopted only when it names the same
mirror sha256 and size, merged by the same-sha rule (`sidecar_merge`) under a
conditional write; anything else refuses the fill and is left for the audit's
orphan sweep. `supersede_record`, which replaces rather
than creates, brackets its body-then-sidecar pair in a `.superseding` intent
marker so a crash between the two is a recognizable torn record the next rebuild
finishes. Pinned as a property of the write *sequence* in
`tests/conformance_publish_ordering.rs`.

Correctness does not depend on every node selecting the same bucket. Every
replicated document merges in one pure module (`src/replicate/decide.rs`): the
record (`decide`), its sidecar (`sidecar_merge`), the package claim
(`claim_join`) and the project status (`status_merge`). They share one origin
rank and one residual tiebreak, and exhaustive law tests hold each to a total
order — the property that makes N buckets agree whatever order pairs sync in.
The record merge has precedence
**tombstone ≻ origin (private ≻ mirror) ≻ union ≻ freeze**: deletes beat live
records, private beats mirror, artifact sets union, and logical yank/status
epochs settle metadata. Two different **mirror** bodies under one immutable PyPI
filename freeze both sides (both are
sha-verified against upstream before commit, so a byte divergence is an upstream-
compromise signal, not transit corruption). Mirror sidecars carry no
`upload-epoch-ms`, so there is no trustworthy order and the fail-closed freeze is
the only safe path. Two same-byte mirror records converge their yank/metadata
through the same merge private uses.
Different **private** bytes under one filename — possible only
when a partition moved the serialization point — resolve **first-uploaded-wins**:
each private sidecar carries `upload-epoch-ms` (server-stamped receive time), the
older wins, and the loser is quarantined, never deleted. When the two epochs are
within a 2 s skew or either is missing (legacy/mirror sidecar), the tiebreak is
untrustworthy and the conflict degrades to **quarantine-both + alarm** behind
`.frozen`. Either way `pypiron_replication_freezes_total` fires and a human
resolves by publishing a new filename. Private-over-mirror demotion is a
per-artifact operation on the ordinary copy path: drive `.origin` to private,
move the mirror body to `_quarantine/` behind a `.mirror-quarantined` marker,
copy the private record over. There is no staged package-promotion protocol.

**Demotion quarantine: the fence replicates, the evidence stays local.** A
mirror→private demotion leaves a loser — the mirror body the private claim
supersedes — and where that loser lives decides whether the storage manifest is
telling the truth. `.mirror-quarantined` sits *under* `packages/`, which the
manifest classes truth-replicated, and the merge never replicated it: one bucket
held an artifact, a sidecar and a marker its peers had never heard of, and no
verdict ever closed the gap. That is the state class that never converges by
design, which the totality principle forbids. The manifest wins — but not by
copying dead bytes to every bucket.

The rule the freeze path already follows, now stated once and applied to both:
**a suppression fence is truth and replicates; the body it suppresses is
evidence and stays on the bucket that resolved it.** A freeze writes `.frozen`
plus a tombstone (both replicate, both permanent), moves the losing body to
`_quarantine/<pkg>/<file>@<sha12>` (bucket-local, never copied), and leaves the
canonical key empty. A demotion does the same thing one artifact at a time:
`.mirror-quarantined` is the fence, the `_quarantine/` copy is the evidence, and
the canonical key ends **empty on every bucket**. Making the quarantine a real
*move* — marker first, verified `_quarantine/` copy, then drop artifact, sidecar
and companions — converges the record with no artifact bytes on the wire and no
new exemption anywhere. Every bucket ends holding the same one small marker, and
`packages/` is finally the 100% truth-replicated tree the manifest always claimed
it was.

That is where a demotion ends *as a demotion*. It has a second terminal state,
and reading the sentence above as the only one is what cost a durability bug:
republish the filename privately and the fleet converges on private truth with
**no marker anywhere**, because the fence's entire job is finished the moment
private truth holds the name (below). Both ends are settled; what may never
happen is a filename left with neither.

Three consequences, each the fail-closed direction:

- **Nothing is owed to a peer that holds no body.** The suppression is a fence,
  not a body; a bucket with the marker and nothing else serves nothing, and a
  failover to it cannot resurrect what the operator withdrew. Replicating the
  suppressed bytes would have been the fail-*open* answer — N copies of a
  withdrawn artifact, each relying on a marker to stay hidden, instead of none.
- **The marker, not the body, is what keeps the name closed.** `origin release`
  refuses while any key besides `.origin` remains under `packages/<pkg>/`, so the
  surviving marker is what stops a demoted name being released back to
  `unclaimed` — the one state that authorizes a proxy to re-fetch, clean, the
  artifact just suppressed. Drop the marker along with the body and that door
  opens. It is equally why the marker must never fence a *private* upload:
  handing the filename to private truth is the entire point of a demotion, so
  `Supersede` clears the marker once the complete private record lands — and
  `execute` clears a spent fence on either side of *any* verdict, since every
  reader already looks past a fence with a private sidecar beside it. The rule
  cuts both ways, which is the half that was missing. A settle is decided from a
  listing and applied later, so it must re-read before it suppresses anything:
  firing blind, it quarantined the very private record that resolved the
  demotion, and re-wrote a fence that a concurrent pass — holding the same
  listing-era read — was entitled to call spent and delete. Whichever landed
  second, the filename ended with no body and nothing authorizing its absence,
  which is exactly the door this consequence exists to keep shut. The audit's
  scan had always skipped a private sidecar under a fence; the merge had not,
  and audit and merge share one primitive precisely so they cannot drift.
  Re-reading is necessary and not sufficient, which is the other half: object
  deletes are unconditional, so a key that reads empty is not a key that stays
  empty — and this fence, alone among the three, leaves it writable throughout.
  What authorizes the drop is the `_quarantine/` copy, not any reading of the
  key: the settle removes the body only when it holds a verified copy of exactly
  the bytes standing there, and leaves the body alone otherwise. The same delete
  is why a replication copy re-reads the body under a key before publishing a
  sidecar naming it — the copy's immutable create makes the key its own, and a
  settle is the one pass entitled to take it back.
- **The marker names a filename, never a hash.** Two partitioned buckets can
  demote two different mirror bodies of one filename; a marker carrying its local
  sha would then differ per bucket and never converge. It carries only the
  filename, exactly as `.frozen` does. The hash lives in the `_quarantine/` key,
  which is where the bytes are. Nothing reads the marker body — every consumer
  tests for existence — so this is not a storage-format reinterpretation.

`Verdict::Noop` was the wrong shape for all of it, in precisely the way
`Verdict::Defer` was added to fix elsewhere. The catch-all
`(QuarantinedMirror, _) | (_, QuarantinedMirror) => Noop` asserted "the two sides
agree" over a pair where one side held a demotion the other had never heard of —
including the live case, where the peer was still *serving* the withdrawn
artifact under its own stale `mirror` claim. One symmetric verdict replaces it:
**settle the demotion on both sides** — drive each side's claim private (private
is terminal, so this is always the legal direction), create the marker, and move
any canonical body still standing into that bucket's own `_quarantine/`. `Noop`
survives for exactly one pair: both marked, both canonical keys empty. That is
also the strongest form of origin terminality — no bucket can be left holding a
live mirror record under a privately-claimed name, whichever bucket noticed
first.

**A tombstone subsumes the demotion fence.** The settled-delete test asks whether
a tombstoned record has anything left to clean, and it never asked about
`.mirror-quarantined` — so a tombstone landing over a demoted filename left the
marker standing on one bucket, the merge called the pair settled, and the two
buckets stayed one key apart forever. Tombstone ≻ everything, and a tombstone is
the stronger fence: it bars the filename permanently, where the demotion marker
deliberately does not. So the delete path *removes* the marker rather than
preserving it — unlike `.frozen`, which a tombstone keeps as the richer
diagnostic — and a surviving marker counts as debris, the same rule that already
keeps an orphaned sidecar re-firing until it is gone.

The withdrawal is legitimate history, not tamper: `verify-chain` treats a
`.mirror-quarantined` marker like a tombstone when a committed filename's sidecar
is gone. Otherwise every demotion of a checkpointed mirror snapshot would raise a
fleet-wide `vanished` fault — a tamper alarm for an operator's own supersede.

Every reachable bucket carries `_topology/stamp.json`, a hash of the ordered
bucket names plus an operator generation. Startup rejects disagreement. A
runtime mismatch leaves reads available and fences mutations. Changing the list
is explicit: stop the fleet, run `pypiron buckets migrate` with the new list,
then restart every node on it. Single-bucket mode creates no topology stamp,
health view, replication work, or probe traffic.
Startup stamps an unstamped bucket only when every configured bucket answered:
a silent bucket may hold a newer list, so a first boot during an outage refuses
rather than guess. A restart where every reachable bucket is stamped proceeds
through an outage — those stamps are its evidence (it still trusts the highest
*reachable* generation; a newer one on a silent bucket fences writes when it
heals). `buckets migrate` likewise refuses when no reachable bucket carries a
stamp and one did not answer, since the removed buckets can't be learned. After
committing, migrate re-reads `_repl/` on every kept and removed bucket; a note
there means a node kept writing, and the command fails with the list committed.
`origin release` re-runs converge: only still-claimed buckets are released, and
a failure prints each bucket's freshly read claim.
Shrinking a multi-bucket fleet to one skips migration: stop the fleet and
restart with the lone bucket, where topology stamps are dormant.

## Publish-then-install

The one real cost of async rebuild is the CI pattern: job A publishes, job B
immediately installs, and pip doesn't retry on missing versions. The fix is an
optional synchronous mode where the upload handler polls its own index until the
file appears (bounded, a few seconds) before returning 200. Read-your-writes by
waiting — dumb and effective.

## What "no DB" honestly costs

Transactions, uniqueness constraints, and queries. Mapped to PyPI features:

- **User accounts / API tokens** — the only feature that genuinely wants a
  database. For private registries, two static basic-auth credentials (an
  uploader and an admin) cover the real roles without one.
- **Search beyond `/simple/`** — deprecated upstream anyway; skip.
- **Per-package download stats** — a best-effort, *lossy* analytic, not a DB
  feature: counted in memory on the GET path and rolled up to sharded daily
  files under `_counters/` (see below). A crash can lose recent history; it can
  never lose correctness, because the counters are never truth.

So the no-DB claim holds for **private registries**, which is the explicitly stated
target. For a multi-tenant pypi.org clone it wouldn't, and we shouldn't try.

## Storage layout (the contract)

Everything in one tree, on disk or any cloud backend (S3, GCS, Azure). This
layout *is* the schema — treat changes to it like database migrations.

**Vocabulary:** "project" is the spec/web-facing surface (the Simple API and HTML pages, per PEP 503/691); "package" is the stored entity under `packages/` below.

```
packages/<pkg>/<filename>                # artifact, immutable once written
packages/<pkg>/<filename>.meta.json      # sidecar (see below)
packages/<pkg>/<filename>.metadata       # PEP 658 core metadata, extracted from wheel
packages/<pkg>/<filename>.provenance     # PEP 740 provenance object, relayed verbatim from upstream
packages/<pkg>/<filename>.tombstone      # permanent filename-reuse fence: normally a private delete;
                                         #   also accompanies a completed multi-bucket freeze. Excluded
                                         #   from indexes; NEVER lifecycle-expired.
packages/<pkg>/<filename>.frozen         # freeze marker (multi-bucket): two buckets committed different
                                         #   bytes under one filename (a split-brain, §6.3). Quarantine
                                         #   copies preserve both bodies; canonical records stay occupied
                                         #   behind this marker plus a tombstone so a raced replacement is
                                         #   never deleted. Indexes and direct reads reject the name. Written
                                         #   FIRST so a quarantine crash remains a freeze; resolve by
                                         #   publishing a new filename.
packages/<pkg>/<filename>.mirror-quarantined # the fleet-wide fence for a mirror->private demotion, and
                                         #   the ONLY part of a demoted record that replicates. Names the
                                         #   filename, never a hash (two buckets may have demoted two
                                         #   bodies; the hash lives in the _quarantine/ key). Once settled
                                         #   the canonical key is EMPTY on every bucket and the body sits
                                         #   in _quarantine/ on whichever bucket held it. Suppresses the
                                         #   name from indexes and direct reads; NEVER fences a private
                                         #   upload of the same filename — that is the intended
                                         #   resolution, and it clears the marker. A tombstone removes it.
packages/<pkg>/<filename>.superseding    # a replication supersede is mid-flight over this record; holds
                                         #   the sidecar it is installing. Replacing an adjudicated record
                                         #   touches the body and then the sidecar naming it, and no object
                                         #   store makes that one write; the body must go first (a sidecar
                                         #   published over a still-old body advertises the SUPERSEDED
                                         #   bytes as current, which on a demotion are the ones the
                                         #   operator withdrew — the fail-open direction), so
                                         #   the crash window leaves the body AHEAD of its sidecar. Nothing
                                         #   re-hashes a stored body in the normal course and both buckets'
                                         #   sidecars stay identical, so `decide` would read the torn record
                                         #   as agreed forever. Written before the body, deleted once the
                                         #   sidecar names it. An index rebuild that finds one installs
                                         #   its sidecar if the body already matches, but deletes it only
                                         #   once that answer is final — body matches, or the marker is
                                         #   older than the intent grace — because the supersede may still
                                         #   be running and its next write would overtake a stale read.
                                         #   Never suppresses the name; the record is live throughout.
packages/<pkg>/.origin                   # nonce-bearing {origin, nonce} NEVER-DELETED claim
                                         #   (private|mirror|unclaimed); legacy plaintext still reads
packages/<pkg>/.project-status.json      # PEP 792 {status, reason?} plus pypiron-epoch +
                                         #   pypiron-origin. Absent == active@0.
simple/index.html                        # materialized views (regenerable)
simple/index.json
simple/<pkg>/index.html
simple/<pkg>/index.json
_dirty/<pkg>!<root>[~<seq>].intent       # empty marker: a writer is touching this package;
                                         #   cross-bucket work rotates one unique root family
_dirty/<pkg>!<root>[~<seq>].commit       # empty marker: truth changed, rebuild now
_state/fp-<shard>.json                   # audit fingerprints: pkg -> listing hash at last rebuild
_state/inventory.json                    # regenerable aggregate (pkg/file counts); nodes read it for `/`
_state/requires-<shard>.json             # used-by memo: per package, the artifact whose `.metadata`
                                         #   stood for its newest release and that release's
                                         #   Requires-Dist, grouped by named project. Written after
                                         #   the used-by files it touched, so a crash leaves it stale
                                         #   and the next pass redoes the work.
_state/used-by/<pkg>.json                # the inverse: each package whose newest release requires
                                         #   <pkg>, with its lines. Read by the project page. The tick
                                         #   refreshes what it rebuilt, the audit everything (a
                                         #   `.metadata` read only when a newest release moved), and
                                         #   `rebuild-index` regenerates both from scratch.
_state/proxy-dependencies.json           # proxy `include-dependencies` memo: per project, each
                                         #   served release's Requires-Dist, read from upstream
                                         #   PEP 658 files. Pure cache (keyed by upstream URL):
                                         #   delete it and the next start re-reads every release.
_sync/cursors.json                       # mirror-over-HTTP sync memo: pkg -> last upstream ETag
                                         #   (config-keyed). Pure cache for conditional fetch;
                                         #   never truth, never a view — delete it and the next
                                         #   sync re-fetches. Served by admin GET/PUT /sync/cursors.
                                         #   Sync merges its refreshed entries into a fresh GET at
                                         #   run end and never PUTs over a memo it couldn't read;
                                         #   two saves (or a failover) inside that GET->PUT window
                                         #   can still drop one run's entries (a re-fetch).
_advisories/osv-pypi.zip                 # the OSV PyPI advisory export, carried VERBATIM (like
                                         #   .provenance): powers the malware block set + org audit.
                                         #   A leader-authored control SINGLETON: written write-through
                                         #   to every healthy bucket on each publish and reseed-if-absent
                                         #   healed, so a failover to any bucket stays armed. Delete it
                                         #   and the leader refetches (or a sync/ferry re-delivers).
                                         #   Never per-package truth. Reader GET / admin PUT
                                         #   /advisories/feed.
_advisories/quarantined.json             # normalized names whose relayed PEP 792 status is
                                         #   `quarantined`, so the byte gate refuses their mirror-origin
                                         #   files by a hash probe the moment a status changes. The gate
                                         #   also reads the status itself (one GET per project per 30 s),
                                         #   so a missing or stale copy never un-blocks. A DERIVED view of the per-package
                                         #   .project-status.json sidecars, replicated like the zip
                                         #   because re-deriving it costs a whole-corpus walk.
                                         #   {"quarantined":[...],"pypiron-epoch":N}: every writer
                                         #   read-modify-CASes it — a status write publishes its own
                                         #   one-name increment, the audit sweep republishes the whole
                                         #   set as repair — and every node re-polls it every 30 s.
                                         #   An ABSENT key, an unreadable body (the pre-envelope bare
                                         #   array parses as unreadable, on purpose) and a LOWER epoch
                                         #   all retain the last set (never un-quarantines).
_advisories/report.json                  # the org audit: hosted (name, version) rows a known advisory
                                         #   affects, joined with 30-day counters, ranked by installs.
                                         #   Served admin-gated at /audit + /audit.json. Both this and
                                         #   quarantined.json are DERIVED from the zip + corpus.
_leader/lease.json                       # multi-node lease (holder, term, expires-at); an empty
                                         #   holder = released at shutdown (a CAS over the holder's
                                         #   own ETag, never a delete, so it cannot clobber a successor)
_topology/stamp.json                     # multi-bucket only: fail-closed config check — a hash of the
                                         #   ordered bucket identities + operator topology generation,
                                         #   CAS-written/verified on every reachable bucket at startup;
                                         #   a bare bucket is stamped only when all buckets answered.
                                         #   One bucket: absent, dormant.
_format/stamp.json                       # storage-format fence — a single integer the on-disk layout
                                         #   is at. ABSENT == format 1, the permanent rule; never written
                                         #   while at format 1. A future format bump stamps the new
                                         #   number (its first writer is the format-upgrade tooling);
                                         #   an older binary reads it at startup and REFUSES rather than
                                         #   writing an older layout into a newer tree. Read-only gate
                                         #   today — nothing here writes it.
_repl/<dest-tag>/<pkg>/<file>!<nonce>    # multi-bucket repair note, FAILURE-PATH ONLY. Written in the
                                         #   selected bucket before ack when a synchronous fan-out to a
                                         #   destination fails/times out; drained by the sweep (on that
                                         #   bucket's heal and a slow periodic backstop), deleted on
                                         #   convergence. A healthy fan-out writes none. <file> may be
                                         #   .origin or .project-status.json for package-level truth.
                                         #   <dest-tag> is the destination bucket's stable identity tag
                                         #   (buckets::bucket_tag of its configured name), NOT its list
                                         #   position — so a topology reorder/removal can neither orphan
                                         #   the note nor point it at the wrong bucket. One bucket: never
                                         #   written. A note whose delivery fails for a non-availability
                                         #   reason (damaged sidecar, malformed claim) is RETAINED — never
                                         #   capped, aged out or moved aside, since it may be the only
                                         #   record of the debt; it keeps region reads and migrate fenced,
                                         #   logs at error and counts in
                                         #   pypiron_replication_marker_failures until the record is
                                         #   repaired or `buckets migrate --force` accepts it.
_repl/<dest-tag>/_backfill!<nonce>       # backfill sentinel: an empty read-affinity fence a freshly-
                                         #   added bucket seeds on every peer at `buckets migrate`, so the
                                         #   new bucket serves no region reads until a clean reconcile
                                         #   proves the corpus converged onto it. Same <dest-tag> keying
                                         #   as the repair note: the fence follows its bucket across a
                                         #   reorder. Not a repair note (names no package), so the marker
                                         #   sweep never tries to deliver it — only a clean reconcile
                                         #   drains it. Clean = every peer eligible and diffed, no
                                         #   package diff failed, and no merge deferred (a Bare or
                                         #   Untyped record on either side). A deferral on a Bare side
                                         #   marks that bucket dirty so its rebuild backfills the
                                         #   sidecar; an Untyped record holds the fence until an
                                         #   operator deletes or re-publishes it. An unclean pass
                                         #   logs a warning naming the fenced buckets and why. One
                                         #   bucket: never written.
_transparency/chain/<seq>.json           # append-only hash-chained audit checkpoint; create-only,
                                         #   CAS-allocated seq (If-None-Match). Commits per-file artifact
                                         #   sha256 deltas, churn-sized like the audit. A WITNESS — never
                                         #   truth, never a view; delete resets tamper-evidence history,
                                         #   never breaks the server. Never replicated, never lifecycle-
                                         #   expired. Truncation/rollback hardening: Object Lock in
                                         #   COMPLIANCE mode on this prefix (GOVERNANCE is removable with
                                         #   the same creds, so it does not stop a credential-holding
                                         #   attacker). A forged append that re-commits a file under new
                                         #   bytes is NOT auto-defeated — verify-chain surfaces it as a
                                         #   reviewable fingerprint-change finding.
_quarantine/<pkg>/<file>@<sha12>         # multi-bucket: a frozen conflict loser or demoted mirror loser,
                                         #   preserved under its own content hash. Quarantine is per
                                         #   artifact, never deleted; there is no staging tree.
_counters/seg/<metric>/<day>/<shard>/<id>.json   # download counters: node-flushed delta segments
                                         #   (write path; <id> is a unique per-incarnation id). LIVE
                                         #   TALLIES — bucket-local, never replicated; a failover
                                         #   loses at most the current day (the declared loss window).
_counters/day/<metric>/<day>/<shard>@<bucket>.json  # frozen per-shard day total for ONE bucket's
                                         #   segments (leader compaction). <bucket> is that bucket's
                                         #   sanitized configured identity ([A-Za-z0-9._-], never its
                                         #   index): segments live only on the bucket their node had
                                         #   pinned, so each bucket is frozen from its own in isolation
                                         #   and a read SUMS the variants. A frozen file wins over that
                                         #   bucket's seg dir, so a crash mid-compaction can't double-
                                         #   count or shrink a total; and since the sentinel names its
                                         #   bucket, a bucket unreachable during a pass is skipped whole
                                         #   and frozen by a later one.
_counters/day/<metric>/<day>/_summary@<bucket>.json # that bucket's day total + busiest keys
                                         #   (dashboard reads; the day is the sum of the variants).
                                         #   The _counters/day/ ROLLUP is leader-authored, immutable
                                         #   truth: every bucket converges on the UNION of the variants
                                         #   so a failover keeps the /audit ranking and /stats history.
                                         #   Identity rides in the FILENAME, not a new path component,
                                         #   so every key keeps its arity for classification and
                                         #   retention. The seg/day split sits above <metric> so a
                                         #   static prefix classifies each half.
                                         #   Sharded by package first char (0-9a-z, _).
_staging/<ts>-<pid>-<filename>           # cloud only: a >64 MB upload streams here, then
                                         #   copy-if-not-exists publishes it to its final key.
                                         #   Transient (the object-store analog of disk's .tmp +
                                         #   rename); never referenced by an index. A dropped
                                         #   request aborts its multipart upload or deletes its
                                         #   staging object in the background (StagingGuard); a
                                         #   hard crash or a failed delete can still orphan one,
                                         #   and so can an unfinished multipart upload — on
                                         #   _staging/ or, during S3's multipart copy, on the
                                         #   final key. The operator's bucket lifecycle rules
                                         #   (docs: standard-cloud) reap both; the server cannot
                                         #   list unfinished multipart uploads.
```

**Per-file record states.** What the objects under one
`packages/<pkg>/<filename>` mean is decided in one place,
`replicate::classify_record`; the merge, the index renderer, the yank and the
upload-time repair all match on its answer and never on the raw markers.
Precedence is freeze ≻ tombstone ≻ demotion fence ≻ body. `settled: false`
names a torn state — a crash mid-operation the next pass finishes.

| State | Objects | Listed | Yank / time repair | Merge |
|---|---|---|---|---|
| `Frozen{settled}` | `.frozen` (settled: + `.tombstone`, nothing else) | no | 409 | settled pair `Noop`; settled vs. unfrozen `PropagateFreeze`; any torn side `FinishFreeze` on both |
| `Tombstoned{settled}` | `.tombstone`, no `.frozen` (settled: no body, sidecar, companion or demotion fence) | no | 409 | settled pair `Noop`, else `Tombstone` |
| `QuarantinedMirror{settled}` | `.mirror-quarantined` over a non-private record (settled: canonical key empty) | no | 409 | settled pair `Noop`; private peer `Supersede`; else `SettleMirrorQuarantine` |
| `Live{sha, origin, superseding}` | body + typed sidecar (a private sidecar beside a spent demotion fence included) | yes, unless a mirror under a private claim | allowed; 409 while `superseding` | copy / adopt / supersede / freeze |
| `Bare` | body, no sidecar | no (the authoring rebuild backfills it first) | 404 | `Defer` |
| `Untyped` | body + sidecar with no origin, package unclaimed | yes | allowed (time repair needs private) | `Defer` |
| `Absent{debris}` | no body, no fence (debris: a sidecar or companion left, which the audit drops) | no | 404 | `Copy` from a live peer |

`.superseding` is a modifier of `Live`, not a state: only a re-hash can tell
which way the supersede tore, and the index rebuild's
`finish_interrupted_supersedes` is what does it. The direct-URL file route and
the upload fence ask narrower questions over HEADs (is the name fenced? is a
demoted or late-mirror record being served?) and agree with the table on every
input they read; `verify` stays an independent oracle of it on purpose.


**Replication class (multi-bucket).** Every top-level prefix is classified in one
registry — `src/layout.rs`. A unit test fails CI when a prefix const it lists has
no declared class; the list is hand-kept, so a new prefix const joins it in the
same change. Six classes:

| Prefix | Class | Replicates? |
| --- | --- | --- |
| `packages/` | truth-replicated | yes, per record — three-tier fan-out → `_repl/` notes → reconcile. Private truth and `sync --to` uploads fan out pre-ack; proxy-cache fills replicate too but **asynchronously** — a post-serve `_repl/` note the sweep drains, healed by the reconcile diff — so any bucket serves the whole corpus, cached bytes included. No standing exceptions: a demotion loser *leaves* this tree rather than sitting in it unreplicated — its `.mirror-quarantined` fence replicates, its body moves to `_quarantine/`, and the canonical key ends empty everywhere. The one key under this prefix that is deliberately bucket-local is `<filename>.superseding`, and it is transient rather than an exception: it is not in the replicated record set, it is written and deleted inside one `supersede_record`, and one left behind is cleared by the first index rebuild whose `finish_interrupted_supersedes` sees a final answer — the body already matches, or the marker is older than the intent grace, so its writer is finished or dead (or by `drop_record_objects`, if a tombstone or freeze lands over the filename first). Deletion uses a re-listing to skip a marker another supersede rewrote meanwhile; with no conditional delete in storage, a rewrite landing in the one round trip between that re-listing and the delete is the residual. So the tree converges because the marker always goes, not because it replicates — which is why a bucket-local key can live under a truth-replicated prefix without contradicting the class |
| `_advisories/osv-pypi.zip`, `_advisories/quarantined.json`, `_transparency/chain/` | singleton-replicated | yes — control records written write-through to every healthy bucket + reseed-if-absent; the chain is written through so a failover continues the seq rather than restarting genesis, and `verify-chain` walks every bucket. `quarantined.json` is the one member that is a **derived view**, not authored state: truth is the per-package `.project-status.json` sidecars, and the audit sweep rebuilds the whole set from them, so deleting the key costs one sweep. It is replicated rather than re-derived per bucket because re-deriving costs a walk of the whole corpus, and a node booting onto a bucket that lacks it would come up under-blocked. Nor is it leader-only: every status write publishes its own one-name increment, so a freeze does not wait on a sweep — see below |
| `_counters/day/` | replicated-rollup | yes — leader-authored, immutable day-rollups, each naming the bucket whose segments it summed (`<shard>@<bucket>.json`), reseeded copy-if-absent until every bucket holds the union, so a failover keeps the /audit ranking and /stats history. The reseed is a union mesh, not a push from the write pin: each bucket authors its own variants, so a peer's rollup has to reach the pin too or a read there would report a short day |
| `_counters/seg/`, `_quarantine/` | declared-loss | no — two bounded, annotated losses. `_counters/seg/`: the current day's un-rolled-up live tallies, at most one day. `_quarantine/`: the losing byte-sets of freezes and demotions resolved on that bucket — never a byte the fleet serves, never the winner, and always announced by a fence (`.frozen` + tombstone, or `.mirror-quarantined`) that *does* replicate. Calling the quarantine tree "derived" was the comfortable lie: a preserved loser is not recomputable from anything |
| `simple/`, `_advisories/report.json`, `_state/`, `_sync/cursors.json` | derived-per-bucket | no — each bucket rebuilds/re-derives its own from the truth it holds |
| `_leader/lease.json`, `_repl/`, `_topology/stamp.json`, `_format/stamp.json`, `_staging/`, `_dirty/` | coordination-per-bucket | no — bucket-local by design; replicating it would be wrong |

`_format/stamp.json` is coordination-per-bucket even though nothing writes it at
format 1 (absent == format 1): each bucket's stamp records the format of *that*
bucket's tree, so copying a format-2 stamp onto a bucket not yet migrated would
make it lie. Migration (the parked format-2 deferral in `private/ROADMAP.md`)
writes each bucket's stamp as it converts that bucket.

The transparency chain is singleton-replicated: leader-authored links are written
through to every bucket so a failover continues the chain instead of restarting at
genesis, and `verify-chain` walks every bucket's chain and diffs it against every
bucket's sidecars. Counters split by half — the immutable day-rollups replicate,
the current day's live segments are the one declared-loss window. That split is
also why a rollup names its bucket: because segments are bucket-local, a finished
day can have segments on several buckets at once, and a single shared
`<shard>.json` would let the first bucket to freeze claim the whole day — it
reseeds everywhere as truth, and the next leader elsewhere reads it as "already
frozen" and sweeps that bucket's segments without ever summing them. A completed
day is therefore exact once every bucket has been reachable for one rollup pass;
a bucket unreachable until retention expires loses its share, which is a wider
window than the ≤1-day live-tally loss and the reason the freeze is per-bucket
rather than fleet-wide.

**The quarantined set propagates on writes, not on the sweep.** `quarantined.json`
carries a monotone `pypiron-epoch` (the envelope pattern `.project-status.json`
already uses), and every writer goes through one read-modify-CAS: read the
envelope, apply the edit, `epoch+1`, `put_if_match` (or `put_if_absent` when
absent), bounded retries, error when they run out. Three sources of edit:

- an **increment** from a status write — the admin API, or the proxy relaying an
  upstream freeze — adds or drops exactly that one name, so two nodes freezing two
  projects at the same moment both land. The writing node also arms its own
  in-memory set first, so it refuses the bytes on the request that follows;
- the worker's **re-derive**: draining a package's dirty marker, the selected
  bucket's tick reads that package's durable status and publishes the same
  one-name increment from it (a GET and nothing more when it already matches;
  nothing at all for a package with no stored bytes). Before it *writes*, it
  reads the status again, after reading the set: a newer status write then
  either moves the set under this CAS or publishes after it, so a status read
  the worker took before an operator's freeze can never undo it.
  Every status writer leaves its marker *after* its own publish, whatever that
  publish returned, so this is both the retry for an increment that failed or
  crashed mid-write and what orders two racing increments: a stale relay whose
  publish lands after an operator's newer one is followed by its own marker, and
  the rebuild that drains it publishes from the final status, last. A failed
  re-derive holds the package's markers, like a failed rebuild. The admin API
  still answers 200 when only its publish failed — the status and its marker are
  durable, and the worker finishes the job; it answers 503 only when the marker
  could not be written either;
- the audit sweep's **repair**, the whole set re-derived from the sidecars. When
  the stored epoch has moved since the walk began, the repair is three-way merged
  onto it — what the other writers added since the walk's base stays, what they
  removed stays removed — rather than skipped, so a busy fleet still repairs.
  That is also what makes an expired leader harmless: the lease has no fencing
  token, but every edit made since its own base survives its merge.

Every node re-checks the key every 30 s by default (`--quarantine-poll-secs`), on its own
worker tick — never behind the advisory tick, which runs on `reconcile_interval`
and serializes behind a 32 MB OSV refetch. Steady state is one 1-key LIST; the
body is read only when the key moved. Readers never move backwards: an absent key,
an unreadable body (the pre-envelope bare array now fails to parse on purpose) and
a lower epoch all keep the live set, so a failover onto a stale bucket cannot
un-block anything. The reseed heals on epoch too, not presence.

`<pkg>` is always the PEP 503 normalized name. Index rebuilds include only
artifact files — metadata companions, tombstones, freeze markers, and dotfiles
are excluded by suffix/prefix. A tombstone or freeze marker suppresses its base
filename from indexes and direct server reads even while the canonical record
remains occupied. A mirror-quarantine marker suppresses the same way; once its
demotion settles the canonical key is empty, so the only time it stands beside a
live record is the moment a private supersede is landing one — and that supersede
clears the marker as its last step.

**Storage-format bump policy (`_format/stamp.json`).** The whole tree is at a
single format number; today that number is 1 and no stamp is written (absent ==
format 1, permanently). The load-bearing rules:

- An additive field with a safe serde default never bumps the format — only a
  rename, move, or semantic reinterpretation of existing bytes does.
- The stamp records the format pypiron *writes*, never the maximum it can read.
  A fresh format-N node must not stamp N on first boot against an N-1 tree, or it
  poisons rollback; the number advances only on a deliberate bump.
- A bump is rolling and zero-downtime: upgrade every binary fleet-wide first
  (they keep writing N-1), *then* one explicit CAS flip by the format-upgrade
  tooling. A binary rolled back past the bump refuses at its next start — that
  refusal is the safety net. Unlike `buckets migrate`, no fleet stop is needed.
- The gate is startup-only; straggler safety rests on operator ordering (upgrade
  before flip). If a future bump proves stragglers real, the leader-lease
  per-tick read (`src/lease.rs`) is the near-free re-check hook — deferred until
  then.
- Any future *runtime* format detection must be per-bucket quarantine
  (selection-blocked style, per-bucket gauge), never a global write fence and
  never a process exit; startup-total refusal applies to startup alone.
- A corrupt stamp refuses (it is not silently recreated): stamps write
  atomically on every backend, so a byte that will not parse is foreign
  interference, not a torn write. Absent is the valid format-1 state.
- Indexes under `simple/` are exempt: they are regenerable views, so a rebuild
  *is* their migration.

The gate reaches the tree through `StorageArgs::build_for_write` /
`build_all_for_write` (serve calls it directly on the same handles it hands
topology, ordered format → topology → serve). `sim.rs` is untouched — it injects
raw storages and never goes through `StorageArgs`, so it never carries a stamp.

*Rejected — a per-sidecar `writer` field* (so it is not re-added): sidecar bytes
flow through raw byte-equality (`src/publish.rs`, `src/proxy.rs`) and the
replication merge tiebreak digests whole sidecars (`src/replicate/decide.rs`), so
any writer-varying field would manufacture spurious conflicts and churn.
Per-write provenance, if ever needed, belongs in an append-only home, not the
sidecar.

Sidecar schema (`<filename>.meta.json`), all captured at write time:

```json
{
  "sha256": "<hex>",
  "size": 12345,
  "version": "1.2.3",
  "upload-time": "2026-06-11T00:00:00Z",
  "upload-epoch-ms": 1749600000000,
  "requires-python": ">=3.9",
  "yanked": false,
  "origin": "private",
  "yank-epoch": 0
}
```

`yanked` may be `false` or a reason string (PEP 592). `origin` (`"private"` |
`"mirror"`) is the per-artifact origin, captured so the replicator can decide
"replicate private truth only" from bucket state alone, not history; it is
absent on legacy sidecars, where the worker backfills it from the package-level
`.origin` claim. `upload-epoch-ms` is the server-stamped receive time (epoch
milliseconds), the **first-uploaded-wins** tiebreak for the rare cross-partition
byte conflict: the older epoch wins, the loser is quarantined. It is absent on
legacy sidecars and on mirror artifacts; a conflict with either side missing it,
or with the two within a 2 s skew, degrades to quarantine-both + alarm.
`yank-epoch` counts yank/unyank flips and `upload-time-revision` counts
historical upload-time repairs; both are absent when 0. The cross-bucket merge
adopts one whole sidecar (no wall clocks, which two buckets cannot agree on),
ranked by: higher `yank-epoch`; at equal epochs, yanked over not (fail-closed);
then higher `upload-time-revision`; then the deterministic sidecar-digest
tie-break. Yank history ranks first so no number of timestamp repairs on one
side of a partition can undo a yank made on the other; the cost is that such a
repair loses and must be re-run. Sidecars written before
`upload-time-revision` existed counted repairs in `yank-epoch`, which only
overstates their yank history. Timestamp repairs use the same CAS,
intent/commit, and fan-out path as yanks, preserving yank state and the
server-stamped `upload-epoch-ms`. Old sidecars may carry a `snapshot` bit; it
is ignored. All fields default when absent, so every pre-migration
sidecar still parses (a legacy/proxy mirror sidecar reads as a cache). Rebuilds
read sidecars only;
if a sidecar is missing (legacy file), the rebuild backfills it by hashing the
artifact as it streams (never held in memory; a body whose length disagrees
with its listing fails the rebuild) — create-only, so a real write-time sidecar
always wins the race — then re-hashes it to confirm nothing replaced it.
A rebuild re-reads only the sidecars whose listing change detector (ETag +
version, or inode + nanosecond mtime + size on disk) moved since this process last
parsed them; the parse memo lives in RAM only (src/sidecar_cache.rs), so it is
never state to migrate or roll back.
PEP 658 serving falls out of the layout: `<artifact-url>.metadata` maps directly
to the adjacent stored file. PEP 740 provenance works the same way —
`<artifact-url>.provenance` maps to the stored object. pypiron **relays**
provenance through `sync` and the proxy; it never verifies (verification is the
consumer's end-to-end job and works offline against a cached Sigstore trust root)
and never synthesizes it, so a direct upload carrying first-party `attestations`
is refused. A mirror serves a point-in-time snapshot, so the companion is treated
as immutable like the artifact it describes.

**Origin-claim lifecycle** (`.origin`). The
claim is a **never-deleted** object with a small monotone lattice of states, and
every transition is a conditional write (CAS):

```
  (absent) --claim--> private            create-if-absent (put-if-none-match)
  (absent) --claim--> mirror             create-if-absent
 unclaimed --claim--> private | mirror   put-if-match on the sentinel
    mirror --demote--> private           put-if-match (private beats mirror on merge)
private|mirror --admin release-> unclaimed  put-if-match (empty package only)
   private is terminal outside the explicit admin release
```

After creation the claim never returns to *absent*: absent is what authorizes a
proxy to fill from upstream. `unclaimed` reads as "no claim" while keeping the
object present. Each state write is JSON with a fresh 128-bit nonce:

```json
{"origin":"private","nonce":"0123456789abcdef0123456789abcdef"}
```

The nonce prevents an etag ABA when disk etags are content hashes. Legacy
plaintext claims still parse. The mirror→private demotion is a direct per-artifact
CAS on the copy path — no staged manifest, no promotion barrier: drive `.origin`
to private, move each mirror body to `_quarantine/` behind a `.mirror-quarantined`
marker, then copy the private record over. The demotion settles on its own when no
private record follows: the marker is the terminal state, not a step toward one.
Mirror writers land the artifact and then the sidecar that names it, like every
other writer of a `packages/` record, and re-check the claim immediately before
publish, so a slow download that straddles demotion either aborts or leaves a
typed mirror loser for later quarantine — which the next audit pass moves aside
idempotently, under its own content hash, without disturbing the first loser.
The claim, not the occupancy of the canonical key, is what fences that writer:
private is terminal and never-deleted, and a mirror upload cannot survive the
post-publish claim re-check under it.

Nothing automatic releases a claim — not a request failure, not the audit. An
empty mirror claim looks the same whether its fill died before the bytes landed
or an admin evicted the cache, and either way upstream lists the name; freeing it
would let an uploader take a public name private. The one release,
`pypiron origin release <pkg>`, requires every configured bucket to
be reachable and empty of all package truth except the claim, plus no write
intents or replication notes for that package. Deletes never touch `.origin`.
Like tombstones, `.origin` is never lifecycle-expired.
An admin DELETE of mirror cache bytes remains local in single-bucket mode but is
rejected with multiple buckets — now doubly. It never could be atomically fenced
against a concurrent mirror→private demotion, and manufacturing a private
tombstone after an uncertain claim movement would propagate an eviction over
private truth. And now that a cache replicates, evicting it on one bucket would
just resurrect from a peer copy on the next reconcile, while a fleet-wide *mirror*
tombstone would permanently bar a re-fillable filename — the opposite of a cache's
contract. So a cache leaves the fleet only by demotion-quarantine (a private
upload of the same name supersedes it, the existing per-artifact path) or by
`origin release` (every bucket reachable and empty). Demotion-quarantine really is
fleet-wide now: the settle verdict drives *every* bucket to drop the canonical
record, so there is no peer copy left to resurrect from — and the marker it
leaves behind is what makes `origin release` refuse the demoted name. There is deliberately no
per-file multi-bucket cache purge; a fail-closed "purge across all reachable
buckets" operation, the same shape as `origin release`, is a parked follow-up
(`private/ROADMAP.md`).

**Project-status lifecycle.** The stored PEP 792 fields stay at the top level; `pypiron-epoch` is a monotonic local event counter and
`pypiron-origin` records the private or mirror world that authored it. Legacy
files omit both and read as epoch zero. Every set or clear CAS-bumps the epoch,
and a clear persists an explicit `active` event instead of deleting the file —
with one bucket too, or a status changed while a fleet was evacuated to one
bucket would lose the merge to the older event when the fleet grew back.
Mirror-tagged status — a proxy's relay of upstream —
ranks below anything an operator wrote, private-tagged or untagged; among
those, cross-bucket merge takes the greater epoch, then the more restrictive
state, then private over untagged, then the canonical record sha256 as a
deterministic reason tie-break. Untagged ranks above mirror outright, not by
epoch: with private ≻ mirror regardless of epoch, ordering untagged by epoch
against both was a three-bucket cycle whose winner depended on sync order.
Corrupt files and storage
read failures never default to active.
A proxy relay is a conditional advance: its never-over-private and no-op guards
are re-judged against every CAS read, so a private event that lands mid-relay
is never overwritten.
Mirror status replicates like any other status: the cached bytes replicate, so
the status that gates them must too, or a failover would serve what upstream
froze. When a private claim supersedes a mirror one, the copy path
(`reconcile_project_status`) normalizes a tagged mirror event found
under a private claim to private `active@0`, so a mirror-authored status can
never become fleet private truth. Tagged private history is never overwritten by
a mirror event. There is no staged manifest and no source read needed for
recovery — the merge is a function of both buckets' current state.

## Honest scaling limits

Measured against a fabricated full-PyPI-shaped corpus (see
[BENCHMARK_RESULTS.md](BENCHMARK_RESULTS.md#scale-full-pypi-measured)):

- Per-package index work is serialized through the bucket-local lease — fine,
  uploads are rare by definition.
- Global index regeneration is rare (only on package-set changes), batched per
  tick, and a multi-MB HTML file served statically with gzip is a non-event.
- Polling `_dirty/` at a ~1s tick costs pennies a day in S3 LIST requests.
- In single-bucket mode, every steady-state cost scales with what *changed*;
  only the audit (cheap LISTs) and `rebuild-index`/`verify-index` (explicit)
  scale with what *exists*. Filename non-reuse adds two concurrent HEADs per
  upload, the tombstone and `.frozen`. Private delete adds its
  checked origin reads and tombstone write. Single-bucket serving adds no
  origin or visibility-fence reads.
- Multi-bucket mode adds per-node health probes and failure-only repair-note
  sweeps, plus one extra private copy per destination. A local package-index read
  fences on the read pin with an initial origin GET and a
  final exact-observation GET. A local artifact or served companion read adds
  those two origin GETs, tombstone/frozen/mirror-quarantine HEADs, and a sidecar
  GET when the claim or quarantine marker requires one. Under read-affinity these
  fence reads run against the region (read) bucket, where presence is trusted;
  only when the read bucket lacks the claim is the upstream-eligibility decision
  re-confirmed on the write pin, so a dangerous absence is never trusted locally.
  Proxy fills and
  passthroughs add eligibility, claim, marker, and upstream work dynamically;
  they have no single fixed request count.

Backups and disaster recovery are a selling point, not a feature: it's just files.
rsync it, version the bucket, done.
