# Vision

An ultra-fast, reliable, standards-compliant PyPI server for private registries that only serves static files. No database.

Truth lives in the packages tree: immutable artifacts plus write-time metadata sidecars (hashes, name/version, yank flags, extracted PEP 658 METADATA). The simple index (PEP 503 HTML, PEP 691 JSON) is a materialized view, idempotently regenerable from a storage listing. Views may lag truth but never lead it: artifact before index on upload, index before artifact on delete.

Upload and delete events drop dirty markers; a single worker rebuilds marked packages from listing and deletes markers last. A periodic full reconcile is the backbone — events merely accelerate it, so lost events self-heal. The global index regenerates only when the set of package names changes.

Reads need zero coordination and the server is fully cache-correct — filenames can never be re-uploaded, so artifacts are served `immutable`; indexes are ETag-revalidated; on cloud backends, redirect-safe clients (uv) are 302'd to presigned URLs so the node never touches wheel bytes (default `auto`; `redirect` does this for every client, `stream` for none). Client caches, proxies, or an optional CDN compound a single node's already-sufficient capacity. Disk-backed or cloud-backed (S3, Google Cloud Storage, Azure Blob).

Availability beats integrity when the two conflict. During a partition or outage the server keeps serving what it has and reconciles afterwards: stale beats down, and divergence that converges later beats refusal now. Every side of a partition acts as the master: it serves reads, accepts writes, and rebuilds indexes from what it can reach, and the sides merge when the partition heals. Reads never depend on writes — a node that can reach bytes serves them, whether or not it can write, reach the leader, the write bucket, upstream, or the advisory source. Being unable to refresh a verdict is not a verdict: the last known answer stands until a newer one arrives. Refusal is reserved for what is known to be bad (a recorded quarantine, a blocked version, a wrong digest) and for operator misconfiguration at startup, never for what merely could not be checked.

For multi-node, only the index writer is singular: a conditional-write lease on the bucket, sloppy by design — rebuilds are idempotent, so split-brain merely duplicates work.

For multi-bucket, replication is total: everything durable in one bucket belongs in every bucket, eventually — short lag is acceptable, permanent by-design divergence is not. Any single surviving bucket rebuilds the whole service.

An optional synchronous upload mode waits for index visibility before returning 200, for publish-then-install CI pipelines.

Mirrored packages carry PyPI's original upload times in their sidecars, and every package is exclusively private or mirrored, claimed at first write.