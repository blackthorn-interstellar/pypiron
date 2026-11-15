//! Metadata sidecars: `<filename>.meta.json` next to each artifact.
//!
//! The sidecar schema is part of the storage contract (dev/DESIGN.md). Everything
//! is captured at write time so rebuilds never hash artifacts or infer names.

use serde::{Deserialize, Serialize};

pub const SIDECAR_SUFFIX: &str = ".meta.json";
pub const METADATA_SUFFIX: &str = ".metadata";
/// PEP 740 provenance object, relayed verbatim from upstream next to the
/// artifact. Like `.metadata`, it is a served companion, not truth we author.
pub const PROVENANCE_SUFFIX: &str = ".provenance";
/// Delete marker: `<filename>.tombstone` next to where the artifact lived. A
/// deleted private filename may never be reused, and
/// a crashed delete must converge to "gone" rather than resurrect the file.
pub const TOMBSTONE_SUFFIX: &str = ".tombstone";
/// Freeze marker: `<filename>.frozen` beside where the artifact lived. Two
/// buckets that committed different bytes under one filename (a split-brain)
/// both move their body to `_quarantine/` and drop this
/// marker, which suppresses the filename from index rebuilds until a human
/// resolves it. Unlike a tombstone the name is not permanently barred — the
/// operator republishes a new version.
pub const FROZEN_SUFFIX: &str = ".frozen";
/// A mirror body preserved after its package became private. The live bytes are
/// deliberately left in place (and omitted from indexes) so cleanup never
/// opens an artifact-key ABA window for a concurrent private writer.
pub const MIRROR_QUARANTINED_SUFFIX: &str = ".mirror-quarantined";
/// Torn-supersede marker: `<filename>.superseding`, holding the sidecar a
/// replication supersede is in the middle of installing. Replacing an
/// adjudicated record touches two objects — the body, then the sidecar that
/// names it — and no object store makes that one write. The body has to go
/// first (a sidecar published over a still-old body advertises the *superseded*
/// bytes as current, and on a demotion those are exactly the bytes the operator
/// withdrew), so the crash window leaves the body ahead of its sidecar. Nothing
/// re-hashes a stored body in the normal course, both buckets' sidecars stay
/// byte-identical, and the merge reads them as agreed forever — so without this
/// marker the tear is permanent and silent. It is written before the body and
/// deleted once the sidecar names it. An index rebuild that finds one runs
/// `replicate::finish_interrupted_supersedes`, which re-hashes that one body to
/// finish the operation, and deletes the marker only once its writer can no
/// longer move the body — the supersede may still be running.
pub const SUPERSEDING_SUFFIX: &str = ".superseding";

/// Every suffix an object beside an artifact body can carry. The one list: a
/// new companion kind is added here, and [`is_artifact`], [`record_base`] and
/// the simulator's censuses follow.
pub const COMPANION_SUFFIXES: [&str; 7] = [
    SIDECAR_SUFFIX,
    METADATA_SUFFIX,
    PROVENANCE_SUFFIX,
    TOMBSTONE_SUFFIX,
    FROZEN_SUFFIX,
    MIRROR_QUARANTINED_SUFFIX,
    SUPERSEDING_SUFFIX,
];
/// The markers that keep a filename out of every index.
pub const FENCE_SUFFIXES: [&str; 3] = [TOMBSTONE_SUFFIX, FROZEN_SUFFIX, MIRROR_QUARANTINED_SUFFIX];

/// Longest artifact filename a new write may store. A disk backend bounds each
/// path component at NAME_MAX (255 bytes on Linux and macOS), and every
/// companion is the artifact's name plus a suffix, so the longest suffix sets
/// the budget. A longer name stores its body, fails its sidecar, and leaves a
/// file no index rebuild can get past. Reads keep the longer
/// [`crate::names::MAX_ARTIFACT_FILENAME_BYTES`], so a name already in an
/// object store stays reachable.
pub const MAX_NEW_ARTIFACT_FILENAME_BYTES: usize = 255 - MIRROR_QUARANTINED_SUFFIX.len();

/// PEP 592 yank state: `false`, `true`, or a reason string.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(untagged)]
pub enum Yanked {
    Flag(bool),
    Reason(String),
}

impl Default for Yanked {
    fn default() -> Self {
        Yanked::Flag(false)
    }
}

impl Yanked {
    /// The canonical form the upload/yank endpoints store: a reason is trimmed,
    /// and an empty (or whitespace-only) reason collapses to a bare `true`.
    /// Normalizing inbound upstream yank to this form keeps `sync` reconcile
    /// idempotent — otherwise a `Reason("")` upstream value would never match
    /// the `Flag(true)` the server actually persists, and reconcile would
    /// re-yank every run.
    pub fn normalized(&self) -> Yanked {
        match self {
            Yanked::Reason(r) => {
                let t = r.trim();
                if t.is_empty() {
                    Yanked::Flag(true)
                } else if t.len() == r.len() {
                    Yanked::Reason(r.clone())
                } else {
                    Yanked::Reason(t.to_string())
                }
            }
            Yanked::Flag(b) => Yanked::Flag(*b),
        }
    }

    /// Whether this stored state already answers a request for `desired`
    /// (normalized): equal, or a bare yank asked of a file yanked with a
    /// reason. A yank without a reason never erases one already recorded.
    pub fn settles(&self, desired: &Yanked) -> bool {
        let stored = self.normalized();
        stored == *desired
            || (*desired == Yanked::Flag(true) && matches!(stored, Yanked::Reason(_)))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Sidecar {
    pub sha256: String,
    pub size: u64,
    pub version: String,
    #[serde(rename = "upload-time")]
    pub upload_time: String,
    /// Server-stamped receive time (epoch milliseconds) used only as the
    /// first-uploaded-wins tiebreak for the rare cross-partition byte conflict
    ///. Absent on legacy sidecars
    /// and on mirror artifacts; a conflict with either side missing this field,
    /// or with the two within a small skew window, degrades to quarantine-both
    /// + alarm.
    #[serde(
        rename = "upload-epoch-ms",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub upload_epoch_ms: Option<u64>,
    #[serde(
        rename = "requires-python",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub requires_python: Option<String>,
    #[serde(default)]
    pub yanked: Yanked,
    /// Per-artifact origin (`"private"` | `"mirror"`), captured at write time so
    /// the replicator can decide "replicate private truth only" from bucket
    /// state alone, not from history. Legacy and
    /// fabricated sidecars omit it; the worker backfills a missing value from
    /// the package-level `.origin` claim.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin: Option<String>,
    /// Monotonic yank revision, bumped on every yank/unyank flip (§6.5). The
    /// cross-bucket merge takes the max epoch — no wall clocks, because two
    /// buckets have two clocks and skew makes verdicts non-convergent. Absent
    /// means 0. Sidecars written before `upload-time-revision` existed also
    /// counted upload-time repairs here; that only makes the number larger.
    #[serde(rename = "yank-epoch", default, skip_serializing_if = "is_zero_epoch")]
    pub yank_epoch: u64,
    /// Monotonic revision of historical upload-time repairs. Separate from
    /// `yank_epoch` so no number of timestamp repairs can outrank a yank made
    /// on another bucket during a partition: the merge compares yank state
    /// first and consults this only between equal yank histories. Absent means 0.
    #[serde(
        rename = "upload-time-revision",
        default,
        skip_serializing_if = "is_zero_epoch"
    )]
    pub upload_time_revision: u64,
    /// A provider-native content checksum of the stored artifact, captured when
    /// the bytes were first durably written and SHA-256-verified, and tagged
    /// with its algorithm. It binds a cheap provider-dialect digest (an S3
    /// content-MD5 ETag, a GCS `md5Hash`) to bytes already proven correct, so a
    /// server-side bucket→bucket copy can be verified against the destination's
    /// own reported checksum without ever re-reading the artifact body. Absent
    /// on legacy sidecars, on disk/Azure backends, and wherever the provider's
    /// checksum could not be confirmed to be a content digest (SSE-KMS/SSE-C or
    /// multipart ETags); the copy path then falls back to its size-only check.
    #[serde(
        rename = "store-checksum",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub store_checksum: Option<StoreChecksum>,
}

/// A provider-native content checksum bound to known-good, SHA-256-verified
/// bytes. `algo` names the provider dialect (`"md5"` today — the digest S3
/// reports as an unencrypted single-part ETag and GCS as `md5Hash`); `value`
/// is its canonical lowercase-hex form. Compared only when two sidecars/copies
/// agree on `algo`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoreChecksum {
    pub algo: String,
    pub value: String,
}

impl StoreChecksum {
    /// A content-MD5 checksum from a lowercase-hex digest.
    pub fn md5(value_hex: impl Into<String>) -> Self {
        Self {
            algo: "md5".to_string(),
            value: value_hex.into(),
        }
    }
}

/// Serde predicate: keep the common (never-yanked) sidecar free of epoch noise
/// while still persisting any non-zero epoch the merge depends on.
fn is_zero_epoch(epoch: &u64) -> bool {
    *epoch == 0
}

/// Storage key of a companion object: the artifact key with its suffix appended.
fn companion_key(artifact_key: &str, suffix: &str) -> String {
    format!("{artifact_key}{suffix}")
}

/// Storage key of the sidecar for an artifact key.
pub fn sidecar_key(artifact_key: &str) -> String {
    companion_key(artifact_key, SIDECAR_SUFFIX)
}

/// Storage key of the PEP 658 metadata file for an artifact key.
pub fn metadata_key(artifact_key: &str) -> String {
    companion_key(artifact_key, METADATA_SUFFIX)
}

/// Storage key of the PEP 740 provenance companion for an artifact key.
pub fn provenance_key(artifact_key: &str) -> String {
    companion_key(artifact_key, PROVENANCE_SUFFIX)
}

/// Storage key of the delete tombstone for an artifact key.
pub fn tombstone_key(artifact_key: &str) -> String {
    companion_key(artifact_key, TOMBSTONE_SUFFIX)
}

/// Storage key of the freeze marker for an artifact key.
pub fn frozen_key(artifact_key: &str) -> String {
    companion_key(artifact_key, FROZEN_SUFFIX)
}

pub fn mirror_quarantined_key(artifact_key: &str) -> String {
    companion_key(artifact_key, MIRROR_QUARANTINED_SUFFIX)
}

/// Storage key of the in-flight supersede marker for an artifact key.
pub fn superseding_key(artifact_key: &str) -> String {
    companion_key(artifact_key, SUPERSEDING_SUFFIX)
}

/// The canonical record objects for one filename: the body and everything that
/// describes it. Never the durable fences (`.tombstone`, `.frozen`,
/// `.mirror-quarantined`) — those outlive the record by design.
pub fn record_object_keys(artifact_key: &str) -> [String; 4] {
    [
        artifact_key.to_string(),
        sidecar_key(artifact_key),
        metadata_key(artifact_key),
        provenance_key(artifact_key),
    ]
}

/// Everything a tombstone or freeze removes from under a filename: the record
/// objects, body first, and the two markers it subsumes. A tombstone bars the
/// filename permanently, which strictly subsumes a demotion fence that
/// deliberately does not; and a supersede intent over a filename that just
/// became tombstoned or frozen has nothing left to finish. Leaving either
/// behind strands this bucket one key apart from a peer that never held it.
/// Every delete path — the admin delete, the replicated tombstone and freeze,
/// the audit finishing a crashed delete — removes exactly this set.
pub fn dropped_record_keys(artifact_key: &str) -> Vec<String> {
    let mut keys = record_object_keys(artifact_key).to_vec();
    keys.push(mirror_quarantined_key(artifact_key));
    keys.push(superseding_key(artifact_key));
    keys
}

/// The artifact filename an object name belongs to: the name with its
/// companion suffix stripped, or the name itself when it carries none.
pub fn record_base(name: &str) -> &str {
    COMPANION_SUFFIXES
        .iter()
        .find_map(|suffix| name.strip_suffix(suffix))
        .unwrap_or(name)
}

/// True if `filename` (no directory part) is an artifact, not a sidecar,
/// tombstone, freeze marker, or dotfile.
pub fn is_artifact(filename: &str) -> bool {
    !filename.is_empty()
        && !filename.starts_with('.')
        && record_base(filename).len() == filename.len()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_bare_yank_never_erases_a_recorded_reason() {
        let reason = Yanked::Reason("CVE-1 use 1.1".into());
        assert!(reason.settles(&Yanked::Flag(true)));
        assert!(reason.settles(&reason));
        assert!(!reason.settles(&Yanked::Flag(false)));
        assert!(!reason.settles(&Yanked::Reason("other".into())));
        assert!(!Yanked::Flag(true).settles(&reason));
        assert!(!Yanked::Flag(false).settles(&Yanked::Flag(true)));
        assert!(Yanked::Reason(" ".into()).settles(&Yanked::Flag(true)));
    }

    #[test]
    fn every_companion_of_a_new_filename_fits_name_max() {
        for suffix in COMPANION_SUFFIXES {
            assert!(
                MAX_NEW_ARTIFACT_FILENAME_BYTES + suffix.len() <= 255,
                "{suffix}"
            );
        }
    }

    #[test]
    fn artifact_filter_excludes_sidecars_and_dotfiles() {
        assert!(is_artifact("six-1.16.0-py2.py3-none-any.whl"));
        assert!(!is_artifact("six-1.16.0-py2.py3-none-any.whl.meta.json"));
        assert!(!is_artifact("six-1.16.0-py2.py3-none-any.whl.metadata"));
        assert!(!is_artifact("six-1.16.0-py2.py3-none-any.whl.provenance"));
        assert!(!is_artifact("six-1.16.0-py2.py3-none-any.whl.tombstone"));
        assert!(!is_artifact("six-1.16.0-py2.py3-none-any.whl.frozen"));
        assert!(!is_artifact(
            "six-1.16.0-py2.py3-none-any.whl.mirror-quarantined"
        ));
        assert!(!is_artifact(".origin"));
        assert!(!is_artifact(".project-status.json"));
        assert!(!is_artifact(""));
    }

    #[test]
    fn yanked_normalized_matches_server_storage() {
        // Trim, and collapse an empty/whitespace reason to a bare flag — the
        // same rule the upload/yank endpoints apply, so sync reconcile is
        // idempotent against a sloppy upstream reason.
        assert_eq!(Yanked::Reason("".into()).normalized(), Yanked::Flag(true));
        assert_eq!(
            Yanked::Reason("   ".into()).normalized(),
            Yanked::Flag(true)
        );
        assert_eq!(
            Yanked::Reason("broken ".into()).normalized(),
            Yanked::Reason("broken".into())
        );
        assert_eq!(
            Yanked::Reason("broken".into()).normalized(),
            Yanked::Reason("broken".into())
        );
        assert_eq!(Yanked::Flag(false).normalized(), Yanked::Flag(false));
        assert_eq!(Yanked::Flag(true).normalized(), Yanked::Flag(true));
    }

    #[test]
    fn sidecar_schema_round_trips() {
        let json = r#"{
            "sha256": "abc",
            "size": 123,
            "version": "1.2.3",
            "upload-time": "2026-06-11T00:00:00Z",
            "requires-python": ">=3.9",
            "yanked": false
        }"#;
        let sc: Sidecar = serde_json::from_str(json).unwrap();
        assert_eq!(sc.sha256, "abc");
        assert_eq!(sc.requires_python.as_deref(), Some(">=3.9"));
        assert_eq!(sc.yanked, Yanked::Flag(false));

        let reasoned: Sidecar = serde_json::from_str(
            r#"{"sha256":"a","size":1,"version":"1","upload-time":"t","yanked":"broken"}"#,
        )
        .unwrap();
        assert_eq!(reasoned.yanked, Yanked::Reason("broken".into()));
        let out = serde_json::to_string(&reasoned).unwrap();
        assert!(out.contains(r#""yanked":"broken""#));
    }

    #[test]
    fn origin_and_yank_epoch_default_for_legacy_sidecars() {
        // A pre-migration sidecar carries neither field: both must serde-default
        // (origin None → "backfill from .origin", yank_epoch 0 → never yanked),
        // or every legacy sidecar would fail to parse.
        let legacy: Sidecar =
            serde_json::from_str(r#"{"sha256":"a","size":1,"version":"1","upload-time":"t"}"#)
                .unwrap();
        assert_eq!(legacy.origin, None);
        assert_eq!(legacy.yank_epoch, 0);
        // The common case stays free of epoch/origin noise on the wire.
        let out = serde_json::to_string(&legacy).unwrap();
        assert!(!out.contains("yank-epoch"), "zero epoch must not serialize");
        assert!(!out.contains("origin"), "absent origin must not serialize");

        // A migrated sidecar round-trips both fields.
        let migrated: Sidecar = serde_json::from_str(
            r#"{"sha256":"a","size":1,"version":"1","upload-time":"t",
                "origin":"private","yank-epoch":3}"#,
        )
        .unwrap();
        assert_eq!(migrated.origin.as_deref(), Some("private"));
        assert_eq!(migrated.yank_epoch, 3);
        let out = serde_json::to_string(&migrated).unwrap();
        assert!(out.contains(r#""origin":"private""#));
        assert!(out.contains(r#""yank-epoch":3"#));
    }

    #[test]
    fn retired_snapshot_bit_is_ignored_on_old_sidecars() {
        // Sidecars written before the `snapshot` provenance bit was dropped
        // still parse, and the bit is not written back.
        let old: Sidecar = serde_json::from_str(
            r#"{"sha256":"a","size":1,"version":"1","upload-time":"t","origin":"mirror","snapshot":true}"#,
        )
        .unwrap();
        assert!(!serde_json::to_string(&old).unwrap().contains("snapshot"));
    }

    #[test]
    fn store_checksum_defaults_for_legacy_sidecars_and_round_trips() {
        // A legacy sidecar carries no store-checksum: it must default to None
        // (copy verification falls back to size-only) and never serialize the
        // key, so the common on-disk bytes stay identical.
        let legacy: Sidecar =
            serde_json::from_str(r#"{"sha256":"a","size":1,"version":"1","upload-time":"t"}"#)
                .unwrap();
        assert_eq!(legacy.store_checksum, None);
        let out = serde_json::to_string(&legacy).unwrap();
        assert!(
            !out.contains("store-checksum"),
            "absent store checksum must not serialize"
        );

        // A captured sidecar round-trips the tagged checksum.
        let stamped: Sidecar = serde_json::from_str(
            r#"{"sha256":"a","size":1,"version":"1","upload-time":"t",
                "store-checksum":{"algo":"md5","value":"0123456789abcdef0123456789abcdef"}}"#,
        )
        .unwrap();
        assert_eq!(
            stamped.store_checksum,
            Some(StoreChecksum::md5("0123456789abcdef0123456789abcdef"))
        );
        let out = serde_json::to_string(&stamped).unwrap();
        assert!(out.contains(
            r#""store-checksum":{"algo":"md5","value":"0123456789abcdef0123456789abcdef"}"#
        ));
    }

    #[test]
    fn upload_epoch_ms_defaults_for_legacy_sidecars_and_round_trips() {
        let legacy: Sidecar =
            serde_json::from_str(r#"{"sha256":"a","size":1,"version":"1","upload-time":"t"}"#)
                .unwrap();
        assert_eq!(legacy.upload_epoch_ms, None);
        let out = serde_json::to_string(&legacy).unwrap();
        assert!(
            !out.contains("upload-epoch-ms"),
            "absent upload epoch must not serialize"
        );

        let stamped: Sidecar = serde_json::from_str(
            r#"{"sha256":"a","size":1,"version":"1","upload-time":"t","upload-epoch-ms":1234}"#,
        )
        .unwrap();
        assert_eq!(stamped.upload_epoch_ms, Some(1234));
        let out = serde_json::to_string(&stamped).unwrap();
        assert!(out.contains(r#""upload-epoch-ms":1234"#));
    }
}
