//! Serialization for everything `minga-state` persists or sends to a peer.
//!
//! JSON, not bincode. Bincode is not self-describing and adding fields made
//! earlier records undecodable. With JSON, serde defaults keep old records
//! decodable, but persisted shape changes require a format-version bump and an
//! explicit migration. Migrations rewrite state and Raft logs; portable
//! snapshots are versioned and migrated on import.
//!
//! # Rules for changing a persisted type
//!
//! Every persisted field-shape change requires a [`FORMAT_VERSION`] bump and
//! an explicit migration, even when `#[serde(default)]` lets the new build
//! decode old records. The migration must rewrite affected state and Raft log
//! values, and portable snapshots must be versioned and migrated on import.
//! Frozen fixtures from old versions are never changed.
//!
//! # Format marker
//!
//! Each redb file stores [`FORMAT_VERSION`] under [`FORMAT_KEY`] in its
//! metadata table. Formats v2 through v16 migrate to v17 on open; portable
//! snapshots are migrated on import.
//!
//! # Wire frame
//!
//! A Raft message is `[u32 BE length][u8 FORMAT_VERSION][JSON]`, the length
//! covering the version byte and the JSON. Since peers reject a different
//! frame version, v17 requires a coordinated upgrade of every cluster node;
//! mixed v16/v17 nodes cannot exchange Raft messages. Worker assignments use
//! the same frame, so a v16 worker refuses a v17 task instead of dropping its
//! state.

use serde::de::DeserializeOwned;
use serde::Serialize;

/// Version of the persisted and wire format. Bump it for every persisted
/// field-shape change and add the corresponding migration.
pub const FORMAT_VERSION: u8 = 17;

/// The persisted version immediately before services and tasks carried
/// `hardening`.
pub const V16_FORMAT_VERSION: u8 = 16;

/// The persisted version immediately before restart policies carried
/// `window_secs`.
pub const V15_FORMAT_VERSION: u8 = 15;

/// The persisted version immediately before services and tasks carried
/// `stop_grace_period_secs` and `stop_signal`.
pub const V14_FORMAT_VERSION: u8 = 14;

/// The persisted version immediately before networks, secrets and configs
/// gained labels.
pub const V13_FORMAT_VERSION: u8 = 13;

/// The persisted version immediately before tenants gained a generation.
pub const V12_FORMAT_VERSION: u8 = 12;

/// The persisted version immediately before ports gained a host address.
pub const V11_FORMAT_VERSION: u8 = 11;

/// The newest apply-rule level this build implements (ADR 0009).
///
/// Level 1 is every refusal `apply_command` makes in v1.3.0-rc.2 and later,
/// including the ingress-port conflict scoped to one tenant (#210). That
/// scoping is deliberately not gated: a log written by v1.3.0-rc.1 is not
/// supported for replay (#243, see the 1.3.0 release notes), so no level has
/// to preserve rc.1's cross-tenant refusal. Level 2 refuses to remove a
/// secret a service names (#289). Any later change that makes an entry fail
/// which an earlier supported build applied must be gated on the next level
/// and bump this constant; see the ADR before adding one, and note that
/// scripts/check-apply-rules-gate.sh fails CI without the bump.
pub const APPLY_RULES_VERSION: u32 = 2;

/// Metadata key that holds the apply-rule level in force in each redb file.
/// Absent means level 1.
pub const APPLY_RULES_KEY: &str = "apply_rules";

/// The persisted version immediately before Raft-backed change requests.
pub const V10_FORMAT_VERSION: u8 = 10;

/// The persisted version immediately before service and task egress policy
/// were added.
pub const V9_FORMAT_VERSION: u8 = 9;

/// The persisted version immediately before agent capabilities were added.
pub const V8_FORMAT_VERSION: u8 = 8;
/// The persisted version immediately before tenant revocation records were added.
pub const V7_FORMAT_VERSION: u8 = 7;
/// The persisted version immediately before node NATS identity was added.
pub const V6_FORMAT_VERSION: u8 = 6;

/// The persisted version before node records gained tenant ownership.
pub const V5_FORMAT_VERSION: u8 = 5;

/// The persisted version immediately before tenant records were added.
pub const V4_FORMAT_VERSION: u8 = 4;

/// An older persisted version migrated by the state and log stores.
pub const V3_FORMAT_VERSION: u8 = 3;

/// An older persisted version migrated by the state and log stores.
pub const V2_FORMAT_VERSION: u8 = 2;

/// Metadata key that holds [`FORMAT_VERSION`] in each redb file.
pub const FORMAT_KEY: &str = "format_version";

/// Failure to encode, decode or accept stored data.
#[derive(Debug, thiserror::Error)]
pub enum CodecError {
    #[error("{0}")]
    Json(#[from] serde_json::Error),
    #[error("empty message")]
    EmptyFrame,
    #[error("peer sends wire format {got}, this node speaks {want}; upgrade every node together")]
    WireVersion { got: u8, want: u8 },
    #[error(
        "this data directory was written by minga 1.0.2 or older and cannot be read: \
         remove raft_log.redb and state.redb from --data-dir (not the whole directory) and redeploy"
    )]
    OldFormat,
    #[error(
        "this data directory was written by a newer minga (format {found}, this build \
         reads {want}): use the newer binary"
    )]
    NewerFormat { found: u8, want: u8 },
    #[error(
        "no migration from data format {from} to {want}: remove raft_log.redb and state.redb \
         from --data-dir (not the whole directory) and redeploy"
    )]
    NoMigration { from: u8, want: u8 },
    #[error("unreadable format_version marker: {0:?}")]
    BadMarker(Vec<u8>),
}

/// Encodes a value for storage.
pub fn encode<T: Serialize + ?Sized>(value: &T) -> Result<Vec<u8>, CodecError> {
    Ok(serde_json::to_vec(value)?)
}

/// Decodes a stored value.
pub fn decode<T: DeserializeOwned>(bytes: &[u8]) -> Result<T, CodecError> {
    Ok(serde_json::from_slice(bytes)?)
}

/// Encodes a value for the wire: [`FORMAT_VERSION`] byte, then JSON.
pub fn encode_wire<T: Serialize + ?Sized>(value: &T) -> Result<Vec<u8>, CodecError> {
    let mut frame = vec![FORMAT_VERSION];
    serde_json::to_writer(&mut frame, value)?;
    Ok(frame)
}

/// Decodes a wire frame, refusing a peer with another format version.
pub fn decode_wire<T: DeserializeOwned>(frame: &[u8]) -> Result<T, CodecError> {
    match frame.split_first() {
        Some((&FORMAT_VERSION, body)) => decode(body),
        Some((&got, _)) => Err(CodecError::WireVersion {
            got,
            want: FORMAT_VERSION,
        }),
        None => Err(CodecError::EmptyFrame),
    }
}

/// Checks a store's format marker when it is opened after any applicable
/// migration has run.
///
/// `stored` is the value under [`FORMAT_KEY`] and `is_empty` says whether the
/// file holds no data yet. Returns `true` when the caller must write the
/// current marker (a new store).
pub fn check_format(stored: Option<&[u8]>, is_empty: bool) -> Result<bool, CodecError> {
    match stored {
        None if is_empty => Ok(true),
        None => Err(CodecError::OldFormat),
        Some([FORMAT_VERSION]) => Ok(false),
        Some(&[found]) if found > FORMAT_VERSION => Err(CodecError::NewerFormat {
            found,
            want: FORMAT_VERSION,
        }),
        // Earlier versions must be migrated explicitly by the store opener.
        Some(&[from]) => Err(CodecError::NoMigration {
            from,
            want: FORMAT_VERSION,
        }),
        Some(other) => Err(CodecError::BadMarker(other.to_vec())),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug, PartialEq, Serialize, serde::Deserialize)]
    struct Stored {
        name: String,
        #[serde(default)]
        added_later: Vec<u32>,
    }

    #[test]
    fn a_defaulted_field_can_be_added_after_data_was_written() {
        let old = br#"{"name":"web"}"#;
        let got: Stored = decode(old).unwrap();
        assert_eq!(
            got,
            Stored {
                name: "web".into(),
                added_later: vec![]
            }
        );
    }

    #[test]
    fn a_field_a_newer_build_wrote_is_ignored() {
        let newer = br#"{"name":"web","added_later":[1],"from_the_future":true}"#;
        let got: Stored = decode(newer).unwrap();
        assert_eq!(got.added_later, vec![1]);
    }

    #[test]
    fn wire_frames_carry_the_version_and_refuse_another() {
        let value = Stored {
            name: "web".into(),
            added_later: vec![7],
        };
        let frame = encode_wire(&value).unwrap();
        assert_eq!(frame[0], FORMAT_VERSION);
        assert_eq!(decode_wire::<Stored>(&frame).unwrap(), value);

        let mut other = frame.clone();
        other[0] = FORMAT_VERSION + 1;
        let err = decode_wire::<Stored>(&other).unwrap_err();
        assert!(matches!(err, CodecError::WireVersion { .. }), "{err}");
        assert!(matches!(
            decode_wire::<Stored>(&[]).unwrap_err(),
            CodecError::EmptyFrame
        ));
    }

    #[test]
    fn the_marker_is_checked_when_a_store_is_opened() {
        // A new store gets the marker; a current one is left alone.
        assert!(check_format(None, true).unwrap());
        assert!(!check_format(Some(&[FORMAT_VERSION]), false).unwrap());

        // Data without a marker is what 1.0.2 wrote.
        let err = check_format(None, false).unwrap_err();
        assert!(err.to_string().contains("1.0.2 or older"), "{err}");
        assert!(
            err.to_string()
                .contains("remove raft_log.redb and state.redb"),
            "{err}"
        );

        let newer = check_format(Some(&[FORMAT_VERSION + 1]), false).unwrap_err();
        assert!(newer.to_string().contains("newer minga"), "{newer}");

        assert!(matches!(
            check_format(Some(&[1]), false).unwrap_err(),
            CodecError::NoMigration { .. }
        ));
        assert!(matches!(
            check_format(Some(&[1, 2]), false).unwrap_err(),
            CodecError::BadMarker(_)
        ));
    }
}
