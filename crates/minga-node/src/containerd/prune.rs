//! Reclaim unused images from the node's containerd namespace.
//!
//! `minga image prune` lists the images in the `minga` namespace and removes
//! the ones nothing references: not a container on the node, and not an
//! image the operator named as protected (a service's current or rollback
//! spec, or a task). An image pulled on purpose (`minga image pull`, labelled
//! [`PRELOADED_LABEL`]) is kept unless `--all` asks for its removal, because
//! an air-gapped node cannot pull it again.
//!
//! Without `--yes` the command only lists what it would remove; it removes
//! nothing. Removal deletes the image's snapshot chain first (top layer
//! down), so pruning frees the disk the snapshots hold.

use std::collections::HashSet;

use serde_json::Value;

use super::client::{ClientError, ContainerdClient};
use super::image::{
    chain_id, manifest_config, normalize_ref, select_manifest, BlobDescriptor, DOCKER_CONFIG,
    DOCKER_INDEX, OCI_CONFIG, OCI_INDEX,
};
use super::proto::Image;

/// Label `minga image pull` puts on an image it preloaded, so prune can keep
/// it on an air-gapped node unless `--all` is given.
pub const PRELOADED_LABEL: &str = "minga/preloaded";

/// How one image is treated by a prune pass.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PruneAction {
    /// Never removed: a container on the node or a protected reference uses it.
    KeepInUse,
    /// Kept only because it was preloaded and `--all` was not given.
    KeepPreloaded,
    /// Unused and not preloaded: removed when `--yes` is given.
    Remove,
}

#[derive(Debug, Clone)]
pub struct PruneEntry {
    pub name: String,
    pub action: PruneAction,
}

#[derive(Debug, Default)]
pub struct PruneReport {
    pub entries: Vec<PruneEntry>,
}

impl PruneReport {
    /// The images a prune pass would remove (or removed, with `--yes`).
    pub fn removals(&self) -> Vec<&str> {
        self.entries
            .iter()
            .filter(|e| e.action == PruneAction::Remove)
            .map(|e| e.name.as_str())
            .collect()
    }
}

/// Decide the action for every image. `protected` and `in_use` are raw
/// references and are normalized before comparison, so a short name on the
/// command line still matches the fully-qualified name containerd stores.
pub fn classify(
    images: &[Image],
    in_use: &[String],
    protected: &[String],
    include_preloaded: bool,
) -> PruneReport {
    let mut keep: HashSet<String> = HashSet::new();
    keep.extend(in_use.iter().map(|r| normalize_ref(r)));
    keep.extend(protected.iter().map(|r| normalize_ref(r)));
    let mut entries = Vec::new();
    for image in images {
        let action = if keep.contains(&normalize_ref(&image.name)) {
            PruneAction::KeepInUse
        } else if image.labels.contains_key(PRELOADED_LABEL) && !include_preloaded {
            PruneAction::KeepPreloaded
        } else {
            PruneAction::Remove
        };
        entries.push(PruneEntry {
            name: image.name.clone(),
            action,
        });
    }
    entries.sort_by(|a, b| a.name.cmp(&b.name));
    PruneReport { entries }
}

/// Options for [`prune`].
pub struct PruneOptions<'a> {
    /// Actually delete; without it the pass only reports.
    pub remove: bool,
    /// Also remove preloaded images nothing references.
    pub include_preloaded: bool,
    /// Image references to keep whatever else says (service specs, tasks).
    pub protected: &'a [String],
    pub snapshotter: &'a str,
}

/// List the node's images, classify them, and remove the unused ones when
/// `options.remove` is set. The images of the node's containers always count
/// as in use.
pub async fn prune(
    client: &mut ContainerdClient,
    options: &PruneOptions<'_>,
) -> Result<PruneReport, ClientError> {
    let images = client.list_images().await?;
    let in_use: Vec<String> = client
        .list_containers(vec![])
        .await?
        .into_iter()
        .map(|container| container.image)
        .filter(|image| !image.is_empty())
        .collect();
    let report = classify(
        &images,
        &in_use,
        options.protected,
        options.include_preloaded,
    );
    if !options.remove {
        return Ok(report);
    }
    for entry in &report.entries {
        if entry.action != PruneAction::Remove {
            continue;
        }
        // Free the snapshots first: deleting the image record alone leaves
        // them on disk. Layers shared with a kept image or container fail
        // to remove (the snapshotter refuses a snapshot with children) and
        // are left in place.
        if let Some(image) = images.iter().find(|i| i.name == entry.name) {
            let _ = free_image_snapshots(client, image, options.snapshotter).await;
        }
        client.delete_image(&entry.name).await?;
    }
    Ok(report)
}

/// Remove the snapshot chain an unpacked image left in `snapshotter`, top
/// layer first. Returns the keys it tried, for logging; failures on shared
/// layers (still referenced by a child snapshot) are expected and ignored.
async fn free_image_snapshots(
    client: &mut ContainerdClient,
    image: &Image,
    snapshotter: &str,
) -> Result<Vec<String>, String> {
    let keys = image_snapshot_keys(client, image).await?;
    for key in &keys {
        match client.remove_snapshot(snapshotter, key).await {
            Ok(()) => {}
            Err(ClientError::Grpc(status))
                if matches!(
                    status.code(),
                    tonic::Code::NotFound | tonic::Code::FailedPrecondition
                ) => {}
            Err(error) => return Err(format!("remove snapshot {key}: {error}")),
        }
    }
    Ok(keys)
}

/// The snapshot keys of an image's layer chain, top layer first. Mirrors
/// how `load_image` walks target -> manifest -> config -> diff IDs.
async fn image_snapshot_keys(
    client: &mut ContainerdClient,
    image: &Image,
) -> Result<Vec<String>, String> {
    let architecture = match std::env::consts::ARCH {
        "aarch64" => "arm64",
        "x86_64" => "amd64",
        "arm" => "arm",
        other => return Err(format!("unsupported host architecture: {other}")),
    };
    let target = image
        .target
        .as_ref()
        .ok_or("image has no target descriptor")?;
    let mut descriptor = BlobDescriptor::new(&target.media_type, &target.digest, target.size)?;
    let bytes = client
        .read_content(&descriptor)
        .await
        .map_err(|error| format!("cannot read image target: {error}"))?;
    if matches!(descriptor.media_type.as_str(), OCI_INDEX | DOCKER_INDEX) {
        let index: Value = serde_json::from_slice(&bytes)
            .map_err(|error| format!("invalid image index: {error}"))?;
        descriptor = select_manifest(&index, architecture)?;
    }
    let manifest_bytes = if descriptor.digest == target.digest {
        bytes
    } else {
        client
            .read_content(&descriptor)
            .await
            .map_err(|error| format!("cannot read image manifest: {error}"))?
    };
    let manifest: Value = serde_json::from_slice(&manifest_bytes)
        .map_err(|error| format!("invalid image manifest: {error}"))?;
    let config_descriptor = manifest_config(&manifest)?;
    if !matches!(
        config_descriptor.media_type.as_str(),
        OCI_CONFIG | DOCKER_CONFIG
    ) {
        return Err("image manifest has unsupported config media type".into());
    }
    let config_bytes = client
        .read_content(&config_descriptor)
        .await
        .map_err(|error| format!("cannot read image config: {error}"))?;
    let config: Value = serde_json::from_slice(&config_bytes)
        .map_err(|error| format!("invalid image config: {error}"))?;
    let diff_ids = config["rootfs"]["diff_ids"]
        .as_array()
        .ok_or("image rootfs has no diff IDs")?
        .iter()
        .map(|item| {
            item.as_str()
                .map(str::to_string)
                .ok_or("invalid rootfs diff ID")
        })
        .collect::<Result<Vec<_>, _>>()?;
    // Top layer first: a snapshot with children cannot be removed.
    let mut keys = Vec::with_capacity(diff_ids.len());
    for end in (1..=diff_ids.len()).rev() {
        keys.push(chain_id(&diff_ids[..end])?);
    }
    Ok(keys)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn image(name: &str, labels: &[(&str, &str)]) -> Image {
        Image {
            name: name.to_string(),
            labels: labels
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect::<HashMap<_, _>>(),
            target: None,
        }
    }

    #[test]
    fn unused_image_is_a_removal_candidate() {
        let report = classify(&[image("docker.io/library/old:1.0", &[])], &[], &[], false);
        assert_eq!(report.removals(), ["docker.io/library/old:1.0"]);
    }

    #[test]
    fn short_protected_ref_matches_fully_qualified_image_name() {
        let report = classify(
            &[image("docker.io/library/nginx:1.27", &[])],
            &[],
            &["nginx:1.27".to_string()],
            false,
        );
        assert!(report.removals().is_empty());
        assert_eq!(report.entries[0].action, PruneAction::KeepInUse);
    }

    #[test]
    fn container_image_counts_as_in_use() {
        let report = classify(
            &[image("docker.io/library/redis:8", &[])],
            &["docker.io/library/redis:8".to_string()],
            &[],
            false,
        );
        assert!(report.removals().is_empty());
    }

    #[test]
    fn preloaded_image_is_kept_unless_all_is_set() {
        let preloaded = image("ghcr.io/acme/base:2", &[(PRELOADED_LABEL, "true")]);
        let report = classify(std::slice::from_ref(&preloaded), &[], &[], false);
        assert_eq!(report.entries[0].action, PruneAction::KeepPreloaded);
        assert!(report.removals().is_empty());
        let report = classify(&[preloaded], &[], &[], true);
        assert_eq!(report.entries[0].action, PruneAction::Remove);
    }

    #[test]
    fn protected_image_wins_over_preloaded_label() {
        // Even with --all, a service or task reference keeps the image.
        let preloaded = image("ghcr.io/acme/base:2", &[(PRELOADED_LABEL, "true")]);
        let report = classify(
            &[preloaded],
            &[],
            &["ghcr.io/acme/base:2".to_string()],
            true,
        );
        assert_eq!(report.entries[0].action, PruneAction::KeepInUse);
    }
}
