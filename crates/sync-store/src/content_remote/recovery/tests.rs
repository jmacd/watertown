// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::content::{
    CapsuleEntry, CapsuleLeaf, CapsuleNode, CapsuleObject, CapsulePayloadKind, CapsuleSource,
    capsule_leaf_hash, capsule_series_root, verify_capsule_directory,
};
use std::collections::BTreeMap;
use tempfile::tempdir;
use tinyfs::EntryType;

fn test_capsule(payload: &[u8]) -> (CapsuleManifest, BTreeMap<ObjectHash, Vec<u8>>) {
    let payload_hash = ObjectHash::of_bytes(payload);
    let leaf = CapsuleLeaf {
        logical_hash: capsule_leaf_hash(
            CapsulePayloadKind::File,
            None,
            payload.len() as u64,
            payload,
            None,
            None,
            None,
        )
        .unwrap(),
        logical_count: payload.len() as u64,
        source_timestamp: 1_700_000_000_000_000,
        min_event_time: None,
        max_event_time: None,
        logical_attributes: None,
        schema_fingerprint: None,
    };
    let manifest = CapsuleManifest::new(
        CapsuleSource {
            pond_id: Uuid::nil().to_string(),
            birthplace: "test".to_string(),
            source_tip: ObjectHash::of_bytes(b"tip"),
            exported_at_micros: 1_700_000_000_000_000,
            tool_version: "test".to_string(),
        },
        vec![
            CapsuleEntry {
                path: "/".to_string(),
                entry_type: EntryType::DirectoryPhysical,
                source_node_id: "root".to_string(),
                node: CapsuleNode::Directory,
            },
            CapsuleEntry {
                path: "/data".to_string(),
                entry_type: EntryType::FilePhysicalVersion,
                source_node_id: "data".to_string(),
                node: CapsuleNode::Physical {
                    payload_kind: CapsulePayloadKind::File,
                    schema_fingerprint: None,
                    logical_root: capsule_series_root(
                        CapsulePayloadKind::File,
                        None,
                        std::slice::from_ref(&leaf),
                    ),
                    objects: vec![CapsuleObject {
                        hash: payload_hash,
                        size: payload.len() as u64,
                    }],
                    leaves: vec![leaf],
                },
            },
        ],
    )
    .unwrap();
    (manifest, BTreeMap::from([(payload_hash, payload.to_vec())]))
}

fn append_capsule_file(
    prior: &CapsuleManifest,
    path: &str,
    payload: &[u8],
) -> (CapsuleManifest, CapsuleObject) {
    let object = CapsuleObject {
        hash: ObjectHash::of_bytes(payload),
        size: payload.len() as u64,
    };
    let leaf = CapsuleLeaf {
        logical_hash: capsule_leaf_hash(
            CapsulePayloadKind::File,
            None,
            object.size,
            payload,
            None,
            None,
            None,
        )
        .unwrap(),
        logical_count: object.size,
        source_timestamp: 1_700_000_000_000_001,
        min_event_time: None,
        max_event_time: None,
        logical_attributes: None,
        schema_fingerprint: None,
    };
    let mut entries = prior.entries.clone();
    entries.push(CapsuleEntry {
        path: path.to_string(),
        entry_type: EntryType::FilePhysicalVersion,
        source_node_id: path.to_string(),
        node: CapsuleNode::Physical {
            payload_kind: CapsulePayloadKind::File,
            schema_fingerprint: None,
            logical_root: capsule_series_root(
                CapsulePayloadKind::File,
                None,
                std::slice::from_ref(&leaf),
            ),
            objects: vec![object.clone()],
            leaves: vec![leaf],
        },
    });
    let mut source = prior.source.clone();
    source.source_tip = ObjectHash::of_bytes(path.as_bytes());
    (
        CapsuleManifest::new(source, entries).expect("extended capsule"),
        object,
    )
}

#[tokio::test]
async fn capsule_publication_is_verified_reference_last_and_idempotent() {
    let dir = tempdir().unwrap();
    let remote_path = dir.path().join("remote");
    let remote = ContentRemote::create_at(&remote_path, Uuid::new_v4())
        .await
        .unwrap();
    let (manifest, payloads) = test_capsule(b"portable");

    let first = remote.publish_capsule(&manifest, &payloads).await.unwrap();
    assert_eq!(first.payloads_uploaded, 1);
    assert_eq!(first.payloads_total, 1);
    let (latest_root, latest) = remote.latest_capsule().await.unwrap().unwrap();
    assert_eq!(latest_root, first.root);
    assert_eq!(latest, manifest);
    assert_eq!(remote.capsule_roots().await.unwrap(), vec![first.root]);
    let report = verify_capsule_directory(&remote_path).unwrap();
    assert_eq!(report.root, first.root);
    assert_eq!(report.entries, 2);
    assert_eq!(report.payload_objects, 1);
    assert_eq!(report.logical_count, 8);
    let generation = remote_path
        .join("recovery/generations")
        .join(first.root.to_hex());
    assert_eq!(
        std::fs::read_to_string(generation.join("CAPSULE-README.md")).unwrap(),
        CAPSULE_README
    );
    assert_eq!(
        std::fs::read_to_string(generation.join("CAPSULE-FORMAT.md")).unwrap(),
        CAPSULE_FORMAT
    );
    assert_eq!(
        std::fs::read_to_string(generation.join("capsule.py")).unwrap(),
        CAPSULE_TOOL
    );
    assert_eq!(
        std::fs::read_to_string(generation.join("parquet_schema.py")).unwrap(),
        CAPSULE_PARQUET_SCHEMA
    );
    assert_eq!(
        std::fs::read_to_string(generation.join("capsule-requirements.lock")).unwrap(),
        CAPSULE_REQUIREMENTS
    );
    assert_eq!(
        std::fs::read_to_string(generation.join("recover.sh")).unwrap(),
        CAPSULE_RECOVER
    );
    let object_list = std::fs::read_to_string(generation.join("objects.list")).unwrap();
    for name in [
        "CAPSULE-README.md",
        "CAPSULE-FORMAT.md",
        "capsule.py",
        "parquet_schema.py",
        "capsule-requirements.lock",
        "recover.sh",
    ] {
        assert!(object_list.contains(&format!(
            "recovery/generations/{}/{name}",
            first.root.to_hex()
        )));
    }

    let payload_hash = manifest.payload_objects().unwrap()[0].hash;
    std::fs::write(
        remote_path
            .join("recovery/objects")
            .join(format!("blake3={}", payload_hash.to_hex())),
        b"corrupt",
    )
    .unwrap();
    let second = remote.publish_capsule(&manifest, &payloads).await.unwrap();
    assert_eq!(second.root, first.root);
    assert_eq!(
        second.payloads_uploaded, 1,
        "explicit full publication repairs every declared payload"
    );
    assert_eq!(
        remote.latest_capsule().await.unwrap().unwrap().0,
        first.root
    );
    verify_capsule_directory(&remote_path).expect("full republish repairs corrupt payload");
}

#[tokio::test]
async fn refused_capsule_does_not_replace_latest() {
    let dir = tempdir().unwrap();
    let remote = ContentRemote::create_at(dir.path().join("remote"), Uuid::new_v4())
        .await
        .unwrap();
    let (manifest, payloads) = test_capsule(b"good");
    let published = remote.publish_capsule(&manifest, &payloads).await.unwrap();

    let mut corrupt = payloads;
    *corrupt.values_mut().next().unwrap() = b"bad".to_vec();
    assert!(remote.publish_capsule(&manifest, &corrupt).await.is_err());
    assert_eq!(
        remote.latest_capsule().await.unwrap().unwrap().0,
        published.root
    );

    let (mut invalid_manifest, valid_payloads) = test_capsule(b"logically-invalid");
    let CapsuleNode::Physical {
        payload_kind,
        schema_fingerprint,
        logical_root,
        leaves,
        ..
    } = &mut invalid_manifest.entries[1].node
    else {
        panic!("physical test entry");
    };
    leaves[0].logical_hash = ObjectHash::of_bytes(b"wrong logical leaf");
    *logical_root = capsule_series_root(*payload_kind, *schema_fingerprint, leaves);
    assert!(
        remote
            .publish_capsule(&invalid_manifest, &valid_payloads)
            .await
            .is_err()
    );
    assert_eq!(
        remote.latest_capsule().await.unwrap().unwrap().0,
        published.root
    );
}

#[tokio::test]
async fn failed_latest_write_restores_capsule_history() {
    let dir = tempdir().unwrap();
    let remote_path = dir.path().join("remote");
    let remote = ContentRemote::create_at(&remote_path, Uuid::new_v4())
        .await
        .unwrap();
    let (first_manifest, first_payloads) = test_capsule(b"first");
    let first = remote
        .publish_capsule(&first_manifest, &first_payloads)
        .await
        .unwrap();
    let prior_history = remote.capsule_roots().await.unwrap();

    let latest_path = remote_path.join("recovery/refs/latest");
    std::fs::remove_file(&latest_path).unwrap();
    std::fs::create_dir(&latest_path).unwrap();
    std::fs::write(latest_path.join("block-replacement"), b"occupied").unwrap();

    let (second_manifest, second_payloads) = test_capsule(b"second");
    let error = remote
        .publish_capsule(&second_manifest, &second_payloads)
        .await
        .expect_err("latest ref replacement must fail");
    assert!(error.to_string().contains("publish capsule latest ref"));
    assert_eq!(prior_history, vec![first.root]);
    assert_eq!(remote.capsule_roots().await.unwrap(), prior_history);
}

#[test]
fn capsule_download_scripts_reject_unexpected_object_list_paths() {
    let root = ObjectHash::of_bytes(b"capsule");
    for script in [capsule_az_script(root), capsule_mc_script(root)] {
        assert!(script.contains("\"recovery/manifests/"));
        assert!(script.contains("recovery/objects/blake3=*"));
        assert!(script.contains("*[!0-9a-f]*|'') exit 1"));
        assert!(script.contains("\"${#digest}\" -eq 64"));
        assert!(script.contains("CAPSULE-README.md"));
        assert!(script.contains("CAPSULE-FORMAT.md"));
        assert!(script.contains("capsule.py"));
        assert!(script.contains("parquet_schema.py"));
        assert!(script.contains("capsule-requirements.lock"));
        assert!(script.contains("recover.sh"));
        assert!(script.contains("target=\"$DEST/capsule.py\""));
        assert!(script.contains("destination already exists"));
        assert!(script.contains("*) exit 1"));
    }
}

#[tokio::test]
async fn capsule_history_retains_three_newest_roots() {
    let dir = tempdir().unwrap();
    let remote = ContentRemote::create_at(dir.path().join("remote"), Uuid::new_v4())
        .await
        .unwrap();
    let mut published = Vec::new();
    for payload in [b"one".as_slice(), b"two", b"three", b"four"] {
        let (manifest, payloads) = test_capsule(payload);
        published.push(
            remote
                .publish_capsule(&manifest, &payloads)
                .await
                .unwrap()
                .root,
        );
    }
    assert_eq!(
        remote.capsule_roots().await.unwrap(),
        vec![published[3], published[2], published[1]]
    );
    assert_eq!(
        remote.latest_capsule().await.unwrap().unwrap().0,
        published[3]
    );

    let plan = remote.plan_capsule_gc("file:///backup", 0).await.unwrap();
    assert_eq!(plan.latest_root, published[3].to_hex());
    assert_eq!(plan.retained_roots.len(), 3);
    let obsolete_root = published[0].to_hex();
    let mut expected_deletions = [
        "CAPSULE-FORMAT.md",
        "CAPSULE-README.md",
        "RUNBOOK.txt",
        "capsule-requirements.lock",
        "capsule.py",
        "parquet_schema.py",
        "checksums",
        "download-az.sh",
        "download-mc.sh",
        "objects.list",
        "recover.sh",
    ]
    .map(|name| format!("recovery/generations/{obsolete_root}/{name}"))
    .to_vec();
    expected_deletions.push(format!("recovery/manifests/{obsolete_root}.json"));
    expected_deletions.push(format!(
        "recovery/objects/blake3={}",
        ObjectHash::of_bytes(b"one").to_hex()
    ));
    expected_deletions.sort();
    assert_eq!(
        plan.deletions
            .iter()
            .map(|object| object.key.clone())
            .collect::<Vec<_>>(),
        expected_deletions
    );
    remote
        .verify_capsule_gc_plan("file:///backup", &plan)
        .await
        .unwrap();
    let bytes = capsule_gc_plan_bytes(&plan).unwrap();
    assert_eq!(decode_capsule_gc_plan(&bytes).unwrap(), plan);
    let plan_hash = capsule_gc_plan_hash(&plan).unwrap();
    assert_ne!(plan_hash, ObjectHash::of_bytes(b""));
    let deletion_count = expected_deletions.len();
    assert_eq!(
        remote
            .apply_capsule_gc_plan("file:///backup", &plan, plan_hash)
            .await
            .unwrap(),
        deletion_count
    );
    assert_eq!(
        remote
            .apply_capsule_gc_plan("file:///backup", &plan, plan_hash)
            .await
            .unwrap(),
        0
    );
    verify_capsule_directory(&dir.path().join("remote")).unwrap();

    let (newer, payloads) = test_capsule(b"five");
    let _ = remote.publish_capsule(&newer, &payloads).await.unwrap();
    assert!(
        remote
            .verify_capsule_gc_plan("file:///backup", &plan)
            .await
            .is_err()
    );
}

#[tokio::test]
async fn incremental_capsule_requires_every_inherited_remote_payload() {
    let dir = tempdir().unwrap();
    let remote_path = dir.path().join("remote");
    let remote = ContentRemote::create_at(&remote_path, Uuid::new_v4())
        .await
        .unwrap();
    let (first, first_payloads) = test_capsule(b"first");
    let first_root = remote
        .publish_capsule(&first, &first_payloads)
        .await
        .unwrap()
        .root;

    let (second, second_object) = append_capsule_file(&first, "/second", b"second");
    let staging = tempdir().unwrap();
    std::fs::write(
        staging
            .path()
            .join(format!("blake3={}", second_object.hash.to_hex())),
        b"second",
    )
    .unwrap();
    let second_root = remote
        .publish_capsule_incremental(&second, staging.path(), &first)
        .await
        .unwrap()
        .root;
    assert_ne!(second_root, first_root);

    let (mut malicious, malicious_object) =
        append_capsule_file(&second, "/malicious", b"malicious");
    let CapsuleNode::Physical {
        payload_kind,
        schema_fingerprint,
        logical_root,
        leaves,
        ..
    } = &mut malicious.entries[1].node
    else {
        panic!("physical inherited entry");
    };
    leaves[0].logical_hash = ObjectHash::of_bytes(b"forged logical leaf");
    *logical_root = capsule_series_root(*payload_kind, *schema_fingerprint, leaves);
    let malicious_staging = tempdir().unwrap();
    std::fs::write(
        malicious_staging
            .path()
            .join(format!("blake3={}", malicious_object.hash.to_hex())),
        b"malicious",
    )
    .unwrap();
    assert!(
        remote
            .publish_capsule_incremental(&malicious, malicious_staging.path(), &second)
            .await
            .is_err()
    );
    assert_eq!(
        remote.latest_capsule().await.unwrap().unwrap().0,
        second_root
    );

    let inherited = first.payload_objects().unwrap()[0].hash;
    let inherited_path = remote_path
        .join("recovery/objects")
        .join(format!("blake3={}", inherited.to_hex()));
    std::fs::write(&inherited_path, b"xxxxx").unwrap();
    let (third, third_object) = append_capsule_file(&second, "/third", b"third");
    let staging = tempdir().unwrap();
    std::fs::write(
        staging
            .path()
            .join(format!("blake3={}", third_object.hash.to_hex())),
        b"third",
    )
    .unwrap();
    let error = remote
        .publish_capsule_incremental(&third, staging.path(), &second)
        .await
        .expect_err("corrupt inherited payload must prevent publication");
    assert!(
        error.to_string().contains("inherited capsule payload"),
        "unexpected error: {error}"
    );
    assert_eq!(
        remote.latest_capsule().await.unwrap().unwrap().0,
        second_root
    );

    std::fs::write(&inherited_path, b"first").unwrap();
    std::fs::remove_file(inherited_path).unwrap();
    assert!(
        remote
            .publish_capsule_incremental(&third, staging.path(), &second)
            .await
            .is_err()
    );
    assert_eq!(
        remote.latest_capsule().await.unwrap().unwrap().0,
        second_root
    );
}

#[tokio::test]
async fn stale_capsule_ref_version_cannot_replace_winner() {
    let dir = tempdir().unwrap();
    let remote = ContentRemote::create_at(dir.path().join("remote"), Uuid::new_v4())
        .await
        .unwrap();
    let expected = remote.capsule_ref_version().await.unwrap();
    let (winner, _) = test_capsule(b"winner");
    let winner_root = capsule_root(&winner).unwrap();
    let winner_declared = winner.payload_objects().unwrap();
    remote
        .with_capsule_publish_lock(remote.finish_capsule_publication_locked(
            winner_root,
            capsule_manifest_bytes(&winner).unwrap(),
            &winner_declared,
            0,
            expected.clone(),
        ))
        .await
        .unwrap();

    let (loser, _) = test_capsule(b"loser");
    let loser_root = capsule_root(&loser).unwrap();
    let loser_declared = loser.payload_objects().unwrap();
    assert!(
        remote
            .with_capsule_publish_lock(remote.finish_capsule_publication_locked(
                loser_root,
                capsule_manifest_bytes(&loser).unwrap(),
                &loser_declared,
                0,
                expected,
            ))
            .await
            .is_err()
    );
    assert_eq!(
        remote.latest_capsule().await.unwrap().unwrap().0,
        winner_root
    );
    assert_eq!(remote.capsule_roots().await.unwrap()[0], winner_root);
}

#[tokio::test]
async fn active_capsule_publication_lock_refuses_upload_before_any_remote_write() {
    let dir = tempdir().unwrap();
    let remote = ContentRemote::create_at(dir.path().join("remote"), Uuid::new_v4())
        .await
        .unwrap();
    let token = format!(
        "{}\n{}\n",
        chrono::Utc::now().timestamp_micros(),
        Uuid::new_v4()
    );
    remote
        .store
        .object_store()
        .put(
            &ContentRemote::capsule_publish_lock_path(),
            token.into_bytes().into(),
        )
        .await
        .unwrap();
    let (manifest, payloads) = test_capsule(b"locked");
    assert!(remote.publish_capsule(&manifest, &payloads).await.is_err());
    assert!(remote.latest_capsule().await.unwrap().is_none());
    assert!(
        remote.list_capsule_payloads().await.unwrap().is_empty(),
        "a publisher must acquire the GC-shared lock before uploading payloads"
    );
}
