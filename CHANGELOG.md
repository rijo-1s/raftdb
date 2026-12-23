# Changelog

All notable changes to raftdb are listed here, newest first. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/). Versions follow [semantic versioning](https://semver.org) as
described in `docs/versioning.md`; below 1.0.0 a minor release may change behavior and file formats. Full notes for each
version are in `docs/releases/`.

## [Unreleased]

## [0.4.1] - 2026-12-23

### Fixed

- A node that joins a cluster by receiving a snapshot now records itself in the snapshot it stores. Before, restarting it
  without `--join` before it had written a snapshot of its own made it judge itself removed; it wrote `node.removed` and
  refused to start.
- `raft_snapshots_taken_total` and `raft_install_snapshots_received_total` now count compactions and applied snapshot installs.
  They always read 0 before.

### Changed

- The Kubernetes test scripts wait for a deleted pod to be recreated before waiting on it; they failed intermittently when
  they waited before the StatefulSet controller had recreated the pod.

## [0.4.0] - 2026-12-19

### Added

- `raftdb --version`.
- Release process: `docs/versioning.md`, `docs/releases/`, and `scripts/release_version.py`, which keeps the crate versions in
  step with the tag. The release workflow now checks the tag against the crate versions, requires the release notes, and
  creates the GitHub Release from them.
- Guides for operating and testing the Kubernetes deployment.
- Staged membership in the container entrypoint (`RAFTDB_MEMBERS`, `RAFTDB_KNOWN`, `RAFTDB_JOIN`), used to rebuild a cluster
  from a backup and to add or replace a node.
- Operations guide sections for rebuilding a cluster from a backup and for removing and replacing a node, with the limits found
  while testing them.
- `k8s-membership` test: back up, destroy the cluster, rebuild it from the backup, grow it with `add-node`, then remove and
  replace a node.

### Changed

- All workspace crates are versioned 0.4.0. They were 0.1.0 in every earlier release.
- The Kubernetes documentation was rewritten.
- README: soak testing status, a Kubernetes section and the documentation index.
- The Kubernetes smoke tests wait for the pods to exist before waiting for them to become Ready; they failed intermittently
  when the StatefulSet had not created its pods yet.

## [0.3.0] - 2026-12-12

### Added

- Role-based authorization in the Kubernetes deployment, with a CI test. The production overlay now requires the ConfigMap
  `raftdb-authz`.
- Prometheus monitoring: a ServiceMonitor and 23 alert rules, with a CI check.
- The chaos soak saves pod state when a recovery takes longer than 45 seconds.

### Changed

- The `kind` overlays require one raftdb pod per node.

### Fixed

- Peer connections use a 3 second connect timeout. A node restarted by a graceful pod delete could previously stay
  unreachable for about two minutes.

## [0.2.0] - 2026-12-09

### Added

- Container image and Kubernetes deployment: StatefulSet, local `kind` overlay and smoke test, production overlay, network
  policy.
- Mutual TLS and scheduled backups with a restore check.
- Workflows for Kubernetes tests, nightly robustness runs with a chaos soak, and image releases.

### Changed

- The production overlay sets the free-space floor to 1 GiB.

### Fixed

- The disk guard reads free space again after a burst of accepted writes. A fast writer could previously fill a small volume
  between two checks.

## [0.1.0] - 2026-11-08

### Added

- Initial release: Raft, write-ahead log and LSM storage, exactly-once sessions, backup and restore, TLS and authorization,
  metrics and operational tooling.

[Unreleased]: https://github.com/rijo-1s/raftdb/compare/v0.4.1...HEAD
[0.4.1]: https://github.com/rijo-1s/raftdb/compare/v0.4.0...v0.4.1
[0.4.0]: https://github.com/rijo-1s/raftdb/compare/v0.3.0...v0.4.0
[0.3.0]: https://github.com/rijo-1s/raftdb/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/rijo-1s/raftdb/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/rijo-1s/raftdb/releases/tag/v0.1.0
