# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [1.4.9] - 2026-12-21

### Fixed

- Recursive retries leave a saved receive untouched if its dataset already
  has the pending target. An SSH retry preserves completed new children
  and their descendants. Skipping a completed new subtree requires
  `zfs send -R -X` support on the source.
- After a full-send disconnect, recovery leaves received datasets intact.
  A partial tree that cannot be retried safely may require manual recovery.
- Recovery checks expired receive tokens against versioned history from the
  interrupted transfer, including both root and child target GUIDs. Earlier
  expired hourlies can be permanently removed only after verification.
  Transfers missing the required history stop for manual recovery.
- A destination that pruned an intermediate snapshot can recover it from
  the source when the remaining snapshots are safe to roll back. Recovery
  holds and verifies missing intermediates even on unfinished children.
- Holds and bookmarks on completed parents and siblings no longer block
  recovery of an interrupted child.

## [1.4.8] - 2026-12-21

### Fixed

- Recursive recovery now leaves completed datasets intact when a child
  transfer is interrupted. An hourly snapshot that has expired on the
  source can remain on a completed parent without blocking the retry.

## [1.4.7] - 2026-12-21

### Fixed

- Recursive recovery now holds source snapshots through the retry and checks
  their GUIDs on the destination before releasing the temporary holds.
- Recovery removes individually verified snapshots and uses plain rollback
  so a newly created snapshot or bookmark can block the rollback safely.
- Recursive recovery leaves live receives outside the pending incremental
  stream untouched, including intermediates excluded by `--skip-intermediate`.
- Snapshot discovery and cleanup distinguish overlapping backup names such
  as `web` and `web-db`.

## [1.4.6] - 2026-12-21

### Fixed

- Interrupted recursive backups can restart from the last common held snapshot
  when a child or intermediate receive cannot resume, including when the source
  hourly snapshot has expired. Recovery checks both trees before discarding
  partial progress.
- Full recursive replacements now clean up older backup snapshots copied back
  to the destination after the new snapshot is verified and protected.

## [1.4.5] - 2026-10-11

### Fixed

- Recursive backups now reuse snapshot enumeration results when finding a
  common snapshot, avoiding repeated full-tree scans on large dataset trees.

## [1.4.4] - 2026-10-06

### Fixed

- Recursive backups now require a common snapshot across every source dataset,
  allowing `--full` to repair destinations with missing or mismatched child
  snapshots before attempting an incremental transfer.

## [1.4.3] - 2026-10-06

### Fixed

- Recursive backups no longer promote a root snapshot left by a failed partial
  receive unless the snapshot exists with matching GUIDs across every source
  dataset.

## [1.4.2] - 2026-10-06

### Fixed

- Recursive remote backups now reset tool-created partial progress and retry
  transient SSH connection failures up to the configurable `--ssh-retries`
  limit (10 by default, or `SSH_RETRIES` in the systemd configuration) without
  removing destination-only datasets.

## [1.4.1] - 2026-10-05

### Fixed

- Recursive backups now reject unsafe child and intermediate-snapshot resume
  tokens and provide the commands needed to restore a consistent incremental
  base.

## [1.4.0] - 2026-10-05

### Fixed

- Recursive backups now resume interrupted intermediate snapshots included by
  incremental replication.

## [1.3.0] - 2026-09-17

### Fixed

- Remote-source operations now share a self-healing persistent SSH connection,
  retry transient connection failures safely, and stagger systemd timers to
  avoid intermittent `MaxStartups` rejections.

## [1.2.2] - 2026-09-16

### Added

- Resume failures now log the exact `zfs receive -A` command that may be needed
  to clear saved receive state before retrying.

### Fixed

- Transient hold failures are retried safely, and completed replication is
  reconciled on the next run without retransmitting data regardless of age.

## [1.2.1] - 2026-09-14

### Fixed

- Recursive backups now detect and resume interrupted receives on child datasets.

## [1.2.0] - 2026-09-14

### Added

- Replication failures caused by destination modifications now log the exact
  `zfs rollback` command needed before retrying.

### Fixed

- Recursive replication now preserves child datasets that no longer exist on
  the source, retaining them as part of the backup.

## [1.1.0] - 2026-09-03

### Fixed

- Scoped backup locks to their source and destination datasets, allowing the
  same backup name to run concurrently for unrelated datasets.

## [1.0.1] - 2026-09-02

### Added

- Added an optional `NAME` systemd configuration variable to override the unit
  instance in snapshot names.

### Changed

- The systemd unit now defaults `FULL` to `false` and `SSH_KEY` to empty.
- Successful and failed Healthchecks.io notifications now include the run log.

## [1.0.0] - 2026-08-26

### Added

- Added `--version` output for release and development builds.

### Changed

- Intermediate snapshots are now replicated by default; use
  `--skip-intermediate` to exclude them.
- CLI options now require their canonical double-dash form.

## [0.2.1] - 2026-08-25

### Added

- Added `--ssh-key` for unattended remote-source authentication.
- Added `--include-intermediate` to replicate snapshots between application
  snapshots during incremental sends.
- Added systemd service and hourly timer templates with activation-relative
  scheduling.

## [0.2.0] - 2026-08-25

### Changed

- Replaced nanosecond decimal snapshot suffixes with compact lowercase base36
  Unix-second timestamps divided by 256.
- Documented using an existing SSH agent when the receiver runs under `sudo`.

### Fixed

- Avoided snapshot-name collisions within the same timestamp interval,
  including names retained only on the destination by external holds.

## [0.1.1] - 2026-08-25

### Added

- Added `--full` to safely replace an owned destination when no common
  snapshot exists.
- Added CLI and real-ZFS integration coverage for full replacement and
  external-hold protection.
- Expanded usage and delegated ZFS send/receive permission documentation.

### Fixed

- Fixed release publication when the GitHub Actions release job has no
  repository checkout.

## [0.1.0] - 2026-08-25

### Added

- Added local and SSH ZFS sources with local-only destinations.
- Added full, incremental, recursive, resumable, and raw encrypted replication.
- Added snapshot holds, cleanup, ownership validation, locking, interruption
  handling, Healthchecks.io lifecycle notifications, structured logging, and
  interactive transfer progress.
- Added unit tests and an Ubuntu/libvirt integration suite using real ZFS pools.
- Added Nix development tooling and GitHub Actions builds for static Linux
  amd64 and arm64 binaries.

[Unreleased]: https://github.com/moddengine/modd-zfs-backup/compare/v1.4.9...HEAD
[1.4.9]: https://github.com/moddengine/modd-zfs-backup/compare/v1.4.8...v1.4.9
[1.4.8]: https://github.com/moddengine/modd-zfs-backup/compare/v1.4.7...v1.4.8
[1.4.7]: https://github.com/moddengine/modd-zfs-backup/compare/v1.4.6...v1.4.7
[1.4.6]: https://github.com/moddengine/modd-zfs-backup/compare/v1.4.5...v1.4.6
[1.4.5]: https://github.com/moddengine/modd-zfs-backup/compare/v1.4.4...v1.4.5
[1.4.4]: https://github.com/moddengine/modd-zfs-backup/compare/v1.4.3...v1.4.4
[1.4.3]: https://github.com/moddengine/modd-zfs-backup/compare/v1.4.2...v1.4.3
[1.4.2]: https://github.com/moddengine/modd-zfs-backup/compare/v1.4.1...v1.4.2
[1.4.1]: https://github.com/moddengine/modd-zfs-backup/compare/v1.4.0...v1.4.1
[1.4.0]: https://github.com/moddengine/modd-zfs-backup/compare/v1.3.0...v1.4.0
[1.3.0]: https://github.com/moddengine/modd-zfs-backup/compare/v1.2.2...v1.3.0
[1.2.2]: https://github.com/moddengine/modd-zfs-backup/compare/v1.2.1...v1.2.2
[1.2.1]: https://github.com/moddengine/modd-zfs-backup/compare/v1.2.0...v1.2.1
[1.2.0]: https://github.com/moddengine/modd-zfs-backup/compare/v1.1.0...v1.2.0
[1.1.0]: https://github.com/moddengine/modd-zfs-backup/compare/v1.0.1...v1.1.0
[1.0.1]: https://github.com/moddengine/modd-zfs-backup/compare/v1.0.0...v1.0.1
[1.0.0]: https://github.com/moddengine/modd-zfs-backup/compare/v0.2.1...v1.0.0
[0.2.1]: https://github.com/moddengine/modd-zfs-backup/compare/v0.2.0...v0.2.1
[0.2.0]: https://github.com/moddengine/modd-zfs-backup/compare/v0.1.1...v0.2.0
[0.1.1]: https://github.com/moddengine/modd-zfs-backup/compare/v0.1.0...v0.1.1
[0.1.0]: https://github.com/moddengine/modd-zfs-backup/releases/tag/v0.1.0
