# modd-zfs-backup

`modd-zfs-backup` receives a local or SSH-hosted ZFS dataset into a local,
dedicated backup dataset. The destination is always managed by the machine
running the command. Options require their double-dash form, such as `--name`.

## Examples

Remote production dataset to a local backup pool:

```sh
sudo modd-zfs-backup \
  --name server-a \
  --source mzb-send@server-a:tank/data \
  --dest backup/server-a/data
```

Local pool-to-pool backup without SSH:

```sh
sudo modd-zfs-backup \
  --name local-data \
  --source tank/data \
  --dest backup/local-data
```

Print the build version with `modd-zfs-backup --version`.

Replicate a complete dataset tree. Recursive mode preserves destination
descendants that are no longer present on the source:

```sh
sudo modd-zfs-backup \
  --name server-a \
  --source mzb-send@server-a:tank \
  --dest backup/server-a \
  --recursive
```

Show live progress in an interactive terminal and report real attempts to
Healthchecks.io:

```sh
sudo modd-zfs-backup \
  --name server-a \
  --source mzb-send@server-a:tank/data \
  --dest backup/server-a/data \
  --progress \
  --healthcheck-url https://hc-ping.com/your-check-uuid
```

If an owned destination has no common snapshot, the default is to stop without
changing it. `--full` explicitly permits replacing that destination:

```sh
sudo modd-zfs-backup \
  --name server-a \
  --source mzb-send@server-a:tank/data \
  --dest backup/server-a/data \
  --full
```

`--full` is destructive only when no common snapshot exists. Ownership is
verified first, application holds are released, and the destination dataset is
destroyed recursively before the full receive. An unrelated hold causes the
replacement to fail rather than bypassing that protection.

## ZFS permissions

### Source/send role

For an SSH source, create a dedicated account on the source host and delegate
only the operations used by the backup state machine:

```sh
sudo useradd --create-home --shell /bin/bash mzb-send
sudo zfs allow -u mzb-send \
  mount,snapshot,send,hold,release,destroy \
  tank/data
sudo zfs allow tank/data
```

Install the backup server's public key in
`/home/mzb-send/.ssh/authorized_keys`. Grants apply to descendants unless
restricted with `zfs allow -l`, so the same command supports `--recursive`.
The `send` permission is required for both ordinary and raw encrypted streams.
The account does not need receive permission or access to the backup pool.

When running the receiver with `sudo` and using a key already loaded into your
SSH agent, preserve the agent socket:

```sh
sudo --preserve-env=SSH_AUTH_SOCK modd-zfs-backup \
  --name server-a \
  --source mzb-send@server-a:tank/data \
  --dest backup/server-a/data
```

For a local source, grant the same permissions to the local account running
`modd-zfs-backup`, or run the command as root.

For unattended runs, select a private key directly instead of relying on an
SSH agent:

```sh
sudo modd-zfs-backup \
  --name server-a \
  --source mzb-send@server-a:tank/data \
  --dest backup/server-a/data \
  --ssh-key /etc/modd-zfs-backup/server-a_ed25519
```

The option also sets OpenSSH's `IdentitiesOnly=yes`. It is rejected for local
sources.

Recursive remote sends retry up to 10 times after SSH disconnects. Set
`--ssh-retries N` to change the limit; `0` disables these retries.

### Destination/receive role

The receive side is always local. On Linux, running `modd-zfs-backup` as root
is the recommended configuration because the program receives with `-u` and
enforces `readonly`, `canmount`, and `mountpoint` properties:

```sh
sudo modd-zfs-backup --name server-a \
  --source mzb-send@server-a:tank/data \
  --dest backup/server-a/data
```

On systems that support delegating all required properties, grant permissions
on the destination parent because the first receive creates the child dataset:

```sh
sudo zfs allow -u mzb-recv \
  create,destroy,receive,rollback,mount,hold,release,readonly,canmount,mountpoint,userprop \
  backup
sudo zfs allow backup
```

OpenZFS on Linux cannot delegate every mount-related operation, so this grant
may still require root or a tightly controlled sudo policy. Test delegation
with the exact installed OpenZFS version before scheduling unattended backups.
See the [OpenZFS delegated administration documentation](https://openzfs.github.io/openzfs-docs/Basic%20Concepts/Operations/Delegated%20Administration.html).

## systemd service

Install the binary and supplied template units:

```sh
sudo install -m 0755 modd-zfs-backup /usr/local/bin/modd-zfs-backup
sudo install -m 0644 contrib/systemd/modd-zfs-backup@.service \
  contrib/systemd/modd-zfs-backup@.timer /etc/systemd/system/
sudo install -d -m 0700 /etc/modd-zfs-backup
```

Create or install a dedicated SSH key readable only by root, then authorize its
public key on the source host:

```sh
sudo ssh-keygen -t ed25519 -N '' \
  -f /etc/modd-zfs-backup/fwtest_ed25519
sudo chmod 0600 /etc/modd-zfs-backup/fwtest_ed25519
```

Before enabling the service, connect once interactively to verify and record
the source host key in root's `known_hosts` file:

```sh
sudo ssh -i /etc/modd-zfs-backup/fwtest_ed25519 \
  -o IdentitiesOnly=yes root@us-26081.modd.net.au zfs list modd/sites
```

Create `/etc/modd-zfs-backup/fwtest.conf` with permissions `0600`:

```ini
# NAME=us-sites
SOURCE=root@us-26081.modd.net.au:modd/sites
DEST=rpool/backup-test/us-sites
SSH_KEY=/etc/modd-zfs-backup/fwtest_ed25519
SSH_RETRIES=10
RECURSIVE=true
FULL=false
SKIP_INTERMEDIATE=false
HEALTHCHECK_URL=
```

The configuration filename and unit instance must match; `fwtest.conf` is used
by `modd-zfs-backup@fwtest.service`. The unit instance is also the default
backup name; uncomment `NAME` to override it for snapshot names.
`FULL` and `SKIP_INTERMEDIATE` default to `false`, `SSH_KEY` defaults to empty,
and `SSH_RETRIES` defaults to `10` when omitted.
Test and enable it with:

```sh
sudo systemctl daemon-reload
sudo systemctl start modd-zfs-backup@fwtest.service
sudo journalctl -u modd-zfs-backup@fwtest.service
sudo systemctl enable --now modd-zfs-backup@fwtest.timer
systemctl list-timers 'modd-zfs-backup@*'
```

The first scheduled run starts five minutes after boot, plus up to ten minutes
of random delay. Later runs are scheduled one hour after the previous service
activation with the same random delay, preventing multiple backup instances
from opening SSH connections simultaneously. If the oneshot service is still
active when the timer elapses, systemd does not start a second instance.

## Behaviour

The destination must not exist for its initial full receive. Later runs verify
destination ownership and a common snapshot GUID before sending an incremental
stream. Backups are received read-only and unmounted, interrupted receives are
resumable, and encrypted sources are sent raw.

Application snapshots are named `mzb-<name>-<timestamp>`. The timestamp is the
Unix time in seconds divided by 256 and encoded as lowercase base36, giving a
short, transcribable key that changes about every 4 minutes 16 seconds. A
numeric suffix prevents collisions if more than one snapshot is needed in the
same interval. Older decimal snapshot names remain valid replication bases.
Snapshot discovery matches the complete backup name, so jobs such as `web`
and `web-db` can share a source. If a numeric suffix could also be another
job's timestamp, the tool checks the creation time and skips ambiguous names.

Incremental transfers use `zfs send -I`, so snapshots created between
application snapshots, such as Sanoid's time-based snapshots, are also
replicated by default. Use `--skip-intermediate` to send only the target
snapshot. On the destination, configure Sanoid with
`autosnap=no` and `autoprune=yes`: creating destination-only snapshots still
causes non-recursive backups to stop and recursive receives may remove them.

### Recursive recovery

After an SSH disconnect or an interrupted run, the tool can restart a recursive
incremental transfer from the last common `mzb-<name>-…` snapshot. The pending
backup snapshot must still exist. Datasets that need rollback must have the
same base snapshot GUID and the backup's hold on both sides.

Recovery checks the entire plan before aborting a saved receive. The token
must belong to the pending transfer. If its dataset already has the pending
target, the tool stops and leaves the receive untouched, even if a different
child still needs work. A live token must identify the expected stream on
the correct dataset.

If the parent or a sibling has already received the pending backup snapshot
and all intermediates in the retry stream with matching GUIDs, recovery leaves
that dataset intact, including its holds, bookmarks and hourlies that have
since expired on the source. If the destination has pruned an intermediate
that still exists on the source, recovery can roll back that dataset and
resend the missing snapshot when all remaining snapshots are safe to remove.

Completed children created since the base snapshot need special handling.
The sender must support `zfs send -R -X` to exclude a completed new subtree
from the retry. Recovery first checks that all required descendants have
arrived and runs a dry run on the sender. If either check fails, recovery
stops before aborting the receive. It never deletes the subtree to make
room for another full stream.

At startup, a pending incremental backup without a saved receive can be
retried without rollback. If the sender cannot replay safely over the
existing snapshots, operator intervention may be needed. Similarly, after
an SSH disconnect during an initial full send, recovery can abort an
unfinished first stream on an empty root, but leaves already received
datasets intact. A partial full backup may need manual recovery.

Before aborting the saved receive, the tool temporarily holds the source copies
of the snapshots it needs to resend and checks their GUIDs. This includes
intermediates missing from a child that stopped before its target. The tool
rechecks the destination, removes matching unheld snapshots individually on
incomplete datasets and uses plain `zfs rollback`.

### Expired snapshots

If the token's target has expired, recovery needs a record from the
interrupted transfer before it can safely abort that receive, even when no
hourlies would be deleted. After a recursive incremental receive fails on
an intermediate, the tool checks the token against the source snapshot
sequence. It allows up to five minutes to verify and save a `v2:` checksum
in `com.modd:hourly-history` on the destination's held base snapshot.
The checksum covers the job, source and destination, send mode, token,
ordered snapshot history and the base and pending GUIDs for both the root
and the affected dataset.

**Older transfers can require manual recovery.** The record may be missing
if the source was unreachable or the process was killed. A legacy checksum
that omits the child target GUID cannot identify a replacement snapshot
with the same name. If the required evidence is missing, outdated or
inconsistent, recovery leaves the saved receive and its snapshots intact.

**Expired hourly snapshots can be permanently removed during recovery.**
If the resume token points to a missing `autosnap_YYYY-MM-DD_HH:MM:SS_hourly`,
recovery can discard earlier unheld hourlies in the same transfer on that
incomplete dataset. Each must have been created between the held base and the
pending backup. An hourly that still matches the source is held for replay.
If its GUID appears under another name in the retry stream, recovery stops.
The backup host uses `zstream token` to verify the interrupted stream.
Recovery logs each planned removal. The retry cannot restore these snapshots.

The expired-hourly deletion rule never applies to live tokens or
`--skip-intermediate` transfers. Missing token information, a newer bookmark,
an unrelated snapshot or a GUID mismatch on a dataset that needs rollback
stops recovery.
Avoid changing the destination while a backup is running.

### Holds and logging

Temporary holds use a unique `mzb-recovery-` tag. The tool verifies the restored
GUIDs before releasing the holds on success. It also attempts to release them
on failure or cancellation. If the source is unreachable during cleanup, check
the logs and inspect the remaining holds before releasing them manually.

Logs go to stderr in a journald-friendly format. `--healthcheck-url` enables
`/start`, success, and `/fail` lifecycle pings; success and failure pings include
up to 100 kB of the run log. Minimum-interval and concurrent run skips make no
request.

## Tests

Unit tests:

```sh
nix-shell --run 'go test -race ./...'
```

The full suite creates an isolated Ubuntu 26.04 KVM guest with separate source
and destination ZFS disks, then runs both local and SSH-source scenarios:

```sh
nix-shell --run tests/e2e.sh
```

The runner needs access to `qemu:///system` and the default libvirt storage
pool. The verified Ubuntu image and test SSH key are cached in `.test-state/`;
per-run VM resources are removed automatically. Set `KEEP_VM=1` to retain a
failed VM, or run `tests/e2e.sh destroy` to remove exact harness resources.
`tests/ci.sh` is the entrypoint for a KVM-capable self-hosted CI runner.
