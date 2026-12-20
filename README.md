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

If a recursive backup stops partway through a child dataset or intermediate
snapshot, the next run can restart the incremental transfer from the last common
`mzb-<name>-…` snapshot. This also works when the source has pruned the snapshot
named by the resume token. The pending backup snapshot must still exist, and
the base snapshot must have matching GUIDs and the backup's hold on both sides.

For a live token, the target must be part of the pending incremental stream.
If the parent or a sibling has already received the pending backup snapshot
and all intermediates in the retry stream with matching GUIDs, recovery leaves
that dataset intact. It can keep an hourly snapshot that has since expired
on the source.

Before aborting the saved receive, the tool temporarily holds the source copies
of the snapshots it needs to resend and checks their GUIDs. It rechecks the
destination, removes matching unheld snapshots individually on incomplete
datasets and uses plain `zfs rollback`. A newer bookmark or an unmatched
snapshot on a dataset that needs rollback stops recovery.
Avoid changing the destination while a backup is running.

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
