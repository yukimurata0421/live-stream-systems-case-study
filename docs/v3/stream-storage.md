# Keeping Recovery Space Available

The encoder and the direct YouTube backup share one k3s node. Both need a
working filesystem and the right local images before they can start. During
the [December 23 outage](../operational-case-studies.md#13-one-full-disk-blocked-both-senders),
the cluster accepted a backup request while neither sender could run.

The controls below reduce the risk while hardware procurement takes time.
The stream still shares storage with other workloads. A release check can
refuse a planned copy. It cannot stop an unrelated writer or survive a failed
disk.

## Before A Release

The [collector](../../ops/scripts/stream_v3_storage.py) checks the node UID,
boot, kubelet configuration and filesystem layout. In this layout the root,
nodefs and imagefs share a device. It takes the smaller available byte and
inode counts across the host and kubelet samples. A layout change requires
a new assessment.

The [guard](../../ops/scripts/stream_v3_storage_guard.py) combines writes
by device. Count everything that can exist at the same time, including the
old version, candidate, build output, extracted layers and working copies.
Existing files already reduce available space. Charge only additional bytes
and inodes to the plan.

```text
headroom = minimum available bytes - stream reserve
remaining budget = headroom - 2 GiB concurrent writes - peak additional bytes
remaining inodes = minimum free inodes - ceil(total inodes / 20) - 8192 - peak new inodes
```

Both budgets must stay nonnegative. The reserve uses the highest of 21%,
one percentage point above the kubelet image garbage collection free-space
target, and one point above the largest hard eviction plus minimum reclaim
threshold. For the December 24 settings the resulting reserve was 105.05 GB.
With 81.82 GB free after recovery, disk pressure had cleared but the
remaining space still fell short of the new reserve.

- [k3s preflight](../../ops/scripts/v3_k3s_preflight.py) checks every
  non-shadow overlay with a floor of 8 GiB and 200,000 inodes. Supply a larger
  estimate with `--peak-bytes` and `--peak-inodes` when needed. A blocker
  suppresses both build and apply suggestions. A preflight result expires
  with its inputs and holds no reservation while a later command runs.
- The [shared release example](../../ops/scripts/stage_shared_release.py)
  holds the admission lock through the copy and readback. It checks a file
  manifest, counts block rounding and temporary work, checks space again and
  publishes a new directory without replacing an existing one. It defaults
  to a dry run. Even `--stage` leaves the active selection alone. The lock
  only coordinates participants in the same network namespace.
- Pressure, a disk taint, a missing image, workload drift, a stale sample or
  a failed identity check also block staging. A missing pin alone is visible
  on the dashboard.

## Recovery Images

The private target file binds a node to workload container references,
manifest digests and CRI image IDs. The inventory includes init containers,
scheduled jobs and the backup even at zero replicas. A tag by itself cannot
establish a match. A [synthetic example](../../tests/test_stream_v3_storage.py)
exercises nine images across eight workloads without real identifiers.

The [image protection tool](../../ops/scripts/stream_v3_recovery_images.py)
normally reports a plan. Applying labels requires the matching installed
release, privileged local execution, and a locked, append-only journal.
Each request is recorded before changing a verified reference. The tool
checks the containerd label and the CRI pinned flag after each change.
An interrupted or uncertain operation blocks further writes until the
operator reconciles the inventory and journal. Labels protect against kubelet
image cleanup. Keep an independent recovery source for disk loss or manual
deletion.

## Monitoring And Notification

The [source service](../../ops/systemd/stream-v3-storage.service.in) signs
facts every 45 seconds under normal conditions. The
[receiver](../../monitoring-v4/src/stream_monitoring_v4/compatibility/dell_storage.py)
reads a separate public key and envelope over host-authenticated SSH. It
checks the signature, deployment, node, boot, sequence and source age. On
failure only the validity gauge remains. An identical read cannot renew the
source time. The [scrape](../../monitoring-v4/deploy/prometheus/dell_storage.scrape.yml)
and [rules](../../monitoring-v4/deploy/prometheus/dell_storage.rules.yml) run
every 30 seconds. All 22 gauges must be present for a valid observation.

| Critical notification | Trigger | Evidence to close |
| --- | --- | --- |
| `StreamV3DellStoragePressure` | Headroom at or below 2 GiB, free inodes at or below 5%, DiskPressure or its taint | All critical pressure conditions clear |
| `StreamV3DellRecoveryImagesUnsafe` | Missing or changed workload, reference, manifest or CRI identity | Workloads and required images match again |
| `StreamV3DellBackupNotReady` | Fewer Ready replicas than requested for 90 seconds in the current Deployment generation | Requested replicas Ready, or the start request withdrawn |

The [notification router](../../monitoring-v4/src/stream_monitoring_v4/compatibility/twitch_alert_notify.py)
sends one opening message per critical episode. It suppresses periodic
reminders after successful delivery. Resolution uses the channel that
accepted the message and requires two distinct observations after onset,
20 to 120 seconds apart. The backup outcome must agree across both.
A withdrawn request leaves startup unconfirmed. Missing data cannot close
an episode.

The [Grafana dashboard](../../monitoring-v4/deploy/grafana/stream-v3-dell-storage.json)
shows caution when headroom falls to 4% of capacity, free inodes fall to
10%, or a four-hour forecast crosses the reserve. The forecast requires
50 evaluations and 25 source timestamp changes over 30 minutes. These
warnings, incomplete pinning, shared placement and missing measurements
stay on screen. No storage alert restarts a process.

The [public projection](public-publisher-boundary.md#storage-observability)
shows rounded headroom, protected image counts, the backup request and
readiness state, shared placement and the original observation time.
Readiness alone cannot establish playback.

## Offline Verification

Use the repository test dependencies and the Monitoring v4 test environment.
Run the following checks from the repository root, with Node.js and
`promtool` available for their respective checks.

```sh
python3 -m pytest -q tests/test_stream_v3_storage.py tests/test_stage_shared_release.py tests/test_public_observability.py
(cd monitoring-v4 && python3 -m pytest -q tests/test_dell_storage.py tests/test_twitch_alert_notify.py)
promtool check rules monitoring-v4/deploy/prometheus/dell_storage.rules.yml
promtool test rules monitoring-v4/tests/dell_storage.test.yml
node --test ops/public-publisher/site/tests/observability.test.mjs
```

The public tree omits the real target file, SSH configuration, installed
release IDs, notification endpoints and live JSON. The receiver uses
`stream-runtime` as a local SSH alias. The systemd templates require
installation-specific paths, accounts and expected identities. The isolated
system Python used by these templates and preflight needs the cryptography
dependency. The tests use synthetic data and require no running cluster.

## Physical Separation Still Pending

Dedicated storage has to wait for hardware procurement. The backup host has
yet to be chosen. A second disk on the same machine would still share the
host failure. Independent recovery also needs its own image store, media
and bridge inputs, capacity, and a control path that survives loss of the
primary node. Preserve single ownership of output during transition. Test
startup, media delivery and return to the primary on an isolated destination
before claiming failover under host loss.
