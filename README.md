# stream_v3

[![public-snapshot-check](https://github.com/yukimurata0421/live-stream-systems-case-study/actions/workflows/public-snapshot-check.yml/badge.svg?branch=main)](https://github.com/yukimurata0421/live-stream-systems-case-study/actions/workflows/public-snapshot-check.yml)
[![Python >=3.11](https://img.shields.io/badge/python-%3E%3D3.11-3776AB.svg)](pyproject.toml)
[![License: MIT](https://img.shields.io/badge/license-MIT-green.svg)](LICENSE)

[![Live aircraft map with prefecture labels and distinct city and airport markers](docs/assets/live-stream-screenshot.png)](https://www.youtube.com/@yukimurata0421/live)

*Stream view captured on 2026-10-22 (JST), showing prefecture labels and distinct
city and airport markers.*

**Watch:** [YouTube](https://www.youtube.com/@yukimurata0421/live) ·
[Twitch](https://www.twitch.tv/tokyoflighttracker) ·
[Public status](https://yukimurata0421.dev/)

## 30-Second Summary

I built and operate an aircraft-map stream on a home network. Viewers could
use the same YouTube link before and after I moved the stream to Kubernetes.
The stream combines live aircraft data, weather, and music. Adding Twitch had to
preserve the existing YouTube Live broadcast without requiring two permanent
uploads from home. One feed therefore goes to an Oracle Cloud Infrastructure
(OCI) relay, which forwards it to both platforms. If the relay route to
YouTube fails, the home host starts a temporary direct YouTube backup upload.
The controller returns to the single upload after sustained verified recovery.
The [fallback decision contract](docs/v3/fallback-decision-contract.md) defines
the evidence, deadlines and accepted uncertainty.


The engineering challenge is keeping the stream recoverable when the network,
encoder, monitoring, or cloud relay fails. This repository shows the code,
measurements, and operational decisions behind that work. It is a small,
single-operator system; its value is the handling of real failures and uncertain
results, rather than service scale.

Start with the evidence below, then choose one
[incident story](docs/operational-case-studies.md). The
[documentation guide](docs/README.md) leads from a question to its contract,
implementation and dated results.

## Evidence Snapshot

**At least 200 days of same-URL observation.** The YouTube broadcast first
observed on May 6, 2026 had the same video ID, `OpMzOBFwM7M`, at the
November 23 checkpoint. Daily records began May 28 and cover **180 / 180
JST dates**, with zero recorded URL changes. Later on November 23, YouTube's
public channel and watch pages both identified that broadcast as live.

A [k3s restart drill](docs/v3/single-node-dr-case-study.md#measured-drill)
shows what happened during one disruption. The encoder kept its connection
and the watch URL stayed the same at the sampled checks. Viewer downtime and
uninterrupted frame delivery over the full period remain unmeasured.
[Checkpoint, dates and counting method](docs/same-url-continuity-evidence.md)

| What the project demonstrates | Evidence |
| --- | --- |
| Protect recovery capacity on a shared host | A [disk pressure incident](docs/operational-case-studies.md#13-one-full-disk-blocked-both-senders) stopped both senders. Release checks and image protection now reduce the risk while independent storage awaits hardware procurement. |
| Recover an output connection while retaining the encoder | Same-process FIFO recovery, protocol-stage measurements and a corrected audio rollout; [measured recovery case](docs/v3/ffmpeg-fifo-measurements.md). |
| Preserve a usable public URL through changes and recovery | Same-URL checkpoints, retained migration evidence, and recovery guards. |
| Diagnose faults across several layers | Network stalls, a watchdog that rejected a new relay port, and stale public-cache incidents. |
| Correct recovery without hiding failed attempts | A Twitch renewal initially disrupted YouTube; the corrected bounded exercise was verified separately. |
| Recognize when testing has not proved safety | The [October 13, 2026 native qualification campaign](docs/operational-case-studies.md#6-the-qualification-harness-did-not-produce-a-valid-result) produced no valid result; that campaign remains unverified. |
| Recognize an unfinished design and change course | After 104 qualification runs, the redesigned migration and recovery system was still incomplete. A smaller route replaced it on October 20. |
| Exercise recovery on purpose | A production relay-stop drill on 2026-10-20 started the backup in 52 seconds. When the rule was revised on October 30-31, isolated fault tests and review found gaps in the deployed rule without faulting production, and each was fixed; see [One fallback rule, revised under test](docs/v3/fallback-policy-revisions.md). |

The [incident stories](docs/operational-case-studies.md) explain what happened,
what changed, what was checked, and what remains unknown.

## System Architecture

### Video delivery

Dell mirrors aircraft data through readsb / modified tar1090, renders the map,
mixes music, and normally encodes one feed. OCI does the fan-out. During
fallback and its recovery confirmation window, a separate CPU
encoder and direct YouTube upload may run alongside the main GPU path.

```mermaid
flowchart TB
    SOURCE["Aircraft data: HP ProDesk / Airspy / readsb"] --> MEDIA["Dell: map + music + NVENC + FIFO output"]
    MEDIA -->|"RTMPS over a private tunnel"| OCI["OCI relay: MediaMTX + keeper"]
    OCI --> YT["YouTube primary"]
    OCI --> TW["Twitch"]
    SOURCE -.-> BACKUP["Dell fallback Pod: separate map + audio + CPU encoder"]
    BACKUP -.->|"fallback only; until sustained verified recovery"| YTB["YouTube backup ingest"]
```

The [OCI delivery record](docs/v3/self-healing-oci-fanout.md) explains the
Tokyo OKE capacity attempt, the choice of a VM, and the fallback conditions.
The [FIFO contract](docs/v3/ffmpeg-fifo-recovery.md) separates connection
recovery from process replacement and records reconnects without requiring a
new FFmpeg PID.
Both home senders still depend on the Dell host and home uplink. A separate
[clock monitor](docs/v3/relay-clock-monitor.md) checks returned relay/fallback
video and keeps that evidence distinct from public-player reception.
An independent [Twitch thumbnail monitor](docs/v3/twitch-thumbnail-monitor.md)
adds provider-image clock checks in the monitoring host's K3s, using RAM for
normal images and a PVC for bounded observation state. The
[collector definitions](ops/kubernetes/twitch-thumbnail/README.md) are the current
entrypoint; Dell's media path and local CRA processing remain separate.

### Public status

Internal monitoring stays private. The observation owner on arena-server queries
and sanitizes the source evidence. The Raspberry Pi pulls that projection bundle,
validates its schemas and original age, assembles static files, and uploads them
to the public edge. Public readers do not connect to private monitoring services.

```mermaid
flowchart TB
    SOURCES["arena-server (HP ProDesk): private Grafana / Prometheus / Loki; relay / Twitch observations"] -->|"owner-side queries and sanitization"| BUNDLE["arena-server: allowlisted projection bundle"]
    BUNDLE -->|"Pi-initiated read-only SSH pull"| PI["Pi: schema and original-age validation; static files"]
    PI -->|"outbound upload"| STORE["Private R2 (operated store)"]
    STORE --> CF["Cloudflare: public status"]
```

### Recovery

Production recovery is local and bounded. Fast recovery inside the Dell Pod
replaces a failed FFmpeg child; the OCI relay restarts itself; a keeper
re-creates failed forwards; and one controller adds the direct YouTube fallback
while relay health is lost. These pieces use fixed thresholds and keep working
when monitoring is down. The CRA monitoring integration on arena-server reports
facts and notifications; it does not grant recovery authority.
Replacement-broadcast creation is disabled.
[Architecture](docs/architecture.md#who-can-act-on-what) lists each actor's limits.

The [observation contract](docs/v3/observation-standardization.md) separates
missing evidence, target failure and expected standby. Public status and
notification delivery do not grant recovery authority.

The repository also contains CRA (Central Restart Authority), whose
[local reflex implementation](recovery-control/README.md) evaluates confirmed
FFmpeg stalls under signed policy. The [November 13 checkpoint](docs/v3/cra-observability-closure.md)
records its operated enforce path, Pod API observer, monitoring and four-host
closure. Public policy examples remain `dry_run`; publishing them grants no
production authority.

## Key Design Decisions

<!-- Public claim mapping: `SV3-SAME-URL`, `SV3-RECOVERY-GUARD`, `SV3-PUBLIC-BOUNDARY`, `SV3-EVIDENCE-STRENGTH`. -->

- Recover an existing YouTube stream before considering a new URL.
- A warning is not permission to restart a larger component.
- Publish filtered static status without exposing the private backend.
- A process restart, moving bytes, and playable media are separate results.
- When repeated fixes do not finish a design, replace it with a smaller one that
  recovers on its own.

These choices came from operational failures, not only architecture diagrams.
The [case studies](docs/operational-case-studies.md) connect each lesson to its evidence.

## Claims And Limits

The November 23 checkpoint extends the URL-identity record. The availability
ratios still cover their original May and June review windows. Current warnings,
missing measurements, and actual delivery faults are treated separately.

Production relay-stop fallback was exercised on October 20 under an earlier
rule. The current rule is checked against isolated, owned processes and a local
receiver ([evidence status](docs/v3/fallback-decision-contract.md#evidence-status));
that does not prove YouTube backup selection or switching without a gap. Other
relay failure modes and long-term soak are listed as unobserved in
[current status](docs/current-status.md).
Production credentials, raw logs, and databases are excluded from this
repository. The [scorecard](docs/operational-scorecard.md) keeps measured
results, source tests, and remaining gaps separate.

## Review Paths

1. [Hiring reviewer guide](docs/hiring-reviewer-guide.md): a two-minute overview or a short technical interview path.
2. [Operational scorecard](docs/operational-scorecard.md): results, dates, and evidence limits.
3. [Implementation review map](docs/implementation-review-map.md): selected code and tests for a deeper review.
4. [Current status](docs/current-status.md): recent changes and what has not been observed yet.
