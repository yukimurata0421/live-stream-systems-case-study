# Current Status

Last updated: 2026-12-24 JST (storage and publication checks).

The public URL check ran at 18:45 JST on November 23. The CRA
checkpoint below was recorded on November 13 at 07:34 JST. Each row describes
its own observation window.
Full earlier wording remains in the
[status archive](status-history-2026-11-03.md).

## Latest Evidence Checkpoints

| Area | Latest retained result | Scope and remaining limit |
| --- | --- | --- |
| [Storage and recovery](v3/stream-storage.md) | Following the [December 23 eviction](operational-case-studies.md#13-one-full-disk-blocked-both-senders), the December 24 09:43:22 JST sample showed 42.9 GB above the reserve, 9/9 images protected and no backup request. The public projection matched at 09:46:17. | Hardware procurement delays separate storage. Both senders still depend on one node. Startup under host loss and pin retention across a reboot remain unverified. |
| CRA FIFO connection grace | Connection generation, cookie and inode now reset stall evidence and restart the grace window. The corrected agent and its post-deployment state were checked on November 13. [Failure, correction and evidence](../recovery-control/docs/fifo-connection-grace.md). | New-connection timing was tested in isolation, including a real-time 90-second wait. No new production FIFO switch or real CRA intervention was observed by that checkpoint; public examples remain disabled. |
| CRA migration | Signed policy v3 enforce on the existing typed v2 Executor, separate Pod API observer, Prometheus/Loki and four-host integration checked through November 13. [Checkpoint](v3/cra-observability-closure.md), [source guide](../monitoring-v4/docs/cra-observability.md). | Public examples remain disabled; real CRA intervention, continuous player AV and historical UNKNOWN reconciliation are not established. |
| Maintenance notifications | The November 6 source port classifies planned audio/YouTube residuals using fresh maintenance facts and complete normal evidence outside the planned intervals. [Contract](v3/manual-maintenance.md#maintenance-aware-notifications), [port record](../publication/maintenance-notifications-port-20261106.json). | Synthetic source validation; formal SLI/history and independent alarms remain intact. This port performed no production deployment or provider/player verification. |
| Public publication | The November 3 public source port includes the R2 uploader, receipts, bounded connection fallback and Worker. [Transport guide](v3/r2-publication-transport.md). | Source validation; the port did not deploy those examples. Earlier operated publication has its own [dated record](v3/r2-publication-and-freshness-case-study.md). |
| Observation releases | Committed profiles reproduced operated files; source and configured-entrypoint audits matched. The existing observer continuously checks the selected source groups. [Release contract and records](v3/observation-release-provenance.md). | Not an all-producer redeployment or proof of loaded memory. Legacy consumers remain active. |
| Public-player reception | On November 3, private and portable embedded-player profiles passed overlapping AV progress and displayed-clock checks. [Qualification record](../publication/player-reception-qualification-20261103.json). | A bounded embedded-player window; watch-page automation, scheduled probes, long reception and production failover remain unqualified. This supersedes the earlier general player-acquisition hold only for the tested surface. |
| Upload measurement | On November 2, independent raw samples and direct Prometheus sustained the required freshness window; the source warning closed naturally and its recovery message received Discord HTTP acceptance. [Measurement record](../publication/independent-upload-measurement-20261102.json). | Historical gaps and SLO values were preserved. Human receipt and player continuity were not proved by this check. |
| Observation and notification paths | Owner-side generation and natural publication cycles passed. The shared gateway recorded labelled Slack and Discord provider acceptance. [Connection checkpoint](../publication/observation-completion-20261102.json). | Provider acceptance is separate from human receipt. Raw replication, the legacy exporter and independent delivery-health paths still have consumers. |
| Recovery notification wording | The stale pending marker was removed; consistency tests reject contradictory recovery messages. [Correction](../publication/recovery-notification-marker-20261102.json) and [regression check](../publication/recovery-notification-consistency-20261102.json). | Natural CLI execution was checked; the corrected message was not resent to an external receiver. |
| External watchdog | OCI Monitoring/Notifications delivered both absence and recovery transitions to Slack in a bounded validation series. [Watchdog contract](v3/external-watchdog.md). | The production alarm was retained; region/provider correlation, long-absence reset and human acknowledgment remain limits. |
| Direct fallback | The October 31 rule passed isolated media, clock and changing-observation tests. [Decision contract](v3/fallback-decision-contract.md#evidence-status). | The October 20 production relay-stop drill used an earlier rule. Current-rule YouTube ingest selection and gap-free failover are not established. |
| Same YouTube URL | November 23 checkpoint, 180 / 180 ledger dates and zero recorded URL changes. The public channel and watch pages returned the same live video ID. [Continuity evidence](same-url-continuity-evidence.md). | Viewer playback between observations remains unmeasured. |

## Production Route

The recorded route sends one Dell feed through OCI to YouTube and Twitch, with
a temporary direct YouTube backup controlled by independent route evidence.
[Architecture](architecture.md) owns host and action boundaries;
[the fallback contract](v3/fallback-decision-contract.md) owns the current rule.
The [route case study](v3/self-healing-oci-fanout.md) retains earlier live drills.
Neither their timestamps nor their thresholds become new results when the rule changes.

## Not Yet Observed

These gaps concern the scope named, even when a narrower check has passed:

- Current-rule production failover, YouTube backup-ingest selection, viewer
  buffering and uninterrupted frames/audio during the switch; a long soak of
  the current route is also missing.
- YouTube continuity during a keeper-driven Twitch renewal, the thumbnail
  worker through a real renewal, and the revised watchdog during a real fallback.
- A prolonged relay-host stop releasing its allocation, provider-side failures,
  and forward reconnection without the keeper. Earlier service-stop, tunnel-loss
  and host-reset exercises remain dated evidence.
- Delivery of a real Twitch incident and its recovery through the OCI-aware
  notifier, and human receipt of the labelled common-gateway tests.
- Day-long clock/OCR and thumbnail quality, worst-case two-input observer
  performance, and live coverage improvement from the wider UTC read. Replay
  acceptance alone does not close these gaps.
- The two unexplained runtime-attestation minutes and historical thumbnail
  quality warnings recorded in the [earlier gap list](status-history-2026-11-03.md#not-yet-observed).
- The cause of the earlier YouTube low-bitrate warning discrepancy; increasing
  bitrate removed warnings in the measured window but did not identify the cause.
- New-VM bootstrap and live relay recovery from the saved OCI bundle.
- Watch-page automation, scheduled player monitoring, long-run reception and
  human audio assessment. Return-feed/thumbnail clocks prove their own observed
  layer; the November 3 embedded-player result has its separately bounded scope.

## Deliberately Disabled

- Production effects in the public CRA configuration
  (`production_behavior_change_authorized=false`, `dry_run`). The separately
  authorized operated enforce checkpoint is dated above; this checkout does not
  contain or grant that authority.
- Automatic replacement-broadcast creation by the YouTube watchdog.
- Automatic Twitch VOD publication, retained off after the dated audio notice.
- Runtime and recovery authority in Monitoring v4. Its operated relay observer
  and public projections remain read-only.

## Follow-Up Ownership

The [retirement plan](../configs/observation/retirement-plan.json) records the
consumers and acceptance conditions for old observation paths. Its review dates
are not deletion authority. The [Monitoring v4 status](../monitoring-v4/docs/status.md)
and [CRA operations](../recovery-control/docs/local-reflex-operations.md) own their
remaining implementation and activation gates.

The longer-term gaps remain broader reception evidence, a full broadcast-inventory
audit before strengthening the zero-replacement claim, a portable contributor
cluster check, and additional sanitized dashboard examples. No work schedule or
production permission is implied by this list.

## Earlier Checkpoints

The archive preserves the former page, including failures and then-open items.
The links below retain existing section destinations for readers and publication
records. The newer checkpoint table above governs the consolidated status.

- <a id="public-r2-transport-source-port-2026-11-03-jst"></a>[Public R2 Transport Source Port (2026-11-03 JST)](status-history-2026-11-03.md#public-r2-transport-source-port-2026-11-03-jst).
- <a id="observation-release-provenance-2026-11-03-jst"></a>[Observation Release Provenance (2026-11-03 JST)](status-history-2026-11-03.md#observation-release-provenance-2026-11-03-jst).
- <a id="observation-paths-and-delivery-connected-2026-11-02-jst"></a>[Observation Paths and Delivery Connected (2026-11-02 JST)](status-history-2026-11-03.md#observation-paths-and-delivery-connected-2026-11-02-jst).
- <a id="external-watchdog-connected-2026-11-02-jst"></a>[External Watchdog Connected (2026-11-02 JST)](status-history-2026-11-03.md#external-watchdog-connected-2026-11-02-jst).
- <a id="independent-upload-measurement-2026-11-02-jst"></a>[Independent Upload Measurement (2026-11-02 JST)](status-history-2026-11-03.md#independent-upload-measurement-2026-11-02-jst).
- <a id="notification-observation-time-2026-11-01-jst"></a>[Notification Observation Time (2026-11-01 JST)](status-history-2026-11-03.md#notification-observation-time-2026-11-01-jst).
- <a id="thumbnail-collector-on-k3s-2026-11-01-jst"></a>[Thumbnail Collector on K3s (2026-11-01 JST)](status-history-2026-11-03.md#thumbnail-collector-on-k3s-2026-11-01-jst).
- <a id="public-page-wiring-2026-11-01-jst"></a>[Public Page Wiring (2026-11-01 JST)](status-history-2026-11-03.md#public-page-wiring-2026-11-01-jst).
- <a id="thumbnail-transfer-recovery-2026-11-01-jst"></a>[Thumbnail Transfer Recovery (2026-11-01 JST)](status-history-2026-11-03.md#thumbnail-transfer-recovery-2026-11-01-jst).
- <a id="fallback-decision-rule-2026-10-31-jst"></a>[Fallback Decision Rule (2026-10-31 JST)](status-history-2026-11-03.md#fallback-decision-rule-2026-10-31-jst).
- <a id="host-clock-and-freshness-contract-2026-10-31-jst"></a>[Host Clock and Freshness Contract (2026-10-31 JST)](status-history-2026-11-03.md#host-clock-and-freshness-contract-2026-10-31-jst).
- <a id="manual-maintenance-command-2026-10-30-jst"></a>[Manual Maintenance Command (2026-10-30 JST)](status-history-2026-11-03.md#manual-maintenance-command-2026-10-30-jst).
- <a id="airspy-startup-reception-2026-10-30-jst"></a>[Airspy Startup Reception (2026-10-30 JST)](status-history-2026-11-03.md#airspy-startup-reception-2026-10-30-jst).
- <a id="transport-recording-2026-10-29-jst"></a>[Transport Recording (2026-10-29 JST)](status-history-2026-11-03.md#transport-recording-2026-10-29-jst).
- <a id="public-snapshot-delivery-2026-10-27-jst"></a>[Public Snapshot Delivery (2026-10-27 JST)](status-history-2026-11-03.md#public-snapshot-delivery-2026-10-27-jst).
- <a id="changes-since-the-route-went-live-2026-10-20-jst"></a>[Changes Since The Route Went Live (2026-10-20 JST)](status-history-2026-11-03.md#changes-since-the-route-went-live-2026-10-20-jst).
- <a id="twitch-copyrighted-audio-notice-2026-10-23-to-2026-10-24-jst"></a>[Twitch Copyrighted-Audio Notice (2026-10-23 to 2026-10-24 JST)](status-history-2026-11-03.md#twitch-copyrighted-audio-notice-2026-10-23-to-2026-10-24-jst).
- <a id="fifo-connection-recovery-2026-10-24-jst"></a>[FIFO Connection Recovery (2026-10-24 JST)](status-history-2026-11-03.md#fifo-connection-recovery-2026-10-24-jst).
- <a id="youtube-timestamp-origin-2026-10-25-jst"></a>[YouTube Timestamp Origin (2026-10-25 JST)](status-history-2026-11-03.md#youtube-timestamp-origin-2026-10-25-jst).
- <a id="video-observation-2026-10-22-to-2026-10-23-jst"></a>[Video Observation (2026-10-22 to 2026-10-23 JST)](status-history-2026-11-03.md#video-observation-2026-10-22-to-2026-10-23-jst).
- <a id="twitch-observation-source-update-2026-10-21-jst"></a>[Twitch Observation Source Update (2026-10-21 JST)](status-history-2026-11-03.md#twitch-observation-source-update-2026-10-21-jst).
- <a id="cra-public-layout-2026-10-26-jst"></a>[CRA Public Layout (2026-10-26 JST)](status-history-2026-11-03.md#cra-public-layout-2026-10-26-jst).
- <a id="cra-local-reflex-2026-10-22-jst"></a>[CRA Local Reflex (2026-10-22 JST)](status-history-2026-11-03.md#cra-local-reflex-2026-10-22-jst).
- <a id="source-port-status-2026-10-23-jst"></a>[Source Port Status (2026-10-23 JST)](status-history-2026-11-03.md#source-port-status-2026-10-23-jst).
- <a id="longer-term-gaps"></a>[Longer-Term Gaps](status-history-2026-11-03.md#longer-term-gaps).
