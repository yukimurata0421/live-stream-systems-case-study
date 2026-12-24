# Notification And Auto-Recovery Events

`stream_v3` separates active incidents, observed restart actions, unconfirmed
recovery, and confirmed auto-recovery. That distinction keeps notification
names aligned with the evidence they actually carry.

## Problem

Some faults recover automatically:

- FFmpeg exits and the stream engine starts a new child process;
- a confirmed `tcp_stall` may produce an exact FFmpeg-child recovery effect;
- `network_down` suppresses repeated child launches and broader restart
  escalation until connectivity returns;
- a k3s Pod/container restart count increases and then returns healthy;
- runtime `run_id` changes after a controlled or automatic restart.

These events are worth recording, but they are not always active incidents.
Paging on every recovered event creates noise; ignoring them entirely makes
post-incident review harder.

## Policy

```text
current failure -> active incident notification
restart observed, confirmation window open -> restart_observed
restart observed, confirmation window expired -> recovery_unconfirmed
restart observed, recovered TCP send sample present -> auto_recovered
historical degradation -> routine-check evidence, not active page
stale report/dashboard state -> observability follow-up, not delivery restart
ambiguous command result -> OUTCOME_UNKNOWN, reconcile without automatic retry
```

For retained legacy fast-recovery notification events, a completed restart is
not enough to claim delivery recovery. The default confirmation requires a
post-restart TCP send sample at or above 4.5 Mbps. Before the 180-second
confirmation window expires, the event is `restart_observed`; after that it
becomes `recovery_unconfirmed`. A later qualifying sample can still promote the
same event to `auto_recovered`.

A separate retained watchdog guard also waits for an established runtime to be
continuously unavailable for 180 seconds before admitting its legacy full-Pod
rollout path. It was added after a local FFmpeg-child recovery and an arena
watchdog decision overlapped, causing an unnecessary second restart. The delay
gives child recovery time to converge; it does not make the legacy watchdog the
current recovery authority and does not expand CRA beyond the exact-child
effect.

The current cross-host authority contract is narrower. Monitoring v4 emits
facts and notification intents, CRA owns one durable command lifecycle and
final verification, and Dell admits only an exact fenced FFmpeg child. Host,
boot, Pod, container, generation, and PID must agree. Signal delivery, process
exit, new-child start, and confirmed send recovery remain distinct evidence.

This is the `SV3-EVIDENCE-STRENGTH` contract. The implementation returns
explicit evidence fields rather than inferring recovery from diagnostic text:

```text
restart_observed=true
recovery_confirmed=false
recovery_lag_sec=unknown
```

Single FFmpeg child recovery with its own lifecycle evidence and no current
YouTube/public/same-URL impact remains an auto-recovered event rather than a
warning incident.

Fast-recovery stream restarts are also replayed by the current local-delivery
classifier. That replay is SLI evidence, not notification delivery evidence:
it explains current classifier coverage for retained restart events without
rewriting historical shadow logs.

## Delivery And Current-State Rules

With notifications enabled and Slack configured, initial detection and active
incident routing use these rules in order, stopping at the first match in
`slack_priority`:

| Order | Condition | Preferred route |
| --- | --- | --- |
| 1 | ID starts with `public_probe:` or `reliability:upload_ceiling`, or equals `reliability:youtube_input_quality_fast_feedback`. | Discord, including when the incident's severity is Critical. |
| 2 | Any remaining incident has severity Critical. | Slack immediately. |
| 3 | ID is `youtube:enable_auto_stop_false_encoder_gap` or `external:blackbox_failed`, or starts with `fast_recovery:recovery_unconfirmed:`. | Slack immediately. |
| 4 | Any remaining Warning has reached two hours since its first notification. | Slack escalation. |
| 5 | All other incidents and informational events. | Discord. |

These routing rules preserve the incident's severity. The exclusion in row 1
is evaluated before the severity rule. When Slack is disabled or unconfigured,
messages use the configured Discord route. Recovery follow-ups use the actual
delivery receipts described below, rather than selecting a new route from this
table. Slack reminders default to 30 minutes. Input-quality warnings must
persist for ten minutes before their initial notification. These are
notification rules, not recovery authorization.

Delivery receipts record the route that actually succeeded. A Slack failure can
fall back to Discord; the corresponding recovery follows that actual route,
including after restart or a retry. Failed detection stays ahead of its recovery
follow-up. Pending messages survive TTL expiry, and capacity overflow is written
to a durable dead-letter record before removal. Large incident sets are split
before rendering truncates them, so hidden items are not acknowledged as sent.

A historical input-quality SLO breach remains in the formal report. Current
incidents use fresh OAuth state and multi-window burn instead. Missing watchdog
stats or API report timers have separate measurement incidents. Partial observe
failures remain visible; exit 2 with a valid negative verdict is not a script
crash. Planned rollouts and unplanned restarts retain distinct event labels.

The upload-source recovery check reads only bounded current and immediately
rotated raw tails, preserving timestamps, plus matching Prometheus evidence.
Historical SLO coverage is not rewritten when current measurement recovers.

## Critical Storage Notifications

The [storage rules](stream-storage.md#monitoring-and-notification) open
episodes only for critical pressure, missing or changed recovery
dependencies, or a backup request that remains short of Ready replicas for
90 seconds. No periodic reminder is sent. Fresh evidence must confirm
resolution. A missing measurement, an early warning or an unprotected image
alone stays on the dashboard. No storage rule triggers recovery actions.

## Event Classes

| Event | Notification class | Evidence |
| --- | --- | --- |
| current delivery fail | active incident | current fail signal, YouTube/public/ingest/capture/audio context |
| retained fast-recovery restart, confirmation pending | `restart_observed` info | trigger, timestamp, restart result, available TCP context |
| retained fast-recovery restart, timeout without qualifying sample | `recovery_unconfirmed` warning | restart result, first low-speed sample or missing-sample context |
| retained fast-recovery restart with qualifying sample | `auto_recovered` info | pre/post TCP samples and measured recovery lag |
| FFmpeg child restart | auto-recovered info | scheduled restart and later `ffmpeg_started` in same run/restart count |
| CRA command with ambiguous effect | no recovered verdict | durable command/effect scope remains `OUTCOME_UNKNOWN` until reconciliation |
| k3s Pod/container restart count change | auto-recovered info | Pod UID, container, restart count delta, last state |
| runtime lifecycle change | auto-recovered info after baseline | run_id change and runtime evidence |
| report missing | observability warning/follow-up | timer/output path and stale threshold |

## Noise Controls

The notification layer uses:

- state keys to avoid duplicate notifications;
- phase-specific acknowledgements so later evidence can promote an event
  without repeating an unchanged phase;
- freshness windows for stream-engine, stream-watchdog, and runtime lifecycle
  events;
- outbox bounds and retry behavior;
- replay contracts to prevent recovered history from being reported as current
  failure;
- separate active-incident, restart-observed, recovery-unconfirmed, and
  auto-recovered event lists.

## Public Implementation Hooks

- `src/stream_core/notifications/status_loop.py` collects notification
  candidates.
- `src/stream_core/notifications/incidents.py` classifies active incidents and
  recovery observations.
- `src/stream_core/notifications/outbox.py` deduplicates and bounds delivery.
- `src/watchers/stream_watchdog.py` records k3s Pod/container restart deltas and
  syncs runtime event evidence; its retained rollout path applies the
  established-runtime convergence guard.
- `tests/test_stream_watchdog_config.py` checks the 180-second convergence
  boundary without restarting a production workload.
- `src/stream_v2/sli.py` exposes `current_classifier_replay` for retained
  fast-recovery restart events.
- `tests/test_operational_replay_contracts.py` verifies replay behavior.
- `tests/test_critical_helper_contracts.py` covers notification outbox and
  recovery-evidence state behavior, including low-speed post-restart samples.

## Review Signal

The system treats notification delivery as a secondary SLI. It matters for
operations, but notification failure is not proof of stream failure, and
restart information is not automatically proof of delivery recovery.

This document describes source contracts and retained event semantics. Public
tests do not prove that CRA is deployed, authorized, or has produced a live
effect.

The diagnostic boundary for those messages is documented in
[`notification-diagnostic-boundary.md`](notification-diagnostic-boundary.md).
That article explains which fault layers the notification can separate directly
and which root-cause claims still require raw evidence.
