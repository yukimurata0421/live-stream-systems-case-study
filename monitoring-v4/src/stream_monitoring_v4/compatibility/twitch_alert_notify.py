"""Deliver OCI-aware Twitch alerts: critical and recovery to Slack, others to Discord.

Prometheus already evaluates the Twitch alert rules, but no Alertmanager or other consumer delivers them.
This loop reads firing alerts from the local Prometheus API, sends one message when an alert starts, repeats
while it stays firing, and sends one message when it resolves. Storage alerts only announce
a critical transition and its verified resolution. The router never changes stream or recovery state.
"""
from __future__ import annotations

from http.client import HTTPException
import argparse
import json
import os
import time
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path

try:
    from . import notification_observation
except ImportError:
    import notification_observation

try:
    from .notification_heartbeat import read_heartbeat,write_heartbeat
except ImportError:
    from notification_heartbeat import read_heartbeat,write_heartbeat

PROMETHEUS = 'http://127.0.0.1:9090/api/v1/alerts'
CRA_OWNED = {'CRAObservationUnavailable', 'CRAAgentUnavailable',
    'CRATargetObservationUnavailable', 'CRACentralVerificationFailed',
    'CRACentralVerificationStale', 'CRAAuditReplicationLag', 'CRAUnresolvedExecution',
    'CRAExecutorAuthorityMismatch', 'CRAObserverTimeouts', 'CRALogIngestionUnavailable'}
DELIVERY = 'http://127.0.0.1:9116/twitch-delivery'
JST = timezone(timedelta(hours=9))
# Alert name -> (title, what it means); unlisted rules use their alert name.
ALERTS = {
    'TwitchUnexpectedOffline': ('Twitch API and OCI output disagree', 'OCI input and Twitch output progress, but the API reports unplanned OFFLINE.'),
    'TwitchRelayNotProgressing': ('Twitch OCI delivery path is interrupted', 'The required OCI relay, input, or Twitch output has been interrupted for at least three minutes.'),
    'TwitchObservationUnavailable': ('OCI output progresses but Twitch API observation is unavailable', 'OCI input and Twitch output progress. API observations have been unavailable for at least three minutes.'),
    'TwitchDeliveryObservationUnavailable': ('Twitch OCI delivery path cannot be assessed', 'OCI observations are unavailable or input/output counter deltas are not established.'),
    'StreamV4TwitchSliMeasurementUnavailable': ('Twitch SLI collection has stopped', 'Twitch SLI collection has not updated for at least three minutes.'),
    'StreamV4TwitchSloBreached': ('Twitch SLO is below target', 'The seven-day measurement is below its target.'),
}
ALERTS.update({
    'CRANotificationMonitorUnavailable':('CRA notification status is unconfirmed','Reconcile worker health, Prometheus observation and uncertain delivery outcomes.'),
    'YouTubeRelayNotProgressing':('OCI forwarding to YouTube has stopped','Progress on the primary delivery path cannot be confirmed.'),
    'RelayObservationUnavailable':('OCI relay observation is unavailable','Evidence required to assess delivery is missing.'),
    'RelayObserverUnavailable':('OCI observation service is unavailable','Check the OCI observation collection path.'),
    'RelayMemoryPressure':('OCI relay memory is low','This resource warning affects the shared relay for YouTube and Twitch.'),
    'RelayDiskSpaceLow':('OCI relay disk space is low','This resource warning affects the shared relay for YouTube and Twitch.'),
})
LEGACY_NAMES={'TwitchUnexpectedOffline','TwitchRelayNotProgressing','TwitchObservationUnavailable',
              'TwitchDeliveryObservationUnavailable','StreamV4TwitchSliMeasurementUnavailable','StreamV4TwitchSloBreached'}
IMMEDIATE_SLACK={'YouTubeRelayNotProgressing','RelayMemoryPressure','RelayDiskSpaceLow',
    'CRANotificationMonitorUnavailable',
    'StreamV3MonitoringWatchdogStale','StreamV3MonitoringWatchdogFailed','StreamV3ArenaMonitorExporterDown',
    'StreamV3ArenaMonitorExporterFailing','StreamV3ExporterRefreshFailing','StreamV3ExporterCacheStale','StreamV3NotifyBacklog'}
DELAYED_SLACK={'RelayObservationUnavailable':1800,'RelayObserverUnavailable':1800,'TwitchUnexpectedOffline':1800}
DISCORD_ONLY={'StreamV4TwitchSloBreached','ReadsbServiceUnavailable','AirspyServiceUnavailable',
              'StreamV3AdsbEvidenceMissingOrStale'}
# Skip a duplicate only when the native owner has acknowledged the same problem.
NATIVE_OWNERS={
 'StreamV3CurrentFail':('stream:current_fail',),'StreamV3HealthPassMissingOrFalse':('stream:current_fail',),
 'StreamV3SameUrlNotLive':('stream:current_fail','youtube:current'),
 'StreamV3IngestDisconnected':('stream:current_fail',),'StreamV3YouTubeWatchdogUnhealthy':('stream:current_fail','youtube:'),
 'StreamV3StreamWatchdogNotOk':('stream:current_fail',),'StreamV3NetworkObserverNotOk':('stream:current_fail',),
 'StreamV3MapDeliveryCriticalUnhealthy':('map:',),'StreamV3MapBrowserWebGLFailure':('map:',),
 'StreamV3MapPrecipitationUnavailable':('map:precipitation',),'StreamV3MapRuntimeContainerRestarted':('map:',),
 'StreamV3ViewerSyntheticSampleMissingOrStale':('viewer:',),'StreamV3ViewerSyntheticProbeFailed':('viewer:',),
 'StreamV3ViewerSyntheticVisualFailure':('viewer:',),
}
STORAGE_ALERTS = {
    'StreamV3DellStoragePressure': 'pressure_level',
    'StreamV3DellRecoveryImagesUnsafe': 'images_level',
    'StreamV3DellBackupNotReady': 'backup_state',
}
STORAGE_RESOLVED = {
    'StreamV3DellStoragePressure': 'Stream disk pressure is below the critical threshold.',
    'StreamV3DellRecoveryImagesUnsafe': 'Workload and image identities match again.',
    'StreamV3DellBackupNotReady': 'The requested backup replicas are Ready.',
}
ALERTS.update({
    'StreamV3DellStoragePressure': (
        'Critical stream disk pressure',
        'Pause staging. Check available bytes, free inodes and the node disk pressure condition.'),
    'StreamV3DellRecoveryImagesUnsafe': (
        'A recovery image or workload is missing or has changed',
        'Verify the primary and backup references and image sources before a restart.'),
    'StreamV3DellBackupNotReady': (
        'The YouTube backup is still waiting to start',
        'Too few replicas have been Ready for 90 seconds. Check space, scheduling constraints and images.'),
})
PATH_ALERTS = {'TwitchRelayNotProgressing', 'TwitchUnexpectedOffline'}
SLI_TITLES = {
    'api_measurement': ('Twitch API observation success is below target', 'Successful observations are measured against all expected minute slots, including failed API probes and missing collection minutes. Check LIVE and transport progress for delivery state.'),
    'provider_live': ('Twitch LIVE observation rate is below target', 'The fraction of API observations reporting LIVE is below target.'),
    'relay_flow': ('Twitch forwarding continuity is below target', 'The fraction of OCI observations showing Twitch output progress is below target.'),
    'daily_renewal': ('Twitch daily renewal confirmation is below target', 'The fraction of scheduled daily renewals confirmed before the deadline is below target.'),
}


def alert_copy(name, labels):
    if name == 'StreamV4TwitchSloBreached':
        return SLI_TITLES.get(labels.get('sli'), ALERTS[name])
    return ALERTS[name]


def key(alert: dict) -> str:
    labels = alert.get('labels') or {}
    extra = ','.join(f'{k}={labels[k]}' for k in sorted(labels) if k in (('sli','window','provider') if labels.get('alertname') in LEGACY_NAMES else ('sli','window','provider','instance','job','target','scope','component')))
    return labels.get('alertname', '') + (f'[{extra}]' if extra else '')


def jst(ts: float) -> str:
    return datetime.fromtimestamp(ts, JST).strftime('%m/%d %H:%M JST')


def duration(sec: float) -> str:
    sec = max(0, int(sec))
    return f'{sec // 3600}h{sec % 3600 // 60}m' if sec >= 3600 else f'{sec // 60}m{sec % 60}s'


def delivery_facts(value, now):
    """Validate the arena projection at notification time, including recovery proof."""
    try:
        def fresh(ts):
            age = now-datetime.fromisoformat(str(ts).replace('Z','+00:00')).timestamp()
            return 0 <= age <= 180
        if (value['schema'] != 'stream.relay_public.v1' or type(value['generated_at']) not in (int,float)
                or not 0 <= now-value['generated_at'] <= 180): return None
        result = dict(value['twitch_delivery'])
        if result.get('state') not in ('HEALTHY','API_UNAVAILABLE','PROVIDER_OFFLINE','OCI_UNAVAILABLE',
                                      'OCI_RELAY_STOPPED','OCI_INPUT_STOPPED','TWITCH_OUTPUT_STOPPED',
                                      'PATH_UNCONFIRMED','PLANNED_RENEWAL'): return None
        result['oci_observed'] = value['source_fresh'] is True and fresh(value['observed_at'])
        api = value['twitch_api']
        result['api_observed'] = api['source_fresh'] is True and api['state'] in ('LIVE','OFFLINE') and fresh(api['observed_at'])
        result['recovery_confirmed'] = (
            result.get('state') == 'HEALTHY' and result['oci_observed'] and result['api_observed']
            and value['relay']['status'] == 'RUNNING' and value['input']['status'] == 'FLOWING'
            and value['destinations']['twitch']['status'] == 'FLOWING' and api['state'] == 'LIVE'
            and abs(datetime.fromisoformat(value['observed_at']).timestamp()-datetime.fromisoformat(api['observed_at']).timestamp()) <= 90)
        return result
    except (KeyError, TypeError, ValueError, OverflowError, OSError): return None


def context_text(value, now):
    facts = delivery_facts(value, now)
    if not facts or not facts['oci_observed']: return 'OCI path: unavailable. Current delivery cannot be assessed.'
    names = {'RUNNING':'running', 'STOPPED':'stopped', 'FLOWING':'progressing', 'STALLED':'stalled',
             'DISCONNECTED':'disconnected', 'CONNECTED':'connected; progress unconfirmed', 'UNKNOWN':'unknown'}
    relay = names.get(value['relay']['status'], 'unknown')
    incoming = names.get(value['input']['status'], 'unknown')
    outgoing = names.get(value['destinations']['twitch']['status'], 'unknown')
    api = value['twitch_api']['state'] if facts['api_observed'] else 'UNKNOWN'
    return f'OCI relay: {relay} / Input: {incoming} / Twitch output: {outgoing} / API: {api}'


def storage_notice(name, observation):
    title, detail = ALERTS[name]
    if name == 'StreamV3DellStoragePressure' and observation:
        detail += (f'\nDisk headroom {observation["headroom_bytes"]/1e9:+.2f} GB, '
                   f'free inodes {observation["free_inode_ratio"]:.1%}.')
    return title, detail + '\nSee the Stream v3 · Dell storage dashboard in Grafana.'


def storage_restored(name, prev, observation, now):
    if not observation:
        return None
    level = observation[STORAGE_ALERTS[name]]
    if name == 'StreamV3DellBackupNotReady':
        if level not in (0, 2):
            return None
    elif level not in (0, 1):
        return None
    at = observation['sample_at']
    return at if prev['since'] < at <= now and now - at <= 120 else None


def _plan(alerts: list[dict], state: dict, now: float, *, repeat_sec: int, delivery=None, slo_repeat_sec: int = 86400, native_active=None, reading=None, storage=None):
    """Plan channel-bound messages; retain open episodes until recovery is observed."""
    messages, current = [], {}
    context = context_text(delivery, now)
    facts = delivery_facts(delivery, now)
    def enqueue(k, channel, content):
        messages.append({'key':k,'channel':channel,'content':content+('\n'+context if k.startswith(('Twitch','Relay','YouTube','StreamV4Twitch')) else '')})
    for alert in alerts:
        name = (alert.get('labels') or {}).get('alertname')
        if name in CRA_OWNED and (alert.get('labels') or {}).get('notification_owner') == 'cra_monitoring':
            continue
        if not name or name=='StreamV3NotifyActiveIncident' or alert.get('state') != 'firing':
            continue
        # Legacy warnings, gaps and unknown rules from this component never escalate.
        labels = alert.get('labels') or {}
        if (name == 'StreamV3DellStorageObservationUnavailable'
                or labels.get('component') == 'dell-storage' and name not in STORAGE_ALERTS
                or name in STORAGE_ALERTS and labels.get('severity') != 'critical'):
            continue
        k = key(alert)
        try:
            since = datetime.fromisoformat(str(alert.get('activeAt')).replace('Z', '+00:00')).timestamp()
        except ValueError:
            since = now
        if since>now:since=now
        prev = state.get(k)
        if name in NATIVE_OWNERS and native_active is not None and any(
            any(ident.startswith(prefix) for prefix in NATIVE_OWNERS[name])
            and (row.get('slack_first_notified_ts') or row.get('discord_first_notified_ts'))
            for ident,row in native_active.items()):
            if prev:current[k]=prev
            continue
        if name=='StreamV3SubsystemsUnhealthy' and now-since<300:continue
        if name in {'StreamV3YouTubeWatchdogUnhealthy','StreamV3HealthPassMissingOrFalse'} and now-since<600:continue
        title,meaning=alert_copy(name,labels) if name in ALERTS else ('Monitoring alert: '+name,'Prometheus detected a sustained abnormal condition.')
        if name in STORAGE_ALERTS:
            title, meaning = storage_notice(name, storage)
        mono_origin = reading.mono if reading is not None else None
        if reading is not None and prev and prev.get('notification_boot') == reading.boot:
            mono_origin = prev.get('notification_since_mono', reading.mono)
        elapsed=(reading.mono-mono_origin) if reading is not None else now-(prev['since'] if prev else since)
        priority=(labels.get('severity')=='critical' or name in IMMEDIATE_SLACK
                  or name in DELAYED_SLACK and elapsed>=DELAYED_SLACK[name]
                  or name!='StreamV4TwitchSloBreached' and elapsed>=7200)
        channel='slack' if priority else 'discord'
        if name in DISCORD_ONLY:channel='discord'
        icon = '🔴' if labels.get('severity') == 'critical' else '🟠' if labels.get('severity', 'warning') == 'warning' else 'ℹ️'
        detail = f"（{labels['sli']}）" if labels.get('sli') else ''
        historical_slo = name == 'StreamV4TwitchSloBreached'
        # Compare semantic states, not changing counters, timestamps or SLI values.
        status = {'severity':labels.get('severity','warning')} if historical_slo or name in STORAGE_ALERTS else None
        # Older state files acquire a baseline without replaying an acknowledged alert.
        changed = prev is not None and status is not None and {k:v for k,v in prev.get('notification_status',status).items() if k=='severity'} != status
        reminder_sec = slo_repeat_sec if historical_slo else min(repeat_sec,1800) if channel=='slack' else repeat_sec
        if prev is None or (channel == 'slack' and prev.get('preferred_channel',prev.get('channel','discord')) != 'slack'):
            enqueue(k, channel, f'{icon} {title}{detail}\n{meaning}\nStarted: {jst(since)}')
            current[k] = {'since': prev['since'] if prev else since, 'last_sent': now, 'name': name, 'title': title, 'channel':channel}
        elif name not in STORAGE_ALERTS and (changed or ((reading.mono-prev.get('notification_last_sent_mono',reading.mono))
                        if reading is not None and prev.get('notification_boot')==reading.boot else
                        0 if reading is not None else now-prev['last_sent']) >= reminder_sec):
            prefix = 'State changed' if changed else 'Still firing'
            enqueue(k, channel, f'{icon} {prefix}: {title}{detail}\n{meaning}\nElapsed: {duration(now - prev["since"])}')
            current[k] = {**prev, 'last_sent': now, 'title': title, 'channel':channel}
        else:
            current[k] = {**prev, 'title': title}
        current[k]['preferred_channel']=channel
        if reading is not None:
            last_mono = prev.get('notification_last_sent_mono',reading.mono) if prev and prev.get('notification_boot')==reading.boot else reading.mono
            if any(m['key']==k for m in messages):
                last_mono=reading.mono
            current[k].update(notification_boot=reading.boot,notification_since_mono=mono_origin,
                              notification_last_sent_mono=last_mono)
        current[k].pop('recovery_candidate_at', None)
        current[k].pop('storage_recovery_state', None)
        if status is not None:
            current[k]['notification_status'] = status
    for k, prev in state.items():
        if k not in current:
            name = prev.get('name')
            if name == 'StreamV3DellStorageObservationUnavailable' or (
                    name in STORAGE_ALERTS and (prev.get('notification_status') or {}).get('severity') != 'critical'):
                continue
            if name in STORAGE_ALERTS:
                at = storage_restored(name, prev, storage, now)
                candidate = prev.get('recovery_candidate_at')
                ready = storage['backup_state'] if storage and name == 'StreamV3DellBackupNotReady' else None
                if (at is None or candidate is None or not 20 <= at - candidate <= 120
                        or ready != prev.get('storage_recovery_state')):
                    current[k] = {**prev, 'recovery_candidate_at': at, 'storage_recovery_state': ready}
                    continue
                summary = ('The start request ended. Backup startup is unconfirmed.'
                           if ready == 0 else STORAGE_RESOLVED[name])
                enqueue(k, prev.get('channel', 'discord'),
                        f'✅ Resolved after two distinct samples. {summary}\nVerify media reception separately.')
                continue
            if name=='StreamV4TwitchSloBreached':
                candidate=prev.get('recovery_candidate_at')
                if candidate is None or now-candidate<300:
                    current[k]={**prev,'recovery_candidate_at':now if candidate is None else candidate}
                    continue
            if name=='YouTubeRelayNotProgressing':
                try:
                    good=(delivery['source_fresh'] is True and 0<=now-datetime.fromisoformat(delivery['observed_at']).timestamp()<=180
                          and delivery['relay']['status']=='RUNNING' and delivery['input']['status']=='FLOWING'
                          and delivery['destinations']['youtube']['status']=='FLOWING')
                except (KeyError,TypeError,ValueError):good=False
                observed=datetime.fromisoformat(delivery['observed_at']).timestamp() if good else None
                candidate=prev.get('recovery_candidate_at')
                if not good or candidate is None or observed-candidate<45:
                    current[k]={**prev,'recovery_candidate_at':observed if candidate is None or not good else candidate}
                    continue
            if name in {'RelayObserverUnavailable','RelayObservationUnavailable','RelayMemoryPressure','RelayDiskSpaceLow'} and (not facts or not facts['oci_observed']):
                current[k]=prev;continue
            if name in PATH_ALERTS:
                # A disappearing Prometheus series or planned renewal is not recovery.
                if not facts or not facts['recovery_confirmed']:
                    current[k] = {kk:vv for kk,vv in prev.items() if kk != 'recovery_candidate_at'}
                    continue
                observed = datetime.fromisoformat(delivery['observed_at']).timestamp()
                candidate = prev.get('recovery_candidate_at')
                if candidate is None or observed-candidate < 45:
                    current[k] = {**prev, 'recovery_candidate_at':observed if candidate is None else candidate}
                    continue
            elif name == 'TwitchObservationUnavailable' and (not facts or not facts['api_observed']):
                current[k] = prev
                continue
            elif name == 'TwitchDeliveryObservationUnavailable' and (not facts or not facts['oci_observed'] or facts['state'] == 'PATH_UNCONFIRMED'):
                current[k] = prev
                continue
            title = prev.get('title')
            if not title:
                labels = dict(part.split('=', 1) for part in k.partition('[')[2].rstrip(']').split(',') if '=' in part)
                title = alert_copy(prev['name'], labels)[0] if prev.get('name') in ALERTS else k
            enqueue(k, prev.get('channel', 'discord'), f'✅ Resolved: {title}\nDuration: {duration(now - prev["since"])}')
    return messages, current


def plan(alerts, state, now, *, repeat_sec, delivery=None, slo_repeat_sec=86400,
         native_active=None, observation_evidence=None, reading=None, storage=None):
    if observation_evidence is None:
        return _plan(alerts, state, now, repeat_sec=repeat_sec, delivery=delivery,
                     slo_repeat_sec=slo_repeat_sec, native_active=native_active, storage=storage)
    reading = notification_observation.timing.capture() if reading is None else reading
    if hasattr(observation_evidence, 'at'):
        observation_evidence=observation_evidence.at(reading)
    allowed, previous, held = notification_observation.gate(alerts, state, now=reading,
        evidence=observation_evidence, alert_key=key)
    messages, current = _plan(allowed, previous, now, repeat_sec=repeat_sec, delivery=delivery,
                            slo_repeat_sec=slo_repeat_sec, native_active=native_active, reading=reading, storage=storage)
    current = notification_observation.decorate(current, held, observation_evidence, now=reading)
    for notice in notification_observation.loss_messages(current, state, now=reading):
        existing = next((m for m in messages if m['key'] == notice['key']), None)
        if existing is not None:
            existing['content'] += '\n' + notice['content']
        else:
            messages.append(notice)
    return messages, current


def decide(alerts, state, now, *, repeat_sec, delivery=None, slo_repeat_sec=86400):
    messages, current = plan(alerts, state, now, repeat_sec=repeat_sec, delivery=delivery, slo_repeat_sec=slo_repeat_sec)
    return [m['content'] for m in messages], current


def fetch_alerts() -> list[dict]:
    with urllib.request.urlopen(PROMETHEUS, timeout=5) as response:
        return json.load(response)['data']['alerts']


def fetch_storage(now):
    """Read recent recording rules. A missing alert alone cannot prove recovery."""
    from math import isfinite
    from urllib.parse import urlencode
    query = '{__name__=~"stream_v3:dell_storage_.*"}'
    url = PROMETHEUS.removesuffix('/alerts') + '/query?' + urlencode({'query': query})
    try:
        with urllib.request.urlopen(url, timeout=2) as response:
            raw = response.read(16385)
        if len(raw) > 16384:
            return None
        doc = json.loads(raw)
        if doc['status'] != 'success' or doc['data']['resultType'] != 'vector':
            return None
        values = {}
        for row in doc['data']['result']:
            name = row['metric']['__name__'].removeprefix('stream_v3:dell_storage_')
            if name in values:
                return None
            values[name] = float(row['value'][1])
        if (not all(isfinite(v) for v in values.values()) or not 0 <= now - values['sample_at'] <= 120
                or not 0 <= values['free_inode_ratio'] <= 1 or 'headroom_bytes' not in values
                or values['backup_state'] not in (0, 1, 2, 3)
                or any(values[k] not in (0, 1, 2) for k in ('pressure_level', 'images_level'))):
            return None
        return values
    except (OSError, ValueError, KeyError, IndexError, TypeError, AttributeError, OverflowError, HTTPException):
        return None


def fetch_delivery():
    try:
        with urllib.request.urlopen(DELIVERY, timeout=3) as response:
            raw = response.read(16385)
        return json.loads(raw) if len(raw) <= 16384 else None
    except (OSError, ValueError): return None


def send(webhook: str, content: str, username: str, channel: str = 'discord') -> bool:
    body = json.dumps({'text':content} if channel == 'slack' else {'content': content, 'username': username}, ensure_ascii=False).encode()
    req = urllib.request.Request(webhook, data=body, method='POST',
                                 headers={'Content-Type': 'application/json', 'User-Agent': 'stream-v4-twitch-alert-notify/1.0'})
    try:
        with urllib.request.urlopen(req, timeout=10) as response:
            return 200 <= response.status < 300
    except Exception:
        return False


def deliver_plan(messages, next_state, previous, sender):
    """Commit each alert's state only after its own channel acknowledges delivery."""
    result = dict(next_state)
    for message in messages:
        if not sender(message):
            k = message['key']
            if k in previous: result[k] = previous[k]
            else: result.pop(k, None)
        elif message['key'] in result:
            row=result[message['key']]
            row['preferred_channel']=message['channel']
            row['channel']=message.get('delivered_channel',message['channel'])
    return result


def send_with_fallback(message,webhooks,username,*,sender=send,audit=None):
    channel=message['channel']
    ok=bool(webhooks.get(channel)) and sender(webhooks[channel],message['content'],username,channel)
    actual=channel
    if not ok and channel=='slack':
        if audit:audit('slack_delivery_failed',alert_key=message['key'])
        actual='discord'
        ok=bool(webhooks.get('discord')) and sender(webhooks['discord'],'[Slack send failed; falling back to Discord]\n'+message['content'],username,'discord')
    if ok:message['delivered_channel']=actual
    if audit:audit('delivery',alert_key=message['key'],channel=actual,delivered=bool(ok))
    return bool(ok)


def health_watchdog_alerts(now, *, startup_at=None, previous_open=False):
    try:
        data=read_heartbeat(Path('/run/stream-notification-sources/health-heartbeat.json'),'notification_health') or {}
        age=now-datetime.fromisoformat(data['checked_at_utc']).timestamp()
        good=0<=age<=180
    except (OSError,ValueError,KeyError,TypeError):good=False
    if not good and startup_at is not None and now-startup_at<180 and not previous_open:return []
    return [] if good else [{'labels':{'alertname':'NotificationHealthWatchdogUnavailable','severity':'critical'},
                              'state':'firing','activeAt':datetime.fromtimestamp(now,timezone.utc).isoformat()}]


def fetch_native_active():
    try:
        path=Path('/run/stream-notification-sources/arena/stream_notify_state.json')
        data=json.loads(path.read_text())
        stamp=datetime.fromisoformat(data['updated_ts_utc'].replace('Z','+00:00')).timestamp()
        return data['active'] if 0<=time.time()-stamp<=180 else None
    except (OSError,ValueError,KeyError,TypeError):return None


def log(event: str, **fields):
    print(json.dumps({'at': datetime.now(timezone.utc).isoformat(), 'event': event, **fields}, ensure_ascii=False), flush=True)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument('--state', type=Path, required=True)
    parser.add_argument('--interval-sec', type=int, default=30)
    parser.add_argument('--repeat-sec', type=int, default=3600)
    parser.add_argument('--slo-repeat-sec', type=int, default=86400,
                        help='Repeat historical SLO warnings after this many seconds; current-failure alerts use --repeat-sec.')
    parser.add_argument('--observation-root', type=Path,
        default=Path(os.environ.get('STREAM_RUNTIME_STATE_DIR', '/run/stream-notification-sources/arena')))
    args = parser.parse_args()
    webhooks = {'discord':os.environ.get('STREAM_NOTIFY_DISCORD_WEBHOOK_URL', '').strip(),
                'slack':os.environ.get('STREAM_NOTIFY_SLACK_WEBHOOK_URL', '').strip()}
    if os.environ.get('STREAM_NOTIFY_SLACK_ENABLED','1').lower() in {'0','false','no'}:webhooks['slack']=''
    username = os.environ.get('STREAM_NOTIFY_USERNAME', '').strip() or 'ADS-B Stream Watchdog'
    state = json.loads(args.state.read_text()) if args.state.exists() else {}
    log('started', routes_configured={k:bool(v) for k,v in webhooks.items()}, tracked=len(state),
        repeat_sec=args.repeat_sec, slo_repeat_sec=args.slo_repeat_sec)
    startup_at=time.time()
    while True:
        now=time.time()
        try:
            alerts=fetch_alerts();prom_ok=True
        except Exception as error:
            log('prometheus_unavailable',error=type(error).__name__)
            alerts=[];prom_ok=False
        health=health_watchdog_alerts(now,startup_at=startup_at,previous_open=any(row.get('name')=='NotificationHealthWatchdogUnavailable' for row in state.values()))
        if prom_ok:
            reading = notification_observation.timing.capture()
            names = {(a.get('labels') or {}).get('alertname') for a in alerts}
            names.update(row.get('name') for row in state.values())
            observations = notification_observation.read(args.observation_root, names, now=reading)
            delivery=fetch_delivery()
            native_active=fetch_native_active()
            storage = fetch_storage(now) if names & STORAGE_ALERTS.keys() else None
            reading = notification_observation.timing.capture()
            now=reading.wall
            messages,next_state=plan(alerts+health,state,now,repeat_sec=args.repeat_sec,
                slo_repeat_sec=args.slo_repeat_sec,delivery=delivery,native_active=native_active,
                observation_evidence=observations, reading=reading, storage=storage)
        else:
            own={k:v for k,v in state.items() if v.get('name')=='NotificationHealthWatchdogUnavailable'}
            messages,next_health=plan(health,own,now,repeat_sec=1800)
            next_state={**{k:v for k,v in state.items() if k not in own},**next_health}
        def sender(message):
            def audit(event,**fields):
                record={'at':datetime.now(timezone.utc).isoformat(),'event':event,**fields}
                with args.state.with_name('delivery-events.jsonl').open('a') as f:f.write(json.dumps(record)+'\n')
                log(event,**fields)
            return send_with_fallback(message,webhooks,username,audit=audit)
        state = deliver_plan(messages, next_state, state, sender)
        tmp = args.state.with_suffix('.tmp'); tmp.write_text(json.dumps(state)); os.replace(tmp, args.state)
        heartbeat=Path('/run/stream-twitch-notification-health/status.json')
        value={'checked_at_utc':datetime.now(timezone.utc).isoformat(),'prometheus_available':prom_ok}
        temporary=heartbeat.with_suffix('.tmp');temporary.write_text(json.dumps(value));temporary.chmod(0o644);os.replace(temporary,heartbeat)
        write_heartbeat(args.state.with_name('heartbeat.json'),'twitch_alert_notify',value)
        time.sleep(args.interval_sec)


if __name__ == '__main__':
    raise SystemExit(main())
