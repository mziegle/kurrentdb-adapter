#!/usr/bin/env python3
"""One-shot, namespace-scoped MongoDB lab primary stepdown with local evidence."""
import argparse
import datetime
import json
import os
import re
import subprocess
import sys
import time


def now():
    return datetime.datetime.now(datetime.timezone.utc).isoformat()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--context', required=True, help='Explicit Kubernetes context')
    parser.add_argument('--run-id', required=True)
    parser.add_argument('--evidence', required=True, help='New local JSON file; never overwritten')
    parser.add_argument('--stepdown-seconds', type=int, default=60)
    parser.add_argument('--wait-seconds', type=int, default=120)
    parser.add_argument('--poll-seconds', type=float, default=2)
    args = parser.parse_args()
    if not re.fullmatch(r'r-[a-f0-9]{16}', args.run_id):
        parser.error('run ID must match r- followed by 16 lowercase hex digits')
    if not args.context or args.stepdown_seconds < 10 or args.stepdown_seconds > 300 or args.wait_seconds < 1 or args.poll_seconds <= 0:
        parser.error('invalid context or timing')
    ns = 'kcli-' + args.run_id
    evidence = {'context': args.context, 'namespace': ns, 'run_id': args.run_id,
                'started_at': now(), 'outcome': 'error', 'events': []}
    # Reserve the evidence file before any Kubernetes command; never clobber prior evidence.
    with open(args.evidence, 'x', encoding='utf8') as output:
        def save():
            output.seek(0)
            json.dump(evidence, output, indent=2)
            output.write('\n')
            output.truncate()
            output.flush()
            os.fsync(output.fileno())

        def kubectl(*arguments, timeout=30):
            return subprocess.run(['kubectl', '--context', args.context, *arguments],
                                  capture_output=True, text=True, timeout=timeout, check=True).stdout

        def get(*arguments):
            return json.loads(kubectl(*arguments, '-o', 'json'))

        def namespace():
            obj = get('get', 'namespace', ns)
            meta = obj['metadata']
            if meta['name'] != ns or meta.get('labels', {}).get('lab.kurrentdb/run') != args.run_id:
                raise RuntimeError('namespace ownership mismatch')
            return meta['uid']

        def active_clients():
            jobs = get('-n', ns, 'get', 'jobs', '-l', 'lab.kurrentdb/run='+args.run_id)['items']
            active = sorted(j['metadata']['name'] for j in jobs if j['metadata']['name'].startswith('client-') and j.get('metadata', {}).get('labels', {}).get('lab.kurrentdb/run') == args.run_id and j.get('status', {}).get('active', 0) > 0)
            if not active:
                raise RuntimeError('no active run-labelled client jobs')
            return active

        def pods():
            sts = get('-n', ns, 'get', 'statefulset', 'mongodb-cluster')
            if sts['spec']['replicas'] != 3:
                raise RuntimeError('expected three MongoDB replicas')
            items = get('-n', ns, 'get', 'pods', '-l', 'app.kubernetes.io/instance=adapter,app.kubernetes.io/name=mongodb-cluster')['items']
            result = {}
            for pod in items:
                meta = pod['metadata']
                if pod.get('status', {}).get('phase') != 'Running' or not any(ref.get('controller') and ref.get('uid') == sts['metadata']['uid'] for ref in meta.get('ownerReferences', [])):
                    raise RuntimeError('unexpected MongoDB pod owner or state')
                result[meta['name']] = meta['uid']
            if set(result) != {f'mongodb-cluster-{i}' for i in range(3)}:
                raise RuntimeError('unexpected MongoDB pods')
            return result

        def status(pod, timeout=30):
            raw = kubectl('-n', ns, 'exec', pod, '-c', 'mongodb', '--', 'mongosh', '--quiet', '--eval', 'JSON.stringify(rs.status())', timeout=timeout)
            data = json.loads(raw)
            members = data['members']
            expected = {f'mongodb-cluster-{i}.mongodb:27017' for i in range(3)}
            if data.get('set') != 'rs0' or {m['name'] for m in members} != expected or len(members) != 3:
                raise RuntimeError('unexpected replica set membership')
            return members

        def primary(members):
            names = [m['name'].split('.')[0] for m in members if m.get('stateStr') == 'PRIMARY' and m.get('health') == 1]
            return names[0] if len(names) == 1 else None

        try:
            save()
            uid = namespace()
            evidence['namespace_uid'] = uid
            before_pods = pods()
            evidence['pod_uids'] = before_pods
            evidence['active_clients_before'] = active_clients()
            members = status('mongodb-cluster-0')
            evidence['members_before'] = members
            old = primary(members)
            if not old or any(m.get('health') != 1 or m.get('stateStr') not in ('PRIMARY', 'SECONDARY') for m in members):
                raise RuntimeError('replica set is not healthy with one primary')
            evidence['old_primary'] = old
            # Recheck ownership and live load immediately before the single mutation.
            if namespace() != uid or pods() != before_pods or primary(status(old)) != old:
                raise RuntimeError('namespace, pod identity or primary changed during preflight')
            evidence['active_clients_at_request'] = active_clients()
            evidence['request_at'] = now()
            evidence['outcome'] = 'request_started_unknown'
            save()
            command = 'JSON.stringify(db.adminCommand({replSetStepDown:%d,secondaryCatchUpPeriodSecs:10}))' % args.stepdown_seconds
            try:
                response = kubectl('-n', ns, 'exec', old, '-c', 'mongodb', '--', 'mongosh', '--quiet', '--eval', command)
                evidence['response'] = response.strip()
                if json.loads(response).get('ok') != 1:
                    raise RuntimeError('stepdown response was not ok')
                evidence['response_at'] = now()
            except Exception as exc:
                evidence['request_error'] = str(exc)
                raise RuntimeError('stepdown outcome unknown; do not retry automatically') from exc
            save()
            deadline = time.monotonic() + args.wait_seconds
            while time.monotonic() < deadline:
                if namespace() != uid or pods() != before_pods:
                    raise RuntimeError('namespace or MongoDB pod identity changed after request')
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                try:
                    members = status('mongodb-cluster-0', timeout=min(30, remaining))
                except (subprocess.CalledProcessError, subprocess.TimeoutExpired) as exc:
                    evidence['events'].append({'at': now(), 'status_error': str(exc)})
                    time.sleep(max(0, min(args.poll_seconds, deadline - time.monotonic())))
                    continue
                new = primary(members)
                evidence['events'].append({'at': now(), 'primary': new})
                if new and new != old:
                    evidence['new_primary'] = new
                    evidence['members_after'] = members
                    evidence['observed_at'] = now()
                    evidence['active_clients_after'] = active_clients()
                    evidence['outcome'] = 'confirmed'
                    break
                time.sleep(max(0, min(args.poll_seconds, deadline - time.monotonic())))
            if evidence['outcome'] != 'confirmed':
                raise RuntimeError('new primary not observed before deadline')
        except Exception as exc:
            evidence['error'] = str(exc)
        finally:
            evidence['finished_at'] = now()
            save()
    if evidence['outcome'] != 'confirmed':
        print(evidence.get('error', 'stepdown not confirmed'), file=sys.stderr)
        return 1
    print(json.dumps({'outcome': evidence['outcome'], 'old_primary': evidence['old_primary'], 'new_primary': evidence['new_primary'], 'evidence': args.evidence}))
    return 0


if __name__ == '__main__':
    sys.exit(main())
