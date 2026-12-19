"""Offline protocol experiment: real debug plugin, synthetic CPR. No live accounts.
Run after cargo build --offline --locked --manifest-path backend/Cargo.toml.
Use --expect-fixed to verify the plugin and its post-queue shift-change guard.
"""
import argparse
import json
import time
from urllib.parse import parse_qs, urlsplit

from protocol_smoke import Integration, SimulatedFault, raw


def install_fixture(h, duty, listing=None):
    original = h.callback
    calls = []

    def callback(method, params, body):
        if method == 'host.model.execute_stream':
            calls.append(params['account_id'])
            if duty == 'onDuty':
                return original(method, params, body)
            raise SimulatedFault('no available provider', code='capacity',
                                 send_state='not_sent', details={'kind': 'no_available_provider'})
        if method == 'host.http.dispatch':
            uri = urlsplit(params['uri'])
            if uri.path == '/api/admin/accounts/quota':
                aid = parse_qs(uri.query)['accountId'][0]
                data = {'account': {'id': aid, 'enabled': True, 'provider': 'openai',
                                    'scheduleDuty': duty, 'status': 'normal'}}
                handle = h.stream(raw({'code': 200, 'data': data}))
                return {'status': 200, 'version': 'HTTP/1.1', 'headers': [],
                        'body': {'kind': 'handle', 'handle': handle},
                        'response': None, 'session': False}, b''
            if uri.path == '/api/admin/accounts':
                result, payload = original(method, params, body)
                handle = result['body']['handle']
                doc = json.loads(b''.join(h.streams[handle]))
                for item in doc['data']['items']:
                    item['scheduleDuty'] = listing or duty
                h.streams[handle] = [raw(doc)]
                return result, payload
        return original(method, params, body)

    h.callback = callback
    return calls


def replay(scenario, duty, size):
    case = Integration()
    try:
        case.setUp()
        recovery = scenario.startswith('recovery')
        if recovery:
            case.confirmed_config(protection={'enabled': True, 'intervalMinutes': 37, 'requireRecovery': scenario == 'recovery_strict'}, failureRetries=3)
            case.submit()
            case.host.tick()
            before = case.lease()
            if scenario == 'recovery_strict':
                before.update(pausedUntil=2,maxPausedUntil=3)
                case.restart_lease(nextCheckAt=1,pausedUntil=2,maxPausedUntil=3)
            else:
                case.restart_lease(nextCheckAt=1)
        else:
            case.arm_due_schedule(failureRetries=3, fastMode=False,
                                  requestRejectedAction='disable' if scenario == 'disable' else 'continue')
            if size > 1:
                ids = case.pool(size)
                state = case.host.state
                case.host.close()
                state[('control', 'main')]['value']['config']['schedule']['accountIds'] = ids
                case.host = type(case.host)(state=state)
                case.addCleanup(case.host.close)
                case.pool(size)
        h = case.host
        calls = install_fixture(h, duty, 'onDuty' if scenario == 'recovery_race' else duty)
        start = time.time_ns() // 1_000_000
        h.tick(5)
        result = dict(scenario=scenario, duty=duty, input=size, accounts_called=len(set(calls)),
                      model_calls=len(calls), disable_calls=h.disable_calls, group_moves=h.move_calls)
        if scenario == 'disable':
            jobs = h.request('api/jobs')['jobs']
            if jobs:
                report = h.request('api/report?id=' + jobs[0]['id'])
                if report.get('attempts'):
                    result['kind'] = report['attempts'][0]['diagnostics']['kind']
        if recovery:
            after = case.lease()
            due_from = after['nextCheckAt'] - 37 * 60_000
            result['normal_interval'] = start <= due_from <= time.time_ns() // 1_000_000
            result.update(check_delta=after['recheckCount'] - before['recheckCount'],
                          generation_changed=after['lastJobId'] != before['lastJobId'],
                          expiry_changed=after['pausedUntil'] != before['pausedUntil'],
                          deferred=after['nextCheckAt'] > 1)
        else:
            result.update(schedule_advanced=h.request('api/jobs')['nextDue'] > 1)
        return result
    finally:
        case.doCleanups()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--expect-fixed', action='store_true')
    args = parser.parse_args()
    failed = False
    for scenario, duty, size in [('schedule', 'offDuty', 130), ('disable', 'offDuty', 1),
                                 ('schedule', 'quotaReached', 1), ('recovery', 'offDuty', 1),
                                 ('recovery_strict', 'offDuty', 1), ('recovery_race', 'offDuty', 1), ('schedule', 'onDuty', 1)]:
        row = replay(scenario, duty, size)
        print(json.dumps(row, sort_keys=True), flush=True)
        if duty == 'onDuty':
            if row['accounts_called'] != size or not row['schedule_advanced']:
                raise SystemExit('Positive control failed: on-duty account was not dispatched.')
            continue
        failed |= row['model_calls'] != (1 if scenario == 'recovery_race' else 0)
        failed |= not row.get('normal_interval', True)
        failed |= any(row.get(k) for k in ('disable_calls', 'group_moves', 'check_delta',
                                           'generation_changed', 'expiry_changed'))
        failed |= not row.get('schedule_advanced', row.get('deferred'))
    if args.expect_fixed and failed:
        raise SystemExit('Not fixed: a blocked job caused side effects or did not advance.')


if __name__ == '__main__':
    main()
