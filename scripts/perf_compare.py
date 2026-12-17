"""Compare two packaged Linux binaries with the same in-memory CPR fixture."""
import copy
import json
import statistics
import sys
import tarfile
import tempfile
import time
from pathlib import Path
from protocol_smoke import Host, Integration, raw


def elapsed(start):
    return round((time.monotonic() - start) * 1000, 2)


def configured(binary, protect=False):
    case = Integration()
    case.host = Host(binary=binary)
    case.config(triggerErrorCodes=['server_is_overloaded'] if not protect else [], autoCheckUpdates=False,
                lowConfidencePercent=0, degradedPercent=0 if protect else 100,
                degradedModels=[m['id'] for m in json.loads(case.host.bank)['models']],
                failureRetries=0, protection={'enabled':protect})
    return case


def measure(binary, initial):
    output = {}
    case = configured(binary)
    h = case.host
    try:
        ids = case.pool(2000)
        start = time.monotonic()
        offset = 0
        accounts = []
        while offset is not None:
            data = h.request('api/accounts?offset=' + str(offset))
            accounts.extend(row['id'] for row in data['accounts'])
            offset = data['nextOffset']
        assert accounts == ids
        output.update(listPages=len(h.account_pages), listMs=elapsed(start))
        ids = case.pool(1000)
        h.account_pages.clear()
        for account in ids[:25]:
            case.error_log('request-log-' + account, account=account)
        h.fail_model = True
        original = h.callback
        def callback(method, params, body):
            if method == 'host.model.execute_stream' and 'firstMs' not in output:
                output.update(firstMs=elapsed(start), logPages=len(h.account_pages))
            return original(method, params, body)
        h.callback = callback
        start = time.monotonic()
        h.tick(budget_ms=90000)
        assert len(h.executions) == 25
        h.writes.clear()
        start = time.monotonic()
        h.request('api/submit', dict(requestId='bench',accountIds=ids[25:225]))
        output.update(controlWrites=h.writes.count(('control','main')), submitMs=elapsed(start))
    finally:
        h.close()
    # Build the index in a first process. Use the same history on both starts.
    state = copy.deepcopy(initial)
    for phase in ('firstLoad','restart'):
        h = Host(binary=binary,state=state)
        try:
            start = time.monotonic()
            assert len(h.request('api/bootstrap')['jobs']) == 1200
            output[phase] = dict(ms=elapsed(start),reads=len(h.reads),jobs=sum(ns=='jobs' for ns,_ in h.reads))
            if phase == 'restart':
                h.request('api/progress')
                h.writes.clear()
                rev = h.request('api/progress')['revision']
                h.tick()
                poll = h.request('api/progress?delta=1&since=' + rev)
                output.update(idleWrites=len(h.writes), idleChanged=poll['changed'], idleBytes=len(raw(poll)))
                case.host=h
                ids=['acct-test']+[f'acct-{i}' for i in range(499)]
                times=[]
                for _ in range(55):
                    start=time.monotonic()
                    assert case.schedule_decision(ids)['decision']=='delegate_filtered'
                    times.append(elapsed(start))
                output['schedulerMedianMs']=statistics.median(times[5:])
        finally:
            h.close()
    return output


def main():
    with tempfile.TemporaryDirectory() as tmp:
        binaries=[]
        for i,package in enumerate(sys.argv[1:]):
            root=Path(tmp)/str(i)
            with tarfile.open(package) as archive:
                archive.extractall(root,filter='data')
            binaries.append(root/'bin/modeltrace-health')
        old,new=binaries
        case=configured(old,True)
        try:
            job=case.submit()
            case.host.tick()
            lease=case.lease()
            assert lease['lastJobId']==job and lease['nextCheckAt']<lease['pausedUntil']
            state=copy.deepcopy(case.host.state)
        finally:
            case.host.close()
        case.host=Host(binary=new,state=copy.deepcopy(state))
        try:
            case.host.request('api/bootstrap')
            assert case.lease()==lease
            assert case.schedule_decision()['exclude_account_ids']==['acct-test']
            assert not case.host.executions
            print('active lease, deadline, events, generation, next recovery and scheduler retained')
        finally:
            case.host.close()
        # Each account gets a single historical record inside the original 12 MiB limit.
        template=state['jobs',job]
        for i in range(1199):
            row=copy.deepcopy(template)
            key='bench-'+str(i)
            row['value'].update(id=key,accountId='historical-'+str(i),accountName='User '+str(i))
            row['value']['rounds']=[]
            state['jobs',key]=row
            state['control','main']['value']['jobIds'].append(key)
        for name,binary in zip(('v2.1.26','v2.1.27'),binaries):
            print(name,json.dumps(measure(binary,state),indent=2))


if __name__=='__main__':
    main()
