"""Exercise the real plugin process against a deterministic mock RS host. No live accounts."""
from __future__ import annotations
import argparse
import base64
import copy
import hashlib
import json
import os
from pathlib import Path
import select
import struct
import subprocess
import sys
import time
import threading
import unittest
from urllib.parse import parse_qsl, urlencode

ROOT=Path(__file__).resolve().parents[1]
BINARY=ROOT/"backend/target/debug/modeltrace-health"
LMFPD=ROOT/"vendor/lmfpd/data"
def raw(v): return json.dumps(v,ensure_ascii=False,separators=(",",":"),allow_nan=False).encode()

def model_events(*values, end=False, wire_kind='json', parsed=True):
    events=[]
    for value in values:
        message=raw(value) if wire_kind=='web_socket' else b''
        payload={'kind':wire_kind,'event':None,'data':value if parsed else None}
        if wire_kind=='web_socket':payload['message']=[]
        event=raw({'wire':{'protocol':'openai','payload':payload}})
        events.append(b'GPE2'+struct.pack('>III',len(event),len(message),0)+event+message)
    return {'events':len(events),'end':end},b'HME1'+struct.pack('>I',len(events))+b''.join(struct.pack('>I',len(e)) for e in events)+b''.join(events)

def split_detector(data):
    n=struct.unpack('<I',data[:4])[0];start=(4+n+3)//4*4
    return json.loads(data[4:4+n]),data[start:]
def join_detector(header,planes):
    h=raw(header);out=struct.pack('<I',len(h))+h
    return out+b' '*((-len(out))%4)+planes
def zstd(data):
    """A valid zstd frame made of raw blocks: no system zstd tool needed, and the plugin's real decoder runs."""
    out=bytearray(b'\x28\xb5\x2f\xfd')  # magic
    out+=bytes([0xe0])  # frame header: 8-byte content size + single segment (no window byte), no checksum/dictionary
    out+=struct.pack('<Q',len(data))
    step=128*1024-1
    chunks=[data[i:i+step] for i in range(0,len(data),step)] or [b'']
    for index,chunk in enumerate(chunks):
        header=(len(chunk)<<3)|(0<<1)|(1 if index==len(chunks)-1 else 0)  # raw block, last flag
        out+=header.to_bytes(3,'little')+chunk
    return bytes(out)
def mutate_bank(host,built_at=None,rename=None):
    """Make a consistent new data version: bundle.json and the detector header must agree."""
    bundle=json.loads(host.bank);header,planes=split_detector(host.detector)
    if built_at:bundle['built_at']=built_at;header['bank_built_at']=built_at
    if rename:
        old,new=rename
        for m in bundle['models']:
            if m['id']==old:m['id']=new;m['display_name']=new
        header['model_ids']=[new if i==old else i for i in header['model_ids']]
    host.bank=raw(bundle);host.detector=join_detector(header,planes)
def model_reply(count=330):
    # Alternating low/high values: passes lm-detector's language-model sequence check.
    return ','.join(str((i*137)%177+1 if i%2==0 else 178+(i*89)%178) for i in range(count))

class Host:
    def __init__(self, binary=None, state=None, protocol_version=9):
        if binary is None:binary=BINARY
        self.protocol_version=protocol_version
        self.pause_reports=[]
        self.send_lock=threading.Lock();self.timers=[]
        self.account_pages=[];self.reads=[];self.writes=[]
        self.replies={};self.scheduling=[];self.pending_callbacks={};self.schedule_epochs={};self.suspended=set()
        self.state={} if state is None else state
        self.enabled=True;self.streams={};self.executions=[];self.closes=0;self.fail_model=False;self.fail_download=False
        self.identity="original";self.model_like=True;self.bank=(LMFPD/"bundle.json").read_bytes();self.detector=(LMFPD/"shared_detector.bin").read_bytes()
        self.disable_calls=0;self.fail_disable=False;self.sequence=1
        self.fail_put=None;self.model_read_delay=0;self.model_response_delay=0;self.callback_response_delay=0
        self.additional_accounts=[];self.error_logs=[];self.error_log_queries=[];self.fail_error_log=False
        self.groups=[{'id':'group-test','name':'测试组'},{'id':'group-degraded','name':'降智隔离组'}]
        self.memberships=['group-test'];self.move_calls=0;self.fail_move=False;self.ignore_move=False;self.updates=[]
        env=os.environ.copy()
        command=[str(binary)]
        self.process=subprocess.Popen(command,stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.PIPE,env=env)
        contributes={name:{'id':'personal.modeltrace-health.'+name,'version':version,'stages':[name]} for name,version in [('management',2),('maintenance',1)]}
        # Upgrade tests also launch legacy releases that have no scheduler.
        package_manifest=Path(binary).parent.parent/'plugin.json'
        if not package_manifest.is_file() or 'scheduler' in json.loads(package_manifest.read_text())['contributes']:
            contributes['scheduler']={'id':'personal.modeltrace-health.scheduler','version':4,'stages':['scheduling']}
        self.send({'type':'hello','handshake':{'protocol_version':protocol_version,'artifact_sha256':'a'*64,'plugin_id':'personal.modeltrace-health','instance_id':'test','generation':1,'incarnation':'test-run','contributes':contributes}}, {})
        ready,_,_=self.receive();assert ready['type']=='ready',ready
        self.call_budgets=ready.get('call_budgets',{})

    def send(self,meta,data=None,payload=b''):
        meta=copy.deepcopy(meta)
        context=b''
        if self.protocol_version >= 9:
            if meta['type']=='hello':data={**meta.pop('handshake'),'configuration':data}
            elif meta['type']=='error':data=meta.pop('error')
            elif meta['type']=='call':
                context=raw(meta.pop('context'))
                meta['context_bytes']=len(context)
        encoded=b'' if data is None else raw(data)
        if encoded:meta['data_bytes']=len(encoded)
        head=raw(meta)
        with self.send_lock:
            self.process.stdin.write(struct.pack('>IQ',len(head),len(context)+len(encoded)+len(payload))+head+context+encoded+payload);self.process.stdin.flush()

    def receive(self):
        def read(n):
            out=b''
            while len(out)<n:
                if not select.select([self.process.stdout],[],[],max(35,getattr(self,'receive_timeout',35)))[0]:raise AssertionError('Plugin RPC timed out')
                chunk=os.read(self.process.stdout.fileno(),n-len(out))
                if not chunk:raise AssertionError('Plugin stopped: '+self.process.stderr.read().decode()[:1000])
                out+=chunk
            return out
        while True:
            a,b=struct.unpack('>IQ',read(12));meta=json.loads(read(a));body=read(b);d=meta.get('data_bytes',0);r=meta.get('request_context_bytes',0)
            kind=meta['type']
            if kind in ('suspend','resume','callback_consumed'):
                assert self.protocol_version >= 7, meta
                self.scheduling.append(meta)
                if kind=='suspend':
                    identity=meta['id'];epoch=meta['epoch']
                    assert identity not in self.suspended, meta
                    assert epoch==self.schedule_epochs.get(identity,0)+1, meta
                    self.schedule_epochs[identity]=epoch;self.suspended.add(identity)
                elif kind=='resume':
                    identity=meta['id']
                    assert identity in self.suspended and meta['epoch']==self.schedule_epochs[identity], meta
                    self.suspended.remove(identity)
                    self.send({'type':'resumed','id':identity,'epoch':meta['epoch']})
                else:
                    assert self.pending_callbacks.pop(meta['id'])==meta['parent_id'], meta
                continue
            if kind=='callback' and self.protocol_version >= 7:
                assert meta['id'] not in self.pending_callbacks, meta
                self.pending_callbacks[meta['id']]=meta['parent_id']
            data=json.loads(body[r:r+d]) if d else None
            if kind=='error' and self.protocol_version >= 9:meta['error']=data
            return meta,data,body[r+d:]

    def start_call(self,method,params=None,payload=b'',stage='management',timeout_ms=30000):
        i=self.sequence;self.sequence+=2
        self.receive_timeout=timeout_ms/1000+5
        context={'call_id':i,'instance_id':'test','generation':1,'incarnation':'test-run','stage':stage,'timeout_ms':timeout_ms,'resource_stream':False,'resource_scope_id':f'scope-{i}','request_id':None,'attempt_id':None,'account_id':None,'credential_revision':None}
        if stage=='scheduling':
            context.update(timeout_ms=2000,request_id=params['request_id'],attempt_id=f"{params['request_id']}:{params['attempt_index']}")
        self.send({'type':'call','id':i,'method':method,'context':context},params or {},payload)
        return i

    def call(self,method,params=None,payload=b'',stage='management',timeout_ms=30000):
        i=self.start_call(method,params,payload,stage,timeout_ms)
        return self.finish_call(i,method)

    def finish_call(self,i,method):
        while True:
            meta,data,body=self.replies.pop(i) if i in self.replies else self.receive()
            if meta['type']=='callback':
                is_stream=meta['method']=='host.model.stream_read'
                persistent_delay=self.model_response_delay if is_stream else 0
                delay=persistent_delay or (self.model_read_delay if is_stream else 0)
                if is_stream and not persistent_delay:self.model_read_delay=0 if delay else self.model_read_delay
                try:result,out=self.callback(meta['method'],data,body)
                except SimulatedFault as e:self.send({'type':'error','id':meta['id'],'error':{'code':'rejected','message':str(e),'send_state':'not_sent',**e.fields}})
                else:
                    delay=delay or self.callback_response_delay;self.callback_response_delay=0
                    if delay:
                        timer=threading.Timer(delay,self.send,args=({'type':'result','id':meta['id']},result,out));timer.daemon=True;self.timers.append(timer);timer.start()
                    else:self.send({'type':'result','id':meta['id']},result,out)
                finally:
                    if delay and is_stream and not persistent_delay:self.model_read_delay=delay
            elif meta.get('id')==i:
                if meta['type']=='error':raise AssertionError(meta['error'])
                if method=='management.handle':
                    assert 200 <= data['status'] <= 599, data
                    assert data['content_type']=='application/json', data
                    assert len(body)<=1024*1024, f'CPR rejects management body: {len(body)} bytes > 1 MiB'
                return data,body
            elif meta['type'] in ('result','error') and meta.get('id') not in self.replies:
                # Independent account reads can finish after a concurrent tick.
                self.replies[meta['id']]=(meta,data,body)
            else:raise AssertionError(meta)

    def request(self,path,body=None,ok=True):
        path,_,query=path.partition('?');params=dict(parse_qsl(query));merged=None;previous=0
        while True:
            data,payload=self.call('management.handle',{'method':'GET' if body is None else 'POST','path':path,'query':urlencode(params),'content_type':None if body is None else 'application/json','headers':[]},b'' if body is None else raw(body),timeout_ms=self.call_budgets.get('management',30000))
            result=json.loads(payload)
            if ok:assert data['status']==200,result
            else:assert data['status']!=200,result
            page=result.get('pagination')
            if page is None:return result
            if merged is None:merged=result
            else:
                assert merged['pagination']['snapshot']==page['snapshot']
                merged[page['field']].extend(result[page['field']])
            offset=page['nextOffset']
            if offset is None:
                del merged['pagination'];return merged
            assert offset>previous
            previous=offset;params.update(pageOffset=offset,pageSnapshot=page['snapshot'])

    def tick(self,n=1,budget_ms=30000):
        # 旧回归有意保留 30 秒短预算；新预算用例使用 ready 中协商的值。
        for _ in range(n):self.call('plugin.reconcile',stage='maintenance',timeout_ms=budget_ms)

    def stream(self,body):
        s='stream-'+str(len(self.streams));self.streams[s]=[body];return s

    def callback(self,method,p,body):
        if method=='host.scheduler.publish_pauses':
            assert p=={}
            self.pause_reports.append(json.loads(body))
            return {},b'null'
        if method=='host.state.get':self.reads.append((p['namespace'],p['key']));return {'record':copy.deepcopy(self.state.get((p['namespace'],p['key'])))},b''
        if method=='host.state.put':
            key=(p['namespace'],p['key']);previous=self.state.get(key)
            self.writes.append(key)
            if self.fail_put and self.fail_put(key,p['value']):raise SimulatedFault('state unavailable')
            assert p['expected_version']==(None if previous is None else previous['version']), 'CAS mismatch'
            version=1 if previous is None else previous['version']+1
            assert len(raw(p['value']))<=262144
            self.state[key]={'value':copy.deepcopy(p['value']),'version':version,'schema_version':1};return {'version':version},b''
        if method=='host.state.delete':
            key=(p['namespace'],p['key']);assert self.state[key]['version']==p['expected_version'];del self.state[key];return {'deleted':True},b''
        if method=='host.keys.list':return {'keys':[{'id':'key-test','name':'体检计量','enabled':True}],'next_cursor':None},b''
        if method=='host.models.list':return {'models':['gpt-6.1-sol','gpt-5.6-luna']},b''
        if method=='host.auth.get_runtime':
            account_id=json.loads(body)['account_id']
            assert account_id in ['acct-test',*[a['id'] for a in self.additional_accounts]]
            return {},raw({'account_id':account_id,'provider_id':'openai','credential_revision':1,'name':'account','email':'user@example.com','upstream_user_id':'user','upstream_account_id':self.identity,'plan_type':'plus','authentication_kind':'oauth','enabled':self.enabled,'credential_state':'ready','has_refresh_token':True,'access_token_expires_at_ms':None,'next_refresh_at_ms':None})
        if method=='host.http.dispatch':
            uri=p['uri']
            if uri.startswith('/api/admin/usage/'):
                # Protocol-v4 binaries are used only by the upgrade test. The
                # current plugin must never query platform usage records.
                assert self.protocol_version == 4, 'removed usage lookup was called'
                raise SimulatedFault('usage records unavailable')
            elif uri.startswith('/api/admin/operations/errors?'):
                from urllib.parse import urlparse, parse_qs
                q=parse_qs(urlparse(uri).query);self.error_log_queries.append(q)
                if self.fail_error_log:raise SimulatedFault('error log unavailable')
                assert int(q['pageSize'][0])<=100 and 'startTime' in q, q
                page=int(q['currentPage'][0]);size=int(q['pageSize'][0])
                data={'items':self.error_logs[(page-1)*size:page*size],'currentPage':page,'pageSize':size,'total':len(self.error_logs)}
            elif '/accounts/batch-update' in uri:
                update=json.loads(body);ids=update['accountIds'];self.updates.append(update)
                assert ids and len(ids)==len(set(ids)) and set(ids)<={'acct-test',*[a['id'] for a in self.additional_accounts]}
                if 'enabled' in update:
                    assert ids==['acct-test'] and set(update)=={'accountIds','enabled'} and update['enabled'] is False
                    if self.fail_disable:raise SimulatedFault('permission denied')
                    self.enabled=False;self.disable_calls+=1
                elif 'groupIds' in update:
                    assert set(update)=={'accountIds','groupIds'}
                    assert all(any(g['id']==i for g in self.groups) for i in update['groupIds'])
                    if self.fail_move:raise SimulatedFault('permission denied')
                    self.move_calls+=1
                    if not self.ignore_move:
                        if 'acct-test' in ids:self.memberships=update['groupIds']
                        for a in self.additional_accounts:
                            if a['id'] in ids:a['groups']=[g for g in self.groups if g['id'] in update['groupIds']]
                else:raise AssertionError(update)
                data={}
            elif uri.startswith('/api/admin/account-groups/options?'):
                from urllib.parse import urlparse, parse_qs
                page=int(parse_qs(urlparse(uri).query)['page'][0]);items=self.groups[(page-1)*200:page*200]
                data={'items':items,'page':{'page':page,'totalPages':(len(self.groups)+199)//200}}
            elif uri.startswith('/api/admin/accounts/detail?'):
                from urllib.parse import urlparse, parse_qs
                account_id=parse_qs(urlparse(uri).query)['accountId'][0];assert account_id in ['acct-test',*[a['id'] for a in self.additional_accounts]]
                data={'account':{'id':account_id,'groups':[{'id':i,'name':i} for i in self.memberships]}}
            elif uri.startswith('/api/admin/accounts?'):
                data={'items':[{'id':'acct-test','name':'test-account','email':'user@example.com','provider':'openai','enabled':self.enabled,'status':'normal','planType':'plus','groups':[{'id':i,'name':i} for i in self.memberships]}],'total':1}
                data['items'].extend(self.additional_accounts);data['total']=len(data['items'])
                from urllib.parse import urlparse, parse_qs
                q=parse_qs(urlparse(uri).query);page=int(q['page'][0]);size=int(q['pageSize'][0])
                self.account_pages.append(page)
                data['items']=data['items'][(page-1)*size:page*size]
                data['page']={'page':page,'pageSize':size,'total':data.pop('total')}
            else:raise AssertionError(uri)
            return {'status':200,'version':'HTTP/1.1','headers':[],'body':{'kind':'handle','handle':self.stream(raw({'code':200,'data':data}))},'response':None,'session':False},b''
        if method=='host.http.body_read':
            chunks=self.streams[p['handle']]
            if not chunks:return {'eof':True,'trailers':None},b''
            chunk=chunks.pop(0)
            limit=p['maximum_bytes']
            if len(chunk)>limit:chunks.insert(0,chunk[limit:])
            return {'eof':False,'trailers':None},chunk[:limit]
        if method=='host.http.body_close':return {},b''
        if method=='host.model.execute_stream':
            self.executions.append((p,json.loads(body)))
            assert p['account_id'] in ['acct-test',*[a['id'] for a in self.additional_accounts]] and p['client_key_id']=='key-test'
            assert p['model']==json.loads(body)['model']
            if self.fail_model:raise SimulatedFault('401 authentication failure secret-do-not-display')
            return {'request_id':f'request-{len(self.executions)}','stream':'model-stream'},b''
        if method=='host.model.stream_read':
            if self.model_read_delay:time.sleep(self.model_read_delay)
            numbers=model_reply() if self.model_like else ','.join(str(i%355+1) for i in range(330))
            value={'type':'response.completed','response':{'output':[{'content':[{'type':'output_text','text':numbers}]}]}}
            event=raw({'wire':{'protocol':'openai','payload':{'kind':'json','event':None,'data':value}}})
            event=b'GPE2'+struct.pack('>III',len(event),0,0)+event
            return {'events':1,'end':True},b'HME1'+struct.pack('>II',1,len(event))+event
        if method=='host.model.stream_close':self.closes+=1;return {},b''
        if method=='host.http.do_stream':
            url=p['url']
            if self.protocol_version >= 9:
                for _,value in p['headers']:
                    assert isinstance(value,str)
                    base64.b64decode(value,validate=True)
            elif self.protocol_version >= 5:
                assert all(isinstance(v,list) and all(isinstance(b,int) and 0<=b<=255 for b in v) for _,v in p['headers'])
            if self.fail_download:raise SimulatedFault('network unavailable')
            assert url.startswith(('https://lm.ikale.io/data/','https://cdn.jsdmirror.com/npm/lmfpd-data@latest/')),url
            version=hashlib.sha256(self.detector).hexdigest()
            # A single zstd frame may span several 4 MiB HTTP files. The
            # reference fixture is deliberately uncompressed inside its frame.
            if getattr(self,'frame_version',None)!=version:
                frame=zstd(self.detector);size=4*1024*1024
                self.frame_parts={f'shared_detector.bin.{version[:16]}.{n//size}.zst':frame[n:n+size] for n in range(0,len(frame),size)}
                self.frame_version=version
            if url.endswith('/bundle.json'):
                bundle=json.loads(self.bank);bundle['files']={'shared_detector.bin':{'parts':list(self.frame_parts),'bytes':sum(map(len,self.frame_parts.values())),'sha256':version}}
                data=raw(bundle)
            elif '/chunks/' in url:data=self.frame_parts[url.rsplit('/',1)[-1]]
            else:raise AssertionError(url)
            response={'status':200,'headers':[],'stream':self.stream(data)}
            if self.protocol_version >= 5:response.update(http_version='HTTP/1.1',trailers=[])
            return response,b''
        if method=='host.http.stream_read':
            chunks=self.streams[p['stream']]
            if chunks:
                chunk=chunks.pop(0);limit=p['maximum_bytes'];part=chunk[:limit]
                if len(chunk)>limit:chunks.insert(0,chunk[limit:])
                return {'eof':False},part
            return {'eof':True},b''
        if method=='host.http.stream_close':return {},b''
        raise AssertionError('Unhandled host callback: '+method+' '+str(p)[:200])

    def close(self):
        for timer in self.timers:timer.cancel()
        if self.process.poll() is None:
            self.send({'type':'shutdown'})
            try:self.process.wait(timeout=5)
            except subprocess.TimeoutExpired:self.process.kill();self.process.wait()
        self.process.stdin.close();self.process.stdout.close();self.process.stderr.close()

class SimulatedFault(Exception):
    def __init__(self,message,**fields):
        super().__init__(message)
        self.fields=fields

class Integration(unittest.TestCase):
    def setUp(self):
        self.host=Host();self.addCleanup(self.host.close)
        self.host.request('api/banks/builtin',{}) # Most cases isolate probing from cold startup; tested separately below.
    def config(self,**overrides):
        # With one challenge per round lm-detector gives no confidence, so a 100% low-confidence threshold no
        # longer forces retests. Those cases now send a reply that fails the language-model sequence check,
        # which yields no ranking and the same low-confidence retest path.
        if 'lowConfidencePercent' in overrides:self.host.model_like=overrides['lowConfidencePercent']<100
        b=self.host.request('api/bootstrap');c=b['config'];c.update({'keyId':'key-test','retryDelaySeconds':0});c.update(overrides)
        self.host.request('api/config',{'config':c,'revision':b['configRevision']});return c
    def submit(self):return self.host.request('api/submit',{'accountIds':['acct-test'],'requestId':'submit-one'})['submitted'][0]
    def confirmed_config(self, **overrides):
        self.host.request('api/banks/builtin',{})
        cfg=dict(degradedModels=[m['id'] for m in json.loads(self.host.bank)['models']],lowConfidencePercent=0,degradedPercent=0)
        cfg.update(overrides);return self.config(**cfg)

    def schedule_decision(self,ids=('acct-test','other'),provider='openai'):
        candidates=[dict(account_id=i,session_bound=False,role='ordinary',available=True,weight=100,in_flight=0,maximum_concurrency=2) for i in ids]
        req=dict(request_id='fixture-1',attempt_index=1,provider=provider,model='test',candidates=candidates)
        return self.host.call('policy.schedule_account',req,stage='scheduling')[0]

    def lease(self):
        return self.host.request('api/protection')['protections'][0]

    def restart_lease(self,**updates):
        self.host.close();state=copy.deepcopy(self.host.state)
        for (ns,_),r in state.items():
            if ns=='protection' and 'acct-test' in r['value']:r['value']['acct-test'].update(updates)
        self.host=Host(state=state);self.addCleanup(self.host.close)
        self.host.request('api/bootstrap')

    def pool(self,count):
        self.host.additional_accounts=[dict(id=f'acct-{n}',name=f'Account {n}',provider='openai',enabled=True,
            status='normal',planType='plus',groups=[]) for n in range(1,count)]
        return ['acct-test',*[row['id'] for row in self.host.additional_accounts]]

    def test_perf_pagination_and_freshness(self):
        expected=self.pool(2000);got=[];offset=0
        while offset is not None:
            data=self.host.request('api/accounts?offset='+str(offset))
            got.extend(row['id'] for row in data['accounts']);offset=data['nextOffset']
        self.assertEqual(got,expected);self.assertEqual(self.host.account_pages,list(range(1,81)))
        self.host.enabled=False
        self.assertFalse(self.host.request('api/accounts')['accounts'][0]['enabled'])

    def test_perf_multi_log_keeps_metadata(self):
        self.config(lowConfidencePercent=0,degradedPercent=100, failureRetries=0)
        ids=self.pool(1000)[:25];self.host.fail_model=True
        for account in ids:self.error_log('log-'+account,account=account)
        self.host.tick(budget_ms=100000)
        self.assertEqual(self.host.account_pages,list(range(1,11)))
        rows=self.host.request('api/jobs')['jobs'];self.assertEqual(len(rows),25)
        for j in rows:
            r=self.host.request('api/report?id='+j['id'])
            self.assertEqual(r['trigger']['requestId'],'log-'+j['accountId'])
            self.assertEqual(r['source'],'error_code')

    def test_perf_batch_interrupt_and_replay(self):
        self.config();ids=self.pool(55);body=dict(requestId='batch-replay',accountIds=ids)
        self.host.writes.clear()
        self.host.fail_put=lambda k,v:k[0]=='jobs' and v['accountId']=='acct-52'
        self.host.request('api/submit',body,ok=False)
        self.assertEqual(len(self.host.state['control','main']['value']['inserting']),5)
        self.assertFalse(self.host.executions)
        self.restart_lease();self.pool(55)
        jobs=self.host.request('api/jobs')['jobs']
        self.assertEqual([j['accountId'] for j in jobs],ids[::-1]);self.assertTrue(all(j['status']=='queued' for j in jobs))
        replay=self.host.request('api/submit',body)['submitted']
        self.assertEqual(replay,[j['id'] for j in reversed(jobs)])
        self.assertFalse(self.host.executions)

    def test_perf_bootstrap_revision_skips_repeat(self):
        self.config(triggerErrorCodes=[])
        ids=self.pool(300)
        self.host.request('api/submit',dict(accountIds=ids,requestId='startup'))
        first=self.host.request('api/bootstrap?progress=1')
        self.assertEqual(len(first['jobs']),300)
        update=self.host.request('api/progress?delta=1&since='+first['revision'])
        self.assertFalse(update['changed']);self.assertIsNone(update['jobs'])

    def test_perf_delta_order_compatibility_and_batch_writes(self):
        self.config(triggerErrorCodes=[]);ids=self.pool(200)
        start=self.host.request('api/progress')['revision'];self.host.writes.clear()
        submitted=self.host.request('api/submit',dict(accountIds=ids,requestId='multi'))['submitted']
        self.assertLessEqual(self.host.writes.count(('control','main')),10)
        first=self.host.request('api/progress?delta=1&since='+start)
        self.assertTrue(first['delta']);self.assertEqual([j['id'] for j in first['jobs']],submitted[::-1]);self.assertEqual([j['position'] for j in first['jobs']],list(range(200)))
        self.host.request('api/cancel',dict(id=submitted[33]))
        since=first['revision'];delta=self.host.request('api/progress?delta=1&since='+since)
        self.assertEqual([(j['id'],j['position']) for j in delta['jobs']],[(submitted[33],166)])
        self.assertEqual(len(self.host.request('api/progress?since='+since)['jobs']),200)
        self.host.request('api/delete',dict(id=submitted[33]))
        removed=self.host.request('api/progress?delta=1&since='+delta['revision'])
        self.assertEqual(removed['removedJobIds'],[submitted[33]]);self.assertEqual(removed['jobs'],[])
        full=self.host.request('api/progress?delta=1&since=expired:1');self.assertNotIn('delta',full);self.assertEqual(len(full['jobs']),199)

    def test_perf_archived_reports_and_idle(self):
        self.config(triggerErrorCodes=[],lowConfidencePercent=0,degradedPercent=100,autoCheckUpdates=False)
        identity=self.submit();self.host.tick();original=self.host.request('api/report?id='+identity)
        self.restart_lease();self.assertNotIn(('jobs',identity),self.host.reads)
        self.assertEqual(self.host.request('api/report?id='+identity),original)
        self.assertIn(('jobs',identity),self.host.reads)
        rev=self.host.request('api/progress')['revision'];self.host.writes.clear();self.host.tick()
        self.assertFalse(self.host.writes);self.assertFalse(self.host.request('api/progress?since='+rev)['changed'])
        for (ns,_),record in self.host.state.items():
            if ns=='summaries':record['value']={'corrupt':True}
        self.restart_lease();self.assertIn(('jobs',identity),self.host.reads)
        self.assertEqual(self.host.request('api/report?id='+identity),original)

    def test_perf_model_wait_allows_changes_and_index_shift(self):
        self.config(lowConfidencePercent=0,degradedPercent=100,triggerErrorCodes=[])
        self.pool(2);prior=self.submit();self.host.request('api/cancel',{'id':prior})
        current=self.host.request('api/submit',dict(accountIds=['acct-test'],requestId='live'))['submitted'][0]
        running=self.host.start_call('plugin.reconcile',stage='maintenance',timeout_ms=90000)
        while True:
            meta,data,body=self.host.receive();self.assertEqual(meta['type'],'callback')
            result,out=self.host.callback(meta['method'],data,body)
            if meta['method']=='host.model.stream_read':break
            self.host.send({'type':'result','id':meta['id']},result,out)
        # Hold the stream response until all management operations have returned.
        self.host.request('api/protection');self.host.request('api/accounts')
        self.host.request('api/delete',{'id':prior})
        new=self.host.request('api/submit',dict(accountIds=['acct-1'],requestId='parallel'))['submitted'][0]
        self.host.request('api/cancel',{'id':new})
        self.host.request('api/dispatch',{})
        self.host.send({'type':'result','id':meta['id']},result,out)
        self.host.finish_call(running,'plugin.reconcile')
        self.assertEqual(len(self.host.executions),1)
        self.assertEqual(self.host.request('api/report?id='+current)['status'],'completed')
        self.assertEqual(self.host.request('api/report?id='+new)['status'],'cancelled')

    def test_mode_switch_queued_and_new_job(self):
        self.confirmed_config(autoDisable=True,autoMoveGroup=True,targetGroupId='group-degraded')
        old=self.submit()
        self.config(autoDisable=False,autoMoveGroup=False,protection={'enabled':True})
        self.assertEqual(self.host.request('api/report?id='+old)['status'],'queued')
        self.host.tick()
        report=self.host.request('api/report?id='+old)
        self.assertEqual((report['verdict'],report['disableState'],report['groupState']),('degraded','cancelled','cancelled'))
        self.assertTrue(report['config']['autoDisable'])
        self.assertFalse(self.host.updates)
        self.assertFalse(self.host.request('api/protection')['protections'])
        fresh=self.host.request('api/submit',dict(accountIds=['acct-test'],requestId='after-switch'))['submitted'][0]
        self.host.tick()
        self.assertEqual(self.lease()['lastJobId'],fresh)
        self.assertEqual(len(self.host.executions),2)
        self.assertFalse(self.host.updates)

    def test_mode_switch_in_flight_and_stale_editor(self):
        self.confirmed_config(autoDisable=True)
        old=self.submit();original=self.host.callback;seen=[]
        before=self.host.request('api/bootstrap')
        def switch(method,params,body):
            if method=='host.model.stream_read' and not seen:
                seen.append(True)
                self.config(autoDisable=False,protection={'enabled':True})
                self.host.request('api/config',{'config':before['config'],'revision':before['configRevision']},ok=False)
            return original(method,params,body)
        self.host.callback=switch;self.host.tick()
        report=self.host.request('api/report?id='+old)
        self.assertEqual((report['status'],report['verdict'],report['disableState']),('completed','degraded','cancelled'))
        self.assertEqual(len(self.host.executions),1);self.assertTrue(seen)
        self.assertTrue(self.host.request('api/bootstrap')['config']['protection']['enabled'])
        self.assertFalse(self.host.updates)

    def test_mode_switch_round_trip_restart_and_pending_actions(self):
        self.confirmed_config(autoDisable=True,autoMoveGroup=True,targetGroupId='group-degraded')
        old=self.submit()
        # Simulate a v2.1.28 task committed immediately before dispatching the two actions.
        stored=self.host.state['jobs',old]['value']
        stored.pop('modeRevision',None)
        stored.update(status='completed',verdict='degraded',disableState='pending',groupState='pending',finishedAt=int(time.time()*1000))
        self.restart_lease()
        self.config(autoDisable=False,autoMoveGroup=False,protection={'enabled':True})
        self.config(protection={'enabled':False},autoDisable=True,autoMoveGroup=True,targetGroupId='group-degraded')
        self.restart_lease();self.host.tick()
        report=self.host.request('api/report?id='+old)
        self.assertEqual((report['disableState'],report['groupState']),('cancelled','cancelled'))
        self.assertFalse(self.host.executions);self.assertFalse(self.host.updates)
        self.host.request('api/submit',dict(accountIds=['acct-test'],requestId='new-legacy'))
        self.host.tick();self.assertEqual((self.host.disable_calls,self.host.move_calls),(1,1))

    def test_mode_switch_skips_pre_move_and_rejection_disable(self):
        self.config(triggerPendingGroupId='group-degraded',requestRejectedAction='disable',failureRetries=0)
        old=self.submit();stored=self.host.state['jobs',old]['value'];stored['source']='error_code'
        self.restart_lease();self.config(triggerPendingGroupId='',requestRejectedAction='continue',protection={'enabled':True})
        self.host.fail_model=True;self.host.tick()
        report=self.host.request('api/report?id='+old)
        self.assertFalse(report['triggerGroupVerified']);self.assertEqual(report['status'],'failed')
        self.assertFalse(self.host.updates);self.assertEqual(len(self.host.executions),1)

    def test_mode_switch_off_preserves_lease_during_recheck(self):
        self.confirmed_config(protection={'enabled':True})
        self.submit();self.host.tick();lease=self.lease()
        recovery=self.host.request('api/protection/recheck',dict(accountIds=['acct-test'],requestId='recheck'))['submitted'][0]
        self.config(protection={'enabled':False},autoDisable=True)
        self.host.tick()
        self.assertEqual(self.host.request('api/report?id='+recovery)['protectionAction'],'stale')
        self.assertEqual(self.lease(),lease);self.assertFalse(self.host.updates)
        self.assertEqual(self.schedule_decision()['decision'],'delegate_filtered')

    def test_protection_optional_host_callback(self):
        self.confirmed_config(protection={'enabled':True})
        original=self.host.callback;calls=[]
        def unsupported(method,p,body):
            if method=='host.scheduler.publish_pauses':
                calls.append(method);raise SimulatedFault('unsupported',code='unsupported')
            return original(method,p,body)
        self.host.callback=unsupported
        self.submit();self.host.tick();lease=self.lease()
        self.assertEqual(self.schedule_decision()['decision'],'delegate_filtered')
        self.host.request('api/protection/release',{'expected':{'acct-test':lease['lastJobId']}})
        self.assertEqual(self.schedule_decision()['decision'],'delegate')
        self.assertEqual(len(calls),1)

    def test_protection_display_retry_outside_scheduler(self):
        self.confirmed_config(protection={'enabled':True})
        original=self.host.callback;calls=[]
        def fail_once(method,p,body):
            if method=='host.scheduler.publish_pauses' and not calls:
                calls.append(method);raise SimulatedFault('busy',code='capacity')
            return original(method,p,body)
        self.host.callback=fail_once
        self.submit();self.host.tick()
        self.assertEqual(self.schedule_decision()['decision'],'delegate_filtered')
        self.assertFalse(self.host.pause_reports)
        self.host.tick();self.assertEqual(self.host.pause_reports[-1][0]['account_id'],'acct-test')

    def test_protection_scheduler_and_recovery(self):
        self.confirmed_config(protection={'enabled':True})
        job=self.submit()
        self.assertEqual(self.schedule_decision(),{'decision':'delegate'})
        self.host.tick()
        first=self.lease()
        self.assertEqual(self.submit(),job)
        self.assertEqual(first['lastJobId'],job)
        self.assertEqual(self.host.pause_reports,[[dict(account_id='acct-test',reason='确认降智，临时暂停调度',started_at_ms=first['firstPausedAt'],until_ms=first['pausedUntil'])]])
        self.assertEqual(first['pausedUntil']-first['firstPausedAt'],43200000)
        self.assertEqual(first['nextCheckAt']-first['firstPausedAt'],1800000)
        self.assertEqual(self.schedule_decision(),{'decision':'delegate_filtered','exclude_account_ids':['acct-test']})
        self.assertEqual(self.schedule_decision(['other']),{'decision':'delegate'})
        self.assertEqual(self.schedule_decision(provider='xai'),{'decision':'delegate'})
        self.assertEqual(self.host.request('api/protection/status')['filtered'],1)
        self.host.request('api/delete',{'id':job})
        self.restart_lease(nextCheckAt=1)
        self.assertEqual(self.host.pause_reports[-1][0]['until_ms'],first['pausedUntil'])
        self.assertEqual(self.schedule_decision()['decision'],'delegate_filtered')
        # Make the request model exempt under the existing detector rules.
        target=json.loads(self.host.bank)['models'][0]['id']
        self.config(degradedModels=[target],aliases={'gpt-6.1-sol':target})
        self.host.tick()
        self.assertEqual([p['account_id'] for p,_ in self.host.executions],['acct-test'])
        recovered=self.host.request('api/jobs')['jobs'][0]
        self.assertEqual((recovered['source'],recovered['verdict'],recovered['protectionAction']),('recovery','no_match','recovered'))
        self.assertEqual(self.host.pause_reports[-1],[])
        self.assertEqual(self.schedule_decision()['decision'],'delegate')
        self.assertEqual(self.host.updates,[])

    def test_protection_strict_across_expiry_gc_restart_and_release(self):
        self.confirmed_config(protection={'enabled':True,'requireRecovery':True,'earlyRelease':False,
            'firstMinutes':1440,'recoveryMode':'candy'},failureRetries=0)
        self.submit();self.host.tick();r=self.lease();self.assertTrue(r['requireRecovery'])
        self.assertGreater(self.host.pause_reports[-1][0]['until_ms'],r['maxPausedUntil'])
        self.restart_lease(firstPausedAt=1,pausedUntil=2,maxPausedUntil=3,nextCheckAt=1)
        self.candy_replies('23',None,'21');self.host.tick()
        self.assertEqual(self.lease()['events'][-1]['action'],'degraded')
        self.assertGreater(self.lease()['nextCheckAt'],time.time()*1000)
        self.assertEqual(self.schedule_decision()['decision'],'delegate_filtered')
        for n,action in enumerate(['failed','recovered']):
            self.fast_submit('strict-'+str(n));self.host.tick()
            self.assertEqual(self.lease()['events'][-1]['action'],action)
            self.assertEqual(self.schedule_decision()['decision'],'delegate' if n else 'delegate_filtered')
        self.assertEqual(self.host.pause_reports[-1],[])

    def test_protection_strict_migration_replay_and_cold_scheduler(self):
        self.confirmed_config(protection={'enabled':True});self.submit();self.host.tick();r=self.lease()
        h=self.host;b=h.request('api/bootstrap');b['config']['protection']['requireRecovery']=True
        h.fail_put=lambda key,val:key[0]=='protection'
        h.request('api/config',{'config':b['config'],'revision':b['configRevision']},ok=False)
        state=copy.deepcopy(h.state);h.close();self.host=Host(state=state);self.addCleanup(self.host.close)
        self.assertEqual(self.schedule_decision()['decision'],'delegate_filtered')
        self.host.request('api/bootstrap');self.assertTrue(self.lease()['requireRecovery'])
        self.assertNotIn('promoteAt',self.host.state[('control','main')]['value'])
        self.config(protection={'enabled':False})
        self.restart_lease(pausedUntil=1,maxPausedUntil=2,nextCheckAt=1);self.host.tick()
        self.assertEqual(self.schedule_decision()['decision'],'delegate_filtered');self.assertFalse(self.host.executions)
        self.host.request('api/protection/release',{'expected':{'acct-test':r['lastJobId']}})
        self.assertEqual(self.schedule_decision()['decision'],'delegate')
        self.config(protection={'enabled':True,'requireRecovery':True});self.assertEqual(self.schedule_decision()['decision'],'delegate')

    def test_protection_strict_audio_recovery(self):
        self.confirmed_config(protection={'enabled':True,'requireRecovery':True,'recoveryMode':'audio'})
        self.submit();self.host.tick();self.restart_lease(pausedUntil=1,maxPausedUntil=2,nextCheckAt=1)
        h=self.host;original=h.callback
        def cb(method,p,body):
            if method=='host.model.stream_read':
                if mode=='partial':return model_events({'type':'response.output_text.delta','delta':'OK'},end=True)
                if mode=='reject':return model_events({'type':'error','status':400,'code':'invalid_value','param':'input','message':'Audio input is not supported by this model.'})
                return model_events({'type':'response.completed','response':{'status':'completed','output':[]}},end=True)
            return original(method,p,body)
        h.callback=cb
        for n,(mode,action) in enumerate([('partial','failed'),('reject','degraded'),('accepted','recovered')]):
            if n:self.fast_submit(mode)
            h.tick();self.assertEqual(self.lease()['events'][-1]['action'],action)
            self.assertEqual(len(h.executions),n+1);self.assertEqual(h.executions[-1][1]['model'],'gpt-6.3-astra')
            self.assertEqual(self.schedule_decision()['decision'],'delegate' if n==2 else 'delegate_filtered')
        self.assertFalse(h.updates)

    def test_protection_expiry_no_maintenance(self):
        self.confirmed_config(protection={'enabled':True});self.submit();self.host.tick()
        self.restart_lease(pausedUntil=int(time.time()*1000)+2000)
        self.assertEqual(self.schedule_decision()['decision'],'delegate_filtered')
        time.sleep(2.1)
        self.assertEqual(self.schedule_decision()['decision'],'delegate')
        self.assertIsNone(self.lease()['releasedAt'])
        self.assertEqual(self.host.executions,[])

    def test_protection_failure_renew_manual(self):
        self.confirmed_config(protection={'enabled':True,'maxHours':12},failureRetries=0)
        self.submit();self.host.tick();first=self.lease()
        self.host.fail_model=True
        second=self.host.request('api/submit',{'accountIds':['acct-test'],'requestId':'second'})['submitted'][0]
        self.host.tick();failed=self.lease()
        self.assertEqual(failed['pausedUntil'],first['pausedUntil'])
        self.assertEqual(failed['events'][-1]['action'],'failed')
        self.assertEqual(self.host.request('api/report?id='+second)['source'],'recovery')
        self.host.fail_model=False
        self.host.request('api/protection/recheck',{'accountIds':['acct-test'],'requestId':'third'});self.host.tick()
        last=self.lease();self.assertEqual(last['recheckCount'],2)
        self.assertEqual(last['pausedUntil'],first['maxPausedUntil'])
        self.host.request('api/protection/release',{'expected':{'acct-test':first['lastJobId']}},ok=False)
        self.host.request('api/protection/release',{'expected':{'acct-test':last['lastJobId']}})
        self.assertEqual(self.schedule_decision()['decision'],'delegate')
        self.assertEqual(self.host.updates,[])

    def test_protection_renew_and_stale_queued(self):
        self.confirmed_config(protection={'enabled':True});self.submit();self.host.tick();first=self.lease()
        self.host.request('api/protection/recheck',{'accountIds':['acct-test'],'requestId':'new'});self.host.tick()
        lease=self.lease();self.assertGreater(lease['pausedUntil'],first['pausedUntil']);self.assertEqual(lease['renewCount'],1)
        self.assertEqual(self.host.pause_reports[-1][0]['until_ms'],lease['pausedUntil'])
        self.host.request('api/protection/recheck',{'accountIds':['acct-test'],'requestId':'late'})
        self.host.request('api/protection/release',{'expected':{'acct-test':lease['lastJobId']}})
        self.host.tick();self.assertEqual(len(self.host.executions),2)
        self.assertEqual(self.schedule_decision()['decision'],'delegate')

    def test_protection_conflicts_and_non_degraded(self):
        for conflict in (dict(autoDisable=True),dict(autoMoveGroup=True,targetGroupId='group-test'),dict(requestRejectedAction='disable'),dict(triggerPendingGroupId='group-test')):
            self.host.request('api/config/preview',{'config':dict(protection={'enabled':True},**conflict)},ok=False)
        self.config(protection={'enabled':True},failureRetries=0);self.host.fail_model=True
        self.submit();self.host.tick();self.assertEqual(self.host.request('api/protection')['protections'],[])
        self.assertEqual(self.schedule_decision()['decision'],'delegate');self.assertEqual(self.host.updates,[])

    def test_protection_busy_recovery_does_not_lock_scheduler(self):
        self.confirmed_config(protection={'enabled':True})
        self.submit();self.host.tick()
        self.host.request('api/protection/recheck',{'accountIds':['acct-test'],'requestId':'probe'})
        callback=self.host.callback;seen=[]
        def during_stream(method,p,body):
            if method=='host.model.stream_read':
                start=time.monotonic();decision=self.schedule_decision()
                self.assertLess(time.monotonic()-start,1)
                self.assertEqual(decision,{'decision':'delegate_filtered','exclude_account_ids':['acct-test']})
                seen.append(True)
            return callback(method,p,body)
        self.host.callback=during_stream;self.host.tick()
        self.assertEqual(seen,[True]);self.assertEqual(len(self.host.executions),2)
        self.assertEqual(self.host.executions[-1][0]['account_id'],'acct-test')

    def test_protection_batch_manual_release_and_recheck(self):
        self.host.additional_accounts=[dict(id='acct-second',name='second',provider='openai',enabled=True,status='normal',groups=[])]
        self.confirmed_config(protection={'enabled':True,'renew':False,'autoCheck':False,'concurrency':1})
        ids=['acct-test','acct-second']
        self.host.request('api/submit',{'accountIds':ids,'requestId':'batch'})
        self.host.tick(3)
        rows=self.host.request('api/protection')['protections']
        self.assertEqual(len(rows),2)
        self.assertEqual(self.schedule_decision(ids)['exclude_account_ids'],ids)
        self.host.request('api/protection/recheck',{'accountIds':ids,'requestId':'recheck'})
        self.host.request('api/submit',{'accountIds':ids,'requestId':'duplicate'},ok=False)
        self.host.tick(3)
        updated=self.host.request('api/protection')['protections']
        self.assertEqual([r['pausedUntil'] for r in rows],[r['pausedUntil'] for r in updated])
        self.assertTrue(all(r['recheckCount']==1 for r in updated))
        result=self.host.request('api/protection/release',{'expected':{r['accountId']:r['lastJobId'] for r in updated}})
        self.assertEqual(result['released'],2);self.assertEqual(self.schedule_decision(ids)['decision'],'delegate')
        self.assertEqual(self.host.pause_reports[-1],[])

    def test_protection_no_log_or_schedule_duplicates_and_no_host_enable(self):
        cfg=self.confirmed_config(protection={'enabled':True})
        self.submit();self.host.tick()
        schedule=cfg['schedule'];schedule.update(enabled=True,scope='ids',accountIds=['acct-test'])
        self.config(schedule=schedule)
        self.host.state[('control','main')]['value']['nextDue']=1
        self.restart_lease();self.error_log('blocked')
        self.host.tick();self.assertEqual(len(self.host.executions),0)
        self.restart_lease(nextCheckAt=1);self.host.enabled=False
        self.host.tick();self.assertEqual(self.host.executions,[]);self.assertEqual(self.host.updates,[])
        self.assertFalse(self.host.enabled)
        self.assertEqual(self.schedule_decision()['decision'],'delegate_filtered')

    def test_protection_pending_replay(self):
        self.confirmed_config(protection={'enabled':True});job=self.submit()
        self.host.fail_put=lambda key,val:key[0]=='jobs' and val.get('protectionAction')=='paused'
        with self.assertRaises(AssertionError):self.host.tick()
        self.host.fail_put=None;self.restart_lease();self.host.tick()
        self.assertEqual(self.lease()['renewCount'],0);self.assertEqual(self.host.executions,[])
        self.assertEqual(self.host.request('api/report?id='+job)['protectionAction'],'paused')

    def test_defaults_and_saved_v13_config_survive_upgrade(self):
        fresh=self.host.request('api/bootstrap')['config']
        self.assertEqual([fresh[k] for k in ['lowConfidencePercent','degradedPercent','confirmationRounds','lowConfidenceRetries','retryDelaySeconds','retentionDays','retentionPerAccount']],[20,90,1,1,10,3,100])
        saved=self.config(lowConfidencePercent=60,degradedPercent=80,confirmationRounds=3,lowConfidenceRetries=2,retryDelaySeconds=30,timeoutSeconds=999)
        self.host.close();state=copy.deepcopy(self.host.state)
        for key in ['autoMoveGroup','targetGroupId']:state[('control','main')]['value']['config'].pop(key)
        self.host=Host(state=state);self.addCleanup(self.host.close)
        loaded=self.host.request('api/bootstrap')['config']
        for key in saved:
            if key not in ['autoMoveGroup','targetGroupId']:self.assertEqual(loaded[key],saved[key])
        self.assertFalse(loaded['autoMoveGroup']);self.assertEqual(loaded['targetGroupId'],'')

    def test_legacy_config_and_null_score_history_survive_restart(self):
        cfg=self.config(reasoningEffort='low')
        identity=self.submit()
        self.host.tick(2)
        self.host.close()
        state=copy.deepcopy(self.host.state)
        control=state[('control','main')]['value']
        control['config']['detectionMode']='fingerprint'
        history=state[('jobs',identity)]['value']
        history['config']['detectionMode']='fingerprint'
        expected=history['rounds'][0]['score']['prediction']
        for status in ['completed','queued','running']:
            record=copy.deepcopy(state[('jobs',identity)])
            job=record['value']
            # Keep all three legacy snapshots in the same account's full-report window.
            # The reference fingerprint belongs to a separate account, not a fourth report.
            job.update(id=status,accountId='legacy-account',status=status,bankHash=None,bankCommit=None)
            job['config'].update(detectionMode='effort_injection',reasoningEffort='disabled')
            job['rounds'][0]['score']=None
            if status=='completed':
                job.update(verdict='degraded',disableState='pending',groupState='pending')
            else:
                job.update(verdict='',finishedAt=None,rounds=[])
            state[('jobs',status)]=record
            control['jobIds'].append(status)
        for _ in range(2):
            self.host=Host(state=state);self.addCleanup(self.host.close)
            b=self.host.request('api/bootstrap')
            self.assertEqual(b['config'],cfg)
            summary={j['id']:j for j in b['jobs']}
            self.assertEqual(summary[identity]['prediction'],expected)
            self.assertIsNone(summary['completed']['prediction'])
            self.assertIsNone(summary['completed']['probability'])
            self.assertEqual(summary['running']['status'],'interrupted')
            self.assertEqual(summary['queued']['status'],'interrupted')
            self.host.tick()
            report=self.host.request('api/report?id=completed')
            self.assertIsNone(report['rounds'][0]['score'])
            self.assertEqual(report['verdict'],'degraded')
            self.assertEqual((report['disableState'],report['groupState']),('cancelled','cancelled'))
            self.assertFalse(self.host.executions)
            self.assertFalse(self.host.updates)
            self.host.close()
            state=copy.deepcopy(self.host.state)

    def test_legacy_config_import_keeps_strict_validation(self):
        cfg=self.config()
        for mode in ['fingerprint','effort_injection']:
            old=dict(cfg,detectionMode=mode)
            self.assertEqual(self.host.request('api/config/preview',{'config':old})['config'],cfg)
        for invalid in [dict(cfg,detectionMode='other'),dict(cfg,reasoningEffort='disabled'),dict(old,extra=True)]:
            self.host.request('api/config/preview',{'config':invalid},ok=False)

    def test_config_import_preview_validates_without_applying(self):
        before=self.host.request('api/bootstrap');old=copy.deepcopy(before['config'])
        old.update(lowConfidencePercent=60,confirmationRounds=3)
        for key in ['autoMoveGroup','targetGroupId']:old.pop(key)
        preview=self.host.request('api/config/preview',{'config':old})['config']
        self.assertEqual(preview['confirmationRounds'],3);self.assertFalse(preview['autoMoveGroup'])
        after=self.host.request('api/bootstrap');self.assertEqual(before['config'],after['config']);self.assertEqual(before['configRevision'],after['configRevision'])
        for bad in [{'degradedPercent':101},{'unknownField':True},{'confirmationRounds':0},{'autoMoveGroup':True},{'failureRetries':100},{'failureRetries':-1},{'failureRetries':1.5},{'requestRejectedAction':'unknown'}]:
            cfg=copy.deepcopy(before['config']);cfg.update(bad)
            self.host.request('api/config/preview',{'config':cfg},ok=False)
        self.assertEqual(self.host.request('api/bootstrap')['config'],before['config'])

    def test_empty_groups_and_group_pagination(self):
        self.host.groups=[{'id':f'group-{i}','name':f'组{i}'} for i in range(201)]
        groups=self.host.request('api/bootstrap')['groups'];self.assertEqual(len(groups),201)
        self.config(autoMoveGroup=True,targetGroupId='group-200')
        cfg=self.host.request('api/bootstrap');cfg['config']['targetGroupId']='deleted'
        self.host.request('api/config',{'config':cfg['config'],'revision':cfg['configRevision']},ok=False)

    def test_disable_and_move_independent_combinations(self):
        for disable,move in [(False,False),(True,False),(False,True),(True,True)]:
            with self.subTest(disable=disable,move=move):
                if self.host.executions:self.host.close();self.host=Host();self.addCleanup(self.host.close)
                self.confirmed_config(autoDisable=disable,autoMoveGroup=move,targetGroupId='group-degraded')
                identity=self.submit();self.host.tick()
                before=self.host.request('api/report?id='+identity)
                self.assertEqual(before['verdict'],'degraded');self.assertEqual(len(before['rounds']),1)
                report=self.host.request('api/report?id='+identity)
                self.assertEqual(report['disableState'],'disabled' if disable else 'none')
                self.assertEqual(report['groupState'],'moved' if move else 'none')
                self.assertEqual(self.host.enabled,not disable);self.assertEqual(self.host.move_calls,int(move));self.assertEqual(len(self.host.executions),1)
                if move:self.assertEqual(self.host.memberships,['group-degraded'])

    def test_already_in_target_group_skips_redundant_move(self):
        self.host.memberships=['group-degraded']
        self.confirmed_config(autoMoveGroup=True,targetGroupId='group-degraded')
        identity=self.submit();self.host.tick()
        report=self.host.request('api/report?id='+identity)
        self.assertEqual(report['verdict'],'degraded')
        self.assertEqual(report['groupState'],'moved')
        self.assertNotIn('移组失败',report['message'])
        self.assertEqual(self.host.move_calls,0)
        self.assertEqual(self.host.memberships,['group-degraded'])

    def test_action_failure_does_not_block_other_action_or_reprobe(self):
        for failure in ['disable','move']:
            with self.subTest(failure=failure):
                if self.host.executions:self.host.close();self.host=Host();self.addCleanup(self.host.close)
                self.confirmed_config(autoDisable=True,autoMoveGroup=True,targetGroupId='group-degraded')
                identity=self.submit();setattr(self.host,'fail_'+failure,True);self.host.tick(3)
                report=self.host.request('api/report?id='+identity)
                self.assertEqual(report['disableState'],'failed' if failure=='disable' else 'disabled')
                self.assertEqual(report['groupState'],'failed' if failure=='move' else 'moved')
                setattr(self.host,'fail_'+failure,False)
                self.host.request('api/retry-'+('disable' if failure=='disable' else 'group'),{'id':identity})
                report=self.host.request('api/report?id='+identity)
                self.assertEqual(report['disableState'],'disabled');self.assertEqual(report['groupState'],'moved');self.assertEqual(len(self.host.executions),1)

    def test_move_verification_retry_is_idempotent_and_uses_snapshot(self):
        self.confirmed_config(autoMoveGroup=True,targetGroupId='group-degraded');identity=self.submit()
        self.config(autoMoveGroup=False,targetGroupId='group-test')
        self.host.ignore_move=True;self.host.tick()
        self.assertEqual(self.host.request('api/report?id='+identity)['groupState'],'failed')
        self.host.ignore_move=False;self.host.memberships=['group-degraded']
        self.host.request('api/retry-group',{'id':identity})
        self.assertEqual(self.host.request('api/report?id='+identity)['groupState'],'moved');self.assertEqual(self.host.move_calls,1);self.assertTrue(self.host.enabled)

    def test_deleted_group_and_identity_change_prevent_mutations(self):
        for changed in ['group','identity']:
            with self.subTest(changed=changed):
                if self.host.executions:self.host.close();self.host=Host();self.addCleanup(self.host.close)
                self.confirmed_config(autoDisable=False,autoMoveGroup=True,targetGroupId='group-degraded')
                identity=self.submit();original=self.host.callback
                def callback(method,p,body):
                    if method=='host.state.put' and p['namespace']=='jobs' and p['value'].get('groupState')=='pending':
                        if changed=='group':self.host.groups=self.host.groups[:1]
                        else:self.host.identity='replaced'
                    return original(method,p,body)
                self.host.callback=callback
                self.host.tick();self.assertEqual(self.host.request('api/report?id='+identity)['groupState'],'failed');self.assertEqual(self.host.updates,[])

    def test_interrupted_move_requires_retry_without_duplicate_update(self):
        self.confirmed_config(autoMoveGroup=True,targetGroupId='group-degraded');identity=self.submit()
        self.host.fail_put=lambda key,value:key[0]=='jobs' and value.get('groupState')=='moved'
        with self.assertRaises(AssertionError):self.host.tick()
        self.host.fail_put=None;self.host.tick()
        self.assertEqual(self.host.request('api/report?id='+identity)['groupState'],'failed')
        self.host.request('api/retry-group',{'id':identity})
        self.assertEqual(self.host.request('api/report?id='+identity)['groupState'],'moved');self.assertEqual(self.host.move_calls,1);self.assertEqual(len(self.host.executions),1)

    def test_no_actions_for_non_degraded_verdict(self):
        self.config(autoDisable=True,autoMoveGroup=True,targetGroupId='group-degraded',lowConfidencePercent=0,degradedPercent=100)
        identity=self.submit();self.host.tick(3)
        report=self.host.request('api/report?id='+identity)
        self.assertNotEqual(report['verdict'],'degraded');self.assertEqual(self.host.updates,[])

    def test_cold_preparation_does_not_shorten_25_second_probe(self):
        self.host.close();self.host=Host();self.addCleanup(self.host.close)
        self.config(lowConfidencePercent=0,degradedPercent=100);identity=self.submit()
        original=self.host.callback;delayed=[]
        def callback(method,p,body):
            if method=='host.state.put' and p['namespace']=='jobs' and p['value'].get('challenges') and not p['value'].get('pendingProbe') and not delayed:
                delayed.append(True);time.sleep(3)
            return original(method,p,body)
        self.host.callback=callback;self.host.tick()
        report=self.host.request('api/report?id='+identity)
        self.assertEqual(report['progress']['stage'],'waiting_request');self.assertEqual(report['roundAttempts'],0);self.assertEqual(self.host.executions,[])
        self.host.model_read_delay=25;self.host.tick();self.host.model_read_delay=0
        report=self.host.request('api/report?id='+identity)
        self.assertEqual(len(report['attempts']),1);self.assertIsNone(report['attempts'][0]['error']);self.assertFalse(report['pendingProbe'])
        if report['status']=='running':self.host.tick()
        self.assertEqual(self.host.request('api/report?id='+identity)['status'],'completed');self.assertEqual(len(self.host.executions),1)

    def test_host_budget_timeouts_use_configured_retries_with_diagnostics(self):
        self.config(failureRetries=1);identity=self.submit();original=self.host.callback;seen=set()
        def callback(method,p,body):
            if method=='host.model.stream_read' and len(self.host.executions) not in seen:
                seen.add(len(self.host.executions));self.host.model_read_delay=20
                value={'type':'response.output_text.delta','delta':'1,2,3,'}
                event=raw({'wire':{'protocol':'openai','payload':{'kind':'json','event':None,'data':value}}})
                event=b'GPE2'+struct.pack('>III',len(event),0,0)+event
                return {'events':1,'end':False},b'HME1'+struct.pack('>II',1,len(event))+event
            return original(method,p,body)
        self.host.callback=callback
        for _ in range(6):
            self.host.model_read_delay=0;self.host.tick(budget_ms=10000)
            if self.host.request('api/report?id='+identity)['status']=='failed':break
        report=self.host.request('api/report?id='+identity)
        self.assertEqual(report['status'],'failed');self.assertEqual(len(report['attempts']),2);self.assertIn('部分结果未通过样本校验',report['message'])
        for attempt in report['attempts']:
            self.assertEqual(attempt['diagnostics']['kind'],'host_budget_timeout');self.assertGreater(attempt['diagnostics']['receivedBytes'],0)
            self.assertGreater(attempt['diagnostics']['budgetMs'],8800);self.assertLessEqual(attempt['diagnostics']['budgetMs'],9400)
        self.host.tick();self.assertEqual(len(self.host.executions),2)

    def test_configured_timeout_keeps_five_attempt_limit(self):
        self.config(timeoutSeconds=1);identity=self.submit();self.host.model_read_delay=2;self.host.tick(5)
        report=self.host.request('api/report?id='+identity)
        self.assertEqual(report['status'],'failed');self.assertEqual(len(report['attempts']),5)
        self.assertTrue(all(a['diagnostics']['kind']=='request_timeout' for a in report['attempts']))

    def test_timeout_accepts_valid_partial_output_and_separates_reasoning(self):
        self.config(timeoutSeconds=1,lowConfidencePercent=0,degradedPercent=100)
        identity=self.submit();original=self.host.callback;sent=[]
        text=model_reply(240)+',35'
        def callback(method,p,body):
            if method=='host.model.stream_read' and not sent:
                sent.append(True);self.host.model_read_delay=2
                return model_events({'type':'response.reasoning_text.delta','delta':'推理内容'},
                                    {'type':'response.output_text.delta','delta':text})
            return original(method,p,body)
        self.host.callback=callback;self.host.tick()
        report=self.host.request('api/report?id='+identity)
        self.assertIsNone(report['attempts'][0]['error'])
        d=report['attempts'][0]['diagnostics']
        self.assertTrue(d['partial']);self.assertEqual(d['kind'],'request_timeout')
        self.assertEqual(d['outputBytes'],len(text.encode()));self.assertEqual(d['reasoningBytes'],12)
        self.assertGreater(d['receivedBytes'],d['outputBytes']+d['reasoningBytes'])
        self.assertEqual(report['status'],'completed');self.assertEqual(self.host.closes,1)
        self.assertEqual(len(self.host.executions),1)

    def test_host_timeout_persists_partial_sample_and_scores_without_reprobe(self):
        self.config(lowConfidencePercent=0,degradedPercent=100)
        identity=self.submit();original=self.host.callback;sent=[]
        def callback(method,p,body):
            if method=='host.model.stream_read' and not sent:
                sent.append(True);self.host.model_read_delay=20
                return model_events({'type':'response.output_text.delta','delta':'12,34,56,'*80})
            return original(method,p,body)
        self.host.callback=callback;self.host.tick(budget_ms=10000)
        report=self.host.request('api/report?id='+identity)
        if report['status']=='running':
            # A durable receipt or validated sample can wait for the next callback.
            saved=self.host.state[('jobs',identity)]['value']
            self.assertTrue(saved.get('pendingOutcome') or saved['samples'])
            self.assertFalse(report['pendingProbe']);self.assertIn(report['progress']['stage'],('waiting_validation','waiting_score'))
            self.host.tick();report=self.host.request('api/report?id='+identity)
        self.assertTrue(report['attempts'][0]['diagnostics']['partial']);self.assertIsNone(report['attempts'][0]['error'])
        self.assertEqual(report['status'],'completed')
        self.assertEqual(len(report['rounds']),1)
        self.host.model_read_delay=0;self.host.tick()
        self.assertEqual(self.host.request('api/report?id='+identity)['status'],'completed')
        self.assertEqual(len(self.host.executions),1)

    def test_reasoning_only_timeout_never_becomes_sample(self):
        self.config(timeoutSeconds=1,autoDisable=True,autoMoveGroup=True,targetGroupId='group-degraded')
        identity=self.submit();original=self.host.callback;sent=[]
        def callback(method,p,body):
            if method=='host.model.stream_read' and not sent:
                sent.append(True);self.host.model_read_delay=2
                return model_events({'type':'response.reasoning_summary_text.delta','delta':'12,34,56,'*100})
            return original(method,p,body)
        self.host.callback=callback;self.host.tick()
        report=self.host.request('api/report?id='+identity);d=report['attempts'][0]['diagnostics']
        self.assertEqual(d['outputBytes'],0);self.assertGreater(d['reasoningBytes'],0)
        self.assertIsNotNone(report['attempts'][0]['error']);self.assertEqual(self.host.state[('jobs',identity)]['value']['samples'],[])
        self.assertEqual(self.host.disable_calls+self.host.move_calls,0)

    def test_partial_eof_and_output_limit_use_sample_validation_but_failure_does_not(self):
        self.config(lowConfidencePercent=0,degradedPercent=100)
        original=self.host.callback
        for index,termination in enumerate(['eof','limit','short','failed','filtered','malformed']):
            with self.subTest(termination=termination):
                identity=self.host.request('api/submit',{'accountIds':['acct-test'],'requestId':f'partial-{index}'})['submitted'][0]
                def callback(method,p,body):
                    if method=='host.model.stream_read':
                        text='12,34,' if termination=='short' else '12,34,56,'*80
                        delta={'type':'response.output_text.delta','delta':text}
                        if termination=='limit':return model_events(delta,{'type':'response.incomplete','response':{'incomplete_details':{'reason':'max_output_tokens'}}},end=True)
                        if termination=='failed':return model_events(delta,{'type':'response.failed'},end=True)
                        if termination=='filtered':return model_events(delta,{'type':'response.incomplete','response':{'incomplete_details':{'reason':'content_filter'}}},end=True)
                        if termination=='malformed':return {'events':2,'end':True},model_events(delta,end=True)[1]
                        return model_events(delta,end=True)
                    return original(method,p,body)
                self.host.callback=callback
                # Cold preparation can yield to preserve the full request
                # window, especially while artifact checks run concurrently.
                for _ in range(3):
                    self.host.tick();report=self.host.request('api/report?id='+identity)
                    if report['attempts']:break
                if termination in ['eof','limit']:
                    if report['status']=='running' and report['attempts'] and report['attempts'][0]['error'] is None:
                        self.host.tick();report=self.host.request('api/report?id='+identity)
                    self.assertEqual(report['status'],'completed');self.assertTrue(report['attempts'][0]['diagnostics']['partial'])
                else:
                    self.host.request('api/cancel',{'id':identity})
                    self.assertIsNotNone(report['attempts'][0]['error']);self.assertEqual(report['rounds'],[])

    def test_websocket_metadata_then_completion_with_or_without_parsed_data(self):
        self.config(lowConfidencePercent=0,degradedPercent=100)
        original=self.host.callback
        for parsed in [True,False]:
            with self.subTest(parsed=parsed):
                identity=self.host.request('api/submit',{'accountIds':['acct-test'],'requestId':f'ws-{parsed}'})['submitted'][0]
                reads=[]
                text='12,34,56,'*80
                def callback(method,p,body):
                    if method=='host.model.stream_read':
                        reads.append(True)
                        if len(reads)==1:
                            return model_events({'type':'codex.response.metadata','headers':{'x-models-etag':'test'}},wire_kind='web_socket',parsed=parsed)
                        if len(reads)>2:
                            self.assertEqual(len(reads),3)
                            return model_events(end=True)
                        return model_events({'type':'response.reasoning_summary_text.delta','delta':'推理'},
                                            {'type':'response.output_text.delta','delta':text},
                                            {'type':'response.completed','response':{'output':[{'content':[{'type':'output_text','text':text}]}]}},
                                            wire_kind='web_socket',parsed=parsed)
                    return original(method,p,body)
                self.host.callback=callback;self.host.tick()
                report=self.host.request('api/report?id='+identity)
                self.assertEqual(report['status'],'completed');self.assertEqual(len(reads),3)
                self.assertEqual(self.host.closes,0)
                self.assertEqual(len(report['attempts']),1);self.assertIsNone(report['attempts'][0]['error'])
                d=report['attempts'][0]['diagnostics']
                self.assertEqual(d['kind'],'completed');self.assertEqual(d['outputBytes'],len(text.encode()))
                self.assertEqual(d['reasoningBytes'],len('推理'.encode()));self.assertGreater(d['receivedBytes'],d['outputBytes'])
                self.assertEqual(len(report['rounds']),1)

    def test_websocket_failure_is_rejected_and_output_limit_can_be_scored(self):
        self.config(lowConfidencePercent=0,degradedPercent=100,autoDisable=True,autoMoveGroup=True,targetGroupId='group-degraded')
        original=self.host.callback
        for terminal in ['response.failed','response.incomplete']:
            with self.subTest(terminal=terminal):
                identity=self.host.request('api/submit',{'accountIds':['acct-test'],'requestId':terminal})['submitted'][0]
                def callback(method,p,body):
                    if method=='host.model.stream_read':
                        return model_events({'type':'response.output_text.delta','delta':'12,34,56,'*80},
                                            {'type':terminal,'response':{'incomplete_details':{'reason':'max_output_tokens'}}},
                                            wire_kind='web_socket',end=True)
                    return original(method,p,body)
                self.host.callback=callback;self.host.tick()
                report=self.host.request('api/report?id='+identity)
                if terminal=='response.failed':
                    self.assertIsNotNone(report['attempts'][0]['error']);self.assertEqual(report['rounds'],[])
                    self.assertGreater(report['attempts'][0]['diagnostics']['outputBytes'],0)
                    self.assertGreater(report['attempts'][0]['diagnostics']['receivedBytes'],0)
                    self.assertEqual(self.host.state[('jobs',identity)]['value']['samples'],[])
                    self.assertEqual(self.host.disable_calls+self.host.move_calls,0)
                    self.host.request('api/cancel',{'id':identity})
                else:
                    self.assertEqual(report['status'],'completed');self.assertIsNone(report['attempts'][0]['error'])
                    self.assertEqual(report['attempts'][0]['diagnostics']['kind'],'output_limit')
                    self.assertTrue(report['attempts'][0]['diagnostics']['partial'])

    def test_overload_details_reach_jobs_and_reports(self):
        self.config(failureRetries=0)
        original=self.host.callback
        message='Our servers are currently overloaded. Please try again later.'
        for source in ['rpc','websocket']:
            with self.subTest(source=source):
                def callback(method,p,body):
                    if method=='host.model.stream_read':
                        if source=='rpc':
                            raise SimulatedFault(message,code='upstream',http_status=503,details={
                                'kind':'upstream_unavailable','code':'upstream_unavailable',
                                'provider':{'code':'server_is_overloaded','retry_after_ms':360000,
                                            # CPR 3.66 stores max_retries in runtime settings.
                                            'pre_delivery_retry':{'kind':'same_account_transient_retry',
                                                'initial_delay_ms':500,'max_delay_ms':5000,'jitter_ms':100,
                                                'policy':'retry_then_rotate_account'},
                                            'raw_upstream_error':'secret-do-not-display'},
                            })
                        return model_events({'type':'error','error':{
                            'code':'server_is_overloaded','message':message,
                            'headers':{'retry-after':'360','authorization':'secret-do-not-display'},
                        }},wire_kind='web_socket',end=True)
                    return original(method,p,body)
                self.host.callback=callback
                identity=self.host.request('api/submit',{'accountIds':['acct-test'],'requestId':source})['submitted'][0]
                self.host.tick()
                job=self.host.request('api/jobs')['jobs'][0]
                report=self.host.request('api/report?id='+identity)
                for result in [job,report]:
                    self.assertEqual(result['status'],'failed')
                    self.assertEqual(result['message'],message)
                    self.assertNotIn('secret-do-not-display',json.dumps(result))
                self.assertEqual(job['failure'],{
                    'classification':'upstream_unavailable','code':'server_is_overloaded',
                    'retryAfterMs':360000,'httpStatus':503 if source=='rpc' else None,
                })
                self.assertEqual(report['attempts'][0]['diagnostics']['failure'],job['failure'])

    def test_overload_error_code_is_visible_while_waiting_for_retry(self):
        self.config(failureRetries=1,retryDelaySeconds=3600)
        original=self.host.callback
        def callback(method,p,body):
            if method=='host.model.stream_read':
                raise SimulatedFault('Upstream service is unavailable.',code='upstream',details={
                    'kind':'upstream_unavailable','code':'server_is_overloaded','retry_after_ms':360000,
                })
            return original(method,p,body)
        self.host.callback=callback
        identity=self.submit()
        self.host.tick()
        job=self.host.request('api/progress')['jobs'][0]
        self.assertEqual(job['progress']['stage'],'waiting_retry')
        self.assertEqual(job['failure']['code'],'server_is_overloaded')
        self.assertEqual(self.host.request('api/report?id='+identity)['attempts'][-1]['diagnostics']['failure'],job['failure'])
        state=self.host.state
        self.host.close()
        self.host=Host(state=state)
        self.addCleanup(self.host.close)
        self.assertEqual(self.host.request('api/jobs')['jobs'][0]['failure'],job['failure'])
        self.assertEqual(len(self.host.executions),0)

    def test_completed_result_survives_eof_drain_timeout(self):
        self.config(lowConfidencePercent=0,degradedPercent=100,timeoutSeconds=1)
        identity=self.submit();original=self.host.callback;reads=[]
        def callback(method,p,body):
            result,payload=original(method,p,body)
            if method=='host.model.stream_read':
                reads.append(True)
                if len(reads)>1:self.host.callback_response_delay=3
                result['end']=False
            return result,payload
        self.host.callback=callback;self.host.tick()
        report=self.host.request('api/report?id='+identity)
        self.assertEqual(report['status'],'completed');self.assertFalse(report['attempts'][0]['diagnostics']['partial'])
        self.assertEqual(len(reads),2);self.assertEqual(self.host.closes,1)
        self.assertEqual(report['attempts'][0]['diagnostics']['kind'],'completed')

    def test_batch_continues_in_same_callback_after_confirmed_move(self):
        self.host.additional_accounts=[{'id':'acct-two','name':'second','provider':'openai','enabled':True,'status':'normal','planType':'plus','groups':[]}]
        self.confirmed_config(autoMoveGroup=True,targetGroupId='group-degraded')
        ids=self.host.request('api/submit',{'accountIds':['acct-test','acct-two'],'requestId':'continuous-batch'})['submitted']
        original=self.host.callback;order=[]
        def callback(method,p,body):
            # Parallel waves start peer probes before the first verdict's
            # account action finishes; both actions still complete inside
            # this callback before the reports are read.
            if method=='host.model.execute_stream':order.append(p['account_id'])
            return original(method,p,body)
        self.host.callback=callback;self.host.tick()
        self.assertEqual(len(self.host.executions),2)
        for identity in ids:
            report=self.host.request('api/report?id='+identity)
            self.assertEqual(report['verdict'],'degraded');self.assertEqual(report['groupState'],'moved')
        self.assertEqual(sorted(order),['acct-test','acct-two'])
        self.assertEqual(self.host.move_calls,1) # Mock memberships are shared, so the second move is already satisfied.

    def test_cancelled_maintenance_recovers_pending_probes(self):
        self.host.additional_accounts=[{'id':'acct-two','name':'second','provider':'openai','enabled':True,'status':'normal','groups':[]}]
        self.config(lowConfidencePercent=0,degradedPercent=100,maxConcurrency=2)
        ids=self.host.request('api/submit',{'accountIds':['acct-test','acct-two'],'requestId':'cancel-recovery'})['submitted']
        original=self.host.callback;delayed=False
        def callback(method,p,body):
            nonlocal delayed
            result=original(method,p,body)
            if (not delayed and method=='host.state.put' and p['namespace']=='jobs'
                    and p['value'].get('pendingProbe') and p['value'].get('accountId')=='acct-two'):
                delayed=True;self.host.callback_response_delay=8.5
            return result
        self.host.callback=callback
        with self.assertRaises(AssertionError) as cancelled:
            self.host.tick(budget_ms=8000)
        self.assertIn('timed out',str(cancelled.exception))
        before=len(self.host.executions)
        self.host.tick()
        for identity in ids:
            report=self.host.request('api/report?id='+identity)
            self.assertEqual(report['status'],'interrupted')
            self.assertFalse(report['pendingProbe'])
            self.assertIn('中断',report['message'])
        # An uncertain in-flight probe must not be silently resent.
        self.assertEqual(len(self.host.executions),before)

    def test_slow_move_defers_to_next_callback_without_duplicate_update(self):
        self.confirmed_config(autoMoveGroup=True,targetGroupId='group-degraded')
        identity=self.submit();original=self.host.callback
        def callback(method,p,body):
            result=original(method,p,body)
            if method=='host.http.dispatch' and '/accounts/batch-update' in p['uri']:
                self.host.callback_response_delay=20
            return result
        self.host.callback=callback;started=time.monotonic();self.host.tick(budget_ms=10000)
        report=self.host.request('api/report?id='+identity)
        self.assertLess(time.monotonic()-started,10)
        # The idempotent update completed host-side, but its response missed
        # this callback. Keep the action pending instead of reporting failure.
        self.assertEqual(report['groupState'],'pending');self.assertIsNone(report['groupError'])
        self.assertEqual(self.host.move_calls,1)
        self.host.tick()
        self.assertEqual(self.host.request('api/report?id='+identity)['groupState'],'moved')
        self.assertEqual(self.host.move_calls,1);self.assertEqual(len(self.host.executions),1)

    def test_dispatch_starts_without_maintenance_and_ignores_overlapping_dispatch(self):
        self.arm_due_schedule(lowConfidencePercent=0,degradedPercent=100)
        identity=self.submit()
        progress=self.host.request('api/progress')
        self.assertTrue(progress['dispatchReady'])
        self.assertEqual(self.host.executions,[])
        original=self.host.callback
        def callback(method,p,body):
            if method=='host.model.stream_read':
                self.assertFalse(self.host.request('api/progress')['dispatchReady'])
                self.host.request('api/dispatch',{})
            return original(method,p,body)
        self.host.callback=callback
        self.host.request('api/dispatch',{})
        self.host.request('api/dispatch',{})
        self.assertEqual(self.host.request('api/report?id='+identity)['status'],'completed')
        self.assertEqual(len(self.host.executions),1)
        self.assertEqual(self.host.request('api/jobs')['nextDue'],1)
        self.assertFalse(self.host.error_log_queries)
        self.assertFalse(self.host.request('api/progress')['dispatchReady'])

    def test_dispatch_retries_after_delay_in_same_call(self):
        self.config(failureRetries=1,retryDelaySeconds=1,lowConfidencePercent=0,degradedPercent=100)
        identity=self.submit()
        original=self.host.callback
        starts=[]
        def callback(method,p,body):
            if method=='host.model.execute_stream':
                starts.append(time.monotonic())
            if method=='host.model.stream_read' and len(starts)==1:
                raise SimulatedFault('upstream temporarily unavailable status=503')
            return original(method,p,body)
        self.host.callback=callback
        self.host.request('api/dispatch',{})
        self.assertEqual(len(starts),2)
        self.assertGreaterEqual(starts[1]-starts[0],0.99)
        self.assertLess(starts[1]-starts[0],4)
        self.assertEqual(self.host.request('api/report?id='+identity)['status'],'completed')
        self.host.tick()
        self.assertEqual(len(starts),2)

    def test_maintenance_continues_challenges_and_zero_delay_retest_fairly(self):
        self.host.additional_accounts=[{'id':'acct-two','name':'second','provider':'openai','enabled':True,'status':'normal','groups':[]}]
        self.config(challengesPerRound=3,maxConcurrency=1,lowConfidencePercent=100,
                    degradedPercent=100,lowConfidenceRetries=1,retryDelaySeconds=0)
        ids=['acct-test','acct-two']
        self.host.request('api/submit',{'accountIds':ids,'requestId':'three'})
        self.host.tick(budget_ms=self.host.call_budgets['maintenance'])
        self.assertEqual([req['account_id'] for req,_ in self.host.executions],ids*6)
        for job in self.host.request('api/jobs')['jobs']:
            self.assertEqual((job['status'],job['roundCount']),('completed',2))
        self.assertEqual(len(self.host.error_log_queries),1)

    def test_dispatch_cancelled_by_host_does_not_replay_uncertain_request(self):
        self.config(maxConcurrency=1,lowConfidencePercent=0,degradedPercent=100)
        self.host.additional_accounts=[{'id':'acct-two','name':'second','provider':'openai','enabled':True,'status':'normal','groups':[]}]
        ids=self.host.request('api/submit',{'accountIds':['acct-test','acct-two'],'requestId':'disconnect'})['submitted']
        call=self.host.start_call('management.handle',{'method':'POST','path':'api/dispatch','query':'',
            'content_type':'application/json','headers':[]},raw({}),timeout_ms=self.host.call_budgets['management'])
        while True:
            meta,data,body=self.host.receive()
            self.assertEqual(meta['type'],'callback')
            if meta['method']=='host.model.stream_read':
                self.host.send({'type':'cancel','id':call})
                break
            result,out=self.host.callback(meta['method'],data,body)
            self.host.send({'type':'result','id':meta['id']},result,out)
        meta,_,_=self.host.receive()
        self.assertEqual((meta['type'],meta['id']),('cancelled',call))
        self.host.tick(budget_ms=self.host.call_budgets['maintenance'])
        self.assertEqual([self.host.request('api/report?id='+i)['status'] for i in ids],['interrupted','completed'])
        self.assertEqual([req['account_id'] for req,_ in self.host.executions],['acct-test','acct-two'])

    def test_dispatch_refills_idle_slot_before_slow_peer_finishes(self):
        ids=['acct-test','acct-two','acct-three']
        self.host.additional_accounts=[{'id':i,'name':i,'provider':'openai','enabled':True,'status':'normal','groups':[]} for i in ids[1:]]
        self.config(maxConcurrency=2,lowConfidencePercent=0,degradedPercent=100)
        self.host.request('api/submit',{'accountIds':ids,'requestId':'refill'})
        original=self.host.callback
        delayed=False
        def callback(method,p,body):
            nonlocal delayed
            if method=='host.model.execute_stream' and not delayed:
                delayed=True
                self.host.callback_response_delay=1.5
            if method=='host.model.execute_stream' and p['account_id']=='acct-three':
                self.assertTrue(self.host.timers[0].is_alive())
                jobs=[j['value'] for (ns,_),j in self.host.state.items() if ns=='jobs']
                self.assertEqual(sum(j['pendingProbe'] for j in jobs),2)
                self.assertEqual(sum(j['status']=='completed' for j in jobs),1)
            return original(method,p,body)
        self.host.callback=callback
        self.host.request('api/dispatch',{})
        self.assertEqual(len(self.host.executions),3)
        self.assertTrue(all(j['status']=='completed' for j in self.host.request('api/jobs')['jobs']))

    def test_retry_due_without_snapshot_change_allows_fresh_dispatch(self):
        self.config(retryDelaySeconds=1,failureRetries=1,lowConfidencePercent=0,degradedPercent=100)
        identity=self.submit()
        self.host.fail_model=True
        self.host.tick(budget_ms=30000)
        waiting=self.host.request('api/progress')
        self.assertFalse(waiting['dispatchReady'])
        self.assertEqual(len(self.host.executions),1)
        time.sleep(1.1)
        ready=self.host.request('api/progress?since='+waiting['revision'])
        self.assertFalse(ready['changed'])
        self.assertTrue(ready['dispatchReady'])
        self.host.fail_model=False
        self.host.request('api/dispatch',{})
        self.assertEqual(self.host.request('api/report?id='+identity)['status'],'completed')
        self.assertEqual(len(self.host.executions),2)

    def test_maintenance_waits_for_accounts_lock_instead_of_skipping(self):
        self.config(lowConfidencePercent=0,degradedPercent=100)
        identity=self.submit()
        original=self.host.callback
        overlapping=[]
        def callback(method,p,body):
            if not overlapping:
                self.assertEqual(method,'host.http.dispatch')
                overlapping.append(self.host.start_call('plugin.reconcile',stage='maintenance',timeout_ms=180000))
                self.host.callback_response_delay=0.1
            return original(method,p,body)
        self.host.callback=callback
        self.host.request('api/accounts')
        self.host.finish_call(overlapping[0],'plugin.reconcile')
        self.assertEqual(self.host.request('api/report?id='+identity)['status'],'completed')
        self.assertEqual(len(self.host.executions),1)

    def test_retry_sleep_releases_lock_and_cancel_wakes_maintenance(self):
        self.config(failureRetries=1,retryDelaySeconds=10)
        identity=self.submit()
        self.host.fail_model=True
        call=self.host.start_call('plugin.reconcile',stage='maintenance',timeout_ms=180000)
        while True:
            meta,data,body=self.host.receive()
            self.assertEqual(meta['type'],'callback')
            try:
                result,out=self.host.callback(meta['method'],data,body)
            except SimulatedFault as e:
                self.host.send({'type':'error','id':meta['id'],'error':{'code':'rejected','message':str(e),'send_state':'not_sent'}})
                continue
            self.host.send({'type':'result','id':meta['id']},result,out)
            if meta['method']=='host.state.put' and data['value'].get('nextAt',0)>0:
                break
        self.assertEqual(self.host.request('api/progress')['jobs'][0]['progress']['stage'],'waiting_retry')
        started=time.monotonic()
        self.host.request('api/accounts')
        self.host.request('api/cancel',{'id':identity})
        self.host.finish_call(call,'plugin.reconcile')
        self.assertLess(time.monotonic()-started,3)
        self.assertEqual(len(self.host.executions),1)
        self.assertEqual(self.host.request('api/report?id='+identity)['status'],'cancelled')

    def test_registration_and_queries(self):
        _,payload=self.host.call('management.register',stage='registration',timeout_ms=5000);registration=json.loads(payload);self.assertIn('api/report',[r['path'] for r in registration['routes']])
        self.assertIn(('POST','api/dispatch'),[(r['method'],r['path']) for r in registration['routes']])
        self.assertEqual(self.host.request('api/accounts')['accounts'][0]['groups'][0]['id'],'group-test')
        self.assertIn('gpt-6.1-sol',self.host.request('api/models?keyId=key-test')['models'])
    def test_batch_delete_history_skips_active_and_keeps_legacy_id(self):
        self.host.additional_accounts=[{'id':'acct-two','name':'second-account','provider':'openai','enabled':True,'status':'normal','planType':'plus','groups':[]}]
        self.config(lowConfidencePercent=0,degradedPercent=100)
        first=self.submit()
        second=self.host.request('api/submit',{'accountIds':['acct-two'],'requestId':'submit-two'})['submitted'][0]
        self.host.tick(2)
        for identity in [first,second]:
            self.assertEqual(self.host.request('api/report?id='+identity)['status'],'completed')
        active=self.host.request('api/submit',{'accountIds':['acct-test'],'requestId':'submit-active'})['submitted'][0]
        result=self.host.request('api/delete',{'ids':[first,second,active,first]})
        self.assertEqual(result,{'deleted':2,'skipped':1})
        self.assertEqual([j['id'] for j in self.host.request('api/jobs')['jobs']],[active])
        self.assertNotIn(('jobs',first),self.host.state);self.assertNotIn(('jobs',second),self.host.state)
        self.host.request('api/report?id='+first,ok=False)
        self.host.request('api/delete',{'id':active},ok=False)
        self.host.request('api/cancel',{'id':active})
        self.assertEqual(self.host.request('api/delete',{'id':active}),{'ok':True,'deleted':1,'skipped':0})
        self.assertNotIn(('jobs',active),self.host.state)
        self.assertNotIn(active,self.host.request('api/bootstrap')['jobs'])
    def seed_timeline(self,count):
        self.config(probeMode='audio');key=self.submit();state=self.host.state
        seed=state['jobs',key]['value'];seed.update(status='completed',verdict='no_match',createdAt=1,finishedAt=2)
        control=state['control','main']['value'];control.pop('tieredHistory',None);control['config']['retentionPerAccount']=10
        for i in range(2,count+1):
            job=copy.deepcopy(seed);job.update(id=f'j-time-{i}',createdAt=i,finishedAt=i+1)
            control['jobIds'].append(job['id']);state['jobs',job['id']]=dict(value=job,version=1,schema_version=1)
        self.restart_lease()

    def test_timeline_rolling_and_lazy_load(self):
        self.seed_timeline(105);self.host.tick();self.restart_lease();h=self.host
        self.assertEqual(h.request('api/bootstrap')['config']['retentionPerAccount'],100)
        self.assertEqual(len(h.request('api/jobs')['jobs']),3)
        self.assertFalse(any(ns=='timeline' for ns,_ in h.reads))
        path='api/timeline?accountId=acct-test';rows=h.request(path)['rows']
        self.assertEqual([r['createdAt'] for r in rows],list(range(105,5,-1)))
        self.assertEqual(sum(bool(r.get('summaryOnly')) for r in rows),97)
        self.assertEqual(h.request('api/timeline?accountId=other')['rows'],[])
        from urllib.parse import urlencode
        trends=h.request('api/trends?'+urlencode({'ids':json.dumps(['acct-test','other'])}))['trends']
        self.assertEqual([r['createdAt'] for r in trends['acct-test']],list(range(102,92,-1)))
        self.assertEqual(trends['other'],[]);self.assertNotIn('message',trends['acct-test'][0])
        h.request('api/trends?'+urlencode({'ids':json.dumps(['acct-test']*21)}),ok=False)
        h.request('api/report?id=j-time-6',ok=False);h.request('api/report?id=j-time-105')
        self.fast_submit('newest');h.tick(2);rows=h.request(path)['rows']
        self.assertEqual((len(rows),rows[-1]['createdAt']),(100,7))
        h.request('api/delete',{'id':rows[0]['id']});self.assertEqual(len(h.request(path)['rows']),99)
        self.config(retentionPerAccount=10);self.restart_lease();self.assertEqual(len(self.host.request(path)['rows']),10)
        self.config(retentionPerAccount=100);self.assertEqual(len(self.host.request(path)['rows']),10)

    def test_timeline_failed_write_and_interrupted_deletion(self):
        self.seed_timeline(7);h=self.host;h.fail_put=lambda k,v:k[0]=='timeline'
        with self.assertRaises(AssertionError):h.tick()
        self.assertEqual(sum(ns=='jobs' for ns,_ in h.state),7)
        self.restart_lease();h=self.host;original=h.callback
        def fail(method,p,body):
            if method=='host.state.delete' and p['namespace']=='jobs':raise SimulatedFault('interrupted')
            return original(method,p,body)
        h.callback=fail
        with self.assertRaises(AssertionError):h.tick()
        self.restart_lease();self.host.tick();rows=self.host.request('api/timeline?accountId=acct-test')['rows']
        self.assertEqual([r['createdAt'] for r in rows],list(range(7,0,-1)))
        self.assertEqual(sum(bool(r.get('summaryOnly')) for r in rows),4)

    def test_capacity_schedule_reserves_room_before_submission(self):
        self.config(probeMode='candy',triggerErrorCodes=[],maxConcurrency=16,timeoutSeconds=10)
        active=self.submit();state=self.host.state;control=state['control','main']['value']
        seed=state['jobs',active]['value'];seed.update(nextAt=int(time.time()*1000)+3600000,createdAt=1)
        ids=self.pool(247);control['config']['schedule'].update(enabled=True,scope='ids',accountIds=ids)
        control.update(nextDue=1,scheduleError='previous error')
        # 1829 occupied slots / 334 distinct accounts. Protect 9 outstanding jobs.
        seed['accountId']='busy-0'
        for i in range(1,1829):
            j=copy.deepcopy(seed);key=f'j-cap-{i:04d}';j.update(id=key,createdAt=i+1)
            if i<9:j['accountId']=f'busy-{i}'
            else:j.update(accountId=f'old-{i%325}',status='completed',verdict='no_match',finishedAt=i+2,nextAt=0)
            control['jobIds'].append(key);state['jobs',key]=dict(value=j,version=1,schema_version=1)
        self.restart_lease();self.pool(247);self.candy_replies(*(['21']*247));self.host.tick(budget_ms=170000)
        state=self.host.state;ctrl=state['control','main']['value'];jobs=[v['value'] for (ns,_),v in state.items() if ns=='jobs']
        self.assertIsNone(ctrl['scheduleError']);self.assertEqual(len(jobs),9+325*3+247)
        self.assertEqual(set(ctrl['jobIds']),{j['id'] for j in jobs})
        self.assertEqual(len([j for j in jobs if j['source']=='schedule']),247)
        self.assertEqual(len(self.host.executions),247)
        self.assertIn(active,ctrl['jobIds']);self.assertTrue(all(f'j-cap-{i:04d}' in ctrl['jobIds'] for i in range(1,9)))
        self.assertNotIn('j-cap-0009',ctrl['jobIds']);self.assertIn('j-cap-1828',ctrl['jobIds'])
        self.assertEqual(len({j['accountId'] for j in jobs if j['source']!='schedule'}),334)
        self.restart_lease();self.assertEqual(len(self.host.request('api/jobs')['jobs']),9+325*3+247)

    def test_capacity_byte_limit_and_replay(self):
        self.config(probeMode='candy',retentionPerAccount=100)
        original=self.submit();state=self.host.state;ctrl=state['control','main']['value']
        seed=state['jobs',original]['value'];seed.update(status='completed',verdict='no_match',createdAt=1,finishedAt=2)
        # Fill to just below the byte watermark with only 81 reports, oldest is a replay.
        for n in range(80):
            key=f'j-large-{n:02d}';j=copy.deepcopy(seed);j.update(id=key,createdAt=n+3,finishedAt=n+4,accountId='other')
            state['jobs',key]=dict(value=j,version=1,schema_version=1);ctrl['jobIds'].append(key)
        used=sum(len(raw(v['value'])) for (ns,_),v in state.items() if ns=='jobs')
        pad=(12*1024*1024-used-5000)//80
        for n in range(80):state['jobs',f'j-large-{n:02d}']['value']['message']+='X'*pad
        self.restart_lease();ids=self.pool(25)
        req=dict(requestId='submit-one',accountIds=ids)
        result=self.host.request('api/submit',req)['submitted'];self.assertEqual(result[0],original)
        self.assertEqual(len(result),25);self.assertEqual(self.host.request('api/submit',req)['submitted'],result)
        self.assertNotIn(('jobs','j-large-00'),self.host.state);self.assertIn(('jobs','j-large-79'),self.host.state)
        self.assertIn(('jobs',original),self.host.state)
        self.assertLessEqual(sum(len(raw(v['value'])) for (ns,_),v in self.host.state.items() if ns=='jobs'),12*1024*1024)

    def test_capacity_cannot_fit_without_removing_active(self):
        self.config(probeMode='candy');seed=self.submit();state=self.host.state
        for n in range(1999):
            j=copy.deepcopy(state['jobs',seed]);key=f'j-busy-{n:04d}'
            j['value'].update(id=key,accountId=f'busy-{n}')
            if n==0:j['value'].update(status='completed',verdict='no_match',finishedAt=1000)
            state['jobs',key]=j;state['control','main']['value']['jobIds'].append(key)
        self.restart_lease();ids=self.pool(3);before=set(self.host.state)
        err=self.host.request('api/submit',dict(accountIds=ids[1:],requestId='too-many'),ok=False)
        self.assertIn('本批新增 2 条',str(err));self.assertEqual(set(self.host.state),before)
        self.assertEqual(len(self.host.state['control','main']['value']['jobIds']),2000)
        self.assertFalse(self.host.executions)

    def test_capacity_interrupted_delete_does_not_leak_slots(self):
        self.config(probeMode='candy');ids=self.pool(3)
        jobs=self.host.request('api/submit',dict(accountIds=ids,requestId='delete-test'))['submitted']
        self.candy_replies('21','21','21');self.host.tick();original=self.host.callback;deleted=[]
        def callback(method,p,body):
            if method=='host.state.delete' and p['namespace']=='jobs':
                if deleted:raise SimulatedFault('delete interrupted')
                deleted.append(p['key'])
            return original(method,p,body)
        self.host.callback=callback;self.host.request('api/delete',dict(ids=jobs),ok=False)
        self.restart_lease();state=self.host.state
        self.assertEqual(set(state['control','main']['value']['jobIds']),set(jobs)-set(deleted))
        self.assertEqual({k for ns,k in state if ns=='jobs'},set(jobs)-set(deleted))
        self.assertFalse(self.host.executions)

    def test_history_keeps_latest_records_per_account(self):
        self.config(lowConfidencePercent=0,degradedPercent=100)
        identity=self.submit();self.host.tick()
        self.assertEqual(self.host.request('api/report?id='+identity)['status'],'completed')
        self.host.close();state=copy.deepcopy(self.host.state)
        template=copy.deepcopy(state[('jobs',identity)]['value'])
        for key in ['samples','challenges','attempts','rounds']:template[key]=[]
        now_ms=int(time.time()*1000);ids=[]
        for i in range(500):
            job_id=f'j-history-{i:04d}';job=copy.deepcopy(template)
            job.update(id=job_id,status='completed',verdict='no_match',message='历史记录',createdAt=now_ms-100000+i,finishedAt=now_ms-50000+i)
            state[('jobs',job_id)]={'value':job,'version':1,'schema_version':1};ids.append(job_id)
        state[('control','main')]['value']['jobIds'].extend(ids)
        old=ids[0];newest=ids[-1]
        self.host=Host(state=state);self.addCleanup(self.host.close)
        self.assertEqual(len(self.host.request('api/bootstrap')['jobs']),501)
        submitted=self.host.request('api/submit',{'accountIds':['acct-test'],'requestId':'after-500-history'})['submitted'][0]
        # The active submission is separate from the 100 completed checks: 3 full + 97 compact.
        self.assertNotIn(('jobs',old),self.host.state);self.assertIn(('jobs',newest),self.host.state)
        self.host.request('api/report?id='+old,ok=False)
        jobs=self.host.request('api/jobs')['jobs']
        self.assertCountEqual([j['id'] for j in jobs],[submitted,identity,*ids[-2:]])
        rows=self.host.request('api/timeline?accountId=acct-test')['rows']
        self.assertEqual([r['id'] for r in rows],[identity,*reversed(ids[-99:])])
        self.assertEqual([bool(r.get('summaryOnly')) for r in rows],[False]*3+[True]*97)

    def test_large_history_management_responses_stay_within_host_limit(self):
        self.config(lowConfidencePercent=0,degradedPercent=100)
        identity=self.submit();self.host.tick(2)
        self.host.close();state=copy.deepcopy(self.host.state)
        template=state[('jobs',identity)]['value']
        now_ms=int(time.time()*1000);ids=[]
        for i in range(1200):
            job_id=f'large-history-{i:04d}';job=copy.deepcopy(template)
            job.update(id=job_id,message='历史检测结果与错误详情'*60,createdAt=now_ms-100000+i,finishedAt=now_ms-50000+i)
            state[('jobs',job_id)]={'value':job,'version':1,'schema_version':1};ids.append(job_id)
        state[('control','main')]['value']['jobIds']=[identity,*ids]
        self.host=Host(state=state);self.addCleanup(self.host.close)
        expected=[*reversed(ids),identity]
        for path in ['api/bootstrap','api/jobs','api/progress']:
            result=self.host.request(path)
            self.assertEqual([j['id'] for j in result['jobs']],expected)
        unchanged=self.host.request('api/progress?since='+result['revision'])
        self.assertFalse(unchanged['changed']);self.assertIsNone(unchanged['jobs'])
        self.assertEqual(self.host.request('api/report?id='+ids[-1])['message'],'历史检测结果与错误详情'*60)
        self.assertEqual(len(self.host.state),len(state))
        _,payload=self.host.call('management.handle',{'method':'GET','path':'api/jobs','query':'','content_type':None,'headers':[]})
        page=json.loads(payload)['pagination']
        self.host.request('api/delete',{'id':ids[-1]})
        data,payload=self.host.call('management.handle',{'method':'GET','path':'api/jobs',
            'query':urlencode({'pageOffset':page['nextOffset'],'pageSnapshot':page['snapshot']}),
            'content_type':None,'headers':[]})
        self.assertEqual(data['status'],409)
        self.assertEqual(json.loads(payload)['error']['code'],'pagination_changed')
        self.assertEqual(len(self.host.request('api/jobs')['jobs']),1200)

    def test_account_page_admin_http_errors(self):
        original=self.host.callback
        replies=[]
        calls=[]
        def callback(method,p,body):
            if method=='host.http.dispatch' and p['uri'].startswith('/api/admin/accounts?'):
                self.assertEqual(p['timeout_ms'],15000)
                calls.append(p['uri'])
                if replies:
                    status,payload=replies.pop(0)
                    source={'kind':'handle','handle':self.host.stream(payload)} if payload else {'kind':'empty'}
                    return {'status':status,'version':'HTTP/1.1','headers':[],'body':source,'response':None,'session':False},b''
            return original(method,p,body)
        self.host.callback=callback
        self.pool(101)
        result=self.host.request('api/accounts?offset=0')
        self.assertEqual(result['accounts'][0]['id'],'acct-test')
        self.assertEqual(result['nextOffset'],25)
        self.assertEqual(calls,['/api/admin/accounts?page=1&pageSize=25'])
        for status,payload,expected,count in [
            (408,b'','超时（HTTP 408）',1),
            (504,b'<html>private</html>','超时（HTTP 504）',1),
            (403,b'','失败（HTTP 403）',1),
            (200,b'','空响应',1),
            (200,b'<html>private</html>','JSON 格式无效',1),
            (200,b'{','JSON 不完整',1),
        ]:
            with self.subTest(status=status,expected=expected):
                calls.clear()
                replies[:]=[(status,payload)]*count
                error=self.host.request('api/accounts?offset=0',ok=False)['error']
                if status in (408,504):self.assertEqual(error['code'],'host_timeout')
                message=error['message']
                self.assertIn(expected,message)
                self.assertNotIn('private',message)
                self.assertEqual(len(calls),count)

    def test_account_page_ui_snapshot(self):
        expected=self.pool(500)
        def load(token,refresh=False):
            rows=[];offset=0
            while offset is not None:
                suffix='&refresh=1' if refresh and offset==0 else ''
                part=self.host.request(f'api/accounts?limit=50&offset={offset}&sync={token}{suffix}')
                rows.extend(part['accounts']);offset=part['nextOffset']
            self.assertEqual([r['id'] for r in rows],expected)
            self.assertGreater(part['syncedAt'],0)
            return rows[0]['enabled']
        self.assertTrue(load('first'))
        self.assertEqual(len(self.host.account_pages),10)
        self.host.account_pages.clear();self.host.enabled=False
        self.assertTrue(load('reopen'))
        self.assertEqual(self.host.account_pages,[])
        self.host.request('api/accounts?limit=50&offset=0&refresh=1&sync=aborted')
        self.assertTrue(load('still-complete'))
        self.assertEqual(self.host.account_pages,[1])
        self.host.account_pages.clear()
        self.assertFalse(load('manual',True))
        self.assertEqual(len(self.host.account_pages),10)
        self.host.account_pages.clear()
        self.assertFalse(load('after-refresh'))
        self.assertEqual(self.host.account_pages,[])
        self.host.enabled=True
        self.assertTrue(self.host.request('api/accounts')['accounts'][0]['enabled'])

    def test_account_page_adaptive_offset(self):
        expected=self.pool(500)
        for adaptive in (False,True):
            got=[];offset=0;self.host.account_pages.clear()
            while offset is not None:
                size=10 if adaptive and offset>=150 else 50
                data=self.host.request(f'api/accounts?offset={offset}&limit={size}')
                self.assertEqual(len(data['accounts']),size)
                got.extend(row['id'] for row in data['accounts'])
                offset=data['nextOffset']
            self.assertEqual(got,expected)
            self.assertEqual(self.host.account_pages,[1,2,3,*range(16,51)] if adaptive else list(range(1,11)))
        self.host.request('api/accounts?offset=0&limit=100',ok=False)

    def test_large_account_page_stays_within_host_limit(self):
        self.host.additional_accounts=[{'id':f'large-account-{i:04d}','name':'长账户名称'*200,
            'provider':'openai','enabled':True,'status':'normal','planType':'plus','groups':[]}
            for i in range(499)]
        accounts=[];offset=0
        while offset is not None:
            page=self.host.request(f'api/accounts?offset={offset}')
            self.assertEqual(len(page['accounts']),25)
            accounts.extend(page['accounts']);offset=page['nextOffset']
        self.assertEqual(len(accounts),500)
        self.assertEqual(len({a['id'] for a in accounts}),500)

    def test_binding_idempotency_and_completed_scoring(self):
        self.config(degradedModels=['gpt-5.6-luna'],lowConfidencePercent=0,degradedPercent=100)
        identity=self.submit();self.assertEqual(identity,self.submit());self.host.tick()
        report=self.host.request('api/report?id='+identity)
        self.assertEqual(len(report['rounds']),1);self.assertEqual(len(self.host.executions),1);self.assertFalse(report['config']['autoDisable']);self.assertEqual(self.host.disable_calls,0)
        packed=self.host.bank;packed=struct.pack('<I',len(packed))+packed+self.host.detector
        self.assertEqual(report['bankHash'],hashlib.sha256(packed).hexdigest())
    def test_batch_retests_keep_each_account_route(self):
        self.host.additional_accounts=[{'id':'acct-proxy-two','name':'second-account','provider':'openai','enabled':True,'status':'normal','planType':'plus','groups':[],'outboundProxyId':'proxy-two'}]
        self.config(lowConfidencePercent=100,degradedPercent=100,lowConfidenceRetries=1)
        ids=self.host.request('api/submit',{'accountIds':['acct-test','acct-proxy-two'],'requestId':'batch-routes'})['submitted']
        self.host.tick(20)
        for job_id,account_id in zip(ids,['acct-test','acct-proxy-two']):
            report=self.host.request('api/report?id='+job_id)
            self.assertEqual(report['status'],'completed');self.assertEqual(len(report['rounds']),2)
            executions=[params for params,_ in self.host.executions if params['account_id']==account_id]
            self.assertEqual(len(executions),2)
            for params in executions:
                self.assertEqual(params['provider'],'openai')
                self.assertEqual(set(params),{'account_id','client_key_id','model','protocol','operation','provider'})
    def test_default_timeout_allows_response_after_twenty_seconds(self):
        c=self.config(lowConfidencePercent=0,degradedPercent=100);self.assertEqual(c['timeoutSeconds'],120)
        # Isolate the configured request timeout from cold extraction, which
        # also consumes the host's 30-second budget (covered by artifact tests).
        self.host.request('api/submit',{'accountIds':['acct-test'],'requestId':'timeout-warmup'});self.host.tick()
        self.host.model_read_delay=21;identity=self.submit();self.host.tick()
        report=self.host.request('api/report?id='+identity)
        self.assertEqual(len(report['attempts']),1);self.assertIsNone(report['attempts'][0]['error'])
        if report['status']=='running':
            self.assertFalse(report['pendingProbe']);self.assertEqual(len(report['samples']),1)
            self.host.tick();report=self.host.request('api/report?id='+identity)
        self.assertEqual(len(self.host.executions),2) # Warmup + one slow probe; scoring never replays it.
        self.assertEqual(report['status'],'completed');self.assertEqual(len(report['rounds']),1);self.assertEqual(self.host.closes,0)
    def test_rpc_v7_cooperative_scheduling_and_callback_consumption(self):
        self.assertEqual(self.host.protocol_version,9)
        self.config(lowConfidencePercent=0,degradedPercent=100)
        identity=self.submit();self.host.callback_response_delay=0.05
        self.host.tick(2)
        self.assertEqual(self.host.request('api/report?id='+identity)['status'],'completed')
        kinds={message['type'] for message in self.host.scheduling}
        self.assertEqual(kinds,{'suspend','resume','callback_consumed'})
        self.assertFalse(self.host.pending_callbacks)
        self.assertFalse(self.host.suspended)
        self.assertEqual(len(self.host.executions),1)

    def test_declared_budget_allows_parallel_responses_after_thirty_seconds(self):
        self.assertEqual(self.host.protocol_version,9)
        self.assertEqual(self.host.call_budgets,{'maintenance':180000,'management':170000})
        self.config(lowConfidencePercent=0,degradedPercent=100,maxConcurrency=4)
        ids=['acct-test',*[f'acct-long-{i}' for i in range(3)]]
        self.host.additional_accounts=[{'id':i,'name':i,'provider':'openai','enabled':True,'status':'normal','groups':[]} for i in ids[1:]]
        submitted=self.host.request('api/submit',{'accountIds':ids,'requestId':'parallel-after-thirty'})['submitted']
        self.host.model_response_delay=31
        self.host.tick(budget_ms=self.host.call_budgets['maintenance'])
        for identity in submitted:
            report=self.host.request('api/report?id='+identity)
            self.assertEqual(report['status'],'completed')
            self.assertEqual(len(report['attempts']),1)
            self.assertIsNone(report['attempts'][0]['error'])
            diagnostics=report['attempts'][0]['diagnostics']
            self.assertGreaterEqual(diagnostics['elapsedMs'],31000)
            self.assertGreaterEqual(diagnostics['budgetMs'],119000)
            self.assertLessEqual(diagnostics['budgetMs'],120000)
        self.assertEqual(len(self.host.executions),4)
        self.assertEqual(self.host.closes,0)

    def test_declared_budget_allows_response_after_old_sdk_cap(self):
        self.config(timeoutSeconds=150,lowConfidencePercent=0,degradedPercent=100)
        identity=self.submit();self.host.model_response_delay=121
        self.host.tick(budget_ms=self.host.call_budgets['maintenance'])
        report=self.host.request('api/report?id='+identity)
        self.assertEqual(report['status'],'completed')
        self.assertEqual(len(report['attempts']),1)
        self.assertIsNone(report['attempts'][0]['error'])
        self.assertGreaterEqual(report['attempts'][0]['diagnostics']['elapsedMs'],121000)
        self.assertGreaterEqual(report['attempts'][0]['diagnostics']['budgetMs'],149000)
        self.assertEqual(len(self.host.executions),1)
        self.assertEqual(self.host.closes,0)

    def test_late_response_scores_in_same_callback(self):
        # A response at 28.7s must use the extended request window and score
        # immediately, without waiting for another maintenance callback.
        self.config(lowConfidencePercent=0,degradedPercent=100)
        self.host.request('api/submit',{'accountIds':['acct-test'],'requestId':'waiting-score-warmup'});self.host.tick()
        for _ in range(4):
            if all(j['status'] not in ('queued','running') for j in self.host.request('api/jobs')['jobs']):break
            self.host.tick()
        identity=self.submit();self.host.model_read_delay=28.7
        self.host.tick()
        report=self.host.request('api/report?id='+identity)
        self.assertEqual(report['status'],'completed')
        self.assertEqual(len(report['attempts']),1);self.assertIsNone(report['attempts'][0]['error']);self.assertEqual(len(report['rounds']),1)
        self.assertGreater(report['attempts'][0]['diagnostics']['budgetMs'],28500)
        self.assertLessEqual(report['attempts'][0]['diagnostics']['budgetMs'],29400)
        self.host.model_read_delay=0;self.host.tick()
        report=self.host.request('api/report?id='+identity)
        self.assertEqual(report['status'],'completed');self.assertEqual(len(report['rounds']),1)
        self.assertEqual(len(self.host.executions),2) # Warmup + one slow probe; scoring never replays it.
    def test_detection_finishes_without_usage_queries(self):
        self.config(lowConfidencePercent=0,degradedPercent=100)
        identity=self.submit();self.host.tick(2)
        report=self.host.request('api/report?id='+identity)
        self.assertEqual(report['status'],'completed')
        self.assertNotIn('usage',report)
        self.assertNotIn('usage',self.host.request('api/jobs')['jobs'][0])
        self.assertNotIn('usage',self.host.request('api/progress')['jobs'][0])
        self.assertNotIn('usage',report['attempts'][0])
        self.assertNotIn('costCheckedAt',report['attempts'][0])
        self.host.request('api/costs',{'ids':[identity]},ok=False)

    def test_legacy_usage_fields_do_not_break_history_after_restart(self):
        self.config(lowConfidencePercent=0,degradedPercent=100)
        identity=self.submit();self.host.tick(2)
        before=self.host.request('api/report?id='+identity)
        state=copy.deepcopy(self.host.state);self.host.close()
        attempt=state[('jobs',identity)]['value']['attempts'][0]
        attempt.update(usage={'complete':False,'costs':[{'currency':'USD','estimatedAmount':'0.12'}]},costCheckedAt=123)
        self.host=Host(state=state);self.addCleanup(self.host.close)
        restored=self.host.request('api/report?id='+identity)
        # Use the upgrade check's tolerance for JSON float round trips.
        from upgrade_smoke import equivalent
        equivalent(before,restored)
        self.host.tick()
        self.assertEqual(len(self.host.executions),0)
        self.assertNotIn('usage',self.host.request('api/bootstrap')['jobs'][0])

    def test_scoring_defers_only_when_saving_consumes_remaining_budget(self):
        self.config(lowConfidencePercent=0,degradedPercent=100)
        self.host.request('api/submit',{'accountIds':['acct-test'],'requestId':'defer-warmup'});self.host.tick()
        identity=self.submit();original=self.host.callback;delayed=[]
        def callback(method,p,body):
            if method=='host.state.put' and p['namespace']=='jobs' and p['key']==identity and p['value']['samples'] and not delayed:
                delayed.append(True);self.host.callback_response_delay=0.7
            return original(method,p,body)
        self.host.callback=callback;self.host.model_read_delay=8.7;self.host.tick(budget_ms=10000)
        report=self.host.request('api/report?id='+identity)
        self.assertEqual(report['status'],'running');self.assertEqual(report['progress']['stage'],'waiting_score')
        self.assertEqual(len(self.host.state[('jobs',identity)]['value']['samples']),1)
        self.host.model_read_delay=0;self.host.tick()
        self.assertEqual(self.host.request('api/report?id='+identity)['status'],'completed')
        self.assertEqual(len(self.host.executions),2)

    def test_unlimited_and_large_timeout_complete_without_overflow(self):
        for seconds in [0,3600,2**40,2**64-1]:
            with self.subTest(seconds=seconds):
                self.config(timeoutSeconds=seconds,lowConfidencePercent=0,degradedPercent=100)
                identity=self.host.request('api/submit',{'accountIds':['acct-test'],'requestId':f'timeout-{seconds}'})['submitted'][0]
                self.host.tick(6);report=self.host.request('api/report?id='+identity)
                self.assertEqual(report['config']['timeoutSeconds'],seconds)
                self.assertEqual(report['status'],'completed');self.assertEqual(len(report['rounds']),1)
        self.host.close();self.host=Host(state=self.host.state);self.addCleanup(self.host.close)
        self.assertEqual(self.host.request('api/bootstrap')['config']['timeoutSeconds'],2**64-1)
    def test_custom_short_timeout_closes_stream(self):
        self.config(timeoutSeconds=1,failureRetries=0);self.host.model_read_delay=2
        identity=self.submit();self.host.tick();report=self.host.request('api/report?id='+identity)
        self.assertIn('超时',report['attempts'][0]['error']);self.assertEqual(self.host.closes,1)
        self.assertEqual(self.host.disable_calls,0)
    def test_low_confidence_budget(self):
        self.config(lowConfidencePercent=100,degradedPercent=100,lowConfidenceRetries=2);identity=self.submit();self.host.tick(16)
        report=self.host.request('api/report?id='+identity)
        self.assertEqual(len(report['rounds']),3);self.assertEqual(report['verdict'],'inconclusive');self.assertEqual(len(self.host.executions),3);self.assertEqual(self.host.disable_calls,0)
    def test_auth_error_does_not_disable_or_leak(self):
        self.config(autoDisable=True,failureRetries=0);self.host.fail_model=True;identity=self.submit();self.host.tick(3)
        report=self.host.request('api/report?id='+identity);self.assertEqual(report['status'],'failed');self.assertEqual(len(self.host.executions),1);self.assertNotIn('secret',json.dumps(report));self.assertEqual(self.host.disable_calls,0)
    def test_cancel_and_restart(self):
        self.config(lowConfidencePercent=100,degradedPercent=100);identity=self.submit();self.host.tick();self.host.request('api/cancel',{'id':identity});self.host.tick(2);self.assertEqual(len(self.host.executions),1)
        self.config(lowConfidencePercent=0,degradedPercent=100)
        self.host.request('api/submit',{'accountIds':['acct-test'],'requestId':'restart-two'});state=self.host.state;self.host.close();self.host=Host(state=state);self.addCleanup(self.host.close)
        self.assertEqual(self.host.request('api/jobs')['jobs'][0]['status'],'queued')
        self.host.tick(2)
        self.assertEqual(self.host.request('api/jobs')['jobs'][0]['status'],'completed')
        self.assertEqual(len(self.host.executions),1)
    def test_update_atomicity_rollback_and_running_snapshot(self):
        self.config();identity=self.submit();self.host.tick()
        old=self.host.request('api/bootstrap')['banks']['active'];mutate_bank(self.host,built_at='2026-12-18T00:00:00Z')
        checked=self.host.request('api/banks/check',{});self.assertIsNotNone(checked['update']['available'])
        applied=self.host.request('api/banks/apply',{});self.assertNotEqual(old['hash'],applied['active']['hash'])
        self.assertEqual(self.host.request('api/report?id='+identity)['bankHash'],old['hash'])
        self.assertEqual(self.host.request('api/banks/rollback',{})['active']['hash'],old['hash'])
        self.host.fail_download=True;failed=self.host.request('api/banks/check',{});self.assertIsNotNone(failed['update']['error']);self.assertEqual(failed['active']['hash'],old['hash'])

    def test_large_bank_update_preserves_rollback_on_overflow(self):
        # Extend each float byte plane with unused, incompressible data without changing any model.
        header,planes=split_detector(self.host.detector)
        width=len(planes)//4
        def candidate(extra):
            padded=b''.join(planes[i*width:(i+1)*width]+hashlib.shake_256(bytes([i])).digest(extra)
                            for i in range(4))
            self.host.detector=join_detector(header,padded)
            checked=self.host.request('api/banks/check',{})
            self.assertIsNone(checked['update']['error'])
            return checked['update']['available']['hash']

        first=candidate(300000)
        self.assertEqual(self.host.request('api/banks/apply',{})['active']['hash'],first)
        second=candidate(390000)
        active=self.host.request('api/banks/apply',{})['active']
        self.assertEqual(active['hash'],second)
        self.assertGreater(active['chunks'],40)
        limits={s['namespace']:s for s in json.loads((ROOT/'plugin.json').read_bytes())['state']}
        for namespace in ['banks','bankspill']:
            records={k:r['value'] for (ns,k),r in self.host.state.items() if ns==namespace}
            for version in (first,second):
                self.assertTrue(any(k.startswith(version+'-') for k in records))
            self.assertLessEqual(len(records),limits[namespace]['maximumRecords'])
            self.assertLessEqual(sum(len(raw(v)) for v in records.values()),limits[namespace]['maximumBytes'])
            self.assertTrue(all(len(raw(v))<=limits[namespace]['maximumValueBytes'] for v in records.values()))
        # Turn the unused reference prefix into incompressible bytes, and pad
        # the planes just below the raw size limit to exercise encoded overflow.
        unused=sum(row['n'] for row in header.pop('rerank'))
        self.assertEqual(header['response_counts']['$f32'],unused)
        planes=b''.join(hashlib.shake_256(b'noise'+bytes([i])).digest(unused)+planes[i*width+unused:(i+1)*width] for i in range(4))
        candidate(1100000)
        failed=self.host.request('api/banks/apply',{},ok=False)
        self.assertIn('超过存储预算',failed['error']['message'])
        banks=self.host.request('api/bootstrap')['banks']
        self.assertEqual(banks['active']['hash'],second)
        self.assertEqual(self.host.request('api/banks/rollback',{})['active']['hash'],first)
        self.assertEqual(self.host.request('api/banks/rollback',{})['active']['hash'],second)

    def test_bank_same_detector_and_stale_mirror(self):
        current=self.host.request('api/bootstrap')['banks']['active']
        unchanged=self.host.request('api/banks/check',{})['update']
        self.assertIsNone(unchanged['error']);self.assertIsNone(unchanged['available'])
        mutate_bank(self.host,built_at='2026-01-01T00:00:00Z')
        stale=self.host.request('api/banks/check',{})
        self.assertIn('早于',stale['update']['error']);self.assertIsNone(stale['update']['available'])
        self.assertEqual(stale['active'],current)

    def test_bank_incomplete_overflow_write_recovers(self):
        current=self.host.request('api/bootstrap')['banks']['active']
        mutate_bank(self.host,built_at='2027-01-01T00:00:00Z')
        self.host.request('api/banks/check',{})
        self.host.fail_put=lambda key,value:key[0]=='bankspill'
        self.host.request('api/banks/apply',{},ok=False)
        self.assertTrue(any(ns=='banks' for ns,_ in self.host.state))
        self.host.fail_put=None;self.restart_lease()
        self.assertEqual(self.host.request('api/bootstrap')['banks']['active'],current)
        self.assertFalse(any(ns in {'banks','bankspill'} for ns,_ in self.host.state))

    def test_bad_rerank_reference_is_not_applied(self):
        header,planes=split_detector(self.host.detector)
        header['rerank'][0]['n']-=1
        self.host.detector=join_detector(header,planes)
        result=self.host.request('api/banks/check',{})
        self.assertIsNotNone(result['update']['error']);self.assertIsNone(result['update']['available'])
        self.assertEqual(result['active']['hash'],result['builtin']['hash'])

    def test_rejects_incompatible_bank_and_rule_conflict(self):
        self.config();old=self.host.request('api/bootstrap')['banks']['active']['hash'];b=json.loads(self.host.bank);b['schema']='unknown';self.host.bank=raw(b)
        failed=self.host.request('api/banks/check',{});self.assertIsNotNone(failed['update']['error']);self.assertEqual(failed['active']['hash'],old)
        self.host.bank=(LMFPD/"bundle.json").read_bytes();mutate_bank(self.host,rename=('gpt-5.6-luna','gpt-5.6-luna-renamed'));self.host.request('api/banks/check',{})
        conflict=self.host.request('api/banks/apply',{},ok=False);self.assertIn('gpt-5.6-luna',conflict['error']['message']);self.assertEqual(self.host.request('api/bootstrap')['banks']['active']['hash'],old)
    def test_batch_move_arbitrary_group_once_across_pages(self):
        ids=self.pool(429)
        target={'id':'group-new','name':'新建空组'}
        self.host.groups.append(target)
        self.assertIn(target,self.host.request('api/groups')['groups'])
        self.host.memberships=['group-test','group-new']
        self.host.additional_accounts[0]['groups']=[target]
        selected=[ids[0],ids[1],ids[120],ids[428]]
        body={'accountIds':selected,'groupId':target['id']}
        result=self.host.request('api/move-group',body)
        changed=[ids[0],ids[120],ids[428]]
        self.assertEqual(result,{'moved':changed,'unchanged':[ids[1]],'skipped':[],'unverified':[]})
        self.assertEqual(self.host.updates,[{'accountIds':changed,'groupIds':['group-new']}])
        self.assertEqual(self.host.memberships,['group-new'])
        self.assertEqual(self.host.additional_accounts[1]['groups'],[])
        self.assertEqual(self.host.request('api/move-group',body)['unchanged'],selected)
        self.assertEqual(self.host.move_calls,1);self.assertEqual(self.host.executions,[])

    def test_batch_move_validation_and_skips(self):
        ids=self.pool(5)
        self.host.additional_accounts[0]['enabled']=False
        self.host.additional_accounts[1]['provider']='other'
        self.config();self.submit()
        for invalid in ([],[''],['acct-test','acct-test'],['x'*129],[str(i) for i in range(1001)]):
            self.host.request('api/move-group',{'accountIds':invalid,'groupId':'group-test'},ok=False)
        self.host.request('api/move-group',{'accountIds':ids,'groupId':'deleted'},ok=False)
        self.assertEqual(self.host.updates,[])
        result=self.host.request('api/move-group',{'accountIds':ids+['absent'],'groupId':'group-degraded'})
        self.assertEqual(result['skipped'],ids[:3]+['absent'])
        self.assertEqual(result['moved'],ids[3:])
        self.assertEqual(self.host.updates,[{'accountIds':ids[3:],'groupIds':['group-degraded']}])
        self.assertEqual(self.host.executions,[])

    def test_batch_move_protection_and_readback(self):
        self.confirmed_config(protection={'enabled':True});self.submit();self.host.tick()
        lease=self.lease();body={'accountIds':['acct-test'],'groupId':'group-degraded'}
        self.host.fail_move=True
        self.host.request('api/move-group',body,ok=False)
        self.host.fail_move=False;self.host.ignore_move=True
        result=self.host.request('api/move-group',body)
        self.assertEqual(result['unverified'],['acct-test']);self.assertEqual(result['moved'],[])
        self.host.ignore_move=False
        self.assertEqual(self.host.request('api/move-group',body)['moved'],['acct-test'])
        self.assertEqual(self.lease(),lease);self.assertEqual(self.host.disable_calls,0)
        self.assertEqual(self.schedule_decision()['exclude_account_ids'],['acct-test'])

    def test_move_normal_replaces_groups_without_touching_scheduling(self):
        self.host.request('api/move-normal',{'accountId':'acct-test'},ok=False)  # no normal group configured
        b=self.host.request('api/bootstrap');c=b['config'];c.update(keyId='key-test',normalGroupId='missing-group')
        bad=self.host.request('api/config',{'config':c,'revision':b['configRevision']},ok=False)
        self.assertIn('正常分组不存在',bad['error']['message'])
        self.config(normalGroupId='group-test');self.host.memberships=['group-degraded']
        self.assertTrue(self.host.request('api/move-normal',{'accountId':'acct-test'})['moved'])
        self.assertEqual(self.host.memberships,['group-test'])
        self.assertEqual(self.host.updates[-1],{'accountIds':['acct-test'],'groupIds':['group-test']})
        self.assertTrue(self.host.enabled);self.assertEqual(self.host.disable_calls,0)
        updates=len(self.host.updates)
        self.assertFalse(self.host.request('api/move-normal',{'accountId':'acct-test'})['moved'])
        self.assertEqual(len(self.host.updates),updates)
        # An account under detection is not moved.
        self.host.memberships=['group-degraded'];self.submit()
        busy=self.host.request('api/move-normal',{'accountId':'acct-test'},ok=False)
        self.assertIn('正在检测',busy['error']['message']);self.assertEqual(self.host.memberships,['group-degraded'])
    def test_manual_move_to_degraded_with_automation_disabled(self):
        missing=self.host.request('api/move-degraded',{'accountId':'acct-test'},ok=False)
        self.assertIn('选择降智目标分组',missing['error']['message'])
        b=self.host.request('api/bootstrap')
        bad=self.host.request('api/config',{'config':dict(b['config'],keyId='key-test',targetGroupId='missing-group'),
                                           'revision':b['configRevision']},ok=False)
        self.assertIn('降智目标分组不存在',bad['error']['message'])
        self.config(autoMoveGroup=False,targetGroupId='group-degraded')
        self.host.memberships=['group-test','group-other'];self.host.enabled=False
        self.assertTrue(self.host.request('api/move-degraded',{'accountId':'acct-test'})['moved'])
        self.assertEqual(self.host.memberships,['group-degraded'])
        self.assertEqual(self.host.updates[-1],{'accountIds':['acct-test'],'groupIds':['group-degraded']})
        self.assertFalse(self.host.enabled)
        updates=len(self.host.updates)
        self.assertFalse(self.host.request('api/move-degraded',{'accountId':'acct-test'})['moved'])
        self.assertEqual(len(self.host.updates),updates)

    def test_target_mismatch_rule(self):
        b=self.host.request('api/bootstrap');c=b['config'];c.update(keyId='key-test',degradeRule='target_mismatch',degradedModels=[])
        bad=self.host.request('api/config',{'config':c,'revision':b['configRevision']},ok=False)
        self.assertIn('不在库中',bad['error']['message'])
        self.config(degradeRule='target_mismatch',degradedModels=[],aliases={'gpt-6.1-sol':'gpt-6-sol'},lowConfidencePercent=0,degradedPercent=0)
        identity=self.submit();self.host.tick()
        report=self.host.request('api/report?id='+identity)
        top=report['rounds'][0]['score']['prediction']
        self.assertEqual(report['verdict'],'no_match' if top=='gpt-6-sol' else 'degraded',top)
        self.assertEqual(report['config']['degradeRule'],'target_mismatch')
    def test_identity_change_stops_samples(self):
        self.config(autoDisable=True,lowConfidencePercent=100,degradedPercent=100);identity=self.submit();self.host.tick();self.host.identity='changed';self.host.tick()
        self.assertEqual(self.host.request('api/report?id='+identity)['status'],'failed');self.assertEqual(len(self.host.executions),1);self.assertEqual(self.host.disable_calls,0)
    def candy_replies(self,*replies):
        original=self.host.callback
        responses=iter(replies)
        def callback(method,p,body):
            if method=='host.model.execute_stream':
                request=json.loads(body);prompt=request['input'][0]['content'][0]['text']
                self.assertIn('五角星形',prompt);self.assertIn('只输出最终数字',prompt)
                self.assertNotIn('21',prompt);self.assertEqual(request['tool_choice'],'none')
            if method=='host.model.stream_read':
                answer=next(responses)
                if answer is None:
                    return model_events({'type':'response.output_text.delta','delta':'21 '},end=True)
                return model_events({'type':'response.completed','response':{'output':[{'content':[{'type':'output_text','text':answer}]}]}},end=True)
            return original(method,p,body)
        self.host.callback=callback

    def fast_submit(self,request):
        return self.host.request('api/submit',dict(accountIds=['acct-test'],requestId=request))['submitted'][0]

    def test_timeline_summary_and_read_only_navigation(self):
        self.config(probeMode='candy',confirmationRounds=2)
        self.candy_replies('23','21','25','24')
        ids=[]
        for k in range(2):
            ids.append(self.fast_submit(f'timeline-{k}'));self.host.tick(2)
        self.assertEqual(len(self.host.executions),4)
        self.restart_lease()
        rows={j['id']:j for j in self.host.request('api/jobs')['jobs']}
        for key,answer in zip(ids,[21,24]):
            r=self.host.request('api/report?id='+key)
            self.assertEqual(rows[key]['answer'],answer)
            self.assertEqual(rows[key]['requestMs'],sum(a['diagnostics']['elapsedMs'] for a in r['attempts']))
        self.assertFalse(self.host.executions)

    def test_fast_repeated_checks_always_probe(self):
        self.config(probeMode='candy',fastMode=True,cacheMinutes=30,maxConcurrency=16)
        self.assertNotIn('cacheMinutes',self.host.request('api/bootstrap')['config'])
        self.candy_replies('21','23','21','21')
        requests=[]
        for n,answer in enumerate([21,23,21]):
            key=f'fresh-{n}'
            job=self.fast_submit(key);self.host.tick();report=self.host.request('api/report?id='+job)
            self.assertEqual(self.fast_submit(key),job)  # HTTP replay must not duplicate the probe
            self.assertEqual(len(self.host.executions),n+1)
            self.assertNotIn('cachedAt',report);self.assertNotIn('cacheStamp',report)
            self.assertEqual(report['rounds'][0]['answer'],answer)
            self.assertEqual(report['verdict'],'no_match' if answer==21 else 'degraded')
            requests.append(report['attempts'][0]['requestId'])
        self.assertEqual(len(set(requests)),3)
        self.error_log('fresh-overload');self.host.tick();self.assertEqual(len(self.host.executions),4)

    def test_fast_repeat_fingerprint_always_probes(self):
        self.config(fastMode=True,requestModel='gpt-5.6-luna',degradedModels=['gpt-5.6-luna'])
        for n in range(2):
            job=self.fast_submit('fingerprint-'+str(n));self.host.tick()
            report=self.host.request('api/report?id='+job)
            self.assertEqual(report['verdict'],'no_match');self.assertEqual(len(report['attempts']),1)
            self.assertIsNotNone(report['rounds'][0]['score']);self.assertNotIn('cachedAt',report)
        self.assertEqual(len(self.host.executions),2)

    def test_fast_legacy_hit_is_not_healthy(self):
        self.config(probeMode='candy',fastMode=True)
        j=self.fast_submit('legacy');state=self.host.state
        state['control','main']['value']['config']['cacheMinutes']=30
        old=state['jobs',j]['value'];old['config']['cacheMinutes']=30
        old.update(cachedAt=12345,status='completed',finishedAt=12400,verdict='no_match',forceProbe=False,cacheStamp='old')
        self.restart_lease()
        for _ in range(2):
            boot=self.host.request('api/bootstrap');self.assertNotIn('cacheMinutes',boot['config'])
            self.assertEqual(boot['jobs'][0]['verdict'],'not_measured')
            r=self.host.request('api/report?id='+j)
            self.assertEqual((r['verdict'],r['cachedAt']),('not_measured',12345))
            self.assertNotIn('cacheStamp',r);self.assertNotIn('cacheMinutes',r['config'])
            self.restart_lease()
        self.candy_replies('23');self.fast_submit('after-upgrade');self.host.tick()
        self.assertEqual(len(self.host.executions),1)
        self.assertEqual(self.host.request('api/jobs')['jobs'][0]['verdict'],'degraded')

    def test_fast_new_submission_refills_during_slow_tail(self):
        ids=self.pool(3);self.config(fastMode=True,probeMode='candy',maxConcurrency=2)
        self.candy_replies('21','21','21')
        original=self.host.callback;added=[];observed=[]
        def callback(method,p,body):
            if method=='host.model.execute_stream' and not added:
                added.append(True)
                self.host.request('api/submit',dict(accountIds=ids[1:],requestId='later'))
                self.host.callback_response_delay=1.0
            elif method=='host.model.execute_stream':
                observed.append(self.host.timers[0].is_alive())
            return original(method,p,body)
        self.host.callback=callback;self.submit();self.host.tick()
        self.assertEqual(observed,[True,True]);self.assertEqual(len(self.host.executions),3)

    def test_fast_changed_identity_cannot_release_or_pause(self):
        self.config(fastMode=True,probeMode='candy',protection={'enabled':True})
        self.candy_replies('23');original=self.host.callback
        def callback(method,p,body):
            if method=='host.model.stream_read':self.host.identity='changed-during-request'
            return original(method,p,body)
        self.host.callback=callback;j=self.submit();self.host.tick()
        self.assertEqual(self.host.request('api/report?id='+j)['protectionAction'],'stale')
        self.assertEqual(self.schedule_decision()['decision'],'delegate')

    def test_fast_protection_tuning_and_policy_fence(self):
        self.config(probeMode='candy',protection={'enabled':True})
        self.candy_replies('23','21','24')
        self.submit();self.host.tick();self.assertEqual(self.schedule_decision()['decision'],'delegate_filtered')
        job=self.fast_submit('recovery')
        self.config(fastMode=True,maxConcurrency=16,timeoutSeconds=42,failureRetries=1,retryDelaySeconds=7,
                    retentionPerAccount=8,protection={'enabled':True,'concurrency':8})
        self.host.tick();self.assertEqual(self.host.request('api/report?id='+job)['protectionAction'],'recovered')
        self.assertEqual(self.schedule_decision()['decision'],'delegate')
        job=self.fast_submit('changed-rule');self.config(confirmationRounds=2);self.host.tick()
        self.assertEqual(self.host.request('api/report?id='+job)['protectionAction'],'stale')
        self.assertEqual(self.schedule_decision()['decision'],'delegate')
        self.assertEqual(len(self.host.executions),3)

    def test_fast_throttle_delay_and_unrelated_refill(self):
        ids=self.pool(4);self.config(fastMode=True,probeMode='candy',maxConcurrency=2,protection={'enabled':True})
        self.candy_replies('21','21','21');original=self.host.callback
        def callback(method,p,body):
            if method=='host.model.execute_stream' and p['account_id']=='acct-test':
                self.host.executions.append((p,json.loads(body)))
                raise SimulatedFault('Overloaded',code='upstream',http_status=429,details={'provider':{'code':'server_is_overloaded','retry_after_ms':90000}})
            return original(method,p,body)
        self.host.callback=callback
        batch=self.host.request('api/submit',dict(accountIds=ids,requestId='throttle'))['submitted']
        self.host.tick(2);j=self.host.request('api/report?id='+batch[0])
        self.assertEqual(j['status'],'running');self.assertEqual(len(j['attempts']),1)
        self.assertGreaterEqual(j['nextAt']-j['attempts'][0]['at'],90000)
        self.assertEqual(len(self.host.executions),4)
        self.assertEqual(sum(row['status']=='completed' for row in self.host.request('api/jobs')['jobs']),3)
        self.assertEqual(self.host.request('api/protection')['protections'],[])

    def test_fast_recovery_shared_pool_and_real_rechecks(self):
        ids=self.pool(8);self.config(fastMode=True,probeMode='candy',maxConcurrency=8,protection={'enabled':True,'concurrency':1})
        self.candy_replies(*(['23']*8+['21']*8))
        self.host.request('api/submit',dict(accountIds=ids,requestId='initial'));self.host.tick()
        self.assertEqual(len(self.host.request('api/protection')['protections']),8)
        self.host.request('api/protection/recheck',dict(accountIds=ids,requestId='recheck'))
        self.host.model_response_delay=.12;original=self.host.callback;concurrent=[]
        def callback(method,p,body):
            if method=='host.model.execute_stream':
                concurrent.append(sum(x['value']['pendingProbe'] for (ns,_),x in self.host.state.items() if ns=='jobs'))
            return original(method,p,body)
        self.host.callback=callback;self.host.tick()
        self.assertGreater(max(concurrent),1);self.assertLessEqual(max(concurrent),8)
        self.assertEqual(len(self.host.executions),16)
        self.assertTrue(all(r['releasedAt'] for r in self.host.request('api/protection')['protections']))

    def test_fast_no_duplicate_and_rejected_short_circuit(self):
        self.config(fastMode=True,probeMode='candy',failureRetries=4)
        self.error_log('fast-trigger');self.host.fail_model=True
        self.host.tick();self.assertEqual(len(self.host.executions),1)
        self.assertEqual(self.host.request('api/jobs')['jobs'][0]['status'],'failed')
        j=self.fast_submit('same-1');self.assertEqual(self.fast_submit('same-2'),j)
        self.host.tick(2);self.assertEqual(len(self.host.executions),2);self.assertFalse(self.host.updates)

    def test_candy_batch_snapshot_and_no_fingerprint(self):
        self.assertEqual(self.host.request('api/bootstrap')['config']['probeMode'],'fingerprint')
        ids=self.pool(3)
        self.config(probeMode='candy',challengesPerRound=3,confirmationRounds=3)
        self.candy_replies('21',' 21\n','21')
        body={'accountIds':ids,'requestId':'batch-quick'}
        submitted=self.host.request('api/submit',body)
        self.config(probeMode='fingerprint')
        self.host.tick(2)
        self.assertEqual(self.host.request('api/submit',body),submitted)
        self.assertEqual(len(self.host.executions),3)
        for j in self.host.request('api/jobs')['jobs']:
            self.assertEqual((j['verdict'],j['probeMode'],j['answer']),('no_match','candy',21))
            self.assertIsNone(j['prediction']);self.assertIsNone(j['bankHash'])
            r=self.host.request('api/report?id='+j['id'])
            self.assertEqual(len(r['rounds']),1);self.assertIsNone(r['rounds'][0]['score'])
            self.assertEqual(r['rounds'][0]['answer'],21)

    def test_candy_consecutive_wrong_and_recovery(self):
        self.config(probeMode='candy',challengesPerRound=3,confirmationRounds=2,protection={'enabled':True})
        self.candy_replies('121','23','21')
        job=self.submit();self.host.tick()
        self.assertEqual(self.schedule_decision()['decision'],'delegate')
        self.assertEqual(self.host.request('api/report?id='+job)['verdict'],'suspected')
        self.host.tick();r=self.host.request('api/report?id='+job)
        self.assertEqual([x['answer'] for x in r['rounds']],[121,23]);self.assertEqual(r['verdict'],'degraded')
        self.assertEqual(self.schedule_decision()['decision'],'delegate_filtered')
        self.host.request('api/protection/recheck',{'accountIds':['acct-test'],'requestId':'quick-recovery'})
        self.host.tick();self.assertEqual(self.schedule_decision()['decision'],'delegate')
        self.assertEqual(self.lease()['events'][-1]['action'],'recovered')
        self.assertEqual(len(self.host.executions),3);self.assertEqual(self.host.updates,[])

    def test_candy_invalid_retry_and_correct_stops_confirmation(self):
        self.config(probeMode='candy',confirmationRounds=2,autoDisable=True,failureRetries=2)
        self.candy_replies('25','答案是21',None,'21')
        job=self.submit();self.host.tick(4);r=self.host.request('api/report?id='+job)
        self.assertEqual([x['answer'] for x in r['rounds']],[25,21])
        self.assertEqual([bool(a['error']) for a in r['attempts']],[False,True,True,False])
        self.assertEqual(r['verdict'],'no_match');self.assertEqual(r['consecutive'],0)
        self.assertEqual(self.host.updates,[])

    def test_candy_failure_never_counts_as_wrong(self):
        self.config(probeMode='candy',failureRetries=1,requestRejectedAction='disable',autoDisable=True)
        self.candy_replies('2 1','21.0')
        job=self.submit();self.host.tick(2);r=self.host.request('api/report?id='+job)
        self.assertEqual((r['status'],r['verdict'],r['rounds']),('failed','inconclusive',[]))
        self.host.fail_model=True
        self.host.request('api/submit',{'accountIds':['acct-test'],'requestId':'quick-reject'})
        self.host.tick(2);self.assertEqual(len(self.host.executions),4);self.assertEqual(self.host.updates,[])

    def test_audio_single_direct_verdict(self):
        import base64,io,wave
        self.config(probeMode='candy',failureRetries=9,confirmationRounds=3,autoDisable=True,
                    requestRejectedAction='disable',autoMoveGroup=True,targetGroupId='group-degraded')
        h=self.host;original=h.callback
        error={'code':'invalid_value','message':'Audio input is not supported by this model.','param':'input'}
        def callback(method,p,body):
            if method=='host.model.execute_stream':
                original(method,p,body)
                raise SimulatedFault('do-not-persist',send_state='sent',http_status=400,
                    details={'provider':{'raw_upstream_error':json.dumps({'error':error,'secret':'do-not-persist'})}})
            return original(method,p,body)
        h.callback=callback
        data={'accountIds':['acct-test'],'requestId':'a1'}
        job=h.request('api/submit-audio',data)['submitted'][0];h.tick(3)
        self.assertEqual(h.request('api/submit-audio',data)['submitted'],[job])
        self.assertEqual(len(h.executions),1); params,body=h.executions[0]
        self.assertEqual(params['account_id'],'acct-test');self.assertEqual(body['model'],'gpt-6.3-astra')
        audio=body['input'][0]['content'][1]; self.assertEqual(audio['type'],'input_audio')
        url=audio['audio_url'];self.assertTrue(url.startswith('data:audio/wav;base64,'))
        with wave.open(io.BytesIO(base64.b64decode(url.split(',')[1],validate=True))) as w:
            self.assertEqual(w.getparams()[:4],(1,2,16000,8000))
        self.assertFalse(body['store']);self.assertTrue(body['stream'])
        self.assertNotIn('do-not-persist',str(h.state));self.assertNotIn('data:audio',str(h.state))
        self.assertEqual((h.disable_calls,h.move_calls),(0,0));self.assertTrue(h.enabled)
        self.assertEqual(h.request('api/bootstrap')['config']['probeMode'],'candy')
        self.restart_lease();h=self.host;h.tick();self.assertFalse(h.executions)
        r=h.request('api/report?id='+job);j=h.request('api/jobs')['jobs'][0]
        self.assertEqual((j['probeMode'],j['verdict'],r['status'],r['verdict']),('audio','degraded','completed','degraded'))
        self.assertIsNone(r['rounds'][0]['score']);self.assertIsNone(j['prediction']);self.assertIsNone(j['bankHash'])
        self.assertEqual(r['attempts'][0]['diagnostics']['kind'],'audio_unsupported')
        self.assertEqual(r['config']['failureRetries'],0);self.assertEqual(r['config']['confirmationRounds'],1)

    def test_audio_strict_evidence_and_no_protection(self):
        h=self.host;original=h.callback
        self.config(protection={'enabled':True},fastMode=True,failureRetries=4)
        err={'code':'invalid_value','message':'Audio input is not supported by this model.','param':'input'}
        def callback(method,p,body):
            if method=='host.model.execute_stream' and mode in ('not_sent','wrong_status','byte_body'):
                original(method,p,body)
                raise SimulatedFault('reject',send_state='not_sent' if mode=='not_sent' else 'sent',http_status=403 if mode=='wrong_status' else 400,
                    details={'provider':{'response':{'body':list(raw({'error':err}))}}})
            if method=='host.model.stream_read':
                if mode=='success':return model_events({'type':'response.completed','response':{'output':[]}},end=True)
                if mode=='partial':return model_events({'type':'response.output_text.delta','delta':'OK'},end=True)
                e=dict(err); event={'type':'response.failed','response':{'error':e},'status':400}
                if mode=='other': e['param']='input_audio.format'
                if mode=='missing':del event['status']
                if mode=='wrong_code':e['code']='invalid_audio'
                if mode=='wrong_message':e['message']='Invalid audio format.'
                if mode=='rate':event['status']=429
                return model_events(event,end=True)
            return original(method,p,body)
        h.callback=callback
        for n,mode in enumerate(['success','sse','other','missing','wrong_code','wrong_message','rate','partial','not_sent','wrong_status','byte_body'],1):
            j=h.request('api/submit-audio',{'accountIds':['acct-test'],'requestId':mode})['submitted'][0];h.tick(2)
            r=h.request('api/report?id='+j)
            verdict={'sse':'degraded','byte_body':'degraded','success':'audio_accepted'}.get(mode,'inconclusive')
            self.assertEqual((r['verdict'],len(h.executions)),(verdict,n),mode)
            self.assertFalse(h.request('api/protection')['protections']);self.assertFalse(h.updates)

    def test_audio_protected_account_skipped(self):
        self.confirmed_config(protection={'enabled':True});self.submit();self.host.tick()
        lease=self.lease();calls=len(self.host.executions)
        res=self.host.request('api/submit-audio',{'requestId':'audio-lease','accountIds':['acct-test']})
        self.assertEqual(res['submitted'],[]);self.host.tick()
        self.assertEqual(self.lease(),lease);self.assertEqual(len(self.host.executions),calls)

    def test_audio_batch_and_admission(self):
        h=self.host;self.config(fastMode=True);ids=self.pool(11)
        h.request('api/submit-audio',{'accountIds':ids,'requestId':'oversize'},ok=False)
        b=h.request('api/bootstrap');b['config']['probeMode']='unknown'
        h.request('api/config',{'config':b['config'],'revision':b['configRevision']},ok=False)
        h.additional_accounts[0]['scheduleDuty']='offDuty';h.additional_accounts[1]['scheduleDuty']='quotaReached'
        h.additional_accounts[2]['enabled']=False
        self.submit();data={'accountIds':ids[:7],'requestId':'batch'}
        submitted=h.request('api/submit-audio',data)['submitted'];self.assertEqual(len(submitted),3)
        h.tick(4);self.assertEqual([p['account_id'] for p,b in h.executions if b['model']=='gpt-6.3-astra'],ids[4:7])
        self.assertEqual(h.request('api/submit-audio',data)['submitted'],submitted)
        self.assertTrue(all(h.request('api/report?id='+j)['verdict']=='audio_accepted' for j in submitted))

    def test_global_audio_batch(self):
        h=self.host;ids=self.pool(12);self.config(probeMode='audio',maxConcurrency=4,fastMode=True,confirmationRounds=5,failureRetries=9)
        h.model_read_delay=0.08
        data={'accountIds':ids,'requestId':'global-audio'}
        submitted=h.request('api/submit',data)['submitted'];h.tick(3)
        self.assertEqual(len(submitted),12);self.assertEqual(len(h.executions),12)
        self.assertTrue(all(b['model']=='gpt-6.3-astra' and b['input'][0]['content'][1]['type']=='input_audio' for _,b in h.executions))
        self.assertTrue(all(j['verdict']=='no_match' and j['attemptCount']==1 and not j['bankHash'] for j in h.request('api/jobs')['jobs']))

    def test_global_audio_schedule_and_log(self):
        self.config(probeMode='audio',schedule={'enabled':True,'scope':'ids','accountIds':['acct-test']})
        self.host.state[('control','main')]['value']['nextDue']=1;self.restart_lease()
        self.host.tick();self.error_log('global-log');self.host.tick()
        jobs=self.host.request('api/jobs')['jobs']
        self.assertEqual({j['source'] for j in jobs},{'schedule','error_code'})
        self.assertTrue(all(j['probeMode']=='audio' and j['verdict']=='no_match' for j in jobs))

    def test_audio_fingerprint(self):
        h=self.host
        models=[m['id'] for m in json.loads(h.bank)['models']]
        self.config(probeMode='audio_fingerprint',requestModel='gpt-6.1-sol',fastMode=True,timeoutSeconds=10,
                    degradedModels=models,lowConfidencePercent=0,degradedPercent=0,confirmationRounds=2,challengesPerRound=1)
        key=self.submit();h.tick()
        self.assertGreaterEqual(len(h.executions),2)
        h.tick(4)
        r=h.request('api/report?id='+key)
        self.assertEqual([b['model'] for _,b in h.executions],['gpt-6.3-astra','gpt-6.1-sol','gpt-6.1-sol'])
        self.assertEqual(h.executions[0][1]['input'][0]['content'][1]['type'],'input_audio')
        self.assertEqual((r['verdict'],len(r['rounds']),len(r['attempts'])),('degraded',2,3))
        self.assertTrue(all(x['score'] for x in r['rounds']))

    def test_audio_fingerprint_stops(self):
        h=self.host;original=h.callback
        self.config(probeMode='audio_fingerprint',failureRetries=4,confirmationRounds=3,autoDisable=True,requestRejectedAction='disable')
        def callback(method,p,body):
            if method=='host.model.stream_read':
                return model_events({'type':'error','status':400,'code':'invalid_value','param':mode,'message':'Audio input is not supported by this model.'},end=True)
            return original(method,p,body)
        h.callback=callback
        for mode,verdict in [('other','inconclusive'),('input','degraded')]:
            key=self.fast_submit(mode);h.tick(2)
            r=h.request('api/report?id='+key)
            self.assertEqual((r['verdict'],len(r['attempts'])),(verdict,1))
            self.assertEqual(h.disable_calls,int(mode=='input'))

    def test_global_audio_actions(self):
        self.config(probeMode='audio',confirmationRounds=5,failureRetries=8,protection={'enabled':True,'requireRecovery':True})
        h=self.host;original=h.callback
        def callback(method,p,body):
            if method=='host.model.stream_read' and mode!='ok':
                return model_events({'type':'error','status':400,'code':'invalid_value','param':mode,'message':'Audio input is not supported by this model.'},end=True)
            return original(method,p,body)
        h.callback=callback;mode='input';self.submit();h.tick();self.assertTrue(self.lease()['requireRecovery'])
        for mode,action in [('bad','failed'),('input','degraded'),('ok','recovered')]:
            self.fast_submit(mode);h.tick();self.assertEqual(self.lease()['events'][-1]['action'],action)
        self.config(protection={'enabled':False},autoDisable=True,requestRejectedAction='disable')
        mode='other';self.fast_submit('other');h.tick();self.assertEqual(h.disable_calls,0)
        mode='input';self.fast_submit('disable');h.tick();self.assertEqual(h.disable_calls,1)
        self.assertEqual(len(h.executions),6)

    def test_candy_schedule_and_log_trigger(self):
        self.config(probeMode='candy',schedule={'enabled':True,'scope':'ids','accountIds':['acct-test']})
        self.host.close();state=self.host.state;state[('control','main')]['value']['nextDue']=1
        self.host=Host(state=state);self.addCleanup(self.host.close)
        self.candy_replies('21','21');self.host.tick();self.error_log('quick-log');self.host.tick()
        jobs=self.host.request('api/jobs')['jobs']
        self.assertEqual({j['source'] for j in jobs},{'schedule','error_code'})
        self.assertTrue(all(j['answer']==21 and j['verdict']=='no_match' for j in jobs))

    def test_three_round_confirmation_and_disable_retry(self):
        models=[m['id'] for m in json.loads(self.host.bank)['models']]
        self.config(autoDisable=True,degradedModels=models,lowConfidencePercent=0,degradedPercent=0,confirmationRounds=3)
        identity=self.submit();self.host.tick(2);self.host.fail_disable=True;self.host.tick()
        report=self.host.request('api/report?id='+identity)
        self.assertEqual(report['verdict'],'degraded');self.assertEqual(len(report['rounds']),3);self.assertEqual(self.host.disable_calls,0)
        self.assertEqual(report['disableState'],'failed')
        self.host.fail_disable=False;self.host.request('api/retry-disable',{'id':identity});self.assertEqual(self.host.disable_calls,1);self.assertEqual(len(self.host.executions),3)
    def test_schedule_dynamic_scope_and_deduplication(self):
        c=self.config();c['schedule'].update({'enabled':True,'filter':{'plan':'plus','status':'normal','group':'group-test','keyword':'USER@'}})
        b=self.host.request('api/bootstrap');self.host.request('api/config',{'config':c,'revision':b['configRevision']})
        self.host.close();state=self.host.state;state[('control','main')]['value']['nextDue']=1
        self.host=Host(state=state);self.addCleanup(self.host.close);self.host.tick(2)
        jobs=self.host.request('api/jobs')['jobs'];self.assertEqual(len(jobs),1);self.assertEqual(jobs[0]['source'],'schedule')
    def test_schedule_filter_matches_multiple_plans_and_groups(self):
        accounts=[{'id':'acct-pro','name':'pro','provider':'openai','enabled':True,'status':'normal','planType':'pro','groups':[]},{'id':'acct-free','name':'free','provider':'openai','enabled':True,'status':'normal','planType':'free','groups':[]}]
        accounts.append(dict(accounts[0],id='acct-other',groups=[self.host.groups[1]]))
        self.host.additional_accounts=accounts
        c=self.config(triggerPlans=['free'],triggerGroups=['group-degraded'])
        c['schedule'].update(enabled=True,filter={'plans':['plus','pro'],'status':'normal','groups':['group-test','__ungrouped__']})
        b=self.host.request('api/bootstrap');self.host.request('api/config',{'config':c,'revision':b['configRevision']})
        self.host.close();state=self.host.state;state[('control','main')]['value']['nextDue']=1
        self.host=Host(state=state);self.host.additional_accounts=accounts;self.addCleanup(self.host.close);self.host.tick(2)
        jobs=self.host.request('api/jobs')['jobs']
        self.assertEqual({j['accountId'] for j in jobs},{'acct-test','acct-pro'})
        self.assertTrue(all(j['source']=='schedule' for j in jobs))
    def error_log(self,id,account='acct-test',source='model_request',**fields):
        entry={'id':id,'requestId':id,'kind':'model_request','accountId':account,'accountName':'test-account','accountEmail':'user@example.com',
               'clientStatusCode':None,'upstreamStatusCode':None,'providerErrorCode':'server_is_overloaded','requestKind':None,'subagentKind':None,
               'message':'OpenAI upstream failure: kind=upstream_capacity_unavailable, status=503','metadata':{'source':source}}
        entry.update(fields);self.host.error_logs.append(entry);return entry
    def test_request_log_moves_before_probe_and_then_applies_degraded_rule(self):
        self.host.groups.append({'id':'pending','name':'待测试'})
        self.confirmed_config(triggerPendingGroupId='pending',triggerGroups=['group-test'],
                              triggerAutoRestore=True,normalGroupId='group-test',
                              autoMoveGroup=True,targetGroupId='group-degraded')
        original=self.host.callback
        def callback(method,p,body):
            if method=='host.model.execute_stream':
                self.assertEqual(self.host.memberships,['pending'])
            return original(method,p,body)
        self.host.callback=callback
        self.error_log('overload')
        self.host.tick(2)
        job=self.host.request('api/jobs')['jobs'][0]
        self.assertTrue(job['triggerGroupVerified'])
        self.assertEqual(job['groupState'],'moved')
        self.assertEqual([u['groupIds'] for u in self.host.updates],[['pending'],['group-degraded']])
        self.assertTrue(self.host.enabled)
    def run_restore_check(self, on_probe=None, **options):
        self.host.groups.append({'id':'pending','name':'待测试'})
        cfg=dict(triggerPendingGroupId='pending',normalGroupId='group-test',triggerAutoRestore=True,
                 requestModel='gpt-5.6-luna',degradedModels=['gpt-5.6-luna'])
        self.config(**(cfg | options))
        original=self.host.callback
        def callback(method,p,body):
            if method=='host.model.execute_stream' and on_probe:
                on_probe()
            return original(method,p,body)
        self.host.callback=callback
        self.error_log('restore')
        self.host.tick(2)
        return self.host.request('api/jobs')['jobs'][0]
    def test_request_log_restore_normal(self):
        job=self.run_restore_check()
        self.assertEqual(job['verdict'],'no_match')
        self.assertEqual(job['message'],'未降智；已移回正常分组')
        self.assertEqual([u['groupIds'] for u in self.host.updates],[['pending'],['group-test']])
    def test_request_log_restore_inconclusive(self):
        job=self.run_restore_check(lowConfidencePercent=100,degradedPercent=100,lowConfidenceRetries=0)
        self.assertEqual(job['verdict'],'inconclusive')
        self.assertEqual(self.host.memberships,['pending'])
    def test_request_log_restore_off(self):
        job=self.run_restore_check(triggerAutoRestore=False)
        self.assertEqual(job['verdict'],'no_match')
        self.assertEqual(self.host.memberships,['pending'])
    def test_request_log_restore_external_change(self):
        job=self.run_restore_check(lambda: setattr(self.host,'memberships',['group-degraded']))
        self.assertEqual(job['groupState'],'failed')
        self.assertEqual(self.host.memberships,['group-degraded'])
    def test_request_log_restore_retry(self):
        job=self.run_restore_check(lambda: setattr(self.host,'ignore_move',True))
        self.assertEqual(job['groupState'],'failed')
        self.assertEqual(self.host.memberships,['pending'])
        self.host.ignore_move=False
        self.host.request('api/retry-group',{'id':job['id']})
        self.assertEqual(self.host.memberships,['group-test'])
        self.assertEqual(len(self.host.executions),1)
    def test_request_log_restore_validation(self):
        b=self.host.request('api/bootstrap')
        self.assertFalse(b['config']['triggerAutoRestore'])
        b['config'].update(triggerPendingGroupId='group-test',normalGroupId='group-test',triggerAutoRestore=True)
        bad=self.host.request('api/config',{'config':b['config'],'revision':b['configRevision']},ok=False)
        self.assertIn('自动移回',bad['error']['message'])
    def test_request_log_failed_group_verification_blocks_probe(self):
        self.config(triggerErrorCodes=[503],triggerPendingGroupId='group-degraded')
        self.host.ignore_move=True
        self.error_log('failed-move',upstreamStatusCode=503)
        self.host.tick(2)
        job=self.host.request('api/jobs')['jobs'][0]
        self.assertEqual(job['status'],'failed')
        self.assertIn('检测前移组失败',job['message'])
        self.assertFalse(job['triggerGroupVerified'])
        self.assertEqual(self.host.executions,[])
        self.assertEqual(self.host.move_calls,1)
    def test_request_log_pending_group_validation_and_manual_scope(self):
        b=self.host.request('api/bootstrap')
        self.assertEqual(b['config']['triggerPendingGroupId'],'')
        b['config']['triggerPendingGroupId']='missing'
        bad=self.host.request('api/config',{'config':b['config'],'revision':b['configRevision']},ok=False)
        self.assertIn('待测试分组不存在',bad['error']['message'])
        self.config(triggerPendingGroupId='group-degraded')
        self.submit()
        self.host.tick()
        self.assertTrue(self.host.executions)
        self.assertEqual(self.host.move_calls,0)
    def test_request_log_filters_by_plan_and_group_before_queueing(self):
        self.config(triggerErrorCodes=[503],triggerPlans=['plus','PRO'],triggerGroups=['group-test','__ungrouped__'])
        self.host.memberships=['group-degraded','group-test']
        pro={'id':'acct-pro','name':'pro','provider':'openai','enabled':True,'status':'normal','planType':'pro','groups':[]}
        self.host.additional_accounts=[pro,dict(pro,id='acct-free',planType='free'),dict(pro,id='acct-other',groups=[self.host.groups[1]])]
        for account in ['acct-test','acct-pro','acct-free','acct-other']:
            self.error_log('log-'+account,account=account,upstreamStatusCode=503)
        self.host.tick()
        result=self.host.request('api/jobs')
        self.assertEqual({j['accountId'] for j in result['jobs']},{'acct-test','acct-pro'})
        self.assertEqual(result['errorTrigger']['matchedTotal'],2)
        # Widening the scope does not replay excluded entries.
        self.config(triggerPlans=[],triggerGroups=[])
        self.host.tick()
        self.assertEqual(self.host.request('api/jobs')['errorTrigger']['matchedTotal'],2)
        self.error_log('log-new',account='acct-free',upstreamStatusCode=503)
        self.host.tick()
        self.assertEqual(self.host.request('api/jobs')['errorTrigger']['matchedTotal'],3)
    def test_request_error_log_triggers_immediate_check(self):
        # The reported case: the status exists only in the diagnostic message.
        self.config(triggerErrorCodes=[503])
        self.error_log('ops-1',source='ops_event',accountId=None)
        self.error_log('ops-1-account',source='ops_event')
        self.host.tick()
        jobs=[j for j in self.host.request('api/jobs')['jobs'] if j['source']=='error_code']
        self.assertEqual(len(jobs),1);self.assertEqual(jobs[0]['accountId'],'acct-test');self.assertEqual(jobs[0]['triggerCode'],503)
        report=self.host.request('api/report?id='+jobs[0]['id'])
        self.assertEqual(report['trigger']['code'],503);self.assertIn('upstream_capacity_unavailable',report['trigger']['message'])
        status=self.host.request('api/bootstrap')['errorTrigger']
        self.assertTrue(status['enabled']);self.assertEqual(status['matchedCode'],503);self.assertEqual(status['matchedTotal'],1);self.assertIsNone(status['error'])
        self.assertTrue(all('startTime' in q for q in self.host.error_log_queries))
        # Seen entries, cooldown, own probe failures and other codes never re-trigger.
        self.host.tick(2)
        self.error_log('later-503',upstreamStatusCode=503)
        self.error_log('own-probe',upstreamStatusCode=503,requestKind='plugin_bound_model',subagentKind='test')
        self.error_log('rate-limit',upstreamStatusCode=429,message='rate limited')
        self.host.tick(2)
        self.assertEqual(len([j for j in self.host.request('api/jobs')['jobs'] if j['source']=='error_code']),1)
    def test_request_error_log_accepts_symbolic_error_codes_and_http_statuses(self):
        code='server_is_overloaded'
        self.config(triggerErrorCodes=[503,code],triggerCooldownMinutes=0)
        self.error_log('own-overload',requestKind='plugin_bound_model',subagentKind='test',message='Overloaded')
        self.error_log('other-code',providerErrorCode='slow_down',message='Overloaded')
        self.host.tick()
        self.assertEqual(self.host.request('api/jobs')['jobs'],[])
        ws_failure={'clientTransport':'websocket','transport':'websocket','clientStatusCode':None,
                    'upstreamStatusCode':None,'message':'Our servers are currently overloaded.'}
        self.error_log('overload-attempt',source='ops_event',requestId='external-overload',
                       failureClass='upstream_capacity_unavailable',**ws_failure)
        self.error_log('external-overload',failureClass='upstream_unavailable',**ws_failure)
        self.host.tick()
        job=self.host.request('api/jobs')['jobs'][0]
        self.assertEqual(job['source'],'error_code')
        self.assertEqual(job['triggerCode'],code)
        self.assertEqual(self.host.request('api/report?id='+job['id'])['trigger']['code'],code)
        status=self.host.request('api/bootstrap')['errorTrigger']
        self.assertEqual(status['codes'],[503,code])
        self.assertEqual(status['matchedCode'],code)
        self.assertEqual(status['matchedTotal'],1)
        self.host.tick()
        self.assertEqual(len(self.host.request('api/jobs')['jobs']),1)

    def test_request_error_log_uses_code_from_saved_websocket_error(self):
        code='server_is_overloaded'
        self.assertEqual(self.config()['triggerErrorCodes'],[code])
        upstream={'type':'response.failed','response':{'error':{
            'code':code,'type':'service_unavailable_error','message':'Our servers are currently overloaded.',
        }}}
        self.error_log('ws-overload-detail',providerErrorCode=None,failureClass='upstream_unavailable',
                       result='failed',clientTransport='websocket',transport='websocket',
                       errorDetails=json.dumps({'upstream':json.dumps(upstream)}),
                       message='Our servers are currently overloaded.')
        self.host.tick()
        job=self.host.request('api/jobs')['jobs'][0]
        self.assertEqual(job['triggerCode'],code)
        self.assertEqual(self.host.request('api/bootstrap')['errorTrigger']['matchedCode'],code)

    def test_request_error_log_cooldown_and_failures(self):
        self.config(triggerErrorCodes=[503,429],triggerCooldownMinutes=0,lowConfidencePercent=0,degradedPercent=100)
        self.error_log('first',upstreamStatusCode=429,message='rate limited',accountId=None,accountName=None)
        self.host.tick(3)
        jobs=[j for j in self.host.request('api/jobs')['jobs'] if j['source']=='error_code']
        self.assertEqual([j['triggerCode'] for j in jobs],[429])  # matched by email
        self.assertNotIn(jobs[0]['status'],['queued','running'])
        own=self.host.request('api/report?id='+jobs[0]['id'])['attempts'][0]['requestId']
        self.error_log(own,upstreamStatusCode=503)  # a failed probe of this plugin by request ID
        self.error_log('second')
        self.host.tick()
        self.assertEqual(len([j for j in self.host.request('api/jobs')['jobs'] if j['source']=='error_code']),2)
        # Log-triggered work can be stopped as its own queue: a low-confidence
        # retest with a long delay keeps the triggered job active.
        self.config(triggerErrorCodes=[503,429],triggerCooldownMinutes=0,lowConfidencePercent=100,degradedPercent=100,lowConfidenceRetries=5,retryDelaySeconds=3600)
        self.error_log('third');self.host.tick()
        live=lambda:[j for j in self.host.request('api/jobs')['jobs'] if j['source']=='error_code' and j['status'] in ('queued','running')]
        self.assertEqual(len(live()),1)
        self.host.request('api/cancel',{'source':'manual'});self.assertEqual(len(live()),1)
        self.host.request('api/cancel',{'source':'error_code'});self.assertEqual(live(),[])
        self.host.request('api/cancel',{'source':'bogus'},ok=False)
        # An unreadable log is reported on the page and does not stop detection.
        self.host.fail_error_log=True;self.host.tick()
        self.assertIn('读取请求错误日志失败',self.host.request('api/bootstrap')['errorTrigger']['error'])
        self.host.fail_error_log=False;self.host.tick()
        self.assertIsNone(self.host.request('api/bootstrap')['errorTrigger']['error'])
        cfg=self.host.request('api/bootstrap');c=cfg['config'];c['triggerCooldownMinutes']=1441
        self.host.request('api/config',{'config':c,'revision':cfg['configRevision']},ok=False)
        # Re-enabling starts a fresh window instead of replaying the disabled period.
        self.assertIsNotNone(self.host.request('api/bootstrap')['errorTrigger']['since'])
        self.config(triggerErrorCodes=[]);self.assertFalse(self.host.request('api/bootstrap')['errorTrigger']['enabled'])
        self.config(triggerErrorCodes=[503]);status=self.host.request('api/bootstrap')['errorTrigger']
        self.assertTrue(status['enabled']);self.assertIsNone(status['since']);self.assertEqual(status['codes'],[503])
    def arm_due_schedule(self, **overrides):
        cfg=self.config(**overrides)
        cfg['schedule'].update(enabled=True,scope='ids',accountIds=['acct-test'])
        b=self.host.request('api/bootstrap')
        self.host.request('api/config',{'config':cfg,'revision':b['configRevision']})
        self.host.close();state=self.host.state;model_like=self.host.model_like
        state[('control','main')]['value']['nextDue']=1
        self.host=Host(state=state);self.host.model_like=model_like;self.addCleanup(self.host.close)
        self.host.request('api/banks/builtin',{})

    def test_manual_does_not_skip_schedule_or_change_next_due(self):
        self.arm_due_schedule()
        # Identical request strings from different sources must remain independent.
        body={'accountIds':['acct-test'],'requestId':'schedule-1'}
        manual=self.host.request('api/submit',body)['submitted'][0]
        self.assertEqual(self.host.request('api/jobs')['nextDue'],1)
        # Assert duplicate rejection while the manual task is still queued.
        self.host.request('api/submit',{'accountIds':['acct-test'],'requestId':'duplicate-manual'},ok=False)
        self.host.tick()
        snapshot=self.host.request('api/jobs');jobs=snapshot['jobs']
        self.assertEqual({j['source'] for j in jobs},{'manual','schedule'})
        self.assertEqual(len({j['id'] for j in jobs}),2)
        self.assertEqual(self.host.request('api/submit',body)['submitted'],[manual])
        self.assertEqual(self.host.request('api/jobs')['nextDue'],snapshot['nextDue'])
        self.assertGreater(snapshot['nextDue'],1)

    def test_schedule_does_not_block_manual_and_sources_take_turns(self):
        self.arm_due_schedule(lowConfidencePercent=100,degradedPercent=100,lowConfidenceRetries=3)
        self.host.tick() # Queue automatic work first.
        scheduled=self.host.request('api/jobs')['jobs'][0]['id']
        manual=self.submit()
        before={identity:len(self.host.request('api/report?id='+identity)['rounds'])
                for identity in [scheduled,manual]}
        executions_before=len(self.host.executions)
        # Each ready source advances one round in the shared callback.
        self.host.tick()
        for identity in [scheduled,manual]:
            report=self.host.request('api/report?id='+identity)
            self.assertEqual(len(report['rounds']),before[identity]+1)
            self.assertEqual(report['status'],'running')
        self.assertEqual(len(self.host.executions),executions_before+2)

    def test_source_scoped_cancel_keeps_other_queue_and_schedule(self):
        self.arm_due_schedule(lowConfidencePercent=100,degradedPercent=100,lowConfidenceRetries=3)
        manual=self.submit();self.host.tick()
        jobs=self.host.request('api/jobs');due=jobs['nextDue']
        scheduled=next(j['id'] for j in jobs['jobs'] if j['source']=='schedule')
        scheduled_status=self.host.request('api/report?id='+scheduled)['status']
        self.assertIn(scheduled_status,('queued','running'))
        self.host.request('api/cancel',{'source':'invalid'},ok=False)
        self.host.request('api/cancel',{'source':'manual'})
        self.assertEqual(self.host.request('api/report?id='+manual)['status'],'cancelled')
        self.assertEqual(self.host.request('api/report?id='+scheduled)['status'],scheduled_status)
        other=self.host.request('api/submit',{'accountIds':['acct-test'],'requestId':'another-manual'})['submitted'][0]
        self.host.request('api/cancel',{'source':'schedule'})
        self.assertEqual(self.host.request('api/report?id='+scheduled)['status'],'cancelled')
        self.assertEqual(self.host.request('api/report?id='+other)['status'],'queued')
        self.assertEqual(self.host.request('api/jobs')['nextDue'],due)

    def test_source_cancel_during_probe_does_not_cancel_other_source(self):
        self.arm_due_schedule(lowConfidencePercent=0,degradedPercent=100)
        self.host.tick();scheduled=self.host.request('api/jobs')['jobs'][0]['id']
        manual=self.submit();original=self.host.callback;observed=[]
        def callback(method,p,body):
            if method=='host.model.stream_read' and not observed:
                observed.append(True)
                self.host.request('api/cancel',{'source':'manual'})
                jobs=self.host.request('api/progress')['jobs']
                auto=next(j for j in jobs if j['id']==scheduled)
                self.assertNotEqual(auto.get('progress',{}).get('stage'),'cancelling')
            return original(method,p,body)
        self.host.callback=callback;self.host.tick(2)
        self.assertTrue(observed)
        self.assertEqual(self.host.request('api/report?id='+manual)['status'],'cancelled')
        self.assertEqual(self.host.request('api/report?id='+scheduled)['status'],'completed')

    def test_partial_update_keeps_active_and_cleans_on_restart(self):
        self.config();old=self.host.request('api/bootstrap')['banks']['active']['hash'];mutate_bank(self.host,built_at='new-build')
        self.host.request('api/banks/check',{});self.host.fail_put=lambda key,value:key[0]=='banks'
        self.host.request('api/banks/apply',{},ok=False);self.assertEqual(self.host.request('api/bootstrap')['banks']['active']['hash'],old)
    def test_update_survives_restart_and_is_used_by_new_tasks(self):
        self.config();mutate_bank(self.host,built_at='new-build');self.host.request('api/banks/check',{})
        updated=self.host.request('api/banks/apply',{})['active']['hash'];state=self.host.state;self.host.close()
        self.host=Host(state=state);self.addCleanup(self.host.close);self.assertEqual(self.host.request('api/bootstrap')['banks']['active']['hash'],updated)
        identity=self.submit();self.host.tick();self.assertEqual(self.host.request('api/report?id='+identity)['bankHash'],updated)
    def test_uncertain_probe_storage_failure_never_replays(self):
        self.config();identity=self.submit()
        self.host.fail_put=lambda key,value:key[0]=='jobs' and bool(value.get('pendingOutcome'))
        with self.assertRaises(AssertionError):self.host.tick()
        self.host.fail_put=None;self.host.tick()
        report=self.host.request('api/report?id='+identity);self.assertEqual(report['status'],'interrupted');self.assertEqual(len(self.host.executions),1)

    def test_progress_and_cancel_do_not_wait_for_probe_lock(self):
        self.config();identity=self.submit();original=self.host.callback;observed=[]
        def callback(method,p,body):
            if method=='host.model.stream_read':
                started=time.monotonic()
                progress=self.host.request('api/progress')
                report=self.host.request('api/report?id='+identity)
                observed.append(time.monotonic()-started)
                self.assertEqual(progress['jobs'][0]['progress']['stage'],'waiting_response')
                self.assertEqual(report['status'],'running')
                self.host.request('api/cancel',{'id':identity})
            return original(method,p,body)
        self.host.callback=callback;self.host.tick()
        self.assertTrue(observed);self.assertLess(observed[0],1)
        report=self.host.request('api/report?id='+identity)
        self.assertEqual(report['status'],'cancelled');self.assertFalse(report['pendingProbe'])
        self.assertEqual(len(self.host.executions),1);self.assertEqual(self.host.closes,1)

    def test_progress_revision_and_stream_updates(self):
        self.config(lowConfidencePercent=0,degradedPercent=100);identity=self.submit()
        first=self.host.request('api/progress');same=self.host.request('api/progress?since='+str(first['revision']))
        self.assertFalse(same['changed']);self.assertIsNone(same['jobs']);self.assertNotIn('banks',first)
        original=self.host.callback;chunks=[]
        def callback(method,p,body):
            if method=='host.model.stream_read' and not chunks:
                chunks.append(True)
                value={'type':'response.output_text.delta','delta':'12,34,'}
                event=raw({'wire':{'protocol':'openai','payload':{'kind':'json','event':None,'data':value}}})
                event=b'GPE2'+struct.pack('>III',len(event),0,0)+event
                return {'events':1,'end':False},b'HME1'+struct.pack('>II',1,len(event))+event
            if method=='host.model.stream_read':
                progress=self.host.request('api/progress')
                self.assertEqual(progress['jobs'][0]['progress']['stage'],'receiving')
                self.assertGreater(progress['jobs'][0]['progress']['detail']['receivedBytes'],0)
            return original(method,p,body)
        self.host.callback=callback;self.host.tick()
        after=self.host.request('api/progress?since='+str(first['revision']))
        self.assertTrue(after['changed']);self.assertEqual(after['jobs'][0]['status'],'completed')

    def test_waiting_retest_does_not_block_other_accounts(self):
        self.host.additional_accounts=[{'id':'acct-two','name':'second','provider':'openai','enabled':True,'status':'normal','groups':[]}]
        self.config(lowConfidencePercent=100,degradedPercent=100,retryDelaySeconds=60)
        ids=self.host.request('api/submit',{'accountIds':['acct-test','acct-two'],'requestId':'fair-queue'})['submitted']
        self.host.tick(2)
        # Within one callback the ready accounts are dispatched together, so
        # execution order is concurrent and not ordered by submission.
        self.assertEqual(sorted(p['account_id'] for p,_ in self.host.executions),['acct-test','acct-two'])
        for identity in ids:self.assertEqual(len(self.host.request('api/report?id='+identity)['rounds']),1)

    def test_parallel_wave_runs_accounts_together_in_one_callback(self):
        self.host.additional_accounts=[
            {'id':'acct-two','name':'second','provider':'openai','enabled':True,'status':'normal','groups':[]},
            {'id':'acct-three','name':'third','provider':'openai','enabled':True,'status':'normal','groups':[]}]
        self.assertEqual(self.host.request('api/bootstrap')['config']['maxConcurrency'],8)
        self.config(lowConfidencePercent=0,degradedPercent=100,maxConcurrency=3)
        ids=self.host.request('api/submit',{'accountIds':['acct-test','acct-two','acct-three'],'requestId':'parallel-wave'})['submitted']
        # A three-second upstream read: serial chains would spend about nine
        # seconds, an overlapped wave waits for one three-second window.
        self.host.model_read_delay=3
        started=time.monotonic();self.host.tick();elapsed=time.monotonic()-started
        self.host.model_read_delay=0
        self.assertLess(elapsed,7.2)
        self.assertEqual(len(self.host.executions),3)
        self.assertEqual(sorted(p['account_id'] for p,_ in self.host.executions),['acct-test','acct-three','acct-two'])
        for identity in ids:
            report=self.host.request('api/report?id='+identity)
            self.assertEqual(report['status'],'completed');self.assertEqual(len(report['rounds']),1)
            self.assertFalse(report['pendingProbe'])

    def test_parallel_wave_cancel_targets_single_job(self):
        self.host.additional_accounts=[{'id':'acct-two','name':'second','provider':'openai','enabled':True,'status':'normal','groups':[]}]
        self.config(lowConfidencePercent=0,degradedPercent=100,maxConcurrency=2)
        ids=self.host.request('api/submit',{'accountIds':['acct-test','acct-two'],'requestId':'parallel-cancel'})['submitted']
        original=self.host.callback;seen=[]
        def callback(method,p,body):
            if method=='host.model.stream_read' and not seen:
                seen.append(method)
                self.host.request('api/cancel',{'id':ids[1]})
            return original(method,p,body)
        self.host.callback=callback;self.host.model_read_delay=2;self.host.tick()
        self.host.model_read_delay=0
        self.assertTrue(seen)
        left=self.host.request('api/report?id='+ids[0]);right=self.host.request('api/report?id='+ids[1])
        self.assertEqual(left['status'],'completed');self.assertEqual(len(left['rounds']),1)
        self.assertEqual(right['status'],'cancelled')
        self.assertEqual(right['attempts'][0]['error'],'管理员取消检测')
        self.assertFalse(right['pendingProbe'])

    def check_dispatch_lanes(self, count, ceiling, calls, late=False):
        h=self.host;ids=self.pool(count)
        self.config(maxConcurrency=ceiling,fastMode=False,lowConfidencePercent=0,degradedPercent=100,triggerErrorCodes=[])
        h.request('api/submit',{'accountIds':ids,'requestId':'lanes'})
        params={'method':'POST','path':'api/dispatch','query':'','content_type':'application/json','headers':[]}
        parents=[h.start_call('management.handle',params,raw({}),timeout_ms=170000) for _ in range(1 if late else calls)]
        peak=0;held=[];per_parent={};original=h.send;receive=h.receive
        target=min(count,ceiling,16*calls)
        # Hold stream reads until all slots are occupied. Never contact a real provider.
        def track():
            meta,data,body=receive()
            if meta.get('method')=='host.model.stream_read':
                per_parent[meta['id']]=meta['parent_id']
            return meta,data,body
        def send(meta,data=None,payload=b''):
            nonlocal peak
            if meta['type']=='result' and meta['id'] in per_parent:
                held.append((meta,data,payload))
                if late and len(held)==16 and len(parents)==1:
                    parents.append(h.start_call('management.handle',params,raw({}),timeout_ms=170000))
                peak=max(peak,len(held))
                parent=per_parent[meta['id']]
                self.assertIn(parent,parents)
                self.assertLessEqual(sum(per_parent[x[0]['id']]==parent for x in held),16)
                if len(held)>=target or len(per_parent)==count:
                    for reply in held:original(*reply)
                    held.clear()
            else:original(meta,data,payload)
        h.send=send;h.receive=track
        for parent in parents:
            data,_=h.finish_call(parent,'management.handle');self.assertEqual(data['status'],200)
        self.assertEqual(peak,target)
        self.assertCountEqual([p['account_id'] for p,_ in h.executions],ids)
        self.assertEqual(h.request('api/progress')['dispatchWorkers'],0)

    def test_dispatch_cancel_releases_helpers(self):
        h=self.host
        self.config(maxConcurrency=64,triggerErrorCodes=[])
        self.submit()
        params={'method':'POST','path':'api/dispatch','query':'','content_type':'application/json','headers':[]}
        parents=[h.start_call('management.handle',params,raw({}),timeout_ms=170000) for _ in range(4)]
        first,_,_=h.receive()
        self.assertEqual(first['type'],'callback')
        leader=first['parent_id']
        h.send({'type':'cancel','id':leader})
        done=set()
        while len(done)<4:
            meta,data,_=h.receive()
            self.assertIn(meta['id'],parents)
            self.assertEqual(meta['type'],'cancelled' if meta['id']==leader else 'result')
            done.add(meta['id'])
        self.assertEqual(h.request('api/progress')['dispatchWorkers'],0)
        self.assertFalse(h.executions)
        h.request('api/dispatch',{})
        self.assertEqual(len(h.executions),1)

    def test_dispatch_concurrency_boundaries(self):
        self.config(maxConcurrency=64,protection={'enabled':True,'concurrency':32})
        b=self.host.request('api/bootstrap')
        self.assertEqual(b['config']['maxConcurrency'],64)
        self.assertEqual(b['config']['protection']['concurrency'],32)
        for value in (0,65):
            self.host.request('api/config',{'config':{**b['config'],'maxConcurrency':value},'revision':b['configRevision']},ok=False)
        self.assertEqual(self.host.request('api/bootstrap')['config']['maxConcurrency'],64)

    def test_dispatch_four_parents(self):self.check_dispatch_lanes(64,64,4)
    def test_dispatch_late_helper(self):self.check_dispatch_lanes(32,32,2,late=True)
    def test_dispatch_partial_lane(self):self.check_dispatch_lanes(31,24,2)
    def test_dispatch_single_parent_fallback(self):self.check_dispatch_lanes(25,64,1)

    def test_sixteen_way_wave_finishes_near_deadline_with_slow_storage(self):
        ids=['acct-test']+[f'acct-{i}' for i in range(1,16)]
        self.host.additional_accounts=[{'id':i,'name':i,'provider':'openai','enabled':True,'status':'normal','groups':[]} for i in ids[1:]]
        self.config(lowConfidencePercent=0,degradedPercent=100,maxConcurrency=16)
        submitted=self.host.request('api/submit',{'accountIds':ids,'requestId':'sixteen-near-deadline'})['submitted']
        self.assertEqual(len(submitted),16)
        original=self.host.callback
        def callback(method,p,body):
            if method=='host.state.put' and p['namespace']=='jobs' and p['value'].get('samples'):
                time.sleep(0.08)
            return original(method,p,body)
        self.host.callback=callback;self.host.model_response_delay=25
        started=time.monotonic();self.host.tick();self.assertLess(time.monotonic()-started,30)
        reports=[self.host.request('api/report?id='+identity) for identity in submitted]
        self.assertTrue(all(not r['pendingProbe'] and len(r['attempts'])==1 for r in reports))
        if any(r['status']=='running' for r in reports):
            self.host.tick();reports=[self.host.request('api/report?id='+identity) for identity in submitted]
        self.assertTrue(all(r['status']=='completed' and len(r['rounds'])==1 for r in reports))
        self.assertEqual(len(self.host.executions),16)

    def test_parent_budget_times_out_cleanly_without_interrupting_job(self):
        self.config();identity=self.submit();self.host.model_read_delay=31
        self.host.tick()
        report=self.host.request('api/report?id='+identity)
        self.assertEqual(report['status'],'running');self.assertFalse(report['pendingProbe'])
        self.assertEqual(len(report['attempts']),1);self.assertIn('超时',report['attempts'][0]['error'])
        self.assertEqual(self.host.closes,1)
        self.host.model_read_delay=0;self.host.tick()
        report=self.host.request('api/report?id='+identity)
        self.assertNotEqual(report['status'],'interrupted');self.assertEqual(len(self.host.executions),2)

    def test_invalid_samples_keep_healthy_worker(self):
        self.config(lowConfidencePercent=0,degradedPercent=100)
        identity=self.submit();original=self.host.callback;workers=set()
        def callback(method,p,body):
            pid=self.host.process.pid
            if sys.platform=='darwin':
                rows=subprocess.check_output(['ps','-axo','ppid=,pid='],text=True).splitlines()
                workers.update(child for parent,child in map(str.split,rows) if int(parent)==pid)
            else:
                workers.update(Path(f'/proc/{pid}/task/{pid}/children').read_text().split())
            if method=='host.model.stream_read':
                return model_events({'type':'response.completed','response':{'output':[{'content':[{'type':'output_text','text':'1,2,3'}]}]}},end=True)
            return original(method,p,body)
        self.host.callback=callback;self.host.tick(3)
        report=self.host.request('api/report?id='+identity)
        self.assertEqual(len(report['attempts']),3);self.assertEqual(len(workers),0)  # scoring runs in-process
        self.assertTrue(all('有效数字' in a['error'] for a in report['attempts']))

    def test_restart_replays_receipt_and_saved_sample_without_model_request(self):
        for boundary in ('receipt','sample'):
            with self.subTest(boundary=boundary):
                if boundary=='sample':
                    # Warm the runtime like setUp: a cold release runtime defers the first probe by design.
                    self.host.close();self.host=Host();self.addCleanup(self.host.close);self.host.request('api/banks/builtin',{})
                self.config(lowConfidencePercent=0,degradedPercent=100)
                identity=self.submit();original=self.host.callback;captured=[]
                def callback(method,p,body):
                    result=original(method,p,body)
                    if method=='host.state.put' and p['namespace']=='jobs' and not captured:
                        if (p['value'].get('pendingOutcome') if boundary=='receipt' else p['value']['samples']):
                            captured.append(copy.deepcopy(self.host.state))
                    return result
                self.host.callback=callback;self.host.tick();self.assertEqual(len(captured),1)
                self.host.close();self.host=Host(state=captured[0]);self.addCleanup(self.host.close)
                report=self.host.request('api/report?id='+identity)
                self.assertEqual(report['status'],'running');self.assertNotIn('pendingOutcome',report)
                self.assertNotIn('pendingOutcome',self.host.request('api/progress')['jobs'][0])
                self.host.tick(2);report=self.host.request('api/report?id='+identity)
                self.assertEqual(report['status'],'completed');self.assertEqual(len(report['attempts']),1)
                self.assertEqual(len(report['rounds']),1);self.assertEqual(len(self.host.executions),0)

    def test_validation_save_failure_replays_receipt_once(self):
        self.config(lowConfidencePercent=0,degradedPercent=100)
        identity=self.submit();failed=[]
        def fail(key,value):
            if key==('jobs',identity) and value['samples'] and not failed:
                failed.append(True);return True
            return False
        self.host.fail_put=fail
        with self.assertRaisesRegex(AssertionError,'state unavailable'):self.host.tick()
        saved=self.host.state[('jobs',identity)]['value']
        self.assertIsNotNone(saved.get('pendingOutcome'));self.assertEqual(saved['attempts'],[])
        self.host.fail_put=None;self.host.request('api/bootstrap');self.host.tick(2)
        report=self.host.request('api/report?id='+identity)
        self.assertEqual(report['status'],'completed');self.assertEqual(len(report['attempts']),1)
        self.assertEqual(len(self.host.executions),1)

    def test_receipt_write_ack_timeout_recovers_known_result(self):
        self.config(lowConfidencePercent=0,degradedPercent=100)
        identity=self.submit();original=self.host.callback;delayed=[]
        def callback(method,p,body):
            result=original(method,p,body)
            if method=='host.state.put' and p['namespace']=='jobs' and p['value'].get('pendingOutcome') and not delayed:
                delayed.append(True);self.host.callback_response_delay=20
            return result
        self.host.callback=callback
        with self.assertRaisesRegex(AssertionError,'保存超过维护预算'):self.host.tick(budget_ms=8000)
        self.host.request('api/bootstrap');self.host.tick(2)
        report=self.host.request('api/report?id='+identity)
        self.assertEqual(report['status'],'completed');self.assertEqual(len(report['attempts']),1)
        self.assertEqual(len(self.host.executions),1)

    def test_sixteen_invalid_answers_near_deadline_do_not_interrupt(self):
        self.host.additional_accounts=[{'id':f'acct-invalid-{i}','name':str(i),'provider':'openai','enabled':True,'status':'normal','groups':[]} for i in range(15)]
        self.config(maxConcurrency=16,lowConfidencePercent=0,degradedPercent=100)
        ids=self.host.request('api/submit',{'accountIds':['acct-test',*[a['id'] for a in self.host.additional_accounts]],'requestId':'invalid-wave'})['submitted']
        original=self.host.callback
        def callback(method,p,body):
            if method=='host.model.stream_read':
                text=','.join(str(i%355+1) for i in range(150))
                return model_events({'type':'response.completed','response':{'output':[{'content':[{'type':'output_text','text':text}]}]}},end=True)
            result=original(method,p,body)
            if method=='host.state.put' and p['namespace']=='jobs' and (p['value'].get('pendingOutcome') or p['value']['attempts']):
                self.host.callback_response_delay=0.08
            return result
        self.host.callback=callback;self.host.model_response_delay=26.2
        self.host.tick();self.host.request('api/bootstrap')
        reports=[self.host.request('api/report?id='+identity) for identity in ids]
        self.assertTrue(all(r['status']=='running' and not r['pendingProbe'] for r in reports))
        self.assertTrue(all(len(r['attempts'])==1 for r in reports));self.assertEqual(len(self.host.executions),16)

    def test_full_sixteen_way_timeouts_use_configured_retry_limit(self):
        self.host.additional_accounts=[{'id':f'acct-timeout-{i}','name':str(i),'provider':'openai','enabled':True,'status':'normal','groups':[]} for i in range(15)]
        self.config(maxConcurrency=16,failureRetries=2)
        ids=self.host.request('api/submit',{'accountIds':['acct-test',*[a['id'] for a in self.host.additional_accounts]],'requestId':'full-wave-timeout'})['submitted']
        self.host.model_response_delay=10
        self.host.tick(2,budget_ms=8000)
        reports=[self.host.request('api/report?id='+identity) for identity in ids]
        self.assertTrue(all(r['status']=='running' and len(r['attempts'])==2 for r in reports))
        self.host.tick(budget_ms=8000)
        reports=[self.host.request('api/report?id='+identity) for identity in ids]
        self.assertTrue(all(r['status']=='failed' and len(r['attempts'])==3 for r in reports))
        for r in reports:
            self.assertIn('宿主调用预算超时',r['message'])
            self.assertTrue(all(a['diagnostics']['fullWindow'] for a in r['attempts']))
            self.assertTrue(all(a['diagnostics']['budgetMs']<6500 for a in r['attempts']))
        self.assertEqual(len(self.host.executions),48)

    def test_later_wave_defers_without_spending_attempt(self):
        self.host.additional_accounts=[{'id':'acct-later','name':'later','provider':'openai','enabled':True,'status':'normal','groups':[]}]
        self.config(maxConcurrency=1,lowConfidencePercent=0,degradedPercent=100)
        ids=self.host.request('api/submit',{'accountIds':['acct-test','acct-later'],'requestId':'later-wave'})['submitted']
        self.host.model_response_delay=3;self.host.tick(budget_ms=10000)
        self.assertEqual(len(self.host.executions),1)
        later=self.host.request('api/report?id='+ids[1])
        self.assertEqual(later['roundAttempts'],0);self.assertFalse(later['pendingProbe'])
        self.assertEqual(later['progress']['stage'],'waiting_request')
        self.host.model_response_delay=0;self.host.tick()
        self.assertEqual(self.host.request('api/report?id='+ids[1])['status'],'completed')
        self.assertEqual(len(self.host.executions),2)

    def test_completed_event_drains_host_eof_without_cancellation(self):
        self.config(lowConfidencePercent=0,degradedPercent=100)
        identity=self.submit();original=self.host.callback;reads=[]
        def callback(method,p,body):
            if method=='host.model.stream_read':
                reads.append(True)
                if len(reads)==1:
                    text=model_reply()
                    return model_events({'type':'response.completed','response':{'output':[{'content':[{'type':'output_text','text':text}]}]}},end=False)
                return model_events(end=True)
            return original(method,p,body)
        self.host.callback=callback;self.host.tick()
        report=self.host.request('api/report?id='+identity)
        self.assertEqual(report['status'],'completed');self.assertEqual(len(reads),2)
        self.assertEqual(self.host.closes,0);self.assertEqual(report['attempts'][0]['diagnostics']['kind'],'completed')

    def test_oversized_receipt_is_bounded_and_not_retried(self):
        self.config(autoDisable=True)
        identity=self.submit();original=self.host.callback
        def callback(method,p,body):
            if method=='host.model.stream_read':
                return model_events({'type':'response.completed','response':{'output':[{'content':[{'type':'output_text','text':'1,'*20000}]}]}},end=True)
            return original(method,p,body)
        self.host.callback=callback;self.host.tick(2)
        report=self.host.request('api/report?id='+identity)
        self.assertEqual(report['status'],'failed');self.assertIn('可持久化样本上限',report['message'])
        self.assertEqual(len(self.host.executions),1);self.assertEqual(len(report['attempts']),1)
        self.assertNotIn('pendingOutcome',report);self.assertEqual(self.host.disable_calls,0)

    def test_revoked_token_is_actionable_with_zero_retries(self):
        self.config(autoDisable=True,failureRetries=0);identity=self.submit();original=self.host.callback;self.host.fail_model=True
        def callback(method,p,body):
            try:return original(method,p,body)
            except SimulatedFault:
                if method=='host.model.execute_stream':
                    raise SimulatedFault('OpenAI upstream failure: kind=unauthorized, status=401, code=token_revoked')
                raise
        self.host.callback=callback;self.host.tick(3)
        report=self.host.request('api/report?id='+identity)
        self.assertEqual(report['status'],'failed');self.assertIn('刷新凭据或重新授权',report['message'])
        self.assertEqual(len(self.host.executions),1);self.assertEqual(self.host.disable_calls,0)

    def test_rejected_request_retry_counts_include_zero_and_ninety_nine(self):
        for retries in [0,2,99]:
            with self.subTest(retries=retries):
                self.config(failureRetries=retries)
                identity=self.host.request('api/submit',{'accountIds':['acct-test'],'requestId':f'retry-{retries}'})['submitted'][0]
                self.host.fail_model=True;before=len(self.host.executions)
                self.host.tick(retries+1)
                report=self.host.request('api/report?id='+identity)
                self.assertEqual(report['status'],'failed');self.assertEqual(len(report['attempts']),retries+1)
                self.assertEqual(len(self.host.executions)-before,retries+1)
                self.assertEqual(report['disableState'],'none');self.assertTrue(self.host.enabled)
                self.assertNotIn('secret',json.dumps(report))
                self.host.tick();self.assertEqual(len(self.host.executions)-before,retries+1)

    def test_rejected_request_disables_after_retries_and_action_retry_does_not_probe(self):
        self.config(failureRetries=1,requestRejectedAction='disable',autoDisable=False,autoMoveGroup=True,targetGroupId='group-degraded')
        identity=self.submit();self.host.fail_model=True;self.host.fail_disable=True
        self.host.tick();self.assertTrue(self.host.enabled);self.assertEqual(self.host.disable_calls,0)
        self.host.tick();report=self.host.request('api/report?id='+identity)
        self.assertEqual(report['status'],'failed');self.assertEqual(report['verdict'],'inconclusive')
        self.assertEqual(report['disableState'],'failed');self.assertNotIn('已确认降智',report['message'])
        self.assertEqual(self.host.move_calls,0);self.assertEqual(len(self.host.executions),2)
        self.config(requestRejectedAction='continue',failureRetries=99)
        self.host.fail_disable=False
        self.host.request('api/retry-disable',{'id':identity})
        report=self.host.request('api/report?id='+identity)
        self.assertEqual(report['disableState'],'disabled');self.assertFalse(self.host.enabled)
        self.assertIn('已关闭账户调度',report['message']);self.assertNotIn('已确认降智',report['message'])
        self.assertEqual(len(self.host.executions),2);self.assertEqual(self.host.move_calls,0)

    def test_rejected_request_disable_checks_identity(self):
        self.config(failureRetries=0,requestRejectedAction='disable')
        identity=self.submit();original=self.host.callback;self.host.fail_model=True
        def callback(method,p,body):
            if method=='host.model.execute_stream':self.host.identity='replacement'
            return original(method,p,body)
        self.host.callback=callback;self.host.tick()
        report=self.host.request('api/report?id='+identity)
        self.assertEqual(report['disableState'],'failed');self.assertIn('身份已变化',report['disableError'])
        self.assertEqual(self.host.disable_calls,0);self.assertTrue(self.host.enabled)

    def test_rejected_request_continue_remains_eligible_for_next_schedule(self):
        config=self.config(failureRetries=0,requestRejectedAction='continue',lowConfidencePercent=0,degradedPercent=100)
        identity=self.submit();self.host.fail_model=True;self.host.tick()
        self.assertEqual(self.host.request('api/report?id='+identity)['status'],'failed')
        config['schedule'].update(enabled=True,scope='ids',accountIds=['acct-test'])
        self.config(**config)
        self.host.close();state=self.host.state;state[('control','main')]['value']['nextDue']=1
        self.host=Host(state=state);self.addCleanup(self.host.close);self.host.tick(2)
        jobs=self.host.request('api/jobs')['jobs'];scheduled=[j for j in jobs if j['source']=='schedule']
        self.assertEqual(len(scheduled),1);self.assertEqual(scheduled[0]['status'],'completed')
        self.assertEqual(self.host.disable_calls,0);self.assertEqual(len(self.host.executions),1)

    def test_failure_retry_snapshot_survives_restart_and_success(self):
        self.config(failureRetries=2,requestRejectedAction='continue',lowConfidencePercent=0,degradedPercent=100)
        identity=self.submit();self.host.fail_model=True;self.host.tick()
        self.config(failureRetries=0,requestRejectedAction='disable')
        self.host.close();self.host=Host(state=self.host.state);self.addCleanup(self.host.close)
        self.host.fail_model=True;self.host.tick()
        report=self.host.request('api/report?id='+identity)
        self.assertEqual(report['status'],'running');self.assertEqual(len(report['attempts']),2)
        self.assertEqual(self.host.request('api/jobs')['jobs'][0]['attemptLimit'],3)
        self.host.fail_model=False;self.host.tick()
        report=self.host.request('api/report?id='+identity)
        self.assertEqual(report['status'],'completed');self.assertEqual(len(report['attempts']),3)
        self.assertEqual(self.host.disable_calls,0)

    def test_transient_failure_with_zero_retries_does_not_disable(self):
        self.config(failureRetries=0,requestRejectedAction='disable');identity=self.submit();original=self.host.callback
        def callback(method,p,body):
            result=original(method,p,body)
            if method=='host.model.execute_stream':raise SimulatedFault('upstream temporarily unavailable status=503')
            return result
        self.host.callback=callback;self.host.tick(2)
        report=self.host.request('api/report?id='+identity)
        self.assertEqual(report['status'],'failed');self.assertEqual(len(report['attempts']),1)
        self.assertEqual(self.host.disable_calls,0);self.assertTrue(self.host.enabled)

    def test_retry_history_storage_limit_stops_without_disabling(self):
        self.config(failureRetries=99,requestRejectedAction='disable')
        identity=self.submit();self.host.fail_model=True;self.host.tick()
        self.host.close();state=copy.deepcopy(self.host.state)
        job=state[('jobs',identity)]['value'];attempt=job['attempts'][0]
        while len(raw(job)) < 241000:job['attempts'].append(copy.deepcopy(attempt))
        self.host=Host(state=state);self.addCleanup(self.host.close);self.host.fail_model=True;self.host.tick(2)
        report=self.host.request('api/report?id='+identity)
        self.assertEqual(report['status'],'failed');self.assertIn('任务记录超过',report['message'])
        self.assertEqual(report['attempts'][-1]['diagnostics']['kind'],'persistence_limit')
        self.assertEqual(self.host.disable_calls,0);self.assertEqual(len(self.host.executions),1)

if __name__=='__main__':
    parser=argparse.ArgumentParser();parser.add_argument('--binary',type=Path,default=BINARY);args,remaining=parser.parse_known_args();BINARY=args.binary
    unittest.main(argv=[sys.argv[0],*remaining])
