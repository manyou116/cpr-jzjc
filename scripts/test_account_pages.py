"""Run after building the integrated plugin: python3 -B scripts/test_account_pages.py"""
import json
import unittest
from urllib.parse import parse_qs, urlsplit

from protocol_smoke import Host, SimulatedFault, raw


class AccountHost(Host):
    def __init__(self):
        super().__init__()
        self.pages = []
        self.rows = [{'id': str(i), 'name': str(i), 'provider': 'openai', 'enabled': True}
                     for i in range(1001)]
        self.fail = False

    def callback(self, method, p, body):
        if method == 'host.http.dispatch' and p['uri'].startswith('/api/admin/accounts?'):
            query = parse_qs(urlsplit(p['uri']).query)
            page, size = int(query['page'][0]), int(query['pageSize'][0])
            self.pages.append(page)
            if self.fail:
                raise SimulatedFault('account list unavailable')
            data = {'items': self.rows[(page - 1) * size:page * size], 'total': len(self.rows)}
            handle = self.stream(raw({'code': 200, 'data': data}))
            return {'status': 200, 'version': 'HTTP/1.1', 'headers': [],
                    'body': {'kind': 'handle', 'handle': handle},
                    'response': None, 'session': False}, b''
        return super().callback(method, p, body)


class AccountPageTests(unittest.TestCase):
    def setUp(self):
        self.host = AccountHost()
        self.addCleanup(self.host.close)

    def test_walk_refresh_and_bounds(self):
        h = self.host
        ids = []
        offset = 0
        for expected in (500, 1000, None):
            page = h.request(f'api/accounts?offset={offset}')
            self.assertEqual(set(page), {'accounts', 'nextOffset'})
            self.assertEqual(page['nextOffset'], expected)
            ids.extend(row['id'] for row in page['accounts'])
            offset = expected
        self.assertEqual(ids, [row['id'] for row in h.rows])
        self.assertEqual(h.request('api/accounts?offset=1001'), {'accounts': [], 'nextOffset': None})
        error = h.request('api/accounts?offset=1002', ok=False)
        self.assertIn('账户分页位置无效', error['error']['message'])
        self.assertEqual(h.pages, list(range(1, 12)))
        h.rows[0]['name'] = h.rows[500]['name'] = 'changed'
        self.assertEqual(h.request('api/accounts')['accounts'][0]['name'], 'changed')
        self.assertEqual(h.request('api/accounts?offset=500')['accounts'][0]['name'], 'changed')
        self.assertEqual(h.pages, list(range(1, 12)) * 2)

    def test_cold_continuation_and_failed_refresh(self):
        h = self.host
        self.assertEqual(h.request('api/accounts?offset=1000')['accounts'][0]['id'], '1000')
        h.fail = True
        h.request('api/accounts?offset=0', ok=False)
        h.fail = False
        h.rows[500]['name'] = 'recovered'
        self.assertEqual(h.request('api/accounts?offset=500')['accounts'][0]['name'], 'recovered')
        self.assertEqual(h.pages, list(range(1, 12)) + [1] + list(range(1, 12)))

    def test_concurrent_first_pages_share_scan(self):
        h = self.host
        # Two calls on one protocol connection. Only one reader pumps callbacks;
        # Host.request itself assumes exclusive ownership of the receive loop.
        ids = (h.sequence, h.sequence + 2)
        h.sequence += 4
        for i in ids:
            context = dict(call_id=i, instance_id='test', generation=1, incarnation='test-run',
                           stage='management', timeout_ms=30000, resource_stream=False,
                           resource_scope_id=f'scope-{i}', request_id=None, attempt_id=None,
                           account_id=None, credential_revision=None)
            h.send(dict(type='call', id=i, method='management.handle', context=context),
                   dict(method='GET', path='api/accounts', query='offset=0',
                        content_type=None, headers=[]))
        replies = {}
        while len(replies) < 2:
            meta, data, body = h.receive()
            if meta['type'] == 'callback':
                result, payload = h.callback(meta['method'], data, body)
                h.send({'type': 'result', 'id': meta['id']}, result, payload)
            else:
                self.assertEqual(meta['type'], 'result')
                self.assertIn(meta['id'], ids)
                self.assertEqual(data['status'], 200)
                replies[meta['id']] = json.loads(body)
        self.assertEqual(replies[ids[0]], replies[ids[1]])
        self.assertEqual(replies[ids[0]]['nextOffset'], 500)
        self.assertEqual(h.pages, list(range(1, 12)))


if __name__ == '__main__':
    unittest.main()
