#!/usr/bin/env python3
"""Finite local API qualification over existing synthetic app/device records.
No model calls, writes, user-artifact changes, or credentials in evidence.
"""
import copy
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / 'scripts'))
from collection_local import load_env, request

env = load_env(ROOT / '.local/collection.env')
token = env['COLLECTION_API_TOKEN'].strip("'\"")
host = 'http://127.0.0.1:' + env.get('COLLECTION_API_PORT', '8091')
collection = 'demo_intune_app_devices'
base = '/v2/collections/' + collection

def call(path, value):
    status, raw = request(host, token, 'POST', path, json.dumps(value).encode())
    body = json.loads(raw) if raw else {}
    if status != 200:
        raise AssertionError(f'{path}: HTTP {status}, {body.get("code", "query failure")}')
    return body

rows = [json.loads(line) for line in (ROOT / '.local/integration-demo-v1/intune_app_devices.jsonl').read_text().splitlines()]
schema = call(base + '/schema', {})
fields = call(base + '/fields/search', {'generation': schema['generation'], 'limit': 100})['fields']
ids = {item['path']: item['field_id'] for item in fields}
order_id = ids['$["managedDeviceId"]']
filter_id = ids['$["detectedAppId"]']
query = {'collections': [{'collection': collection, 'generation': schema['generation']}], 'limits': {'rows': 37, 'bytes': 1048576}, 'plan': {'version': 'join_tree_v1', 'collection': collection, 'output': collection, 'mode': 'records'}}
parent = call(base + '/queries/snapshots/start', query)['snapshot']
report = {'collection': collection, 'records': len(rows), 'page_rows': 37, 'model_calls': 0, 'cases': []}
try:
    metadata = call(base + '/queries/snapshots/fields', {'token': parent['token'], 'collection': collection, 'search': {'generation': schema['generation'], 'limit': 100}})
    assert all(not item.get('examples') for item in metadata['fields'])
    for desc, filtered in [(False, False), (True, False), (True, True)]:
        q = copy.deepcopy(query)
        q['plan']['order_by'] = {'field': order_id, 'desc': desc}
        selection = rows
        if filtered:
            # Choose a real value near the end of the ID scan, not the first page.
            value = sorted(rows, key=lambda row: row['id'])[-1]['document']['detectedAppId']
            q['plan']['predicates'] = [{'side': collection, 'field': filter_id, 'op': 'eq', 'value': value}]
            selection = [row for row in rows if row['document']['detectedAppId'] == value]
        expected = sorted(sorted(selection, key=lambda row: row['id']), key=lambda row: row['document']['managedDeviceId'], reverse=desc)
        page = call(base + '/queries/snapshots/page', {'token': parent['token'], 'query': q})
        got, pages, cursor = [], 0, ''
        while True:
            pages += 1
            assert pages <= 8 and page['page_complete'] and len(page['records']) <= 37
            recorded = page['executed_queries'][0]['plan']['order_by']
            assert recorded['field'] == order_id and recorded.get('desc', False) == desc
            got.extend(page['records'])
            if not page['has_more']: break
            cursor = page['next_cursor']
            page = call(base + '/queries/pages/continue', {'cursor': cursor})
        assert [row['id'] for row in got] == [row['id'] for row in expected]
        assert [json.loads(row['raw']) for row in got] == [row['document'] for row in expected]
        if cursor:
            status, _ = request(host, token, 'POST', base + '/queries/pages/close', json.dumps({'cursor': cursor}).encode())
            assert status == 204
        report['cases'].append({'descending': desc, 'filtered': filtered, 'pages': pages, 'returned': len(got), 'exact_order_and_payloads': True})
    report['snapshot_fields_without_samples'] = True
finally:
    status, _ = request(host, token, 'POST', base + '/queries/snapshots/close', json.dumps({'token': parent['token']}).encode())
    assert status == 204
out = ROOT / 'tests/demo/table-paging-2026-11-17.json'
out.write_text(json.dumps(report, indent=2) + '\n')
print(json.dumps(report))
