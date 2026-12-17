#!/usr/bin/env python3
"""Create a separate demo dashboard through the normal UI API and real planner.

Requires a completed integration_demo.py load. Never changes the home preference.
Result checks use the independently generated oracle, never hard-coded panel data.
"""
import json

from collection_local import load_env, request
from integration_demo import ROOT, VERSION, encode, generate, oracle


def validate(widget, expected):
    if expected is None:
        assert widget['component']['kind'] == 'text'
        return
    render = widget['render']
    data = render['data']
    kind = render['component']['kind']
    if kind in ('stat', 'gauge'):
        actual = data['exact_result']['count']
    elif kind == 'bar':
        encoding = render['component']['encoding']
        actual = {str(row[encoding['x']]): row[encoding['y']] for row in data['rows']}
    else:
        actual = sorted(row['id'] for row in data['rows'])
    if actual != expected:
        raise RuntimeError(f'{widget["name"]}: expected {expected!r}, received {actual!r}')


def main():
    directory = ROOT / '.local' / 'integration-demo-v1'
    loaded = json.loads((directory / 'load-demo_.json').read_text())
    records = generate()
    expected = oracle(records)
    high_open_ids = sorted(a['id'] for a in records['defender_alerts'].values()
                           if a['severity'] == 'High' and a['status'] != 'Resolved')
    assert loaded['version'] == VERSION
    for source, count in expected['counts'].items():
        entry = loaded['verified']['demo_' + source]
        assert entry['all_raw_bytes_match'] and entry['records'] == count
    values = load_env(ROOT / '.local' / 'collection.env')
    host = 'http://127.0.0.1:' + values.get('UI_PORT', '8092')
    token = values['COLLECTION_API_TOKEN'].strip('\"\'')
    def call(method, path, body=None, status=200):
        code, raw = request(host, token, method, path, None if body is None else encode(body))
        if code != status:
            raise RuntimeError(f'{method} {path}: HTTP {code}: {raw[:800].decode(errors="replace")}')
        return json.loads(raw) if raw else None
    journal = directory / 'dashboard.json'
    if journal.exists():
        state = json.loads(journal.read_text())
        assert state['host'] == host and state['version'] == VERSION
    else:
        created = call('POST', '/ui/dashboards', {'name': 'Aster Labs · Security & IT', 'description': 'Synthetic Entra, Okta, Intune and Defender data · 17 Nov 2026'}, 201)
        state = {'host': host, 'version': VERSION, 'dashboard_id': created['id'], 'validated': {}}
        journal.write_text(json.dumps(state, indent=2) + '\n')
    base = '/ui/dashboards/' + state['dashboard_id']
    definition = call('GET', base + '?definitions=true')
    existing = {w['name']: w for w in definition['widgets']}
    panels = [
        ('Managed devices', 'stat', 'intune_devices', 'Count all records.', 'kpi', expected['counts']['intune_devices']),
        ('Protected machines', 'stat', 'defender_machines', 'Count all records.', 'kpi', expected['counts']['defender_machines']),
        ('Open alerts', 'stat', 'defender_alerts', 'Count alerts where status equals New or InProgress.', 'kpi', expected['open_alerts']),
        ('High severity · open', 'stat', 'defender_alerts', 'Count alerts where severity equals High AND status is either New or InProgress.', 'kpi', expected['high_open_alerts']),
        ('Alerts by severity', 'bar', 'defender_alerts', 'Count all alerts grouped by severity.', 'half', expected['alert_severity']),
        ('Compliant devices / 72', 'gauge', 'intune_devices', 'Count devices where complianceState equals compliant.', 'half', expected['device_compliance']['compliant']),
        ('High-severity open alerts', 'table', 'defender_alerts', 'Show all alert records where severity equals High AND status is either New or InProgress.', 'full', high_open_ids),
        ('About this dataset', 'text', '', '', 'full', None),
    ]
    for name, kind, source, question, size, answer in panels:
        if name in existing:
            print(f'{name}: already exists; preserved', flush=True)
            continue
        if name in state.get('failed', {}):
            print(f'{name}: previous failure retained; not retried automatically', flush=True)
            continue
        body = {'name': name, 'kind': kind, 'collection': 'demo_' + source if source else '', 'question': question, 'layout_hint': size}
        if kind == 'gauge':
            body.update(min=0, max=72)
        if kind == 'text':
            body['text'] = '# Aster Labs\nFictional company · snapshot dated **17 November 2026**.\n\n- 875 records from Entra, Okta, Intune and Microsoft Defender shapes.\n- Open alerts have status New or InProgress.\n- Source IDs differ: connect Intune and Defender through the Entra device registration ID.\n- Missing owners, stale devices and older software versions are intentional.\n\nFilter the schema catalog by **aster-labs** to explore all ten collections.'
        print(f'{name}: querying and creating', flush=True)
        try:
            saved = call('POST', base + '/widgets/create', body, 201)
        except RuntimeError as error:
            state.setdefault('failed', {})[name] = {'request': body, 'error': str(error)}
            journal.write_text(json.dumps(state, indent=2) + '\n')
            print(f'{name}: unavailable; failure retained in dashboard.json', flush=True)
            continue
        try:
            validate(saved, answer)
        except Exception:
            # Remove only the panel just created by this script if its answer is wrong.
            (directory / 'dashboard-failed-panel.json').write_text(json.dumps(saved, indent=2) + '\n')
            call('DELETE', base + '/widgets/' + saved['id'], {'expected_revision': saved['revision']}, 204)
            raise
        state['validated'][name] = {'widget_id': saved['id'], 'kind': kind, 'expected': answer, 'passed': True}
        journal.write_text(json.dumps(state, indent=2) + '\n')
    if state.get('failed'):
        print('Unavailable panels (failures retained, no automatic retries): ' + ', '.join(state['failed']))
    print(host + '/dashboards/' + state['dashboard_id'])


if __name__ == '__main__':
    main()
