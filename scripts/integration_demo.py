#!/usr/bin/env python3
"""Deterministic, documented vendor-shaped demo. No production connectors or credentials.

Generate locally; load through normal v2 operations and verify publication and raw bytes.
Existing differing records are never overwritten. See tests/demo/README.md.
"""
from __future__ import annotations

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
import hashlib
import json
from pathlib import Path
import re
import threading
import time
import urllib.parse
import uuid

from collection_local import load_env, request

ROOT = Path(__file__).resolve().parents[1]
VERSION = 'aster-integrations-v1'
AS_OF = datetime(2026, 11, 17, 12, tzinfo=timezone.utc)
NAMESPACE = uuid.UUID('9d32d358-bfbf-4972-9c0d-02a8613b1d25')
SOURCES = {
    'entra_users': ('Entra', 'GET /v1.0/users?$select=id,displayName,userPrincipalName,mail,accountEnabled,department,jobTitle,officeLocation,userType,createdDateTime,businessPhones', 'https://learn.microsoft.com/en-us/graph/api/resources/user?view=graph-rest-1.0'),
    'entra_devices': ('Entra', 'GET /v1.0/devices', 'https://learn.microsoft.com/en-us/graph/api/resources/device?view=graph-rest-1.0'),
    'okta_users': ('Okta', 'GET /api/v1/users (including deprovisioned users by explicit status filter)', 'https://developer.okta.com/docs/api/openapi/okta-management/management/tags/user/other/getuser'),
    'okta_groups': ('Okta', 'GET /api/v1/groups', 'https://developer.okta.com/docs/api/openapi/okta-management/management/tags/group/other/getgroup'),
    'okta_group_memberships': ('Okta', 'GET /api/v1/groups/{groupId}/users; collector records the URL groupId and returned user id', 'https://developer.okta.com/docs/api/openapi/okta-management/management/tags/group/other/listgroupusers'),
    'intune_devices': ('Intune', 'GET /v1.0/deviceManagement/managedDevices', 'https://learn.microsoft.com/en-us/graph/api/resources/intune-devices-manageddevice?view=graph-rest-1.0'),
    'intune_detected_apps': ('Intune', 'GET /v1.0/deviceManagement/detectedApps', 'https://learn.microsoft.com/en-us/graph/api/resources/intune-devices-detectedapp?view=graph-rest-1.0'),
    'intune_app_devices': ('Intune', 'GET /v1.0/deviceManagement/detectedApps/{detectedAppId}/managedDevices; collector records both endpoint identities', 'https://learn.microsoft.com/en-us/graph/api/intune-devices-manageddevice-list?view=graph-rest-1.0'),
    'defender_machines': ('Defender', 'GET /api/machines', 'https://learn.microsoft.com/en-us/defender-endpoint/api/machine'),
    'defender_alerts': ('Defender', 'GET /api/alerts', 'https://learn.microsoft.com/en-us/defender-endpoint/api/alerts'),
}


def guid(kind, index):
    return str(uuid.uuid5(NAMESPACE, f'{kind}/{index}'))


def digest(kind, index, length=40):
    return hashlib.sha256(f'{VERSION}/{kind}/{index}'.encode()).hexdigest()[:length]


def timestamp(days=0, hours=0):
    return (AS_OF - timedelta(days=days, hours=hours)).isoformat(timespec='seconds').replace('+00:00', 'Z')


def encode(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(',', ':')).encode()


def generate():
    records = {name: {} for name in SOURCES}
    def put(name, item):
        assert item['id'] not in records[name]
        records[name][item['id']] = item
    departments = ['Engineering', 'Finance', 'Sales', 'Operations', 'People', 'Security']
    first_names = ['Maya', 'Jonah', 'Sofia', 'Elias', 'Amara', 'Noah', 'Mei', 'Luca', 'Nadia', 'Theo']
    last_names = ['Patel', 'Rivera', 'Chen', 'Mensah', 'Novak', 'Santos']
    people = []
    for i in range(60):
        first, last = first_names[i % 10], last_names[i // 10]
        login = f'{first.lower()}.{last.lower()}@aster.example.test'
        person = {'index': i, 'id': guid('entra-user', i), 'login': login, 'name': f'{first} {last}', 'department': departments[i % 6]}
        people.append(person)
        put('entra_users', {'id': person['id'], 'displayName': person['name'], 'userPrincipalName': login,
            'mail': None if i >= 58 else login, 'accountEnabled': i not in (5, 17, 41, 53),
            'department': person['department'] if i < 58 else None, 'jobTitle': 'Contractor' if i >= 54 else ['Engineer', 'Analyst', 'Account Executive', 'Operations Specialist', 'People Partner', 'Security Analyst'][i % 6],
            'officeLocation': ['Boise', 'London', 'Remote'][i % 3], 'userType': 'Member',
            'createdDateTime': timestamp(120 + i * 4), 'businessPhones': []})
        if i < 56:
            status = 'DEPROVISIONED' if i in (5, 41) else 'SUSPENDED' if i in (17, 53) else 'STAGED' if i == 55 else 'LOCKED_OUT' if i == 24 else 'ACTIVE'
            put('okta_users', {'id': '00u' + digest('okta-user', i, 17), 'status': status,
                'created': timestamp(120 + i * 4), 'activated': None if status == 'STAGED' else timestamp(119 + i * 4),
                'statusChanged': timestamp(3 if status != 'ACTIVE' else 20), 'lastLogin': None if status == 'STAGED' else timestamp(45 if status == 'DEPROVISIONED' else i % 9, i % 12),
                'lastUpdated': timestamp(2), 'passwordChanged': None if status == 'STAGED' else timestamp(20 + i % 30),
                'profile': {'login': login, 'email': login, 'firstName': first, 'lastName': last, 'displayName': person['name'],
                    'department': person['department'], 'organization': 'Aster Labs', 'employeeNumber': f'A{i+1000}',
                    'title': 'Contractor' if i >= 54 else 'Team member', 'city': ['Boise', 'London', 'Remote'][i % 3]}})
    for i, name in enumerate(['Everyone', *departments, 'VPN access', 'Privileged administrators', 'Contractors']):
        group_id = '00g' + digest('okta-group', i, 17)
        put('okta_groups', {'id': group_id, 'type': 'BUILT_IN' if i == 0 else 'OKTA_GROUP',
            'created': timestamp(400), 'lastUpdated': timestamp(20), 'lastMembershipUpdated': timestamp(1),
            'objectClass': ['okta:user_group'], 'profile': {'name': name, 'description': f'Aster Labs {name.lower()}'}})
        for person in people[:56]:
            n = person['index']
            member = i == 0 or name == person['department'] or (name == 'VPN access' and n % 3 != 0) or (name == 'Privileged administrators' and n in (0, 11, 17, 35)) or (name == 'Contractors' and n >= 54)
            if member:
                user_id = '00u' + digest('okta-user', n, 17)
                put('okta_group_memberships', {'id': f'{group_id}:{user_id}', 'groupId': group_id, 'userId': user_id})
    devices = []
    for i in range(90):
        person = people[i % 60]
        os_name = 'Windows' if i % 10 < 6 else 'macOS' if i % 10 < 8 else 'iOS' if i % 10 == 8 else 'Android'
        if i >= 72:
            os_name = 'Linux' if i % 2 else 'Windows Server'
        unowned = i % 13 == 0 or i >= 72
        stale_days = 32 + i % 14 if i % 11 == 0 else i % 4
        version = {'Windows': '10.0.26100.2605', 'macOS': '15.2', 'iOS': '18.2', 'Android': '15', 'Linux': '24.04', 'Windows Server': '10.0.20348.2849'}[os_name]
        compliance = 'noncompliant' if i % 9 == 0 else 'inGracePeriod' if i % 17 == 0 else 'unknown' if i % 19 == 0 else 'compliant'
        device = {'index': i, 'hostname': f'AST-{ "SRV" if i >= 72 else "MOB" if os_name in ("iOS", "Android") else "LT"}-{i+1:04}',
            'person': person, 'os': os_name, 'version': version, 'stale_days': stale_days, 'unowned': unowned,
            'compliance': compliance, 'aad_id': guid('device-registration', i)}
        devices.append(device)
        if i < 84:
            put('entra_devices', {'id': guid('entra-device-object', i), 'deviceId': device['aad_id'],
                'displayName': device['hostname'], 'accountEnabled': i % 23 != 0, 'operatingSystem': os_name,
                'operatingSystemVersion': version, 'isManaged': i < 72, 'isCompliant': compliance == 'compliant' if i < 72 else None,
                'trustType': ('AzureAd' if os_name == 'Windows' else 'Workplace') if i < 72 else 'ServerAd', 'registrationDateTime': timestamp(180 + i),
                'approximateLastSignInDateTime': None if i == 83 else timestamp(stale_days),
                'physicalIds': [], 'systemLabels': [], 'extensionAttributes': {'extensionAttribute1': 'Production' if i >= 72 else 'Workforce', 'extensionAttribute2': None}})
        if i < 72:
            manufacturer = 'Apple' if os_name in ('macOS', 'iOS') else 'Google' if os_name == 'Android' else ['Dell', 'Lenovo'][i % 2]
            model = {'macOS': 'MacBook Pro 14', 'iOS': 'iPhone 15', 'Android': 'Pixel 8', 'Windows': ['Latitude 7450', 'ThinkPad T14'][i % 2]}[os_name]
            put('intune_devices', {'id': guid('intune-managed-device', i), 'userId': '' if unowned else person['id'],
                'deviceName': device['hostname'], 'managedDeviceOwnerType': 'personal' if os_name in ('iOS', 'Android') else 'company',
                'enrolledDateTime': timestamp(180 + i), 'lastSyncDateTime': timestamp(stale_days, i % 12),
                'operatingSystem': os_name, 'osVersion': version, 'complianceState': compliance,
                'azureADDeviceId': device['aad_id'], 'azureADRegistered': True, 'deviceRegistrationState': 'registered',
                'managementAgent': 'mdm', 'jailBroken': 'Unknown' if os_name == 'Windows' else 'False',
                'emailAddress': '' if unowned else person['login'], 'userPrincipalName': '' if unowned else person['login'],
                'userDisplayName': '' if unowned else person['name'], 'manufacturer': manufacturer, 'model': model,
                'serialNumber': '' if i % 29 == 0 else f'AST{i:09}', 'isEncrypted': i % 8 != 0,
                'deviceCategoryDisplayName': 'Shared' if unowned else person['department'],
                'totalStorageSpaceInBytes': (128 if os_name == 'Android' else 256 if os_name == 'iOS' else 512) * 1024**3, 'freeStorageSpaceInBytes': (8 + i * 7 % (100 if os_name in ('Android', 'iOS') else 360)) * 1024**3,
                'deviceActionResults': [] if i % 12 else [{'actionName': 'syncDevice', 'actionState': 'done', 'startDateTime': timestamp(stale_days, 1), 'lastUpdatedDateTime': timestamp(stale_days)}]})
        if os_name in ('Windows', 'macOS', 'Linux', 'Windows Server'):
            put('defender_machines', {'id': digest('defender-machine', i), 'computerDnsName': device['hostname'].lower() + '.aster.example.test',
                'firstSeen': timestamp(160 + i), 'lastSeen': timestamp(stale_days), 'osPlatform': {'Windows': 'Windows11', 'macOS': 'macOS', 'Linux': 'Linux', 'Windows Server': 'WindowsServer2022'}[os_name],
                'version': version, 'osBuild': 26100 if os_name == 'Windows' else 20348 if os_name == 'Windows Server' else None,
                'osArchitecture': '64-bit', 'healthStatus': 'Inactive' if stale_days > 30 else 'ImpairedCommunication' if i % 17 == 0 else 'Active',
                'riskScore': 'None', 'exposureLevel': 'High' if i % 7 == 0 else 'Medium' if i % 3 == 0 else 'Low',
                'aadDeviceId': device['aad_id'] if i < 84 else None, 'machineTags': ['Production', 'Server'] if i >= 72 else ['Workforce', person['department']],
                'rbacGroupName': 'Servers' if i >= 72 else 'Workstations', 'rbacGroupId': 2 if i >= 72 else 1,
                'lastIpAddress': f'10.24.{i//250}.{i%250+1}', 'lastExternalIpAddress': f'192.0.2.{i%200+1}', 'onboardingStatus': 'Onboarded'})
    products = [('Microsoft Edge', 'Microsoft Corporation', '131.0.2903.63', '130.0.2849.80'), ('Google Chrome', 'Google LLC', '131.0.6778.85', '130.0.6723.116'),
        ('7-Zip', 'Igor Pavlov', '24.09', '23.01'), ('Notepad++', 'Notepad++ Team', '8.7.2', '8.6.2'),
        ('Visual Studio Code', 'Microsoft Corporation', '1.95.3', '1.94.2'), ('Zoom Workplace', 'Zoom Communications, Inc.', '6.2.6', '6.1.11'),
        ('Slack', 'Slack Technologies LLC', '4.41.105', '4.40.126'), ('Python', 'Python Software Foundation', '3.12.7', '3.11.9')]
    for platform, product_indices in [('windows', range(8)), ('macOS', (1, 4, 5, 6))]:
        for product_index in product_indices:
            name, publisher, recent, older = products[product_index]
            for release, version in enumerate((recent, older)):
                app_id = digest('detected-app', f'{platform}/{name}/{version}', 32)
                put('intune_detected_apps', {'id': app_id, 'displayName': name, 'version': version, 'publisher': publisher,
                    'sizeInByte': (30 + product_index * 45) * 1024**2, 'platform': platform, 'deviceCount': 0})
                for d in devices[:72]:
                    match = (d['os'] == 'Windows' and platform == 'windows') or (d['os'] == 'macOS' and platform == 'macOS')
                    installed = product_index in (0, 1, 5) or (d['index'] + product_index) % 3 == 0
                    selected_release = 1 if (d['index'] + product_index) % 7 == 0 else 0
                    if match and installed and release == selected_release:
                        device_id = guid('intune-managed-device', d['index'])
                        put('intune_app_devices', {'id': f'{app_id}:{device_id}', 'detectedAppId': app_id, 'managedDeviceId': device_id})
                        records['intune_detected_apps'][app_id]['deviceCount'] += 1
    machines = list(records['defender_machines'].values())
    scenarios = [('Suspicious PowerShell activity', 'Execution', 'T1059.001'), ('Unexpected scheduled task', 'Persistence', 'T1053.005'),
        ('Unusual outbound connection', 'CommandAndControl', 'T1071.001'), ('Credential access behavior', 'CredentialAccess', 'T1003')]
    for i in range(96):
        machine = machines[(i // 3 * 7) % len(machines)]
        title, category, technique = scenarios[i % len(scenarios)]
        windows = machine['osPlatform'].startswith('Windows')
        if not windows and i % 4 == 0:
            title, technique = 'Suspicious shell activity', 'T1059.004'
        elif not windows and i % 4 == 1:
            title, technique = 'Unexpected scheduled job', 'T1053.003'
        created = datetime.fromisoformat(machine['lastSeen'].replace('Z', '+00:00')) - timedelta(days=(i * i + 3) % 30, hours=i % 12)
        stamp = lambda t: t.isoformat(timespec='seconds').replace('+00:00', 'Z')
        status = 'Resolved' if i % 5 < 3 else 'New' if i % 5 == 3 else 'InProgress'
        severity = ['Informational', 'Low', 'Medium', 'High', 'Medium', 'Low', 'High'][i % 7]
        person = people[(i // 3 * 7) % 60]
        evidence = [{'entityType': 'File', 'evidenceCreationTime': stamp(created), 'fileName': 'inventory-helper.exe' if windows else 'inventory-helper.sh', 'filePath': 'C:\\ProgramData\\Aster\\' if windows else '/opt/aster/', 'sha1': digest('file-sha1', i), 'sha256': digest('file-sha256', i, 64), 'detectionStatus': 'Detected'}]
        if i % 4 != 0:
            evidence.append({'entityType': 'User', 'evidenceCreationTime': stamp(created), 'aadUserId': person['id'], 'userPrincipalName': person['login'], 'accountName': person['login'].split('@')[0], 'domainName': 'ASTER'})
        if i % 3 == 0:
            evidence.append({'entityType': 'Ip', 'evidenceCreationTime': stamp(created), 'ipAddress': f'198.51.100.{i+1}'})
        put('defender_alerts', {'id': f'da{134000000000000000 + i * 10000000}_{i+100000}', 'incidentId': 8100 + i // 3,
            'investigationId': None if status == 'New' else 9100 + i // 3, 'assignedTo': None if status == 'New' else people[11]['login'],
            'severity': severity, 'status': status, 'classification': 'FalsePositive' if status == 'Resolved' and i % 2 else 'TruePositive' if status == 'Resolved' else None,
            'determination': 'Clean' if status == 'Resolved' and i % 2 else 'Other' if status == 'Resolved' else None,
            'investigationState': 'SuccessfullyRemediated' if status == 'Resolved' else 'Running' if status == 'InProgress' else 'Queued',
            'detectionSource': 'WindowsDefenderAtp', 'detectorId': guid('detector', i % 4), 'category': category,
            'title': title, 'description': f'Synthetic Aster Labs exercise: {title.lower()}. No live threat or customer data.',
            'alertCreationTime': stamp(created), 'firstEventTime': stamp(created - timedelta(minutes=2)), 'lastEventTime': stamp(created),
            'lastUpdateTime': stamp(created + timedelta(hours=2)), 'resolvedTime': stamp(created + timedelta(hours=2)) if status == 'Resolved' else None,
            'machineId': machine['id'], 'computerDnsName': machine['computerDnsName'], 'rbacGroupName': machine['rbacGroupName'],
            'aadTenantId': guid('entra-tenant', 0), 'mitreTechniques': [technique], 'threatFamilyName': None,
            'comments': [] if status == 'New' else [{'comment': 'Synthetic triage review completed.', 'createdBy': people[11]['login'], 'createdTime': stamp(created + timedelta(hours=1))}], 'evidence': evidence})
        if status != 'Resolved' and ['None', 'Informational', 'Low', 'Medium', 'High'].index(severity) > ['None', 'Informational', 'Low', 'Medium', 'High'].index(machine['riskScore']):
            machine['riskScore'] = severity
    return records


def oracle(records):
    """Independent traversals over serialized vendor fields, not seeded dashboard totals."""
    values = lambda name: list(records[name].values())
    alerts = values('defender_alerts')
    devices = values('intune_devices')
    disabled = {u['id'] for u in values('entra_users') if not u['accountEnabled']}
    machines = {m['id']: m for m in values('defender_machines')}
    intune_by_aad = {d['azureADDeviceId']: d for d in devices}
    return {
        'counts': {name: len(items) for name, items in records.items()},
        'open_alerts': sum(a['status'] != 'Resolved' for a in alerts),
        'high_open_alerts': sum(a['status'] != 'Resolved' and a['severity'] == 'High' for a in alerts),
        'alert_severity': dict(sorted(Counter(a['severity'] for a in alerts).items())),
        'device_compliance': dict(sorted(Counter(d['complianceState'] for d in devices).items())),
        'disabled_user_devices': sorted(d['id'] for d in devices if d['userId'] in disabled),
        'stale_devices': sorted(d['id'] for d in devices if d['lastSyncDateTime'] < timestamp(30)),
        'alerts_on_noncompliant_devices': sorted(a['id'] for a in alerts if intune_by_aad.get(machines[a['machineId']]['aadDeviceId'], {}).get('complianceState') == 'noncompliant'),
        'software_installations': len(records['intune_app_devices']),
    }


def export(directory):
    directory.mkdir(parents=True, exist_ok=True)
    records = generate()
    files = {}
    for name, items in records.items():
        data = b''.join(encode({'id': key, 'document': value}) + b'\n' for key, value in items.items())
        (directory / f'{name}.jsonl').write_bytes(data)
        files[name] = {'file': f'{name}.jsonl', 'records': len(items), 'sha256': hashlib.sha256(data).hexdigest(), 'provider': SOURCES[name][0], 'endpoint': SOURCES[name][1], 'documentation': SOURCES[name][2], 'collector_edge': name in ('okta_group_memberships', 'intune_app_devices')}
    manifest = {'version': VERSION, 'company': 'Aster Labs (fictional)', 'as_of': timestamp(), 'synthetic': True,
        'files': files, 'oracle': oracle(records)}
    (directory / 'manifest.json').write_text(json.dumps(manifest, indent=2) + '\n')
    return manifest, records


def api(host, token, method, path, body=None, operation=''):
    raw = None if body is None else body if isinstance(body, bytes) else encode(body)
    for attempt in range(13):
        status, response = request(host, token, method, path, raw, operation)
        if status not in (429, 503) or attempt == 12:
            return status, response
        time.sleep(min(5, attempt + 1))
    raise AssertionError('unreachable')


def checked(host, token, method, path, body=None, expected=200):
    status, raw = api(host, token, method, path, body)
    if status != expected:
        raise RuntimeError(f'{method} {path}: HTTP {status}: {raw[:500].decode(errors="replace")}')
    return json.loads(raw) if raw else None


def load(directory, prefix, host, token, workers):
    manifest, records = export(directory)
    state_path = directory / f'load-{prefix}.json'
    state = json.loads(state_path.read_text()) if state_path.exists() else {'version': VERSION, 'api': host, 'operations': {}, 'verified': {}}
    if state['version'] != VERSION or state['api'] != host:
        raise RuntimeError('Load journal belongs to a different version or API')
    lock = threading.Lock()
    def save():
        temp = state_path.with_suffix('.tmp')
        temp.write_text(json.dumps(state, indent=2) + '\n')
        temp.replace(state_path)
    for name, items in records.items():
        collection = prefix + name
        base = '/v2/collections/' + urllib.parse.quote(collection, safe='')
        def write(pair):
            record_id, document = pair
            key = collection + '/' + record_id
            path = base + '/records/' + urllib.parse.quote(record_id, safe='')
            raw = encode(document)
            status, previous = api(host, token, 'GET', path)
            if status == 200:
                if previous != raw:
                    raise RuntimeError(f'Refusing to overwrite different existing record {key}')
                return
            if status != 404:
                raise RuntimeError(f'Preflight read {key}: HTTP {status}')
            with lock:
                operation = state['operations'].get(key)
            if not operation:
                operation = checked(host, token, 'POST', path + '/operations', expected=201)['operation_id']
                with lock:
                    state['operations'][key] = operation
                    save()  # journal before PUT; interrupted writes reuse this exact token
            status, response = api(host, token, 'PUT', path, raw, operation)
            if status != 202:
                raise RuntimeError(f'Admission {key}: HTTP {status}: {response[:200]!r}')
        pairs = list(items.items())
        print(f'{collection}: admitting {len(items)} source records', flush=True)
        write(pairs[0])  # provision once before concurrent admission
        with ThreadPoolExecutor(max_workers=workers) as pool:
            list(pool.map(write, pairs[1:]))
        deadline = time.monotonic() + 240
        while True:
            status, body = api(host, token, 'POST', base + '/schema', {})
            schema = json.loads(body)
            if status == 200 and schema.get('state') == 'ready' and schema.get('records_seen') == len(items):
                break
            if time.monotonic() > deadline:
                raise RuntimeError(f'{collection}: not ready at exact population {len(items)} within 240s; journal preserved')
            time.sleep(1)
        # Verify every raw record byte-for-byte, independently of admission/schema counts.
        def verify(pair):
            record_id, document = pair
            status, raw = api(host, token, 'GET', base + '/records/' + urllib.parse.quote(record_id, safe=''))
            if status != 200 or raw != encode(document):
                raise RuntimeError(f'Raw verification failed: {collection}/{record_id}')
        with ThreadPoolExecutor(max_workers=workers) as pool:
            list(pool.map(verify, pairs))
        tags = checked(host, token, 'GET', base + '/tags')
        desired = sorted(set(tags.get('tags', [])) | {'demo', 'aster-labs', SOURCES[name][0].lower()})
        if desired != tags.get('tags'):
            checked(host, token, 'PUT', base + '/tags', {'expected_revision': tags['revision'], 'tags': desired})
        note_id = prefix + name + '-source'
        note_path = '/v2/descriptions/' + urllib.parse.quote(note_id, safe='')
        status, raw = api(host, token, 'GET', note_path)
        if status not in (200, 404):
            raise RuntimeError(f'Note read failed: {status}')
        existing = json.loads(raw) if status == 200 else {}
        note = source_note(name, prefix)
        if existing.get('text') != note:
            checked(host, token, 'PUT', note_path, {'expected_revision': existing.get('revision', 0), 'scope': {'collections': [collection]}, 'text': note})
        state['verified'][collection] = {'records': len(items), 'generation': schema['generation'], 'all_raw_bytes_match': True}
        save()
        print(f'{collection}: {len(items)} records published, profiled and raw-verified', flush=True)
    return manifest


def source_note(name, prefix):
    links = {
        'intune_devices': f'userId links to {prefix}entra_users.id. azureADDeviceId links to {prefix}entra_devices.deviceId, NOT its directory-object id. Empty userId means no primary user.',
        'entra_devices': 'id is the directory-object ID. deviceId is the distinct device registration ID used by Intune azureADDeviceId and Defender aadDeviceId.',
        'okta_users': f'profile.login matches {prefix}entra_users.userPrincipalName in this fictional synchronized company; Okta id is NOT an Entra id. This mapping is a fixture assumption, not universal.',
        'defender_alerts': f'machineId links to {prefix}defender_machines.id. Open means status New or InProgress. A record is one alert, not an incident; several alerts share incidentId.',
        'defender_machines': f'aadDeviceId links to {prefix}entra_devices.deviceId when present. Some servers have no Entra registration; null is not a join key.',
        'intune_detected_apps': 'One catalog record per discovered application/version/platform. deviceCount counts managed devices with that application; versions remain strings.',
        'intune_app_devices': f'Collector-derived association, not a vendor entity. detectedAppId links to {prefix}intune_detected_apps.id; managedDeviceId links to {prefix}intune_devices.id. These IDs are preserved from the endpoint URL and response.',
        'okta_group_memberships': f'Collector-derived association, not a vendor entity. groupId links to {prefix}okta_groups.id; userId links to {prefix}okta_users.id. The source membership endpoint returns users and the group comes from its URL.',
    }
    return f'Synthetic Aster Labs integration demo, as of {timestamp()}. Source: {SOURCES[name][1]}. Selected documented fields; no customer data or live connector. ' + links.get(name, 'Source-native identifiers and nesting are preserved.')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('command', choices=['generate', 'load'])
    parser.add_argument('--output', type=Path, default=ROOT / '.local' / 'integration-demo-v1')
    parser.add_argument('--prefix', default='demo_')
    parser.add_argument('--workers', type=int, default=1, choices=range(1, 9))
    args = parser.parse_args()
    if not re.fullmatch(r'[a-z][a-z0-9_]{0,31}_', args.prefix):
        parser.error('prefix must be a short lowercase namespace ending in _')
    if args.command == 'generate':
        manifest, _ = export(args.output)
    else:
        values = load_env(ROOT / '.local' / 'collection.env')
        host = 'http://127.0.0.1:' + values.get('COLLECTION_API_PORT', '8091')
        manifest = load(args.output, args.prefix, host, values['COLLECTION_API_TOKEN'].strip('\"\''), args.workers)
    print(json.dumps({'version': manifest['version'], 'as_of': manifest['as_of'], 'records': manifest['oracle']['counts'], 'total': sum(manifest['oracle']['counts'].values())}, indent=2))


if __name__ == '__main__':
    main()
