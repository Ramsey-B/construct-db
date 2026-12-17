"""Finite semantic checks for the vendor-shaped demo, independent of the query planner."""
import collections
import json
import tempfile
import unittest
from pathlib import Path
from integration_demo import export, generate, oracle, timestamp


class IntegrationDemoTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.records = generate()

    def test_export_is_deterministic_and_separate_from_payload(self):
        with tempfile.TemporaryDirectory() as one, tempfile.TemporaryDirectory() as two:
            manifest, _ = export(Path(one))
            export(Path(two))
            for file in Path(one).iterdir():
                self.assertEqual(file.read_bytes(), (Path(two) / file.name).read_bytes())
            frozen = json.loads((Path(__file__).resolve().parents[1] / 'tests/demo/expected-v1.json').read_text())
            self.assertEqual(manifest['oracle'], frozen['oracle'])
            self.assertEqual(manifest['version'], frozen['version'])
            self.assertEqual(manifest['as_of'], frozen['as_of'])
            self.assertEqual({k: {key: value[key] for key in ('records', 'sha256')}
                              for k, value in manifest['files'].items()}, frozen['files'])
        self.assertEqual(sum(map(len, self.records.values())), 875)
        for source in self.records.values():
            for record in source.values():
                self.assertNotIn('canonicalDeviceId', record)
                self.assertNotIn('_demo', record)

    def test_source_identity_and_relationship_integrity(self):
        r = self.records
        directory = {d['deviceId']: d for d in r['entra_devices'].values()}
        for d in r['intune_devices'].values():
            self.assertIn(d['azureADDeviceId'], directory)
            self.assertNotEqual(d['id'], directory[d['azureADDeviceId']]['id'])
            self.assertNotEqual(directory[d['azureADDeviceId']]['id'], d['azureADDeviceId'])
            if d['userId']:
                self.assertIn(d['userId'], r['entra_users'])
                self.assertEqual(d['userPrincipalName'], r['entra_users'][d['userId']]['userPrincipalName'])
        entra_login = {u['userPrincipalName']: u['id'] for u in r['entra_users'].values()}
        for u in r['okta_users'].values():
            self.assertIn(u['profile']['login'], entra_login)
            self.assertNotEqual(u['id'], entra_login[u['profile']['login']])
        for m in r['okta_group_memberships'].values():
            self.assertIn(m['groupId'], r['okta_groups'])
            self.assertIn(m['userId'], r['okta_users'])
        for a in r['defender_alerts'].values():
            self.assertIn(a['machineId'], r['defender_machines'])
            self.assertEqual(a['computerDnsName'], r['defender_machines'][a['machineId']]['computerDnsName'])
            self.assertLessEqual(a['firstEventTime'], a['lastEventTime'])
            self.assertLessEqual(a['alertCreationTime'], a['lastUpdateTime'])
            self.assertLessEqual(a['lastUpdateTime'], timestamp())
            self.assertEqual(a['status'] == 'Resolved', a['resolvedTime'] is not None)

    def test_app_catalog_counts_match_distinct_membership_not_installation_guess(self):
        r = self.records
        by_app = collections.defaultdict(set)
        for edge in r['intune_app_devices'].values():
            self.assertIn(edge['detectedAppId'], r['intune_detected_apps'])
            self.assertIn(edge['managedDeviceId'], r['intune_devices'])
            by_app[edge['detectedAppId']].add(edge['managedDeviceId'])
            device = r['intune_devices'][edge['managedDeviceId']]
            app = r['intune_detected_apps'][edge['detectedAppId']]
            self.assertEqual(app['platform'].lower(), device['operatingSystem'].lower())
        for app in r['intune_detected_apps'].values():
            self.assertEqual(app['deviceCount'], len(by_app[app['id']]))
            self.assertIsInstance(app['version'], str)
        self.assertEqual(sum(a['deviceCount'] for a in r['intune_detected_apps'].values()), 242)

    def test_deliberate_data_gaps_and_exact_question_oracles(self):
        r = self.records
        o = oracle(r)
        self.assertEqual(o['open_alerts'], 38)
        self.assertEqual(o['high_open_alerts'], 11)
        self.assertEqual(o['device_compliance'], {'compliant': 57, 'noncompliant': 8, 'inGracePeriod': 4, 'unknown': 3})
        self.assertEqual(len(o['disabled_user_devices']), 4)
        self.assertEqual(len(o['stale_devices']), 7)
        self.assertEqual(len(o['alerts_on_noncompliant_devices']), 18)
        self.assertTrue(any(not d['userId'] for d in r['intune_devices'].values()))
        self.assertEqual(sum(m['aadDeviceId'] is None for m in r['defender_machines'].values()), 6)
        self.assertTrue(any(u['lastLogin'] is None for u in r['okta_users'].values()))
        self.assertGreater(len({len(a['evidence']) for a in r['defender_alerts'].values()}), 1)
        for d in r['intune_devices'].values():
            self.assertLessEqual(d['freeStorageSpaceInBytes'], d['totalStorageSpaceInBytes'])


if __name__ == '__main__':
    unittest.main()
