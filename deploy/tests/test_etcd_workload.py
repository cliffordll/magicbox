import copy
from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / 'security/internal'))
from etcd_workload import check_members, wait_members
from kube_spec import same_spec


class WorkloadTest(unittest.TestCase):
    def fixture(self):
        sts = {'metadata': {'name': 'etcd', 'uid': 'sts', 'generation': 3},
               'spec': {'replicas': 1, 'selector': {'matchLabels': {'app': 'etcd'}}},
               'status': {'currentRevision': 'old', 'updateRevision': 'new', 'observedGeneration': 3}}
        pod = {'metadata': {'name': 'etcd-0', 'ownerReferences': [{'uid': 'sts', 'controller': True}],
                            'labels': {'controller-revision-hash': 'new'}},
               'status': {'conditions': [{'type': 'Ready', 'status': 'True'}]}}
        return sts, pod

    def test_ondelete_old_current_revision_is_allowed(self):
        sts, pod = self.fixture()
        check_members(sts, [pod])
        calls = []
        def call(context, args):
            calls.append(args)
            return sts if 'statefulset' in args else {'items': [pod]}
        wait_members('test', 'ns', 'etcd', timeout=0, call=call)
        self.assertFalse(any('rollout' in c for c in calls))

    def test_stale_missing_foreign_terminating_and_unready_members_rejected(self):
        for change in ('stale', 'missing', 'foreign', 'terminating', 'unready', 'unobserved'):
            with self.subTest(change=change):
                sts, pod = self.fixture()
                if change == 'stale': pod['metadata']['labels']['controller-revision-hash'] = 'old'
                if change == 'foreign': pod['metadata']['ownerReferences'][0]['uid'] = 'other'
                if change == 'terminating': pod['metadata']['deletionTimestamp'] = 'now'
                if change == 'unready': pod['status']['conditions'] = []
                if change == 'unobserved': sts['status']['observedGeneration'] = 2
                with self.assertRaises(ValueError):
                    check_members(sts, [] if change == 'missing' else [pod])

    def test_ca_recovery_allows_unready_but_not_wrong_revision(self):
        sts, pod = self.fixture()
        pod['status']['conditions'] = []
        check_members(sts, [pod], require_ready=False)
        pod['metadata']['labels']['controller-revision-hash'] = 'old'
        with self.assertRaises(ValueError): check_members(sts, [pod], require_ready=False)

    def test_defaults_accepted_but_permission_and_image_drift_rejected(self):
        original = {'spec': {'template': {'spec': {'volumes': [{'secret': {'secretName': 'tls'}}],
                    'containers': [{'image': 'original', 'readinessProbe': {'httpGet': {'port': 2381}}}]}}}}
        live = copy.deepcopy(original)
        pod = live['spec']['template']['spec']
        pod['volumes'][0]['secret']['defaultMode'] = 420
        pod['containers'][0]['readinessProbe'].update(successThreshold=1, periodSeconds=10)
        self.assertTrue(same_spec(live, original))
        pod['volumes'][0]['secret']['defaultMode'] = 511
        self.assertFalse(same_spec(live, original))
        pod['volumes'][0]['secret']['defaultMode'] = 420
        pod['containers'][0]['image'] = 'changed'
        self.assertFalse(same_spec(live, original))


if __name__ == '__main__': unittest.main()
