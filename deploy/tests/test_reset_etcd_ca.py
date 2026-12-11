import copy
import contextlib
import io
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

import test_prepare_etcd_security as fixture
import prepare_etcd_security as prepare
import reset_etcd_ca as reset
import trust_store


class ResetTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        fixture.PrepareTest.setUpClass()
        cls.ident, cls.trust, cls.manifest = fixture.PrepareTest.ident, fixture.PrepareTest.trust, fixture.PrepareTest.manifest
        cls.old = copy.deepcopy(fixture.PrepareTest.material)
        cls.old['cluster_uid'] = 'cluster-1'

    def fake(self):
        sts, gw, _ = trust_store.targets(self.manifest)
        objects = {('statefulset', sts['metadata']['name']): sts, ('deployment', gw['metadata']['name']): gw}
        for obj in prepare.secret_objects(self.old):
            objects['secret', obj['metadata']['name']] = obj
        for (kind, name), obj in objects.items():
            obj['metadata'].update(uid=kind + '-' + name, resourceVersion='1')
        sts['metadata']['generation'] = 2
        sts['status'] = {'observedGeneration': 2, 'currentRevision': 'old', 'updateRevision': 'new'}
        events = []
        def call(ctx, args, body=None):
            if args[:3] == ['get', 'namespace', 'kube-system']:
                return {'metadata': {'uid': 'cluster-1'}}
            if args[0] == 'replace':
                kind = {'StatefulSet': 'statefulset', 'Deployment': 'deployment', 'Secret': 'secret'}[body['kind']]
                name = body['metadata']['name']
                self.assertEqual(body['metadata']['resourceVersion'], objects[kind, name]['metadata']['resourceVersion'])
                objects[kind, name] = copy.deepcopy(body)
                objects[kind, name]['metadata']['resourceVersion'] = str(int(body['metadata']['resourceVersion'])+1)
                events.append((kind, name, body.get('spec', {}).get('replicas')))
                return copy.deepcopy(objects[kind, name])
            kind = args[args.index('get')+1]
            if kind == 'hpa':
                return {'items': []}
            if kind == 'pvc':
                return {'status': {'phase': 'Bound'}}
            if kind == 'pods':
                selector = args[args.index('-l')+1]
                for k in ('statefulset', 'deployment'):
                    for (kind2, name), obj in objects.items():
                        if kind2 == k and selector == ','.join(a+'='+b for a,b in obj['spec']['selector']['matchLabels'].items()):
                            return {'items': [{'metadata': {'name': name+'-'+str(i), 'labels': {'controller-revision-hash': 'new'},
                                                   'ownerReferences': [{'uid': obj['metadata']['uid'], 'controller': True}]},
                                               'status': {'conditions': [{'type': 'Ready', 'status': 'True'}]}}
                                              for i in range(obj['spec'].get('replicas', 1))]}
                self.fail('unknown selector')
            return copy.deepcopy(objects[kind, args[args.index('get')+2]])
        return call, objects, events

    def test_reset_without_local_ca_preserves_passwords_and_data_resources(self):
        call, objects, events = self.fake()
        checked = []
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp)/'material.json'
            reset.reset_ca(self.ident, self.trust, path, self.manifest, call=call,
                           verify=lambda material, pod, loaded: checked.append((pod, loaded)))
            new = json.loads(path.read_text())
            self.assertNotEqual(new['ca.crt'], self.old['ca.crt'])
            self.assertEqual(new['root-password'], self.old['root-password'])
            self.assertEqual(new['apisix-password'], self.old['apisix-password'])
            self.assertEqual(new['cluster_uid'], 'cluster-1')
            self.assertEqual(len(checked), self.ident['replicas'])
            self.assertTrue(all(v for _,v in checked))
            self.assertFalse((path.parent/'reset.json').exists())
            self.assertTrue((path.parent/'reset-backup.json').exists())
        self.assertEqual(sum(k=='secret' for k,_,_ in events), 3)
        self.assertEqual({k for k,_,_ in events}, {'secret', 'statefulset', 'deployment'})

    def test_resume_partial_update_reuses_pending_ca(self):
        call, objects, events = self.fake()
        updates = 0
        def interrupted(ctx, args, body=None):
            nonlocal updates
            if body and body.get('kind')=='Secret':
                updates += 1
                if updates==2:
                    raise RuntimeError('simulated interruption')
            return call(ctx,args,body)
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp)/'material.json'
            with self.assertRaisesRegex(RuntimeError, 'interruption'):
                reset.reset_ca(self.ident,self.trust,path,self.manifest,call=interrupted,verify=lambda *a:None)
            pending = json.loads((path.parent/'reset.json').read_text())
            self.assertFalse(path.exists())
            reset.reset_ca(self.ident,self.trust,path,self.manifest,call=call,verify=lambda *a:None)
            self.assertEqual(json.loads(path.read_text())['ca.key'], pending['new']['ca.key'])

    def test_unsafe_pvc_retention_refuses_before_mutation(self):
        call, objects, events = self.fake()
        sts = objects['statefulset', self.ident['statefulset']]
        sts['spec']['persistentVolumeClaimRetentionPolicy']={'whenScaled':'Delete'}
        with tempfile.TemporaryDirectory() as tmp, self.assertRaisesRegex(ValueError,'retention'):
            reset.reset_ca(self.ident,self.trust,Path(tmp)/'material.json',self.manifest,call=call)
        self.assertEqual(events,[])

    def test_wrong_cluster_refuses_with_existing_material(self):
        call, objects, events = self.fake()
        with tempfile.TemporaryDirectory() as tmp:
            path=Path(tmp)/'material.json'
            old=copy.deepcopy(self.old);old['cluster_uid']='other'
            prepare.save(path,old)
            with self.assertRaisesRegex(ValueError,'another cluster'):
                reset.reset_ca(self.ident,self.trust,path,self.manifest,call=call)
        self.assertEqual(events,[])

    def test_trust_recovered_from_cluster_preserves_original_chain(self):
        call, objects, events = self.fake()
        with tempfile.TemporaryDirectory() as tmp:
            directory=Path(tmp);path=directory/'apisix-trusted-ca.crt'
            result=trust_store.ensure_trust(path,directory,self.manifest,'isolated','test-env',True,call=call)
            self.assertEqual(result,self.trust)
            self.assertNotIn(self.old['ca.crt'].encode(),result)
            with self.assertRaisesRegex(ValueError,'another environment'):
                trust_store.ensure_trust(path,directory,self.manifest,'other','test-env',False,call=call)
        self.assertEqual(events,[])

    def test_trust_auto_reads_active_apisix_file_before_first_init(self):
        call, objects, events = self.fake()
        ca_name=self.ident['security']['ca_secret']
        def no_ca(ctx,args,body=None):
            if 'secret' in args and ca_name in args:
                return None
            return call(ctx,args,body)
        reads=[]
        def read(ctx,ns,pod,path):
            reads.append(path)
            if path.endswith('nginx.conf'):
                return '  lua_ssl_trusted_certificate /etc/ssl/certs/original.pem;\n  ssl_trusted_certificate /another-purpose.pem;\n'
            self.assertEqual(path,'/etc/ssl/certs/original.pem')
            return self.trust.decode()
        with tempfile.TemporaryDirectory() as tmp:
            directory=Path(tmp)
            trust=trust_store.ensure_trust(directory/'apisix-trusted-ca.crt',directory,self.manifest,
                                          'isolated','test-env',True,call=no_ca,read=read)
            self.assertEqual(trust,self.trust)
            self.assertEqual(len(reads),2)
        self.assertEqual(events,[])

    def test_only_fixed_repository_directory_is_allowed(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp).resolve()
            state=root/'deploy/config/security'
            state.mkdir(parents=True)
            material=copy.deepcopy(self.old)
            prepare.save(state/'material.json',material)
            (state/'apisix-trusted-ca.crt').write_bytes(self.trust)
            manifest=root/'rendered.yaml';manifest.write_text(self.manifest,encoding='utf-8')
            args=['prepare','--manifest',str(manifest),'--context','isolated','--environment','test-env',
                  '--state-dir',str(state),'--trust-bundle',str(state/'apisix-trusted-ca.crt'),'--check']
            with patch.object(prepare,'REPO',root),patch.object(sys,'argv',args),contextlib.redirect_stdout(io.StringIO()):
                prepare.main()
            args[args.index('--state-dir')+1]=str(root/'unsafe')
            with patch.object(prepare,'REPO',root),patch.object(sys,'argv',args),self.assertRaisesRegex(ValueError,'Git-ignored'):
                prepare.main()


if __name__=='__main__':
    unittest.main()
