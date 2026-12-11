import contextlib
import base64
import copy
from pathlib import Path
import sys
import unittest
from unittest.mock import patch
import yaml
sys.path.insert(0, str(Path(__file__).resolve().parents[2] / 'security/internal'))
import new_environment as fresh


class NewEnvironmentTest(unittest.TestCase):
    def manifest(self, static=False):
        docs = [
            {'kind':'StatefulSet','metadata':{'name':'etcd','namespace':'gw'},'spec':{
                'volumeClaimTemplates':[{'metadata':{'name':'data'},'spec':{'storageClassName':'dynamic'}}],
                'template':{'spec':{'containers':[{'name':'etcd'}]}}}},
            {'kind':'Deployment','metadata':{'name':'gateway','namespace':'gw'},'spec':{'template':{'spec':{
                'containers':[{'name':'apisix','image':'registry/gw:v1','env':[{'name':'SECRET','value':'not-for-probe'}]}],
                'volumes':[{'name':'private','secret':{'secretName':'private'}}]}}}},
            {'kind':'ConfigMap','data':{'security.yaml':'mode: secure'}}]
        if static: docs.append({'kind':'PersistentVolume','metadata':{'name':'data'},
                                'spec':{'hostPath':{'path':'/data/etcd/member-0'}}})
        return yaml.safe_dump_all(docs)

    def test_image_probe_has_no_private_mounts_and_records_digest(self):
        observed=[]
        @contextlib.contextmanager
        def probe(ctx,ns,spec,call):
            observed.append(spec)
            yield 'probe',{'status':{'containerStatuses':[{'name':'apisix','imageID':'registry/gw@sha256:'+'a'*64}]}}
        def read(ctx,ns,pod,path):
            return 'lua_ssl_trusted_certificate /default.pem;\n' if path.endswith('nginx.conf') else 'public'
        with patch.object(fresh,'probe',probe), patch.object(fresh,'certificates',side_effect=lambda x:x):
            data, info=fresh.image_trust(self.manifest(),'ctx',lambda *a:{},read)
        self.assertEqual(data,b'public')
        self.assertEqual(info['pinned_image'],'registry/gw@sha256:'+'a'*64)
        self.assertNotIn('volumes',observed[0])
        self.assertNotIn('env',observed[0]['containers'][0])

    def test_default_or_custom_read_failure_is_not_empty_trust(self):
        @contextlib.contextmanager
        def probe(*a):
            yield 'probe',{'status':{'containerStatuses':[{'name':'apisix','imageID':'registry/gw@sha256:'+'a'*64}]}}
        with patch.object(fresh,'probe',probe), self.assertRaisesRegex(RuntimeError,'unreadable'):
            fresh.image_trust(self.manifest(),'ctx',lambda *a:{},
                              lambda *a: (_ for _ in ()).throw(RuntimeError('unreadable')))

    def test_storage_checks_all_nodes_read_only(self):
        probes=[]
        @contextlib.contextmanager
        def probe(ctx,ns,spec,call):
            probes.append(spec);yield 'probe',{}
        def call(ctx,args,body=None):
            if 'pv' in args:return {'items':[]}
            if 'nodes' in args:return {'items':[{'metadata':{'name':n}} for n in ('node1','node2')]}
            return {'metadata':{'name':'gw'}}
        with patch.object(fresh,'probe',probe):
            fresh.check_storage(self.manifest(True),'ctx',call,lambda *a:'checked')
        self.assertEqual([p['nodeName'] for p in probes],['node1','node2'])
        self.assertTrue(all(p['containers'][0]['volumeMounts'][0]['readOnly'] for p in probes))

    def test_failed_storage_probe_blocks_initialization(self):
        @contextlib.contextmanager
        def probe(*a):raise RuntimeError('unreachable node');yield
        def call(ctx,args,body=None):
            return {'items':[]} if 'pv' in args else {'items':[{'metadata':{'name':'node'}}]}
        with patch.object(fresh,'probe',probe), self.assertRaisesRegex(RuntimeError,'unreachable'):
            fresh.check_storage(self.manifest(True),'ctx',call)

    def test_probe_cleanup_on_failure(self):
        calls=[]
        def call(ctx,args,body=None):
            calls.append((args,body))
            return {'status':{'phase':'Failed'}} if 'get' in args else {}
        with self.assertRaises(RuntimeError):
            with fresh.probe('ctx','gw',{'containers':[{'name':'apisix','image':'image'}]},call): pass
        self.assertIn('delete',calls[-1][0])
        self.assertFalse(calls[0][1]['spec']['automountServiceAccountToken'])

    def test_available_pv_without_old_claim_blocks_dynamic_new_install(self):
        def call(ctx,args,body=None):
            self.assertIn('pv',args)
            return {'items':[{'metadata':{'name':'old-unbound'},'spec':{'storageClassName':'dynamic'},
                              'status':{'phase':'Available'}}]}
        with self.assertRaisesRegex(ValueError,'existing PV may be reused'):
            fresh.check_storage(self.manifest(),'ctx',call)

    def test_default_class_and_no_provisioner(self):
        docs=list(yaml.safe_load_all(self.manifest()))
        docs[0]['spec']['volumeClaimTemplates'][0]['spec'].pop('storageClassName')
        sc={'metadata':{'name':'default','annotations':{'storageclass.kubernetes.io/is-default-class':'true'}},
            'provisioner':'test.csi'}
        def call(ctx,args,body=None):
            return {'items':[]} if 'pv' in args else {'items':[sc]}
        fresh.check_storage(yaml.safe_dump_all(docs),'ctx',call)
        sc['provisioner']='kubernetes.io/no-provisioner'
        with self.assertRaisesRegex(ValueError,'does not support'):
            fresh.check_storage(yaml.safe_dump_all(docs),'ctx',call)
        sc['provisioner']='test.csi'
        pv={'metadata':{'name':'old'},'spec':{'storageClassName':'default'}}
        with self.assertRaisesRegex(ValueError,'existing PV'):
            fresh.check_storage(yaml.safe_dump_all(docs),'ctx',
                lambda ctx,args: {'items':[pv]} if 'pv' in args else {'items':[sc]})

    def test_custom_ca_secret_configmap_subpath_and_projected(self):
        for kind in ('Secret','ConfigMap'):
            for projected in (False,True):
                with self.subTest(kind=kind,projected=projected):
                    source={'items':[{'key':'ca','path':'certs/company.pem'}]}
                    field='secret' if kind=='Secret' else 'configMap'
                    source['secretName' if kind=='Secret' and not projected else 'name']='company'
                    volume={'name':'ca', 'projected':{'sources':[{field:source}]}} if projected else {'name':'ca',field:source}
                    pod={'containers':[{'name':'apisix','volumeMounts':[{'name':'ca','mountPath':'/ca.pem','subPath':'certs/company.pem'}]}],
                         'volumes':[volume]}
                    data={'ca':base64.b64encode(b'public-ca').decode(),'tls.key':base64.b64encode(b'private-key').decode()} if kind=='Secret' else {'ca':'public-ca'}
                    obj={'kind':kind,'metadata':{'name':'company','namespace':'gw'},'data':data}
                    with patch.object(fresh,'certificates',side_effect=lambda value:value):
                        self.assertEqual(fresh.mounted_ca('/ca.pem',pod,[obj],'ctx','gw',lambda *a:None),b'public-ca')
                        self.assertEqual(fresh.mounted_ca('/ca.pem',pod,[],'ctx','gw',lambda *a:obj),b'public-ca')

    def test_missing_or_private_custom_ca_never_falls_back_to_image(self):
        pod={'containers':[{'name':'apisix','volumeMounts':[{'name':'ca','mountPath':'/certs'}]}],
             'volumes':[{'name':'ca','secret':{'secretName':'company'}}]}
        with self.assertRaisesRegex(ValueError,'missing'):
            fresh.mounted_ca('/certs/ca.pem',pod,[],'ctx','gw',lambda *a:None)
        obj={'kind':'Secret','metadata':{'name':'company'},'stringData':{'ca.pem':'-----BEGIN PRIVATE KEY-----\nsecret'}}
        with self.assertRaises(ValueError):
            fresh.mounted_ca('/certs/ca.pem',pod,[obj],'ctx','gw',lambda *a:None)


if __name__=='__main__':unittest.main()
