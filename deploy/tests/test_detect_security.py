from pathlib import Path
import sys
import tempfile
import unittest

import yaml

sys.path.insert(0,str(Path(__file__).resolve().parents[2]/'security/internal'))
from detect_security import detect


class DetectTest(unittest.TestCase):
    def manifest(self):
        return yaml.safe_dump_all([
            {'kind':'StatefulSet','metadata':{'name':'etcd','namespace':'gw'},'spec':{
                'template':{'spec':{'containers':[{'name':'etcd'}]}},
                'volumeClaimTemplates':[{'metadata':{'name':'data'}}]}},
            {'kind':'Deployment','metadata':{'name':'apisix','namespace':'gw'},
             'spec':{'template':{'spec':{'containers':[{'name':'apisix'}]}}}},
            {'kind':'ConfigMap','data':{'security.yaml':yaml.safe_dump({'mode':'secure'})}}])

    def reader(self, mode=None, gateway=False, claims=()):
        calls=[]
        def call(ctx,args,body=None):
            calls.append(args)
            self.assertIsNone(body)
            self.assertIn('get',args)
            kind=args[args.index('get')+1]
            if kind=='namespace':return {'metadata':{'name':'gw'}}
            if kind=='statefulset':
                return None if mode is None else {'metadata':{'annotations':{'gateway.mbox.local/etcd-security-mode':mode}}}
            if kind=='deployment':return {'metadata':{'name':'apisix'}} if gateway else None
            if kind=='pvc':return {'items':[{'metadata':{'name':c}} for c in claims]}
            if kind=='pv':return {'items':[]}
            self.fail(str(args))
        return call,calls

    def test_three_states_are_read_only(self):
        with tempfile.TemporaryDirectory() as tmp:
            for mode,gateway,expected in [(None,False,'new'),('disabled',True,'upgrade'),('secure',True,'secure')]:
                call,calls=self.reader(mode,gateway)
                self.assertEqual(detect(self.manifest(),'ctx',Path(tmp),call),expected)
                self.assertTrue(calls)

    def test_api_error_is_not_a_new_environment(self):
        def denied(*a):raise RuntimeError('RBAC or connectivity error')
        with tempfile.TemporaryDirectory() as tmp,self.assertRaises(RuntimeError):
            detect(self.manifest(),'ctx',Path(tmp),denied)

    def test_retained_pv_even_without_namespace_blocks_new(self):
        def call(ctx,args,body=None):
            if 'namespace' in args: return None
            if 'pv' in args: return {'items':[{'metadata':{'name':'retained'}, 'spec':{
                'claimRef':{'namespace':'gw','name':'data-etcd-0'}}}]}
            self.fail(str(args))
        with tempfile.TemporaryDirectory() as tmp, self.assertRaisesRegex(ValueError,'retained etcd PV'):
            detect(self.manifest(),'ctx',Path(tmp),call)

    def test_partial_environment_and_retained_data_are_not_new(self):
        with tempfile.TemporaryDirectory() as tmp:
            for args in [(None,True,()),('disabled',False,()),(None,False,('data-etcd-9',)),('tls',True,())]:
                call,_=self.reader(*args)
                with self.assertRaises(ValueError):detect(self.manifest(),'ctx',Path(tmp),call)

    def test_journal_resumes_instead_of_skipping_secure_stage(self):
        with tempfile.TemporaryDirectory() as tmp:
            path=Path(tmp);(path/'upgrade.json').write_text('{}')
            call,_=self.reader('secure',True)
            self.assertEqual(detect(self.manifest(),'ctx',path,call),'upgrade')
            call,_=self.reader()
            with self.assertRaises(ValueError):detect(self.manifest(),'ctx',path,call)


if __name__=='__main__':unittest.main()
