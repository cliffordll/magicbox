import contextlib
import base64
import copy
import json
from pathlib import Path
import tempfile
import unittest

import yaml
import test_prepare_etcd_security as fixture
import prepare_etcd_security as prepare
import upgrade_etcd_security as migration
from etcd_security import apply
from trust_store import targets


class UpgradeTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        fixture.PrepareTest.setUpClass()
        docs=list(yaml.safe_load_all(fixture.PrepareTest.original))
        sts=next(d for d in docs if d and d['kind']=='StatefulSet' and d['metadata']['name']=='mboxgw-etcd')
        sts['spec']['replicas']=3
        cls.original=yaml.safe_dump_all(docs)
        sec=fixture.PrepareTest.ident['security']
        cls.manifest=apply(cls.original,dict(sec,mode='secure'))
        cls.trust=fixture.PrepareTest.trust
        cls.ident=prepare.identity(cls.manifest,'test-env','isolated',cls.trust)
        cls.material=prepare.generate(cls.ident,cls.trust)
        cls.material['cluster_uid']='cluster-1'

    def fake(self):
        objects={}
        for d in yaml.safe_load_all(self.original):
            if d and d['kind'] in ('StatefulSet','Deployment','ConfigMap'):
                d['metadata'].update(uid=d['kind']+'-'+d['metadata']['name'],resourceVersion='1')
                objects[d['kind'].lower(),d['metadata']['name']]=d
        sts,gw,_=targets(self.manifest)
        ns=self.ident['namespace'];name=self.ident['statefulset']
        pods={f'{name}-{i}':{'uid':str(i),'stage':'disabled','ID':str(i+1)} for i in range(3)}
        peers={p:[f'http://{p}.{sts["spec"]["serviceName"]}.{ns}.svc.cluster.local:2380'] for p in pods}
        state={'auth':False,'serial':10,'fail':None,'users':[], 'routes': {
            '/apisix/routes/mbox-agent-lifecycle', '/apisix/routes/mbox-agent-stream', '/apisix/routes/business'}}
        events=[]
        def pod_object(p):
            return {'metadata':{'uid':pods[p]['uid'],'annotations':{'gateway.mbox.local/security-upgrade-stage':pods[p]['stage']}},
                    'status':{'conditions':[{'type':'Ready','status':'True'}]}}
        def members():
            return [{'ID':v['ID'],'name':p,'peerURLs':peers[p],
                     'clientURLs':[f'{"https" if v["stage"] in ("tls","secure") else "http"}://{p}.{sts["spec"]["serviceName"]}.{ns}.svc.cluster.local:2379']}
                    for p,v in pods.items()]
        test=self
        class Api:
            endpoint='https://127.0.0.1:1234'
            def __init__(self,p,tls): self.p=p; self.tls=tls; self.logged=False
            def login(self,user,pw):
                test.assertEqual(pw,test.material['root-password']);self.logged=True
            def call(self,route,body=None):
                if route=='auth/status':return {'enabled':state['auth']}
                if route=='auth/user/list':return {'users':state['users']}
                if state['auth'] and not self.logged:raise RuntimeError('authentication required')
                if route=='maintenance/status':return {'leader':'1','header':{'member_id':pods[self.p]['ID']}}
                if route=='kv/range':
                    key = base64.b64decode(body['key']).decode()
                    return {'kvs': [{'key': body['key']}]} if key in state['routes'] else {}
                if route=='kv/deleterange':
                    test.assertTrue(self.tls and self.logged)
                    test.assertEqual(set(body), {'key'})
                    state['routes'].discard(base64.b64decode(body['key']).decode())
                    events.append(('delete-route',body['key']));return {}
                if route=='cluster/member/list':return {'members':members()}
                if route=='cluster/member/update':
                    p=next(p for p in pods if pods[p]['ID']==body['ID'])
                    peers[p]=body['peerURLs'];events.append(('peer',p));return {}
                test.fail(route)
        @contextlib.contextmanager
        def connect(material,p,tls=False):
            test.assertEqual(tls,pods[p]['stage'] in ('tls','secure'))
            yield Api(p,tls),Path('test-ca')
        def call(ctx,args,body=None):
            if args[:3]==['get','namespace','kube-system']:return {'metadata':{'uid':'cluster-1'}}
            if args[0] in ('replace','create'):
                k=body['kind'].lower();n=body['metadata']['name']
                objects[k,n]=copy.deepcopy(body)
                objects[k,n]['metadata'].setdefault('uid',k+'-'+n)
                objects[k,n]['metadata']['resourceVersion']='2'
                events.append(('write',k,n));return copy.deepcopy(objects[k,n])
            if 'delete' in args:
                p=args[args.index('pod')+1]
                stage=objects['statefulset',name]['metadata']['annotations']['gateway.mbox.local/etcd-security-mode']
                if state['fail']==(stage,p):state['fail']=None;raise RuntimeError('interrupted restart')
                state['serial']+=1;pods[p].update(uid=str(state['serial']),stage=stage)
                events.append(('restart',stage,p));return {}
            kind=args[args.index('get')+1]
            if kind=='hpa':return {'items':[]}
            if kind=='pods':
                return {'items':[{'metadata':{},'status':{'conditions':[{'type':'Ready','status':'True'}]}}
                                 for _ in range(objects['deployment',gw['metadata']['name']]['spec']['replicas'])]}
            n=args[args.index('get')+2]
            if kind=='pod':return pod_object(n)
            return copy.deepcopy(objects.get((kind,n)))
        def backup(material,p,path):
            path.write_bytes(b'test snapshot');events.append(('backup',))
            return {'sha256':migration.digest(path),'status':{'revision':1}}
        def auth(*a):
            test.assertTrue(all(u.startswith('https://') for m in members() for u in m['peerURLs']+m['clientURLs']))
            state['auth']=True;state['users']=['root','mbox-apisix'];events.append(('auth',))
        def verify(material,p,loaded):
            test.assertTrue(state['auth']);test.assertEqual(pods[p]['stage'],'secure')
        return call,connect,backup,auth,verify,state,events,objects

    def test_three_member_upgrade_and_repeat(self):
        call,connect,backup,auth,verify,state,events,objects=self.fake()
        with tempfile.TemporaryDirectory() as tmp:
            path=Path(tmp)/'material.json';prepare.save(path,self.material)
            migration.upgrade(self.material,self.ident,self.trust,path,self.manifest,call,connect,backup,auth,verify)
            self.assertFalse((path.parent/'upgrade.json').exists())
            self.assertTrue((path.parent/'etcd-before-upgrade.db').exists())
            self.assertEqual(sum(e[0]=='restart' for e in events),9)
            self.assertEqual(sum(e[0]=='peer' for e in events),3)
            self.assertEqual(json.loads(path.read_text()),self.material)
            before=list(events)
            migration.upgrade(self.material,self.ident,self.trust,path,self.manifest,call,connect,backup,auth,verify)
            self.assertEqual(events,before)

    def test_legacy_gateway_closed_and_only_obsolete_routes_deleted(self):
        call,connect,backup,auth,verify,state,events,objects=self.fake()
        gw = objects['deployment', 'mboxgw']
        container = next(c for c in gw['spec']['template']['spec']['containers'] if c['name']=='apisix')
        container.setdefault('env', []).append({'name': 'MBOX_LIFECYCLE_ADMIN_TOKEN',
            'valueFrom': {'secretKeyRef': {'name': 'shared-management-token', 'key': 'token'}}})
        cm = next(o for (kind,_),o in objects.items() if kind=='configmap' and 'config.yaml' in o.get('data',{}))
        cfg = yaml.safe_load(cm['data']['config.yaml'])
        nginx = cfg['nginx_config']
        nginx.setdefault('envs', []).append('MBOX_LIFECYCLE_ADMIN_TOKEN')
        nginx['http_server_configuration_snippet'] = '''set_by_lua_block $mbox_lifecycle_token {
            return os.getenv("MBOX_LIFECYCLE_ADMIN_TOKEN") or ""
        }
        location = /custom-health { return 200; }
        '''
        cm['data']['config.yaml'] = yaml.safe_dump(cfg)
        with tempfile.TemporaryDirectory() as tmp:
            path=Path(tmp)/'material.json';prepare.save(path,self.material)
            migration.upgrade(self.material,self.ident,self.trust,path,self.manifest,call,connect,backup,auth,verify)
        self.assertEqual(state['routes'], {'/apisix/routes/business'})
        final = yaml.safe_dump(objects['deployment', 'mboxgw'])
        self.assertNotIn('MBOX_LIFECYCLE_ADMIN_TOKEN', final)
        final_cm = objects['configmap', cm['metadata']['name']]
        self.assertNotIn('mbox_lifecycle_token', final_cm['data']['config.yaml'])
        self.assertIn('/custom-health', final_cm['data']['config.yaml'])
        for path in ('/internal', '/internal/', '/v1/agents', '/v1/agents/'):
            self.assertIn(path + ' { return 404; }', final_cm['data']['config.yaml'])

    def test_interrupted_peer_transition_resumes_without_repeating_completed_members(self):
        call,connect,backup,auth,verify,state,events,objects=self.fake()
        state['fail']=('tls','mboxgw-etcd-1')
        with tempfile.TemporaryDirectory() as tmp:
            path=Path(tmp)/'material.json';prepare.save(path,self.material)
            with self.assertRaisesRegex(RuntimeError,'interrupted'):
                migration.upgrade(self.material,self.ident,self.trust,path,self.manifest,call,connect,backup,auth,verify)
            live = objects['statefulset', self.ident['statefulset']]
            for volume in live['spec']['template']['spec']['volumes']:
                if 'secret' in volume: volume['secret']['defaultMode'] = 420
            for container in live['spec']['template']['spec']['containers']:
                for probe in ('readinessProbe', 'livenessProbe', 'startupProbe'):
                    container[probe]['successThreshold'] = 1
            migration.upgrade(self.material,self.ident,self.trust,path,self.manifest,call,connect,backup,auth,verify)
            self.assertEqual(sum(e[0]=='restart' for e in events),9)
            self.assertEqual(sum(e[0]=='backup' for e in events),1)
            self.assertEqual(sum(e[0]=='peer' for e in events),3)

    def test_existing_users_refused_before_stopping_gateway(self):
        call,connect,backup,auth,verify,state,events,objects=self.fake()
        state['users']=['some-existing-admin']
        with tempfile.TemporaryDirectory() as tmp,self.assertRaisesRegex(ValueError,'existing auth'):
            migration.upgrade(self.material,self.ident,self.trust,Path(tmp)/'material.json',self.manifest,call,connect,backup,auth,verify)
        self.assertEqual(events,[])

    def test_snapshot_change_blocks_resume_before_further_restart(self):
        call,connect,backup,auth,verify,state,events,objects=self.fake()
        state['fail']=('tls','mboxgw-etcd-1')
        with tempfile.TemporaryDirectory() as tmp:
            path=Path(tmp)/'material.json';prepare.save(path,self.material)
            with self.assertRaises(RuntimeError):
                migration.upgrade(self.material,self.ident,self.trust,path,self.manifest,call,connect,backup,auth,verify)
            (path.parent/'etcd-before-upgrade.db').write_bytes(b'corrupt')
            before=list(events)
            with self.assertRaisesRegex(ValueError,'snapshot'):
                migration.upgrade(self.material,self.ident,self.trust,path,self.manifest,call,connect,backup,auth,verify)
            self.assertEqual(events,before)


if __name__=='__main__':unittest.main()
