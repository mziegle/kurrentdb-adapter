import json
import os
import pathlib
import subprocess
import tempfile
import unittest

SCRIPT = pathlib.Path(__file__).resolve().parents[2] / 'scripts' / 'lab-primary-stepdown.py'
RUN = 'r-0123456789abcdef'

class StepdownTest(unittest.TestCase):
    def run_case(self, mode='success', existing=False):
        with tempfile.TemporaryDirectory() as d:
            fake = pathlib.Path(d) / 'kubectl'
            fake.write_text('''#!/usr/bin/env python3
import json, os, sys
args=sys.argv[1:]
with open(os.environ['CALLS'], 'a') as f: f.write(json.dumps(args)+'\\n')
if 'namespace' in args:
 print(json.dumps({'metadata':{'name':'kcli-r-0123456789abcdef','uid':'ns-uid','labels':{'lab.kurrentdb/run':('wrong' if os.environ['MODE']=='wrong-owner' else 'r-0123456789abcdef')}}}))
elif 'jobs' in args:
 print(json.dumps({'items':[{'metadata':{'name':'client-1','labels':{'lab.kurrentdb/run':'r-0123456789abcdef'}},'status':{'active':0 if os.environ['MODE']=='no-load' else 1}}]}))
elif 'statefulset' in args:
 print(json.dumps({'metadata':{'uid':'sts-uid'},'spec':{'replicas':3}}))
elif 'pods' in args:
 print(json.dumps({'items':[{'metadata':{'name':'mongodb-cluster-'+str(i),'uid':'pod-'+str(i),'ownerReferences':[{'uid':'sts-uid','controller':True}]},'status':{'phase':'Running'}} for i in range(3)]}))
elif 'exec' in args:
 s=os.environ['STATE']
 if any('replSetStepDown' in a for a in args):
  open(s,'w').write('done')
  if os.environ['MODE']=='lost-response': sys.exit(1)
  print('{"ok":1}')
 else:
  old=not os.path.exists(s)
  if not old and (os.environ['MODE']=='persistent-status' or (os.environ['MODE']=='transient-status' and not os.path.exists(s+'-failed'))):
   open(s+'-failed','w').write('failed')
   sys.exit(1)
  print(json.dumps({'set':('wrong' if not old and os.environ['MODE']=='bad-membership' else 'rs0'),'members':[{'name':'mongodb-cluster-'+str(i)+'.mongodb:27017','stateStr':('PRIMARY' if i==(0 if old else 1) else 'SECONDARY'),'health':1} for i in range(3)]}))
else: sys.exit(9)
''')
            fake.chmod(0o755)
            env = dict(os.environ, PATH=d+os.pathsep+os.environ['PATH'], CALLS=d+'/calls', STATE=d+'/state', MODE=mode)
            out = pathlib.Path(d)/'evidence.json'
            if existing:
                out.write_text('preserve')
            p = subprocess.run(['python3',str(SCRIPT),'--context','k3d-test','--run-id',RUN,'--evidence',str(out),'--poll-seconds','0.01','--wait-seconds','1'],env=env,text=True,capture_output=True,timeout=10)
            evidence = out.read_text()
            calls_path = pathlib.Path(d+'/calls')
            calls = [json.loads(line) for line in calls_path.read_text().splitlines()] if calls_path.exists() else []
            return p, evidence, calls

    def test_scoped_stepdown_and_evidence(self):
            p, raw, calls = self.run_case()
            self.assertEqual(p.returncode,0,p.stderr)
            evidence=json.loads(raw)
            self.assertEqual(evidence['outcome'],'confirmed')
            self.assertEqual(evidence['old_primary'],'mongodb-cluster-0')
            self.assertEqual(evidence['new_primary'],'mongodb-cluster-1')
            self.assertTrue(all(c[:2]==['--context','k3d-test'] for c in calls))
            mutations=[c for c in calls if 'exec' in c and any('replSetStepDown' in x for x in c)]
            self.assertEqual(len(mutations),1)
            self.assertIn('kcli-'+RUN,mutations[0]); self.assertIn('mongodb-cluster-0',mutations[0])

    def test_transient_election_status_error_is_retried_without_repeating_stepdown(self):
        p, raw, calls = self.run_case('transient-status')
        self.assertEqual(p.returncode, 0, p.stderr)
        self.assertEqual(json.loads(raw)['outcome'], 'confirmed')
        self.assertEqual(sum('replSetStepDown' in str(c) for c in calls), 1)
        self.assertEqual(sum('JSON.stringify(rs.status())' in c for c in calls), 4)

    def test_persistent_status_failure_times_out_without_repeating_stepdown(self):
        p, raw, calls = self.run_case('persistent-status')
        evidence = json.loads(raw)
        self.assertNotEqual(p.returncode, 0)
        self.assertEqual(evidence['outcome'], 'request_started_unknown')
        self.assertIn('before deadline', evidence['error'])
        self.assertGreaterEqual(len(evidence['events']), 2)
        self.assertEqual(sum('replSetStepDown' in str(c) for c in calls), 1)

    def test_invalid_membership_is_not_retried(self):
        p, raw, calls = self.run_case('bad-membership')
        self.assertNotEqual(p.returncode, 0)
        self.assertEqual(json.loads(raw)['error'], 'unexpected replica set membership')
        self.assertEqual(sum('JSON.stringify(rs.status())' in c for c in calls), 3)
        self.assertEqual(sum('replSetStepDown' in str(c) for c in calls), 1)

    def test_preflight_refuses_unowned_or_idle_run(self):
        for mode in ('wrong-owner', 'no-load'):
            with self.subTest(mode=mode):
                p, raw, calls = self.run_case(mode)
                self.assertNotEqual(p.returncode, 0)
                self.assertEqual(json.loads(raw)['outcome'], 'error')
                self.assertFalse(any('replSetStepDown' in str(c) for c in calls))

    def test_lost_response_is_unknown_and_never_retried(self):
        p, raw, calls = self.run_case('lost-response')
        self.assertNotEqual(p.returncode, 0)
        self.assertEqual(json.loads(raw)['outcome'], 'request_started_unknown')
        self.assertEqual(sum('replSetStepDown' in str(c) for c in calls), 1)

    def test_existing_evidence_is_not_overwritten(self):
        p, raw, calls = self.run_case(existing=True)
        self.assertNotEqual(p.returncode, 0)
        self.assertEqual(raw, 'preserve')
        self.assertEqual(calls, [])

if __name__ == '__main__': unittest.main()
