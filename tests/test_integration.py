"""Black-box integration tests: no third-party dependencies. Java 21 + Python 3."""
import concurrent.futures
import json
import os
from pathlib import Path
import socket
import subprocess
import tempfile
import time
import unittest
import urllib.error
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[1]
SOURCE = ROOT / 'src' / 'DesignLedger.java'

def port():
    with socket.socket() as s:
        s.bind(('127.0.0.1', 0))
        return s.getsockname()[1]

def request(base, path, fields=None):
    data = urllib.parse.urlencode(fields).encode() if fields is not None else None
    req = urllib.request.Request(base + path, data=data, method='PUT' if data is not None else 'GET')
    if data is not None:
        req.add_header('Content-Type', 'application/x-www-form-urlencoded')
    try:
        with urllib.request.urlopen(req, timeout=8) as r:
            return r.status, json.load(r)
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read())

def put(base, ident, category='assembly', material='steel', mass=10, version=0):
    return request(base, '/v1/assets/' + ident, {'category': category, 'material': material, 'massKg': mass, 'expectedVersion': version})

class Cluster(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.temp = tempfile.TemporaryDirectory()
        cls.dir = Path(cls.temp.name)
        cls.ports = [port(), port(), port()]
        while len(set(cls.ports)) != 3:
            cls.ports = [port(), port(), port()]
        cls.nodes = [f'http://127.0.0.1:{p}' for p in cls.ports[:2]]
        cls.base = f'http://127.0.0.1:{cls.ports[2]}'
        cls.procs = {}
        cls.logs = []
        cls.addClassCleanup(cls.clean)
        cls.start(0)
        cls.start(1)
        cls.start(2)
        for addr in cls.nodes + [cls.base]:
            cls.ready(addr)
    @classmethod
    def start(cls, i):
        args = ['node', str(cls.ports[i]), str(cls.dir / f'shard-{i}.tsv')] if i < 2 else ['gateway', str(cls.ports[i]), *cls.nodes]
        log = open(cls.dir / f'process-{i}.log', 'a')
        cls.logs.append(log)
        cls.procs[i] = subprocess.Popen(['java', str(SOURCE), *args], stdout=log, stderr=log)
    @classmethod
    def stop(cls, i):
        proc = cls.procs.get(i)
        if proc and proc.poll() is None:
            proc.terminate()
            try: proc.wait(timeout=5)
            except subprocess.TimeoutExpired: proc.kill(); proc.wait()
    @classmethod
    def clean(cls):
        for i in range(3): cls.stop(i)
        for log in cls.logs: log.close()
        cls.temp.cleanup()
    @classmethod
    def ready(cls, addr):
        until = time.monotonic() + 45
        while time.monotonic() < until:
            try:
                if request(addr, '/health')[0] == 200: return
            except (OSError, urllib.error.URLError, TimeoutError): time.sleep(.2)
        raise RuntimeError('Server failed to start: ' + '\n'.join(p.read_text() for p in cls.dir.glob('*.log')))
    def test_01_route_and_validation(self):
        self.assertEqual(put(self.base,'a',mass=5)[0],200)  # hash 97 -> shard 1
        self.assertEqual(put(self.base,'b',mass=9)[0],200)  # hash 98 -> shard 0
        self.assertEqual(request(self.nodes[1],'/v1/assets/a')[0],200)
        self.assertEqual(request(self.nodes[0],'/v1/assets/b')[0],200)
        self.assertEqual(request(self.nodes[0],'/v1/assets/a')[0],404)
        self.assertEqual(put(self.base,'invalid',mass=-1)[0],400)
        self.assertEqual(request(self.base,'/v1/assets/missing')[0],404)
        self.assertEqual(request(self.base,'/v1/assets?limit=999')[0],400)
    def test_02_global_query(self):
        status, payload = request(self.base,'/v1/assets?category=assembly&sort=massDesc&limit=1')
        self.assertEqual(status,200)
        self.assertEqual(payload['count'],2)
        self.assertEqual(payload['totalMassKg'],14)
        self.assertEqual(payload['averageMassKg'],7)
        self.assertEqual(payload['items'][0]['id'],'b')
        self.assertEqual(request(self.base,'/v1/assets?category=assembly&sort=massDesc&offset=1')[1]['items'][0]['id'],'a')
        self.assertEqual(request(self.base,'/v1/assets?minMass=6')[1]['count'],1)
        self.assertIsNone(request(self.base,'/v1/assets?category=empty')[1]['averageMassKg'])
    def test_03_cache_replay_and_update(self):
        _, first = put(self.base,'cache',mass=8)
        self.assertEqual(first['version'],1)
        self.assertEqual(put(self.base,'cache',mass=8)[1],first)
        for _ in range(2): self.assertEqual(request(self.base,'/v1/assets/cache')[1]['massKg'],8)
        metrics = [request(n,'/metrics')[1] for n in self.nodes]
        self.assertGreaterEqual(sum(m['cacheHits'] for m in metrics),1)
        self.assertEqual(put(self.base,'cache',category='component',mass=12,version=1)[1]['version'],2)
        self.assertEqual(request(self.base,'/v1/assets/cache')[1]['massKg'],12)
        self.assertEqual(request(self.base,'/v1/assets?category=component')[1]['count'],1)
        self.assertEqual(put(self.base,'cache',mass=13,version=1)[0],409)
    def test_04_optimistic_concurrency(self):
        self.assertEqual(put(self.base,'race')[0],200)
        with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
            outcomes=list(pool.map(lambda m:put(self.base,'race',mass=m,version=1), [11,12]))
        self.assertEqual(sorted(code for code,_ in outcomes),[200,409])
        self.assertEqual(request(self.base,'/v1/assets/race')[1]['version'],2)
    def test_05_shard_failure_and_recovery(self):
        self.stop(1)
        try:
            self.assertEqual(request(self.base,'/v1/assets/a')[0],503)
            self.assertEqual(request(self.base,'/v1/assets/b')[0],200)
            self.assertEqual(request(self.base,'/v1/assets')[0],503)
        finally:
            self.start(1); self.ready(self.nodes[1])
        self.assertEqual(request(self.base,'/v1/assets/a')[1]['massKg'],5)
        self.assertEqual(request(self.base,'/v1/assets')[1]['count'],4)
    def test_06_protocol_errors(self):
        raw = urllib.request.Request(self.base+'/v1/assets/x',data=b'{}',method='PUT',headers={'Content-Type':'application/json'})
        with self.assertRaises(urllib.error.HTTPError) as caught:
            urllib.request.urlopen(raw,timeout=8)
        self.assertEqual(caught.exception.code,415)
        raw = urllib.request.Request(self.base+'/v1/assets/x',data=b'x'*8193,method='PUT',headers={'Content-Type':'application/x-www-form-urlencoded'})
        with self.assertRaises(urllib.error.HTTPError) as caught:
            urllib.request.urlopen(raw,timeout=8)
        self.assertEqual(caught.exception.code,413)

if __name__ == '__main__':
    unittest.main(verbosity=2)
