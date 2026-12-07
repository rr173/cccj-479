#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""重放自检:在临时目录起一套全新的空库服务(6 个进程),重放 demo 记录的
replay_supplement.jsonl,并断言最终录取结果与原运行一致。

复用 demo_supplement 里的服务启动参数,跑完自动停掉所有进程、删除临时目录。

用法:python3 replay_supplement.py --selftest [replay_supplement.jsonl]
"""
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request

BASE = os.path.dirname(os.path.abspath(__file__))
ALL_SVC = ('catalog', 'grading', 'admissions', 'S1', 'S2', 'S3')


def wait_health(port, timeout=40):
    t0 = time.time()
    while time.time() - t0 < timeout:
        try:
            with urllib.request.urlopen('http://127.0.0.1:%d/health' % port, timeout=2) as r:
                if r.status == 200:
                    return
        except Exception:
            pass
        time.sleep(0.3)
    raise AssertionError('service on %d did not become healthy' % port)


def start_all(tmp):
    adm_schools = json.dumps({s: 'http://127.0.0.1:%d' % p
                              for s, p in (('S1', 8021), ('S2', 8022), ('S3', 8023))})
    procs = []
    envs = {
        'catalog': {'CATALOG_DB': tmp + '/cat.db', 'CATALOG_PORT': '8001',
                    'GRADING_URL': 'http://127.0.0.1:8002'},
        'grading': {'GRADING_DB': tmp + '/grd.db', 'GRADING_PORT': '8002'},
        'admissions': {'ADMISSIONS_DB': tmp + '/adm.db', 'ADMISSIONS_PORT': '8011',
                       'ADMISSIONS_SCHOOLS': adm_schools},
    }
    for s, p in (('S1', 8021), ('S2', 8022), ('S3', 8023)):
        os.makedirs(os.path.join(tmp, s), exist_ok=True)
        envs[s] = {'SCHOOL_DB': os.path.join(tmp, s, 'school.db'), 'SCHOOL_ID': s,
                   'SCHOOL_PORT': str(p), 'ADMISSIONS_URL': 'http://127.0.0.1:8011'}
    for svc in ALL_SVC:
        script = {'catalog': 'catalog_service.py', 'grading': 'grading_service.py',
                  'admissions': 'admissions_service.py'}.get(svc, 'school_service.py')
        log = open(os.path.join(tmp, svc + '.log'), 'a')
        procs.append(subprocess.Popen(
            [sys.executable, os.path.join(BASE, script)],
            env=dict(os.environ, **envs[svc]), stdout=log, stderr=log))
    try:
        for port in (8001, 8002, 8011, 8021, 8022, 8023):
            wait_health(port)
    except Exception:
        stop_all(procs)
        raise
    return procs


def stop_all(procs):
    for p in procs:
        p.terminate()
    for p in procs:
        p.wait()


def post(port, path, body):
    data = json.dumps(body, ensure_ascii=False).encode()
    req = urllib.request.Request('http://127.0.0.1:%d%s' % (port, path), data=data,
                                 method='POST', headers={'Content-Type': 'application/json'})
    try:
        with urllib.request.urlopen(req, timeout=20) as resp:
            return resp.status, json.loads(resp.read())
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read())


def get(port, path):
    try:
        with urllib.request.urlopen('http://127.0.0.1:%d%s' % (port, path),
                                    timeout=20) as resp:
            return resp.status, json.loads(resp.read())
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read())


EXPECTED = {'c1': 'P-A', 'c3': 'P-E', 'c5': 'P-B', 'c6': 'P-C', 'c7': 'P-D',
            'c9': 'P-A', 'c2': None, 'c4': None, 'c8': None}


def replay(log_path):
    # 重放时招生办始终在线,停机阶段的请求会立即办结;通知号由业务键派生,
    # 因此把重放中"停机时提交、恢复后补办"的 wait 循环简化掉即可。
    n = 0
    for line in open(log_path):
        rec = json.loads(line)
        if 'sleep' in rec:
            time.sleep(rec['sleep'])
            continue
        port = {'catalog': 8001, 'grading': 8002, 'admissions': 8011,
                'S1': 8021, 'S2': 8022, 'S3': 8023}[rec['service']]
        if rec['method'] == 'POST':
            post(port, rec['path'], rec.get('body'))
        else:
            get(port, rec['path'])
        n += 1
    time.sleep(3)
    post(8011, '/flush', {})
    time.sleep(2)
    return n


def selftest(log_path):
    tmp = tempfile.mkdtemp(prefix='replay_sup_')
    # 启动时进程表可能只填了一半,失败也要尽量清理,避免残留端口
    procs = start_all(tmp)
    try:
        n = replay(log_path)
        st, s = get(8011, '/batches/B1/state')
        assert st == 200, s
        got = {c['candidate_no']: (c['acceptance']['project_id']
                                   if c['acceptance'] else None) for c in s['candidates']}
        assert got == EXPECTED, got
        for pid, cap, used in (('P-A', 2, 2), ('P-B', 1, 1), ('P-C', 2, 1),
                               ('P-D', 3, 1), ('P-E', 1, 1)):
            p = [x for x in s['projects'] if x['project_id'] == pid][0]
            assert (p['capacity'], p['used']) == (cap, used), (pid, p)
        rosters = {}
        for sid, port in (('S1', 8021), ('S2', 8022), ('S3', 8023)):
            st, r = get(port, '/roster')
            rosters[sid] = sorted((x['candidate_no'], x['project_id']) for x in r['roster'])
        assert rosters == {'S1': [('c1', 'P-A'), ('c5', 'P-B'), ('c9', 'P-A')],
                           'S2': [('c6', 'P-C'), ('c7', 'P-D')],
                           'S3': [('c3', 'P-E')]}, rosters
        print('重放自检通过:%d 条调用,录取结果与名额均与原运行一致' % n)
        for cno, pid in sorted(EXPECTED.items()):
            print('  %s → %s' % (cno, pid or '未录取'))
    finally:
        stop_all(procs)
        shutil.rmtree(tmp, ignore_errors=True)


def main():
    args = [a for a in sys.argv[1:] if not a.startswith('--')]
    log_path = args[0] if args else os.path.join(BASE, 'replay_supplement.jsonl')
    if '--selftest' in sys.argv:
        selftest(log_path)


if __name__ == '__main__':
    main()
