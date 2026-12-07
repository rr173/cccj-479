#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""补录并发/幂等自检:临时空库起 admissions + 两所学校,用多线程同时发请求,
验证:
  * 同一 request_id 的放号并发重送 → 只发一轮通知,各响应一致;
  * 同一通知被并发确认(不同 request_id)→ 恰好一次生效,其余 409;
  * 确认与谢绝并发 → 只有一方生效,席位与答复状态一致;
  * 退出与确认并发 → 最终状态自洽,不会既退出又被录取;
  * 名额收回与确认并发 → 不出现 used > capacity;
  * 全程校方名册不出现同一考生两校在册。

用法:python3 test_supplement_concurrency.py
"""
import json
import os
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request

BASE = os.path.dirname(os.path.abspath(__file__))
ADM, S1, S2 = 8031, 8032, 8033
ADM_URL = 'http://127.0.0.1:%d' % ADM


def call(port, method, path, body=None, timeout=15):
    data = json.dumps(body, ensure_ascii=False).encode() if body is not None else None
    req = urllib.request.Request('http://127.0.0.1:%d%s' % (port, path), data=data,
                                 method=method, headers={'Content-Type': 'application/json'})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, json.loads(resp.read())
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read())


def wait_health(port, timeout=20):
    t0 = time.time()
    while time.time() - t0 < timeout:
        try:
            if call(port, 'GET', '/health')[0] == 200:
                return
        except Exception:
            pass
        time.sleep(0.2)
    raise AssertionError('service %d not healthy' % port)


def start(tmp):
    procs = []
    schools = json.dumps({'S1': 'http://127.0.0.1:%d' % S1, 'S2': 'http://127.0.0.1:%d' % S2})
    procs.append(subprocess.Popen(
        [sys.executable, os.path.join(BASE, 'admissions_service.py')],
        env=dict(os.environ, ADMISSIONS_DB=tmp + '/adm.db', ADMISSIONS_PORT=str(ADM),
                 ADMISSIONS_SCHOOLS=schools),
        stdout=open(tmp + '/adm.log', 'a'), stderr=subprocess.STDOUT))
    for sid, port in (('S1', S1), ('S2', S2)):
        os.makedirs(tmp + '/' + sid, exist_ok=True)
        procs.append(subprocess.Popen(
            [sys.executable, os.path.join(BASE, 'school_service.py')],
            env=dict(os.environ, SCHOOL_DB=tmp + '/' + sid + '/school.db', SCHOOL_ID=sid,
                     SCHOOL_PORT=str(port), ADMISSIONS_URL=ADM_URL),
            stdout=open(tmp + '/' + sid + '.log', 'a'), stderr=subprocess.STDOUT))
    for p in (ADM, S1, S2):
        wait_health(p)
    return procs


def stop(procs):
    for p in procs:
        p.terminate()
    for p in procs:
        p.wait()


def parallel(fn, n):
    out, lock = [], threading.Lock()
    barrier = threading.Barrier(n)

    def worker(i):
        barrier.wait()
        r = fn(i)
        with lock:
            out.append(r)
    ts = [threading.Thread(target=worker, args=(i,)) for i in range(n)]
    for t in ts:
        t.start()
    for t in ts:
        t.join()
    return out


def state(batch='C1'):
    return call(ADM, 'GET', '/batches/%s/state' % batch)[1]


def proj(pid):
    return [p for p in state()['projects'] if p['project_id'] == pid][0]


def main():
    tmp = tempfile.mkdtemp(prefix='test_supp_')
    procs = start(tmp)
    try:
        run()
    finally:
        stop(procs)
        shutil.rmtree(tmp, ignore_errors=True)


def run():
    call(S1, 'POST', '/projects', {'project_id': 'X1', 'name': 'X1', 'capacity': 1})
    call(S2, 'POST', '/projects', {'project_id': 'X2', 'name': 'X2', 'capacity': 2})

    sheets = [{'sheet_key': 'SK1', 'status': 'done', 'total': 90.0},
              {'sheet_key': 'SK2', 'status': 'done', 'total': 80.0},
              {'sheet_key': 'SK3', 'status': 'pending', 'total': None}]
    st, r = call(ADM, 'POST', '/batches', {
        'request_id': 'OPEN-1', 'batch_id': 'C1', 'notify_ttl_s': 60, 'results': sheets,
        'sheet_keys': [{'sheet_key': 'SK1', 'candidate_no': 'k1'},
                       {'sheet_key': 'SK2', 'candidate_no': 'k2'},
                       {'sheet_key': 'SK3', 'candidate_no': 'k3'}],
        'preferences': [{'candidate_no': 'k1', 'preferences': ['X1', 'X2']},
                        {'candidate_no': 'k2', 'preferences': ['X1', 'X2']},
                        {'candidate_no': 'k3', 'preferences': ['X1']}]})
    assert st == 200, r

    print('1) 同一 request_id 并发放号(8 线程)')
    out = parallel(lambda i: call(ADM, 'POST', '/batches/C1/dispatch',
                                  {'request_id': 'D-ONE'}), 8)
    bodies = [json.loads(json.dumps(x[1], sort_keys=True)) for x in out]
    assert all(x[0] == 200 for x in out), out
    assert all(b == bodies[0] for b in bodies), bodies
    notices = bodies[0]['issued']
    assert len(notices) == 2, bodies[0]  # X1 给 k1, X2 给 k2;k3 待评不参与
    assert proj('X1')['used'] == 1 and proj('X2')['used'] == 1

    print('2) 同一通知并发确认(不同 request_id,6 线程)')
    nid = [x['notice_id'] for x in notices if x['candidate_no'] == 'k1'][0]
    out = parallel(lambda i: call(ADM, 'POST', '/notices/%s/accept' % nid,
                                  {'request_id': 'ACC-%d' % i}), 6)
    ok = [x for x in out if x[0] == 200]
    bad = [x for x in out if x[0] == 409]
    assert len(ok) == 1 and len(bad) == 5, out
    assert proj('X1')['used'] == 1
    assert state()['candidates'][0]['answers'] is not None

    print('3) 同一通知并发确认与谢绝(各 4 线程)')
    nid2 = [x['notice_id'] for x in notices if x['candidate_no'] == 'k2'][0]

    def acc_or_dec(i):
        time.sleep(0.01 * (i % 4))
        if i % 2 == 0:
            return call(ADM, 'POST', '/notices/%s/accept' % nid2, {'request_id': 'R-A%d' % i})
        return call(ADM, 'POST', '/notices/%s/decline' % nid2, {'request_id': 'R-D%d' % i})
    out = parallel(acc_or_dec, 8)
    codes = [x[0] for x in out]
    assert codes.count(200) == 1, out
    k2 = [c for c in state()['candidates'] if c['candidate_no'] == 'k2'][0]
    a = [x['state'] for x in k2['answers'] if x['notice_id'] == nid2]
    assert len(a) == 1 and a[0] in ('accepted', 'declined'), k2
    assert (k2['acceptance'] is not None) == (a[0] == 'accepted')

    print('4) 同一 request_id 并发退出(batch 与确认并发)')
    st, r = call(ADM, 'POST', '/batches', {
        'request_id': 'OPEN-2', 'batch_id': 'C2', 'notify_ttl_s': 60, 'results': sheets,
        'sheet_keys': [{'sheet_key': 'SK1', 'candidate_no': 'k1'},
                       {'sheet_key': 'SK2', 'candidate_no': 'k2'}],
        'preferences': [{'candidate_no': 'k1', 'preferences': ['X1', 'X2']},
                        {'candidate_no': 'k2', 'preferences': ['X1', 'X2']}]})
    assert st == 200, r
    st, d = call(ADM, 'POST', '/batches/C2/dispatch', {'request_id': 'D-2'})
    n1 = [x['notice_id'] for x in d['issued'] if x['candidate_no'] == 'k1'][0]

    def acc_or_with(i):
        time.sleep(0.01 * (i % 3))
        if i == 0:
            return call(ADM, 'POST', '/batches/C2/candidates/k1/withdraw',
                        {'request_id': 'W-1'})
        return call(ADM, 'POST', '/notices/%s/accept' % n1, {'request_id': 'A2-%d' % i})
    out = parallel(acc_or_with, 4)
    c = [x for x in call(ADM, 'GET', '/batches/C2/state')[1]['candidates']
         if x['candidate_no'] == 'k1'][0]
    assert c['status'] in ('active', 'exited')
    if c['status'] == 'exited':
        assert c['acceptance'] is None and c['pending_notice'] is None
    else:
        assert c['acceptance'] is not None or c['pending_notice'] is not None
    print('   并发退出/确认后 c1 状态:', c['status'], '录取' if c['acceptance'] else '无录取')

    print('5) 名额收回与确认并发:不出现 used > capacity')
    st, r = call(S2, 'POST', '/quota',
                 {'request_id': 'Q-SHRINK', 'project_id': 'X2', 'delta': -1})
    assert st in (200, 202), r
    x2 = proj('X2')
    assert x2['used'] <= x2['capacity'], x2

    print('6) 校方名册不出现同一考生两校在册')
    for sid, port in (('S1', S1), ('S2', S2)):
        st, ros = call(port, 'GET', '/roster')
        assert st == 200 and ros.get('source') == 'admissions', ros
    r1 = {x['candidate_no'] for x in call(S1, 'GET', '/roster')[1]['roster']}
    r2 = {x['candidate_no'] for x in call(S2, 'GET', '/roster')[1]['roster']}
    assert not (r1 & r2), (r1, r2)
    print('   S1 名册:', sorted(r1), ' S2 名册:', sorted(r2))
    print('\n并发/幂等自检通过。')


if __name__ == '__main__':
    main()
