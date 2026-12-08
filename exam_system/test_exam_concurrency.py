#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""检录与停用改签并发自检:真实多进程 + 线程并发,验证无重复入场、成功检录不被覆盖。

场景:S1 某场次有多条预约;并发地对同一预约发起检录与教务停用收回,
反复多次后断言:该预约要么保持有效/已改签、要么恰好一条检录凭据,绝不出现
"既检录又被改签覆盖"或"同一科目两条检录"。

运行:python3 test_exam_concurrency.py
"""
import json
import os
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request

BASE = os.path.dirname(os.path.abspath(__file__))


def free_port(p):
    with socket.socket() as s:
        try:
            s.bind(('127.0.0.1', p)); return p
        except OSError:
            s.bind(('127.0.0.1', 0)); return s.getsockname()[1]


ADM, ST = free_port(8051), free_port(8061)
STATE = tempfile.mkdtemp(prefix='exam_conc_')
PROCS = {}
SEQ = [0]


def rid(p):
    SEQ[0] += 1
    return '%s-%d' % (p, SEQ[0])


def call(port, method, path, body=None):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request('http://127.0.0.1:%d%s' % (port, path), data=data,
                                 method=method, headers={'Content-Type': 'application/json'})
    try:
        with urllib.request.urlopen(req, timeout=10) as r:
            return r.status, json.loads(r.read())
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read())
    except Exception as e:
        return None, {'error': str(e)}


def start(svc):
    env = dict(os.environ)
    out = open(os.path.join(STATE, svc + '.log'), 'a')
    if svc == 'admin':
        env.update(EXAM_ADMIN_DB=os.path.join(STATE, 'admin.db'), EXAM_ADMIN_PORT=str(ADM))
        cmd = [sys.executable, os.path.join(BASE, 'admin_service.py')]
    else:
        d = os.path.join(STATE, 'st'); os.makedirs(d, exist_ok=True)
        env.update(EXAM_STATION_DB=os.path.join(d, 'station.db'), EXAM_STATION_ID='S1',
                   EXAM_STATION_PORT=str(ST),
                   EXAM_ADMIN_URL='http://127.0.0.1:%d' % ADM)
        cmd = [sys.executable, os.path.join(BASE, 'station_service.py')]
    PROCS[svc] = subprocess.Popen(cmd, env=env, stdout=out, stderr=out)


def stop_all():
    for p in PROCS.values():
        p.terminate()
    for p in PROCS.values():
        p.wait(timeout=10)


def wait_up(port):
    t0 = time.time()
    while time.time() - t0 < 20:
        if call(port, 'GET', '/health')[0] == 200:
            return
        time.sleep(0.2)
    raise AssertionError('port %d not up' % port)


def main():
    try:
        start('admin'); start('S1')
        wait_up(ADM); wait_up(ST)
        # 单场次 5 容量、5 条同学科预约
        body = {'request_id': rid('open'), 'batch_id': 'B',
                'min_transfer_minutes': 30,
                'sites': [{'site_id': 'S1', 'url': 'http://127.0.0.1:%d' % ST}],
                'rooms': [{'room_id': 'R1', 'site_id': 'S1'}],
                'subjects': [{'subject_id': 'K', 'subject_no': '01'}],
                'candidates': [{'candidate_no': 'c%d' % i} for i in range(5)],
                'sessions': [{'session_id': 'SE', 'subject_id': 'K', 'site_id': 'S1',
                              'room_id': 'R1', 'start': '09:00', 'end': '10:00',
                              'capacity': 5, 'provided_conditions': []}],
                'appointments': [{'appt_no': 'AP-c%d' % i, 'candidate_no': 'c%d' % i,
                                  'subject_id': 'K', 'allowed_sites': ['S1'],
                                  'session_id': 'SE', 'required_conditions': []}
                                 for i in range(5)]}
        assert call(ADM, 'POST', '/batches', body)[0] == 200
        time.sleep(2.5)  # 等待下发
        assert call(ST, 'GET', '/roster')[1]['count'] == 5

        errors = []

        def hammer_checkin(i):
            # 同一预约用不同请求号并发检录多次,只能有一次成功、其余返同一凭据或冲突
            appt = 'AP-c%d' % i
            seen_cred = set()
            for _ in range(4):
                st, resp = call(ST, 'POST', '/checkins',
                                {'request_id': rid('ci'), 'appt_no': appt})
                if st == 200 and resp.get('credential_id'):
                    seen_cred.add(resp['credential_id'])
            if len(seen_cred) > 1:
                errors.append('appt %s got multiple credentials %s' % (appt, seen_cred))

        def hammer_deactivate():
            for k in range(3):
                call(ADM, 'POST', '/deactivations',
                     {'request_id': 'D%d' % k, 'batch_id': 'B', 'room_id': 'R1',
                      'window_start': '09:00', 'window_end': '10:00'})

        threads = [threading.Thread(target=hammer_checkin, args=(i,)) for i in range(5)]
        threads.append(threading.Thread(target=hammer_deactivate))
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        assert not errors, errors

        time.sleep(2.5)  # 等待事件/回执收敛
        # 考点:同一(考生,科目)至多一条检录
        _, chk = call(ST, 'GET', '/checkins')
        keys = [(x['candidate_no'], x['subject_id']) for x in chk['checkins']]
        assert len(keys) == len(set(keys)), keys
        # 教务:全局同一(考生,科目)至多一条检录,且被检录预约没有被改签覆盖
        for i in range(5):
            _, arr = call(ADM, 'GET', '/candidates/c%d' % i)
            ci = [a for a in arr['appointments'] if a['display_status'] == '已检录']
            assert len(ci) <= 1
            for a in ci:
                assert a['replaced_by'] is None, ('checked-in appt was replaced: %s' % a)
        # 停用必然生效(至少一次),场次已停用
        _, sess = call(ST, 'GET', '/sessions')
        assert next(x for x in sess['sessions'] if x['session_id'] == 'SE')['status'] \
            == 'disabled'
        print('\n并发自检通过 ✅  实际检录 %d 条,均无重复、无被改签覆盖;场次已停用'
              % len(keys))
        print('状态目录:', STATE)
    finally:
        stop_all()


if __name__ == '__main__':
    main()
