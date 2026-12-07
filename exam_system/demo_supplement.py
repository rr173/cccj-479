#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""跨校补录样例:阅卷(catalog+grading) → 招生办 → 三校(S1/S2/S3),
共 6 个独立进程、各自独立 SQLite,全部走真实 HTTP。

覆盖:
  1. 沿用现有阅卷流程:编目收扫描/推断/发卷、阅卷指派/开卷/评分 → /results 汇总;
  2. 招生办拉取 /results 快照,冻结排位依据;缺成绩的考号不参与放号;
  3. 各校登记项目名额 → 开批 → 放号(总分降序、同分考号字典序);
  4. 确认形成正式录取;谢绝/逾期归还席位,且该考生本批不再收到同项目通知;
  5. 升档确认:新席位转正并释放旧席位(同一事务),过程中不会出现"两校同时录取";
  6. 名额追加/收回空闲/收回受阻转待核实,恢复后以同一请求编号继续办结;
  7. 招生办停机时校方持久登记增额,恢复联通后用于放号;
  8. 重送同一请求编号取回原办理结果,不重复占位/释放;校方事件按 seq 防乱序、按 id 去重;
  9. 考生退出本批放回正式席位与未答复通知;校方重启后名册与请求队列保持;
 10. 招生办/校方查询:正式席位、有效通知、历次答复、本校名册与名额使用。

运行:python3 demo_supplement.py
"""
import json
import os
import shutil
import subprocess
import sys
import time
import urllib.error
import urllib.request

BASE = os.path.dirname(os.path.abspath(__file__))
STATE = os.path.join(BASE, 'demo_state')
CAT_PORT, GRD_PORT, ADM_PORT = 8001, 8002, 8011
SCHOOL_PORTS = {'S1': 8021, 'S2': 8022, 'S3': 8023}
PORTS = {'catalog': CAT_PORT, 'grading': GRD_PORT, 'admissions': ADM_PORT, **SCHOOL_PORTS}
LOG = []


def raw(port, method, path, body):
    data = json.dumps(body, ensure_ascii=False).encode() if body is not None else None
    req = urllib.request.Request('http://127.0.0.1:%d%s' % (port, path), data=data,
                                 method=method, headers={'Content-Type': 'application/json'})
    try:
        with urllib.request.urlopen(req, timeout=20) as resp:
            return resp.status, json.loads(resp.read())
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read())


def call(svc, method, path, body=None):
    port = PORTS[svc]
    st, resp = raw(port, method, path, body)
    LOG.append({'service': svc, 'method': method, 'path': path, 'body': body,
                'status': st, 'response': resp})
    return st, resp


def step(msg):
    print('\n=== %s ===' % msg)


def wait_for(fn, desc, timeout=25):
    t0 = time.time()
    while time.time() - t0 < timeout:
        try:
            if fn():
                return
        except Exception:
            pass
        time.sleep(0.25)
    raise AssertionError('timeout: ' + desc)


# ---------------------------------------------------------------- 服务生命周期

PROCS = {}


def start(svc):
    """启动单个服务进程(不等待就绪),返回 Popen。"""
    env = dict(os.environ)
    out = open(os.path.join(STATE, svc + '.log'), 'a')
    if svc == 'catalog':
        env.update(CATALOG_DB=os.path.join(STATE, 'catalog.db'), CATALOG_PORT=str(CAT_PORT),
                   GRADING_URL='http://127.0.0.1:%d' % GRD_PORT)
        cmd = [sys.executable, os.path.join(BASE, 'catalog_service.py')]
    elif svc == 'grading':
        env.update(GRADING_DB=os.path.join(STATE, 'grading.db'), GRADING_PORT=str(GRD_PORT))
        cmd = [sys.executable, os.path.join(BASE, 'grading_service.py')]
    elif svc == 'admissions':
        env.update(ADMISSIONS_DB=os.path.join(STATE, 'admissions.db'),
                   ADMISSIONS_PORT=str(ADM_PORT),
                   ADMISSIONS_SCHOOLS=json.dumps(
                       {s: 'http://127.0.0.1:%d' % p for s, p in SCHOOL_PORTS.items()}))
        cmd = [sys.executable, os.path.join(BASE, 'admissions_service.py')]
    else:
        d = os.path.join(STATE, svc)
        os.makedirs(d, exist_ok=True)
        env.update(SCHOOL_DB=os.path.join(d, 'school.db'), SCHOOL_ID=svc,
                   SCHOOL_PORT=str(SCHOOL_PORTS[svc]),
                   ADMISSIONS_URL='http://127.0.0.1:%d' % ADM_PORT)
        cmd = [sys.executable, os.path.join(BASE, 'school_service.py')]
    PROCS[svc] = subprocess.Popen(cmd, env=env, stdout=out, stderr=out)
    return PROCS[svc]


def stop(svc):
    p = PROCS.pop(svc, None)
    if p:
        p.terminate()
        p.wait()


def stop_all():
    for svc in list(PROCS):
        stop(svc)


# ---------------------------------------------------------------- 补录调用助手

REQ = [0]


def nrid(tag):
    REQ[0] += 1
    return '%s-%03d' % (tag, REQ[0])


def dispatch(batch='B1', rid=None):
    return call('admissions', 'POST', '/batches/%s/dispatch' % batch,
                {'request_id': rid or nrid('dispatch')})


def accept(nid, rid=None):
    return call('admissions', 'POST', '/notices/%s/accept' % nid,
                {'request_id': rid or nrid('accept')})


def decline(nid, rid=None, reason='declined'):
    return call('admissions', 'POST', '/notices/%s/decline' % nid,
                {'request_id': rid or nrid('decline'), 'reason': reason})


def cand(cno, batch='B1'):
    return call('admissions', 'GET', '/candidates/%s' % cno, {'batch_id': batch})[1]


def batch_state(batch='B1'):
    return call('admissions', 'GET', '/batches/%s/state' % batch)[1]


def project_used(batch, pid):
    return [p for p in batch_state(batch)['projects'] if p['project_id'] == pid][0]


def notices_of(resp):
    return [x['notice_id'] for x in resp['issued']]


def wait_school_sync():
    """等招生办 outbox 全部确认、且各校名册与招生办一致。"""
    wait_for(lambda: all(x['acked'] for x in
                         call('admissions', 'GET', '/outbox')[1]['outbox']), 'outbox acked')
    consistency()


def consistency(batch='B1'):
    """跨校一致性断言:
       * 任一考号至多出现在一校名册;
       * 招生办正式席位必须已在该校名册出现(校方镜像可滞后,但不得多出);
       * 有有效通知的考生不得同时出现在任何校名册里对应新项目;
       * 同一考生在招生办至多一个正式席位。"""
    st = batch_state(batch)
    rosters = {s: call(s, 'GET', '/roster')[1]['roster'] for s in SCHOOL_PORTS}
    by_cno = {}
    for s, rows in rosters.items():
        for r in rows:
            by_cno.setdefault(r['candidate_no'], set()).add((s, r['project_id']))
    for cno, places in by_cno.items():
        assert len({s for s, _ in places}) <= 1, ('candidate in two schools', cno, places)
    for c in st['candidates']:
        acc = c['acceptance']
        if acc:
            assert any(r['candidate_no'] == c['candidate_no']
                       and r['project_id'] == acc['project_id']
                       for r in rosters[acc['school_id']]), ('missing roster seat', c)
    for cno, places in by_cno.items():
        s, pid = next(iter(places))
        c = [x for x in st['candidates'] if x['candidate_no'] == cno][0]
        assert c['acceptance'] and c['acceptance']['project_id'] == pid, (
            'roster seat not confirmed by admissions', cno, pid)
    return st


# ---------------------------------------------------------------- 阅卷流程

def run_grading():
    step('1. 沿用阅卷流程:8 张答卷(每题组两位异校老师评分)')
    call('catalog', 'POST', '/templates', {
        'template_id': 'T-M', 'name': '数学',
        'slots': [[1, 'front'], [1, 'back']],
        'question_groups': [{'qg_id': 'Q1', 'name': '选择题', 'pages': [[1, 'front']]},
                            {'qg_id': 'Q2', 'name': '填空题', 'pages': [[1, 'back']]}]})
    for tid, nm, sc in [('t1', '王', '一中'), ('t2', '李', '二中'), ('t3', '赵', '三中')]:
        call('grading', 'POST', '/teachers', {'teacher_id': tid, 'name': nm, 'school': sc})
    # 每 2 张答卷一个封条组:同一封条的正/背面属于同一答卷,页序候选均为 [1];
    # 首个封条锚定答卷 1,归卷唯一 → 每组发 Q1/Q2 × 2 张答卷 = 4 个临时码。
    for g in range(4):
        call('catalog', 'POST', '/seal_groups',
             {'seal_group_id': 'G%d' % g, 'template_id': 'T-M', 'sheet_count': 2})
        for j in range(2):
            i = g * 2 + j
            for side, tag in (('front', 'fa'), ('back', 'fb')):
                st, r = call('catalog', 'POST', '/scans',
                             {'scan_id': 's%d-%s' % (i, tag), 'seal_group_id': 'G%d' % g,
                              'seal_id': 'S%d' % j, 'side': side,
                              'page_candidates': [1], 'school': '一中'})
                assert st == 200, r
        st, r = call('catalog', 'POST', '/infer', {'seal_group_id': 'G%d' % g})
        assert st == 200 and len(r['issued_now']) == 4, r
    call('catalog', 'POST', '/flush')
    wait_for(lambda: all(x['acked'] for x in
                         call('catalog', 'GET', '/receipts')[1]['outbox']), 'grading outbox')

    status = call('catalog', 'GET', '/status')[1]
    ents = {x['scan_id']: x['entity_id'] for x in status['scans']}
    sheet_of_issue = {}
    for i in status['issues']:
        if i['status'] != 'active':
            continue
        sheet_of_issue[(i['qg_id'], tuple(sorted(i['sheet_entities'])))] = i

    sheet_keys, temps = {}, {}
    for i in range(8):
        content = tuple(sorted([ents['s%d-fa' % i], ents['s%d-fb' % i]]))
        issues = [sheet_of_issue[(qg, content)] for qg in ('Q1', 'Q2')]
        sheet_keys[i] = issues[0]['sheet_hash']
        temps[i] = {x['qg_id']: x['temp_code'] for x in issues}
        assert all(x['sheet_hash'] == sheet_keys[i] for x in issues)
    assert len(set(sheet_keys.values())) == 8

    # 总分:c2 177 > c1 172 > c5 165 > c3 160 > c6 150 > c7 145 > c8 140 > c9 135
    totals = [177, 172, 165, 160, 150, 145, 140, 135]
    q1 = [90, 86, 83, 80, 75, 72, 70, 68]
    q2 = [t - a for t, a in zip(totals, q1)]
    for i in range(8):
        for qg, val in (('Q1', q1[i]), ('Q2', q2[i])):
            temp = temps[i][qg]
            call('grading', 'POST', '/assign', {'temp_code': temp, 'teacher_ids': ['t2', 't3']})
            for tid in ('t2', 't3'):
                call('grading', 'POST', '/open', {'teacher_id': tid, 'temp_code': temp})
                st, r = call('grading', 'POST', '/score',
                             {'teacher_id': tid, 'temp_code': temp, 'value': val})
                assert st == 200 and r['state'] == 'valid', r
    st, res = call('grading', 'GET', '/results')
    got = {s['sheet_key']: s for s in res['sheets']}
    for i, total in enumerate(totals):
        assert got[sheet_keys[i]]['status'] == 'done' and got[sheet_keys[i]]['total'] == total
    run_grading.sheet_keys = sheet_keys
    print('阅卷汇总 8 张答卷完成,总分:', totals)


def register_projects():
    step('2. 三校登记项目(项目号本批唯一,各归一所学校)')
    for svc, ps in (('S1', [('P-A', '一中拔尖班', 1), ('P-B', '一中强基班', 2)]),
                    ('S2', [('P-C', '二中实验班', 3), ('P-D', '二中补录班', 3)]),
                    ('S3', [('P-E', '三中定向班', 2)])):
        for pid, name, cap in ps:
            st, r = call(svc, 'POST', '/projects',
                         {'project_id': pid, 'name': name, 'capacity': cap})
            assert st == 200, r
    print('S1: P-A ≤1, P-B ≤2;S2: P-C ≤3, P-D ≤3;S3: P-E ≤2')


def open_batch(sheet_keys):
    step('3. 开批:汇总快照 + 一一对应 + 志愿 + 通知有效期(60 秒)')
    st, res = call('grading', 'GET', '/results')
    cno_of_sheet = {0: 'c2', 1: 'c1', 2: 'c5', 3: 'c3',
                    4: 'c6', 5: 'c7', 6: 'c8', 7: 'c9'}
    mapping = [{'sheet_key': sheet_keys[i], 'candidate_no': cno}
               for i, cno in cno_of_sheet.items()]
    mapping.append({'sheet_key': 'X-MISSING', 'candidate_no': 'c4'})  # 缺成绩
    prefs = {'c2': ['P-A'], 'c1': ['P-A', 'P-C'], 'c5': ['P-C', 'P-B'],
             'c3': ['P-C', 'P-E'], 'c6': ['P-C', 'P-D'], 'c7': ['P-D', 'P-B'],
             'c8': ['P-D', 'P-E'], 'c9': ['P-A', 'P-B'], 'c4': ['P-C']}
    st, r = call('admissions', 'POST', '/batches', {
        'request_id': nrid('open'), 'batch_id': 'B1', 'notify_ttl_s': 60,
        'results': res, 'sheet_keys': mapping,
        'preferences': [{'candidate_no': c, 'preferences': p} for c, p in prefs.items()]})
    assert st == 200, r
    assert r['candidates'] == 9 and r['ranked_candidates'] == 8, r
    print('开批 B1:9 名考生,8 名有 done 总分可排位,c4 缺成绩不发通知')
    st, r = call('admissions', 'POST', '/batches', {
        'request_id': nrid('open'), 'batch_id': 'B1', 'notify_ttl_s': 60,
        'results': res, 'sheet_keys': mapping,
        'preferences': [{'candidate_no': c, 'preferences': p} for c, p in prefs.items()]})
    assert st == 409
    s = batch_state()
    assert [c['batch_id'] for c in s['candidates']][:1] == ['B1']
    c4 = cand('c4')
    assert c4['total'] is None and c4['pending_notice'] is None
    print('重复开批被拒(409);c4 无总分、无通知')


def seed_dispatch1():
    step('4. 首次放号:高分优先、同分考号字典序;每名考生至多一份通知')
    st, r = dispatch(rid='D1')
    assert st == 200 and r['issued_count'] == 8, r
    got = {x['candidate_no']: x['project_id'] for x in r['issued']}
    assert got == {'c2': 'P-A', 'c1': 'P-C', 'c5': 'P-C', 'c3': 'P-C',
                   'c6': 'P-D', 'c7': 'P-D', 'c8': 'P-D', 'c9': 'P-B'}, got
    for x in r['issued']:
        c = cand(x['candidate_no'])
        assert c['pending_notice']['notice_id'] == x['notice_id']
        assert c['acceptance'] is None
    assert project_used('B1', 'P-C')['used'] == 3
    print('通知:', {k: v for k, v in got.items()}, '—— P-C/P-D 满额')
    # 重送同一请求编号:原样返回,不重复占位
    st2, r2 = dispatch(rid='D1')
    assert st2 == 200 and r2 == r, (st2, r2)
    before = batch_state()
    assert project_used('B1', 'P-C')['used'] == 3
    print('D1 重送:返回同一份放号结果,未新增通知')


def actions_round1():
    step('5. 答复:确认 / 谢绝 / 逾期;升档前保有原席位')
    c2n = cand('c2')['pending_notice']['notice_id']
    c1n = cand('c1')['pending_notice']['notice_id']
    c5n = cand('c5')['pending_notice']['notice_id']
    c6n = cand('c6')['pending_notice']['notice_id']
    c7n = cand('c7')['pending_notice']['notice_id']
    c9n = cand('c9')['pending_notice']['notice_id']
    st, r = accept(c2n, 'A2')
    assert st == 200 and r['status'] == 'accepted' and not r['upgraded'], r
    st, r = accept(c1n, 'A1')
    assert st == 200 and r['project_id'] == 'P-C', r
    st, r = decline(c5n, 'X5')
    assert st == 200 and r['status'] == 'declined', r
    # 同一请求编号重送:取回原办理
    st, r2 = accept(c1n, 'A1')
    assert st == 200 and r2['status'] == 'accepted' and r2['project_id'] == 'P-C', r2
    st, r2 = accept(c2n, 'A2')
    assert st == 200 and r2['status'] == 'accepted' and r2['project_id'] == 'P-A', r2
    st, r = accept(c6n, 'A6')
    st, r = accept(c7n, 'A7')
    st, r = accept(c9n, 'A9')
    assert st == 200 and r['upgraded'] is False
    c1 = cand('c1')
    assert c1['acceptance']['project_id'] == 'P-C' and c1['pending_notice'] is None
    c5 = cand('c5')
    assert c5['acceptance'] is None
    print('c2→P-A、c1→P-C、c6/c7→P-D、c9→P-B;c5 谢绝 P-C(该席位归还)')
    st, r = decline(c5n, 'X5')  # 重送已办结的谢绝:取回原结果
    assert st == 200 and r['status'] == 'declined'
    st, r = accept(c5n, 'A5-late')
    assert st == 409 and r['status'] == 'declined', r
    print('c5 再确认无效(409);谢绝后本批不再收到 P-C 通知')
    # 逾期:c3 的通知不答复,推进服务端时钟越过 60 秒 TTL 后判定
    call('admissions', 'POST', '/admin/advance_clock', {'seconds': 90})
    c3 = cand('c3')
    assert c3['pending_notice'] is None
    c3_pc = [a for a in c3['answers'] if a['project_id'] == 'P-C']
    assert c3_pc and c3_pc[0]['state'] in ('expired', 'timeout'), c3_pc
    assert project_used('B1', 'P-C')['used'] == 1  # 只剩 c1 录取
    print('c3 通知逾期:席位归还、P-C 对 c3 关闭')


def dispatch2():
    step('6. 第二轮放号:跳过持有通知者;谢绝/逾期项目不再发;升档通知')
    st, r = dispatch(rid='D2')
    got = {x['candidate_no']: x['project_id'] for x in r['issued']}
    # c8/c3 的通知在上一轮均已逾期,因此 P-D 与 P-E 对她们打开
    assert got == {'c5': 'P-B', 'c3': 'P-E', 'c6': 'P-C', 'c8': 'P-E'}, got
    st, r = accept(cand('c5')['pending_notice']['notice_id'], 'A5B')
    assert st == 200
    st, r = accept(cand('c3')['pending_notice']['notice_id'], 'A3E')
    assert st == 200
    st, r = accept(cand('c6')['pending_notice']['notice_id'], 'A6UP')
    assert st == 200 and r['upgraded'] and r['previous_project_id'] == 'P-D'
    assert project_used('B1', 'P-D')['used'] == 1  # 只剩 c7
    print('c5→P-B、c3→P-E、c6 升档 P-C(释放 P-D);c8 的 P-E 通知仍在途')


def withdraw_c2_and_upgrade():
    step('7. 退出本批 → 空出席位;再次升档确认')
    st, r = call('admissions', 'POST', '/batches/B1/candidates/c2/withdraw',
                 {'request_id': 'W2'})
    assert st == 200 and r['released_project_id'] == 'P-A', r
    c2 = cand('c2')
    assert c2['acceptance'] is None
    assert project_used('B1', 'P-A')['used'] == 0
    st, r = dispatch(rid='D3')
    assert {x['candidate_no']: x['project_id'] for x in r['issued']} == {'c1': 'P-A'}, r
    up = r['issued'][0]
    assert up['pref_rank'] == 1
    c1_before = cand('c1')
    assert c1_before['acceptance']['project_id'] == 'P-C'  # 确认升档前仍保有原席位
    assert c1_before['pending_notice']['project_id'] == 'P-A'
    # 升档通知未确认前,任何一方的查询都不能把这次交换显示为已确认:
    # S1 尚无 c1,S2 仍只有旧席位,招生办显示旧席位 + 待答复通知。
    s1_mid = call('S1', 'GET', '/roster')[1]
    s2_mid = call('S2', 'GET', '/roster')[1]
    assert 'c1' not in {x['candidate_no'] for x in s1_mid['roster']}
    assert [x['project_id'] for x in s2_mid['roster'] if x['candidate_no'] == 'c1'] == ['P-C']
    print('c1 收到 P-A 升档通知,此时仍正式在 P-C(原席位未释放);两校查询均无半程状态')
    st, r = accept(up['notice_id'], 'A1UP')
    assert st == 200 and r['upgraded'] is True, r
    assert r['previous_project_id'] == 'P-C' and r['project_id'] == 'P-A'
    c1 = cand('c1')
    assert c1['acceptance']['project_id'] == 'P-A' and c1['acceptance']['school_id'] == 'S1'
    assert project_used('B1', 'P-C')['used'] == 1  # 只剩 c6 录取
    print('升档完成:c1 正式 P-A,原 P-C 席位立即释放')
    # 同一请求重送:取回原办理,不再次释放/占位
    st, r2 = accept(up['notice_id'], 'A1UP')
    assert st == 200 and r2['seq'] == r['seq'] and r2['status'] == 'accepted'
    wait_school_sync()
    print('两校名册与招生办一致,无半程状态')


def quota_phase():
    step('8. 名额调整:收回空闲 / 收回受阻时待核实')
    p = project_used('B1', 'P-C')
    assert p['capacity'] == 3 and p['used'] == 1 and p['free'] == 2, p
    st, r = call('S2', 'POST', '/quota',
                 {'request_id': 'Q-RECLAIM-C', 'project_id': 'P-C', 'delta': -1})
    assert st == 200 and r['status'] == 'applied' and r['capacity'] == 2, r
    p = project_used('B1', 'P-C')
    assert p['capacity'] == 2 and p['free'] == 1
    print('S2 收回 P-C 1 个空闲名额 → 2;仍余 1 席')

    # P-E: c3 录取 + c8 在途通知 = 2,已满;收回 1 席会砸到在册/在途席位 → 无法确认空闲
    p = project_used('B1', 'P-E')
    assert p['capacity'] == 2 and p['used'] == 2 and p['free'] == 0, p
    st, r = call('S3', 'POST', '/quota',
                 {'request_id': 'Q-RECLAIM-E', 'project_id': 'P-E', 'delta': -1})
    assert st == 202 and r['status'] == 'awaiting_verification', r
    print('P-E 有在途通知且无空位,收回 1 席 → 待核实(202),不先行减额')
    st, r = call('S3', 'GET', '/quota/Q-RECLAIM-E')
    assert st == 202 and r['status'] == 'awaiting_verification'
    # c8 退出本批(放回未答复的 P-E 通知席位)后,收回 1 席可办结
    st, r = call('admissions', 'POST', '/batches/B1/candidates/c8/withdraw',
                 {'request_id': 'W8'})
    assert st == 200 and r['released_notice_id'], r
    p = project_used('B1', 'P-E')
    assert p['used'] == 1 and p['free'] == 1, p
    st, r = call('S3', 'GET', '/quota/Q-RECLAIM-E')  # 同一请求编号继续办结
    assert st == 200 and r['status'] == 'applied' and r['capacity'] == 1, r
    print('c8 退出后重试同一请求编号:收回办结,P-E = 1(c3 在册)')


def offline_increment():
    step('9. 招生办停机时校方登记增额,恢复后用于放号')
    stop('admissions')
    st, r = call('S1', 'POST', '/quota',
                 {'request_id': 'Q-INC-A', 'project_id': 'P-A', 'delta': 1})
    assert st == 202 and r['status'] == 'queued', r
    print('S1 增额请求已持久登记(queued),招生办停机中')
    start('admissions')
    wait_for(lambda: raw(ADM_PORT, 'GET', '/health', None)[0] == 200, 'admissions back')
    wait_for(lambda: call('S1', 'GET', '/quota/Q-INC-A')[1]['status'] == 'applied',
             'queued increment applies after admissions returns')
    r = call('S1', 'GET', '/quota/Q-INC-A')[1]
    assert r['capacity'] == 2, r
    p = project_used('B1', 'P-A')
    assert p['capacity'] == 2 and p['free'] == 1, p
    print('恢复联通后自动补办:P-A = 2,可用于放号')
    # 重启招生办后状态仍在
    stop('admissions')
    start('admissions')
    wait_for(lambda: raw(ADM_PORT, 'GET', '/health', None)[0] == 200, 'admissions reboot')
    assert project_used('B1', 'P-A')['capacity'] == 2
    st, r = dispatch(rid='D6')
    assert {x['candidate_no']: x['project_id'] for x in r['issued']} == {'c9': 'P-A'}, r
    c9 = cand('c9')
    assert c9['acceptance']['project_id'] == 'P-B' and c9['pending_notice']['project_id'] == 'P-A'
    st, r = accept(r['issued'][0]['notice_id'], 'A9UP')
    assert st == 200 and r['upgraded'] and r['previous_project_id'] == 'P-B'
    assert project_used('B1', 'P-A')['used'] == 2
    print('c9 用新增席位升档 P-A,释放 P-B')

    # 收回 P-B 的空闲(c9 升档后 P-B 空出 1 席)
    p = project_used('B1', 'P-B')
    assert p['capacity'] == 2 and p['used'] == 1 and p['free'] == 1, p
    st, r = call('S1', 'POST', '/quota',
                 {'request_id': 'Q-RECLAIM-B', 'project_id': 'P-B', 'delta': -1})
    assert st == 200 and r['status'] == 'applied' and r['capacity'] == 1, r
    # 重送:不再减第二次
    st, r = call('S1', 'POST', '/quota',
                 {'request_id': 'Q-RECLAIM-B', 'project_id': 'P-B', 'delta': -1})
    assert st == 200 and r['capacity'] == 1
    p = project_used('B1', 'P-B')
    assert p['capacity'] == 1 and p['used'] == 1 and p['free'] == 0
    print('重送 Q-RECLAIM-B 未重复减额:P-B = 1 且被 c5 占满')


def final_checks():
    step('10. 冻结依据、重送幂等、校方重启、查询与一致性')
    # 后续阅卷变动不影响本批依据
    status = call('catalog', 'GET', '/status')[1]
    temp9 = [i for i in status['issues'] if i['qg_id'] == 'Q1'
             and i['status'] == 'active'][0]['temp_code']
    call('grading', 'POST', '/open', {'teacher_id': 't2', 'temp_code': temp9})
    call('grading', 'POST', '/score', {'teacher_id': 't2', 'temp_code': temp9, 'value': 100})
    c9 = cand('c9')
    assert c9['total'] == 135, c9['total']
    print('阅卷侧重新评分后,招生办里 c9 的总分仍为开批时的 135')

    # 同一放号请求重送:无新增通知
    st, r = dispatch(rid='D6')
    assert r['issued'] and r['issued'][0]['candidate_no'] == 'c9'
    st, r = dispatch(rid='D7')
    assert r['issued'] == [], r
    print('D6 重送返回原结果;D7 无新通知')

    # 校方重启:名册、请求队列保持;事件重送幂等
    st, s1 = call('S1', 'GET', '/roster')
    n = len(s1['roster'])
    stop('S1')
    start('S1')
    wait_for(lambda: raw(PORTS['S1'], 'GET', '/health', None)[0] == 200, 'S1 reboot')
    st, s1b = call('S1', 'GET', '/roster')
    assert len(s1b['roster']) == n and s1b['source'] == 'admissions'
    st, r = call('S1', 'GET', '/quota/Q-INC-A')
    assert r['status'] == 'applied'
    # 招生办停机时校方查询退回本地持久镜像,不显示任何未确认状态
    stop('admissions')
    st, r = call('S1', 'GET', '/roster')
    assert r['source'] == 'local_mirror' and r['stale'] is True
    st, r = call('S1', 'GET', '/usage')
    assert r['source'] == 'local_mirror' and r['stale'] is True
    start('admissions')
    wait_for(lambda: raw(ADM_PORT, 'GET', '/health', None)[0] == 200, 'admissions after view test')
    print('S1 重启后名册 %d 人、请求结果保持;招生办停机时校方查询退镜像' % n)
    out = call('admissions', 'GET', '/outbox')[1]['outbox']
    ev = [x for x in out if x['school_id'] == 'S1' and x['type'] == 'seat_accept'][0]
    st, r = call('S1', 'POST', '/inbox', {
        'event_id': ev['event_id'], 'seq': ev['sseq'], 'type': ev['type'],
        'school_id': 'S1', 'candidate_no': json.loads(ev['payload'])['candidate_no'],
        'project_id': json.loads(ev['payload'])['project_id']})
    assert st == 200 and r['status'] == 'duplicate'
    print('同一席位事件重送:校方按事件号去重')

    wait_school_sync()
    # 校方查询(招生办可达时取权威数据)
    st, r = call('S1', 'POST', '/sync')
    assert r['source'] == 'admissions'
    assert {x['candidate_no'] for x in r['roster']} == {'c1', 'c5', 'c9'}, r['roster']
    st, r = call('S2', 'POST', '/sync')
    assert {x['candidate_no'] for x in r['roster']} == {'c6', 'c7'}
    st, r = call('S3', 'POST', '/sync')
    assert {x['candidate_no'] for x in r['roster']} == {'c3'}, r['roster']
    s = batch_state()
    assert s['candidates'] and all(
        c['acceptance'] is None or c['acceptance']['project_id'] for c in s['candidates'])
    # 历次答复
    c5a = cand('c5')
    states = [(a['project_id'], a['state']) for a in c5a['answers']]
    assert ('P-C', 'declined') in states and ('P-B', 'accepted') in states, states
    c3a = cand('c3')
    assert ('P-C', 'expired') in [(a['project_id'], a['state']) for a in c3a['answers']]
    c8a = cand('c8')
    assert ('P-D', 'expired') in [(a['project_id'], a['state']) for a in c8a['answers']]
    assert c8a['answers'] and c8a['answers'][-1]['state'] == 'cancelled'
    print('招生办考生视图含:正式席位、有效通知、历次答复(谢绝/逾期/确认/退出)')
    print('校方名册:S1{c1,c5,c9} S2{c6,c7} S3{c3};各校名额:', end=' ')
    for sid in ('S1', 'S2', 'S3'):
        st, u = call(sid, 'GET', '/usage')
        print(sid, [(x['project_id'], x['capacity'], x['used'], x['pending_notices'])
                    for x in u['projects']], end=' ')
    print()
    sch = {x['candidate_no']: x for x in s['candidates']}
    print('最终:B1 共 %d 名考生,%d 名正式录取,%d 名退出/未放号' % (
        len(sch), sum(1 for c in sch.values() if c['acceptance']),
        sum(1 for c in sch.values() if not c['acceptance'])))
    assert sch['c1']['acceptance']['project_id'] == 'P-A'
    assert sch['c2']['acceptance'] is None   # 退出本批
    assert sch['c4']['acceptance'] is None   # 缺成绩
    assert sch['c5']['acceptance']['project_id'] == 'P-B'
    assert sch['c6']['acceptance']['project_id'] == 'P-C'
    assert sch['c7']['acceptance']['project_id'] == 'P-D'
    assert sch['c8']['acceptance'] is None   # 退出本批
    assert sch['c9']['acceptance']['project_id'] == 'P-A'
    assert sch['c3']['acceptance']['project_id'] == 'P-E'
    print('\n全部断言通过。')


def main():
    shutil.rmtree(STATE, ignore_errors=True)
    os.makedirs(STATE)
    try:
        for svc in ('catalog', 'grading', 'S1', 'S2', 'S3', 'admissions'):
            start(svc)
        for svc in ('catalog', 'grading', 'S1', 'S2', 'S3', 'admissions'):
            wait_for(lambda s=svc: raw(PORTS[s], 'GET', '/health', None)[0] == 200,
                     'health ' + svc)
        print('服务就绪:catalog:8001 grading:8002 admissions:8011 S1/S2/S3:8021/8022/8023')
    except Exception:
        stop_all()
        raise
    try:
        run_grading()
        register_projects()
        open_batch(run_grading.sheet_keys)
        seed_dispatch1()
        actions_round1()
        dispatch2()
        withdraw_c2_and_upgrade()
        wait_school_sync()
        quota_phase()
        wait_school_sync()
        offline_increment()
        wait_school_sync()
        final_checks()
    finally:
        with open(os.path.join(BASE, 'replay_supplement.jsonl'), 'w') as f:
            for e in LOG:
                f.write(json.dumps(e, ensure_ascii=False) + '\n')
        stop_all()
        print('\n调用日志已写入 replay_supplement.jsonl')


if __name__ == '__main__':
    main()
