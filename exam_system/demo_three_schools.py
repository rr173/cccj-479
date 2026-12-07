#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""三校联合考试样例:编目+阅卷两个独立服务,真实 HTTP 全流程演示。

覆盖:相等扫描同实体、监考更正、封条无解隔离、回执延迟重试、双侧重启、
发卷重试同一指派、取消指派保留已阅、补证归并+人工复核、缺项待评、匿名视图。
全部调用记录到 replay_log.jsonl,可用 replay_client.py 对全新实例重放。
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
CAT_PORT = int(os.environ.get('CATALOG_PORT', '8001'))
GRD_PORT = int(os.environ.get('GRADING_PORT', '8002'))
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
    port = CAT_PORT if svc == 'catalog' else GRD_PORT
    st, resp = raw(port, method, path, body)
    LOG.append({'service': svc, 'method': method, 'path': path, 'body': body,
                'status': st, 'response': resp})
    return st, resp


def sleep(s):
    LOG.append({'sleep': s})
    time.sleep(s)


def step(msg):
    print('\n=== %s ===' % msg)


def wait_for(fn, desc, timeout=20):
    t0 = time.time()
    while time.time() - t0 < timeout:
        try:
            if fn():
                return
        except Exception:
            pass  # 服务尚未就绪(连接拒绝等),继续等
        time.sleep(0.3)
    raise AssertionError('timeout: ' + desc)


def start_services():
    cat_log = open(os.path.join(STATE, 'catalog.log'), 'a')
    grd_log = open(os.path.join(STATE, 'grading.log'), 'a')
    env = dict(os.environ, CATALOG_DB=os.path.join(STATE, 'catalog.db'),
               CATALOG_PORT=str(CAT_PORT), GRADING_URL='http://127.0.0.1:%d' % GRD_PORT)
    p1 = subprocess.Popen([sys.executable, os.path.join(BASE, 'catalog_service.py')],
                          env=env, stdout=cat_log, stderr=cat_log)
    env2 = dict(os.environ, GRADING_DB=os.path.join(STATE, 'grading.db'),
                GRADING_PORT=str(GRD_PORT))
    p2 = subprocess.Popen([sys.executable, os.path.join(BASE, 'grading_service.py')],
                          env=env2, stdout=grd_log, stderr=grd_log)
    for port in (CAT_PORT, GRD_PORT):
        wait_for(lambda p=port: raw(p, 'GET', '/health', None)[0] == 200, 'health %d' % port)
    return p1, p2


def stop_services(procs):
    for p in procs:
        p.terminate()
    for p in procs:
        p.wait()


def catalog_status():
    return call('catalog', 'GET', '/status')[1]


def find_issue(issues, qg_id, sheet_entity):
    for i in issues:
        if i['qg_id'] == qg_id and sheet_entity in i['sheet_entities'] and i['status'] == 'active':
            return i['temp_code']
    raise AssertionError('issue not found: %s / %s' % (qg_id, sheet_entity))


def flush_and_wait():
    call('catalog', 'POST', '/flush')
    wait_for(lambda: all(x['acked'] for x in call('catalog', 'GET', '/receipts')[1]['outbox']),
             'outbox all acked')


def run():
    step('1. 注册印版题组(数学)与三校教师')
    st, _ = call('catalog', 'POST', '/templates', {
        'template_id': 'T-MATH', 'name': '数学',
        'slots': [[1, 'front'], [1, 'back'], [2, 'front'], [2, 'back']],
        'question_groups': [
            {'qg_id': 'QG1', 'name': '选择题', 'pages': [[1, 'front']]},
            {'qg_id': 'QG2', 'name': '填空题', 'pages': [[1, 'back']]},
            {'qg_id': 'QG3', 'name': '解答题', 'pages': [[2, 'front'], [2, 'back']]}]})
    assert st == 200
    for tid, nm, sc in [('tA1', '王老师', '一中'), ('tB1', '李老师', '二中'),
                        ('tC1', '赵老师', '三中'), ('tC2', '钱老师', '三中')]:
        st, _ = call('grading', 'POST', '/teachers',
                     {'teacher_id': tid, 'name': nm, 'school': sc})
        assert st == 200
    print('印版 T-MATH:4 个槽位,3 个题组;教师:一中 tA1,二中 tB1,三中 tC1/tC2')

    step('2. 封条组 SG1 接收扫描(含一份相等扫描)')
    call('catalog', 'POST', '/seal_groups',
         {'seal_group_id': 'SG1', 'template_id': 'T-MATH', 'sheet_count': 2})
    ent = {}
    scans = [  # (scan, seal, side, 页序候选, 考生学校)
        ('s1', 'A1', 'front', [1], '一中'), ('s2', 'A1', 'back', [1, 2], '一中'),
        ('s3', 'A2', 'front', [2], '一中'), ('s4', 'A2', 'back', [1, 2], '一中'),
        ('s5', 'B1', 'front', [1], '二中'), ('s6', 'B1', 'back', [1], '二中'),
        ('s7', 'B1', 'front', [2], '二中'), ('s8', 'B1', 'back', [2], '二中')]
    for sid, seal, side, cand, school in scans:
        st, r = call('catalog', 'POST', '/scans', {'scan_id': sid, 'seal_group_id': 'SG1',
                                                  'seal_id': seal, 'side': side,
                                                  'page_candidates': cand, 'school': school})
        assert st == 200 and r['entity_created']
        ent[sid] = r['entity_id']
    st, r = call('catalog', 'POST', '/scans', {'scan_id': 's9', 'equal_to': 's3'})
    assert st == 200 and not r['entity_created'] and r['entity_id'] == ent['s3']
    n_ent = len(catalog_status()['entities'])
    assert n_ent == 8, n_ent
    print('9 份扫描 → 8 个实体(s9 与 s3 为相等扫描,同一实体只用一次)')

    step('3. 推断 SG1 并发卷(仅全部合法归卷一致的题组可发)')
    st, r = call('catalog', 'POST', '/infer', {'seal_group_id': 'SG1'})
    assert st == 200 and r['solutions'] == 2, r
    assert len(r['issued_now']) == 4, r
    print('合法归卷 2 种(一中答卷背面两页可互换);发卷 4 个临时码:',
          '一中 QG1 + 二中 QG1/QG2/QG3;一中 QG2/QG3 因页序不定暂不发')
    flush_and_wait()
    issues = catalog_status()['issues']
    t1q1 = find_issue(issues, 'QG1', ent['s1'])
    t2q1 = find_issue(issues, 'QG1', ent['s5'])
    t2q2 = find_issue(issues, 'QG2', ent['s5'])
    t2q3 = find_issue(issues, 'QG3', ent['s5'])
    st, gs = call('grading', 'GET', '/admin/state')
    assert len(gs['temp_codes']) == 4

    step('4. 指派约束:同校回避 + 两师不同校')
    st, r = call('grading', 'POST', '/assign', {'temp_code': t2q2, 'teacher_ids': ['tB1', 'tC1']})
    assert st == 403, r  # tB1 与考生同校(二中)
    st, r = call('grading', 'POST', '/assign', {'temp_code': t2q2, 'teacher_ids': ['tC1', 'tC2']})
    assert st == 403, r  # 两师同校
    for temp in (t2q1, t2q2, t2q3):
        st, r = call('grading', 'POST', '/assign',
                     {'temp_code': temp, 'teacher_ids': ['tA1', 'tC1']})
        assert st == 200 and not r['reused']
    st, r = call('grading', 'POST', '/assign', {'temp_code': t1q1, 'teacher_ids': ['tB1', 'tC1']})
    assert st == 200
    print('违规指派被拒(403);合法指派建立')

    step('5. 匿名视图:阅卷接口不含扫描号/候选/学校')
    st, r = call('grading', 'GET', '/teacher/tB1/tasks')
    assert st == 200 and len(r['tasks']) == 1
    txt = json.dumps(r, ensure_ascii=False)
    for bad in ('一中', '二中', '三中', 'school', 'scan', ent['s1'], 'candidate'):
        assert bad not in txt, bad
    assert r['tasks'][0]['proxy_tokens'][0].startswith('pxy-')
    print('任务视图仅含临时码、题组名、图像代理标记:', r['tasks'][0]['temp_code'])

    step('6. 开卷评分(未开卷不得评分;无指派不得开卷)')
    st, r = call('grading', 'POST', '/score', {'teacher_id': 'tA1', 'temp_code': t2q1, 'value': 85})
    assert st == 403
    st, r = call('grading', 'POST', '/open', {'teacher_id': 'tC2', 'temp_code': t1q1})
    assert st == 403
    for tid, temp, v in [('tA1', t2q1, 85), ('tC1', t2q1, 90),
                         ('tB1', t1q1, 92), ('tC1', t1q1, 88)]:
        st, _ = call('grading', 'POST', '/open', {'teacher_id': tid, 'temp_code': temp})
        assert st == 200
        st, r = call('grading', 'POST', '/score',
                     {'teacher_id': tid, 'temp_code': temp, 'value': v})
        assert st == 200 and r['state'] == 'valid'
    st, r = call('grading', 'GET', '/results')
    done = [q for s in r['sheets'] for q in s['question_groups'] if q['status'] == 'done']
    assert len(done) == 2
    print('二中 QG1=87.5,一中 QG1=90.0 已出分')

    step('7. 回执延迟:更正触发新发卷,事件重试但不重复生效')
    call('grading', 'POST', '/admin/set_delay', {'ms': 4000})
    st, r = call('catalog', 'POST', '/corrections',
                 {'entity_id': ent['s2'], 'page_candidates': [1]})
    assert st == 200 and len(r['inference'][0]['issued_now']) == 2, r
    print('监考更正 s2 页序候选为 [1] → 一中 QG2/QG3 可发,事件进入 outbox')
    sleep(3.5)
    st, r = call('catalog', 'GET', '/receipts')
    pending = [x for x in r['outbox'] if not x['acked']]
    assert pending and any(x['attempts'] >= 1 for x in pending), r
    print('回执延迟中:%d 个事件未确认,已重试(attempts≥1)' % len(pending))
    call('grading', 'POST', '/admin/set_delay', {'ms': 0})
    flush_and_wait()
    st, gs = call('grading', 'GET', '/admin/state')
    n_events = len(call('catalog', 'GET', '/receipts')[1]['outbox'])
    assert gs['inbox_count'] == n_events, (gs['inbox_count'], n_events)
    assert len(gs['temp_codes']) == 6  # 重试未造成重复发卷
    print('延迟解除后全部确认;阅卷侧按事件号幂等,无重复入账')

    step('8. 取消指派保留已阅;重试发卷只能取同一指派')
    key1q1 = [i for i in catalog_status()['issues'] if i['temp_code'] == t1q1][0]['eqg_hash']
    st, _ = call('grading', 'POST', '/assignments/cancel',
                 {'temp_code': t1q1, 'teacher_id': 'tC1'})
    assert st == 200
    st, r = call('grading', 'GET', '/read_facts')
    assert any(x['entity_qg_key'] == key1q1 and x['teacher_id'] == 'tC1'
               for x in r['read_facts'])
    st, r = call('grading', 'POST', '/assign', {'temp_code': t1q1, 'teacher_ids': ['tB1', 'tC1']})
    assert st == 200 and r['reused'] and len(r['assignments']) == 2
    st, _ = call('catalog', 'POST', '/reissue', {'temp_code': t2q1})
    assert st == 200
    flush_and_wait()
    st, r = call('grading', 'POST', '/assign', {'temp_code': t2q1, 'teacher_ids': ['tA1', 'tC1']})
    assert st == 200 and r['reused']
    print('tC1 已阅事实保留;重试发卷/重复指派均返回原指派')

    step('9. 封条组 SG3 无解:隔离相关封条,其余照常')
    call('catalog', 'POST', '/seal_groups',
         {'seal_group_id': 'SG3', 'template_id': 'T-MATH', 'sheet_count': 1})
    st, r = call('catalog', 'POST', '/scans', {'scan_id': 's30', 'seal_group_id': 'SG3',
                                              'seal_id': 'X1', 'side': 'front',
                                              'page_candidates': [1], 'school': '三中'})
    e30 = r['entity_id']
    st, r = call('catalog', 'POST', '/scans', {'scan_id': 's31', 'seal_group_id': 'SG3',
                                              'seal_id': 'X2', 'side': 'front',
                                              'page_candidates': [1], 'school': '三中'})
    e31 = r['entity_id']
    st, r = call('catalog', 'POST', '/infer', {'seal_group_id': 'SG3'})
    assert st == 200 and r['quarantined_seals'] == ['X2'], r
    assert len(r['issued_now']) == 1
    e31q = [e for e in catalog_status()['entities'] if e['entity_id'] == e31][0]['quarantined']
    assert e31q == 1
    print('两封条争同一页 → 封条 X2 被隔离,X1 的 QG1 照常发出')
    st, r = call('catalog', 'POST', '/corrections',
                 {'entity_id': e31, 'page_candidates': [2], 'unquarantine': True})
    assert st == 200 and not r['inference'][0]['quarantined_seals']
    print('监考更正 s31 页序为 [2] 并解除隔离,SG3 恢复工作')

    step('10. 双侧重启:匿名状态与实际已读记录保持')
    st, before = call('grading', 'GET', '/admin/state')
    n_rf, n_sc = len(before['read_facts']), len(before['scores'])
    stop_services(PROCS)
    PROCS[:] = start_services()
    st, after = call('grading', 'GET', '/admin/state')
    assert len(after['read_facts']) == n_rf and len(after['scores']) == n_sc
    st, r = call('catalog', 'GET', '/receipts')
    assert all(x['acked'] for x in r['outbox'])
    print('重启后:已阅事实 %d 条、分数 %d 条、outbox 回执全部保持' % (n_rf, n_sc))

    step('11. 补证归并:两临时号实为同一份作答')
    call('catalog', 'POST', '/seal_groups',
         {'seal_group_id': 'SG2', 'template_id': 'T-MATH', 'sheet_count': 1})
    st, r = call('catalog', 'POST', '/scans', {'scan_id': 's20', 'seal_group_id': 'SG2',
                                              'seal_id': 'C1', 'side': 'front',
                                              'page_candidates': [1], 'school': '一中'})
    e20 = r['entity_id']
    st, r = call('catalog', 'POST', '/infer', {'seal_group_id': 'SG2'})
    t_y = r['issued_now'][0]
    flush_and_wait()
    call('grading', 'POST', '/assign', {'temp_code': t_y, 'teacher_ids': ['tB1', 'tC2']})
    call('grading', 'POST', '/open', {'teacher_id': 'tB1', 'temp_code': t_y})
    st, r = call('grading', 'POST', '/score', {'teacher_id': 'tB1', 'temp_code': t_y, 'value': 80})
    assert r['state'] == 'valid'
    print('SG2 误订一页(实为一中 s1 同页)已发卷 %s,tB1 评 80' % t_y)
    st, r = call('catalog', 'POST', '/entity_merge',
                 {'keep_entity_id': ent['s1'], 'dup_entity_id': e20})
    assert st == 200 and r['merged'] and r['merged'][0]['into'] == t1q1, r
    flush_and_wait()
    st, gs = call('grading', 'GET', '/admin/state')
    tb1 = [s for s in gs['scores'] if s['teacher_id'] == 'tB1'
           and s['entity_qg_key'] == key1q1 and s['state'] == 'needs_review']
    assert len(tb1) == 2, tb1
    rf = [x for x in gs['read_facts'] if x['entity_qg_key'] == key1q1
          and x['teacher_id'] == 'tB1'][0]
    assert rf['opens'] == 2  # 两次打开归并到同一实体题组
    st, r = call('grading', 'GET', '/results')
    q1 = [q for s in r['sheets'] for q in s['question_groups']
          if q['eqg_key'] == key1q1][0]
    assert q1['status'] == 'pending' and len(q1['valid_scores']) == 1
    print('归并后 tB1 的两份分(92/80)转待复核,已阅事实按实体题组归并(opens=2);'
          '该题组暂缺一份有效分 → 待评')

    step('12. 人工复核:定为一份,永不计作两份')
    keep_id = [s['score_id'] for s in tb1 if s['value'] == 92][0]
    st, r = call('grading', 'POST', '/review', {'eqg_key': key1q1, 'teacher_id': 'tB1',
                                                'keep_score_id': keep_id,
                                                'decided_by': '教研员周老师'})
    assert st == 200
    st, r = call('grading', 'GET', '/results')
    q1 = [q for s in r['sheets'] for q in s['question_groups']
          if q['eqg_key'] == key1q1][0]
    assert q1['status'] == 'done' and q1['average'] == 90.0, q1
    assert sorted(x['value'] for x in q1['valid_scores']) == [88, 92]
    print('复核保留 92、作废 80;一中 QG1 = (92+88)/2 = 90.0')

    step('13. 补齐各题组评分并汇总(缺项待评)')
    issues = catalog_status()['issues']
    t1q2 = find_issue(issues, 'QG2', ent['s1'])
    t1q3 = find_issue(issues, 'QG3', ent['s1'])
    for temp in (t1q2, t1q3):
        st, r = call('grading', 'POST', '/assign',
                     {'temp_code': temp, 'teacher_ids': ['tB1', 'tC1']})
        assert st == 200
    for tid, temp, v in [('tB1', t1q2, 85), ('tC1', t1q2, 87),
                         ('tB1', t1q3, 90), ('tC1', t1q3, 92),
                         ('tA1', t2q2, 78), ('tC1', t2q2, 82),
                         ('tA1', t2q3, 88), ('tC1', t2q3, 94)]:
        call('grading', 'POST', '/open', {'teacher_id': tid, 'temp_code': temp})
        st, r = call('grading', 'POST', '/score',
                     {'teacher_id': tid, 'temp_code': temp, 'value': v})
        assert st == 200
    st, r = call('grading', 'GET', '/results')
    sheets = r['sheets']
    s1 = [s for s in sheets if any(q['qg_id'] == 'QG1' and q['average'] == 90.0
                                   for q in s['question_groups'])][0]
    s2 = [s for s in sheets if any(q['qg_id'] == 'QG1' and q['average'] == 87.5
                                   for q in s['question_groups'])][0]
    s3 = [s for s in sheets if len(s['question_groups']) == 1][0]
    assert s1['status'] == 'done' and s1['total'] == 267.0, s1
    assert s2['status'] == 'done' and s2['total'] == 258.5, s2
    assert s3['status'] == 'pending' and s3['total'] is None
    print('一中答卷合计 267.0(90+86+91);二中答卷合计 258.5(87.5+80+91);'
          'SG3 答卷题组未评 → 待评')
    print('\n全部断言通过。')


PROCS = []


def main():
    shutil.rmtree(STATE, ignore_errors=True)
    os.makedirs(STATE)
    PROCS[:] = start_services()
    try:
        run()
    finally:
        with open(os.path.join(BASE, 'replay_log.jsonl'), 'w') as f:
            for e in LOG:
                f.write(json.dumps(e, ensure_ascii=False) + '\n')
        stop_services(PROCS)
        print('调用日志已写入 replay_log.jsonl(可用 replay_client.py 重放)')


if __name__ == '__main__':
    main()
