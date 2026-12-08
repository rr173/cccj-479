#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""联考检录 + 机房停用改签:跨考点可运行样例(真实多进程、真实 HTTP、各自 SQLite)。

拓扑:教务(8031) + 考点 S1(8041)/S2(8042),另选空闲端口避免与既有服务冲突。
时间轴为开批当日分钟数,跨考点最短转场 30 分钟。

阶段:
  1. 开批:2 考点 2 机房、2 科目、6 名考生各两门科目、12 条预约、8 个场次
     (获准考点支持多站点,决定可跨点改签的范围);
  2. 初始下发到两站;两站可检录名单/教务快照一致;
  3. S1 正常检录 c1 的 SUBJ1;同请求号重放/同预约号重复检录返回同一凭据;
  4. S1 断网:本地凭已下发预约为 c2 的 SUBJ1 完成离线检录(回执本地排队);
  5. 断网期教务停用 S1 的 R-A1(09:30-10:30):重叠场次 SE-A1 停用,
     整站不可达 → 受影响预约全部"待核实",已检录的 c1 直接保留;
  6. S1 恢复:离线回执补推、待核实原子收回续办(c2 已检录保留,其余收回),
     在容量/条件/转场约束下全局最优改签并下发,新预约受理后考生才见"已改签";
  7. 在线停用 S2 的 R-B1:可达,同步原子收回 + 最优改签(验证字典序与多获准站点);
  8. 旧预约号不可复活;成功检录不被改签覆盖;
  9. 重启教务与 S2(新进程、原库),状态保持,凭最终新预约检录照常;
 10. 教务查改签进度、考生查当前安排、考点查可检录名单与已检录,全量断言。

运行:python3 demo_exam_reassign.py
"""
import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request

BASE = os.path.dirname(os.path.abspath(__file__))


def free_port(preferred):
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        if preferred == 0:
            s.bind(('127.0.0.1', 0))  # 由系统分配,返回实际端口
            return s.getsockname()[1]
        try:
            s.bind(('127.0.0.1', preferred))
            return preferred
        except OSError:
            s.bind(('127.0.0.1', 0))
            return s.getsockname()[1]


ADM_PORT = free_port(8031)
S1_PORT = free_port(8041)
S2_PORT = free_port(8042)
S1_OFFLINE_PORT = free_port(0)  # 断网期 S1 在本地监听的另一端口(教务登记的原端口不可达)
PORTS = {'admin': ADM_PORT, 'S1': S1_PORT, 'S2': S2_PORT}
DEAD_PORT = free_port(0)  # 取一个空闲端口且不监听,用于模拟"对端不可达"
STATE = tempfile.mkdtemp(prefix='exam_demo_')

PROCS = {}
REQ_SEQ = [0]


def rid(prefix):
    REQ_SEQ[0] += 1
    return '%s-%03d' % (prefix, REQ_SEQ[0])


def call(svc, method, path, body=None, timeout=20):
    return call_port(PORTS[svc], method, path, body, timeout)


def call_port(port, method, path, body=None, timeout=20):
    data = json.dumps(body, ensure_ascii=False).encode() if body is not None else None
    req = urllib.request.Request('http://127.0.0.1:%d%s' % (port, path), data=data,
                                 method=method, headers={'Content-Type': 'application/json'})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, json.loads(resp.read())
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read())
    except Exception as e:  # 连接被拒(模拟断网/停机)
        return None, {'error': '%s: %s' % (type(e).__name__, e)}


def step(msg):
    print('\n=== %s ===' % msg)


def wait_for(fn, desc, timeout=20):
    t0 = time.time()
    while time.time() - t0 < timeout:
        try:
            if fn():
                return
        except Exception:
            pass
        time.sleep(0.25)
    raise AssertionError('timeout: ' + desc)


def start(svc):
    env = dict(os.environ)
    out = open(os.path.join(STATE, svc + '.log'), 'a')
    if svc == 'admin':
        env.update(EXAM_ADMIN_DB=os.path.join(STATE, 'admin.db'),
                   EXAM_ADMIN_PORT=str(ADM_PORT))
        cmd = [sys.executable, os.path.join(BASE, 'admin_service.py')]
    else:
        d = os.path.join(STATE, svc)
        os.makedirs(d, exist_ok=True)
        env.update(EXAM_STATION_DB=os.path.join(d, 'station.db'),
                   EXAM_STATION_ID=svc, EXAM_STATION_PORT=str(PORTS[svc]),
                   EXAM_ADMIN_URL='http://127.0.0.1:%d' % ADM_PORT)
        cmd = [sys.executable, os.path.join(BASE, 'station_service.py')]
    PROCS[svc] = subprocess.Popen(cmd, env=env, stdout=out, stderr=out)


def stop(svc):
    p = PROCS.pop(svc, None)
    if not p:
        return
    p.terminate()
    p.wait(timeout=10)
    port = PORTS.get(svc)
    # 等待监听 socket 真正释放,避免随后同库重启时绑定失败
    if port:
        deadline = time.time() + 10
        while time.time() < deadline:
            if call_port(port, 'GET', '/health', timeout=1)[0] is None:
                return
            time.sleep(0.1)


def stop_all():
    for svc in list(PROCS):
        stop(svc)


def wait_up(svc):
    wait_for(lambda: call(svc, 'GET', '/health')[0] == 200, svc + ' up')


def wait_up_port(svc, port):
    t0 = time.time()
    while time.time() - t0 < 20:
        if call_port(port, 'GET', '/health', timeout=2)[0] == 200:
            return
        p = PROCS.get(svc)
        if p is not None and p.poll() is not None:  # 进程已退出
            with open(os.path.join(STATE, svc + '.log')) as f:
                raise AssertionError(
                    '%s exited early rc=%s, log:\n%s' % (svc, p.returncode, f.read()))
        time.sleep(0.25)
    raise AssertionError('timeout waiting %s on port %s' % (svc, port))


def start_station(svc, port=None, admin_url=None):
    """以指定端口/教务地址启动考点;admin_url 指向死端口即模拟与教务断网(本地仍可服务)。"""
    d = os.path.join(STATE, svc)
    os.makedirs(d, exist_ok=True)
    logf = open(os.path.join(STATE, svc + '.log'), 'a')
    env = dict(os.environ, EXAM_STATION_DB=os.path.join(d, 'station.db'),
               EXAM_STATION_ID=svc, EXAM_STATION_PORT=str(port or PORTS[svc]),
               EXAM_ADMIN_URL=admin_url or 'http://127.0.0.1:%d' % ADM_PORT)
    PROCS[svc] = subprocess.Popen(
        [sys.executable, os.path.join(BASE, 'station_service.py')],
        env=env, stdout=logf, stderr=logf)


# ---------------------------------------------------------------- 开批数据

def batch_payload():
    sites = [{'site_id': 'S1', 'name': '第一考点', 'url': 'http://127.0.0.1:%d' % S1_PORT},
             {'site_id': 'S2', 'name': '第二考点', 'url': 'http://127.0.0.1:%d' % S2_PORT}]
    rooms = [{'room_id': 'R-A1', 'site_id': 'S1', 'name': '甲机房'},
             {'room_id': 'R-B1', 'site_id': 'S2', 'name': '乙机房'}]
    subjects = [{'subject_id': 'SUBJ1', 'subject_no': '01', 'name': '科目一'},
                {'subject_id': 'SUBJ2', 'subject_no': '02', 'name': '科目二'}]
    candidates = [{'candidate_no': 'c%d' % i, 'name': '考生%d' % i} for i in range(1, 7)]

    def sess(sid, subj, site, room, start, end, cap, conds):
        return {'session_id': sid, 'subject_id': subj, 'site_id': site, 'room_id': room,
                'start': start, 'end': end, 'capacity': cap, 'provided_conditions': conds}

    sessions = [
        sess('SE-A1', 'SUBJ1', 'S1', 'R-A1', '09:00', '10:30', 5, ['wheelchair']),
        sess('SE-A2', 'SUBJ2', 'S1', 'R-A1', '10:30', '12:00', 4, ['wheelchair']),
        sess('SE-A3', 'SUBJ1', 'S1', 'R-A1', '14:00', '15:30', 2, ['wheelchair']),
        sess('SE-B1', 'SUBJ1', 'S2', 'R-B1', '09:00', '10:30', 1, []),
        sess('SE-B2', 'SUBJ2', 'S2', 'R-B1', '11:00', '12:30', 3, []),
        sess('SE-B3', 'SUBJ1', 'S2', 'R-B1', '13:00', '14:30', 3, []),
        sess('SE-B4', 'SUBJ2', 'S2', 'R-B1', '14:30', '16:00', 2, ['wheelchair']),
        sess('SE-B5', 'SUBJ2', 'S2', 'R-B1', '16:30', '18:00', 3, []),
    ]

    def appt(no, cand, subj, allowed, sid, reqs):
        # allowed:该预约获准的考点列表(实际场次所在考点必须在其中)
        return {'appt_no': no, 'candidate_no': cand, 'subject_id': subj,
                'allowed_sites': list(allowed), 'session_id': sid,
                'required_conditions': reqs}

    # c1..c6 各两门;c6 需要无障碍条件。
    # c1..c3 获准 S1+S2(可跨点改签);c4 仅 S2;c5 获准两站且 SUBJ2 已在 S2;c6 需无障碍。
    BOTH, ONLY_S1, ONLY_S2 = ['S1', 'S2'], ['S1'], ['S2']
    appointments = [
        appt('AP-c1-1', 'c1', 'SUBJ1', BOTH, 'SE-A1', []),
        appt('AP-c1-2', 'c1', 'SUBJ2', BOTH, 'SE-A2', []),
        appt('AP-c2-1', 'c2', 'SUBJ1', BOTH, 'SE-A1', []),
        appt('AP-c2-2', 'c2', 'SUBJ2', BOTH, 'SE-A2', []),
        appt('AP-c3-1', 'c3', 'SUBJ1', BOTH, 'SE-A1', []),
        appt('AP-c3-2', 'c3', 'SUBJ2', BOTH, 'SE-A2', []),
        appt('AP-c4-1', 'c4', 'SUBJ1', ONLY_S2, 'SE-B1', []),
        appt('AP-c4-2', 'c4', 'SUBJ2', ONLY_S2, 'SE-B2', []),
        appt('AP-c5-1', 'c5', 'SUBJ1', BOTH, 'SE-A1', []),
        appt('AP-c5-2', 'c5', 'SUBJ2', BOTH, 'SE-B2', []),
        appt('AP-c6-1', 'c6', 'SUBJ1', BOTH, 'SE-A1', ['wheelchair']),
        appt('AP-c6-2', 'c6', 'SUBJ2', BOTH, 'SE-A2', ['wheelchair']),
    ]
    return {'request_id': rid('open'), 'batch_id': 'B1',
            'min_transfer_minutes': 30, 'sites': sites, 'rooms': rooms,
            'subjects': subjects, 'candidates': candidates,
            'sessions': sessions, 'appointments': appointments}


def main():
    try:
        start('admin')
        start('S1')
        start('S2')
        for svc in ('admin', 'S1', 'S2'):
            wait_up(svc)
        print('state dir: %s | ports admin=%d S1=%d S2=%d'
              % (STATE, ADM_PORT, S1_PORT, S2_PORT))

        # ---- 1. 开批
        step('1. 教务开批(预约 + 可改签场次,最短转场 30 分钟)')
        payload = batch_payload()
        st, resp = call('admin', 'POST', '/batches', payload)
        assert st == 200 and resp['appointments'] == 12 and resp['sessions'] == 8, resp
        # 同请求号重送 → 原结果,不重复写入
        st2, resp2 = call('admin', 'POST', '/batches', payload)
        assert st2 == 200 and resp2 == resp, (st2, resp2)
        # 同 batch_id 另一请求 → 409
        conflict = dict(payload, request_id=rid('open-x'))
        st3, _ = call('admin', 'POST', '/batches', conflict)
        assert st3 == 409, st3
        print('开批完成:12 预约 / 8 场次;重放幂等、重复开批 409 均符合预期')

        # ---- 2. 初始下发
        step('2. 预约按考点下发,两站名单与教务快照一致')
        wait_for(lambda: call('S1', 'GET', '/roster')[1].get('count') == 9
                 and call('S2', 'GET', '/roster')[1].get('count') == 3, 'initial dispatch')
        _, s1 = call('S1', 'GET', '/roster')
        _, s2 = call('S2', 'GET', '/roster')
        assert s1['count'] == 9 and s2['count'] == 3
        _, snap1 = call('admin', 'POST', '/sync/S1')
        assert len(snap1['appointments']) == 9 and snap1['pending_events'] == [], snap1
        print('S1 可检录 9 条、S2 可检录 3 条;教务 outbox 已全部确认')

        # ---- 3. 正常检录 + 幂等 + 防重复入场
        step('3. S1 检录 c1/SUBJ1;重放与重复提交返回同一凭据')
        r1 = rid('ci')
        st, ci = call('S1', 'POST', '/checkins',
                      {'request_id': r1, 'appt_no': 'AP-c1-1'})
        assert st == 200 and ci['credential_id'], ci
        crd = ci['credential_id']
        # 回执丢失:同 request_id 重放 → 取回原办理结果(原响应)
        st, ci_replay = call('S1', 'POST', '/checkins',
                             {'request_id': r1, 'appt_no': 'AP-c1-1'})
        assert st == 200 and ci_replay['credential_id'] == crd
        # 换 request_id 重复检录同一预约 → 命中重复检录路径,显式 idempotent + 同一凭据
        st, ci_again = call('S1', 'POST', '/checkins',
                            {'request_id': rid('ci'), 'appt_no': 'AP-c1-1'})
        assert st == 200 and ci_again['credential_id'] == crd and ci_again['idempotent']
        # 再换请求号仍返回同一凭据,不会产生第二次实际检录
        st, deny = call('S1', 'POST', '/checkins',
                        {'request_id': rid('ci'), 'appt_no': 'AP-c1-1'})
        assert deny['credential_id'] == crd and deny['idempotent']
        wait_for(lambda: call('admin', 'GET', '/candidates/c1')[1]['appointments'][0]
                 ['display_status'] == '已检录', 'admin ingests checkin')
        _, cand1 = call('admin', 'GET', '/candidates/c1')
        assert any(a['display_status'] == '已检录' and a['appt_no'] == 'AP-c1-1'
                   for a in cand1['appointments'])
        print('凭据 %s 稳定返回;教务侧已入账,c1/SUBJ1 显示已检录' % crd)

        # ---- 4. S1 断网 + 离线检录
        step('4. S1 与教务断网:本地凭已下发且有效的预约为 c2/SUBJ1 离线检录')
        stop('S1')
        # 断网态:同一本地库、改在本地另一个端口服务,且教务地址指向死端口(双向不可达)。
        # 教务登记的 S1 原端口已无人监听,后续原子收回必然失败 → 待核实。
        start_station('S1', port=S1_OFFLINE_PORT,
                      admin_url='http://127.0.0.1:%d' % DEAD_PORT)
        wait_up_port('S1', S1_OFFLINE_PORT)
        # 教务登记的原端口确实不可达
        assert call_port(S1_PORT, 'GET', '/health')[0] is None
        st, offline_sync = call_port(S1_OFFLINE_PORT, 'POST', '/sync', {})
        assert offline_sync.get('offline') is True, offline_sync
        st, offline_ci = call_port(S1_OFFLINE_PORT, 'POST', '/checkins',
                                   {'request_id': rid('offline'), 'appt_no': 'AP-c2-1'})
        assert st == 200 and offline_ci['credential_id'], offline_ci
        # 教务此刻还不知道这笔检录(回执在 S1 本地持久排队)
        _, cand2_before = call('admin', 'GET', '/candidates/c2')
        assert all(a['appt_no'] != 'AP-c2-1' or a['display_status'] != '已检录'
                   for a in cand2_before['appointments'])
        print('离线检录成功(本地持久),回执排队未达教务;教务到 S1 原端口不可达')

        # ---- 5. 断网期停用 R-A1:整站不可达,受影响预约全部待核实
        step('5. 断网期教务停用 S1/R-A1(09:30-10:30):收回全部不可达 → 待核实')
        deact = {'request_id': rid('deact'), 'batch_id': 'B1', 'room_id': 'R-A1',
                 'window_start': '09:30', 'window_end': '10:30', 'reason': '机房改造'}
        st, dr = call('admin', 'POST', '/deactivations', deact)
        assert st == 200, dr
        assert dr['disabled_sessions'] == ['SE-A1'], dr  # 仅实际重叠场次停用
        # c1 已检录直接保留;c2/c3/c5/c6 的 SUBJ1 因 S1 不可达全部待核实,暂不改签
        assert set(dr['pending_verification']) == {'AP-c2-1', 'AP-c3-1',
                                                   'AP-c5-1', 'AP-c6-1'}, dr
        assert dr['checked_in_kept'] == ['AP-c1-1'], dr
        assert dr['reclaimed_now'] == [] and dr['reassigned'] == 0, dr
        for no in dr['pending_verification']:
            _, cv = call('admin', 'GET', '/candidates/' + no.split('-')[1])
            assert any(a['appt_no'] == no and a['display_status'] == '待核实'
                       for a in cv['appointments']), no
        print('停用 %s;待核实 %s;已检录保留 %s(暂无改签,等待恢复续办)'
              % (dr['disabled_sessions'], dr['pending_verification'],
                 dr['checked_in_kept']))
        # 同号重送:取回原办理结果(S1 仍不可达,结果不变,不重复办理)
        st, dr_replay = call('admin', 'POST', '/deactivations', deact)
        assert st == 200 and dr_replay['disabled_sessions'] == dr['disabled_sessions']

        # ---- 6. S1 恢复:离线回执补推 + 待核实续办收敛 + 全局最优改签下发
        step('6. S1 恢复联通:离线检录补推、待核实续办、最优改签并下发受理')
        stop('S1')  # 关闭断网态进程
        start_station('S1')  # 以真实教务地址、原端口重启,沿用同一本地库
        wait_up('S1')
        # S1 收到停用墓碑
        wait_for(lambda: next(x for x in call('S1', 'GET', '/sessions')[1]['sessions']
                              if x['session_id'] == 'SE-A1')['status'] == 'disabled',
                 'S1 receives disable tombstone')
        st, synced = call('S1', 'POST', '/sync', {})  # 主动全量快照对账
        assert st == 200 and synced['source'] == 'admin', synced

        # c2 已离线检录 → 续办收回返回 409,检录保留、状态转已检录;
        # c3/c5/c6 未检录 → 原子收回成功,纳入全局待安排池跑最优改签
        def recovered():
            _, pr = call('admin', 'GET', '/batches/B1/progress')
            outs = pr['deactivations'][0]['outcomes']
            return outs.get('checked_in') == 2 and outs.get('reassigned') == 3
        wait_for(recovered, 'resume resolves pending and reassigns')
        # 停用场次不再接受新检录,但 c1/c2 的历史检录照常可查
        st, blocked = call('S1', 'POST', '/checkins',
                           {'request_id': rid('ci'), 'appt_no': 'AP-c3-1'})
        assert st == 409 and ('not active' in blocked['error']
                              or 'disabled' in blocked['error']), blocked
        _, checked_s1 = call('S1', 'GET', '/checkins')
        creds = {x['appt_no']: x['credential_id'] for x in checked_s1['checkins']}
        assert {'AP-c1-1', 'AP-c2-1'} <= set(creds), creds

        # 取最终改签明细:c3、c5 → SE-B3(S2,13:00),c6(无障碍)→ SE-A3(S1)
        _, dg = call('admin', 'GET', '/deactivations/' + deact['request_id'])
        new_by_old = {it['appt_no']: it for it in dg['items']
                      if it['outcome'] == 'reassigned'}
        # 最优解:SE-A3(S1,cap2)被 c3 与 c6 占满;c5 转 S2 的 SE-B3(与 c5 的 SUBJ2 同站)
        assert new_by_old['AP-c3-1']['new_session_id'] == 'SE-A3'
        assert new_by_old['AP-c5-1']['new_session_id'] == 'SE-B3'
        assert new_by_old['AP-c6-1']['new_session_id'] == 'SE-A3'
        assert {it['outcome'] for it in dg['items']} == {'reassigned', 'checked_in'}
        assert len(new_by_old) == 3  # 3 条全部排上,无待安排
        # 新预约到达目标考点受理后,考生才显示已改签(此前是"改签待下发")
        def issued(appt_no):
            cno = appt_no.split('-')[1]
            _, cv = call('admin', 'GET', '/candidates/' + cno)
            return any(a['appt_no'] == new_by_old[appt_no]['new_appt_no']
                       and a['display_status'] == '已安排' for a in cv['appointments'])
        for old_no in ('AP-c3-1', 'AP-c5-1', 'AP-c6-1'):
            wait_for(lambda n=old_no: issued(n), 'new appt delivered: ' + old_no)
        # 下发受理后:c3、c6 的新预约在 S1,c5 的新预约在 S2
        _, s1roster = call('S1', 'GET', '/roster')
        _, s2roster = call('S2', 'GET', '/roster')
        s1_appts = {x['appt_no'] for x in s1roster['roster']}
        s2_appts = {x['appt_no'] for x in s2roster['roster']}
        assert new_by_old['AP-c3-1']['new_appt_no'] in s1_appts
        assert new_by_old['AP-c6-1']['new_appt_no'] in s1_appts
        assert new_by_old['AP-c5-1']['new_appt_no'] in s2_appts
        print('c2 待核实→已检录(凭据保留);c3/c6→SE-A3(S1)、c5→SE-B3(S2) 已受理可检录')

        # 同停用申请续办取回原办理结果(请求号接口)
        st, rq0 = call('admin', 'GET', '/requests/' + deact['request_id'])
        assert st == 200 and rq0['response']['disabled_sessions'] == ['SE-A1']

        # ---- 7. 在线停用 R-B1:可达,同步原子收回 + 最优改签,确定产生 1 个待安排
        step('7. S2/R-B1 在线停用(12:30-17:30):同步收回,容量受限产生"待安排"')
        n5 = new_by_old['AP-c5-1']['new_appt_no']  # c5 现处 SE-B3(S2,13:00,未检录)
        # 受影响场次:SE-B3(13:00)、SE-B4(14:30)、SE-B5(16:30)均与窗口实际重叠
        deact2 = {'request_id': rid('deact2'), 'batch_id': 'B1', 'room_id': 'R-B1',
                  'window_start': '12:30', 'window_end': '17:30', 'reason': '断电检修'}
        st, dr2 = call('admin', 'POST', '/deactivations', deact2)
        assert st == 200, dr2
        assert set(dr2['disabled_sessions']) == {'SE-B3', 'SE-B4', 'SE-B5'}, dr2
        # c5 的新预约 n5 在线原子收回(SE-B4/B5 本无预约)
        assert dr2['reclaimed_now'] == [n5], dr2
        # c5(SUBJ1)可去的活跃场次只剩 SE-A3(S1,cap2),但已被 c3、c6 占满 → 待安排
        assert dr2['reassigned'] == 0 and dr2['unplaced'] == 1, dr2
        unplaced_item = next(it for it in dr2['items'] if it['outcome'] == 'unplaced')
        assert unplaced_item['appt_no'] == n5
        # 考生当前安排显示"待安排"(旧预约已收回、无新预约)
        _, c5arr = call('admin', 'GET', '/candidates/c5')
        assert any(a['appt_no'] == n5 and a['display_status'] == '待安排'
                   for a in c5arr['appointments'])
        # 旧号在 S2 被原子收回,不可复活
        wait_for(lambda: next(
            (x for x in call('S2', 'GET', '/appointments')[1]['appointments']
             if x['appt_no'] == n5), {}).get('status') == 'revoked', 'S2 revokes n5')
        # 同号重送取回原办理结果,不重复办理(待安排仍为 1)
        st, dr2_replay = call('admin', 'POST', '/deactivations', deact2)
        assert st == 200 and dr2_replay['unplaced'] == 1
        print('在线停用 %s;%s 收回后无容量可排 → 待安排(字典序里 None 排最后),旧号已收回'
              % (dr2['disabled_sessions'], n5))

        # ---- 8. 旧号不可复活 + 成功检录不被改签覆盖 + 待安排可见性
        step('8. 旧预约号不能复活;成功检录不被改签覆盖;待安排/当前安排查询')
        call('S1', 'POST', '/sync', {})
        _, s1appts = call('S1', 'GET', '/appointments')
        old3 = next(x for x in s1appts['appointments'] if x['appt_no'] == 'AP-c3-1')
        assert old3['status'] == 'revoked', old3
        _, c1final = call('admin', 'GET', '/candidates/c1')
        c1_subj1 = next(a for a in c1final['appointments'] if a['appt_no'] == 'AP-c1-1')
        assert c1_subj1['display_status'] == '已检录' and c1_subj1['replaced_by'] is None
        # c2 的离线检录同样未被覆盖
        _, c2final = call('admin', 'GET', '/candidates/c2')
        assert any(a['appt_no'] == 'AP-c2-1' and a['display_status'] == '已检录'
                   for a in c2final['appointments'])
        print('AP-c3-1 永久 revoked;c1/c2 成功检录均未被改签覆盖')

        # ---- 9. 重启服务,状态保持,其他机房照常检录
        step('9. 重启教务与 S2(新进程/原库):状态保持,凭新预约检录照常')
        stop('admin')
        stop('S2')
        start('admin')
        start('S2')
        wait_up('admin')
        wait_up('S2')
        _, prog = call('admin', 'GET', '/batches/B1/progress')
        assert len(prog['deactivations']) == 2, prog
        # c3 最终新预约在 S1 的 SE-A3(第一次改签生成,未受第二次停用影响),在 S1 完成检录
        final_n3 = new_by_old['AP-c3-1']['new_appt_no']
        st, new_ci = call('S1', 'POST', '/checkins',
                          {'request_id': rid('ci'), 'appt_no': final_n3})
        assert st == 200 and new_ci['credential_id'], new_ci
        # 换请求号重复检录 → 同一凭据,不产生第二次入场
        st, new_ci2 = call('S1', 'POST', '/checkins',
                           {'request_id': rid('ci'), 'appt_no': final_n3})
        assert st == 200 and new_ci2['idempotent']
        print('重启后两次停用记录均在;c3 凭最终新预约在 S1 检录,凭据 %s'
              % new_ci['credential_id'])

        # ---- 10. 全量查询与最终一致性断言
        step('10. 三类查询接口与最终一致性断言')
        st, prog = call('admin', 'GET', '/batches/B1/progress')
        assert st == 200
        # 第一次停用:2 检录保留、3 改签;第二次停用:1 待安排、0 改签
        o1 = prog['deactivations'][0]['outcomes']
        o2 = prog['deactivations'][1]['outcomes']
        assert o1.get('checked_in') == 2 and o1.get('reassigned') == 3, o1
        assert o2.get('unplaced') == 1 and o2.get('reassigned', 0) == 0, o2
        _, s1_checked = call('S1', 'GET', '/checkins')
        _, s2_checked = call('S2', 'GET', '/checkins')
        # S1 历史检录:c1、c2(停用场次 SE-A1 的检录仍可查)+ c3 最终检录
        assert {x['appt_no'] for x in s1_checked['checkins']} >= \
            {'AP-c1-1', 'AP-c2-1', final_n3}
        assert any(x['session_id'] == 'SE-A1' for x in s1_checked['checkins'])
        # 考生当前安排:每人每科恰有一条当前有效/已检录预约,无新旧并行
        for cno in ('c1', 'c2', 'c3', 'c4', 'c5', 'c6'):
            _, arr = call('admin', 'GET', '/candidates/' + cno)
            currents = arr['current_appt_nos']
            subjects = {next(a for a in arr['appointments'] if a['appt_no'] == n)
                        ['subject_id'] for n in currents}
            assert len(currents) == len(subjects), (cno, arr)
        # 全局:同一考生同一科目只有一条实际检录
        all_checkins = s1_checked['checkins'] + s2_checked['checkins']
        keys = [(x['candidate_no'], x['subject_id']) for x in all_checkins]
        assert len(keys) == len(set(keys)), keys
        # 考点可检录名单接口仍可用(停用场次的预约已不在其中)
        _, roster_s1 = call('S1', 'GET', '/roster')
        assert all(x['checkin_open'] for x in roster_s1['roster'])
        print('\n全部断言通过 ✅')
        print('  第一次停用(断网→恢复):检录保留 2,续办改签 3;第二次停用(在线):1 待安排')
        print('  全局实际检录键去重:%s' % sorted(set(keys)))
        print('  状态目录(可手动复查):%s' % STATE)
    finally:
        stop_all()


if __name__ == '__main__':
    main()
