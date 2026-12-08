#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""校际费用清算:三校端到端样例(真实多进程、真实 HTTP、各自 SQLite)。

拓扑:清算后端 clearing_service.py(默认 8050)+ 独立模拟银行 bank_service.py
(默认 8051),本样例在 tempfile 目录起全新空库,端口自动避让,跑完自动停进程,
状态目录会打印出来供手工复查。

三校 S1 第一中学 / S2 第二中学 / S3 第三中学,联考批次 B2026。

时间轴(每一步都有断言):
  1. 财务开批次并登记三所参与学校;同 request_id 重送取回原批次,重复 batch_id → 409;
  2. 登记 4 张固定编号费用单(整数分):
       FEE-001 应付 S2 / 垫付 S1 100000(¥1000.00 机房+监考)
       FEE-002 应付 S3 / 垫付 S1  60000(¥600.00)
       FEE-003 应付 S1 / 垫付 S3  40000(¥400.00)
       FEE-004 应付 S2 / 垫付 S3  15000(只一方确认,始终不纳入清算)
     非法金额/未知学校/同校双方/重号均被拒;
  3. 两所学校分别确认各单 v1;FEE-004 仅 S2 确认 → 无已确认版本,排除;
  4. 财务发起第一轮:余额 S1=-120000、S2=+100000、S3=+20000;
     按编号排序冲抵出两条固定编号指令:
       CLR-B2026-R1-T01  S2 → S1 100000
       CLR-B2026-R1-T02  S3 → S1  20000
     同发起请求重送取回原轮次;轮次进行中并发发起(不同请求号)全部 409,不产生重叠指令;
  5. 银行故障演练:预先武装 T01"受理落库但答复丢失";清算派发后结果不明(pending_verify,
     事件留痕),随即用同一固定编号 GET 查回 → 确认银行已受理(accepted),
     没有换号、没有重复建单;
  6. T01 分次付款:先付 60000;同一 payment_id 重复到达 → 银行幂等,仍只 60000;
     清算核实为 partial/已付 60000;
  7. 银行办理期间财务更正 FEE-001:先改 52000(v2),再改 50000(v3)——
     v2 被新版本取代(superseded),S2、S1 分别确认 v3 后生效额 50000;
     确认已被取代的 v2 → 409;第一轮快照余额/指令不变(后来确认的费用只影响下一轮);
  8. T01 再付 20000(迟到进度,累计 80000)后银行关闭未付余款 20000(closed);
     T02 全额付 20000(paid);随后**停掉模拟银行**,清算核实全部连接失败 →
     保持 partial/accepted 与旧实付数,不把未知当未付、不重建指令;
     重启银行(同一持久库)付款状态原样;再**重启清算**(同一库)继续按原编号核实 →
     第一轮核清 settled:实付总额 100000、关余 20000;银行始终只有两条指令;
  9. 发起第二轮:以新确认费用 + 第一轮真实付款重算:
       S1 = 40000-110000-0+100000 = +30000
       S2 = 50000-0-80000+0     = -30000  ← 旧费 100000 已实付 80000,
                                             新费仅 50000,反向应退 30000
       S3 = 60000-40000-20000+0 = 0
     → 唯一指令 CLR-B2026-R2-T01:S1 → S2 30000(正确的反向余额),
       银行全额付款后第二轮 settled;
 10. 发起第三轮:三方投影余额全 0 → 直接返回"无需转账"(no_transfer);
     最终对账:银行三笔指令状态/金额、清算三轮、各校对账余额全部为零。

运行:python3 demo_settlement.py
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
sys.path.insert(0, BASE)
import settlement_common as sc  # noqa: E402

BATCH = 'B2026'
STATE = tempfile.mkdtemp(prefix='settle_demo_')


def free_port(preferred):
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        try:
            s.bind(('127.0.0.1', preferred))
            return preferred
        except OSError:
            s.bind(('127.0.0.1', 0))
            return s.getsockname()[1]


BANK_PORT = free_port(8051)
CLEAR_PORT = free_port(8050)
BANK_URL = 'http://127.0.0.1:%d' % BANK_PORT

PROCS = {}
SEQ = [0]


def rid(prefix):
    SEQ[0] += 1
    return '%s-%03d' % (prefix, SEQ[0])


def call_port(port, method, path, body=None, timeout=20):
    data = json.dumps(body, ensure_ascii=False).encode('utf-8') if body is not None else None
    req = urllib.request.Request('http://127.0.0.1:%d%s' % (port, path), data=data,
                                 method=method, headers={'Content-Type': 'application/json'})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, json.loads(resp.read())
    except urllib.error.HTTPError as e:
        try:
            return e.code, json.loads(e.read())
        except Exception:
            return e.code, {'error': 'bad response'}
    except Exception as e:
        return None, {'error': '%s: %s' % (type(e).__name__, e)}


def clr(method, path, body=None):
    return call_port(CLEAR_PORT, method, path, body)


def bank(method, path, body=None):
    return call_port(BANK_PORT, method, path, body)


def step(msg):
    print('\n=== %s ===' % msg)


def yuan(c):
    return '¥%.2f' % (c / 100.0)


def wait_for(fn, desc, timeout=25):
    t0 = time.time()
    last_err = None
    while time.time() - t0 < timeout:
        try:
            if fn():
                return
        except Exception as e:  # 轮询条件自身的异常也要在超时时可见
            last_err = e
        time.sleep(0.2)
    raise AssertionError('timeout waiting: ' + desc
                         + ('; last error: %r' % last_err if last_err else ''))


def wait_health(port, name, timeout=25):
    t0 = time.time()
    while time.time() - t0 < timeout:
        st, _ = call_port(port, 'GET', '/health', timeout=2)
        if st == 200:
            return
        p = PROCS.get(name)
        if p is not None and p.poll() is not None:
            with open(os.path.join(STATE, name + '.log')) as f:
                raise AssertionError('%s exited rc=%s log:\n%s'
                                     % (name, p.returncode, f.read()))
        time.sleep(0.2)
    raise AssertionError('service %s on %d not healthy' % (name, port))


def start_bank():
    logf = open(os.path.join(STATE, 'bank.log'), 'a')
    env = dict(os.environ, BANK_DB=os.path.join(STATE, 'bank.db'),
               BANK_PORT=str(BANK_PORT))
    PROCS['bank'] = subprocess.Popen(
        [sys.executable, os.path.join(BASE, 'bank_service.py')],
        env=env, stdout=logf, stderr=logf)
    wait_health(BANK_PORT, 'bank')


def start_clear():
    logf = open(os.path.join(STATE, 'clear.log'), 'a')
    env = dict(os.environ, CLEARING_DB=os.path.join(STATE, 'clearing.db'),
               CLEARING_PORT=str(CLEAR_PORT), BANK_URL=BANK_URL,
               CLEARING_RECONCILE_INTERVAL='0.4')
    PROCS['clear'] = subprocess.Popen(
        [sys.executable, os.path.join(BASE, 'clearing_service.py')],
        env=env, stdout=logf, stderr=logf)
    wait_health(CLEAR_PORT, 'clear')


def stop(name):
    p = PROCS.pop(name, None)
    if not p:
        return
    p.terminate()
    try:
        p.wait(timeout=10)
    except subprocess.TimeoutExpired:
        p.kill()
        p.wait(timeout=10)
    port = BANK_PORT if name == 'bank' else CLEAR_PORT
    deadline = time.time() + 10
    while time.time() < deadline:
        if call_port(port, 'GET', '/health', timeout=1)[0] is None:
            return
        time.sleep(0.1)


def stop_all():
    for name in list(PROCS):
        stop(name)


def round_view(round_id):
    st, r = clr('GET', '/rounds/%d' % round_id)
    assert st == 200, r
    return r


def transfer_of(rv, tid):
    return next(t for t in rv['transfers'] if t['transfer_id'] == tid)


def main():
    try:
        start_bank()
        start_clear()
        print('state dir: %s' % STATE)
        print('ports: bank=%d clearing=%d' % (BANK_PORT, CLEAR_PORT))

        # ---- 1. 开批次 + 登记参与学校
        step('1. 财务按联考批次 %s 登记三所参与学校' % BATCH)
        schools = [{'school_id': 'S1', 'name': '第一中学'},
                   {'school_id': 'S2', 'name': '第二中学'},
                   {'school_id': 'S3', 'name': '第三中学'}]
        batch_payload = {'request_id': rid('open-batch'), 'batch_id': BATCH,
                         'name': '2026届高三联考费用清算', 'schools': schools}
        st, bv = clr('POST', '/batches', batch_payload)
        assert st == 200 and len(bv['schools']) == 3, (st, bv)
        st2, bv2 = clr('POST', '/batches', batch_payload)  # 同请求重送
        assert st2 == 200 and bv2 == bv, (st2, bv2)
        st3, _ = clr('POST', '/batches',
                     dict(batch_payload, request_id=rid('open-batch-x')))
        assert st3 == 409, st3
        print('批次已建:%s;同 request_id 重送取回原批次;重复 batch_id → 409' % BATCH)

        # ---- 2. 登记费用单(整数分)+ 输入校验
        step('2. 登记 4 张固定编号费用单(金额单位:分)')
        bills = [
            ('FEE-001', 'S2', 'S1', 100000, 'S2 应付 / S1 垫付 机房与监考费'),
            ('FEE-002', 'S3', 'S1', 60000, 'S3 应付 / S1 垫付 监考费'),
            ('FEE-003', 'S1', 'S3', 40000, 'S1 应付 / S3 垫付 阅卷与机房费'),
            ('FEE-004', 'S2', 'S3', 15000, 'S2 应付 / S3 垫付(仅一方将确认)'),
        ]
        for no, pay, adv, amt, desc in bills:
            st, r = clr('POST', '/bills', {'request_id': rid('bill'),
                                           'batch_id': BATCH, 'bill_no': no,
                                           'payable_school': pay,
                                           'advancing_school': adv,
                                           'amount_cents': amt})
            assert st == 200 and r['status'] == 'awaiting_confirmation', (no, st, r)
            print('  %s %s %s→%s %s (%s)' % (no, yuan(amt), pay, adv, amt, desc))
        # 非法输入
        st, r = clr('POST', '/bills', {'request_id': rid('bad'), 'batch_id': BATCH,
                                       'bill_no': 'FEE-BAD1', 'payable_school': 'S1',
                                       'advancing_school': 'S2', 'amount_cents': -1})
        assert st == 400 and '非负整数' in r['error'], (st, r)
        st, r = clr('POST', '/bills', {'request_id': rid('bad'), 'batch_id': BATCH,
                                       'bill_no': 'FEE-BAD2', 'payable_school': 'S1',
                                       'advancing_school': 'S2', 'amount_cents': 1.5})
        assert st == 400, (st, r)
        st, r = clr('POST', '/bills', {'request_id': rid('bad'), 'batch_id': BATCH,
                                       'bill_no': 'FEE-BAD3', 'payable_school': 'S9',
                                       'advancing_school': 'S2', 'amount_cents': 100})
        assert st == 400, (st, r)
        st, r = clr('POST', '/bills', {'request_id': rid('bad'), 'batch_id': BATCH,
                                       'bill_no': 'FEE-001', 'payable_school': 'S1',
                                       'advancing_school': 'S2', 'amount_cents': 100})
        assert st == 409, (st, r)  # 固定编号重复
        print('  负数/小数金额、未登记学校、重号均被拒绝(400/409)')

        # ---- 3. 双方确认版本
        step('3. 两所学校分别确认费用单 v1')
        confirm_plan = [
            ('FEE-001', [('S2', 'cf-f1-pay'), ('S1', 'cf-f1-adv')]),
            ('FEE-002', [('S3', 'cf-f2-pay'), ('S1', 'cf-f2-adv')]),
            ('FEE-003', [('S1', 'cf-f3-pay'), ('S3', 'cf-f3-adv')]),
            ('FEE-004', [('S2', 'cf-f4-only')]),  # 只确认一方
        ]
        for no, pairs in confirm_plan:
            for sid, crid in pairs:
                st, r = clr('POST', '/bills/%s/confirm' % no,
                            {'request_id': rid(crid), 'school_id': sid})
                assert st == 200, (no, sid, st, r)
            _, bv = clr('GET', '/bills/%s' % no)
            if no == 'FEE-004':
                assert bv['status'] == 'awaiting_confirmation'
                assert bv['effective_version_no'] is None
                assert bv['versions'][0]['confirmed_by'] == ['S2']
                print('  %s 仅 S2 确认 → 无已确认版本,不纳入清算' % no)
            else:
                assert bv['status'] == 'confirmed' and bv['effective_version_no'] == 1
                print('  %s 双方确认 → 生效 v1 金额 %s' % (no, yuan(bv['effective_amount_cents'])))
        # 非当事学校确认 → 403;同一学校换请求号重复确认幂等
        st, r = clr('POST', '/bills/FEE-002/confirm',
                    {'request_id': rid('cf-outsider'), 'school_id': 'S2'})
        assert st == 403, (st, r)
        st, r = clr('POST', '/bills/FEE-001/confirm',
                    {'request_id': rid('cf-again'), 'school_id': 'S2'})
        assert st == 200 and r['confirmation']['already_confirmed'] is True, (st, r)

        # ---- 4. 发起第一轮(先武装 T01 丢答复故障,保证派发必中)
        t01_id = sc.round_transfer_id(BATCH, 1, 1)
        t02_id = sc.round_transfer_id(BATCH, 1, 2)
        st, fr = bank('POST', '/admin/faults', {'drop_accept': [t01_id]})
        assert st == 200 and t01_id in fr['faults']['drop_accept'], fr

        step('4. 财务发起第一轮清算(依据发起时已确认费用)')
        st, r1 = clr('POST', '/batches/%s/rounds' % BATCH, {'request_id': 'R1-INIT'})
        assert st == 200, (st, r1)
        assert r1['round_no'] == 1 and r1['status'] == 'active', r1
        assert r1['balances'] == {'S1': -120000, 'S2': 100000, 'S3': 20000}, r1['balances']
        plan = [(t['transfer_id'], t['from_school'], t['to_school'], t['amount_cents'])
                for t in r1['transfers']]
        assert plan == [(t01_id, 'S2', 'S1', 100000),
                        (t02_id, 'S3', 'S1', 20000)], plan
        r1_id = r1['round_id']
        for t in r1['transfers']:
            print('  指令 %s:%s → %s %s(编号固定)'
                  % (t['transfer_id'], t['from_school'], t['to_school'], yuan(t['amount_cents'])))
        print('  余额(应付-应收-已转出+已收到):',
              {s: yuan(v) for s, v in r1['balances'].items()})

        # 同一发起请求重送 → 原轮次
        st, r1replay = clr('POST', '/batches/%s/rounds' % BATCH, {'request_id': 'R1-INIT'})
        assert st == 200 and r1replay['round_id'] == r1_id, (st, r1replay)
        # 轮次进行中并发发起(不同请求号)→ 全部 409 指向同一轮,不产生重叠指令
        results = []
        rlock = threading.Lock()

        def concurrent_init(i):
            out = clr('POST', '/batches/%s/rounds' % BATCH, {'request_id': 'R1-CONC-%d' % i})
            with rlock:
                results.append(out)

        threads = [threading.Thread(target=concurrent_init, args=(i,)) for i in range(6)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        assert all(code == 409 and body.get('round_id') == r1_id for code, body in results), results
        st, lst = clr('GET', '/batches/%s/rounds' % BATCH)
        assert len(lst['rounds']) == 1, lst
        print('  同号重送取回 R%d;6 个并发发起全部 409(round_id=%d),无重叠指令'
              % (r1_id, r1_id))

        # ---- 5. 丢答复演练 + 原编号查回
        step('5. 银行受理 T01 后来不及答复:清算记结果不明并按原编号核实')
        clr('POST', '/reconcile', {})
        wait_for(lambda: any(e['kind'] == 'dispatch_unknown'
                            for t in round_view(r1_id)['transfers']
                            if t['transfer_id'] == t01_id
                            for e in t['events']),
                 'T01 dispatch_unknown event')
        wait_for(lambda: transfer_of(round_view(r1_id), t01_id)['bank_state'] == 'accepted'
                 and transfer_of(round_view(r1_id), t02_id)['bank_state'] == 'accepted',
                 'both instructions accepted after verify')
        t01 = transfer_of(round_view(r1_id), t01_id)
        kinds = [e['kind'] for e in t01['events']]
        assert 'dispatch_unknown' in kinds and 'verified_accepted' in kinds, kinds
        assert t01['attempts'] == 1, t01['attempts']  # 没有换号重发
        assert 'RemoteDisconnected' in (t01['dispatch_error'] or ''), t01['dispatch_error']
        # T02 正常受理:银行对新指令回 201,清算应直接认作已受理,不误记结果不明
        t02 = transfer_of(round_view(r1_id), t02_id)
        t02_kinds = [e['kind'] for e in t02['events']]
        assert t02['bank_state'] == 'accepted' and t02['attempts'] == 1, t02
        assert 'dispatch_accepted' in t02_kinds and 'dispatch_unknown' not in t02_kinds, t02_kinds
        st, bank_t01 = bank('GET', '/transfers/%s' % t01_id)
        assert st == 200 and bank_t01['status'] == 'accepted' and bank_t01['paid_cents'] == 0
        st, tl = bank('GET', '/transfers')
        assert tl['count'] == 2, tl  # 银行侧只有两条固定指令
        print('  T01 首次受理答复丢失(%s);事件链 %s'
              % (t01['dispatch_error'].split(' @')[0], kinds))
        print('  清算以同一编号 GET 查回 accepted;attempts=1,银行指令数=2,无重复扣款通道')

        # ---- 6. 分次支付 + 重复进度
        step('6. T01 分次支付 60000;同一付款进度重复到达')
        st, p1 = bank('POST', '/transfers/%s/pay' % t01_id,
                      {'payment_id': 'P-T01-1', 'amount_cents': 60000})
        assert st == 200 and p1['status'] == 'partial' and p1['paid_cents'] == 60000, p1
        st, p1dup = bank('POST', '/transfers/%s/pay' % t01_id,
                         {'payment_id': 'P-T01-1', 'amount_cents': 60000})
        assert st == 200 and p1dup.get('idempotent') is True
        assert p1dup['paid_cents'] == 60000 and len(p1dup['payments']) == 1, p1dup
        clr('POST', '/reconcile', {})
        wait_for(lambda: transfer_of(round_view(r1_id), t01_id)['bank_state'] == 'partial'
                 and transfer_of(round_view(r1_id), t01_id)['paid_cents'] == 60000,
                 'clearing sees partial 60000')
        t01 = transfer_of(round_view(r1_id), t01_id)
        assert [p['payment_id'] for p in t01['payments']] == ['P-T01-1']
        print('  银行实付 60000(partial);重复 P-T01-1 幂等不重复入账;清算核实 paid=60000')

        # ---- 7. 办理期间更正费用(取代待确认版本 + 双方重新确认)
        step('7. 银行办理期间更正 FEE-001:100000 → 52000(v2)→ 50000(v3)')
        st, cor2 = clr('POST', '/bills/FEE-001/corrections',
                       {'request_id': rid('corr'), 'amount_cents': 52000})
        assert st == 200 and cor2['correction']['new_version_no'] == 2
        assert cor2['effective_version_no'] == 1 and cor2['effective_amount_cents'] == 100000
        st, cor3 = clr('POST', '/bills/FEE-001/corrections',
                       {'request_id': rid('corr'), 'amount_cents': 50000})
        assert st == 200 and cor3['correction']['new_version_no'] == 3
        assert cor3['correction']['superseded_versions'] == [2], cor3['correction']
        states = {v['version_no']: v['status'] for v in cor3['versions']}
        assert states == {1: 'confirmed', 2: 'superseded', 3: 'pending'}, states
        assert cor3['effective_version_no'] == 1  # 新版双方确认前沿用 v1
        print('  v2(52000)被 v3(50000)取代为 superseded;生效版仍是已确认的 v1(100000)')
        # 两所学校对 v3 重新确认(指定版本号)
        st, c_a = clr('POST', '/bills/FEE-001/confirm',
                      {'request_id': rid('cf-v3'), 'school_id': 'S2', 'version_no': 3})
        assert st == 200 and c_a['confirmation']['version_became_confirmed'] is False
        st, c_b = clr('POST', '/bills/FEE-001/confirm',
                      {'request_id': rid('cf-v3'), 'school_id': 'S1', 'version_no': 3})
        assert st == 200 and c_b['confirmation']['version_became_confirmed'] is True
        _, fee1 = clr('GET', '/bills/FEE-001')
        assert fee1['effective_version_no'] == 3 and fee1['effective_amount_cents'] == 50000
        # 已被取代的 v2 不能再确认
        st, bad = clr('POST', '/bills/FEE-001/confirm',
                      {'request_id': rid('cf-old'), 'school_id': 'S2', 'version_no': 2})
        assert st == 409 and 'superseded' in bad['error'], (st, bad)
        # 第一轮快照不受影响:方向/金额/编号/余额全部冻结
        rv1_now = round_view(r1_id)
        assert rv1_now['balances'] == {'S1': -120000, 'S2': 100000, 'S3': 20000}
        assert [(t['transfer_id'], t['from_school'], t['to_school'], t['amount_cents'])
                for t in rv1_now['transfers']] == plan
        print('  S2、S1 重新确认 v3 后 FEE-001 生效额 = %s;R1 快照与指令保持不变'
              % yuan(50000))

        # ---- 8. 补付、关余、断网/重启恢复、第一轮核清
        step('8. T01 补付 20000 后关闭余款;银行停机→恢复、清算重启→按原编号核清 R1')
        st, p2 = bank('POST', '/transfers/%s/pay' % t01_id,
                      {'payment_id': 'P-T01-2', 'amount_cents': 20000})
        assert st == 200 and p2['paid_cents'] == 80000 and p2['status'] == 'partial', p2
        st, closed = bank('POST', '/transfers/%s/close' % t01_id, {})
        assert st == 200 and closed['status'] == 'closed'
        assert closed['paid_cents'] == 80000 and closed['closed_cents'] == 20000, closed
        st, p3 = bank('POST', '/transfers/%s/pay' % t02_id,
                      {'payment_id': 'P-T02-1', 'amount_cents': 20000})
        assert st == 200 and p3['status'] == 'paid' and p3['paid_cents'] == 20000, p3
        print('  银行侧:T01 累计实付 %s、关闭未付余款 %s(closed);T02 全额 %s(paid)'
              % (yuan(80000), yuan(20000), yuan(20000)))

        # 银行停机:清算核实失败也不得把未知当未付
        stop('bank')
        st, rec = clr('POST', '/reconcile', {})
        assert st == 200 and rec['ok']
        rv_down = round_view(r1_id)  # GET 内部也会尝试核实一次
        t01_down = transfer_of(rv_down, t01_id)
        t02_down = transfer_of(rv_down, t02_id)
        assert t01_down['bank_state'] == 'partial' and t01_down['paid_cents'] == 60000, t01_down
        assert t02_down['bank_state'] == 'accepted' and t02_down['paid_cents'] == 0, t02_down
        assert rv_down['status'] == 'active'
        assert t01_down['last_check_error'], '应当留下连通失败原因'
        print('  银行不可达:清算保持 T01=partial(已核 60000)、T02=accepted,')
        print('           未假定后续付款/关余,未重建任何指令;last_check_error 已记录')

        # 银行以同一持久库、同端口重启:付款状态原样
        start_bank()
        st, bt01 = bank('GET', '/transfers/%s' % t01_id)
        assert st == 200 and bt01['status'] == 'closed'
        assert bt01['paid_cents'] == 80000 and bt01['closed_cents'] == 20000
        assert [p['payment_id'] for p in bt01['payments']] == ['P-T01-1', 'P-T01-2']
        st, bt02 = bank('GET', '/transfers/%s' % t02_id)
        assert bt02['status'] == 'paid' and bt02['paid_cents'] == 20000
        st, tl = bank('GET', '/transfers')
        assert tl['count'] == 2  # 重启不产生新指令
        print('  银行重启后付款状态持久:T01 closed(80000+关余20000,两笔付款在)、T02 paid 20000')

        # 清算重启(同一库、同端口):后台/查询继续核实原指令
        stop('clear')
        start_clear()

        def r1_settled():
            rv = round_view(r1_id)
            return rv['status'] == 'settled' and all(
                t['bank_state'] in sc.TERMINAL_STATES for t in rv['transfers'])
        wait_for(r1_settled, 'R1 reconciled and settled after clearing restart', timeout=30)
        rv1 = round_view(r1_id)
        t01f = transfer_of(rv1, t01_id)
        t02f = transfer_of(rv1, t02_id)
        assert t01f['bank_state'] == 'closed' and t01f['paid_cents'] == 80000
        assert t01f['closed_cents'] == 20000
        assert t02f['bank_state'] == 'paid' and t02f['paid_cents'] == 20000
        assert rv1['totals'] == {'transfer_count': 2,
                                 'instruction_total_cents': 120000,
                                 'paid_total_cents': 100000,
                                 'closed_total_cents': 20000}, rv1['totals']
        t01_kinds = [e['kind'] for e in t01f['events']]
        for expected in ('dispatch_unknown', 'verified_accepted', 'verified_partial',
                         'verified_closed'):
            assert expected in t01_kinds, (expected, t01_kinds)
        print('  清算重启后续核原编号:R1 settled;最终实付总额 %s、关余 %s 已核清'
              % (yuan(rv1['totals']['paid_total_cents']),
                 yuan(rv1['totals']['closed_total_cents'])))
        print('  T01 完整状态链:%s' % ' → '.join(t01_kinds))

        # ---- 9. 第二轮:更正后费用 + 真实付款 → 反向余额
        step('9. 发起第二轮:旧费已付 80000 而新费仅 50000,结出正确反向余额')
        st, r2 = clr('POST', '/batches/%s/rounds' % BATCH, {'request_id': 'R2-INIT'})
        assert st == 200, (st, r2)
        assert r2['round_no'] == 2 and r2['status'] == 'active', r2
        assert r2['balances'] == {'S1': 30000, 'S2': -30000, 'S3': 0}, r2['balances']
        r2_tid = sc.round_transfer_id(BATCH, 2, 1)
        assert len(r2['transfers']) == 1, r2['transfers']
        t = r2['transfers'][0]
        assert t['transfer_id'] == r2_tid and t['from_school'] == 'S1' \
            and t['to_school'] == 'S2' and t['amount_cents'] == 30000, t
        r2_id = r2['round_id']
        print('  R2 余额:', {s: yuan(v) for s, v in r2['balances'].items()})
        print('  → 唯一指令 %s:S1 → S2 %s(向多付方退回,反向冲抵)'
              % (r2_tid, yuan(30000)))
        # 查询投影余额接口与第二轮计算一致(R2 尚未付款,其实付为 0)
        st, pv = clr('GET', '/batches/%s/balances' % BATCH)
        assert st == 200
        assert {s: v['balance_cents'] for s, v in pv['school_balances'].items()} == r2['balances']
        assert [(x['from_school'], x['to_school'], x['amount_cents'])
                for x in pv['projected_transfers']] == [('S1', 'S2', 30000)], pv
        # 受理 R2 并全额付款
        clr('POST', '/reconcile', {})
        wait_for(lambda: transfer_of(round_view(r2_id), r2_tid)['bank_state'] == 'accepted',
                 'R2 instruction accepted')
        st, pr2 = bank('POST', '/transfers/%s/pay' % r2_tid,
                       {'payment_id': 'P-R2-1', 'amount_cents': 30000})
        assert st == 200 and pr2['status'] == 'paid', pr2
        wait_for(lambda: round_view(r2_id)['status'] == 'settled', 'R2 settled')
        rv2 = round_view(r2_id)
        assert transfer_of(rv2, r2_tid)['bank_state'] == 'paid'
        assert rv2['totals']['paid_total_cents'] == 30000, rv2['totals']
        print('  R2 经银行全额付款 %s 并核清 settled' % yuan(30000))

        # ---- 10. 第三轮零净额 + 最终对账
        step('10. 发起第三轮:净额全零 → 无需转账;最终三方对账')
        st, r3 = clr('POST', '/batches/%s/rounds' % BATCH, {'request_id': 'R3-INIT'})
        assert st == 200 and r3['round_no'] == 3, r3
        assert r3['no_transfer'] is True and r3['status'] == 'settled'
        assert r3['balances'] == {'S1': 0, 'S2': 0, 'S3': 0}, r3['balances']
        assert r3['note'] == '净额全为零,无需转账', r3
        st, r3re = clr('POST', '/batches/%s/rounds' % BATCH, {'request_id': 'R3-INIT'})
        assert r3re['round_id'] == r3['round_id']
        print('  R3:balances=%s → %s;同号重送取回同一空轮'
              % (r3['balances'], r3['note']))

        st, pv = clr('GET', '/batches/%s/balances' % BATCH)
        final_bal = {s: v['balance_cents'] for s, v in pv['school_balances'].items()}
        assert final_bal == {'S1': 0, 'S2': 0, 'S3': 0}, final_bal
        assert pv['projected_transfers'] == [], pv
        st, lst = clr('GET', '/batches/%s/rounds' % BATCH)
        assert [(x['round_no'], x['status']) for x in lst['rounds']] == \
            [(1, 'settled'), (2, 'settled'), (3, 'settled')], lst
        st, tl = bank('GET', '/transfers')
        bank_sum_paid = sum(t['paid_cents'] for t in tl['transfers'])
        bank_sum_closed = sum(t['closed_cents'] for t in tl['transfers'])
        assert {t['transfer_id']: (t['status'], t['paid_cents'], t['closed_cents'])
                for t in tl['transfers']} == {
            t01_id: ('closed', 80000, 20000),
            t02_id: ('paid', 20000, 0),
            r2_tid: ('paid', 30000, 0)}, tl
        assert bank_sum_paid == 130000 and bank_sum_closed == 20000
        # 请求号查询接口可取回原始发起结果
        st, rq = clr('GET', '/requests/R1-INIT')
        assert st == 200 and rq['response']['round_id'] == r1_id
        _, batch_final = clr('GET', '/batches/%s' % BATCH)
        fee1_final = next(b for b in batch_final['bills'] if b['bill_no'] == 'FEE-001')
        assert fee1_final['effective_amount_cents'] == 50000

        print('\n全部断言通过 ✅')
        print('  费用依据(最终确认版):FEE-001 %s(S2→S1,v3 更正)、FEE-002 %s(S3→S1)、'
              'FEE-003 %s(S1→S3);FEE-004 无双方确认未纳入'
              % (yuan(50000), yuan(60000), yuan(40000)))
        print('  R1 指令:S2→S1 指令额 %s 实付 %s 关余 %s;S3→S1 %s 全额'
              % (yuan(100000), yuan(80000), yuan(20000), yuan(20000)))
        print('  R2 反向指令:S1→S2 %s(更正后多付退回),已全额;R3 零净额无需转账'
              % yuan(30000))
        print('  银行最终实付合计 %s、关闭余款 %s;三校清算后余额均为 0'
              % (yuan(bank_sum_paid), yuan(bank_sum_closed)))
        print('  状态目录(可手动复查 bank.db / clearing.db 与 *.log):%s' % STATE)
    finally:
        stop_all()


if __name__ == '__main__':
    main()
