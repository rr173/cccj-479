#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""校际费用清算自检:纯冲抵规则 + 真实多进程 HTTP 的并发/幂等/故障恢复。

覆盖:
  A. settlement_common.net_transfers:排序、双指针依次冲抵、守恒、反向、零净额;
  B. 并发 8 线程用不同 request_id 同时发起同一批第一轮 → 恰好一个 200,
     其余 409 指向同一轮,只生成一组固定编号指令;
  C. 同一 request_id 并发重送 → 全部取回同一轮、响应一致;
  D. 模拟银行固定编号建单幂等、付款编号重复到达不重复入账;
  E. "受理后丢答复" → 清算记 dispatch_unknown 并按原编号查回 accepted;
     银行停机期间核实失败 → 保持已核实状态,不把未知当未付、不重建指令;
     银行与清算先后重启(各自持久库)后继续按原编号核实并核清第一轮;
  F. 更正到少于已付金额并双方确认 → 第二轮结出正确反向余额 S1→S2;
  G. 更正为 0 冲销 + 新版本取代待确认版本 + 无已确认版本的单子不纳入 → 零转账轮。

用法:python3 test_settlement.py
"""
import json
import os
import shutil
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


# ---------------------------------------------------------------- 纯函数自检

def test_netting():
    assert sc.net_transfers({}) == []
    assert sc.net_transfers({'S1': 0, 'S2': 0}) == []
    assert sc.net_transfers({'S1': 100, 'S2': -100}) == [
        {'from_school': 'S1', 'to_school': 'S2', 'amount_cents': 100}]

    # 两侧按编号排序:正 S2(100)、S3(20);负 S1(-120)
    plan = sc.net_transfers({'S1': -120, 'S2': 100, 'S3': 20})
    assert plan == [
        {'from_school': 'S2', 'to_school': 'S1', 'amount_cents': 100},
        {'from_school': 'S3', 'to_school': 'S1', 'amount_cents': 20}], plan

    # 双指针拆分:正 A100/B100,负 X150/Y50(均按编号)
    plan = sc.net_transfers({'A': 100, 'B': 100, 'X': -150, 'Y': -50})
    assert plan == [
        {'from_school': 'A', 'to_school': 'X', 'amount_cents': 100},
        {'from_school': 'B', 'to_school': 'X', 'amount_cents': 50},
        {'from_school': 'B', 'to_school': 'Y', 'amount_cents': 50}], plan

    # 守恒:每条指令金额同时从正侧扣、向负侧冲;总额相等
    bal = {'S1': 12345, 'S2': 7, 'S3': -5000, 'S4': -7352}
    plan = sc.net_transfers(bal)
    assert sum(t['amount_cents'] for t in plan) == 12352
    assert sum(b for b in bal.values() if b > 0) == \
        -sum(b for b in bal.values() if b < 0) == sum(t['amount_cents'] for t in plan)
    # 方向恒为正 → 负,编号顺序在两侧各自有序
    pos_order = [s for s, b in sorted(bal.items()) if b > 0]
    neg_order = [s for s, b in sorted(bal.items()) if b < 0]
    assert [t['from_school'] for t in plan] == \
        sorted(t['from_school'] for t in plan)
    assert set(t['to_school'] for t in plan) <= set(neg_order)
    assert pos_order and neg_order

    # 反向场景:旧轮已付后余额符号翻转,计划方向相应反转
    plan = sc.net_transfers({'S1': 30000, 'S2': -30000, 'S3': 0})
    assert plan == [{'from_school': 'S1', 'to_school': 'S2', 'amount_cents': 30000}]

    # 金额解析严格
    for bad in (-1, 1.0, '100', True, False, None):
        try:
            sc.parse_cents(bad)
        except ValueError:
            pass
        else:
            raise AssertionError('parse_cents 应拒绝 %r' % (bad,))
    assert sc.parse_cents(0) == 0 and sc.parse_cents(123) == 123
    assert sc.round_transfer_id('B2026', 1, 1) == 'CLR-B2026-R1-T01'
    print('A) 冲抵纯函数/金额解析/固定编号规则全部通过')


# ---------------------------------------------------------------- HTTP 脚手架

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
TMP = tempfile.mkdtemp(prefix='test_settle_')
PROCS = {}


def call(port, method, path, body=None, timeout=15):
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
    return call(CLEAR_PORT, method, path, body)


def bank(method, path, body=None):
    return call(BANK_PORT, method, path, body)


def wait_health(port, name, timeout=25):
    t0 = time.time()
    while time.time() - t0 < timeout:
        if call(port, 'GET', '/health', timeout=2)[0] == 200:
            return
        p = PROCS.get(name)
        if p is not None and p.poll() is not None:
            with open(os.path.join(TMP, name + '.log')) as f:
                raise AssertionError('%s exited rc=%s:\n%s' % (name, p.returncode, f.read()))
        time.sleep(0.2)
    raise AssertionError('%s not healthy' % name)


def wait_for(fn, desc, timeout=25):
    t0, last = time.time(), None
    while time.time() - t0 < timeout:
        try:
            if fn():
                return
        except Exception as e:
            last = e
        time.sleep(0.2)
    raise AssertionError('timeout: %s (%r)' % (desc, last))


def start_bank():
    logf = open(os.path.join(TMP, 'bank.log'), 'a')
    PROCS['bank'] = subprocess.Popen(
        [sys.executable, os.path.join(BASE, 'bank_service.py')],
        env=dict(os.environ, BANK_DB=os.path.join(TMP, 'bank.db'),
                 BANK_PORT=str(BANK_PORT)), stdout=logf, stderr=logf)
    wait_health(BANK_PORT, 'bank')


def start_clear():
    logf = open(os.path.join(TMP, 'clear.log'), 'a')
    PROCS['clear'] = subprocess.Popen(
        [sys.executable, os.path.join(BASE, 'clearing_service.py')],
        env=dict(os.environ, CLEARING_DB=os.path.join(TMP, 'clearing.db'),
                 CLEARING_PORT=str(CLEAR_PORT), BANK_URL=BANK_URL,
                 CLEARING_RECONCILE_INTERVAL='0.3'),
        stdout=logf, stderr=logf)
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
        p.wait()
    port = BANK_PORT if name == 'bank' else CLEAR_PORT
    deadline = time.time() + 10
    while time.time() < deadline:
        if call(port, 'GET', '/health', timeout=1)[0] is None:
            return
        time.sleep(0.1)


def stop_all():
    for name in list(PROCS):
        stop(name)


def parallel(fn, n):
    out, lock, barrier = [], threading.Lock(), threading.Barrier(n)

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


def round_view(rid):
    st, r = clr('GET', '/rounds/%d' % rid)
    assert st == 200, r
    return r


def tstate(rv, tid):
    return next(t for t in rv['transfers'] if t['transfer_id'] == tid)


def confirm(bill, pairs):
    for sid, crid in pairs:
        st, r = clr('POST', '/bills/%s/confirm' % bill,
                    {'request_id': crid, 'school_id': sid})
        assert st == 200, (bill, sid, st, r)


# ---------------------------------------------------------------- HTTP 场景

def run_http():
    start_bank()
    start_clear()
    print('HTTP 自检状态目录: %s (bank=%d clear=%d)' % (TMP, BANK_PORT, CLEAR_PORT))
    try:
        # 批次 CB:三校 + 两张已确认单
        st, r = clr('POST', '/batches', {'request_id': 'OPEN-CB', 'batch_id': 'CB',
            'schools': [{'school_id': 'S1', 'name': '一中'},
                        {'school_id': 'S2', 'name': '二中'},
                        {'school_id': 'S3', 'name': '三中'}]})
        assert st == 200, r
        for rid, no, pay, adv, amt in [('B-F1', 'CB-F1', 'S2', 'S1', 100000),
                                      ('B-F2', 'CB-F2', 'S3', 'S1', 20000)]:
            st, r = clr('POST', '/bills', {'request_id': rid, 'batch_id': 'CB',
                'bill_no': no, 'payable_school': pay, 'advancing_school': adv,
                'amount_cents': amt})
            assert st == 200, (no, r)
        confirm('CB-F1', [('S2', 'CF-F1A'), ('S1', 'CF-F1B')])
        confirm('CB-F2', [('S3', 'CF-F2A'), ('S1', 'CF-F2B')])

        t01 = sc.round_transfer_id('CB', 1, 1)  # CLR-CB-R1-T01 S2→S1 100000
        t02 = sc.round_transfer_id('CB', 1, 2)  # CLR-CB-R1-T02 S3→S1 20000
        # 预先武装 T01 丢答复(编号可由批次/轮次/序号确定性推出)
        st, fr = bank('POST', '/admin/faults', {'drop_accept': [t01]})
        assert st == 200 and t01 in fr['faults']['drop_accept']

        # ---- B. 并发首次发起(不同 request_id,8 线程)
        out = parallel(lambda i: clr('POST', '/batches/CB/rounds',
                                     {'request_id': 'CC-%d' % i}), 8)
        ok = [x for x in out if x[0] == 200]
        conflict = [x for x in out if x[0] == 409]
        assert len(ok) == 1, out
        assert len(conflict) == 7, out
        win = ok[0][1]
        rid1 = win['round_id']
        assert win['balances'] == {'S1': -120000, 'S2': 100000, 'S3': 20000}, win['balances']
        assert [(t['transfer_id'], t['from_school'], t['to_school'], t['amount_cents'])
                for t in win['transfers']] == [
            (t01, 'S2', 'S1', 100000), (t02, 'S3', 'S1', 20000)], win['transfers']
        assert all(b['round_id'] == rid1 and b['error'].startswith('round_in_progress')
                   for _, b in conflict), conflict
        st, lst = clr('GET', '/batches/CB/rounds')
        assert len(lst['rounds']) == 1 and lst['rounds'][0]['round_id'] == rid1
        win_request = win['request_id']  # 成功轮次的发起请求号(成功体中带回)
        print('B) 8 线程并发首次发起:恰好 1 个 200(round=%d, request=%s),7 个 409,指令不重叠'
              % (rid1, win_request))

        # ---- C. 同一 request_id 并发重送 → 同一轮、同一响应
        replay = parallel(lambda i: clr('POST', '/batches/CB/rounds',
                                        {'request_id': win_request}), 4)
        assert all(code == 200 for code, _ in replay), replay
        bodies = [json.dumps(b, sort_keys=True, ensure_ascii=False) for _, b in replay]
        assert len(set(bodies)) == 1, 'same request_id must return identical response'
        assert all(b['round_id'] == rid1 for _, b in replay)
        print('C) 同一 request_id 4 线程并发重送:响应完全一致,round_id=%d' % rid1)

        # ---- D. 银行侧固定编号/付款编号幂等
        st, x1 = bank('POST', '/transfers', {'transfer_id': 'BID-DIRECT',
            'from_school': 'S1', 'to_school': 'S2', 'amount_cents': 500})
        assert st == 201 and x1['status'] == 'accepted', (st, x1)
        st, x2 = bank('POST', '/transfers', {'transfer_id': 'BID-DIRECT',
            'from_school': 'S1', 'to_school': 'S2', 'amount_cents': 500})
        assert st == 200 and x2.get('idempotent') is True, (st, x2)
        st, p1 = bank('POST', '/transfers/BID-DIRECT/pay',
                      {'payment_id': 'P-DIRECT', 'amount_cents': 300})
        assert st == 200 and p1['paid_cents'] == 300
        st, p1d = bank('POST', '/transfers/BID-DIRECT/pay',
                       {'payment_id': 'P-DIRECT', 'amount_cents': 300})
        assert st == 200 and p1d.get('idempotent') and p1d['paid_cents'] == 300 \
            and len(p1d['payments']) == 1
        st, tl = bank('GET', '/transfers')
        assert len([t for t in tl['transfers'] if t['transfer_id'] == 'BID-DIRECT']) == 1
        print('D) 银行固定编号建单与付款编号均幂等,重复进度不重复入账')

        # ---- E. 丢答复 → 查回;停机 → 不臆测;重启双方 → 核清
        wait_for(lambda: any(e['kind'] == 'dispatch_unknown'
                             for t in round_view(rid1)['transfers']
                             if t['transfer_id'] == t01 for e in t['events']),
                 'drop-reply event')
        wait_for(lambda: tstate(round_view(rid1), t01)['bank_state'] == 'accepted'
                 and tstate(round_view(rid1), t02)['bank_state'] == 'accepted',
                 'both accepted')
        assert tstate(round_view(rid1), t01)['attempts'] == 1
        # T02 正常 201 受理:不得留下 dispatch_unknown 误报
        t02_now = tstate(round_view(rid1), t02)
        t02_kinds = [e['kind'] for e in t02_now['events']]
        assert t02_now['attempts'] == 1 and 'dispatch_unknown' not in t02_kinds, t02_kinds
        # 部分付款 + 重复
        st, p = bank('POST', '/transfers/%s/pay' % t01,
                     {'payment_id': 'P-CB-1', 'amount_cents': 60000})
        assert st == 200 and p['paid_cents'] == 60000
        bank('POST', '/transfers/%s/pay' % t01,
             {'payment_id': 'P-CB-1', 'amount_cents': 60000})
        wait_for(lambda: tstate(round_view(rid1), t01)['bank_state'] == 'partial'
                 and tstate(round_view(rid1), t01)['paid_cents'] == 60000,
                 'clearing sees partial')

        # 银行停机:核实失败,状态停在已核实值
        stop('bank')
        st, rec = clr('POST', '/reconcile', {})
        assert st == 200 and rec['ok']
        rv_down = round_view(rid1)
        assert tstate(rv_down, t01)['bank_state'] == 'partial' \
            and tstate(rv_down, t01)['paid_cents'] == 60000
        assert tstate(rv_down, t02)['bank_state'] == 'accepted'
        assert rv_down['status'] == 'active'
        assert tstate(rv_down, t01)['last_check_error']
        print('E1) 银行停机期间:未知结果保持 pending/已核实状态,未当未付、未重建指令')

        # 银行同库同端口重启:付款状态持久
        start_bank()
        st, bt = bank('GET', '/transfers/%s' % t01)
        assert st == 200 and bt['status'] == 'partial' and bt['paid_cents'] == 60000 \
            and [p['payment_id'] for p in bt['payments']] == ['P-CB-1']
        # 清算也重启(同库):新进程继续按原编号核实
        stop('clear')
        start_clear()

        # 银行侧办结:补付 20000 + 关余 20000;T02 全额 20000
        st, p = bank('POST', '/transfers/%s/pay' % t01,
                     {'payment_id': 'P-CB-2', 'amount_cents': 20000})
        assert st == 200 and p['paid_cents'] == 80000
        st, c = bank('POST', '/transfers/%s/close' % t01, {})
        assert st == 200 and c['status'] == 'closed' and c['closed_cents'] == 20000
        st, p2 = bank('POST', '/transfers/%s/pay' % t02,
                      {'payment_id': 'P-CB-2B', 'amount_cents': 20000})
        assert st == 200 and p2['status'] == 'paid'

        wait_for(lambda: round_view(rid1)['status'] == 'settled', 'R1 settled after restarts')
        rv1 = round_view(rid1)
        assert tstate(rv1, t01)['bank_state'] == 'closed' \
            and tstate(rv1, t01)['paid_cents'] == 80000 \
            and tstate(rv1, t01)['closed_cents'] == 20000
        assert tstate(rv1, t02)['bank_state'] == 'paid' and tstate(rv1, t02)['paid_cents'] == 20000
        assert rv1['totals'] == {'transfer_count': 2, 'instruction_total_cents': 120000,
                                 'paid_total_cents': 100000, 'closed_total_cents': 20000}, rv1['totals']
        kinds = [e['kind'] for e in tstate(rv1, t01)['events']]
        assert {'dispatch_unknown', 'verified_accepted', 'verified_partial',
                'verified_closed'} <= set(kinds), kinds
        st, tl = bank('GET', '/transfers')
        ids = sorted(t['transfer_id'] for t in tl['transfers'])
        assert t01 in ids and t02 in ids and 'BID-DIRECT' in ids and len(ids) == 3, ids
        print('E2) 银行/清算先后重启后凭持久库按原编号核清 R1:实付 100000/关余 20000;'
              '银行仅 3 条指令,无重复')

        # ---- F. 更正到少于已付 → 第二轮反向余额
        st, cor = clr('POST', '/bills/CB-F1/corrections',
                      {'request_id': 'COR-CB', 'amount_cents': 50000})
        assert st == 200 and cor['correction']['new_version_no'] == 2
        confirm('CB-F1', [('S2', 'CF-CB-V2A'), ('S1', 'CF-CB-V2B')])
        _, fee = clr('GET', '/bills/CB-F1')
        assert fee['effective_version_no'] == 2 and fee['effective_amount_cents'] == 50000
        st, r2 = clr('POST', '/batches/CB/rounds', {'request_id': 'R2-CB'})
        assert st == 200, (st, r2)
        assert r2['balances'] == {'S1': 30000, 'S2': -30000, 'S3': 0}, r2['balances']
        t2 = sc.round_transfer_id('CB', 2, 1)
        assert len(r2['transfers']) == 1
        assert (r2['transfers'][0]['transfer_id'], r2['transfers'][0]['from_school'],
                r2['transfers'][0]['to_school'], r2['transfers'][0]['amount_cents']) == \
            (t2, 'S1', 'S2', 30000), r2['transfers']
        clr('POST', '/reconcile', {})
        wait_for(lambda: tstate(round_view(r2['round_id']), t2)['bank_state'] == 'accepted',
                 'R2 accepted')
        bank('POST', '/transfers/%s/pay' % t2, {'payment_id': 'P-CB-R2', 'amount_cents': 30000})
        wait_for(lambda: round_view(r2['round_id'])['status'] == 'settled', 'R2 settled')
        print('F) 费用 100000→50000(已实付 80000)后,R2 正确生成反向指令 S1→S2 30000 并结清')

        # ---- G. 零额冲销 + 版本取代 + 未确认单排除 → 零转账轮
        st, r = clr('POST', '/batches', {'request_id': 'OPEN-CZ', 'batch_id': 'CZ',
            'schools': [{'school_id': 'S1', 'name': '一中'},
                        {'school_id': 'S2', 'name': '二中'}]})
        assert st == 200, r
        st, z = clr('POST', '/bills', {'request_id': 'B-CZ-Z', 'batch_id': 'CZ',
            'bill_no': 'CZ-Z1', 'payable_school': 'S1', 'advancing_school': 'S2',
            'amount_cents': 10000})
        assert st == 200
        confirm('CZ-Z1', [('S1', 'CF-Z1A'), ('S2', 'CF-Z1B')])
        # 另一张单只登记、从不确认(无已确认版本,必须排除)
        st, p = clr('POST', '/bills', {'request_id': 'B-CZ-P', 'batch_id': 'CZ',
            'bill_no': 'CZ-P1', 'payable_school': 'S2', 'advancing_school': 'S1',
            'amount_cents': 99999})
        assert st == 200
        # 更正链:5000(v2,待确认)→ 0(v3)取代 v2
        st, c2 = clr('POST', '/bills/CZ-Z1/corrections',
                     {'request_id': 'COR-Z2', 'amount_cents': 5000})
        assert st == 200 and c2['correction']['new_version_no'] == 2
        st, c3 = clr('POST', '/bills/CZ-Z1/corrections',
                     {'request_id': 'COR-Z3', 'amount_cents': 0})
        assert st == 200 and c3['correction']['superseded_versions'] == [2]
        assert {v['version_no']: v['status'] for v in c3['versions']} == \
            {1: 'confirmed', 2: 'superseded', 3: 'pending'}
        # 不能确认已被取代的 v2
        st, bad = clr('POST', '/bills/CZ-Z1/confirm',
                      {'request_id': 'CF-Z-OLD', 'school_id': 'S1', 'version_no': 2})
        assert st == 409, (st, bad)
        confirm('CZ-Z1', [('S1', 'CF-Z3A'), ('S2', 'CF-Z3B')])  # 双方确认零额 v3
        _, zfee = clr('GET', '/bills/CZ-Z1')
        assert zfee['effective_version_no'] == 3 and zfee['effective_amount_cents'] == 0
        st, rz = clr('POST', '/batches/CZ/rounds', {'request_id': 'R-CZ-1'})
        assert st == 200, (st, rz)
        assert rz['no_transfer'] is True and rz['status'] == 'settled'
        assert rz['balances'] == {'S1': 0, 'S2': 0}, rz['balances']
        assert rz['note'] == '净额全为零,无需转账'
        print('G) 零额更正确认即冲销;待确认 v2 被 v3 取代且不可再确认;未确认单 CZ-P1 排除;'
              'CZ 首轮即"无需转账"')

        print('\n清算自检全部通过 ✅  状态目录保留在: %s' % TMP)
    finally:
        stop_all()


def main():
    test_netting()
    run_http()


if __name__ == '__main__':
    main()
