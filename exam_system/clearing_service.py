#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""校际费用清算 HTTP 后端(联考批次 → 费用单版本确认 → 清算轮次 → 银行核实)。

仅用 Python 标准库,沿用项目 ``httpsrv.py`` 极简框架与 ``supp_common`` 工具,
自持一个 SQLite(WAL)数据库,独立进程运行。

领域规则(与需求逐条对应):
  * 财务按联考批次登记参与学校(``POST /batches``)与费用单(``POST /bills``);
    每张单有固定编号、应付学校、垫付学校、非负整数分金额。
  * 费用单以**版本**管理:登记即 v1(待双方确认);更正产生新版本,新版本取代
    此前仍待确认的版本(旧待确认版本转 ``superseded``);新版须由应付、垫付
    两所学校分别确认;双方确认前,清算继续沿用上一份已确认版本;从无已确认
    版本的费用单不纳入清算。金额更正为 0 并确认即冲销。
  * 发起一轮清算(``POST /batches/{bid}/rounds``):以发起瞬间最新已确认版本为
    依据,``余额 = 应付额 - 应收额 - 此前实际转出 + 此前实际收到``(实际数取
    银行核实过的付款额);正余额校按编号升序为转出方、负余额校按编号升序为
    接收方,双指针依次冲抵,生成编号固定、方向/金额不可变的轮内指令。
  * 同一 ``request_id`` 重送取回原轮次;``BEGIN IMMEDIATE`` + 批次活动轮门禁
    保证并发发起不会产生重叠指令;上一轮每笔指令在银行侧都终态(全额已付
    ``paid`` 或余款已关 ``closed``)且实付总额已核实后,本轮才置 ``settled``,
    本批才能发起下一轮。
  * 清算端用固定指令号向模拟银行(``BANK_URL``)受理;对"答复丢失/不可达/
    结果未知"一律保持 ``pending_verify`` 并按原编号 ``GET`` 核实:查到即采用
    银行权威状态(已受理/部分已付/全额已付/余款已关与逐笔付款);银行明确
    404 才以同号重新受理。绝不换号重建、绝不把未知当未付、绝不多扣。
    后台线程与 ``POST /reconcile``、``GET /rounds/{id}`` 都会推进核实;
    重启进程后凭 SQLite 中持久的指令号继续核实。

环境变量:``CLEARING_PORT``(默认 8050)、``CLEARING_DB``(默认脚本目录
clearing.db)、``BANK_URL``(默认 http://127.0.0.1:8051)、
``CLEARING_RECONCILE_INTERVAL``(默认 0.7 秒)。
"""
import json
import os
import threading
import time
from collections import defaultdict

from httpsrv import Router, serve
import settlement_common as sc
import supp_common

BASE = os.path.dirname(os.path.abspath(__file__))
DB = os.environ.get('CLEARING_DB', os.path.join(BASE, 'clearing.db'))
PORT = int(os.environ.get('CLEARING_PORT', '8050'))
BANK_URL = os.environ.get('BANK_URL', 'http://127.0.0.1:8051').rstrip('/')
LOOP_INTERVAL = float(os.environ.get('CLEARING_RECONCILE_INTERVAL', '0.7'))
BANK_TIMEOUT = 5.0

PROCESS_LOCK = threading.RLock()   # 串行化本进程写接口(配合 SQLite IMMEDIATE)
WORK_LOCK = threading.Lock()       # 串行化银行核实/派发 pass
_wake = threading.Event()

SCHEMA = """
CREATE TABLE IF NOT EXISTS batches(
    batch_id TEXT PRIMARY KEY, name TEXT, created_at TEXT);
CREATE TABLE IF NOT EXISTS batch_schools(
    batch_id TEXT, school_id TEXT, name TEXT, created_at TEXT,
    PRIMARY KEY(batch_id, school_id));
CREATE TABLE IF NOT EXISTS bills(
    bill_no TEXT PRIMARY KEY, batch_id TEXT NOT NULL,
    payable_school TEXT NOT NULL, advancing_school TEXT NOT NULL,
    created_at TEXT);
CREATE TABLE IF NOT EXISTS bill_versions(
    version_id INTEGER PRIMARY KEY AUTOINCREMENT,
    bill_no TEXT NOT NULL, version_no INTEGER NOT NULL,
    amount_cents INTEGER NOT NULL,
    status TEXT NOT NULL,              -- pending / confirmed / superseded
    created_at TEXT NOT NULL, confirmed_at TEXT,
    UNIQUE(bill_no, version_no));
CREATE TABLE IF NOT EXISTS bill_confirms(
    version_id INTEGER NOT NULL, school_id TEXT NOT NULL,
    confirmed_at TEXT NOT NULL,
    PRIMARY KEY(version_id, school_id));
CREATE TABLE IF NOT EXISTS requests(
    request_id TEXT PRIMARY KEY, op TEXT, code INTEGER,
    response TEXT, created_at TEXT);
CREATE TABLE IF NOT EXISTS rounds(
    round_id INTEGER PRIMARY KEY AUTOINCREMENT,
    batch_id TEXT NOT NULL, round_no INTEGER NOT NULL,
    request_id TEXT NOT NULL, status TEXT NOT NULL,   -- active / settled
    basis_at TEXT, basis_json TEXT, balances_json TEXT, totals_json TEXT,
    created_at TEXT NOT NULL, settled_at TEXT,
    UNIQUE(batch_id, round_no));
CREATE TABLE IF NOT EXISTS transfers(
    transfer_id TEXT PRIMARY KEY,
    round_id INTEGER NOT NULL, batch_id TEXT NOT NULL, seq INTEGER NOT NULL,
    from_school TEXT NOT NULL, to_school TEXT NOT NULL, amount_cents INTEGER NOT NULL,
    bank_state TEXT NOT NULL DEFAULT 'new',
        -- new / pending_verify / accepted / partial / paid / closed
    bank_status TEXT,
    paid_cents INTEGER NOT NULL DEFAULT 0,
    closed_cents INTEGER NOT NULL DEFAULT 0,
    attempts INTEGER NOT NULL DEFAULT 0,   -- 向银行发起受理的次数
    checks INTEGER NOT NULL DEFAULT 0,     -- 向银行查回的次数
    dispatch_error TEXT, last_check_error TEXT,
    created_at TEXT NOT NULL, updated_at TEXT NOT NULL, checked_at TEXT,
    UNIQUE(round_id, seq));
CREATE TABLE IF NOT EXISTS transfer_payments(
    transfer_id TEXT NOT NULL, payment_id TEXT NOT NULL,
    amount_cents INTEGER NOT NULL, seen_at TEXT NOT NULL,
    PRIMARY KEY(transfer_id, payment_id));
CREATE TABLE IF NOT EXISTS transfer_events(
    event_id INTEGER PRIMARY KEY AUTOINCREMENT,
    transfer_id TEXT NOT NULL, kind TEXT NOT NULL, detail TEXT, created_at TEXT);
"""

# 银行状态 → 清算端状态(终态:paid=全额已付,closed=余款已关闭)
STATE_BY_BANK = {'accepted': 'accepted', 'partial': 'partial',
                 'paid': 'paid', 'closed': 'closed'}
TERMINAL_STATES = sc.TERMINAL_STATES


def now():
    return time.strftime('%Y-%m-%dT%H:%M:%S', time.localtime())


def connect():
    return supp_common.connect(DB)


def init():
    supp_common.init_schema(DB, SCHEMA)


r = Router()
r.add('GET', '/health', lambda body: (200, {'ok': True, 'service': 'clearing',
                                            'bank_url': BANK_URL, 'db': DB}))


# ---------------------------------------------------------------- 通用工具

def fetch_request(con, rid):
    row = con.execute('SELECT code, response FROM requests WHERE request_id=?',
                      (rid,)).fetchone()
    if not row:
        return None
    return row['code'], json.loads(row['response'])


def remember(con, rid, op, code, body):
    con.execute('INSERT OR REPLACE INTO requests(request_id, op, code, response, created_at) '
                'VALUES(?,?,?,?,?)',
                (rid, op, code, json.dumps(body, ensure_ascii=False), now()))


def log_event(con, tid, kind, detail=''):
    con.execute('INSERT INTO transfer_events(transfer_id, kind, detail, created_at) '
                'VALUES(?,?,?,?)', (tid, kind, detail, now()))


def require_request_id(body):
    rid = body.get('request_id')
    if not isinstance(rid, str) or not rid:
        raise ValueError('missing request_id')
    return rid


def request_id_or_400(body):
    rid = body.get('request_id')
    if not isinstance(rid, str) or not rid:
        return None, (400, {'error': 'missing request_id'})
    return rid, None


def parse_amount_or_400(body, field='amount_cents'):
    try:
        return sc.parse_cents(body.get(field), field), None
    except ValueError as e:
        return None, (400, {'error': str(e)})


# ---------------------------------------------------------------- 视图

def version_view(con, v):
    confirmers = [row['school_id'] for row in con.execute(
        'SELECT school_id FROM bill_confirms WHERE version_id=? ORDER BY school_id',
        (v['version_id'],))]
    return {
        'version_no': v['version_no'],
        'amount_cents': v['amount_cents'],
        'status': v['status'],
        'confirmed_by': confirmers,
        'created_at': v['created_at'],
        'confirmed_at': v['confirmed_at'],
    }


def bill_view(con, bill):
    versions = con.execute(
        'SELECT * FROM bill_versions WHERE bill_no=? ORDER BY version_no',
        (bill['bill_no'],)).fetchall()
    effective = None
    for v in versions:
        if v['status'] == 'confirmed':
            effective = v  # version_no 升序,最后一个 confirmed 即当前生效版
    return {
        'bill_no': bill['bill_no'],
        'batch_id': bill['batch_id'],
        'payable_school': bill['payable_school'],
        'advancing_school': bill['advancing_school'],
        'created_at': bill['created_at'],
        'effective_version_no': effective['version_no'] if effective else None,
        'effective_amount_cents': effective['amount_cents'] if effective else None,
        'status': 'confirmed' if effective else 'awaiting_confirmation',
        'versions': [version_view(con, v) for v in versions],
    }


def school_rows(con, batch_id):
    return [dict(x) for x in con.execute(
        'SELECT school_id, name, created_at FROM batch_schools '
        'WHERE batch_id=? ORDER BY school_id', (batch_id,))]


def batch_view(con, batch):
    bills = con.execute('SELECT * FROM bills WHERE batch_id=? ORDER BY bill_no',
                        (batch['batch_id'],)).fetchall()
    rounds = con.execute('SELECT round_id, round_no, status, created_at, settled_at '
                         'FROM rounds WHERE batch_id=? ORDER BY round_no',
                         (batch['batch_id'],)).fetchall()
    return {
        'batch_id': batch['batch_id'],
        'name': batch['name'],
        'created_at': batch['created_at'],
        'schools': school_rows(con, batch['batch_id']),
        'bills': [bill_view(con, b) for b in bills],
        'rounds': [dict(x) for x in rounds],
    }


def transfer_view(con, t):
    payments = [dict(p) for p in con.execute(
        'SELECT payment_id, amount_cents, seen_at FROM transfer_payments '
        'WHERE transfer_id=? ORDER BY rowid', (t['transfer_id'],))]
    events = [dict(e) for e in con.execute(
        'SELECT kind, detail, created_at AS at FROM transfer_events '
        'WHERE transfer_id=? ORDER BY event_id', (t['transfer_id'],))]
    return {
        'transfer_id': t['transfer_id'],
        'seq': t['seq'],
        'from_school': t['from_school'],
        'to_school': t['to_school'],
        'amount_cents': t['amount_cents'],
        'bank_state': t['bank_state'],
        'bank_status': t['bank_status'],
        'paid_cents': t['paid_cents'],
        'closed_cents': t['closed_cents'],
        'remaining_cents': t['amount_cents'] - t['paid_cents'] - t['closed_cents'],
        'attempts': t['attempts'],
        'checks': t['checks'],
        'dispatch_error': t['dispatch_error'],
        'last_check_error': t['last_check_error'],
        'created_at': t['created_at'],
        'updated_at': t['updated_at'],
        'checked_at': t['checked_at'],
        'payments': payments,
        'events': events,
    }


def round_view(con, r):
    transfers = con.execute('SELECT * FROM transfers WHERE round_id=? ORDER BY seq',
                            (r['round_id'],)).fetchall()
    return {
        'round_id': r['round_id'],
        'batch_id': r['batch_id'],
        'round_no': r['round_no'],
        'request_id': r['request_id'],
        'status': r['status'],
        'no_transfer': len(transfers) == 0,
        'basis_at': r['basis_at'],
        'basis': json.loads(r['basis_json'] or '[]'),
        'balances': json.loads(r['balances_json'] or '{}'),
        'totals': json.loads(r['totals_json']) if r['totals_json'] else None,
        'created_at': r['created_at'],
        'settled_at': r['settled_at'],
        'transfers': [transfer_view(con, t) for t in transfers],
        'note': '净额全为零,无需转账' if not transfers else None,
    }


# ---------------------------------------------------------------- 批次与学校

def create_batch(body):
    rid, err = request_id_or_400(body)
    if err:
        return err
    bid = body.get('batch_id')
    if not sc.valid_id(bid):
        return 400, {'error': 'missing/invalid batch_id'}
    name = body.get('name') or bid
    raw_schools = body.get('schools') or []
    if not isinstance(raw_schools, list) or not raw_schools:
        return 400, {'error': 'schools must be a non-empty list'}
    schools = []
    seen = set()
    for item in raw_schools:
        if isinstance(item, str):
            sid, sname = item, item
        elif isinstance(item, dict):
            sid, sname = item.get('school_id'), item.get('name') or item.get('school_id')
        else:
            return 400, {'error': 'bad school entry: %r' % (item,)}
        if not sc.valid_id(sid) or sid in seen:
            return 400, {'error': 'invalid/duplicate school_id: %r' % (sid,)}
        seen.add(sid)
        schools.append((sid, sname))

    with PROCESS_LOCK:
        con = connect()
        try:
            old = fetch_request(con, rid)
            if old:
                return old
            con.execute('BEGIN IMMEDIATE')
            try:
                exists = con.execute('SELECT batch_id FROM batches WHERE batch_id=?',
                                     (bid,)).fetchone()
                if exists:
                    con.execute('ROLLBACK')
                    return 409, {'error': 'batch already exists: %s' % bid}
                ts = now()
                con.execute('INSERT INTO batches(batch_id, name, created_at) VALUES(?,?,?)',
                            (bid, name, ts))
                for sid, sname in schools:
                    con.execute(
                        'INSERT INTO batch_schools(batch_id, school_id, name, created_at) '
                        'VALUES(?,?,?,?)', (bid, sid, sname, ts))
                batch = con.execute('SELECT * FROM batches WHERE batch_id=?', (bid,)).fetchone()
                resp = batch_view(con, batch)
                remember(con, rid, 'create_batch', 200, resp)
                con.execute('COMMIT')
                return 200, resp
            except Exception:
                if con.in_transaction:
                    con.execute('ROLLBACK')
                raise
        finally:
            con.close()


r.add('POST', '/batches', create_batch)


def get_batch(body, batch_id):
    con = connect()
    try:
        batch = con.execute('SELECT * FROM batches WHERE batch_id=?', (batch_id,)).fetchone()
        if not batch:
            return 404, {'error': 'unknown batch: %s' % batch_id}
        return 200, batch_view(con, batch)
    finally:
        con.close()


r.add('GET', '/batches/{batch_id}', get_batch)


# ---------------------------------------------------------------- 费用单与版本

def _load_batch_school(con, bid, sid):
    return con.execute('SELECT 1 FROM batch_schools WHERE batch_id=? AND school_id=?',
                       (bid, sid)).fetchone()


def create_bill(body):
    rid, err = request_id_or_400(body)
    if err:
        return err
    bid = body.get('batch_id')
    bill_no = body.get('bill_no')
    payable = body.get('payable_school')
    advancing = body.get('advancing_school')
    if not sc.valid_id(bill_no):
        return 400, {'error': 'missing/invalid bill_no'}
    if not sc.valid_id(bid):
        return 400, {'error': 'missing/invalid batch_id'}
    if not sc.valid_id(payable) or not sc.valid_id(advancing):
        return 400, {'error': 'missing/invalid payable_school or advancing_school'}
    if payable == advancing:
        return 400, {'error': 'payable_school and advancing_school must differ'}
    amount, err = parse_amount_or_400(body)
    if err:
        return err

    with PROCESS_LOCK:
        con = connect()
        try:
            old = fetch_request(con, rid)
            if old:
                return old
            con.execute('BEGIN IMMEDIATE')
            try:
                batch = con.execute('SELECT * FROM batches WHERE batch_id=?', (bid,)).fetchone()
                if not batch:
                    con.execute('ROLLBACK')
                    return 404, {'error': 'unknown batch: %s' % bid}
                if not _load_batch_school(con, bid, payable) or \
                        not _load_batch_school(con, bid, advancing):
                    con.execute('ROLLBACK')
                    return 400, {'error': 'both parties must be registered schools of the batch'}
                if con.execute('SELECT 1 FROM bills WHERE bill_no=?', (bill_no,)).fetchone():
                    con.execute('ROLLBACK')
                    return 409, {'error': 'bill_no already exists: %s' % bill_no}
                ts = now()
                con.execute('INSERT INTO bills(bill_no, batch_id, payable_school, '
                            'advancing_school, created_at) VALUES(?,?,?,?,?)',
                            (bill_no, bid, payable, advancing, ts))
                con.execute('INSERT INTO bill_versions(bill_no, version_no, amount_cents, '
                            'status, created_at) VALUES(?,1,?,\'pending\',?)',
                            (bill_no, amount, ts))
                bill = con.execute('SELECT * FROM bills WHERE bill_no=?', (bill_no,)).fetchone()
                resp = bill_view(con, bill)
                remember(con, rid, 'create_bill', 200, resp)
                con.execute('COMMIT')
                return 200, resp
            except Exception:
                if con.in_transaction:
                    con.execute('ROLLBACK')
                raise
        finally:
            con.close()


r.add('POST', '/bills', create_bill)


def get_bill(body, bill_no):
    con = connect()
    try:
        bill = con.execute('SELECT * FROM bills WHERE bill_no=?', (bill_no,)).fetchone()
        if not bill:
            return 404, {'error': 'unknown bill: %s' % bill_no}
        return 200, bill_view(con, bill)
    finally:
        con.close()


r.add('GET', '/bills/{bill_no}', get_bill)


def correct_bill(body, bill_no):
    """同一费用单的更正:新金额生成新版本;取代此前待确认版本。"""
    rid, err = request_id_or_400(body)
    if err:
        return err
    amount, err = parse_amount_or_400(body)  # 允许 0(冲销)
    if err:
        return err

    with PROCESS_LOCK:
        con = connect()
        try:
            old = fetch_request(con, rid)
            if old:
                return old
            con.execute('BEGIN IMMEDIATE')
            try:
                bill = con.execute('SELECT * FROM bills WHERE bill_no=?', (bill_no,)).fetchone()
                if not bill:
                    con.execute('ROLLBACK')
                    return 404, {'error': 'unknown bill: %s' % bill_no}
                latest = con.execute(
                    'SELECT COALESCE(MAX(version_no),0) AS n FROM bill_versions '
                    'WHERE bill_no=?', (bill_no,)).fetchone()['n']
                new_no = latest + 1
                # 新版本取代此前所有仍待确认的版本(正常至多一个)
                superseded = [v['version_no'] for v in con.execute(
                    "SELECT version_no FROM bill_versions WHERE bill_no=? AND status='pending' "
                    'ORDER BY version_no', (bill_no,)).fetchall()]
                con.execute("UPDATE bill_versions SET status='superseded' "
                            "WHERE bill_no=? AND status='pending'", (bill_no,))
                ts = now()
                con.execute('INSERT INTO bill_versions(bill_no, version_no, amount_cents, '
                            'status, created_at) VALUES(?,?,?,\'pending\',?)',
                            (bill_no, new_no, amount, ts))
                bill = con.execute('SELECT * FROM bills WHERE bill_no=?', (bill_no,)).fetchone()
                resp = bill_view(con, bill)
                resp['correction'] = {'new_version_no': new_no,
                                       'superseded_versions': superseded}
                remember(con, rid, 'correct_bill', 200, resp)
                con.execute('COMMIT')
                return 200, resp
            except Exception:
                if con.in_transaction:
                    con.execute('ROLLBACK')
                raise
        finally:
            con.close()


r.add('POST', '/bills/{bill_no}/corrections', correct_bill)


def confirm_bill(body, bill_no):
    """应付/垫付学校分别确认某版本(默认最新版本);双方齐 → 该版本 confirmed。"""
    rid, err = request_id_or_400(body)
    if err:
        return err
    sid = body.get('school_id')
    version_no = body.get('version_no')
    if not sc.valid_id(sid):
        return 400, {'error': 'missing/invalid school_id'}
    if version_no is not None and (isinstance(version_no, bool)
                                   or not isinstance(version_no, int)):
        return 400, {'error': 'version_no must be integer'}

    with PROCESS_LOCK:
        con = connect()
        try:
            old = fetch_request(con, rid)
            if old:
                return old
            con.execute('BEGIN IMMEDIATE')
            try:
                bill = con.execute('SELECT * FROM bills WHERE bill_no=?', (bill_no,)).fetchone()
                if not bill:
                    con.execute('ROLLBACK')
                    return 404, {'error': 'unknown bill: %s' % bill_no}
                if sid not in (bill['payable_school'], bill['advancing_school']):
                    con.execute('ROLLBACK')
                    return 403, {'error': 'school %s is not a party of bill %s'
                                          % (sid, bill_no)}
                if version_no is None:
                    v = con.execute('SELECT * FROM bill_versions WHERE bill_no=? '
                                    'ORDER BY version_no DESC LIMIT 1',
                                    (bill_no,)).fetchone()
                else:
                    v = con.execute('SELECT * FROM bill_versions WHERE bill_no=? AND version_no=?',
                                    (bill_no, version_no)).fetchone()
                if not v:
                    con.execute('ROLLBACK')
                    return 404, {'error': 'version not found: %s v%s' % (bill_no, version_no)}
                if v['status'] == 'superseded':
                    con.execute('ROLLBACK')
                    return 409, {'error': 'version %s has been superseded; confirm the '
                                          'latest version instead' % v['version_no']}
                already = con.execute(
                    'SELECT 1 FROM bill_confirms WHERE version_id=? AND school_id=?',
                    (v['version_id'], sid)).fetchone()
                if not already:
                    con.execute('INSERT INTO bill_confirms(version_id, school_id, confirmed_at) '
                                'VALUES(?,?,?)', (v['version_id'], sid, now()))
                # 两所学校都确认 → 版本生效(若该版本此前已 confirmed 也幂等)
                cnt = con.execute('SELECT COUNT(*) AS n FROM bill_confirms '
                                  'WHERE version_id=?', (v['version_id'],)).fetchone()['n']
                parties = {bill['payable_school'], bill['advancing_school']}
                confirers = {row['school_id'] for row in con.execute(
                    'SELECT school_id FROM bill_confirms WHERE version_id=?',
                    (v['version_id'],)).fetchall()}
                became_confirmed = False
                if v['status'] == 'pending' and parties <= confirers and cnt >= 2:
                    con.execute("UPDATE bill_versions SET status='confirmed', confirmed_at=? "
                                'WHERE version_id=?', (now(), v['version_id']))
                    became_confirmed = True
                bill = con.execute('SELECT * FROM bills WHERE bill_no=?', (bill_no,)).fetchone()
                resp = bill_view(con, bill)
                resp['confirmation'] = {'version_no': v['version_no'],
                                        'school_id': sid,
                                        'already_confirmed': bool(already),
                                        'version_became_confirmed': became_confirmed}
                remember(con, rid, 'confirm_bill', 200, resp)
                con.execute('COMMIT')
                return 200, resp
            except Exception:
                if con.in_transaction:
                    con.execute('ROLLBACK')
                raise
        finally:
            con.close()


r.add('POST', '/bills/{bill_no}/confirm', confirm_bill)


# ---------------------------------------------------------------- 余额与轮次

def confirmed_basis(con, batch_id):
    """发起瞬间的费用依据:每张单取最新一个 confirmed 版本;无则不纳入。"""
    bills = con.execute('SELECT * FROM bills WHERE batch_id=? ORDER BY bill_no',
                        (batch_id,)).fetchall()
    basis = []
    for b in bills:
        v = con.execute("SELECT * FROM bill_versions WHERE bill_no=? AND status='confirmed' "
                        'ORDER BY version_no DESC LIMIT 1', (b['bill_no'],)).fetchone()
        if v:
            basis.append({'bill_no': b['bill_no'],
                          'version_no': v['version_no'],
                          'amount_cents': v['amount_cents'],
                          'payable_school': b['payable_school'],
                          'advancing_school': b['advancing_school']})
    return basis


def compute_balances(con, batch_id, basis, before_round_no):
    """题目公式。实际转出/收到只累计**此前轮次**指令的银行核实实付额。"""
    schools = [row['school_id'] for row in con.execute(
        'SELECT school_id FROM batch_schools WHERE batch_id=? ORDER BY school_id',
        (batch_id,))]
    payable = defaultdict(int)
    receivable = defaultdict(int)
    for item in basis:
        payable[item['payable_school']] += item['amount_cents']
        receivable[item['advancing_school']] += item['amount_cents']
    paid_out = defaultdict(int)
    received_in = defaultdict(int)
    for t in con.execute(
            'SELECT t.from_school AS f, t.to_school AS to_s, t.paid_cents AS paid '
            'FROM transfers t JOIN rounds rd ON rd.round_id = t.round_id '
            'WHERE t.batch_id=? AND rd.round_no < ?', (batch_id, before_round_no)):
        paid_out[t['f']] += t['paid']
        received_in[t['to_s']] += t['paid']
    balances, detail = {}, {}
    for s in schools:
        bal = (payable.get(s, 0) - receivable.get(s, 0)
               - paid_out.get(s, 0) + received_in.get(s, 0))
        balances[s] = bal
        detail[s] = {'payable_cents': payable.get(s, 0),
                     'receivable_cents': receivable.get(s, 0),
                     'paid_out_cents': paid_out.get(s, 0),
                     'received_in_cents': received_in.get(s, 0),
                     'balance_cents': bal}
    return balances, detail


def balances_preview(body, batch_id):
    """查询当前投影余额(含进行中轮次的已核实付款),并给出冲抵预览。"""
    con = connect()
    try:
        batch = con.execute('SELECT * FROM batches WHERE batch_id=?', (batch_id,)).fetchone()
        if not batch:
            return 404, {'error': 'unknown batch: %s' % batch_id}
        basis = confirmed_basis(con, batch_id)
        schools = [row['school_id'] for row in con.execute(
            'SELECT school_id FROM batch_schools WHERE batch_id=? ORDER BY school_id',
            (batch_id,))]
        payable = defaultdict(int)
        receivable = defaultdict(int)
        for item in basis:
            payable[item['payable_school']] += item['amount_cents']
            receivable[item['advancing_school']] += item['amount_cents']
        paid_out, received_in = defaultdict(int), defaultdict(int)
        for t in con.execute('SELECT from_school AS f, to_school AS to_s, paid_cents AS paid '
                             'FROM transfers WHERE batch_id=?', (batch_id,)):
            paid_out[t['f']] += t['paid']
            received_in[t['to_s']] += t['paid']
        balances = {}
        for s in schools:
            balances[s] = (payable.get(s, 0) - receivable.get(s, 0)
                           - paid_out.get(s, 0) + received_in.get(s, 0))
        return 200, {'batch_id': batch_id, 'basis': basis,
                     'school_balances': {s: {
                         'payable_cents': payable.get(s, 0),
                         'receivable_cents': receivable.get(s, 0),
                         'paid_out_cents': paid_out.get(s, 0),
                         'received_in_cents': received_in.get(s, 0),
                         'balance_cents': balances[s]} for s in schools},
                     'projected_transfers': sc.net_transfers(balances)}
    finally:
        con.close()


r.add('GET', '/batches/{batch_id}/balances', balances_preview)


def list_rounds(body, batch_id):
    con = connect()
    try:
        batch = con.execute('SELECT 1 FROM batches WHERE batch_id=?', (batch_id,)).fetchone()
        if not batch:
            return 404, {'error': 'unknown batch: %s' % batch_id}
        rows = con.execute('SELECT * FROM rounds WHERE batch_id=? ORDER BY round_no',
                           (batch_id,)).fetchall()
        return 200, {'batch_id': batch_id,
                     'rounds': [round_view(con, r) for r in rows]}
    finally:
        con.close()


r.add('GET', '/batches/{batch_id}/rounds', list_rounds)


def create_round(body, batch_id):
    rid, err = request_id_or_400(body)
    if err:
        return err
    with PROCESS_LOCK:
        con = connect()
        try:
            old = fetch_request(con, rid)
            if old:
                return old
            con.execute('BEGIN IMMEDIATE')
            try:
                batch = con.execute('SELECT * FROM batches WHERE batch_id=?',
                                    (batch_id,)).fetchone()
                if not batch:
                    con.execute('ROLLBACK')
                    return 404, {'error': 'unknown batch: %s' % batch_id}
                last = con.execute('SELECT * FROM rounds WHERE batch_id=? '
                                   'ORDER BY round_no DESC LIMIT 1', (batch_id,)).fetchone()
                if last and last['status'] == 'active':
                    con.execute('ROLLBACK')
                    return 409, {'error': 'round_in_progress: this batch already has an '
                                          'active round; next round is allowed only after '
                                          'every instruction is terminal and the final '
                                          'paid total is reconciled',
                                 'batch_id': batch_id,
                                 'round_id': last['round_id'],
                                 'round_no': last['round_no']}
                round_no = (last['round_no'] + 1) if last else 1
                basis = confirmed_basis(con, batch_id)
                balances, detail = compute_balances(con, batch_id, basis, round_no)
                plan = sc.net_transfers(balances)
                ts = now()
                cur = con.execute(
                    'INSERT INTO rounds(batch_id, round_no, request_id, status, basis_at, '
                    'basis_json, balances_json, totals_json, created_at) '
                    'VALUES(?,?,?,?,?,?,?,?,?)',
                    (batch_id, round_no, rid, 'active', ts,
                     json.dumps(basis, ensure_ascii=False),
                     json.dumps(balances, ensure_ascii=False), None, ts))
                round_id = cur.lastrowid
                for seq, item in enumerate(plan, start=1):
                    tid = sc.round_transfer_id(batch_id, round_no, seq)
                    con.execute(
                        'INSERT INTO transfers(transfer_id, round_id, batch_id, seq, '
                        'from_school, to_school, amount_cents, bank_state, created_at, '
                        'updated_at) VALUES(?,?,?,?,?,?,?,\'new\',?,?)',
                        (tid, round_id, batch_id, seq, item['from_school'],
                         item['to_school'], item['amount_cents'], ts, ts))
                    log_event(con, tid, 'round_created',
                              'round_no=%d seq=%d' % (round_no, seq))
                if not plan:
                    totals = {'transfer_count': 0, 'instruction_total_cents': 0,
                              'paid_total_cents': 0, 'closed_total_cents': 0}
                    con.execute("UPDATE rounds SET status='settled', settled_at=?, "
                                'totals_json=? WHERE round_id=?',
                                (ts, json.dumps(totals), round_id))
                rrow = con.execute('SELECT * FROM rounds WHERE round_id=?', (round_id,)).fetchone()
                resp = round_view(con, rrow)
                remember(con, rid, 'create_round', 200, resp)
                con.execute('COMMIT')
                _wake.set()
                return 200, resp
            except Exception:
                if con.in_transaction:
                    con.execute('ROLLBACK')
                raise
        finally:
            con.close()


r.add('POST', '/batches/{batch_id}/rounds', create_round)


def get_round(body, round_id):
    # 查询即核实:顺带推进一次银行核实(与后台线程同一把 WORK_LOCK 串行)
    try:
        reconcile_once()
    except Exception as e:
        print('get_round reconcile error: %s' % e)
    con = connect()
    try:
        r = con.execute('SELECT * FROM rounds WHERE round_id=?', (round_id,)).fetchone()
        if not r:
            return 404, {'error': 'unknown round: %s' % round_id}
        return 200, round_view(con, r)
    finally:
        con.close()


r.add('GET', '/rounds/{round_id}', get_round)


def request_get(body, request_id):
    con = connect()
    try:
        found = fetch_request(con, request_id)
        if not found:
            return 404, {'error': 'unknown request_id'}
        code, resp = found
        return code, {'request_id': request_id, 'code': code, 'response': resp}
    finally:
        con.close()


r.add('GET', '/requests/{request_id}', request_get)


# ---------------------------------------------------------------- 银行核实

def _bank_post(path, payload):
    return supp_common.post_json(BANK_URL + path, payload, timeout=BANK_TIMEOUT)


def _bank_get(path):
    return supp_common.get_json(BANK_URL + path, timeout=BANK_TIMEOUT)


def _apply_bank_view(con, t, view, source):
    """把银行权威状态落到本地;调用方负责短事务。返回状态是否发生迁移。"""
    old_state = t['bank_state']
    new_state = STATE_BY_BANK.get(view.get('status'))
    if new_state is None:
        con.execute('UPDATE transfers SET checks=checks+1, last_check_error=?, checked_at=? '
                    'WHERE transfer_id=?',
                    ('unrecognized bank status: %r' % view.get('status'), now(),
                     t['transfer_id']))
        return False
    for p in view.get('payments', []):
        con.execute(
            'INSERT OR IGNORE INTO transfer_payments(transfer_id, payment_id, amount_cents, '
            'seen_at) VALUES(?,?,?,?)',
            (t['transfer_id'], p['payment_id'], p['amount_cents'], now()))
    con.execute(
        'UPDATE transfers SET bank_state=?, bank_status=?, paid_cents=?, closed_cents=?, '
        'checks=checks+1, last_check_error=NULL, checked_at=?, updated_at=? '
        'WHERE transfer_id=?',
        (new_state, view.get('status'), view.get('paid_cents', 0),
         view.get('closed_cents', 0), now(), now(), t['transfer_id']))
    if old_state != new_state:
        kind = 'verified_' + new_state
        detail = '%s paid=%s closed=%s' % (source, view.get('paid_cents', 0),
                                          view.get('closed_cents', 0))
        log_event(con, t['transfer_id'], kind, detail)
    return old_state != new_state


def dispatch_transfer(con, t):
    """用固定编号向银行受理;答复丢失/不可达只记 pending_verify,绝不换号。"""
    tid = t['transfer_id']
    st, resp = _bank_post('/transfers', {
        'transfer_id': tid,
        'from_school': t['from_school'],
        'to_school': t['to_school'],
        'amount_cents': t['amount_cents']})
    ts = now()
    # 银行对新受理返回 201,对同号重送(幂等)返回 200;两者都表示已受理。
    if st in (200, 201) and isinstance(resp, dict) \
            and resp.get('transfer_id') == tid and 'status' in resp:
        con.execute('BEGIN IMMEDIATE')
        try:
            cur = con.execute('SELECT * FROM transfers WHERE transfer_id=?', (tid,)).fetchone()
            _apply_bank_view(con, cur, resp,
                             'create_response%s' % ('(idempotent)' if resp.get('idempotent') else ''))
            con.execute('UPDATE transfers SET attempts=attempts+1, dispatch_error=NULL, '
                        'updated_at=? WHERE transfer_id=?', (ts, tid))
            log_event(con, tid, 'dispatch_accepted',
                      'bank status=%s' % resp.get('status'))
            con.execute('COMMIT')
        except Exception:
            if con.in_transaction:
                con.execute('ROLLBACK')
            raise
        return
    # 结果不明:连接失败/超时/断连/5xx/异常响应。银行可能已受理也可能没有,
    # 一律 pending_verify,随后由查回阶段用原编号核实。
    detail = (resp or {}).get('error') if isinstance(resp, dict) else 'bad response'
    if st is not None:
        detail = 'HTTP %s: %s' % (st, detail)
    con.execute('BEGIN IMMEDIATE')
    try:
        con.execute("UPDATE transfers SET bank_state='pending_verify', attempts=attempts+1, "
                    'dispatch_error=?, updated_at=? WHERE transfer_id=?',
                    ('%s @%s' % (detail, ts), ts, tid))
        log_event(con, tid, 'dispatch_unknown', detail or 'no response')
        con.execute('COMMIT')
    except Exception:
        if con.in_transaction:
            con.execute('ROLLBACK')
        raise


def verify_transfer(con, t):
    """按固定编号查回原指令,区分已受理/实付/关余;404 才判定银行从未受理。"""
    tid = t['transfer_id']
    st, resp = _bank_get('/transfers/' + tid)
    if st == 200 and isinstance(resp, dict) and resp.get('transfer_id') == tid \
            and 'status' in resp:
        con.execute('BEGIN IMMEDIATE')
        try:
            cur = con.execute('SELECT * FROM transfers WHERE transfer_id=?', (tid,)).fetchone()
            _apply_bank_view(con, cur, resp, 'poll')
            con.execute('COMMIT')
        except Exception:
            if con.in_transaction:
                con.execute('ROLLBACK')
            raise
        return
    if st == 404:
        # 银行可达且明确没有这条固定编号指令 → 此前受理未落地,回到 new 以同号重发
        con.execute('BEGIN IMMEDIATE')
        try:
            con.execute("UPDATE transfers SET bank_state='new', last_check_error=NULL, "
                        'checked_at=? WHERE transfer_id=?', (now(), tid))
            log_event(con, tid, 'bank_missing_redispatch', 'bank 404; reuse same id')
            con.execute('COMMIT')
        except Exception:
            if con.in_transaction:
                con.execute('ROLLBACK')
            raise
        return
    # 不可达/超时/5xx:未知结果,保持现状,绝不按未付款处理、绝不重建指令
    detail = (resp or {}).get('error') if isinstance(resp, dict) else 'bad response'
    if st is not None:
        detail = 'HTTP %s: %s' % (st, detail)
    con.execute('UPDATE transfers SET checks=checks+1, last_check_error=?, checked_at=? '
                 'WHERE transfer_id=?', ('%s @%s' % (detail, now()), now(), tid))


def settle_rounds(con):
    """全部指令终态(paid/closed)且状态均来自银行查回 → 轮次核清 settled。"""
    for r in con.execute("SELECT * FROM rounds WHERE status='active' ORDER BY round_id").fetchall():
        agg = con.execute(
            'SELECT COUNT(*) AS n, COALESCE(SUM(amount_cents),0) AS amt, '
            'COALESCE(SUM(paid_cents),0) AS paid, COALESCE(SUM(closed_cents),0) AS closed, '
            "COALESCE(SUM(CASE WHEN bank_state IN ('paid','closed') THEN 1 ELSE 0 END),0) "
            'AS terminal FROM transfers WHERE round_id=?', (r['round_id'],)).fetchone()
        if agg['n'] == 0 or agg['terminal'] != agg['n']:
            continue
        totals = {'transfer_count': agg['n'],
                  'instruction_total_cents': agg['amt'],
                  'paid_total_cents': agg['paid'],
                  'closed_total_cents': agg['closed']}
        con.execute('BEGIN IMMEDIATE')
        con.execute("UPDATE rounds SET status='settled', settled_at=?, totals_json=? "
                    "WHERE round_id=? AND status='active'",
                    (now(), json.dumps(totals, ensure_ascii=False), r['round_id']))
        con.execute('COMMIT')


def reconcile_once():
    """一轮完整的 派发 → 查回 → 结轮;可由后台线程、/reconcile、GET 轮次触发。"""
    with WORK_LOCK:
        con = connect()
        try:
            for t in con.execute(
                    "SELECT * FROM transfers WHERE bank_state='new' ORDER BY transfer_id"
            ).fetchall():
                dispatch_transfer(con, t)
            for t in con.execute(
                    "SELECT * FROM transfers WHERE bank_state IN "
                    "('pending_verify','accepted','partial') ORDER BY transfer_id").fetchall():
                verify_transfer(con, t)
            settle_rounds(con)
            summary = [dict(r) for r in con.execute(
                "SELECT round_id, batch_id, round_no, status FROM rounds ORDER BY round_id")]
            return {'ok': True, 'at': now(), 'rounds': summary}
        finally:
            con.close()


def reconcile_endpoint(body):
    return 200, reconcile_once()


r.add('POST', '/reconcile', reconcile_endpoint)


# ---------------------------------------------------------------- 后台线程

def background_loop():
    while True:
        try:
            reconcile_once()
        except Exception as e:
            print('clearing background reconcile error: %s: %s'
                  % (type(e).__name__, e), flush=True)
        time.sleep(LOOP_INTERVAL)


def main():
    init()
    threading.Thread(target=background_loop, daemon=True).start()
    print('clearing service on http://127.0.0.1:%d db=%s bank=%s'
          % (PORT, DB, BANK_URL), flush=True)
    serve(r, PORT)


if __name__ == '__main__':
    main()
