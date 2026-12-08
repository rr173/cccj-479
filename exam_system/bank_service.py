#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""模拟银行(独立运行、SQLite 持久保存付款状态,仅标准库)。

它是清算端唯一的资金通道,故意模拟真实支付链路的不可靠:

* ``POST /transfers`` 受理**固定编号**的转账指令;同一 ``transfer_id`` 重送
  永远返回同一条指令(幂等),不会重复建单;
* ``POST /transfers/{id}/pay`` 支持**分次支付**,每笔付款带 ``payment_id``,
  同一付款编号重复到达只入账一次(迟到/重复进度的幂等落点);
* ``POST /transfers/{id}/close`` 关闭未付部分(余款核销),指令进入终态
  ``closed``,此后不能再付款;
* ``GET /transfers/{id}`` 查回办理结果(已受理/部分已付/全额已付/余款已关闭
  及逐笔付款);
* 测试钩子 ``POST /admin/faults`` 可让指定指令"受理落库后来不及答复"
  (连接被直接关闭,客户端看到断连),用于演练清算端的结果核实。

付款状态全部在 ``BANK_DB``(默认同目录 mock_bank.db)的 SQLite WAL 中,
重启进程后原样保留。

环境变量:``BANK_PORT``(默认 8051)、``BANK_DB``(默认脚本目录 mock_bank.db)。
"""
import json
import os
import re
import socket
import sqlite3
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

BASE = os.path.dirname(os.path.abspath(__file__))
DB = os.environ.get('BANK_DB', os.path.join(BASE, 'mock_bank.db'))
PORT = int(os.environ.get('BANK_PORT', '8051'))

# 本服务刻意只依赖标准库,可独立拷贝/运行(付款状态在 BANK_DB 的 SQLite 中持久)。
ID_RE = re.compile(r'^[A-Za-z0-9][A-Za-z0-9_\-]{0,127}$')


def valid_id(value):
    return isinstance(value, str) and bool(ID_RE.match(value))


def parse_cents(value, field='amount_cents'):
    """金额必须是非负整数分(拒绝 bool/float/字符串/负数)。"""
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError('%s 必须是非负整数(单位:分)' % field)
    if value < 0:
        raise ValueError('%s 必须是非负整数(单位:分)' % field)
    return value

SCHEMA = """
CREATE TABLE IF NOT EXISTS instructions(
    transfer_id TEXT PRIMARY KEY,
    from_school TEXT NOT NULL,
    to_school TEXT NOT NULL,
    amount_cents INTEGER NOT NULL,
    status TEXT NOT NULL,              -- accepted / partial / paid / closed
    paid_cents INTEGER NOT NULL DEFAULT 0,
    closed_cents INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS payments(
    payment_id TEXT PRIMARY KEY,
    transfer_id TEXT NOT NULL,
    amount_cents INTEGER NOT NULL,
    seq INTEGER NOT NULL,
    created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_payments_transfer ON payments(transfer_id, seq);
"""

DB_LOCK = threading.RLock()
# 故障注入(仅进程内、一次性):drop_accept 中的指令在创建落库后直接断连不答复。
FAULTS = {'drop_accept': set()}
FAULT_LOCK = threading.Lock()

ROUTE_RE = re.compile(r'^/transfers/(?P<tid>[A-Za-z0-9_\-]+)(?P<tail>/pay|/close)?$')


def now():
    return time.strftime('%Y-%m-%dT%H:%M:%S', time.localtime())


def connect():
    con = sqlite3.connect(DB, timeout=15, isolation_level=None)
    con.row_factory = sqlite3.Row
    con.execute('PRAGMA journal_mode=WAL')
    con.execute('PRAGMA foreign_keys=ON')
    return con


def init():
    con = connect()
    try:
        for st in SCHEMA.strip().split(';'):
            if st.strip():
                con.execute(st)
    finally:
        con.close()


class ApiError(Exception):
    def __init__(self, code, obj):
        super().__init__(obj.get('error', 'api error'))
        self.code = code
        self.obj = obj


class DropReply(Exception):
    """指令已落库,但受理答复来不及发出(模拟丢答复)。"""


def instruction_view(con, row, idempotent=False):
    pays = [dict(p) for p in con.execute(
        'SELECT payment_id, transfer_id, amount_cents, seq, created_at '
        'FROM payments WHERE transfer_id=? ORDER BY seq', (row['transfer_id'],))]
    remaining = row['amount_cents'] - row['paid_cents'] - row['closed_cents']
    view = {
        'transfer_id': row['transfer_id'],
        'from_school': row['from_school'],
        'to_school': row['to_school'],
        'amount_cents': row['amount_cents'],
        'status': row['status'],
        'paid_cents': row['paid_cents'],
        'closed_cents': row['closed_cents'],
        'remaining_cents': remaining,
        'payments': pays,
        'created_at': row['created_at'],
        'updated_at': row['updated_at'],
    }
    if idempotent:
        view['idempotent'] = True
    return view


# ---------------------------------------------------------------- 业务操作

def create_transfer(body):
    tid = body.get('transfer_id')
    if not valid_id(tid):
        raise ApiError(400, {'error': 'missing/invalid transfer_id'})
    from_s = body.get('from_school')
    to_s = body.get('to_school')
    if not valid_id(from_s) or not valid_id(to_s) or from_s == to_s:
        raise ApiError(400, {'error': 'invalid from_school/to_school'})
    try:
        amount = parse_cents(body.get('amount_cents'), 'amount_cents')
    except ValueError as e:
        raise ApiError(400, {'error': str(e)})
    if amount <= 0:
        raise ApiError(400, {'error': 'amount_cents must be positive'})

    con = connect()
    try:
        with DB_LOCK:
            con.execute('BEGIN IMMEDIATE')
            row = con.execute('SELECT * FROM instructions WHERE transfer_id=?',
                              (tid,)).fetchone()
            if row:
                con.execute('COMMIT')
                return 200, instruction_view(con, row, idempotent=True)
            ts = now()
            con.execute(
                'INSERT INTO instructions(transfer_id, from_school, to_school, '
                'amount_cents, status, paid_cents, closed_cents, created_at, updated_at) '
                'VALUES(?,?,?,?,?,0,0,?,?)',
                (tid, from_s, to_s, amount, 'accepted', ts, ts))
            con.execute('COMMIT')
        # 故障钩子:受理已持久化,但答复不发出(一次性,触发即解除武装)
        with FAULT_LOCK:
            armed = tid in FAULTS['drop_accept']
            if armed:
                FAULTS['drop_accept'].discard(tid)
        if armed:
            raise DropReply(tid)
        row = con.execute('SELECT * FROM instructions WHERE transfer_id=?', (tid,)).fetchone()
        return 201, instruction_view(con, row)
    except ApiError:
        raise
    except Exception:
        if con.in_transaction:
            con.execute('ROLLBACK')
        raise
    finally:
        con.close()


def list_transfers():
    con = connect()
    try:
        rows = con.execute('SELECT * FROM instructions ORDER BY created_at, transfer_id').fetchall()
        return 200, {'transfers': [instruction_view(con, r) for r in rows],
                      'count': len(rows)}
    finally:
        con.close()


def get_transfer(tid):
    con = connect()
    try:
        row = con.execute('SELECT * FROM instructions WHERE transfer_id=?', (tid,)).fetchone()
        if not row:
            return 404, {'error': 'transfer not found: %s' % tid}
        return 200, instruction_view(con, row)
    finally:
        con.close()


def pay_transfer(tid, body):
    pid = body.get('payment_id')
    if not valid_id(pid):
        raise ApiError(400, {'error': 'missing/invalid payment_id'})
    try:
        amount = parse_cents(body.get('amount_cents'), 'amount_cents')
    except ValueError as e:
        raise ApiError(400, {'error': str(e)})
    if amount <= 0:
        raise ApiError(400, {'error': 'payment amount must be positive'})

    con = connect()
    try:
        with DB_LOCK:
            con.execute('BEGIN IMMEDIATE')
            row = con.execute('SELECT * FROM instructions WHERE transfer_id=?',
                              (tid,)).fetchone()
            if not row:
                con.execute('ROLLBACK')
                raise ApiError(404, {'error': 'transfer not found: %s' % tid})
            if row['status'] == 'closed':
                con.execute('ROLLBACK')
                raise ApiError(409, {'error': 'instruction closed; unpaid part was closed',
                                     'transfer_id': tid,
                                     'paid_cents': row['paid_cents'],
                                     'closed_cents': row['closed_cents']})
            dup = con.execute('SELECT * FROM payments WHERE payment_id=?', (pid,)).fetchone()
            if dup:
                # 同一付款进度重复到达:不重复入账,回当前结果
                con.execute('COMMIT')
                return 200, instruction_view(con, row, idempotent=True)
            remaining = row['amount_cents'] - row['paid_cents'] - row['closed_cents']
            if amount > remaining:
                con.execute('ROLLBACK')
                raise ApiError(409, {'error': 'payment %d exceeds remaining %d'
                                              % (amount, remaining),
                                     'remaining_cents': remaining})
            seq = con.execute(
                'SELECT COALESCE(MAX(seq),0)+1 AS n FROM payments WHERE transfer_id=?',
                (tid,)).fetchone()['n']
            ts = now()
            con.execute(
                'INSERT INTO payments(payment_id, transfer_id, amount_cents, seq, created_at) '
                'VALUES(?,?,?,?,?)', (pid, tid, amount, seq, ts))
            paid = row['paid_cents'] + amount
            status = 'paid' if paid >= row['amount_cents'] else 'partial'
            con.execute('UPDATE instructions SET paid_cents=?, status=?, updated_at=? '
                        'WHERE transfer_id=?', (paid, status, ts, tid))
            con.execute('COMMIT')
        row = con.execute('SELECT * FROM instructions WHERE transfer_id=?', (tid,)).fetchone()
        return 200, instruction_view(con, row)
    except ApiError:
        raise
    except Exception:
        if con.in_transaction:
            con.execute('ROLLBACK')
        raise
    finally:
        con.close()


def close_transfer(tid, body):
    con = connect()
    try:
        with DB_LOCK:
            con.execute('BEGIN IMMEDIATE')
            row = con.execute('SELECT * FROM instructions WHERE transfer_id=?',
                              (tid,)).fetchone()
            if not row:
                con.execute('ROLLBACK')
                raise ApiError(404, {'error': 'transfer not found: %s' % tid})
            if row['status'] == 'closed':
                con.execute('COMMIT')
                return 200, instruction_view(con, row, idempotent=True)
            remaining = row['amount_cents'] - row['paid_cents'] - row['closed_cents']
            ts = now()
            if remaining > 0:
                con.execute("UPDATE instructions SET status='closed', closed_cents=?, "
                            'updated_at=? WHERE transfer_id=?',
                            (row['closed_cents'] + remaining, ts, tid))
                closed_now = remaining
            else:
                con.execute("UPDATE instructions SET status='paid', updated_at=? "
                            'WHERE transfer_id=?', (ts, tid))
                closed_now = 0
            con.execute('COMMIT')
        row = con.execute('SELECT * FROM instructions WHERE transfer_id=?', (tid,)).fetchone()
        view = instruction_view(con, row)
        view['closed_now_cents'] = closed_now
        return 200, view
    except ApiError:
        raise
    except Exception:
        if con.in_transaction:
            con.execute('ROLLBACK')
        raise
    finally:
        con.close()


def set_faults(body):
    with FAULT_LOCK:
        if body.get('clear'):
            FAULTS['drop_accept'].clear()
        ids = body.get('drop_accept')
        if isinstance(ids, list):
            FAULTS['drop_accept'] = {str(x) for x in ids if valid_id(str(x))}
        return 200, {'faults': {'drop_accept': sorted(FAULTS['drop_accept'])}}


def get_faults():
    with FAULT_LOCK:
        return 200, {'faults': {'drop_accept': sorted(FAULTS['drop_accept'])}}


# ---------------------------------------------------------------- HTTP 处理

class BankHandler(BaseHTTPRequestHandler):
    protocol_version = 'HTTP/1.1'

    def log_message(self, *args):
        pass

    def _read_body(self):
        try:
            length = int(self.headers.get('Content-Length') or 0)
        except ValueError:
            length = 0
        raw = self.rfile.read(length) if length else b''
        if not raw:
            return {}
        try:
            data = json.loads(raw)
        except Exception:
            raise ApiError(400, {'error': 'bad json'})
        return data if isinstance(data, dict) else {}

    def _send_json(self, code, obj):
        data = json.dumps(obj, ensure_ascii=False).encode('utf-8')
        self.send_response(code)
        self.send_header('Content-Type', 'application/json; charset=utf-8')
        self.send_header('Content-Length', str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def _drop_without_reply(self):
        # 已落库但答复来不及发出:不写任何响应行,直接断开,客户端得到断连。
        self.close_connection = True
        try:
            self.connection.shutdown(socket.SHUT_WR)
        except OSError:
            pass
        try:
            self.connection.close()
        except OSError:
            pass

    def _handle(self):
        method = self.command
        path = self.path.split('?', 1)[0]
        try:
            body = self._read_body() if method == 'POST' else {}
            code, obj = route(method, path, body)
        except DropReply:
            self._drop_without_reply()
            return
        except ApiError as e:
            return self._send_json(e.code, e.obj)
        except Exception as e:
            return self._send_json(500, {'error': '%s: %s' % (type(e).__name__, e)})
        self._send_json(code, obj)

    do_GET = _handle
    do_POST = _handle


def route(method, path, body):
    if path == '/health' and method == 'GET':
        return 200, {'ok': True, 'service': 'mock_bank', 'db': DB}
    if path == '/admin/faults':
        if method == 'POST':
            return set_faults(body)
        if method == 'GET':
            return get_faults()
    if path == '/transfers':
        if method == 'POST':
            return create_transfer(body)
        if method == 'GET':
            return list_transfers()
    m = ROUTE_RE.match(path)
    if m:
        tid = m.group('tid')
        tail = m.group('tail')
        if not tail and method == 'GET':
            return get_transfer(tid)
        if tail == '/pay' and method == 'POST':
            return pay_transfer(tid, body)
        if tail == '/close' and method == 'POST':
            return close_transfer(tid, body)
    return 404, {'error': 'not found: %s %s' % (method, path)}


def main():
    init()
    srv = ThreadingHTTPServer(('127.0.0.1', PORT), BankHandler)
    srv.daemon_threads = True
    print('mock bank service on http://127.0.0.1:%d db=%s' % (PORT, DB), flush=True)
    srv.serve_forever()


if __name__ == '__main__':
    main()
