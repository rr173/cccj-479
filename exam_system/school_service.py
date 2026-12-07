#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""学校补录服务:每校一个独立进程、一个独立 SQLite(school.db)。

职责:
  * 登记并持有本校项目(项目号本批唯一,招生办开批时来拉取);
  * 名额变更:先把请求记入本地队列(持久),再向招生办提交(带 request_id);
    招生办停机时请求不丢,恢复后自动补办;增额立即可用于放号,减额由招生办核实
    空闲后生效;暂不可核实返回 awaiting_verification,持续重试直到办结;
  * 接收招生办推送的正式席位事件(按 seq 连续应用、按 event_id 去重),
    维护本校正式名册;查询名册与项目名额使用情况;
  * 名额变更结果按 request_id 幂等:重送不会再改一次。
"""
import json
import os
import threading
import time
import uuid

from httpsrv import Router, serve
from supp_common import get_json, init_schema, now, post_json
import supp_common

BASE = os.path.dirname(os.path.abspath(__file__))
DB = os.environ.get('SCHOOL_DB', os.path.join(BASE, 'school.db'))
PORT = int(os.environ.get('SCHOOL_PORT', '8021'))
SCHOOL_ID = os.environ.get('SCHOOL_ID', 'school')
ADMISSIONS_URL = os.environ.get('ADMISSIONS_URL', 'http://127.0.0.1:8011')

SCHEMA = """
CREATE TABLE IF NOT EXISTS school(school_id TEXT PRIMARY KEY);
CREATE TABLE IF NOT EXISTS projects(project_id TEXT PRIMARY KEY, name TEXT,
    capacity INTEGER, updated_at TEXT);
CREATE TABLE IF NOT EXISTS quota_queue(request_id TEXT PRIMARY KEY, project_id TEXT,
    delta INTEGER, status TEXT, detail TEXT, capacity INTEGER,
    created_at TEXT, updated_at TEXT);
CREATE TABLE IF NOT EXISTS inbox(event_id TEXT PRIMARY KEY, seq INTEGER, type TEXT,
    candidate_no TEXT, project_id TEXT, received_at TEXT);
CREATE TABLE IF NOT EXISTS roster(candidate_no TEXT, project_id TEXT, notice_id TEXT,
    accepted_at TEXT, PRIMARY KEY(candidate_no, project_id));
CREATE TABLE IF NOT EXISTS sync_state(k TEXT PRIMARY KEY, v TEXT);
"""


def connect():
    return supp_common.connect(DB)


def init():
    init_schema(DB, SCHEMA)
    con = connect()
    con.execute('INSERT OR REPLACE INTO school VALUES(?)', (SCHOOL_ID,))
    con.close()


r = Router()
r.add('GET', '/health', lambda body: (200, {'ok': True, 'service': 'school',
                                            'school_id': SCHOOL_ID}))


def get_state(con, k):
    row = con.execute('SELECT v FROM sync_state WHERE k=?', (k,)).fetchone()
    return int(row['v']) if row else 0


def set_state(con, k, v):
    con.execute('INSERT OR REPLACE INTO sync_state VALUES(?,?)', (k, str(v)))


# ---------------------------------------------------------------- 项目登记

def project_register(body):
    con = connect()
    try:
        pid = body['project_id']
        if not pid:
            return 400, {'error': 'missing project_id'}
        row = con.execute('SELECT * FROM projects WHERE project_id=?', (pid,)).fetchone()
        if row and 'capacity' in body and not body.get('overwrite'):
            # 已登记:只有显式 overwrite 才改容量;否则按登记原值返回
            return 200, {'project_id': pid, 'name': row['name'],
                         'capacity': row['capacity'], 'reused': True}
        con.execute('INSERT OR REPLACE INTO projects VALUES(?,?,?,?)',
                    (pid, body.get('name', pid), int(body.get('capacity', 0)), now()))
        row = con.execute('SELECT * FROM projects WHERE project_id=?', (pid,)).fetchone()
        return 200, {'project_id': pid, 'name': row['name'],
                     'capacity': row['capacity'], 'reused': False}
    finally:
        con.close()


r.add('POST', '/projects', project_register)


def projects(body):
    con = connect()
    try:
        return 200, {'school_id': SCHOOL_ID,
                     'projects': [dict(x) for x in con.execute(
                         'SELECT * FROM projects ORDER BY project_id').fetchall()]}
    finally:
        con.close()


r.add('GET', '/projects', projects)


# ---------------------------------------------------------------- 名额变更:本地队列 + 向招生办提交

def submit_one(con, request_id):
    """把本地队列里一条请求提交给招生办,并按返回结果更新本地状态。
    返回 None 表示招生办不可达(保持 queued,稍后再试)。"""
    q = con.execute('SELECT * FROM quota_queue WHERE request_id=?', (request_id,)).fetchone()
    if not q or q['status'] in ('applied', 'rejected'):
        return q
    st, resp = post_json(ADMISSIONS_URL.rstrip('/') + '/quota_change',
                         {'request_id': request_id, 'school_id': SCHOOL_ID,
                          'project_id': q['project_id'], 'delta': q['delta']}, timeout=5)
    if st is None:
        con.execute("UPDATE quota_queue SET status='queued', detail=?, updated_at=? "
                    "WHERE request_id=?", (resp.get('error'), now(), request_id))
        con.commit()
        return con.execute('SELECT * FROM quota_queue WHERE request_id=?',
                           (request_id,)).fetchone()
    if st in (200, 202, 409) and 'status' in resp:
        new_status = resp['status']
        new_cap = resp.get('capacity')
        if new_status == 'applied' and new_cap is not None:
            con.execute('UPDATE projects SET capacity=?, updated_at=? WHERE project_id=?',
                        (int(new_cap), now(), q['project_id']))
        if new_status == 'pending_verification':
            con.execute("UPDATE quota_queue SET status='awaiting_verification', detail=?, "
                        "updated_at=? WHERE request_id=?",
                        (resp.get('detail'), now(), request_id))
            con.commit()
            return con.execute('SELECT * FROM quota_queue WHERE request_id=?',
                               (request_id,)).fetchone()
        con.execute('UPDATE quota_queue SET status=?, detail=?, capacity=?, updated_at=? '
                    'WHERE request_id=?',
                    (new_status, resp.get('detail'), new_cap if new_status == 'applied'
                     else None, now(), request_id))
    else:
        con.execute("UPDATE quota_queue SET status='rejected', detail=?, updated_at=? "
                    "WHERE request_id=?", (resp.get('error', 'error'), now(), request_id))
    con.commit()
    return con.execute('SELECT * FROM quota_queue WHERE request_id=?', (request_id,)).fetchone()


def quota_request(body):
    rid = body.get('request_id')
    pid = body.get('project_id')
    delta = body.get('delta')
    if not rid:
        return 400, {'error': 'missing request_id'}
    if not pid or not isinstance(delta, int) or delta == 0:
        return 400, {'error': 'project_id and non-zero integer delta are required'}
    con = connect()
    try:
        existing = con.execute('SELECT * FROM quota_queue WHERE request_id=?', (rid,)).fetchone()
        if existing:
            # 同一请求编号重送:返回原请求,不重复登记
            if existing['status'] in ('queued', 'awaiting_verification'):
                submit_one(con, rid)
            return quota_view(con, rid)
        if not con.execute('SELECT 1 FROM projects WHERE project_id=?', (pid,)).fetchone():
            return 404, {'error': 'unknown project: %s' % pid}
        con.execute('INSERT INTO quota_queue VALUES(?,?,?,?,?,?,?,?)',
                    (rid, pid, delta, 'queued', None, None, now(), now()))
        con.commit()
        submit_one(con, rid)
        return quota_view(con, rid)
    finally:
        con.close()


r.add('POST', '/quota', quota_request)


def quota_view(con, rid):
    q = con.execute('SELECT * FROM quota_queue WHERE request_id=?', (rid,)).fetchone()
    if not q:
        return 404, {'error': 'unknown request'}
    status = q['status']
    code = 200
    note = None
    if status == 'queued':
        code, note = 202, '招生办暂不可达,请求已持久保存,恢复后自动补办'
    elif status == 'awaiting_verification':
        code, note = 202, '减额暂无法核实空闲,等待核实后继续办结(会以同一请求编号重试)'
    elif status == 'rejected':
        code = 409
    return code, {'request_id': rid, 'status': status, 'detail': q['detail'],
                  'project_id': q['project_id'], 'delta': q['delta'],
                  'capacity': q['capacity'], 'school_id': SCHOOL_ID, 'note': note}


def quota_status(body, request_id):
    con = connect()
    try:
        q = con.execute('SELECT * FROM quota_queue WHERE request_id=?', (request_id,)).fetchone()
        if not q:
            return 404, {'error': 'unknown request'}
        if q['status'] in ('queued', 'awaiting_verification'):
            submit_one(con, request_id)
        return quota_view(con, request_id)
    finally:
        con.close()


r.add('GET', '/quota/{request_id}', quota_status)
r.add('GET', '/requests/{request_id}', quota_status)


def quota_list(body):
    con = connect()
    try:
        return 200, {'school_id': SCHOOL_ID,
                     'requests': [dict(x) for x in con.execute(
                         'SELECT * FROM quota_queue ORDER BY created_at').fetchall()]}
    finally:
        con.close()


r.add('GET', '/quota', quota_list)


# ---------------------------------------------------------------- 席位事件:seq 连续应用 + event_id 去重

def apply_inbox(con):
    """只应用从 last_seq+1 起连续的事件;缺口留待重发,绝不乱序生效。"""
    last = get_state(con, 'last_seq')
    while True:
        row = con.execute('SELECT * FROM inbox WHERE seq=?', (last + 1,)).fetchone()
        if not row:
            break
        if row['type'] == 'seat_accept':
            con.execute('INSERT OR REPLACE INTO roster VALUES(?,?,?,?)',
                        (row['candidate_no'], row['project_id'], '', now()))
        elif row['type'] == 'seat_release':
            con.execute('DELETE FROM roster WHERE project_id=? AND candidate_no=?',
                        (row['project_id'], row['candidate_no']))
        last += 1
        set_state(con, 'last_seq', last)
    return last


def inbox(body):
    eid, seq = body.get('event_id'), body.get('seq')
    if not eid or not isinstance(seq, int):
        return 400, {'error': 'event_id and integer seq are required'}
    if body.get('school_id') and body['school_id'] != SCHOOL_ID:
        return 403, {'error': 'event addressed to another school'}
    con = connect()
    try:
        con.execute('BEGIN IMMEDIATE')
        row = con.execute('SELECT seq FROM inbox WHERE event_id=?', (eid,)).fetchone()
        if row:
            last = apply_inbox(con)
            con.execute('COMMIT')
            return 200, {'event_id': eid, 'status': 'duplicate', 'last_seq': last}
        con.execute('INSERT INTO inbox VALUES(?,?,?,?,?,?)',
                    (eid, seq, body.get('type'), body.get('candidate_no'),
                     body.get('project_id'), now()))
        last = apply_inbox(con)
        con.execute('COMMIT')
        return 200, {'event_id': eid, 'status': 'ok', 'last_seq': last,
                     'buffered': con.execute(
                         'SELECT COUNT(*) c FROM inbox WHERE seq>?',
                         (last,)).fetchone()['c']}
    except Exception:
        if con.in_transaction:
            con.execute('ROLLBACK')
        raise
    finally:
        con.close()


r.add('POST', '/inbox', inbox)


def _authoritative(path_suffix, timeout=5):
    """从招生办取本校权威视图。不可达时返回 None,调用方退回本地镜像并标注 stale。"""
    st, resp = get_json(ADMISSIONS_URL.rstrip('/') + '/schools/%s%s'
                        % (SCHOOL_ID, path_suffix), timeout=timeout)
    return resp if st == 200 else None


def roster_view(body):
    """本校正式名册。招生办可达时以其为准(尚未完成的升档交换只呈现旧席位或新席位
    完整一侧,绝不出现半程状态);不可达时退回按 seq 连续应用的本地镜像。"""
    auth = _authoritative('/roster')
    con = connect()
    try:
        con.execute('BEGIN IMMEDIATE')
        apply_inbox(con)
        con.execute('COMMIT')
        if auth is not None:
            roster = sorted(({'candidate_no': x['candidate_no'],
                              'project_id': x['project_id'],
                              'project_name': x['project_name'],
                              'accepted_at': x['accepted_at']} for x in auth['roster']),
                            key=lambda x: (x['candidate_no'], x['project_id']))
            return 200, {'school_id': SCHOOL_ID, 'source': 'admissions', 'roster': roster,
                         'candidates': len({x['candidate_no'] for x in roster})}
        roster = []
        for r in con.execute('SELECT * FROM roster ORDER BY candidate_no, project_id').fetchall():
            p = con.execute('SELECT name FROM projects WHERE project_id=?',
                            (r['project_id'],)).fetchone()
            roster.append({'candidate_no': r['candidate_no'], 'project_id': r['project_id'],
                           'project_name': p['name'] if p else r['project_id'],
                           'accepted_at': r['accepted_at']})
        return 200, {'school_id': SCHOOL_ID, 'source': 'local_mirror', 'stale': True,
                     'roster': roster,
                     'last_seq': get_state(con, 'last_seq'),
                     'candidates': len({r['candidate_no'] for r in roster})}
    finally:
        con.close()


r.add('GET', '/roster', roster_view)


def usage(body):
    """项目名额使用情况。reachable 时用招生办账(含在途通知与正式录取),
    否则报本地登记容量与本校已确认席位,并标注 stale。"""
    auth = _authoritative('/projects')
    con = connect()
    try:
        con.execute('BEGIN IMMEDIATE')
        apply_inbox(con)
        con.execute('COMMIT')
        if auth is not None:
            return 200, {'school_id': SCHOOL_ID, 'source': 'admissions',
                         'projects': auth['projects']}
        counts = {}
        for r in con.execute('SELECT project_id, COUNT(*) c FROM roster GROUP BY project_id'):
            counts[r['project_id']] = r['c']
        out = []
        for p in con.execute('SELECT * FROM projects ORDER BY project_id').fetchall():
            out.append({'project_id': p['project_id'], 'name': p['name'],
                        'capacity': p['capacity'],
                        'accepted_here': counts.get(p['project_id'], 0),
                        'used': counts.get(p['project_id'], 0),
                        'free': None,
                        'pending_notices': None})
        return 200, {'school_id': SCHOOL_ID, 'source': 'local_mirror', 'stale': True,
                     'projects': out, 'last_seq': get_state(con, 'last_seq')}
    finally:
        con.close()


r.add('GET', '/usage', usage)


def sync(body):
    """主动核对并返回招生办权威视图(名册 + 名额);不可达时返回本地镜像。"""
    roster = _authoritative('/roster')
    projects = _authoritative('/projects')
    if roster is not None and projects is not None:
        return 200, {'source': 'admissions', 'school_id': SCHOOL_ID,
                     'roster': roster['roster'], 'projects': projects['projects']}
    con = connect()
    try:
        con.execute('BEGIN IMMEDIATE')
        apply_inbox(con)
        con.execute('COMMIT')
        local = [dict(x) for x in con.execute(
            'SELECT * FROM roster ORDER BY candidate_no').fetchall()]
        return 200, {'source': 'local_mirror', 'stale': True, 'school_id': SCHOOL_ID,
                     'roster': local, 'warning': '招生办不可达'}
    finally:
        con.close()


def candidates_here(body):
    """本校已确认的考生名单(仅供校方内部对账,不跨校外泄)。"""
    auth = _authoritative('/roster')
    if auth is not None:
        return 200, {'school_id': SCHOOL_ID, 'source': 'admissions',
                     'candidates': sorted({x['candidate_no'] for x in auth['roster']})}
    con = connect()
    try:
        con.execute('BEGIN IMMEDIATE')
        apply_inbox(con)
        con.execute('COMMIT')
        return 200, {'school_id': SCHOOL_ID, 'source': 'local_mirror', 'stale': True,
                     'candidates': sorted({x['candidate_no'] for x in con.execute(
                         'SELECT candidate_no FROM roster').fetchall()})}
    finally:
        con.close()


r.add('GET', '/candidates', candidates_here)


r.add('POST', '/sync', sync)


# ---------------------------------------------------------------- 后台补办本地队列

def retry_loop():
    while True:
        try:
            con = connect()
            rows = con.execute("SELECT request_id FROM quota_queue "
                               "WHERE status IN ('queued','awaiting_verification')").fetchall()
            for r in rows:
                submit_one(con, r['request_id'])
            con.close()
        except Exception:
            pass
        time.sleep(2)


if __name__ == '__main__':
    init()
    threading.Thread(target=retry_loop, daemon=True).start()
    print('school service on :%d, school=%s, db=%s' % (PORT, SCHOOL_ID, DB))
    serve(r, PORT)
