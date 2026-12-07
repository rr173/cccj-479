#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""招生办补录服务:独立进程,自持 SQLite(admissions.db)。

职责:
  * 开批:接收阅卷 /results 汇总快照、sheet_key→考号映射、考生志愿、通知有效时长;
    只用快照中 status=done 的总分排位,之后阅卷再变也不改本批依据;
    缺成绩/待评的考生不参与放号;
  * 放号:按总分降序、同分考号字典序,每名考生同时至多一份有效通知;
    只发其"最高的有空位、且严格比当前正式席位更靠前"的志愿(无正式席位则看全部);
    有效通知与正式录取都占名额;
  * 通知:固定编号+截止时间(服务端时间);确认/谢绝/逾期归还席位;
    谢绝或逾期的项目对该考生本批关闭;
  * 接受首份通知=正式录取;接受升档=新席位转正并释放原席位(单事务,原子交换);
  * 退出本批:放回正式席位与未答复通知席位,此后不再放号;
  * 全部写接口带请求编号:同一请求重送返回原办理结果,不会重复占位/释放;
  * 名额调整由各校提交(request_id 幂等):增额直接生效;减额须核实空闲,
    有在途通知而无法确认时返回 pending_verification,可重试继续办结;
  * 正式席位变化按事件推送到各校(按事件号幂等,按 seq 防乱序),招生办/校方查询
    看到的都是已提交的完整状态,不会把半程交换显示为已确认。
"""
import json
import os
import sqlite3
import threading
import time
import uuid

from httpsrv import Router, serve
from supp_common import (get_json, h, init_schema, post_json)
import supp_common

BASE = os.path.dirname(os.path.abspath(__file__))
DB = os.environ.get('ADMISSIONS_DB', os.path.join(BASE, 'admissions.db'))
PORT = int(os.environ.get('ADMISSIONS_PORT', '8011'))
ENV_SCHOOLS = json.loads(os.environ.get('ADMISSIONS_SCHOOLS', '{}'))
CLOCK_OFFSET = [0]  # 仅测试钩子可推进的"服务端时间"偏移(秒)


def now():
    """服务端时间(带测试用偏移)。截止判定、答复时间、放号时间都用它。"""
    return time.strftime('%Y-%m-%dT%H:%M:%S',
                         time.localtime(time.time() + CLOCK_OFFSET[0]))


def now_plus(seconds):
    return time.strftime('%Y-%m-%dT%H:%M:%S',
                         time.localtime(time.time() + CLOCK_OFFSET[0] + seconds))

SCHEMA = """
CREATE TABLE IF NOT EXISTS batches(batch_id TEXT PRIMARY KEY, status TEXT,
    notify_ttl_s INTEGER, basis_at TEXT, results_snapshot TEXT, created_at TEXT);
CREATE TABLE IF NOT EXISTS batch_schools(batch_id TEXT, school_id TEXT, url TEXT,
    PRIMARY KEY(batch_id, school_id));
CREATE TABLE IF NOT EXISTS schools(school_id TEXT PRIMARY KEY, url TEXT);
CREATE TABLE IF NOT EXISTS projects(project_id TEXT PRIMARY KEY, school_id TEXT,
    name TEXT, capacity INTEGER NOT NULL, created_at TEXT);
CREATE TABLE IF NOT EXISTS candidates(batch_id TEXT, candidate_no TEXT, sheet_key TEXT,
    total REAL, status TEXT, created_at TEXT, PRIMARY KEY(batch_id, candidate_no));
CREATE TABLE IF NOT EXISTS preferences(batch_id TEXT, candidate_no TEXT, project_id TEXT,
    pref_rank INTEGER, PRIMARY KEY(batch_id, candidate_no, project_id));
CREATE TABLE IF NOT EXISTS notices(notice_id TEXT PRIMARY KEY, batch_id TEXT,
    candidate_no TEXT, project_id TEXT, pref_rank INTEGER, state TEXT,
    created_at TEXT, deadline TEXT, answered_at TEXT, answer_reason TEXT);
CREATE TABLE IF NOT EXISTS holds(batch_id TEXT, candidate_no TEXT, project_id TEXT,
    notice_id TEXT, PRIMARY KEY(batch_id, candidate_no));
CREATE TABLE IF NOT EXISTS acceptances(batch_id TEXT, candidate_no TEXT, project_id TEXT,
    notice_id TEXT, accepted_at TEXT, accept_seq INTEGER,
    PRIMARY KEY(batch_id, candidate_no));
CREATE TABLE IF NOT EXISTS closed(batch_id TEXT, candidate_no TEXT, project_id TEXT,
    reason TEXT, at TEXT, PRIMARY KEY(batch_id, candidate_no, project_id));
CREATE TABLE IF NOT EXISTS requests(request_id TEXT PRIMARY KEY, op TEXT, code INTEGER,
    response TEXT, created_at TEXT);
CREATE TABLE IF NOT EXISTS quota_requests(request_id TEXT PRIMARY KEY, school_id TEXT,
    project_id TEXT, delta INTEGER, status TEXT, detail TEXT, capacity INTEGER,
    updated_at TEXT);
CREATE TABLE IF NOT EXISTS outbox(seq INTEGER PRIMARY KEY AUTOINCREMENT,
    event_id TEXT UNIQUE, school_id TEXT, sseq INTEGER, type TEXT, payload TEXT,
    acked INTEGER DEFAULT 0, attempts INTEGER DEFAULT 0, created_at TEXT);
"""


def connect():
    return supp_common.connect(DB)


def init():
    init_schema(DB, SCHEMA)


# ---------------------------------------------------------------- 基础读写

def fetch_json(con, rid):
    row = con.execute('SELECT code, response FROM requests WHERE request_id=?', (rid,)).fetchone()
    if not row:
        return None
    return row['code'], json.loads(row['response'])


def remember(con, rid, op, code, body):
    con.execute('INSERT INTO requests VALUES(?,?,?,?,?)',
                (rid, op, code, json.dumps(body, ensure_ascii=False), now()))


def school_url(con, school_id):
    row = con.execute('SELECT url FROM schools WHERE school_id=?', (school_id,)).fetchone()
    return row['url'] if row else None


def emit(con, school_id, typ, payload):
    """写入发往校方的事件,返回该校内的连续序号 sseq(校方据此防乱序)。
    全局 seq 只用于发送顺序;每校的 sseq 从 1 连续递增,不受其他学校事件影响。"""
    nxt = con.execute('SELECT COALESCE(MAX(sseq),0)+1 n FROM outbox WHERE school_id=?',
                      (school_id,)).fetchone()['n']
    con.execute('INSERT INTO outbox(event_id, school_id, sseq, type, payload, created_at) '
                      'VALUES(?,?,?,?,?,?)',
                      ('EV' + uuid.uuid4().hex[:12], school_id, nxt, typ,
                       json.dumps(payload, ensure_ascii=False), now()))
    return nxt


def latest_batch(con):
    row = con.execute("SELECT * FROM batches WHERE status='active' "
                      'ORDER BY rowid DESC LIMIT 1').fetchone()
    return row['batch_id'] if row else None


def batch_for_project(con, project_id):
    """项目所属批次:优先找把该项目写进志愿的最近批次;否则退回最近活动批次。"""
    row = con.execute('SELECT b.batch_id FROM batches b JOIN preferences p '
                      'ON p.batch_id=b.batch_id WHERE p.project_id=? '
                      'ORDER BY b.rowid DESC LIMIT 1', (project_id,)).fetchone()
    return row['batch_id'] if row else latest_batch(con)


def used(con, batch_id, project_id):
    """有效通知 + 正式录取都占名额。调用前先 settle_expired。"""
    p = con.execute("SELECT COUNT(*) c FROM notices WHERE batch_id=? AND project_id=? "
                    "AND state='pending'", (batch_id, project_id)).fetchone()['c']
    a = con.execute("SELECT COUNT(*) c FROM acceptances WHERE batch_id=? AND project_id=?",
                    (batch_id, project_id)).fetchone()['c']
    return p + a


def capacity(con, project_id):
    row = con.execute('SELECT capacity FROM projects WHERE project_id=?', (project_id,)).fetchone()
    return row['capacity'] if row else None


def close_project(con, batch_id, candidate_no, project_id, reason):
    con.execute('INSERT OR REPLACE INTO closed VALUES(?,?,?,?,?)',
                (batch_id, candidate_no, project_id, reason, now()))


def settle_expired(con):
    """把已过服务端截止时间的待答复通知转为逾期:归还席位、关闭项目、记入答复史。
    返回本次因逾期归还的席位数量。"""
    rows = con.execute("SELECT * FROM notices WHERE state='pending' AND deadline<=?",
                       (now(),)).fetchall()
    for n in rows:
        con.execute("UPDATE notices SET state='expired', answered_at=?, answer_reason='timeout' "
                    "WHERE notice_id=?", (now(), n['notice_id']))
        con.execute('DELETE FROM holds WHERE notice_id=?', (n['notice_id'],))
        close_project(con, n['batch_id'], n['candidate_no'], n['project_id'], 'timeout')
    return [n['notice_id'] for n in rows]


def candidate_payload(con, batch_id, cno):
    c = con.execute('SELECT * FROM candidates WHERE batch_id=? AND candidate_no=?',
                    (batch_id, cno)).fetchone()
    if not c:
        return None
    acc = con.execute('SELECT * FROM acceptances WHERE batch_id=? AND candidate_no=?',
                      (batch_id, cno)).fetchone()
    pend = con.execute("SELECT * FROM notices WHERE batch_id=? AND candidate_no=? "
                       "AND state='pending'", (batch_id, cno)).fetchone()
    answers = [dict(x) for x in con.execute(
        'SELECT notice_id, project_id, pref_rank, state, created_at, deadline, answered_at, '
        'answer_reason FROM notices WHERE batch_id=? AND candidate_no=? '
        'ORDER BY created_at, notice_id', (batch_id, cno)).fetchall()]
    out = {'batch_id': batch_id, 'candidate_no': cno, 'sheet_key': c['sheet_key'],
           'total': c['total'], 'status': c['status']}
    out['acceptance'] = None
    if acc:
        p = con.execute('SELECT * FROM projects WHERE project_id=?',
                        (acc['project_id'],)).fetchone()
        out['acceptance'] = {'project_id': acc['project_id'], 'school_id': p['school_id'],
                            'project_name': p['name'], 'accepted_at': acc['accepted_at'],
                            'notice_id': acc['notice_id'], 'seq': acc['accept_seq']}
    out['pending_notice'] = None
    if pend:
        p = con.execute('SELECT * FROM projects WHERE project_id=?',
                        (pend['project_id'],)).fetchone()
        out['pending_notice'] = {'notice_id': pend['notice_id'],
                                 'project_id': pend['project_id'],
                                 'school_id': p['school_id'],
                                 'pref_rank': pend['pref_rank'],
                                 'deadline': pend['deadline']}
    out['answers'] = answers
    return out


# ---------------------------------------------------------------- 开批

r = Router()
r.add('GET', '/health', lambda body: (200, {'ok': True, 'service': 'admissions'}))


def _normalize_results(results):
    if isinstance(results, dict) and 'sheets' in results:
        results = results['sheets']
    out = []
    for s in results:
        out.append({'sheet_key': s['sheet_key'], 'status': s.get('status'),
                    'total': s.get('total')})
    return out


def _normalize_pairs(obj, key_a, key_b):
    """accepts {a: b} or [{a:.., b:..}]"""
    if isinstance(obj, dict):
        return list(obj.items())
    return [(x[key_a], x[key_b]) for x in obj]


def open_batch(body):
    rid = body.get('request_id')
    if not rid:
        return 400, {'error': 'missing request_id'}
    con = connect()
    try:
        got = fetch_json(con, rid)
    finally:
        con.close()
    if got:
        return got

    batch_id = body.get('batch_id')
    if not batch_id:
        return 400, {'error': 'missing batch_id'}
    ttl = body.get('notify_ttl_s')
    if not isinstance(ttl, int) or ttl <= 0:
        return 400, {'error': 'notify_ttl_s must be a positive integer'}
    if 'results' not in body or 'sheet_keys' not in body:
        return 400, {'error': 'results and sheet_keys are required'}

    sheets = _normalize_results(body['results'])
    pairs = _normalize_pairs(body['sheet_keys'], 'sheet_key', 'candidate_no')
    prefs = _normalize_pairs(body['preferences'], 'candidate_no', 'preferences')
    schools = dict(ENV_SCHOOLS)
    schools.update(body.get('schools') or {})
    if not schools:
        return 400, {'error': 'no schools configured (body.schools or ADMISSIONS_SCHOOLS)'}

    # 先向各校拉取项目登记(含当前容量),校验项目号本批唯一、只归一所学校
    catalog, school_errors = {}, {}
    for sid, url in sorted(schools.items()):
        st, resp = get_json(url.rstrip('/') + '/projects', timeout=5)
        if st != 200:
            school_errors[sid] = resp.get('error', 'unreachable')
            continue
        for p in resp.get('projects', []):
            pid = p['project_id']
            if pid in catalog and catalog[pid]['school_id'] != sid:
                return 409, {'error': 'project %s registered by multiple schools' % pid}
            catalog[pid] = {'school_id': sid, 'name': p.get('name', pid),
                            'capacity': int(p.get('capacity', 0))}
    if school_errors:
        return 503, {'error': 'school catalog unavailable', 'schools': school_errors,
                     'note': '可稍后以同一 request_id 重试'}

    total_by_sheet, status_by_sheet = {}, {}
    for s in sheets:
        total_by_sheet[s['sheet_key']] = s['total']
        status_by_sheet[s['sheet_key']] = s['status']

    mapping, seen_cno = {}, set()
    for sk, cno in pairs:
        if cno in seen_cno:
            return 409, {'error': 'candidate mapped twice: %s' % cno}
        seen_cno.add(cno)
        mapping[cno] = sk  # 一一对应:一个考号只对应一个 sheet_key
        if sk not in status_by_sheet:
            # 汇总里根本没有这张答卷 → 缺成绩,不发通知(不视为错误)
            status_by_sheet[sk] = 'missing'

    prefs_map = {}
    for cno, plist in prefs:
        if cno not in mapping:
            return 404, {'error': 'preferences for unmapped candidate: %s' % cno}
        if not isinstance(plist, list):
            return 400, {'error': 'preferences must be a list for %s' % cno}
        if len(set(plist)) != len(plist):
            return 409, {'error': 'duplicate project in preferences for %s' % cno}
        for pid in plist:
            if pid not in catalog:
                return 404, {'error': 'unknown project in preferences: %s' % pid}
        prefs_map[cno] = plist

    now_s = now()
    con = connect()
    try:
        con.execute('BEGIN IMMEDIATE')
        if fetch_json(con, rid):
            con.execute('ROLLBACK')
            return fetch_json(con, rid)
        if con.execute('SELECT 1 FROM batches WHERE batch_id=?', (batch_id,)).fetchone():
            con.execute('ROLLBACK')
            return 409, {'error': 'batch already exists: %s' % batch_id}
        con.execute('INSERT INTO batches VALUES(?,?,?,?,?,?)',
                    (batch_id, 'active', ttl, now_s,
                     json.dumps(sheets, ensure_ascii=False), now_s))
        for sid, url in sorted(schools.items()):
            con.execute('INSERT OR REPLACE INTO schools VALUES(?,?)', (sid, url))
            con.execute('INSERT INTO batch_schools VALUES(?,?,?)', (batch_id, sid, url))
        for pid, p in sorted(catalog.items()):
            # 新项目沿用校方登记的容量;既有项目(往批建号)保留招生办账上容量
            prev = con.execute('SELECT capacity FROM projects WHERE project_id=?',
                               (pid,)).fetchone()
            cap = prev['capacity'] if prev else p['capacity']
            con.execute('INSERT OR REPLACE INTO projects VALUES(?,?,?,?,?)',
                        (pid, p['school_id'], p['name'], cap, now_s))
        for cno, sk in mapping.items():
            total = total_by_sheet.get(sk)
            done = status_by_sheet.get(sk) == 'done' and total is not None
            con.execute('INSERT INTO candidates VALUES(?,?,?,?,?,?)',
                        (batch_id, cno, sk, float(total) if done else None,
                         'active', now_s))
        for cno, plist in prefs_map.items():
            for i, pid in enumerate(plist):
                con.execute('INSERT INTO preferences VALUES(?,?,?,?)',
                            (batch_id, cno, pid, i + 1))
        resp = {'batch_id': batch_id, 'status': 'active', 'notify_ttl_s': ttl,
                'basis_at': now_s, 'candidates': len(mapping),
                'ranked_candidates': sum(
                    1 for cno, sk in mapping.items()
                    if status_by_sheet.get(sk) == 'done' and total_by_sheet.get(sk) is not None),
                'projects': [{'project_id': pid, 'school_id': p['school_id'],
                              'name': p['name'], 'capacity': p['capacity']}
                             for pid, p in sorted(catalog.items())],
                'note': '排位依据已冻结;后续阅卷变动不影响本批'}
        remember(con, rid, 'open_batch', 200, resp)
        con.execute('COMMIT')
        return 200, resp
    except Exception:
        con.execute('ROLLBACK') if con.in_transaction else None
        raise
    finally:
        con.close()


r.add('POST', '/batches', open_batch)


# ---------------------------------------------------------------- 放号

def dispatch(body, batch_id):
    rid = body.get('request_id')
    if not rid:
        return 400, {'error': 'missing request_id'}
    con = connect()
    try:
        con.execute('BEGIN IMMEDIATE')
        got = fetch_json(con, rid)
        if got:
            con.execute('ROLLBACK')
            return got
        b = con.execute('SELECT * FROM batches WHERE batch_id=?', (batch_id,)).fetchone()
        if not b:
            con.execute('ROLLBACK')
            return 404, {'error': 'unknown batch'}
        expired = settle_expired(con)
        ranked = con.execute(
            "SELECT * FROM candidates WHERE batch_id=? AND status='active' AND total IS NOT NULL "
            "ORDER BY total DESC, candidate_no ASC", (batch_id,)).fetchall()
        issued = []
        for c in ranked:
            if con.execute('SELECT 1 FROM holds WHERE batch_id=? AND candidate_no=?',
                           (batch_id, c['candidate_no'])).fetchone():
                continue  # 同一时间至多一份有效通知
            acc = con.execute('SELECT * FROM acceptances WHERE batch_id=? AND candidate_no=?',
                              (batch_id, c['candidate_no'])).fetchone()
            cur_rank = None
            if acc:
                r = con.execute('SELECT pref_rank FROM preferences WHERE batch_id=? '
                                'AND candidate_no=? AND project_id=?',
                                (batch_id, c['candidate_no'], acc['project_id'])).fetchone()
                cur_rank = r['pref_rank'] if r else 0
            closed = {x['project_id'] for x in con.execute(
                'SELECT project_id FROM closed WHERE batch_id=? AND candidate_no=?',
                (batch_id, c['candidate_no'])).fetchall()}
            chosen = None
            for p in con.execute('SELECT * FROM preferences WHERE batch_id=? AND candidate_no=? '
                                 'ORDER BY pref_rank', (batch_id, c['candidate_no'])).fetchall():
                pid = p['project_id']
                if pid in closed:
                    continue
                if cur_rank is not None and p['pref_rank'] >= cur_rank:
                    continue  # 只考虑比当前正式席位更靠前的志愿
                if capacity(con, pid) is None:
                    continue
                if capacity(con, pid) - used(con, batch_id, pid) <= 0:
                    continue
                chosen = p
                break
            if not chosen:
                continue
            pid = chosen['project_id']
            nid = 'N-' + h('%s|%s|%s' % (batch_id, c['candidate_no'], pid))[:12].upper()
            deadline = now_plus(b['notify_ttl_s'])
            con.execute('INSERT INTO notices VALUES(?,?,?,?,?,?,?,?,?,?)',
                        (nid, batch_id, c['candidate_no'], pid, chosen['pref_rank'],
                         'pending', now(), deadline, None, None))
            con.execute('INSERT INTO holds VALUES(?,?,?,?)',
                        (batch_id, c['candidate_no'], pid, nid))
            issued.append({'notice_id': nid, 'candidate_no': c['candidate_no'],
                           'project_id': pid, 'pref_rank': chosen['pref_rank'],
                           'deadline': deadline})
        resp = {'batch_id': batch_id, 'request_id': rid, 'expired': expired,
                'issued': issued, 'issued_count': len(issued)}
        remember(con, rid, 'dispatch', 200, resp)
        con.execute('COMMIT')
        return 200, resp
    except Exception:
        if con.in_transaction:
            con.execute('ROLLBACK')
        raise
    finally:
        con.close()


r.add('POST', '/batches/{batch_id}/dispatch', dispatch)


# ---------------------------------------------------------------- 答复:确认 / 谢绝 / 退出

def _record_answer(con, n, state, reason):
    con.execute('UPDATE notices SET state=?, answered_at=?, answer_reason=? WHERE notice_id=?',
                (state, now(), reason, n['notice_id']))


def accept_notice(body, notice_id):
    rid = body.get('request_id')
    if not rid:
        return 400, {'error': 'missing request_id'}
    con = connect()
    try:
        con.execute('BEGIN IMMEDIATE')
        got = fetch_json(con, rid)
        if got:
            con.execute('ROLLBACK')
            return got
        settle_expired(con)
        n = con.execute('SELECT * FROM notices WHERE notice_id=?', (notice_id,)).fetchone()
        if not n:
            con.execute('ROLLBACK')
            return 404, {'error': 'unknown notice'}
        b = con.execute('SELECT * FROM batches WHERE batch_id=?',
                        (n['batch_id'],)).fetchone()
        if n['state'] != 'pending':
            resp = {'status': n['state'], 'notice_id': notice_id,
                    'note': '通知已不可确认'}
            remember(con, rid, 'accept', 409, resp)
            con.execute('COMMIT')
            return 409, resp
        if not b:
            resp = {'status': 'unknown_batch', 'notice_id': notice_id}
            remember(con, rid, 'accept', 409, resp)
            con.execute('COMMIT')
            return 409, resp
        c = con.execute('SELECT * FROM candidates WHERE batch_id=? AND candidate_no=?',
                        (n['batch_id'], n['candidate_no'])).fetchone()
        if not c or c['status'] != 'active':
            resp = {'status': 'candidate_exited', 'notice_id': notice_id}
            remember(con, rid, 'accept', 409, resp)
            con.execute('COMMIT')
            return 409, resp
        pid = n['project_id']
        cap = capacity(con, pid)
        if cap is None or cap - used(con, n['batch_id'], pid) < 0:
            resp = {'status': 'no_free_seat', 'notice_id': notice_id,
                    'note': '名额已不足,无法确认;请等待招生办核实'}
            remember(con, rid, 'accept', 409, resp)
            con.execute('COMMIT')
            return 409, resp
        # 升档:新席位转正,原席位释放;两件事在同一事务里先后完成
        old = con.execute('SELECT * FROM acceptances WHERE batch_id=? AND candidate_no=?',
                          (n['batch_id'], n['candidate_no'])).fetchone()
        old_pid = None
        if old:
            old_pid = old['project_id']
            con.execute('DELETE FROM acceptances WHERE batch_id=? AND candidate_no=?',
                        (n['batch_id'], n['candidate_no']))
            s = con.execute('SELECT school_id FROM projects WHERE project_id=?',
                            (old_pid,)).fetchone()
            emit(con, s['school_id'], 'seat_release',
                 {'candidate_no': n['candidate_no'], 'project_id': old_pid,
                  'notice_id': old['notice_id']})
        s = con.execute('SELECT school_id FROM projects WHERE project_id=?',
                        (pid,)).fetchone()
        seq = emit(con, s['school_id'], 'seat_accept',
                   {'candidate_no': n['candidate_no'], 'project_id': pid,
                    'notice_id': notice_id})
        con.execute('INSERT INTO acceptances VALUES(?,?,?,?,?,?)',
                    (n['batch_id'], n['candidate_no'], pid, notice_id, now(), seq))
        _record_answer(con, n, 'accepted', 'accepted')
        con.execute('DELETE FROM holds WHERE notice_id=?', (notice_id,))
        resp = {'status': 'accepted', 'notice_id': notice_id,
                'candidate_no': n['candidate_no'], 'project_id': pid,
                'previous_project_id': old_pid,
                'upgraded': old_pid is not None,
                'seq': seq}
        remember(con, rid, 'accept', 200, resp)
        con.execute('COMMIT')
        return 200, resp
    except Exception:
        if con.in_transaction:
            con.execute('ROLLBACK')
        raise
    finally:
        con.close()


r.add('POST', '/notices/{notice_id}/accept', accept_notice)


def decline_notice(body, notice_id):
    rid = body.get('request_id')
    if not rid:
        return 400, {'error': 'missing request_id'}
    reason = body.get('reason', 'declined')
    con = connect()
    try:
        con.execute('BEGIN IMMEDIATE')
        got = fetch_json(con, rid)
        if got:
            con.execute('ROLLBACK')
            return got
        settle_expired(con)
        n = con.execute('SELECT * FROM notices WHERE notice_id=?', (notice_id,)).fetchone()
        if not n:
            con.execute('ROLLBACK')
            return 404, {'error': 'unknown notice'}
        if n['state'] != 'pending':
            resp = {'status': n['state'], 'notice_id': notice_id}
            remember(con, rid, 'decline', 409, resp)
            con.execute('COMMIT')
            return 409, resp
        _record_answer(con, n, 'declined', reason)
        con.execute('DELETE FROM holds WHERE notice_id=?', (notice_id,))
        close_project(con, n['batch_id'], n['candidate_no'], n['project_id'], 'declined')
        resp = {'status': 'declined', 'notice_id': notice_id,
                'candidate_no': n['candidate_no'], 'project_id': n['project_id']}
        remember(con, rid, 'decline', 200, resp)
        con.execute('COMMIT')
        return 200, resp
    except Exception:
        if con.in_transaction:
            con.execute('ROLLBACK')
        raise
    finally:
        con.close()


r.add('POST', '/notices/{notice_id}/decline', decline_notice)


def withdraw(body, batch_id, candidate_no):
    rid = body.get('request_id')
    if not rid:
        return 400, {'error': 'missing request_id'}
    con = connect()
    try:
        con.execute('BEGIN IMMEDIATE')
        got = fetch_json(con, rid)
        if got:
            con.execute('ROLLBACK')
            return got
        settle_expired(con)
        c = con.execute('SELECT * FROM candidates WHERE batch_id=? AND candidate_no=?',
                        (batch_id, candidate_no)).fetchone()
        if not c:
            con.execute('ROLLBACK')
            return 404, {'error': 'unknown candidate'}
        released = None
        acc = con.execute('SELECT * FROM acceptances WHERE batch_id=? AND candidate_no=?',
                          (batch_id, candidate_no)).fetchone()
        if acc:
            released = acc['project_id']
            con.execute('DELETE FROM acceptances WHERE batch_id=? AND candidate_no=?',
                        (batch_id, candidate_no))
            s = con.execute('SELECT school_id FROM projects WHERE project_id=?',
                            (released,)).fetchone()
            emit(con, s['school_id'], 'seat_release',
                 {'candidate_no': candidate_no, 'project_id': released,
                  'notice_id': acc['notice_id'], 'reason': 'withdrawn'})
        pend = con.execute('SELECT * FROM notices WHERE batch_id=? AND candidate_no=? '
                           "AND state='pending'", (batch_id, candidate_no)).fetchone()
        if pend:
            _record_answer(con, pend, 'cancelled', 'withdrawn')
            con.execute('DELETE FROM holds WHERE notice_id=?', (pend['notice_id'],))
        con.execute("UPDATE candidates SET status='exited' WHERE batch_id=? AND candidate_no=?",
                    (batch_id, candidate_no))
        for p in con.execute('SELECT project_id FROM preferences WHERE batch_id=? '
                             'AND candidate_no=?', (batch_id, candidate_no)).fetchall():
            close_project(con, batch_id, candidate_no, p['project_id'], 'exited')
        resp = {'status': 'exited', 'batch_id': batch_id, 'candidate_no': candidate_no,
                'released_project_id': released,
                'released_notice_id': pend['notice_id'] if pend else None}
        remember(con, rid, 'withdraw', 200, resp)
        con.execute('COMMIT')
        return 200, resp
    except Exception:
        if con.in_transaction:
            con.execute('ROLLBACK')
        raise
    finally:
        con.close()


r.add('POST', '/batches/{batch_id}/candidates/{candidate_no}/withdraw', withdraw)


# ---------------------------------------------------------------- 名额调整(校方提交)

def quota_change(body):
    rid = body.get('request_id')
    if not rid:
        return 400, {'error': 'missing request_id'}
    sid, pid, delta = body.get('school_id'), body.get('project_id'), body.get('delta')
    if not sid or not pid or not isinstance(delta, int) or delta == 0:
        return 400, {'error': 'school_id, project_id and non-zero integer delta are required'}
    con = connect()
    try:
        con.execute('BEGIN IMMEDIATE')
        prev = con.execute('SELECT * FROM quota_requests WHERE request_id=?', (rid,)).fetchone()
        if prev and prev['status'] in ('applied', 'rejected'):
            con.execute('ROLLBACK')
            return (200 if prev['status'] == 'applied' else 409), {
                'request_id': rid, 'status': prev['status'],
                'detail': prev['detail'], 'capacity': prev['capacity'],
                'delta': prev['delta'], 'project_id': prev['project_id']}
        p = con.execute('SELECT * FROM projects WHERE project_id=?', (pid,)).fetchone()
        if not p:
            con.execute('ROLLBACK')
            return 404, {'error': 'unknown project'}
        if p['school_id'] != sid:
            con.execute('ROLLBACK')
            return 403, {'error': 'project does not belong to this school'}
        batch_id = batch_for_project(con, pid)
        if batch_id:
            settle_expired(con)
        if delta > 0:
            newcap = p['capacity'] + delta
            status, detail = 'applied', 'added %d seat(s)' % delta
        else:
            n = -delta
            u = used(con, batch_id, pid) if batch_id else 0
            free = p['capacity'] - u
            if free >= n:
                newcap, status, detail = p['capacity'] - n, 'applied', 'reclaimed %d seat(s)' % n
            else:
                pend_n = con.execute("SELECT COUNT(*) c FROM notices WHERE batch_id=? "
                                     "AND project_id=? AND state='pending'",
                                     (batch_id, pid)).fetchone()['c'] if batch_id else 0
                newcap = p['capacity']
                if pend_n:
                    status = 'pending_verification'
                    detail = ('free=%d < %d and %d in-flight notice(s) may still free seats; '
                              'retry with the same request_id' % (free, n, pend_n))
                else:
                    status = 'rejected'
                    detail = 'free=%d < %d (occupied by acceptances)' % (free, n)
        if status == 'applied':
            con.execute('UPDATE projects SET capacity=? WHERE project_id=?', (newcap, pid))
        con.execute('INSERT OR REPLACE INTO quota_requests VALUES(?,?,?,?,?,?,?,?)',
                    (rid, sid, pid, delta, status, detail,
                     newcap if status == 'applied' else None, now()))
        resp = {'request_id': rid, 'status': status, 'detail': detail,
                'project_id': pid, 'school_id': sid, 'delta': delta}
        if status == 'applied':
            resp['capacity'] = newcap
            resp['free'] = newcap - (used(con, batch_id, pid) if batch_id else 0)
        con.execute('COMMIT')
        return (200 if status == 'applied' else
                202 if status == 'pending_verification' else 409), resp
    except Exception:
        if con.in_transaction:
            con.execute('ROLLBACK')
        raise
    finally:
        con.close()


r.add('POST', '/quota_change', quota_change)


# ---------------------------------------------------------------- 查询

def candidate_view(body, candidate_no):
    batch_id = body.get('batch_id') if isinstance(body, dict) else None
    con = connect()
    try:
        if not batch_id:
            row = con.execute('SELECT batch_id FROM candidates WHERE candidate_no=? '
                              "ORDER BY created_at DESC LIMIT 1", (candidate_no,)).fetchone()
            if not row:
                return 404, {'error': 'unknown candidate'}
            batch_id = row['batch_id']
        con.execute('BEGIN IMMEDIATE')
        settle_expired(con)
        con.execute('COMMIT')
        out = candidate_payload(con, batch_id, candidate_no)
        return (200, out) if out else (404, {'error': 'unknown candidate'})
    finally:
        con.close()


r.add('GET', '/candidates/{candidate_no}', candidate_view)


def batch_state(body, batch_id):
    con = connect()
    try:
        con.execute('BEGIN IMMEDIATE')
        settle_expired(con)
        con.execute('COMMIT')
        b = con.execute('SELECT * FROM batches WHERE batch_id=?', (batch_id,)).fetchone()
        if not b:
            return 404, {'error': 'unknown batch'}
        cands = [candidate_payload(con, batch_id, x['candidate_no']) for x in con.execute(
            'SELECT candidate_no FROM candidates WHERE batch_id=? ORDER BY candidate_no',
            (batch_id,)).fetchall()]
        projs = []
        for p in con.execute('SELECT * FROM projects ORDER BY project_id').fetchall():
            projs.append({'project_id': p['project_id'], 'school_id': p['school_id'],
                          'name': p['name'], 'capacity': p['capacity'],
                          'used': used(con, batch_id, p['project_id']),
                          'free': p['capacity'] - used(con, batch_id, p['project_id'])})
        return 200, {'batch_id': batch_id, 'status': b['status'],
                     'notify_ttl_s': b['notify_ttl_s'], 'basis_at': b['basis_at'],
                     'results_snapshot': json.loads(b['results_snapshot']),
                     'candidates': cands, 'projects': projs}
    finally:
        con.close()


r.add('GET', '/batches/{batch_id}/state', batch_state)


def school_roster(body, school_id, batch_id=None):
    con = connect()
    try:
        con.execute('BEGIN IMMEDIATE')
        settle_expired(con)
        con.execute('COMMIT')
        q = ("SELECT a.candidate_no, a.project_id, a.notice_id, a.accepted_at, a.accept_seq, "
             "p.name AS project_name FROM acceptances a JOIN projects p "
             "ON p.project_id=a.project_id WHERE p.school_id=?")
        args = [school_id]
        if batch_id:
            q += ' AND a.batch_id=?'
            args.append(batch_id)
        roster = [dict(x) for x in con.execute(q + ' ORDER BY a.accepted_at, a.candidate_no',
                                               args).fetchall()]
        projs = []
        for p in con.execute('SELECT * FROM projects WHERE school_id=? ORDER BY project_id',
                             (school_id,)).fetchall():
            u = 0
            pend = 0
            b = con.execute("SELECT batch_id FROM batches WHERE status='active' "
                            "ORDER BY created_at DESC LIMIT 1").fetchone()
            if b:
                u = used(con, b['batch_id'], p['project_id'])
                pend = con.execute("SELECT COUNT(*) c FROM notices WHERE batch_id=? "
                                   "AND project_id=? AND state='pending'",
                                   (b['batch_id'], p['project_id'])).fetchone()['c']
            projs.append({'project_id': p['project_id'], 'name': p['name'],
                          'capacity': p['capacity'], 'used': u,
                          'pending_notices': pend,
                          'free': p['capacity'] - u})
        return 200, {'school_id': school_id, 'roster': roster, 'projects': projs}
    finally:
        con.close()


r.add('GET', '/schools/{school_id}/roster', school_roster)
r.add('GET', '/schools/{school_id}/projects', school_roster)


def request_view(body, request_id):
    con = connect()
    try:
        row = con.execute('SELECT * FROM requests WHERE request_id=?', (request_id,)).fetchone()
        q = con.execute('SELECT * FROM quota_requests WHERE request_id=?', (request_id,)).fetchone()
        if row:
            return 200, {'request_id': request_id, 'op': row['op'],
                         'code': row['code'], 'response': json.loads(row['response'])}
        if q:
            return 200, {'request_id': request_id, 'op': 'quota_change',
                         'status': q['status'], 'detail': q['detail'],
                         'capacity': q['capacity'], 'school_id': q['school_id'],
                         'project_id': q['project_id'], 'delta': q['delta']}
        return 404, {'error': 'unknown request'}
    finally:
        con.close()


r.add('GET', '/requests/{request_id}', request_view)


# ---------------------------------------------------------------- 推送校方(重试 + 幂等)

def flush_once():
    con = connect()
    rows = con.execute('SELECT * FROM outbox WHERE acked=0 ORDER BY seq').fetchall()
    con.close()
    sent = 0
    for row in rows:
        con = connect()
        url = school_url(con, row['school_id'])
        con.close()
        if not url:
            continue
        payload = json.loads(row['payload'])
        payload.update({'event_id': row['event_id'], 'seq': row['sseq'],
                        'type': row['type'], 'school_id': row['school_id']})
        st, resp = post_json(url.rstrip('/') + '/inbox', payload, timeout=2)
        con = connect()
        if st == 200:
            con.execute('UPDATE outbox SET acked=1 WHERE seq=?', (row['seq'],))
            sent += 1
        else:
            con.execute('UPDATE outbox SET attempts=attempts+1 WHERE seq=?', (row['seq'],))
        con.close()
    return sent


def flush(body):
    flush_once()
    return outbox(body)


r.add('POST', '/flush', flush)


def outbox(body):
    con = connect()
    try:
        return 200, {'outbox': [dict(x) for x in con.execute(
            'SELECT seq, event_id, school_id, sseq, type, payload, acked, attempts FROM outbox '
            'ORDER BY seq').fetchall()]}
    finally:
        con.close()


r.add('GET', '/outbox', outbox)
r.add('GET', '/receipts', outbox)


def pusher_loop():
    while True:
        try:
            flush_once()
        except Exception:
            pass
        time.sleep(1)


def advance_clock(body):
    """测试钩子:只推进招生办的服务端时钟(通知截止按服务端时间判定)。"""
    CLOCK_OFFSET[0] += int(body.get('seconds', 0))
    return 200, {'clock_offset_s': CLOCK_OFFSET[0], 'server_time': now()}


r.add('POST', '/admin/advance_clock', advance_clock)


if __name__ == '__main__':
    init()
    threading.Thread(target=pusher_loop, daemon=True).start()
    print('admissions service on :%d, db=%s' % (PORT, DB))
    serve(r, PORT)
