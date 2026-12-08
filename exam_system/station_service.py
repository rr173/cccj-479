#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""考点检录服务:每个考点一个独立进程、一个独立 SQLite(station.db)。

职责:
  * 接收教务下发的场次/预约事件(按 event_id 去重、按站内连续 sseq 防乱序、
    按 version 处理墓碑);断网期间凭本地"已下发且仍有效"的预约照常检录;
  * 检录 POST /checkins:只认本站当前有效预约号;同一考生同一科目只实际检录一次,
    重复提交已成功的检录(或重放同一 request_id)返回原凭据;
  * 教务原子收回 POST /admin/reclaim:若该预约尚未检录则当场置 revoked(旧号不可复活),
    已检录则 409 并回传凭据 —— 并发检录与收回由单条 BEGIN IMMEDIATE 事务裁决,
    先到者生效,考生不可能凭新旧两个预约重复入场;
  * 停用事件到达后立即停止受影响场次的新检录,但已完成检录与原场次照常可查;
  * 检录回执持久排队推教务(断网不丢,恢复后幂等补发);POST /sync 拉取教务全量快照对账;
  * 查询:本站可检录名单、已检录名单、按预约号/凭据查询。
"""
import json
import os
import threading
import time
import uuid

from httpsrv import Router, serve
import exam_common as ec
import supp_common

BASE = os.path.dirname(os.path.abspath(__file__))
DB = os.environ.get('EXAM_STATION_DB', os.path.join(BASE, 'exam_station.db'))
PORT = int(os.environ.get('EXAM_STATION_PORT', '8041'))
STATION_ID = os.environ.get('EXAM_STATION_ID', 'station')
ADMIN_URL = os.environ.get('EXAM_ADMIN_URL', 'http://127.0.0.1:8031')
CLOCK_OFFSET = [0]
_wake = threading.Event()

SCHEMA = """
CREATE TABLE IF NOT EXISTS station(station_id TEXT PRIMARY KEY);
CREATE TABLE IF NOT EXISTS sessions(session_id TEXT PRIMARY KEY, subject_id TEXT,
    room_id TEXT, start_min INTEGER, end_min INTEGER, capacity INTEGER,
    provided_conditions TEXT, status TEXT, version INTEGER DEFAULT 0);
CREATE TABLE IF NOT EXISTS appointments(appt_no TEXT PRIMARY KEY, batch_id TEXT,
    candidate_no TEXT, subject_id TEXT, session_id TEXT, required_conditions TEXT,
    replaces TEXT, status TEXT, version INTEGER DEFAULT 0);
CREATE TABLE IF NOT EXISTS checkins(credential_id TEXT PRIMARY KEY, appt_no TEXT UNIQUE,
    candidate_no TEXT, subject_id TEXT, session_id TEXT, request_id TEXT,
    station_event_id TEXT, checked_at TEXT);
CREATE UNIQUE INDEX IF NOT EXISTS idx_station_checkin_once
    ON checkins(candidate_no, subject_id);
CREATE TABLE IF NOT EXISTS inbox(event_id TEXT PRIMARY KEY, sseq INTEGER, type TEXT,
    version INTEGER, payload TEXT, received_at TEXT);
CREATE TABLE IF NOT EXISTS sync_state(k TEXT PRIMARY KEY, v TEXT);
CREATE TABLE IF NOT EXISTS checkin_queue(event_id TEXT PRIMARY KEY, appt_no TEXT,
    payload TEXT, status TEXT, attempts INTEGER DEFAULT 0, created_at TEXT);
CREATE TABLE IF NOT EXISTS requests(request_id TEXT PRIMARY KEY, op TEXT, code INTEGER,
    response TEXT, created_at TEXT);
"""


def now():
    return time.strftime('%Y-%m-%dT%H:%M:%S',
                         time.localtime(time.time() + CLOCK_OFFSET[0]))


def connect():
    return supp_common.connect(DB)


def init():
    supp_common.init_schema(DB, SCHEMA)
    con = connect()
    con.execute('INSERT OR REPLACE INTO station VALUES(?)', (STATION_ID,))
    con.close()


r = Router()
r.add('GET', '/health', lambda body: (200, {'ok': True, 'service': 'exam_station',
                                            'station_id': STATION_ID}))


def jload(s, default):
    return json.loads(s) if s else default


def get_state(con, k):
    row = con.execute('SELECT v FROM sync_state WHERE k=?', (k,)).fetchone()
    return int(row['v']) if row else 0


def set_state(con, k, v):
    con.execute('INSERT OR REPLACE INTO sync_state VALUES(?,?)', (k, str(v)))


def fetch_request(con, rid):
    row = con.execute('SELECT code, response FROM requests WHERE request_id=?',
                      (rid,)).fetchone()
    if not row:
        return None
    return row['code'], json.loads(row['response'])


def remember(con, rid, op, code, body):
    con.execute('INSERT OR REPLACE INTO requests VALUES(?,?,?,?,?)',
                (rid, op, code, json.dumps(body, ensure_ascii=False), now()))


# ---------------------------------------------------------------- 事件应用(sseq 连续 + 幂等 + 版本)

def apply_payload(con, typ, payload):
    if typ == 'session_disable':
        row = con.execute('SELECT version FROM sessions WHERE session_id=?',
                          (payload['session_id'],)).fetchone()
        ver = int(payload.get('version', 1))
        if row is None:
            con.execute('INSERT INTO sessions(session_id, subject_id, room_id, start_min, '
                        'end_min, capacity, provided_conditions, status, version) '
                        "VALUES(?,?,?,?,?,?,?,'disabled',?)",
                        (payload['session_id'], payload.get('subject_id'),
                         payload.get('room_id'), payload.get('window_start'),
                         payload.get('window_end'), 0, '[]', ver))
        elif ver >= row['version']:
            con.execute("UPDATE sessions SET status='disabled', version=? WHERE session_id=?",
                        (ver, payload['session_id']))
    elif typ == 'appt_issue':
        no = payload['appt_no']
        ver = int(payload.get('version', 1))
        old = con.execute('SELECT * FROM appointments WHERE appt_no=?', (no,)).fetchone()
        if old and old['status'] == 'revoked':
            return  # 已收回的旧预约号不能复活
        if old and ver < old['version']:
            return
        con.execute('INSERT INTO appointments(appt_no, batch_id, candidate_no, subject_id, '
                    'session_id, required_conditions, replaces, status, version) '
                    'VALUES(?,?,?,?,?,?,?,?,?) ON CONFLICT(appt_no) DO UPDATE SET '
                    'batch_id=excluded.batch_id, candidate_no=excluded.candidate_no, '
                    'subject_id=excluded.subject_id, session_id=excluded.session_id, '
                    'required_conditions=excluded.required_conditions, '
                    'replaces=excluded.replaces, status=excluded.status, version=excluded.version',
                    (no, payload.get('batch_id'), payload['candidate_no'],
                     payload['subject_id'], payload['session_id'],
                     json.dumps(sorted(payload.get('required_conditions', []))),
                     payload.get('replaces'), 'valid', ver))

def apply_inbox(con):
    """只应用 last_sseq+1 起的连续事件;缺口留待重发,绝不乱序生效。"""
    last = get_state(con, 'last_sseq')
    while True:
        row = con.execute('SELECT * FROM inbox WHERE sseq=?', (last + 1,)).fetchone()
        if not row:
            break
        apply_payload(con, row['type'], json.loads(row['payload']))
        last += 1
        set_state(con, 'last_sseq', last)
    return last


def events(body):
    evs = body.get('events')
    if not isinstance(evs, list) or not evs:
        return 400, {'error': 'events list required'}
    con = connect()
    try:
        con.execute('BEGIN IMMEDIATE')
        for e in evs:
            eid, sseq = e.get('event_id'), e.get('sseq')
            if not eid or not isinstance(sseq, int):
                con.execute('ROLLBACK')
                return 400, {'error': 'event_id and integer sseq required'}
            if con.execute('SELECT 1 FROM inbox WHERE event_id=?', (eid,)).fetchone():
                continue
            con.execute('INSERT INTO inbox VALUES(?,?,?,?,?,?)',
                        (eid, sseq, e['type'], int(e.get('version', 1)),
                         json.dumps(e['payload'], ensure_ascii=False), now()))
        last = apply_inbox(con)
        con.execute('COMMIT')
        buffered = con.execute('SELECT COUNT(*) c FROM inbox WHERE sseq>?',
                               (last,)).fetchone()['c']
        return 200, {'station_id': STATION_ID, 'status': 'ok', 'last_sseq': last,
                     'buffered_gap': buffered}
    except Exception:
        if con.in_transaction:
            con.execute('ROLLBACK')
        raise
    finally:
        con.close()


r.add('POST', '/admin/events', events)


# ---------------------------------------------------------------- 全量快照对账(断网恢复)

def sync(body):
    st, resp = supp_common.post_json(
        ADMIN_URL.rstrip('/') + '/sync/' + STATION_ID, {}, timeout=5)
    if st is None:
        return 200, {'station_id': STATION_ID, 'source': 'local', 'offline': True,
                     'last_sseq': get_state(connect(), 'last_sseq')}
    con = connect()
    try:
        con.execute('BEGIN IMMEDIATE')
        for s in resp.get('sessions', []):
            old = con.execute('SELECT version FROM sessions WHERE session_id=?',
                              (s['session_id'],)).fetchone()
            if old is None or s['version'] >= old['version']:
                con.execute('INSERT INTO sessions(session_id, subject_id, room_id, start_min, '
                            'end_min, capacity, provided_conditions, status, version) '
                            'VALUES(?,?,?,?,?,?,?,?,?) ON CONFLICT(session_id) DO UPDATE SET '
                            'subject_id=excluded.subject_id, room_id=excluded.room_id, '
                            'start_min=excluded.start_min, end_min=excluded.end_min, '
                            'capacity=excluded.capacity, '
                            'provided_conditions=excluded.provided_conditions, '
                            'status=excluded.status, version=excluded.version',
                            (s['session_id'], s['subject_id'], s['room_id'], s['start_min'],
                             s['end_min'], s['capacity'],
                             json.dumps(s.get('provided_conditions', [])),
                             s['status'], s['version']))
        for a in resp.get('appointments', []):
            old = con.execute('SELECT status, version FROM appointments WHERE appt_no=?',
                              (a['appt_no'],)).fetchone()
            if old and old['status'] == 'revoked':
                continue  # 收回墓碑不被快照覆盖,旧号永不复活
            if old and a['version'] < old['version']:
                continue
            con.execute('INSERT INTO appointments(appt_no, batch_id, candidate_no, subject_id, '
                        'session_id, required_conditions, replaces, status, version) '
                        'VALUES(?,?,?,?,?,?,?,?,?) ON CONFLICT(appt_no) DO UPDATE SET '
                        'batch_id=excluded.batch_id, candidate_no=excluded.candidate_no, '
                        'subject_id=excluded.subject_id, session_id=excluded.session_id, '
                        'required_conditions=excluded.required_conditions, '
                        'replaces=excluded.replaces, status=excluded.status, '
                        'version=excluded.version',
                        (a['appt_no'], a['batch_id'], a['candidate_no'], a['subject_id'],
                         a['session_id'], json.dumps(a.get('required_conditions', [])),
                         a.get('replaces'), a['status'], a['version']))
        # 快照里的收回墓碑(仅当本地仍非 revoked 时补登)
        for no in resp.get('revoked_appt_nos', []):
            con.execute("UPDATE appointments SET status='revoked', version=version+1 "
                        'WHERE appt_no=? AND status != ?', (no, 'revoked'))
        last = apply_inbox(con)
        con.execute('COMMIT')
        return 200, {'station_id': STATION_ID, 'source': 'admin',
                     'sessions': len(resp.get('sessions', [])),
                     'appointments': len(resp.get('appointments', [])),
                     'revoked': len(resp.get('revoked_appt_nos', [])),
                     'last_sseq': last, 'server_time': resp.get('server_time')}
    except Exception:
        if con.in_transaction:
            con.execute('ROLLBACK')
        raise
    finally:
        con.close()


r.add('POST', '/sync', sync)


# ---------------------------------------------------------------- 教务原子收回

def reclaim(body):
    no = body.get('appt_no')
    if not no:
        return 400, {'error': 'missing appt_no'}
    con = connect()
    try:
        con.execute('BEGIN IMMEDIATE')
        a = con.execute('SELECT * FROM appointments WHERE appt_no=?', (no,)).fetchone()
        if not a:
            con.execute('ROLLBACK')
            return 404, {'error': 'unknown appointment: %s' % no}
        ci = con.execute('SELECT * FROM checkins WHERE appt_no=?', (no,)).fetchone()
        if ci:
            # 已成功检录不可收回/改签:回传凭据,教务据此保留检录并标记
            con.execute('COMMIT')
            return 409, {'status': 'checked_in', 'appt_no': no,
                         'credential_id': ci['credential_id'],
                         'station_event_id': ci['station_event_id'],
                         'checked_at': ci['checked_at']}
        if a['status'] == 'revoked':
            con.execute('COMMIT')
            return 200, {'appt_no': no, 'status': 'revoked', 'idempotent': True}
        con.execute("UPDATE appointments SET status='revoked', version=version+1 "
                    'WHERE appt_no=?', (no,))
        con.execute('COMMIT')
        return 200, {'appt_no': no, 'status': 'revoked'}
    except Exception:
        if con.in_transaction:
            con.execute('ROLLBACK')
        raise
    finally:
        con.close()


r.add('POST', '/admin/reclaim', reclaim)


# ---------------------------------------------------------------- 检录

def _current_minutes():
    return int((time.time() + CLOCK_OFFSET[0]) // 60 % (24 * 60))


def checkin(body):
    rid = body.get('request_id')
    no = body.get('appt_no')
    if not rid:
        return 400, {'error': 'missing request_id'}
    if not no:
        return 400, {'error': 'missing appt_no'}
    con = connect()
    try:
        old = fetch_request(con, rid)
        if old:  # 回执丢失/客户端重放:返回原凭据,绝不重复入场
            return old
        con.execute('BEGIN IMMEDIATE')
        a = con.execute('SELECT * FROM appointments WHERE appt_no=?', (no,)).fetchone()
        if not a:
            con.execute('ROLLBACK')
            resp = (404, {'error': 'unknown appointment: %s' % no})
            remember(con, rid, 'checkin', *resp)
            return resp
        if a['status'] != 'valid':
            con.execute('ROLLBACK')
            resp = (409, {'error': 'appointment not active (status=%s)' % a['status'],
                          'appt_no': no, 'status_': a['status']})
            remember(con, rid, 'checkin', *resp)
            return resp
        s = con.execute('SELECT * FROM sessions WHERE session_id=?',
                        (a['session_id'],)).fetchone()
        if s and s['status'] == 'disabled':
            con.execute('ROLLBACK')
            resp = (409, {'error': 'session disabled, check-in closed',
                          'appt_no': no, 'session_id': a['session_id']})
            remember(con, rid, 'checkin', *resp)
            return resp
        dup = con.execute('SELECT * FROM checkins WHERE appt_no=?', (no,)).fetchone()
        if dup:
            con.execute('COMMIT')
            resp = (200, {'appt_no': no, 'credential_id': dup['credential_id'],
                          'candidate_no': dup['candidate_no'],
                          'subject_id': dup['subject_id'],
                          'session_id': dup['session_id'], 'checked_at': dup['checked_at'],
                          'idempotent': True})
            remember(con, rid, 'checkin', *resp)
            return resp
        prior = con.execute('SELECT * FROM checkins WHERE candidate_no=? AND subject_id=?',
                            (a['candidate_no'], a['subject_id'])).fetchone()
        if prior:
            con.execute('ROLLBACK')
            resp = (409, {'error': 'candidate already checked in this subject',
                          'existing_credential_id': prior['credential_id'],
                          'existing_appt_no': prior['appt_no']})
            remember(con, rid, 'checkin', *resp)
            return resp
        cid = ec.credential_id(STATION_ID, no)
        eid = 'CI' + uuid.uuid4().hex[:12]
        ts = now()
        con.execute('INSERT INTO checkins(credential_id, appt_no, candidate_no, subject_id, '
                    'session_id, request_id, station_event_id, checked_at) '
                    'VALUES(?,?,?,?,?,?,?,?)',
                    (cid, no, a['candidate_no'], a['subject_id'], a['session_id'],
                     rid, eid, ts))
        payload = {'event_id': eid, 'appt_no': no, 'candidate_no': a['candidate_no'],
                   'subject_id': a['subject_id'], 'session_id': a['session_id'],
                   'credential_id': cid, 'checked_at': ts}
        con.execute('INSERT INTO checkin_queue VALUES(?,?,?,?,?,?)',
                    (eid, no, json.dumps(payload, ensure_ascii=False), 'queued', 0, ts))
        con.execute('COMMIT')
        # 立即尝试推送教务(失败则后台补发)
        try:
            _push_one(connect(), eid)
        except Exception:
            pass
        _wake.set()
        resp = (200, {'appt_no': no, 'credential_id': cid,
                      'candidate_no': a['candidate_no'], 'subject_id': a['subject_id'],
                      'session_id': a['session_id'], 'checked_at': ts,
                      'station_id': STATION_ID})
        remember(con, rid, 'checkin', *resp)
        return resp
    except Exception:
        if con.in_transaction:
            con.execute('ROLLBACK')
        raise
    finally:
        con.close()


r.add('POST', '/checkins', checkin)


def checkin_lookup(body, credential_id):
    con = connect()
    try:
        row = con.execute('SELECT * FROM checkins WHERE credential_id=?',
                          (credential_id,)).fetchone()
        if not row:
            return 404, {'error': 'unknown credential'}
        return 200, dict(row)
    finally:
        con.close()


r.add('GET', '/checkins/{credential_id}', checkin_lookup)


# ---------------------------------------------------------------- 查询:可检录名单 / 已检录

def checkin_roster(body):
    """本站当前可检录名单:已下发且仍有效的预约,其场次未停用。"""
    con = connect()
    try:
        rows = con.execute(
            "SELECT a.appt_no, a.candidate_no, a.subject_id, a.session_id, "
            "a.required_conditions, s.status AS session_status, s.start_min, s.end_min, "
            "s.room_id FROM appointments a LEFT JOIN sessions s ON a.session_id=s.session_id "
            "WHERE a.status='valid' ORDER BY a.candidate_no, a.subject_id").fetchall()
        out = []
        for x in rows:
            d = dict(x)
            d['required_conditions'] = jload(x['required_conditions'], [])
            d['checkin_open'] = x['session_status'] != 'disabled'
            if x['start_min'] is not None:
                d['start_hhmm'] = ec.hhmm(x['start_min'])
                d['end_hhmm'] = ec.hhmm(x['end_min'])
            out.append(d)
        return 200, {'station_id': STATION_ID, 'roster': out, 'count': len(out)}
    finally:
        con.close()


r.add('GET', '/roster', checkin_roster)


def checked_list(body):
    """本站已完成检录(停用场次的历史检录照常可查)。"""
    con = connect()
    try:
        rows = con.execute('SELECT c.*, s.status AS session_status, s.room_id FROM checkins c '
                           'LEFT JOIN sessions s ON c.session_id=s.session_id '
                           'ORDER BY c.checked_at, c.appt_no').fetchall()
        return 200, {'station_id': STATION_ID, 'checkins': [dict(x) for x in rows],
                     'count': len(rows)}
    finally:
        con.close()


r.add('GET', '/checkins', checked_list)


def appointments_list(body):
    con = connect()
    try:
        rows = con.execute('SELECT * FROM appointments ORDER BY candidate_no, subject_id, '
                           'appt_no').fetchall()
        out = []
        for x in rows:
            d = dict(x)
            d['required_conditions'] = jload(x['required_conditions'], [])
            out.append(d)
        return 200, {'station_id': STATION_ID, 'appointments': out}
    finally:
        con.close()


r.add('GET', '/appointments', appointments_list)


def sessions_list(body):
    con = connect()
    try:
        rows = con.execute('SELECT * FROM sessions ORDER BY session_id').fetchall()
        out = []
        for x in rows:
            d = dict(x)
            d['provided_conditions'] = jload(x['provided_conditions'], [])
            if x['start_min'] is not None:
                d['start_hhmm'] = ec.hhmm(x['start_min'])
                d['end_hhmm'] = ec.hhmm(x['end_min'])
            out.append(d)
        return 200, {'station_id': STATION_ID, 'sessions': out}
    finally:
        con.close()


r.add('GET', '/sessions', sessions_list)


# ---------------------------------------------------------------- 后台:回执补发 / 快照同步

def _push_one(con, eid):
    q = con.execute('SELECT * FROM checkin_queue WHERE event_id=?', (eid,)).fetchone()
    if not q or q['status'] == 'acked':
        return
    payload = json.loads(q['payload'])
    st, resp = supp_common.post_json(
        ADMIN_URL.rstrip('/') + '/stations/%s/checkins' % STATION_ID, payload, timeout=4)
    con.execute('UPDATE checkin_queue SET attempts=attempts+1 WHERE event_id=?', (eid,))
    if st == 200:
        con.execute("UPDATE checkin_queue SET status='acked' WHERE event_id=?", (eid,))


def background_loop():
    while True:
        try:
            _wake.wait(timeout=1.5)
            _wake.clear()
            con = connect()
            try:
                for q in con.execute("SELECT event_id FROM checkin_queue WHERE status!='acked'"):
                    _push_one(con, q['event_id'])
            finally:
                con.close()
        except Exception as e:
            ec.log(STATION_ID, 'background error: %s' % e)
            time.sleep(1.0)


if __name__ == '__main__':
    init()
    threading.Thread(target=background_loop, daemon=True).start()
    print('exam station service on :%d, station=%s, db=%s' % (PORT, STATION_ID, DB))
    serve(r, PORT)
