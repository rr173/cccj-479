#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""教务(联考办)检录/改签服务:独立进程,自持 SQLite(admin.db)。

职责:
  * 开批 POST /batches:录入考点/机房/科目/考生、已排定预约与可接收改签的场次
    (场次含科目、考点、机房、起止、容量、所提供条件;预约含获准考点与所需条件),
    并把预约按考点下发(outbox,事件号幂等、站内连续 sseq);
  * 停用 POST /deactivations:提交考点+机房+停用时间段,与该机房停用时间实际重叠的
    场次全部停用;受影响且未检录的预约先向原考点收回(原子:已检录则收回失败并保留
    检录),原考点不可达/结果不明 → 待核实;收回成功者在 容量/科目/获准考点/所需条件/
    该考生其他预约(含同一人多门科目同时改签)约束下做最优改签:
    最大化改签数,平手按(考号,科目编号)排序取场次编号序列字典序最小,排不上=待安排;
  * 旧预约号一旦收回不可复活;新预约(新号)在目标考点受理后才对考生显示"已改签",
    此前显示改签待下发;成功检录永不被改签覆盖;
  * 同一停用请求可续办、重传送回原办理结果;后台自动重试待核实收回、待下发新预约;
  * 受理考点推送的检录回执(幂等),同一考生同一科目只承认一次实际检录;
  * 查询:改签进度、考生当前安排、请求号办理结果;考点经 POST /sync 拉取本站快照。
"""
import json
import os
import threading
import time
import uuid
from collections import defaultdict

from httpsrv import Router, serve
import exam_common as ec
import supp_common

BASE = os.path.dirname(os.path.abspath(__file__))
DB = os.environ.get('EXAM_ADMIN_DB', os.path.join(BASE, 'exam_admin.db'))
PORT = int(os.environ.get('EXAM_ADMIN_PORT', '8031'))
CLOCK_OFFSET = [0]

SCHEMA = """
CREATE TABLE IF NOT EXISTS batches(batch_id TEXT PRIMARY KEY, min_transfer INTEGER,
    opened_at TEXT);
CREATE TABLE IF NOT EXISTS sites(site_id TEXT PRIMARY KEY, name TEXT, url TEXT);
CREATE TABLE IF NOT EXISTS rooms(room_id TEXT PRIMARY KEY, site_id TEXT, name TEXT);
CREATE TABLE IF NOT EXISTS subjects(subject_id TEXT PRIMARY KEY, subject_no TEXT, name TEXT);
CREATE TABLE IF NOT EXISTS candidates(candidate_no TEXT PRIMARY KEY, name TEXT);
CREATE TABLE IF NOT EXISTS sessions(session_id TEXT PRIMARY KEY, batch_id TEXT,
    subject_id TEXT, site_id TEXT, room_id TEXT, start_min INTEGER, end_min INTEGER,
    capacity INTEGER, provided_conditions TEXT, status TEXT, deactivation_id TEXT,
    version INTEGER DEFAULT 1);
CREATE TABLE IF NOT EXISTS appointments(appt_no TEXT PRIMARY KEY, batch_id TEXT,
    candidate_no TEXT, subject_id TEXT, allowed_site TEXT, required_conditions TEXT,
    session_id TEXT, site_id TEXT, status TEXT, replaces TEXT, replaced_by TEXT,
    deactivation_id TEXT, version INTEGER DEFAULT 1, created_at TEXT);
CREATE TABLE IF NOT EXISTS checkins(credential_id TEXT PRIMARY KEY, appt_no TEXT UNIQUE,
    candidate_no TEXT, subject_id TEXT, site_id TEXT, session_id TEXT,
    station_event_id TEXT, checked_at TEXT);
CREATE UNIQUE INDEX IF NOT EXISTS idx_checkin_once ON checkins(candidate_no, subject_id);
CREATE TABLE IF NOT EXISTS deactivations(request_id TEXT PRIMARY KEY, batch_id TEXT,
    room_id TEXT, window_start INTEGER, window_end INTEGER, reason TEXT, status TEXT,
    detail TEXT, created_at TEXT, updated_at TEXT);
CREATE TABLE IF NOT EXISTS deact_appts(request_id TEXT, appt_no TEXT, outcome TEXT,
    new_appt_no TEXT, new_session_id TEXT, PRIMARY KEY(request_id, appt_no));
CREATE TABLE IF NOT EXISTS requests(request_id TEXT PRIMARY KEY, op TEXT, code INTEGER,
    response TEXT, created_at TEXT);
CREATE TABLE IF NOT EXISTS outbox(seq INTEGER PRIMARY KEY AUTOINCREMENT,
    event_id TEXT UNIQUE, station_id TEXT, sseq INTEGER, type TEXT, payload TEXT,
    version INTEGER, acked INTEGER DEFAULT 0, attempts INTEGER DEFAULT 0, created_at TEXT);
CREATE TABLE IF NOT EXISTS station_acks(station_id TEXT, sseq INTEGER, event_id TEXT,
    acked_at TEXT, PRIMARY KEY(station_id, sseq));
CREATE TABLE IF NOT EXISTS checkin_inbox(station_id TEXT, event_id TEXT,
    PRIMARY KEY(station_id, event_id));
"""

PROCESS_LOCK = threading.RLock()
_wake = threading.Event()


def now():
    return time.strftime('%Y-%m-%dT%H:%M:%S',
                         time.localtime(time.time() + CLOCK_OFFSET[0]))


def connect():
    return supp_common.connect(DB)


def init():
    supp_common.init_schema(DB, SCHEMA)


r = Router()

r.add('GET', '/health', lambda body: (200, {'ok': True, 'service': 'exam_admin'}))


# ---------------------------------------------------------------- 基础工具

def fetch_request(con, rid):
    row = con.execute('SELECT code, response FROM requests WHERE request_id=?',
                      (rid,)).fetchone()
    if not row:
        return None
    return row['code'], json.loads(row['response'])


def remember(con, rid, op, code, body):
    con.execute('INSERT OR REPLACE INTO requests VALUES(?,?,?,?,?)',
                (rid, op, code, json.dumps(body, ensure_ascii=False), now()))


def site_url(con, site_id):
    row = con.execute('SELECT url FROM sites WHERE site_id=?', (site_id,)).fetchone()
    return row['url'] if row else None


def emit(con, station_id, typ, payload, version=1):
    """写一条发往考点的事件;站内 sseq 连续,考点据此防乱序、按 event_id 去重。"""
    nxt = con.execute('SELECT COALESCE(MAX(sseq),0)+1 n FROM outbox WHERE station_id=?',
                      (station_id,)).fetchone()['n']
    eid = 'EV' + uuid.uuid4().hex[:12]
    con.execute('INSERT INTO outbox(event_id, station_id, sseq, type, payload, version, '
                'created_at) VALUES(?,?,?,?,?,?,?)',
                (eid, station_id, nxt, typ,
                 json.dumps(payload, ensure_ascii=False), version, now()))
    return eid, nxt


def jload(s, default):
    if not s:
        return default
    return json.loads(s)


def session_view(row):
    d = dict(row)
    d['provided_conditions'] = jload(d.get('provided_conditions'), [])
    d['start_hhmm'] = ec.hhmm(d['start_min'])
    d['end_hhmm'] = ec.hhmm(d['end_min'])
    return d


def appt_view(row):
    d = dict(row)
    d['required_conditions'] = jload(d.get('required_conditions'), [])
    # allowed_site 列内存获准考点编号列表(JSON);兼容历史单值
    raw = d.get('allowed_site')
    if isinstance(raw, str):
        try:
            parsed = json.loads(raw)
            d['allowed_sites'] = parsed if isinstance(parsed, list) else [parsed]
        except (ValueError, TypeError):
            d['allowed_sites'] = [raw] if raw else []
    else:
        d['allowed_sites'] = []
    return d


def allowed_sites_of(body):
    """从请求取获准考点列表:优先 allowed_sites(数组),兼容单个 allowed_site。"""
    if body.get('allowed_sites'):
        return list(body['allowed_sites'])
    if body.get('allowed_site'):
        return [body['allowed_site']]
    return []


# ---------------------------------------------------------------- 开批

def open_batch(body):
    rid = body.get('request_id')
    if not rid:
        return 400, {'error': 'missing request_id'}
    con = connect()
    try:
        con.execute('BEGIN IMMEDIATE')
        old = fetch_request(con, rid)
        if old:
            con.execute('COMMIT')
            return old
        bid = body.get('batch_id')
        if not bid:
            con.execute('ROLLBACK')
            return 400, {'error': 'missing batch_id'}
        if con.execute('SELECT 1 FROM batches WHERE batch_id=?', (bid,)).fetchone():
            con.execute('ROLLBACK')
            return 409, {'error': 'batch already exists: %s' % bid}
        try:
            min_transfer = int(body.get('min_transfer_minutes', 0))
        except (TypeError, ValueError):
            con.execute('ROLLBACK')
            return 400, {'error': 'min_transfer_minutes must be integer minutes'}
        con.execute('INSERT INTO batches VALUES(?,?,?)', (bid, min_transfer, now()))

        for s in body.get('sites', []):
            con.execute('INSERT INTO sites VALUES(?,?,?)',
                        (s['site_id'], s.get('name', s['site_id']), s['url']))
        for rm in body.get('rooms', []):
            con.execute('INSERT INTO rooms VALUES(?,?,?)',
                        (rm['room_id'], rm['site_id'], rm.get('name', rm['room_id'])))
        for sj in body.get('subjects', []):
            con.execute('INSERT INTO subjects VALUES(?,?,?)',
                        (sj['subject_id'], sj.get('subject_no', sj['subject_id']),
                         sj.get('name', sj['subject_id'])))
        for c in body.get('candidates', []):
            con.execute('INSERT OR REPLACE INTO candidates VALUES(?,?)',
                        (c['candidate_no'], c.get('name', c['candidate_no'])))

        site_ids = {x['site_id'] for x in con.execute('SELECT site_id FROM sites')}
        room_site = {x['room_id']: x['site_id']
                     for x in con.execute('SELECT room_id, site_id FROM rooms')}
        subj_ids = {x['subject_id'] for x in con.execute('SELECT subject_id FROM subjects')}
        cand_ids = {x['candidate_no']
                    for x in con.execute('SELECT candidate_no FROM candidates')}

        sessions = body.get('sessions', [])
        sess_ids = set()
        for s in sessions:
            sid = s['session_id']
            if sid in sess_ids:
                raise ValueError('duplicate session_id: %s' % sid)
            sess_ids.add(sid)
            if s['site_id'] not in site_ids:
                raise ValueError('unknown site for session %s' % sid)
            if s.get('room_id') not in room_site or room_site[s['room_id']] != s['site_id']:
                raise ValueError('room %s not at site %s' % (s.get('room_id'), s['site_id']))
            if s['subject_id'] not in subj_ids:
                raise ValueError('unknown subject for session %s' % sid)
            st_min, en_min = ec.to_minutes(s['start']), ec.to_minutes(s['end'])
            if en_min <= st_min:
                raise ValueError('session %s end must be after start' % sid)
            cond = sorted(s.get('provided_conditions', []))
            con.execute('INSERT INTO sessions(session_id, batch_id, subject_id, site_id, '
                        'room_id, start_min, end_min, capacity, provided_conditions, status) '
                        'VALUES(?,?,?,?,?,?,?,?,?,?)',
                        (sid, bid, s['subject_id'], s['site_id'], s['room_id'],
                         st_min, en_min, int(s['capacity']), json.dumps(cond), 'active'))

        appts = body.get('appointments', [])
        appt_nos = set()
        for a in appts:
            no = a['appt_no']
            if no in appt_nos:
                raise ValueError('duplicate appt_no: %s' % no)
            appt_nos.add(no)
            if a['candidate_no'] not in cand_ids:
                raise ValueError('unknown candidate for appt %s' % no)
            if a['subject_id'] not in subj_ids:
                raise ValueError('unknown subject for appt %s' % no)
            allowed = allowed_sites_of(a)
            if not allowed or any(x not in site_ids for x in allowed):
                raise ValueError('unknown allowed site for appt %s' % no)
            srow = con.execute('SELECT * FROM sessions WHERE session_id=?',
                               (a['session_id'],)).fetchone()
            if not srow:
                raise ValueError('unknown session for appt %s' % no)
            if srow['subject_id'] != a['subject_id'] or srow['site_id'] not in allowed:
                raise ValueError('appt %s session mismatches subject/allowed site' % no)
            req = sorted(a.get('required_conditions', []))
            if not ec.conditions_satisfied(req, jload(srow['provided_conditions'], [])):
                raise ValueError('appt %s required conditions not provided by its session' % no)
            con.execute('INSERT INTO appointments(appt_no, batch_id, candidate_no, subject_id, '
                        'allowed_site, required_conditions, session_id, site_id, status, '
                        'created_at) VALUES(?,?,?,?,?,?,?,?,?,?)',
                        (no, bid, a['candidate_no'], a['subject_id'],
                         json.dumps(sorted(allowed)), json.dumps(req),
                         srow['session_id'], srow['site_id'], 'valid', now()))
            # 初始下发:预约事件发往其实际所在考点
            emit(con, srow['site_id'], 'appt_issue',
                 {'appt_no': no, 'batch_id': bid, 'candidate_no': a['candidate_no'],
                  'subject_id': a['subject_id'], 'session_id': srow['session_id'],
                  'required_conditions': req, 'version': 1}, version=1)

        resp = {'batch_id': bid, 'sites': len(site_ids), 'rooms': len(room_site),
                'subjects': len(subj_ids), 'candidates': len(cand_ids),
                'sessions': len(sessions), 'appointments': len(appts),
                'min_transfer_minutes': min_transfer}
        remember(con, rid, 'open_batch', 200, resp)
        con.execute('COMMIT')
        _wake.set()  # 提交后立即下发,后台循环仍负责重试兜底
        return 200, resp
    except Exception as e:
        if con.in_transaction:
            con.execute('ROLLBACK')
        return 400, {'error': str(e)}
    finally:
        con.close()


r.add('POST', '/batches', open_batch)


def batch_get(body, batch_id):
    con = connect()
    try:
        b = con.execute('SELECT * FROM batches WHERE batch_id=?', (batch_id,)).fetchone()
        if not b:
            return 404, {'error': 'unknown batch'}
        sessions = [session_view(x) for x in con.execute(
            'SELECT * FROM sessions WHERE batch_id=? ORDER BY session_id', (batch_id))]
        appts = [appt_view(x) for x in con.execute(
            'SELECT * FROM appointments WHERE batch_id=? ORDER BY appt_no', (batch_id))]
        return 200, {'batch_id': batch_id,
                     'min_transfer_minutes': b['min_transfer'],
                     'opened_at': b['opened_at'], 'sessions': sessions,
                     'appointments': appts}
    finally:
        con.close()


r.add('GET', '/batches/{batch_id}', batch_get)


# ---------------------------------------------------------------- 停用 + 改签编排

def _reclaim_at_station(con, appt):
    """向原考点原子收回预约。返回 ('reclaimed'|'checked_in'|'unreachable', info)。"""
    url = site_url(con, appt['site_id'])
    if not url:
        return 'unreachable', {'error': 'no site url'}
    st, resp = supp_common.post_json(url.rstrip('/') + '/admin/reclaim',
                                     {'appt_no': appt['appt_no'],
                                      'request_id': 'reclaim-' + appt['appt_no']}, timeout=4)
    if st is None:
        return 'unreachable', resp
    if st == 409 or (isinstance(resp, dict) and resp.get('status') == 'checked_in'):
        return 'checked_in', resp
    if st in (200,):
        return 'reclaimed', resp
    return 'unreachable', resp


def _record_checkin(con, appt, info):
    """考点收回时发现已检录:把该检录入账(管理侧权威状态随之置为 checked_in)。"""
    cid = info.get('credential_id') or ec.credential_id(appt['site_id'], appt['appt_no'])
    con.execute('INSERT OR IGNORE INTO checkins(credential_id, appt_no, candidate_no, '
                'subject_id, site_id, session_id, station_event_id, checked_at) '
                'VALUES(?,?,?,?,?,?,?,?)',
                (cid, appt['appt_no'], appt['candidate_no'], appt['subject_id'],
                 appt['site_id'], appt['session_id'],
                 info.get('station_event_id'), info.get('checked_at', now())))
    con.execute("UPDATE appointments SET status='checked_in', version=version+1 "
                'WHERE appt_no=?', (appt['appt_no'],))


def _build_solver_inputs(con, batch_id, pool_nos):
    """构造求解器输入:可用场次、待排预约、他人/他科既定场次固定项、各场次已占容量。

    待排池(pool)内预约不占固定项/容量;其余有效预约(valid/issuing/checked_in/
    pending_verification,后者原预约仍可能有效)都作为硬约束固定项并占容量。
    """
    min_transfer = con.execute('SELECT min_transfer FROM batches WHERE batch_id=?',
                               (batch_id,)).fetchone()['min_transfer']
    sessions = []
    for s in con.execute("SELECT * FROM sessions WHERE batch_id=? AND status='active' "
                         'ORDER BY session_id', (batch_id,)):
        d = session_view(s)
        sessions.append({'session_id': d['session_id'], 'subject_id': d['subject_id'],
                         'site_id': d['site_id'], 'start_min': d['start_min'],
                         'end_min': d['end_min'], 'capacity': d['capacity'],
                         'provided_conditions': d['provided_conditions'], 'status': 'active'})
    pool = []
    for no in pool_nos:
        a = con.execute('SELECT * FROM appointments WHERE appt_no=?', (no,)).fetchone()
        av = appt_view(a)
        pool.append({'appt_no': a['appt_no'], 'candidate_no': a['candidate_no'],
                     'subject_id': a['subject_id'], 'allowed_sites': av['allowed_sites'],
                     'required_conditions': jload(a['required_conditions'], [])})
    fixed = defaultdict(list)
    loads = defaultdict(int)
    placeholders = ','.join('?' for _ in pool_nos)
    sql = ('SELECT a.appt_no, a.candidate_no, a.session_id, s.start_min, s.end_min, '
           "s.site_id FROM appointments a JOIN sessions s ON a.session_id=s.session_id "
           "WHERE a.batch_id=? AND a.status IN ('valid','checked_in','issuing',"
           "'pending_verification')")
    params = [batch_id]
    if pool_nos:
        sql += ' AND a.appt_no NOT IN (%s)' % placeholders
        params.extend(pool_nos)
    for x in con.execute(sql, params):
        fixed[x['candidate_no']].append((x['start_min'], x['end_min'], x['site_id']))
        loads[x['session_id']] += 1
    return pool, sessions, dict(fixed), dict(loads), min_transfer


def _solve_and_issue(con, batch_id, request_id):
    """对当前所有"已收回但尚未安排"的预约跑最优改签并下发新预约。

    全局待安排池保证:先前停用排不上的、以及后续待核实转收回的预约,都会在容量
    释放/转收回成功后被重新考虑;既定新预约(issuing/valid)作为固定项不再移动。
    """
    pool_rows = con.execute(
        "SELECT appt_no FROM appointments WHERE batch_id=? AND status='reclaimed' "
        'AND replaced_by IS NULL ORDER BY candidate_no, subject_id, appt_no',
        (batch_id,)).fetchall()
    pool_nos = [x['appt_no'] for x in pool_rows]
    if not pool_nos:
        return {'reassigned': 0, 'unplaced': 0, 'items': []}
    pool, sessions, fixed, loads, min_transfer = _build_solver_inputs(
        con, batch_id, pool_nos)
    assignment = ec.solve_reassignment(pool, sessions, fixed, min_transfer, loads)

    items, reassigned, unplaced = [], 0, 0
    for a in pool:
        sid = assignment[a['appt_no']]
        old = con.execute('SELECT * FROM appointments WHERE appt_no=?',
                          (a['appt_no'],)).fetchone()
        if sid is None:
            unplaced += 1
            items.append({'appt_no': a['appt_no'], 'candidate_no': a['candidate_no'],
                          'subject_id': a['subject_id'], 'outcome': 'unplaced'})
            con.execute('UPDATE deact_appts SET outcome=? WHERE request_id=? AND appt_no=?',
                        ('unplaced', old['deactivation_id'], a['appt_no']))
            continue
        target = con.execute('SELECT * FROM sessions WHERE session_id=?', (sid,)).fetchone()
        new_no = ec.derive_id('AP-', a['appt_no'], 'R', request_id or old['deactivation_id'])
        # 同一旧预约只会被收回一次;若新号已存在(续办重跑),幂等沿用
        exists = con.execute('SELECT 1 FROM appointments WHERE appt_no=?',
                             (new_no,)).fetchone()
        if not exists:
            con.execute('INSERT INTO appointments(appt_no, batch_id, candidate_no, subject_id, '
                        'allowed_site, required_conditions, session_id, site_id, status, '
                        'replaces, deactivation_id, created_at) '
                        'VALUES(?,?,?,?,?,?,?,?,?,?,?,?)',
                        (new_no, batch_id, a['candidate_no'], a['subject_id'],
                         old['allowed_site'], old['required_conditions'], sid,
                         target['site_id'], 'issuing', a['appt_no'],
                         old['deactivation_id'], now()))
            con.execute('UPDATE appointments SET replaced_by=?, version=version+1 '
                        'WHERE appt_no=?', (new_no, a['appt_no']))
            emit(con, target['site_id'], 'appt_issue',
                 {'appt_no': new_no, 'batch_id': batch_id,
                  'candidate_no': a['candidate_no'], 'subject_id': a['subject_id'],
                  'session_id': sid,
                  'required_conditions': jload(old['required_conditions'], []),
                  'allowed_sites': a['allowed_sites'],
                  'replaces': a['appt_no'], 'version': 1})
        con.execute('UPDATE deact_appts SET outcome=?, new_appt_no=?, new_session_id=? '
                    'WHERE request_id=? AND appt_no=?',
                    ('reassigned', new_no, sid, old['deactivation_id'], a['appt_no']))
        reassigned += 1
        items.append({'appt_no': a['appt_no'], 'candidate_no': a['candidate_no'],
                      'subject_id': a['subject_id'], 'outcome': 'reassigned',
                      'new_appt_no': new_no, 'new_session_id': sid})
    return {'reassigned': reassigned, 'unplaced': unplaced, 'items': items}


def process_deactivation(con, request_id, body):
    """停用处理主体(调用方持有 PROCESS_LOCK 与写事务边界由本函数管理)。"""
    bid = body['batch_id']
    room_id = body['room_id']
    w_start = ec.to_minutes(body['window_start'])
    w_end = ec.to_minutes(body['window_end'])
    if w_end <= w_start:
        return 400, {'error': '停用窗口结束必须晚于开始'}
    room = con.execute('SELECT * FROM rooms WHERE room_id=?', (room_id,)).fetchone()
    if not room:
        return 404, {'error': 'unknown room: %s' % room_id}
    if not con.execute('SELECT 1 FROM batches WHERE batch_id=?', (bid,)).fetchone():
        return 404, {'error': 'unknown batch: %s' % bid}

    con.execute('INSERT OR IGNORE INTO deactivations VALUES(?,?,?,?,?,?,?,?,?,?)',
                (request_id, bid, room_id, w_start, w_end, body.get('reason'),
                 'processing', None, now(), now()))

    # 1) 与停用时间实际重叠的机房场次全部停用(半开区间,首尾相接不算重叠)
    hit = con.execute('SELECT * FROM sessions WHERE room_id=? AND status=?',
                      (room_id, 'active')).fetchall()
    disabled_ids = []
    for s in hit:
        if ec.overlap(w_start, w_end, s['start_min'], s['end_min']):
            con.execute("UPDATE sessions SET status='disabled', deactivation_id=?, "
                        'version=version+1 WHERE session_id=?', (request_id, s['session_id']))
            disabled_ids.append(s['session_id'])
            emit(con, s['site_id'], 'session_disable',
                 {'session_id': s['session_id'], 'room_id': room_id,
                  'window_start': w_start, 'window_end': w_end,
                  'version': s['version'] + 1,
                  'deactivation_id': request_id})

    # 2) 受影响预约:已检录的直接保留(不发起收回);其余向原考点收回,不可达/不明 → 待核实
    affected = con.execute(
        "SELECT * FROM appointments WHERE session_id IN (%s) AND status IN "
        "('valid','issuing','pending_verification','checked_in') " %
        ','.join('?' for _ in disabled_ids), disabled_ids).fetchall() \
        if disabled_ids else []
    reclaim_ok, pending, checked = [], [], []
    for a in affected:
        con.execute('INSERT OR IGNORE INTO deact_appts(request_id, appt_no, outcome) '
                    "VALUES(?,?,'affected')", (request_id, a['appt_no']))
        if a['status'] == 'checked_in':
            # 成功检录永不被改签覆盖:不发起收回,直接保留
            checked.append(a['appt_no'])
            con.execute('UPDATE deact_appts SET outcome=? WHERE request_id=? AND appt_no=?',
                        ('checked_in', request_id, a['appt_no']))
            continue
        if a['status'] == 'pending_verification':
            pending.append(a['appt_no'])
            con.execute('UPDATE deact_appts SET outcome=? WHERE request_id=? AND appt_no=?',
                        ('pending_verification', request_id, a['appt_no']))
            continue
        verdict, info = _reclaim_at_station(con, a)
        if verdict == 'checked_in':
            _record_checkin(con, a, info)
            checked.append(a['appt_no'])
            con.execute('UPDATE deact_appts SET outcome=? WHERE request_id=? AND appt_no=?',
                        ('checked_in', request_id, a['appt_no']))
        elif verdict == 'reclaimed':
            con.execute("UPDATE appointments SET status='reclaimed', "
                        'deactivation_id=?, version=version+1 WHERE appt_no=?',
                        (request_id, a['appt_no']))
            reclaim_ok.append(a['appt_no'])
        else:
            con.execute("UPDATE appointments SET status='pending_verification', "
                        'deactivation_id=?, version=version+1 WHERE appt_no=?',
                        (request_id, a['appt_no']))
            pending.append(a['appt_no'])
            con.execute('UPDATE deact_appts SET outcome=? WHERE request_id=? AND appt_no=?',
                        ('pending_verification', request_id, a['appt_no']))

    # 3) 最优改签(全局待安排池,含本批刚收回的)
    solve = _solve_and_issue(con, bid, request_id)
    con.execute('UPDATE deactivations SET status=?, detail=?, updated_at=? WHERE request_id=?',
                ('completed', json.dumps({'disabled_sessions': disabled_ids,
                                          'reclaimed': reclaim_ok, 'pending': pending,
                                          'checked_in': checked, **solve}, ensure_ascii=False),
                 now(), request_id))
    resp = {'request_id': request_id, 'batch_id': bid, 'room_id': room_id,
            'window_start': w_start, 'window_end': w_end,
            'window_start_hhmm': ec.hhmm(w_start), 'window_end_hhmm': ec.hhmm(w_end),
            'disabled_sessions': disabled_ids,
            'affected_appointments': len(affected), 'reclaimed_now': reclaim_ok,
            'pending_verification': pending, 'checked_in_kept': checked,
            'reassigned': solve['reassigned'], 'unplaced': solve['unplaced'],
            'items': solve['items'],
            'note': '待核实/待下发项恢复联通后由后台以同一申请续办,可重送本请求取回结果'}
    return 200, resp


def deactivate(body):
    rid = body.get('request_id')
    if not rid:
        return 400, {'error': 'missing request_id'}
    with PROCESS_LOCK:
        con = connect()
        try:
            old = fetch_request(con, rid)
            if old:
                # 同号重送:取回原办理结果,同时触发一次续办推进(不重复办理)
                resume_work(con)
                return old
            con.execute('BEGIN IMMEDIATE')
            try:
                code, resp = process_deactivation(con, rid, body)
                if code == 200:
                    remember(con, rid, 'deactivate', code, resp)
                con.execute('COMMIT')
            except Exception:
                if con.in_transaction:
                    con.execute('ROLLBACK')
                raise
            _wake.set()  # 停用/新预约事件提交后立即下发
            return code, resp
        finally:
            con.close()


r.add('POST', '/deactivations', deactivate)


def deactivation_get(body, request_id):
    with PROCESS_LOCK:
        con = connect()
        try:
            old = fetch_request(con, request_id)
            resume_work(con)  # 续办:恢复联通后取回/推进原办理结果
            d = con.execute('SELECT * FROM deactivations WHERE request_id=?',
                            (request_id,)).fetchone()
            if not d:
                return 404, {'error': 'unknown deactivation request'}
            items = [dict(x) for x in con.execute(
                'SELECT * FROM deact_appts WHERE request_id=? ORDER BY appt_no',
                (request_id,))]
            out = dict(d)
            out['detail'] = jload(d['detail'], {})
            out['items'] = items
            if old:
                out['original_response'] = old[1]
            return 200, out
        finally:
            con.close()


r.add('GET', '/deactivations/{request_id}', deactivation_get)


def progress(body, batch_id):
    con = connect()
    try:
        if not con.execute('SELECT 1 FROM batches WHERE batch_id=?',
                           (batch_id,)).fetchone():
            return 404, {'error': 'unknown batch'}
        deacts = [dict(x) for x in con.execute(
            'SELECT request_id, room_id, window_start, window_end, status, created_at, '
            'updated_at FROM deactivations WHERE batch_id=? ORDER BY created_at', (batch_id,))]
        for d in deacts:
            d['window_start_hhmm'] = ec.hhmm(d['window_start'])
            d['window_end_hhmm'] = ec.hhmm(d['window_end'])
            rows = con.execute('SELECT outcome, COUNT(*) c FROM deact_appts '
                               'WHERE request_id=? GROUP BY outcome',
                               (d['request_id'],)).fetchall()
            d['outcomes'] = {x['outcome']: x['c'] for x in rows}
        counts = dict(con.execute(
            "SELECT status, COUNT(*) c FROM appointments WHERE batch_id=? GROUP BY status",
            (batch_id,)).fetchall())
        return 200, {'batch_id': batch_id, 'deactivations': deacts,
                     'appointment_status_counts': counts}
    finally:
        con.close()


r.add('GET', '/batches/{batch_id}/progress', progress)


# ---------------------------------------------------------------- 考生当前安排

def candidate_arrangement(body, candidate_no):
    con = connect()
    try:
        rows = con.execute('SELECT * FROM appointments WHERE candidate_no=? '
                           'ORDER BY subject_id, version, appt_no', (candidate_no,)).fetchall()
        if not rows:
            return 404, {'error': 'unknown candidate'}
        subj_no = {x['subject_id']: x['subject_no']
                   for x in con.execute('SELECT subject_id, subject_no FROM subjects')}
        result = []
        for a in rows:
            s = con.execute('SELECT * FROM sessions WHERE session_id=?',
                            (a['session_id'],)).fetchone()
            ci = con.execute('SELECT * FROM checkins WHERE appt_no=?',
                             (a['appt_no'],)).fetchone()
            item = appt_view(a)
            item['subject_no'] = subj_no.get(a['subject_id'], a['subject_id'])
            item['session'] = session_view(s) if s else None
            if ci:
                item['display_status'] = '已检录'
                item['credential_id'] = ci['credential_id']
                item['checked_at'] = ci['checked_at']
            elif a['status'] == 'valid':
                item['display_status'] = '已安排'
            elif a['status'] == 'issuing':
                item['display_status'] = '改签待下发'
            elif a['status'] == 'reclaimed':
                item['display_status'] = ('已改签→%s' % a['replaced_by']
                                          if a['replaced_by'] else '待安排')
            elif a['status'] == 'pending_verification':
                item['display_status'] = '待核实'
            else:
                item['display_status'] = a['status']
            result.append(item)
        # 当前有效预约(每科一条):优先 valid/checked_in/issuing
        current = []
        seen = set()
        for a in sorted(rows, key=lambda x: (x['subject_id'], -x['version'])):
            if a['subject_id'] in seen:
                continue
            if a['status'] in ('valid', 'checked_in', 'issuing'):
                seen.add(a['subject_id'])
                current.append(a['appt_no'])
        return 200, {'candidate_no': candidate_no, 'appointments': result,
                     'current_appt_nos': current}
    finally:
        con.close()


r.add('GET', '/candidates/{candidate_no}', candidate_arrangement)


# ---------------------------------------------------------------- 考点拉取快照 / 回执受理

def station_sync(body, station_id):
    """考点断网恢复后(或平时)拉取本站权威快照:场次(含停用墓碑)、预约(含收回墓碑)。

    全量快照 + 版本号,考点按版本幂等 upsert;另附未确认事件 sseq 便于对账。
    """
    con = connect()
    try:
        sessions = [session_view(x) for x in con.execute(
            'SELECT * FROM sessions WHERE site_id=? ORDER BY session_id', (station_id,))]
        appts = [appt_view(x) for x in con.execute(
            'SELECT * FROM appointments WHERE site_id=? ORDER BY appt_no', (station_id,))]
        revoked = [x['appt_no'] for x in con.execute(
            "SELECT appt_no FROM appointments WHERE site_id=? AND status='reclaimed'",
            (station_id,))]
        pending_events = [dict(x) for x in con.execute(
            'SELECT event_id, sseq, type, version FROM outbox WHERE station_id=? AND acked=0 '
            'ORDER BY sseq', (station_id,))]
        last_ack = con.execute('SELECT COALESCE(MAX(sseq),0) m FROM station_acks '
                               'WHERE station_id=?', (station_id,)).fetchone()['m']
        return 200, {'station_id': station_id, 'sessions': sessions,
                     'appointments': appts, 'revoked_appt_nos': revoked,
                     'last_acked_sseq': last_ack, 'pending_events': pending_events,
                     'server_time': now()}
    finally:
        con.close()


r.add('POST', '/sync/{station_id}', station_sync)
r.add('GET', '/sync/{station_id}', station_sync)


def station_checkin(body, station_id):
    """考点推送检录回执。按(考点,事件号)幂等;同一考生同一科目全库只承认一次。"""
    eid = body.get('event_id')
    if not eid:
        return 400, {'error': 'missing event_id'}
    con = connect()
    try:
        con.execute('BEGIN IMMEDIATE')
        dup = con.execute('SELECT 1 FROM checkin_inbox WHERE station_id=? AND event_id=?',
                          (station_id, eid)).fetchone()
        if dup:
            con.execute('COMMIT')
            return 200, {'event_id': eid, 'status': 'duplicate'}
        appt_no = body['appt_no']
        a = con.execute('SELECT * FROM appointments WHERE appt_no=?', (appt_no,)).fetchone()
        if not a:
            con.execute('COMMIT')
            return 404, {'error': 'unknown appointment'}
        warning = None
        if a['status'] == 'reclaimed':
            # 防线:正常情况下考点在收回后不会再接受该号检录(原子收回已拦截)。
            warning = 'appointment already reclaimed; checkin retained for audit'
        cid = body.get('credential_id') or ec.credential_id(station_id, appt_no)
        con.execute('INSERT OR IGNORE INTO checkins(credential_id, appt_no, candidate_no, '
                    'subject_id, site_id, session_id, station_event_id, checked_at) '
                    'VALUES(?,?,?,?,?,?,?,?)',
                    (cid, appt_no, body['candidate_no'], body['subject_id'], station_id,
                     body['session_id'], eid, body.get('checked_at', now())))
        con.execute('INSERT INTO checkin_inbox VALUES(?,?)', (station_id, eid))
        # 唯一索引保证同一考生同一科目只有一条;后到的回执不覆盖先到的
        kept = con.execute('SELECT * FROM checkins WHERE candidate_no=? AND subject_id=?',
                           (body['candidate_no'], body['subject_id'])).fetchone()
        if kept['appt_no'] != appt_no:
            warning = warning or 'candidate already checked in this subject under %s' % \
                kept['appt_no']
        else:
            con.execute("UPDATE appointments SET status='checked_in', version=version+1 "
                        'WHERE appt_no=?', (appt_no,))
        con.execute('COMMIT')
        return 200, {'event_id': eid, 'status': 'accepted',
                     'credential_id': kept['credential_id'], 'warning': warning}
    except Exception:
        if con.in_transaction:
            con.execute('ROLLBACK')
        raise
    finally:
        con.close()


r.add('POST', '/stations/{station_id}/checkins', station_checkin)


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


# ---------------------------------------------------------------- 后台:下发 / 续办

def flush_outbox(con):
    rows = con.execute('SELECT * FROM outbox WHERE acked=0 ORDER BY seq').fetchall()
    for e in rows:
        url = site_url(con, e['station_id'])
        if not url:
            continue
        st, resp = supp_common.post_json(url.rstrip('/') + '/admin/events',
                                         {'events': [{'event_id': e['event_id'],
                                                      'sseq': e['sseq'], 'type': e['type'],
                                                      'version': e['version'],
                                                      'payload': json.loads(e['payload'])}]},
                                         timeout=4)
        if st is None:
            continue
        con.execute('UPDATE outbox SET attempts=attempts+1 WHERE event_id=?', (e['event_id'],))
        if st == 200:
            con.execute('UPDATE outbox SET acked=1 WHERE event_id=?', (e['event_id'],))
            con.execute('INSERT OR REPLACE INTO station_acks VALUES(?,?,?,?)',
                        (e['station_id'], e['sseq'], e['event_id'], now()))
            if e['type'] == 'appt_issue':
                payload = json.loads(e['payload'])
                # 目标考点已受理:新预约转正,考生此时才可见"已改签"
                con.execute("UPDATE appointments SET status='valid', version=version+1 "
                            'WHERE appt_no=? AND status=?',
                            (payload['appt_no'], 'issuing'))


def retry_pending(con):
    """待核实预约:重试原子收回;成功后纳入全局待安排池重跑最优改签。"""
    rows = con.execute("SELECT * FROM appointments WHERE status='pending_verification'").fetchall()
    progressed = False
    for a in rows:
        verdict, info = _reclaim_at_station(con, a)
        if verdict == 'checked_in':
            _record_checkin(con, a, info)
            con.execute('UPDATE deact_appts SET outcome=? WHERE appt_no=?',
                        ('checked_in', a['appt_no']))
            progressed = True
        elif verdict == 'reclaimed':
            con.execute("UPDATE appointments SET status='reclaimed', version=version+1 "
                        'WHERE appt_no=?', (a['appt_no'],))
            con.execute('UPDATE deact_appts SET outcome=? WHERE appt_no=?',
                        ('affected', a['appt_no']))
            progressed = True
    if progressed or con.execute(
            "SELECT 1 FROM appointments WHERE status='reclaimed' AND replaced_by IS NULL "
            'LIMIT 1').fetchone():
        bids = [x['batch_id'] for x in con.execute('SELECT DISTINCT batch_id FROM batches')]
        for bid in bids:
            _solve_and_issue(con, bid, None)


def resume_work(con):
    try:
        con.execute('BEGIN IMMEDIATE')
        retry_pending(con)
        flush_outbox(con)
        con.execute('COMMIT')
    except Exception:
        if con.in_transaction:
            con.execute('ROLLBACK')


def background_loop():
    while True:
        try:
            _wake.wait(timeout=1.5)
            _wake.clear()
            con = connect()
            try:
                resume_work(con)
            finally:
                con.close()
        except Exception as e:
            ec.log('admin', 'background error: %s' % e)
            time.sleep(1.0)


if __name__ == '__main__':
    init()
    threading.Thread(target=background_loop, daemon=True).start()
    print('exam admin service on :%d, db=%s' % (PORT, DB))
    serve(r, PORT)
