#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""阅卷服务:独立进程,自持 SQLite(grading.db)。

原则:
  * 阅卷接口只显示临时码与获准图像代理标记;不显示原始扫描号、页序候选、考生学校
    (回避学校集合仅内部保存,用于指派校验,绝不外显);
  * 每个题组由两名与考生学校不同、且彼此不同校的老师独立评分;
  * 阅卷人一旦实际打开题组,即使以后取消指派,已阅事实也保留;
  * 发卷重试(同一临时码)幂等,指派只能取同一指派;
  * 编目补证归并时,以实体题组归并已阅事实与分数;同一阅卷人两次给同一实体题组
    评分,其分须人工复核定为一份才可采用,永不计作两份;
  * 每题组取至少两份有效分后平均,再按答卷汇总;缺项给待评。
"""
import hashlib
import json
import os
import sqlite3
import time
import uuid

from httpsrv import Router, serve

BASE = os.path.dirname(os.path.abspath(__file__))
DB = os.environ.get('GRADING_DB', os.path.join(BASE, 'grading.db'))
PORT = int(os.environ.get('GRADING_PORT', '8002'))
DELAY_MS = int(os.environ.get('GRADING_DELAY_MS', '0'))  # 回执延迟测试钩子

SCHEMA = """
CREATE TABLE IF NOT EXISTS teachers(teacher_id TEXT PRIMARY KEY, name TEXT, school TEXT);
CREATE TABLE IF NOT EXISTS inbox(event_id TEXT PRIMARY KEY, type TEXT, received_at TEXT);
CREATE TABLE IF NOT EXISTS question_groups(entity_qg_key TEXT PRIMARY KEY, sheet_key TEXT,
    qg_id TEXT, qg_name TEXT, excluded_schools TEXT, primary_temp TEXT, created_at TEXT);
CREATE TABLE IF NOT EXISTS temp_codes(temp_code TEXT PRIMARY KEY, entity_qg_key TEXT, status TEXT);
CREATE TABLE IF NOT EXISTS proxy_marks(temp_code TEXT, proxy_token TEXT,
    PRIMARY KEY(temp_code, proxy_token));
CREATE TABLE IF NOT EXISTS assignments(assignment_id TEXT PRIMARY KEY, temp_code TEXT,
    teacher_id TEXT, status TEXT, created_at TEXT);
CREATE TABLE IF NOT EXISTS read_facts(entity_qg_key TEXT, teacher_id TEXT,
    first_opened_at TEXT, opens INTEGER, PRIMARY KEY(entity_qg_key, teacher_id));
CREATE TABLE IF NOT EXISTS scores(score_id TEXT PRIMARY KEY, entity_qg_key TEXT, temp_code TEXT,
    teacher_id TEXT, value REAL, state TEXT, created_at TEXT);
CREATE TABLE IF NOT EXISTS reviews(review_id TEXT PRIMARY KEY, entity_qg_key TEXT, teacher_id TEXT,
    kept_score_id TEXT, decided_by TEXT, decided_at TEXT);
"""


def connect():
    con = sqlite3.connect(DB, timeout=10)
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
        con.commit()
    finally:
        con.close()


def now():
    return time.strftime('%Y-%m-%dT%H:%M:%S')


r = Router()
r.add('GET', '/health', lambda body: (200, {'ok': True, 'service': 'grading'}))


# ---------------------------------------------------------------- 编目事件(幂等)

def on_issue(con, p):
    row = con.execute('SELECT status FROM temp_codes WHERE temp_code=?',
                      (p['temp_code'],)).fetchone()
    if row:
        if row['status'] == 'revoked':
            con.execute("UPDATE temp_codes SET status='active' WHERE temp_code=?",
                        (p['temp_code'],))
        return  # 重试发卷:同一临时码幂等,既有指派不受影响
    con.execute('INSERT INTO temp_codes VALUES(?,?,?)', (p['temp_code'], p['eqg_key'], 'active'))
    con.execute('INSERT OR REPLACE INTO question_groups VALUES(?,?,?,?,?,?,?)',
                (p['eqg_key'], p['sheet_key'], p['qg_id'], p['qg_name'],
                 json.dumps(p['excluded_schools'], ensure_ascii=False), p['temp_code'], now()))
    for t in p['proxy_tokens']:
        con.execute('INSERT OR IGNORE INTO proxy_marks VALUES(?,?)', (p['temp_code'], t))


def on_merge(con, p):
    """补证归并/键迁移:以实体题组归并已阅事实与分数;同人两份分 → 待人工复核。"""
    frm, into, newkey = p['from_temp'], p['into_temp'], p['eqg_key']
    con.execute('''INSERT INTO question_groups VALUES(?,?,?,?,?,?,?)
                   ON CONFLICT(entity_qg_key) DO UPDATE SET sheet_key=excluded.sheet_key,
                   excluded_schools=excluded.excluded_schools, primary_temp=excluded.primary_temp''',
                (newkey, p['sheet_key'], p['qg_id'], p['qg_name'],
                 json.dumps(p['excluded_schools'], ensure_ascii=False), into, now()))
    old = con.execute('SELECT * FROM temp_codes WHERE temp_code=?', (frm,)).fetchone()
    oldkey = old['entity_qg_key'] if old else None
    if oldkey and oldkey != newkey:
        for row in con.execute('SELECT * FROM read_facts WHERE entity_qg_key=?',
                               (oldkey,)).fetchall():
            con.execute('''INSERT INTO read_facts VALUES(?,?,?,?)
                           ON CONFLICT(entity_qg_key, teacher_id) DO UPDATE SET
                           opens=opens+excluded.opens,
                           first_opened_at=MIN(first_opened_at, excluded.first_opened_at)''',
                        (newkey, row['teacher_id'], row['first_opened_at'], row['opens']))
        con.execute('DELETE FROM read_facts WHERE entity_qg_key=?', (oldkey,))
        con.execute('UPDATE scores SET entity_qg_key=? WHERE entity_qg_key=?', (newkey, oldkey))
    con.execute('UPDATE temp_codes SET entity_qg_key=? WHERE temp_code IN (?,?)',
                (newkey, frm, into))
    if frm != into:
        con.execute("UPDATE temp_codes SET status='merged' WHERE temp_code=?", (frm,))
    if oldkey and oldkey != newkey:
        orphan = not con.execute('SELECT 1 FROM temp_codes WHERE entity_qg_key=?',
                                 (oldkey,)).fetchone()
        orphan = orphan and not con.execute('SELECT 1 FROM scores WHERE entity_qg_key=?',
                                            (oldkey,)).fetchone()
        if orphan:
            con.execute('DELETE FROM question_groups WHERE entity_qg_key=?', (oldkey,))
    # 同一阅卷人在归并后的实体题组上有两份有效分 → 全部转待复核,复核前不得采用
    for row in con.execute("SELECT teacher_id FROM scores WHERE entity_qg_key=? AND state='valid' "
                           "GROUP BY teacher_id HAVING COUNT(*)>1", (newkey,)).fetchall():
        con.execute("UPDATE scores SET state='needs_review' WHERE entity_qg_key=? "
                    "AND teacher_id=? AND state='valid'", (newkey, row['teacher_id']))


def on_revoke(con, p):
    con.execute("UPDATE temp_codes SET status='revoked' WHERE temp_code=?", (p['temp_code'],))
    con.execute("UPDATE scores SET state='invalidated' WHERE temp_code=? AND state='valid'",
                (p['temp_code'],))


def on_update_meta(con, p):
    row = con.execute('SELECT entity_qg_key FROM temp_codes WHERE temp_code=?',
                      (p['temp_code'],)).fetchone()
    if row:
        con.execute('UPDATE question_groups SET excluded_schools=? WHERE entity_qg_key=?',
                    (json.dumps(p['excluded_schools'], ensure_ascii=False), row['entity_qg_key']))


def inbox(body):
    if DELAY_MS:
        time.sleep(DELAY_MS / 1000.0)  # 模拟回执延迟:处理照做,回执慢到
    eid = body.get('event_id')
    if not eid:
        return 400, {'error': 'missing event_id'}
    con = connect()
    try:
        try:
            con.execute('INSERT INTO inbox VALUES(?,?,?)', (eid, body['type'], now()))
        except sqlite3.IntegrityError:
            con.commit()
            return 200, {'receipt': {'event_id': eid, 'status': 'duplicate'}}
        t, p = body['type'], body['payload']
        if t == 'issue':
            on_issue(con, p)
        elif t == 'merge':
            on_merge(con, p)
        elif t == 'revoke':
            on_revoke(con, p)
        elif t == 'update_meta':
            on_update_meta(con, p)
        else:
            return 400, {'error': 'unknown event type'}
        con.commit()
        return 200, {'receipt': {'event_id': eid, 'status': 'ok'}}
    finally:
        con.close()


r.add('POST', '/inbox', inbox)


# ---------------------------------------------------------------- 教师与指派

def teachers(body):
    con = connect()
    try:
        con.execute('INSERT OR REPLACE INTO teachers VALUES(?,?,?)',
                    (body['teacher_id'], body['name'], body['school']))
        con.commit()
        return 200, {'ok': True}
    finally:
        con.close()


r.add('POST', '/teachers', teachers)


def assign(body):
    """每组两名老师:都与考生学校不同、彼此不同校。已存在指派则原样返回(同一指派)。"""
    temp = body['temp_code']
    tids = body['teacher_ids']
    con = connect()
    try:
        t = con.execute('SELECT * FROM temp_codes WHERE temp_code=?', (temp,)).fetchone()
        if not t or t['status'] != 'active':
            return 400, {'error': 'temp code not assignable'}
        existing = con.execute('SELECT * FROM assignments WHERE temp_code=?', (temp,)).fetchall()
        if existing:
            return 200, {'reused': True, 'assignments': [dict(x) for x in existing]}
        if len(tids) != 2 or tids[0] == tids[1]:
            return 400, {'error': 'need exactly two distinct teachers'}
        rows = [con.execute('SELECT * FROM teachers WHERE teacher_id=?', (x,)).fetchone()
                for x in tids]
        if any(x is None for x in rows):
            return 404, {'error': 'unknown teacher'}
        qg = con.execute('SELECT * FROM question_groups WHERE entity_qg_key=?',
                         (t['entity_qg_key'],)).fetchone()
        excluded = set(json.loads(qg['excluded_schools']))
        for x in rows:
            if x['school'] in excluded:
                return 403, {'error': 'teacher %s school conflicts with candidate school'
                             % x['teacher_id']}
        if rows[0]['school'] == rows[1]['school']:
            return 403, {'error': 'the two teachers must be from different schools'}
        out = []
        for x in rows:
            aid = temp + '#' + x['teacher_id']
            con.execute('INSERT INTO assignments VALUES(?,?,?,?,?)',
                        (aid, temp, x['teacher_id'], 'active', now()))
            out.append({'assignment_id': aid, 'temp_code': temp,
                        'teacher_id': x['teacher_id'], 'status': 'active'})
        con.commit()
        return 200, {'reused': False, 'assignments': out}
    finally:
        con.close()


r.add('POST', '/assign', assign)


def cancel(body):
    con = connect()
    try:
        cur = con.execute("UPDATE assignments SET status='cancelled' "
                          "WHERE temp_code=? AND teacher_id=? AND status='active'",
                          (body['temp_code'], body['teacher_id']))
        con.commit()
        if cur.rowcount == 0:
            return 404, {'error': 'no active assignment'}
        # 已阅事实(read_facts)不受影响,继续保留
        return 200, {'cancelled': True}
    finally:
        con.close()


r.add('POST', '/assignments/cancel', cancel)


# ---------------------------------------------------------------- 阅卷(匿名视图)

def open_(body):
    """实际打开题组:记录已阅事实(按实体题组),取消指派后依然保留。"""
    tid, temp = body['teacher_id'], body['temp_code']
    con = connect()
    try:
        a = con.execute("SELECT 1 FROM assignments WHERE temp_code=? AND teacher_id=? "
                        "AND status='active'", (temp, tid)).fetchone()
        if not a:
            return 403, {'error': 'no active assignment'}
        t = con.execute('SELECT * FROM temp_codes WHERE temp_code=?', (temp,)).fetchone()
        if not t or t['status'] == 'revoked':
            return 400, {'error': 'temp code not openable'}
        key = t['entity_qg_key']
        qg = con.execute('SELECT * FROM question_groups WHERE entity_qg_key=?', (key,)).fetchone()
        primary = qg['primary_temp']
        con.execute('''INSERT INTO read_facts VALUES(?,?,?,1)
                       ON CONFLICT(entity_qg_key, teacher_id) DO UPDATE SET opens=opens+1''',
                    (key, tid, now()))
        tokens = [x['proxy_token'] for x in con.execute(
            'SELECT proxy_token FROM proxy_marks WHERE temp_code=?', (primary,))]
        con.commit()
        # 匿名视图:只有临时码、题组名、图像代理标记
        return 200, {'temp_code': primary, 'qg_name': qg['qg_name'], 'proxy_tokens': tokens}
    finally:
        con.close()


r.add('POST', '/open', open_)


def score(body):
    tid, temp, val = body['teacher_id'], body['temp_code'], float(body['value'])
    con = connect()
    try:
        a = con.execute("SELECT 1 FROM assignments WHERE temp_code=? AND teacher_id=? "
                        "AND status='active'", (temp, tid)).fetchone()
        if not a:
            return 403, {'error': 'no active assignment'}
        t = con.execute('SELECT * FROM temp_codes WHERE temp_code=?', (temp,)).fetchone()
        if not t or t['status'] == 'revoked':
            return 400, {'error': 'temp code not scorable'}
        key = t['entity_qg_key']
        if not con.execute('SELECT 1 FROM read_facts WHERE entity_qg_key=? AND teacher_id=?',
                           (key, tid)).fetchone():
            return 403, {'error': 'must open the question group before scoring'}
        con.execute("UPDATE scores SET state='superseded' WHERE entity_qg_key=? AND teacher_id=? "
                    "AND temp_code=? AND state='valid'", (key, tid, temp))
        sid = 'SC-' + hashlib.sha1(('%s|%s|%s' % (key, tid, temp)).encode()).hexdigest()[:10]
        con.execute('INSERT OR REPLACE INTO scores VALUES(?,?,?,?,?,?,?)',
                    (sid, key, temp, tid, val, 'valid', now()))
        c = con.execute("SELECT COUNT(*) c FROM scores WHERE entity_qg_key=? AND teacher_id=? "
                        "AND state='valid'", (key, tid)).fetchone()['c']
        state = 'valid'
        if c > 1:  # 同人同实体题组出现两份 → 待人工复核
            con.execute("UPDATE scores SET state='needs_review' WHERE entity_qg_key=? "
                        "AND teacher_id=? AND state='valid'", (key, tid))
            state = 'needs_review'
        con.commit()
        return 200, {'score_id': sid, 'state': state}
    finally:
        con.close()


r.add('POST', '/score', score)


def review(body):
    """人工复核:把同一阅卷人在同一实体题组上的多份分定为一份,其余作废。"""
    key, tid, keep = body['eqg_key'], body['teacher_id'], body['keep_score_id']
    con = connect()
    try:
        s = con.execute('SELECT * FROM scores WHERE score_id=?', (keep,)).fetchone()
        if not s or s['entity_qg_key'] != key or s['teacher_id'] != tid:
            return 400, {'error': 'score does not belong to this teacher/question group'}
        if s['state'] != 'needs_review':
            return 400, {'error': 'score is not pending review'}
        con.execute("UPDATE scores SET state='valid' WHERE score_id=?", (keep,))
        con.execute("UPDATE scores SET state='rejected' WHERE entity_qg_key=? AND teacher_id=? "
                    "AND score_id!=? AND state IN ('needs_review','valid')", (key, tid, keep))
        con.execute('INSERT INTO reviews VALUES(?,?,?,?,?,?)',
                    ('RV' + uuid.uuid4().hex[:10], key, tid, keep,
                     body.get('decided_by', 'reviewer'), now()))
        con.commit()
        return 200, {'ok': True, 'kept': keep}
    finally:
        con.close()


r.add('POST', '/review', review)


def tasks(body, tid):
    """阅卷人任务列表:只含临时码、题组名、图像代理标记(匿名)。"""
    con = connect()
    try:
        rows = con.execute(
            "SELECT a.temp_code, q.qg_name FROM assignments a "
            "JOIN temp_codes t ON a.temp_code=t.temp_code "
            "JOIN question_groups q ON t.entity_qg_key=q.entity_qg_key "
            "WHERE a.teacher_id=? AND a.status='active' AND t.status='active'", (tid,)).fetchall()
        out = []
        for x in rows:
            tokens = [y['proxy_token'] for y in con.execute(
                'SELECT proxy_token FROM proxy_marks WHERE temp_code=?', (x['temp_code'],))]
            out.append({'temp_code': x['temp_code'], 'qg_name': x['qg_name'],
                        'proxy_tokens': tokens})
        return 200, {'teacher_id': tid, 'tasks': out}
    finally:
        con.close()


r.add('GET', '/teacher/{tid}/tasks', tasks)


# ---------------------------------------------------------------- 汇总与审计

def results(body):
    """每题组至少两份有效分后平均;按答卷汇总,缺项给待评。"""
    con = connect()
    try:
        sheets = {}
        for q in con.execute('SELECT * FROM question_groups ORDER BY created_at').fetchall():
            seen = {}
            for s in con.execute("SELECT teacher_id, value FROM scores WHERE entity_qg_key=? "
                                 "AND state='valid' ORDER BY created_at",
                                 (q['entity_qg_key'],)).fetchall():
                seen[s['teacher_id']] = s['value']  # 防御:每人至多一份有效分
            vals = list(seen.values())
            done = len(vals) >= 2
            sheets.setdefault(q['sheet_key'], []).append({
                'eqg_key': q['entity_qg_key'], 'qg_id': q['qg_id'], 'qg_name': q['qg_name'],
                'status': 'done' if done else 'pending',
                'average': round(sum(vals) / len(vals), 6) if done else None,
                'valid_scores': [{'teacher_id': k, 'value': v} for k, v in seen.items()]})
        out = []
        for sk, items in sheets.items():
            all_done = all(i['status'] == 'done' for i in items)
            out.append({'sheet_key': sk, 'status': 'done' if all_done else 'pending',
                        'total': round(sum(i['average'] for i in items), 6) if all_done else None,
                        'question_groups': items})
        return 200, {'sheets': out}
    finally:
        con.close()


r.add('GET', '/results', results)


def read_facts(body):
    con = connect()
    try:
        return 200, {'read_facts': [dict(x) for x in con.execute(
            'SELECT * FROM read_facts ORDER BY first_opened_at').fetchall()]}
    finally:
        con.close()


r.add('GET', '/read_facts', read_facts)


def admin_state(body):
    con = connect()
    try:
        return 200, {
            'inbox_count': con.execute('SELECT COUNT(*) c FROM inbox').fetchone()['c'],
            'question_groups': [dict(x) for x in con.execute('SELECT * FROM question_groups')],
            'temp_codes': [dict(x) for x in con.execute('SELECT * FROM temp_codes')],
            'assignments': [dict(x) for x in con.execute('SELECT * FROM assignments')],
            'read_facts': [dict(x) for x in con.execute('SELECT * FROM read_facts')],
            'scores': [dict(x) for x in con.execute('SELECT * FROM scores')],
            'reviews': [dict(x) for x in con.execute('SELECT * FROM reviews')]}
    finally:
        con.close()


r.add('GET', '/admin/state', admin_state)


def set_delay(body):
    global DELAY_MS
    DELAY_MS = int(body.get('ms', 0))
    return 200, {'delay_ms': DELAY_MS}


r.add('POST', '/admin/set_delay', set_delay)

if __name__ == '__main__':
    init()
    print('grading service on :%d, db=%s' % (PORT, DB))
    serve(r, PORT)
