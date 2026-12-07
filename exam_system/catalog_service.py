#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""编目服务:独立进程,自持 SQLite(catalog.db)。

职责:
  * 接收带不透明扫描号的扫描页资料(封条组/印版题组/正反面/页序候选/考生学校);
  * 相等扫描归为同一实体;一个实体在一次归卷中只用一次(实体排他);
  * 监考可更正实体归属;补证可合并两个实体;
  * 对一个封条组,按版式、封条、实体排他约束推断全部合法归卷;
  * 某题组的所有必需页在全部合法归卷中都落在同一答卷/题组/页序,才发卷;
  * 无解时隔离相关封条(贪心求极大可满足封条子集),其余封条照常工作;
  * 发往阅卷侧的事件先入 outbox,回执延迟/失败时自动重试(对端按事件号幂等)。

发往阅卷侧的载荷只含:临时码、实体题组散列、答卷散列、题组名、回避学校集合、
图像代理标记;绝不含原始扫描号、页序候选或考生学校。
"""
import hashlib
import json
import os
import sqlite3
import threading
import time
import urllib.request
import uuid

from httpsrv import Router, serve

BASE = os.path.dirname(os.path.abspath(__file__))
DB = os.environ.get('CATALOG_DB', os.path.join(BASE, 'catalog.db'))
GRADING_URL = os.environ.get('GRADING_URL', 'http://127.0.0.1:8002')
PORT = int(os.environ.get('CATALOG_PORT', '8001'))
SOL_CAP = 500  # 合法归卷数上限;超过则保守地不发卷

SCHEMA = """
CREATE TABLE IF NOT EXISTS templates(template_id TEXT PRIMARY KEY, name TEXT);
CREATE TABLE IF NOT EXISTS template_slots(template_id TEXT, page_order INTEGER, side TEXT,
    PRIMARY KEY(template_id, page_order, side));
CREATE TABLE IF NOT EXISTS question_groups(qg_id TEXT PRIMARY KEY, template_id TEXT, name TEXT);
CREATE TABLE IF NOT EXISTS qg_pages(qg_id TEXT, page_order INTEGER, side TEXT,
    PRIMARY KEY(qg_id, page_order, side));
CREATE TABLE IF NOT EXISTS seal_groups(seal_group_id TEXT PRIMARY KEY, template_id TEXT, sheet_count INTEGER);
CREATE TABLE IF NOT EXISTS entities(entity_id TEXT PRIMARY KEY, seal_group_id TEXT, seal_id TEXT,
    side TEXT, school TEXT, quarantined INTEGER DEFAULT 0);
CREATE TABLE IF NOT EXISTS entity_candidates(entity_id TEXT, page_order INTEGER,
    PRIMARY KEY(entity_id, page_order));
CREATE TABLE IF NOT EXISTS scans(scan_id TEXT PRIMARY KEY, entity_id TEXT, received_at TEXT);
CREATE TABLE IF NOT EXISTS issues(temp_code TEXT PRIMARY KEY, seal_group_id TEXT, qg_id TEXT,
    entity_qg_key TEXT, eqg_hash TEXT, sheet_hash TEXT, status TEXT, created_at TEXT);
CREATE TABLE IF NOT EXISTS issue_pages(temp_code TEXT, entity_id TEXT, proxy_token TEXT,
    PRIMARY KEY(temp_code, entity_id));
CREATE TABLE IF NOT EXISTS issue_sheet_entities(temp_code TEXT, entity_id TEXT,
    PRIMARY KEY(temp_code, entity_id));
CREATE TABLE IF NOT EXISTS outbox(event_id TEXT PRIMARY KEY, type TEXT, payload TEXT,
    acked INTEGER DEFAULT 0, attempts INTEGER DEFAULT 0, created_at TEXT);
CREATE TABLE IF NOT EXISTS corrections(cid TEXT PRIMARY KEY, entity_id TEXT, changes TEXT, applied_at TEXT);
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


def h(s):
    return hashlib.sha1(s.encode()).hexdigest()[:16]


def enqueue(con, typ, payload):
    con.execute('INSERT INTO outbox VALUES(?,?,?,0,0,?)',
                ('EV' + uuid.uuid4().hex[:12], typ, json.dumps(payload, ensure_ascii=False), now()))


# ---------------------------------------------------------------- 归卷推断

def solve(ents, slots, sheet_count, cap=SOL_CAP):
    """回溯求全部合法归卷。约束:版式(页序候选⊆印版槽位)、封条(同封条同答卷)、
    实体排他(每实体至多一次、每槽位至多一实体)。答卷编号按字典序规范化以消除对称。"""
    by_seal = {}
    for e in ents:
        by_seal.setdefault(e['seal_id'], []).append(e)
    order = []
    for s in sorted(by_seal):
        order.extend(sorted(by_seal[s], key=lambda e: e['entity_id']))
    assign, used, seal_sheet, sols = {}, set(), {}, []
    capped = [False]

    def bt(i):
        if len(sols) >= cap:
            capped[0] = True
            return
        if i == len(order):
            sols.append(dict(assign))
            return
        e = order[i]
        sl = e['seal_id']
        if sl in seal_sheet:
            sheets = (seal_sheet[sl],)
        else:
            mx = max((sh for sh, _ in assign.values()), default=-1)
            sheets = range(0, min(mx + 2, sheet_count))
        for sh in sheets:
            for po in sorted(e['candidates']):
                if (po, e['side']) not in slots:
                    continue
                if (sh, po, e['side']) in used:
                    continue
                assign[e['entity_id']] = (sh, po)
                used.add((sh, po, e['side']))
                newseal = sl not in seal_sheet
                if newseal:
                    seal_sheet[sl] = sh
                bt(i + 1)
                if newseal:
                    del seal_sheet[sl]
                used.discard((sh, po, e['side']))
                del assign[e['entity_id']]

    bt(0)
    return sols, capped[0]


def issuable_map(sols, ents, pages):
    """对某题组的必需页(pages),求在全部合法归卷中都一致的 {答卷实体集: 必需实体}。
    任一解中该答卷的必需槽位为空、或必需实体集在不同解间不同,则该答卷此题组不可发。"""
    emap = {e['entity_id']: e for e in ents}
    common = None
    for sol in sols:
        slot2e = {}
        for eid, (sh, po) in sol.items():
            slot2e[(sh, po, emap[eid]['side'])] = eid
        persheet = {}
        for sh in {sh for sh, _ in sol.values()}:
            content = frozenset(eid for eid, (s2, _) in sol.items() if s2 == sh)
            req, ok = [], True
            for po, side in pages:
                eid = slot2e.get((sh, po, side))
                if eid is None:
                    ok = False
                    break
                req.append(eid)
            if ok:
                persheet[content] = tuple(sorted(req))
        if common is None:
            common = persheet
        else:
            common = {c: r for c, r in common.items() if c in persheet and persheet[c] == r}
        if not common:
            return None
    return common


def load_entities(con, gid):
    ents = [dict(r) for r in con.execute(
        'SELECT * FROM entities WHERE seal_group_id=? AND quarantined=0', (gid,)).fetchall()]
    for e in ents:
        e['candidates'] = {r['page_order'] for r in con.execute(
            'SELECT page_order FROM entity_candidates WHERE entity_id=?', (e['entity_id'],))}
    return ents


def schools_of_sheet(con, temp):
    return sorted({r['school'] for r in con.execute(
        'SELECT e.school FROM issue_sheet_entities s JOIN entities e ON e.entity_id=s.entity_id '
        'WHERE s.temp_code=?', (temp,))})


def qg_name(con, qg_id):
    r = con.execute('SELECT name FROM question_groups WHERE qg_id=?', (qg_id,)).fetchone()
    return r['name'] if r else qg_id


def run_inference(con, gid):
    g = con.execute('SELECT * FROM seal_groups WHERE seal_group_id=?', (gid,)).fetchone()
    if not g:
        return {'error': 'no such seal group'}
    slots = {(r['page_order'], r['side']) for r in con.execute(
        'SELECT * FROM template_slots WHERE template_id=?', (g['template_id'],))}
    ents = load_entities(con, gid)
    sols, capped = solve(ents, slots, g['sheet_count'])
    quarantined = []
    if not sols and ents:
        # 无解:贪心求极大可满足封条子集,其余封条隔离,未隔离的照常工作
        seals = sorted({e['seal_id'] for e in ents})
        included = []
        for s in seals:
            trial = [e for e in ents if e['seal_id'] in included + [s]]
            ok, _ = solve(trial, slots, g['sheet_count'], cap=1)
            if ok:
                included.append(s)
        dropped = [s for s in seals if s not in included]
        if dropped:
            marks = ','.join('?' * len(dropped))
            con.execute('UPDATE entities SET quarantined=1 WHERE seal_group_id=? AND seal_id IN (%s)'
                        % marks, [gid] + dropped)
            quarantined = dropped
        ents = [e for e in ents if e['seal_id'] in included]
        sols, capped = solve(ents, slots, g['sheet_count'])

    current = {}
    if sols and not capped:
        for qg in con.execute('SELECT * FROM question_groups WHERE template_id=?',
                              (g['template_id'],)).fetchall():
            pages = [(r['page_order'], r['side']) for r in con.execute(
                'SELECT * FROM qg_pages WHERE qg_id=?', (qg['qg_id'],))]
            common = issuable_map(sols, ents, pages)
            for content, req in (common or {}).items():
                key = qg['qg_id'] + '|' + ','.join(sorted(req))
                current[key] = (qg, content, req)

    revoked = []
    for r in con.execute("SELECT * FROM issues WHERE seal_group_id=? AND status='active'",
                         (gid,)).fetchall():
        if r['entity_qg_key'] not in current:
            con.execute("UPDATE issues SET status='revoked' WHERE temp_code=?", (r['temp_code'],))
            enqueue(con, 'revoke', {'temp_code': r['temp_code']})
            revoked.append(r['temp_code'])

    issued = []
    emap = {e['entity_id']: e for e in ents}
    for key, (qg, content, req) in sorted(current.items()):
        if con.execute("SELECT 1 FROM issues WHERE entity_qg_key=? AND status='active'",
                       (key,)).fetchone():
            continue
        temp = 'TMP-' + h(key)[:8].upper()  # 由实体题组键确定派生,重放可复现
        eqg_hash = 'K' + h(key)
        sheet_hash = 'H' + h('S|' + ','.join(sorted(content)))
        schools = sorted({emap[e]['school'] for e in content})
        row = con.execute('SELECT status FROM issues WHERE temp_code=?', (temp,)).fetchone()
        if row:
            if row['status'] != 'revoked':
                continue  # 已归并的临时码不复活
            con.execute("UPDATE issues SET status='active', created_at=? WHERE temp_code=?",
                        (now(), temp))
            tokens = [x['proxy_token'] for x in con.execute(
                'SELECT proxy_token FROM issue_pages WHERE temp_code=?', (temp,))]
        else:
            con.execute('INSERT INTO issues VALUES(?,?,?,?,?,?,?,?)',
                        (temp, gid, qg['qg_id'], key, eqg_hash, sheet_hash, 'active', now()))
            tokens = []
            for eid in sorted(req):
                tok = 'pxy-' + uuid.uuid4().hex[:12]
                con.execute('INSERT INTO issue_pages VALUES(?,?,?)', (temp, eid, tok))
                tokens.append(tok)
            for eid in sorted(content):
                con.execute('INSERT OR IGNORE INTO issue_sheet_entities VALUES(?,?)', (temp, eid))
        enqueue(con, 'issue', {
            'temp_code': temp, 'eqg_key': eqg_hash, 'sheet_key': sheet_hash,
            'qg_id': qg['qg_id'], 'qg_name': qg['name'],
            'excluded_schools': schools, 'proxy_tokens': sorted(tokens)})
        issued.append(temp)

    return {'seal_group_id': gid, 'solutions': len(sols), 'capped': capped,
            'quarantined_seals': quarantined, 'issued_now': issued, 'revoked': revoked,
            'active_issues': [r['temp_code'] for r in con.execute(
                "SELECT temp_code FROM issues WHERE seal_group_id=? AND status='active'",
                (gid,)).fetchall()]}


def detect_merges(con):
    """两个在发临时码落到同一实体题组 → 以实体题组归并(保留先发的为主码)。"""
    rows = con.execute(
        "SELECT * FROM issues WHERE status='active' ORDER BY created_at, temp_code").fetchall()
    bykey = {}
    for r in rows:
        bykey.setdefault(r['entity_qg_key'], []).append(r)
    merged = []
    for key, lst in bykey.items():
        if len(lst) < 2:
            continue
        primary = lst[0]
        for other in lst[1:]:
            con.execute("UPDATE issues SET status='merged' WHERE temp_code=?", (other['temp_code'],))
            enqueue(con, 'merge', {
                'from_temp': other['temp_code'], 'into_temp': primary['temp_code'],
                'eqg_key': primary['eqg_hash'], 'sheet_key': primary['sheet_hash'],
                'qg_id': primary['qg_id'], 'qg_name': qg_name(con, primary['qg_id']),
                'excluded_schools': schools_of_sheet(con, primary['temp_code'])})
            merged.append({'from': other['temp_code'], 'into': primary['temp_code']})
    return merged


# ---------------------------------------------------------------- 接口

r = Router()
r.add('GET', '/health', lambda body: (200, {'ok': True, 'service': 'catalog'}))


def templates(body):
    con = connect()
    try:
        tid = body['template_id']
        con.execute('INSERT OR REPLACE INTO templates VALUES(?,?)', (tid, body.get('name', '')))
        con.execute('DELETE FROM template_slots WHERE template_id=?', (tid,))
        for po, side in body['slots']:
            con.execute('INSERT INTO template_slots VALUES(?,?,?)', (tid, int(po), side))
        for qg in body.get('question_groups', []):
            con.execute('INSERT OR REPLACE INTO question_groups VALUES(?,?,?)',
                        (qg['qg_id'], tid, qg['name']))
            con.execute('DELETE FROM qg_pages WHERE qg_id=?', (qg['qg_id'],))
            for po, side in qg['pages']:
                con.execute('INSERT INTO qg_pages VALUES(?,?,?)', (qg['qg_id'], int(po), side))
        con.commit()
        return 200, {'ok': True}
    finally:
        con.close()


r.add('POST', '/templates', templates)


def seal_groups(body):
    con = connect()
    try:
        if not con.execute('SELECT 1 FROM templates WHERE template_id=?',
                           (body['template_id'],)).fetchone():
            return 404, {'error': 'unknown template'}
        con.execute('INSERT OR REPLACE INTO seal_groups VALUES(?,?,?)',
                    (body['seal_group_id'], body['template_id'], int(body['sheet_count'])))
        con.commit()
        return 200, {'ok': True}
    finally:
        con.close()


r.add('POST', '/seal_groups', seal_groups)


def scans(body):
    """接收一份扫描。entity_id 或 equal_to 指向已知实体 → 相等扫描,不新建实体;
    否则新建实体。实体在归卷中只用一次,与扫描份数无关。"""
    con = connect()
    try:
        scan_id = body['scan_id']
        if con.execute('SELECT 1 FROM scans WHERE scan_id=?', (scan_id,)).fetchone():
            return 409, {'error': 'scan already received'}
        eid, created = None, False
        if body.get('entity_id'):
            eid = body['entity_id']
            if not con.execute('SELECT 1 FROM entities WHERE entity_id=?', (eid,)).fetchone():
                return 404, {'error': 'unknown entity'}
        elif body.get('equal_to'):
            row = con.execute('SELECT entity_id FROM scans WHERE scan_id=?',
                              (body['equal_to'],)).fetchone()
            if not row:
                return 404, {'error': 'equal_to scan unknown'}
            eid = row['entity_id']
        else:
            if not con.execute('SELECT 1 FROM seal_groups WHERE seal_group_id=?',
                               (body['seal_group_id'],)).fetchone():
                return 404, {'error': 'unknown seal group'}
            eid = 'E' + h(scan_id)  # 由扫描号确定派生,保证接口重放可复现
            con.execute('INSERT INTO entities VALUES(?,?,?,?,?,0)',
                        (eid, body['seal_group_id'], body['seal_id'], body['side'], body['school']))
            for po in body['page_candidates']:
                con.execute('INSERT INTO entity_candidates VALUES(?,?)', (eid, int(po)))
            created = True
        con.execute('INSERT INTO scans VALUES(?,?,?)', (scan_id, eid, now()))
        con.commit()
        return 200, {'scan_id': scan_id, 'entity_id': eid, 'entity_created': created}
    finally:
        con.close()


r.add('POST', '/scans', scans)


def corrections(body):
    """监考更正实体归属(封条/封条组/正反面/页序候选/考生学校/解除隔离),
    随后对相关封条组重新推断。"""
    con = connect()
    try:
        eid = body['entity_id']
        e = con.execute('SELECT * FROM entities WHERE entity_id=?', (eid,)).fetchone()
        if not e:
            return 404, {'error': 'unknown entity'}
        changes, groups = {}, {e['seal_group_id']}
        for f in ('seal_id', 'seal_group_id', 'side', 'school'):
            if f in body:
                changes[f] = body[f]
        if changes:
            sets = ','.join('%s=?' % k for k in changes)
            con.execute('UPDATE entities SET %s WHERE entity_id=?' % sets,
                        list(changes.values()) + [eid])
            if 'seal_group_id' in changes:
                groups.add(changes['seal_group_id'])
        if 'page_candidates' in body:
            con.execute('DELETE FROM entity_candidates WHERE entity_id=?', (eid,))
            for po in body['page_candidates']:
                con.execute('INSERT INTO entity_candidates VALUES(?,?)', (eid, int(po)))
            changes['page_candidates'] = body['page_candidates']
        if body.get('unquarantine'):
            con.execute('UPDATE entities SET quarantined=0 WHERE entity_id=?', (eid,))
            changes['unquarantine'] = True
        con.execute('INSERT INTO corrections VALUES(?,?,?,?)',
                    ('C' + uuid.uuid4().hex[:10], eid, json.dumps(changes, ensure_ascii=False), now()))
        summaries = [run_inference(con, g) for g in groups if g]
        if 'school' in changes:  # 回避学校集合变化,同步阅卷侧(不含学校名之外的任何信息)
            for row in con.execute(
                    'SELECT DISTINCT temp_code FROM issue_sheet_entities WHERE entity_id=?',
                    (eid,)).fetchall():
                iss = con.execute("SELECT 1 FROM issues WHERE temp_code=? AND status='active'",
                                  (row['temp_code'],)).fetchone()
                if iss:
                    enqueue(con, 'update_meta', {'temp_code': row['temp_code'],
                                                 'excluded_schools': schools_of_sheet(con, row['temp_code'])})
        con.commit()
        return 200, {'entity_id': eid, 'changes': changes, 'inference': summaries}
    finally:
        con.close()


r.add('POST', '/corrections', corrections)


def entity_merge(body):
    """补证:两个实体实为同一实体页 → 归并;受影响的在发临时码重算实体题组键,
    键变化发 rekey(merge 自指)事件,键相撞发 merge 事件,阅卷侧据以归并已阅事实与分数。"""
    con = connect()
    try:
        keep, dup = body['keep_entity_id'], body['dup_entity_id']
        k = con.execute('SELECT * FROM entities WHERE entity_id=?', (keep,)).fetchone()
        d = con.execute('SELECT * FROM entities WHERE entity_id=?', (dup,)).fetchone()
        if not k or not d:
            return 404, {'error': 'unknown entity'}
        groups = {k['seal_group_id'], d['seal_group_id']}
        temps = {x['temp_code'] for x in con.execute(
            'SELECT temp_code FROM issue_pages WHERE entity_id=?', (dup,)).fetchall()}
        temps |= {x['temp_code'] for x in con.execute(
            'SELECT temp_code FROM issue_sheet_entities WHERE entity_id=?', (dup,)).fetchall()}
        con.execute('UPDATE scans SET entity_id=? WHERE entity_id=?', (keep, dup))
        for row in con.execute('SELECT * FROM issue_pages WHERE entity_id=?', (dup,)).fetchall():
            con.execute('INSERT OR IGNORE INTO issue_pages VALUES(?,?,?)',
                        (row['temp_code'], keep, row['proxy_token']))
        con.execute('DELETE FROM issue_pages WHERE entity_id=?', (dup,))
        con.execute('INSERT OR IGNORE INTO issue_sheet_entities(temp_code, entity_id) '
                    'SELECT temp_code, ? FROM issue_sheet_entities WHERE entity_id=?', (keep, dup))
        con.execute('DELETE FROM issue_sheet_entities WHERE entity_id=?', (dup,))
        con.execute('DELETE FROM entity_candidates WHERE entity_id=?', (dup,))
        con.execute('DELETE FROM entities WHERE entity_id=?', (dup,))
        con.execute('INSERT INTO corrections VALUES(?,?,?,?)',
                    ('C' + uuid.uuid4().hex[:10], dup,
                     json.dumps({'merged_into': keep}, ensure_ascii=False), now()))
        rekeyed = []
        for temp in temps:
            iss = con.execute("SELECT * FROM issues WHERE temp_code=? AND status='active'",
                              (temp,)).fetchone()
            if not iss:
                continue
            pages = sorted(x['entity_id'] for x in con.execute(
                'SELECT entity_id FROM issue_pages WHERE temp_code=?', (temp,)))
            content = sorted(x['entity_id'] for x in con.execute(
                'SELECT entity_id FROM issue_sheet_entities WHERE temp_code=?', (temp,)))
            newkey = iss['qg_id'] + '|' + ','.join(pages)
            new_sheet_hash = 'H' + h('S|' + ','.join(content))
            if newkey != iss['entity_qg_key'] or new_sheet_hash != iss['sheet_hash']:
                new_eqg_hash = 'K' + h(newkey)
                con.execute('UPDATE issues SET entity_qg_key=?, eqg_hash=?, sheet_hash=? '
                            'WHERE temp_code=?', (newkey, new_eqg_hash, new_sheet_hash, temp))
                enqueue(con, 'merge', {
                    'from_temp': temp, 'into_temp': temp, 'eqg_key': new_eqg_hash,
                    'sheet_key': new_sheet_hash, 'qg_id': iss['qg_id'],
                    'qg_name': qg_name(con, iss['qg_id']),
                    'excluded_schools': schools_of_sheet(con, temp)})
                rekeyed.append(temp)
        merged = detect_merges(con)
        summaries = [run_inference(con, g) for g in groups if g]
        con.commit()
        return 200, {'keep': keep, 'dup': dup, 'rekeyed': rekeyed,
                     'merged': merged, 'inference': summaries}
    finally:
        con.close()


r.add('POST', '/entity_merge', entity_merge)


def infer(body):
    con = connect()
    try:
        res = run_inference(con, body['seal_group_id'])
        con.commit()
        return (404, res) if res.get('error') else (200, res)
    finally:
        con.close()


r.add('POST', '/infer', infer)


def reissue(body):
    """重试发卷:重发同一临时码的发卷事件。阅卷侧按临时码幂等,指派不变。"""
    con = connect()
    try:
        iss = con.execute('SELECT * FROM issues WHERE temp_code=?', (body['temp_code'],)).fetchone()
        if not iss:
            return 404, {'error': 'unknown temp code'}
        if iss['status'] != 'active':
            return 400, {'error': 'issue not active: ' + iss['status']}
        tokens = [x['proxy_token'] for x in con.execute(
            'SELECT proxy_token FROM issue_pages WHERE temp_code=?', (body['temp_code'],))]
        enqueue(con, 'issue', {
            'temp_code': iss['temp_code'], 'eqg_key': iss['eqg_hash'],
            'sheet_key': iss['sheet_hash'], 'qg_id': iss['qg_id'],
            'qg_name': qg_name(con, iss['qg_id']),
            'excluded_schools': schools_of_sheet(con, iss['temp_code']),
            'proxy_tokens': tokens})
        con.commit()
        return 200, {'reissued': iss['temp_code']}
    finally:
        con.close()


r.add('POST', '/reissue', reissue)


def status(body):
    con = connect()
    try:
        ents = [dict(x) for x in con.execute('SELECT * FROM entities').fetchall()]
        for e in ents:
            e['candidates'] = sorted(x['page_order'] for x in con.execute(
                'SELECT page_order FROM entity_candidates WHERE entity_id=?', (e['entity_id'],)))
        issues = [dict(x) for x in con.execute('SELECT * FROM issues').fetchall()]
        for i in issues:
            i['pages'] = [x['entity_id'] for x in con.execute(
                'SELECT entity_id FROM issue_pages WHERE temp_code=?', (i['temp_code'],))]
            i['sheet_entities'] = [x['entity_id'] for x in con.execute(
                'SELECT entity_id FROM issue_sheet_entities WHERE temp_code=?', (i['temp_code'],))]
        return 200, {
            'seal_groups': [dict(x) for x in con.execute('SELECT * FROM seal_groups').fetchall()],
            'entities': ents,
            'scans': [dict(x) for x in con.execute('SELECT * FROM scans').fetchall()],
            'issues': issues,
            'outbox': [dict(x) for x in con.execute('SELECT * FROM outbox').fetchall()]}
    finally:
        con.close()


r.add('GET', '/status', status)


# ---------------------------------------------------------------- outbox 发送(回执延迟自动重试)

def flush_once():
    con = connect()
    rows = con.execute('SELECT * FROM outbox WHERE acked=0 ORDER BY rowid').fetchall()
    con.close()
    sent = 0
    for row in rows:
        try:
            req = urllib.request.Request(
                GRADING_URL + '/inbox',
                data=json.dumps({'event_id': row['event_id'], 'type': row['type'],
                                 'payload': json.loads(row['payload'])},
                                ensure_ascii=False).encode(),
                headers={'Content-Type': 'application/json'})
            with urllib.request.urlopen(req, timeout=2) as resp:
                json.loads(resp.read())
            con = connect()
            con.execute('UPDATE outbox SET acked=1 WHERE event_id=?', (row['event_id'],))
            con.commit()
            con.close()
            sent += 1
        except Exception:
            con = connect()
            con.execute('UPDATE outbox SET attempts=attempts+1 WHERE event_id=?', (row['event_id'],))
            con.commit()
            con.close()
    return sent


def flush_ep(body):
    flush_once()
    return receipts(body)


r.add('POST', '/flush', flush_ep)


def receipts(body):
    con = connect()
    try:
        return 200, {'outbox': [dict(x) for x in con.execute(
            'SELECT * FROM outbox ORDER BY rowid').fetchall()]}
    finally:
        con.close()


r.add('GET', '/receipts', receipts)


def flusher_loop():
    while True:
        try:
            flush_once()
        except Exception:
            pass
        time.sleep(1)


if __name__ == '__main__':
    init()
    threading.Thread(target=flusher_loop, daemon=True).start()
    print('catalog service on :%d, db=%s' % (PORT, DB))
    serve(r, PORT)
