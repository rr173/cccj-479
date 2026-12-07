# -*- coding: utf-8 -*-
"""补录(招生办 + 各校)服务共用的小工具:时间、SQLite、JSON HTTP 调用、散列。

补录沿用阅卷侧的 /results 作为排位依据,但两套服务各有自己的数据库:
  * 招生办(admissions_service.py)持有批次、志愿、放号、通知、正式席位与名额账;
  * 各校(school_service.py,每校一个进程/一个库)持有本校项目登记、名额变更登记
    与正式名册的只读镜像;名额变更用请求编号持久排队,招生办停机时也不丢。
"""
import hashlib
import json
import sqlite3
import time
import urllib.error
import urllib.request


def now():
    return time.strftime('%Y-%m-%dT%H:%M:%S')


def now_plus(seconds):
    return time.strftime('%Y-%m-%dT%H:%M:%S', time.localtime(time.time() + seconds))


def h(s):
    return hashlib.sha1(s.encode()).hexdigest()


def connect(db):
    con = sqlite3.connect(db, timeout=15, isolation_level=None)
    con.row_factory = sqlite3.Row
    con.execute('PRAGMA journal_mode=WAL')
    con.execute('PRAGMA foreign_keys=ON')
    return con


def init_schema(db, schema):
    con = connect(db)
    try:
        for st in schema.strip().split(';'):
            if st.strip():
                con.execute(st)
    finally:
        con.close()


def post_json(url, payload, timeout=2.0):
    """返回 (http_status, dict);连接失败返回 (None, {'error': ...})。"""
    data = json.dumps(payload, ensure_ascii=False).encode()
    req = urllib.request.Request(url, data=data, method='POST',
                                 headers={'Content-Type': 'application/json'})
    return _do(req, timeout)


def get_json(url, timeout=2.0):
    req = urllib.request.Request(url, method='GET')
    return _do(req, timeout)


def _do(req, timeout):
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
