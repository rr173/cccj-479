#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""真实接口重放:读取 demo 记录的 replay_log.jsonl,对运行中的全新服务
按序重放全部 HTTP 调用(含回执延迟与 sleep 节拍),最后打印阅卷汇总。

用法:
    # 终端1/2: 启动全新服务(空库)
    CATALOG_DB=/tmp/replay_cat.db GRADING_URL=http://127.0.0.1:8002 \\
        python3 catalog_service.py
    GRADING_DB=/tmp/replay_grd.db python3 grading_service.py
    # 终端3:
    python3 replay_client.py replay_log.jsonl

说明:实体号/临时码/分数号均由业务键确定派生,重放会复现同一业务流程;
结尾打印的汇总应与原运行一致(一中 267.0、二中 258.5、SG3 待评)。
"""
import json
import os
import sys
import time
import urllib.error
import urllib.request

CAT_PORT = int(os.environ.get('CATALOG_PORT', '8001'))
GRD_PORT = int(os.environ.get('GRADING_PORT', '8002'))
PORTS = {'catalog': CAT_PORT, 'grading': GRD_PORT}


def call(svc, method, path, body):
    data = json.dumps(body, ensure_ascii=False).encode() if body is not None else None
    req = urllib.request.Request('http://127.0.0.1:%d%s' % (PORTS[svc], path), data=data,
                                 method=method,
                                 headers={'Content-Type': 'application/json'})
    try:
        with urllib.request.urlopen(req, timeout=20) as resp:
            return resp.status, json.loads(resp.read())
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read())


def main():
    log_path = sys.argv[1] if len(sys.argv) > 1 else 'replay_log.jsonl'
    n = 0
    for line in open(log_path):
        rec = json.loads(line)
        if 'sleep' in rec:
            time.sleep(min(rec['sleep'], 5.0))
            continue
        st, _ = call(rec['service'], rec['method'], rec['path'], rec.get('body'))
        n += 1
        if n % 20 == 0:
            print('已重放 %d 条...' % n)
    time.sleep(3)  # 等 outbox 后台重试送完
    call('catalog', 'POST', '/flush', {})
    time.sleep(2)
    st, res = call('grading', 'GET', '/results', None)
    print('重放完成,共 %d 条调用。最终汇总:' % n)
    for s in res['sheets']:
        print('  答卷 %s 状态=%s 总分=%s' % (
            s['sheet_key'][:10], '完成' if s['status'] == 'done' else '待评', s['total']))
        for q in s['question_groups']:
            print('    %s(%s) 状态=%s 平均=%s 有效分=%s' % (
                q['qg_name'], q['qg_id'], '完成' if q['status'] == 'done' else '待评',
                q['average'], [x['value'] for x in q['valid_scores']]))


if __name__ == '__main__':
    main()
