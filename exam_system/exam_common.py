# -*- coding: utf-8 -*-
"""联考检录(教务 + 各考点)共用工具:时间、条件、编号派生、改签求解器。

教务(admin_service.py)与每个考点(station_service.py,每站一个进程/一个库)
各持独立 SQLite,彼此只通过真实 HTTP 协作,断网时考点仍能凭本地已下发数据检录。

时间在库内统一用"开批当日 00:00 起的分钟数"(整数),便于做重叠/转场判定;
对外同时接受 ISO 字符串(HH:MM 或完整时间戳),查询返回分钟数与 HH:MM 两种形式。
"""
import hashlib
import time

from supp_common import connect, get_json, init_schema, now, post_json  # noqa: F401


# ---------------------------------------------------------------- 时间

def to_minutes(v):
    """把 HH:MM / HH:MM:SS / 完整 ISO 时间戳 / 整数分钟统一转成整数分钟。

    完整时间戳只取当天钟点(本批所有场次都在开批当日的时间轴上比较)。
    """
    if isinstance(v, bool):
        raise ValueError('bad time: %r' % (v,))
    if isinstance(v, int):
        return v
    if isinstance(v, float):
        return int(v)
    if not isinstance(v, str):
        raise ValueError('bad time: %r' % (v,))
    s = v.strip()
    if 'T' in s:
        s = s.split('T', 1)[1]
    parts = s.split(':')
    if len(parts) < 2:
        raise ValueError('bad time: %r' % (v,))
    hh, mm = int(parts[0]), int(parts[1])
    return hh * 60 + mm


def hhmm(minutes):
    return '%02d:%02d' % (minutes // 60, minutes % 60)


def overlap(a_start, a_end, b_start, b_end):
    """两个半开区间 [start, end) 是否有实际重叠(首尾相接不算重叠)。"""
    return a_start < b_end and b_start < a_end


# ---------------------------------------------------------------- 条件 / 编号

def conditions_satisfied(required, provided):
    """所需条件必须是场次所提供条件的子集(空需求任意场次都满足)。"""
    return set(required or []) <= set(provided or [])


def derive_id(prefix, *parts):
    """按业务键派生稳定编号:重放/重启/重送都生成同一个号,保证可复现。"""
    raw = '|'.join(str(p) for p in parts)
    return prefix + hashlib.sha1(raw.encode()).hexdigest()[:12]


def credential_id(station_id, appt_no):
    return derive_id('CRD-', station_id, appt_no)


# ---------------------------------------------------------------- 改签求解器

def compatible(session, appt):
    """场次是否满足预约的科目/条件硬约束(容量与时间在搜索过程中另判)。"""
    if session['subject_id'] != appt['subject_id']:
        return False
    if session['status'] != 'active':
        return False
    if not conditions_satisfied(appt.get('required_conditions'),
                                session.get('provided_conditions')):
        return False
    return True


def timing_ok(candidate_no, session_start, session_end, session_site, fixed, min_transfer):
    """新场次与该考生所有已定场次(其他未受影响预约 + 已排入的新场次)是否兼容。

    同考点:前一场结束即可接下一场(首尾相接允许);
    跨考点:两场之间须留出本批最短转场时间(较早场 end + min_transfer <= 较晚场 start)。
    同一考生任意两场时间不得重叠。
    """
    for f in fixed.get(candidate_no, ()):  # f = (start, end, site_id)
        s0, e0, site0 = f
        if overlap(session_start, session_end, s0, e0):
            return False
        if session_site != site0:
            if session_start >= e0:  # 新场次在已定场次之后
                if session_start < e0 + min_transfer:
                    return False
            elif session_end <= s0:  # 新场次在已定场次之前
                if s0 < session_end + min_transfer:
                    return False
    return True


def solve_reassignment(appts, sessions, fixed, min_transfer, capacity_used):
    """把待改签预约尽量多地排进可用场次,返回 {appt_no: session_id 或 None}。

    最优准则(题面):
      1) 最大化成功改签的预约数;
      2) 多个最优结果:预约按(考号, 科目编号)排序,依次取场次编号;
         未排上视为排在任何场次编号之后 —— 即让序列字典序最小。

    实现(两阶段,保持 (考号,科目编号) 固定决策顺序以保证字典序):
      阶段一 DFS + 上界剪枝求最大可排数 best_count;
      阶段二逐位构造:对每个预约按场次编号升序试探,选择"仍能达到 best_count"的
      最小编号场次;都达不到则该位 None(字典序最大,留到最后)。
    """
    sessions_by_id = {s['session_id']: s for s in sessions}
    order = sorted(appts, key=lambda a: (a['candidate_no'], a['subject_id']))

    # 每个预约的可行场次(硬约束:科目/条件/获准考点/容量初筛),按编号升序
    options = {}
    for a in order:
        opts = []
        allowed = a.get('allowed_sites') or []
        for s in sessions:
            if not compatible(s, a):
                continue
            if allowed and s['site_id'] not in allowed:
                continue
            if capacity_used.get(s['session_id'], 0) >= s['capacity']:
                continue
            opts.append(s['session_id'])
        options[a['appt_no']] = sorted(set(opts))

    state = {'loads': dict(capacity_used), 'placed': fixed and {
        k: list(v) for k, v in fixed.items()} or {}}

    def can_place(appt, sid):
        if state['loads'].get(sid, 0) >= sessions_by_id[sid]['capacity']:
            return False
        s = sessions_by_id[sid]
        return timing_ok(appt['candidate_no'], s['start_min'], s['end_min'],
                         s['site_id'], state['placed'], min_transfer)

    def push(appt, sid):
        s = sessions_by_id[sid]
        state['loads'][sid] = state['loads'].get(sid, 0) + 1
        state['placed'].setdefault(appt['candidate_no'], []).append(
            (s['start_min'], s['end_min'], s['site_id']))

    def pop(appt, sid):
        s = sessions_by_id[sid]
        state['loads'][sid] -= 1
        state['placed'][appt['candidate_no']].pop()

    # ---- 阶段一:最大可排数(带剩余上界剪枝)
    best = {'count': 0}

    def dfs_max(idx, count):
        if count + (len(order) - idx) <= best['count']:
            return
        if idx == len(order):
            best['count'] = max(best['count'], count)
            return
        a = order[idx]
        placed_here = False
        for sid in options[a['appt_no']]:
            if can_place(a, sid):
                push(a, sid)
                dfs_max(idx + 1, count + 1)
                pop(a, sid)
                placed_here = True
        dfs_max(idx + 1, count)  # 本预约不排的分支
        return placed_here

    dfs_max(0, 0)
    best_count = best['count']

    # ---- 阶段二:在保证 best_count 的前提下,按字典序逐位取最小编号场次
    result = {}

    def feasible_remaining(idx, need):
        """从 order[idx] 起,在当前状态下是否还能再排满 need 个(上界 + 试排)。"""
        if need == 0:
            return True
        if need > len(order) - idx:
            return False

        def search(j, still):
            if still == 0:
                return True
            if still > len(order) - j:
                return False
            a = order[j]
            for sid in options[a['appt_no']]:
                if can_place(a, sid):
                    push(a, sid)
                    ok = search(j + 1, still - 1)
                    pop(a, sid)
                    if ok:
                        return True
            return search(j + 1, still)

        return search(idx, need)

    remaining = best_count
    for idx, a in enumerate(order):
        chosen = None
        for sid in options[a['appt_no']]:  # 已按编号升序
            if not can_place(a, sid):
                continue
            push(a, sid)
            # 选了它之后,后面是否还能补齐到剩余目标
            if feasible_remaining(idx + 1, remaining - 1):
                chosen = sid
                break
            pop(a, sid)
        if chosen is not None:
            # chosen 已 push;锁定该位
            result[a['appt_no']] = chosen
            remaining -= 1
        else:
            result[a['appt_no']] = None  # 字典序里 None 排在一切场次编号之后
    return result


# ---------------------------------------------------------------- 杂项

def log(tag, msg):
    print('[%s] %s %s' % (tag, time.strftime('%H:%M:%S'), msg), flush=True)
