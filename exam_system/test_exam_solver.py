#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""改签求解器(exam_common.solve_reassignment)规则自检:纯函数、无服务/网络。

覆盖:
  * 容量上限与"最大化改签数";
  * 科目/获准考点/所需条件硬约束;
  * 同考点首尾相接允许、跨考点最短转场、时间不得重叠;
  * 同一人多门科目同时改签时新安排之间也满足时间要求;
  * 多个最优解按(考号,科目编号)排序取场次编号序列字典序最小,未排上(None)殿后。

运行:python3 test_exam_solver.py
"""
import exam_common as ec


def S(sid, subj, site, st, en, cap, conds=()):
    return {'session_id': sid, 'subject_id': subj, 'site_id': site,
            'start_min': ec.to_minutes(st), 'end_min': ec.to_minutes(en),
            'capacity': cap, 'provided_conditions': list(conds), 'status': 'active'}


def A(no, cand, subj, allowed=('S1', 'S2'), reqs=()):
    return {'appt_no': no, 'candidate_no': cand, 'subject_id': subj,
            'allowed_sites': list(allowed), 'required_conditions': list(reqs)}


def check(name, got, want):
    assert got == want, '%s:\n got=%s\nwant=%s' % (name, got, want)
    print('ok -', name)


# 1) 容量:两个预约争一个容量 1 的场次,只能排 1 个,另一人待安排(None 殿后)
sessions = [S('X', 'K1', 'S1', '09:00', '10:00', 1)]
appts = [A('a1', 'c1', 'K1'), A('a2', 'c2', 'K1')]
res = ec.solve_reassignment(appts, sessions, {}, 0, {})
placed = sorted(v for v in res.values() if v is not None)
unplaced = sorted(k for k, v in res.items() if v is None)
check('容量上限:恰好排 1 个', placed, ['X'])
check('容量上限:另 1 个待安排(None)', unplaced, ['a2'] if res['a1'] == 'X' else ['a1'])

# 2) 字典序最小:两人各有两个可行场次(X<Y),容量各 1 → 编号小的 c1 取 X,c2 取 Y
sessions = [S('X', 'K1', 'S1', '09:00', '10:00', 1),
            S('Y', 'K1', 'S1', '11:00', '12:00', 1)]
appts = [A('a2', 'c2', 'K1'), A('a1', 'c1', 'K1')]  # 故意乱序传入
res = ec.solve_reassignment(appts, sessions, {}, 0, {})
ordered = sorted(appts, key=lambda a: (a['candidate_no'], a['subject_id']))
seq = [res[a['appt_no']] for a in ordered]
check('字典序最小:序列为 [X, Y]', seq, ['X', 'Y'])

# 3) 跨考点转场:固定一场 S1 09:00-10:00;新场在 S2 10:15 开始(间隔 15 < 30)应被拒,
#    10:30 开始(间隔 30)可接受
fixed_late_ok = {'c1': [(ec.to_minutes('09:00'), ec.to_minutes('10:00'), 'S1')]}
near = S('NEAR', 'K2', 'S2', '10:15', '11:00', 1)
ok = S('OK', 'K2', 'S2', '10:30', '11:15', 1)
assert not ec.timing_ok('c1', near['start_min'], near['end_min'], 'S2', fixed_late_ok, 30)
assert ec.timing_ok('c1', ok['start_min'], ok['end_min'], 'S2', fixed_late_ok, 30)
print('ok - 跨考点最短转场:不足被拒、刚好满足接受')

# 4) 同考点首尾相接允许(无转场惩罚),重叠被拒
fixed_same = {'c1': [(ec.to_minutes('09:00'), ec.to_minutes('10:00'), 'S1')]}
backtoback = S('BB', 'K2', 'S1', '10:00', '11:00', 1)
overlap = S('OV', 'K2', 'S1', '09:30', '10:30', 1)
assert ec.timing_ok('c1', backtoback['start_min'], backtoback['end_min'], 'S1', fixed_same, 30)
assert not ec.timing_ok('c1', overlap['start_min'], overlap['end_min'], 'S1', fixed_same, 0)
print('ok - 同考点首尾相接允许、时间重叠被拒')

# 5) 条件:需要 wheelchair 的预约只能进提供该条件的场次
sessions = [S('PLAIN', 'K1', 'S1', '09:00', '10:00', 5, []),
            S('ACCESS', 'K1', 'S1', '13:00', '14:00', 5, ['wheelchair'])]
appts = [A('w1', 'c9', 'K1', reqs=['wheelchair'])]
res = ec.solve_reassignment(appts, sessions, {}, 0, {})
check('无障碍条件:只进 ACCESS', res['w1'], 'ACCESS')

# 6) 获准考点:仅获准 S2 的预约不能排进 S1 场次
sessions = [S('S1SE', 'K1', 'S1', '09:00', '10:00', 5),
            S('S2SE', 'K1', 'S2', '09:00', '10:00', 5)]
appts = [A('only2', 'c8', 'K1', allowed=('S2',))]
res = ec.solve_reassignment(appts, sessions, {}, 0, {})
check('获准考点:只能进 S2SE', res['only2'], 'S2SE')

# 7) 同一人两门科目同时改签,新两场之间也须满足跨点转场
#    c7 的 K1、K2 都要排;S1 场 09:00-10:00,S2 场 10:15-11:00(转场不足)。
#    提供 S2 的 K1 场 09:00-10:00(与 S2 的 K2 同站相接)以得到可行解。
sessions = [
    S('S1-K1', 'K1', 'S1', '09:00', '10:00', 2),
    S('S2-K1', 'K1', 'S2', '09:00', '10:00', 2),
    S('S2-K2', 'K2', 'S2', '10:15', '11:00', 2),
]
appts = [A('c7-k1', 'c7', 'K1'), A('c7-k2', 'c7', 'K2')]
res = ec.solve_reassignment(appts, sessions, {}, 30, {})
# c7 的 K1 若选 S1-K1,则与 S2-K2 跨点仅隔 15 分钟不可行;必须两门都落 S2(同站相接)
check('多科目联动:两门都在 S2 才满足转场',
      (res['c7-k1'], res['c7-k2']), ('S2-K1', 'S2-K2'))

# 8) 容量已被固定预约占满:新预约排不上 → None
sessions = [S('FULL', 'K1', 'S1', '09:00', '10:00', 1)]
appts = [A('a', 'c1', 'K1')]
res = ec.solve_reassignment(appts, sessions, {}, 0, {'FULL': 1})
check('固定占满容量:新预约待安排', res, {'a': None})

# 9) 最大化 + 字典序综合:三预约、两场(容量 1),按考号排序后前两名取小编号场
sessions = [S('P', 'K1', 'S1', '09:00', '10:00', 1),
            S('Q', 'K1', 'S1', '11:00', '12:00', 1)]
appts = [A('z', 'c3', 'K1'), A('y', 'c2', 'K1'), A('x', 'c1', 'K1')]
res = ec.solve_reassignment(appts, sessions, {}, 0, {})
ordered = sorted(appts, key=lambda a: (a['candidate_no'], a['subject_id']))
seq = [res[a['appt_no']] for a in ordered]
check('最大化(2 排)+字典序:[P, Q, None]', seq, ['P', 'Q', None])

print('\n求解器全部自检通过 ✅')
