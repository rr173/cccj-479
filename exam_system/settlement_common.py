# -*- coding: utf-8 -*-
"""校际费用清算的纯函数与小工具(仅标准库)。

金额一律用**非负整数分**表示,不做浮点运算。核心纯函数 ``net_transfers``
实现题目规定的冲抵规则:

* 余额 = 应付额 - 应收额 - 此前实际转出 + 此前实际收到;
* 余额为正的学校(净应付方)向余额为负的学校(净应收方)转账;
* 两侧分别按学校编号字典序升序,双指针依次冲抵,每一对至多生成一条指令。
"""
import re

ID_RE = re.compile(r'^[A-Za-z0-9][A-Za-z0-9_\-]{0,127}$')

# 转账指令在银行侧的终态:全额已付(paid)或未付余款已关闭(closed);
# 进入终态后该指令不能再发生付款,是轮次可核清、可发起下一轮的前提。
TERMINAL_STATES = ('paid', 'closed')


def valid_id(value):
    """业务编号(批次/单号/学校/指令号)只允许字母数字、下划线、连字符。"""
    return isinstance(value, str) and bool(ID_RE.match(value))


def parse_cents(value, field='amount_cents', allow_zero=True):
    """严格解析金额:必须是 int(拒绝 bool、float、字符串),且非负。"""
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError('%s 必须是非负整数(单位:分)' % field)
    if value < 0 or (value == 0 and not allow_zero):
        raise ValueError('%s 必须是非负整数(单位:分)' % field)
    return value


def yuan(cents):
    """分 → 元字符串,仅用于演示/日志打印(不参与计算)。"""
    return '%.2f' % (cents / 100.0)


def round_transfer_id(batch_id, round_no, seq):
    """旧轮次转账指令的固定编号:批次 + 轮次号 + 轮内序号,创建后永不改变。"""
    return 'CLR-%s-R%d-T%02d' % (batch_id, round_no, seq)


def net_transfers(balances):
    """按规定排序与冲抵生成转账计划。

    :param balances: ``{school_id: 余额(分)}``,正=净应付(转出),负=净应收(接收)。
    :returns: ``[{'from_school','to_school','amount_cents'}]``,方向固定为正→负,
              两侧均按 school_id 升序依次冲抵;金额全为零时返回 ``[]``。
    """
    payers = sorted(((s, b) for s, b in balances.items() if b > 0),
                    key=lambda item: item[0])
    receivers = sorted(((s, -b) for s, b in balances.items() if b < 0),
                       key=lambda item: item[0])
    plan = []
    i = j = 0
    while i < len(payers) and j < len(receivers):
        from_school, pay_left = payers[i]
        to_school, recv_left = receivers[j]
        amount = min(pay_left, recv_left)
        plan.append({'from_school': from_school,
                     'to_school': to_school,
                     'amount_cents': amount})
        pay_left -= amount
        recv_left -= amount
        payers[i] = (from_school, pay_left)
        receivers[j] = (to_school, recv_left)
        if pay_left == 0:
            i += 1
        if recv_left == 0:
            j += 1
    return plan


def plan_totals(plan):
    return sum(t['amount_cents'] for t in plan)
