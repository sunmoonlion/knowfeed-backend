"""认科目：把年报上印的科目名对到财务目录的字段上。

只认目录里有的和下面列出的别名。对不上的行原样保留，不猜；同一个字段对上不止一行时都不用。
"""

from __future__ import annotations

import re
from collections.abc import Sequence

from app.domain.securities.financial_catalog import STATEMENT_FIELDS, YUAN
from app.domain.securities.report_statements import (
    ExtractedRow,
    Resolution,
    ResolvedLine,
)

# 附注编号的几种写法：（六十一）、五（一）、七、1、十七、（3）、六.12
_NOTE = re.compile(
    r"([一二三四五六七八九十]+[、.．]?)?([（(][一二三四五六七八九十百零\d]+[)）]|\d+)$"
)
_PREFIX = re.compile(
    r"^([一二三四五六七八九十]+、|[（(][一二三四五六七八九十]+[)）]|\d+[.．、]"
    r"|其中：|加：|减：)+"
)
_PAREN = re.compile(r"[（(][^（）()]*(填列|或股东权益|或股本|元/股)[^（）()]*[)）]?")
_PUNCTUATION = re.compile(r"[（）()“”\"－\-\s:：]")
_PAGE_HEADER = re.compile(r".*报告$|^项目|^月[）)]")

# 年报里常见、而目录的中文名没有覆盖的叫法
ALIASES: dict[str, dict[str, str]] = {
    "balance_sheet": {
        "实收资本": "share_capital",
        "股本": "share_capital",
        "实收资本股本": "share_capital",
        "股东权益合计": "total_equity",
        "归属于母公司股东权益合计": "total_parent_equity",
        "归属于母公司股东的权益合计": "total_parent_equity",
        "负债和股东权益总计": "total_liab_equity",
        "负债及股东权益总计": "total_liab_equity",
    },
    "income_statement": {
        "归属于母公司股东的净利润": "parent_netprofit",
        "所得税费用": "income_tax",
    },
    "cash_flow": {
        "汇率变动对现金及现金等价物的影响": "rate_change_effect",
        "年初现金及现金等价物余额": "begin_cce",
        "年末现金及现金等价物余额": "end_cce",
        "购建固定资产、无形资产和其他长期资产所支付的现金": "construct_long_asset",
    },
}


def strip_note(label: str) -> str:
    return _NOTE.sub("", label)


def normalize(label: str) -> str:
    """去掉附注编号、序号、「其中：」、括号里的填列说明和标点；「所有者」统一成「股东」。"""
    text = _PAREN.sub("", _PREFIX.sub("", _NOTE.sub("", label)))
    return _PUNCTUATION.sub("", text).replace("所有者", "股东")


def catalog_names(statement: str, *, include_per_share: bool = False) -> dict[str, str]:
    """归一化之后的科目名 → 字段。只收以元计的字段。"""
    names = {
        normalize(display): name
        for name, _, display, unit in STATEMENT_FIELDS[statement]
        if unit == YUAN or (include_per_share and unit == "元/股")
    }
    fields = {name for name, _, _, _ in STATEMENT_FIELDS[statement]}
    names.update({k: v for k, v in ALIASES.get(statement, {}).items() if v in fields})
    return names


def resolve(
    statement: str, rows: Sequence[ExtractedRow], *, include_per_share: bool = False
) -> Resolution:
    """科目名折成两三行时，数字印在其中一行上：把相邻的、没有数字的行拼上再认。

    先试拼接，再试单独这一行：「归属于母公司股东的／净利润」的第二行单独也对得上
    「净利润」，先试单行会把它认错。一行没有数字的文字只能借给一个科目。
    """
    names = catalog_names(statement, include_per_share=include_per_share)
    found: dict[str, ResolvedLine | None] = {}
    unmatched: list[str] = []
    used: set[int] = set()

    def text_at(index: int) -> str:
        if index < 0 or index >= len(rows) or index in used:
            return ""
        row = rows[index]
        return row.label if row.current is None and row.prior is None else ""

    for i, row in enumerate(rows):
        if row.current is None and row.prior is None:
            continue
        # 换页时只跨过可辨认的页眉和列标题，绝不跨越另一行金额。
        tail = i + 1
        while (
            tail < len(rows)
            and tail <= i + 3
            and rows[tail].page == row.page + 1
            and _PAGE_HEADER.match(text_at(tail))
        ):
            tail += 1
        before, after = text_at(i - 1), text_at(tail)
        own = row.label
        options: list[tuple[int, ...]] = []
        # 三行科目必须先看完整名称。否则「归属于母公司所有者权益（或 / 数字 /
        # 股东权益）合计」会先被后半段认成总权益；与真正总权益重复后两行均被丢弃。
        if before and after:
            options.append((i - 1, tail))
        if before:
            options.append((i - 1,))
        if after:
            options.append((tail,))
        options.append(())
        exact = names.get(normalize(own)) if own else None
        name, taken = None, ()
        for neighbours in options:
            indexes = sorted((*neighbours, i))
            cleaned = "".join(strip_note(rows[j].label) for j in indexes)
            matched = names.get(normalize(cleaned)) if cleaned else None
            if matched is None:
                continue
            if neighbours and matched == exact:
                continue  # 这一行自己就是完整的科目名：旁边那行不是它的，不占用
            name, taken = matched, neighbours
            break
        used.update(taken)
        if name is None:
            unmatched.append(normalize(own) or "（无标签）")
            continue
        found[name] = (
            None
            if name in found
            else ResolvedLine(
                name,
                row,
                1 + len(taken),
                "".join(rows[j].label for j in indexes),
                tuple((rows[j].page, j + 1, rows[j].label) for j in sorted((*taken, i)))
                if taken
                else (),
            )
        )
    return Resolution(
        {k: v for k, v in found.items() if v is not None},
        tuple(k for k, v in found.items() if v is None),
        tuple(unmatched),
    )
