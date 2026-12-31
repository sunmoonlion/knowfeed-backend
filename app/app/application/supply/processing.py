"""加工器（SDD 0045 第 3.4 节）：按页文字、财报抽表（领域插件）。

- 按页文字：可抽文字的 PDF 按页切，带页码；扫描版的由 knowbase 建检索索引时从 RAGFlow 取回。
- 财报抽表：复用三张合并报表的抽取（`securities/report_extraction`，在 17 种版式的
  真实年报上试过；10-28 起半年报、一季报、三季报也抽），抽出来的每行进 knowbase 的原样层
  （科目名原文、单位、表头依据、币种、行号和页码）。只交原始行和抽取诊断，
  未能确认单位的行也保留。扫描版、三栏这类没有可靠原值的照实写原因。

各类定期报告的两列：资产负债表是报告期末与上年年末；利润表、现金流量表是本期与上年同期，
本期的时长年报是一年、半年报半年、一季报一个季度、三季报年初到报告期末（九个月）。2021 年
以前沪市三季报的利润表把本季和年初至今印成四列，抽取照旧拒绝（照实写原因）。

年报、半年报另从附注的「现金流量表补充资料」抽折旧与摊销四项（`supplement`，为以后 DCF 这类
估值备数）；季报没有这一节。
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass, field
from datetime import date
from typing import Protocol

from app.application.securities.report_extraction import extract_statements, resolve
from app.application.securities.report_extraction.supplement import (
    Supplement,
    extract_supplement,
    field_of,
)
from app.domain.securities.report_statements import (
    UNIT_ON_STATEMENT,
    ExtractedStatement,
    PageWords,
    per_share,
)
from app.domain.supply.models import DescriptionKey

SUPPLEMENT_LABEL = "现金流量表补充资料"
_STATEMENT_LABELS = {
    "balance_sheet": "合并资产负债表",
    "income_statement": "合并利润表",
    "cash_flow": "合并现金流量表",
}


@dataclass(frozen=True)
class ReportShape:
    """一类定期报告怎么读：从第几页起找报表、本期的时长、读到文件末尾算不算表结束。"""

    first_page: int
    flow_duration: str
    last_closes: bool
    supplement: bool  # 附注里有没有「现金流量表补充资料」


# 季报只有十几页，报表从前几页就开始，而且常常只印合并报表、后面没有下一个标题
REPORT_SHAPES: dict[str, ReportShape] = {
    "annual_report": ReportShape(12, "year", False, True),
    "semiannual_report": ReportShape(12, "half", False, True),
    "q1_report": ReportShape(1, "quarter", True, False),
    "q3_report": ReportShape(1, "ytd", True, False),
}


class PdfPages(Protocol):
    def text_pages(self, pdf: bytes) -> list[tuple[int, str]]: ...


class PdfWords(Protocol):
    def read_words(
        self, pdf: bytes, *, first_page: int = ...
    ) -> Iterable[PageWords]: ...


def pages_reading(pdf: bytes, reader: PdfPages) -> list[dict[str, object]]:
    """按页文字：[{page, text}]；一页字都没有的也列出（扫描版的页），文字为空。"""
    return [{"page": n, "text": text} for n, text in reader.text_pages(pdf)]


@dataclass
class StatementFacts:
    raw: list[dict[str, object]] = field(default_factory=list)
    problems: list[str] = field(default_factory=list)


def report_statements(
    pdf: bytes, key: DescriptionKey, reader: PdfWords
) -> StatementFacts:
    """从定期报告抽三张合并报表（年报、半年报、一季报、三季报）。"""
    shape = REPORT_SHAPES[key.doc_type]
    return statements_from_pages(
        reader.read_words(pdf, first_page=shape.first_page), key
    )


def statements_from_pages(
    pages: Iterable[PageWords], key: DescriptionKey
) -> StatementFacts:
    assert key.period_end is not None
    shape = REPORT_SHAPES[key.doc_type]
    current_end = key.period_end
    # 同一串页：报表抽完接着往后找补充资料（附注在报表后面），不再从头读一遍
    remaining = iter(pages)
    extraction = extract_statements(remaining, last_closes=shape.last_closes)
    out = StatementFacts(
        problems=[
            f"{p.code}:{p.statement or ''}:{p.page or ''}" for p in extraction.problems
        ]
    )
    tables = extraction.statements | extraction.unverified
    for name, statement in tables.items():
        if name == "balance_sheet":
            # 资产负债表的上期列是上年年末（年报里就是上年同一天）
            duration = "instant"
            prior_end = date(current_end.year - 1, 12, 31)
        else:
            duration = shape.flow_duration
            prior_end = _year_before(current_end)
        _one(out, name, statement, current_end, prior_end, duration)
    if shape.supplement and "cash_flow" in tables:
        supplement = extract_supplement(remaining)
        out.problems.extend(supplement.problems)
        if supplement.found and (not supplement.unit or supplement.header.conflict):
            out.problems.append("supplement_unit_not_on_statement")
        _supplement(
            out,
            supplement,
            current_end,
            _year_before(current_end),
            shape.flow_duration,
        )
    return out


def _supplement(
    out: StatementFacts,
    supplement: Supplement,
    current_end: date,
    prior_end: date,
    duration: str,
) -> None:
    source = (
        "conflict"
        if supplement.header.conflict
        else ("statement_page" if supplement.unit else "missing")
    )
    for n, row in enumerate(supplement.rows):
        if not field_of(row.label):
            continue
        for period_end, value in ((current_end, row.current), (prior_end, row.prior)):
            if value is None:
                continue
            out.raw.append(
                {
                    "label": row.label[:200],
                    "value": str(value),
                    "unit": supplement.header.printed_units,
                    "currency": supplement.header.currency,
                    "unit_source": source,
                    "period_end": period_end.isoformat(),
                    "duration": duration,
                    "consolidation": "consolidated",
                    "statement_label": SUPPLEMENT_LABEL,
                    "page": row.page,
                    "row_no": n + 1,
                }
            )


def _one(
    out: StatementFacts,
    name: str,
    statement: ExtractedStatement,
    current_end: date,
    prior_end: date,
    duration: str,
) -> None:
    label = _STATEMENT_LABELS[name]
    resolution = resolve(name, statement.rows, include_per_share=True)
    source_labels = {
        id(line.row): line for line in resolution.lines.values() if line.label_lines > 1
    }
    for n, row in enumerate(statement.rows):
        # 数字可能单独排在一行。只用现有解析器唯一匹配到的相邻原文补齐，
        # 无法识别的空标题留下诊断；不拿目录名称伪装原文。
        line = source_labels.get(id(row))
        raw_label = line.source_label if line else row.label
        if not raw_label.strip() or len(raw_label) > 200:
            problem = "empty_label" if not raw_label.strip() else "oversize_label"
            out.problems.append(f"{problem}:{name}:{row.page}:{n + 1}")
            continue
        for period_end, value in (
            (current_end, row.current),
            (prior_end, row.prior),
        ):
            if value is None:
                continue
            out.raw.append(
                {
                    "label": raw_label,
                    "label_parts": [list(part) for part in line.parts] if line else [],
                    "value": str(value),
                    "unit": "元/股" if per_share(raw_label) else statement.unit,
                    "unit_source": statement.unit_source,
                    "currency": statement.currency,
                    "period_end": period_end.isoformat(),
                    "duration": duration,
                    "consolidation": "consolidated",
                    "statement_label": label,
                    "page": row.page,
                    "row_no": n + 1,
                }
            )
    if statement.unit_source != UNIT_ON_STATEMENT:
        out.problems.append(f"unit_not_on_statement:{name}:{statement.unit_source}")
    for ambiguous in resolution.ambiguous:
        out.problems.append(f"ambiguous:{name}:{ambiguous}")


def _year_before(day: date) -> date:
    try:
        return day.replace(year=day.year - 1)
    except ValueError:
        return day.replace(year=day.year - 1, day=28)


def wanted_readings(requested: Iterable[str], done: set[str]) -> str:
    """需求项该是什么状态：要的都齐了就是已就绪；只要原件的，不因加工失败降级。"""
    want = set(requested)
    if want <= done:
        return "ready"
    if "original" in done:
        return "partial"
    return "failed"
