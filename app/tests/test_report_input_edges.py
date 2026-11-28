"""用原始 PDF 词与坐标核对财报行和补充资料。"""

from decimal import Decimal

import pytest

from app.application.securities.report_extraction.layout import amount, is_number
from app.application.securities.report_extraction.supplement import extract_supplement
from app.domain.securities.report_statements import PageWords, Word


@pytest.mark.parametrize("text", ["(123.00", "123.00)"])
def test_one_sided_parentheses_are_invalid(text):
    assert not is_number(text)
    with pytest.raises(ValueError):
        amount(text)


def test_unit_on_second_header_line_is_used():
    page = PageWords(
        1,
        (
            Word("现金流量表补充资料", 0, 70, 0),
            Word("项目", 0, 30, 10),
            Word("单位：万元", 0, 55, 20),
            Word("无形资产摊销", 0, 60, 30),
            Word("12.00", 95, 120, 30),
            Word("11.00", 155, 180, 30),
        ),
    )
    receipt = extract_supplement([page])
    assert receipt.found["amortization_intangibles"].current == Decimal("12")
    assert receipt.unit == "万元"


def test_next_page_is_available_to_supplement():
    from app.application.securities.report_extraction import extract_statements
    from tests.test_report_extraction import page, report, row

    note = page(
        90,
        row("现金流量表补充资料"),
        row("单位：元"),
        row("无形资产摊销", "12.00", "11.00"),
    )
    stream = iter([*report(), note])
    assert len(extract_statements(stream).statements) == 3
    assert extract_supplement(stream).start_page == 90
    assert extract_supplement([note]).start_page == 90
