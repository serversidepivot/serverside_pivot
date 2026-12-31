"""Figures that Chrome shows in a Dash page, compared with the rows that they come from.

The pages are those of the visual review (`/report`, `/live`).
"""

from __future__ import annotations

import json
import re
import urllib.request

import pytest
from selenium.webdriver.common.action_chains import ActionChains
from selenium.webdriver.common.keys import Keys

from tests.visual_review_support import (  # noqa: F401
    VisualReviewSession,
    _build_main_dataset,
    visual_session_factory,
)

# Every row on the screen, from top to bottom: its label and the text of its cells by column.
_ROWS = """
return [...document.querySelectorAll('[role="row"]')]
    .map(row => ({top: row.getBoundingClientRect().top, cells: [...row.querySelectorAll('[data-rowid][data-colid]')]}))
    .filter(row => row.cells.length)
    .sort((a, b) => a.top - b.top)
    .map(row => Object.fromEntries(row.cells.map(cell => [cell.dataset.colid, cell.innerText.trim()])));
"""
_QUARTERS = ("Q1", "Q2", "Q3", "Q4")


@pytest.fixture(scope="module")
def page(visual_session_factory) -> VisualReviewSession:
    return visual_session_factory("dash_browser_figures")


def _rows(page: VisualReviewSession) -> list[tuple[str, dict[str, str]]]:
    rows = []
    for cells in page.driver.execute_script(_ROWS):
        label = cells.pop("hierarchy").split("\n")[0]
        rows.append((label, {column: text for column, text in cells.items() if text}))
    return rows


def _shows(page: VisualReviewSession, expected: list[tuple[str, dict[str, str]]]) -> None:
    try:
        # Less than the ten seconds after which the page asks again for rows that it did not get.
        page.wait_until(lambda: _rows(page) == expected, timeout=8.0)
    except TimeoutError:
        assert _rows(page) == expected


def _cell(page: VisualReviewSession, row: str, column: str):
    return page.wait_until(
        lambda: page.find_visible(f'[role="gridcell"][data-rowid="{row}"][data-colid="{column}"]')[0],
        message=f"No cell {column} in the row {row}",
    )


def _expand(page: VisualReviewSession, row: str) -> None:
    _cell(page, row, "hierarchy").find_element("css selector", ".sp-expander-btn").click()


def _report(records: list[dict], own_top: dict[str, int], opened: tuple[str, ...]) -> list[tuple[str, dict[str, str]]]:
    """The report of the page, worked out from the source rows: five regions and the others, and the segments below."""

    def line(label: str, rows: list[dict]) -> tuple[str, dict[str, str]]:
        return label, {
            f"{quarter}_{field}_sum": f"${sum(row[field] for row in rows if row['quarter'] == quarter):,.0f}"
            for quarter in _QUARTERS for field in ("revenue", "profit")
        }

    def ranked(rows: list[dict], field: str, top: int | None) -> tuple[list[tuple[str, list[dict]]], list[dict]]:
        groups: dict[str, list[dict]] = {}
        for row in rows:
            groups.setdefault(row[field], []).append(row)
        ordered = sorted(groups.items(), key=lambda group: -sum(row["revenue"] for row in group[1]))
        return ordered[:top], [row for _, rest in ordered[top:] for row in rest] if top else []

    lines = [line("Grand Total", records)]
    regions, others = ranked(records, "region", 5)
    for region, rows in regions:
        lines.append(line(region, rows))
        if region in opened:
            segments, rest = ranked(rows, "segment", own_top.get(region))
            lines += [line(segment, of_segment) for segment, of_segment in segments]
            lines += [line("Other", rest)] if rest else []
    return [*lines, line("Other", others)]


def test_a_row_of_a_report_that_gets_its_own_top_shows_its_first_rows_and_the_others(page: VisualReviewSession) -> None:
    records = _build_main_dataset()[1]
    page.open_route("/report")
    _shows(page, _report(records, {}, ()))
    for opened in (("Benelux",), ("Benelux", "UKI")):
        _expand(page, opened[-1])
        _shows(page, _report(records, {}, opened))

    for top in (2, 3):
        ActionChains(page.driver).move_to_element(_cell(page, "Benelux", "hierarchy")).perform()
        _cell(page, "Benelux", "__report_config__").find_element("css selector", ".sp-report-row-settings").click()
        form = page.wait_until(
            lambda: page.find_visible('[data-report-section="selected-row"]')[0], message="The settings of the row did not open")
        level = form.find_element("css selector", '[data-report-level-collapsible="true"] > button')
        if level.get_attribute("aria-expanded") != "true":
            level.click()
        field = page.wait_until(lambda: form.find_element("css selector", 'input[type="number"][placeholder="All"]'))
        field.send_keys(Keys.CONTROL, "a")  # clear() does not tell the page, which can then write the old number back
        field.send_keys(str(top))
        next(button for button in form.find_elements("css selector", "button") if "Apply" in button.text).click()
        _shows(page, _report(records, {"Benelux": top}, ("Benelux", "UKI")))

    assert page._drain_severe_logs() == []


def test_a_live_figure_is_explained_since_the_pivot_was_opened_without_a_choice_of_a_baseline(
    page: VisualReviewSession,
) -> None:
    source = page.controls["live_adapter"].controller.con.con

    def of_segments() -> dict[str, float]:
        with source.cursor() as cursor:
            return dict(cursor.execute(
                "SELECT segment, SUM(revenue) FROM vr_live_sales"
                " WHERE region = 'Americas' AND quarter = 'Q1' GROUP BY 1").fetchall())

    before = of_segments()
    page.open_route("/live")
    chosen = page.wait_until(
        lambda: page.find_visible('[data-baseline-select="true"]')[0].text, message="The live bar shows no start")
    assert re.fullmatch(r"Start \d\d:\d\d", chosen.strip())

    push = urllib.request.Request(
        f"{page.base_url}/vr-control/push-live-tick", json.dumps({"delta": 31000.0}).encode(), {"Content-Type": "application/json"})
    urllib.request.urlopen(push, timeout=10).close()
    after = of_segments()
    moved = {segment: after[segment] - before[segment] for segment in after if after[segment] != before[segment]}
    assert len(moved) == 2
    figure = f"${sum(after.values()):,.0f}"
    page.wait_until(lambda: _cell(page, "Americas", "Q1_revenue_sum").text == figure, message=f"The page does not show {figure}")

    ActionChains(page.driver).move_to_element(_cell(page, "Americas", "Q1_revenue_sum")).perform()
    page.wait_until(
        lambda: page.find_visible('[data-pnl-explain-popover="true"]')[0], message="No preview over the figure").click()
    panel = page.wait_until(
        lambda: page.find_visible('[data-live-explain-sidepanel="true"]')[0], message="PnL Explain did not open")

    largest_first = sorted(moved, key=lambda segment: -abs(moved[segment]))
    drivers = "\n".join(line for segment in largest_first for line in (segment, f"{moved[segment]:+,.0f}"))
    page.wait_until(lambda: drivers in panel.text, message=f"The panel does not show {drivers!r}")
    assert f"{sum(moved.values()):+,.0f} (" in panel.text
    assert page._drain_severe_logs() == []
