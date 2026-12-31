"""A screen has its rows from the table and their figures from the live view. It says which rows it shows, and it is
told when they are not the ones that the table has now."""

from __future__ import annotations

from itertools import accumulate

import pytest

from pivot_engine.live import view as view_module
from pivot_engine.live.refresh import NotHeld

from .live_support import Grid, settled, until
from .test_live_recomputed_measures import Desk, formula, state, value
from .test_live_rows import LAYOUTS, MEDIAN, PIVOT_SORTS, ROWS, SORTS, SUM

LARGEST_FIRST = SORTS["value"]
DESKS = [{"id": i, "desk": f"D{i:02}", "book": "2Y", "quarter": "Q1", "pnl": 100 - i, "place": i, "size": 1}
         for i in range(30)]


@pytest.fixture
def desk(request):
    built = Desk(getattr(request, "param", ROWS), {"mode": "global"})
    yield built
    built.close()


def row(key: int, desk: str = "New", **values) -> dict:
    return {"id": key, "desk": desk, "book": "2Y", "quarter": "Q1", "pnl": 1, "place": 1, "size": 1, **values}


def other_sql(desk, statement: str) -> None:
    desk.adapter.controller.con.con.cursor().execute(statement)


def names(screen: Grid) -> list:
    return [each["_path"] for each in screen.rows.values()]


def settle(screen: Grid, times: int = 4) -> int:
    """Look until the figures are up to date, and a few times more. Return how often the rows were read again."""
    before = screen.answers
    settled(screen.query)
    until(lambda: screen.look() and not screen.syncing)
    for _ in range(times):
        screen.look()
    return screen.answers - before


@pytest.mark.parametrize("mode", ["in_place", "live_sort"])
@pytest.mark.parametrize("columns", [(), ("quarter",)], ids=["", "by quarter"])
@pytest.mark.parametrize("layout", [{}, *LAYOUTS.values()], ids=["plain", *LAYOUTS])
def test_a_screen_goes_with_the_table(desk, layout, columns, mode):
    """Each change is on the screen, and its rows are read again only for a change of the rows."""
    for sorting in SORTS["none"], SORTS["value"], SORTS["another column down"], SORTS["value from SQL"]:
        shown = state([SUM, MEDIAN], columns, sorting=sorting, **layout)
        screen = Grid(desk, desk.user(), shown, 2, 9, mode)
        settle(screen)
        assert screen.wrong() == []
        for change, how in (
            ([{"id": 1, "pnl": 700}], "update"), ([row(100, "Bonds", book="1W")], "insert"), ([{"id": 100}], "delete"),
            ([{"id": 3, "desk": "Zinc"}], "update"), ([{"id": 3, "desk": "Equities"}, {"id": 1, "pnl": -90}], "update"),
        ):
            desk.commit(change, how)
            assert settle(screen) <= 1, change
            now = screen.wrong(locked=["nothing"] if mode == "in_place" else ())
            assert now == [], (sorting, change)
        desk.live.broker.unsubscribe(screen.id)


@pytest.mark.parametrize("sorting", PIVOT_SORTS.values(), ids=PIVOT_SORTS)
def test_a_pivoted_screen_goes_with_the_table(desk, sorting):
    screen = Grid(desk, desk.user(), state([SUM, MEDIAN], ("quarter",), sorting=sorting), 0, 7, "live_sort")
    settle(screen)
    for change in {"id": 1, "pnl": 700}, {"id": 1, "quarter": "Q1"}, {"id": 1, "quarter": "Q3"}:
        desk.commit([change], "update")
        assert settle(screen) <= 1
        assert screen.wrong() == []


@pytest.mark.parametrize("desk", [DESKS], indirect=True, ids=["30 desks"])
def test_one_that_becomes_the_first_is_shown(desk):
    """By rank at once. In a locked order once the rows are read again, or another part of the table is shown."""
    shown = state([SUM], rowFields=["desk"], sorting=LARGEST_FIRST)
    ranked, locked = (Grid(desk, desk.user(), shown, 0, 3, mode) for mode in ("live_sort", "in_place"))
    before = names(locked)
    desk.commit([{"id": 21, "pnl": 5000}], "update")
    assert (settle(ranked), settle(locked)) == (1, 0)
    assert names(ranked) == ["D21", "D00", "D01", "D02"]
    assert names(locked) == before == ["D00", "D01", "D02", "D03"]
    locked.scroll(4, 11)
    locked.scroll(0, 7)
    settle(locked)
    assert names(locked)[:4] == ["D21", "D00", "D01", "D02"]
    assert ranked.wrong() == locked.wrong() == []


@pytest.mark.parametrize("desk", [DESKS], indirect=True, ids=["30 desks"])
def test_a_scroll_reads_only_the_new_rows(desk):
    running = value("sum", windowFn="cumulative", alias="running")
    shown = state([SUM, running], rowFields=["desk"], sorting=LARGEST_FIRST)
    for mode in "live_sort", "in_place":
        screen = Grid(desk, desk.user(), shown, 0, 7, mode)
        for start in 2, 5, 9, 3:
            screen.scroll(start, start + 7)
            settle(screen)
            assert screen.wrong() == []
        assert screen.answers == 5, "one for each block"


@pytest.mark.parametrize("desk", [DESKS], indirect=True, ids=["30 desks"])
def test_rows_of_two_answers_are_not_taken_for_one(desk):
    """Between them D06 has left the part that comes next, and D00 has moved into it."""
    running = value("sum", windowFn="cumulative", alias="running")
    screen = Grid(desk, desk.user(), state([SUM, running], rowFields=["desk"], sorting=LARGEST_FIRST), 0, 3)
    screen.read()
    desk.commit([{"id": 6, "pnl": 5000}, {"id": 0, "pnl": 95.5}], "update")
    screen.look()
    assert names(screen) == ["D00", "D01", "D02", "D03"]
    screen.scroll(2, 7)
    assert not screen.frame["rowsCurrent"]
    assert settle(screen) == 1
    assert screen.wrong() == []


@pytest.mark.parametrize("desk", [DESKS], indirect=True, ids=["30 desks"])
def test_running_figures_go_by_the_order_on_the_screen(desk):
    """The table orders by a value that changes. A locked row stays, and the figures above it add up to its own."""
    running = value("sum", windowFn="cumulative", alias="running")
    screen = Grid(desk, desk.user(), state([SUM, running], rowFields=["desk"], sorting=LARGEST_FIRST), 0, 3)
    for step in range(1, 4):
        desk.commit([{"id": 2, "pnl": 1000 * step}], "update")
        assert settle(screen) == 0
        assert names(screen) == ["D00", "D01", "D02", "D03"]
        assert [each["running"] for each in screen.shown().values()] == [
            100, 199, 199 + 1000 * step, 296 + 1000 * step]


def test_the_frames_have_the_rows_on_the_screen_open_or_not(desk):
    screen = Grid(desk, desk.user(), state([SUM], expanded={}), 0, 3)
    everything = desk.table(desk.user(), state([SUM]))
    keys = [everything[path]["_rowKey"] for path in ("Zinc|||2Y", "Bonds", "Metals|||1W")]
    frame = screen.send("modify_viewport", {
        "subscriptionId": screen.id, "startRow": 0, "endRow": 3, "rowKeys": [*keys[:2], '["nobody"]', keys[2], "[]"]})
    assert [each["_canonicalPath"] for each in frame["rows"]] == keys
    assert [each["pnl_sum"] for each in frame["rows"]] == [7, -50, None]
    desk.commit([{"id": 10, "pnl": 8}], "update")
    frame = screen.send("poll", {"subscriptionId": screen.id, "ackSeq": frame["seq"]})
    assert [(each["rowId"], each["value"]) for each in frame["cellPatches"]] == [("Zinc|||2Y", 8)]


def read_before(screen: Grid, monkeypatch, write) -> None:
    """Read the rows again. ``write`` is called before the screen says which ones it has."""
    tell = Grid._tell
    with monkeypatch.context() as patched:
        patched.setattr(Grid, "_tell", lambda self, *args: write() or tell(self, *args))
        screen.read()


def test_a_write_between_the_rows_and_their_figures(desk, monkeypatch):
    """The rows are older than the live view. Every figure belongs to one state, with the total."""
    screen = Grid(desk, desk.user(), state([SUM], rowFields=["desk"], sorting=LARGEST_FIRST), 0, 6)
    read_before(screen, monkeypatch, lambda: desk.commit([row(100, pnl=9000)], "insert"))
    figures = screen.shown()
    assert "[]" in figures or len(figures) == 7
    assert sum(each["pnl_sum"] or 0 for key, each in screen.live.items() if key != "[]") + 9000 == (
        screen.live["[]"]["pnl_sum"])
    assert not screen.frame["rowsCurrent"]
    assert settle(screen) == 1
    assert screen.wrong() == []
    read_before(screen, monkeypatch, lambda: desk.commit([{"id": 100}], "delete"))
    assert settle(screen) == 1
    assert screen.wrong() == []


@pytest.mark.parametrize("desk", [DESKS], indirect=True, ids=["30 desks"])
def test_a_locked_order_is_not_read_again_because_values_changed_meanwhile(desk, monkeypatch):
    """While a table is written all the time every answer comes too late, and the rows would never stand still."""
    running = value("sum", windowFn="cumulative", alias="running")
    screen = Grid(desk, desk.user(), state([SUM, running], rowFields=["desk"], sorting=LARGEST_FIRST), 0, 3)
    for key, amount in (1, 98), (1, 3000), (3, 4000):
        read_before(screen, monkeypatch, lambda: desk.commit([{"id": key, "pnl": amount}], "update"))
        order = names(screen)
        assert screen.frame["rowsCurrent"] and settle(screen) == 0
        assert names(screen) == order
        figures = [each["pnl_sum"] for each in screen.shown().values()]
        assert [each["running"] for each in screen.shown().values()] == [*accumulate(figures)]
    assert order == ["D01", "D00", "D02", "D03"], "as the table had them before the last write"


@pytest.mark.parametrize("desk", [DESKS], indirect=True, ids=["30 desks"])
def test_the_rows_above_the_screen_count_in_a_locked_order_too(desk, monkeypatch):
    """D06 was above them when they were read. D05 is the largest of all since then, and stays among them."""
    running = value("sum", windowFn="cumulative", alias="running")
    screen = Grid(desk, desk.user(), state([SUM, running], rowFields=["desk"], sorting=LARGEST_FIRST), 4, 7)
    desk.commit([{"id": 6, "pnl": 4000}], "update")
    assert settle(screen) == 0
    read_before(screen, monkeypatch, lambda: desk.commit([{"id": 5, "pnl": 5000}], "update"))
    assert screen.frame["rowsCurrent"] and settle(screen) == 0
    assert names(screen) == ["D03", "D04", "D05", "D07"]
    assert [each["running"] for each in screen.shown().values()] == [
        *accumulate([4000 + 100 + 99 + 98 + 97, 96, 5000, 93])]


@pytest.mark.parametrize("desk", [DESKS], indirect=True, ids=["30 desks"])
def test_a_scroll_leaves_the_rows_where_the_viewer_saw_them(desk):
    """D02 is the largest since they were read. The rows that come next are the same in both orders."""
    screen = Grid(desk, desk.user(), state([SUM], rowFields=["desk"], sorting=LARGEST_FIRST), 0, 3)
    desk.commit([{"id": 2, "pnl": 5000}], "update")
    assert settle(screen) == 0
    screen.scroll(0, 7)
    assert screen.frame["rowsCurrent"] and settle(screen) == 0
    assert names(screen) == [f"D{i:02}" for i in range(8)]
    assert screen.wrong(locked=["nothing"]) == []


def test_a_new_pivot_column_is_read(desk):
    """The rows stay where they are. Only the table can say where the column goes."""
    screen = Grid(desk, desk.user(), state([SUM], ("quarter",), rowFields=["desk"]), 0, 7)
    settle(screen)
    desk.commit([{"id": 1, "quarter": "Q9"}], "update")
    screen.look()
    assert settle(screen) == 0
    assert any("Q9_pnl_sum" in each for each in screen.rows.values())
    desk.commit([{"id": 1, "pnl": 3}], "update")
    assert settle(screen) == 0


def test_a_group_out_of_sight_leaves_the_rows_alone(desk):
    screen = Grid(desk, desk.user(), state([SUM], expanded={}), 0, 3)
    desk.commit([row(100, "Zinc", book="new")], "insert")
    assert settle(screen) == 0, "its parent is closed"
    desk.commit([row(101, "alpha2")], "insert")
    assert settle(screen) == 1, "there is one row more"
    assert screen.wrong() == []


def test_a_screen_that_the_server_has_no_figures_for_reads_after_each_change(desk, monkeypatch):
    monkeypatch.setattr(view_module, "_BYTES_PER_CELL", 16 * 1024 * 1024)
    screen = Grid(desk, desk.user(), state([SUM, MEDIAN]), 0, 7)
    assert screen.frame["mode"] == "visible_reload"
    assert settle(screen) == 1, "nobody knows whether what it had is as new as the view"
    for change, how in ([{"id": 1, "pnl": 700}], "update"), ([row(100)], "insert"):
        desk.commit(change, how)
        until(lambda: not screen.look()["rowsCurrent"] or not screen.wrong())
        settle(screen)
        assert screen.wrong() == []
        assert settle(screen) == 0


@pytest.mark.parametrize("held", [True, False], ids=["", "figures from the table"])
@pytest.mark.parametrize("mode", ["in_place", "live_sort"])
def test_what_was_cached_before_the_view_opened_does_not_stay(desk, mode, monkeypatch, held):
    """Somebody wrote to the table with other SQL and told nobody, so what is cached is from before."""
    if not held:
        monkeypatch.setattr(view_module, "_BYTES_PER_CELL", 16 * 1024 * 1024)
    shown, epoch = state([SUM], rowFields=["desk"]), desk.adapter.controller.core_epoch
    desk.table(desk.user(), shown)
    other_sql(desk, "INSERT INTO trades SELECT * REPLACE (500 AS id, 'Aaa' AS desk) FROM trades WHERE id = 10")
    assert "Aaa" not in desk.table(desk.user(), shown)
    before, screen = epoch(), Grid(desk, desk.user(), shown, 0, 7, mode)
    assert "Aaa" not in names(screen)
    assert not screen.frame["rowsCurrent"] and epoch() > before
    assert settle(screen) == 1
    assert names(screen)[0] == "Aaa"
    assert screen.wrong() == []


@pytest.mark.parametrize("desk", [DESKS], indirect=True, ids=["30 desks"])
@pytest.mark.parametrize("mode", ["in_place", "live_sort"])
def test_what_is_cached_stays_if_the_view_has_the_same_rows(desk, mode):
    """Others look at the table too. What they have is not computed again because somebody opens a live view."""
    shown = state([SUM], rowFields=["desk"], sorting=LARGEST_FIRST)
    epoch, screen = desk.adapter.controller.core_epoch(), Grid(desk, desk.user(), shown, 0, 3, mode)
    screen.scroll(4, 11)
    assert settle(screen) == 0
    assert desk.adapter.controller.core_epoch() == epoch


@pytest.mark.parametrize("desk", [DESKS], indirect=True, ids=["30 desks"])
@pytest.mark.parametrize("mode", ["in_place", "live_sort"])
@pytest.mark.parametrize("start", [0, 4], ids=["", "to other rows"])
def test_an_older_answer_that_is_cached_does_not_stay_after_a_scroll(desk, start, mode, monkeypatch):
    """The rows that were on the screen first are the same in it."""
    shown = state([SUM], rowFields=["desk"], sorting=LARGEST_FIRST)
    older = desk.answer(desk.user(), shown, 4, 7)
    other_sql(desk, "UPDATE trades SET pnl = 95.5 WHERE id = 25")
    desk.live.source_adapter.found_changed("trades")
    screen = Grid(desk, desk.user(), shown, 0, 3, mode)
    assert screen.frame["rowsCurrent"]
    with monkeypatch.context() as patched:
        patched.setattr(desk, "answer", lambda *args: older)
        screen.scroll(start, 7)
    assert names(screen)[-4:] == ["D04", "D05", "D06", "D07"]
    assert not screen.frame["rowsCurrent"]
    assert settle(screen) == 1
    assert names(screen)[-4:] == ["D04", "D25", "D05", "D06"]
    assert screen.wrong() == []


@pytest.mark.parametrize("desk", [DESKS], indirect=True, ids=["30 desks"])
def test_a_row_can_be_in_two_answers(desk):
    """D05 went up between them."""
    screen = Grid(desk, desk.user(), state([SUM], rowFields=["desk"], sorting=LARGEST_FIRST), 4, 7)
    desk.commit([{"id": 5, "pnl": 5000}], "update")
    screen.scroll(0, 7)
    assert names(screen).count("D05") == 1 and len(screen.rows) == 7
    assert [each["_path"] for each in screen.frame["rows"]].count("D05") == 1
    assert not screen.frame["rowsCurrent"]
    assert settle(screen) == 1
    assert screen.wrong() == []


@pytest.mark.parametrize("mode", ["refresh", "auto"])
def test_rows_that_the_view_does_not_know_make_it_look_sooner(desk, mode):
    """While nothing changes a table is asked less and less often, up to its largest age."""
    desk.adapter.configure_live("trades", mode=mode, refresh_interval=0.2, max_staleness=600)
    screen = Grid(desk, desk.user(), state([SUM], rowFields=["desk"]), 0, 3)
    desk.commit([{"id": 1, "pnl": 3}], "update")
    settle(screen)
    until(lambda: not screen.query._check._snapshots)  # it is measured
    screen.query._whole.interval = screen.query._check._pace.interval = 500.0
    screen.query._scheduler.wake()
    other_sql(desk, "INSERT INTO trades SELECT * REPLACE (500 AS id, 'new' AS desk) FROM trades WHERE id = 10")
    desk.live.source_adapter.found_changed("trades")  # the table reads it, but the live view was not told
    screen.look()
    assert "new" not in [key for key in screen.live]
    screen.scroll(4, 11)
    assert "new" in names(screen)
    until(lambda: any(each.get("_path") == "new" for each in (screen.look() and screen.live.values())))
    assert screen.wrong() == []


@pytest.mark.parametrize("view", [
    {"viewMode": "tree", "treeConfig": {
        "sourceType": "path", "pathField": "desk", "labelField": "desk", "valueFields": ["pnl"]}},
    {"viewMode": "report", "reportDef": {"root": {"field": "book", "childrenByValue": {"2Y": {"field": "desk"}}}}},
    {"viewMode": "report", "reportDef": {"levels": [{"field": "desk", "topN": 2}]}},
], ids=["tree", "report with branches", "report with the first of each group"])
def test_only_the_table_knows_the_rows_of_a_tree_or_a_report(desk, view):
    """They are not just the groups of the row fields. The screen reads them again after each change."""
    user, shown = desk.user(), state([SUM], rowFields=["desk"], **view)
    scope = desk.authorizer.authorize(principal=user, table="trades", operation="read")
    told = {"startRow": 0, "endRow": 9, "rowKeys": []}

    def send(action, **more):
        return desk.command(user, shown, action, {**told, **more}, scope)

    frame = send("subscribe")
    assert (frame["mode"], frame["rows"], frame["rowsCurrent"]) == ("visible_reload", [], False)
    told["subscriptionId"] = frame["subscriptionId"]
    assert "does not hold the rows of" in str(send("explain"))
    for amount in 700, 800:
        assert send("modify_viewport", rowsRevision=frame["changedRevision"])["rowsCurrent"]
        before = desk.answer(user, shown)["data"]
        desk.commit([{"id": 9, "pnl": amount}], "update")
        until(lambda: send("poll")["rowsCurrent"] is False)
        frame = send("poll")
        assert desk.answer(user, shown)["data"] != before
    with pytest.raises(NotHeld):
        send("freeze")


def test_a_report_that_defines_nothing_shows_the_groups(desk):
    screen = Grid(desk, desk.user(), state([SUM], viewMode="report", reportDef={"levels": []}), 0, 7)
    assert screen.frame["mode"] == "exact_incremental"
    desk.commit([{"id": 1, "pnl": 700}], "update")
    assert settle(screen) == 0
    assert screen.wrong() == []


def test_a_screen_that_is_held_is_told_about_its_rows_when_it_goes_on(desk):
    """Paused it keeps its figures. Frozen it has those of the copy, also for the rows that it shows then."""
    user, shown = desk.user(), state([SUM], rowFields=["desk"])
    screen = Grid(desk, user, shown, 0, 3, "live_sort")
    before = {each["_path"]: each["pnl_sum"] for each in screen.rows_of_the_table(0, 100).values()}
    screen._heed(screen.send("freeze", {"subscriptionId": screen.id}))
    desk.commit([{"id": 1, "pnl": 900}, {"id": 10, "pnl": 900}], "update")
    desk.commit([row(100, "Aaa", pnl=900)], "insert")
    assert "rowsCurrent" not in screen.look()
    assert {each["_path"]: each["pnl_sum"] for each in screen.live.values()} == {
        name: before[name] for name in (*names(screen), "__grand_total__")}
    screen.blocks = {}
    screen.scroll(0, 7)
    assert "Aaa" in names(screen) and "rowsCurrent" not in screen.frame
    assert {each["_path"]: each["pnl_sum"] for each in screen.live.values()} == before, "the copy has no new row"
    screen._heed(screen.send("unfreeze", {"subscriptionId": screen.id}))
    assert settle(screen) <= 1
    assert screen.wrong() == []
    screen._heed(screen.send("pause", {"subscriptionId": screen.id}))
    desk.commit([{"id": 100}], "delete")
    assert "rowsCurrent" not in screen.look() and "Aaa" in names(screen)
    screen._heed(screen.send("resume", {"subscriptionId": screen.id}))
    assert settle(screen) <= 1
    assert "Aaa" not in names(screen)
    assert screen.wrong() == []


@pytest.mark.parametrize("told", [
    {"rowKeys": "Bonds"}, {"rowKeys": [1]}, {"rowKeys": ["a"] * 2001}, {"rowKeys": [], "rowCount": -1},
    {"rowKeys": [], "rowCount": "7"}, {"rowKeys": [], "rowsRevision": 1.5}, {"rowKeys": [], "rowsRevision": True},
])
def test_what_a_screen_tells_is_checked(desk, told):
    with pytest.raises(ValueError, match="row"):
        desk.command(desk.user(), state([SUM]), "subscribe", {"startRow": 0, "endRow": 9, **told}, None)


def test_a_comparison_has_the_rows_on_the_screen(desk):
    user, shown = desk.user(), state([SUM], rowFields=["desk"])
    screen = Grid(desk, user, shown, 0, 7)
    captured = screen.send("capture_baseline", {"label": "before"})["snapshot"]["snapshotId"]
    desk.commit([{"id": 10}], "delete")  # Zinc
    desk.commit([{"id": 1, "pnl": 700}, {"id": 5, "desk": "Added"}], "update")
    screen.window.update(baselineId=captured, changedOnly=True)
    screen.read()
    assert settle(screen) == 0
    assert screen.wrong() == []
    statuses = {each["_path"]: each["_diffStatus"] for each in screen.live.values()}
    assert statuses == {"Bonds": "modified", "Equities": "modified", "Metals": "unchanged", "alpha": "unchanged",
                        "Added": "added", "": "unchanged", "__grand_total__": "modified"}


def test_a_view_that_can_never_have_the_order_of_the_table_is_not_read_for_ever(desk):
    """Live does not sort by a formula over the columns of the table."""
    over_columns = formula("[pnl_sum] * -1", "opposite", formulaScope="columns")
    shown = state([SUM, over_columns], rowFields=["desk"], sorting=[{"id": "opposite", "desc": False}])
    screen = Grid(desk, desk.user(), shown, 0, 7, "live_sort")
    settle(screen)
    for step in range(3):
        desk.commit([{"id": 1, "pnl": 700 + step}], "update")
        assert settle(screen) <= 1
        assert screen.wrong() == []
