"""The rows of a live view are in the order of the table beside it, however its database compares texts."""

from __future__ import annotations

from contextlib import contextmanager
import os
import random
import sqlite3
import threading
import time
from types import SimpleNamespace
import uuid

import ibis
import pyarrow as pa
import pytest

from pivot_engine import create_tanstack_adapter
from pivot_engine.core import postgres
from pivot_engine.live import ExactLiveUnavailable, collation
from pivot_engine.live.collation import LearnedOrder
from pivot_engine.streaming.subscription_broker import ViewportWindow
from pivot_engine.types.pivot_spec import Measure, PivotSpec

from .live_support import Browser, Published, settled, until
from .test_live_recomputed_measures import Desk, state, value

ICU = "TEMPLATE template0 LOCALE_PROVIDER icu ICU_LOCALE 'en-US'"
C = "TEMPLATE template0 LC_COLLATE 'C' LC_CTYPE 'C'"
WINDOWS = f"{C} ENCODING 'WIN1252'"  # it goes by the bytes of this encoding: the euro sign is before every accent
TEXTS = ["apple", "Apple", "APPLE", "banana", "Banana", "\u00e9lan", "elan", "\u00c9lan", "eland", "zoo", "Zebra",
         "a b", "ab", "a-b", " a", "a ", "", None, "_x", "10", "9", "\u00c4rger", "Argon", "\U0001f600", "\uffee",
         "\u00df", "ss", "co-op", "coop", "\u20ac"]
BOOKS = ["core", "Core", "\u00c9quit\u00e9", "equity", None]
FIGURES = [value("sum"), value("count"), value("sum", windowFn="cumulative", alias="running")]


class Source:
    """A table ``trades`` with texts in ``desk`` and ``book``, and another program that writes it."""

    def __init__(self, kind: str, folder) -> None:
        self.kind, self.rows, self.next, self.published, self.mark, self.texts = kind, {}, 1, None, "?", TEXTS
        database, _, rest = kind.partition(" ")
        options, column, settings = "", "TEXT", {"mode": "refresh"}
        if database == "postgres":
            options, column, settings = {
                "exact": (ICU, "text", {}), "exact, few texts kept": (ICU, "text", {}),
                "refreshed": (ICU, "text", settings), "column": (C, 'text COLLATE "en-US-x-icu"', {}),
                "code points": (C, "text", {}), "char": (ICU, "char(8)", {}), "encoded": (WINDOWS, "text", {}),
                "nondeterministic": (C, "text COLLATE same", {}), "citext": (C, "citext", {})}[rest]
            self.published = Published(options)
            self.sql, self.mark = self.published.sql, "%s"
            self.sql.execute(
                "CREATE COLLATION same (provider = icu, locale = 'und-u-ks-level2', deterministic = false)")
            if rest == "citext":
                self.sql.execute("CREATE EXTENSION citext")
            if rest == "encoded":
                self.texts = [text for text in TEXTS if b"?" not in (text or "").encode("cp1252", "replace")]
            self.adapter = self.published.adapter()
        elif database == "sqlite":
            self.sql = sqlite3.connect(folder / "trades.db", isolation_level=None)
            column = f"TEXT {rest}"
            self.adapter = create_tanstack_adapter(f"sqlite:///{folder / 'trades.db'}")
        else:
            self.adapter = create_tanstack_adapter(f":memory:{uuid.uuid4().hex}")
            self.sql = self.adapter.controller.con.con
            if rest == "by default":
                self.sql.execute("SET default_collation = 'NOCASE'")
            elif rest:
                column = f"VARCHAR {rest}"
        self.reloads = rest in {"nondeterministic", "citext"} or database != "postgres" and bool(rest)
        self.exact = settings == {} and rest != "char" and not self.reloads
        other = "text" if rest == "column" else column
        self.sql.execute(f"CREATE TABLE trades (id integer, desk {column}, book {other}, pnl integer)")
        if self.published:
            self.sql.execute("ALTER TABLE trades REPLICA IDENTITY FULL")
            self.sql.execute("CREATE PUBLICATION pivot_live FOR TABLE trades")
        for _ in range(30):
            self.write("insert", self.new_row(random.Random(self.next)))
        self.adapter.configure_live("trades", **{"refresh_interval": 0.2, "max_staleness": 5, **settings})

    def new_row(self, pick) -> dict:
        self.next += 1
        return {"id": self.next, "desk": pick.choice(self.texts), "book": pick.choice(BOOKS),
                "pnl": pick.randint(1, 10**6)}

    def write(self, mode: str, row: dict) -> None:
        if mode == "insert":
            self.rows[row["id"]] = row
            self.sql.execute(f"INSERT INTO trades VALUES ({', '.join([self.mark] * 4)})", list(row.values()))
        elif mode == "delete":
            del self.rows[row["id"]]
            self.sql.execute(f"DELETE FROM trades WHERE id = {self.mark}", [row["id"]])
        else:
            self.rows[row["id"]] = {**self.rows[row["id"]], **row}
            names = [name for name in row if name != "id"]
            self.sql.execute(f"UPDATE trades SET {', '.join(f'{name} = {self.mark}' for name in names)} "
                             f"WHERE id = {self.mark}", [*(row[name] for name in names), row["id"]])

    def change(self, pick) -> None:
        """One row is other now, and so is the sum of all."""
        mode = pick.choice(["insert", "insert", "update", "move", "delete"])
        row = self.new_row(pick)
        if mode != "insert":
            row["id"] = pick.choice(sorted(self.rows))
        if mode == "update":
            del row["desk"], row["book"]
        self.write("update" if mode == "move" else mode, row)
        self.adapter.notify_changed("trades")

    @property
    def total(self) -> int:
        return sum(row["pnl"] for row in self.rows.values())

    def close(self) -> None:
        if self.published:
            self.published.close()
        else:
            self.adapter.controller.close()
            self.sql.close()


@pytest.fixture
def source(request, tmp_path):
    made = Source(request.param, tmp_path)
    yield made
    made.close()


TEXT = [{"id": "desk", "desc": False}]
TEXT_DOWN = [{"id": "desk", "desc": True}, {"id": "book", "desc": True}]
VALUE = [{"id": "pnl_count", "desc": True}]  # many rows have the same one
LEAST = [{"id": "desk", "desc": False, "sortKeyField": "book"}]
# Where a screen starts, the levels that it shows, how they are sorted, and whether a row stays where it was seen.
SCREENS = [
    (0, ["desk"], TEXT, "in_place"), (3, ["desk", "book"], TEXT_DOWN, "live_sort"),
    (8, ["desk", "book"], [], "in_place"), (2, ["desk"], VALUE, "live_sort"),
    (5, ["desk"], LEAST, "live_sort"), (1, ["desk"], VALUE, "in_place"),
]
KINDS = ["postgres exact", "postgres exact, few texts kept", "postgres refreshed", "postgres column",
         "postgres code points", "postgres char", "postgres encoded", "postgres nondeterministic", "postgres citext",
         "duckdb", "duckdb by default", "duckdb COLLATE NOCASE", "duckdb COLLATE de", "sqlite",
         "sqlite COLLATE NOCASE", "sqlite COLLATE RTRIM"]


def is_told(source, screen: Browser) -> bool:
    """Whether the screen has the frame with the sum of now, or the rows of now if it reads every figure itself."""
    if source.reloads:
        return not screen.wrong()
    return screen.live["[]"]["pnl_sum"] == source.total and not screen.syncing


@pytest.mark.parametrize("seed", os.environ.get("PIVOT_LIVE_SEEDS", "1").split())
@pytest.mark.parametrize("source", KINDS, indirect=True)
def test_a_small_window_shows_what_the_table_says(source, seed, monkeypatch):
    monkeypatch.setattr(collation, "_AT_ONCE", 6)  # so that a new text goes to its place in two steps
    if "few" in source.kind:
        monkeypatch.setattr(collation, "_MOST_TEXTS", 12)
    pick, desk = random.Random(f"{source.kind} {seed}"), Desk([], {"mode": "global"}, source.adapter)
    screens = [Browser(desk, desk.user("a"), state(FIGURES, rowFields=fields, sorting=sorting), start, start + 4, mode)
               for start, fields, sorting, mode in SCREENS]
    for _ in range(12):
        source.change(pick)
        if pick.random() < 0.5:
            start = pick.randint(0, 20)
            pick.choice(screens).scroll(start, start + pick.randint(2, 6))
        for screen in screens:
            deadline = time.monotonic() + 20
            while not is_told(source, screen):
                assert time.monotonic() < deadline, (screen.frame, source.total, screen.wrong()[:3])
                screen.look()
            stays = screen.window["sortMode"] == "in_place" and screen.state["sorting"] == VALUE
            assert screen.wrong(locked=["running"] if stays else ()) == [], (screen.state["sorting"], screen.window)
    for screen in screens:
        exact = source.exact and screen.state["sorting"] != LEAST  # SQL finds the least text
        assert screen.frame["mode"] == (
            "visible_reload" if source.reloads else "exact_incremental" if exact else "consistent_refresh")


@pytest.mark.parametrize("source", ["postgres code points"], indirect=True)
def test_every_level_has_the_order_of_its_own_column(source):
    source.sql.execute('ALTER TABLE trades ALTER COLUMN book TYPE text COLLATE "en-US-x-icu"')
    desk = Desk([], {"mode": "global"}, source.adapter)
    screen = Browser(desk, desk.user("a"), state(FIGURES, rowFields=["desk", "book"]), 0, 200, "live_sort")
    for book in [*BOOKS, "equities", "Equities"]:
        source.write("insert", {**source.new_row(random), "desk": "apple", "book": book})
    until(lambda: is_told(source, screen) or screen.look() is None)
    assert screen.wrong() == []


@pytest.mark.parametrize("source", ["postgres exact", "duckdb by default", "sqlite COLLATE NOCASE"], indirect=True)
def test_custom_categories_are_in_the_order_of_the_table(source):
    """They are texts too, which the collation of no column is about."""
    labels = ["small", "Small", "_small", "SMALL", "tiny"]
    rules = [{"label": label, "condition": {"op": "AND", "clauses": [
        {"field": "id", "operator": "lt", "value": 6 * (place + 1)}]}} for place, label in enumerate(labels)]
    category = {
        "id": "size", "field": "__custom_category__size", "name": "Size", "fallbackLabel": "other", "rules": rules}
    desk = Desk([], {"mode": "global"}, source.adapter)
    shown = state(FIGURES, rowFields=[category["field"]], customDimensions=[category])
    screen = Browser(desk, desk.user("a"), shown, 1, 3, "live_sort")
    for row in list(source.rows.values())[::7]:
        source.write("update", {"id": row["id"], "pnl": 7})
        source.adapter.notify_changed("trades")
        until(lambda: is_told(source, screen) or screen.look() is None)
        assert screen.wrong() == []


@pytest.mark.parametrize("source", ["postgres exact", "postgres refreshed", "postgres code points"], indirect=True)
def test_a_text_that_only_sql_finds_sorts_the_rows_as_the_database_does(source):
    least = Measure("book", "min", "least", filter_condition={"field": "pnl", "op": ">", "value": 500_000})
    spec = PivotSpec("trades", rows=["desk"], measures=[Measure("pnl", "sum", "total"), least],
                     sort=[{"field": "least", "order": "desc"}])
    pick, broker = random.Random(3), source.adapter.get_streaming_stack()["broker"]
    viewer, _ = broker.subscribe(spec=spec, viewport=ViewportWindow(0, 100, sort_mode="live_sort"))
    for _ in range(10):
        source.change(pick)
        until(lambda: broker.poll_updates(viewer.subscription_id, ack_seq=viewer.event_seq)
              and viewer.last_emitted_grand_total["total"] == source.total and settled(viewer.live_query))
        broker.poll_updates(viewer.subscription_id, ack_seq=viewer.event_seq)
        assert [(row["desk"], row["least"]) for row in viewer.last_emitted_rows] == source.sql.execute(
            "SELECT desk, min(book) FILTER (WHERE pnl > 500000) AS least FROM trades GROUP BY desk "
            "ORDER BY least DESC NULLS LAST, desk").fetchall()
    assert viewer.live_query.decision.mode == ("exact_incremental" if source.exact else "consistent_refresh")


@pytest.mark.parametrize("source", ["postgres exact", "postgres refreshed", "postgres column"], indirect=True)
def test_a_comparison_has_the_order_of_the_table(source):
    desk, shown = Desk([], {"mode": "global"}, source.adapter), state(FIGURES[:1], rowFields=["desk"], sorting=TEXT)
    screen = Browser(desk, desk.user("a"), shown, 0, 200, "live_sort")
    source.sql.execute("CREATE TABLE before AS SELECT * FROM trades")
    baseline = source.adapter.capture_baseline("trades", external_table="before").snapshot_id
    gone = sorted({row["desk"] for row in source.rows.values() if row["desk"] is not None})[::3]
    for row in list(source.rows.values()):
        if row["desk"] in gone:
            source.write("delete", row)
    for text in "Emma", "\u00c9mile", "apples", "Apples":
        source.write("insert", {**source.new_row(random), "desk": text})
    source.adapter.notify_changed("trades")
    until(lambda: is_told(source, screen) or screen.look() is None)

    for how in "ASC", "DESC":
        shown["sorting"] = [{"id": "desk", "desc": how == "DESC"}]
        window = {"subscriptionId": screen.id, **screen.window, "baselineId": baseline}
        compared = [row["desk"] for row in screen.send("set_baseline", window)["rows"]]
        assert compared == [desk for desk, in source.sql.execute(
            "SELECT desk FROM (SELECT * FROM trades UNION ALL SELECT * FROM before) AS t GROUP BY desk "
            f"ORDER BY desk {how} NULLS LAST").fetchall()]
        assert set(gone) <= set(compared)


@pytest.mark.parametrize("source", KINDS, indirect=True)
def test_an_explanation_tells_how_a_view_with_texts_is_kept(source):
    adapter, total = source.adapter, [Measure("pnl", "sum", "total")]
    broker = adapter.get_streaming_stack()["broker"]
    for axes in {"rows": ["id"], "columns": ["book"]}, {"rows": ["desk"]}:
        spec = PivotSpec("trades", measures=total, **axes)
        told = adapter.explain_live("trades", spec)
        viewer, _ = broker.subscribe(spec=spec, viewport=ViewportWindow())
        until(lambda: broker.poll_updates(viewer.subscription_id)["mode"] == told["mode"])
        assert (told["mode"] == "visible_reload") == source.reloads
        assert ("collated_text" in [reason["code"] for reason in told["reasons"]]) == source.reloads
        broker.unsubscribe(viewer.subscription_id)
    adapter.configure_live("trades", mode="exact")
    if source.reloads:
        told = adapter.explain_live("trades", spec)
        assert told["mode"] == "unavailable" and "collated_text" in [reason["code"] for reason in told["reasons"]]
        with pytest.raises(ExactLiveUnavailable):
            broker.subscribe(spec=spec, viewport=ViewportWindow())
    if source.published:
        assert postgres.why_alone(adapter.controller.con) is None  # live reads still go beside the application


@pytest.mark.parametrize(("source", "mode"), [
    ("postgres exact", "visible_reload"), ("postgres code points", "exact_incremental")], indirect=["source"])
def test_a_server_that_does_not_know_the_question_is_asked_in_another_way(source, mode, monkeypatch):
    """An older one, or another database that speaks the language of PostgreSQL."""
    broker = source.adapter.get_streaming_stack()["broker"]
    spec = PivotSpec("trades", rows=["desk"], columns=["book"], measures=[Measure("pnl", "sum", "total")])
    with monkeypatch.context() as patched:
        patched.setattr(collation, "_COLLATIONS", "SELECT 1 / 0")
        with pytest.raises(Exception, match="division by zero|unavailable"):  # it knows it, only not now
            broker.subscribe(spec=spec, viewport=ViewportWindow())
    monkeypatch.setattr(collation, "_COLLATIONS", collation._COLLATIONS.replace("collisdeterministic", "unheard_of"))
    viewer, _ = broker.subscribe(spec=spec, viewport=ViewportWindow())
    until(lambda: broker.poll_updates(viewer.subscription_id)["mode"] == mode)


@pytest.mark.parametrize("source", ["postgres exact"], indirect=True)
def test_texts_that_no_view_has_any_more_are_forgotten(source, monkeypatch):
    monkeypatch.setattr(collation, "_MOST_TEXTS", 40)
    desk = Desk([], {"mode": "global"}, source.adapter)
    screen = Browser(desk, desk.user("a"), state(FIGURES, rowFields=["desk"], sorting=TEXT), 0, 100)
    for index in range(40):
        source.write("insert", {"id": 1000 + index, "desk": f"new {index}", "book": None, "pnl": 1 + index})
        if index:
            source.write("delete", {"id": 999 + index})
        until(lambda: is_told(source, screen) or screen.look() is None)
        assert screen.wrong() == []
    query = desk.live.broker.get_subscription(screen.id).live_query
    assert len(query.state.orders["desk"].places) <= 42


@pytest.mark.parametrize("source", ["postgres exact"], indirect=True)
def test_a_new_text_is_shown_once_its_place_is_known(source, monkeypatch):
    """Until then the screen keeps one state of the table, and does not say that it is the one of now."""
    source.adapter.configure_live("trades")
    desk = Desk([], {"mode": "global"}, source.adapter)
    screen = Browser(desk, desk.user("a"), state(FIGURES, rowFields=["desk"], sorting=TEXT), 0, 9)
    until(lambda: screen.look()["freshness"]["state"] == "live")
    before, log = screen.shown(), desk.live.source_adapter.log_of("trades")
    told = log.changes_made

    @contextmanager
    def nothing_free(backend, patience=0.0):
        yield None

    with monkeypatch.context() as patched:
        patched.setattr(postgres, "beside", nothing_free)
        source.write("insert", {"id": 1000, "desk": "\u00c9mile", "book": None, "pnl": 5})
        source.write("update", {"id": 2, "pnl": 6})
        until(lambda: log.changes_made == told + 2)
        until(lambda: screen.look()["freshness"]["state"] != "live")
        assert screen.shown() == before
    until(lambda: is_told(source, screen) and screen.frame["freshness"]["state"] == "live" or screen.look() is None)
    assert screen.wrong() == []


# ------------------------------------------------------------------- the places of texts


def _as_in_a_dictionary(text: str) -> tuple:
    return text.casefold(), text.swapcase(), text


def _database(questions: list, seconds: float = 0.0):
    """One that puts small letters before capitals, and capitals before the next letter."""
    def ask(sql, parameters):
        time.sleep(seconds)
        questions.append(len(parameters[0]))
        return sorted(parameters[0], key=_as_in_a_dictionary),

    return ask


@pytest.mark.parametrize("at_once", [1, 6, 500])
def test_new_texts_go_among_the_known_ones(monkeypatch, at_once):
    monkeypatch.setattr(collation, "_AT_ONCE", at_once)
    pick, order, known, questions = random.Random(at_once), LearnedOrder("any"), set(), []
    for count in 0, 1, 40, 3, 1, 900, 1, 2, 30, 1:
        new = {"".join(pick.choices("aAbBzZ_ \u00e90", k=pick.randint(0, 6))) for _ in range(count)}
        questions.clear()
        order.learn([*new, *pick.sample(sorted(known), min(5, len(known)))], _database(questions))
        if new <= known:
            assert questions == []  # nothing is asked twice
        elif len(known) > at_once:
            step = int(len(known) ** 0.5)
            assert len(questions) == 2 and max(questions) <= len(new) * (step + 1) + len(known) // step + 1
        known |= new
        assert order.places == {text: place for place, text in enumerate(sorted(known, key=_as_in_a_dictionary))}
        assert list(order.places) == sorted(known, key=_as_in_a_dictionary)


def test_views_that_learn_at_the_same_time_know_all_their_texts():
    order, wrong = LearnedOrder("any"), []

    def learn(letter: str) -> None:
        for index in range(20):
            texts = [f"{letter}{index}", f"{letter.upper()}{index}", f"shared {index}"]
            order.learn(texts, _database([], 0.001))
            if not order.places.keys() >= set(texts):
                wrong.append(texts)

    threads = [threading.Thread(target=learn, args=(letter,)) for letter in "abcdef"]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert wrong == [] and len(order.places) == 6 * 40 + 20
    assert list(order.places) == sorted(order.places, key=_as_in_a_dictionary)


@pytest.mark.parametrize("dialect", ["bigquery", "clickhouse", "databricks", "mssql", "mysql", "oracle", "postgres",
                                     "snowflake", "sqlite", "trino"])
def test_every_database_can_be_asked_how_it_compares_texts(dialect):
    texts, samples = ibis.table({"text": "string"}, name="trades"), list(collation._SAMPLES)

    def answer(found: list):
        def read(expression):
            asked.append(ibis.to_sql(expression, dialect=dialect))
            if found is None and "UNION" in asked[-1]:
                raise ValueError("the database does not understand it")
            return pa.table({"text": pa.array(found or [], pa.string())})

        asked = []
        return collation._compared(texts, SimpleNamespace(read=read)), asked

    known, (question,) = answer(samples)
    assert known == "" and "DISTINCT" in question
    assert question.index("trades") < question.index("UNION")  # for SQLite the first part has the collation of all
    assert answer(samples[::-1])[0] is answer(samples[1:])[0] is None
    known, asked = answer(None)
    assert known is None and len(asked) == 2 and "UNION" not in asked[1]  # it answers, only not this
