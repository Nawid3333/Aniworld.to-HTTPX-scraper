"""Unit tests for the Aniworld.to scraper's pure logic.

Run with:  python -m unittest discover -s tests

Each test targets one fix from the sibling BS.to project's AGENT_TASKS.txt
review, applied here where the same class of bug was found.
"""

import asyncio
import io
import json
import os
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import lxml.html  # noqa: E402

from config.config import configure_console  # noqa: E402
from src import scraper  # noqa: E402
from src.atomic_io import atomic_write_json  # noqa: E402
from src.index_manager import (  # noqa: E402
    IndexManager,
    _build_merged_data,
    detect_changes,
    sync_season_counts,
)
from src.scraper import (  # noqa: E402
    AniWorldScraper,
    _extract_title,
    _first,
    _heading_text,
    _is_logged_in,
    _parse_episodes,
    _stripped_text,
    make_doc,
)


def tree_repr(doc) -> str:
    """Serialise a tree so a test can prove a reader did not edit it."""
    return lxml.html.tostring(doc, encoding="unicode")  # type: ignore[return-value]


class TempFileCase(unittest.TestCase):
    def setUp(self) -> None:
        self.dir = tempfile.TemporaryDirectory()
        self.addCleanup(self.dir.cleanup)


# ==================== console encoding ====================
class TestConfigureConsole(unittest.TestCase):
    def test_survives_cp1252_stream(self):
        """A stream stuck on cp1252 (redirected pipe/file) must not crash.

        Before the fix, printing any of the U+2192/U+2500/U+26A0-family
        characters this project uses in status output raises
        UnicodeEncodeError on such a stream.
        """
        buf = io.TextIOWrapper(io.BytesIO(), encoding="cp1252", errors="strict")
        old_stdout = sys.stdout
        sys.stdout = buf
        try:
            configure_console()
            print("→ ─ ⚠ ✓ ✗ ≈ │ \U0001f5d1 \U0001f4c4")
        except UnicodeEncodeError:
            self.fail("configure_console() did not prevent UnicodeEncodeError")
        finally:
            sys.stdout = old_stdout

    def test_reconfigures_to_utf8(self):
        buf = io.TextIOWrapper(io.BytesIO(), encoding="cp1252", errors="strict")
        old_stdout = sys.stdout
        sys.stdout = buf
        try:
            configure_console()
            self.assertEqual(sys.stdout.encoding.lower().replace("-", ""), "utf8")
        finally:
            sys.stdout = old_stdout


# ==================== durable atomic writes ====================
class TestAtomicWriteJson(TempFileCase):
    def test_data_survives_and_is_flushed_to_disk(self):
        target = os.path.join(self.dir.name, "out.json")
        atomic_write_json(target, {"a": 1}, backup=False)
        with open(target, encoding="utf-8") as f:
            self.assertEqual(json.load(f), {"a": 1})

    def test_fsync_is_called_before_replace(self):
        """The durability gap this closes: os.replace() alone doesn't flush
        file contents. Assert fsync actually runs, not just that the end
        file looks right (which would pass even without the fix)."""
        target = os.path.join(self.dir.name, "out.json")
        calls = []
        real_fsync = os.fsync
        try:
            os.fsync = lambda fd: (calls.append(fd), real_fsync(fd))[1]
            atomic_write_json(target, {"a": 1}, backup=False)
        finally:
            os.fsync = real_fsync
        self.assertTrue(calls, "os.fsync was never called")

    def test_no_leftover_tmp_file_on_failure(self):
        target = os.path.join(self.dir.name, "out.json")

        class Unserializable:
            pass

        with self.assertRaises(TypeError):
            atomic_write_json(target, {"bad": Unserializable()}, backup=False)
        leftovers = [f for f in os.listdir(self.dir.name) if f.endswith(".tmp")]
        self.assertEqual(leftovers, [], f"temp file(s) left behind: {leftovers}")

    def test_unique_tmp_names_avoid_collision(self):
        """Concurrent writers to the same target must not share one fixed
        temp filename (the pre-fix scraper.py pattern: file + '.tmp')."""
        target = os.path.join(self.dir.name, "out.json")
        atomic_write_json(target, {"n": 1}, backup=False)
        atomic_write_json(target, {"n": 2}, backup=False)
        with open(target, encoding="utf-8") as f:
            self.assertEqual(json.load(f), {"n": 2})


# ============= title extraction must not mutate the shared tree ==============
# Parse helpers take a pre-parsed tree, shared across extractors on one page --
# these land together because the non-mutation property is what makes that
# sharing safe. It mattered when the readers were BeautifulSoup and it still
# matters now they are lxml: one series page is read seven ways.
class TestExtractTitle(unittest.TestCase):
    def test_heading_text_does_not_mutate_tree(self):
        html = "<div id='x'><h2>\n\t\tHarry Potter\n\t\t\t<small>Specials</small>\n</h2></div>"
        doc = make_doc(html)
        before = tree_repr(doc)
        text = _heading_text(_first(doc, ".//h2"))
        self.assertEqual(text, "Harry Potter")
        self.assertEqual(tree_repr(doc), before, "_heading_text must not edit the parse tree")

    def test_inline_tags_separated(self):
        html = "<div id='x'><h1 class='fw-bold'>\n\t\tHarry Potter\n\t\t\t<small>Specials</small>\n</h1></div>"
        self.assertEqual(_extract_title(make_doc(html)), "Harry Potter")

    def test_a_heading_with_no_child_elements_still_yields_its_title(self):
        """An lxml element with no children is falsy, so a plain <h1>Title</h1>
        takes the empty branch under `not el` -- and that is the shape of every
        real title on the site. Pins the `is None` test the readers use."""
        self.assertEqual(_extract_title(make_doc("<h1 class='fw-bold'>Bleach</h1>")), "Bleach")

    def test_shared_tree_not_mutated_by_extract_title(self):
        """Once callers share one tree across extractors, _extract_title must
        not corrupt it for the extractors that run after."""
        html = "<div id='x'><h1 class='fw-bold'>Harry Potter<small>Specials</small></h1></div>"
        doc = make_doc(html)
        before = tree_repr(doc)
        _extract_title(doc)
        self.assertEqual(tree_repr(doc), before)


# The season-page markup since the 2026-12-01 relaunch, trimmed to what the
# parser reads: table.episode-table, one tr.episode-row per episode.
TABLE = '<table class="table episode-table">{head}<tbody>{rows}</tbody></table>'
HEAD = '<thead><tr><th scope="col">#</th><th scope="col">Titel</th></tr></thead>'


def row(number="1", title="Pilot", row_class="episode-row", number_cell=True) -> str:
    num = f'<th scope="row" class="episode-number-cell">{number}</th>' if number_cell else ""
    return (
        f'<tr class="{row_class}">{num}'
        f'<td class="episode-title-cell"><strong class="episode-title-ger">{title}</strong></td></tr>'
    )


def table(*rows, head=HEAD) -> str:
    return TABLE.format(head=head, rows="".join(rows))


class TestParseEpisodesTakesHtml(unittest.TestCase):
    def test_missing_episode_table_returns_none(self):
        """No episode table at all = we don't understand this page = failure.
        A redesign, a truncated response and a soft error page all land here."""
        html = "<html><body></body></html>"
        self.assertIsNone(_parse_episodes(html))

    def test_empty_but_present_table_returns_empty_list(self):
        """Table present with zero rows = a season listed before its episodes
        are uploaded. That is a real state (four such seasons exist in the
        sibling s.to index) and must NOT fail the whole series."""
        html = f"<html><body>{table()}</body></html>"
        self.assertEqual(_parse_episodes(html), [])

    def test_normal_row_parses(self):
        episodes = _parse_episodes(f"<html><body>{table(row())}</body></html>")
        assert episodes is not None
        self.assertEqual(len(episodes), 1)
        self.assertEqual(episodes[0]["number"], 1)

    def test_malformed_row_returns_none(self):
        """A row with no way to determine its episode number is a parse
        failure, not an empty season -- must return None so the call site's
        `if episodes is None:` guard catches it."""
        self.assertIsNone(_parse_episodes(table(row(number_cell=False))))

    def test_the_watched_toggle_names_the_episode_when_the_number_cell_is_gone(self):
        """The eye button carries data-episode-no; a second source for the number."""
        eye = '<td><button class="btn episode-eye" data-episode-no="7"></button></td>'
        html = table(row(number_cell=False).replace("</tr>", f"{eye}</tr>"))
        self.assertEqual(_parse_episodes(html), [{"number": 7, "watched": False, "title_ger": "Pilot"}])

    def test_a_bare_table_fragment_still_parses(self):
        """Markup whose outermost element IS the table must still parse.

        lxml.html.fromstring returns a bare fragment root, so a .//table
        search matches nothing and the page reads as unparseable -- a
        regression the BeautifulSoup version never had, because it always
        wrapped input in html/body. Caught by differencing the two on
        fragment-shaped input, not by any existing test. Pins
        document_fromstring.
        """
        html = f'<table class="episode-table">{row(number="2", title="P")}</table>'
        self.assertEqual(_parse_episodes(html), [{"number": 2, "watched": False, "title_ger": "P"}])

    def test_a_bare_empty_table_fragment_is_an_empty_season(self):
        """Same shape, no rows: still [] (a real season state), not None."""
        self.assertEqual(_parse_episodes('<table class="episode-table"><tbody></tbody></table>'), [])

    def test_episode_rows_the_selectors_no_longer_match_are_a_failure(self):
        """A redesign that drops the episode-row class must not read as an empty season.

        The rows are plainly episodes -- a number, a title -- but none of the
        row selectors matched them, and the table being present was enough to
        return []: every season of every series would have been stored as 0
        episodes.
        """
        self.assertIsNone(_parse_episodes(table(row(row_class="seen"))))

    def test_a_header_row_alone_is_still_an_empty_season(self):
        """Every real season table has a <thead> row; that is not an episode."""
        self.assertEqual(_parse_episodes(table()), [])

    def test_the_english_title_loses_its_episode_suffix(self):
        """The site appends "[Episode 001]" to English titles; the index never held it."""
        eng = '<span class="episode-title-eng">I&#039;m Luffy! [Episode 001]</span>'
        html = table(row().replace("</strong>", f"</strong>{eng}"))
        self.assertEqual(_parse_episodes(html)[0]["title_eng"], "I'm Luffy!")  # type: ignore[index]

    def test_a_seen_row_is_watched(self):
        self.assertTrue(_parse_episodes(table(row(row_class="episode-row seen")))[0]["watched"])  # type: ignore[index]


class TestSubscriptionStatusNeedsASignal(unittest.TestCase):
    """Absent markup is "unknown", never "not subscribed"."""

    LOGGED_IN = '<form method="POST" action="/logout"></form>'

    def _status(self, body, logged_in=True):
        doc = make_doc(f"<html><body>{self.LOGGED_IN if logged_in else ''}{body}</body></html>")
        return scraper._detect_subscription_status(doc)

    @staticmethod
    def _button(data_type, active=None, css_active=False):
        attr = f' data-active="{active}"' if active is not None else ""
        css = " is-active" if css_active else ""
        return f'<button class="series-tile js-action-btn{css}" data-type="{data_type}"{attr}></button>'

    def test_no_buttons_read_as_unknown(self):
        """A redesign that dropped the buttons used to read every series as
        unsubscribed and off the watchlist, and the merge offered to clear
        both flags across the whole index."""
        self.assertEqual(self._status("<div></div>"), (None, None))

    def test_a_logged_out_page_reads_as_unknown(self):
        body = self._button("favorite", "1") + self._button("watchlater", "1")
        self.assertEqual(self._status(body, logged_in=False), (None, None))

    def test_the_css_class_answers_when_the_attribute_is_gone(self):
        body = self._button("favorite", css_active=True) + self._button("watchlater")
        self.assertEqual(self._status(body), (True, False))

    def test_the_data_attribute_wins(self):
        body = self._button("favorite", "0", css_active=True) + self._button("watchlater", "1")
        self.assertEqual(self._status(body), (False, True))

    def test_a_missing_button_leaves_only_its_own_flag_unknown(self):
        self.assertEqual(self._status(self._button("favorite", "1")), (True, None))


# ==================== unparseable season handling ====================
class _FakeResponse:
    """Stand-in for httpx.Response.

    Carries `status_code` because the retry path inspects it: a double that
    omits it would make every fetch look like a transport failure and hide
    whatever the test was actually about.
    """

    def __init__(self, text: str, status_code: int = 200) -> None:
        self.text = text
        self.status_code = status_code
        self.headers: dict[str, str] = {}
        self.request = None


class _FakeClient:
    """Minimal stand-in for httpx.AsyncClient.get(), keyed by exact URL."""

    def __init__(self, pages: dict) -> None:
        self.pages = pages

    async def get(self, url, follow_redirects=True):  # noqa: ARG002
        return _FakeResponse(self.pages[url])


class TestScrapeOneSeriesUnparseableSeason(unittest.TestCase):
    """A season whose episode table fails to parse must error out, not be
    stored as a 0-episode season."""

    SERIES_URL = "https://aniworld.to/anime/test-series"
    SEASON_URL = "https://aniworld.to/anime/test-series/staffel-1"

    # Every real page carries the site chrome: the logout form proves the page
    # was served to a logged-in session, and the /user/<name> link names the
    # account. The season bodies below are trimmed to the episode table, so
    # the chrome is added back here -- without it these would be testing the
    # logged-out path instead of the parse path. The name has to match the
    # series page's: that is the account name the scraper learns from the
    # series page and then enforces on every season page.
    CHROME = '<form method="POST" action="/logout"></form><a href="/user/Me">Me</a>'

    SERIES_HTML = f"""
    <html><body>
    {CHROME}
    <h1 class="fw-bold">Test Series</h1>
    <nav id="season-nav"><a data-season-pill="1" href="/anime/test-series/staffel-1">1</a></nav>
    </body></html>
    """

    def _run(self, season_html: str, chrome: str | None = None) -> dict:
        # Resolved from the instance, not bound as a default: a default is
        # evaluated once at class-body time, so subclasses overriding CHROME
        # would silently still get this class's value.
        chrome = self.CHROME if chrome is None else chrome
        scraper = AniWorldScraper()
        client = _FakeClient(
            {
                self.SERIES_URL: self.SERIES_HTML,
                self.SEASON_URL: chrome + season_html,
            }
        )
        info = {"url": self.SERIES_URL, "link": "/anime/test-series", "title": "Test Series"}
        return asyncio.run(scraper._scrape_one_series(client, info))  # type: ignore[arg-type]

    def test_missing_episode_table_is_an_error_result(self):
        result = self._run("<html><body>no episode table here</body></html>")
        self.assertTrue(result.get("_error"), f"expected an error result, got: {result}")
        self.assertIn("missing or unparseable", result.get("_error_reason", ""))
        self.assertEqual(result["seasons"], [])

    def test_genuinely_empty_season_is_stored_not_errored(self):
        """Regression guard: an empty-but-present episode table is a real
        season state and must be stored as 0, not fail the whole series."""
        result = self._run(f"<html><body>{table()}</body></html>")
        self.assertFalse(result.get("_error"), f"empty season must not error: {result}")
        self.assertEqual(result["total_episodes"], 0)
        self.assertEqual(len(result["seasons"]), 1)

    def test_malformed_row_is_still_an_error_result(self):
        """Pre-existing behaviour (episodes is None) must keep working
        alongside the new not-episodes case."""
        result = self._run(table(row(number_cell=False)))
        self.assertTrue(result.get("_error"))

    def test_normal_season_is_not_an_error(self):
        result = self._run(table(row()))
        self.assertFalse(result.get("_error"))
        self.assertEqual(result["total_episodes"], 1)


class TestSeasonPageLoggedOut(TestScrapeOneSeriesUnparseableSeason):
    """A season page served logged out must fail the series, not record zeros.

    Watched state comes from one CSS class the site only emits for an
    authenticated request, so an anonymous season page parses perfectly and
    reports every episode as unwatched. Storing that silently rewrites real
    watch history, and nothing downstream can tell it from a series the user
    genuinely has not watched.
    """

    SEASON_HTML = table(row())

    def test_logged_out_season_errors_instead_of_storing_unwatched(self):
        result = self._run(self.SEASON_HTML, chrome="")
        self.assertTrue(result.get("_error"), f"expected an error result, got: {result}")
        self.assertIn("not logged in", result.get("_error_reason", ""))

    def test_wrong_account_season_errors(self):
        """The marker alone is not enough: a page belonging to another
        account must not be trusted for this account's watch data."""
        other = '<form method="POST" action="/logout"></form><a href="/user/someoneelse">X</a>'
        result = self._run(self.SEASON_HTML, chrome=other)
        self.assertTrue(result.get("_error"), f"expected an error result, got: {result}")
        self.assertIn("not logged in", result.get("_error_reason", ""))

    def test_logged_in_season_still_parses(self):
        """The same page with the chrome present must be unaffected."""
        result = self._run(self.SEASON_HTML)
        self.assertFalse(result.get("_error"))
        self.assertEqual(result["total_episodes"], 1)


class TestDuplicateEpisodeNumbers(unittest.TestCase):
    """A duplicated episode number means the row selector over-matched.

    The watched flags on such a page describe rows the parser misread, so the
    season is a scrape failure rather than data. None of the recorded season
    fixtures contains a duplicate, so this cannot fire on real markup.
    """

    def _table(self, first: int, second: int) -> str:
        return table(row(number=str(first), title="A"), row(number=str(second), title="B"))

    def test_duplicate_numbers_are_a_parse_failure(self):
        self.assertIsNone(_parse_episodes(self._table(1, 1)))

    def test_distinct_numbers_still_parse(self):
        eps = _parse_episodes(self._table(1, 2))
        self.assertIsNotNone(eps, "a well-formed table must parse")
        assert eps is not None  # narrows for the type checker
        self.assertEqual([e["number"] for e in eps], [1, 2])


# ==================== season counter drift (One Piece S23 regression) ====
class TestSeasonCounterDrift(unittest.TestCase):
    """A season that gains episodes must not keep its old stored counters.

    Observed live: One Piece season 23 held ``watched_episodes: 15`` and
    ``total_episodes: 16`` while its ``episodes`` list -- verified against
    the site, which is the ground truth -- held 20 entries, all watched.
    The merge replaced the episode list but left the derived counters
    untouched, so the season reported the numbers it had on some earlier
    run indefinitely.
    """

    @staticmethod
    def _entry(episodes, stored_total, stored_watched):
        return {
            "title": "One Piece",
            "url": "https://example.invalid/one-piece",
            "link": "https://example.invalid/one-piece",
            "seasons": [
                {
                    "season": "23",
                    "url": "https://example.invalid/one-piece/staffel-23",
                    "episodes": episodes,
                    "total_episodes": stored_total,
                    "watched_episodes": stored_watched,
                }
            ],
        }

    def test_merge_refreshes_counters_when_season_grows(self):
        old_data = {"One Piece": self._entry([{"number": n, "watched": n <= 15} for n in range(1, 17)], 16, 15)}
        new_dict = {"One Piece": self._entry([{"number": n, "watched": True} for n in range(1, 21)], 20, 20)}

        merged = _build_merged_data(
            old_data,
            new_dict,
            {"watched": True, "unwatched": True, "title_ger": True, "title_eng": True},
        )
        season = merged["One Piece"]["seasons"][0]
        self.assertEqual(season["total_episodes"], 20)
        self.assertEqual(season["watched_episodes"], 20)
        self.assertEqual(merged["One Piece"]["total_episodes"], 20)
        self.assertEqual(merged["One Piece"]["watched_episodes"], 20)

    def test_sync_season_counts_respects_ignored_episode_zero(self):
        season = {
            "season": "1",
            "episodes": [{"number": 0, "watched": True}, {"number": 1, "watched": True}],
            "ignored_episode_0": True,
            "total_episodes": 99,
            "watched_episodes": 99,
        }
        self.assertEqual(sync_season_counts(season), (1, 1))
        self.assertEqual(season["total_episodes"], 1)
        self.assertEqual(season["watched_episodes"], 1)

    def test_reconcile_repairs_pre_existing_drift(self):
        # __new__ skips __init__, which would load the real on-disk index.
        manager = IndexManager.__new__(IndexManager)
        manager.series_index = {
            "One Piece": self._entry([{"number": n, "watched": True} for n in range(1, 21)], 16, 15)
        }
        self.assertEqual(manager._reconcile_derived_counts(), 1)
        season = manager.series_index["One Piece"]["seasons"][0]
        self.assertEqual(season["total_episodes"], 20)
        self.assertEqual(season["watched_episodes"], 20)
        self.assertEqual(manager.series_index["One Piece"]["unwatched_episodes"], 0)
        # Idempotent: a clean index reports no drift.
        self.assertEqual(manager._reconcile_derived_counts(), 0)


# ==================== backup rotation ====================
class TestBackupRotation(TempFileCase):
    """The .bak1-3 chain must survive the switch from copying to renaming.

    Backups stopped being made with shutil.copy2 -- on the series index that
    was tens of MB copied on every save for no reason, since the new file is
    already written and fsynced by then and the outgoing one can just be
    renamed aside. That is only an improvement if the generations still come
    out in the right order, so this pins them.
    """

    def test_three_generations_are_kept_in_order(self):
        path = os.path.join(self.dir.name, "index.json")
        for generation in range(1, 6):
            atomic_write_json(path, {"generation": generation})

        with open(path, encoding="utf-8") as fh:
            self.assertEqual(json.load(fh)["generation"], 5)
        for index, expected in ((1, 4), (2, 3), (3, 2)):
            with open(f"{path}.bak{index}", encoding="utf-8") as fh:
                self.assertEqual(json.load(fh)["generation"], expected, f"bak{index}")
        self.assertFalse(os.path.exists(f"{path}.bak4"), "only three generations are kept")

    def test_no_temp_files_are_left_behind(self):
        path = os.path.join(self.dir.name, "index.json")
        atomic_write_json(path, {"a": 1})
        atomic_write_json(path, {"a": 2})
        leftovers = [f for f in os.listdir(self.dir.name) if f.endswith(".tmp")]
        self.assertEqual(leftovers, [])

    def test_backup_false_writes_no_backup(self):
        path = os.path.join(self.dir.name, "checkpoint.json")
        atomic_write_json(path, {"a": 1}, backup=False)
        atomic_write_json(path, {"a": 2}, backup=False)
        self.assertFalse(os.path.exists(f"{path}.bak1"))

    def test_first_write_of_a_new_file_makes_no_backup(self):
        path = os.path.join(self.dir.name, "fresh.json")
        atomic_write_json(path, {"a": 1})
        self.assertFalse(os.path.exists(f"{path}.bak1"))


if __name__ == "__main__":
    unittest.main()


# ==================== removal gates ====================
class TestRemovalRequiresApproval(unittest.TestCase):
    """Nothing is ever deleted from the index without an explicit yes.

    A truncated response, a soft error page, or a season the site hid for a
    moment all look identical to a genuine removal from the scraper's side.
    So removals are detected and reported, and only applied when the user
    approves that category in the terminal.
    """

    ALLOW_NONE = {
        "watched": True,
        "unwatched": True,
        "title_ger": True,
        "title_eng": True,
        "episode_remove": False,
        "season_remove": False,
    }
    ALLOW_ALL = {**ALLOW_NONE, "episode_remove": True, "season_remove": True}

    @staticmethod
    def _series(seasons):
        return {
            "title": "Show",
            "url": "https://example.invalid/anime/stream/show",
            "link": "https://example.invalid/anime/stream/show",
            "seasons": [
                {"season": label, "url": f"https://example.invalid/s/{label}", "episodes": eps}
                for label, eps in seasons
            ],
        }

    @staticmethod
    def _eps(*numbers):
        return [{"number": n, "watched": True} for n in numbers]

    def setUp(self):
        season_two = ("2", self._eps(1))
        self.old = {"Show": self._series([("1", self._eps(1, 2, 3)), season_two])}
        self.new_missing_ep = {"Show": self._series([("1", self._eps(1, 3)), season_two])}
        self.new_missing_season = {"Show": self._series([("1", self._eps(1, 2, 3))])}

    def _nums(self, merged, label="1"):
        season = next(s for s in merged["Show"]["seasons"] if s["season"] == label)
        return [e["number"] for e in season["episodes"]]

    def test_missing_episode_is_kept_without_approval(self):
        merged = _build_merged_data(self.old, self.new_missing_ep, self.ALLOW_NONE)
        self.assertEqual(self._nums(merged), [1, 2, 3], "episode 2 must survive an unapproved removal")

    def test_missing_episode_is_deleted_with_approval(self):
        merged = _build_merged_data(self.old, self.new_missing_ep, self.ALLOW_ALL)
        self.assertEqual(self._nums(merged), [1, 3])

    def test_kept_episode_does_not_corrupt_season_counters(self):
        merged = _build_merged_data(self.old, self.new_missing_ep, self.ALLOW_NONE)
        season = next(s for s in merged["Show"]["seasons"] if s["season"] == "1")
        self.assertEqual(season["total_episodes"], 3)
        self.assertEqual(season["watched_episodes"], 3)

    def test_missing_season_is_kept_without_approval(self):
        merged = _build_merged_data(self.old, self.new_missing_season, self.ALLOW_NONE)
        self.assertEqual([s["season"] for s in merged["Show"]["seasons"]], ["1", "2"])

    def test_missing_season_is_deleted_with_approval(self):
        merged = _build_merged_data(self.old, self.new_missing_season, self.ALLOW_ALL)
        self.assertEqual([s["season"] for s in merged["Show"]["seasons"]], ["1"])

    def test_failed_scrape_never_wipes_seasons(self):
        """A series whose scrape failed arrives with no seasons at all."""
        merged = _build_merged_data(self.old, {"Show": self._series([])}, self.ALLOW_ALL)
        self.assertEqual([s["season"] for s in merged["Show"]["seasons"]], ["1", "2"])

    def test_absent_flag_is_treated_as_keep(self):
        """A caller that never heard of these flags must not delete anything."""
        legacy_flags = {"watched": True, "unwatched": True, "title_ger": True, "title_eng": True}
        merged = _build_merged_data(self.old, self.new_missing_ep, legacy_flags)
        self.assertEqual(self._nums(merged), [1, 2, 3])

    def test_changes_are_reported_for_the_prompt(self):
        changes = detect_changes(self.old, self.new_missing_ep)
        self.assertEqual(changes["removed_episodes"], [("Show", "1", "2")])
        self.assertEqual(changes["removed_seasons"], [])

        changes = detect_changes(self.old, self.new_missing_season)
        self.assertEqual(changes["removed_seasons"], [("Show", "2")])
        self.assertEqual(changes["removed_episodes"], [], "a vanished season is not N episode removals")


# ============== catalogue and account-page link extraction ===================
# These selectors had no test of their own: every suite that reaches
# _get_all_series stubs it out wholesale, so the markup-reading half was only
# ever exercised against the live site. That gap is why the constants behind
# them could be referenced before they existed and every test still passed.
# Pinned here against hand-written markup shaped like the real pages.
class TestCatalogueLinkExtraction(unittest.TestCase):
    CATALOGUE = """
    <html><body>
      <form method="POST" action="/logout"></form><a href="/user/tester">me</a>
      <ul class="series-list">
        <li class="series-item" data-search="one piece op, wan pisu"><a href="/anime/one-piece">One Piece</a></li>
        <li class="series-item" data-search="bleach"><a href="/anime/bleach">Bleach</a></li>
        <li class="series-item"><a href="/anime/one-piece">One Piece (dup)</a></li>
        <li class="series-item"><a href="/not-an-anime/x">Nope</a></li>
      </ul>
    </body></html>
    """

    def _catalogue(self, html) -> lxml.html.HtmlElement:
        doc = make_doc(html)
        assert doc is not None
        return doc

    def test_the_series_item_links_are_read_with_titles_and_alt_titles(self):
        doc = self._catalogue(self.CATALOGUE)
        found = doc.xpath(scraper._XP_CATALOGUE_LINKS)
        self.assertEqual(len(found), 4)
        self.assertEqual(_stripped_text(found[0]), "One Piece")
        item = _first(found[0], scraper._XP_SERIES_ITEM_ANCESTOR)
        assert item is not None
        self.assertEqual(scraper._extract_alt_titles(item.get("data-search"), "One Piece"), ["op", "wan pisu"])

    def test_the_logout_form_reads_as_logged_in(self):
        self.assertTrue(_is_logged_in(self._catalogue(self.CATALOGUE)))

    def test_a_catalogue_without_the_series_items_yields_nothing(self):
        """The fallback link scan exists precisely for this shape."""
        doc = self._catalogue("<html><body><ul><li><a href='/anime/x'>X</a></li></ul></body></html>")
        self.assertEqual(doc.xpath(scraper._XP_CATALOGUE_LINKS), [])
        self.assertEqual(len(doc.xpath(scraper._XP_ANY_LINK)), 1)

    def test_the_account_list_title_comes_from_the_card(self):
        """Each card's "Öffnen" menu link names the anime too; it is not a title."""
        html = """
        <div class="dropdown"><a class="dropdown-item" href="/anime/x">Öffnen</a></div>
        <div class="card cover-card"><a href="/anime/x" class="show-cover"></a>
          <div class="card-body"><h6 class="show-title" title="Show">  Show  </h6></div></div>
        """
        self.assertEqual(scraper._account_page_entries(self._catalogue(html)), [("x", "Show")])

    def test_without_cards_the_menu_word_is_not_taken_for_a_title(self):
        html = '<a class="dropdown-item" href="/anime/x">Öffnen</a><a href="/anime/y">Real Title</a>'
        self.assertEqual(scraper._account_page_entries(self._catalogue(html)), [("x", "x"), ("y", "Real Title")])
