"""aniworld.to's relaunch on 2026-12-01, and what the scraper keeps from before it.

The site moved to the template s.to uses: series at /anime/<slug> instead of
/anime/stream/<slug>, the movies season as season 0 (/staffel-0) instead of
its own /filme page, episode languages as DUB/SUB chips, a CSRF token on the
login form, and paged account lists. These tests pin the new reading and,
just as much, the continuity with the data written before it: the index keeps
"Filme" as the label, keeps the language codes it always had, and every old
address that is still lying around (index, batch file, checkpoint, ignored and
failed lists) reads as the new one.
"""

from __future__ import annotations

import asyncio
import copy
import io
import unittest
from contextlib import redirect_stdout
from unittest import mock

import httpx

import src.scraper as sc
from src import genre_stats
from src import index_manager as im
from tests.test_new_content_approval import ALLOW_ALL

LOGGED_IN = '<form method="POST" action="/logout"></form><a href="/user/Me">Me</a>'


def _chip(kind: str, flag: str) -> str:
    return (
        f'<span class="lang-chip lang-chip--{kind}">'
        f'<svg class="watch-language small"><use href="#icon-flag-{flag}"></use></svg>'
        f'<span class="lang-chip__txt">{kind.upper()}</span></span>'
    )


def _episode_row(languages: str) -> str:
    return (
        '<table class="table episode-table"><tbody><tr class="episode-row">'
        '<th class="episode-number-cell">1</th>'
        '<td class="episode-title-cell"><strong class="episode-title-ger">Eins</strong></td>'
        f'<td class="text-end episode-language-cell">{languages}</td>'
        "</tr></tbody></table>"
    )


def _languages(cell: str) -> list[str] | None:
    episodes = sc._parse_episodes(_episode_row(cell))
    assert episodes is not None
    return episodes[0].get("languages")


class TestLanguageChips(unittest.TestCase):
    """The codes the index has always held, read off the new chips."""

    def test_german_dub_german_sub_english_sub_in_page_order(self):
        cell = '<span class="lang-chips">' + _chip("dub", "german") + _chip("sub", "german") + _chip("sub", "english")
        self.assertEqual(_languages(cell + "</span>"), ["german_dub", "german_sub", "english_sub"])

    def test_a_subtitle_flag_is_not_read_as_a_dub(self):
        """The bare flag reader would call English SUB english_dub -- the bug this guards."""
        self.assertEqual(_languages(_chip("sub", "english")), ["english_sub"])

    def test_the_label_decides_when_the_class_is_missing(self):
        chip = _chip("sub", "german").replace("lang-chip--sub", "")
        self.assertEqual(_languages(chip), ["german_sub"])

    def test_an_unknown_flag_is_left_out_and_logged_once(self):
        sc._warned_language_chips.clear()
        with self.assertLogs(sc.logger, "WARNING") as logs:
            self.assertIsNone(_languages(_chip("sub", "klingon") + _chip("sub", "klingon")))
        self.assertEqual(len(logs.output), 1)

    def test_bare_flags_without_chips_still_read(self):
        cell = '<svg><use href="#icon-flag-german"></use></svg>'
        self.assertEqual(_languages(cell), ["german_dub"])


class TestFilmeIsSeasonZero(unittest.TestCase):
    PILLS = (
        '<nav id="season-nav">'
        '<a data-season-pill="0" href="/anime/x/staffel-0">Filme</a>'
        '<a data-season-pill="1" href="/anime/x/staffel-1">1</a>'
        '<a data-season-pill="2" href="/anime/x/staffel-2">2</a></nav>'
    )

    def test_season_0_is_stored_as_filme_after_the_numbered_seasons(self):
        doc = sc.make_doc(f"<html><body>{self.PILLS}</body></html>")
        self.assertEqual(
            sc._extract_season_links(doc, "x", "https://aniworld.to"),
            [
                ("1", "https://aniworld.to/anime/x/staffel-1"),
                ("2", "https://aniworld.to/anime/x/staffel-2"),
                ("Filme", "https://aniworld.to/anime/x/staffel-0"),
            ],
        )

    def test_without_pills_the_staffel_links_still_count_in_either_url_form(self):
        links = '<a href="/anime/stream/x/staffel-1">1</a><a href="/anime/x/staffel-0/episode-3">f</a>'
        doc = sc.make_doc(f"<html><body>{links}</body></html>")
        self.assertEqual(
            [label for label, _ in sc._extract_season_links(doc, "x", "https://aniworld.to")], ["1", "Filme"]
        )

    def test_another_series_staffel_links_are_not_its_seasons(self):
        doc = sc.make_doc('<html><body><a href="/anime/x-2/staffel-1">1</a></body></html>')
        self.assertEqual(sc._extract_season_links(doc, "x", "https://aniworld.to"), [])

    def test_the_season_count_reads_the_pills(self):
        self.assertEqual(sc._count_seasons_from_html(sc.make_doc(f"<html><body>{self.PILLS}</body></html>")), 3)

    def test_the_season_link_of_filme_is_staffel_0(self):
        self.assertEqual(sc._season_link("x", "Filme"), "/anime/x/staffel-0")
        self.assertEqual(sc._season_link("x", "3"), "/anime/x/staffel-3")


class TestOldAddresses(unittest.TestCase):
    def test_both_url_forms_name_the_same_series(self):
        scraper = sc.AniWorldScraper()
        for url in ("https://aniworld.to/anime/stream/one-piece/staffel-2", "/anime/one-piece", "one-piece"):
            with self.subTest(url=url):
                self.assertEqual(scraper.normalize_to_series_url(url), f"{sc.SITE_URL}/anime/one-piece")
                self.assertEqual(scraper.get_series_slug_from_url(scraper.normalize_to_series_url(url)), "one-piece")

    def test_canonical_url_keeps_the_host(self):
        self.assertEqual(
            sc._canonical_series_url("https://aniworld.cc/anime/stream/a/staffel-1"), "https://aniworld.cc/anime/a"
        )
        self.assertEqual(sc._canonical_series_url("https://example.test/other"), "https://example.test/other")

    def test_the_catalogue_page_is_not_a_series(self):
        self.assertIsNone(sc._series_link_from_url("https://aniworld.to/animes"))

    def test_a_series_called_filme_is_not_taken_for_a_films_page(self):
        self.assertEqual(sc._current_form("https://aniworld.to/anime/stream/filme"), "https://aniworld.to/anime/filme")
        self.assertEqual(
            sc._current_form("https://aniworld.to/anime/stream/filme/filme"),
            "https://aniworld.to/anime/filme/staffel-0",
        )

    def test_an_old_ignored_or_failed_entry_matches_its_new_url(self):
        entries = [{"url": "https://aniworld.to/anime/stream/a", "link": "/anime/stream/a", "title": "A"}, "junk"]
        current = sc._with_current_urls(entries)
        self.assertEqual(current[0]["url"], "https://aniworld.to/anime/a")
        self.assertEqual(current[0]["link"], "/anime/a")
        self.assertEqual(current[1], "junk")
        self.assertEqual(entries[0]["url"], "https://aniworld.to/anime/stream/a", "the input is not changed")

    def test_a_result_built_from_an_old_entry_carries_the_new_address(self):
        page = (
            f"<html><body>{LOGGED_IN}<h1 class='fw-bold'>A</h1>"
            "<nav id='season-nav'><a data-season-pill='1' href='/anime/a/staffel-1'>1</a></nav>"
            "<table class='episode-table'><tbody><tr class='episode-row'>"
            "<th class='episode-number-cell'>1</th></tr></tbody></table>"
            "<a href='/anime/a/staffel-1/episode-1'>1</a></body></html>"
        )

        class _Client:
            async def get(self, url, **_kwargs):
                assert url == "https://aniworld.to/anime/a", url
                return httpx.Response(200, text=page, request=httpx.Request("GET", url))

        info = {"url": "https://aniworld.to/anime/stream/a", "link": "/anime/stream/a", "title": "A"}
        result = asyncio.run(sc.AniWorldScraper()._scrape_one_series(_Client(), info))  # type: ignore[arg-type]
        self.assertFalse(result.get("_error"), result)
        self.assertEqual((result["url"], result["link"]), ("https://aniworld.to/anime/a", "/anime/a"))
        self.assertEqual(result["seasons"][0]["url"], "https://aniworld.to/anime/a/staffel-1")


class TestTheIndexIsReaddressedOnLoad(unittest.TestCase):
    def _entry(self):
        return {
            "title": "A",
            "url": "https://aniworld.to/anime/stream/a",
            "link": "/anime/stream/a",
            "seasons": [
                {"season": "1", "url": "https://aniworld.to/anime/stream/a/staffel-1", "episodes": []},
                {"season": "Filme", "url": "https://aniworld.to/anime/stream/a/filme", "episodes": []},
            ],
        }

    def test_every_address_moves_to_the_new_form(self):
        entry = self._entry()
        self.assertTrue(im._current_address(entry))
        self.assertEqual(entry["url"], "https://aniworld.to/anime/a")
        self.assertEqual(entry["link"], "/anime/a")
        self.assertEqual(
            [s["url"] for s in entry["seasons"]],
            ["https://aniworld.to/anime/a/staffel-1", "https://aniworld.to/anime/a/staffel-0"],
        )
        self.assertEqual([s["season"] for s in entry["seasons"]], ["1", "Filme"], "labels are kept")

    def test_a_series_called_filme_keeps_its_address(self):
        entry = {"title": "Filme", "url": "https://aniworld.to/anime/stream/filme", "link": "/anime/stream/filme"}
        self.assertTrue(im._current_address(entry))
        self.assertEqual((entry["url"], entry["link"]), ("https://aniworld.to/anime/filme", "/anime/filme"))

    def test_a_current_entry_is_left_alone(self):
        entry = self._entry()
        im._current_address(entry)
        before = copy.deepcopy(entry)
        self.assertFalse(im._current_address(entry))
        self.assertEqual(entry, before)

    def test_loading_reports_how_many_entries_moved(self):
        manager = im.IndexManager.__new__(im.IndexManager)
        manager.index_file = "unused.json"
        out = io.StringIO()
        with redirect_stdout(out):
            manager._apply_index_data(
                [self._entry(), {**self._entry(), "title": "B", "url": "/anime/b", "link": "/anime/b"}]
            )
        self.assertIn("Updated 2 index entry(s)", out.getvalue())
        self.assertEqual(manager.series_index["A"]["link"], "/anime/a")

    def test_the_old_form_is_still_a_valid_series_url(self):
        self.assertTrue(im._is_valid_series_url("/anime/stream/a"))
        self.assertTrue(im._is_valid_series_url("/anime/a"))
        self.assertEqual(
            im._extract_slug_from_field("https://aniworld.to/anime/stream/A"), im._extract_slug_from_field("/anime/a")
        )


class TestAlternativeTitlesFromTheSearchIndex(unittest.TestCase):
    """data-search, as the catalogue serves it: a search index, not a title list."""

    def test_the_main_title_is_cut_off_the_first_term_only(self):
        data_search = "a3! a3 ! act, a3! season spring & summer, a3! season autumn & winter"
        self.assertEqual(
            sc._extract_alt_titles(data_search, "A3!"),
            ["a3 ! act", "a3! season spring & summer", "a3! season autumn & winter"],
        )

    def test_a_comma_in_the_main_title_does_not_split_it(self):
        data_search = (
            "a herbivorous dragon of 5,000 years gets unfairly villainized shi cao lao long, "
            "a herbivorous dragon of 5 000 years gets unfairly villainized"
        )
        self.assertEqual(
            sc._extract_alt_titles(data_search, "A Herbivorous Dragon of 5,000 Years Gets Unfairly Villainized"),
            ["shi cao lao long"],
        )

    def test_search_spellings_of_a_title_are_not_alternative_titles(self):
        data_search = (
            "a nobody's way up to an exploration hero lv, a nobody and #039 s way up to an exploration hero, "
            "a nobody und #039 s way up to an exploration hero, a nobody #039 s way up to an exploration hero, "
            "tansaku hero"
        )
        self.assertEqual(
            sc._extract_alt_titles(data_search, "A Nobody's Way Up to an Exploration Hero"), ["lv", "tansaku hero"]
        )

    def test_a_term_repeating_an_earlier_one_counts_once(self):
        self.assertEqual(
            sc._extract_alt_titles("one piece op, wan pisu, wan-pisu, OP", "One Piece"), ["op", "wan pisu"]
        )

    def test_a_title_alone_has_no_alternatives(self):
        self.assertEqual(sc._extract_alt_titles("one piece", "One Piece"), [])
        self.assertEqual(sc._extract_alt_titles("", "One Piece"), [])


class TestTheMergeAfterTheRelaunch(unittest.TestCase):
    def _merge(self, old_alts, new_alts):
        old = {
            "A": {
                "title": "A",
                "url": "https://aniworld.to/anime/stream/a",
                "link": "/anime/stream/a",
                "alt_titles": old_alts,
                "seasons": [{"season": "1", "url": "https://aniworld.to/anime/stream/a/staffel-1", "episodes": []}],
            }
        }
        new = {
            "A": {
                "title": "A",
                "url": "https://aniworld.to/anime/a",
                "link": "/anime/a",
                "alt_titles": new_alts,
                "seasons": [{"season": "1", "url": "https://aniworld.to/anime/a/staffel-1", "episodes": []}],
            }
        }
        return im._build_merged_data(old, new, ALLOW_ALL)["A"]

    def test_lowercased_alternative_titles_are_not_new_ones(self):
        merged = self._merge(["Wan Pisu", "One Piece"], ["wan pisu", "one piece", "đảo hải tặc"])
        self.assertEqual(merged["alt_titles"], ["Wan Pisu", "One Piece", "đảo hải tặc"])

    def test_the_season_address_follows_the_scrape(self):
        merged = self._merge([], [])
        self.assertEqual(merged["seasons"][0]["url"], "https://aniworld.to/anime/a/staffel-1")
        self.assertEqual((merged["url"], merged["link"]), ("https://aniworld.to/anime/a", "/anime/a"))


class TestLogin(unittest.TestCase):
    LOGIN_PAGE = (
        "<html><body>"
        '<form action="/search"><input type="hidden" name="_token" value="search-token"></form>'
        '<form method="POST" action="/login"><input type="hidden" name="_token" value="login-token">'
        '<input type="email" name="email"><input type="password" name="password"></form>'
        "</body></html>"
    )

    def test_the_token_comes_from_the_login_form(self):
        self.assertEqual(sc._login_form_token(sc.make_doc(self.LOGIN_PAGE)), "login-token")

    def test_no_token_is_an_empty_string(self):
        self.assertEqual(sc._login_form_token(sc.make_doc("<form><input type='password'></form>")), "")
        self.assertEqual(sc._login_form_token(None), "")

    def test_the_login_posts_the_token_and_verifies_on_the_home_page(self):
        posted: list[dict] = []
        logged_in = {"yes": False}

        def handler(request: httpx.Request) -> httpx.Response:
            if request.method == "POST":
                form = dict(x.split("=", 1) for x in request.content.decode().split("&"))
                posted.append(form)
                logged_in["yes"] = form.get("_token") == "login-token"
                return httpx.Response(302, headers={"Location": "/account"})
            if request.url.path == "/login":
                return httpx.Response(200, text=self.LOGIN_PAGE)
            body = LOGGED_IN if logged_in["yes"] else '<form action="/login"></form>'
            return httpx.Response(200, text=f"<html><body>{body}</body></html>")

        async def go():
            async with httpx.AsyncClient(transport=httpx.MockTransport(handler), follow_redirects=True) as client:
                scraper = sc.AniWorldScraper()
                scraper.site_url = "https://aniworld.to"
                await scraper._login_client(client)

        asyncio.run(go())
        self.assertEqual(posted[0]["_token"], "login-token")
        self.assertEqual(sorted(posted[0]), ["_token", "email", "password"])

    def test_a_refused_login_raises(self):
        def handler(request: httpx.Request) -> httpx.Response:
            if request.method == "POST":
                return httpx.Response(419, text="Page Expired")
            return httpx.Response(200, text=self.LOGIN_PAGE)

        async def go():
            async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
                scraper = sc.AniWorldScraper()
                scraper.site_url = "https://aniworld.to"
                await scraper._login_client(client)

        with self.assertRaises(RuntimeError):
            asyncio.run(go())


def _account_page(slugs, next_page=None, pager="pagination", prev_page=None):
    cards = "".join(
        f'<div class="card cover-card"><a href="/anime/{s}"></a><h6 class="show-title" title="{s.upper()}">'
        f"{s.upper()}</h6></div>"
        for s in slugs
    )
    base = "https://aniworld.to/account/subscribed"
    prev = f'<li><a class="pager-btn" rel="prev" href="{base}?page={prev_page}">‹</a></li>' if prev_page else ""
    nxt = ""
    if next_page and pager == "pagination":
        # The relaunch's pager (2026-12-01), still s.to's.
        nxt = f'<ul class="pagination"><li><a rel="next" href="https://aniworld.to/x?page={next_page}">›</a></li></ul>'
    elif next_page and pager == "pager":
        # aniworld's pager since December 2026, as the live page has it.
        nxt = (
            f'<div class="account-list-footer__pager"><nav class="pager"><ul class="pager-list d-none d-lg-flex">'
            f'{prev}<li><a class="pager-btn" href="{base}?page={next_page}">{next_page}</a></li>'
            f'<li><a class="pager-btn" href="{base}?page={next_page}" rel="next" aria-label="Weiter">›</a></li>'
            f"</ul></nav></div>"
        )
    elif next_page:
        # Some later pager whose "next" link this code does not know.
        nxt = f'<div class="pages-v3"><a class="page-jump" href="{base}?page={next_page}">{next_page}</a></div>'
    elif prev:
        nxt = f'<nav class="pager"><ul class="pager-list">{prev}</ul></nav>'
    return f"<html><body>{LOGGED_IN}{nxt}{cards}</body></html>"


class TestPagedAccountLists(unittest.TestCase):
    def setUp(self):
        patcher = mock.patch.object(sc, "_BACKOFF_BASE", 0.0)
        patcher.start()
        self.addCleanup(patcher.stop)

    def _fetch(self, pages):
        requested = []
        self.output = io.StringIO()

        def handler(request: httpx.Request) -> httpx.Response:
            requested.append(str(request.url).replace("https://aniworld.to", ""))
            body = pages.get(requested[-1])
            return httpx.Response(200, text=body) if body else httpx.Response(404, text="")

        async def go():
            async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
                scraper = sc.AniWorldScraper()
                scraper.site_url = "https://aniworld.to"
                with redirect_stdout(self.output):
                    return await scraper._get_account_series(client, source="subscribed")

        return asyncio.run(go()), requested

    @staticmethod
    def _pages(last, shown):
        """Pages 1..last in the new pager, page 1's showing `shown` as the last page."""
        pages = {}
        for n in range(1, last + 1):
            key = "/account/subscribed" if n == 1 else f"/account/subscribed?page={n}"
            pages[key] = _account_page(
                [f"s{n}"], next_page=n + 1 if n < last else None, pager="pager", prev_page=n - 1 or None
            )
        jump = f'<a class="pager-btn" href="https://aniworld.to/account/subscribed?page={shown}">{shown}</a>'
        pages["/account/subscribed"] = pages["/account/subscribed"].replace("</body>", f"{jump}</body>")
        return pages

    def test_there_is_no_page_limit_only_a_warning_past_the_last_page(self):
        series, requested = self._fetch(self._pages(last=15, shown=2))
        self.assertEqual(len(series), 15)
        self.assertEqual(requested[-1], "/account/subscribed?page=15")
        warnings = [line for line in self.output.getvalue().splitlines() if "pager showed 2 pages" in line]
        # Page 3, then every 10 pages: 13.
        self.assertEqual(len(warnings), 2)
        self.assertIn("page 3,", warnings[0])
        self.assertIn("page 13,", warnings[1])

    def test_a_list_within_its_last_page_says_nothing(self):
        series, _ = self._fetch(self._pages(last=4, shown=4))
        self.assertEqual(len(series), 4)
        self.assertNotIn("pager showed", self.output.getvalue())

    def test_ctrl_c_stays_a_pause_and_does_not_cut_the_list_short(self):
        # A pause request is not looked at while the list is read, not even
        # past the last page: it takes effect afterwards, as it always has.
        with mock.patch.object(sc.AniWorldScraper, "_check_pause", return_value=True):
            series, _ = self._fetch(self._pages(last=6, shown=2))
        self.assertEqual(len(series), 6)

    def test_every_page_is_read(self):
        series, requested = self._fetch(
            {
                "/account/subscribed": _account_page(["a", "b"], next_page=2),
                "/account/subscribed?page=2": _account_page(["c"]),
            }
        )
        self.assertEqual([s["link"] for s in series], ["/anime/a", "/anime/b", "/anime/c"])
        self.assertEqual([s["title"] for s in series], ["A", "B", "C"])
        self.assertEqual(requested, ["/account/subscribed", "/account/subscribed?page=2"])

    def test_a_page_that_does_not_move_on_is_not_a_complete_list(self):
        page = _account_page(["a", "b"], next_page=2)
        with self.assertRaises(RuntimeError):
            self._fetch({"/account/subscribed": page, "/account/subscribed?page=2": page})

    def test_the_pager_aniworld_uses_since_december_is_followed(self):
        # The pager that replaced ul.pagination. Not seeing its "next" link
        # read page 1 alone: 25 of ~690 subscriptions.
        series, requested = self._fetch(
            {
                "/account/subscribed": _account_page(["a", "b"], next_page=2, pager="pager"),
                "/account/subscribed?page=2": _account_page(["c"], next_page=3, pager="pager", prev_page=1),
                "/account/subscribed?page=3": _account_page(["d"], pager="pager", prev_page=2),
            }
        )
        self.assertEqual([s["link"] for s in series], ["/anime/a", "/anime/b", "/anime/c", "/anime/d"])
        self.assertEqual(requested[-1], "/account/subscribed?page=3")

    def test_a_pager_this_code_does_not_know_is_not_a_last_page(self):
        with self.assertRaises(RuntimeError) as caught:
            self._fetch({"/account/subscribed": _account_page(["a", "b"], next_page=2, pager="unknown")})
        self.assertIn("pager", str(caught.exception))

    def test_a_last_page_linking_back_is_still_the_last(self):
        series, requested = self._fetch(
            {
                "/account/subscribed": _account_page(["a"], next_page=2, pager="pager"),
                "/account/subscribed?page=2": _account_page(["b"], pager="pager", prev_page=1),
            }
        )
        self.assertEqual([s["link"] for s in series], ["/anime/a", "/anime/b"])
        self.assertEqual(len(requested), 2)


class TestHighestLinkedPage(unittest.TestCase):
    URL = "https://aniworld.to/account/subscribed?page=2"

    def _highest(self, links):
        doc = sc.make_doc("<html><body>" + "".join(f'<a href="{h}">x</a>' for h in links) + "</body></html>")
        return sc._highest_linked_page(doc, self.URL)

    def test_relative_and_absolute_links_to_the_same_list_count(self):
        self.assertEqual(self._highest(["?page=3", "/account/subscribed?page=28", "?page=1"]), 28)

    def test_another_lists_pages_do_not(self):
        self.assertEqual(self._highest(["/account/watchlist?page=9", "/animes?page=4"]), 0)

    def test_a_page_value_that_is_not_a_number_is_ignored(self):
        self.assertEqual(self._highest(["?page=last", "?page="]), 0)


class TestGenreKeysKeepTheirOldSpelling(unittest.TestCase):
    def test_a_link_without_umlauts_keys_by_the_spelled_out_name(self):
        self.assertEqual(genre_stats._genre_key("/genre/komodie", "Komödie"), "komoedie")
        self.assertEqual(
            genre_stats._genre_key("/genre/ubermassige-gewaltdarstellung", "Übermäßige Gewaltdarstellung"),
            "uebermaessige-gewaltdarstellung",
        )

    def test_a_link_that_is_not_its_name_keeps_the_link(self):
        self.assertEqual(genre_stats._genre_key("/genre/action", "Action (renamed)"), "action")
        self.assertEqual(genre_stats._genre_key("/genre/ger", "DUB Deutsche Synchronisation"), "ger")

    def test_the_language_chips_are_genres_too(self):
        doc = sc.make_doc(
            '<html><body><span data-genre-list><a href="/genre/action">Action</a>'
            '<span hidden data-genre-extra>, <a href="/genre/komodie">Komödie</a></span>'
            '<button data-genre-more aria-label="1 weitere">+1</button></span>'
            '<div class="series-hero__langs"><a href="/genre/gersub" class="lang-chip" title="Deutsche Untertitel">'
            "SUB</a></div></body></html>"
        )
        genres, visible, raw, hidden = genre_stats._scan_genre_block(doc)
        self.assertEqual([k for k, _ in genres], ["action", "komoedie", "gersub"])
        self.assertEqual((visible, raw, hidden), (1, 2, 1))


if __name__ == "__main__":
    unittest.main()
