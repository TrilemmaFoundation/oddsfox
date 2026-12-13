"""Catalogue checks: fixture links, scope classification, scope rows, discover --cached, and the snapshot."""

import csv
import json
import urllib.parse
from datetime import datetime, timedelta
from pathlib import Path

import pytest

from polymarket_sports import cli
from polymarket_sports import discovery as D

REF = Path(__file__).resolve().parents[1] / "data_reference"
MANIFEST = json.loads((REF / "world_cup_2026.json").read_text())
ALIASES = MANIFEST["team_code_aliases"]

MEX_ECU = "fifwc-mex-ecu-2026-07-01"
MEX_ENG = "fifwc-mex-eng-2026-07-06"
FIXTURES = [
    {
        "match_number": "2",
        "kickoff_utc": "2026-06-12T02:00:00Z",
        "home_code": "KOR",
        "away_code": "CZE",
    },
    {
        "match_number": "10",
        "kickoff_utc": "2026-06-14T17:00:00Z",
        "home_code": "GER",
        "away_code": "CUW",
    },
    {
        "match_number": "11",
        "kickoff_utc": "2026-06-14T20:00:00Z",
        "home_code": "NED",
        "away_code": "JPN",
    },
    {
        "match_number": "79",
        "kickoff_utc": "2026-07-01T02:00:00Z",
        "home_code": "MEX",
        "away_code": "ECU",
    },
    {
        "match_number": "92",
        "kickoff_utc": "2026-07-06T01:00:00Z",
        "home_code": "MEX",
        "away_code": "ENG",
    },
]


def ev(slug, *abbrs, start=None, series="auto", markets=(), volume=0.0):
    """A small Gamma event dict. Omit abbrs for non-sport events and start for no startTime.

    series="auto" puts fifwc- slugs in the fixture series, as the real catalogue does.
    """
    if series == "auto":
        series = "soccer-fifwc" if slug.startswith("fifwc-") else None
    event = {
        "slug": slug,
        "title": slug.replace("-", " "),
        "seriesSlug": series,
        "volume": volume,
        "markets": list(markets),
        "teams": [{"abbreviation": a} for a in abbrs],
    }
    if start is not None:
        event["startTime"] = start
    return event


def mkt(prices=("1", "0"), status="resolved", fee=None, sports_type="moneyline"):
    """A Gamma market dict. prices=None omits outcomePrices; status=None omits umaResolutionStatus."""
    market = {"sportsMarketType": sports_type, "feeType": fee}
    if prices is not None:
        market["outcomePrices"] = json.dumps(list(prices))
    if status is not None:
        market["umaResolutionStatus"] = status
    return market


def at(base: str, minutes: int) -> str:
    """The Z-suffixed UTC timestamp `minutes` after `base`."""
    moment = datetime.fromisoformat(base.replace("Z", "+00:00")) + timedelta(minutes=minutes)
    return moment.strftime("%Y-%m-%dT%H:%M:%SZ")


def links_for(*events, fixtures=FIXTURES, aliases=ALIASES):
    return D.fixture_links(list(events), fixtures, aliases)


def classify(event, links=None):
    return D.classify_event(event, MANIFEST, links or {})


def row_for(event, fixtures=FIXTURES):
    (row,) = D.scope_rows([event], MANIFEST, fixtures)
    return row


# Fixture linking


def test_exact_kickoff_links_to_fixture():
    event = ev("fifwc-ger-cuw-2026-06-14", "GER", "CUW", start="2026-06-14T17:00:00Z")
    assert links_for(event) == {"fifwc-ger-cuw-2026-06-14": 10}


@pytest.mark.parametrize(
    ("abbrs", "start", "match"),
    [
        (("nld", "jpn"), "2026-06-14T20:00:00Z", 11),  # nld is NED
        (("kr", "cze"), "2026-06-12T02:00:00Z", 2),  # kr is KOR (Korea)
        (("kor", "ger"), "2026-06-14T17:00:00Z", 10),  # kor is CUW (Curacao), not Korea
    ],
)
def test_gamma_abbreviations_are_aliased_to_fifa_codes(abbrs, start, match):
    slug = f"fifwc-{'-'.join(abbrs)}-2026-06-14"
    assert links_for(ev(slug, *abbrs, start=start)) == {slug: match}


def test_korea_abbreviation_kor_does_not_link_to_korea_fixture():
    # Gamma's "kor" maps to CUW, so Korea v Czechia (match 2) has no KOR-coded event to link.
    event = ev("fifwc-kor-cze-2026-06-12", "kor", "cze", start="2026-06-12T02:00:00Z")
    assert links_for(event) == {}


def test_aliases_are_needed_for_non_fifa_codes():
    event = ev("fifwc-nld-jpn-2026-06-14", "nld", "jpn", start="2026-06-14T20:00:00Z")
    assert links_for(event, aliases={}) == {}


@pytest.mark.parametrize(
    ("minutes", "linked"),
    [
        (-60, True),
        (0, True),
        (-180, True),
        (180, True),
        (-181, False),
        (181, False),
        (-300, False),
    ],
)
def test_startTime_within_three_hours_of_kickoff_links(minutes, linked):
    # Boundary: exactly 3h apart links, 3h01m does not, 5h does not.
    start = at("2026-07-01T02:00:00Z", minutes)
    expected = {MEX_ECU: 79} if linked else {}
    assert links_for(ev(MEX_ECU, "MEX", "ECU", start=start)) == expected


def test_real_one_hour_early_startTimes_still_link():
    # FIFA matches 79 and 92: Gamma's startTime is an hour before kickoff.
    events = [
        ev(MEX_ECU, "MEX", "ECU", start="2026-07-01T01:00:00Z"),
        ev(MEX_ENG, "MEX", "ENG", start="2026-07-06T00:00:00Z"),
    ]
    assert links_for(*events) == {MEX_ECU: 79, MEX_ENG: 92}


@pytest.mark.parametrize("abbrs", [("MEX", "ECU"), ("ECU", "MEX"), ("ecu", "mex")])
def test_team_order_and_case_do_not_matter(abbrs):
    event = ev(MEX_ECU, *abbrs, start="2026-07-01T02:00:00Z")
    assert links_for(event) == {MEX_ECU: 79}


def test_suffixed_event_inherits_base_match():
    base = ev(MEX_ECU, "MEX", "ECU", start="2026-07-01T02:00:00Z")
    props = ev(MEX_ECU + "-player-props")
    assert links_for(base, props) == {MEX_ECU: 79, MEX_ECU + "-player-props": 79}


def test_suffixed_event_without_base_stays_unlinked():
    assert links_for(ev(MEX_ECU + "-player-props")) == {}


def test_suffixed_event_whose_base_is_unlinked_stays_unlinked():
    base = ev(MEX_ECU, "MEX", "ECU", start="2026-07-01T20:00:00Z")  # 18h off kickoff
    assert links_for(base, ev(MEX_ECU + "-exact-score")) == {}


def test_pair_with_two_fixtures_in_tolerance_links_neither():
    fixtures = [
        {
            "match_number": "79",
            "kickoff_utc": "2026-07-01T02:00:00Z",
            "home_code": "MEX",
            "away_code": "ECU",
        },
        {
            "match_number": "99",
            "kickoff_utc": "2026-07-01T03:00:00Z",
            "home_code": "MEX",
            "away_code": "ECU",
        },
    ]
    event = ev(MEX_ECU, "MEX", "ECU", start="2026-07-01T02:30:00Z")
    assert links_for(event, fixtures=fixtures) == {}


def test_event_for_a_pair_with_no_fixture_stays_unlinked():
    event = ev("fifwc-usa-bra-2026-06-14", "USA", "BRA", start="2026-06-14T20:00:00Z")
    assert links_for(event) == {}


# Classification


def test_linked_fixture_event_is_included_fixture():
    assert classify(ev(MEX_ECU), {MEX_ECU: 79}) == (
        "included",
        "fixture",
        "Official FIFA fixture",
    )


def test_unlinked_fixture_event_is_gap():
    assert classify(ev(MEX_ECU)) == (
        "gap",
        "unclassified",
        "Fixture event with no fixture link",
    )


def test_linked_fixture_event_skips_exclusion_rules():
    # Fixture series is decided before the rules, so a weather-named fixture event is still in.
    event = ev("fifwc-mex-ecu-2026-07-01-weather-delay")
    assert classify(event, {event["slug"]: 79})[:2] == ("included", "fixture")


def test_top_scorer_nation_is_included_despite_politics_fee():
    event = ev("world-cup-top-scorer-nation", markets=[mkt(fee="politics_fees")])
    status, scope, _ = classify(event)
    assert (status, scope) == ("included", "tournament")
    # Without the override, the fee-type rule would exclude it.
    no_overrides = {**MANIFEST, "event_overrides": {}}
    assert D.classify_event(event, no_overrides, {})[0] == "excluded"


EXCLUSIONS = [
    ("will-the-commentator-say-goal", "world-cup-mentions", [], "Broadcast mentions"),
    ("fifa-world-cup-uefa-group-e-winner", None, [], "Competition qualifiers"),
    (
        "world-cup-2030-location-of-final",
        None,
        [],
        "Hosting or location of a future edition (2030)",
    ),
    ("will-ronaldo-cry-at-the-world-cup-20260604013616610", None, [], "Off-pitch novelty"),
    (
        "election-night-poll-result",
        None,
        [mkt(fee="politics_fees")],
        "Culture, politics or mentions market (fee type)",
    ),
]


@pytest.mark.parametrize(("slug", "series", "markets", "reason"), EXCLUSIONS)
def test_exclusion_families_are_excluded(slug, series, markets, reason):
    event = ev(slug, series=series, markets=markets)
    assert classify(event) == ("excluded", "outside_scope", reason)


@pytest.mark.parametrize(
    "slug",
    [
        "2026-fifa-world-cup-player-to-make-portugal-squad",
        "will-lionel-messi-play-in-the-world-cup",
        "world-cup-folarin-balogun-to-play-vspt-belgium-20260702164610264",
        "world-cup-player-to-be-in-brazils-starting-11-20260609165757040",
        "will-iran-play-in-the-world-cup",
        "iran-removed-from-world-cup-by",
    ],
)
def test_squad_and_participation_families_are_included_as_tournament(slug):
    assert classify(ev(slug))[:2] == ("included", "tournament")


def test_2030_rule_needs_a_standalone_2030_token():
    # A timestamp that merely contains 2030 is not a 2030-edition market.
    assert classify(ev("completely-unrelated-market-2030101512"))[0] == "gap"
    assert classify(ev("world-cup-2030-location-of-final-20260805200159829"))[0] == "excluded"


def test_sports_fee_type_does_not_trigger_fee_rule():
    event = ev("election-night-poll-result", markets=[mkt(fee="sports_fees_v2")])
    assert classify(event) == ("gap", "unclassified", "No rule matches")


@pytest.mark.parametrize(
    "slug",
    [
        "world-cup-winner",
        "world-cup-golden-boot-winner",
        "world-cup-argentina-stage-of-elimination",
    ],
)
def test_tournament_futures_are_included_as_tournament(slug):
    status, scope, _ = classify(ev(slug))
    assert (status, scope) == ("included", "tournament")


def test_unknown_slug_is_gap():
    assert classify(ev("completely-unrelated-market")) == (
        "gap",
        "unclassified",
        "No rule matches",
    )


# Scope rows


def test_scope_rows_are_sorted_by_slug_with_all_columns():
    events = [
        ev("world-cup-winner"),
        ev("world-cup-golden-boot-winner"),
        ev("completely-unrelated-market"),
    ]
    rows = D.scope_rows(events, MANIFEST, FIXTURES)
    assert [r["event_slug"] for r in rows] == sorted(e["slug"] for e in events)
    assert all(set(r) == set(D.SCOPE_COLUMNS) for r in rows)


def test_settlement_counts_cover_resolved_markets_only():
    markets = [
        mkt(("1", "0")),  # resolved, binary
        mkt(("0.5", "0.5")),  # resolved, split: non-binary
        mkt(("0.5", "0.5"), status="proposed"),  # unresolved: neither count
        mkt(("0.5", "0.5"), status=None),  # no status: unresolved
    ]
    row = row_for(ev("world-cup-winner", markets=markets))
    assert row["markets"] == 4
    assert row["unresolved_markets"] == 2
    assert row["non_binary_settlements"] == 1


@pytest.mark.parametrize(
    ("prices", "non_binary"),
    [(("1", "0"), 0), (("0", "1"), 0), (("0.5", "0.5"), 1), (None, 1)],
)
def test_resolved_market_is_binary_only_with_zero_one_prices(prices, non_binary):
    row = row_for(ev("world-cup-winner", markets=[mkt(prices)]))
    assert row["non_binary_settlements"] == non_binary


@pytest.mark.parametrize(
    ("volume", "expected"),
    [(1234.5678, 1234.57), (0.004, 0.0), (None, 0)],
)
def test_volume_contracts_rounded_to_cents(volume, expected):
    assert row_for(ev("world-cup-winner", volume=volume))["volume_contracts"] == expected


def test_match_number_filled_only_for_linked_events():
    events = [
        ev(MEX_ECU, "MEX", "ECU", start="2026-07-01T02:00:00Z"),
        ev(MEX_ECU + "-player-props"),
        ev("world-cup-winner"),
    ]
    rows = {r["event_slug"]: r for r in D.scope_rows(events, MANIFEST, FIXTURES)}
    assert rows[MEX_ECU]["match_number"] == 79
    assert rows[MEX_ECU + "-player-props"]["match_number"] == 79
    assert rows["world-cup-winner"]["match_number"] == ""


# discover --cached


def read_rows(path: Path) -> list[dict]:
    with path.open(newline="") as f:
        return list(csv.DictReader(f))


@pytest.fixture
def discover_cached(tmp_path, monkeypatch):
    """Run `discover --cached` against temp manifest, fixtures, cache and output; no network."""
    fixtures = tmp_path / "fixtures.csv"
    with fixtures.open("w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(FIXTURES[0]))
        writer.writeheader()
        writer.writerows(FIXTURES)
    manifest = tmp_path / "manifest.json"
    manifest.write_text(json.dumps({**MANIFEST, "fixtures_csv": str(fixtures)}))
    cache = tmp_path / "gamma_events.json"
    scope = tmp_path / "scope.csv"
    monkeypatch.setattr(cli, "MANIFEST", manifest)
    monkeypatch.setattr(cli, "CACHE", cache)
    monkeypatch.setattr(cli, "SCOPE_CSV", scope)

    def no_network(tag_id):
        raise AssertionError("fetch_events must not run with --cached")

    monkeypatch.setattr(cli, "fetch_events", no_network)

    def run(events):
        cache.write_text(json.dumps(events))
        return cli.main(["discover", "--cached"]), scope

    return run


# Base events for every FIXTURES row, so the completeness gate passes.
BASE_EVENTS = [
    ev("fifwc-kr-cze-2026-06-12", "kr", "cze", start="2026-06-12T02:00:00Z"),
    ev("fifwc-ger-cuw-2026-06-14", "GER", "CUW", start="2026-06-14T17:00:00Z"),
    ev("fifwc-nld-jpn-2026-06-14", "nld", "jpn", start="2026-06-14T20:00:00Z"),
    ev(MEX_ECU, "MEX", "ECU", start="2026-07-01T01:00:00Z"),
    ev(MEX_ENG, "MEX", "ENG", start="2026-07-06T00:00:00Z"),
]


def test_discover_cached_returns_zero_without_gaps(discover_cached, capsys):
    code, scope = discover_cached(
        BASE_EVENTS + [ev(MEX_ECU + "-player-props"), ev("world-cup-winner")]
    )
    assert code == 0
    assert "Gap rows: 0" in capsys.readouterr().out
    rows = read_rows(scope)
    assert {r["status"] for r in rows} == {"included"}
    matches = {r["event_slug"]: r["match_number"] for r in rows if r["match_number"]}
    assert matches[MEX_ECU] == "79"
    assert matches[MEX_ECU + "-player-props"] == "79"


def test_discover_cached_returns_nonzero_with_a_gap(discover_cached, capsys):
    code, scope = discover_cached(
        BASE_EVENTS
        + [
            ev("fifwc-zzz-yyy-2026-06-20-player-props"),  # no base event, so no link
            ev("completely-unrelated-market"),
        ]
    )
    assert code == 1
    out = capsys.readouterr().out
    assert "Gap rows: 2" in out
    assert "Fixture event with no fixture link" in out
    assert [r["status"] for r in read_rows(scope)].count("gap") == 2


def test_discover_cached_refuses_incomplete_links_and_keeps_old_csv(discover_cached, capsys):
    cli.SCOPE_CSV.write_text("previous snapshot")
    code = discover_cached([ev(MEX_ECU, "MEX", "ECU", start="2026-07-01T01:00:00Z")])[0]
    assert code == 1
    assert cli.SCOPE_CSV.read_text() == "previous snapshot"
    assert "Snapshot not written" in capsys.readouterr().err


# Completeness gate


def test_gate_passes_when_every_fixture_links_once():
    rows = D.scope_rows(BASE_EVENTS, MANIFEST, FIXTURES)
    links = links_for(*BASE_EVENTS)
    assert D.gate_issues(BASE_EVENTS, rows, FIXTURES, links) == []


def test_gate_reports_missing_fixture():
    events = BASE_EVENTS[:4]
    rows = D.scope_rows(events, MANIFEST, FIXTURES)
    issues = D.gate_issues(events, rows, FIXTURES, links_for(*events))
    assert issues == ["base fixture events link to 4 distinct fixtures, expected 5"]


def test_gate_reports_match_number_linked_by_two_base_events():
    twin = ev("fifwc-ecu-mex-2026-07-01", "MEX", "ECU", start="2026-07-01T02:00:00Z")
    events = BASE_EVENTS + [twin]
    rows = D.scope_rows(events, MANIFEST, FIXTURES)
    issues = D.gate_issues(events, rows, FIXTURES, links_for(*events))
    assert issues == ["match numbers linked by more than one base event: [79]"]


def test_gate_refuses_a_market_shared_by_two_included_events():
    shared = {**mkt(), "conditionId": "0xabc"}
    events = [
        *BASE_EVENTS,
        ev("world-cup-winner", markets=[shared]),
        ev("world-cup-golden-boot-winner", markets=[shared, shared]),  # same event twice is fine
    ]
    rows = D.scope_rows(events, MANIFEST, FIXTURES)
    issues = D.gate_issues(events, rows, FIXTURES, links_for(*BASE_EVENTS))
    assert len(issues) == 1 and "conditionId" in issues[0]


# Gamma paging


@pytest.fixture
def gamma(tmp_path, monkeypatch):
    """Stub _request; the cache goes to tmp_path. Returns the list of requested offsets."""
    monkeypatch.setattr(D, "CACHE", tmp_path / "gamma_events.json")
    calls = []

    def install(page_for):
        def fake(url):
            query = urllib.parse.parse_qs(urllib.parse.urlparse(url).query)
            calls.append((query["closed"][0], int(query["offset"][0])))
            return page_for(query["closed"][0], int(query["offset"][0]))

        monkeypatch.setattr(D, "_request", fake)
        return calls

    return install


def _events(prefix, count):
    return [{"id": f"{prefix}{i}", "slug": f"{prefix}{i}"} for i in range(count)]


def test_fetch_events_stops_when_api_ignores_offset(gamma):
    same = _events("e", D.PAGE)  # full page, identical at every offset
    calls = gamma(lambda closed, offset: same)
    assert len(D.fetch_events(102232)) == D.PAGE
    assert len(calls) == 4  # two passes (closed true and false), each stops on the repeat page


def test_fetch_events_stops_on_empty_page(gamma):
    calls = gamma(lambda closed, offset: [])
    assert D.fetch_events(102232) == []
    assert len(calls) == 2


def test_fetch_events_pages_until_a_short_page_and_dedupes(gamma):
    everything = _events("e", 120)  # three pages per pass; both passes see the same events
    calls = gamma(lambda closed, offset: everything[offset : offset + D.PAGE])
    events = D.fetch_events(102232)
    assert len(events) == 120
    assert calls == [
        ("true", 0),
        ("true", 50),
        ("true", 100),
        ("false", 0),
        ("false", 50),
        ("false", 100),
    ]


def test_fetch_events_fails_after_max_pages_of_new_ids(gamma, monkeypatch):
    monkeypatch.setattr(D, "MAX_PAGES", 3)
    gamma(lambda closed, offset: _events(f"{closed}-{offset}-", D.PAGE))
    with pytest.raises(RuntimeError, match="after 3 pages"):
        D.fetch_events(102232)


def test_discover_cached_without_cache_is_usage_error(tmp_path, monkeypatch):
    monkeypatch.setattr(cli, "CACHE", tmp_path / "missing.json")
    with pytest.raises(SystemExit) as exc:
        cli.main(["discover", "--cached"])
    assert exc.value.code == 2


# Committed snapshot


def test_committed_scope_snapshot_covers_all_104_matches():
    with (REF / "world_cup_2026_scope.csv").open(newline="") as f:
        reader = csv.DictReader(f)
        assert reader.fieldnames == D.SCOPE_COLUMNS
        rows = list(reader)
    linked = {
        r["match_number"] for r in rows if r["status"] == "included" and r["scope"] == "fixture"
    }
    assert len(linked) == 104
    assert linked == {str(n) for n in range(1, 105)}
    assert {r["status"] for r in rows} <= {"included", "excluded", "gap"}
