"""Catalogue of one Polymarket tag: Gamma paging, fixture links, and scope classification.

The classifiers are pure. Only fetch_events touches the network, and it caches the raw events.
"""

import json
import re
import urllib.parse
from collections import defaultdict
from datetime import datetime, timedelta
from pathlib import Path

from .http import _request

ROOT = Path(__file__).resolve().parents[2]
CACHE = ROOT / "data" / "catalog" / "gamma_events.json"
GAMMA = "https://gamma-api.polymarket.com"
PAGE = 50  # Gamma answers HTTP 406 to larger pages without gzip
MAX_PAGES = 100  # 5,000 events; the tag holds about 1,200
BASE_SLUG = re.compile(r"^fifwc-[a-z]+-[a-z]+-\d{4}-\d{2}-\d{2}$")
SUFFIXED_SLUG = re.compile(r"^(fifwc-[a-z]+-[a-z]+-\d{4}-\d{2}-\d{2})-")
SCOPE_COLUMNS = [
    "event_slug",
    "series_slug",
    "status",
    "scope",
    "reason",
    "match_number",
    "markets",
    "unresolved_markets",
    "non_binary_settlements",
    "volume_contracts",
]


def fetch_events(tag_id: int) -> list[dict]:
    """Every event under the tag, open and closed, de-duplicated by id. The raw list is cached.

    A pass stops at a short page or at a page with no ids it has not seen, so an API that ignores
    offset ends the pass. A pass still finding new ids after MAX_PAGES is an error.
    """
    by_id: dict[str, dict] = {}
    for closed in ("true", "false"):
        seen: set[str] = set()
        for offset in range(0, MAX_PAGES * PAGE, PAGE):
            query = urllib.parse.urlencode(
                {"tag_id": tag_id, "closed": closed, "limit": PAGE, "offset": offset}
            )
            page = _request(f"{GAMMA}/events?{query}")
            fresh = {event["id"]: event for event in page if event["id"] not in seen}
            seen.update(fresh)
            by_id.update(fresh)
            if len(page) < PAGE or not fresh:
                break
        else:
            raise RuntimeError(
                f"Gamma events (closed={closed}) still returned new ids after {MAX_PAGES} pages"
            )
    events = list(by_id.values())
    CACHE.parent.mkdir(parents=True, exist_ok=True)
    CACHE.write_text(json.dumps(events))
    return events


# Gamma's startTime is an hour early for two Mexico City matches (FIFA matches 79 and 92). A pair of
# teams never meets twice within days, so a few hours of slack cannot link the wrong fixture.
KICKOFF_TOLERANCE = timedelta(hours=3)


def _utc(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def fixture_links(events: list[dict], fixtures: list[dict], aliases: dict) -> dict[str, int]:
    """Map event slug to match_number for every linked fixture event.

    A base event links to the fixture with the same unordered pair of team codes (Gamma
    abbreviations, upper-cased and aliased to FIFA codes) whose kickoff is within KICKOFF_TOLERANCE
    of the event's startTime. A suffixed event such as `<base>-player-props` inherits its base
    event's match.
    """
    by_pair = defaultdict(list)
    for f in fixtures:
        pair = frozenset((f["home_code"], f["away_code"]))
        by_pair[pair].append((_utc(f["kickoff_utc"]), int(f["match_number"])))
    links = {}
    for event in events:
        slug = event["slug"]
        teams = event.get("teams") or []
        if not BASE_SLUG.match(slug) or "startTime" not in event or len(teams) != 2:
            continue
        codes = frozenset(
            aliases.get(t["abbreviation"].upper(), t["abbreviation"].upper()) for t in teams
        )
        start = _utc(event["startTime"])
        near = [n for kickoff, n in by_pair[codes] if abs(kickoff - start) <= KICKOFF_TOLERANCE]
        if len(near) == 1:
            links[slug] = near[0]
    base = dict(links)
    for event in events:
        suffixed = SUFFIXED_SLUG.match(event["slug"])
        if suffixed and suffixed.group(1) in base:
            links[event["slug"]] = base[suffixed.group(1)]
    return links


def _matches(match: dict, event: dict) -> bool:
    if "series_slug" in match and event.get("seriesSlug") != match["series_slug"]:
        return False
    if "slug_regex" in match and not re.search(match["slug_regex"], event["slug"]):
        return False
    if "fee_type" in match and not any(
        m.get("feeType") in match["fee_type"] for m in event.get("markets", [])
    ):
        return False
    return True


def classify_event(event: dict, manifest: dict, links: dict) -> tuple[str, str, str]:
    """Return (status, scope, reason). Order: per-slug override, fixture series, then rules."""
    slug = event["slug"]
    override = manifest["event_overrides"].get(slug)
    if override:
        return override["status"], override["scope"], override["reason"]
    if event.get("seriesSlug") == manifest["fixture_series_slug"]:
        if slug in links:
            return "included", "fixture", "Official FIFA fixture"
        return "gap", "unclassified", "Fixture event with no fixture link"
    for rule in manifest["rules"]:
        if _matches(rule["match"], event):
            return rule["status"], rule["scope"], rule["reason"]
    return "gap", "unclassified", "No rule matches"


def _binary(prices: str) -> bool:
    return sorted(float(p) for p in json.loads(prices)) == [0.0, 1.0]


def scope_rows(events: list[dict], manifest: dict, fixtures: list[dict]) -> list[dict]:
    """One snapshot row per event, sorted by slug. Settlement checks cover resolved markets only."""
    links = fixture_links(events, fixtures, manifest["team_code_aliases"])
    rows = []
    for event in events:
        status, scope, reason = classify_event(event, manifest, links)
        markets = event.get("markets") or []
        resolved = [m for m in markets if m.get("umaResolutionStatus") == "resolved"]
        rows.append(
            {
                "event_slug": event["slug"],
                "series_slug": event.get("seriesSlug") or "",
                "status": status,
                "scope": scope,
                "reason": reason,
                "match_number": links.get(event["slug"], ""),
                "markets": len(markets),
                "unresolved_markets": len(markets) - len(resolved),
                "non_binary_settlements": sum(
                    not _binary(m.get("outcomePrices") or "[]") for m in resolved
                ),
                "volume_contracts": round(event.get("volume") or 0, 2),
            }
        )
    return sorted(rows, key=lambda r: r["event_slug"])


def gate_issues(
    events: list[dict], rows: list[dict], fixtures: list[dict], links: dict
) -> list[str]:
    """Reasons the snapshot must not be written. Empty means the catalogue is safe to publish."""
    issues = []
    numbers = [
        links[e["slug"]] for e in events if BASE_SLUG.match(e["slug"]) and e["slug"] in links
    ]
    if len(set(numbers)) != len(fixtures):
        issues.append(
            f"base fixture events link to {len(set(numbers))} distinct fixtures, "
            f"expected {len(fixtures)}"
        )
    if len(numbers) != len(set(numbers)):
        duplicated = sorted({n for n in numbers if numbers.count(n) > 1})
        issues.append(f"match numbers linked by more than one base event: {duplicated}")
    included = {r["event_slug"] for r in rows if r["status"] == "included"}
    owners = defaultdict(set)
    for event in events:
        if event["slug"] in included:
            for market in event.get("markets") or []:
                if market.get("conditionId"):
                    owners[market["conditionId"]].add(event["slug"])
    shared = {cid: sorted(slugs) for cid, slugs in owners.items() if len(slugs) > 1}
    if shared:
        example = next(iter(shared.values()))
        issues.append(
            f"{len(shared)} conditionId(s) appear in more than one included event, e.g. {example}"
        )
    return issues
