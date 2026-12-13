import asyncio
from collections import Counter
from datetime import datetime
from html import unescape
import json
import logging
import re
from time import time
from urllib.parse import urljoin, urlsplit
from zoneinfo import ZoneInfo

from fastapi import HTTPException
from pydantic import ValidationError

from feeds import ApiError, name, normalized
from official_calendar import tournament
from own_source import OwnMatch, approved_cstv, cstv_final_score, identity, register_match


LOG = logging.getLogger("cs2")
DAY = 86400
BLAST_INDEX = "https://blast.tv/cs/tournaments?type=BLAST"
BLAST_PAGE = re.compile(r"https://blast\.tv/cs/tournaments/[-a-z0-9]+")
JSON_STRING = r'"(?:[^"\\]|\\.)*"'
LD = re.compile(r"""<script\b[^>]*\btype=["']application/ld\+json["'][^>]*>(.*?)</script>""",
                re.IGNORECASE | re.DOTALL)
BLAST_CHUNK = re.compile(r"__reactRouterContext\.streamController\.enqueue\((" + JSON_STRING + r")\)")
PGL_RECORD = re.compile(r"\{(?:leftTeam|leftTeamKey):")
JS_TOKEN = re.compile(rf'{JSON_STRING}|[{{}}]')
JS_VALUE = re.compile(rf'({JSON_STRING})|([A-Za-z]\w*)(?=\s*:)|(![01])')
PGL_SCRIPTS = re.compile(r'<script\b[^>]*\bsrc="(/_next/static/chunks/app/cs2/[-a-z0-9]+/page-[-a-z0-9]+\.js)"', re.I)
PGL_CHUNKS = re.compile(r'<script\b[^>]*\bsrc="(/_next/static/chunks/\d+-[a-f0-9]+\.js)"', re.I)
PGL_ARCHIVE_MODULE = re.compile(r"\b\w+=[\w$]+\((\d+)\),\w+=.{0,120}\.stage1Matches")
PGL_TEAM_DATA = re.compile(r'\{"logo":"(?:/images/CS2_events/teamsImages/)[^"]+","name":(' + JSON_STRING + r')\}')
ESL_TEAM_DATA = re.compile(r'<h3 class="elementor-image-box-title">\s*([^<]+?)\s*</h3>', re.I)
PGL_MAJOR = "PGL Major Singapore 2026"
ESL_REGIONALS = "ESL Challenger League Season 52 Regional Finals"
PGL_CELL = re.compile(r'<div class="po-cell(?: [^"]*)?" data-node="(QF[1-4]|SF[12]|F|TP)">')
PGL_TIME = re.compile(r'<div class="when"><span>([^<]+)</span><span>(\d\d:\d\d) ([A-Z]+)</span>')
PGL_SIDE = re.compile(r'<div class="nm">([^<]+)</div><div class="s">([^<]+)</div>')
PGL_RELAY = re.compile(r"""playcast\s+["'](https://[^"'\s]+)["']""", re.I)
PGL_ZONES = {"EET": "Europe/Bucharest", "EEST": "Europe/Bucharest", "SGT": "Asia/Singapore",
             "CET": "Europe/Warsaw", "CEST": "Europe/Warsaw", "UTC": "UTC", "GMT": "UTC"}
MAP_LABELS = {"dust2": "Dust2", "ancient": "Ancient", "inferno": "Inferno", "mirage": "Mirage",
              "nuke": "Nuke", "anubis": "Anubis", "cache": "Cache", "train": "Train",
              "overpass": "Overpass", "vertigo": "Vertigo"}
UNDECIDED_TEAM = re.compile(r"(?:tba|tbd|bye|unknown|team[12]|(?:stage|seed|qualifier)\d.*|"
                            r"(?:winner|loser)(?:of)?(?:match|quarterfinal|semifinal|round)?[a-z]{0,3}\d.*)")


def aware_time(value):
    try:
        stamp = datetime.fromisoformat(value)
        return stamp if stamp.tzinfo else None
    except (TypeError, ValueError):
        return None


def json_ld(page):
    for block in LD.findall(page):
        try:
            rows = json.loads(block)
        except ValueError:
            continue
        for row in rows if isinstance(rows, list) else [rows]:
            if isinstance(row, dict):
                yield row
                yield from (node for node in row.get("@graph", []) if isinstance(node, dict))


def blast_links(page):
    return {row["name"]: row["url"] for block in json_ld(page)
            for item in block.get("itemListElement", []) if isinstance(item, dict)
            and isinstance(row := item.get("item"), dict) and name(row).startswith("BLAST Premier ")
            and BLAST_PAGE.fullmatch(row.get("url", ""))}


def blast_dates(page, label, url):
    for row in json_ld(page):
        if row.get("@type") != "SportsEvent" or normalized(name(row)) != normalized(label):
            continue
        start, end = (aware_time(row.get(key)) for key in ("startDate", "endDate"))
        if start and end and start.date() <= end.date():
            return tournament(label, "1", start.date(), end.date(), url)


def fixture(event, slug, when, teams, format_, stage, *, url=None, relay=None, stream=None,
            status="scheduled", scores=None, maps=None):
    format_match = re.fullmatch(r"BO([135])", str(format_).upper())
    if not (when and format_match and all(teams)):
        return None
    keys = [normalized(team) for team in teams]
    if not all(keys) or keys[0] == keys[1] or any(UNDECIDED_TEAM.fullmatch(key) for key in keys):
        return None
    try:
        entry = OwnMatch(slug=slug, tournament=event["event"], tier=event["tier"], best_of=int(format_match[1]),
                         starts_at=when, teams=teams, stage=stage[:100],
                         official_page=url or event["official_url"], cstv_url=approved_cstv(relay), stream=stream)
    except ValidationError:
        return None
    return entry, status, scores, maps or []


def parse_blast(page, event, label):
    values = []
    for chunk in BLAST_CHUNK.findall(page):
        for line in json.loads(chunk).splitlines():
            if line.startswith("[") or re.match(r"^P\d+:\[", line):
                values.extend(json.loads(line if line.startswith("[") else line.split(":", 1)[1]))

    def get(index):
        return values[index] if type(index) is int and 0 <= index < len(values) else None

    def fields(row):
        return {key: get(value) for ref, value in row.items()
                if re.fullmatch(r"_\d+", ref) and isinstance(key := get(int(ref[1:])), str)
                } if isinstance(row, dict) else {}

    seen = set()
    for row in values:
        if not isinstance(row, dict):
            continue
        group = fields(row)
        if group.get("parentTournamentName") != label or not isinstance(group.get("matches"), list):
            continue
        for index in group["matches"]:
            match = fields(get(index))
            uid = match.get("uuid", "")
            if not isinstance(uid, str) or not re.fullmatch(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}", uid):
                continue
            slug = "b-" + uid.replace("-", "")
            if slug in seen:
                continue
            teams = tuple(name(fields(match.get(key))) for key in ("teamA", "teamB"))
            stage = " · ".join(filter(None, (name(group.get("label")), name(match))))
            status = ("finished" if match.get("isCompleted") is True else "live" if match.get("isLive") is True
                      else "scheduled")
            maps = [fields(get(index)) for index in match.get("maps") or []]
            result = fixture(
                event, slug, aware_time(match.get("timeOfSeries")), teams, match.get("type"), stage,
                url=event["official_url"], stream="https://www.twitch.tv/blastpremier", status=status,
                scores=[match.get("teamAScore"), match.get("teamBScore")],
                maps=[(row.get("name"), [row.get("teamAScore"), row.get("teamBScore")])
                      for row in maps if aware_time(row.get("matchEndedTime"))],
            )
            if result:
                seen.add(slug)
                yield result


def pgl_objects(script):
    for start in PGL_RECORD.finditer(script):
        depth = 1
        for token in JS_TOKEN.finditer(script, start.start() + 1):
            depth += (token[0] == "{") - (token[0] == "}")
            if depth == 0:
                source = script[start.start():token.end()]
                try:
                    yield json.loads(JS_VALUE.sub(
                        lambda item: item[1] or (f'"{item[2]}"' if item[2] else
                                                 "true" if item[3] == "!0" else "false"), source))
                except ValueError:
                    pass
                break


def parse_pgl(script, page, event, *, archive=False):
    relays = list(dict.fromkeys(url for raw in PGL_RELAY.findall(unescape(page) + script)
                                if (url := approved_cstv(raw))))
    for row in pgl_objects(script):
        zone = PGL_ZONES.get(row.get("timeZone"))
        if not zone:
            continue
        try:
            when = datetime.strptime(f"{row['date']} {row['time']}", "%d.%m.%Y %H:%M").replace(tzinfo=ZoneInfo(zone))
        except (KeyError, ValueError):
            continue
        sides = (name(row.get("leftTeam")), name(row.get("rightTeam")))
        stage = name(row.get("round"))
        slot = row.get("matchId") or stage or "|".join(sorted(sides))
        if archive:
            slot = f"{when.date()}|{slot}"
        slug = identity(f"{event['event']}|{slot}|{'|'.join(sorted(map(normalized, sides)))}", "p-")
        stream = row.get("stream")
        # The organizer uses "main" and "secondary" for the A/B broadcast.
        relay = row.get("cstvUrl")
        if not relay and len(relays) == 2 and stream in ("main", "secondary"):
            relay = relays[int(stream == "secondary")]
        if not relay and len(relays) == 1 and stream == "main":
            relay = relays[0]
        status = {"end": "finished", "live": "live", "cancelled": "cancelled",
                  "postponed": "postponed"}.get(row.get("status"), "scheduled")
        result = fixture(
            event, slug, when, sides, row.get("format"), stage, relay=relay,
            stream={"main": "https://www.twitch.tv/pgl", "secondary": "https://www.twitch.tv/pgl_cs2"}.get(stream),
            status=status, scores=[row.get("leftScore"), row.get("rightScore")],
            maps=[(item.get("map"), [item.get("leftScore"), item.get("rightScore")])
                  for item in row.get("maps") or [] if isinstance(item, dict)],
        )
        if result:
            yield result


def parse_pgl_bracket(page, event):
    cells = PGL_CELL.split(page)
    aliases = {"SF1": "pgl-singapore-semi-navi", "SF2": "pgl-singapore-semi-furia",
               "F": "pgl-singapore-final", "TP": "pgl-singapore-third"}
    stages = {"QF": "Четвертьфинал", "SF": "Полуфинал", "F": "Гранд-финал", "TP": "Матч за 3-е место"}
    for node, body in zip(cells[1::2], cells[2::2]):
        clock = PGL_TIME.search(body)
        sides = PGL_SIDE.findall(body)[:2]
        if not clock or len(sides) != 2 or clock[3] not in PGL_ZONES:
            continue
        try:
            year = event["ends_on"][:4]
            when = datetime.strptime(f"{clock[1]} {year} {clock[2]}", "%B %d %Y %H:%M")
            when = when.replace(tzinfo=ZoneInfo(PGL_ZONES[clock[3]]))
        except ValueError:
            continue
        teams = tuple(unescape(side[0]) for side in sides)
        scores = [int(score) if score.isascii() and score.isdigit() else None for _, score in sides]
        complete = all(point is not None for point in scores) and max(scores) == (3 if node == "F" else 2)
        slot = aliases.get(node) if event["event"] == "PGL Major Singapore 2026" else None
        result = fixture(
            event, slot or identity(f"{event['id']}|{node}", "p-"), when, teams,
            "BO5" if node == "F" else "BO3", stages[node[:2]], stream="https://www.twitch.tv/pgl",
            scores=scores, status="finished" if complete else "scheduled",
        )
        if result:
            yield result


def parse_public_schedule(page, event, *, shared=False):
    """Read timestamped SportsEvent fixtures when an organizer publishes structured data."""
    def matches(row, parent=""):
        if row.get("@type") != "SportsEvent":
            return
        declared_parent = name(row.get("superEvent"))
        children = row.get("subEvent") or []
        for child in ([children] if isinstance(children, dict) else children):
            if isinstance(child, dict):
                yield from matches(child, name(row) or parent)
        competitors = row.get("competitor") or [row.get("homeTeam"), row.get("awayTeam")]
        when = aware_time(row.get("startDate"))
        if (not isinstance(competitors, list) or len(competitors) != 2 or not when
                or (shared or declared_parent) and normalized(declared_parent or parent) != normalized(event["event"])):
            return
        teams = tuple(name(row) for row in competitors)
        stage = name(row)
        format_ = re.search(r"\bBO[135]\b", f"{stage} {row.get('description', '')}", re.I)
        if not format_:
            return
        slot = row.get("@id") or row.get("identifier") or f"{stage}|{'|'.join(sorted(teams))}"
        status = {"EventCancelled": "cancelled", "EventPostponed": "postponed"}.get(
            str(row.get("eventStatus", "")).rsplit("/", 1)[-1], "scheduled")
        result = fixture(event, identity(f"{event['id']}|{slot}", "s-"), when, teams,
                         format_[0], stage, status=status)
        if result:
            yield result

    for row in json_ld(page):
        yield from matches(row)


class OfficialFixtures:
    def __init__(self, bot):
        self.bot = bot
        self.session = bot.feeds.session
        self.blast = json.loads(bot.db.get_meta("official_blast_calendar") or "{}")
        self.rosters = json.loads(bot.db.get_meta("official_rosters") or "{}")
        self.pgl_scripts = {}
        self.pgl_archive_loaded = set()
        self.after = {}

    async def discover_blast(self, stamp):
        if stamp < self.after.get(BLAST_INDEX, 0):
            return
        self.after[BLAST_INDEX] = stamp + 1800
        try:
            page = await self.session.text("BLAST", BLAST_INDEX)
            urls = blast_links(page)
            if not urls:
                raise ValueError("Empty BLAST catalog")
            # The index shows upcoming events first. Known and finished entries retain their dates.
            unresolved = [(label, url) for label, url in list(urls.items())[:10]
                          if url not in self.blast or self.blast[url]["ends"] >= stamp - 2 * DAY]
            for label, url in unresolved:
                try:
                    overview = await self.session.text("BLAST", url)
                    if event := blast_dates(overview, label, url):
                        self.blast[url] = event
                except ApiError as exc:
                    LOG.info("Календарь BLAST · %s.", exc)
            self.bot.db.set_meta("official_blast_calendar", json.dumps(self.blast))
            self.after[BLAST_INDEX] = stamp + 21600
        except (ApiError, ValueError) as exc:
            LOG.info("Календарь BLAST · %s.", exc)
            if isinstance(exc, ApiError) and exc.retry_after:
                self.after[BLAST_INDEX] = stamp + max(1800, exc.retry_after)

    def calendar(self):
        rows = self.bot.official_stages + [row for events in self.bot.cct_stages.values() for row in events]
        static_aliases = {
            "BLAST Premier Bounty S1 2027": "BLAST Bounty Winter 2027",
            "BLAST Premier Open Singapore 2027": "BLAST Open Singapore 2027",
        }
        by_name = {event["event"]: event for event in rows}
        for label, event in ((row["event"], row) for row in self.blast.values()):
            original = by_name.get(static_aliases.get(label, label))
            if original:
                by_name[original["event"]] = {**original, "official_url": event["official_url"],
                                              "starts": min(original["starts"], event["starts"]),
                                              "ends": max(original["ends"], event["ends"]),
                                              "fixture_label": label, "fixture_url": event["official_url"] + "/match"}
            else:
                by_name[label] = {**event, "fixture_label": label, "fixture_url": event["official_url"] + "/match"}
        return [{**event, "teams": self.rosters.get(event["id"], event["teams"])} for event in by_name.values()]

    async def pgl_script(self, url):
        if url not in self.pgl_scripts:
            self.pgl_scripts[url] = await self.session.text("PGL", url)
            if len(self.pgl_scripts) > 12:
                del self.pgl_scripts[next(iter(self.pgl_scripts))]
        return self.pgl_scripts[url]

    def store_roster(self, event, names):
        teams = {}
        for label in names:
            key = normalized(label)
            if key and not UNDECIDED_TEAM.fullmatch(key):
                teams[identity(label, "ot")] = {"id": identity(label, "ot"), "name": label}
        roster = sorted(teams.values(), key=lambda item: item["name"].casefold())
        if roster and self.rosters.get(event["id"]) != roster:
            self.rosters[event["id"]] = roster
            self.bot.db.set_meta("official_rosters", json.dumps(self.rosters))

    async def load_major_archive(self, url, page, script, event, stamp):
        module = PGL_ARCHIVE_MODULE.search(script)
        if not module:
            return
        chunk = next((path for path in PGL_CHUNKS.findall(page)
                      if path.rsplit("/", 1)[-1].startswith(module[1] + "-")), None)
        if not chunk or chunk in self.pgl_archive_loaded:
            return
        data = await self.pgl_script(urljoin(url, chunk))
        rows = [(entry, status, scores, maps)
                for entry, status, scores, maps in parse_pgl(data, page, event, archive=True)
                if event["starts"] <= entry.starts_at.timestamp() <= event["ends"]]
        finished = [row for row in rows if row[1] == "finished" and row[0].starts_at.timestamp() < stamp]
        if not finished:
            return
        for entry, status, scores, maps in finished:
            self.save(entry, status, scores, maps, stamp)
        self.store_roster(event, (team for entry, *_ in rows for team in entry.teams))
        self.pgl_archive_loaded.add(chunk)
        LOG.info("Архив PGL · %s · %d завершённых матчей, %d команд.", event["event"], len(finished),
                 len(self.rosters[event["id"]]))

    async def fetch(self, url, events, stamp):
        try:
            page = await self.session.text("Расписание организатора", url)
            script = ""
            if urlsplit(url).hostname == "www.pglesports.com" and (chunk := PGL_SCRIPTS.search(page)):
                script = await self.pgl_script(urljoin(url, chunk[1]))
            count = Counter()
            for event in events:
                if event.get("fixture_label"):
                    rows = parse_blast(page, event, event["fixture_label"])
                elif urlsplit(url).hostname == "www.pglesports.com":
                    if event["event"] == PGL_MAJOR:
                        try:
                            await self.load_major_archive(url, page, script, event, stamp)
                        except ApiError as exc:
                            LOG.info("Архив PGL · %s.", exc)
                    else:
                        self.store_roster(event, (json.loads(row) for row in PGL_TEAM_DATA.findall(script)))
                    rows = list(parse_pgl(script, page, event)) or list(parse_pgl_bracket(page, event))
                else:
                    if event["event"] == ESL_REGIONALS:
                        self.store_roster(event, (unescape(team) for team in ESL_TEAM_DATA.findall(page)))
                    rows = parse_public_schedule(page, event, shared=len(events) > 1 or event["event"].startswith("CCT "))
                for entry, status, score, maps in rows:
                    if event["starts"] - DAY <= entry.starts_at.timestamp() < event["ends"] + DAY:
                        change = self.save(entry, status, score, maps, stamp)
                        count["valid"] += 1
                        if change:
                            count[change] += 1
            LOG.info("Расписание · %s · подтверждено %d, новых %d, обновлено %d.",
                     url, count["valid"], count["added"], count["updated"])
        except (ApiError, HTTPException, ValueError, TypeError) as exc:
            LOG.info("Расписание · %s · %s.", url, type(exc).__name__)
            if isinstance(exc, ApiError) and exc.retry_after:
                self.after[url] = max(self.after[url], stamp + exc.retry_after)

    async def cycle(self):
        stamp = int(time())
        await self.discover_blast(stamp)
        self.bot.stages = self.calendar()
        active = {match["tournament"] for match in self.bot.db.matches(stamp - 7 * 3600, stamp + 600)
                  if match["status"] in ("scheduled", "live")}
        pages = {}
        for event in self.bot.stages:
            upcoming_pgl = (urlsplit(event["official_url"]).hostname == "www.pglesports.com"
                            and stamp < event["starts"] <= stamp + 90 * DAY)
            if not upcoming_pgl and (event["starts"] > stamp + 7 * DAY or event["ends"] < stamp - 2 * DAY):
                continue
            url = event.get("fixture_url") or event["official_url"]
            if event["event"].startswith("CCT "):
                url = "https://cctour.gg/cs2/"
            if stamp >= self.after.get(url, 0) and urlsplit(url).scheme == "https":
                pages.setdefault(url, []).append(event)
        for url, events in pages.items():
            if any(row["id"] in active for row in events):
                delay = 60
            else:
                delay = 300 if any(row["starts"] <= stamp + DAY for row in events) else 1800
                if all(row["starts"] > stamp + 7 * DAY for row in events):
                    delay = 21600
            self.after[url] = stamp + delay
        await asyncio.gather(*(self.fetch(url, events, stamp) for url, events in pages.items()))
        self.bot.stages = self.calendar()

    def save(self, entry, status, scores, maps, stamp):
        starts = int(entry.starts_at.timestamp())
        needed = entry.best_of // 2 + 1
        valid_series = (scores is not None and len(scores) == 2
                        and all(type(point) is int and 0 <= point <= needed for point in scores))
        if status in ("live", "finished") and starts > stamp:
            return None
        if status == "scheduled" and starts < stamp - 7 * 3600:
            return None
        if status == "finished" and (not valid_series or max(scores) != needed or scores[0] == scores[1]):
            return None
        if status == "live" and (not valid_series or max(scores) >= needed):
            scores = None
        db = self.bot.db
        key = "o-" + entry.slug
        match = db.match(key)
        old_teams = tuple(normalized(team["name"]) for team in match["teams"]) if match else ()
        new_teams = tuple(map(normalized, entry.teams))
        if old_teams and old_teams == new_teams[::-1]:
            scores = scores[::-1] if scores else None
            maps = [(label, points[::-1]) for label, points in maps]
        replaced = bool(old_teams and old_teams not in (new_teams, new_teams[::-1]))
        if replaced:
            # A published seed can change before play, while subscribers keep the series ID.
            if match["status"] not in ("scheduled", "postponed") or any(game["finished"] for game in match["games"]):
                return None
        if match and status == "finished" and match.get("cstv_url") and match["status"] == "live":
            # Give an active CSTV reader time to deliver the delayed final rounds.
            if stamp - match["provider_updated"] < 300:
                return None
        with db.atomic():
            if not match:
                match = register_match(self.bot, entry)
                added = True
            else:
                added = False
            updated = {**match, "sources": {**match["sources"], "Организатор": str(entry.official_page)}}
            if match["status"] in ("scheduled", "postponed") and not any(game["finished"] for game in match["games"]):
                updated.update(starts=starts, stage=entry.stage, status=status)
                if replaced:
                    updated["teams"] = [{"id": identity(label, "ot"), "name": label} for label in entry.teams]
            if not match.get("cstv_url") and entry.cstv_url:
                updated["cstv_url"] = str(entry.cstv_url)
            if status == "finished" and match["status"] != "finished":
                updated.update(status="finished", scores=scores,
                               winner=updated["teams"][int(scores[1] > scores[0])]["id"])
            if status == updated["status"] == "live" and not updated.get("cstv_url") and not match.get("gsi"):
                previous = match.get("scores") or [0, 0]
                if scores and all(score >= old for score, old in zip(scores, previous)):
                    updated["scores"] = scores
            if status in ("live", "finished") and scores and updated.get("scores") == scores:
                if status == "finished" or not updated.get("cstv_url") and not match.get("gsi"):
                    self.merge_maps(updated, maps, scores)
            if updated != match:
                updated["provider_updated"] = stamp
                db.save_match(updated)
                return "added" if added else "updated"
            return "added" if added else None

    @staticmethod
    def merge_maps(match, maps, scores):
        if len(maps) != sum(scores) or len(maps) > len(match["games"]):
            return
        completed = Counter()
        confirmed = []
        for label, points in maps:
            key = name(label).lower().removeprefix("de_")
            if (not key or len(points) != 2 or not all(type(point) is int and 0 <= point <= 100 for point in points)
                    or not cstv_final_score(points)):
                return
            winner = int(points[1] > points[0])
            completed[winner] += 1
            confirmed.append((MAP_LABELS.get(key, key.capitalize()), points, match["teams"][winner]["id"]))
        if [completed[0], completed[1]] != scores:
            return
        games = [dict(game) for game in match["games"]]
        for game, (label, points, winner) in zip(games, confirmed):
            if game["finished"] and (game["scores"] != points or normalized(game["name"]) != normalized(label)):
                return
            game.update(name=label, scores=points, finished=True, winner=winner)
        match["games"] = games
