import asyncio
from datetime import datetime, timedelta, timezone
import re
from urllib.parse import urlencode, urlsplit

import requests


PANDA = "https://api.pandascore.co"
GG = "https://ggscore.net/api/v2"
CITO = "https://api.citoapi.com/api/v1/cs2"
SIDES = ("counter_terrorists", "terrorists")
STATUS = {"not_started": "scheduled", "upcoming": "scheduled", "running": "live",
          "finished": "finished", "canceled": "cancelled", "cancelled": "cancelled",
          "postponed": "postponed"}
TIERS = {"s": "1", "a": "2", "b": "2"}


class ApiError(Exception):
    def __init__(self, service, status, retry_after=0):
        self.status = status
        self.retry_after = retry_after
        super().__init__(f"{service}: HTTP {status}")


class HttpClient:
    def __init__(self):
        self.limit = asyncio.Semaphore(5)

    async def request(self, service, url, *, payload=None, params=None, headers=None, timeout=20,
                      conditional=False):
        headers = {"Accept": "application/json", "User-Agent": "CS2-Telegram-Bot/1.0", **(headers or {})}
        method = "GET" if payload is None else "POST"
        async with self.limit:
            return await asyncio.to_thread(self._fetch, service, method, url, payload, params, headers,
                                           timeout, False, conditional)

    async def text(self, service, url):
        async with self.limit:
            return await asyncio.to_thread(self._fetch, service, "GET", url, None, None, {}, 12, True)

    @staticmethod
    def _fetch(service, method, url, payload, params, headers, timeout, plain=False, conditional=False):
        try:
            with requests.request(method, url, json=payload, params=params, headers=headers, timeout=timeout) as response:
                if conditional and response.status_code == 304:
                    return None, response.headers.get("ETag")
                if response.status_code >= 400:
                    retry = 0
                    if value := response.headers.get("Retry-After"):
                        retry = int(value) if value.isdigit() else 0
                    if service == "Telegram" and response.status_code == 429:
                        try:
                            retry = response.json().get("parameters", {}).get("retry_after", retry)
                        except ValueError:
                            pass
                    raise ApiError(service, response.status_code, retry)
                if conditional:
                    return response.json(), response.headers.get("ETag")
                return response.content.decode("utf-8") if plain else response.json()
        except (requests.RequestException, ValueError):
            raise ApiError(service, 0) from None


def timestamp(value):
    try:
        parsed = datetime.fromisoformat(value)
        return int((parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)).timestamp())
    except (ValueError, TypeError):
        return 0


def name(value, fallback=""):
    if isinstance(value, dict):
        value = value.get("name") or value.get("title")
    return value.strip()[:100] if isinstance(value, str) and value.strip() else fallback


def normalized(value):
    return "".join(char for char in value.casefold() if char.isalnum())


def teams_key(match):
    return tuple(sorted(normalized(team["name"]) for team in match["teams"]))


def group_id(tournament, series):
    if series.get("id") or tournament.get("serie_id"):
        return "s" + str(series.get("id") or tournament["serie_id"])
    return "t" + str(tournament["id"]) if tournament.get("id") else ""


def event_name(tournament, series, league):
    league_name, season = name(league), name(series.get("full_name"))
    if league_name and season and normalized(league_name) not in normalized(season):
        return f"{league_name} {season}"
    return season or league_name or name(tournament, "Турнир CS2")


def parse_tournament(raw):
    series, league = raw.get("serie") or {}, raw.get("league") or {}
    tier = TIERS.get(raw.get("tier"))
    if not tier or not raw.get("id"):
        return None
    return {
        "id": group_id(raw, series), "event": event_name(raw, series, league), "tier": tier,
        "starts": timestamp(raw.get("begin_at")), "ends": timestamp(raw.get("end_at")),
        "stage_id": str(raw["id"]),
        "teams": [{"id": str(team["id"]), "name": name(team, "Команда")}
                  for team in raw.get("teams") or [] if team.get("id")],
    }


def score_for(rows, team_ids, score_key):
    by_id = {}
    for row in rows:
        team = row.get("team")
        key = row.get("team_id") or (team.get("id") if isinstance(team, dict) else team) or row.get("id")
        by_id[str(key)] = row.get(score_key)
    values = [by_id.get(team_id) for team_id in team_ids]
    return values if all(type(value) is int and value >= 0 for value in values) else None


def panda_game(raw, position=None, team_ids=()):
    winner = raw.get("winner_id") or (raw.get("winner") or {}).get("id")
    status = raw.get("status")
    return {
        "id": str(raw.get("id") or ""), "number": raw.get("position") or position,
        "name": name(raw.get("map")), "winner": str(winner) if winner else None,
        "finished": raw.get("finished") is True or status in ("finished", "completed"),
        "scores": score_for(raw.get("rounds_score") or [], team_ids, "score") if len(team_ids) == 2 else None,
    }


def parse_panda(raw):
    starts = timestamp(raw.get("begin_at") or raw.get("scheduled_at"))
    if not starts:
        return None
    teams = [side.get("opponent") or {} for side in raw.get("opponents") or []][:2]
    teams.extend({} for _ in range(2 - len(teams)))
    stream = next((item.get("raw_url") for item in raw.get("streams_list", [])
                   if (item.get("raw_url") or "").startswith("https://")), None)
    tournament = raw.get("tournament") or {}
    league = raw.get("league") or {}
    series = raw.get("serie") or {}
    event = event_name(tournament, series, league)
    stage = name(tournament)
    ids = [str(team.get("id") or "") for team in teams]
    games = [panda_game(game, index, ids)
             for index, game in enumerate(raw.get("games", []), 1) if game.get("id")]
    games.sort(key=lambda game: game["number"])
    return {
        "id": "p" + str(raw["id"]), "starts": starts, "ends": timestamp(raw.get("end_at")), "teams": [
            {"id": key, "name": name(team, "Команда" if key else "Соперник уточняется")}
            for key, team in zip(ids, teams)
        ],
        "event": event, "stage": stage if normalized(stage) != normalized(event) else "",
        "event_alias": name(series.get("full_name")) or name(league) or name(tournament, "Турнир CS2"),
        "tournament": group_id(tournament, series), "stage_id": str(tournament.get("id") or ""),
        "tier": TIERS.get(tournament.get("tier")),
        "bo": raw.get("number_of_games"), "status": STATUS.get(raw.get("status"), "scheduled"),
        "stream": stream, "scores": score_for(raw.get("results") or [], ids, "score") if all(ids) else None,
        "winner": str(raw["winner_id"]) if raw.get("winner_id") else None,
        "provider_updated": timestamp(raw.get("modified_at")),
        "games": games,
        "sources": {"PandaScore": "https://pandascore.co/"},
    }


def parse_gg(raw):
    starts = timestamp(raw.get("play_at"))
    teams = [name(raw.get(side)) for side in ("team1", "team2")]
    if not starts or not all(teams):
        return None
    best_of = re.fullmatch(r"bo([1-9])", name(raw.get("match_kind")).lower())
    stars = raw.get("stars")
    return {
        "id": "g" + str(raw["id"]), "starts": starts, "status": "scheduled",
        "teams": [{"id": normalized(team), "name": team} for team in teams],
        "event": name(raw.get("event"), "Турнир CS2"), "stage": "",
        "bo": int(best_of[1]) if best_of else None, "stream": None,
        "scores": None, "winner": None, "games": [], "stars": stars if type(stars) is int else 0,
        "sources": {"GGScore": "https://ggscore.net/matches/upcoming"},
    }


class Feeds:
    def __init__(self, session, panda_key, gg_key, cito_key=None):
        self.session = session
        self.panda_key = panda_key
        self.gg_key = gg_key
        self.cito_key = cito_key
        self.cito_cache = {}

    async def panda(self, path, *, timeout=20, **params):
        return await self.session.request("PandaScore", PANDA + path, params=params,
                                          headers={"Authorization": "Bearer " + self.panda_key}, timeout=timeout)

    async def fixtures(self, state, **params):
        rows = await self.panda("/csgo/matches/" + state, **{
            "page[size]": 100, "filter[videogame_title]": "cs-2", **params,
        })
        return [match for raw in rows if (match := parse_panda(raw))]

    async def gg_schedule(self, start, end):
        found = []
        for page in range(1, 4):
            response = await self.session.request("GGScore", GG + "/upcoming_matches", params={
                "limit": 100, "page": page, "played_from": start, "played_to": end,
            }, headers={"X-API-Key": self.gg_key})
            found.extend(match for raw in response["data"] if (match := parse_gg(raw)))
            if page >= response["meta"]["pages"]:
                break
        return found

    async def past_for(self, team_id, lower_bound):
        return await self.fixtures("past", sort="-begin_at", **{
            "filter[opponent_id]": team_id, "range[begin_at]": lower_bound,
        })

    async def tournaments(self, status, **params):
        page = 1
        while True:
            rows = await self.panda("/csgo/tournaments/" + status, **{
                "filter[videogame_title]": "cs-2", "filter[tier]": "s,a,b",
                "page[size]": 100, "page[number]": page, **params,
            })
            yield rows
            if len(rows) < 100:
                return
            page += 1

    async def valve_snapshot(self, today):
        year = today.year
        repository = "ValveSoftware/counter-strike_regional_standings"
        directory = "https://api.github.com/repos/ValveSoftware/counter-strike_regional_standings/contents/live"
        try:
            entries = await self.session.request("GitHub", f"{directory}/{year}")
        except ApiError as exc:
            if exc.status not in (403, 404, 429):
                raise
            entries = []
        files = [entry for entry in entries if entry["name"].startswith("standings_global_")]
        if files:
            latest = max(files, key=lambda entry: entry["name"])
            return await self.session.text("Valve", latest["download_url"])
        monday = today - timedelta(days=today.weekday())
        for week in range(8):
            date = monday - timedelta(weeks=week)
            url = f"https://raw.githubusercontent.com/{repository}/main/live/{date.year}/standings_global_{date:%Y_%m_%d}.md"
            try:
                return await self.session.text("Valve", url)
            except ApiError as exc:
                if exc.status != 404:
                    raise
        return ""

    async def valve_rankings(self, today):
        contents = await self.valve_snapshot(today)
        ranks = {}
        for line in contents.splitlines():
            fields = [field.strip() for field in line.strip().split("|")]
            if len(fields) >= 5 and fields[1].isdigit() and fields[3]:
                rank = int(fields[1])
                if key := normalized(fields[3]):
                    ranks.setdefault(key, rank)
        return ranks

    async def games(self, match_id):
        return await self.panda(f"/csgo/matches/{match_id[1:]}/games")

    async def rounds(self, game_id):
        return await self.panda(f"/csgo/games/{game_id}/rounds", **{"page[size]": 100})

    async def frame_endpoints(self):
        rows = await self.panda("/lives")
        streams = {}
        for row in rows:
            for endpoint in row.get("endpoints") or []:
                url = endpoint.get("url") or ""
                parsed = urlsplit(url)
                match = endpoint.get("match_id")
                if (endpoint.get("type") == "frames" and endpoint.get("open") and match
                        and parsed.scheme == "wss" and parsed.netloc == "live.pandascore.co"
                        and not parsed.query and not parsed.fragment):
                    streams["p" + str(match)] = url
        return streams

    async def cito(self, path, **params):
        tag, previous = self.cito_cache.get(path, ("", None))
        headers = {"x-api-key": self.cito_key}
        if tag:
            headers["If-None-Match"] = tag
        reply, current_tag = await self.session.request("Cito", CITO + path, params=params,
                                                        headers=headers, timeout=10, conditional=True)
        if reply is None:
            return previous
        if not reply.get("success"):
            raise ApiError("Cito", 502)
        if len(self.cito_cache) >= 20 and path not in self.cito_cache:
            self.cito_cache.pop(next(iter(self.cito_cache)))
        self.cito_cache[path] = (current_tag, reply["data"])
        return reply["data"]

    def frames(self, url):
        from websockets.asyncio.client import connect

        query = urlencode({"token": self.panda_key})
        return connect(
            f"{url}?{query}",
            ping_interval=25, max_size=262144, max_queue=8, compression=None,
        )
