import asyncio
from datetime import datetime, timezone
import re
from urllib.parse import urlencode

import requests


PANDA = "https://api.pandascore.co"
GG = "https://ggscore.net/api/v2"
SIDES = ("counter_terrorists", "terrorists")
STATUS = {"not_started": "scheduled", "upcoming": "scheduled", "running": "live",
          "finished": "finished", "canceled": "cancelled", "postponed": "postponed"}


class ApiError(Exception):
    def __init__(self, service, status, retry_after=0):
        self.status = status
        self.retry_after = retry_after
        super().__init__(f"{service}: HTTP {status}")


class HttpClient:
    def __init__(self):
        self.limit = asyncio.Semaphore(5)

    async def request(self, service, url, *, payload=None, params=None, headers=None, timeout=20):
        headers = {"Accept": "application/json", "User-Agent": "CS2-Telegram-Bot/1.0", **(headers or {})}
        method = "GET" if payload is None else "POST"
        async with self.limit:
            return await asyncio.to_thread(self._fetch, service, method, url, payload, params, headers, timeout)

    @staticmethod
    def _fetch(service, method, url, payload, params, headers, timeout):
        try:
            with requests.request(method, url, json=payload, params=params, headers=headers, timeout=timeout) as response:
                if response.status_code >= 400:
                    retry = 0
                    if service == "Telegram" and response.status_code == 429:
                        try:
                            retry = response.json().get("parameters", {}).get("retry_after", 0)
                        except ValueError:
                            pass
                    raise ApiError(service, response.status_code, retry)
                return response.json()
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


def score_for(rows, team_ids, score_key):
    by_id = {str(row.get("team_id") or row.get("id")): row.get(score_key) for row in rows}
    values = [by_id.get(team_id) for team_id in team_ids]
    return values if all(type(value) is int and value >= 0 for value in values) else None


def parse_panda(raw):
    starts = timestamp(raw.get("begin_at") or raw.get("scheduled_at"))
    teams = [side.get("opponent") for side in raw.get("opponents", [])]
    if not starts or len(teams) != 2 or any(not team or not team.get("id") for team in teams):
        return None
    stream = next((item.get("raw_url") for item in raw.get("streams_list", [])
                   if (item.get("raw_url") or "").startswith("https://")), None)
    tournament = raw.get("tournament") or {}
    league = raw.get("league") or {}
    series = raw.get("serie") or {}
    event = name(series.get("full_name")) or name(league) or name(tournament, "Турнир CS2")
    stage = name(tournament)
    ids = [str(team["id"]) for team in teams]
    games = [{"id": str(game["id"]), "number": game.get("position") or index,
              "name": name(game.get("map"))}
             for index, game in enumerate(raw.get("games", []), 1) if game.get("id")]
    games.sort(key=lambda game: game["number"])
    return {
        "id": "p" + str(raw["id"]), "starts": starts, "teams": [
            {"id": key, "name": name(team, "Команда")} for key, team in zip(ids, teams)
        ],
        "event": event, "stage": stage if normalized(stage) != normalized(event) else "",
        "bo": raw.get("number_of_games"), "status": STATUS.get(raw.get("status"), "scheduled"),
        "stream": stream, "scores": score_for(raw.get("results", []), ids, "score"),
        "winner": str(raw["winner_id"]) if raw.get("winner_id") else None,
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
    def __init__(self, session, panda_key, gg_key):
        self.session = session
        self.panda_key = panda_key
        self.gg_key = gg_key

    async def panda(self, path, **params):
        return await self.session.request("PandaScore", PANDA + path, params=params,
                                          headers={"Authorization": "Bearer " + self.panda_key})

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

    async def games(self, match_id):
        return await self.panda(f"/csgo/matches/{match_id[1:]}/games")

    async def rounds(self, game_id):
        return await self.panda(f"/csgo/games/{game_id}/rounds", **{"page[size]": 100})

    def frames(self, match_id):
        from websockets.asyncio.client import connect

        query = urlencode({"token": self.panda_key})
        return connect(
            f"wss://live.pandascore.co/matches/{match_id[1:]}/frames?{query}",
            ping_interval=25, max_size=262144, max_queue=8, compression=None,
        )
