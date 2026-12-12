from datetime import datetime
from hashlib import sha256
from hmac import compare_digest, digest
from time import time
from typing import Literal

from fastapi import HTTPException
from pydantic import AwareDatetime, BaseModel, Field

from feeds import normalized


class OwnMatch(BaseModel):
    slug: str = Field(pattern=r"^[a-z0-9][a-z0-9-]{0,35}$")
    tournament: str = Field(min_length=1, max_length=100)
    teams: tuple[str, str]
    tier: Literal["1", "2"]
    best_of: Literal[1, 3, 5]
    starts_at: AwareDatetime


def identity(value, prefix):
    return prefix + sha256(normalized(value).encode()).hexdigest()[:16]


def register_match(bot, entry):
    match_id = "o-" + entry.slug
    teams = [label.strip() for label in entry.teams]
    if (not all(normalized(label) and len(label) <= 100 for label in teams)
            or normalized(teams[0]) == normalized(teams[1]) or not normalized(entry.tournament)):
        raise HTTPException(422, "Two different teams and a tournament are required")
    if bot.db.match(match_id):
        raise HTTPException(409, "Match already exists")
    record = {
        "id": match_id, "starts": int(entry.starts_at.timestamp()), "ends": 0,
        "teams": [{"id": identity(label, "ot"), "name": label} for label in teams],
        "event": entry.tournament.strip(), "event_alias": entry.tournament.strip(), "stage": "",
        "tournament": identity(entry.tournament, "oe"), "tier": entry.tier, "bo": entry.best_of,
        "status": "scheduled", "scores": None, "winner": None, "stream": None,
        "provider_updated": int(time()), "sources": {},
        "games": [{"id": f"{match_id}:{number}", "number": number, "name": "",
                   "finished": False, "winner": None, "scores": None}
                  for number in range(1, entry.best_of + 1)],
    }
    bot.db.save_match(record)
    return record


def match_token(api_key, match_id):
    return digest(api_key.encode(), f"cs2-gsi:{match_id}".encode(), "sha256").hex()


def gsi_config(url, api_key, match_id):
    return ('"CS2 Matches"\n{\n'
            f'    "uri" "{url}"\n'
            '    "timeout" "5.0"\n    "buffer" "0.2"\n    "throttle" "1.0"\n    "heartbeat" "30.0"\n'
            f'    "auth" {{ "token" "{match_token(api_key, match_id)}" }}\n'
            '    "data" { "provider" "1" "map" "1" "round" "1" }\n}\n')


def ingest_gsi(bot, match, payload, api_key):
    auth = payload.get("auth")
    token = auth.get("token") if isinstance(auth, dict) else None
    if not api_key or not isinstance(token, str) or not compare_digest(
        token.encode(), match_token(api_key, match["id"]).encode()
    ):
        raise HTTPException(401, "Invalid game token")
    provider = payload.get("provider")
    game_map = payload.get("map")
    if not isinstance(provider, dict) or provider.get("appid") != 730 or not isinstance(game_map, dict):
        return
    round_data = payload.get("round")
    round_data = round_data if isinstance(round_data, dict) else {}
    phase = game_map.get("phase")
    label = game_map.get("name")
    if phase not in ("live", "gameover") or not isinstance(label, str) or not label.strip():
        return
    sides = (game_map.get("team_ct"), game_map.get("team_t"))
    if not all(isinstance(side, dict) and isinstance(side.get("name"), str)
               and type(side.get("score")) is int and 0 <= side["score"] <= 100 for side in sides):
        return
    names = [normalized(team["name"]) for team in match["teams"]]
    if {normalized(side["name"]) for side in sides} != set(names):
        return
    side_indices = [names.index(normalized(side["name"])) for side in sides]
    scores = [0, 0]
    for index, side in zip(side_indices, sides):
        scores[index] = side["score"]
    map_name = label.split("/")[-1].removeprefix("de_")[:100]
    if not map_name or match["status"] == "finished":
        return
    for game in match["games"]:
        state = bot.db.round_state(game["id"])
        if not state.get("finished"):
            break
        if state.get("name") == map_name:
            update_series(bot, match, state["updated"])
            return
    else:
        return
    if state.get("name", map_name) != map_name:
        return
    last = state.get("scores", [0, 0])
    delta = [new - prior for new, prior in zip(scores, last)]
    if min(delta) < 0:
        return
    finished = phase == "gameover" and max(scores) >= 13 and scores[0] != scores[1]
    if state and scores == last and not finished:
        return
    stamp = int(time())
    state.update(name=map_name, scores=scores, updated=stamp)
    if delta in ([1, 0], [0, 1]):
        winner = delta.index(1)
        bomb = round_data.get("bomb")
        reason = bomb if bomb in ("defused", "exploded") else ""
        bot.live.round(match, game, state, sum(scores), scores, winner, reason, happened=stamp, source="CS2 GSI")
    if finished:
        state.update(finished=True, winner=int(scores[1] > scores[0]))
    bot.db.save_round_state(game["id"], state)
    update_series(bot, match, stamp)


def update_series(bot, match, stamp):
    match["status"] = "live"
    match["provider_updated"] = max(stamp, match["provider_updated"])
    series = bot.live.series_score(match)
    match["scores"] = series
    if series and max(series) > match["bo"] // 2:
        winner = match["teams"][int(series[1] > series[0])]["id"]
        match.update(status="finished", ends=stamp, winner=winner)
    bot.live.summaries(match)
    bot.db.save_match(match)
