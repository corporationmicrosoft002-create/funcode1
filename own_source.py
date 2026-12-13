from hashlib import sha256
from hmac import compare_digest, digest
import os
from time import time
from typing import Annotated, Literal
from urllib.parse import urlsplit

from fastapi import HTTPException
from pydantic import AwareDatetime, BaseModel, Field, HttpUrl

from feeds import normalized


WIN_REASONS = {
    "ct_win_elimination": "eliminated", "t_win_elimination": "eliminated",
    "ct_win_time": "timeout", "ct_win_defuse": "defused", "t_win_bomb": "exploded",
}
GSI_STATUS_LABELS = {
    "waiting_for_map": "Ожидаем начало карты.",
    "waiting_for_scoreboard": "Ожидаем счёт и названия команд из игры.",
    "team_names_mismatch": "Названия команд в игре отличаются от карточки матча.",
    "unexpected_map": "Игра передаёт другую карту, пока текущая не завершена.",
    "score_went_backwards": "Игра передала более ранний счёт. Ожидаем обновление.",
    "awaiting_final_score": "Ожидаем подтверждение финального счёта карты.",
    "waiting_for_next_map": "Ожидаем следующую карту.",
    "stale": "Показан последний подтверждённый счёт. Ждём новые раунды.",
}


RoundScore = Annotated[int, Field(strict=True, ge=0, le=100)]


class OwnMapResult(BaseModel):
    name: str = Field(min_length=1, max_length=40)
    scores: tuple[RoundScore, RoundScore]


class OwnMatch(BaseModel):
    slug: str = Field(pattern=r"^[a-z0-9][a-z0-9-]{0,35}$")
    tournament: str = Field(min_length=1, max_length=100)
    teams: tuple[str, str]
    tier: Literal["1", "2"]
    best_of: Literal[1, 3, 5]
    starts_at: AwareDatetime
    stage: str = Field(default="", max_length=100)
    stream: HttpUrl | None = None
    official_page: HttpUrl | None = None
    cstv_url: HttpUrl | None = None
    results: list[OwnMapResult] = Field(default_factory=list, max_length=5)


def identity(value, prefix):
    return prefix + sha256(normalized(value).encode()).hexdigest()[:16]


def approved_cstv(url):
    if not url:
        return None
    allowed = os.getenv("CS2_CSTV_HOSTS", "cstv.fragnet.net")
    hosts = {host.strip().lower() for host in allowed.split(",")}
    parsed = urlsplit(str(url))
    if (parsed.scheme == "https" and parsed.hostname in hosts and parsed.port in (None, 443)
            and parsed.path.strip("/") and not (parsed.username or parsed.password or parsed.query or parsed.fragment)):
        return str(url).rstrip("/")
    return None


def register_match(bot, entry):
    match_id = "o-" + entry.slug
    teams = [label.strip() for label in entry.teams]
    if (not all(normalized(label) and len(label) <= 100 for label in teams)
            or normalized(teams[0]) == normalized(teams[1]) or not normalized(entry.tournament)):
        raise HTTPException(422, "Two different teams and a tournament are required")
    if bot.db.match(match_id):
        raise HTTPException(409, "Match already exists")
    if any(url and url.scheme != "https" for url in (entry.stream, entry.official_page)):
        raise HTTPException(422, "Match links must use HTTPS")
    cstv_url = approved_cstv(entry.cstv_url)
    if entry.cstv_url and not cstv_url:
        raise HTTPException(422, "CSTV host is not configured")
    if len(entry.results) > entry.best_of:
        raise HTTPException(422, "Too many maps for this series")
    series = [0, 0]
    needed = entry.best_of // 2 + 1
    for game in entry.results:
        a, b = game.scores
        if not normalized(game.name) or a == b or max(a, b) < 13 or max(series) == needed:
            raise HTTPException(422, "Invalid final map results")
        series[int(b > a)] += 1
    if entry.results and (max(series) != needed or entry.starts_at.timestamp() > time()):
        raise HTTPException(422, "Final map results must decide a match that has started")
    record = {
        "id": match_id, "starts": int(entry.starts_at.timestamp()), "ends": 0,
        "teams": [{"id": identity(label, "ot"), "name": label} for label in teams],
        "event": entry.tournament.strip(), "event_alias": entry.tournament.strip(), "stage": entry.stage.strip(),
        "tournament": identity(entry.tournament, "oe"), "tier": entry.tier, "bo": entry.best_of,
        "status": "finished" if entry.results else "scheduled", "scores": series if entry.results else None,
        "winner": None, "stream": str(entry.stream) if entry.stream else None,
        "cstv_url": cstv_url,
        "provider_updated": int(time()),
        "sources": {"Организатор": str(entry.official_page)} if entry.official_page else {},
        "games": [{"id": f"{match_id}:{number}", "number": number, "name": "",
                   "finished": False, "winner": None, "scores": None}
                  for number in range(1, entry.best_of + 1)],
    }
    if entry.results:
        record["winner"] = record["teams"][int(series[1] > series[0])]["id"]
        for game, result in zip(record["games"], entry.results):
            scores = list(result.scores)
            game.update(name=result.name.strip(), finished=True, scores=scores,
                        winner=record["teams"][int(scores[1] > scores[0])]["id"])
    bot.db.save_match(record)
    return record


def match_token(api_key, match_id):
    return digest(api_key.encode(), f"cs2-gsi:{match_id}".encode(), "sha256").hex()


def client_token(api_key, client_id):
    return digest(api_key.encode(), f"cs2-gsi-client:{client_id}".encode(), "sha256").hex()


def broadcast_token(api_key, match_id):
    return digest(api_key.encode(), f"cs2-broadcast:{match_id}".encode(), "sha256").hex()


def gsi_config(url, token):
    return ('"CS2 Matches"\n{\n'
            f'    "uri" "{url}"\n'
            '    "timeout" "5.0"\n    "buffer" "0.2"\n    "throttle" "1.0"\n    "heartbeat" "30.0"\n'
            f'    "auth" {{ "token" "{token}" }}\n'
            '    "data" { "provider" "1" "map" "1" "round" "1" }\n}\n')


def authenticate_gsi(payload, expected_token):
    auth = payload.get("auth")
    token = auth.get("token") if isinstance(auth, dict) else None
    if not expected_token or not isinstance(token, str) or not compare_digest(token.encode(), expected_token.encode()):
        raise HTTPException(401, "Invalid game token")


def ingest_gsi(bot, match, payload):
    if match["status"] not in ("scheduled", "live"):
        return
    provider = payload.get("provider")
    if not isinstance(provider, dict) or provider.get("appid") != 730:
        return
    stamp = int(time())
    packet_time = provider.get("timestamp")
    if type(packet_time) is not int or not 0 < packet_time <= stamp + 60:
        packet_time = None
    gsi = match.get("gsi", {})
    prior_packet_time = gsi.get("packet_time", 0)
    if packet_time is not None and packet_time < prior_packet_time:
        return
    record_scoreboard(bot, match, payload.get("map"), payload.get("round"), stamp, packet_time)


def ingest_broadcast(bot, match, map_name, scores, finished):
    if match["status"] not in ("scheduled", "live"):
        return
    if match["status"] == "live" and match.get("gsi", {}).get("source", "CS2 GSI") != "OCR трансляции":
        raise HTTPException(409, "This match already uses another live source")
    game_map = {
        "name": map_name, "phase": "gameover" if finished else "live",
        "team_ct": {"name": match["teams"][0]["name"], "score": scores[0]},
        "team_t": {"name": match["teams"][1]["name"], "score": scores[1]},
    }
    record_scoreboard(bot, match, game_map, None, int(time()), None, source="OCR трансляции")


def record_scoreboard(bot, match, game_map, round_data, stamp, packet_time, *, source="CS2 GSI", checkpoint=None):
    gsi = match.get("gsi", {})
    if match["status"] == "live" and gsi.get("source", source) != source:
        return
    prior_packet_time = gsi.get("packet_time", 0)
    original = match.copy()
    with bot.db.atomic():
        status = apply_game_state(bot, match, game_map, round_data, stamp, source)
        if checkpoint and status in ("unexpected_map", "score_went_backwards"):
            return status
        if (match != original or status != gsi.get("status") or stamp - gsi.get("received_at", 0) >= 5
                or packet_time is not None and packet_time > prior_packet_time
                or gsi.get("source") != source):
            match["gsi"] = {"status": status, "received_at": stamp,
                            "packet_time": packet_time or prior_packet_time, "source": source}
            if gsi.get("source") == source and gsi.get("checkpoint"):
                match["gsi"]["checkpoint"] = gsi["checkpoint"]
        if status in ("receiving", "waiting_for_next_map", "finished") and checkpoint:
            if match.get("gsi", {}) is gsi:
                match["gsi"] = dict(gsi)
            match["gsi"]["checkpoint"] = checkpoint
            match["gsi"].pop("observation", None)
        if match != original:
            bot.db.save_match(match)
    return status


def cstv_final_score(scores):
    loser, winner = sorted(scores)
    if winner == 13:
        return loser <= 11
    overtime_start = winner - 4
    return overtime_start >= 12 and (overtime_start - 12) % 3 == 0 and overtime_start <= loser <= overtime_start + 2


def map_identity(label):
    return normalized(label.casefold().removeprefix("de_"))


def reconcile_confirmed_maps(bot, match, teams, results, stamp):
    if (match["starts"] > stamp or len(results) > len(match["games"])
            or tuple(map(normalized, teams)) != tuple(normalized(team["name"]) for team in match["teams"])):
        raise ValueError("Confirmed map results do not match the fixture")
    known = set()
    wins = [0, 0]
    needed = match["bo"] // 2 + 1
    games = [dict(game) for game in match["games"]]
    for game, result in zip(games, results):
        key = map_identity(result.name)
        if not key or key in known or max(wins) >= needed or not cstv_final_score(result.scores):
            raise ValueError("Invalid confirmed map result")
        known.add(key)
        winner = int(result.scores[1] > result.scores[0])
        wins[winner] += 1
        game.update(name=result.name, scores=list(result.scores), finished=True, confirmed=True,
                    winner=match["teams"][winner]["id"])
    if games == match["games"]:
        return False
    revised = {**match, "games": games, "provider_updated": stamp, "status": "live", "scores": None}
    if map_identity(revised.get("gsi", {}).get("observation", {}).get("map", "")) in known:
        revised["gsi"] = dict(revised["gsi"])
        revised["gsi"].pop("observation", None)
    results_so_far = bot.live.series_score(revised)
    previous = match.get("scores")
    if (match["status"] == "finished" and previous and max(previous) == needed
            and all(final >= confirmed for final, confirmed in zip(previous, results_so_far))):
        results_so_far = previous
    finished = max(results_so_far) >= needed
    revised.update(scores=results_so_far, status="finished" if finished else "live",
                   ends=(match["ends"] or stamp) if finished else 0,
                   winner=match["teams"][int(results_so_far[1] > results_so_far[0])]["id"] if finished else None)
    with bot.db.atomic():
        bot.db.save_match(revised)
    return True


def apply_game_state(bot, match, game_map, round_data, stamp, source):
    if not isinstance(game_map, dict):
        return "waiting_for_map"
    round_data = round_data if isinstance(round_data, dict) else {}
    phase = game_map.get("phase")
    label = game_map.get("name")
    if phase not in ("live", "freezetime", "halftime", "intermission", "gameover"):
        return "waiting_for_map"
    if not isinstance(label, str) or not label.strip():
        return "waiting_for_map"
    sides = (game_map.get("team_ct"), game_map.get("team_t"))
    if not all(isinstance(side, dict) and isinstance(side.get("name"), str)
               and type(side.get("score")) is int and 0 <= side["score"] <= 100 for side in sides):
        return "waiting_for_scoreboard"
    names = [normalized(team["name"]) for team in match["teams"]]
    if {normalized(side["name"]) for side in sides} != set(names):
        return "team_names_mismatch"
    side_indices = [names.index(normalized(side["name"])) for side in sides]
    scores = [0, 0]
    for index, side in zip(side_indices, sides):
        scores[index] = side["score"]
    map_name = label.split("/")[-1].casefold().removeprefix("de_")[:100].replace("_", " ").strip().title()
    if not map_name:
        return "waiting_for_map"
    known_maps = {map_identity(game["name"]) for game in match["games"] if game.get("confirmed")}
    if map_identity(map_name) in known_maps:
        return "waiting_for_next_map"
    for game in match["games"]:
        if game.get("confirmed"):
            continue
        state = bot.db.round_state(game["id"])
        if map_identity(state.get("name") or "") in known_maps:
            state = {}
        same_map = normalized(state.get("name") or map_name) == normalized(map_name)
        if state.get("finished"):
            if same_map:
                return "waiting_for_next_map"
            continue
        if same_map:
            break
        previous_score = state.get("scores")
        if (source not in ("PGL CSTV", "CSTV") or not previous_score
                or not cstv_final_score(previous_score)):
            return "unexpected_map"
        # A new map confirms the end of the previous one when its last score was already terminal.
        state.update(finished=True, winner=int(previous_score[1] > previous_score[0]))
        bot.db.save_round_state(game["id"], state)
        update_series(bot, match, stamp)
        if match["status"] == "finished":
            return "finished"
    else:
        return "finished"
    last = state.get("scores", [0, 0])
    delta = [new - prior for new, prior in zip(scores, last)]
    if min(delta) < 0:
        return "score_went_backwards"
    finished = phase == "gameover" and max(scores) >= 13 and scores[0] != scores[1]
    if finished and source in ("PGL CSTV", "CSTV"):
        finished = cstv_final_score(scores)
    status = "awaiting_final_score" if phase == "gameover" and not finished else "receiving"
    if state and scores == last and not finished:
        return status
    state.update(name=map_name, scores=scores, updated=stamp)
    jump = sum(delta)
    if min(delta) == 0 < max(delta) and (source == "CS2 GSI" or jump <= 3):
        winner = delta.index(max(delta))
        rounds = game_map.get("round_wins")
        rounds = rounds if isinstance(rounds, dict) else {}
        for points in range(last[winner] + 1, scores[winner] + 1):
            round_score = scores.copy()
            round_score[winner] = points
            number = sum(round_score)
            result = rounds.get(str(number))
            reason = WIN_REASONS.get(result, "") if isinstance(result, str) else ""
            bomb = round_data.get("bomb")
            if not reason and points == scores[winner] and round_data.get("phase") == "over":
                reason = bomb if bomb in ("defused", "exploded") else ""
            if (source in ("PGL CSTV", "CSTV") and points == scores[winner]
                    and round_data.get("source_winner") == (3, 2)[side_indices.index(winner)]):
                reported = round_data.get("source_reason")
                if reported in ("defused", "exploded", "eliminated", "timeout"):
                    reason = reported
            bot.live.round(match, game, state, number, round_score, winner, reason, happened=stamp,
                           source=source, recovered=max(delta) > 1)
    elif jump:
        state["missing_rounds"] = state.get("missing_rounds", 0) + jump
    if finished:
        state.update(finished=True, winner=int(scores[1] > scores[0]))
    bot.db.save_round_state(game["id"], state)
    update_series(bot, match, stamp)
    if match["status"] == "finished":
        return "finished"
    return "waiting_for_next_map" if finished else status


def update_series(bot, match, stamp):
    match["status"] = "live"
    match["provider_updated"] = max(stamp, match["provider_updated"])
    series = bot.live.series_score(match)
    match["scores"] = series
    if series and max(series) > match["bo"] // 2:
        winner = match["teams"][int(series[1] > series[0])]["id"]
        match.update(status="finished", ends=stamp, winner=winner)
    bot.live.summaries(match)


def connection_status(match, stamp):
    gsi = match.get("gsi", {})
    received = gsi.get("received_at")
    if match["status"] == "finished":
        return "finished", received
    if not received:
        return "waiting_for_client", None
    return ("stale" if stamp - received > 90 else gsi["status"]), received


def fresh_cstv_observation(match, stamp):
    observation = match.get("gsi", {}).get("observation")
    if match["status"] == "live" and observation and stamp - observation["seen_at"] <= 90:
        return observation
