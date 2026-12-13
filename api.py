import asyncio
from collections import Counter
from datetime import datetime, timedelta, timezone
from hmac import compare_digest
import json
import logging
from time import time
from typing import Annotated, Literal

from fastapi import Depends, FastAPI, HTTPException, Path, Query, Request
from fastapi.responses import PlainTextResponse, Response
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from pydantic import BaseModel, Field, HttpUrl, StrictBool
from starlette.requests import ClientDisconnect

from catalog import tier_matches, tournament_order
from feeds import normalized
from own_source import (OwnMatch, approved_cstv, authenticate_gsi, broadcast_token, client_token,
                        connection_status, gsi_config,
                        ingest_broadcast, ingest_gsi, match_token, register_match)


Tier = Literal["all", "1", "2"]
Status = Literal["scheduled", "live", "finished", "postponed", "cancelled"]
DAY = 86400
LOG = logging.getLogger("cs2")
ClientId = Annotated[str, Path(pattern=r"^[a-z0-9][a-z0-9-]{0,35}$")]


class ClientBinding(BaseModel):
    match_id: str | None = None


class RelayBinding(BaseModel):
    url: HttpUrl


class BroadcastScore(BaseModel):
    map_name: str = Field(min_length=1, max_length=40, pattern=r"^[A-Za-z0-9_ -]+$")
    scores: tuple[Annotated[int, Field(strict=True, ge=0, le=100)],
                  Annotated[int, Field(strict=True, ge=0, le=100)]]
    map_finished: StrictBool = False


def utc(timestamp):
    return datetime.fromtimestamp(timestamp, timezone.utc) if timestamp else None


def match_card(bot, match):
    card = {
        "id": match["id"], "teams": match["teams"], "tournament_id": match.get("tournament") or match["id"],
        "tournament": match["event"], "tier": match.get("tier"), "best_of": match["bo"],
        "stage": match.get("stage"), "stream": match.get("stream"), "sources": match.get("sources", {}),
        "cstv_configured": bool(match.get("cstv_url")),
        "status": match["status"], "starts_at": utc(match["starts"]), "ends_at": utc(match.get("ends")),
        "scores": bot.live.series_score(match), "winner_team_id": match.get("winner"),
        "updated_at": utc(match.get("provider_updated") or match.get("updated")),
    }
    if match["id"].startswith("o-"):
        status, received = connection_status(match, int(time()))
        card["ingestion"] = {"status": status, "last_packet_at": utc(received),
                             "source": match.get("gsi", {}).get("source")}
    return card


def create_app(get_bot, webhook_secret, api_key, public_url=""):
    app = FastAPI(title="CS2 Matches API", version="1.3.0", redoc_url=None)
    bearer = HTTPBearer(auto_error=False)

    async def data(credentials: HTTPAuthorizationCredentials | None = Depends(bearer)):
        if not api_key or not credentials or not compare_digest(api_key.encode(), credentials.credentials.encode()):
            raise HTTPException(401, "API key required", headers={"WWW-Authenticate": "Bearer"})
        bot = get_bot()
        if bot is None:
            raise HTTPException(503, "Starting")
        return bot

    def find_match(bot, match_id):
        match = bot.db.match(match_id)
        if match is None:
            raise HTTPException(404, "Match not found")
        return match

    @app.api_route("/", methods=["GET", "HEAD"], include_in_schema=False)
    @app.api_route("/health", methods=["GET", "HEAD"])
    async def health():
        return {"status": "ok", "ready": get_bot() is not None}

    @app.post("/telegram", include_in_schema=False, response_class=PlainTextResponse)
    async def telegram(request: Request):
        supplied = request.headers.get("x-telegram-bot-api-secret-token", "")
        if not webhook_secret or not compare_digest(webhook_secret.encode(), supplied.encode()):
            return PlainTextResponse("Forbidden\n", 403)
        bot = get_bot()
        if bot is None or not bot.webhook_ready:
            return PlainTextResponse("Starting\n", 503)
        try:
            raw = bytearray()
            async with asyncio.timeout(5):
                async for chunk in request.stream():
                    if len(raw) + len(chunk) > 128 * 1024:
                        return PlainTextResponse("Invalid body\n", 413)
                    raw.extend(chunk)
            payload = json.loads(raw)
            if not isinstance(payload, dict) or type(payload.get("update_id")) is not int:
                raise ValueError("Invalid update")
        except (ValueError, TimeoutError, ClientDisconnect):
            return PlainTextResponse("Invalid update\n", 400)
        try:
            await bot.webhook_update(payload)
        except Exception as exc:
            LOG.warning("Вебхук Telegram: %s", type(exc).__name__)
            return PlainTextResponse("Retry\n", 503)
        return PlainTextResponse("OK\n")

    @app.get("/v1/matches", summary="Tier 1 / Tier 2 matches")
    async def matches(
        bot=Depends(data), tier: Tier = "all", status: Status | None = None,
        team: str = Query("", max_length=100), tournament: str = Query("", max_length=100),
        start: datetime | None = Query(None, alias="from"), end: datetime | None = Query(None, alias="to"),
        limit: int = Query(25, ge=1, le=100), offset: int = Query(0, ge=0),
    ):
        today = datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)
        start = start or today - timedelta(days=7)
        end = end or today + timedelta(days=8)
        start = start.replace(tzinfo=timezone.utc) if start.tzinfo is None else start
        end = end.replace(tzinfo=timezone.utc) if end.tzinfo is None else end
        if not timedelta(0) < end - start <= timedelta(days=90):
            raise HTTPException(422, "Choose an increasing date range of up to 90 days")
        team_query, tournament_query = normalized(team), normalized(tournament)
        rows = [
            match for match in bot.db.matches(start.timestamp(), end.timestamp())
            if tier_matches(match, tier) and (status is None or match["status"] == status)
            and (not team_query or any(team == side["id"] or team_query in normalized(side["name"])
                                       for side in match["teams"]))
            and (not tournament_query or tournament == match.get("tournament")
                 or tournament_query in normalized(match["event"]))
        ]
        if status == "finished":
            rows.reverse()
        return {"items": [match_card(bot, match) for match in rows[offset:offset + limit]], "total": len(rows)}

    @app.get("/v1/matches/{match_id}")
    async def match(match_id: str, bot=Depends(data)):
        return match_card(bot, find_match(bot, match_id))

    @app.get("/v1/matches/{match_id}/maps")
    async def maps(match_id: str, bot=Depends(data)):
        match = find_match(bot, match_id)
        states = bot.live.map_states(match)
        return {
            "match_id": match_id, "series_scores": bot.live.series_score(match, states),
            "items": [{
                "number": item["number"], "name": item["name"],
                "status": "finished" if item["finished"] else "live" if item["live"] else "scheduled",
                "scores": item["scores"], "final_score_confirmed": item["finished"] and item["scores"] is not None,
                "winner_team_id": match["teams"][item["winner"]]["id"] if item["winner"] is not None else None,
                "updated_at": utc(item["updated"] or match.get("provider_updated")),
                "missing_rounds": item["missing_rounds"],
            } for item in states],
        }

    @app.get("/v1/matches/{match_id}/events")
    async def events(
        match_id: str, after: int = Query(0, ge=0, le=2**63 - 1),
        limit: int = Query(50, ge=1, le=100), bot=Depends(data),
    ):
        find_match(bot, match_id)
        rows = bot.db.event_feed(match_id, after, limit + 1)
        items = []
        for cursor, position, happened, text, payload in rows[:limit]:
            if payload:
                event = json.loads(payload)
            else:
                # Previously saved Telegram messages have no structured provider data.
                map_number, round_number = divmod(position, 1000)
                if position == 999_999 or text.startswith("🏆"):
                    event = {"type": "series_finished"}
                elif round_number == 999:
                    event = {"type": "map_finished"}
                else:
                    event = {"type": "round_finished", "round_number": round_number}
                if position != 999_999:
                    event["map_number"] = map_number
            items.append({**event, "cursor": cursor, "position": position,
                          "happened_at": utc(happened), "text_html": text})
        return {"items": items, "next_cursor": items[-1]["cursor"] if items else after,
                "has_more": len(rows) > limit}

    @app.get("/v1/tournaments")
    async def tournaments(tier: Tier = "all", bot=Depends(data)):
        records, _ = bot.catalogs()
        stamp = int(time())
        return {"items": [{
            "id": event["id"], "name": event["event"], "tier": event["tier"],
            "starts_at": utc(event["starts"]), "ends_at": utc(event["ends"]),
            "starts_on": event.get("starts_on"), "ends_on": event.get("ends_on"),
            "official_url": event.get("official_url"),
            "cstv_configured": any(match.get("cstv_url") for match in event["matches"]),
            "teams": sorted(event["teams"].values(), key=lambda team: team["name"].casefold()),
        } for event in sorted(records.values(), key=lambda event: tournament_order(event, stamp))
            if tier_matches(event, tier)]}

    @app.get("/v1/teams/{team_id}/map-stats")
    async def map_stats(team_id: str, days: int = Query(90, ge=1, le=90), bot=Depends(data)):
        end = int(datetime.now(timezone.utc).timestamp())
        start = end - days * DAY
        played, wins, labels = Counter(), Counter(), {}
        _, teams = bot.catalogs()
        team = teams.get(team_id)
        for match in bot.db.matches(start, end):
            side = next((index for index, row in enumerate(match["teams"]) if row["id"] == team_id), None)
            if side is None or match["status"] != "finished":
                continue
            team = team or match["teams"][side]
            for item in bot.live.map_states(match):
                label = item["name"]
                if not item["finished"] or item["winner"] is None or not label:
                    continue
                key = normalized(label.casefold().removeprefix("de_"))
                labels.setdefault(key, label)
                played[key] += 1
                wins[key] += int(item["winner"] == side)
        if team is None:
            raise HTTPException(404, "Team not found")
        return {"team": team, "from": utc(start), "to": utc(end), "items": [{
            "map": labels[key], "played": played[key], "wins": wins[key], "losses": played[key] - wins[key],
            "win_rate": round(wins[key] / played[key], 4),
        } for key in sorted(played, key=lambda key: (-played[key], key))]}

    def find_own_match(bot, match_id):
        match = find_match(bot, match_id)
        if not match_id.startswith("o-"):
            raise HTTPException(404, "Match not found")
        return match

    def read_client(bot, client_id):
        saved = bot.db.get_meta("gsi_client:" + client_id)
        if saved is None:
            raise HTTPException(404, "Client not registered")
        return json.loads(saved)

    def client_status(client_id, record):
        received = record.get("last_packet")
        return {"id": client_id, "match_id": record.get("match_id"),
                "online": bool(received and int(time()) - received <= 90), "last_packet_at": utc(received)}

    def config_file(request, endpoint, token, **params):
        url = request.url_for(endpoint, **params)
        config = gsi_config(public_url + url.path if public_url else url, token)
        return PlainTextResponse(config, headers={"Cache-Control": "no-store", "Content-Disposition":
                                                   'attachment; filename="gamestate_integration_cs2_matches.cfg"'})

    @app.post("/v1/own/matches", status_code=201)
    async def add_match(entry: OwnMatch, bot=Depends(data)):
        return match_card(bot, register_match(bot, entry))

    @app.put("/v1/own/matches/{match_id}/cstv")
    async def set_cstv(match_id: str, binding: RelayBinding, bot=Depends(data)):
        match = find_own_match(bot, match_id)
        if match["status"] not in ("scheduled", "live"):
            raise HTTPException(409, "Match is closed")
        relay = approved_cstv(binding.url)
        if not relay:
            raise HTTPException(422, "CSTV host is not configured")
        match["cstv_url"] = relay
        bot.db.save_match(match)
        return match_card(bot, match)

    @app.get("/v1/own/matches/{match_id}/broadcast/config")
    async def broadcast_config(match_id: str, response: Response, bot=Depends(data)):
        match = find_own_match(bot, match_id)
        response.headers["Cache-Control"] = "no-store"
        return {"teams": [team["name"] for team in match["teams"]],
                "worker_token": broadcast_token(api_key, match_id)}

    @app.post("/v1/own/matches/{match_id}/broadcast/score")
    async def broadcast_score(match_id: str, score: BroadcastScore,
                              credentials: HTTPAuthorizationCredentials | None = Depends(bearer)):
        if not api_key or not credentials or not compare_digest(
            credentials.credentials.encode(), broadcast_token(api_key, match_id).encode()
        ):
            raise HTTPException(401, "Broadcast worker token required")
        bot = get_bot()
        if bot is None:
            raise HTTPException(503, "Starting")
        match = find_own_match(bot, match_id)
        ingest_broadcast(bot, match, score.map_name, score.scores, score.map_finished)
        return {"series_finished": match["status"] == "finished"}

    @app.get("/v1/own/matches/{match_id}/config", response_class=PlainTextResponse)
    async def download_config(request: Request, match_id: str, bot=Depends(data)):
        find_own_match(bot, match_id)
        return config_file(request, "receive_game_state", match_token(api_key, match_id), match_id=match_id)

    async def game_payload(request):
        try:
            raw = bytearray()
            async with asyncio.timeout(5):
                async for chunk in request.stream():
                    if len(raw) + len(chunk) > 32 * 1024:
                        raise HTTPException(413, "State is too large")
                    raw.extend(chunk)
            payload = json.loads(raw)
        except (ValueError, TimeoutError, ClientDisconnect):
            raise HTTPException(400, "Invalid game state") from None
        if not isinstance(payload, dict):
            raise HTTPException(400, "Invalid game state")
        return payload

    @app.post("/v1/own/matches/{match_id}/gsi", status_code=204, response_class=Response)
    async def receive_game_state(request: Request, match_id: str):
        bot = get_bot()
        if bot is None:
            raise HTTPException(503, "Starting")
        payload = await game_payload(request)
        match = find_own_match(bot, match_id)
        authenticate_gsi(payload, match_token(api_key, match_id) if api_key else None)
        ingest_gsi(bot, match, payload)
        return Response(status_code=204)

    @app.put("/v1/own/clients/{client_id}")
    async def bind_client(client_id: ClientId, binding: ClientBinding, bot=Depends(data)):
        if binding.match_id is not None:
            match = find_own_match(bot, binding.match_id)
            if match["status"] not in ("scheduled", "live"):
                raise HTTPException(409, "Match is closed")
        key = "gsi_client:" + client_id
        record = json.loads(bot.db.get_meta(key) or "{}")
        record["match_id"] = binding.match_id
        bot.db.set_meta(key, json.dumps(record))
        return client_status(client_id, record)

    @app.get("/v1/own/clients/{client_id}")
    async def get_client(client_id: ClientId, bot=Depends(data)):
        return client_status(client_id, read_client(bot, client_id))

    @app.get("/v1/own/clients/{client_id}/config", response_class=PlainTextResponse)
    async def client_config(request: Request, client_id: ClientId, bot=Depends(data)):
        read_client(bot, client_id)
        return config_file(request, "receive_client_state", client_token(api_key, client_id), client_id=client_id)

    @app.post("/v1/own/clients/{client_id}/gsi", status_code=204, response_class=Response)
    async def receive_client_state(request: Request, client_id: ClientId):
        bot = get_bot()
        if bot is None:
            raise HTTPException(503, "Starting")
        payload = await game_payload(request)
        authenticate_gsi(payload, client_token(api_key, client_id) if api_key else None)
        record = read_client(bot, client_id)
        provider = payload.get("provider")
        if isinstance(provider, dict) and provider.get("appid") == 730:
            stamp = int(time())
            if stamp - record.get("last_packet", 0) >= 5:
                record["last_packet"] = stamp
                bot.db.set_meta("gsi_client:" + client_id, json.dumps(record))
            if (match_id := record.get("match_id")) and (match := bot.db.match(match_id)):
                ingest_gsi(bot, match, payload)
        return Response(status_code=204)

    return app
