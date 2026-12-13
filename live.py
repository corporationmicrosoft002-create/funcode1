from html import escape
import json
import logging
import time

from feeds import ApiError, SIDES, name, normalized, panda_game, score_for, teams_key, timestamp
from messages import map_message, round_message, title, versus
from own_source import map_identity


LOG = logging.getLogger(__name__)


def ids_for(match):
    return [team["id"] for team in match["teams"]]


def cito_teams(raw):
    teams = raw.get("teams") or raw
    return [(str(teams.get(f"team{number}Id") or ""), name(teams.get(f"team{number}Name")))
            for number in (1, 2)]


def cito_match(rows, match):
    candidates = []
    for row in rows:
        if not row.get("id") or sorted(normalized(label) for _, label in cito_teams(row)) != list(teams_key(match)):
            continue
        starts = timestamp(row.get("startsAt"))
        if starts and abs(starts - match["starts"]) <= 3600:
            candidates.append(row["id"])
    return candidates[0] if len(candidates) == 1 else None


class Live:
    def __init__(self, db, feeds):
        self.db = db
        self.feeds = feeds

    def map_states(self, match, details=()):
        ids = ids_for(match)
        detailed = {game["id"]: game for game in (panda_game(row, team_ids=ids) for row in details)}
        games = {game["id"]: game for game in match["games"]}
        for key, game in detailed.items():
            if key and game["number"]:
                games.setdefault(key, game)
        for number in range(1, (match["bo"] or 3) + 1):
            key = f'cito:{match["id"]}:{number}'
            if not any(game["number"] == number for game in games.values()) and self.db.round_state(key):
                games[key] = {"id": key, "number": number, "name": ""}
        result = []
        known_maps = {map_identity(game["name"]) for game in games.values() if game.get("confirmed")}
        for game in sorted(games.values(), key=lambda item: item["number"]):
            rich = detailed.get(game["id"], {})
            state = self.db.round_state(game["id"])
            state_map = map_identity(state.get("name") or "")
            if ((state_map in known_maps and not game.get("confirmed"))
                    or (game.get("confirmed") and state_map != map_identity(game["name"]))):
                state = {}
            sources = (rich, game, state)
            completed = [source for source in sources if source.get("finished")]
            finished = bool(completed)
            winners = [source.get("winner") for source in completed]
            winner = next((ids.index(value) if value in ids else value
                           for value in winners if value in ids or value in (0, 1)), None)
            if finished:
                scores = next((score for source in completed if (score := source.get("scores"))
                               and score[0] != score[1]
                               and (winner is None or score[winner] > score[1 - winner])), None)
                if scores and winner is None:
                    winner = int(scores[1] > scores[0])
            else:
                scores = state.get("scores") or rich.get("scores") or game.get("scores")
            result.append({
                "number": game["number"], "name": rich.get("name") or game.get("name") or state.get("name"),
                "winner": winner, "finished": finished,
                "scores": scores,
                "live": bool(scores) and not finished,
                "series": state.get("series"),
                "updated": state.get("updated", 0),
                "missing_rounds": state.get("missing_rounds", 0),
            })
        return result

    def missing_final_scores(self, match, maps):
        finished = [game for game in maps if game["finished"]]
        return (len(finished) < sum(match.get("scores") or [])
                or any(game["scores"] is None for game in finished))

    def series_score(self, match, maps=None):
        if maps is None:
            maps = self.map_states(match)
        won = [sum(game["finished"] and game["winner"] == side for game in maps) for side in (0, 1)]
        scores = match.get("scores")
        if any(game.get("confirmed") for game in match["games"]):
            if (match["status"] == "finished" and scores and max(scores) == match["bo"] // 2 + 1
                    and all(score >= known for score, known in zip(scores, won))):
                return scores
            return won
        finished_scores = [game["series"] for game in maps if game.get("series")]
        limit = match["bo"] or 9
        candidates = [score for score in [scores, *finished_scores, won]
                      if score is not None and sum(score) <= limit and all(
                          score[i] >= won[i] for i in (0, 1)
                      )]
        if not scores and candidates == [[0, 0]]:
            return None
        return max(candidates, key=sum) if candidates else scores

    def round(self, match, game, state, number, scores, winner, outcome="", *, happened=None, source="",
              recovered=False):
        text = round_message(match, state["name"], number, scores, winner, outcome)
        if source:
            text += f"\nИсточник: {source}"
        self.db.event(match["id"], game["number"] * 1000 + number, happened or int(time.time()), text, {
            "type": "round_finished", "map_number": game["number"], "map_name": state["name"],
            "round_number": number, "scores": scores, "winner_team_id": match["teams"][winner]["id"],
            "win_reason": outcome or None, "source": source or "PandaScore", "recovered": recovered,
        })

    def frame(self, match, frame):
        frame = frame.get("payload", frame)
        game_data = frame.get("game") or {}
        game_id = str(game_data.get("id") or "")
        if not game_id or not all(isinstance(frame.get(side), dict) for side in SIDES):
            return None
        game = next((item for item in match["games"] if item["id"] == game_id), None)
        if game is None:
            return None
        ids = ids_for(match)
        scores = score_for([frame[side] for side in SIDES], ids, "round_score")
        if scores is None:
            return None
        state = self.db.round_state(game_id)
        if state.get("finished"):
            return None
        map_name = name(frame.get("map"), state.get("name") or game.get("name") or f'Карта {game["number"]}')
        series = score_for([frame[side] for side in SIDES], ids, "score")
        last = state.get("scores", [0, 0])
        delta = [new - old for new, old in zip(scores, last)]
        winner_id = str(game_data.get("winner_id"))
        finished = bool(game_data.get("finished") and winner_id in ids)
        if scores == last and not finished and state.get("name") == map_name and state.get("series") == series:
            return None
        if min(delta) < 0:
            return None
        state["name"] = map_name
        state["updated"] = int(time.time())
        if series is not None:
            state["series"] = series
        if delta in ([1, 0], [0, 1]):
            self.round(match, game, state, sum(scores), scores, delta.index(1))
            state["last_announced"] = sum(scores)
        elif sum(delta) > 1:
            state["gap"] = True
        state["scores"] = scores
        if finished:
            state.update(winner=ids.index(winner_id), finished=True)
        self.db.save_round_state(game_id, state)
        return game if state.get("finished") else None

    async def backfill(self, match, game, state):
        try:
            rounds = await self.feeds.rounds(game["id"])
        except ApiError as exc:
            LOG.warning("Раунды карты %s: %s", game["id"], exc)
            return
        ids = ids_for(match)
        last = [0, 0]
        for row in sorted(rounds, key=lambda row: row.get("round_number") or row.get("round") or 0):
            sides = [row.get(side) for side in SIDES]
            scores = score_for(sides, ids, "round_score") if all(isinstance(side, dict) for side in sides) else None
            if not scores:
                continue
            delta = [new - old for new, old in zip(scores, last)]
            if delta in ([1, 0], [0, 1]) and sum(scores) > state.get("last_announced", 0):
                self.round(match, game, state, sum(scores), scores, delta.index(1), row.get("outcome"))
            last = scores

    def summaries(self, match):
        if self.db.get_meta("final:" + match["id"]):
            return
        series = [0, 0]
        finished = []
        for number, game in enumerate(match["games"], 1):
            if game["number"] != number:
                break
            state = self.db.round_state(game["id"])
            if game.get("confirmed"):
                winner = ids_for(match).index(game["winner"])
                series[winner] += 1
                finished.append({"name": game["name"], "scores": game["scores"], "winner": winner})
                continue
            if not state.get("finished"):
                break
            if state.get("gap") and not state.get("backfilled"):
                break
            series[state["winner"]] += 1
            finished.append(state)
            final = bool(match["bo"] and max(series) > match["bo"] // 2)
            final = final or bool(match["status"] == "finished" and match["scores"] == series)
            upcoming = next((item["name"] for item in match["games"]
                             if item["number"] == game["number"] + 1), "")
            self.db.event(match["id"], game["number"] * 1000 + 999, int(time.time()),
                          map_message(match, finished, state, series, final, upcoming), {
                              "type": "series_finished" if final else "map_finished",
                              "map_number": game["number"], "map_name": state["name"],
                              "scores": state["scores"], "series_scores": series,
                              "winner_team_id": match["teams"][state["winner"]]["id"],
                          })
            if final:
                self.db.set_meta("final:" + match["id"], "1")
                break

    async def complete(self, match, game, state, *, force_backfill=False):
        if (state.get("gap") or force_backfill) and not state.get("backfilled"):
            await self.backfill(match, game, state)
            for number, scores, winner in state.pop("pending", []):
                self.round(match, game, state, number, scores, winner)
            self.db.save_round_state(game["id"], {**state, "backfilled": True})
        self.summaries(match)

    def cito_snapshot(self, match, snapshot, *, publish=True):
        teams = cito_teams(snapshot)
        names = [normalized(team["name"]) for team in match["teams"]]
        if set(names) != {normalized(label) for _, label in teams} or len(set(names)) != 2:
            return
        order = [names.index(normalized(label)) for _, label in teams]
        indexed = {key: order[i] for i, (key, _) in enumerate(teams) if key}
        games = {game["number"]: game for game in match["games"]}
        for item in snapshot.get("mapRounds") or []:
            number = item.get("mapNumber")
            if type(number) is not int or not 1 <= number <= 9:
                continue
            game = games.setdefault(number, {"id": f'cito:{match["id"]}:{number}', "number": number, "name": ""})
            state = self.db.round_state(game["id"])
            label = name(item.get("mapName"), game["name"] or f"Карта {number}")
            advertised = [item.get("team1Score"), item.get("team2Score")]
            completed = item.get("status") in ("completed", "finished")
            if not publish and not completed:
                continue
            state["name"] = label
            state["updated"] = int(time.time())
            game["name"] = label
            previous_count = state.get("cito_count")
            scores = [0, 0]
            count = 0
            for row in sorted(item.get("rounds") or [], key=lambda row: row.get("round") or 0):
                sequence = row.get("round")
                winner = indexed.get(str(row.get("winnerTeamId") or ""))
                reason = row.get("winReason")
                if sequence != count + 1 or winner is None:
                    break
                count += 1
                scores[winner] += 1
                happened = timestamp(row.get("endedAt"))
                if publish and (happened or (previous_count is not None and sequence > previous_count)):
                    self.round(
                        match, game, state, sequence, scores, winner,
                        {"bomb_defused": "defused", "bomb_exploded": "exploded",
                         "time_ran_out": "timeout", "t_killed": "eliminated", "ct_killed": "eliminated"}.get(reason, ""),
                        happened=happened, source="Cito",
                    )
            state["cito_count"] = max(previous_count or 0, count)
            if all(type(score) is int and score >= 0 for score in advertised):
                scores = [advertised[order.index(0)], advertised[order.index(1)]]
                if not state.get("finished") or (completed and scores[0] != scores[1]):
                    state["scores"] = scores
                if completed and scores[0] != scores[1]:
                    state.update(finished=True, winner=int(scores[1] > scores[0]), backfilled=True)
            self.db.save_round_state(game["id"], state)
        if publish:
            self.summaries({**match, "games": sorted(games.values(), key=lambda game: game["number"])})

    async def watch(self, match_id, url):
        try:
            from websockets.exceptions import WebSocketException
        except ImportError:
            LOG.error("Для live-трансляции установи websockets из requirements.txt.")
            return
        try:
            async with self.feeds.frames(url) as socket:
                async for message in socket:
                    if not isinstance(message, str):
                        continue
                    frame = json.loads(message)
                    match = self.db.match(match_id)
                    if isinstance(frame, dict) and match:
                        game = self.frame(match, frame)
                        if game:
                            await self.complete(match, game, self.db.round_state(game["id"]))
        except (WebSocketException, OSError, TimeoutError, ValueError) as exc:
            response = getattr(exc, "response", None)
            close = getattr(exc, "rcvd", None)
            code = response.status_code if response is not None else getattr(close, "code", None)
            if code in (401, 403, 4001, 4003):
                self.db.set_meta("live_unavailable:" + match_id, int(time.time()) + 900)
            LOG.info("Поток PandaScore %s закрыт (%s%s).", match_id, type(exc).__name__,
                     f", код {code}" if code is not None else "")

    async def sync_finished(self, match):
        if self.db.get_meta("final:" + match["id"]):
            return
        try:
            raws = await self.feeds.games(match["id"])
        except ApiError as exc:
            LOG.info("Детали карт %s: %s", match["id"], exc)
            raws = []
        ids = ids_for(match)
        games = {game["id"]: game for game in match["games"]}
        for raw in raws:
            game = panda_game(raw, team_ids=ids)
            saved = games.get(game["id"])
            scores = game["scores"]
            if not saved or not game["finished"] or game["winner"] not in ids or scores is None:
                continue
            winner = ids.index(game["winner"])
            if scores[winner] <= scores[1 - winner]:
                continue
            state = self.db.round_state(game["id"])
            if state.get("finished") and not state.get("gap"):
                continue
            state.update(name=game["name"] or saved["name"] or f'Карта {saved["number"]}',
                         finished=True, scores=scores, winner=winner)
            self.db.save_round_state(game["id"], state)
            await self.complete(match, saved, state, force_backfill=True)
        self.summaries(match)
        confirmed_score = self.series_score(match, self.map_states(match, raws))
        if not self.db.get_meta("final:" + match["id"]) and confirmed_score and match["winner"] in ids:
            winner = match["teams"][ids.index(match["winner"])]["name"]
            self.db.event(match["id"], 999_999, int(time.time()),
                          f"🏆 <b>GG! {escape(winner)} выигрывает серию</b>\n"
                          f'<b>{versus(confirmed_score)}</b> · {title(match)}', {
                              "type": "series_finished", "series_scores": confirmed_score,
                              "winner_team_id": match["winner"],
                          })
            self.db.set_meta("final:" + match["id"], "1")
