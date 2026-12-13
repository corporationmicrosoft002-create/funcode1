from datetime import date, datetime
import json
from pathlib import Path
import tempfile
import time
import unittest
from unittest.mock import AsyncMock, patch

from httpx import ASGITransport, AsyncClient

from api import create_app
from bot import Bot, COMMANDS, iso
from broadcast_ocr import ConfirmedReading, HEIGHT, Layout, Score, WIDTH
from cstv import Cstv, apply_cstv
from feeds import ApiError, Feeds, parse_panda, parse_tournament
from messages import map_win_rates
from live import cito_match
from messages import day_window
from official_calendar import parse_cct, tournament
from official_fixtures import OfficialFixtures, parse_blast, parse_pgl, parse_pgl_bracket, parse_public_schedule
from own_source import OwnMapResult, OwnMatch, reconcile_confirmed_maps


class CaptureTelegram:
    def __init__(self):
        self.messages = []

    async def send(self, chat, text, rows=None):
        self.messages.append((chat, text, rows))


def fixture(start, status="running"):
    return {
        "id": 42,
        "begin_at": start,
        "status": status,
        "number_of_games": 3,
        "opponents": [{"opponent": {"id": 10, "name": "Northstar"}},
                      {"opponent": {"id": 20, "name": "Redline"}}],
        "league": {"name": "Test Cup"},
        "tournament": {"id": 30, "tier": "s"},
        "games": [{"id": 100, "position": 1, "map": {"name": "Mirage"}},
                  {"id": 101, "position": 2, "map": {"name": "Ancient"}},
                  {"id": 102, "position": 3, "map": {"name": "Nuke"}}],
    }


def frame(game, map_name, score, winner=None, *, swapped=False):
    teams = [{"id": 10, "round_score": score[0]}, {"id": 20, "round_score": score[1]}]
    if swapped:
        teams.reverse()
    return {"game": {"id": game, "winner_id": winner, "finished": winner is not None},
            "map": {"name": map_name}, "counter_terrorists": teams[0], "terrorists": teams[1]}


class BotTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.environment = patch.dict("os.environ", {
            "DATABASE_URL": "", "SQLITE_PATH": str(Path(self.temp.name) / "test.sqlite3"),
            "CHANNEL_CHAT_ID": "", "PANDASCORE_TOKEN": "", "GGSCORE_API_KEY": "", "CITO_API_KEY": "",
            "CS2_OWN_SOURCE_ONLY": "0",
        })
        self.environment.start()
        self.addCleanup(self.environment.stop)
        self.bot = Bot(None, "test")
        self.bot.tg = CaptureTelegram()
        self.addCleanup(self.bot.db.connection.close)
        self.stamp = int(time.time())
        self.match = parse_panda(fixture(iso(self.stamp)))
        self.bot.db.save_match(self.match)

    async def test_round_map_and_series_in_order_across_restart(self):
        self.bot.db.chat("1", self.bot.zone)
        self.bot.db.subscribe("1", "rounds", self.match["id"], self.stamp - 1)
        for index, (game, map_name, winner) in enumerate(((100, "Mirage", 10), (101, "Ancient", 20),
                                                        (102, "Nuke", 10))):
            for round_index in range(1, 14):
                scores = [round_index, 0] if winner == 10 else [0, round_index]
                snapshot = frame(game, map_name, scores, winner if round_index == 13 else None,
                                 swapped=bool(round_index % 2))
                finished = self.bot.live.frame(self.match, snapshot)
                if finished:
                    await self.bot.live.complete(self.match, finished, self.bot.db.round_state(str(game)))
                    self.bot.live.frame(self.match, snapshot)
            events = self.bot.db.run("SELECT position FROM match_events ORDER BY position").fetchall()
            self.assertEqual(events[-2:], [((index + 1) * 1000 + 13,), ((index + 1) * 1000 + 999,)])
        with patch("bot.asyncio.sleep", return_value=None):
            for _ in range(5):
                await self.bot.dispatch()
            self.assertEqual(len(self.bot.tg.messages), 42)
            last = self.bot.tg.messages[-1][1]
            self.assertIn("GG! Northstar выигрывает серию", last)
            self.assertIn("2:1", last)
            self.assertIn("Mirage 13:0", last)
            restarted = Bot(None, "test")
            self.addCleanup(restarted.db.connection.close)
            restarted.tg = self.bot.tg
            await restarted.dispatch()
            self.assertEqual(len(restarted.tg.messages), 42)

    async def test_schedule_and_reminder(self):
        self.match = parse_panda(fixture(iso(self.stamp + 600), "not_started"))
        self.bot.db.save_match(self.match)
        _, begin, end = day_window(self.stamp, self.bot.zone, 0)
        offset = int(self.match["starts"] >= end)
        agenda, buttons = self.bot.agenda(self.bot.zone, offset)
        self.assertIn("Test Cup", agenda)
        self.assertEqual(buttons[1][0]["callback_data"], "match:p42")
        self.bot.db.chat("1", self.bot.zone)
        self.bot.db.subscribe("1", "remind", "p42", self.stamp)
        with patch("bot.asyncio.sleep", return_value=None):
            await self.bot.dispatch()
            await self.bot.dispatch()
            self.match["starts"] += 120
            self.bot.db.save_match(self.match)
            await self.bot.dispatch()
        self.assertEqual(len(self.bot.tg.messages), 2)
        self.assertIn("Скоро", self.bot.tg.messages[-1][1])

    async def test_catalog_and_personal_timezone(self):
        statuses = {"s": "Tier 1", "b": "Tier 2", "c": None}
        start = "2026-12-11T22:30:00Z"
        for number, (tier, label) in enumerate(statuses.items()):
            raw = fixture(start, "not_started")
            raw.update(id=42 + number, tournament={"id": 30 + number, "tier": tier},
                       league={"name": f"Test Cup {tier}"})
            record = parse_panda(raw)
            self.bot.db.save_match(record)
            self.assertEqual(record["tier"], label[-1] if label else None)
        self.bot.stages = [parse_tournament({"id": 31, "tier": "b", "name": "Tier 2 Cup",
                                            "teams": [{"id": 99, "name": "Team with no fixture"}]})]
        stamp = parse_panda(fixture("2026-12-11T20:00:00Z"))["starts"]
        with patch("bot.now", return_value=stamp):
            agenda, _ = self.bot.agenda("UTC", tier="2")
            self.assertIn("Test Cup b", agenda)
            self.assertNotIn("Test Cup s", agenda)
            self.assertNotIn("Test Cup c", agenda)
            agenda, _ = self.bot.agenda("Asia/Qyzylorda")
            self.assertIn("03:30", agenda)
            await self.bot.list_teams("1", "UTC", "Team with no fixture")
            self.assertIn("Ближайшие матчи пока не объявлены", self.bot.tg.messages[-1][1])
            await self.bot.list_tournaments("1", "UTC", "Tier 2 Cup")
            self.assertIn("Team with no fixture", self.bot.tg.messages[-1][1])
        self.assertEqual(len(COMMANDS), 24)

    async def test_webhook_authenticates_and_acknowledges_retries_once(self):
        self.bot.webhook_ready = True
        payload = b'{"update_id":11,"message":{"text":"/status","chat":{"id":1,"type":"private"}}}'
        async with self.api_client() as client:
            for secret, expected in (("invalid", 403), ("secret", 200), ("secret", 200)):
                reply = await client.post("/telegram", content=payload,
                                          headers={"X-Telegram-Bot-Api-Secret-Token": secret})
                self.assertEqual(reply.status_code, expected)
        self.assertEqual(len(self.bot.tg.messages), 1)
        self.assertIn("Статус данных", self.bot.tg.messages[0][1])

    def api_client(self):
        app = create_app(lambda: self.bot, "secret", "api-test-key")
        return AsyncClient(transport=ASGITransport(app=app), base_url="http://test",
                           headers={"Authorization": "Bearer api-test-key"})

    async def test_api_serves_tier_filters_and_confirmed_maps_from_shared_database(self):
        raw = fixture(iso(self.stamp - 60), "finished")
        raw.update(results=[{"team_id": 10, "score": 1}, {"team_id": 20, "score": 0}])
        raw["games"][0].update(status="finished", winner={"id": 10})
        self.bot.db.save_match(parse_panda(raw))
        self.bot.db.save_round_state("100", {"name": "Mirage", "scores": [7, 6]})
        async with self.api_client() as client:
            self.assertEqual((await client.get("/v1/matches", headers={"Authorization": ""})).status_code, 401)
            self.assertEqual((await client.get("/health")).json(), {"status": "ok", "ready": True})
            rows = (await client.get("/v1/matches", params={"tier": "1", "team": "northstar",
                                                            "status": "finished"})).json()
            self.assertEqual([row["id"] for row in rows["items"]], ["p42"])
            self.assertEqual((await client.get("/v1/matches?tier=2")).json()["total"], 0)
            self.assertEqual((await client.get("/v1/matches/missing")).status_code, 404)
            maps = (await client.get("/v1/matches/p42/maps")).json()
            self.assertIsNone(maps["items"][0]["scores"])
            self.assertFalse(maps["items"][0]["final_score_confirmed"])
            self.bot.db.save_round_state("100", {"name": "Mirage", "scores": [13, 8], "finished": True, "winner": 0})
            maps = (await client.get("/v1/matches/p42/maps")).json()
            self.assertEqual(maps["items"][0]["scores"], [13, 8])
            self.assertTrue(maps["items"][0]["final_score_confirmed"])
            self.assertEqual((await client.get("/v1/tournaments")).json()["items"][0]["id"], "t30")
            stats = (await client.get("/v1/teams/10/map-stats")).json()["items"]
            self.assertEqual(stats, [{"map": "Mirage", "played": 1, "wins": 1, "losses": 0, "win_rate": 1}])

    async def test_api_cursor_delivers_late_round_once_across_restart(self):
        self.bot.db.run("INSERT INTO events VALUES (?, ?, ?, ?)", "p42", 1007, self.stamp, "Legacy round")
        restarted = Bot(None, "test")
        original = self.bot
        self.bot = restarted
        self.addCleanup(restarted.db.connection.close)
        async with self.api_client() as client:
            path = "/v1/matches/p42/events"
            page = (await client.get(path)).json()
            self.assertEqual(page["items"][0]["round_number"], 7)
            after = page["next_cursor"]
            for _ in range(2):
                original.live.round(self.match, self.match["games"][0], {"name": "Mirage"}, 6, [4, 2], 0,
                                    "defused", happened=self.stamp - 30, source="Cito")
            newer = (await client.get(path, params={"after": after})).json()
            self.assertEqual([item["round_number"] for item in newer["items"]], [6])
            self.assertEqual(newer["items"][0]["win_reason"], "defused")
            self.assertEqual(newer["items"][0]["winner_team_id"], "10")
            self.assertEqual((await client.get(path, params={"after": newer["next_cursor"]})).json()["items"], [])

    async def test_own_source_rounds_feed_telegram_without_external_providers(self):
        with patch.dict("os.environ", {"CS2_OWN_SOURCE_ONLY": "1", "CITO_API_KEY": "sample",
                                      "PANDASCORE_TOKEN": "sample", "GGSCORE_API_KEY": "sample"}):
            own = Bot(None, "test")
        self.addCleanup(own.db.connection.close)
        own.tg = self.bot.tg
        self.bot = own
        self.assertFalse(any((own.feeds.cito_key, own.feeds.panda_key, own.feeds.gg_key)))
        self.assertFalse(own.db.match("p42"))
        async with self.api_client() as client:
            entry = {"slug": "gsi-test", "tournament": "Local Cup", "teams": ["Northstar", "Redline"],
                     "tier": "2", "best_of": 3, "starts_at": iso(self.stamp - 5)}
            own_root = "/v1/own/matches"
            self.assertEqual((await client.post(own_root, json=entry)).status_code, 201)
            self.assertEqual((await client.post(own_root, json=entry)).status_code, 409)
            path = own_root + "/o-gsi-test"
            config = (await client.get(path + "/config")).text
            token = config.split('"token" "')[1].split('"')[0]
            own.db.chat("1", own.zone)
            own.db.subscribe("1", "rounds", "o-gsi-test", self.stamp - 10)
            for map_index, name in enumerate(("de_mirage", "de_ancient")):
                for score in range(1, 14):
                    phase = "gameover" if score == 13 else "live"
                    sides = [{"name": "Northstar", "score": score}, {"name": "Redline", "score": 0}]
                    if score > 12:
                        sides.reverse()
                    snapshot = {"auth": {"token": token}, "provider": {"appid": 730}, "map": {
                        "name": name, "phase": phase, "team_ct": sides[0], "team_t": sides[1],
                    }}
                    if not map_index and score == 1:
                        rejected = {**snapshot, "auth": {"token": "incorrect"}}
                        self.assertEqual((await client.post(path + "/gsi", json=rejected)).status_code, 401)
                    self.assertEqual((await client.post(path + "/gsi", json=snapshot)).status_code, 204)
                await client.post(path + "/gsi", json=snapshot)
            api_path = "/v1/matches/o-gsi-test"
            result = (await client.get(api_path)).json()
            self.assertEqual((result["status"], result["scores"]), ("finished", [2, 0]))
            events = (await client.get(api_path + "/events")).json()["items"]
            self.assertEqual(len(events), 28)
            self.assertEqual(events[13]["type"], "map_finished")
            self.assertEqual(events[-1]["type"], "series_finished")
            self.assertTrue(all(event["source"] == "CS2 GSI" for event in events if event["type"] == "round_finished"))
            with patch("bot.asyncio.sleep", return_value=None):
                for _ in range(4):
                    await own.dispatch()
            self.assertEqual(len(own.tg.messages), len(events))
            self.assertIn("GG!", own.tg.messages[-1][1])

    async def test_gsi_recovers_only_proven_rounds_and_rejects_stale_and_incomplete_scores(self):
        async with self.api_client() as client:
            root = "/v1/own/matches"
            entry = {"slug": "gap-test", "tournament": "Test Cup", "teams": ["Northstar", "Redline"],
                     "tier": "1", "best_of": 1, "starts_at": iso(self.stamp)}
            response = await client.post(root, json=entry)
            self.assertEqual(response.json()["ingestion"]["status"], "waiting_for_client")
            path = root + "/o-gap-test"
            config = (await client.get(path + "/config")).text
            token = config.split('"token" "')[1].split('"')[0]
            api_path = "/v1/matches/o-gap-test"

            async def packet(scores, phase="live", clock=0, opponent="Redline"):
                response = await client.post(path + "/gsi", json={
                    "auth": {"token": token}, "provider": {"appid": 730, "timestamp": self.stamp + clock},
                    "map": {"name": "de_mirage", "phase": phase, "team_ct": {"name": "Northstar", "score": scores[0]},
                            "team_t": {"name": opponent, "score": scores[1]},
                            "round_wins": {"2": "ct_win_elimination"}},
                })
                self.assertEqual(response.status_code, 204)

            await packet([0, 0], opponent="Team B")
            result = (await client.get(api_path)).json()
            self.assertEqual(result["status"], "scheduled")
            self.assertEqual(result["ingestion"]["status"], "team_names_mismatch")
            with patch.object(self.bot.db, "save_match", side_effect=RuntimeError("interrupted write")):
                with self.assertRaises(RuntimeError):
                    await packet([3, 0], phase="freezetime", clock=1)
            self.assertEqual((await client.get(api_path + "/events")).json()["items"], [])
            self.assertEqual((await client.get(api_path)).json()["status"], "scheduled")
            await packet([3, 0], phase="freezetime", clock=1)
            await packet([3, 0], phase="freezetime", clock=1)
            events = (await client.get(api_path + "/events")).json()["items"]
            self.assertEqual([event["scores"] for event in events], [[1, 0], [2, 0], [3, 0]])
            self.assertTrue(all(event["recovered"] for event in events))
            self.assertEqual(events[1]["win_reason"], "eliminated")
            await packet([7, 6], phase="gameover", clock=2)
            await packet([13, 8], phase="gameover", clock=-1)
            result = (await client.get(api_path)).json()
            self.assertEqual(result["status"], "live")
            self.assertEqual(result["ingestion"]["status"], "awaiting_final_score")
            maps = (await client.get(api_path + "/maps")).json()["items"]
            self.assertEqual(maps[0]["scores"], [7, 6])
            self.assertFalse(maps[0]["final_score_confirmed"])
            self.assertEqual(maps[0]["missing_rounds"], 10)
            await packet([13, 8], phase="gameover", clock=3)
            await packet([13, 8], phase="gameover", clock=3)
            events = (await client.get(api_path + "/events")).json()["items"]
            self.assertEqual(len(events), 4)
            self.assertEqual(events[-1]["type"], "series_finished")
            self.assertEqual(events[-1]["scores"], [13, 8])

    async def test_persistent_gsi_client_reports_presence_and_only_updates_bound_match(self):
        async with self.api_client() as client:
            root = "/v1/own/clients/test-pc"
            response = await client.put(root, json={})
            self.assertFalse(response.json()["online"])
            config = (await client.get(root + "/config")).text
            token = config.split('"token" "')[1].split('"')[0]
            payload = {"auth": {"token": token}, "provider": {"appid": 730}, "map": {
                "phase": "live", "name": "de_mirage", "team_ct": {"name": "Northstar", "score": 1},
                "team_t": {"name": "Redline", "score": 0},
            }}
            self.assertEqual((await client.post(root + "/gsi", json=payload)).status_code, 204)
            self.assertTrue((await client.get(root)).json()["online"])
            entry = {"slug": "client-test", "tournament": "Test Cup", "teams": ["Northstar", "Redline"],
                     "tier": "2", "best_of": 1, "starts_at": iso(self.stamp)}
            await client.post("/v1/own/matches", json=entry)
            match_path = "/v1/matches/o-client-test"
            self.assertEqual((await client.get(match_path)).json()["status"], "scheduled")
            self.assertEqual((await client.put(root, json={"match_id": "p42"})).status_code, 404)
            self.assertEqual((await client.put(root, json={"match_id": "o-client-test"})).status_code, 200)
            self.assertEqual((await client.post("/v1/own/matches/o-client-test/gsi", json=payload)).status_code, 401)
            self.assertEqual((await client.post(root + "/gsi", json=payload)).status_code, 204)
            maps = (await client.get(match_path + "/maps")).json()["items"]
            self.assertEqual(maps[0]["scores"], [1, 0])
            await client.put(root, json={"match_id": None})
            payload["map"]["team_ct"]["score"] = 2
            await client.post(root + "/gsi", json=payload)
            events = (await client.get(match_path + "/events")).json()["items"]
            self.assertEqual(len(events), 1)

    async def test_broadcast_reads_team_order_and_requires_confirmation(self):
        layout = Layout({
            "left_team": [0, 0, 12, 12], "right_team": [12, 0, 12, 12],
            "left_score": [0, 12, 12, 12], "right_score": [12, 12, 12, 12],
            "map_name": [24, 0, 12, 12], "final": [24, 12, 12, 12],
            "teams": [["FURIA"], ["Spirit"]], "maps": ["Mirage"], "final_text": ["Map winner"],
        })
        frame = b"\xff" * (WIDTH * HEIGHT)
        ocr = AsyncMock(side_effect=["Spirit", "FURIA", "Mirage", "6", "7",
                                    "Spirit", "FURIA", "Mirage", "8", "13", "Map winner"])
        live_reading = await layout.read(frame, ocr)
        final_reading = await layout.read(frame, ocr)
        self.assertEqual(live_reading, Score("Mirage", (7, 6), False))
        self.assertEqual(final_reading, Score("Mirage", (13, 8), True))
        self.assertTrue(ocr.await_args_list[0].args[0].startswith(b"P5\n56 56\n"))
        gate = ConfirmedReading()
        self.assertFalse(gate.ready(live_reading, 10))
        self.assertFalse(gate.ready(None, 12))
        self.assertFalse(gate.ready(live_reading, 14))
        self.assertTrue(gate.ready(live_reading, 16))
        gate.sent(live_reading, 16)
        self.assertFalse(gate.ready(final_reading, 18))
        self.assertFalse(gate.ready(final_reading, 20))
        self.assertTrue(gate.ready(final_reading, 90))

    async def test_broadcast_worker_token_is_scoped_and_final_score_is_validated(self):
        async with self.api_client() as client:
            entry = {"slug": "ocr-test", "tournament": "Test Cup", "teams": ["FURIA", "Spirit"],
                     "tier": "1", "best_of": 1, "starts_at": iso(self.stamp)}
            root = "/v1/own/matches"
            await client.post(root, json=entry)
            broadcast = root + "/o-ocr-test/broadcast"
            config = (await client.get(broadcast + "/config")).json()
            authorization = {"Authorization": "Bearer " + config["worker_token"]}
            data = {"map_name": "Mirage", "scores": [0, 0], "map_finished": False}
            self.assertEqual((await client.post(broadcast + "/score", json=data)).status_code, 401)
            self.assertEqual((await client.get(broadcast + "/config", headers=authorization)).status_code, 401)
            await client.post(broadcast + "/score", headers=authorization, json=data)
            await client.post(broadcast + "/score", headers=authorization, json={**data, "scores": [1, 0]})
            early = {**data, "scores": [7, 6], "map_finished": True}
            reply = await client.post(broadcast + "/score", headers=authorization, json=early)
            self.assertFalse(reply.json()["series_finished"])
            path = "/v1/matches/o-ocr-test"
            self.assertFalse((await client.get(path + "/maps")).json()["items"][0]["final_score_confirmed"])
            final = {**data, "scores": [13, 8], "map_finished": True}
            self.assertTrue((await client.post(broadcast + "/score", headers=authorization,
                                               json=final)).json()["series_finished"])
            await client.post(broadcast + "/score", headers=authorization, json=final)
            events = (await client.get(path + "/events")).json()["items"]
            self.assertEqual([event["type"] for event in events], ["round_finished", "series_finished"])
            self.assertEqual(events[0]["source"], "OCR трансляции")

    async def test_own_match_can_publish_official_links_and_verified_results(self):
        async with self.api_client() as client:
            root = "/v1/own/matches"
            entry = {"slug": "verified-result", "tournament": "Tournament", "teams": ["Northstar", "Redline"],
                     "tier": "1", "best_of": 3, "starts_at": iso(self.stamp - 3600), "stage": "Полуфинал",
                     "stream": "https://example.org/broadcast", "official_page": "https://example.org/event"}
            scores = [{"name": "Mirage", "scores": [7, 6]}, {"name": "Ancient", "scores": [13, 8]}]
            self.assertEqual((await client.post(root, json={**entry, "results": scores})).status_code, 422)
            scores[0]["scores"] = [16, 14]
            reply = await client.post(root, json={**entry, "results": scores})
            self.assertEqual(reply.status_code, 201)
            match = reply.json()
            self.assertEqual((match["status"], match["scores"]), ("finished", [2, 0]))
            self.assertEqual(match["stream"], entry["stream"])
            self.assertEqual(match["sources"], {"Организатор": entry["official_page"]})
            path = "/v1/matches/o-verified-result"
            maps = (await client.get(path + "/maps")).json()["items"]
            self.assertTrue(all(item["final_score_confirmed"] for item in maps[:2]))
            self.assertEqual((await client.get(path + "/events")).json()["items"], [])
            await self.bot.update({"message": {"text": "/start o-verified-result",
                                                 "chat": {"id": 1, "type": "private"}}})
            _, card, buttons = self.bot.tg.messages[-1]
            self.assertIn("Счёт серии · <b>2:0</b>", card)
            self.assertIn("Полуфинал", card)
            self.assertTrue(any(button.get("url") == entry["stream"] for row in buttons for button in row))

    async def test_official_import_is_idempotent_and_shows_the_pgl_final_in_local_time(self):
        stamp = 1797144000
        with patch("bot.now", return_value=stamp), patch("own_source.time", return_value=stamp):
            self.bot.import_official_matches()
            self.bot.import_official_matches()
            text, _ = self.bot.agenda("Asia/Qyzylorda", mode="0")
            self.assertIn("15:00", text)
            self.assertIn("FURIA", text)
        matches = self.bot.db.matches(stamp - 2 * 86400, stamp + 86400)
        ids = [match["id"] for match in matches if match["id"].startswith("o-pgl-singapore-")]
        self.assertEqual(len(ids), 4)

    async def test_official_schedule_moves_existing_tier_two_match_and_ignores_placeholders(self):
        event = tournament("CCT 2027 Europe Series 1", "2", date(2027, 1, 1), date(2027, 1, 31),
                           "https://cctour.gg/cs2/")
        stamp = int(datetime.fromisoformat("2027-01-05T10:00:00+00:00").timestamp())
        row = {"@type": "SportsEvent", "@id": "first-match", "name": "Opening BO3",
               "startDate": "2027-01-05T19:00:00+02:00",
               "competitor": [{"name": "Northstar"}, {"name": "Redline"}]}
        fake = {**row, "@id": "second-match", "competitor": [{"name": "TBA"}, {"name": "Redline"}]}
        other = {**row, "@id": "different-event", "superEvent": {"name": "Different Event"}}

        def schedule():
            payload = {"@type": "SportsEvent", "name": event["event"], "subEvent": [row, fake, other]}
            return f'<script type="application/ld+json">{json.dumps(payload)}</script>'

        source = OfficialFixtures(self.bot)
        entries = list(parse_public_schedule(schedule(), event, shared=True))
        self.assertEqual(len(entries), 1)
        self.assertEqual(source.save(*entries[0], stamp), "added")
        row["startDate"] = "2027-01-05T21:30:00+02:00"
        entry = next(parse_public_schedule(schedule(), event, shared=True))
        self.assertEqual(source.save(*entry, stamp), "updated")
        self.assertIsNone(source.save(*entry, stamp))
        cards = [match for match in self.bot.db.matches(stamp, stamp + 86400) if match["tier"] == "2"]
        self.assertEqual(len(cards), 1)
        self.assertEqual(datetime.fromtimestamp(cards[0]["starts"]).timestamp(),
                         datetime.fromisoformat(row["startDate"]).timestamp())

    async def test_pgl_official_schedule_connects_cstv_and_retains_live_data(self):
        event = tournament("PGL Test", "1", date(2027, 1, 6), date(2027, 1, 8),
                           "https://www.pglesports.com/cs2/pgl-test/")
        listing = ('{leftTeam:"Northstar",rightTeam:"Redline",format:"BO3",date:"07.01.2027",'
                   'time:"13:00",round:"Opening match",stream:"main",timeZone:"EET"}')
        pgl = 'playcast &quot;https://cstv.fragnet.net/a&quot; playcast &quot;https://cstv.fragnet.net/b&quot;'
        entry = next(parse_pgl(listing, pgl, event))
        self.assertEqual(str(entry[0].cstv_url), "https://cstv.fragnet.net/a")
        source = OfficialFixtures(self.bot)
        stamp = int(entry[0].starts_at.timestamp())
        self.assertEqual(source.save(*entry, stamp), "added")
        match = self.bot.db.match("o-" + entry[0].slug)
        match.update(status="live", provider_updated=stamp + 80)
        self.bot.db.save_match(match)
        maps = [("de_nuke", [13, 7]), ("de_ancient", [16, 14])]
        self.assertIsNone(source.save(entry[0], "finished", [2, 0], maps, stamp + 100))
        self.assertEqual(source.save(entry[0], "finished", [2, 0], maps, stamp + 400), "updated")
        saved = self.bot.db.match(match["id"])
        self.assertEqual((saved["status"], saved["scores"]), ("finished", [2, 0]))
        self.assertEqual([game["scores"] for game in saved["games"]], [[13, 7], [16, 14], None])
        self.assertIsNone(source.save(*entry, stamp + 500))

    def test_pgl_major_bracket_hides_unassigned_winners_and_keeps_known_dates(self):
        event = tournament("PGL Major Singapore 2026", "1", date(2026, 11, 24), date(2026, 12, 13),
                           "https://www.pglesports.com/cs2/pgl-major-singapore-2026/")
        bracket = ('<div class="po-cell" data-node="SF1">'
                   '<div class="when"><span>December 12</span><span>17:00 SGT</span></div>'
                   '<div class="nm">Winner QF1</div><div class="s">–</div>'
                   '<div class="nm">Winner QF2</div><div class="s">–</div></div>'
                   '<div class="po-cell" data-node="F">'
                   '<div class="when"><span>December 13</span><span>18:00 SGT</span></div>'
                   '<div class="nm">Natus Vincere</div><div class="s">–</div>'
                   '<div class="nm">FURIA</div><div class="s">–</div></div>')
        [final] = list(parse_pgl_bracket(bracket, event))
        self.assertEqual(final[0].slug, "pgl-singapore-final")
        self.assertEqual(iso(final[0].starts_at.timestamp()), "2026-12-13T10:00:00+00:00")

    async def test_major_archive_separates_rematches_and_registers_rosters_without_fixtures(self):
        event = tournament("PGL Major Singapore 2026", "1", date(2026, 11, 24), date(2026, 12, 13),
                           "https://www.pglesports.com/cs2/pgl-major-singapore-2026/")
        source = OfficialFixtures(self.bot)
        page = '<script src="/_next/static/chunks/271-abcd12.js"></script>'
        script = "a=t(271),b=build([a.stage1Matches]);"
        match = ('{leftTeam:"FURIA",rightTeam:"Natus Vincere",format:"BO1",time:"13:00",'
                 'timeZone:"SGT",round:"Round 2",date:"24.11.2026",status:"end",leftScore:1,rightScore:0}')
        source.pgl_script = AsyncMock(return_value=match + "," + match.replace("24.11", "28.11"))
        stamp = int(datetime.fromisoformat("2026-12-13T10:00:00+00:00").timestamp())
        await source.load_major_archive(event["official_url"], page, script, event, stamp)
        await source.load_major_archive(event["official_url"], page, script, event, stamp)
        rows = [row for row in self.bot.db.matches(event["starts"], event["ends"])
                if row["tournament"] == event["id"]]
        self.assertEqual(len(rows), 2)
        self.assertNotEqual(rows[0]["id"], rows[1]["id"])
        self.assertEqual(source.pgl_script.await_count, 1)
        self.bot.official_stages, self.bot.cct_stages = [event], {}
        self.bot.stages = source.calendar()
        await self.bot.list_teams("1", "UTC", tournament=event["id"])
        self.assertIn("Участники турнира</b> · 2", self.bot.tg.messages[-1][1])

    async def test_blast_ignores_matches_from_other_tournaments_embedded_on_same_page(self):
        event = tournament("BLAST Premier Test", "1", date(2027, 1, 1), date(2027, 1, 31),
                           "https://blast.tv/cs/tournaments/test")
        values = []

        def item(value):
            if isinstance(value, dict):
                value = {f"_{item(key)}": item(child) for key, child in value.items()}
            elif isinstance(value, list):
                value = [item(child) for child in value]
            values.append(value)
            return len(values) - 1

        row = {"uuid": "abcdef00-1234-5678-9abc-abcdef000001", "timeOfSeries": "2027-01-07T18:00:00Z",
               "type": "BO3", "teamA": {"name": "Northstar"}, "teamB": {"name": "Redline"}}
        item({"parentTournamentName": event["event"], "matches": [row]})
        item({"parentTournamentName": "BLAST Premier Another Event",
              "matches": [{**row, "uuid": "abcdef00-1234-5678-9abc-abcdef000002"}]})
        html = f'<script>window.__reactRouterContext.streamController.enqueue({json.dumps(json.dumps(values))})</script>'
        rows = list(parse_blast(html, event, event["event"]))
        self.assertEqual([(entry.teams, status) for entry, status, _, _ in rows], [(("Northstar", "Redline"), "scheduled")])

    async def test_official_live_series_updates_map_scores_without_inventing_rounds(self):
        source = OfficialFixtures(self.bot)
        entry = {"slug": "blast-live", "tournament": "BLAST Premier Test", "teams": ["Northstar", "Redline"],
                 "tier": "1", "best_of": 3, "starts_at": iso(self.stamp - 60)}
        async with self.api_client() as client:
            self.assertEqual((await client.post("/v1/own/matches", json=entry)).status_code, 201)
            match_entry = OwnMatch.model_validate(entry)
            maps = [("de_mirage", [8, 13]), ("de_ancient", [16, 14])]
            match_id = "o-blast-live"
            self.assertEqual(source.save(match_entry, "live", [0, 1], maps[:1], self.stamp), "updated")
            self.assertEqual(source.save(match_entry, "live", [1, 1], maps, self.stamp + 20), "updated")
            self.assertIsNone(source.save(match_entry, "live", [0, 1], maps[:1], self.stamp + 30))
            self.assertEqual(self.bot.db.match(match_id)["scores"], [1, 1])
            self.assertEqual([row["scores"] for row in self.bot.live.map_states(self.bot.db.match(match_id))],
                             [[8, 13], [16, 14], None])
            self.assertEqual(self.bot.db.event_feed(match_id, 0, 10), [])

    async def test_cstv_validates_teams_and_scores_across_a_side_swap(self):
        async with self.api_client() as client:
            entry = {"slug": "cstv-test", "tournament": "PGL Major Singapore 2026", "teams": ["G2 Esports", "The One"],
                     "tier": "1", "best_of": 1, "starts_at": iso(self.stamp - 60)}
            self.assertEqual((await client.post("/v1/own/matches", json=entry)).status_code, 201)
            match_id = "o-cstv-test"
            def snapshot(teams, scores, **extra):
                return apply_cstv(self.bot, [self.bot.db.match(match_id)],
                                  {"teams": teams, "scores": scores, "map": "de_mirage", **extra})
            self.assertFalse(snapshot(["NAVI", "G2"], [0, 0]))
            self.assertTrue(snapshot(["1win", "G2"], [0, 0]))
            self.assertTrue(snapshot(["1win", "G2"], [0, 1], winner=3, reason="defused"))
            self.assertTrue(snapshot(["G2", "THE ONE"], [7, 6], finished=True))
            match = self.bot.db.match(match_id)
            self.assertEqual(match["status"], "live")
            self.assertEqual(self.bot.live.map_states(match)[0]["scores"], [7, 6])
            self.assertTrue(snapshot(["G2", "THE ONE"], [13, 8], finished=True))
            match = self.bot.db.match(match_id)
            self.assertEqual(match["status"], "finished")
            self.assertEqual(match["scores"], [1, 0])
            events = (await client.get(f"/v1/matches/{match_id}/events")).json()["items"]
            self.assertEqual([item["type"] for item in events], ["round_finished", "series_finished"])
            self.assertEqual(events[0]["source"], "PGL CSTV")
            self.assertEqual(events[0]["win_reason"], "defused")

    async def test_new_tournament_can_use_its_own_approved_cstv_relay(self):
        async with self.api_client() as client:
            entry = {"slug": "other-feed", "tournament": "Another Cup", "teams": ["Northstar", "Redline"],
                     "tier": "2", "best_of": 1, "starts_at": iso(self.stamp)}
            root = "/v1/own/matches"
            await client.post(root, json=entry)
            path = root + "/o-other-feed/cstv"
            self.assertEqual((await client.put(path, json={"url": "https://example.org/live"})).status_code, 422)
            result = await client.put(path, json={"url": "https://cstv.fragnet.net/b"})
            self.assertTrue(result.json()["cstv_configured"])
            groups = Cstv(self.bot).candidates()
            self.assertEqual([match["id"] for match in groups["https://cstv.fragnet.net/b"]], ["o-other-feed"])

    async def test_cstv_checkpoint_survives_restart_and_blocks_out_of_order_scores(self):
        relay = "https://cstv.fragnet.net/a"
        match_id = "o-resume-feed"
        async with self.api_client() as client:
            entry = {"slug": "resume-feed", "tournament": "Test Cup", "teams": ["Northstar", "Redline"],
                     "tier": "2", "best_of": 1, "starts_at": iso(self.stamp - 60), "cstv_url": relay}
            self.assertEqual((await client.post("/v1/own/matches", json=entry)).status_code, 201)
        def snapshot(bot, frag, scores, finished=False):
            return apply_cstv(bot, [bot.db.match(match_id)], {
                "map": "de_mirage", "teams": ["Northstar", "Redline"], "scores": scores,
                "finished": finished, "cursor": {"map": "de_mirage", "fragment": frag, "tick": frag * 64,
                                                   "signup": 0, "protocol": 5},
            }, relay)
        self.assertTrue(snapshot(self.bot, 10, [1, 0]))
        restarted = Bot(None, "test")
        self.addCleanup(restarted.db.connection.close)
        self.assertEqual(restarted.db.match(match_id)["gsi"]["checkpoint"]["fragment"], 10)
        self.assertFalse(snapshot(restarted, 9, [2, 0]))
        self.assertFalse(snapshot(restarted, 10, [1, 0]))
        self.assertTrue(snapshot(restarted, 11, [2, 0]))
        self.assertEqual([row[1] for row in restarted.db.event_feed(match_id, 0, 10)], [1001, 1002])
        self.assertTrue(snapshot(restarted, 32, [13, 12], finished=True))
        self.assertEqual(restarted.db.match(match_id)["status"], "live")
        self.assertTrue(snapshot(restarted, 37, [16, 14], finished=True))
        self.assertEqual(restarted.db.match(match_id)["status"], "finished")

    async def test_cstv_relay_handover_needs_stale_primary_and_matching_teams(self):
        first, backup = ("https://cstv.fragnet.net/" + channel for channel in "ab")
        match_id = "o-relay-failover"
        async with self.api_client() as client:
            entry = {"slug": "relay-failover", "tournament": "PGL Major Singapore 2026",
                     "teams": ["Natus Vincere", "FURIA"], "tier": "1", "best_of": 3,
                     "starts_at": iso(self.stamp - 60), "cstv_url": first}
            self.assertEqual((await client.post("/v1/own/matches", json=entry)).status_code, 201)
        self.assertEqual(list(Cstv(self.bot).candidates()), [first, backup])

        def snapshot(relay, elapsed, fragment, scores, teams=("NAVI", "FURIA")):
            with patch("cstv.time", return_value=self.stamp + elapsed):
                return apply_cstv(self.bot, [self.bot.db.match(match_id)], {
                    "map": "de_mirage", "teams": list(teams), "scores": scores,
                    "cursor": {"map": "de_mirage", "fragment": fragment, "tick": fragment * 64,
                               "signup": 0, "protocol": 5},
                }, relay)

        self.assertTrue(snapshot(first, 0, 100, [1, 0]))
        self.assertFalse(snapshot(backup, 30, 20, [2, 0]))
        self.assertFalse(snapshot(first, 40, 100, [1, 0]))
        self.assertFalse(snapshot(backup, 50, 21, [2, 0], teams=("NAVI", "Vitality")))
        self.assertTrue(snapshot(backup, 50, 21, [2, 0]))
        self.assertFalse(snapshot(first, 60, 120, [3, 0]))
        self.assertEqual(self.bot.db.match(match_id)["gsi"]["checkpoint"]["relay"], backup)
        self.assertEqual([row[1] for row in self.bot.db.event_feed(match_id, 0, 10)], [1001, 1002])

    async def test_cstv_archive_only_finishes_the_same_previously_observed_map(self):
        relay = "https://cstv.fragnet.net/a"
        match_id = "o-archive-final"
        async with self.api_client() as client:
            entry = {"slug": "archive-final", "tournament": "Test Cup", "teams": ["Northstar", "Redline"],
                     "tier": "1", "best_of": 1, "starts_at": iso(self.stamp - 3600), "cstv_url": relay}
            self.assertEqual((await client.post("/v1/own/matches", json=entry)).status_code, 201)
        initial = {"map": "de_dust2", "teams": ["Northstar", "Redline"], "scores": [12, 11],
                   "cursor": {"map": "de_dust2", "fragment": 100, "tick": 6400, "signup": 0, "protocol": 5}}
        archive = {**initial, "scores": [13, 11], "finished": True, "archive_at": self.stamp - 120,
                   "cursor": {**initial["cursor"], "fragment": 101, "tick": 6464}}

        def apply(snapshot):
            return apply_cstv(self.bot, [self.bot.db.match(match_id)], snapshot, relay)

        self.assertFalse(apply(archive))
        with patch("cstv.time", return_value=self.stamp - 160):
            self.assertTrue(apply(initial))
        self.assertFalse(apply({**archive, "finished": False}))
        self.assertFalse(apply({**archive, "scores": [13, 12]}))
        self.assertFalse(apply({**archive, "cursor": {**archive["cursor"], "signup": 1}}))
        self.assertTrue(apply(archive))
        match = self.bot.db.match(match_id)
        self.assertEqual(match["status"], "finished")
        self.assertEqual(match["gsi"]["received_at"], self.stamp - 120)
        self.assertEqual(self.bot.live.map_states(match)[0]["scores"], [13, 11])

    async def test_cstv_shows_a_fresh_map_score_when_the_previous_result_is_missing(self):
        relay = "https://cstv.fragnet.net/a"
        match_id = "o-clock-recovery"
        async with self.api_client() as client:
            entry = {"slug": "clock-recovery", "tournament": "Test Cup", "teams": ["Northstar", "Redline"],
                     "tier": "1", "best_of": 3, "starts_at": iso(self.stamp - 500), "cstv_url": relay}
            self.assertEqual((await client.post("/v1/own/matches", json=entry)).status_code, 201)

        def emit(map_name, elapsed, tick, scores):
            snapshot = {"map": map_name, "teams": ["Northstar", "Redline"], "scores": scores,
                        "cursor": {"map": map_name, "fragment": tick, "tick": tick, "signup": 0, "protocol": 5}}
            with patch("cstv.time", return_value=self.stamp + elapsed):
                return apply_cstv(self.bot, [self.bot.db.match(match_id)], snapshot, relay)

        self.assertTrue(emit("de_mirage", -150, 99, [12, 11]))
        self.assertTrue(emit("de_ancient", 0, 10, [4, 2]))
        self.assertFalse(emit("de_ancient", 1, 9, [5, 2]))
        match = self.bot.db.match(match_id)
        card = await self.bot.map_overview(match, "UTC")
        self.assertIn("Ancient · <b>4:2</b>", card)
        self.assertIn("Итог предыдущей карты уточняется", card)
        self.assertNotIn("Ждём новые раунды", card)
        self.assertFalse(self.bot.db.round_state(match_id + ":2"))
        self.assertEqual(self.bot.db.event_feed(match_id, 0, 10), [])

    async def test_confirmed_bo5_maps_correct_existing_score_and_continue_on_map_four(self):
        match_id = "o-confirmed-maps"
        entry = {"slug": "confirmed-maps", "tournament": "PGL Test", "teams": ["Natus Vincere", "FURIA"],
                 "tier": "1", "best_of": 5, "starts_at": iso(self.stamp - 1800)}
        async with self.api_client() as client:
            self.assertEqual((await client.post("/v1/own/matches", json=entry)).status_code, 201)
        match = self.bot.db.match(match_id)
        match.update(status="live", scores=[1, 1])
        self.bot.db.save_match(match)
        self.bot.db.save_round_state(match_id + ":1", {"name": "Ancient", "scores": [7, 13], "winner": 1,
                                                       "finished": True})
        self.bot.db.save_round_state(match_id + ":2", {"name": "Inferno", "scores": [13, 8], "winner": 0,
                                                       "finished": True})
        results = [OwnMapResult(name=label, scores=scores) for label, scores in
                   [("Dust2", [5, 13]), ("Ancient", [7, 13]), ("Inferno", [13, 8])]]
        self.assertTrue(reconcile_confirmed_maps(self.bot, match, entry["teams"], results, self.stamp))
        corrected = self.bot.db.match(match_id)
        self.assertEqual((corrected["status"], corrected["scores"]), ("live", [1, 2]))
        self.assertEqual([(game["name"], game["scores"]) for game in self.bot.live.map_states(corrected)[:3]],
                         [("Dust2", [5, 13]), ("Ancient", [7, 13]), ("Inferno", [13, 8])])
        self.assertFalse(reconcile_confirmed_maps(self.bot, corrected, entry["teams"], results, self.stamp))
        self.assertEqual(self.bot.db.event_feed(match_id, 0, 10), [])
        self.assertTrue(apply_cstv(self.bot, [corrected], {
            "map": "de_cache", "teams": ["Natus Vincere", "FURIA"], "scores": [9, 13], "winner": 3,
        }))
        done = self.bot.db.match(match_id)
        self.assertEqual((done["status"], done["scores"]), ("finished", [1, 3]))
        [summary] = self.bot.db.event_feed(match_id, 0, 10)
        self.assertEqual(summary[1], 4999)

    async def test_cstv_map_change_recovers_terminal_score_only(self):
        match_id = "o-map-change"
        async with self.api_client() as client:
            entry = {"slug": "map-change", "tournament": "Test Cup", "teams": ["Northstar", "Redline"],
                     "tier": "2", "best_of": 3, "starts_at": iso(self.stamp - 60)}
            self.assertEqual((await client.post("/v1/own/matches", json=entry)).status_code, 201)
        def snapshot(map_name, scores):
            apply_cstv(self.bot, [self.bot.db.match(match_id)], {
                "map": map_name, "teams": ["Northstar", "Redline"], "scores": scores,
            })
        snapshot("de_mirage", [12, 8])
        snapshot("de_ancient", [0, 0])
        self.assertFalse(self.bot.db.round_state(match_id + ":1").get("finished"))
        self.assertFalse(self.bot.db.round_state(match_id + ":2"))
        snapshot("de_mirage", [13, 8])
        snapshot("de_ancient", [4, 2])
        self.assertTrue(self.bot.db.round_state(match_id + ":1")["finished"])
        self.assertEqual(self.bot.db.round_state(match_id + ":2")["name"], "Ancient")
        self.assertEqual(self.bot.db.round_state(match_id + ":2")["missing_rounds"], 6)
        self.assertEqual(self.bot.db.match(match_id)["scores"], [1, 0])

    async def test_cct_calendar_preserves_date_ranges_in_tournament_cards(self):
        rows = parse_cct("| Series 5 | invite | seed | 29 May – 6 Jun 2027 |\n"
                         "| Series 6 | invite | seed | 12 – 20 Jun 2027 |", "Europe")
        self.bot.stages = rows
        async with self.api_client() as client:
            result = (await client.get("/v1/tournaments?tier=2")).json()["items"]
            self.assertEqual([(row["starts_on"], row["ends_on"]) for row in result],
                             [("2027-05-29", "2027-06-06"), ("2027-06-12", "2027-06-20")])
        await self.bot.list_tournaments("1", "America/Los_Angeles", query="CCT 2027 Europe Series 5")
        text, buttons = self.bot.tg.messages[-1][1:]
        self.assertIn("29.05.2027", text)
        self.assertTrue(buttons[0][0]["url"].startswith("https://github.com/CCT-CS2/"))

    async def test_valve_snapshot_when_github_api_is_rate_limited(self):
        session = type("Session", (), {})()
        session.request = AsyncMock(side_effect=ApiError("GitHub", 403))
        session.text = AsyncMock(return_value="| 3 | 1800 | Vitality | Roster |")
        ranks = await Feeds(session, None, None).valve_rankings(date(2026, 12, 11))
        self.assertEqual(ranks, {"vitality": 3})
        self.assertIn("standings_global_2026_12_07.md", session.text.await_args.args[1])

    async def test_pandascore_uses_only_discovered_frames_endpoints(self):
        feeds = Feeds(None, "test", None)
        feeds.panda = AsyncMock(return_value=[{"endpoints": [
            {"match_id": 42, "type": "frames", "open": True, "url": "wss://live.pandascore.co/matches/42"},
            {"match_id": 43, "type": "events", "open": True, "url": "wss://live.pandascore.co/matches/43/events"},
            {"match_id": 44, "type": "frames", "open": True, "url": "wss://unrelated.example/matches/44"},
            {"match_id": 45, "type": "frames", "open": False, "url": "wss://live.pandascore.co/matches/45"},
        ]}])
        self.assertEqual(await feeds.frame_endpoints(), {"p42": "wss://live.pandascore.co/matches/42"})

    async def test_live_series_uses_confirmed_maps_when_fixture_score_is_behind(self):
        raw = fixture(iso(self.stamp))
        raw["results"] = [{"team_id": 10, "score": 0}, {"team_id": 20, "score": 1}]
        raw["games"][0].update(status="finished", winner={"id": 20}, rounds_score=[
            {"team_id": 10, "score": 10}, {"team_id": 20, "score": 13},
        ])
        raw["games"][1].update(status="finished", winner={"id": 10}, rounds_score=[
            {"team_id": 20, "score": 14}, {"team_id": 10, "score": 16},
        ])
        match = parse_panda(raw)
        self.bot.db.save_match(match)
        text, _ = self.bot.agenda("UTC", live=True)
        self.assertIn("серия 1:1", text)
        self.assertIn("Ancient", text)
        self.assertIn("16:14", text)
        self.assertNotIn("серия 0:1", text)
        overview = await self.bot.map_overview(match, "UTC")
        self.assertIn("Счёт серии · <b>1:1</b>", overview)
        self.assertIn("победа Northstar", overview)

    async def test_refresh_live_reads_running_fixtures_and_stale_responses_cannot_replace_them(self):
        fixture_data = fixture(iso(self.stamp))
        fixture_data["modified_at"] = iso(self.stamp)
        self.bot.feeds.panda_key = "test"
        self.bot.feeds.panda = AsyncMock(return_value=[fixture_data])
        await self.bot.refresh_live()
        self.assertEqual(self.bot.feeds.panda.await_args.args[0], "/csgo/matches/running")
        old = self.bot.db.match("p42")
        self.bot.save_panda_fixture({**old, "provider_updated": self.stamp - 1, "status": "scheduled"}, self.stamp)
        self.assertEqual(self.bot.db.match("p42")["status"], "live")

    async def test_map_win_percentage_displays_sample_and_missing_data(self):
        history = {"id": "p101", "starts": self.stamp - 86400}
        results = map_win_rates(self.match, ([history], []), {"p101": [
            {"name": "Dust2", "winner": "10"}, {"name": "Dust2", "winner": "20"},
        ]})
        self.assertEqual(results, ["Dust2 · 50% (1/2) / —"])

    async def test_joining_panda_mid_map_does_not_wait_for_map_end(self):
        self.bot.live.frame(self.match, frame(100, "Mirage", [2, 4]))
        self.bot.live.frame(self.match, frame(100, "Mirage", [2, 5]))
        events = self.bot.db.run("SELECT position FROM match_events").fetchall()
        self.assertEqual(events, [(1007,)])

    async def test_cito_snapshot_counts_rounds_in_pandascore_team_order(self):
        row = {"id": "cs2-match-1234", "startsAt": iso(self.stamp), "teams": {
            "team1Id": "r", "team1Name": "Redline", "team2Id": "n", "team2Name": "Northstar",
        }}
        self.assertEqual(cito_match([row], self.match), row["id"])
        self.assertIsNone(cito_match([row, {**row, "id": "cs2-match-1235"}], self.match))
        row["mapRounds"] = [{
            "mapNumber": 1, "mapName": "Mirage", "status": "completed", "team1Score": 0, "team2Score": 13,
            "rounds": [
                {"round": number, "winnerTeamId": "n", "endedAt": iso(self.stamp + number),
                 "winReason": "bomb_defused"} for number in range(1, 14)
            ],
        }]
        self.bot.live.cito_snapshot(self.match, row)
        self.bot.live.cito_snapshot(self.match, row)
        sent = self.bot.db.run("SELECT position, text FROM match_events ORDER BY position").fetchall()
        self.assertEqual(len(sent), 14)
        self.assertIn("Бомба обезврежена", sent[0][1])
        self.assertIn("Cito", sent[0][1])
        self.assertEqual(sent[-1][0], 1999)
        self.assertIn("13:0", sent[-1][1])

    async def test_finished_map_hides_stale_round_score_until_cito_archive_confirms_it(self):
        self.bot.db.save_round_state("100", {"name": "Mirage", "scores": [7, 6]})
        self.assertTrue(self.bot.live.map_states(self.match)[0]["live"])
        raw = fixture(iso(self.stamp), "finished")
        raw["games"][0].update(status="finished", winner={"id": 10})
        raw["results"] = [{"team_id": 10, "score": 1}, {"team_id": 20, "score": 0}]
        match = {**parse_panda(raw), "cito_id": "cs2-match-1234"}
        text = await self.bot.map_overview(match, "UTC")
        self.assertNotIn("7:6", text)
        self.assertIn("финальный счёт уточняется", text)
        self.assertIn("победа Northstar", text)

        self.bot.feeds.cito_key = "test"
        self.bot.db.set_meta("final:" + match["id"], "1")
        stale = {"mapNumber": 1, "mapName": "Mirage", "status": "live", "team1Score": 7, "team2Score": 6}
        self.bot.feeds.cito = AsyncMock(side_effect=[{
            "teams": {"team1Id": "n", "team1Name": "Northstar", "team2Id": "r", "team2Name": "Redline"},
            "status": "completed", "mapRounds": [stale],
        }, [{**stale, "status": "completed", "team1Score": 13, "team2Score": 8}]])
        text = await self.bot.map_overview(match, "UTC")
        self.assertIn("Mirage · <b>13:8</b> · победа Northstar", text)
        self.assertEqual(self.bot.feeds.cito.await_args.args, ("/matches/cs2-match-1234/maps",))
        self.assertEqual(self.bot.db.run("SELECT position FROM match_events").fetchall(), [])


if __name__ == "__main__":
    unittest.main()
