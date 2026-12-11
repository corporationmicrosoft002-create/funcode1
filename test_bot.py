from pathlib import Path
import tempfile
import time
import unittest
from unittest.mock import patch

from bot import Bot
from feeds import parse_panda
from messages import day_window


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
            "CHANNEL_CHAT_ID": "", "PANDASCORE_TOKEN": "", "GGSCORE_API_KEY": "",
        })
        self.environment.start()
        self.addCleanup(self.environment.stop)
        self.bot = Bot(None, "test")
        self.bot.tg = CaptureTelegram()
        self.addCleanup(self.bot.db.connection.close)
        from bot import iso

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
            events = self.bot.db.run("SELECT position FROM events ORDER BY position").fetchall()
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
        from bot import iso

        self.match = parse_panda(fixture(iso(self.stamp + 600), "not_started"))
        self.bot.db.save_match(self.match)
        _, begin, end = day_window(self.stamp, self.bot.zone, 0)
        offset = int(self.match["starts"] >= end)
        agenda, buttons = self.bot.agenda(self.bot.zone, offset)
        self.assertIn("Test Cup", agenda)
        self.assertEqual(buttons[0][0]["callback_data"], "match:p42")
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


if __name__ == "__main__":
    unittest.main()
