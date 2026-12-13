import asyncio
import json
import logging
import os
from pathlib import Path
from tempfile import gettempdir
from time import time

from feeds import normalized
from own_source import record_scoreboard


LOG = logging.getLogger("cs2.cstv")
SOURCE = "PGL CSTV"
READER = Path(__file__).with_name("cstv_reader.mjs")
RELAY = "https://cstv.fragnet.net/a"
ALIASES = {"g2esports": "g2", "natusvincere": "navi", "furiaesports": "furia", "1win": "theone"}
MATCH_IDS = {"o-pgl-singapore-third", "o-pgl-singapore-final"}


def team_key(label):
    key = normalized(label)
    return ALIASES.get(key, key)


def apply_cstv(bot, candidates, snapshot):
    teams, scores = snapshot.get("teams"), snapshot.get("scores")
    map_name = snapshot.get("map")
    if (not isinstance(teams, list) or len(teams) != 2 or not all(isinstance(team, str) for team in teams)
            or not isinstance(scores, list) or len(scores) != 2
            or not all(type(score) is int and 0 <= score <= 100 for score in scores)
            or not isinstance(map_name, str) or not map_name.startswith("de_")):
        return False
    observed = [team_key(team) for team in teams]
    if len(set(observed)) != 2:
        return False
    matches = [match for match in candidates if set(observed) == {
        team_key(team["name"]) for team in match["teams"]
    }]
    if len(matches) != 1:
        return False
    match = matches[0]
    if match["status"] == "live" and match.get("gsi", {}).get("source") not in (None, SOURCE):
        return False
    sides = {team_key(team["name"]): team["name"] for team in match["teams"]}
    round_data = {"source_winner": snapshot.get("winner"), "source_reason": snapshot.get("reason")}
    game_map = {
        "name": map_name, "phase": "gameover" if snapshot.get("finished") is True else "live",
        "team_t": {"name": sides[observed[0]], "score": scores[0]},
        "team_ct": {"name": sides[observed[1]], "score": scores[1]},
    }
    record_scoreboard(bot, match, game_map, round_data, int(time()), None, source=SOURCE)
    return True


class Cstv:
    def __init__(self, bot):
        self.bot = bot
        self.folder = Path(gettempdir()) / "cs2-matches-cstv"
        self.ready = False

    def candidates(self):
        stamp = int(time())
        return [match for match_id in MATCH_IDS if (match := self.bot.db.match(match_id))
                and match["status"] in ("scheduled", "live")
                and match["starts"] - 180 <= stamp <= match["starts"] + 7 * 3600]

    async def cycle(self):
        if not self.candidates():
            return
        import nodejs_wheel

        node_folder = Path(nodejs_wheel.__file__).parent
        node = node_folder / "node.exe" if os.name == "nt" else node_folder / "bin" / "node"
        npm = node_folder / "lib" / "node_modules" / "npm" / "bin" / "npm-cli.js"
        if not self.ready:
            self.folder.mkdir(parents=True, exist_ok=True)
            setup = await asyncio.create_subprocess_exec(
                str(node), str(npm), "install", "--prefix", str(self.folder), "--ignore-scripts", "--no-audit", "--no-fund",
                "cs2parser@3.1.1", "@bufbuild/protobuf@2.15.0",
                stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.DEVNULL,
            )
            try:
                if await asyncio.wait_for(setup.wait(), timeout=60):
                    LOG.warning("Не удалось установить парсер CSTV.")
                    return
            finally:
                if setup.returncode is None:
                    setup.kill()
                    await setup.wait()
            (self.folder / READER.name).write_bytes(READER.read_bytes())
            self.ready = True
        parser = await asyncio.create_subprocess_exec(
            str(node), "--max-old-space-size=160", str(self.folder / READER.name), RELAY,
            stdout=asyncio.subprocess.PIPE,
        )
        announced = set()
        try:
            while candidates := self.candidates():
                line = await asyncio.wait_for(parser.stdout.readline(), timeout=45)
                if not line:
                    break
                snapshot = json.loads(line)
                if apply_cstv(self.bot, candidates, snapshot):
                    key = tuple(snapshot["teams"])
                    if key not in announced:
                        LOG.info("CSTV подключён · %s.", " — ".join(key))
                        announced.add(key)
        finally:
            if parser.returncode is None:
                parser.kill()
            await parser.communicate()
