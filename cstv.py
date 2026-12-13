import asyncio
import json
import logging
import os
from pathlib import Path
from tempfile import gettempdir
from time import time

from feeds import normalized
from own_source import approved_cstv, cstv_final_score, record_scoreboard


LOG = logging.getLogger("cs2.cstv")
READER = Path(__file__).with_name("cstv_reader.mjs")
ALIASES = {"g2esports": "g2", "natusvincere": "navi", "furiaesports": "furia"}
MAX_RELAYS = 2
PGL_SINGAPORE_RELAYS = ("https://cstv.fragnet.net/a", "https://cstv.fragnet.net/b")
RELAY_HANDOVER_SECONDS = 45


def team_key(label, match):
    key = normalized(label)
    if key == "1win" and match["event"] == "PGL Major Singapore 2026":
        return "theone"
    return ALIASES.get(key, key)


def apply_cstv(bot, candidates, snapshot, relay=None):
    teams, scores = snapshot.get("teams"), snapshot.get("scores")
    map_name = snapshot.get("map")
    if (not isinstance(teams, list) or len(teams) != 2 or not all(isinstance(team, str) for team in teams)
            or not isinstance(scores, list) or len(scores) != 2
            or not all(type(score) is int and 0 <= score <= 100 for score in scores)
            or not isinstance(map_name, str) or not map_name.startswith("de_")):
        return False
    matches = [match for match in candidates if len({team_key(team, match) for team in teams}) == 2
               and {team_key(team, match) for team in teams} == {
        team_key(team["name"], match) for team in match["teams"]
    }]
    if len(matches) != 1:
        return False
    match = matches[0]
    source = "PGL CSTV" if match["event"].startswith("PGL ") else "CSTV"
    if match["status"] == "live" and match.get("gsi", {}).get("source") not in (None, source):
        return False
    cursor = snapshot.get("cursor")
    checkpoint = None
    stamp = int(time())
    archive_at = snapshot.get("archive_at")
    if archive_at is not None and (type(archive_at) is not int or not stamp - 7200 <= archive_at < stamp - 60
                                  or snapshot.get("finished") is not True or not cstv_final_score(scores)):
        return False
    finished = snapshot.get("finished") is True or (
        cstv_final_score(scores) and snapshot.get("winner") == (2, 3)[int(scores[1] > scores[0])]
    )
    if relay and isinstance(cursor, dict) and cursor.get("map") == map_name and all(
        type(cursor.get(key)) is int and cursor[key] >= 0 for key in ("fragment", "tick", "signup", "protocol")
    ):
        gsi = match.get("gsi", {})
        previous = gsi.get("checkpoint", {})
        if archive_at is not None:
            if (previous.get("relay") != relay
                    or any(previous.get(key) != cursor[key] for key in ("map", "signup", "protocol"))):
                return False
            stamp = max(archive_at, gsi.get("received_at", 0))
        if previous:
            if previous.get("relay") != relay:
                if stamp - previous.get("seen_at", gsi.get("received_at", 0)) < RELAY_HANDOVER_SECONDS:
                    return False
            elif all(previous.get(key) == cursor[key] for key in ("map", "signup", "protocol")):
                position = (cursor["tick"], cursor["fragment"])
                saved = (previous["tick"], previous["fragment"])
                final_at_same_tick = finished and not previous.get("finished")
                if position < saved or position == saved and not final_at_same_tick:
                    return False
        checkpoint = {key: cursor[key] for key in ("map", "fragment", "tick", "signup", "protocol")}
        checkpoint.update(relay=relay, seen_at=stamp, finished=finished)
    if archive_at is not None and not checkpoint:
        return False
    observed = [team_key(team, match) for team in teams]
    sides = {team_key(team["name"], match): team["name"] for team in match["teams"]}
    round_data = {"source_winner": snapshot.get("winner"), "source_reason": snapshot.get("reason")}
    game_map = {
        "name": map_name, "phase": "gameover" if finished else "live",
        "team_t": {"name": sides[observed[0]], "score": scores[0]},
        "team_ct": {"name": sides[observed[1]], "score": scores[1]},
    }
    status = record_scoreboard(bot, match, game_map, round_data, stamp, None, source=source, checkpoint=checkpoint)
    if archive_at is not None and status not in ("finished", "waiting_for_next_map"):
        return False
    if archive_at is None and checkpoint and status == "unexpected_map":
        stored = bot.db.match(match["id"])
        gsi = stored.get("gsi", {})
        prior = gsi.get("observation", {})
        ordered = [scores[observed.index(team_key(team["name"], match))] for team in match["teams"]]
        if all(prior.get(key) == checkpoint[key] for key in ("relay", "map", "signup", "protocol")) and (
            (checkpoint["tick"], checkpoint["fragment"]) <= (prior["tick"], prior["fragment"])
            or any(score < old for score, old in zip(ordered, prior["scores"]))
        ):
            return False
        gsi["observation"] = {**checkpoint, "scores": ordered}
        stored["gsi"] = gsi
        bot.db.save_match(stored)
    if archive_at is not None:
        LOG.info("CSTV восстановил итог карты · %s · %s.", " — ".join(teams), map_name)
    return True


class Cstv:
    def __init__(self, bot):
        self.bot = bot
        self.folder = Path(gettempdir()) / "cs2-matches-cstv"
        self.ready = False
        self.tasks = {}

    def candidates(self):
        stamp = int(time())
        groups = {}
        alternates = []
        matches = self.bot.db.matches(stamp - 7 * 3600, stamp + 181)
        for match in sorted(matches, key=lambda row: (row["status"] != "live", row["starts"], row["id"])):
            if match["status"] in ("scheduled", "live") and (relay := approved_cstv(match.get("cstv_url"))):
                groups.setdefault(relay, []).append(match)
                if match["event"] == "PGL Major Singapore 2026" and relay in PGL_SINGAPORE_RELAYS:
                    backup = PGL_SINGAPORE_RELAYS[int(relay == PGL_SINGAPORE_RELAYS[0])]
                    if approved_cstv(backup):
                        alternates.append((backup, match))
        for backup, match in alternates:
            groups.setdefault(backup, []).append(match)
        return groups

    async def cycle(self):
        candidates = list(self.candidates())[:MAX_RELAYS]
        retired = []
        for relay, task in list(self.tasks.items()):
            if relay not in candidates or task.done():
                task.cancel()
                retired.append(task)
                del self.tasks[relay]
        if retired:
            for result in await asyncio.gather(*retired, return_exceptions=True):
                if isinstance(result, Exception):
                    LOG.info("Поток CSTV прервался · %s.", type(result).__name__)
        slots = MAX_RELAYS - len(self.tasks)
        pending = [relay for relay in candidates if relay not in self.tasks][:slots]
        if not pending:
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
        for relay in pending:
            self.tasks[relay] = asyncio.create_task(self.watch(node, relay))

    async def watch(self, node, relay):
        delay = 2
        while candidates := self.candidates().get(relay):
            checkpoints = [match["gsi"]["checkpoint"] for match in candidates
                           if match.get("gsi", {}).get("checkpoint", {}).get("relay") == relay]
            checkpoint = checkpoints[0] if len(checkpoints) == 1 else None
            try:
                observed = await self.read(node, relay, checkpoint)
            except (OSError, ValueError) as exc:
                LOG.info("CSTV · повтор подключения · %s.", type(exc).__name__)
                observed = False
            if not self.candidates().get(relay):
                return
            if observed:
                delay = 2
            await asyncio.sleep(delay)
            primary_expected = any(match.get("cstv_url") == relay and match["starts"] <= time()
                                   for match in candidates)
            delay = min(delay * 2, 10 if primary_expected else 30)

    async def read(self, node, relay, checkpoint):
        arguments = [str(node), "--max-old-space-size=140", str(self.folder / READER.name), relay]
        if checkpoint:
            arguments.append(json.dumps(checkpoint))
        parser = await asyncio.create_subprocess_exec(
            *arguments,
            stdout=asyncio.subprocess.PIPE,
        )
        announced = set()
        try:
            while candidates := self.candidates().get(relay):
                try:
                    line = await asyncio.wait_for(parser.stdout.readline(), timeout=45)
                except TimeoutError:
                    LOG.info("CSTV · ожидание кадра истекло, переподключаемся.")
                    break
                if not line:
                    break
                snapshot = json.loads(line)
                if isinstance(snapshot, dict) and apply_cstv(self.bot, candidates, snapshot, relay):
                    self.bot.rounds_ready.set()
                    key = tuple(snapshot["teams"])
                    if key not in announced:
                        LOG.info("CSTV подключён · %s · %s.", " — ".join(key), relay)
                        announced.add(key)
        finally:
            if parser.returncode is None:
                try:
                    parser.kill()
                except ProcessLookupError:
                    pass
            await parser.communicate()
        return bool(announced)

    async def close(self):
        for task in self.tasks.values():
            task.cancel()
        await asyncio.gather(*self.tasks.values(), return_exceptions=True)
        self.tasks.clear()
