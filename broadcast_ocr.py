"""Read a permitted broadcast's scoreboard and submit confirmed observations."""

import asyncio
from dataclasses import asdict, dataclass
import json
import logging
import os
import re
from time import monotonic
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit
from urllib.request import Request, urlopen


WIDTH, HEIGHT = 960, 540
SAMPLE_SECONDS = 2
LOG = logging.getLogger("cs2.broadcast")
FIELDS = ("left_team", "right_team", "left_score", "right_score", "map_name")


def key(text):
    return "".join(char for char in text.lower() if char.isalnum())


@dataclass(frozen=True)
class Score:
    map_name: str
    scores: tuple[int, int]
    map_finished: bool


class Layout:
    def __init__(self, config):
        self.boxes = {}
        names = (*FIELDS, "final") if "final" in config else FIELDS
        for name in names:
            rect = config.get(name)
            if (not isinstance(rect, list) or len(rect) != 4
                    or not all(type(value) is int for value in rect)):
                raise ValueError(f"Expected a four-integer crop for {name}")
            x, y, width, height = rect
            if not (0 <= x < x + width <= WIDTH and 0 <= y < y + height <= HEIGHT
                    and width * height <= 8000):
                raise ValueError(f"Crop out of bounds for {name}")
            self.boxes[name] = rect
        aliases = config.get("teams")
        maps = config.get("maps")
        if (not isinstance(aliases, list) or len(aliases) != 2 or
                not all(isinstance(side, list) and side and all(isinstance(a, str) and key(a) for a in side)
                        for side in aliases) or
                not isinstance(maps, list) or not maps or
                not all(isinstance(name, str) and re.fullmatch(r"[A-Za-z0-9_ -]{1,40}", name) and key(name)
                        for name in maps)):
            raise ValueError("Two team alias lists and the expected maps are required")
        self.teams = {key(alias): side for side, names in enumerate(aliases) for alias in names}
        if {key(alias) for alias in aliases[0]} & {key(alias) for alias in aliases[1]}:
            raise ValueError("Team aliases must identify only one team")
        self.maps = {key(name): name for name in maps}
        final_text = config.get("final_text", [])
        if "final" in self.boxes and (
                not isinstance(final_text, list) or not final_text or
                not all(isinstance(text, str) and key(text) for text in final_text)):
            raise ValueError("A final crop requires exact final_text labels")
        self.final_text = {key(text) for text in final_text} if "final" in self.boxes else set()

    async def read(self, frame, recognize):
        team_order = [self.teams.get(key(await recognize(crop(frame, self.boxes[name]), "text")))
                      for name in ("left_team", "right_team")]
        if set(team_order) != {0, 1}:
            return None
        map_name = self.maps.get(key(await recognize(crop(frame, self.boxes["map_name"]), "text")))
        if not map_name:
            return None
        scores = [0, 0]
        for name, side in zip(("left_score", "right_score"), team_order):
            score = await recognize(crop(frame, self.boxes[name]), "digits")
            if not re.fullmatch(r"[0-9]{1,2}", score) or int(score) > 60:
                return None
            scores[side] = int(score)
        finished = False
        if max(scores) >= 13 and scores[0] != scores[1] and "final" in self.boxes:
            text = await recognize(crop(frame, self.boxes["final"]), "text")
            finished = key(text) in self.final_text
        return Score(map_name, tuple(scores), finished)


def crop(frame, box):
    x, y, width, height = box
    # Add a white margin and enlarge the glyphs before passing the crop to Tesseract.
    rows = [frame[row * WIDTH + x:row * WIDTH + x + width] for row in range(y, y + height)]
    dark = sum((rows[0][0], rows[0][-1], rows[-1][0], rows[-1][-1])) < 512
    if dark:
        rows = [bytes(255 - pixel for pixel in row) for row in rows]
    pad = b"\xff" * 10
    row_width = width * 3 + 20
    margin = b"\xff" * (row_width * 10)
    scaled = [(pad + b"".join(bytes((pixel,)) * 3 for pixel in row) + pad) * 3 for row in rows]
    return f"P5\n{row_width} {height * 3 + 20}\n255\n".encode() + margin + b"".join(scaled) + margin


async def recognize(image, mode):
    command = ["tesseract", "stdin", "stdout", "-l", "eng", "--psm", "7"]
    if mode == "digits":
        command.extend(("-c", "tessedit_char_whitelist=0123456789"))
    process = await asyncio.create_subprocess_exec(
        *command, stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.DEVNULL,
    )
    try:
        output, _ = await asyncio.wait_for(process.communicate(image), timeout=5)
    except TimeoutError:
        process.kill()
        await process.wait()
        return ""
    return output.decode("utf-8", errors="replace").strip() if process.returncode == 0 else ""


class ConfirmedReading:
    def __init__(self):
        self.previous = None
        self.last = None
        self.sent_at = 0

    def ready(self, reading, stamp):
        repeated = reading is not None and reading == self.previous
        self.previous = reading
        if not repeated:
            return False
        if self.last and self.last.map_name == reading.map_name:
            if reading == self.last:
                return stamp - self.sent_at >= 30
            if any(new < old for new, old in zip(reading.scores, self.last.scores)):
                return False
            if self.last.map_finished:
                return False
            jump = sum(reading.scores) - sum(self.last.scores)
            if jump > 2 + (stamp - self.sent_at) // 10:
                return False
        return True

    def sent(self, reading, stamp):
        self.last = reading
        self.sent_at = stamp


async def frames(stream):
    process = await asyncio.create_subprocess_exec(
        "ffmpeg", "-nostdin", "-hide_banner", "-loglevel", "error", "-rw_timeout", "10000000",
        "-protocol_whitelist", "https,http,tls,tcp,crypto", "-threads", "1", "-i", stream,
        "-map", "0:v:0", "-an", "-sn", "-dn",
        "-vf", f"fps=1/{SAMPLE_SECONDS},scale={WIDTH}:{HEIGHT},format=gray",
        "-threads", "1", "-f", "rawvideo", "pipe:1",
        stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL,
    )
    try:
        while True:
            yield await asyncio.wait_for(process.stdout.readexactly(WIDTH * HEIGHT), timeout=20)
    except (TimeoutError, asyncio.IncompleteReadError):
        return
    finally:
        if process.returncode is None:
            try:
                process.kill()
            except ProcessLookupError:
                pass
        await process.communicate()


def deliver(endpoint, token, reading):
    headers = {"Content-Type": "application/json", "Authorization": f"Bearer {token}"}
    request = Request(endpoint, data=json.dumps(asdict(reading)).encode(), headers=headers)
    with urlopen(request, timeout=10) as reply:
        return json.load(reply)["series_finished"]


async def run(stream, endpoint, token, layout):
    gate = ConfirmedReading()
    delay = 2
    while True:
        gate.previous = None
        async for frame in frames(stream):
            delay = 2
            reading = await layout.read(frame, recognize)
            stamp = monotonic()
            if not gate.ready(reading, stamp):
                continue
            try:
                finished = await asyncio.to_thread(deliver, endpoint, token, reading)
            except HTTPError as exc:
                if exc.code in (401, 403, 404, 409, 422):
                    LOG.error("The match API rejected the worker request (%s).", exc.code)
                    return
                LOG.info("Match API temporarily unavailable.")
                await asyncio.sleep(2)
            except (URLError, TimeoutError):
                LOG.info("Match API temporarily unavailable.")
                await asyncio.sleep(2)
            else:
                gate.sent(reading, stamp)
                if finished:
                    return
        LOG.info("Waiting to reconnect to the broadcast.")
        await asyncio.sleep(delay)
        delay = min(delay * 2, 30)


def main():
    logging.basicConfig(level=logging.INFO)
    try:
        stream = os.environ["CS2_VIDEO_URL"]
        endpoint = os.environ["CS2_VIDEO_SCORE_URL"]
        for url in (stream, endpoint):
            parsed = urlsplit(url)
            if parsed.scheme != "https" or not parsed.hostname or parsed.username or parsed.password:
                raise ValueError("Video and score URLs must use HTTPS")
        token = os.environ["CS2_VIDEO_TOKEN"]
        if not re.fullmatch(r"[0-9a-f]{64}", token):
            raise ValueError("Invalid broadcast worker token")
        layout = Layout(json.loads(os.environ["CS2_VIDEO_LAYOUT"]))
    except (KeyError, ValueError, TypeError) as exc:
        raise SystemExit(f"Invalid broadcast worker configuration: {exc}") from None
    asyncio.run(run(stream, endpoint, token, layout))


if __name__ == "__main__":
    main()
