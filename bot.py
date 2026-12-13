import argparse
import asyncio
from collections import OrderedDict
from datetime import datetime, timezone
from getpass import getpass
from hashlib import sha256
from html import escape
import json
import logging
import os
from pathlib import Path
import re
import signal
import time
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from uvicorn import Config, Server

from api import create_app
from catalog import (button, catalog, find_named, match_line, page_items, tier_buttons, tier_matches,
                     tournament_card, tournament_order)
from cstv import Cstv
from feeds import ApiError, Feeds, HttpClient, normalized, panda_game, parse_panda, parse_tournament, teams_key
from live import Live, cito_match
from messages import day_window, local_time, map_lines, map_win_rates, preview, status_line, title, versus
from official_calendar import CCT_CALENDARS, CCT_RAW, parse_cct, static_calendar
from official_fixtures import OfficialFixtures
from own_source import (GSI_STATUS_LABELS, OwnMapResult, OwnMatch, approved_cstv, connection_status,
                        fresh_cstv_observation, reconcile_confirmed_maps, register_match)
from storage import Database, WorkerAlreadyRunning


LOG = logging.getLogger("cs2")
WEBHOOK_PATH = "/telegram"
COMMANDS = (
    ("start", "Открыть меню"), ("today", "Матчи сегодня"), ("tomorrow", "Матчи завтра"),
    ("upcoming", "Матчи на ближайшие 7 дней"), ("live", "Матчи в эфире"), ("results", "Результаты"),
    ("match", "Найти матч"), ("tournament", "Турниры Tier 1 и Tier 2"), ("teams", "Каталог команд"),
    ("team", "Найти команду"), ("follow", "Следить за матчем"), ("unfollow", "Остановить трансляцию"),
    ("subscribe", "Подписаться на команду или турнир"), ("subscriptions", "Мои подписки"),
    ("reminders", "Мои напоминания"), ("timezone", "Часовой пояс"), ("settings", "Настройки"),
    ("next", "Ближайший матч"), ("yesterday", "Вчерашние результаты"),
    ("featured", "Главные матчи дня"), ("rank", "Место команды в рейтинге Valve"),
    ("sources", "Источники матчей и рейтинга"), ("status", "Статус источников и обновлений"),
    ("help", "Список команд"),
)
HELP = "🎮 <b>Матчи CS2</b>\n\n" + "\n".join(f"/{key} — {label}" for key, label in COMMANDS)
MENU = {"keyboard": [[{"text": "📅 Сегодня"}, {"text": "📆 Завтра"}, {"text": "🔴 В эфире"}],
                     [{"text": "🏆 Турниры"}, {"text": "👥 Команды"}],
                     [{"text": "🔔 Подписки"}, {"text": "⚙️ Настройки"}]], "resize_keyboard": True}
STATUSES = {"scheduled": "🕒", "live": "🔴", "finished": "🏁",
            "postponed": "⏳", "cancelled": "🚫"}
KINDS = {"team": "Команда", "event": "Турнир", "rounds": "Трансляция", "remind": "Напоминание"}
SHORTCUTS = {"📅 Сегодня": "/today", "📆 Завтра": "/tomorrow", "🔴 В эфире": "/live",
             "🏆 Турниры": "/tournament", "👥 Команды": "/teams",
             "🔔 Подписки": "/subscriptions", "⚙️ Настройки": "/settings"}
ZONES = {
    "кызылорда": "Asia/Qyzylorda", "алматы": "Asia/Almaty", "астана": "Asia/Almaty",
    "москва": "Europe/Moscow", "ташкент": "Asia/Tashkent", "бишкек": "Asia/Bishkek",
    "баку": "Asia/Baku", "киев": "Europe/Kyiv", "минск": "Europe/Minsk", "utc": "UTC",
}


def now():
    return int(time.time())


def iso(seconds):
    return datetime.fromtimestamp(seconds, timezone.utc).isoformat()


def subject_key(kind, label):
    return sha256(f"{kind}:{normalized(label)}".encode()).hexdigest()[:16]


class Telegram:
    def __init__(self, session, token):
        self.session = session
        self.url = "https://api.telegram.org/bot" + token + "/"

    async def call(self, method, payload, timeout=20):
        body = await self.session.request("Telegram", self.url + method, payload=payload, timeout=timeout)
        if not body.get("ok"):
            raise ApiError("Telegram", body.get("error_code", 0))
        return body["result"]

    async def send(self, chat, text, rows=None, *, menu=None):
        payload = {"chat_id": chat, "text": text, "parse_mode": "HTML",
                   "link_preview_options": {"is_disabled": True}}
        if rows:
            payload["reply_markup"] = {"inline_keyboard": rows}
        elif menu:
            payload["reply_markup"] = menu
        return await self.call("sendMessage", payload)


class Bot:
    def __init__(self, session, token):
        self.zone = os.getenv("BOT_TIMEZONE", "Asia/Qyzylorda")
        ZoneInfo(self.zone)
        self.digest_hour = int(os.getenv("DIGEST_HOUR", "10"))
        if self.digest_hour not in range(24):
            raise ValueError("DIGEST_HOUR должен быть от 0 до 23.")
        self.channel = os.getenv("CHANNEL_CHAT_ID", "").strip()
        self.channel_teams = {normalized(item) if item.strip() != "*" else "*"
                              for item in os.getenv("CHANNEL_TEAMS", "").split(",") if item.strip()}
        self.own_source_only = os.getenv("CS2_OWN_SOURCE_ONLY") == "1"
        self.db = Database(os.getenv("DATABASE_URL"), os.getenv("SQLITE_PATH", "bot.sqlite3"),
                           own_source_only=self.own_source_only)
        self.tg = Telegram(session, token)
        keys = (None, None, None) if self.own_source_only else (
            os.getenv("PANDASCORE_TOKEN"), os.getenv("GGSCORE_API_KEY"), os.getenv("CITO_API_KEY")
        )
        self.feeds = Feeds(session, *keys)
        self.live = Live(self.db, self.feeds)
        self.watches = {}
        self.history = OrderedDict()
        self.map_history = OrderedDict()
        self.detail_limit = asyncio.Semaphore(3)
        self.delivery_after = 0
        self.rounds_ready = asyncio.Event()
        self.panda_after = 0
        self.gg_after = 0
        self.panda_live_after = 0
        self.panda_streams = {}
        self.panda_score_after = 0
        self.panda_map_after = 0
        self.cito_after = 0
        self.cito_watching = set()
        self.logged_panda_sync = False
        self.stages = json.loads(self.db.get_meta("tournament_catalog") or "[]")
        self.ranks = json.loads(self.db.get_meta("valve_ranks") or "{}")
        if self.own_source_only:
            self.official_stages = static_calendar()
            self.cct_stages = json.loads(self.db.get_meta("cct_calendar") or "{}")
            self.official_fixtures = OfficialFixtures(self)
            self.stages, self.ranks = self.official_fixtures.calendar(), {}
        self.webhook_ready = False
        self.webhook_lock = asyncio.Lock()

    def matches(self, days=7, *, past=1):
        return self.db.matches(now() - past * 86400, now() + days * 86400)

    def import_official_matches(self):
        source = Path(__file__).with_name("own_matches.json")
        cutoff = now() - 7 * 86400
        added = 0
        for raw in json.loads(source.read_text(encoding="utf-8")):
            entry = OwnMatch.model_validate(raw)
            if entry.starts_at.timestamp() < cutoff:
                continue
            existing = self.db.match("o-" + entry.slug)
            if existing is None:
                existing = register_match(self, entry)
                added += 1
            elif not existing.get("cstv_url") and (relay := approved_cstv(entry.cstv_url)):
                existing["cstv_url"] = relay
                self.db.save_match(existing)
            if raw.get("confirmed_maps") and entry.starts_at.timestamp() <= now():
                maps = [OwnMapResult.model_validate(row) for row in raw["confirmed_maps"]]
                if reconcile_confirmed_maps(self, existing, entry.teams, maps, now()):
                    score = self.db.match(existing["id"])["scores"]
                    LOG.info("Подтверждённые карты · %s · %d · счёт %s.", existing["id"], len(maps), versus(score))
        LOG.info("Официальные карточки · добавлено %d.", added)

    def catalogs(self):
        return catalog(self.stages, self.matches(8, past=7))

    async def official_calendar_cycle(self):
        for region, filename in CCT_CALENDARS.items():
            key = "cct_calendar_sync:" + region
            if now() - int(self.db.get_meta(key) or 0) < 21600:
                continue
            try:
                page = await self.feeds.session.text("CCT", CCT_RAW + filename)
                self.cct_stages[region] = parse_cct(page, region)
            except (ApiError, KeyError, ValueError) as exc:
                LOG.info("Календарь CCT %s · %s.", region, type(exc).__name__)
                continue
            self.db.set_meta("cct_calendar", json.dumps(self.cct_stages))
            self.db.set_meta(key, now())
        self.stages = self.official_fixtures.calendar()
        LOG.info("Официальный календарь · %d турниров (%d CCT).",
                 len(self.stages), sum(map(len, self.cct_stages.values())))

    async def catalog_cycle(self):
        stamp = now()
        if self.feeds.panda_key and int(self.db.get_meta("tournament_sync") or 0) + 21600 < stamp:
            stages = []
            try:
                for status in ("running", "upcoming", "past"):
                    params = {"range[end_at]": iso(stamp - 120 * 86400) + "," + iso(stamp)} if status == "past" else {}
                    async for rows in self.feeds.tournaments(status, **params):
                        stages.extend(stage for raw in rows if (stage := parse_tournament(raw)))
            except ApiError as exc:
                LOG.warning("Каталог турниров: %s", exc)
            else:
                self.stages = stages
                self.db.set_meta("tournament_catalog", json.dumps(stages))
                self.db.set_meta("tournament_sync", stamp)
                events, teams = self.catalogs()
                LOG.info("Каталог обновлён: Tier 1 — %s, Tier 2 — %s, команд — %s.",
                         sum(event["tier"] == "1" for event in events.values()),
                         sum(event["tier"] == "2" for event in events.values()), len(teams))
        if int(self.db.get_meta("valve_sync") or 0) + 86400 < stamp:
            try:
                ranks = await self.feeds.valve_rankings(datetime.now(timezone.utc).date())
            except ApiError as exc:
                LOG.warning("Рейтинг Valve: %s", exc)
            else:
                if ranks:
                    self.ranks = ranks
                    self.db.set_meta("valve_ranks", json.dumps(ranks))
                    self.db.set_meta("valve_sync", stamp)
                    LOG.info("Рейтинг Valve обновлён: %s команд.", len(ranks))

    def channel_follows(self, match):
        return bool(self.channel and ("*" in self.channel_teams or self.channel_teams.intersection(teams_key(match))))

    def save_panda_fixture(self, match, stamp):
        old = self.db.match(match["id"])
        if old:
            if old.get("provider_updated", 0) > match["provider_updated"]:
                return
            for key in ("gg_id", "stars", "cito_id"):
                if key in old:
                    match[key] = old[key]
            match["sources"].update(old["sources"])
        if match["status"] == "live":
            match["scores"] = self.live.series_score(match)
        self.db.save_match({**match, "updated": stamp})

    async def refresh_live(self):
        stamp = now()
        if not self.feeds.panda_key or self.panda_score_after > stamp:
            return
        self.panda_score_after = stamp + 12
        previously_live = {match["id"] for match in self.matches(1)
                           if match["id"].startswith("p") and match["status"] == "live"}
        try:
            raws = await self.feeds.panda("/csgo/matches/running", timeout=6, **{
                "filter[videogame_title]": "cs-2", "page[size]": 100,
            })
            for raw in raws:
                if match := parse_panda(raw):
                    self.save_panda_fixture(match, stamp)
                    previously_live.discard(match["id"])
            if previously_live:
                raws = await self.feeds.panda("/csgo/matches", timeout=6, **{
                    "filter[id]": ",".join(key[1:] for key in sorted(previously_live)),
                    "page[size]": 100,
                })
                for raw in raws:
                    if "p" + str(raw["id"]) in previously_live and (match := parse_panda(raw)):
                        self.save_panda_fixture(match, stamp)
        except ApiError as exc:
            self.panda_score_after = stamp + max(exc.retry_after, 45)
            LOG.info("Обновление live-счёта: %s", exc)

    async def fixture_cycle(self):
        stamp = now()
        begin = stamp - (1 if self.logged_panda_sync else 7) * 86400
        end = stamp + 8 * 86400
        gg_due = self.feeds.gg_key and self.gg_after <= stamp
        panda_due = self.feeds.panda_key and self.panda_after <= stamp
        if panda_due:
            try:
                synced = 0
                tiers = {"1": 0, "2": 0}
                page = 1
                while True:
                    raws = await self.feeds.panda("/csgo/matches", sort="begin_at", **{
                        "range[begin_at]": iso(begin) + "," + iso(end),
                        "filter[videogame_title]": "cs-2",
                        "page[size]": 100, "page[number]": page,
                    })
                    for raw in raws:
                        match = parse_panda(raw)
                        if not match:
                            continue
                        self.save_panda_fixture(match, stamp)
                        synced += 1
                        if match["tier"] in tiers:
                            tiers[match["tier"]] += 1
                    if len(raws) < 100:
                        break
                    page += 1
                self.db.set_meta("panda_sync", stamp)
                self.panda_after = stamp + 55
                if not self.logged_panda_sync:
                    LOG.info("Расписание PandaScore обновлено: %s матчей (Tier 1: %s, Tier 2: %s).",
                             synced, tiers["1"], tiers["2"])
                    self.logged_panda_sync = True
            except ApiError as exc:
                LOG.warning("Расписание: %s", exc)
                self.panda_after = stamp + max(exc.retry_after, 120)
        if gg_due:
            try:
                panda_rows = [match for match in self.matches() if match["id"].startswith("p")]
                for other in await self.feeds.gg_schedule(iso(stamp), iso(end)):
                    candidates = [match for match in panda_rows if match.get("gg_id") == other["id"]]
                    if not candidates:
                        candidates = [match for match in panda_rows if teams_key(match) == teams_key(other)
                                      and abs(match["starts"] - other["starts"]) <= 3600]
                    if len(candidates) == 1:
                        match = candidates[0]
                        match.update(gg_id=other["id"], stars=other["stars"])
                        match["sources"].update(other["sources"])
                        self.db.save_match(match)
                    elif not self.feeds.panda_key:
                        self.db.save_match({**other, "updated": stamp})
                self.db.set_meta("gg_sync", stamp)
                self.gg_after = stamp + 900
            except ApiError as exc:
                LOG.warning("Дополнительное расписание: %s", exc)
                self.gg_after = stamp + max(exc.retry_after, 300)

    def agenda(self, zone, offset=0, *, live=False, mode=None, tier="all", page=0, navigation=True):
        stamp = now()
        mode = mode or ("live" if live else str(offset))
        if mode == "live":
            heading = "🔴 <b>Матчи в эфире</b>"
            matches = [match for match in self.matches() if match["status"] == "live"]
        elif mode == "results":
            heading = "🏁 <b>Последние результаты</b>"
            matches = [match for match in reversed(self.matches(0, past=7)) if match["status"] == "finished"]
        elif mode == "upcoming":
            heading = "📅 <b>Матчи на ближайшие 7 дней</b>"
            _, _, end = day_window(stamp, zone, 6)
            matches = self.db.matches(stamp, end)
        else:
            date, begin, end = day_window(stamp, zone, -1 if mode == "yesterday" else int(mode))
            heading = f"📅 <b>Матчи CS2 · {date:%d.%m}</b>"
            matches = self.db.matches(begin, end)
            if mode == "yesterday":
                heading = f"🏁 <b>Результаты · {date:%d.%m}</b>"
                matches = [match for match in matches if match["status"] == "finished"]
        matches = [match for match in matches if tier_matches(match, tier)]
        prefix = f"day:{mode}"
        rows = [tier_buttons(prefix, tier)] if navigation else []
        if not matches:
            note = {
                "live": "Сейчас нет подтверждённых матчей в эфире.",
                "results": "За последние семь дней нет результатов в этой категории.",
            }.get(mode, "На этот период нет подтверждённых матчей в этой категории.")
            if not self.db.get_meta("panda_sync") and not self.db.get_meta("gg_sync"):
                note = "Расписание ещё не получено. Загляни чуть позже."
            return heading + "\n\n" + note, rows
        visible, pages = page_items(matches, page, f"{prefix}:{tier}", 6)
        lines = [heading, f"Время · {escape(zone)}"]
        for match in visible:
            states = self.live.map_states(match) if match["status"] in ("live", "finished") else []
            scores = self.live.series_score(match, states) if states else match.get("scores")
            score = f" · серия {versus(scores)}" if scores is not None and match["status"] in ("live", "finished") else ""
            observation = fresh_cstv_observation(match, stamp) if mode == "live" else None
            if mode == "live":
                recent = next((state for state in reversed(states) if state["live"]), None)
                if observation:
                    label = escape(observation["map"].removeprefix("de_").replace("_", " ").title())
                    score = f' · {label} {versus(observation["scores"])}'
                    if scores is not None:
                        score += f" · подтверждено по картам {versus(scores)}"
                elif recent:
                    score = f' · {escape(recent["name"] or "Карта")} {versus(recent["scores"])}' + score
            label = " · перенесён" if match["status"] == "postponed" else (
                " · отменён" if match["status"] == "cancelled" else ""
            )
            lines.append(f'\n{STATUSES[match["status"]]} <b>{title(match)}</b>{score}\n'
                         + status_line(match, zone) + label)
            if mode in ("live", "results", "yesterday") and (
                maps := map_lines(match, [state for state in states if not (observation and state["live"])])
            ):
                lines.append("🗺 " + " · ".join(maps))
            if navigation:
                rows.append([button("📋 " + " vs ".join(team["name"] for team in match["teams"])[:48],
                                    "match:" + match["id"])])
        if navigation and pages:
            rows.append(pages)
        return "\n".join(lines), rows

    async def cached(self, cache, key, load, limit):
        saved = cache.get(key)
        if saved and now() - saved[0] < 3600:
            cache.move_to_end(key)
            return saved[1]
        async with self.detail_limit:
            saved = cache.get(key)
            if saved and now() - saved[0] < 3600:
                return saved[1]
            try:
                result = await load()
            except ApiError as exc:
                LOG.info("Статистика: %s", exc)
                if exc.status not in (403, 404):
                    return []
                result = []
            cache[key] = (now(), result)
            cache.move_to_end(key)
            while len(cache) > limit:
                cache.popitem(last=False)
            return result

    async def stats(self, match):
        if match["id"].startswith("o-"):
            recent = self.db.matches(match["starts"] - 90 * 86400, match["starts"])
            histories = [[item for item in reversed(recent) if item["status"] == "finished"
                          and any(side["id"] == team["id"] for side in item["teams"])]
                         for team in match["teams"]]
            maps = {item["id"]: [
                {"name": game["name"], "winner": item["teams"][game["winner"]]["id"]}
                for game in self.live.map_states(item) if game["finished"] and game["winner"] is not None
            ] for item in {row["id"]: row for history in histories for row in history}.values()}
            return histories, maps
        if not self.feeds.panda_key or not match["id"].startswith("p") or not all(
            team["id"] for team in match["teams"]
        ):
            return ([], []), {}
        async def history(team_id):
            async def load():
                span = iso(match["starts"] - 180 * 86400) + "," + iso(min(match["starts"] - 1, now()))
                return await self.feeds.past_for(team_id, span)
            return await self.cached(self.history, (team_id, match["starts"] // 86400), load, 40)

        histories = await asyncio.gather(*(history(team["id"]) for team in match["teams"]))
        histories = [[item for item in rows if item["starts"] < match["starts"]
                      and any(team["id"] == match["teams"][index]["id"] for team in item["teams"])]
                     for index, rows in enumerate(histories)]
        recent = {item["id"]: item for rows in histories for item in rows[:6]}

        async def maps(item):
            embedded = [game for game in item["games"] if game.get("name") and game.get("winner")]
            if embedded and len(embedded) >= sum(item["scores"] or []):
                return item["id"], embedded
            details = await self.panda_map_details(item)
            by_id = {game["id"]: game for game in embedded}
            by_id.update((game["id"], game) for game in (panda_game(raw) for raw in details)
                         if game["id"] and game["name"] and game["winner"])
            return item["id"], list(by_id.values())

        return histories, dict(await asyncio.gather(*(maps(item) for item in recent.values())))

    async def panda_map_details(self, match):
        if not self.feeds.panda_key or not match["id"].startswith("p"):
            return []

        async def load():
            if self.panda_map_after > now():
                return []
            try:
                return await self.feeds.games(match["id"])
            except ApiError as exc:
                if exc.status == 403:
                    self.panda_map_after = now() + 900
                raise

        return await self.cached(self.map_history, ("maps", match["id"]), load, 100)

    def match_buttons(self, chat, match):
        subscriptions = set(self.db.subscriptions(chat))
        match_id = match["id"]
        status = match["status"]
        rows = []
        if status == "scheduled":
            label = "🔕 Убрать напоминание" if ("remind", match_id) in subscriptions else "🔔 Напомнить"
            rows.append([button(label, "toggle:remind:" + match_id)])
        if status in ("live", "scheduled") and match_id.startswith(("p", "o-")) and all(
            team["id"] for team in match["teams"]
        ):
            label = "⏹ Остановить" if ("rounds", match_id) in subscriptions else "🎙 Следить за матчем"
            rows.append([button(label, "toggle:rounds:" + match_id)])
        links = [button("📊 Источники", "sources:" + match_id)]
        if match["stream"]:
            links.append({"text": "📺 Трансляция", "url": match["stream"]})
        rows.append(links)
        rows.append([button("🗺 Статистика по картам", "maps:" + match_id)])
        return rows

    async def send_match(self, chat, zone, match_id):
        match = self.db.match(match_id)
        if not match:
            await self.tg.send(chat, "Матч больше не в расписании.")
            return
        if match["status"] == "live":
            await self.refresh_live()
            match = self.db.match(match_id) or match
        if match["status"] in ("finished", "live"):
            text = await self.map_overview(match, zone)
        else:
            histories, maps = await self.stats(match)
            text = preview(match, zone, histories, maps)
        await self.tg.send(chat, text, self.match_buttons(chat, match))

    async def map_overview(self, match, zone):
        stamp_now = now()
        details = await self.panda_map_details(match) if match["status"] in ("live", "finished") else []
        states = self.live.map_states(match, details)
        if (match["status"] == "finished" and self.live.missing_final_scores(match, states)
                and await self.fetch_cito_maps(match, publish=False)):
            states = self.live.map_states(match, details)
        scores = self.live.series_score(match, states)
        observation = fresh_cstv_observation(match, stamp_now)
        lines = [f"🗺 <b>{title(match)}</b>"]
        if match.get("stage"):
            lines.append(escape(match["stage"]))
        if scores is not None and match["status"] in ("live", "finished"):
            label = "Подтверждённые карты" if observation else "Счёт серии"
            lines.append(f"{label} · <b>{versus(scores)}</b>")
        maps = map_lines(match, [state for state in states if not (observation and state["live"])],
                         include_planned=True)
        lines.extend(maps)
        if not maps and not observation:
            lines.append("Источник пока не передал счёт или названия карт.")
        if match["id"].startswith("o-"):
            if observation:
                label = escape(observation["map"].removeprefix("de_").replace("_", " ").title())
                lines.append(f'🔴 {label} · <b>{versus(observation["scores"])}</b> · счёт из CSTV')
            diagnostic, received = connection_status(match, stamp_now)
            if observation:
                lines.append("Итог предыдущей карты уточняется.")
            elif diagnostic in GSI_STATUS_LABELS:
                lines.append(GSI_STATUS_LABELS[diagnostic])
                if diagnostic == "stale" and received and match.get("cstv_url"):
                    lines.append(f"Последний кадр CSTV · {local_time(received, zone):%d.%m %H:%M:%S}")
            elif diagnostic == "waiting_for_client" and match.get("cstv_url") and stamp_now >= match["starts"]:
                lines.append("Ожидаем первый кадр CSTV для этого матча.")
            if missing := sum(state["missing_rounds"] for state in states):
                lines.append(f"Раунды без записи · {missing}")
        if match["status"] == "live" and not any(state["live"] for state in states):
            lines.append("Пораундовые данные для этой карты пока недоступны.")
        stamp = max(match.get("provider_updated", 0), *(state["updated"] for state in states),
                    observation["seen_at"] if observation else 0)
        if stamp:
            lines.append(f'Обновление данных · {local_time(stamp, zone):%d.%m %H:%M:%S}')
        return "\n".join(lines)

    def choices(self, kind):
        events, teams = self.catalogs()
        labels = {team["name"] for team in teams.values()} if kind == "team" else {
            event["event"] for event in events.values()
        }
        return sorted(labels, key=str.casefold)

    async def subscription_menu(self, chat, filter_kind="all", page=0):
        heading = {"all": "Мои подписки", "rounds": "Мои трансляции", "remind": "Мои напоминания"}
        lines, rows = [f"🔔 <b>{heading[filter_kind]}</b>"], []
        saved = [(kind, subject) for kind, subject in self.db.subscriptions(chat)
                 if filter_kind in ("all", kind)]
        visible, navigation = page_items(saved, page, f"subscriptions:{filter_kind}")
        for index, (kind, subject) in enumerate(visible, 1):
            match = self.db.match(subject) if kind in ("remind", "rounds") else None
            label = title(match) if match else escape(self.db.get_meta("label:" + subject) or subject)
            lines.append(f"{index}. {KINDS[kind]} · {label}")
            label = "Остановить" if kind == "rounds" else "Убрать"
            rows.append([button(f"{label} · {index}", f"off:{kind}:{subject}")])
        if not rows:
            lines.append("Список пока пуст.")
        if navigation:
            rows.append(navigation)
        if filter_kind == "all":
            rows.append([button("➕ Добавить", "subscribe")])
        await self.tg.send(chat, "\n".join(lines), rows)

    async def timezone_menu(self, chat, zone):
        cities = ("Кызылорда", "Алматы", "Москва", "Ташкент", "Бишкек", "Баку", "Киев", "Минск", "UTC")
        rows = [[button(city, "zone:" + ZONES[city.casefold()]) for city in cities[index:index + 3]]
                for index in range(0, len(cities), 3)]
        await self.tg.send(chat, f"🕒 <b>Часовой пояс</b> · {escape(zone)}\n"
                                 "Выбери город или введи, например, /timezone Europe/Berlin.", rows)

    async def list_tournaments(self, chat, zone, query="", tier="all", page=0):
        events, _ = self.catalogs()
        stamp = now()
        items = find_named((item for item in events.values() if tier_matches(item, tier)), query, "event")
        if query and len(items) == 1:
            await self.tg.send(chat, *tournament_card(items[0], zone))
            return
        items.sort(key=lambda item: tournament_order(item, stamp))
        visible, nav = page_items(items, page, f"tournaments:{tier}")
        rows = [tier_buttons("tournaments", tier)] if not query else []
        rows.extend([button(f'Tier {item["tier"]} · {item["event"]}'[:60], "tour:" + item["id"])]
                    for item in visible)
        if nav and not query:
            rows.append(nav)
        text = "🏆 <b>Турниры Tier 1 и Tier 2</b>\nПоиск по названию: /tournament BLAST"
        if not items:
            text += "\n\nПодходящих турниров пока нет."
        await self.tg.send(chat, text, rows)

    async def list_teams(self, chat, zone, query="", page=0, tournament=""):
        events, teams = self.catalogs()
        if tournament:
            teams = events.get(tournament, {}).get("teams", {})
        items = find_named(teams.values(), query, "name")
        if query and len(items) == 1:
            await self.team_card(chat, zone, items[0]["id"], teams)
            return
        items.sort(key=lambda team: (self.ranks.get(normalized(team["name"]), 10_000), team["name"].casefold()))
        prefix = f"participants:{tournament}" if tournament else "teams"
        visible, nav = page_items(items, page, prefix)
        rows = [[button(team["name"][:60], "team:" + team["id"])] for team in visible]
        if nav and not query:
            rows.append(nav)
        heading = "👥 <b>Участники турнира</b>" if tournament else "👥 <b>Каталог команд</b>"
        text = heading + (f" · {len(items)}\nПоиск: /team Vitality" if items else "\nКоманды не найдены.")
        await self.tg.send(chat, text, rows)

    async def team_card(self, chat, zone, key, teams=None):
        if teams is None:
            _, teams = self.catalogs()
        team = teams.get(key)
        if not team:
            await self.tg.send(chat, "Команда больше не найдена в каталоге.")
            return
        rank = self.ranks.get(normalized(team["name"]))
        lines = [f'👥 <b>{escape(team["name"])}</b>']
        if rank is not None:
            lines.append('Место в <a href="https://github.com/ValveSoftware/counter-strike_regional_standings">рейтинге Valve</a>'
                         f' · <b>#{rank}</b>')
        matches = [match for match in self.matches(8, past=7) if tier_matches(match, "all")
                   and any(item["id"] == key for item in match["teams"])]
        upcoming = [match for match in matches if match["status"] in ("live", "scheduled")][:4]
        results = [match for match in reversed(matches) if match["status"] == "finished"][:4]
        if not results and self.feeds.panda_key and key.isdigit():
            async def load():
                return await self.feeds.past_for(key, iso(now() - 90 * 86400) + "," + iso(now()))

            history = await self.cached(self.history, ("team", key), load, 40)
            results = [match for match in history if tier_matches(match, "all") and
                       any(candidate["id"] == key for candidate in match["teams"])][:4]
        rows = []
        for label, group in (("Ближайшие матчи", upcoming), ("Последние результаты", results)):
            if group:
                lines.extend(["", f"<b>{label}</b>", *(match_line(match, zone) for match in group)])
                rows.extend([button("📋 " + " vs ".join(item["name"] for item in match["teams"])[:48],
                                    "match:" + match["id"])] for match in group if self.db.match(match["id"]))
        if not upcoming:
            lines.append("\nБлижайшие матчи пока не объявлены.")
        sub_key = subject_key("team", team["name"])
        self.db.set_meta("label:" + sub_key, team["name"])
        rows.append([button("🔔 Подписаться", f"on:team:{sub_key}")])
        await self.tg.send(chat, "\n".join(lines), rows)

    async def match_search(self, chat, zone, query, action="match", page=0):
        key = normalized(query)
        matches = [match for match in self.matches(8, past=7) if tier_matches(match, "all") and
                   (not key or key in normalized(match["id"]) or
                    any(key in normalized(team["name"]) for team in match["teams"]))]
        if action == "follow":
            matches = [match for match in matches if match["status"] in ("live", "scheduled")
                       and match["id"].startswith(("p", "o-")) and all(team["id"] for team in match["teams"])]
        matches.sort(key=lambda item: (item["status"] not in ("live", "scheduled"),
                                       abs(item["starts"] - now()) if key else item["starts"]))
        if query and len(matches) == 1 and action == "match":
            await self.send_match(chat, zone, matches[0]["id"])
            return
        visible, nav = page_items(matches, page, f"matchlist:{action}", 6)
        heading = "🎙 <b>Выбери матч для текстовой трансляции</b>" if action == "follow" else "🔎 <b>Найди матч</b>"
        rows = [[button(" vs ".join(team["name"] for team in match["teams"])[:60],
                        ("on:rounds:" if action == "follow" else "match:") + match["id"])]
                for match in visible]
        if nav and not query:
            rows.append(nav)
        body = "\n\n".join(match_line(match, zone) for match in visible) or "Подходящих матчей пока нет."
        await self.tg.send(chat, f"{heading}\n\n{body}", rows)

    async def highlights(self, chat, zone, *, featured=False, query=""):
        stamp = now()
        _, _, end = day_window(stamp, zone, 0 if featured else 6)
        key = normalized(query)
        matches = [match for match in self.db.matches(stamp - (86400 if featured else 0), end)
                   if tier_matches(match, "all")
                   and (match["status"] == "live" and featured or
                        match["status"] == "scheduled" and match["starts"] >= stamp)
                   and (not key or any(key in name for name in teams_key(match)))]
        if featured:
            _, begin, _ = day_window(stamp, zone, 0)
            matches = sorted((match for match in matches if match["starts"] >= begin),
                             key=lambda match: (match["tier"], -match.get("stars", 0), match["starts"]))[:3]
        else:
            matches = matches[:1]
        heading = "🔥 <b>Главные матчи дня</b>" if featured else "⏭ <b>Ближайший матч</b>"
        body = "\n\n".join(match_line(match, zone) for match in matches) or "Подходящие матчи пока не объявлены."
        rows = [[button("📋 " + " vs ".join(team["name"] for team in match["teams"])[:48],
                        "match:" + match["id"])] for match in matches]
        await self.tg.send(chat, heading + "\n\n" + body, rows)

    async def rankings(self, chat, query):
        _, teams = self.catalogs()
        ranked = find_named(teams.values(), query, "name")
        rows = [(self.ranks[normalized(team["name"])], team) for team in ranked
                if normalized(team["name"]) in self.ranks]
        rows.sort(key=lambda row: row[0])
        visible = rows[:10]
        if visible:
            body = "\n".join(f'<b>#{rank}</b> · {escape(team["name"])}' for rank, team in visible)
        elif query and (rank := self.ranks.get(normalized(query))):
            body = f"<b>#{rank}</b> · {escape(query[:100])}"
        else:
            body = "В опубликованном рейтинге нет подходящих команд." if self.ranks else "Рейтинг ещё не загружен."
        buttons = [[button(team["name"][:58], "team:" + team["id"])] for _, team in visible]
        await self.tg.send(chat, "🏅 <b>Рейтинг Valve</b>\n\n" + body + "\n\nПоиск: /rank Vitality", buttons)

    async def data_status(self, chat, zone):
        lines = ["📡 <b>Статус данных</b>"]
        if self.own_source_only:
            matches = self.matches(8, past=7)
            lines.append(f"Матчей в своей базе · {len(matches)}")
            last = max((item.get("gsi", {}) for item in matches),
                       key=lambda item: item.get("received_at", 0), default={})
            updated = last.get("received_at")
            status = local_time(updated, zone).strftime("%d.%m · %H:%M") if updated else "ожидаем первый счёт"
            lines.append((last.get("source") or "Свои источники") + " · " + status)
            await self.tg.send(chat, "\n".join(lines))
            return
        for label, key in (
            ("Расписание PandaScore", "panda_sync"), ("Каталог турниров", "tournament_sync"),
            ("Рейтинг Valve", "valve_sync"),
        ):
            value = self.db.get_meta(key)
            stamp = local_time(int(value), zone).strftime("%d.%m · %H:%M") if value else "ещё нет данных"
            lines.append(f"{label} · {stamp}")
        lines.append("Раунды Cito · " + ("ключ подключён" if self.feeds.cito_key else "нужен ключ API"))
        await self.tg.send(chat, "\n".join(lines))

    async def settings(self, chat):
        zone, minutes, digest = self.db.chat(chat, self.zone)
        label = "Выключить афишу" if digest else "Включить афишу"
        await self.tg.send(chat, f"⚙️ <b>Настройки</b>\n{escape(zone)} · напоминание за {minutes} мин.\n"
                                 f"Ежедневная афиша в {self.digest_hour:02d}:00",
                           [[button("Часовой пояс", "timezone")],
                            [button(f"{value} мин.", f"minutes:{value}") for value in (15, 30, 60, 120)],
                            [button(label, "digest")]])

    async def subscribe(self, chat, query=""):
        if not query:
            await self.tg.send(chat, "На что подписаться?",
                               [[button("На команду", "choose:team:0"), button("На турнир", "choose:event:0")]])
            return
        kind, _, label = query.partition(" ")
        labels = self.choices(kind) if kind in ("team", "event") else []
        match = next((item for item in labels if normalized(item) == normalized(label)), None)
        if not match:
            await self.tg.send(chat, "Выбери команду или турнир через /subscribe.")
            return
        key = subject_key(kind, match)
        self.db.set_meta("label:" + key, match)
        self.db.subscribe(chat, kind, key, now())
        await self.tg.send(chat, "🔔 Подписка включена · " + escape(match))

    async def callback(self, chat, zone, data):
        action, _, value = data.partition(":")
        kind, _, subject = value.partition(":")
        if action == "day":
            tier, separator, page = subject.partition(":")
            if kind == "live":
                await self.refresh_live()
            await self.tg.send(chat, *self.agenda(zone, mode=kind, tier=tier if separator else "all",
                                                  page=int(page if separator else tier)))
        elif action == "tournaments":
            await self.list_tournaments(chat, zone, tier=kind, page=int(subject))
        elif action == "tour":
            events, _ = self.catalogs()
            if record := events.get(value):
                await self.tg.send(chat, *tournament_card(record, zone))
            else:
                await self.tg.send(chat, "Турнир больше не найден в каталоге.")
        elif action == "teams":
            await self.list_teams(chat, zone, page=int(value))
        elif action == "participants":
            await self.list_teams(chat, zone, page=int(subject), tournament=kind)
        elif action == "team":
            await self.team_card(chat, zone, value)
        elif action == "matchlist":
            await self.match_search(chat, zone, "", kind, int(subject))
        elif action == "subscriptions":
            await self.subscription_menu(chat, kind, int(subject))
        elif action == "timezone":
            await self.timezone_menu(chat, zone)
        elif action == "match":
            await self.send_match(chat, zone, value)
        elif action == "maps":
            if match := self.db.match(value):
                if match["status"] == "live":
                    await self.refresh_live()
                    match = self.db.match(value) or match
                overview = await self.map_overview(match, zone)
                histories, maps = await self.stats(match)
                rates = map_win_rates(match, histories, maps)
                form = "<b>Победы по картам за 90 дней</b>\n"
                form += "\n".join([title(match), *rates]) if rates else "Нет доступной статистики по сыгранным картам."
                await self.tg.send(chat, overview + "\n\n" + form)
            else:
                await self.tg.send(chat, "Матч больше не в расписании.")
        elif action == "sources":
            match = self.db.match(value)
            if match:
                links = [f'<a href="{escape(url, quote=True)}">{escape(label)}</a>'
                         for label, url in match["sources"].items()]
                updated = local_time(match.get("updated", match["starts"]), zone).strftime("%d.%m %H:%M")
                await self.tg.send(chat, "📊 " + " · ".join(links) + f"\nОбновлено {updated}.")
        elif action == "subscribe":
            await self.subscribe(chat)
        elif action == "choose" and kind in ("team", "event"):
            page = int(subject)
            labels = self.choices(kind)
            rows = []
            for label in labels[page * 8:(page + 1) * 8]:
                key = subject_key(kind, label)
                self.db.set_meta("label:" + key, label)
                rows.append([button(label[:60], f"on:{kind}:{key}")])
            if len(labels) > (page + 1) * 8:
                rows.append([button("Дальше ➡️", f"choose:{kind}:{page + 1}")])
            await self.tg.send(chat, "Выбери " + ("команду" if kind == "team" else "турнир") + "."
                               if rows else "В афише пока нет подходящих матчей.", rows)
        elif action in ("on", "off", "toggle") and kind in KINDS:
            if action == "off" or (action == "toggle" and (kind, subject) in self.db.subscriptions(chat)):
                self.db.unsubscribe(chat, kind, subject)
                await self.tg.send(chat, "🔕 Подписка выключена.")
            elif (kind in ("remind", "rounds") and self.db.match(subject)) or (
                kind in ("team", "event") and self.db.get_meta("label:" + subject)
            ):
                if kind == "rounds" and self.db.match(subject)["status"] not in ("scheduled", "live"):
                    await self.tg.send(chat, "Этот матч уже нельзя включить в трансляцию.")
                else:
                    self.db.subscribe(chat, kind, subject, now())
                    label = "🔔 Подписка включена."
                    if kind == "rounds":
                        if int(self.db.get_meta("live_unavailable:" + subject) or 0) > now():
                            label = "🎙 Подписка включена. PandaScore пока не отдаёт раунды для этого матча."
                        else:
                            label = "🎙 Подписка включена. Сводки придут, когда источник передаст раунды."
                    await self.tg.send(chat, label)
        elif action in ("zone", "minutes", "digest"):
            await self.change_settings(chat, action, value)

    async def change_settings(self, chat, setting, value):
        try:
            if setting == "zone":
                value = ZONES.get(value.casefold(), value)
                ZoneInfo(value)
                self.db.run("UPDATE chats SET zone=? WHERE id=?", value, chat)
                self.db.set_meta("zone_chosen:" + chat, "1")
            elif setting == "minutes" and 5 <= int(value) <= 1440:
                self.db.run("UPDATE chats SET minutes=? WHERE id=?", int(value), chat)
            elif setting == "digest":
                self.db.run("UPDATE chats SET digest=1-digest WHERE id=?", chat)
            else:
                raise ValueError()
        except (ZoneInfoNotFoundError, ValueError):
            await self.tg.send(chat, "Пример: /timezone Europe/Berlin или /settings minutes 60.")
            return
        await self.settings(chat)

    async def update(self, data):
        callback = data.get("callback_query")
        message = callback.get("message") if callback else data.get("message")
        if not message:
            return
        if callback:
            try:
                await self.tg.call("answerCallbackQuery", {"callback_query_id": callback["id"]})
            except ApiError as exc:
                if exc.status != 400:
                    raise
        if message["chat"]["type"] != "private":
            return
        chat = str(message["chat"]["id"])
        self.db.run("DELETE FROM blocked WHERE chat=?", chat)
        zone, _, _ = self.db.chat(chat, "UTC")
        if callback:
            await self.callback(chat, zone, callback.get("data", ""))
            return
        text = message.get("text", "").strip()
        command, _, argument = SHORTCUTS.get(text, text).partition(" ")
        command = command.split("@", 1)[0].lower()
        argument = argument.strip()
        if command == "/start" and re.fullmatch(r"o-[a-z0-9][a-z0-9-]{0,35}", argument):
            await self.send_match(chat, zone, argument)
        elif command in ("/start", "/help"):
            await self.tg.send(chat, HELP, menu=MENU)
            if command == "/start" and not self.db.get_meta("zone_chosen:" + chat):
                await self.timezone_menu(chat, zone)
        elif command in ("/today", "/tomorrow", "/upcoming", "/live", "/results", "/yesterday"):
            if command == "/live":
                await self.refresh_live()
            kind = {"/today": "0", "/tomorrow": "1"}.get(command, command[1:])
            await self.tg.send(chat, *self.agenda(zone, mode=kind))
        elif command == "/tournament":
            await self.list_tournaments(chat, zone, argument)
        elif command in ("/next", "/featured"):
            await self.highlights(chat, zone, featured=command == "/featured", query=argument)
        elif command == "/rank":
            await self.rankings(chat, argument)
        elif command == "/status":
            await self.data_status(chat, zone)
        elif command == "/sources":
            if self.own_source_only:
                await self.tg.send(chat, "📊 <b>Источники</b>\n"
                                         "Организаторы · календари Tier 1 и Tier 2, пары и время матчей\n"
                                         "CSTV организаторов · счёт и раунды для подключённых матчей\n"
                                         "OCR официальных трансляций · данные с табло при подключённом потоке.")
            else:
                await self.tg.send(chat, '📊 <b>Источники</b>\n'
                                     '<a href="https://pandascore.co/">PandaScore</a> · матчи и турниры\n'
                                     '<a href="https://citoapi.com/cs2-api/">Cito</a> · раунды при подключённом ключе\n'
                                     '<a href="https://github.com/ValveSoftware/counter-strike_regional_standings">'
                                     'Valve Regional Standings</a> · рейтинг команд\n'
                                     '<a href="https://www.hltv.org/matches">HLTV</a> · смотреть матчи на сайте\n'
                                     'Tier 1 = S. Tier 2 = A и B по PandaScore.')
        elif command in ("/teams", "/team"):
            await self.list_teams(chat, zone, argument)
        elif command in ("/match", "/follow"):
            await self.match_search(chat, zone, argument, command[1:])
        elif command in ("/unfollow", "/reminders", "/subscriptions"):
            kind = {"/unfollow": "rounds", "/reminders": "remind", "/subscriptions": "all"}[command]
            await self.subscription_menu(chat, kind)
        elif command == "/timezone":
            if argument:
                await self.change_settings(chat, "zone", argument)
            else:
                await self.timezone_menu(chat, zone)
        elif command == "/subscribe":
            await self.subscribe(chat, argument)
        elif command == "/settings":
            if argument:
                await self.change_settings(chat, *argument.partition(" ")[::2])
            else:
                await self.settings(chat)

    async def deliver(self, chat, key, text, rows=None):
        if self.db.sent(chat, key) or self.db.run("SELECT 1 FROM blocked WHERE chat=?", chat).fetchone():
            return True
        if now() < self.delivery_after:
            return False
        try:
            await self.tg.send(chat, text, rows)
        except ApiError as exc:
            if exc.status == 403 or exc.status == 400 and chat == self.channel:
                self.db.run("INSERT INTO blocked VALUES (?) ON CONFLICT DO NOTHING", chat)
            else:
                self.delivery_after = now() + (exc.retry_after or 5)
            LOG.warning("Доставка сообщения: %s", exc)
            return False
        self.db.mark_sent(chat, key, now())
        await asyncio.sleep(0.06)
        return True

    async def digest(self, chat, zone, today, last_sent, *, public=False):
        date, begin, end = day_window(today, zone, 0)
        if local_time(today, zone).hour < self.digest_hour or last_sent == str(date):
            return
        if self.own_source_only:
            if not self.db.matches(begin, end):
                return
        elif not self.db.get_meta("panda_sync") and not self.db.get_meta("gg_sync"):
            return
        text, rows = self.agenda(zone, navigation=not public)
        delivered = await self.deliver(chat, "digest:" + str(date), text, rows)
        if public and delivered:
            candidates = [match for match in self.db.matches(begin, end)
                          if match["status"] in ("scheduled", "live") and match["starts"] >= today
                          and tier_matches(match, "all")]
            featured = sorted(candidates, key=lambda match: (-match.get("stars", 0), match["starts"]))[:2]
            for match in featured:
                key = "preview:" + match["id"]
                if self.db.sent(chat, key):
                    continue
                histories, maps = await self.stats(match)
                if not await self.deliver(chat, key, preview(match, zone, histories, maps)):
                    return
        if delivered:
            self.db.set_meta("digest:" + chat, str(date))

    async def dispatch(self):
        stamp = now()
        for chat, zone, minutes, digest in self.db.run("SELECT id, zone, minutes, digest FROM chats").fetchall():
            if digest:
                await self.digest(chat, zone, stamp, self.db.get_meta("digest:" + chat))
        if self.channel:
            await self.digest(self.channel, self.zone, stamp, self.db.get_meta("digest:" + self.channel), public=True)
        for match in self.matches(2):
            match_id = match["id"]
            if match["status"] in ("scheduled", "cancelled", "postponed"):
                keys = tuple(subject_key("team", team["name"]) for team in match["teams"])
                events = tuple(subject_key("event", label) for label in (
                    match["event"], match.get("event_alias") or match["event"],
                ))
                subscribers = self.db.run(
                    "SELECT DISTINCT s.chat, c.zone, c.minutes FROM subscriptions s JOIN chats c ON c.id=s.chat "
                    "WHERE (s.kind='remind' AND s.subject=?) OR (s.kind='team' AND s.subject IN (?, ?)) "
                    "OR (s.kind='event' AND s.subject IN (?, ?))", match_id, *keys, *events,
                ).fetchall()
                for chat, zone, minutes in subscribers:
                    if match["status"] == "scheduled" and 0 < match["starts"] - stamp <= minutes * 60:
                        await self.deliver(chat, f'remind:{match_id}:{match["starts"]}',
                                           f"🔔 <b>Скоро {title(match)}</b>\n{status_line(match, zone)}",
                                           self.match_buttons(chat, match))
                    elif match["status"] != "scheduled":
                        status = "отменён" if match["status"] == "cancelled" else "перенесён"
                        await self.deliver(chat, f'{match["status"]}:{match_id}',
                                           f"⚠️ Матч {title(match)} {status}.")
            recipients = self.db.run("SELECT chat, since FROM subscriptions WHERE kind='rounds' AND subject=?",
                                     match_id).fetchall()
            if self.channel_follows(match):
                recipients.append((self.channel, 0))
            for chat, since in recipients:
                events = self.db.run(
                    "SELECT e.position, e.text FROM match_events e LEFT JOIN sent s "
                    "ON s.chat=? AND s.key=(? || CAST(e.position AS TEXT)) "
                    "WHERE e.match_id=? AND e.happened>=? AND s.key IS NULL ORDER BY e.position LIMIT 10",
                    chat, "event:" + match_id + ":", match_id, since,
                ).fetchall()
                for position, text in events:
                    if not await self.deliver(chat, f"event:{match_id}:{position}", text):
                        break

    async def fetch_cito_maps(self, match, *, publish):
        cito_id = match.get("cito_id", "")
        stamp = now()
        if (not self.feeds.cito_key or not re.fullmatch(r"cs2-match-\d+", cito_id)
                or not publish and self.cito_after > stamp + 60):
            return False
        attempt = "cito_final_attempt:" + match["id"]
        if not publish and stamp - int(self.db.get_meta(attempt) or 0) < 60:
            return False
        if match["status"] == "finished":
            self.db.set_meta(attempt, stamp)
        try:
            snapshot = await self.feeds.cito("/live/" + cito_id, include="rounds")
            if not snapshot:
                return False
            maps = {row["mapNumber"]: row for row in snapshot.get("mapRounds") or []
                    if "mapNumber" in row}
            if match["status"] == "finished" and (
                sum(row.get("status") in ("completed", "finished") for row in maps.values())
                < sum(match.get("scores") or [])
                or any(row.get("status") == "live" for row in maps.values())
            ):
                archived = await self.feeds.cito("/matches/" + cito_id + "/maps")
                for row in archived or []:
                    number = row.get("mapNumber")
                    if number and row.get("status") in ("completed", "finished"):
                        maps[number] = {**maps.get(number, {}), **row}
        except ApiError as exc:
            LOG.info("Карты %s (Cito): %s", match["id"], exc)
            if exc.status in (401, 403, 429):
                self.cito_after = stamp + max(exc.retry_after, 300)
            return False
        if not maps:
            return False
        self.live.cito_snapshot(match, {**snapshot, "mapRounds": list(maps.values())},
                                publish=publish and not self.db.get_meta("final:" + match["id"]))
        return True

    async def cito_cycle(self, matches):
        stamp = now()
        if not self.feeds.cito_key or not matches or self.cito_after > stamp:
            return
        self.cito_after = stamp + 60
        self.cito_watching.clear()
        active = [match for match in matches if match["status"] in ("live", "scheduled")]
        try:
            listed = await self.feeds.cito("/live", limit=50) if any(not match.get("cito_id") for match in active) else []
        except ApiError as exc:
            LOG.warning("Список матчей Cito: %s", exc)
            self.cito_after = stamp + max(exc.retry_after, 300)
            listed = []
        for match in matches[:4]:
            cito_id = match.get("cito_id") or cito_match(listed or [], match)
            if not cito_id or not re.fullmatch(r"cs2-match-\d+", cito_id):
                continue
            if not match.get("cito_id"):
                match["cito_id"] = cito_id
                match["sources"]["Cito"] = "https://citoapi.com/cs2-api/"
                self.db.save_match(match)
            if await self.fetch_cito_maps(match, publish=True):
                self.cito_watching.add(match["id"])
            if self.cito_after > stamp + 60:
                break

    async def live_cycle(self):
        stamp = now()
        await self.refresh_live()
        for match_id, (until, task) in list(self.watches.items()):
            if task.done() and stamp >= until:
                if not task.cancelled():
                    task.exception()
                del self.watches[match_id]
        matches, cito_recovery = [], []
        for match in self.matches(1):
            match_id = match["id"]
            if not match_id.startswith("p") or not all(team["id"] for team in match["teams"]):
                continue
            follows = self.channel_follows(match) or self.db.run(
                "SELECT 1 FROM subscriptions WHERE kind='rounds' AND subject=? LIMIT 1", match_id
            ).fetchone()
            if not follows:
                continue
            if self.db.get_meta("final:" + match_id):
                ended = match.get("ends") or match.get("provider_updated") or 0
                if (match["status"] == "finished" and match.get("cito_id") and stamp - ended <= 600
                        and self.live.missing_final_scores(match, self.live.map_states(match))):
                    cito_recovery.append(match)
            elif (
                match["status"] in ("live", "finished")
                or match["status"] == "scheduled" and stamp - 4 * 3600 <= match["starts"] <= stamp + 900
            ):
                matches.append(match)
        await self.cito_cycle(matches + cito_recovery)
        if any(match["status"] == "live" for match in matches) and self.panda_live_after <= stamp:
            try:
                self.panda_streams = await self.feeds.frame_endpoints()
            except ApiError as exc:
                LOG.info("Список live PandaScore: %s", exc)
                self.panda_live_after = stamp + max(exc.retry_after, 120)
            else:
                self.panda_live_after = stamp + 45
        candidates = {match["id"] for match in matches if match["status"] == "live"
                      and match["id"] not in self.cito_watching and match["id"] in self.panda_streams
                      and int(self.db.get_meta("live_unavailable:" + match["id"]) or 0) <= stamp}
        for match_id, (_, task) in list(self.watches.items()):
            if match_id not in candidates and not task.done():
                task.cancel()
        for match in matches:
            match_id = match["id"]
            if match["status"] == "finished":
                if match_id in self.watches:
                    self.watches[match_id][1].cancel()
                last = int(self.db.get_meta("final_attempt:" + match_id) or 0)
                if stamp - last >= 180 and (match_id not in self.cito_watching or
                                            stamp - (match.get("ends") or stamp) > 120):
                    self.db.set_meta("final_attempt:" + match_id, stamp)
                    await self.live.sync_finished(match)
                continue
            if (match_id in candidates and match_id not in self.watches
                    and sum(not task.done() for _, task in self.watches.values()) < 4):
                self.watches[match_id] = (stamp + 45, asyncio.create_task(
                    self.live.watch(match_id, self.panda_streams[match_id])
                ))

    async def background(self, job, delay, wakeup=None):
        while True:
            if wakeup:
                wakeup.clear()
            try:
                await job()
            except Exception as exc:
                LOG.error("%s: %s", job.__name__, type(exc).__name__)
            if wakeup:
                try:
                    await asyncio.wait_for(wakeup.wait(), timeout=delay)
                except TimeoutError:
                    pass
            else:
                await asyncio.sleep(delay)

    async def poll(self):
        offset = int(self.db.get_meta("telegram_offset") or 0)
        while True:
            try:
                updates = await self.tg.call("getUpdates", {"offset": offset, "timeout": 25, "limit": 10,
                                             "allowed_updates": ["message", "callback_query"]}, timeout=35)
                for data in updates:
                    try:
                        await self.update(data)
                    except (ApiError, ValueError, KeyError) as exc:
                        LOG.warning("Обновление Telegram: %s", type(exc).__name__)
                    offset = data["update_id"] + 1
                    self.db.set_meta("telegram_offset", offset)
            except ApiError as exc:
                LOG.warning("Приём сообщений: %s", exc)
                await asyncio.sleep(exc.retry_after or 10)

    async def cleanup(self):
        self.db.prune(now())

    async def webhook_update(self, data):
        async with self.webhook_lock:
            key = str(data["update_id"])
            if self.db.sent("telegram_webhook", key):
                return
            try:
                await self.update(data)
            except ApiError as exc:
                if exc.status not in (400, 403):
                    raise
                LOG.info("Обновление Telegram: %s", exc)
            self.db.mark_sent("telegram_webhook", key, now())

    async def run(self, webhook_url="", webhook_secret=""):
        if self.own_source_only:
            self.import_official_matches()
        for attempt in range(4):
            try:
                me = await self.tg.call("getMe", {})
                break
            except ApiError as exc:
                if attempt == 3 or exc.status in (401, 404):
                    raise
                LOG.warning("Подключение к Telegram: %s. Повтор через 5 с.", exc)
                await asyncio.sleep(exc.retry_after or 5)
        LOG.info("Запущен @%s.", me["username"])
        try:
            await self.tg.call("setMyCommands", {"commands": [
                {"command": command, "description": label}
                for command, label in COMMANDS]})
        except ApiError as exc:
            LOG.warning("Меню команд: %s", exc)
        if not self.own_source_only and not self.feeds.panda_key:
            LOG.info("PANDASCORE_TOKEN отсутствует. Сводки реальных раундов недоступны.")
        if webhook_url:
            await self.tg.call("setWebhook", {
                "url": webhook_url, "secret_token": webhook_secret, "max_connections": 1,
                "allowed_updates": ["message", "callback_query"],
            })
            self.webhook_ready = True
            LOG.info("Вебхук Telegram подключён.")
        jobs = [(self.cleanup, 86400)]
        cstv = None
        if self.own_source_only:
            jobs.append((self.official_calendar_cycle, 1800))
            jobs.append((self.official_fixtures.cycle, 60))
            if os.getenv("CS2_CSTV_ENABLED") == "1":
                cstv = Cstv(self)
                jobs.append((cstv.cycle, 12))
        else:
            jobs.extend(((self.fixture_cycle, 15), (self.catalog_cycle, 300), (self.live_cycle, 5)))
        tasks = [asyncio.create_task(self.background(job, delay)) for job, delay in jobs]
        tasks.append(asyncio.create_task(self.background(self.dispatch, 3, self.rounds_ready)))
        try:
            if webhook_url:
                await asyncio.Event().wait()
            else:
                await self.poll()
        finally:
            self.webhook_ready = False
            tasks.extend(task for _, task in self.watches.values())
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            if cstv:
                await cstv.close()


def load_env():
    file = Path(".env")
    if file.is_file():
        for line in file.read_text(encoding="utf-8-sig").splitlines():
            key, separator, value = line.partition("=")
            if separator and re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", key.strip()):
                os.environ.setdefault(key.strip(), value.strip())


async def main(token, check):
    session = HttpClient()
    if check:
        me = await Telegram(session, token).call("getMe", {})
        print("Telegram @" + me["username"])
        return

    bot = None
    external_url = os.getenv("RENDER_EXTERNAL_URL", "").rstrip("/")
    webhook_url = external_url + WEBHOOK_PATH if external_url.startswith("https://") else ""
    webhook_secret = sha256(("telegram-webhook:" + token).encode()).hexdigest() if webhook_url else ""
    port = os.getenv("PORT")
    if webhook_url and not port:
        raise RuntimeError("Для вебхука нужен PORT.")
    loop = asyncio.get_running_loop()
    handles_term = not port and os.name != "nt"
    if handles_term:
        loop.add_signal_handler(signal.SIGTERM, asyncio.current_task().cancel)

    async def run_bot():
        nonlocal bot
        for attempt in range(51):
            try:
                bot = Bot(session, token)
                break
            except WorkerAlreadyRunning:
                if not port or attempt == 50:
                    raise
                if attempt == 0:
                    LOG.info("Ждём остановки предыдущего экземпляра.")
                await asyncio.sleep(2)
        await bot.run(webhook_url, webhook_secret)

    tasks = [asyncio.create_task(run_bot())]
    if port:
        app = create_app(lambda: bot, webhook_secret, os.getenv("CS2_API_KEY", ""), external_url)
        server = Server(Config(app, host="0.0.0.0", port=int(port), access_log=False, ws="none",
                               timeout_graceful_shutdown=6))
        tasks.append(asyncio.create_task(server.serve()))
    try:
        done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        for task in done:
            task.result()
    finally:
        if handles_term:
            loop.remove_signal_handler(signal.SIGTERM)
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        if bot is not None:
            bot.db.connection.close()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    parser = argparse.ArgumentParser()
    parser.add_argument("--check", action="store_true", help="Проверить токен без запуска опроса.")
    parser.add_argument("--prompt-token", action="store_true", help="Считать токен без отображения.")
    parser.add_argument("--init-db", action="store_true", help="Создать таблицы и выйти.")
    args = parser.parse_args()
    load_env()
    if args.init_db:
        db = Database(os.getenv("DATABASE_URL"), os.getenv("SQLITE_PATH", "bot.sqlite3"))
        db.connection.close()
        raise SystemExit(0)
    token = getpass("Telegram token: ") if args.prompt_token else os.getenv("TELEGRAM_BOT_TOKEN", "")
    if not token:
        raise SystemExit("Укажи TELEGRAM_BOT_TOKEN.")
    try:
        asyncio.run(main(token, args.check))
    except (ApiError, RuntimeError, ValueError) as exc:
        if isinstance(exc, (ApiError, RuntimeError)):
            LOG.error("%s", exc)
        else:
            LOG.error("Некорректные параметры запуска.")
        raise SystemExit(1) from None
