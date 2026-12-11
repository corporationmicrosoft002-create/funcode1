import argparse
import asyncio
from collections import OrderedDict
from datetime import datetime, timezone
from getpass import getpass
from hashlib import sha256
from html import escape
import logging
import os
from pathlib import Path
import re
import signal
import time
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from feeds import ApiError, Feeds, HttpClient, normalized, parse_panda, teams_key
from live import Live, collect_game
from messages import day_window, local_time, preview, status_line, title, versus
from storage import Database, WorkerAlreadyRunning


LOG = logging.getLogger("cs2")
HELP = (
    "🎮 <b>Матчи CS2</b>\n\n"
    "/today — афиша на сегодня\n/tomorrow — на завтра\n/live — матчи в эфире\n"
    "/team Vitality — найти команду\n/subscribe — подписаться на команду или турнир\n"
    "/subscriptions — мои подписки\n/settings — часовой пояс, напоминания, ежедневная афиша\n"
    "/help — список команд"
)
MENU = {"keyboard": [[{"text": "📅 Сегодня"}, {"text": "📆 Завтра"}, {"text": "🔴 В эфире"}],
                     [{"text": "🔔 Подписки"}, {"text": "⚙️ Настройки"}]], "resize_keyboard": True}
STATUSES = {"scheduled": "🕒", "live": "🔴", "finished": "🏁",
            "postponed": "⏳", "cancelled": "🚫"}
KINDS = {"team": "Команда", "event": "Турнир", "rounds": "Трансляция", "remind": "Напоминание"}
SHORTCUTS = {"📅 Сегодня": "/today", "📆 Завтра": "/tomorrow", "🔴 В эфире": "/live",
             "🔔 Подписки": "/subscriptions", "⚙️ Настройки": "/settings"}


def now():
    return int(time.time())


def iso(seconds):
    return datetime.fromtimestamp(seconds, timezone.utc).isoformat()


def button(text, action):
    return {"text": text, "callback_data": action}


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
        self.db = Database(os.getenv("DATABASE_URL"), os.getenv("SQLITE_PATH", "bot.sqlite3"))
        self.tg = Telegram(session, token)
        self.feeds = Feeds(session, os.getenv("PANDASCORE_TOKEN"), os.getenv("GGSCORE_API_KEY"))
        self.live = Live(self.db, self.feeds)
        self.watches = {}
        self.history = OrderedDict()
        self.map_history = OrderedDict()
        self.detail_limit = asyncio.Semaphore(3)
        self.delivery_after = 0
        self.panda_after = 0
        self.gg_after = 0
        self.logged_panda_sync = False

    def matches(self, days=7):
        return self.db.matches(now() - 86400, now() + days * 86400)

    def channel_follows(self, match):
        return bool(self.channel and ("*" in self.channel_teams or self.channel_teams.intersection(teams_key(match))))

    async def fixture_cycle(self):
        stamp = now()
        begin, end = stamp - 86400, stamp + 7 * 86400
        gg_due = self.feeds.gg_key and self.gg_after <= stamp
        panda_due = self.feeds.panda_key and self.panda_after <= stamp
        if panda_due:
            try:
                synced = 0
                for page in (1, 2, 3):
                    raws = await self.feeds.panda("/csgo/matches", sort="begin_at", **{
                        "range[begin_at]": iso(begin) + "," + iso(end),
                        "filter[videogame_title]": "cs-2",
                        "page[size]": 100, "page[number]": page,
                    })
                    for raw in raws:
                        match = parse_panda(raw)
                        if not match:
                            continue
                        old = self.db.match(match["id"])
                        if old and old.get("gg_id"):
                            match.update(gg_id=old["gg_id"], stars=old.get("stars", 0))
                            match["sources"].update(old["sources"])
                        self.db.save_match({**match, "updated": stamp})
                        synced += 1
                    if len(raws) < 100:
                        break
                self.db.set_meta("panda_sync", stamp)
                self.panda_after = stamp + 55
                if not self.logged_panda_sync:
                    LOG.info("Расписание PandaScore обновлено: %s матчей.", synced)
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

    def agenda(self, zone, offset=0, *, live=False, page=0, navigation=True):
        date, begin, end = day_window(now(), zone, offset)
        heading = "🔴 <b>Матчи в эфире</b>" if live else f"📅 <b>Матчи CS2 · {date:%d.%m}</b>"
        matches = self.matches() if live else self.db.matches(begin, end)
        if live:
            matches = [match for match in matches if match["status"] == "live"]
        if not matches:
            note = "Пока нет матчей в расписании."
            if live:
                note = "Пока нет подтверждённых трансляций."
            if not self.db.get_meta("panda_sync") and not self.db.get_meta("gg_sync"):
                note = "Расписание ещё не получено. Загляни чуть позже."
            return heading + "\n\n" + note, []
        size = 6
        page = max(0, min(page, (len(matches) - 1) // size))
        visible = matches[page * size:(page + 1) * size]
        lines, rows = [heading], []
        for index, match in enumerate(visible, page * size + 1):
            scores = match.get("scores")
            score = f" · серия {versus(scores)}" if scores is not None and match["status"] in ("live", "finished") else ""
            if live:
                states = [self.db.round_state(game["id"]) for game in match["games"]]
                recent = next((state for state in reversed(states) if "scores" in state), None)
                if recent:
                    score = f' · {escape(recent["name"])} {versus(recent["scores"])}' + score
            label = " · перенесён" if match["status"] == "postponed" else (
                " · отменён" if match["status"] == "cancelled" else ""
            )
            lines.append(f'\n{STATUSES[match["status"]]} <b>{title(match)}</b>{score}\n'
                         + status_line(match, zone) + label)
            if navigation:
                rows.append([button(f"📋 {index}. " + " vs ".join(team["name"] for team in match["teams"])[:48],
                                    "match:" + match["id"])])
        if navigation:
            prefix = "live" if live else str(offset)
            pages = []
            if page > 0:
                pages.append(button("⬅️ Назад", f"day:{prefix}:{page - 1}"))
            if (page + 1) * size < len(matches):
                pages.append(button("Ещё ➡️", f"day:{prefix}:{page + 1}"))
            if pages:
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
                return []
            cache[key] = (now(), result)
            cache.move_to_end(key)
            while len(cache) > limit:
                cache.popitem(last=False)
            return result

    async def stats(self, match):
        if not self.feeds.panda_key or not match["id"].startswith("p"):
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
        recent = {item["id"] for rows in histories for item in rows[:5]}

        async def maps(match_id):
            async def load():
                return [collect_game(raw) for raw in await self.feeds.games(match_id)]
            return match_id, await self.cached(self.map_history, match_id, load, 100)

        return histories, dict(await asyncio.gather(*(maps(key) for key in recent)))

    def match_buttons(self, chat, match):
        subscriptions = set(self.db.subscriptions(chat))
        match_id = match["id"]
        status = match["status"]
        rows = []
        if status == "scheduled":
            label = "🔕 Убрать напоминание" if ("remind", match_id) in subscriptions else "🔔 Напомнить"
            rows.append([button(label, "toggle:remind:" + match_id)])
        if status in ("live", "scheduled") and match_id.startswith("p"):
            label = "⏹ Остановить" if ("rounds", match_id) in subscriptions else "🎙 Следить за матчем"
            rows.append([button(label, "toggle:rounds:" + match_id)])
        links = [button("📊 Источники", "sources:" + match_id)]
        if match["stream"]:
            links.append({"text": "📺 Трансляция", "url": match["stream"]})
        rows.append(links)
        return rows

    async def send_match(self, chat, zone, match_id):
        match = self.db.match(match_id)
        if not match:
            await self.tg.send(chat, "Матч больше не в расписании.")
            return
        histories, maps = await self.stats(match)
        await self.tg.send(chat, preview(match, zone, histories, maps), self.match_buttons(chat, match))

    def choices(self, kind):
        labels = set()
        for match in self.matches():
            if match["status"] not in ("scheduled", "live"):
                continue
            if kind == "team":
                labels.update(team["name"] for team in match["teams"])
            else:
                labels.add(match["event"])
        return sorted(labels, key=str.casefold)

    async def subscription_menu(self, chat):
        lines, rows = ["🔔 <b>Мои подписки</b>"], []
        for index, (kind, subject) in enumerate(self.db.subscriptions(chat)[:25], 1):
            match = self.db.match(subject) if kind in ("remind", "rounds") else None
            label = title(match) if match else escape(self.db.get_meta("label:" + subject) or subject)
            lines.append(f"{index}. {KINDS[kind]} · {label}")
            rows.append([button(f"Убрать подписку {index}", f"off:{kind}:{subject}")])
        if not rows:
            lines.append("Подписок пока нет.")
        rows.append([button("➕ Добавить", "subscribe")])
        await self.tg.send(chat, "\n".join(lines), rows)

    async def settings(self, chat):
        zone, minutes, digest = self.db.chat(chat, self.zone)
        label = "Выключить афишу" if digest else "Включить афишу"
        await self.tg.send(chat, f"⚙️ <b>Настройки</b>\n{escape(zone)} · напоминание за {minutes} мин.\n"
                                 f"Ежедневная афиша в {self.digest_hour:02d}:00",
                           [[button("Кызылорда", "zone:Asia/Qyzylorda"), button("Москва", "zone:Europe/Moscow"),
                             button("UTC", "zone:UTC")],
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
            await self.tg.send(chat, *self.agenda(zone, int(kind) if kind != "live" else 0,
                                                  live=kind == "live", page=int(subject)))
        elif action == "match":
            await self.send_match(chat, zone, value)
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
                self.db.subscribe(chat, kind, subject, now())
                await self.tg.send(chat, "🔔 Подписка включена.")
        elif action in ("zone", "minutes", "digest"):
            await self.change_settings(chat, action, value)

    async def change_settings(self, chat, setting, value):
        try:
            if setting == "zone":
                ZoneInfo(value)
                self.db.run("UPDATE chats SET zone=? WHERE id=?", value, chat)
            elif setting == "minutes" and 5 <= int(value) <= 1440:
                self.db.run("UPDATE chats SET minutes=? WHERE id=?", int(value), chat)
            elif setting == "digest":
                self.db.run("UPDATE chats SET digest=1-digest WHERE id=?", chat)
            else:
                raise ValueError()
        except (ZoneInfoNotFoundError, ValueError):
            await self.tg.send(chat, "Пример: /settings zone Asia/Qyzylorda или /settings minutes 60.")
            return
        await self.settings(chat)

    async def update(self, data):
        callback = data.get("callback_query")
        message = callback.get("message") if callback else data.get("message")
        if not message:
            return
        if callback:
            await self.tg.call("answerCallbackQuery", {"callback_query_id": callback["id"]})
        if message["chat"]["type"] != "private":
            return
        chat = str(message["chat"]["id"])
        self.db.run("DELETE FROM blocked WHERE chat=?", chat)
        zone, _, _ = self.db.chat(chat, self.zone)
        if callback:
            await self.callback(chat, zone, callback.get("data", ""))
            return
        text = message.get("text", "").strip()
        command, _, argument = SHORTCUTS.get(text, text).partition(" ")
        command = command.split("@", 1)[0].lower()
        if command in ("/start", "/help"):
            await self.tg.send(chat, HELP, menu=MENU)
        elif command in ("/today", "/tomorrow", "/live"):
            await self.tg.send(chat, *self.agenda(zone, int(command == "/tomorrow"), live=command == "/live"))
        elif command == "/subscribe":
            await self.subscribe(chat, argument.strip())
        elif command == "/subscriptions":
            await self.subscription_menu(chat)
        elif command == "/settings":
            if argument:
                await self.change_settings(chat, *argument.partition(" ")[::2])
            else:
                await self.settings(chat)
        elif command == "/team":
            query = normalized(argument)
            if not query:
                await self.tg.send(chat, "Укажи название команды, например /team Vitality.")
                return
            matches = [match for match in self.matches() if any(query in key for key in teams_key(match))
                       and match["status"] in ("scheduled", "live")][:8]
            lines, rows = ["🎯 <b>" + escape(argument[:100]) + "</b>"], []
            for match in matches:
                lines.append(f'{title(match)}\n{status_line(match, zone)}')
                rows.append([button("📋 " + " vs ".join(team["name"] for team in match["teams"])[:48],
                                    "match:" + match["id"])])
            if not matches:
                lines.append("Ближайших матчей не найдено.")
            elif self.feeds.panda_key and matches[0]["id"].startswith("p"):
                match = matches[0]
                index = next(index for index, team in enumerate(match["teams"])
                             if query in normalized(team["name"]))
                team = match["teams"][index]
                async def load():
                    return await self.feeds.past_for(team["id"], iso(now() - 90 * 86400) + "," + iso(now()))
                history = await self.cached(self.history, ("team", team["id"]), load, 40)
                if history:
                    lines.append("<b>Последние результаты</b>")
                    lines.extend(f'{title(item)} · {versus(item["scores"])}'
                                 for item in history[:5] if item.get("scores"))
            await self.tg.send(chat, "\n\n".join(lines), rows)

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
        if not self.db.get_meta("panda_sync") and not self.db.get_meta("gg_sync"):
            return
        text, rows = self.agenda(zone, navigation=not public)
        delivered = await self.deliver(chat, "digest:" + str(date), text, rows)
        if public and delivered:
            candidates = [match for match in self.db.matches(begin, end)
                          if match["status"] in ("scheduled", "live") and match["starts"] >= today]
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
                event = subject_key("event", match["event"])
                subscribers = self.db.run(
                    "SELECT DISTINCT s.chat, c.zone, c.minutes FROM subscriptions s JOIN chats c ON c.id=s.chat "
                    "WHERE (s.kind='remind' AND s.subject=?) OR (s.kind='team' AND s.subject IN (?, ?)) "
                    "OR (s.kind='event' AND s.subject=?)", match_id, *keys, event,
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
                    "SELECT e.position, e.text FROM events e LEFT JOIN sent s "
                    "ON s.chat=? AND s.key=(? || CAST(e.position AS TEXT)) "
                    "WHERE e.match_id=? AND e.happened>=? AND s.key IS NULL ORDER BY e.position LIMIT 10",
                    chat, "event:" + match_id + ":", match_id, since,
                ).fetchall()
                for position, text in events:
                    if not await self.deliver(chat, f"event:{match_id}:{position}", text):
                        break

    async def live_cycle(self):
        stamp = now()
        for match_id, (until, task) in list(self.watches.items()):
            if task.done() and stamp >= until:
                if not task.cancelled():
                    task.exception()
                del self.watches[match_id]
        for match in self.matches(1):
            match_id = match["id"]
            if not match_id.startswith("p"):
                continue
            follows = self.channel_follows(match) or self.db.run(
                "SELECT 1 FROM subscriptions WHERE kind='rounds' AND subject=? LIMIT 1", match_id
            ).fetchone()
            if match["status"] != "live" or not follows:
                if match_id in self.watches:
                    self.watches[match_id][1].cancel()
                if follows and match["status"] == "finished":
                    await self.live.sync_finished(match)
                continue
            if match_id not in self.watches and sum(not task.done() for _, task in self.watches.values()) < 4:
                self.watches[match_id] = (stamp + 45, asyncio.create_task(self.live.watch(match_id)))

    async def background(self, job, delay):
        while True:
            try:
                await job()
            except Exception as exc:
                LOG.error("%s: %s", job.__name__, type(exc).__name__)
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

    async def run(self):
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
                for command, label in (
                    ("start", "Открыть меню"), ("today", "Матчи сегодня"), ("tomorrow", "Матчи завтра"),
                    ("live", "Матчи в эфире"), ("team", "Найти команду"), ("subscribe", "Подписаться"),
                    ("subscriptions", "Мои подписки"), ("settings", "Настройки"), ("help", "Список команд"),
                )]})
        except ApiError as exc:
            LOG.warning("Меню команд: %s", exc)
        if not self.feeds.panda_key:
            LOG.info("PANDASCORE_TOKEN отсутствует. Сводки реальных раундов недоступны.")
        tasks = [asyncio.create_task(self.background(job, delay)) for job, delay in (
            (self.fixture_cycle, 15), (self.dispatch, 3), (self.live_cycle, 5), (self.cleanup, 86400),
        )]
        try:
            await self.poll()
        finally:
            tasks.extend(task for _, task in self.watches.values())
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)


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
    else:
        loop = asyncio.get_running_loop()
        server = None
        bot = None
        main_task = asyncio.current_task()
        if port := os.getenv("PORT"):
            server = await asyncio.start_server(health, "0.0.0.0", int(port), limit=8192)
        handles_term = os.name != "nt"
        if handles_term:
            loop.add_signal_handler(signal.SIGTERM, main_task.cancel)
        try:
            for attempt in range(51):
                try:
                    bot = Bot(session, token)
                    break
                except WorkerAlreadyRunning:
                    if server is None or attempt == 50:
                        raise
                    if attempt == 0:
                        LOG.info("Ждём остановки предыдущего экземпляра.")
                    await asyncio.sleep(2)
            await bot.run()
        except asyncio.CancelledError:
            LOG.info("Бот остановлен.")
        finally:
            if handles_term:
                loop.remove_signal_handler(signal.SIGTERM)
            if server is not None:
                server.close()
                await server.wait_closed()
            if bot is not None:
                bot.db.connection.close()


async def health(reader, writer):
    try:
        headers = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), timeout=4)
        parts = headers.split(b"\r\n", 1)[0].split()
        if len(parts) == 3 and parts[0] in (b"GET", b"HEAD") and parts[1] in (b"/", b"/health"):
            status, body = b"200 OK", b"OK\n"
        else:
            status, body = b"404 Not Found", b"Not found\n"
        writer.write(b"HTTP/1.1 " + status + b"\r\nContent-Type: text/plain\r\nContent-Length: "
                     + str(len(body)).encode() + b"\r\nConnection: close\r\n\r\n"
                     + (b"" if parts and parts[0] == b"HEAD" else body))
        await writer.drain()
    except (TimeoutError, asyncio.IncompleteReadError, asyncio.LimitOverrunError, ConnectionError):
        pass
    finally:
        writer.close()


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
