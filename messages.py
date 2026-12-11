from collections import Counter
from datetime import datetime, timedelta
from html import escape
from zoneinfo import ZoneInfo

from feeds import teams_key


def local_time(starts, zone):
    return datetime.fromtimestamp(starts, ZoneInfo(zone))


def day_window(now, zone, offset):
    date = local_time(now, zone).date() + timedelta(days=offset)
    start = datetime.combine(date, datetime.min.time(), ZoneInfo(zone))
    return date, int(start.timestamp()), int((start + timedelta(days=1)).timestamp())


def title(match):
    return " vs ".join(escape(team["name"]) for team in match["teams"])


def versus(score):
    return f"{score[0]}:{score[1]}"


def map_lines(match, maps, *, include_planned=False):
    lines = []
    for game in maps:
        if not (game["finished"] or game["live"] or include_planned and game["name"]):
            continue
        detail = f'<b>{versus(game["scores"])}</b>' if game["scores"] else ""
        if game["finished"] and not detail:
            detail = "финальный счёт уточняется"
        if game["finished"] and game["winner"] is not None:
            detail = " · ".join(filter(None, (detail, "победа " + escape(match["teams"][game["winner"]]["name"]))))
        if game["live"]:
            detail = " · ".join(filter(None, (detail, "идёт")))
        label = escape(game["name"] or f'Карта {game["number"]}')
        lines.append(f"{label} · {detail}" if detail else label)
    return lines


def map_win_rates(match, histories, maps):
    counts = [Counter(), Counter()]
    wins = [Counter(), Counter()]
    labels = {}
    for index, (team, history) in enumerate(zip(match["teams"], histories)):
        for item in history:
            if not 0 <= match["starts"] - item["starts"] <= 90 * 86400:
                continue
            for game in maps.get(item["id"], []):
                label = game.get("name")
                if not label or not game.get("winner"):
                    continue
                key = label.lower().removeprefix("de_").replace(" ", "").replace("_", "")
                labels.setdefault(key, label)
                counts[index][key] += 1
                wins[index][key] += int(game["winner"] == team["id"])
    keys = sorted(labels, key=lambda key: (-min(counter[key] for counter in counts), labels[key]))
    rows = []
    for key in keys:
        values = [f"{won[key] / seen[key]:.0%} ({won[key]}/{seen[key]})" if seen[key] else "—"
                  for won, seen in zip(wins, counts)]
        rows.append(f"{escape(labels[key])} · {' / '.join(values)}")
    return rows


def status_line(match, zone):
    date = local_time(match["starts"], zone).strftime("%d.%m · %H:%M")
    parts = [date, escape(match["event"])]
    if match.get("tier"):
        parts.append(f'Tier {match["tier"]}')
    if match["bo"]:
        parts.append(f'BO{match["bo"]}')
    return " · ".join(parts)


def round_message(match, map_name, number, scores, winner, outcome=""):
    details = {
        "defused": "Бомба обезврежена.",
        "exploded": "Бомба взорвалась.",
        "timeout": "Время раунда вышло.",
        "eliminated": "Выиграли перестрелку.",
    }
    line = f'<b>{escape(match["teams"][winner]["name"])}</b> забирает раунд. {details.get(outcome, "")}'
    return "\n".join((
        f"🗺 <b>{escape(map_name)} · Раунд {number}</b>",
        line.rstrip(),
        f"<b>{versus(scores)}</b> · {title(match)}",
    ))


def map_message(match, games, game, series, final, next_map=""):
    win = match["teams"][game["winner"]]["name"]
    line = f'🗺 {escape(game["name"])} — <b>{versus(game["scores"])}</b>'
    if final:
        series_winner = escape(match["teams"][0 if series[0] > series[1] else 1]["name"])
        maps = " · ".join(f'{escape(item["name"])} {versus(item["scores"])}' for item in games)
        return f"🏆 <b>GG! {series_winner} выигрывает серию</b>\n{line}\n" + (
            f"<b>{versus(series)}</b> · {title(match)}\n📋 {maps}"
        )
    trail = f"\n➡️ Дальше — {escape(next_map)}" if next_map else ""
    return (f'🤝 <b>GG! {escape(win)} забирает {escape(game["name"])}</b>'
            f'\n{line}\nСерия <b>{versus(series)}</b> · {title(match)}{trail}')


def preview(match, zone, histories, maps):
    lines = [f"🔥 <b>{title(match)}</b>", status_line(match, zone)]
    if match["stage"]:
        lines.append(escape(match["stage"]))
    summary, form, meetings = [], [], {}
    rows = map_win_rates(match, histories, maps)
    for team, history in zip(match["teams"], histories):
        recent = [item for item in history
                  if match["starts"] - item["starts"] <= 7_776_000 and item.get("winner")]
        if recent:
            last = recent[:5]
            wins = sum(item["winner"] == team["id"] for item in last)
            team_name = escape(team["name"])
            summary.append(f"{team_name} — победы в {wins} из {len(last)} последних серий.")
            results = []
            for item in last:
                other = next(other for other in item["teams"] if other["id"] != team["id"])
                score = item.get("scores")
                results.append(("✓" if item["winner"] == team["id"] else "✕") + " " +
                               escape(other["name"]) + (f" {versus(score)}" if score else ""))
            form.append(f"{team_name} · " + " · ".join(results))
        for item in history:
            if teams_key(item) == teams_key(match) and item.get("winner"):
                meetings[item["id"]] = item
    lines.extend(["", "<b>За чем следить</b>", " ".join(summary) if summary else
                  "Истории матчей пока недостаточно для разбора формы команд."])
    if form:
        lines.extend(["", "📊 <b>Последние серии</b>", *form])
    if meetings:
        lines.extend(["", "⚔️ <b>Очные встречи</b>"])
        for item in sorted(meetings.values(), key=lambda row: row["starts"], reverse=True)[:3]:
            lines.append(local_time(item["starts"], zone).strftime("%d.%m") + " · " + title(item)
                         + (f' · {versus(item["scores"])}' if item.get("scores") else ""))
    if rows:
        lines.extend(["", "🗺 <b>Победы на картах</b> · по доступным сериям за 90 дней",
                      title(match), *rows[:4]])
    elif form:
        lines.extend(["", "Статистика по картам пока недоступна."])
    return "\n".join(lines)
