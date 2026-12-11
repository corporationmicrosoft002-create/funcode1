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
    map_counts = [Counter(), Counter()]
    map_wins = [Counter(), Counter()]
    for index, (team, history) in enumerate(zip(match["teams"], histories)):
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
        for item in recent:
            for game in maps.get(item["id"], []):
                map_name = game.get("name")
                if map_name and game.get("winner"):
                    map_counts[index][map_name] += 1
                    map_wins[index][map_name] += int(game["winner"] == team["id"])
    common = sorted(map_counts[0].keys() & map_counts[1].keys(), key=lambda key: (
        -min(map_counts[0][key], map_counts[1][key]), key
    ))[:4]
    if common:
        summary.append(f"По картам есть общая статистика, в том числе на {escape(common[0])}.")
    lines.extend(["", "<b>За чем следить</b>", " ".join(summary) if summary else
                  "Истории матчей пока недостаточно для разбора формы команд."])
    if form:
        lines.extend(["", "📊 <b>Последние серии</b>", *form])
    if meetings:
        lines.extend(["", "⚔️ <b>Очные встречи</b>"])
        for item in sorted(meetings.values(), key=lambda row: row["starts"], reverse=True)[:3]:
            lines.append(local_time(item["starts"], zone).strftime("%d.%m") + " · " + title(item)
                         + (f' · {versus(item["scores"])}' if item.get("scores") else ""))
    if common:
        lines.extend(["", "🗺 <b>Победы на картах</b> · по доступным сериям за 90 дней"])
        for key in common:
            values = [f"{wins[key]}/{counts[key]}" for wins, counts in zip(map_wins, map_counts)]
            lines.append(f"{escape(key)} · {' vs '.join(values)}")
    elif form:
        lines.extend(["", "Статистика по картам пока недоступна."])
    return "\n".join(lines)
