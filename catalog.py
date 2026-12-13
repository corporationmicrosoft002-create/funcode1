from html import escape
from datetime import date

from feeds import normalized
from messages import local_time, status_line, title, versus


def button(text, action):
    return {"text": text, "callback_data": action}


def tier_matches(row, tier):
    return row.get("tier") in ("1", "2") if tier == "all" else row.get("tier") == tier


def tournament_order(row, stamp):
    past = bool(row["ends"] and row["ends"] < stamp)
    return past, -row["starts"] if past else row["starts"], row["tier"], row["event"]


def tier_buttons(prefix, selected):
    return [button(("✓ " if tier == selected else "") + label, f"{prefix}:{tier}:0")
            for tier, label in (("all", "Все"), ("1", "Tier 1"), ("2", "Tier 2"))]


def page_items(items, page, prefix, size=8):
    page = max(0, min(page, (len(items) - 1) // size))
    navigation = []
    if page:
        navigation.append(button("⬅️ Назад", f"{prefix}:{page - 1}"))
    if (page + 1) * size < len(items):
        navigation.append(button("Ещё ➡️", f"{prefix}:{page + 1}"))
    return items[page * size:(page + 1) * size], navigation


def catalog(stages, matches):
    events = {}
    for item in stages:
        record = events.setdefault(item["id"], {
            "id": item["id"], "event": item["event"], "tier": item["tier"], "starts": 0, "ends": 0,
            "teams": {}, "matches": [],
        })
        record["tier"] = min(record["tier"], item["tier"])
        dates = [date for date in (record["starts"], item["starts"]) if date]
        record["starts"] = min(dates, default=0)
        record["ends"] = max(record["ends"], item["ends"])
        record["teams"].update((team["id"], team) for team in item["teams"])
        for key in ("starts_on", "ends_on", "official_url"):
            if item.get(key):
                record[key] = item[key]
    for match in matches:
        if not tier_matches(match, "all"):
            continue
        key = match.get("tournament") or match["id"]
        record = events.setdefault(key, {
            "id": key, "event": match["event"], "tier": match["tier"],
            "starts": match["starts"], "ends": 0, "teams": {}, "matches": [],
        })
        record["tier"] = min(record["tier"], match["tier"])
        record["matches"].append(match)
        record["teams"].update((team["id"], team) for team in match["teams"] if team["id"])
    teams = {team["id"]: team for record in events.values() for team in record["teams"].values()}
    return events, teams


def find_named(rows, query, field):
    key = normalized(query)
    if not key:
        return list(rows)
    exact = [row for row in rows if normalized(row[field]) == key]
    return exact or [row for row in rows if key in normalized(row[field])]


def match_line(match, zone):
    score = f' · <b>{versus(match["scores"])}</b>' if match.get("scores") is not None and (
        match["status"] in ("finished", "live")
    ) else ""
    return f"<b>{title(match)}</b>{score}\n{status_line(match, zone)}"


def tournament_card(record, zone):
    lines = [f'🏆 <b>{escape(record["event"])}</b> · Tier {record["tier"]}']
    if record.get("starts_on"):
        dates = [date.fromisoformat(record[key]).strftime("%d.%m.%Y") for key in ("starts_on", "ends_on")]
    else:
        dates = [local_time(record[key], zone).strftime("%d.%m.%Y") for key in ("starts", "ends") if record[key]]
    if dates:
        lines.append(" — ".join(dict.fromkeys(dates)))
    teams = sorted((team["name"] for team in record["teams"].values()), key=str.casefold)
    lines.extend(["", "<b>Участники</b>"])
    lines.append(escape(", ".join(teams[:20])) if teams else "Состав участников уточняется.")
    if len(teams) > 20:
        lines.append(f"Всего команд: {len(teams)}. Полный список по кнопке ниже.")
    rows = [[button("👥 Все участники", f'participants:{record["id"]}:0')]] if teams else []
    if record.get("official_url"):
        rows.append([{"text": "Сайт организатора", "url": record["official_url"]}])
    if not record["matches"] and record.get("official_url"):
        lines.append("Матчи появятся, когда в расписании организатора будут обе команды и время начала.")
    for heading, statuses, reverse in (
        ("Ближайшие матчи", ("scheduled", "live"), False),
        ("Последние результаты", ("finished",), True),
    ):
        matches = sorted((row for row in record["matches"] if row["status"] in statuses),
                         key=lambda row: row["starts"], reverse=reverse)[:4]
        if matches:
            lines.extend(["", "<b>" + heading + "</b>", *(match_line(row, zone) for row in matches)])
            rows.extend([button("📋 " + " vs ".join(team["name"] for team in row["teams"])[:48],
                                "match:" + row["id"])] for row in matches)
    return "\n".join(lines), rows
