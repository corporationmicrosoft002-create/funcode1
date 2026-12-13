from calendar import month_abbr
from datetime import date, datetime, time, timezone
from pathlib import Path
import json
import re

from own_source import identity


CCT_CALENDARS = {
    "Europe": "cct-europe.md",
    "South America": "cct-south-america.md",
    "Challengers Europe": "challengers-europe.md",
    "Challengers South America": "challengers-south-america.md",
    "Contenders Europe": "contenders-europe.md",
}
CCT_SOURCE = "https://github.com/CCT-CS2/CCT-CS2-2027/blob/main/2027/"
CCT_RAW = "https://raw.githubusercontent.com/CCT-CS2/CCT-CS2-2027/main/2027/"
MONTHS = {label.lower(): index for index, label in enumerate(month_abbr) if label}
CCT_DATES = re.compile(r"(\d{1,2})(?:\s+([A-Za-z]{3}))?\s*[-–—]\s*(\d{1,2})\s+([A-Za-z]{3})\s+(2027)")


def tournament(event, tier, starts_on, ends_on, official_url):
    return {
        "id": identity(event, "oe"), "event": event, "tier": tier,
        "starts_on": starts_on.isoformat(), "ends_on": ends_on.isoformat(),
        "starts": int(datetime.combine(starts_on, time.min, timezone.utc).timestamp()),
        "ends": int(datetime.combine(ends_on, time.max, timezone.utc).timestamp()),
        "official_url": official_url, "teams": [],
    }


def static_calendar():
    path = Path(__file__).with_name("official_tournaments.json")
    return [tournament(name, tier, date.fromisoformat(start), date.fromisoformat(end), url)
            for name, tier, start, end, url in json.loads(path.read_text(encoding="utf-8"))]


def parse_cct(markdown, region):
    records = []
    for line in markdown.splitlines():
        parts = [part.strip() for part in line.strip().strip("|").split("|")]
        if not re.fullmatch(r"Series \d{1,2}", parts[0]):
            continue
        dates = CCT_DATES.fullmatch(parts[-1])
        if dates is None:
            continue
        first, month_start, last, month_end, year = dates.groups()
        start = date(int(year), MONTHS[(month_start or month_end).lower()], int(first))
        end = date(int(year), MONTHS[month_end.lower()], int(last))
        if start <= end:
            records.append(tournament(f"CCT 2027 {region} {parts[0]}", "2", start, end,
                                      CCT_SOURCE + CCT_CALENDARS[region]))
    if not records:
        raise ValueError("No CCT calendar rows")
    return records
