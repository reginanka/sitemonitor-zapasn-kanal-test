#!/usr/bin/env python3
"""
Адреси аварій і ремонтів міста з CITY_NAME, які активні просто зараз.

- /pw_accidents + /pw_accident_planeds (як ztoe_accidents_summary)
- Аварія: ГАВ/СГАВ (switchSubReason 1/3) або typeOff=1 при sub=0
- Ремонт: не аварія і не ГПВ (зокрема planeds, typeOff=3)
- ГПВ не потрапляє в список
- Лише місто з секрету CITY_NAME (точний збіг назви)
- Лише вікно dateEvent ≤ зараз ≤ datePlanIn за київським wall-clock API
- Повний список іде в TELEGRAM_LOG_CHANNEL_ID (гілка 154)
- У stdout — лише лічильники, без міста, вулиць і будинків

Env:
  ZTOE_API_BASE
  CITY_NAME
  ZTOE_BOT_TOKEN
  TELEGRAM_LOG_CHANNEL_ID
  TELEGRAM_LOG_THREAD_ID  (необов'язково, типово 154)
  DRY_RUN=1               не слати в Telegram; якщо заданий OUT_PATH — записати текст туди
"""

from __future__ import annotations

import os
import sys
from datetime import datetime, timezone
from typing import Dict, List, Tuple

import httpx

try:
    from zoneinfo import ZoneInfo

    KYIV = ZoneInfo("Europe/Kyiv")
except Exception:  # pragma: no cover
    import pytz

    KYIV = pytz.timezone("Europe/Kyiv")


API_BASE = (os.getenv("ZTOE_API_BASE") or "").rstrip("/")
CITY_NAME = (os.getenv("CITY_NAME") or "").strip()
DEFAULT_THREAD_ID = 154
TG_TEXT_LIMIT = 3800

KIND_ACCIDENT = "Аварія"
KIND_REPAIR = "Ремонт"
KIND_ORDER = {KIND_ACCIDENT: 0, KIND_REPAIR: 1}


def status(msg: str) -> None:
    """Лише службовий рядок. Сюди не можна класти адреси."""
    print(msg, flush=True)


def _parse_api_dt(value) -> datetime | None:
    if not value:
        return None
    try:
        return datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except (TypeError, ValueError):
        return None


def _kyiv_wall(dt: datetime) -> datetime:
    """Годинник з API як київський, навіть якщо в ISO стоїть +00:00."""
    return dt.replace(tzinfo=None).replace(tzinfo=KYIV)


def is_currently_active(doc: dict, now: datetime) -> bool:
    """dateEvent ≤ now ≤ datePlanIn. Без кінця — активний після старту."""
    if now.tzinfo is None:
        now = now.replace(tzinfo=KYIV)
    now_utc = now.astimezone(timezone.utc)

    start = _parse_api_dt(doc.get("dateEvent"))
    end = _parse_api_dt(doc.get("datePlanIn"))
    if start is None:
        return False
    if _kyiv_wall(start).astimezone(timezone.utc) > now_utc:
        return False
    if end is None:
        return True
    return _kyiv_wall(end).astimezone(timezone.utc) >= now_utc


def _sub_and_type(doc: dict) -> Tuple[int, int]:
    try:
        sub = int(doc.get("switchSubReason") or 0)
    except (TypeError, ValueError):
        sub = 0
    try:
        type_off = int(doc.get("typeOff")) if doc.get("typeOff") is not None else -1
    except (TypeError, ValueError):
        type_off = -1
    return sub, type_off


def _is_gpv(doc: dict) -> bool:
    koment = (doc.get("koment") or doc.get("comment") or "").upper()
    if "ГПВ" in koment:
        return True
    type_name = (
        doc.get("type_name") or doc.get("typeName") or doc.get("typeOffName") or ""
    )
    if isinstance(type_name, str):
        tn = type_name.lower()
        if "погодин" in tn or "гпв" in tn:
            return True
    sub, _type_off = _sub_and_type(doc)
    return sub == 2


def is_real_accident(doc: dict) -> bool:
    """ГАВ/СГАВ. ГПВ відкидається. Та сама логіка, що в ztoe_accidents_summary."""
    if _is_gpv(doc):
        return False
    sub, type_off = _sub_and_type(doc)
    if sub in (1, 3):
        return True
    if sub > 0:
        return False
    return type_off == 1


def is_repair(doc: dict) -> bool:
    """Планове/ремонтне: не ГПВ і не аварія. planeds — завжди ремонт."""
    if _is_gpv(doc):
        return False
    src = (doc.get("_source") or doc.get("source") or "").lower()
    if src in ("planeds", "pw_accident_planeds", "planned"):
        return True
    return not is_real_accident(doc)


def is_target_city(doc: dict) -> bool:
    if not CITY_NAME:
        return False
    city = doc.get("city") or {}
    if not isinstance(city, dict):
        return False
    return (city.get("name") or "").strip().casefold() == CITY_NAME.casefold()


def format_period(doc: dict) -> str:
    start = _parse_api_dt(doc.get("dateEvent"))
    if start is None:
        return "період невідомий"
    start = _kyiv_wall(start)
    end = _parse_api_dt(doc.get("datePlanIn"))
    if end is None:
        return f"з {start.strftime('%H:%M %d.%m.%Y')}"
    end = _kyiv_wall(end)
    if start.date() == end.date():
        return f"{start.strftime('%H:%M')}–{end.strftime('%H:%M')} {start.strftime('%d.%m.%Y')}"
    return f"{start.strftime('%H:%M %d.%m')} – {end.strftime('%H:%M %d.%m.%Y')}"


def _load_collection(client: httpx.Client, path: str) -> List[dict]:
    response = client.get(f"{API_BASE}/{path}", params={"pagination": "false"})
    response.raise_for_status()
    data = response.json()
    if isinstance(data, list):
        return data
    batch = list(data.get("hydra:member") or [])
    view = data.get("hydra:view") or {}
    if batch and not view.get("hydra:next"):
        return batch

    items: List[dict] = []
    page = 1
    while page <= 200:
        response = client.get(
            f"{API_BASE}/{path}",
            params={"page": page, "itemsPerPage": 100},
        )
        response.raise_for_status()
        data = response.json()
        if isinstance(data, list):
            items.extend(data)
            break
        batch = data.get("hydra:member") or []
        items.extend(batch)
        if not (data.get("hydra:view") or {}).get("hydra:next") or not batch:
            break
        page += 1
    return items


def fetch_sources() -> Tuple[List[dict], List[dict]]:
    if not API_BASE:
        raise SystemExit("Немає ZTOE_API_BASE")
    headers = {
        "Accept": "application/ld+json",
        "User-Agent": "ztoe-city-addresses/1.0",
    }
    with httpx.Client(timeout=90, headers=headers) as client:
        accidents = _load_collection(client, "pw_accidents")
        planeds = _load_collection(client, "pw_accident_planeds")
    for item in planeds:
        item["_source"] = "planeds"
    return accidents, planeds


def _buildings(doc: dict) -> str:
    raw = (doc.get("buildingNames") or "").strip()
    if raw in ("", "0", "-", "—"):
        return ""
    return raw


def _street(doc: dict) -> str:
    street = doc.get("street") or {}
    if isinstance(street, dict):
        name = (street.get("name") or "").strip()
        if name:
            return name
    return (
        (doc.get("streetName") or doc.get("street_name") or "").strip()
        or "вулиця не вказана"
    )


def _koment(doc: dict) -> str:
    return (doc.get("koment") or doc.get("comment") or "").strip()


def collect_rows(accidents: List[dict], planeds: List[dict], now: datetime) -> List[dict]:
    """Унікальні адреси міста, активні зараз. Аварії, потім ремонти."""
    seen: set[Tuple[str, str, str, str]] = set()
    rows: List[dict] = []

    def take(doc: dict, kind: str) -> None:
        if not is_target_city(doc) or not is_currently_active(doc, now):
            return
        period = format_period(doc)
        street = _street(doc)
        buildings = _buildings(doc)
        key = (kind, street.casefold(), buildings, period)
        if key in seen:
            return
        seen.add(key)
        start = _parse_api_dt(doc.get("dateEvent"))
        rows.append(
            {
                "kind": kind,
                "street": street,
                "buildings": buildings,
                "period": period,
                "koment": _koment(doc),
                "start": _kyiv_wall(start) if start else now,
            }
        )

    for doc in accidents:
        if is_real_accident(doc):
            take(doc, KIND_ACCIDENT)
        elif is_repair(doc):
            take(doc, KIND_REPAIR)
    for doc in planeds:
        if is_repair(doc):
            take(doc, KIND_REPAIR)

    rows.sort(key=lambda row: (KIND_ORDER[row["kind"]], row["start"], row["period"], row["street"].casefold()))
    return rows


def format_report(rows: List[dict], now: datetime) -> str:
    accidents_n = sum(1 for row in rows if row["kind"] == KIND_ACCIDENT)
    repairs_n = sum(1 for row in rows if row["kind"] == KIND_REPAIR)
    lines = [
        f"м. {CITY_NAME} · аварії та ремонти на зараз",
        f"Зріз: {now.astimezone(KYIV).strftime('%H:%M %d.%m.%Y')} (Київ)",
        f"Аварії: {accidents_n}",
        f"Ремонти: {repairs_n}",
        "",
    ]
    if not rows:
        lines.append("Активних аварій і ремонтів немає.")
        return "\n".join(lines)

    grouped: Dict[Tuple[str, str], List[dict]] = {}
    order: List[Tuple[str, str]] = []
    for row in rows:
        key = (row["kind"], row["period"])
        if key not in grouped:
            grouped[key] = []
            order.append(key)
        grouped[key].append(row)

    for kind, period in order:
        bucket = grouped[(kind, period)]
        lines.append(f"— {kind} · {period} ({len(bucket)}) —")
        for index, row in enumerate(bucket, 1):
            parts = [row["street"]]
            if row["buildings"]:
                parts.append(f"буд. {row['buildings']}")
            line = f"{index}. {', '.join(parts)}"
            if row["koment"]:
                line += f" ({row['koment']})"
            lines.append(line)
        lines.append("")
    return "\n".join(lines).rstrip() + "\n"


def _thread_id() -> int:
    raw = (os.getenv("TELEGRAM_LOG_THREAD_ID") or "").strip()
    if not raw:
        return DEFAULT_THREAD_ID
    try:
        return int(raw)
    except ValueError:
        return DEFAULT_THREAD_ID


def _caption(rows: List[dict], now: datetime) -> str:
    accidents_n = sum(1 for row in rows if row["kind"] == KIND_ACCIDENT)
    repairs_n = sum(1 for row in rows if row["kind"] == KIND_REPAIR)
    periods = []
    for row in rows:
        label = f"{row['kind']} {row['period']}"
        if label not in periods:
            periods.append(label)
    period_line = "; ".join(periods) if periods else "немає активних"
    if len(period_line) > 700:
        period_line = period_line[:697] + "…"
    return (
        f"м. {CITY_NAME} · аварії та ремонти\n"
        f"Зріз: {now.astimezone(KYIV).strftime('%H:%M %d.%m.%Y')} (Київ)\n"
        f"Аварії: {accidents_n} · Ремонти: {repairs_n}\n"
        f"Період: {period_line}\n"
        f"Повний список адрес — у файлі."
    )


def send_to_log(text: str, rows: List[dict], now: datetime) -> None:
    token = os.getenv("ZTOE_BOT_TOKEN") or ""
    chat_id = os.getenv("TELEGRAM_LOG_CHANNEL_ID") or ""
    if not token or not chat_id:
        missing = []
        if not token:
            missing.append("ZTOE_BOT_TOKEN")
        if not chat_id:
            missing.append("TELEGRAM_LOG_CHANNEL_ID")
        raise SystemExit("немає " + ", ".join(missing))

    thread_id = _thread_id()
    base = f"https://api.telegram.org/bot{token}"
    with httpx.Client(timeout=30) as client:
        if len(text) <= TG_TEXT_LIMIT:
            response = client.post(
                f"{base}/sendMessage",
                data={
                    "chat_id": chat_id,
                    "message_thread_id": thread_id,
                    "text": text,
                    "disable_web_page_preview": "true",
                },
            )
        else:
            filename = f"addresses_{now.astimezone(KYIV).strftime('%Y%m%d_%H%M')}.txt"
            response = client.post(
                f"{base}/sendDocument",
                data={
                    "chat_id": chat_id,
                    "message_thread_id": thread_id,
                    "caption": _caption(rows, now)[:1000],
                },
                files={
                    "document": (filename, text.encode("utf-8"), "text/plain"),
                },
            )
    if response.status_code != 200:
        # тіло відповіді може містити текст повідомлення — у лог Actions не пишемо
        raise SystemExit(f"telegram http {response.status_code}")


def main() -> int:
    if not CITY_NAME:
        status("ztoe_city_addresses: немає CITY_NAME")
        return 1
    now = datetime.now(KYIV)
    try:
        accidents, planeds = fetch_sources()
    except SystemExit:
        raise
    except Exception as exc:
        status(f"ztoe_city_addresses: fetch failed {type(exc).__name__}")
        return 1

    rows = collect_rows(accidents, planeds, now)
    text = format_report(rows, now)
    accidents_n = sum(1 for row in rows if row["kind"] == KIND_ACCIDENT)
    repairs_n = sum(1 for row in rows if row["kind"] == KIND_REPAIR)

    if os.getenv("DRY_RUN") == "1":
        out_path = os.getenv("OUT_PATH") or ""
        if out_path:
            with open(out_path, "w", encoding="utf-8") as handle:
                handle.write(text)
        status(
            f"ztoe_city_addresses: dry-run accidents={accidents_n} "
            f"repairs={repairs_n} chars={len(text)}"
        )
        return 0

    try:
        send_to_log(text, rows, now)
    except SystemExit as exc:
        status(f"ztoe_city_addresses: send failed ({exc})")
        return 1
    except Exception as exc:
        status(f"ztoe_city_addresses: send failed {type(exc).__name__}")
        return 1

    status(
        f"ztoe_city_addresses: ok accidents={accidents_n} "
        f"repairs={repairs_n} telegram=sent"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
