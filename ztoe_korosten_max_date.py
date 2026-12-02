#!/usr/bin/env python3
"""
Найдальша дата робіт ЖОЕ для двох меж:
  • місто (CITY_NAME) — по city.id
  • РЕМ (OTG_NAME) — по otg.id

Тягне /pw_accidents + /pw_accident_planeds (фільтр на API).
Бере max(dateEvent, datePlanIn) окремо по кожній межі.
Шле звіт у TELEGRAM_LOG_CHANNEL_ID (thread 154).
Без Mongo, без каналу сповіщень.

Env:
  ZTOE_API_BASE          — обовʼязково
  CITY_NAME              — назва міста (secret)
  OTG_NAME               — назва РЕМ, можна без «РЕМ» (secret)
  ZTOE_BOT_TOKEN / TELEGRAM_BOT_TOKEN
  TELEGRAM_LOG_CHANNEL_ID
"""

from __future__ import annotations

import logging
import os
import sys
from datetime import datetime
from typing import Any, Dict, List, Optional, Tuple

import httpx

try:
    from zoneinfo import ZoneInfo
    KYIV = ZoneInfo("Europe/Kyiv")
except Exception:
    import pytz
    KYIV = pytz.timezone("Europe/Kyiv")


# --- logging buffer (сумісно з log_utils + fallback) ---
_log_lines: list[str] = []

try:
    from log_utils import log_to_buffer as _lu_log, send_log_to_channel as _lu_send
    _HAS_LOG_UTILS = True
except Exception:
    _HAS_LOG_UTILS = False

    def _lu_log(msg: str) -> None:
        pass

    def _lu_send(title: str = "", message_thread_id=None) -> None:
        pass


def log_to_buffer(msg: str) -> None:
    """Пише в консоль + буфер + log_utils (якщо є)."""
    print(msg)
    _log_lines.append(msg)
    try:
        _lu_log(msg)
    except Exception:
        pass


def send_log_to_channel(
    title: str = "📋 ЛОГ · НАЙДАЛЬША ДАТА",
    message_thread_id: int | None = 154,
) -> None:
    """
    Шле лог у TELEGRAM_LOG_CHANNEL_ID.
    1) пробує log_utils
    2) fallback на httpx
    """
    try:
        if _HAS_LOG_UTILS:
            _lu_send(title, message_thread_id=message_thread_id)
    except Exception as e:
        print(f"log_utils send failed: {e}")

    token = os.getenv("ZTOE_BOT_TOKEN") or os.getenv("TELEGRAM_BOT_TOKEN") or ""
    chat_id = os.getenv("TELEGRAM_LOG_CHANNEL_ID") or ""
    if not token or not chat_id or not _log_lines:
        if not chat_id:
            print("⚠️ TELEGRAM_LOG_CHANNEL_ID не задано — лог у канал не піде")
        elif not token:
            print("⚠️ ZTOE_BOT_TOKEN / TELEGRAM_BOT_TOKEN не задано — лог у канал не піде")
        return

    try:
        body = "\n".join(_log_lines)
        text_msg = f"{title}\n\n<pre>{body}</pre>"
        if len(text_msg) > 4000:
            text_msg = text_msg[:3900] + "\n…</pre>"
        url = f"https://api.telegram.org/bot{token}/sendMessage"
        data = {
            "chat_id": chat_id,
            "text": text_msg,
            "parse_mode": "HTML",
            "disable_web_page_preview": "true",
        }
        if message_thread_id is not None:
            data["message_thread_id"] = message_thread_id
        r = httpx.post(url, data=data, timeout=15)
        if r.status_code == 200:
            print(f"✓ Лог відправлено в {chat_id}")
        else:
            print(f"❌ Лог Telegram HTTP {r.status_code}: {r.text[:300]}")
    except Exception as e:
        print(f"❌ Лог fallback failed: {e}")


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
log = logging.getLogger("ztoe_max_date")
logging.getLogger("httpx").setLevel(logging.WARNING)
logging.getLogger("httpcore").setLevel(logging.WARNING)

API_BASE = (os.getenv("ZTOE_API_BASE") or "").rstrip("/")
CITY_NAME = (os.getenv("CITY_NAME") or "").strip()
OTG_NAME = (os.getenv("OTG_NAME") or "").strip()  # «Коростенський» або «Коростенський РЕМ»

ENDPOINTS = (
    "/pw_accidents",
    "/pw_accident_planeds",
)


def parse_dt(value: Any) -> Optional[datetime]:
    if not value or not isinstance(value, str):
        return None
    try:
        s = value.replace("Z", "+00:00")
        return datetime.fromisoformat(s)
    except (TypeError, ValueError):
        return None


def max_dates_in_items(items: List[dict]) -> Tuple[Optional[datetime], Optional[datetime], int]:
    max_event: Optional[datetime] = None
    max_plan: Optional[datetime] = None
    for a in items:
        de = parse_dt(a.get("dateEvent") or a.get("date_event"))
        dp = parse_dt(a.get("datePlanIn") or a.get("date_plan_in"))
        if de and (max_event is None or de > max_event):
            max_event = de
        if dp and (max_plan is None or dp > max_plan):
            max_plan = dp
    return max_event, max_plan, len(items)


def overall_max(*dts: Optional[datetime]) -> Optional[datetime]:
    valid = [d for d in dts if d is not None]
    return max(valid) if valid else None


def fetch_collection(client: httpx.Client, path: str, params: Optional[Dict[str, Any]] = None) -> List[dict]:
    """Тягне hydra-колекцію: спочатку pagination=false, інакше по сторінках."""
    params = dict(params or {})
    try:
        r = client.get(
            f"{API_BASE}{path}",
            params={**params, "pagination": "false"},
        )
        r.raise_for_status()
        data = r.json()
        if isinstance(data, list):
            return data
        batch = data.get("hydra:member") or []
        if batch or data.get("hydra:totalItems") == 0:
            return batch
    except Exception as e:
        log_to_buffer(f"  ⚠️ {path} pagination=false failed: {e} — сторінки")

    items: List[dict] = []
    page = 1
    while page <= 200:
        r = client.get(
            f"{API_BASE}{path}",
            params={**params, "page": page, "itemsPerPage": 100},
        )
        r.raise_for_status()
        data = r.json()
        if isinstance(data, list):
            items.extend(data)
            break
        batch = data.get("hydra:member") or []
        items.extend(batch)
        if not (data.get("hydra:view") or {}).get("hydra:next") or not batch:
            break
        page += 1
    return items


def resolve_city_id(client: httpx.Client, name: str) -> Tuple[int, str]:
    """Шукає місто за точною назвою в /pw_cities. Повертає (id, canonical_name)."""
    cities = fetch_collection(client, "/pw_cities")
    name_l = name.casefold()
    exact = [c for c in cities if (c.get("name") or "").casefold() == name_l]
    if not exact:
        exact = [c for c in cities if name_l in (c.get("name") or "").casefold()]
    if not exact:
        raise SystemExit(f"Місто «{name}» не знайдено в /pw_cities")
    if len(exact) > 1:
        exact.sort(key=lambda c: (0 if (c.get("name") or "").casefold() == name_l else 1, len(c.get("name") or "")))
    c = exact[0]
    cid = int(c["id"])
    cname = (c.get("name") or name).strip()
    log_to_buffer(f"Місто: «{cname}» → city.id={cid}")
    return cid, cname


def resolve_otg_id(client: httpx.Client, name: str) -> Tuple[int, str]:
    """Шукає РЕМ у /pw_otgs. name може бути «Коростенський» або «Коростенський РЕМ»."""
    otgs = fetch_collection(client, "/pw_otgs")
    needle = name.casefold().replace("рем", "").strip()
    candidates = []
    for o in otgs:
        oname = (o.get("name") or "").strip()
        oname_l = oname.casefold()
        if needle in oname_l or oname_l.replace("рем", "").strip() == needle:
            candidates.append(o)
    if not candidates:
        raise SystemExit(f"РЕМ «{name}» не знайдено в /pw_otgs")
    rem_like = [o for o in candidates if "рем" in (o.get("name") or "").casefold()]
    chosen = (rem_like or candidates)[0]
    oid = int(chosen["id"])
    oname = (chosen.get("name") or name).strip()
    log_to_buffer(f"РЕМ: «{oname}» → otg.id={oid}")
    return oid, oname


def collect_for_scope(
    client: httpx.Client,
    label: str,
    filter_params: Dict[str, Any],
) -> Dict[str, Any]:
    all_items: List[dict] = []
    per_ep: Dict[str, int] = {}

    for path in ENDPOINTS:
        items = fetch_collection(client, path, filter_params)
        per_ep[path] = len(items)
        all_items.extend(items)
        log_to_buffer(f"  {path}: {len(items)} записів")

    max_event, max_plan, total = max_dates_in_items(all_items)
    farthest = overall_max(max_event, max_plan)

    return {
        "label": label,
        "total": total,
        "per_ep": per_ep,
        "max_event": max_event,
        "max_plan": max_plan,
        "farthest": farthest,
    }


def fmt_dt(dt: Optional[datetime]) -> str:
    if dt is None:
        return "—"
    try:
        local = dt.astimezone(KYIV)
    except Exception:
        local = dt
    return local.strftime("%d.%m.%Y %H:%M")


def format_report(scopes: List[Dict[str, Any]], as_of: datetime) -> str:
    time_str = as_of.strftime("%H:%M %d.%m.%Y")
    lines = [
        "Найдальша дата робіт ЖОЕ",
        f"Час звірки: {time_str}",
        "",
    ]
    for s in scopes:
        lines.append(f"▸ {s['label']}")
        lines.append(f"  Записів (аварії+плани): {s['total']}")
        for path, n in (s.get("per_ep") or {}).items():
            short = path.rstrip("/").split("/")[-1]
            lines.append(f"    · {short}: {n}")
        lines.append(f"  max dateEvent:  {fmt_dt(s['max_event'])}")
        lines.append(f"  max datePlanIn: {fmt_dt(s['max_plan'])}")
        lines.append(f"  → НАЙДАЛЬША:    {fmt_dt(s['farthest'])}")
        lines.append("")
    return "\n".join(lines).rstrip()


def main() -> int:
    as_of = datetime.now(KYIV)
    log_to_buffer(f"=== ztoe_max_date start {as_of.isoformat()} ===")

    if not API_BASE:
        log_to_buffer("❌ Немає ZTOE_API_BASE")
        send_log_to_channel()
        return 1
    if not CITY_NAME:
        log_to_buffer("❌ Немає CITY_NAME")
        send_log_to_channel()
        return 1
    if not OTG_NAME:
        log_to_buffer("❌ Немає OTG_NAME")
        send_log_to_channel()
        return 1

    headers = {
        "Accept": "application/ld+json",
        "User-Agent": "ztoe-max-date/1.1",
    }

    results: List[Dict[str, Any]] = []
    try:
        with httpx.Client(timeout=120, headers=headers) as client:
            city_id, city_label = resolve_city_id(client, CITY_NAME)
            otg_id, otg_label = resolve_otg_id(client, OTG_NAME)

            scopes_cfg = [
                (f"м. {city_label} (city.id={city_id})", {"city.id": city_id}),
                (f"{otg_label} (otg.id={otg_id})", {"otg.id": otg_id}),
            ]

            for label, params in scopes_cfg:
                log_to_buffer(f"--- {label} ---")
                res = collect_for_scope(client, label, params)
                results.append(res)
                log_to_buffer(f"  → farthest = {fmt_dt(res['farthest'])}")
    except SystemExit as e:
        log_to_buffer(f"❌ {e}")
        send_log_to_channel()
        return 1
    except Exception as e:
        log_to_buffer(f"❌ fetch failed: {e}")
        send_log_to_channel()
        return 1

    msg = format_report(results, as_of)
    for line in msg.split("\n"):
        log_to_buffer(line)

    send_log_to_channel(title=f"📋 ЛОГ · НАЙДАЛЬША ДАТА · {CITY_NAME.upper()}")
    log_to_buffer("=== done ===")
    return 0


if __name__ == "__main__":
    sys.exit(main())
