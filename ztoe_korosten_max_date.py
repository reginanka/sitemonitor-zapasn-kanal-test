#!/usr/bin/env python3
"""
Планові роботи ЖОЕ → лог-канал (sendRichMessage).

Дві межі з env:
  CITY_NAME  — місто (city.id шукається в /pw_cities)
  OTG_NAME   — РЕМ (otg.id шукається в /pw_otgs)

Джерело: /pw_accident_planeds.

Тіло повідомлення: найдальший майбутній день + період (dateEvent–datePlanIn, Київ).
Далі перелік: усі дні, періоди і населені пункти — нативною таблицею sendRichMessage.

Env:
  ZTOE_API_BASE
  CITY_NAME
  OTG_NAME
  ZTOE_BOT_TOKEN або TELEGRAM_BOT_TOKEN
  TELEGRAM_LOG_CHANNEL_ID
  TELEGRAM_LOG_THREAD_ID  (необовʼязково; якщо не задано — без теми)
"""

from __future__ import annotations

import html
import os
import sys
from collections import defaultdict
from datetime import datetime
from typing import Any, Dict, List, Optional, Tuple

import httpx

try:
    from zoneinfo import ZoneInfo
    KYIV = ZoneInfo("Europe/Kyiv")
except Exception:
    import pytz
    KYIV = pytz.timezone("Europe/Kyiv")


_log_lines: list[str] = []


def log_to_buffer(msg: str) -> None:
    print(msg)
    _log_lines.append(msg)


API_BASE = (os.getenv("ZTOE_API_BASE") or "").rstrip("/")
CITY_NAME = (os.getenv("CITY_NAME") or "").strip()
OTG_NAME = (os.getenv("OTG_NAME") or "").strip()


def parse_dt(value: Any) -> Optional[datetime]:
    if not value or not isinstance(value, str):
        return None
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00"))
    except (TypeError, ValueError):
        return None


def to_kyiv(dt: datetime) -> datetime:
    try:
        return dt.astimezone(KYIV)
    except Exception:
        return dt


def fetch_collection(client: httpx.Client, path: str, params: Optional[Dict[str, Any]] = None) -> List[dict]:
    params = dict(params or {})
    try:
        r = client.get(f"{API_BASE}{path}", params={**params, "pagination": "false"})
        r.raise_for_status()
        data = r.json()
        if isinstance(data, list):
            return data
        batch = data.get("hydra:member") or []
        if batch or data.get("hydra:totalItems") == 0:
            return batch
    except Exception as e:
        log_to_buffer(f"⚠️ {path} pagination=false failed: {e} — сторінки")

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
    cities = fetch_collection(client, "/pw_cities")
    name_l = name.casefold()
    exact = [c for c in cities if (c.get("name") or "").casefold() == name_l]
    if not exact:
        exact = [c for c in cities if name_l in (c.get("name") or "").casefold()]
    if not exact:
        raise SystemExit(f"Місто «{name}» не знайдено в /pw_cities")
    exact.sort(key=lambda c: (0 if (c.get("name") or "").casefold() == name_l else 1, len(c.get("name") or "")))
    c = exact[0]
    cid = int(c["id"])
    cname = (c.get("name") or name).strip()
    log_to_buffer(f"Місто: «{cname}» → city.id={cid}")
    return cid, cname


def resolve_otg_id(client: httpx.Client, name: str) -> Tuple[int, str]:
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


# (day_key YYYY-MM-DD local, start local, end local) -> set of settlement names
PeriodKey = Tuple[str, str, str]


def group_periods(items: List[dict]) -> Dict[PeriodKey, set]:
    grouped: Dict[PeriodKey, set] = defaultdict(set)
    for a in items:
        de = parse_dt(a.get("dateEvent") or a.get("date_event"))
        dp = parse_dt(a.get("datePlanIn") or a.get("date_plan_in"))
        if not de and not dp:
            continue
        start = to_kyiv(de or dp)
        end = to_kyiv(dp or de)
        day = start.strftime("%Y-%m-%d")
        city = ((a.get("city") or {}).get("name") or "?").strip()
        grouped[(day, start.strftime("%H:%M"), end.strftime("%H:%M"))].add(city)
    return grouped


def farthest_label(grouped: Dict[PeriodKey, set]) -> Optional[str]:
    if not grouped:
        return None
    key = max(grouped.keys())  # YYYY-MM-DD + times sort correctly
    day, start, end = key
    d = datetime.strptime(day, "%Y-%m-%d")
    return f"{d.strftime('%d.%m.%Y')} · {start}–{end}"


def esc(s: str) -> str:
    return html.escape(s, quote=True)


def table_html(title: str, grouped: Dict[PeriodKey, set], show_settlements: bool) -> str:
    parts = [f"<h2>{esc(title)}</h2>"]
    if not grouped:
        parts.append("<p>Планових робіт немає.</p>")
        return "".join(parts)

    if show_settlements:
        parts.append(
            "<table><thead><tr>"
            "<th>День</th><th>Період</th><th>Н.п.</th><th>Населені пункти</th>"
            "</tr></thead><tbody>"
        )
    else:
        parts.append(
            "<table><thead><tr>"
            "<th>День</th><th>Період</th>"
            "</tr></thead><tbody>"
        )

    for (day, start, end) in sorted(grouped.keys()):
        d = datetime.strptime(day, "%Y-%m-%d").strftime("%d.%m.%Y")
        period = f"{start}–{end}"
        if show_settlements:
            names = sorted(grouped[(day, start, end)], key=lambda x: x.casefold())
            parts.append(
                "<tr>"
                f"<td>{esc(d)}</td>"
                f"<td>{esc(period)}</td>"
                f"<td>{len(names)}</td>"
                f"<td>{esc(', '.join(names))}</td>"
                "</tr>"
            )
        else:
            parts.append(
                "<tr>"
                f"<td>{esc(d)}</td>"
                f"<td>{esc(period)}</td>"
                "</tr>"
            )
    parts.append("</tbody></table>")
    return "".join(parts)


def build_rich_html(
    city_label: str,
    city_grouped: Dict[PeriodKey, set],
    otg_label: str,
    otg_grouped: Dict[PeriodKey, set],
    as_of: datetime,
) -> str:
    far_city = farthest_label(city_grouped)
    far_otg = farthest_label(otg_grouped)
    # найдальший з двох меж
    candidates = []
    if city_grouped:
        candidates.append((max(city_grouped.keys()), f"м. {city_label}", far_city))
    if otg_grouped:
        candidates.append((max(otg_grouped.keys()), otg_label, far_otg))

    if candidates:
        _, scope, label = max(candidates, key=lambda x: x[0])
        head = f"{label}"
        sub = f"Найдальший період · {scope}"
    else:
        head = "Планових робіт немає"
        sub = ""

    checked = as_of.strftime("%H:%M %d.%m.%Y")
    html_parts = [
        f"<h1>{esc(head)}</h1>",
        f"<p><b>{esc(sub)}</b></p>" if sub else "",
        f"<p>Звірка: {esc(checked)} · лише планові (/pw_accident_planeds)</p>",
        table_html(f"м. {city_label}", city_grouped, show_settlements=False),
        table_html(otg_label, otg_grouped, show_settlements=True),
    ]
    return "".join(html_parts)


def send_rich(token: str, chat_id: str, rich_html: str, thread_id: Optional[int]) -> None:
    url = f"https://api.telegram.org/bot{token}/sendRichMessage"
    payload: Dict[str, Any] = {
        "chat_id": chat_id,
        "rich_message": {"html": rich_html},
        "disable_notification": False,
    }
    if thread_id is not None:
        payload["message_thread_id"] = thread_id

    r = httpx.post(url, json=payload, timeout=30)
    if r.status_code == 200 and (r.json() or {}).get("ok"):
        log_to_buffer(f"✓ sendRichMessage → {chat_id}" + (f" thread {thread_id}" if thread_id else ""))
        return

    body = (r.text or "")[:400]
    log_to_buffer(f"❌ sendRichMessage HTTP {r.status_code}: {body}")

    # тема не існує / не форум — повтор без thread
    if thread_id is not None and r.status_code == 400:
        payload.pop("message_thread_id", None)
        r2 = httpx.post(url, json=payload, timeout=30)
        if r2.status_code == 200 and (r2.json() or {}).get("ok"):
            log_to_buffer(f"✓ sendRichMessage без теми → {chat_id}")
            return
        log_to_buffer(f"❌ retry HTTP {r2.status_code}: {(r2.text or '')[:400]}")

    # fallback: звичайне повідомлення, якщо клієнт/бот ще без Rich
    plain = "\n".join(_log_lines)[-3500:]
    fb = httpx.post(
        f"https://api.telegram.org/bot{token}/sendMessage",
        json={
            "chat_id": chat_id,
            "text": plain[:4000],
            **({"message_thread_id": thread_id} if thread_id is not None else {}),
        },
        timeout=20,
    )
    if fb.status_code != 200 and thread_id is not None:
        fb = httpx.post(
            f"https://api.telegram.org/bot{token}/sendMessage",
            json={"chat_id": chat_id, "text": plain[:4000]},
            timeout=20,
        )
    if fb.status_code == 200:
        log_to_buffer("✓ fallback sendMessage")
    else:
        log_to_buffer(f"❌ fallback HTTP {fb.status_code}: {(fb.text or '')[:300]}")
        raise SystemExit(1)


def main() -> int:
    as_of = datetime.now(KYIV)
    log_to_buffer(f"=== planned periods start {as_of.isoformat()} ===")

    if not API_BASE:
        log_to_buffer("❌ Немає ZTOE_API_BASE")
        return 1
    if not CITY_NAME or not OTG_NAME:
        log_to_buffer("❌ Потрібні CITY_NAME і OTG_NAME")
        return 1

    token = os.getenv("ZTOE_BOT_TOKEN") or os.getenv("TELEGRAM_BOT_TOKEN") or ""
    chat_id = os.getenv("TELEGRAM_LOG_CHANNEL_ID") or ""
    thread_raw = (os.getenv("TELEGRAM_LOG_THREAD_ID") or "").strip()
    thread_id: Optional[int] = int(thread_raw) if thread_raw.isdigit() else None

    headers = {"Accept": "application/ld+json", "User-Agent": "ztoe-planned-periods/1.2"}

    try:
        with httpx.Client(timeout=120, headers=headers) as client:
            city_id, city_label = resolve_city_id(client, CITY_NAME)
            otg_id, otg_label = resolve_otg_id(client, OTG_NAME)

            city_items = fetch_collection(client, "/pw_accident_planeds", {"city.id": city_id})
            otg_items = fetch_collection(client, "/pw_accident_planeds", {"otg.id": otg_id})
            log_to_buffer(f"Планових: місто {len(city_items)}, РЕМ {len(otg_items)}")

            city_g = group_periods(city_items)
            otg_g = group_periods(otg_items)
            log_to_buffer(f"Періодів: місто {len(city_g)}, РЕМ {len(otg_g)}")
            log_to_buffer(f"Найдальший місто: {farthest_label(city_g) or '—'}")
            log_to_buffer(f"Найдальший РЕМ: {farthest_label(otg_g) or '—'}")

            # текстовий перелік у лог Actions
            for label, grouped in ((f"м. {city_label}", city_g), (otg_label, otg_g)):
                log_to_buffer(f"--- {label} ---")
                if not grouped:
                    log_to_buffer("  немає")
                    continue
                for key in sorted(grouped):
                    day, start, end = key
                    d = datetime.strptime(day, "%Y-%m-%d").strftime("%d.%m.%Y")
                    names = sorted(grouped[key], key=lambda x: x.casefold())
                    log_to_buffer(f"  {d} {start}–{end} · {len(names)}: {', '.join(names)}")

            rich = build_rich_html(city_label, city_g, otg_label, otg_g, as_of)
    except SystemExit as e:
        log_to_buffer(f"❌ {e}")
        return 1
    except Exception as e:
        log_to_buffer(f"❌ fetch failed: {e}")
        return 1

    if not token or not chat_id:
        log_to_buffer("⚠️ Немає токена або TELEGRAM_LOG_CHANNEL_ID — у канал не піде")
        return 1

    try:
        send_rich(token, chat_id, rich, thread_id)
    except SystemExit:
        return 1
    except Exception as e:
        log_to_buffer(f"❌ send failed: {e}")
        return 1

    log_to_buffer("=== done ===")
    return 0


if __name__ == "__main__":
    sys.exit(main())
