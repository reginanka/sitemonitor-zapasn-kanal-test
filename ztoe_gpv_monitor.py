#!/usr/bin/env python3
"""
ГПВ ЖОЕ проти графіка черги підписника.

Окремо від ztoe_outages_monitor.py (той файл не імпортується і не змінюється):
там switchSubReason=2 свідомо викидається, бо вікно ГПВ часто збігається
з чергою, і людям із графіком його вже шле monitor.py.

Тут:
  1. Тягнемо /pw_accidents по city.id (fallback otg.id, якщо міста немає).
  2. Лишаємо лише ГПВ: switchSubReason=2, або «ГПВ» у koment і це не ГАВ/СГАВ.
  3. Місто + вулиця + будинок, як у моніторі аварій (033 ≡ 33, 33а ≡ 33А).
     Порожній buildingNames на конкретний будинок не розмазуємо.
  4. Далі покриття вікна ГПВ = слоти черги на цей день ∪ аварії ∪ ремонти
     ∪ інші оперативні на ту саму адресу (той самий /pw_accidents).
     Вікно цілком усередині — тиша. Стирчить за межі — сповіщення
     «раптові / стрибки» і зведений графік (погодинні + аварійні +
     ремонтні + ГПВ). Повне накладання на ремонт/аварію саме по собі
     не є розбіжністю.
     - no_gpv / «не вимикають, крім аварійних»: покриття лише аварії/ремонти;
       якщо ГПВ стирчить — «з’явилось».
     - черга ще порожня (довідник не проставив) → пропуск, це не no_gpv.
  5. Графік у queue_schedules є лише на дати з документа (сьогодні і, якщо
     є, завтра). Інший день, немає документа або date не той → пропуск,
     не тривога.
  6. Час з API (+00:00 / Z) — київський годинник, без зсуву +2.
     Секунди відрізаються: 13:00:29 і 13:00 — одне й те саме.
     Вікно сьогодні, чий кінець уже настав, — задня правка: не шлемо
     (як протухлий старт у моніторі аварій). Те, що ще триває або попереду — шлемо.
  7. Дедуп — колекція user_gpv_notified, не user_outage_notified.
     Ключ пишеться лише після успішної відправки.

Env:
  ZTOE_API_BASE / API_BASE, MONGO_URI, MONGO_DB, ZTOE_BOT_TOKEN,
  TELEGRAM_LOG_CHANNEL_ID,
  GPV_LOG_THREAD_ID (тихий підсумок, default 155 — гілка черг),
  GPV_LOG_THREAD_ALERT_ID (є розсилка, default 17725),
  GPV_HORIZON_DAYS (default 1 = сьогодні й завтра; <0 без обмеження),
  GPV_NOTIFIED_TTL_DAYS (default 7),
  GPV_DRY_RUN=1 — нічого не слати й не писати дедуп.
"""

from __future__ import annotations

import argparse
import asyncio
import html
import logging
import os
import re
import sys
from datetime import datetime, timedelta, timezone
from typing import Dict, List, Optional, Sequence, Set, Tuple

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
log = logging.getLogger("ztoe_gpv_monitor")

Window = Tuple[str, str, str]  # ymd, HH:MM, HH:MM
Slot = Tuple[str, str]

SUBREASON_GPV = 2
SUBREASON_GAV = 1
SUBREASON_SGAV = 3

NO_GPV_MARKERS = (
    "не вимикається",
    "не вимикають",
    "не відключається",
    "не відключають",
    "без відключень",
)

GPV_HORIZON_DAYS = int(os.getenv("GPV_HORIZON_DAYS", "1"))
GPV_NOTIFIED_TTL_DAYS = max(1, int(os.getenv("GPV_NOTIFIED_TTL_DAYS", "7")))
GPV_COLLECTION = os.getenv("GPV_NOTIFIED_COLLECTION", "user_gpv_notified")
GPV_WINDOWS_COLLECTION = os.getenv("GPV_WINDOWS_COLLECTION", "gpv_windows")
GPV_LOG_THREAD_ID = int(os.getenv("GPV_LOG_THREAD_ID", "155"))
GPV_LOG_THREAD_ALERT_ID = int(os.getenv("GPV_LOG_THREAD_ALERT_ID", "17725"))
TG_TEXT_LIMIT = 4096
# Rich Messages (sendRichMessage): до 32768 символів. Таблиці звичайний sendMessage не вміє.
RICH_MSG_LIMIT = 32768


def _api_base() -> str:
    return (os.getenv("ZTOE_API_BASE") or os.getenv("API_BASE") or "").rstrip("/")


def _kyiv_zone():
    try:
        from zoneinfo import ZoneInfo
        return ZoneInfo("Europe/Kyiv")
    except Exception:
        return timezone(timedelta(hours=2))


def kyiv_today() -> datetime:
    return datetime.now(_kyiv_zone()).replace(tzinfo=None)


# ----- час: цифри API це київська стіна, секунди не рахуємо -----

def wall_naive(iso: str) -> Optional[datetime]:
    """13:00:29+00:00 → 13:00, не 15:00. Офсет відкидаємо, не конвертуємо."""
    raw = (iso or "").strip()
    if not raw:
        return None
    raw = raw.replace("Z", "")
    raw = re.sub(r"[+-]\d{2}:?\d{2}$", "", raw).strip()
    raw = raw.replace(" ", "T")
    try:
        dt = datetime.fromisoformat(raw)
    except ValueError:
        return None
    return dt.replace(tzinfo=None, second=0, microsecond=0)


def windows_from_interval(date_event: str, date_plan: str) -> List[Window]:
    """Ріже [start, end) по календарних днях. Кінець рівно опівночі — це 24:00 попереднього дня."""
    start = wall_naive(date_event)
    end = wall_naive(date_plan)
    if start is None or end is None or end <= start:
        return []
    out: List[Window] = []
    cur = start
    for _ in range(4):
        next_midnight = datetime.combine(cur.date() + timedelta(days=1), datetime.min.time())
        piece_end = min(end, next_midnight)
        if piece_end > cur:
            ymd = cur.strftime("%Y-%m-%d")
            a = cur.strftime("%H:%M")
            b = "24:00" if piece_end >= next_midnight else piece_end.strftime("%H:%M")
            if a != b:
                out.append((ymd, a, b))
        if piece_end >= end:
            break
        cur = piece_end
    return out


def _parse_hhmm(t: str) -> Optional[int]:
    m = re.match(r"^(\d{1,2}):(\d{2})", (t or "").strip())
    if not m:
        return None
    h, mi = int(m.group(1)), int(m.group(2))
    if mi > 59 or h > 24 or (h == 24 and mi != 0):
        return None
    if h == 24:
        return 24 * 60
    return h * 60 + mi


def _minutes_to_hhmm(m: int) -> str:
    if m >= 24 * 60:
        return "24:00"
    return f"{m // 60:02d}:{m % 60:02d}"


def _as_minutes(fr: str, to: str) -> Optional[Tuple[int, int]]:
    a, b = _parse_hhmm(fr), _parse_hhmm(to)
    if a is None or b is None:
        return None
    if b <= a:
        b += 24 * 60
    return a, b


def merge_slots(slots: Sequence[Slot]) -> List[Slot]:
    parsed: List[Tuple[int, int]] = []
    for fr, to in slots:
        pair = _as_minutes(fr, to)
        if pair:
            parsed.append(pair)
    if not parsed:
        return []
    parsed.sort()
    merged = [list(parsed[0])]
    for a, b in parsed[1:]:
        if a <= merged[-1][1]:
            merged[-1][1] = max(merged[-1][1], b)
        else:
            merged.append([a, b])
    return [(_minutes_to_hhmm(a), _minutes_to_hhmm(b)) for a, b in merged]


def subtract_slots(windows: Sequence[Slot], covers: Sequence[Slot]) -> List[Slot]:
    """Що від вікон лишилось після зняття слотів. Порожньо → вікно повністю всередині."""
    cover_m = []
    for fr, to in merge_slots(covers):
        pair = _as_minutes(fr, to)
        if pair:
            cover_m.append(pair)
    result: List[Tuple[int, int]] = []
    for fr, to in windows:
        pair = _as_minutes(fr, to)
        if not pair:
            continue
        pieces = [pair]
        for ca, cb in cover_m:
            nxt = []
            for pa, pb in pieces:
                if cb <= pa or ca >= pb:
                    nxt.append((pa, pb))
                    continue
                if pa < ca:
                    nxt.append((pa, ca))
                if pb > cb:
                    nxt.append((cb, pb))
            pieces = nxt
        result.extend(pieces)
    return [(_minutes_to_hhmm(a), _minutes_to_hhmm(b)) for a, b in result if b > a]


def window_inside(fr: str, to: str, slots: Sequence[Slot]) -> bool:
    if not slots:
        return False
    return not subtract_slots([(fr, to)], slots)


def normalize_ymd(raw: str) -> str:
    raw = (raw or "").strip()
    if not raw:
        return ""
    head = raw[:10]
    for fmt, chunk in (("%Y-%m-%d", head), ("%d.%m.%Y", head), ("%d.%m.%y", head)):
        try:
            return datetime.strptime(chunk, fmt).strftime("%Y-%m-%d")
        except ValueError:
            continue
    return ""


def within_horizon(ymd: str, today: Optional[datetime] = None) -> bool:
    """Минулі дні — ні. Далі ніж GPV_HORIZON_DAYS від сьогодні — ні. <0 = без краю."""
    try:
        day = datetime.strptime(ymd[:10], "%Y-%m-%d").date()
    except ValueError:
        return False
    base = (today or kyiv_today()).date()
    if day < base:
        return False
    if GPV_HORIZON_DAYS < 0:
        return True
    return day <= base + timedelta(days=GPV_HORIZON_DAYS)


def _fmt_ddmmyyyy(ymd: str) -> str:
    try:
        return datetime.strptime(ymd[:10], "%Y-%m-%d").strftime("%d.%m.%Y")
    except ValueError:
        return ymd


def _fmt_ranges(slots: Sequence[Slot]) -> str:
    merged = merge_slots(slots)
    if not merged:
        return ""
    return ", ".join(f"{a}-{b}" for a, b in merged)


# ----- вулиця / будинок (копія логіки монітора аварій, без імпорту) -----

def _norm_street(name: str) -> str:
    s = (name or "").strip().lower()
    for pfx in (
        "вул.", "вул ", "вулиця ", "пров.", "провулок ",
        "проспект ", "пр.", "бульвар ", "б-р ", "пл.", "площа ",
        "м.", "м ",
    ):
        if s.startswith(pfx):
            s = s[len(pfx):].strip()
    s = s.replace("'", "").replace("’", "").replace("`", "")
    return " ".join(s.split())


def matches_street(outage: dict, street_id, street_name: str) -> bool:
    o_street = outage.get("street") or {}
    o_street_id = o_street.get("id")
    if street_id and o_street_id is not None and str(o_street_id) == str(street_id):
        return True
    a = _norm_street(street_name)
    b = _norm_street(o_street.get("name") or "")
    if not a or not b:
        return False
    return a == b or a in b or b in a


def _parse_house(h: str) -> Tuple[str, str]:
    h = (h or "").strip().lower().replace(" ", "").replace("-", "")
    m = re.match(r"^0*(\d+)([а-яa-z]*)$", h, re.IGNORECASE)
    if m:
        return m.group(1), m.group(2)
    return h, ""


def matches_building(outage: dict, house: str) -> bool:
    """
    033 ≡ 33, 33-А ≡ 33а. 33 не збігається з 330.
    Без літери в адресі підходить і 33а (як у моніторі аварій).
    Порожній список будинків у ЖОЕ на конкретний дім не чіпаємо:
    інакше одне вікно вулиці розійдеться по всіх домах.
    """
    house = (house or "").strip()
    buildings = (outage.get("buildingNames") or "").strip()
    if not house:
        return True
    if not buildings:
        return False
    tokens = {
        p.strip().lower()
        for p in buildings.replace(";", ",").split(",")
        if p.strip()
    }
    user_num, user_suf = _parse_house(house)
    if not user_num:
        return False
    for t in tokens:
        tok_num, tok_suf = _parse_house(t)
        if tok_num != user_num:
            continue
        if not user_suf or user_suf == tok_suf:
            return True
    return False


def _is_no_gpv_text(text: str) -> bool:
    t = (text or "").strip().lower()
    if not t or re.match(r"^[\d.|]+$", t):
        return False
    return any(m in t for m in NO_GPV_MARKERS)


def is_no_gpv_addr(addr: dict) -> bool:
    if addr.get("no_gpv") is True:
        return True
    return _is_no_gpv_text(str(addr.get("queue") or "")) or _is_no_gpv_text(
        str(addr.get("subqueue") or "")
    )


def queue_label(addr: dict) -> str:
    """'3'+'1' → '3.1'. Текст «не вимикають…» і порожня черга → ''."""
    if is_no_gpv_addr(addr):
        return ""
    q = str(addr.get("queue") or "").strip()
    sq = str(addr.get("subqueue") or "").strip()
    if not q:
        return ""
    if "." in q or "|" in q:
        label = q.replace("|", ".")
        return label if re.fullmatch(r"\d+(\.\d+)?", label) else ""
    if not re.fullmatch(r"\d+", q):
        return ""
    if sq and re.fullmatch(r"\d+", sq):
        return f"{q}.{sq}"
    return q


def _switch_sub_reason(outage: dict) -> int:
    try:
        return int(outage.get("switchSubReason") or 0)
    except (TypeError, ValueError):
        return 0


def is_gpv_record(outage: dict) -> bool:
    sub = _switch_sub_reason(outage)
    if sub == SUBREASON_GPV:
        return True
    if sub in (SUBREASON_GAV, SUBREASON_SGAV):
        return False
    return "ГПВ" in (outage.get("koment") or "").upper()


def classify_cover(outage: dict) -> Optional[str]:
    """Аварія / ремонт / інше, якими ГПВ можна пояснити. Сам ГПВ — None.

    Як у bot_notify._classify_outage: sub 1 і 3 — аварійні, typeOff 0/3 — ремонт,
    typeOff 1 — аварія, typeOff 2 — інші оперативні.
    """
    if is_gpv_record(outage):
        return None
    sub = _switch_sub_reason(outage)
    if sub in (SUBREASON_GAV, SUBREASON_SGAV):
        return "emergency"
    if sub > 0:
        return "other"
    try:
        t = int(outage.get("typeOff"))
    except (TypeError, ValueError):
        t = -1
    if t == 1:
        return "emergency"
    if t in (0, 3):
        return "repair"
    if t == 2:
        return "other"
    koment = (outage.get("koment") or "").upper()
    if "АВАР" in koment:
        return "emergency"
    if "РЕМОНТ" in koment:
        return "repair"
    return None


def collect_cover_slots(
    outages: Sequence[dict], addr: dict, ymd: str,
) -> Tuple[List[Slot], List[Slot], List[Slot]]:
    """Аварійні, ремонтні й інші вікна цієї адреси на день (не ГПВ)."""
    street_id = addr.get("street_id") or addr.get("streetId")
    street_name = (addr.get("street_name") or addr.get("street") or "").strip()
    house = str(addr.get("house") or addr.get("building") or "")
    buckets: Dict[str, List[Slot]] = {"emergency": [], "repair": [], "other": []}
    for outage in outages:
        kind = classify_cover(outage)
        if not kind:
            continue
        if not matches_street(outage, street_id, street_name):
            continue
        if not matches_building(outage, house):
            continue
        for w in gpv_windows(outage):
            if w[0] == ymd:
                buckets[kind].append((w[1], w[2]))
    return (
        merge_slots(buckets["emergency"]),
        merge_slots(buckets["repair"]),
        merge_slots(buckets["other"]),
    )


def buildings_label(outages: Sequence[dict], addr: dict, windows: Sequence[Window]) -> str:
    """Номери будинків із записів ГПВ, які потрапили в сповіщення."""
    want = set(windows)
    street_id = addr.get("street_id") or addr.get("streetId")
    street_name = (addr.get("street_name") or addr.get("street") or "").strip()
    house = str(addr.get("house") or addr.get("building") or "")
    seen: Set[str] = set()
    names: List[str] = []
    for outage in outages:
        if not is_gpv_record(outage):
            continue
        if not matches_street(outage, street_id, street_name):
            continue
        if not matches_building(outage, house):
            continue
        if not any(w in want for w in gpv_windows(outage)):
            continue
        raw = (outage.get("buildingNames") or "").replace(";", ",")
        for token in raw.split(","):
            token = token.strip()
            if not token:
                continue
            key = token.lower().replace(" ", "")
            if key in seen:
                continue
            seen.add(key)
            names.append(token)
    if names:
        return ", ".join(names)
    return house.strip()


def get_user_addresses(user: dict) -> list:
    if user.get("addresses"):
        return user["addresses"]
    if user.get("address"):
        return [user["address"]]
    return []


def user_wants_hourly(user: dict) -> bool:
    if not user or user.get("notify", True) is False:
        return False
    prefs = user.get("notify_prefs")
    if isinstance(prefs, dict) and "hourly" in prefs:
        return bool(prefs.get("hourly"))
    return True


def is_quiet_now(user: dict) -> bool:
    if not user or not user.get("quiet_mode"):
        return False
    def clamp_h(v, default):
        try:
            return int(v) % 24
        except (TypeError, ValueError):
            return default
    def clamp_m(v, default):
        try:
            m = int(v)
        except (TypeError, ValueError):
            return default
        return 0 if m < 0 else 59 if m > 59 else m
    start = clamp_h(user.get("quiet_from", 23), 23) * 60 + clamp_m(user.get("quiet_from_min", 0), 0)
    end = clamp_h(user.get("quiet_to", 7), 7) * 60 + clamp_m(user.get("quiet_to_min", 0), 0)
    now = datetime.now(_kyiv_zone())
    cur = now.hour * 60 + now.minute
    if start == end:
        return True
    if start < end:
        return start <= cur < end
    return cur >= start or cur < end


def h(value) -> str:
    return html.escape("" if value is None else str(value), quote=False)


def addr_line(addr: dict) -> str:
    city = (addr.get("city_name") or addr.get("city") or "").strip()
    street = (addr.get("street_name") or addr.get("street") or "").strip()
    house = str(addr.get("house") or addr.get("building") or "").strip()
    parts = [p for p in (city, street, house) if p]
    return ", ".join(parts) if parts else "адреса"


# ----- графік черги -----

def _queue_ids(label: str) -> List[str]:
    s = (label or "").replace("|", ".").strip()
    if not s:
        return []
    parts = s.split(".")
    ch, pid = parts[0], (parts[1] if len(parts) > 1 else "")
    ids = []
    for item in (
        f"{ch}|{pid}" if pid else ch,
        f"{ch}.{pid}" if pid else ch,
        label,
        ch,
    ):
        if item and item not in ids:
            ids.append(item)
    return ids


def load_queue_doc(db, label: str) -> Optional[dict]:
    if db is None or not label:
        return None
    col = db["queue_schedules"]
    for _id in _queue_ids(label):
        doc = col.find_one({"_id": _id})
        if doc:
            return doc
    parts = label.replace("|", ".").split(".")
    ch, pid = parts[0], (parts[1] if len(parts) > 1 else "")
    if pid:
        doc = col.find_one({"queue": ch, "subqueue": pid})
        if doc:
            return doc
    return None


def _doc_slots(doc: dict, day: int) -> List[Slot]:
    extra = doc.get("extra") if isinstance(doc.get("extra"), dict) else {}
    if day == 1:
        raw = (
            doc.get("slots_tomorrow")
            or extra.get("slots_tomorrow")
            or doc.get("events_tomorrow")
            or []
        )
    else:
        raw = doc.get("slots") or doc.get("events") or extra.get("slots") or []
    out: List[Slot] = []
    for s in raw or []:
        if not isinstance(s, dict):
            continue
        fr = (s.get("from") or s.get("start") or "").strip()[:5]
        to = (s.get("to") or s.get("end") or "").strip()[:5]
        if fr and to:
            out.append((fr, to))
    return merge_slots(out)


def explicit_schedule_days(doc: dict) -> List[str]:
    extra = doc.get("extra") if isinstance(doc.get("extra"), dict) else {}
    raw = doc.get("dates_in_source")
    if not raw:
        raw = extra.get("dates_in_source") or []
    days = sorted({normalize_ymd(str(d)) for d in raw if normalize_ymd(str(d))})
    return days


def schedule_day_slots(doc: Optional[dict], ymd: str) -> Tuple[int, List[Slot]]:
    """
    0/1 і слоти, якщо цей ymd реально є в графіку.
    -1 → дня в документі немає (не тривожити).

    Поле date і перша дата з dates_in_source — день слотів `slots`
    (monitor.py кладе туди dates[0]). Друга дата списку — `slots_tomorrow`,
    навіть якщо слоти порожні: день опублікований без відключень.
    Дати, яких у списку немає, не звіряємо. Без dates_in_source віримо
    лише полю date; порожній slots_tomorrow сам по собі завтра не доводить.
    """
    if not doc or not ymd:
        return -1, []
    explicit = set(explicit_schedule_days(doc))
    anchor = normalize_ymd(str(doc.get("date") or ""))
    ordered = sorted(explicit)
    # monitor.py: date = dates[0] (slots), slots_tomorrow = dates[1], дати вже відсортовані.
    day0 = anchor or (ordered[0] if ordered else "")
    day1 = ordered[1] if len(ordered) >= 2 and ordered[1] != day0 else ""
    if day0 and ymd == day0:
        return 0, _doc_slots(doc, 0)
    if day1 and ymd == day1:
        return 1, _doc_slots(doc, 1)
    return -1, []


# ----- рішення по адресі -----

def gpv_windows(outage: dict) -> List[Window]:
    return windows_from_interval(
        str(outage.get("dateEvent") or ""),
        str(outage.get("datePlanIn") or ""),
    )


def collect_addr_windows(outages: Sequence[dict], addr: dict) -> List[Window]:
    street_id = addr.get("street_id") or addr.get("streetId")
    street_name = (addr.get("street_name") or addr.get("street") or "").strip()
    house = str(addr.get("house") or addr.get("building") or "")
    seen: Set[Window] = set()
    ordered: List[Window] = []
    for outage in outages:
        if not is_gpv_record(outage):
            continue
        if not matches_street(outage, street_id, street_name):
            continue
        if not matches_building(outage, house):
            continue
        for w in gpv_windows(outage):
            if w not in seen:
                seen.add(w)
                ordered.append(w)
    ordered.sort()
    return ordered


def dedup_key(kind: str, addr: dict, window: Window) -> str:
    city = addr.get("city_id") or addr.get("cityId") or (addr.get("city_name") or "")
    street = _norm_street(addr.get("street_name") or addr.get("street") or "")
    num, suf = _parse_house(str(addr.get("house") or addr.get("building") or ""))
    house = f"{num}{suf}"
    ymd, fr, to = window
    q = queue_label(addr) or ("nogpv" if is_no_gpv_addr(addr) else "")
    return f"{kind}|{city}|{street}|{house}|{q}|{ymd}|{fr}-{to}"


class Decision:
    __slots__ = (
        "kind", "addr", "ymd", "windows", "slots", "queue",
        "emergency", "repair", "other", "buildings", "gpv_all",
    )

    def __init__(
        self,
        kind: str,
        addr: dict,
        ymd: str,
        windows: List[Window],
        slots: List[Slot],
        queue: str,
        emergency: Optional[List[Slot]] = None,
        repair: Optional[List[Slot]] = None,
        other: Optional[List[Slot]] = None,
        buildings: str = "",
        gpv_all: Optional[List[Window]] = None,
    ):
        self.kind = kind
        self.addr = addr
        self.ymd = ymd
        self.windows = windows
        self.slots = slots
        self.queue = queue
        self.emergency = list(emergency or [])
        self.repair = list(repair or [])
        self.other = list(other or [])
        self.buildings = buildings
        # Усі ГПВ адреси за день (і збіжні з чергою). Шапка пуша.
        # windows лишаються лише розбіжністю — з них «Стрибки».
        self.gpv_all = list(gpv_all if gpv_all is not None else windows)


def window_end_passed(ymd: str, to_hhmm: str, now: datetime) -> bool:
    """Сьогоднішнє ГПВ, кінець якого вже настав — не сповіщення.

    Завтра і далі — ні. 24:00 цього дня ще не минуло.
    Рівно в хвилину кінця вікно вже закрите (16:00 при now=16:00).
    Вікно, яке ще триває (now всередині), не протухле.
    """
    if (ymd or "")[:10] != now.strftime("%Y-%m-%d"):
        return False
    end_m = _parse_hhmm(to_hhmm)
    if end_m is None or end_m >= 24 * 60:
        return False
    return end_m <= now.hour * 60 + now.minute


def decide_address(
    db,
    addr: dict,
    outages: Sequence[dict],
    *,
    sched_cache: Optional[Dict[str, Optional[dict]]] = None,
    today: Optional[datetime] = None,
) -> Tuple[List[Decision], Dict[str, int]]:
    """Повертає лише те, про що треба писати (mismatch / appeared) + лічильники."""
    stats = {
        "match_windows": 0,
        "mismatch_windows": 0,
        "appeared_windows": 0,
        "skip_no_queue": 0,
        "skip_no_sched": 0,
        "skip_horizon": 0,
        "skip_past": 0,
    }
    windows = collect_addr_windows(outages, addr)
    if not windows:
        return [], stats

    by_day: Dict[str, List[Window]] = {}
    for w in windows:
        by_day.setdefault(w[0], []).append(w)

    no_gpv = is_no_gpv_addr(addr)
    label = queue_label(addr)
    alerts: List[Decision] = []

    doc = None
    if not no_gpv and label:
        if sched_cache is not None and label in sched_cache:
            doc = sched_cache[label]
        else:
            doc = load_queue_doc(db, label)
            if sched_cache is not None:
                sched_cache[label] = doc

    for ymd, day_windows in sorted(by_day.items()):
        base = (today or kyiv_today()).date()
        try:
            day = datetime.strptime(ymd, "%Y-%m-%d").date()
        except ValueError:
            stats["skip_horizon"] += len(day_windows)
            continue
        if day < base:
            stats["skip_past"] += len(day_windows)
            continue
        if not within_horizon(ymd, today):
            stats["skip_horizon"] += len(day_windows)
            continue

        now = today or kyiv_today()
        live: List[Window] = []
        for w in day_windows:
            if window_end_passed(w[0], w[2], now):
                stats["skip_past"] += 1
            else:
                live.append(w)
        if not live:
            continue
        day_windows = live

        if no_gpv:
            em, rp, ot = collect_cover_slots(outages, addr, ymd)
            cover = merge_slots(em + rp + ot)
            bad = [w for w in day_windows if not window_inside(w[1], w[2], cover)]
            stats["match_windows"] += len(day_windows) - len(bad)
            if bad:
                stats["appeared_windows"] += len(bad)
                alerts.append(Decision(
                    "appeared", addr, ymd, bad, [], "",
                    em, rp, ot, buildings_label(outages, addr, bad),
                    day_windows,
                ))
            continue
        if not label:
            stats["skip_no_queue"] += len(day_windows)
            continue
        if doc is None:
            stats["skip_no_sched"] += len(day_windows)
            continue
        idx, slots = schedule_day_slots(doc, ymd)
        if idx < 0:
            stats["skip_no_sched"] += len(day_windows)
            continue
        em, rp, ot = collect_cover_slots(outages, addr, ymd)
        cover = merge_slots(list(slots) + em + rp + ot)
        bad = [w for w in day_windows if not window_inside(w[1], w[2], cover)]
        good = len(day_windows) - len(bad)
        stats["match_windows"] += good
        if bad:
            stats["mismatch_windows"] += len(bad)
            alerts.append(Decision(
                "mismatch", addr, ymd, bad, slots, label,
                em, rp, ot, buildings_label(outages, addr, bad),
                day_windows,
            ))
    return alerts, stats


def _fmt_duration(slots: Sequence[Slot]) -> str:
    total = 0
    for fr, to in merge_slots(slots):
        pair = _as_minutes(fr, to)
        if pair:
            total += pair[1] - pair[0]
    if total <= 0:
        return "0хв"
    hours, mins = divmod(total, 60)
    if hours and mins:
        return f"{hours} год {mins}хв"
    if hours:
        return f"{hours} год"
    return f"{mins}хв"


def _fmt_ddmm(ymd: str) -> str:
    try:
        return datetime.strptime(ymd[:10], "%Y-%m-%d").strftime("%d.%m")
    except ValueError:
        return ymd


def format_decision(d: Decision) -> str:
    """Раптові / стрибки + зведений графік (погодинні, аварії, ремонти, ГПВ)."""
    # Шапка — усі ГПВ адреси за день з API, навіть якщо частина вже в черзі.
    shown = d.gpv_all or d.windows
    hours = _fmt_ranges([(w[1], w[2]) for w in shown])
    note = [
        "📌 Через ворожі атаки діють мережеві обмеження: "
        "окрім погодин. графіків, можливі раптові відключення та стрибки "
        "напруги. Вимкніть чутливу техніку з розеток, щоб захистити її!",
    ]
    if d.buildings:
        note.append(f"🔔 для будинків: {h(d.buildings)}")
    head = "\n".join([
        f"📍 {h(addr_line(d.addr))}",
        f"📅 Прогнозований період: <b>{h(hours)}</b> ({h(_fmt_ddmm(d.ymd))})",
        "<blockquote expandable>" + "\n".join(note) + "</blockquote>",
    ])

    spike = [(w[1], w[2]) for w in d.windows]
    # Як у ztoe_outages_monitor: погодинні з’їдають нижчі категорії,
    # у деталях лишається лише неперекритий хвіст. Сума годин сходиться.
    hourly = list(d.slots)
    emerg = subtract_slots(d.emergency, hourly)
    repair = subtract_slots(d.repair, list(hourly) + emerg)
    other = subtract_slots(d.other, list(hourly) + emerg + repair)
    spikes = subtract_slots(spike, list(hourly) + emerg + repair + other)
    combined = merge_slots(list(hourly) + emerg + repair + other + spikes)

    def _line(prefix: str, slots: Sequence[Slot]) -> str:
        return (
            f"{prefix}: <u>{h(_fmt_ranges(slots))}</u> "
            f"({h(_fmt_duration(slots))})"
        )

    ranges_u = f"<u>{h(_fmt_ranges(combined))}</u>"
    dur = h(_fmt_duration(combined))
    if hourly:
        summary = f"<b>🪫 Світла не буде ({dur}):</b> {ranges_u}"
    else:
        tags = []
        if emerg:
            tags.append("⚠️Аварія")
        if repair:
            tags.append("🛠Ремонт")
        if other:
            tags.append("⚪Інше")
        if spikes:
            tags.append("🔌Стрибки")
        tag_s = f" ({tags[0]})" if len(tags) == 1 else (f" ({', '.join(tags)})" if tags else "")
        summary = f"{ranges_u} ({dur}){tag_s}"

    quote = [summary, "⬇️⬇️⬇️", "Деталі:"]
    if hourly:
        quote.append(_line("⏰ Погодинні", hourly))
    if emerg:
        quote.append(_line("⚠️ Аварійні", emerg))
    if repair:
        quote.append(_line("🛠 Ремонтні", repair))
    if other:
        quote.append(_line("⚪ Інші", other))
    if spikes:
        full = _line("🔌 Стрибки напруги", spike)
        # Повне вікно ГПВ і окремо хвіст, якого немає в черзі / аваріях / ремонтах.
        if _fmt_ranges(spikes) != _fmt_ranges(spike):
            full += (
                f",❗з яких {h(_fmt_duration(spikes))} "
                f"({h(_fmt_ranges(spikes))}) поза графіками і ремонтами"
            )
        quote.append(full)
    sched = "\n".join([
        f"<b>ОНОВЛЕНИЙ ГРАФІК ВІДКЛЮЧЕНЬ на {h(_fmt_ddmmyyyy(d.ymd))}</b>",
        "",
        *quote,
    ])
    return head + "\n\n" + "<blockquote expandable>" + sched + "</blockquote>"


def pack_messages(blocks: Sequence[str], header: str, limit: int = TG_TEXT_LIMIT) -> List[str]:
    msgs: List[str] = []
    cur = header.strip()
    cont = "⚠️ <b>Продовження:</b>"
    for block in blocks:
        block = (block or "").strip()
        if not block:
            continue
        cand = f"{cur}\n\n{block}" if cur else block
        if len(cand) <= limit:
            cur = cand
            continue
        if cur:
            msgs.append(cur)
        cur = f"{cont}\n\n{block}"
        if len(cur) > limit:
            cur = block[: limit - 1]
    if cur:
        msgs.append(cur)
    return msgs


def build_user_messages(decisions: Sequence[Decision]) -> List[Tuple[List[str], List[Decision]]]:
    """(тексти, decisions у пакеті). Дедуп пишеться лише якщо пішли всі частини пакета."""
    if not decisions:
        return []
    header = "⚠️ <b>Раптові відключення та можливі стрибки напруги по твоїх адресах:</b>"
    return [(pack_messages([format_decision(d) for d in decisions], header), list(decisions))]


# ----- HTTP / mongo -----

def _fetch_pages(client, path: str, extra: dict) -> List[dict]:
    items: List[dict] = []
    page = 1
    while page <= 40:
        params = {"page": page, "itemsPerPage": 100, **extra}
        r = client.get(path, params=params)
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


def fetch_accidents(client, *, city_id: Optional[int] = None, otg_id: Optional[int] = None) -> Tuple[List[dict], bool]:
    base = _api_base()
    try:
        if city_id:
            items = _fetch_pages(client, f"{base}/pw_accidents", {"city.id": int(city_id)})
        else:
            items = _fetch_pages(client, f"{base}/pw_accidents", {"otg.id": int(otg_id)})
    except Exception as e:
        log.error("fetch failed city=%s otg=%s: %s", city_id, otg_id, e)
        return [], False
    for item in items:
        item["_source"] = "accidents"
    return items, True


def _sum_stats(into: Dict[str, int], part: Dict[str, int]) -> None:
    for k, v in part.items():
        into[k] = into.get(k, 0) + int(v)


def _fresh_decisions(decisions: Sequence[Decision], already: Set[str]) -> List[Decision]:
    fresh: List[Decision] = []
    for d in decisions:
        windows = [w for w in d.windows if dedup_key(d.kind, d.addr, w) not in already]
        if not windows:
            continue
        fresh.append(Decision(
            d.kind, d.addr, d.ymd, windows, d.slots, d.queue,
            d.emergency, d.repair, d.other, d.buildings, d.gpv_all,
        ))
    return fresh


def sync_gpv_windows(col, addr: dict, windows: Sequence[Window]) -> None:
    """Пише вікна ГПВ адреси в gpv_windows, навіть якщо вони цілком у графіку.

    Розсилки немає. /check читає колекцію і показує стрибки.
    Вікон, яких у цьому прогоні вже немає, для адреси не лишаємо.
    """
    if col is None:
        return
    city = str(addr.get("city_id") or addr.get("cityId") or (addr.get("city_name") or "")).strip()
    street = _norm_street(addr.get("street_name") or addr.get("street") or "")
    num, suf = _parse_house(str(addr.get("house") or addr.get("building") or ""))
    house = f"{num}{suf}"
    if not city or not street or not house:
        return
    now = datetime.now(timezone.utc)
    prefix = f"{city}|{street}|{house}|"
    seen: List[str] = []
    for ymd, fr, to in windows:
        _id = f"{prefix}{ymd}|{fr}-{to}"
        seen.append(_id)
        try:
            city_id = int(addr.get("city_id") or addr.get("cityId") or 0) or None
        except (TypeError, ValueError):
            city_id = None
        try:
            street_id = int(addr.get("street_id") or addr.get("streetId") or 0) or None
        except (TypeError, ValueError):
            street_id = None
        col.update_one(
            {"_id": _id},
            {"$set": {
                "city_id": city_id,
                "city_name": (addr.get("city_name") or addr.get("city") or "").strip(),
                "street_id": street_id,
                "street_name": (addr.get("street_name") or addr.get("street") or "").strip(),
                "street_norm": street,
                "house": house,
                "ymd": ymd,
                "fr": fr,
                "to": to,
                "updated_at": now,
            }},
            upsert=True,
        )
    query: dict = {"_id": {"$regex": "^" + re.escape(prefix)}}
    if seen:
        query["_id"] = {"$regex": "^" + re.escape(prefix), "$nin": seen}
    col.delete_many(query)


def remember_notified(col, tid: int, decisions: Sequence[Decision]) -> None:
    now = datetime.now(timezone.utc)
    exp = now + timedelta(days=GPV_NOTIFIED_TTL_DAYS)
    for d in decisions:
        for w in d.windows:
            key = dedup_key(d.kind, d.addr, w)
            col.update_one(
                {"_id": f"{int(tid)}:{key}"},
                {"$set": {
                    "telegram_id": int(tid),
                    "dedup_key": key,
                    "kind": d.kind,
                    "notified_at": now,
                    "expires_at": exp,
                }},
                upsert=True,
            )


def _city_name(pairs, outages=None) -> str:
    for _user, addr in pairs or []:
        if not isinstance(addr, dict):
            continue
        name = (addr.get("city_name") or addr.get("city") or "").strip()
        if isinstance(name, str) and name:
            return name
    for outage in outages or []:
        name = ((outage.get("city") or {}).get("name") or "").strip()
        if name:
            return name
    return ""


def _decision_detail(d: Decision) -> str:
    hours = _fmt_ranges([(w[1], w[2]) for w in d.windows]) or "—"
    base = f"{addr_line(d.addr)} · {_fmt_ddmmyyyy(d.ymd)} · {hours}"
    if d.kind == "mismatch":
        slot = _fmt_ranges(d.slots) or "немає слотів"
        return f"{base} (графік: {slot})"
    return base


def _td(val, *, align: str | None = None) -> str:
    """Комірка таблиці. Без вкладених тегів — інакше Rich HTML ламається."""
    s = html.escape(str(val))
    if align in ("left", "right", "center"):
        return f'<td align="{align}">{s}</td>'
    return f"<td>{s}</td>"


def _th(val, *, align: str = "left") -> str:
    s = html.escape(str(val))
    return f'<th align="{align}">{s}</th>'


def _group_has_signal(rep: dict) -> bool:
    """Локація, де є розбіжність або нове ГПВ. Чистий збіг із графіком — не рядок."""
    if not rep.get("fetch_ok"):
        return True
    return bool(
        rep.get("mismatch")
        or rep.get("appeared")
        or rep.get("queued_mismatch")
        or rep.get("queued_appeared")
    )


def _log_legend_html() -> str:
    return (
        "<details>"
        "<summary>📖 Легенда позначок</summary>"
        "<p>"
        "<b>Підсумок:</b> У розсилку — блоки адрес, які пішли підписникам після дедупу; "
        "Розбіжностей / Нових ГПВ — з них; Збіглось — вікна, які цілком увійшли в графік "
        "(тиша); Отримали — скільки людей прийняли повідомлення; "
        "Зі звуком / тихо — з урахуванням quiet hours.<br/>"
        "<b>Локації з подіями:</b> міста, де все збіглось, у таблицю не потрапляють. "
        "Числа в цій таблиці — вікна, не люди.<br/>"
        "• <b>API</b> — скільки записів повернув ЖОЕ (/pw_accidents)<br/>"
        "• <b>ГПВ</b> — з них погодинні (switchSubReason=2 або «ГПВ» у коментарі)<br/>"
        "• <b>Збіг</b> — вікна, які входять у slots черги на цей день<br/>"
        "• <b>Розб</b> — вікна, яких у графіку черги немає<br/>"
        "• <b>Нові</b> — ГПВ на адресах «не вимикають, крім аварійних»<br/>"
        "• <b>Черг</b> — пропуск: черга на адресі ще порожня (це не «не вимикають»)<br/>"
        "• <b>Граф</b> — пропуск: немає документа черги або цей день не в графіку<br/>"
        "• <b>→Роз</b> — розбіжностей, що пішли в розсилку цього прогону<br/>"
        "• <b>→Нов</b> — нових ГПВ, що пішли в розсилку цього прогону<br/>"
        "Нуль у →Роз при ненульовій Розб — уже слали це вікно (дедуп).<br/>"
        "<b>Деталі:</b> адреса, день, години ЖОЕ і графік черги."
        "</p>"
        "</details>"
    )


def _pack_rich_parts(parts: List[str], limit: int = RICH_MSG_LIMIT) -> List[str]:
    """Складає HTML-блоки логу в кілька rich-повідомлень ≤ limit."""
    if not parts:
        return []
    msgs: List[str] = []
    cur = ""
    cont = "⚠️ <b>Продовження звіту:</b>"
    for part in parts:
        part = (part or "").strip()
        if not part:
            continue
        if len(part) > limit:
            if cur:
                msgs.append(cur)
                cur = ""
            chunk_budget = max(1000, limit - 80)
            buf = ""
            for line in part.split("\n"):
                cand = line if not buf else buf + "\n" + line
                if buf and len(cand) > chunk_budget:
                    piece = buf if not msgs else f"{cont}\n\n{buf}"
                    msgs.append(piece)
                    buf = line
                else:
                    buf = cand
            if buf:
                piece = buf if not msgs else f"{cont}\n\n{buf}"
                msgs.append(piece)
            continue
        sep = "\n\n" if cur else ""
        candidate = f"{cur}{sep}{part}" if cur else part
        if cur and len(candidate) > limit:
            msgs.append(cur)
            cur = f"{cont}\n\n{part}"
            if len(cur) > limit:
                msgs.append(cur)
                cur = ""
        else:
            cur = candidate
    if cur:
        msgs.append(cur)
    return msgs


async def send_rich_html(
    bot_token: str,
    chat_id: int,
    html_body: str,
    *,
    message_thread_id: int | None = None,
) -> dict:
    """Telegram Bot API sendRichMessage. Звичайний sendMessage таблиці не приймає."""
    import httpx

    payload: dict = {
        "chat_id": chat_id,
        "rich_message": {"html": html_body},
    }
    if message_thread_id is not None:
        payload["message_thread_id"] = int(message_thread_id)
    url = f"https://api.telegram.org/bot{bot_token}/sendRichMessage"
    async with httpx.AsyncClient(timeout=30) as client:
        r = await client.post(url, json=payload)
        data = r.json()
        if not data.get("ok"):
            desc = data.get("description") or r.text
            raise RuntimeError(f"sendRichMessage failed: {desc}")
        return data


def _gpv_run_summary(
    reports: List[dict],
    *,
    users: int,
    groups_checked: int,
    n_events: int,
    n_mismatch: int,
    n_appeared: int,
    sent: int,
    sent_sound: int,
    sent_quiet: int,
    stats: Dict[str, int],
    deliveries: Optional[List[str]] = None,
    dry: bool = False,
) -> List[str]:
    """Звіт у лог-групу тим самим Rich HTML, що й перевірка аварій.

    Тихі локації (ГПВ збіглось із чергою, писати нікому) не додаємо.
    """
    signal_reps: List[dict] = []
    fail_reps: List[dict] = []
    quiet_n = 0
    for rep in reports:
        if not rep.get("fetch_ok"):
            fail_reps.append(rep)
            continue
        if not _group_has_signal(rep):
            quiet_n += 1
            continue
        signal_reps.append(rep)

    header = (
        "✅ <b>Перевірка ГПВ проти черг</b>\n"
        f"Підписників: <b>{users}</b> · Локацій: <b>{groups_checked}</b>"
        f" (з подіями: <b>{len(signal_reps)}</b>"
        + (f", без змін: {quiet_n}" if quiet_n else "")
        + ")"
        + (" · dry-run" if dry else "")
    )
    parts: List[str] = [header]
    skip_txt = (
        f"немає черги {stats.get('skip_no_queue', 0)}, "
        f"немає графіка {stats.get('skip_no_sched', 0)}, "
        f"поза вікном {stats.get('skip_horizon', 0)}, "
        f"минулі {stats.get('skip_past', 0)}"
    )
    parts.append(
        "<table bordered striped>\n"
        "<caption>Підсумок</caption>\n"
        "<tr>"
        f"{_th('Показник')}{_th('Значення', align='right')}"
        "</tr>\n"
        "<tr>"
        f"{_td('У розсилку', align='left')}{_td(n_events)}"
        "</tr>\n"
        "<tr>"
        f"{_td('Розбіжностей', align='left')}{_td(n_mismatch)}"
        "</tr>\n"
        "<tr>"
        f"{_td('Нових ГПВ', align='left')}{_td(n_appeared)}"
        "</tr>\n"
        "<tr>"
        f"{_td('Збіглось із графіком', align='left')}{_td(stats.get('match_windows', 0))}"
        "</tr>\n"
        "<tr>"
        f"{_td('Пропущено', align='left')}{_td(skip_txt, align='left')}"
        "</tr>\n"
        "<tr>"
        f"{_td('Отримали', align='left')}{_td(sent)}"
        "</tr>\n"
        "<tr>"
        f"{_td('Зі звуком / тихо', align='left')}{_td(f'{sent_sound} / {sent_quiet}')}"
        "</tr>\n"
        "</table>"
    )

    if fail_reps:
        fail_rows = []
        for rep in fail_reps:
            title = (rep.get("city_name") or "").strip() or f"id:{rep.get('city_id') or rep.get('otg_id')}"
            fail_rows.append(
                "<tr>"
                f"{_td(title, align='left')}"
                f"{_td(rep.get('addrs', 0))}"
                "</tr>\n"
            )
        parts.append(
            "<table bordered striped>\n"
            "<caption>⚠️ ЖОЕ не відповіло</caption>\n"
            "<tr>"
            f"{_th('Місто')}{_th('Адрес', align='right')}"
            "</tr>\n"
            + "".join(fail_rows)
            + "</table>"
        )

    if signal_reps:
        rows = []
        for rep in signal_reps:
            title = (rep.get("city_name") or "").strip() or f"id:{rep.get('city_id') or rep.get('otg_id')}"
            rows.append(
                "<tr>"
                f"{_td(title, align='left')}"
                f"{_td(rep.get('fetched', 0))}"
                f"{_td(rep.get('gpv', 0))}"
                f"{_td(rep.get('match', 0))}"
                f"{_td(rep.get('mismatch', 0))}"
                f"{_td(rep.get('appeared', 0))}"
                f"{_td(rep.get('skip_no_queue', 0))}"
                f"{_td(rep.get('skip_no_sched', 0))}"
                f"{_td(rep.get('queued_mismatch', 0))}"
                f"{_td(rep.get('queued_appeared', 0))}"
                "</tr>\n"
            )
        parts.append(
            "<table bordered striped>\n"
            "<caption>Локації з подіями</caption>\n"
            "<tr>"
            f"{_th('Місто')}"
            f"{_th('API', align='right')}"
            f"{_th('ГПВ', align='right')}"
            f"{_th('Збіг', align='right')}"
            f"{_th('Розб', align='right')}"
            f"{_th('Нові', align='right')}"
            f"{_th('Черг', align='right')}"
            f"{_th('Граф', align='right')}"
            f"{_th('→Роз', align='right')}"
            f"{_th('→Нов', align='right')}"
            "</tr>\n"
            + "".join(rows)
            + "</table>"
        )

        detail_rows = []
        for rep in signal_reps:
            title = (rep.get("city_name") or "").strip() or f"id:{rep.get('city_id') or rep.get('otg_id')}"
            mis = rep.get("detail_mismatch") or []
            app = rep.get("detail_appeared") or []
            if mis:
                extra = rep.get("detail_mismatch_more") or 0
                text = "; ".join(mis)
                if extra:
                    text += f"; … ще {extra}"
                detail_rows.append(
                    "<tr>"
                    f"{_td(title, align='left')}"
                    f"{_td('розбіжність', align='left')}"
                    f"{_td(text, align='left')}"
                    "</tr>\n"
                )
            if app:
                extra = rep.get("detail_appeared_more") or 0
                text = "; ".join(app)
                if extra:
                    text += f"; … ще {extra}"
                detail_rows.append(
                    "<tr>"
                    f"{_td(title, align='left')}"
                    f"{_td('нове ГПВ', align='left')}"
                    f"{_td(text, align='left')}"
                    "</tr>\n"
                )
            if rep.get("skip_no_queue") or rep.get("skip_no_sched"):
                detail_rows.append(
                    "<tr>"
                    f"{_td(title, align='left')}"
                    f"{_td('пропущено', align='left')}"
                    f"{_td('немає черги ' + str(rep.get('skip_no_queue', 0)) + ', немає графіка ' + str(rep.get('skip_no_sched', 0)), align='left')}"
                    "</tr>\n"
                )
        if detail_rows:
            parts.append(
                "<table bordered striped>\n"
                "<caption>Деталі</caption>\n"
                "<tr>"
                f"{_th('Місто')}{_th('Тип')}{_th('Значення')}"
                "</tr>\n"
                + "".join(detail_rows)
                + "</table>"
            )
    elif not fail_reps:
        parts.append("<i>Немає локацій з подіями.</i>")

    if deliveries:
        d_rows = []
        for d in deliveries:
            if " — " in d:
                who, rest = d.split(" — ", 1)
            else:
                who, rest = d, ""
            d_rows.append(
                "<tr>"
                f"{_td(who.strip(), align='left')}"
                f"{_td(rest.strip(), align='left')}"
                "</tr>\n"
            )
        parts.append(
            "<table bordered striped>\n"
            "<caption>Кому надіслано</caption>\n"
            "<tr>"
            f"{_th('Кому')}{_th('Розбіжність / Нове ГПВ / Режим')}"
            "</tr>\n"
            + "".join(d_rows)
            + "</table>"
        )

    parts.append(_log_legend_html())
    return _pack_rich_parts(parts, RICH_MSG_LIMIT)


def main() -> int:
    api = _api_base()
    if not api:
        log.error("Немає ZTOE_API_BASE")
        return 1
    mongo_uri = os.getenv("MONGO_URI")
    if not mongo_uri:
        log.error("Немає MONGO_URI")
        return 1
    bot_token = os.getenv("ZTOE_BOT_TOKEN")
    if not bot_token and os.getenv("GPV_DRY_RUN") != "1":
        log.error("Немає ZTOE_BOT_TOKEN")
        return 1

    import httpx
    from pymongo import MongoClient

    db_name = os.getenv("MONGO_DB") or "vidkluchennya"
    client = MongoClient(mongo_uri, serverSelectionTimeoutMS=8000)
    db = client[db_name]
    users_col = db["users"]
    notified_col = db[GPV_COLLECTION]
    windows_col = db[GPV_WINDOWS_COLLECTION]

    users = [u for u in users_col.find({"notify": True}) if user_wants_hourly(u)]
    groups: Dict[Tuple[str, int], List[Tuple[dict, dict]]] = {}
    for user in users:
        for addr in get_user_addresses(user):
            if not isinstance(addr, dict):
                continue
            try:
                city_id = int(addr.get("city_id") or addr.get("cityId") or 0)
            except (TypeError, ValueError):
                city_id = 0
            try:
                otg_id = int(addr.get("otg_id") or addr.get("otgId") or 0)
            except (TypeError, ValueError):
                otg_id = 0
            if city_id:
                gkey: Tuple[str, int] = ("c", city_id)
            elif otg_id:
                gkey = ("o", otg_id)
            else:
                continue
            groups.setdefault(gkey, []).append((user, addr))

    log.info("users=%s locations=%s horizon_days=%s", len(users), len(groups), GPV_HORIZON_DAYS)

    http = httpx.Client(
        timeout=30,
        headers={
            "Accept": "application/ld+json",
            "User-Agent": "ztoe-gpv-monitor/1.0",
        },
    )
    pending: Dict[int, List[Decision]] = {}
    user_by_tid: Dict[int, dict] = {}
    stats: Dict[str, int] = {}
    gpv_records = 0
    fetch_fail = 0
    sched_cache: Dict[str, Optional[dict]] = {}
    group_reports: List[dict] = []

    try:
        ordered = sorted(
            groups.items(),
            key=lambda it: (_city_name(it[1]) or str(it[0][1])).lower(),
        )
        for (kind, loc_id), pairs in ordered:
            city_name = _city_name(pairs)
            if kind == "c":
                city_id, otg_id = loc_id, 0
                try:
                    otg_id = int(
                        (pairs[0][1].get("otg_id") or pairs[0][1].get("otgId") or 0)
                    )
                except (TypeError, ValueError, IndexError):
                    otg_id = 0
                outages, ok = fetch_accidents(http, city_id=loc_id)
            else:
                city_id, otg_id = 0, loc_id
                outages, ok = fetch_accidents(http, otg_id=loc_id)
            if not ok:
                fetch_fail += 1
                group_reports.append({
                    "otg_id": otg_id,
                    "city_id": city_id,
                    "city_name": city_name,
                    "fetch_ok": False,
                    "addrs": len(pairs),
                })
                continue
            gpv = [o for o in outages if is_gpv_record(o)]
            gpv_records += len(gpv)
            if not city_name:
                city_name = _city_name(pairs, gpv)
            log.info(
                "%s=%s accidents=%s gpv=%s addrs=%s",
                "city" if kind == "c" else "otg",
                loc_id,
                len(outages),
                len(gpv),
                len(pairs),
            )
            loc_stats: Dict[str, int] = {}
            detail_mismatch: List[str] = []
            detail_appeared: List[str] = []
            queued_mismatch = 0
            queued_appeared = 0
            seen_addr = set()
            for user, addr in pairs:
                tid = user.get("telegram_id")
                if not tid:
                    continue
                tid = int(tid)
                user_by_tid[tid] = user
                house = str(addr.get("house") or addr.get("building") or "")
                street = _norm_street(addr.get("street_name") or addr.get("street") or "")
                marker = (tid, street, house, queue_label(addr), is_no_gpv_addr(addr))
                if marker in seen_addr:
                    continue
                seen_addr.add(marker)
                sync_gpv_windows(windows_col, addr, collect_addr_windows(outages, addr))
                alerts, part = decide_address(db, addr, outages, sched_cache=sched_cache)
                _sum_stats(stats, part)
                _sum_stats(loc_stats, part)
                for dec in alerts:
                    line = _decision_detail(dec)
                    if dec.kind == "mismatch":
                        detail_mismatch.append(line)
                    else:
                        detail_appeared.append(line)
                if not alerts:
                    continue
                already = {
                    d.get("dedup_key")
                    for d in notified_col.find(
                        {"telegram_id": tid},
                        projection={"dedup_key": 1, "_id": 0},
                    )
                    if d.get("dedup_key")
                }
                fresh = _fresh_decisions(alerts, already)
                for dec in fresh:
                    if dec.kind == "mismatch":
                        queued_mismatch += len(dec.windows)
                    else:
                        queued_appeared += len(dec.windows)
                if fresh:
                    pending.setdefault(tid, []).extend(fresh)
            group_reports.append({
                "otg_id": otg_id,
                "city_id": city_id,
                "city_name": city_name,
                "fetch_ok": True,
                "fetched": len(outages),
                "gpv": len(gpv),
                "addrs": len(pairs),
                "match": loc_stats.get("match_windows", 0),
                "mismatch": loc_stats.get("mismatch_windows", 0),
                "appeared": loc_stats.get("appeared_windows", 0),
                "skip_no_queue": loc_stats.get("skip_no_queue", 0),
                "skip_no_sched": loc_stats.get("skip_no_sched", 0),
                "queued_mismatch": queued_mismatch,
                "queued_appeared": queued_appeared,
                "detail_mismatch": detail_mismatch[:24],
                "detail_mismatch_more": max(0, len(detail_mismatch) - 24),
                "detail_appeared": detail_appeared[:24],
                "detail_appeared_more": max(0, len(detail_appeared) - 24),
            })
    finally:
        http.close()

    try:
        deleted = notified_col.delete_many(
            {"expires_at": {"$lt": datetime.now(timezone.utc)}}
        )
        log.info("user_gpv_notified cleanup deleted=%s", deleted.deleted_count)
    except Exception as e:
        log.warning("cleanup failed: %s", e)

    dry = os.getenv("GPV_DRY_RUN") == "1"
    sent = sent_quiet = sent_sound = 0
    deliveries: List[str] = []

    async def _dispatch() -> None:
        nonlocal sent, sent_quiet, sent_sound
        bot = None
        if not dry:
            from telegram import Bot
            from telegram.request import HTTPXRequest
            request = HTTPXRequest(
                connection_pool_size=8,
                pool_timeout=10.0,
                connect_timeout=10.0,
                read_timeout=20.0,
                write_timeout=20.0,
            )
            bot = Bot(token=bot_token, request=request)

        async def _send_parts(tid: int, texts: List[str], silent: bool) -> bool:
            assert bot is not None
            for i, text in enumerate(texts):
                try:
                    await bot.send_message(
                        chat_id=tid,
                        text=text if len(text) <= TG_TEXT_LIMIT else text[:TG_TEXT_LIMIT],
                        parse_mode="HTML",
                        disable_web_page_preview=True,
                        disable_notification=silent,
                    )
                except Exception as e:
                    log.error("send fail %s part %s/%s: %s", tid, i + 1, len(texts), e)
                    return False
                if i + 1 < len(texts):
                    await asyncio.sleep(0.25)
            return True

        try:
            for tid, decisions in pending.items():
                user = user_by_tid.get(tid) or {}
                silent = is_quiet_now(user)
                packets = build_user_messages(decisions)
                ok_any = False
                failed = False
                for texts, items in packets:
                    if dry:
                        ok_any = True
                        log.info("dry-run tid=%s parts=%s kind=%s", tid, len(texts), items[0].kind)
                        continue
                    if await _send_parts(tid, texts, silent):
                        ok_any = True
                        remember_notified(notified_col, tid, items)
                    else:
                        failed = True
                n_mis = sum(len(d.windows) for d in decisions if d.kind == "mismatch")
                n_app = sum(len(d.windows) for d in decisions if d.kind == "appeared")
                uname = (user.get("username") or user.get("user_name") or "").strip().lstrip("@")
                who = f"{tid}" + (f" @{uname}" if uname else "")
                mode = "тихо" if silent else "зі звуком"
                if ok_any and not failed:
                    deliveries.append(f"{who} — розбіжність {n_mis}, нове ГПВ {n_app}, {mode}")
                    sent += 1
                    if silent:
                        sent_quiet += 1
                    else:
                        sent_sound += 1
                elif ok_any and failed:
                    deliveries.append(f"{who} — частково (розбіжність {n_mis}, нове ГПВ {n_app})")
                    sent += 1
                elif decisions:
                    deliveries.append(f"{who} — не дійшло (розбіжність {n_mis}, нове ГПВ {n_app})")
                if ok_any and not dry:
                    await asyncio.sleep(0.35)

            n_mismatch = sum(1 for ds in pending.values() for d in ds if d.kind == "mismatch")
            n_appeared = sum(1 for ds in pending.values() for d in ds if d.kind == "appeared")
            n_events = n_mismatch + n_appeared
            log_msgs = _gpv_run_summary(
                group_reports,
                users=len(users),
                groups_checked=len(groups),
                n_events=n_events,
                n_mismatch=n_mismatch,
                n_appeared=n_appeared,
                sent=sent,
                sent_sound=sent_sound,
                sent_quiet=sent_quiet,
                stats=stats,
                deliveries=deliveries,
                dry=dry,
            )
            log.info(
                "підсумок users=%s locations=%s gpv=%s match=%s mismatch=%s appeared=%s sent=%s fetch_fail=%s log_parts=%s",
                len(users),
                len(groups),
                gpv_records,
                stats.get("match_windows", 0),
                stats.get("mismatch_windows", 0),
                stats.get("appeared_windows", 0),
                sent,
                fetch_fail,
                len(log_msgs),
            )
            log_chat = (
                os.getenv("TELEGRAM_LOG_CHANNEL_ID")
                or os.getenv("ADMIN_CHAT_ID")
                or os.getenv("TELEGRAM_CHAT_ID")
            )
            if dry:
                plain = re.sub("<[^>]+>", "", "\n\n".join(log_msgs))
                log.info("dry summary:\n%s", plain)
            elif log_chat and bot is not None:
                # 155 — тихий підсумок (гілка черг)
                # 17725 — є що розсилати
                thread_id = GPV_LOG_THREAD_ALERT_ID if n_events > 0 else GPV_LOG_THREAD_ID
                chat_id = int(log_chat)
                for part_i, log_html in enumerate(log_msgs):
                    try:
                        await send_rich_html(
                            bot_token,
                            chat_id,
                            log_html,
                            message_thread_id=thread_id,
                        )
                    except Exception as e:
                        log.warning(
                            "log channel rich fail part=%s/%s thread=%s len=%s: %s",
                            part_i + 1,
                            len(log_msgs),
                            thread_id,
                            len(log_html or ""),
                            e,
                        )
                        if part_i == 0:
                            try:
                                plain = (
                                    "✅ Перевірка ГПВ проти черг\n"
                                    f"Підписників: {len(users)} · Локацій: {len(groups)}\n"
                                    f"У розсилку: {n_events} "
                                    f"(розбіжностей {n_mismatch}, нових ГПВ {n_appeared})\n"
                                    f"Отримали: {sent} (звук {sent_sound}, тихо {sent_quiet})\n"
                                    "(rich message не прийнято — див. Actions log)"
                                )
                                await bot.send_message(
                                    chat_id=chat_id,
                                    text=plain,
                                    disable_web_page_preview=True,
                                    message_thread_id=thread_id,
                                )
                            except Exception as e2:
                                log.warning("log channel plain fail: %s", e2)
                    if part_i + 1 < len(log_msgs):
                        await asyncio.sleep(0.35)
        finally:
            if bot is not None:
                await bot.shutdown()

    asyncio.run(_dispatch())
    return 0


def _self_check() -> None:
    """Без мережі й Mongo. Запуск: python ztoe_gpv_monitor.py --self-check"""
    assert wall_naive("2026-11-26T13:00:29+00:00") == datetime(2026, 11, 26, 13, 0)
    assert wall_naive("2026-11-26T13:00:29Z") == datetime(2026, 11, 26, 13, 0)
    assert wall_naive("2026-11-26 16:00:01+00:00") == datetime(2026, 11, 26, 16, 0)
    # опівніч наступного дня → 24:00 цього, а не зсув +2
    overnight = windows_from_interval(
        "2026-11-26T22:00:10+00:00",
        "2026-11-27T01:00:40+00:00",
    )
    assert overnight == [("2026-11-26", "22:00", "24:00"), ("2026-11-27", "00:00", "01:00")], overnight

    slots = [("13:00", "16:00"), ("16:00", "20:00")]
    assert window_inside("13:00", "16:00", slots)
    assert window_inside("13:00", "20:00", slots)  # об’єднання, не рівність списків
    assert window_inside("16:00", "18:00", [("08:00", "12:00"), ("13:00", "20:00")])
    assert not window_inside("12:30", "16:00", [("13:00", "20:00")])
    assert not window_inside("13:00", "16:00", [])
    assert not window_inside("15:00", "18:00", [("13:00", "16:00")])

    # секунди не роблять розбіжність
    wins = windows_from_interval("2026-11-26T13:00:29+00:00", "2026-11-26T16:00:01+00:00")
    assert wins == [("2026-11-26", "13:00", "16:00")], wins
    assert window_inside(wins[0][1], wins[0][2], [("13:00", "20:00")])

    doc_today = {
        "date": "2026-11-26",
        "dates_in_source": ["2026-11-26", "27.11.2026"],
        "slots": [{"from": "13:00", "to": "20:00"}],
        "slots_tomorrow": [],
    }
    idx, got = schedule_day_slots(doc_today, "2026-11-26")
    assert idx == 0 and got == [("13:00", "20:00")], (idx, got)
    idx, got = schedule_day_slots(doc_today, "2026-11-27")
    assert idx == 1 and got == [], (idx, got)  # день відомий, слотів немає → розбіжність
    idx, _got = schedule_day_slots(doc_today, "2026-11-28")
    assert idx == -1

    doc_no_dates = {"date": "2026-11-26", "slots": [{"from": "08:00", "to": "12:00"}], "slots_tomorrow": []}
    assert schedule_day_slots(doc_no_dates, "2026-11-26")[0] == 0
    assert schedule_day_slots(doc_no_dates, "2026-11-27")[0] == -1  # завтра не доведене

    assert _parse_house("033") == ("33", "")
    assert _parse_house("33-А") == ("33", "а")
    assert _parse_house("33 а") == ("33", "а")
    gpv = {
        "switchSubReason": 2,
        "street": {"id": 5, "name": "СЕРГІЯ КЕМСЬКОГО"},
        "buildingNames": "1, 033, 15",
        "dateEvent": "2026-11-26T13:00:29+00:00",
        "datePlanIn": "2026-11-26T16:00:00+00:00",
    }
    addr = {
        "city_id": 430,
        "city_name": "Коростень",
        "street_id": 5,
        "street_name": "вул. Сергія Кемського",
        "house": "33",
        "queue": "3",
        "subqueue": "1",
    }
    assert matches_street(gpv, 5, addr["street_name"])
    assert matches_building(gpv, "33")
    assert matches_building(gpv, "033")
    assert not matches_building(gpv, "330")
    assert not matches_building({"buildingNames": ""}, "33")
    assert queue_label(addr) == "3.1"
    assert not is_no_gpv_addr(addr)
    assert not is_no_gpv_addr({"queue": "", "subqueue": ""})
    assert is_no_gpv_addr({"no_gpv": True, "queue": ""})
    assert is_no_gpv_addr({"queue": "не вимикають, крім аварійних"})
    assert queue_label({"queue": "не вимикають, крім аварійних"}) == ""

    other = dict(gpv)
    other["buildingNames"] = "12, 14"
    other["dateEvent"] = "2026-11-26T16:00:00+00:00"
    other["datePlanIn"] = "2026-11-26T20:00:00+00:00"
    # 33 не чіпає чужі будинки тієї ж вулиці
    assert collect_addr_windows([other], addr) == []

    covered = {
        "date": "2026-11-26",
        "dates_in_source": ["2026-11-26"],
        "slots": [
            {"from": "13:00", "to": "16:00"},
            {"from": "16:00", "to": "20:00"},
        ],
    }
    alerts, st = decide_address(
        None, addr, [gpv],
        sched_cache={"3.1": covered},
        today=datetime(2026, 11, 26, 9, 0),
    )
    assert alerts == [], alerts
    assert st["match_windows"] == 1

    short = dict(covered)
    short["slots"] = [{"from": "18:00", "to": "21:00"}]
    alerts, st = decide_address(
        None, addr, [gpv],
        sched_cache={"3.1": short},
        today=datetime(2026, 11, 26, 9, 0),
    )
    assert len(alerts) == 1 and alerts[0].kind == "mismatch", alerts
    assert alerts[0].windows == [("2026-11-26", "13:00", "16:00")]

    # задня правка: зараз 17:00, вікно 13:00–16:00 уже минуло — тиша
    alerts, st = decide_address(
        None, addr, [gpv],
        sched_cache={"3.1": short},
        today=datetime(2026, 11, 26, 17, 0),
    )
    assert alerts == [] and st["skip_past"] == 1, (alerts, st)

    # вікно ще триває (14:00 всередині 13:00–16:00) — сповіщення лишається
    alerts, st = decide_address(
        None, addr, [gpv],
        sched_cache={"3.1": short},
        today=datetime(2026, 11, 26, 14, 0),
    )
    assert len(alerts) == 1 and alerts[0].windows == [("2026-11-26", "13:00", "16:00")], (alerts, st)

    # рівно в кінці — уже не шлемо
    alerts, st = decide_address(
        None, addr, [gpv],
        sched_cache={"3.1": short},
        today=datetime(2026, 11, 26, 16, 0),
    )
    assert alerts == [] and st["skip_past"] == 1, (alerts, st)

    empty_day = dict(covered)
    empty_day["slots"] = []
    alerts, _st = decide_address(
        None, addr, [gpv],
        sched_cache={"3.1": empty_day},
        today=datetime(2026, 11, 26, 9, 0),
    )
    assert alerts and alerts[0].kind == "mismatch" and alerts[0].slots == []

    # немає документа черги — тиша, не «додали ГПВ»
    alerts, st = decide_address(
        None, addr, [gpv],
        sched_cache={"3.1": None},
        today=datetime(2026, 11, 26, 9, 0),
    )
    assert alerts == [] and st["skip_no_sched"] == 1

    # порожня черга — теж тиша
    bare = dict(addr)
    bare["queue"] = ""
    bare["subqueue"] = ""
    alerts, st = decide_address(
        None, bare, [gpv], today=datetime(2026, 11, 26, 9, 0),
    )
    assert alerts == [] and st["skip_no_queue"] == 1

    # no_gpv — сповіщення з годинами API
    quiet = dict(addr)
    quiet["no_gpv"] = True
    quiet["queue"] = "не вимикають, крім аварійних"
    quiet["subqueue"] = ""
    alerts, st = decide_address(
        None, quiet, [gpv], today=datetime(2026, 11, 26, 9, 0),
    )
    assert len(alerts) == 1 and alerts[0].kind == "appeared"
    assert "13:00-16:00" in format_decision(alerts[0])
    assert "Стрибки напруги" in format_decision(alerts[0])
    assert "Раптові" not in format_decision(alerts[0])  # заголовок клеїться в build_user_messages
    assert st["appeared_windows"] == 1

    # ГПВ цілком усередині аварії — тиша, навіть якщо черги немає
    accident = {
        "switchSubReason": 1,
        "street": {"id": 5, "name": "СЕРГІЯ КЕМСЬКОГО"},
        "buildingNames": "1, 033, 15",
        "dateEvent": "2026-11-26T12:00:00+00:00",
        "datePlanIn": "2026-11-26T17:00:00+00:00",
    }
    alerts, st = decide_address(
        None, quiet, [gpv, accident], today=datetime(2026, 11, 26, 9, 0),
    )
    assert alerts == [] and st["match_windows"] == 1, (alerts, st)

    # ГПВ стирчить за графік черги і не перекрите аварією → сповіщення,
    # у зведеному графіку кінець зсунутий до кінця ГПВ
    slot_until_16 = {
        "date": "2026-11-26",
        "dates_in_source": ["2026-11-26"],
        "slots": [{"from": "13:00", "to": "16:00"}],
    }
    stick = dict(gpv)
    stick["datePlanIn"] = "2026-11-26T16:10:00+00:00"
    stick["buildingNames"] = "33, 51, 11, 16"
    alerts, st = decide_address(
        None, addr, [stick],
        sched_cache={"3.1": slot_until_16},
        today=datetime(2026, 11, 26, 9, 0),
    )
    assert len(alerts) == 1 and alerts[0].kind == "mismatch", alerts
    text = format_decision(alerts[0])
    assert "Стрибки напруги" in text
    assert "ОНОВЛЕНИЙ ГРАФІК" in text
    assert "13:00-16:10" in text
    assert "для будинків: 33, 51, 11, 16" in text
    assert "<blockquote expandable>📌 Через ворожі атаки" in text
    assert text.index("для будинків") < text.index("</blockquote>")
    assert "3 год 10хв" in text
    packed = build_user_messages(alerts)
    assert packed and "Раптові відключення" in packed[0][0][0]

    # шапка: усі ГПВ дня, не лише хвіст. «Стрибки» лишають розбіжність.
    covered_morning = dict(gpv)
    covered_morning["dateEvent"] = "2026-11-26T08:00:00+00:00"
    covered_morning["datePlanIn"] = "2026-11-26T12:00:00+00:00"
    both_sched = {
        "date": "2026-11-26",
        "dates_in_source": ["2026-11-26"],
        "slots": [
            {"from": "08:00", "to": "12:00"},
            {"from": "13:00", "to": "16:00"},
        ],
    }
    alerts, _st = decide_address(
        None, addr, [covered_morning, stick],
        sched_cache={"3.1": both_sched},
        today=datetime(2026, 11, 26, 9, 0),
    )
    assert len(alerts) == 1
    assert alerts[0].windows == [("2026-11-26", "13:00", "16:10")]
    text = format_decision(alerts[0])
    head, _, body = text.partition("</blockquote>")
    assert "08:00-12:00" in head and "13:00-16:10" in head
    spike_line = next(line for line in body.splitlines() if "Стрибки напруги" in line)
    assert "08:00-12:00" not in spike_line
    assert "13:00-16:10" in spike_line

    # та сама стирчалка, але аварія закриває хвіст 16:00–16:10 → тиша
    tail = dict(accident)
    tail["dateEvent"] = "2026-11-26T16:00:00+00:00"
    tail["datePlanIn"] = "2026-11-26T18:00:00+00:00"
    alerts, st = decide_address(
        None, addr, [stick, tail],
        sched_cache={"3.1": slot_until_16},
        today=datetime(2026, 11, 26, 9, 0),
    )
    assert alerts == [] and st["match_windows"] == 1, (alerts, st)

    # післязавтра для no_gpv теж поза горизонтом (default 1)
    far = dict(gpv)
    far["dateEvent"] = "2026-11-28T13:00:00+00:00"
    far["datePlanIn"] = "2026-11-28T16:00:00+00:00"
    alerts, st = decide_address(
        None, quiet, [far], today=datetime(2026, 11, 26, 9, 0),
    )
    assert alerts == [] and st["skip_horizon"] == 1

    # ГАВ не є ГПВ, навіть якщо в коментарі згадка
    assert not is_gpv_record({"switchSubReason": 1, "koment": "ГПВ щось"})
    assert is_gpv_record({"switchSubReason": 2, "koment": ""})
    assert is_gpv_record({"switchSubReason": 0, "koment": "Графік ГПВ"})
    assert not is_gpv_record({"switchSubReason": 0, "typeOff": 1, "koment": "аварія"})

    key = dedup_key("mismatch", addr, ("2026-11-26", "13:00", "16:00"))
    assert key.startswith("mismatch|430|")
    assert "сергія кемського" in key
    sample = Decision("mismatch", addr, "2026-11-26", [("2026-11-26", "13:00", "16:00")], [], "3.1")
    assert _fresh_decisions([sample], {key}) == []
    again = _fresh_decisions([sample], set())
    assert len(again) == 1 and again[0].windows == sample.windows
    parts = _gpv_run_summary(
        [
            {
                "fetch_ok": False,
                "city_name": "Тест",
                "city_id": 1,
                "otg_id": 0,
                "addrs": 2,
            },
            {
                "fetch_ok": True,
                "city_name": "Коростень",
                "city_id": 430,
                "otg_id": 1,
                "fetched": 10,
                "gpv": 4,
                "match": 1,
                "mismatch": 2,
                "appeared": 1,
                "skip_no_queue": 0,
                "skip_no_sched": 3,
                "queued_mismatch": 2,
                "queued_appeared": 1,
                "detail_mismatch": ["Кемського, 33 · 26.11.2026 · 12:30-15:00 (графік: 13:00-16:00)"],
                "detail_appeared": ["Миру, 1 · 26.11.2026 · 13:00-16:00"],
                "addrs": 5,
            },
            {
                "fetch_ok": True,
                "city_name": "Тихе",
                "gpv": 2,
                "match": 2,
                "mismatch": 0,
                "appeared": 0,
                "queued_mismatch": 0,
                "queued_appeared": 0,
                "skip_no_queue": 0,
                "skip_no_sched": 0,
                "fetched": 2,
                "detail_mismatch": [],
                "detail_appeared": [],
            },
        ],
        users=3,
        groups_checked=3,
        n_events=2,
        n_mismatch=1,
        n_appeared=1,
        sent=1,
        sent_sound=1,
        sent_quiet=0,
        stats={
            "match_windows": 3,
            "mismatch_windows": 2,
            "appeared_windows": 1,
            "skip_no_queue": 0,
            "skip_no_sched": 3,
            "skip_horizon": 0,
            "skip_past": 0,
        },
        deliveries=["1 @user — розбіжність 1, нове ГПВ 1, зі звуком"],
    )
    blob = "\n".join(parts)
    assert "<table" in blob and "Підсумок" in blob
    assert "Локації з подіями" in blob and "Коростень" in blob
    assert "Тихе" not in blob
    assert "ЖОЕ не відповіло" in blob
    assert "Деталі" in blob and "Кому надіслано" in blob
    assert "Легенда" in blob
    assert all(len(p) <= RICH_MSG_LIMIT for p in parts)
    print("self-check ok")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="ГПВ ЖОЕ проти графіка черги")
    parser.add_argument("--self-check", action="store_true")
    args = parser.parse_args()
    if args.self_check:
        _self_check()
        sys.exit(0)
    sys.exit(main())
