#!/usr/bin/env python3
"""
Скидання дедупу ГПВ лише для двох адрес.

ГПВ-монітор не порівнює «було/стало» з кешу: він щоразу дивиться живий
/pw_accidents проти черги й аварій/ремонтів, а повтор стримує
user_gpv_notified. Тому «примусити ще раз» = прибрати ключі дедупу
тільки цих будинків. Наступний ztoe_gpv_monitor.py надішле знову,
якщо вікно ГПВ і далі стирчить за графік і за аварії/ремонти.
Якщо вікно вже цілком покрите — монітор залишиться тихим, бо слати нічого.

НЕ чіпає: outages_cache, outages, queue_schedules, users, ukrenergo*,
accidents_summary, site_meta, user_outage_notified.

Адреси:
  - Коростень, вул. Білокоровицьке Шосе, 20
  - Вересна, вул. Лесі Українки, 3

  python ztoe_gpv_force_resend.py
  python ztoe_gpv_monitor.py
"""

from __future__ import annotations

import os
import re
import sys
from datetime import datetime, timezone
from typing import Dict, List, Set, Tuple

from pymongo import MongoClient

TARGETS = [
    {
        "label": "Коростень, Білокоровицьке Шосе, 20",
        "city_sub": "коростень",
        "street_subs": ("білокоровицьк", "білокровицьк"),
        "house": "20",
    },
    {
        "label": "Вересна, Лесі Українки, 3",
        "city_sub": "вересна",
        "street_subs": ("лесі україн", "л.ukrain", "л.україн", "українк"),
        "house": "3",
    },
]

GPV_COLLECTION = os.getenv("GPV_NOTIFIED_COLLECTION", "user_gpv_notified")


def _norm(s: str) -> str:
    s = (s or "").strip().lower()
    for pfx in (
        "вул.", "вул ", "вулиця ", "пров.", "провулок ",
        "проспект ", "пр.", "пр-к ", "бульвар ", "б-р ",
        "пл.", "площа ", "м.", "м ",
    ):
        if s.startswith(pfx):
            s = s[len(pfx):].strip()
    s = s.replace("'", "").replace("’", "").replace("`", "")
    return " ".join(s.split())


def _parse_house(h: str) -> Tuple[str, str]:
    h = (h or "").strip().lower().replace(" ", "").replace("-", "")
    m = re.match(r"^0*(\d+)([а-яa-z]*)$", h, re.IGNORECASE)
    if m:
        return m.group(1), m.group(2)
    return h, ""


def house_match(user_house: str, target_house: str) -> bool:
    a_num, a_suf = _parse_house(user_house)
    b_num, b_suf = _parse_house(target_house)
    if a_num != b_num:
        return False
    if not b_suf or a_suf == b_suf:
        return True
    return False


def street_match(street_name: str, subs: Tuple[str, ...]) -> bool:
    n = _norm(street_name)
    return any(sub in n for sub in subs)


def get_user_addresses(user: dict) -> list:
    if user.get("addresses"):
        return user["addresses"]
    if user.get("address"):
        return [user["address"]]
    return []


def key_matches(dedup_key: str, street_norm: str, house: str) -> bool:
    """mismatch|city|street|house|queue|ymd|fr-to"""
    parts = (dedup_key or "").split("|")
    if len(parts) < 4:
        return False
    num, suf = _parse_house(house)
    want = f"{num}{suf}"
    return parts[2] == street_norm and parts[3] == want


def main() -> int:
    uri = os.getenv("MONGO_URI")
    db_name = os.getenv("MONGO_DB") or "vidkluchennya"
    if not uri:
        print("Немає MONGO_URI", file=sys.stderr)
        return 1

    client = MongoClient(uri, serverSelectionTimeoutMS=8000)
    db = client[db_name]
    users_col = db["users"]
    notified_col = db[GPV_COLLECTION]
    now_s = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")

    users = list(users_col.find({}))
    print(f"[{now_s}] users у базі: {len(users)}")

    # tid -> list of (street_norm, house, label)
    matched: Dict[int, List[Tuple[str, str, str]]] = {}
    lines: List[str] = []

    for u in users:
        tid = u.get("telegram_id")
        if tid is None:
            continue
        tid = int(tid)
        for addr in get_user_addresses(u):
            if not isinstance(addr, dict):
                continue
            city_name = (addr.get("city_name") or addr.get("city") or "").strip()
            street_name = (addr.get("street_name") or addr.get("street") or "").strip()
            house = str(addr.get("house") or addr.get("building") or "").strip()
            for t in TARGETS:
                if t["city_sub"] not in city_name.lower():
                    continue
                if not street_match(street_name, t["street_subs"]):
                    continue
                if not house_match(house, t["house"]):
                    continue
                matched.setdefault(tid, []).append((_norm(street_name), house, t["label"]))
                lines.append(
                    f"  • tid={tid} {city_name}, {street_name}, {house} ← {t['label']}"
                )

    if lines:
        print("Знайдені підписники (лише їхній дедуп ГПВ по цих будинках знімаємо):")
        for line in lines:
            print(line)
    else:
        print("Підписників з цими адресами не знайдено. Нічого не видаляв.")
        return 0

    cleared = 0
    for tid, addrs in matched.items():
        docs = list(notified_col.find(
            {"telegram_id": tid},
            projection={"_id": 1, "dedup_key": 1},
        ))
        drop_ids = []
        for doc in docs:
            key = str(doc.get("dedup_key") or "")
            if any(key_matches(key, street, house) for street, house, _label in addrs):
                drop_ids.append(doc["_id"])
                print(f"  drop tid={tid} {key}")
        if drop_ids:
            r = notified_col.delete_many({"_id": {"$in": drop_ids}})
            cleared += r.deleted_count

    untouched = notified_col.count_documents({"telegram_id": {"$in": list(matched)}})
    print(
        f"[{now_s}] {GPV_COLLECTION}: видалено {cleared} ключів "
        f"для tid={sorted(matched)}. Лишилось у цих tid (інші адреси): {untouched}."
    )
    print(
        "queue_schedules, outages, outages_cache, users, user_outage_notified — не чіпав."
    )
    print(
        "Далі: python ztoe_gpv_monitor.py\n"
        "Повтор прийде лише якщо зараз є ГПВ, яке стирчить за чергу і за аварії/ремонти.\n"
        "Цілком покрите вікно монітор знову промовчить."
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
