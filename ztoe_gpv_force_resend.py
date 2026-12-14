#!/usr/bin/env python3
"""
Скидання дедупу ГПВ для всіх підписників і всіх адрес.

ГПВ-монітор не порівнює «було/стало» з кешу: він щоразу дивиться живий
/pw_accidents проти черги й аварій/ремонтів, а повтор стримує
user_gpv_notified. Цей скрипт стирає всю колекцію дедупу, тож наступний
ztoe_gpv_monitor.py надішле знову кожне вікно, яке зараз стирчить
за графік і за аварії/ремонти. Цілком покрите вікно лишиться тихим:
скидання не вигадує розбіжність.

НЕ чіпає: outages_cache, outages, queue_schedules, users, ukrenergo*,
accidents_summary, site_meta, user_outage_notified.

  python ztoe_gpv_force_resend.py
  python ztoe_gpv_monitor.py
"""

from __future__ import annotations

import os
import sys
from datetime import datetime, timezone

from pymongo import MongoClient

GPV_COLLECTION = os.getenv("GPV_NOTIFIED_COLLECTION", "user_gpv_notified")


def main() -> int:
    uri = os.getenv("MONGO_URI")
    db_name = os.getenv("MONGO_DB") or "vidkluchennya"
    if not uri:
        print("Немає MONGO_URI", file=sys.stderr)
        return 1

    client = MongoClient(uri, serverSelectionTimeoutMS=8000)
    db = client[db_name]
    notified_col = db[GPV_COLLECTION]
    now_s = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")

    before = notified_col.count_documents({})
    tids = notified_col.distinct("telegram_id")
    print(
        f"[{now_s}] {GPV_COLLECTION}: записів {before}, "
        f"користувачів {len(tids)}"
    )
    if before:
        result = notified_col.delete_many({})
        cleared = result.deleted_count
    else:
        cleared = 0
    left = notified_col.count_documents({})
    print(f"[{now_s}] видалено {cleared}, лишилось {left}")
    print(
        "queue_schedules, outages, outages_cache, users, user_outage_notified — не чіпав."
    )
    print(
        "Далі: python ztoe_gpv_monitor.py\n"
        "Повтор прийде по кожній адресі, де ГПВ зараз стирчить за чергу "
        "і за аварії/ремонти.\n"
        "Цілком покрите вікно монітор знову промовчить."
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
