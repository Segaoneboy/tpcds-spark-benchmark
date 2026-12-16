#!/usr/bin/env python3
"""
Восстановление полного времени запросов по меткам времени из read_metrics_raw.csv.

Зачем: в прогоне application_1795017174086_0003 скрипт w3_run_benchmarks.py вызывал
df_res.rdd.getNumPartitions() ДО старта таймера. Для Q2-Q4 (есть ORDER BY) это запускает
чтение и агрегацию: range partitioning сэмплирует данные. Поэтому exec_time_sec для Q2-Q4
содержит только последний этап запроса. Q1 (без ORDER BY) измерен корректно.

Как: запросы шли подряд в одном процессе, timestamp пишется сразу после collect().
Полное время = timestamp текущей записи - timestamp предыдущей. В него входит и служебная
работа между запросами; её величина оценивается по Q1 (разность интервала и таймера).
Это оценка сверху, а не прямой замер. Сырые данные не изменяются.
"""
import csv
import statistics
from collections import defaultdict
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
RAW = ROOT / "results" / "raw_metrics" / "read_metrics_raw.csv"
OUT = ROOT / "results" / "final" / "e2e_times_from_timestamps.csv"


def main():
    with RAW.open(encoding="utf-8") as f:
        rows = list(csv.DictReader(f))

    gaps, timers = defaultdict(list), defaultdict(list)
    for prev, cur in zip(rows, rows[1:]):
        if cur["phase"] != "measured":
            continue
        if cur["app_id"] != prev["app_id"]:
            raise SystemExit("Соседние записи из разных приложений: интервал не имеет смысла")
        key = (cur["query"], cur["layout"], cur["format"])
        delta = datetime.fromisoformat(cur["timestamp"]) - datetime.fromisoformat(prev["timestamp"])
        gaps[key].append(delta.total_seconds())
        timers[key].append(float(cur["exec_time_sec"]))

    OUT.parent.mkdir(parents=True, exist_ok=True)
    with OUT.open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["query", "layout", "format", "runs", "timer_median_sec",
                    "e2e_min_sec", "e2e_median_sec", "e2e_max_sec"])
        for key in sorted(gaps):
            g = gaps[key]
            w.writerow([*key, len(g), round(statistics.median(timers[key]), 2),
                        round(min(g), 1), round(statistics.median(g), 1), round(max(g), 1)])

    overhead = [g - t for k in gaps if k[0] == "Q1_full_scan" for g, t in zip(gaps[k], timers[k])]
    print(f"Контроль по Q1: интервал больше таймера на {min(overhead):.2f}-{max(overhead):.2f} с "
          f"(медиана {statistics.median(overhead):.2f} с, n={len(overhead)})")
    print(f"Сохранено: {OUT.relative_to(ROOT)}")


if __name__ == "__main__":
    main()
