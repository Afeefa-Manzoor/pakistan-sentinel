"""Evaluate Sentinel PK batch classifier + severity against human labels in eval/headlines_to_label.csv."""

from __future__ import annotations

import csv
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from agents import classify_headlines_batch, compute_severity


def main(csv_path: Path = Path("eval/headlines_to_label.csv")) -> None:
    with csv_path.open("r", encoding="utf-8", newline="") as f:
        rows = list(csv.DictReader(f))

    labeled = [r for r in rows if r.get("category") or r.get("location") or r.get("severity")]
    if not labeled:
        print("No human labels found yet in eval/headlines_to_label.csv. Fill category/location/severity first.")
        return

    articles = [
        {
            "title": r["title"],
            "source_name": r["source"],
            "url": r["url"],
            "published_at": r["date"],
            "summary": "",
        }
        for r in labeled
    ]
    preds = classify_headlines_batch(articles[:20])

    cat_ok = loc_ok = sev_ok = 0
    for truth, pred in zip(labeled, preds):
        pred_sev = compute_severity(
            pred["category"], pred.get("deaths"), pred.get("injured"), False, status=pred["status"]
        )
        if truth["category"].strip().lower() == pred["category"].lower():
            cat_ok += 1
        if truth["location"].strip().lower() in pred["location_text"].lower():
            loc_ok += 1
        if truth["severity"].strip().lower() == pred_sev.lower():
            sev_ok += 1

    n = len(preds)
    print(f"Evaluated {n} labeled headlines:")
    print(f"  category agreement : {cat_ok}/{n} ({cat_ok / n:.0%})")
    print(f"  location agreement : {loc_ok}/{n} ({loc_ok / n:.0%})")
    print(f"  severity agreement : {sev_ok}/{n} ({sev_ok / n:.0%})")


if __name__ == "__main__":
    main()
