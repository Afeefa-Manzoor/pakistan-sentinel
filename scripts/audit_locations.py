"""Audit resolved locations, coordinates, and precision for all incidents in sentinel.db."""

from __future__ import annotations

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from agents import extract_place_from_headline
from db import DEFAULT_DB_PATH, get_connection, init_db
from fetch_weather import load_watch_points


def run_audit(db_path: Path = DEFAULT_DB_PATH) -> list[dict]:
    init_db(db_path)
    watch_points = load_watch_points()
    with get_connection(db_path) as conn:
        rows = conn.execute(
            "SELECT id, title, location_text, location_precision, lat, lon, national, is_replay "
            "FROM incidents ORDER BY id DESC"
        ).fetchall()

    results = []
    header = (
        f"{'ID':>3} | {'Prec':<8} | {'Resolved Place':<28} | {'Lat, Lon':<19} | "
        f"{'Headline Place':<18} | {'Headline'}"
    )
    print(header)
    print("-" * len(header))
    for r in rows:
        coords = (
            f"{r['lat']:.4f}, {r['lon']:.4f}"
            if r["lat"] is not None and r["lon"] is not None
            else "-- (unpinned)"
        )
        hl_place = extract_place_from_headline(r["title"], watch_points) or "-"
        prec = r["location_precision"] or "unknown"
        resolved = (r["location_text"] or "-")[:28]
        title_short = (r["title"] or "")[:58]
        print(
            f"{r['id']:>3} | {prec:<8} | {resolved:<28} | {coords:<19} | "
            f"{hl_place[:18]:<18} | {title_short}"
        )
        results.append(
            {
                "id": r["id"],
                "title": r["title"],
                "resolved_place": r["location_text"],
                "lat": r["lat"],
                "lon": r["lon"],
                "location_precision": prec,
                "headline_place": hl_place,
            }
        )
    return results


if __name__ == "__main__":
    run_audit()
