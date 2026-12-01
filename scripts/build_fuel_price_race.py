"""Rebuild templates/fuel_price_race.html from the fuel price history JSON.

Usage: python3 scripts/build_fuel_price_race.py <price_history_national.json> <price_history_postcodes.json>

Converts each snapshot into the {date, model, elo} rows the animated bar-race
page expects (elo = pence per litre) and replaces the embedded exampleData.
"""
import json
import re
import sys
from pathlib import Path

HTML = Path(__file__).resolve().parent.parent / "templates" / "fuel_price_race.html"


def rows_from(national_path, postcodes_path):
    rows = []
    for r in json.load(open(national_path)):
        rows.append({"date": r["ts"], "model": "Petrol (national avg)", "elo": r["petrol_avg"]})
        rows.append({"date": r["ts"], "model": "Diesel (national avg)", "elo": r["diesel_avg"]})
    for key, points in json.load(open(postcodes_path)).items():
        code, fuel = key.rsplit("_", 1)
        label = f"{code[:-3]} {code[-3:]} {fuel} (cheapest-to-avg)"
        for p in points:
            rows.append({"date": p["ts"], "model": label, "elo": p["avg"]})
    return rows


def main():
    national, postcodes = sys.argv[1], sys.argv[2]
    data = json.dumps(rows_from(national, postcodes))
    html = HTML.read_text()
    html, n = re.subn(r"const exampleData = \[[^\]]*\]", lambda m: f"const exampleData = {data};", html, count=1)
    if n != 1:
        sys.exit("exampleData line not found")
    html = html.replace("<title>Language Model Elo Ratings</title>", "<title>Fuel Price Race</title>")
    html = html.replace("Top Large Language Models - LMSYS Chatbot Arena Elo Rating",
                        "Fuel prices over time (pence per litre)")
    HTML.write_text(html)
    print(f"wrote {HTML} with {len(json.loads(data))} rows")


if __name__ == "__main__":
    main()
