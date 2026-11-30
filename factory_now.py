"""What matters right now, for the signed-in person. Feeds the "Right now" strip on humanagency.co/miru.

  GET /api/factory/me/now?pc=KT160DA      (signed in; CORS for humanagency.co via miru_auth)
  -> {"now": [...], "patterns": [...], "brief": "...", "time_mode": "evening"}

"now" is 1 to 3 things for this moment: the next train on the usual route, what's left today
(calendar, kids' clubs), and in the evening, tomorrow's first thing. It reuses the app's own
/api/home/brief, called inside this server with the caller's own sign-in.

"patterns" are fixed rules over the person's receipts, no AI: how often they fill up and when
they're next due, this week against last week, and the shop they usually visit on a given day.
"""
import re
import time
from collections import Counter
from datetime import date, datetime, timedelta
from statistics import median
from zoneinfo import ZoneInfo

from flask import jsonify, request

LONDON = ZoneInfo("Europe/London")
CACHE_SECONDS = 600
_cache = {}

FUEL_WORDS = re.compile(r"\b(fuel|petrol|diesel|unleaded|pump|esso|shell|texaco|gulf|jet|bp)\b", re.I)
GROCERS = ["Waitrose", "Tesco", "Sainsbury", "Morrisons", "Asda", "Aldi", "Lidl", "M&S", "Marks", "Co-op", "Ocado", "Iceland"]
DAYS = ["Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday"]


def _clock(text):
    """'9am', '4:30pm', '16:45' -> minutes after midnight, or None."""
    m = re.fullmatch(r"\s*(\d{1,2})(?::(\d{2}))?\s*(am|pm)?\s*", (text or "").lower())
    if not m:
        return None
    h, mins, ap = int(m.group(1)), int(m.group(2) or 0), m.group(3)
    if ap == "pm" and h != 12:
        h += 12
    if ap == "am" and h == 12:
        h = 0
    return h * 60 + mins if h < 24 and mins < 60 else None


def _hhmm(minutes):
    return f"{minutes // 60:02d}:{minutes % 60:02d}"


def _tidy(title):
    """Calendar titles carry status emojis like ✅ or 🆓 at the front. Keep the words."""
    t = re.sub(r"^[\W_]+", "", title or "").strip()
    return t or (title or "").strip()


def _internal(app, path):
    """Call one of this server's own routes with the caller's cookies, so its sign-in checks still apply."""
    with app.test_client() as c:
        r = c.get(path, headers={"Cookie": request.headers.get("Cookie", "")})
        return r.status_code, (r.get_json(silent=True) or {})


def _right_now(b, now):
    ctx = b.get("context") or {}
    mins = now.hour * 60 + now.minute
    today, tomorrow = now.date().isoformat(), (now.date() + timedelta(days=1)).isoformat()
    items = []

    # Next train on the usual route
    tr = ctx.get("trains") or {}
    deps = tr.get("departures") or []
    to = (tr.get("to") or "").lower()
    if deps and now.hour < 21:
        going = [d for d in deps if to and to.split()[-1] in (d.get("destination") or "").lower()] or deps
        d = going[0]
        status = d.get("status") or ""
        items.append({"kind": "train", "when": d.get("departs", ""),
                      "title": f"Next train to {tr.get('to') or d.get('destination')}",
                      "detail": f"From {tr.get('from')}. {status}.".strip() if status else f"From {tr.get('from')}."})

    # What's left today: the kids' clubs and the calendar
    for r in ctx.get("recurring") or []:
        t = _clock(r.get("time"))
        if r.get("weekday") == now.weekday() and t is not None and t > mins:
            leave = _hhmm(max(t - 20, 0))
            who = r.get("child")
            items.append({"kind": "event", "when": _hhmm(t),
                          "title": f"{who + ' ' if who else ''}{(r.get('activity') or '').lower()}".strip().capitalize(),
                          "detail": f"{(r.get('location') or '').split(',')[0]}. Leave around {leave}.".lstrip(". ")})
    for e in b.get("calendar") or ctx.get("calendar") or []:
        t = _clock(e.get("start"))
        if e.get("date") == today and t is not None and t > mins:
            items.append({"kind": "event", "when": _hhmm(t), "title": _tidy(e.get("title")), "detail": e.get("location") or ""})

    # Evening: the first thing tomorrow
    if now.hour >= 17:
        firsts = []
        for e in b.get("calendar") or []:
            t = _clock(e.get("start"))
            if e.get("date") == tomorrow and t is not None:
                firsts.append((t, _tidy(e.get("title"))))
        for r in ctx.get("recurring") or []:
            t = _clock(r.get("time"))
            if r.get("weekday") == (now.weekday() + 1) % 7 and t is not None:
                firsts.append((t, f"{r.get('child', '')} {(r.get('activity') or '').lower()}".strip()))
        if firsts:
            t, title = sorted(firsts)[0]
            pack = ((b.get("tomorrow_data") or {}).get("packing") or [])
            extra = pack[0]["text"].split(" —")[0].split(" -")[0] if pack else ""
            items.append({"kind": "tomorrow", "when": "Tomorrow " + _hhmm(t), "title": title,
                          "detail": f"Take: {extra.lower()}." if extra else ""})

    # Morning: rain today
    if now.hour < 12:
        for f in ((ctx.get("weather") or {}).get("forecast_7day") or [])[:1]:
            if (f.get("rain_chance") or 0) >= 60:
                items.append({"kind": "weather", "when": "Today", "title": f"{f.get('desc')}, take an umbrella",
                              "detail": f"{f.get('rain_chance')}% chance of rain, up to {f.get('high')}°C."})

    if ctx.get("bin_day"):
        bd = ctx["bin_day"]
        items.append({"kind": "bin", "when": "Bins", "title": bd if isinstance(bd, str) else "Bin day", "detail": ""})
    for s in ((ctx.get("school") or {}).get("upcoming") or [])[:1]:
        items.append({"kind": "school", "when": s.get("date", "")[5:] or "School", "title": s.get("title") or s.get("summary") or "",
                      "detail": s.get("child") or ""})

    trains = [i for i in items if i["kind"] == "train"]
    events = sorted([i for i in items if i["kind"] == "event"], key=lambda i: _clock(i["when"]) or 0)
    rest = [i for i in items if i["kind"] not in ("train", "event")]
    return (trains[:1] + events[:2] + rest)[:3]


def _patterns(recs, week, today):
    out = []
    receipts = [r for r in recs if r["kind"] == "receipt" and r.get("shop_date")]

    # Fuel rhythm
    fuel_days = sorted({r["shop_date"] for r in receipts
                        if "fuel" in (r["category"] or "").lower() or FUEL_WORDS.search(r["merchant"] + " " + r["text"][:200])})
    if len(fuel_days) >= 3:
        ds = [date.fromisoformat(d) for d in fuel_days[-8:]]
        gaps = [(b - a).days for a, b in zip(ds, ds[1:]) if (b - a).days > 1]
        if gaps:
            gap = round(median(gaps))
            last = ds[-1]
            due = last + timedelta(days=gap)
            when = "today" if due == today else ("overdue" if due < today else f"around {due.day} {due.strftime('%b')}")
            out.append({"kind": "fuel", "title": f"Fuel due {when}",
                        "detail": f"You fill up about every {gap} days. Last time was {last.day} {last.strftime('%b')}."})

    # This week against last week (from the app's own weekly summary)
    if week.get("status") == "ok" and week.get("total") is not None:
        total, prev, pct = week.get("total"), week.get("previous_total"), week.get("change_pct")
        buckets = sorted((week.get("buckets") or {}).items(), key=lambda x: -x[1])
        top = f" Most of it: {buckets[0][0].lower()}, £{buckets[0][1]:.2f}." if buckets else ""
        if prev and pct is not None:
            direction = "up" if pct > 0 else "down"
            out.append({"kind": "spend", "title": f"£{total:.2f} this week, {direction} {abs(pct)}%",
                        "detail": f"Against £{prev:.2f} the week before.{top}"})
        else:
            out.append({"kind": "spend", "title": f"£{total:.2f} this week", "detail": top.strip()})

    # Usual shop on a given day
    cutoff = (today - timedelta(days=120)).isoformat()
    visits = []
    for r in receipts:
        if r["shop_date"] < cutoff:
            continue
        name = next((g for g in GROCERS if g.lower() in r["merchant"].lower()), None)
        if name:
            visits.append((name.replace("Marks", "M&S").replace("Sainsbury", "Sainsbury's"),
                           date.fromisoformat(r["shop_date"]).weekday()))
    if visits:
        (shop, wd), n = Counter(visits).most_common(1)[0]
        if n >= 3 and n >= 0.4 * sum(1 for s, _ in visits if s == shop):
            soon = "tomorrow" if (today.weekday() + 1) % 7 == wd else ("today" if today.weekday() == wd else "")
            out.append({"kind": "shop", "title": f"{shop} on {DAYS[wd]}s",
                        "detail": f"{n} of your last {shop} shops were on a {DAYS[wd]}." + (f" That's {soon}." if soon else "")})
    return out


def register_factory_now(app):
    @app.route("/api/factory/me/now", methods=["GET"])
    def factory_me_now():
        from miru_auth import session_phone
        from factory_ask import _records
        phone = session_phone()
        if not phone:
            return jsonify({"error": "Sign in first"}), 401
        pc = re.sub(r"[^A-Z0-9]", "", (request.args.get("pc") or "").upper())[:8]
        key = (phone, pc)
        hit = _cache.get(key)
        if hit and time.time() - hit[0] < CACHE_SECONDS and not request.args.get("fresh"):
            return jsonify(hit[1])

        now = datetime.now(LONDON)
        brief, week = {}, {}
        try:
            st, tok = _internal(app, f"/api/user-token?phone=%2B{phone.lstrip('+')}")
            token = tok.get("token") if st == 200 else None
            if token:
                _, brief = _internal(app, f"/api/home/brief?token={token}&pc={pc}")
                _, week = _internal(app, f"/api/v2/receipts/summary?token={token}&period=week")
        except Exception as e:
            print(f"[factory-now] brief failed: {type(e).__name__}: {str(e)[:120]}")
        try:
            recs = _records(f"whatsapp:{phone}")
        except Exception:
            recs = []

        out = {
            "now": _right_now(brief, now) if brief else [],
            "patterns": _patterns(recs, week, now.date()),
            "brief": brief.get("brief") or "",
            "time_mode": brief.get("time_mode") or ("morning" if now.hour < 12 else "afternoon" if now.hour < 17 else "evening"),
            "at": now.strftime("%H:%M"),
        }
        _cache[key] = (time.time(), out)
        return jsonify(out)
