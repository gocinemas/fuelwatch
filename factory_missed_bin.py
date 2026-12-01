"""Missed bin agent. One click on "Bins not emptied?" runs every step Miru can do itself:

  1. Which collection   from the person's saved bin address (factory_reminders), via the council's checker
  2. Timing rules       Runnymede: after 4pm on collection day, within 24 hours (Friday -> Monday 4pm)
  3. Disruption check   reads the council's service disruption page; if the street is listed, no report needed
  4. Prepare            address, bin, date and "out by 6am, lid shut", ready to paste; also sent on WhatsApp
  5. Hand over          the council form. Runnymede needs a OneAccount sign-in, which only the person can do
  6. Follow up          two working days later asks on WhatsApp; if not collected, sends a complaint to send

  POST /api/factory/me/missed-bin {bin?}   signed in. Returns {steps:[{key,status,title,detail}], pack, form_url}
  run_followups(now)                        called by factory_reminders.run_scheduled every 15 minutes

Storage: ma_details type "missed_bin", device_id "wa:+44...", data {bin, date, address, followup_at, state}.
WhatsApp replies "BINS DONE" / "BINS STILL" are caught here (Twilio-signed) before the normal handler.
"""
import re
from datetime import date, datetime, time, timedelta
from zoneinfo import ZoneInfo

import requests
from flask import jsonify, request

UK = ZoneInfo("Europe/London")
TYPE = "missed_bin"
UA = "Miru-missed-bin/1.0 (humanagency.co)"
RUNNYMEDE = "E07000212"
COUNCILS = {
    RUNNYMEDE: {
        "name": "Runnymede",
        "form": "https://www.runnymede.gov.uk/xfp/form/148",
        "disruption": "https://www.runnymede.gov.uk/recycling-waste/collection-reports",
        "after": time(16, 0),         # report after 4pm on collection day
        "window_hours": 24,           # within 24 hours, Friday rolls to Monday 4pm
        "return_days": 2,             # "we aim to return within two working days"
        "phone": "01932 838383 (weekdays 9am to 4pm)",
        "sign_in": "OneAccount",
    }
}
_hooks = {"send_wa": None}


def _sb():
    import library
    return library._sb()


def _get(device_id, typ):
    rows = (_sb().table("ma_details").select("id,device_id,data").eq("type", typ)
            .eq("device_id", device_id).limit(1).execute().data or [])
    return rows[0] if rows else None


def _save(device_id, data):
    row = _get(device_id, TYPE)
    if row:
        _sb().table("ma_details").update({"data": data}).eq("id", row["id"]).execute()
    else:
        _sb().table("ma_details").insert({"device_id": device_id, "type": TYPE, "data": data}).execute()


def _add_working_days(d, n):
    while n > 0:
        d += timedelta(days=1)
        if d.weekday() < 5:
            n -= 1
    return d


def _deadline(coll_day, rules):
    """When reporting closes: 24 hours after the 4pm opening, Friday rolls to Monday."""
    opens = datetime.combine(coll_day, rules["after"], UK)
    closes = opens + timedelta(hours=rules["window_hours"])
    if coll_day.weekday() == 4:
        closes = datetime.combine(coll_day + timedelta(days=3), rules["after"], UK)
    return opens, closes


def _street(label):
    """'12 Example Road, Longcross, KT16 0XX' -> 'Example Road'."""
    first = (label or "").split(",")[0]
    return re.sub(r"^\s*(flat\s+\w+\s+)?[\d\w/-]*\d[\w/-]*\s+", "", first, flags=re.I).strip() or first.strip()


def _disruption(url, street, bin_name):
    """Streets the council lists as disrupted, grouped under bin-type headings."""
    try:
        html = requests.get(url, headers={"User-Agent": UA}, timeout=15).text
    except requests.RequestException:
        return None
    text = re.sub(r"<[^>]+>", "\n", html)
    text = re.sub(r"\n\s*\n+", "\n", text)
    if not street:
        return {"listed": False, "checked": True}
    hit = re.search(re.escape(street), text, flags=re.I)
    if not hit:
        return {"listed": False, "checked": True}
    before = text[:hit.start()].lower()
    kinds = {k: before.rfind(k) for k in ("recycling", "garden", "refuse", "rubbish", "food", "general")}
    nearest = max(kinds, key=kinds.get) if any(v >= 0 for v in kinds.values()) else ""
    same_bin = not bin_name or not nearest or nearest in bin_name.lower() or \
        (nearest in ("refuse", "rubbish", "general") and any(w in bin_name.lower() for w in ("refuse", "rubbish", "general")))
    return {"listed": same_bin, "checked": True, "kind": nearest}


def run_agent(phone, bin_choice=None, now=None):
    import bins_lookup
    from factory_reminders import _get as rem_get
    now = now or datetime.now(UK)
    today = now.date()
    steps, pack = [], None
    def step(key, status, title, detail=""):
        steps.append({"key": key, "status": status, "title": title, "detail": detail})

    row = rem_get("wa:" + phone)
    b = ((row or {}).get("data") or {}).get("bins") or {}
    if not b.get("postcode") or not b.get("uprn"):
        step("address", "need", "I need your bin address first",
             "Set your bin day in Miru once (postcode and house) and I'll do the rest.")
        return {"steps": steps, "need": "bins"}
    council = bins_lookup.resolve_council(b["postcode"]) or {}
    rules = COUNCILS.get(council.get("code"))

    # 1. Which collection
    body, code = bins_lookup.dates_for(b["postcode"], b["uprn"])
    colls = (body.get("collections") or []) if code == 200 else []
    window = {(today - timedelta(days=k)).isoformat() for k in range(0, 4)}
    recent = sorted([c for c in colls if c.get("date") in window], key=lambda c: c["date"], reverse=True)
    if bin_choice:
        recent = [c for c in recent if bin_choice.lower() in c["bin"].lower()] or \
                 [{"bin": bin_choice, "date": today.isoformat()}]
    if not recent:
        future = [c for c in colls if c.get("date", "") > today.isoformat()]
        nxt = ", ".join(f"{c['bin']} on {date.fromisoformat(c['date']).strftime('%a %d %b')}" for c in future[:2])
        step("collection", "stop", "No collection was due today or yesterday",
             f"Your next collections: {nxt}." if nxt else "I couldn't read your collection days from the council.")
        return {"steps": steps}
    c = recent[0]
    coll_day = date.fromisoformat(c["date"])
    step("collection", "done", f"{c['bin']} was due {coll_day.strftime('%A %d %B')}", b.get("label", ""))

    if not rules:
        link = bins_lookup.council_link(council.get("code"), b["postcode"])
        step("rules", "info", f"{council.get('name') or 'Your council'} isn't connected yet",
             "I'll give you their page. Most councils want reports after 4pm and within a day or two.")
        pack = _pack(b, c, coll_day)
        step("prepare", "done", "Your report is ready to paste", pack)
        step("handover", "you", "Report it on your council's site", link)
        return {"steps": steps, "pack": pack, "form_url": link}

    # 2. Timing
    opens, closes = _deadline(coll_day, rules)
    if now < opens:
        step("timing", "wait", f"Too early: crews can come until {opens.strftime('%-I%p').lower()}",
             f"I'll check again at {opens.strftime('%-I:%M%p').lower()} and message you if it's still not emptied.")
        _save("wa:" + phone, {"bin": c["bin"], "date": c["date"], "address": b.get("label", ""),
                              "state": "wait", "recheck_at": opens.isoformat()})
        return {"steps": steps}
    if now > closes:
        later = [x for x in colls if x.get("bin") == c["bin"] and x.get("date", "") > today.isoformat()]
        step("timing", "stop", "Too late to report this one",
             f"{rules['name']} took reports until {closes.strftime('%a')} {closes.strftime('%-I%p').lower()}. "
             + (f"Next {c['bin'].lower()} collection: {date.fromisoformat(later[0]['date']).strftime('%a %d %b')}." if later else ""))
        return {"steps": steps}
    step("timing", "done", "Inside the reporting window", f"Open until {closes.strftime('%a')} {closes.strftime('%-I%p').lower()}.")

    # 3. Disruption page
    street = _street(b.get("label", ""))
    d = _disruption(rules["disruption"], street, c["bin"])
    if d is None:
        step("disruption", "info", "Couldn't read the disruption page", "Reporting anyway is fine.")
    elif d["listed"]:
        step("disruption", "stop", f"{street} is already on the council's disruption list",
             "They know. No need to report. Leave the bin out and they'll come back.")
        return {"steps": steps}
    else:
        step("disruption", "done", f"{street or 'Your street'} isn't on the disruption list", "So it's worth reporting.")

    # 4. Prepare and 5. Hand over
    pack = _pack(b, c, coll_day)
    step("prepare", "done", "Your report is ready to paste", pack)
    step("handover", "you", f"Sign in to {rules['sign_in']} and submit",
         f"About a minute. Or phone {rules['phone']}.")

    # 6. Follow up
    follow = datetime.combine(_add_working_days(coll_day, rules["return_days"]), time(18, 0), UK)
    _save("wa:" + phone, {"bin": c["bin"], "date": c["date"], "address": b.get("label", ""),
                          "state": "reported", "followup_at": follow.isoformat(), "council": rules["name"]})
    step("followup", "scheduled", f"I'll check in {follow.strftime('%A')} evening",
         "If they haven't come back, I'll give you a complaint ready to send.")
    if _hooks["send_wa"]:
        try:
            _hooks["send_wa"]("whatsapp:" + phone,
                              f"🗑️ *Missed bin: ready to report*\n\n{pack}\n\nForm: {rules['form']}\n"
                              f"Sign in with {rules['sign_in']}, paste the above, submit.\n\n"
                              f"I'll check in {follow.strftime('%A')} evening.")
        except Exception as e:
            print(f"[missed-bin] whatsapp failed: {type(e).__name__}")
    return {"steps": steps, "pack": pack, "form_url": rules["form"]}


def _pack(b, c, coll_day):
    return (f"Address: {b.get('label', '')}\n"
            f"Bin: {c['bin']}\n"
            f"Collection day: {coll_day.strftime('%A %d %B %Y')}\n"
            f"The bin was out by 6am with the lid shut, and it wasn't emptied.")


def run_followups(now=None):
    """Every 15 minutes: re-check 'too early' ones after 4pm, and ask if the crew came back."""
    if not _hooks["send_wa"]:
        return 0
    now = now or datetime.now(UK)
    sent = 0
    rows = _sb().table("ma_details").select("id,device_id,data").eq("type", TYPE).execute().data or []
    for r in rows:
        dd, phone = dict(r.get("data") or {}), r["device_id"][3:]
        try:
            if dd.get("state") == "wait" and dd.get("recheck_at") and now >= datetime.fromisoformat(dd["recheck_at"]):
                _hooks["send_wa"]("whatsapp:" + phone,
                                  f"🗑️ It's after 4pm. Is your {dd['bin'].lower()} still not emptied?\n"
                                  "Open humanagency.co/miru and tap *Bins not emptied?* and I'll get your report ready.")
                dd["state"] = "asked"
            elif dd.get("state") == "reported" and dd.get("followup_at") and now >= datetime.fromisoformat(dd["followup_at"]):
                _hooks["send_wa"]("whatsapp:" + phone,
                                  f"🗑️ Did {dd.get('council', 'the council')} come back for your {dd['bin'].lower()}?\n"
                                  "Reply *BINS DONE* or *BINS STILL*.")
                dd["state"] = "asked_back"
            else:
                continue
            _sb().table("ma_details").update({"data": dd}).eq("id", r["id"]).execute()
            sent += 1
        except Exception as e:
            print(f"[missed-bin] follow-up {phone[-3:]}: {type(e).__name__}")
    return sent


def _reply_hook():
    """Catch 'BINS DONE' / 'BINS STILL' from WhatsApp. Everything else goes to the normal handler."""
    if request.method != "POST" or not request.form:
        return None
    sender, body = request.form.get("From", ""), (request.form.get("Body") or "").strip().lower()
    if not sender.startswith("whatsapp:") or body not in ("bins done", "bins still"):
        return None
    from miru_join import _twilio_ok, _twiml
    from miru_auth import normalise_phone
    if not _twilio_ok():
        return None
    phone = normalise_phone(sender.replace("whatsapp:", ""))
    row = _get("wa:" + phone, TYPE)
    if not row:
        return None
    dd = dict(row.get("data") or {})
    if body == "bins done":
        _sb().table("ma_details").delete().eq("id", row["id"]).execute()
        return _twiml("Good. Sorted. 🗑️")
    rules = next((v for v in COUNCILS.values() if v["name"] == dd.get("council")), None)
    dd["state"] = "complaint"
    _sb().table("ma_details").update({"data": dd}).eq("id", row["id"]).execute()
    day = date.fromisoformat(dd["date"]).strftime("%A %d %B")
    return _twiml(
        "Here's a complaint you can send. Copy it into the council's contact form"
        + (f", or phone {rules['phone']}" if rules else "") + ":\n\n"
        f"Hello, my {dd['bin'].lower()} at {dd.get('address', 'my address')} was due on {day}. "
        "It was out by 6am with the lid shut and wasn't emptied. I reported it the same day, "
        "and it still hasn't been collected. Please can you arrange a collection and let me know when. Thank you.")


def register_missed_bin(app, send_wa):
    _hooks["send_wa"] = send_wa
    app.before_request(_reply_hook)
    from miru_auth import session_phone

    @app.route("/api/factory/me/missed-bin", methods=["POST"])
    def factory_me_missed_bin():
        phone = session_phone()
        if not phone:
            return jsonify({"error": "Sign in first"}), 401
        body = request.get_json(silent=True) or {}
        try:
            return jsonify(run_agent(phone, (body.get("bin") or "").strip()[:40] or None))
        except Exception as e:
            print(f"[missed-bin] {type(e).__name__}: {str(e)[:160]}")
            return jsonify({"error": "Something went wrong. Try again."}), 500
