"""Daily health check: Miru tests itself and tells the owner on WhatsApp if anything is broken.

Why: agents fail quietly. On 30 Nov 2026 Ask Miru stopped because the Anthropic credit ran out,
and nothing said so. This checks the things that matter every morning and messages the owner.

Checks
  database     Supabase answers a simple read
  claude       the Anthropic key works and has credit (one tiny Haiku call)
  reminders    the 15-minute reminders job has fired in the last 40 minutes
  briefs       every morning brief that's switched on went out today (checked after 08:00)
  ask_miru     (Mondays, or ?evals=1) a fixed set of questions about the owner's own records,
               each with a known answer, to catch Ask Miru getting worse after a change

Schedule: 08:15 London every day (scheduler_init.py). Sends a WhatsApp only when something
fails, plus a short "all fine" on Mondays so you know the checker itself is alive.

Env
  HEALTH_ALERT_PHONE   owner's number, e.g. +447700900123. No number = check runs, nothing sent.
  CRON_SECRET          to view the result: GET /cron/health?key=...   (&evals=1, &send=1)
"""
import os
import time
from datetime import datetime
from zoneinfo import ZoneInfo

from flask import jsonify, request

UK = ZoneInfo("Europe/London")
_hooks = {"send_wa": None}

# Questions about the owner's records whose answers won't change. Add to this as you go.
ASK_EVALS = [
    ("What beer did I buy at Tesco Addlestone on 8 November?", ["kirin"]),
    ("What did I pay for fuel at Morrisons Woking on 26 November?", ["76.41"]),
    ("What beer did I have on the evening of 28 November?", ["lunar haze"]),
    ("What did I order at Café Nova on 28 November?", ["shakshuka"]),
    ("What did I buy at the Bagshot Waitrose on 1 November that was beer?", ["moretti"]),
]


def _sb():
    import library
    return library._sb()


def check_database():
    _sb().table("ma_details").select("id").limit(1).execute()
    return True, "Answering"


def check_claude():
    if not os.environ.get("ANTHROPIC_API_KEY"):
        return False, "No Anthropic key set"
    import anthropic
    try:
        anthropic.Anthropic().messages.create(model="claude-haiku-4-5-20251001", max_tokens=1,
                                              messages=[{"role": "user", "content": "ok"}], timeout=20)
        return True, "Key works"
    except Exception as e:
        msg = str(e)
        if "credit balance" in msg.lower():
            return False, "Out of credit. Ask Miru and the shelf check are down. Top up at platform.claude.com"
        return False, f"Claude error: {type(e).__name__}"


def check_reminders(now):
    import factory_reminders
    last = factory_reminders.LAST_RUN.get("at")
    if not last:
        # Just restarted: give it a chance rather than crying wolf
        return True, "Not run since the last restart"
    mins = (now - last).total_seconds() / 60
    return (mins < 40, f"Last ran {int(mins)} min ago" if mins < 40 else f"Hasn't run for {int(mins)} minutes")


def check_briefs(now):
    if now.strftime("%H:%M") < "08:00":
        return True, "Too early to check"
    rows = _sb().table("ma_details").select("device_id,data").eq("type", "morning_brief_prefs").execute().data or []
    on = [r for r in rows if (r.get("data") or {}).get("enabled")]
    missed = []
    for r in on:
        d = r.get("data") or {}
        if (d.get("time") or "07:30") > now.strftime("%H:%M"):
            continue
        last = str(d.get("last_sent") or "")[:10]
        if last != datetime.utcnow().strftime("%Y-%m-%d"):
            missed.append(str(r.get("device_id", ""))[-4:])
    if missed:
        return False, f"{len(missed)} of {len(on)} morning briefs not sent today (ending {', '.join(missed)})"
    return True, f"All {len(on)} sent today"


def check_ask_miru(phone):
    if not phone:
        return True, "Skipped: no HEALTH_ALERT_PHONE"
    from factory_ask import _records, _pick, _ask_llm
    recs = _records(f"whatsapp:{phone}")
    fails = []
    for q, expect in ASK_EVALS:
        try:
            res = _ask_llm(q, _pick(recs, q, f"whatsapp:{phone}")) or {}
        except Exception:
            res = {}
        ans = str(res.get("answer") or "").lower()
        if not any(e in ans for e in expect):
            fails.append(q)
    if fails:
        return False, f"{len(ASK_EVALS) - len(fails)} of {len(ASK_EVALS)} right. Wrong: " + " | ".join(fails)
    return True, f"All {len(ASK_EVALS)} answers right"


def run_health(evals=None, send=True):
    now = datetime.now(UK)
    phone = os.environ.get("HEALTH_ALERT_PHONE", "").strip()
    if evals is None:
        evals = now.weekday() == 0  # Mondays
    checks = [("Database", lambda: check_database()), ("Claude", check_claude),
              ("Reminders job", lambda: check_reminders(now)), ("Morning briefs", lambda: check_briefs(now))]
    if evals:
        checks.append(("Ask Miru answers", lambda: check_ask_miru(phone)))
    results = []
    for name, fn in checks:
        t = time.time()
        try:
            ok, note = fn()
        except Exception as e:
            ok, note = False, f"Check itself failed: {type(e).__name__}"
        results.append({"check": name, "ok": bool(ok), "note": note, "secs": round(time.time() - t, 1)})
    bad = [r for r in results if not r["ok"]]
    text = None
    if bad:
        text = "⚠️ Miru health check\n\n" + "\n".join(f"❌ {r['check']}: {r['note']}" for r in bad)
        text += "\n\n" + "\n".join(f"✅ {r['check']}" for r in results if r["ok"])
    elif now.weekday() == 0:
        text = "✅ Miru weekly check: all fine.\n" + "\n".join(f"• {r['check']}: {r['note']}" for r in results)
    sent = False
    if send and text and phone and _hooks["send_wa"]:
        try:
            _hooks["send_wa"](f"whatsapp:{phone}", text)
            sent = True
        except Exception as e:
            print(f"[health] couldn't send alert: {e}")
    if bad:
        print(f"[health] {len(bad)} problem(s): " + "; ".join(f"{r['check']}: {r['note']}" for r in bad))
    return {"at": now.isoformat(timespec="seconds"), "ok": not bad, "results": results, "message": text, "sent": sent}


def run_scheduled():
    try:
        run_health()
    except Exception as e:
        print(f"[health] run failed: {e}")


def register_factory_health(app, send_wa):
    _hooks["send_wa"] = send_wa

    @app.route("/cron/health", methods=["GET"])
    def cron_health():
        secret = os.environ.get("CRON_SECRET", "")
        if not secret or request.args.get("key", "") != secret:
            return jsonify({"error": "Unauthorized"}), 401
        return jsonify(run_health(evals=request.args.get("evals") == "1", send=request.args.get("send") == "1"))
