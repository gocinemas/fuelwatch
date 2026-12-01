"""Pilot: Gmail can only be connected by addresses on Google's test list (until Google verifies Miru).
POST /api/factory/me/gmail-access {email}  signed in. Saves the request and WhatsApps the owner to add it.
POST /cron/gmail-access-added?key=CRON_SECRET&email=...  tells the person it's ready (owner runs this after adding).
"""
import os
import re
from datetime import datetime, timezone

from flask import jsonify, request

TYPE = "gmail_access_request"
_hooks = {"send_wa": None}


def _sb():
    import library
    return library._sb()


def register_gmail_access(app, send_wa):
    _hooks["send_wa"] = send_wa
    from miru_auth import session_phone, _mask

    @app.route("/api/factory/me/gmail-access", methods=["POST"])
    def factory_me_gmail_access():
        phone = session_phone()
        if not phone:
            return jsonify({"error": "Sign in first"}), 401
        email = str((request.get_json(silent=True) or {}).get("email", "")).strip().lower()[:120]
        if not re.fullmatch(r"[^@\s]+@(gmail|googlemail)\.com", email):
            return jsonify({"error": "Enter a Gmail address, like name@gmail.com."}), 400
        dev = "wa:" + phone
        try:
            rows = _sb().table("ma_details").select("id").eq("type", TYPE).eq("device_id", dev).limit(1).execute().data or []
            data = {"email": email, "asked_at": datetime.now(timezone.utc).isoformat(), "state": "waiting"}
            if rows:
                _sb().table("ma_details").update({"data": data}).eq("id", rows[0]["id"]).execute()
            else:
                _sb().table("ma_details").insert({"device_id": dev, "type": TYPE, "data": data}).execute()
        except Exception as e:
            print(f"[gmail-access] save failed: {type(e).__name__}")
            return jsonify({"error": "Couldn't save that. Try again."}), 500
        owner = os.environ.get("HEALTH_ALERT_PHONE", "")
        if owner and _hooks["send_wa"]:
            try:
                _hooks["send_wa"]("whatsapp:" + owner,
                                  f"📬 Gmail access request from {_mask(phone)}: {email}\n"
                                  "Add it in Google Cloud > OAuth consent screen > Audience > Test users.")
            except Exception:
                pass
        return jsonify({"ok": True})

    @app.route("/cron/gmail-access-added", methods=["POST", "GET"])
    def gmail_access_added():
        if request.args.get("key") != os.environ.get("CRON_SECRET", "x-unset"):
            return jsonify({"error": "forbidden"}), 403
        email = (request.args.get("email") or "").strip().lower()
        rows = _sb().table("ma_details").select("id,device_id,data").eq("type", TYPE).execute().data or []
        hit = [r for r in rows if (r.get("data") or {}).get("email") == email]
        for r in hit:
            d = dict(r["data"]); d["state"] = "added"
            _sb().table("ma_details").update({"data": d}).eq("id", r["id"]).execute()
            if _hooks["send_wa"]:
                _hooks["send_wa"]("whatsapp:" + r["device_id"][3:],
                                  "✅ Gmail is ready for you. Open humanagency.co/miru and tap *Connect Gmail*.")
        return jsonify({"told": len(hit)})
