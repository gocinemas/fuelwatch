"""Join Miru by messaging it first on WhatsApp.

WhatsApp only lets Miru send a normal message to someone who has messaged it in the last 24 hours,
so a brand-new person can't receive a sign-in code. Instead they message Miru:

  1. POST /api/auth/join/start                 -> {code: "4K7P2Q", secret, wa_link, expires_in}
     The page shows the code (and a QR on a laptop). Only this browser holds the secret.
  2. The person sends "Hi Miru, link me: 4K7P2Q" on WhatsApp. A before_request hook catches that one
     message (checking Twilio's signature, so the sender can't be faked), records who sent it, and
     replies with TwiML. Every other WhatsApp message carries on to the normal handler untouched.
  3. POST /api/auth/join/check {code, secret}  -> while waiting: {waiting: true}
                                                 once sent:    {ok: true, phone: masked} + session cookie

Rows live in the existing auth_codes table: phone "join:<CODE>" while waiting, then
"joined:<CODE>|<+44...>" once claimed. code_hash holds the hash of the browser's secret.
"""
import os
import re
import secrets
from datetime import datetime, timedelta
from xml.sax.saxutils import escape

from flask import Response, jsonify, make_response, request

from miru_auth import (COOKIE_NAME, SESSION_DAYS, WA_FROM, _hash, _mask, _now, _sb,
                       normalise_phone)

JOIN_TTL_MIN = 15
ALPHABET = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789"  # no 0/O or 1/I
LINK_RE = re.compile(r"\blink\s*me\b\W*([A-Z2-9]{6})\b", re.I)
_starts = {}


def _expired(iso):
    try:
        return datetime.fromisoformat(str(iso).replace("Z", "+00:00")) <= _now()
    except Exception:
        return True


def _twiml(text):
    return Response(f'<?xml version="1.0" encoding="UTF-8"?><Response><Message>{escape(text)}</Message></Response>',
                    mimetype="text/xml")


def _twilio_ok():
    token = os.environ.get("TWILIO_AUTH_TOKEN", "")
    sig = request.headers.get("X-Twilio-Signature", "")
    if not token or not sig:
        return False
    try:
        from twilio.request_validator import RequestValidator
        v = RequestValidator(token)
        url = request.url
        # Railway terminates TLS, so the URL Flask sees may say http while Twilio signed https.
        variants = {url, url.replace("http://", "https://", 1)}
        return any(v.validate(u, request.form.to_dict(), sig) for u in variants)
    except Exception:
        return False


def _claim_from_whatsapp():
    """before_request: handle 'link me: CODE' from WhatsApp, leave everything else alone."""
    if request.method != "POST" or not request.form:
        return None
    sender = request.form.get("From", "")
    body = request.form.get("Body", "") or ""
    if not sender.startswith("whatsapp:"):
        return None
    m = LINK_RE.search(body)
    if not m and not re.fullmatch(r"\s*sign\s*out\s*[.!]?\s*", body, re.I):
        return None
    if not _twilio_ok():
        print("[join] link message without a valid Twilio signature, ignored")
        return None
    phone = normalise_phone(sender.replace("whatsapp:", ""))
    if not m:
        try:
            _sb().table("auth_sessions").delete().eq("phone", phone).execute()
        except Exception as e:
            print(f"[join] sign out failed: {type(e).__name__}")
            return _twiml("I couldn't sign you out just now. Try again in a minute.")
        print(f"[join] signed out every browser for {_mask(phone)}")
        return _twiml("Done. You're signed out on every browser. Your saved receipts and messages are untouched.")
    code = m.group(1).upper()
    try:
        rows = (_sb().table("auth_codes").select("id,expires_at,used")
                .eq("phone", f"join:{code}").eq("used", False).limit(1).execute().data or [])
        if not rows or _expired(rows[0]["expires_at"]):
            return _twiml("That link code has expired. Open humanagency.co/miru and tap \"Say hi to Miru\" again.")
        _sb().table("auth_codes").update({"phone": f"joined:{code}|{phone}"}).eq("id", rows[0]["id"]).execute()
    except Exception as e:
        print(f"[join] claim failed: {type(e).__name__}: {str(e)[:120]}")
        return _twiml("Something went wrong linking you. Try again in a minute.")
    print(f"[join] linked a browser for {_mask(phone)}")
    return _twiml("You're in. Your page on humanagency.co/miru is signing you in now.\n\n"
                  "Send me a receipt, a school email or a question any time.\n\n"
                  "Not you? Reply SIGN OUT and I'll sign out every browser.")


def register_join(app):
    app.before_request(_claim_from_whatsapp)

    @app.route("/api/auth/join/start", methods=["POST"])
    def join_start():
        ip = (request.headers.get("X-Forwarded-For") or request.remote_addr or "").split(",")[0].strip()
        now = _now()
        recent = [t for t in _starts.get(ip, []) if (now - t).total_seconds() < 3600]
        if len(recent) >= 20:
            return jsonify({"error": "Too many tries. Wait a little and try again."}), 429
        _starts[ip] = recent + [now]
        code = "".join(secrets.choice(ALPHABET) for _ in range(6))
        secret = secrets.token_urlsafe(24)
        try:
            _sb().table("auth_codes").insert({
                "phone": f"join:{code}", "code_hash": _hash(secret), "attempts": 0, "used": False,
                "expires_at": (now + timedelta(minutes=JOIN_TTL_MIN)).isoformat(),
            }).execute()
        except Exception as e:
            app.logger.warning(f"[join] start failed: {e}")
            return jsonify({"error": "Could not start. Try again."}), 500
        sender = os.environ.get("TWILIO_WHATSAPP_FROM", "").strip() or WA_FROM
        number = sender.replace("whatsapp:", "").strip().lstrip("+")
        text = f"Hi Miru, link me: {code}"
        sandbox = number == "14155238886"
        return jsonify({"code": code, "secret": secret, "number": "+" + number, "text": text,
                        "sandbox": sandbox,
                        "sandbox_join": "join hearing-never" if sandbox else "",
                        "wa_link": f"https://wa.me/{number}?text={text.replace(' ', '%20').replace(':', '%3A')}",
                        "expires_in": JOIN_TTL_MIN * 60})

    @app.route("/api/auth/join/check", methods=["POST"])
    def join_check():
        body = request.get_json(force=True, silent=True) or {}
        code = re.sub(r"[^A-Z2-9]", "", str(body.get("code", "")).upper())[:6]
        secret = str(body.get("secret", ""))
        if len(code) != 6 or not secret:
            return jsonify({"error": "Missing code."}), 400
        try:
            rows = (_sb().table("auth_codes").select("id,phone,code_hash,expires_at,used")
                    .like("phone", f"join%:{code}%").eq("used", False).limit(2).execute().data or [])
        except Exception as e:
            app.logger.warning(f"[join] check failed: {e}")
            return jsonify({"error": "Could not check. Try again."}), 500
        row = next((r for r in rows if secrets.compare_digest(r["code_hash"], _hash(secret))), None)
        if not row or _expired(row["expires_at"]):
            return jsonify({"error": "That code has expired. Start again."}), 410
        if not row["phone"].startswith("joined:"):
            return jsonify({"waiting": True})
        phone = row["phone"].split("|", 1)[1]
        token = secrets.token_urlsafe(32)
        try:
            _sb().table("auth_codes").update({"used": True}).eq("id", row["id"]).execute()
            _sb().table("auth_sessions").insert({
                "token_hash": _hash(token), "phone": phone,
                "expires_at": (_now() + timedelta(days=SESSION_DAYS)).isoformat(),
            }).execute()
        except Exception as e:
            app.logger.warning(f"[join] session failed: {e}")
            return jsonify({"error": "Could not sign you in. Try again."}), 500
        resp = make_response(jsonify({"ok": True, "phone": _mask(phone)}))
        resp.set_cookie(COOKIE_NAME, token, max_age=SESSION_DAYS * 86400,
                        httponly=True, secure=True, samesite="Lax", path="/")
        return resp
