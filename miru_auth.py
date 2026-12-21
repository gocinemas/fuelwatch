"""Code-based sign-in for Miru.

Flow:
  1. POST /api/auth/request-code  {phone}        -> WhatsApp code (3 per phone per hour)
  2. POST /api/auth/verify        {phone, code}  -> 30-day session cookie
  3. GET  /api/auth/me                           -> phone (masked) if signed in
  4. POST /api/auth/logout                       -> clears the session

Codes and session tokens are stored only as SHA-256 hashes.
Tables (create in Supabase, see auth_tables.sql): auth_codes, auth_sessions.
"""
import hashlib
import hmac
import os
import re
import secrets
from datetime import datetime, timedelta, timezone

from flask import jsonify, make_response, request

CODE_TTL_MIN = 10
CODE_MAX_PER_HOUR = 3
CODE_MAX_ATTEMPTS = 5
SESSION_DAYS = 30
COOKIE_NAME = "miru_session"
WA_FROM = "whatsapp:+447488883378"  # Miru's WhatsApp number (same as the morning brief)


def _now():
    return datetime.now(timezone.utc)


def _pepper():
    # Secret used to hash codes and tokens. Set AUTH_PEPPER on Railway.
    return os.environ.get("AUTH_PEPPER", "") or os.environ.get("CRON_SECRET", "") or "miru-auth"


def _hash(value: str) -> str:
    return hmac.new(_pepper().encode(), value.encode(), hashlib.sha256).hexdigest()


def normalise_phone(raw: str) -> str:
    """Return +44... for UK numbers, or "" if it doesn't look like a phone number."""
    s = re.sub(r"[^\d+]", "", (raw or "").replace("whatsapp:", ""))
    if s.startswith("00"):
        s = "+" + s[2:]
    if s.startswith("0") and len(s) >= 10:
        s = "+44" + s[1:]
    if not s.startswith("+"):
        s = "+" + s
    return s if re.fullmatch(r"\+\d{10,15}", s) else ""


def _mask(phone: str) -> str:
    return phone[:4] + " ••• ••" + phone[-2:] if phone else ""


def _sb():
    import library  # the existing Supabase helper module (imported as `lib` in sms_service)
    return library._sb()


_IP_CODES = {}  # ip -> [timestamps]; stops one connection asking for codes to many numbers
IP_MAX_PER_HOUR = 10


def _ip_allows_code() -> bool:
    ip = (request.headers.get("X-Forwarded-For", "").split(",")[0].strip() or request.remote_addr or "?")
    now = _now().timestamp()
    hits = [t for t in _IP_CODES.get(ip, []) if now - t < 3600]
    if len(hits) >= IP_MAX_PER_HOUR:
        _IP_CODES[ip] = hits
        return False
    hits.append(now)
    _IP_CODES[ip] = hits
    if len(_IP_CODES) > 5000:  # keep memory small
        for k in [k for k, v in _IP_CODES.items() if not v or now - v[-1] > 3600]:
            _IP_CODES.pop(k, None)
    return True


def _send_code_whatsapp(phone: str, code: str) -> bool:
    from twilio.rest import Client
    sid = os.environ.get("TWILIO_ACCOUNT_SID", "")
    token = os.environ.get("TWILIO_AUTH_TOKEN", "")
    if not sid or not token:
        return False
    sender = os.environ.get("TWILIO_WHATSAPP_FROM", "").strip() or WA_FROM
    if not sender.startswith("whatsapp:"):
        sender = "whatsapp:" + sender.lstrip("+").join(["+", ""]) if False else "whatsapp:" + (sender if sender.startswith("+") else "+" + sender)
    client = Client(sid, token)
    tpl = os.environ.get("TWILIO_CODE_TEMPLATE_SID", "").strip()
    if tpl:  # approved template: needed when the person hasn't messaged us in the last 24 hours
        import json
        client.messages.create(from_=sender, to=f"whatsapp:{phone}", content_sid=tpl,
                               content_variables=json.dumps({"1": code}))
    else:
        client.messages.create(
            from_=sender,
            to=f"whatsapp:{phone}",
            body=f"Your Miru sign-in code is {code}. It expires in {CODE_TTL_MIN} minutes. If you didn't ask for it, ignore this message.",
        )
    return True


def session_phone():
    """Phone number of the signed-in user, or None. Other routes can call this."""
    raw = request.cookies.get(COOKIE_NAME, "")
    if not raw:
        return None
    try:
        rows = (_sb().table("auth_sessions").select("phone,expires_at")
                .eq("token_hash", _hash(raw)).limit(1).execute().data or [])
    except Exception:
        return None
    if not rows:
        return None
    exp = datetime.fromisoformat(rows[0]["expires_at"].replace("Z", "+00:00"))
    return rows[0]["phone"] if exp > _now() else None


FACTORY_ORIGIN = "https://humanagency.co"
CROSS_SITE_PATHS = ("/api/auth/", "/api/factory/me/")


def _cors_for_factory(resp):
    """Let the Factory page (humanagency.co) use the sign-in cookie. Only that origin is allowed."""
    if request.path.startswith(CROSS_SITE_PATHS) and request.headers.get("Origin", "") == FACTORY_ORIGIN:
        resp.headers["Access-Control-Allow-Origin"] = FACTORY_ORIGIN
        resp.headers["Access-Control-Allow-Credentials"] = "true"
        resp.headers["Access-Control-Allow-Headers"] = "Content-Type"
        resp.headers["Access-Control-Allow-Methods"] = "GET, POST, OPTIONS"
        resp.headers["Vary"] = "Origin"
    return resp


# --- Identity guard -----------------------------------------------------------
# Many older routes take the user's phone number as proof of who they are
# (?phone=, ?from_number=, ?wa=, ?token=+44..., X-User-Phone header), and
# /api/user-token hands out a saves token for any phone. That let anyone who
# knew a number read that person's data. This guard runs before every request:
# a request that names a phone must come from someone signed in as that phone.
# Long saves tokens (the ones in Miru's WhatsApp links) still work as before.

PHONE_PARAMS = ("phone", "from_number", "wa", "whatsapp", "user_phone", "number", "token", "pin")
PHONE_HEADERS = ("X-User-Phone",)
GUARD_SKIP = ("/api/auth/",)
GUARD_EXTRA_PATHS = ("/saves-login", "/api/user-token")
LEGACY_PHONE_COOKIE = "miru_saves_phone"


def _looks_like_phone(value: str) -> str:
    v = (value or "").strip()
    if not v or not re.fullmatch(r"(whatsapp:)?\+?[\d\s\-()]{10,20}", v):
        return ""
    return normalise_phone(v)


def _claimed_phones():
    claims = []
    for k in PHONE_PARAMS:
        for v in request.args.getlist(k):
            p = _looks_like_phone(v)
            if p:
                claims.append((k, p))
    for h in PHONE_HEADERS:
        p = _looks_like_phone(request.headers.get(h, ""))
        if p:
            claims.append((h, p))
    if request.path.startswith(GUARD_EXTRA_PATHS) and request.method == "POST":
        for k in PHONE_PARAMS:
            p = _looks_like_phone(request.form.get(k, ""))
            if p:
                claims.append((k, p))
    return claims


def _identity_guard():
    path = request.path or ""
    if request.method == "OPTIONS" or path.startswith(GUARD_SKIP):
        return None
    if not (path.startswith("/api/") or path.startswith(GUARD_EXTRA_PATHS)):
        return None

    # An old plain cookie holding a phone number is not proof. Hide it unless it matches the session.
    legacy = request.cookies.get(LEGACY_PHONE_COOKIE)
    me = None
    if legacy:
        me = session_phone()
        if not me or normalise_phone(legacy) != me:
            from werkzeug.datastructures import ImmutableMultiDict
            request.cookies = ImmutableMultiDict(
                [(k, v) for k, v in request.cookies.items(multi=True) if k != LEGACY_PHONE_COOKIE])

    claims = _claimed_phones()
    if not claims:
        return None
    if me is None:
        me = session_phone()
    if me and all(p == me for _, p in claims):
        return None

    print(f"[identity-guard] blocked {request.method} {path} "
          f"(claims via {','.join(sorted({k for k, _ in claims}))}, signed_in={bool(me)})")
    if path.startswith("/api/"):
        return jsonify({"error": "sign_in_required", "signin": True,
                        "message": "Sign in with the code Miru sends you on WhatsApp."}), 401
    return make_response("Please sign in with the code Miru sends you on WhatsApp.", 401)


def register_auth(app):
    app.after_request(_cors_for_factory)
    app.before_request(_identity_guard)
    from miru_join import register_join
    register_join(app)

    # Words that usually mean a school email wants something from a parent
    _SCHOOL_ACTION_WORDS = (
        "due", "deadline", "closing", "return by", "submit", "payment", "pay ", "£",
        "permission", "consent", "sign", "form", "bring", "rsvp", "reply", "book",
        "closed", "inset", "urgent", "required", "trip", "uniform", "kit",
    )

    def _school_importance(e, today):
        """(important, reason): does this school message need the parent this week?

        A message matters when it has an action word AND its date (deadline or
        event date) falls in the next 7 days, or it has a deadline in the next
        7 days, or it was received in the last 7 days and asks for something.
        Rule-based on purpose: no API cost, and easy to explain to a parent.
        """
        from datetime import date as _date
        text = f"{e.get('event_title') or ''} {e.get('description') or ''}".lower()
        has_word = any(w in text for w in _SCHOOL_ACTION_WORDS)

        def _d(v):
            try:
                return _date.fromisoformat(str(v or "")[:10])
            except ValueError:
                return None

        deadline = _d(e.get("deadline"))
        event = _d(e.get("event_date"))
        received = _d((e.get("created_at") or "")[:10])
        week = timedelta(days=7)

        if deadline and today <= deadline <= today + week:
            return True, "Due this week"
        if has_word and event and today <= event <= today + week:
            return True, "On this week and needs you"
        if has_word and received and today - week <= received <= today:
            return True, "Asks you to do something"
        return False, ""

    @app.route("/api/factory/me/messages", methods=["GET"])
    def factory_me_messages():
        phone = session_phone()
        if not phone:
            return jsonify({"error": "Sign in first"}), 401
        try:
            import school_service  # already loaded by the app
            events = school_service._get_events(f"whatsapp:{phone}", days_ahead=0, days_back=10)
        except Exception as e:
            app.logger.warning(f"[me/messages] {e}")
            return jsonify({"error": "Could not load messages"}), 500
        # Newest first, up to 40, with the action and deadline when the email had one
        # The child and school live on the profile, not on each message
        wa = f"whatsapp:{phone}"
        profiles = {}
        try:
            for p in (_sb().table("school_profiles").select("id,child_name,school_name")
                      .eq("from_number", wa).execute().data or []):
                profiles[p["id"]] = p
        except Exception as e:
            app.logger.warning(f"[me/messages] profiles: {e}")
        items = sorted(events, key=lambda e: e.get("event_date") or e.get("created_at") or "", reverse=True)[:40]
        def _action(a):
            a = (a or "").strip()
            return "" if a.lower().startswith("see school email") else a
        today = datetime.now(timezone.utc).date()
        out = []
        for e in items:
            prof = profiles.get(e.get("profile_id"), {})
            important, reason = _school_importance(e, today)
            out.append({
                "title": e.get("event_title"),
                "date": e.get("event_date") or (e.get("created_at") or "")[:10],
                "child": prof.get("child_name") or e.get("child_name") or "Other",
                "school": prof.get("school_name") or e.get("school_name") or "",
                "action": _action(e.get("action_needed")),
                "deadline": e.get("deadline") or "",
                "important": important,
                "reason": reason,
            })
        # Things that matter this week first, then by date
        out.sort(key=lambda m: not m["important"])  # stable: keeps date order within each group
        return jsonify({"messages": out, "important_count": sum(1 for m in out if m["important"])})

    @app.route("/api/auth/request-code", methods=["POST"])
    def auth_request_code():
        body = request.get_json(force=True, silent=True) or {}
        phone = normalise_phone(body.get("phone", ""))
        if not phone:
            return jsonify({"error": "Enter a UK mobile number, for example 07700 900123."}), 400
        if not _ip_allows_code():
            return jsonify({"error": "Too many requests from this connection. Try again in an hour."}), 429
        try:
            since = (_now() - timedelta(hours=1)).isoformat()
            recent = (_sb().table("auth_codes").select("id").eq("phone", phone)
                      .gte("created_at", since).execute().data or [])
            if len(recent) >= CODE_MAX_PER_HOUR:
                return jsonify({"error": "Too many codes requested. Try again in an hour."}), 429
            code = f"{secrets.randbelow(1000000):06d}"
            _sb().table("auth_codes").insert({
                "phone": phone,
                "code_hash": _hash(phone + ":" + code),
                "attempts": 0,
                "used": False,
                "expires_at": (_now() + timedelta(minutes=CODE_TTL_MIN)).isoformat(),
            }).execute()
            if not _send_code_whatsapp(phone, code):
                return jsonify({"error": "Sign-in is not set up yet. Try again later."}), 503
        except Exception as e:
            app.logger.warning(f"[auth] request-code failed: {e}")
            return jsonify({"error": "Could not send a code. Try again."}), 500
        return jsonify({"ok": True, "sent_to": _mask(phone)})

    @app.route("/api/auth/verify", methods=["POST"])
    def auth_verify():
        body = request.get_json(force=True, silent=True) or {}
        phone = normalise_phone(body.get("phone", ""))
        code = re.sub(r"\D", "", str(body.get("code", "")))
        if not phone or len(code) != 6:
            return jsonify({"error": "Enter the six-digit code."}), 400
        try:
            rows = (_sb().table("auth_codes").select("id,code_hash,attempts,expires_at,used")
                    .eq("phone", phone).eq("used", False).order("created_at", desc=True)
                    .limit(1).execute().data or [])
            if not rows:
                return jsonify({"error": "That code has expired. Request a new one."}), 400
            row = rows[0]
            exp = datetime.fromisoformat(row["expires_at"].replace("Z", "+00:00"))
            if exp <= _now():
                return jsonify({"error": "That code has expired. Request a new one."}), 400
            if row["attempts"] >= CODE_MAX_ATTEMPTS:
                return jsonify({"error": "Too many wrong attempts. Request a new code."}), 429
            if not hmac.compare_digest(row["code_hash"], _hash(phone + ":" + code)):
                _sb().table("auth_codes").update({"attempts": row["attempts"] + 1}).eq("id", row["id"]).execute()
                return jsonify({"error": "That code is not right."}), 400
            _sb().table("auth_codes").update({"used": True}).eq("id", row["id"]).execute()
            token = secrets.token_urlsafe(32)
            _sb().table("auth_sessions").insert({
                "token_hash": _hash(token),
                "phone": phone,
                "expires_at": (_now() + timedelta(days=SESSION_DAYS)).isoformat(),
            }).execute()
        except Exception as e:
            app.logger.warning(f"[auth] verify failed: {e}")
            return jsonify({"error": "Could not sign you in. Try again."}), 500
        resp = make_response(jsonify({"ok": True, "phone": _mask(phone)}))
        resp.set_cookie(COOKIE_NAME, token, max_age=SESSION_DAYS * 86400,
                        httponly=True, secure=True, samesite="Lax", path="/")
        return resp

    @app.route("/api/auth/me", methods=["GET"])
    def auth_me():
        phone = session_phone()
        return jsonify({"signed_in": bool(phone), "phone": _mask(phone) if phone else None})

    @app.route("/api/auth/logout", methods=["POST"])
    def auth_logout():
        raw = request.cookies.get(COOKIE_NAME, "")
        if raw:
            try:
                _sb().table("auth_sessions").delete().eq("token_hash", _hash(raw)).execute()
            except Exception:
                pass
        resp = make_response(jsonify({"ok": True}))
        resp.delete_cookie(COOKIE_NAME, path="/")
        return resp
