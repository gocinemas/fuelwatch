"""Ask Miru from the Factory page (humanagency.co/factory, Personal tab).

  POST /api/factory/me/ask   {"question": "When did I last fill petrol?"}
  -> {"answer": "...", "sources": [{"id", "merchant", "shop_date", "total"}]}

Signed-in users only (same cookie as /api/factory/me/spend). Answers come only from
that person's own receipts in wa_saves. The question text is never logged.
CORS for humanagency.co is handled by miru_auth for every /api/factory/me/ path.
"""
import json
import os
import re
import time
from datetime import date

from flask import jsonify, request

MODEL = "claude-sonnet-5-5"
MAX_RECORDS = 50
_rate = {}  # phone -> [timestamps]

STOP = {"the", "and", "did", "when", "what", "how", "much", "last", "time", "was", "were", "for", "from",
        "with", "this", "that", "have", "has", "had", "buy", "bought", "get", "got", "spend", "spent",
        "my", "i", "a", "an", "of", "on", "in", "at", "to", "is", "it", "do", "does", "where", "which",
        "month", "week", "year", "ago", "recent", "recently", "latest", "any", "some"}
SYNONYMS = {
    "petrol": ["fuel", "petrol", "diesel", "unleaded", "shell", "bp", "esso", "texaco", "jet", "gulf", "pump"],
    "fuel": ["fuel", "petrol", "diesel", "unleaded", "shell", "bp", "esso", "texaco", "jet", "gulf", "pump"],
    "diesel": ["fuel", "diesel", "pump"],
    "beer": ["beer", "lager", "ale", "ipa", "stout", "cider", "asahi", "kirin", "sapporo", "tsingtao", "singha", "san miguel", "kronenbourg", "estrella", "madri", "coors", "pilsner", "tiger", "cerveza", "btl", "cans", "peroni", "corona", "heineken", "stella",
             "budweiser", "guinness", "carlsberg", "birra", "moretti", "kingfisher", "cobra", "camden", "brewdog"],
    "wine": ["wine", "prosecco", "champagne", "merlot", "rioja", "sauvignon", "pinot", "malbec"],
    "coffee": ["coffee", "costa", "starbucks", "pret", "nero", "latte", "cappuccino", "flat white"],
    "eating": ["eating out", "dining", "restaurant", "cafe", "takeaway"],
    "groceries": ["groceries", "tesco", "sainsbury", "asda", "aldi", "lidl", "waitrose", "morrisons", "m&s"],
}


def _sb():
    import library
    return library._sb()


def _amount(text):
    for pat in (r'Amount Due:\s*£?([\d,]+\.?\d{0,2})', r'Total:\s*£?([\d,]+\.?\d{0,2})',
                r'TOTAL:\s*£?([\d,]+\.?\d{0,2})', r'£([\d,]+\.?\d{0,2})'):
        m = re.search(pat, text or "")
        if m:
            try:
                return round(float(m.group(1).replace(",", "")), 2)
            except ValueError:
                pass
    return None


def _shop_date(summary, created):
    m = re.search(r'(?:^|\n)\s*DATE:\s*(.+?)(?:\n|$)', summary or "", re.IGNORECASE)
    if m:
        raw = m.group(1).strip()
        from datetime import datetime
        for fmt in ("%d/%m/%Y", "%d/%m/%y", "%Y-%m-%d", "%d-%m-%Y", "%d %b %Y", "%d %B %Y"):
            try:
                return datetime.strptime(raw, fmt).strftime("%Y-%m-%d")
            except ValueError:
                pass
    return (created or "")[:10] or None


def _records(from_number):
    """Receipts (titles starting 🧾) and clippings (photos, links, notes) the person saved, newest first."""
    rows = (_sb().table("wa_saves").select("id,title,summary,category,created_at,url")
            .eq("from_number", from_number)
            .order("created_at", desc=True).limit(500).execute().data or [])
    out = []
    for r in rows:
        raw_title = r.get("title") or ""
        kind = "receipt" if raw_title.startswith("🧾") else "clipping"
        summary = r.get("summary") or ""
        created = r.get("created_at") or ""
        out.append({
            "id": r.get("id"),
            "kind": kind,
            "merchant": raw_title.replace("🧾", "").strip(),
            "shop_date": _shop_date(summary, created) if kind == "receipt" else (created[:10] or None),
            "saved": created[:16].replace("T", " "),
            "category": (r.get("category") or "").strip(),
            "total": _amount(summary + " " + raw_title) if kind == "receipt" else None,
            "text": re.sub(r"\s+", " ", summary)[:900],
            "photo": "twilio.com" in (r.get("url") or ""),
        })
    return out


def _algolia_ids(terms, from_number):
    """Record ids Algolia finds for these words, best first. Typo-tolerant, so till codes like
    'MORETTI 660ML' or a misspelt question still match. Empty list if Algolia isn't available."""
    if not terms or not from_number:
        return []
    import library
    clean = from_number.replace("whatsapp:", "").strip()
    q = " ".join(list(terms)[:20])
    base = {"hitsPerPage": 50, "optionalWords": q, "attributesToRetrieve": ["objectID"], "attributesToHighlight": []}
    try:
        idx = library._saves_idx()
    except Exception as e:
        print(f"[factory-ask] algolia unavailable: {type(e).__name__}: {str(e)[:120]}")
        return []
    for params in ({**base, "filters": f'from_number:"{clean}" OR from_number:"whatsapp:{clean}"'}, base):
        try:
            hits = idx.search(q, params).get("hits", [])
            if hits:
                # Without the owner filter, _pick only boosts ids that are in this person's own records
                return [h.get("objectID") for h in hits if h.get("objectID")]
        except Exception as e:
            print(f"[factory-ask] algolia search failed ({'filtered' if 'filters' in params else 'unfiltered'}): {type(e).__name__}: {str(e)[:160]}")
    return []


def _pick(records, question, from_number=None):
    words = [w for w in re.findall(r"[a-z0-9&']+", question.lower()) if len(w) > 2 and w not in STOP]
    terms = set(words)
    for w in words:
        terms.update(SYNONYMS.get(w, []))
    if not terms:
        return records[:MAX_RECORDS]
    # Algolia's matches count as strong hits; the word match below still runs as a safety net
    boost = {rid: 3 for rid in _algolia_ids(terms, from_number)}
    if from_number:
        print(f"[factory-ask] algolia matches: {len(boost)}, in your records: {sum(1 for r in records if r.get('id') in boost)}")
    scored = []
    for i, r in enumerate(records):
        hay = f"{r['merchant']} {r['category']} {r['text']}".lower()
        s = sum(1 for t in terms if t in hay) + boost.get(r.get("id"), 0)
        if s:
            scored.append((s, -i, r))
    if not scored:
        return records[:MAX_RECORDS]
    scored.sort(reverse=True)
    picked = [r for _, _, r in scored[:MAX_RECORDS - 20]]
    # Always add the newest receipts too: an item may be a brand or till code the word list doesn't know
    seen = {id(r) for r in picked}
    picked += [r for r in records[:40] if id(r) not in seen][:MAX_RECORDS - len(picked)]
    picked.sort(key=lambda r: (r["shop_date"] or "", r["saved"]), reverse=True)
    return picked


def _school_records(wa):
    """School emails Miru has read (last 30 days and the next 60), shaped like receipts so Ask can use them."""
    import school_service
    events = school_service._get_events(wa, days_ahead=60, days_back=30)
    profiles = {}
    try:
        for p in (_sb().table("school_profiles").select("id,child_name,school_name").eq("from_number", wa).execute().data or []):
            profiles[p["id"]] = p
    except Exception:
        pass
    out = []
    for e in sorted(events, key=lambda e: e.get("event_date") or "", reverse=True)[:30]:
        prof = profiles.get(e.get("profile_id"), {})
        action = (e.get("action_needed") or "").strip()
        bits = [e.get("event_title") or "School message"]
        if action and not action.lower().startswith("see school email"):
            bits.append("action: " + action)
        if e.get("deadline"):
            bits.append("deadline " + str(e["deadline"])[:10])
        out.append({"id": e.get("id"), "kind": "school", "shop_date": (e.get("event_date") or "")[:10] or None,
                    "saved": (e.get("created_at") or "")[:16], "merchant": " ".join(x for x in (
                        prof.get("child_name") or e.get("child_name") or "", prof.get("school_name") or e.get("school_name") or "") if x) or "School",
                    "category": "school", "total": None, "text": "; ".join(bits)})
    return out


def _ask_llm(question, recs):
    if not os.environ.get("ANTHROPIC_API_KEY"):
        return None
    lines = [f"[{i}] {r['kind']} | date {r['shop_date'] or '?'} | saved {r['saved']} UTC | {r['merchant']} | "
             f"{r['category'] or '-'} | {'£%.2f' % r['total'] if r['total'] is not None else '-'} | {r['text']}"
             for i, r in enumerate(recs)]
    system = ("You answer questions about one person's own records: shopping receipts, school messages (kind "
              "'school': events, actions and deadlines from their children's school emails; the date is the event date), and clippings (photos, "
              "links and notes they sent to Miru, e.g. a photo of a drink or a meal, described in words). 'Saved' "
              "is when they sent it, so a clipping saved this evening is something they had or saw this evening. "
              "Read time words generously: 'this week' means the last 7 days, 'recently' the last 30 days, 'last night' or 'this evening' by the saved time. A photo of a drink or a meal means they had it, so say so plainly. "
              f"Today is {date.today().strftime('%A %d %B %Y')}. Use ONLY the records given. Answer in one or two "
              "plain sentences, including the date and the shop or place, and the amount when it helps. If the "
              "answer isn't there, say \"I can't find that in what you've shared with Miru.\" For school questions like 'anything I need to do', "
              "list items with an action or a deadline from today on; if there are none, say nothing needs doing and mention the next school event. Never guess. Receipt items are often till "
              "abbreviations (e.g. 'CRNA EXT 4X330', 'PERONI NASTRO'): read them as the product they stand for. "
              "For a list, keep it short and complete. Reply as JSON: "
              '{"answer": "...", "used": [receipt numbers you relied on, most relevant first]}')
    from anthropic import Anthropic
    response = Anthropic().messages.create(
        model=MODEL,
        max_tokens=1000,
        system=system,
        messages=[{"role": "user", "content": "Records:\n" + "\n".join(lines) + f"\n\nQuestion: {question}"}],
        timeout=45,
    )
    content = "".join(b.text for b in response.content if getattr(b, "type", "") == "text").strip()
    content = re.sub(r"^```(?:json)?\s*|\s*```$", "", content.strip()).strip()
    m = re.search(r"\{.*\}", content, re.S)
    if m:
        try:
            d = json.loads(m.group(0))
            if isinstance(d, dict) and d.get("answer"):
                return d
        except ValueError:
            pass
    # Broken or cut-off JSON: pull the answer text out rather than showing raw JSON
    m = re.search(r'"answer"\s*:\s*"((?:[^"\\]|\\.)*)', content, re.S)
    if m:
        try:
            ans = json.loads('"' + m.group(1) + '"').strip()
        except ValueError:
            ans = m.group(1).replace('\\"', '"').strip()
        if not ans or ans[-1] not in ".!?":
            return None  # cut off mid-sentence: the caller retries with fewer receipts
        nums = [int(n) for n in re.findall(r"\d+", content[m.end():])][:3]
        return {"answer": ans, "used": nums}
    if content and not content.lstrip().startswith("{"):
        return {"answer": content, "used": []}
    return None


def register_factory_ask(app):
    from factory_now import register_factory_now
    register_factory_now(app)

    @app.route("/api/factory/me/summary", methods=["GET"])
    def factory_me_summary():
        """This month's spend by category and shop, plus the latest things saved. Fixed rules, no AI."""
        from miru_auth import session_phone
        phone = session_phone()
        if not phone:
            return jsonify({"error": "Sign in first"}), 401
        try:
            recs = _records(f"whatsapp:{phone}")
        except Exception:
            return jsonify({"error": "Couldn't read your records right now."}), 503
        month = date.today().strftime("%Y-%m")
        this = [r for r in recs if r["kind"] == "receipt" and (r["shop_date"] or "").startswith(month) and r["total"]]
        cats, shops = {}, {}
        for r in this:
            c = r["category"] or "Other"
            cats[c] = round(cats.get(c, 0) + r["total"], 2)
            m = re.sub(r"\s*\(.*?\)|\s+(?:—|-)\s+.*$", "", r["merchant"]).strip() or r["merchant"]
            shops[m] = round(shops.get(m, 0) + r["total"], 2)
        top = lambda d, n: [{"name": k, "total": v} for k, v in sorted(d.items(), key=lambda x: -x[1])[:n]]
        recent = [{k: r.get(k) for k in ("id", "kind", "merchant", "shop_date", "saved", "category", "total", "photo")} for r in recs[:15]]
        from datetime import timedelta
        today = date.today()
        days = []
        for back in range(6, -1, -1):
            d = (today - timedelta(days=back)).isoformat()
            day_recs = [r for r in recs if (r["shop_date"] if r["kind"] == "receipt" else r["saved"][:10]) == d]
            days.append({"date": d, "spend": round(sum(r["total"] or 0 for r in day_recs if r["kind"] == "receipt"), 2),
                         "receipts": sum(1 for r in day_recs if r["kind"] == "receipt"),
                         "clippings": sum(1 for r in day_recs if r["kind"] == "clipping")})
        return jsonify({"month": date.today().strftime("%B %Y"), "count": len(this),
                        "total": round(sum(r["total"] for r in this), 2),
                        "by_category": top(cats, 8), "by_shop": top(shops, 6), "recent": recent, "days": days})

    @app.route("/api/factory/me/photo/<rid>", methods=["GET"])
    def factory_me_photo(rid):
        """A photo you sent Miru, fetched from WhatsApp's store for you only."""
        from flask import Response
        from miru_auth import session_phone
        phone = session_phone()
        if not phone or not re.fullmatch(r"[0-9a-fA-F-]{8,40}", rid or ""):
            return ("", 404)
        rows = (_sb().table("wa_saves").select("url").eq("id", rid)
                .in_("from_number", [f"whatsapp:{phone}", phone]).limit(1).execute().data or [])
        url = (rows[0].get("url") or "") if rows else ""
        if "twilio.com" not in url:
            return ("", 404)
        try:
            r = requests.get(url, auth=(os.environ.get("TWILIO_ACCOUNT_SID", ""), os.environ.get("TWILIO_AUTH_TOKEN", "")), timeout=15)
        except Exception:
            return ("", 502)
        if r.status_code != 200 or not r.headers.get("Content-Type", "").startswith("image/"):
            return ("", 404)
        return Response(r.content, mimetype=r.headers["Content-Type"], headers={"Cache-Control": "private, max-age=86400"})

    @app.route("/api/factory/me/reindex", methods=["POST"])
    def factory_me_reindex():
        """Copy the signed-in person's own saves into Algolia (the same fields saves_sync writes)."""
        from miru_auth import session_phone
        phone = session_phone()
        if not phone:
            return jsonify({"error": "Sign in first"}), 401
        import library
        rows = (_sb().table("wa_saves").select("id,from_number,title,summary,url,status,created_at")
                .in_("from_number", [f"whatsapp:{phone}", phone]).order("created_at", desc=True)
                .limit(2000).execute().data or [])
        objs = [{"objectID": r["id"], "from_number": r.get("from_number", ""), "title": r.get("title", ""),
                 "summary": r.get("summary", ""), "url": r.get("url", ""), "status": r.get("status", "pending"),
                 "created_at": r.get("created_at", "")} for r in rows if r.get("id")]
        try:
            idx = library._saves_idx()
            # Let searches be limited to one person (filterOnly keeps phone numbers out of facet counts)
            idx.set_settings({"attributesForFaceting": ["filterOnly(from_number)"], "searchableAttributes": ["title", "summary"]})
            for i in range(0, len(objs), 500):
                idx.save_objects(objs[i:i + 500])
        except Exception as e:
            return jsonify({"error": f"Algolia: {type(e).__name__}: {str(e)[:160]}"}), 502
        return jsonify({"indexed": len(objs)})

    @app.route("/api/factory/me/ask", methods=["POST"])
    def factory_me_ask():
        from miru_auth import session_phone
        phone = session_phone()
        if not phone:
            return jsonify({"error": "Sign in first"}), 401
        now = time.time()
        hits = [t for t in _rate.get(phone, []) if now - t < 3600]
        if len(hits) >= 40:
            return jsonify({"error": "That's a lot of questions. Try again in a bit."}), 429
        _rate[phone] = hits + [now]

        question = ((request.get_json(silent=True) or {}).get("question") or "").strip()[:300]
        if len(question) < 3:
            return jsonify({"error": "Ask a question."}), 400
        try:
            recs = _records(f"whatsapp:{phone}")
        except Exception:
            app.logger.warning("[factory-ask] couldn't load receipts")
            return jsonify({"error": "Couldn't read your receipts right now."}), 503
        if not recs and not _school_records(f"whatsapp:{phone}"):
            return jsonify({"answer": "You haven't saved anything with Miru yet. Send it a receipt or a photo on WhatsApp and ask again.", "sources": []})
        picked = _pick(recs, question, f"whatsapp:{phone}")
        try:
            school = _school_records(f"whatsapp:{phone}")
        except Exception as e:
            app.logger.warning(f"[factory-ask] school: {e}")
            school = []
        if school:
            q = question.lower()
            schoolish = re.search(r"school|teacher|trip|club|uniform|homework|term|class|form|pay|parents|assembly|inset|holiday", q)
            picked = (school + picked[:20]) if schoolish else (picked + school[:10])
        res = None
        for recs_try in (picked, picked[:12]):
            try:
                res = _ask_llm(question, recs_try)
            except Exception as e:
                app.logger.warning(f"[factory-ask] Claude call failed ({len(recs_try)} records): {type(e).__name__}: {str(e)[:200]}")
                res = None
            if res and res.get("answer"):
                picked = recs_try
                break
        if not res or not res.get("answer"):
            return jsonify({"error": "Miru couldn't answer that right now. Try again in a minute."}), 502
        used = [i for i in (res.get("used") or []) if isinstance(i, int) and 0 <= i < len(picked)][:3]
        sources = [{k: picked[i][k] for k in ("id", "kind", "merchant", "shop_date", "total")} for i in used]
        return jsonify({"answer": str(res["answer"])[:500], "sources": sources})
