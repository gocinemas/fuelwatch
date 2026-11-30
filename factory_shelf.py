"""AI shelf check for Intel: when shoppers ask AI assistants for a recommendation in a category,
does the brand get named, how high, and who gets named instead?

  POST /api/factory/shelf-check   {brand, category?, market}
       -> {brand, category, market, tools[], questions[], answers[], share, by_tool[], rivals[], ran_at}

How it works:
  1. Claude writes six questions a shopper would ask about the category, none naming any brand
     ("What's the best ice cream to buy in a UK supermarket?").
  2. Each AI tool we hold a key for answers each question, the way it normally would
     (same tools and keys as the Answer Audit in factory_answers.py).
  3. Claude reads every answer and lists the brands it recommends, in the order given.
  4. Share = how many answers named the brand. Also: where it came in the list, and which rivals
     were named most. Nothing is guessed: a brand counts only if the answer actually names it.

Costs are capped: 10 checks per hour per visitor, SHELF_CHECK_DAILY_CAP a day
(default 20), and a 24-hour cache. Each check is saved in ma_details, type="factory_shelf_check",
so the same brand can be compared month to month.
"""
import json
import os
import re
import time
import uuid
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

from flask import jsonify, request

from factory_answers import tools_on
from factory_business import FACTORY_ORIGIN

TYPE = "factory_shelf_check"
PATH = "/api/factory/shelf-check"
MODEL = os.getenv("SHELF_CHECK_MODEL", "claude-sonnet-5-5")
DAILY_CAP = int(os.getenv("SHELF_CHECK_DAILY_CAP", "20") or 20)
CACHE_SECONDS = 24 * 3600
N_QUESTIONS = 6

_recent, _day, _cache = {}, {"date": "", "count": 0}, {}


def _sb():
    import library
    return library._sb()


def _claude_json(system, user, max_tokens=2000):
    import anthropic
    client = anthropic.Anthropic(api_key=os.getenv("ANTHROPIC_API_KEY"))
    r = client.messages.create(model=MODEL, max_tokens=max_tokens, system=system, messages=[{"role": "user", "content": user}])
    text = "".join(getattr(b, "text", "") for b in r.content)
    m = re.search(r"\{.*\}", text, re.S)
    return json.loads(m.group(0)) if m else {}


def make_questions(brand, category, market):
    d = _claude_json(
        "You write the questions ordinary shoppers type into AI assistants when choosing what to buy. "
        f"Write exactly {N_QUESTIONS} short, natural questions for the {market} market about the category given. "
        "Never name any brand, shop or product line. Mix them: best overall, best value, a specific need "
        "(e.g. healthier, for kids, vegan, for a gift), a comparison of types, and where to buy. "
        'Reply with JSON only: {"category": "the category in a few plain words", "questions": ["..."]}',
        f"Brand (to work out the category only, never mention it): {brand}\nCategory, if given: {category or 'work it out from the brand'}")
    qs = [q.strip() for q in d.get("questions", []) if isinstance(q, str) and q.strip()]
    # Belt and braces: drop any question that leaks the brand name
    qs = [q for q in qs if brand.lower() not in q.lower()][:N_QUESTIONS]
    if len(qs) < 3:
        raise ValueError("We couldn't work out the category. Add it, e.g. 'ice cream' or 'tea'.")
    return (d.get("category") or category or "").strip()[:60], qs


def extract_brands(brand, items):
    """For each answer, the brands it recommends in order, and whether the target brand is one of them."""
    listing = "\n\n".join(f"[{x['id']}] {x['answer'] or '(no answer)'}" for x in items)
    d = _claude_json(
        "You read answers that AI assistants gave shoppers, and list the brands each answer names as options "
        "to buy, in the order they appear. Use brand names, not shops (Tesco, Amazon) unless the shop's own "
        "label is recommended (e.g. 'Tesco Finest'). Merge spellings of the same brand. "
        "If the target is itself a shop or supermarket, list the shops named instead. "
        "Say whether the target brand (or one of its own product lines) is among them. Only count what the "
        "answer actually says. "
        'Reply with JSON only: {"answers": [{"id": "...", "brands": ["..."], "target_named": true|false, "target_position": 1-based position or null}]}',
        f"Target brand: {brand}\n\nAnswers:\n\n{listing}", max_tokens=4000)
    return {a.get("id"): a for a in d.get("answers", []) if a.get("id")}


def run_check(brand, category, market):
    tools = tools_on()
    cat, questions = make_questions(brand, category, market)
    jobs = [{"id": f"q{i}-{tkey}", "q": i, "question": q, "tool": tname, "fn": fn}
            for i, q in enumerate(questions) for tkey, tname, fn in tools]

    def one(job):
        try:
            text, _links = job["fn"](job["question"], market)
            return text, None
        except Exception as e:
            print(f"[shelf-check] {job['tool']} failed: {e}")
            return "", "error"

    with ThreadPoolExecutor(max_workers=6) as pool:
        for job, (text, err) in zip(jobs, pool.map(one, jobs)):
            job.update(answer=text, error=err)
    got = [j for j in jobs if not j["error"] and j["answer"]]
    found = extract_brands(brand, got) if got else {}

    answers, rivals, by_tool = [], Counter(), {}
    target = brand.lower()
    for j in jobs:
        f = found.get(j["id"], {})
        brands = [str(b).strip() for b in f.get("brands", []) if str(b).strip()][:12]
        named = bool(f.get("target_named")) if j["id"] in found else False
        pos = f.get("target_position") if named and isinstance(f.get("target_position"), int) else None
        answered = not j["error"] and bool(j["answer"])
        answers.append({"question": j["question"], "tool": j["tool"], "answer": j["answer"], "answered": answered,
                        "brands": brands, "named": named, "position": pos})
        for b in brands:
            if target not in b.lower() and b.lower() not in target:
                rivals[b] += 1
        t = by_tool.setdefault(j["tool"], {"tool": j["tool"], "asked": 0, "named": 0, "positions": []})
        if answered:
            t["asked"] += 1
            t["named"] += named
            if pos:
                t["positions"].append(pos)
    for t in by_tool.values():
        p = t.pop("positions")
        t["avg_position"] = round(sum(p) / len(p), 1) if p else None
    asked = sum(1 for a in answers if a["answered"])
    named = sum(1 for a in answers if a["named"])
    return {"brand": brand, "category": cat, "market": market, "tools": [n for _, n, _ in tools],
            "questions": questions, "answers": answers, "asked": asked, "named": named,
            "share": round(100 * named / asked) if asked else None,
            "by_tool": list(by_tool.values()),
            "rivals": [{"brand": b, "count": c} for b, c in rivals.most_common(8)],
            "ran_at": datetime.now(timezone.utc).isoformat(timespec="seconds")}


def _cors(resp):
    if request.path == PATH and request.headers.get("Origin", "") == FACTORY_ORIGIN:
        resp.headers["Access-Control-Allow-Origin"] = FACTORY_ORIGIN
        resp.headers["Access-Control-Allow-Headers"] = "Content-Type"
        resp.headers["Access-Control-Allow-Methods"] = "POST, OPTIONS"
        resp.headers["Vary"] = "Origin"
    return resp


def register_factory_shelf(app):
    app.after_request(_cors)

    @app.route(PATH, methods=["POST", "OPTIONS"])
    def factory_shelf_check():
        if request.method == "OPTIONS":
            return ("", 204)
        b = request.get_json(silent=True) or {}
        brand = re.sub(r"\s+", " ", str(b.get("brand") or "")).strip()[:60]
        category = re.sub(r"\s+", " ", str(b.get("category") or "")).strip()[:60]
        market = "US" if str(b.get("market") or "").upper() == "US" else "UK"
        if len(brand) < 2:
            return jsonify({"error": "Type a brand."}), 400
        if not os.getenv("ANTHROPIC_API_KEY"):
            return jsonify({"error": "The shelf check isn't switched on yet."}), 503
        key = "|".join(x.lower() for x in (brand, category, market))
        hit = _cache.get(key)
        if hit and time.time() - hit[0] < CACHE_SECONDS and not b.get("fresh"):
            return jsonify(dict(hit[1], cached=True))
        ip = (request.headers.get("X-Forwarded-For", request.remote_addr or "") or "").split(",")[0].strip()
        now = time.time()
        _recent[ip] = [t for t in _recent.get(ip, []) if now - t < 3600]
        if len(_recent[ip]) >= 10:
            return jsonify({"error": "That's a lot of checks. Try again in an hour."}), 429
        today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
        if _day["date"] != today:
            _day.update(date=today, count=0)
        if _day["count"] >= DAILY_CAP:
            return jsonify({"error": "We've run all of today's checks. Try again tomorrow."}), 429
        _recent[ip].append(now)
        _day["count"] += 1
        try:
            result = run_check(brand, category, market)
        except ValueError as e:
            return jsonify({"error": str(e)}), 400
        except Exception as e:
            print(f"[shelf-check] failed: {e}")
            return jsonify({"error": "The check didn't finish. Try again in a minute."}), 502
        _cache[key] = (time.time(), result)
        try:
            _sb().table("ma_details").insert({"device_id": "shelf:" + datetime.now(timezone.utc).strftime("%Y%m%d%H%M%S") + "-" + uuid.uuid4().hex[:6],
                                              "type": TYPE, "label": f"{brand} / {result['category']}"[:60], "data": result}).execute()
        except Exception as e:
            print(f"[shelf-check] save failed: {e}")
        return jsonify(result)
