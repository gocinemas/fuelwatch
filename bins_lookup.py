"""
Bin collection lookup for any UK postcode, using each council's own checker.

  GET /api/bins/lookup?postcode=KT16 0DA   -> council, and either the address list or the council's link
  GET /api/bins/dates?postcode=..&uprn=..  -> collection dates, where a council connector supports it

Steps:
  1. postcodes.io gives the council for the postcode (any UK postcode).
  2. If we have a connector for that council, use its own checker's steps.
  3. Otherwise return the council's own bin page link.
Results are cached for 24 hours. Nothing about the person is stored.
"""
import os
import re
import time
import uuid
from urllib.parse import quote

import requests
from flask import jsonify, request

CACHE_SECONDS = 24 * 3600
# Off by default. Only turned on after WhenIsBins agree to commercial use (see hello@whenisbins.com).
WIB_ENABLED = os.environ.get("BINS_WHENISBINS_ENABLED", "") == "1"
WIB_BASE = "https://whenisbins.com/v1"
WIB_AGENT = "factory-humanagency"
_cache = {}
UA = "Factory-bin-lookup/1.0 (humanagency.co)"


def _cached(key, fn):
    hit = _cache.get(key)
    if hit and time.time() - hit[0] < CACHE_SECONDS:
        return hit[1]
    value = fn()
    if value:  # never cache a failed lookup
        _cache[key] = (time.time(), value)
    return value


def resolve_council(postcode):
    pc = re.sub(r"\s+", "", postcode or "").upper()
    def fetch():
        r = requests.get(f"https://api.postcodes.io/postcodes/{pc}", timeout=10)
        if r.status_code != 200:
            return None
        res = r.json().get("result") or {}
        return {"name": res.get("admin_district"), "code": (res.get("codes") or {}).get("admin_district")}
    return _cached("council:" + pc, fetch)


# ── Connectors: one per council, using that council's own checker ──

def _runnymede_addresses(postcode):
    url = "https://www.runnymede.gov.uk/homepage/150/check-your-bin-collection-day"
    r = requests.get(url, params={"postcode": postcode, "submit": "Find"},
                     headers={"User-Agent": UA}, timeout=20)
    html = r.text
    start = html.find('id="address"')
    if start < 0:
        return []
    block = html[start:html.find("</select>", start)]
    opts = re.findall(r'<option\s+value="(\d+)"\s*>\s*([^<]+?)\s*</option>', block, flags=re.S)
    return [{"id": v, "label": re.sub(r"\s+", " ", l).strip()} for v, l in opts]


def _runnymede_dates(uprn):
    """Same request the council's page makes when an address is chosen."""
    from datetime import datetime
    url = "https://www.runnymede.gov.uk/homepage/150/check-your-bin-collection-day"
    r = requests.get(url, params={"address": uprn, "submit": "Find"},
                     headers={"User-Agent": UA}, timeout=20)
    html = r.text
    rows = re.findall(r"<tr>\s*<td>(?:<span[^>]*></span>)?\s*([^<]+?)\s*</td>\s*<td>\s*([^<]+?)\s*</td>", html, flags=re.S)
    collections = []
    for service, when in rows:
        m = re.search(r"(\d{1,2} \w+ \d{4})", when)
        if not m:
            continue
        try:
            iso = datetime.strptime(m.group(1), "%d %B %Y").date().isoformat()
        except ValueError:
            continue
        collections.append({"bin": service.strip(), "date": iso})
    return {"collections": collections,
            "source": "Runnymede Borough Council bin collection checker",
            "checked": datetime.now().date().isoformat()}


LEWISHAM_PAGE = "https://lewisham.gov.uk/myservices/recycling-and-rubbish/your-bins/collection"
_DAYS = ["monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday"]


def _lewisham_addresses(postcode):
    """The council page's own address finder (POST, no body)."""
    r = requests.post("https://lewisham.gov.uk/api/AddressFinder",
                      params={"postcodeOrStreet": postcode, "national": "False"},
                      headers={"User-Agent": UA}, timeout=20)
    if r.status_code != 200:
        return []
    try:
        rows = r.json() or []
    except ValueError:
        return []
    return [{"id": str(a["Uprn"]), "label": re.sub(r",\s*London$", "", a.get("Title") or "").strip()}
            for a in rows if str(a.get("Uprn") or "").isdigit()]


def _lewisham_rounds(text, today=None):
    """Turns 'Food waste is collected WEEKLY on Thursday. Refuse is collected FORTNIGHTLY on
    Thursday. Your next collection date is 26/11/2026.' into dated collections.
    Weekly bins get the next 4 dates. Fortnightly bins are only dated when the council gives a
    next date on the same weekday; otherwise we don't guess which week it is."""
    from datetime import date, datetime, timedelta
    today = today or date.today()
    text = re.sub(r"\s+", " ", text or "")
    rounds = re.findall(r"([A-Za-z][A-Za-z &/-]*?) (?:is|are) collected (WEEKLY|FORTNIGHTLY) on (\w+)day",
                        text, flags=re.I)
    m = re.search(r"next collection date is (\d{1,2}/\d{1,2}/\d{4})", text, flags=re.I)
    nxt = None
    if m:
        try:
            nxt = datetime.strptime(m.group(1), "%d/%m/%Y").date()
        except ValueError:
            nxt = None
    out = []
    for name, freq, day in rounds:
        day = (day + "day").lower()
        if day not in _DAYS:
            continue
        wd = _DAYS.index(day)
        name = name.strip()
        name = name[0].upper() + name[1:]
        if freq.upper() == "WEEKLY":
            first = today + timedelta(days=(wd - today.weekday()) % 7)
            out += [{"bin": name, "date": (first + timedelta(weeks=i)).isoformat()} for i in range(4)]
        elif nxt and nxt.weekday() == wd:
            d = nxt
            while d < today:
                d += timedelta(days=14)
            out += [{"bin": name, "date": (d + timedelta(days=14 * i)).isoformat()} for i in range(2)]
    out.sort(key=lambda x: (x["date"], x["bin"]))
    return out


def _lewisham_dates(uprn):
    """Same steps as the council page: load the form, put the UPRN in the address field, submit."""
    from datetime import datetime
    from urllib.parse import urljoin
    from bs4 import BeautifulSoup
    s = requests.Session()
    s.headers["User-Agent"] = UA
    page = s.get(LEWISHAM_PAGE, timeout=20)
    soup = BeautifulSoup(page.text, "html.parser")
    form = next((f for f in soup.find_all("form") if (f.get("action") or "").startswith("/formbuilder")), None)
    if form is None:
        return None
    data = []
    for el in form.find_all("input"):
        name, kind = el.get("name"), (el.get("type") or "text").lower()
        if not name:
            continue
        if kind == "submit":
            if re.search(r"find your collection day", el.get("value") or "", re.I):
                data.append((name, el.get("value")))
        elif kind == "hidden":
            data.append((name, uprn if re.search(r"Fields\[.*\]\.Value$", name) else el.get("value") or ""))
    res = s.post(urljoin(LEWISHAM_PAGE, form["action"]), data=data, timeout=20)
    rsoup = BeautifulSoup(res.text, "html.parser")
    rt = rsoup.select_one(".RoundsTransform")
    holder = rt.find_parent(["div", "section", "article"]) if rt else None
    text = holder.get_text(" ") if holder else ""
    return {"collections": _lewisham_rounds(text),
            "source": "Lewisham Council bin collection checker",
            "checked": datetime.now().date().isoformat()}


def _wib_addresses(postcode):
    r = requests.get(f"{WIB_BASE}/addresses", params={"postcode": postcode},
                     headers={"X-Agent": WIB_AGENT, "User-Agent": UA}, timeout=20)
    if r.status_code != 200:
        return None, None
    d = r.json()
    council = (d.get("council") or {}).get("name")
    addresses = [{"id": c["id"], "label": c["label"]} for c in (d.get("candidates") or [])]
    return council, addresses


def _wib_dates(postcode, property_id):
    """Creates one lookup, waits for it to finish, and returns collections with the council's source link."""
    from datetime import datetime
    headers = {"X-Agent": WIB_AGENT, "User-Agent": UA, "Idempotency-Key": str(uuid.uuid4())}
    r = requests.post(f"{WIB_BASE}/lookups", json={"postcode": postcode, "property_id": property_id},
                      headers=headers, timeout=30)
    if r.status_code not in (200, 201):
        return None
    lk = r.json()
    lookup_id = lk.get("id")
    deadline = time.time() + 120
    while lk.get("status") in ("queued", "running", "partial") and time.time() < deadline:
        time.sleep(5)
        g = requests.get(f"{WIB_BASE}/lookups/{lookup_id}", headers=headers, timeout=20)
        if g.status_code != 200:
            break
        lk = g.json()
    res = lk.get("result") or {}
    if lk.get("status") != "done" or not res:
        return None
    collections = []
    for c in res.get("collections", []):
        for d in c.get("dates", []):
            collections.append({"bin": c.get("name"), "date": d})
    collections.sort(key=lambda x: x["date"])
    council = res.get("council") or {}
    return {"collections": collections,
            "source": (council.get("name") or "Council") + " (via WhenIsBins)",
            "council_page": council.get("lookup_url") or "",  # fallback set in the route
            "checked": datetime.now().date().isoformat()}


LICHFIELD_PAGE = "https://www.lichfielddc.gov.uk/bincalendar"


def _lichfield_addresses(postcode):
    """The council page's own address finder: POST /bartec_ajax/<postcode>, JSON back."""
    r = requests.post("https://www.lichfielddc.gov.uk/bartec_ajax/" + quote(postcode.strip().upper()),
                      headers={"User-Agent": UA, "Accept": "application/json", "Referer": LICHFIELD_PAGE}, timeout=20)
    if r.status_code != 200:
        return []
    try:
        d = r.json() or {}
    except ValueError:
        return []
    return [{"id": str(a["uprn"]), "label": (a.get("label") or "").strip()}
            for a in d.get("addresses") or [] if str(a.get("uprn") or "").isdigit()]


def _lichfield_parse(html, today=None):
    """'Your next Black Bin collection Thursday 3rd December' -> dated collections. The page gives no year,
    so it's the next one on or after today."""
    from datetime import date, datetime
    today = today or date.today()
    text = re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", html))
    out = []
    for name, day, month in re.findall(r"Your next\s+(.+?)\s+collection\s+\w+day\s+(\d{1,2})(?:st|nd|rd|th)?\s+([A-Za-z]+)", text):
        for year in (today.year, today.year + 1):
            try:
                d = datetime.strptime(f"{day} {month[:3]} {year}", "%d %b %Y").date()
            except ValueError:
                d = None
                break
            if d >= today:
                break
        if d:
            out.append({"bin": name.strip(), "date": d.isoformat()})
    return sorted(out, key=lambda c: c["date"])


def _lichfield_dates(uprn):
    """Same page the council shows when an address is chosen: /bincalendar?uprn=..."""
    from datetime import datetime
    r = requests.get(LICHFIELD_PAGE, params={"uprn": uprn}, headers={"User-Agent": UA, "Referer": LICHFIELD_PAGE}, timeout=20)
    if r.status_code != 200:
        return None
    return {"collections": _lichfield_parse(r.text),
            "note": "Your food waste caddy is collected every week, with your normal bin.",
            "source": "Lichfield District Council bin calendar",
            "checked": datetime.now().date().isoformat()}


SPELTHORNE_BASE = "https://spelthorne-self.achieveservice.com"
SPELTHORNE_PAGE = (SPELTHORNE_BASE + "/en/AchieveForms/?mode=fill&consentMessage=yes"
                   "&form_uri=sandbox-publish://AF-Process-8d0df9d6-6bd0-487e-bbfe-38815dcc780d/"
                   "AF-Stage-bce7fc80-bcd7-45f1-bf55-a76d38dbebba/definition.json&process=1"
                   "&process_uri=sandbox-processes://AF-Process-8d0df9d6-6bd0-487e-bbfe-38815dcc780d"
                   "&process_id=AF-Process-8d0df9d6-6bd0-487e-bbfe-38815dcc780d&noLoginPrompt=1")
SPELTHORNE_MISSED = SPELTHORNE_BASE + "/service/Waste_Collection"
_SP_ADDR, _SP_DATES = "59b4477d6d84e", "66042a164c9a5"
_SP_LAST = ""
_SP_BINS = (("Ref", "Rubbish"), ("Rec", "Recycling"), ("Gw", "Garden waste"))


def _spelthorne_run(lookup_id, values):
    """Same lookups the council's form makes: open a form session, then run one named lookup."""
    s = requests.Session()
    s.headers.update({"User-Agent": UA})
    s.get(SPELTHORNE_PAGE, timeout=20)  # sets the form cookies a browser would have
    s.headers["X-Requested-With"] = "XMLHttpRequest"
    a = s.get(SPELTHORNE_BASE + "/authapi/isauthenticated",
              params={"uri": SPELTHORNE_PAGE, "hostname": "spelthorne-self.achieveservice.com",
                      "withCredentials": "true"}, timeout=20).json()
    r = s.post(SPELTHORNE_BASE + "/apibroker/runLookup",
               params={"id": lookup_id, "repeat_against": "", "noRetry": "true", "log_id": "",
                       "app_name": "AF-Renderer::Self", "_": int(time.time() * 1000),
                       "sid": a.get("auth-session", "")},
               json={"formValues": {"Property details": {k: {"value": v} for k, v in values.items()}}},
               timeout=25)
    d = r.json() if r.status_code == 200 else {}
    global _SP_LAST
    _SP_LAST = f"{lookup_id} http {r.status_code} {d.get('status')} {str(d.get('error'))[:200]}"
    if d.get("status") != "done":
        print(f"[bins] spelthorne {lookup_id} {r.status_code} {str(d.get('error'))[:200]}")
    rows = (((d.get("integration") or {}).get("transformed") or {}).get("rows_data")) or {}
    return list(rows.values()) if isinstance(rows, dict) else list(rows)


def _spelthorne_addresses(postcode):
    rows = _spelthorne_run(_SP_ADDR, {"postalcode": postcode.strip().upper()})
    return [{"id": str(r["value"]), "label": (r.get("display") or "").strip()}
            for r in rows if str(r.get("value") or "").isdigit()
            and not (r.get("display") or "").upper().startswith("STREET RECORD")]


def _spelthorne_parse(row, today=None):
    """Row has RefNextCollection, RecNextCollection, GwNextCollection (plus Prev and Status).
    Returns the next date for each bin, and the last one with its status for missed-bin checks."""
    from datetime import date
    today = today or date.today()
    out, last = [], []
    for key, name in _SP_BINS:
        nxt, prev = (row.get(key + "NextCollection") or "")[:10], (row.get(key + "PrevCollection") or "")[:10]
        if re.match(r"\d{4}-\d\d-\d\d$", nxt) and nxt >= today.isoformat():
            out.append({"bin": name, "date": nxt})
        if re.match(r"\d{4}-\d\d-\d\d$", prev):
            last.append({"bin": name, "date": prev, "status": row.get(key + "PrevStatus") or ""})
    return sorted(out, key=lambda c: (c["date"], c["bin"])), last


def _spelthorne_dates(uprn):
    from datetime import date, datetime, timedelta
    today = date.today()
    rows = _spelthorne_run(_SP_DATES, {"uprn1": str(uprn),
                                       "last2Weeks": (today - timedelta(days=14)).isoformat(),
                                       "endDate": (today + timedelta(days=14)).isoformat()})
    if not rows:
        return None
    collections, last = _spelthorne_parse(rows[0], today)
    return {"collections": collections, "last": last,
            "note": "Garden waste only applies if you subscribe.",
            "missed_bin_page": SPELTHORNE_MISSED,
            "source": "Spelthorne Borough Council waste collection dates",
            "checked": datetime.now().date().isoformat()}


WF_PAGE = "https://www.westmorlandandfurness.gov.uk/bins-recycling-and-street-cleaning/waste-collection-schedule"


def _wf_addresses(postcode):
    """The council page's own address step: GET .../find?postcode=..., addresses in a <select>, UPRN as the value."""
    import html as _html
    r = requests.get(WF_PAGE + "/find", params={"postcode": postcode.strip().upper()},
                     headers={"User-Agent": UA, "Referer": WF_PAGE}, timeout=20)
    if r.status_code != 200:
        return []
    return [{"id": uprn, "label": re.sub(r"\s+", " ", _html.unescape(label)).strip()}
            for uprn, label in re.findall(r'<option[^>]*value="(\d+)"[^>]*>\s*([^<]+?)\s*</option>', r.text)]


def _wf_parse(html, today=None):
    """Each collection is <time datetime="YYYY-MM-DD">..</time> followed by its bin type. Past days are dropped."""
    import html as _html
    from datetime import date
    today = today or date.today()
    out = []
    for iso, name in re.findall(
            r'<time datetime="(\d{4}-\d{2}-\d{2})">[^<]*</time>\s*</span>\s*'
            r'<span class="waste-collection__day--type">\s*([^<]+?)\s*</span>', html):
        if date.fromisoformat(iso) >= today:
            out.append({"bin": _html.unescape(name).strip(), "date": iso})
    return sorted(out, key=lambda c: (c["date"], c["bin"]))


def _wf_dates(uprn):
    """Same page the council shows when an address is chosen: .../view/<uprn>. Domestic properties only."""
    from datetime import datetime
    r = requests.get(f"{WF_PAGE}/view/{uprn}", headers={"User-Agent": UA, "Referer": WF_PAGE}, timeout=20)
    if r.status_code != 200:
        return None
    return {"collections": _wf_parse(r.text),
            "note": "Put your bins out by 6:00 AM. Collections may change during public holidays.",
            "source": "Westmorland and Furness Council bin collection days",
            "checked": datetime.now().date().isoformat()}


CONNECTORS = {
    "E06000064": {  # Westmorland and Furness
        "name": "Westmorland and Furness",
        "addresses": _wf_addresses,
        "dates": _wf_dates,
        "page": WF_PAGE,
    },
    "E07000213": {  # Spelthorne
        "name": "Spelthorne",
        "addresses": _spelthorne_addresses,
        "dates": _spelthorne_dates,
        "page": SPELTHORNE_PAGE,
    },
    "E07000212": {  # Runnymede
        "name": "Runnymede",
        "addresses": _runnymede_addresses,
        "dates": _runnymede_dates,
        "page": "https://www.runnymede.gov.uk/homepage/150/check-your-bin-collection-day",
    },
    "E07000194": {  # Lichfield
        "name": "Lichfield",
        "addresses": _lichfield_addresses,
        "dates": _lichfield_dates,
        "page": LICHFIELD_PAGE,
    },
    "E09000023": {  # Lewisham
        "name": "Lewisham",
        "addresses": _lewisham_addresses,
        "dates": _lewisham_dates,
        "page": LEWISHAM_PAGE,
    },
}


# Council websites by GSS code (from GOV.UK local authority links). Used for links only.
COUNCIL_SITES = {
"E06000001": "https://hartlepool.gov.uk",
"E06000002": "https://middlesbrough.gov.uk",
"E06000003": "https://redcar-cleveland.gov.uk",
"E06000004": "https://stockton.gov.uk",
"E06000005": "https://darlington.gov.uk",
"E06000006": "https://www4.halton.gov.uk",
"E06000007": "https://warrington.gov.uk",
"E06000008": "https://blackburn.gov.uk",
"E06000009": "https://blackpool.gov.uk",
"E06000010": "https://hull.gov.uk",
"E06000011": "https://eastriding.gov.uk",
"E06000012": "https://nelincs.gov.uk",
"E06000013": "https://northlincs.gov.uk",
"E06000014": "https://york.gov.uk",
"E06000015": "https://derby.gov.uk",
"E06000016": "https://leicester.gov.uk",
"E06000017": "https://rutland.gov.uk",
"E06000018": "https://nottinghamcity.gov.uk",
"E06000019": "https://herefordshire.gov.uk",
"E06000020": "https://telford.gov.uk",
"E06000021": "https://stoke.gov.uk",
"E06000022": "https://bathnes.gov.uk",
"E06000023": "https://bristol.gov.uk",
"E06000024": "https://n-somerset.gov.uk",
"E06000025": "https://southglos.gov.uk",
"E06000026": "https://plymouth.gov.uk",
"E06000027": "https://torbay.gov.uk",
"E06000030": "https://swindon.gov.uk",
"E06000031": "https://peterborough.gov.uk",
"E06000032": "https://luton.gov.uk",
"E06000033": "https://southend.gov.uk",
"E06000034": "https://thurrock.gov.uk",
"E06000035": "https://medway.gov.uk",
"E06000036": "https://bracknell-forest.gov.uk",
"E06000037": "https://westberks.gov.uk",
"E06000038": "https://reading.gov.uk",
"E06000039": "https://slough.gov.uk",
"E06000040": "https://rbwm.gov.uk",
"E06000041": "https://wokingham.gov.uk",
"E06000042": "https://milton-keynes.gov.uk",
"E06000043": "https://brighton-hove.gov.uk",
"E06000044": "https://portsmouth.gov.uk",
"E06000045": "https://southampton.gov.uk",
"E06000046": "https://iow.gov.uk",
"E06000047": "https://durham.gov.uk",
"E06000049": "https://cheshireeast.gov.uk",
"E06000050": "https://cheshirewestandchester.gov.uk",
"E06000051": "https://shropshire.gov.uk",
"E06000052": "https://cornwall.gov.uk",
"E06000053": "https://scilly.gov.uk",
"E06000054": "https://wiltshire.gov.uk",
"E06000055": "https://bedford.gov.uk",
"E06000056": "https://centralbedfordshire.gov.uk",
"E06000057": "https://northumberland.gov.uk",
"E06000058": "https://bcpcouncil.gov.uk",
"E06000059": "https://dorsetcouncil.gov.uk",
"E06000060": "https://buckinghamshire.gov.uk",
"E06000061": "https://northnorthants.gov.uk",
"E06000062": "https://westnorthants.gov.uk",
"E06000063": "https://cumberland.gov.uk",
"E06000064": "https://westmorlandandfurness.gov.uk",
"E07000008": "https://cambridge.gov.uk",
"E07000009": "https://eastcambs.gov.uk",
"E07000010": "https://fenland.gov.uk",
"E07000011": "https://huntingdonshire.gov.uk",
"E07000012": "https://scambs.gov.uk",
"E07000032": "https://ambervalley.gov.uk",
"E07000033": "https://bolsover.gov.uk",
"E07000034": "https://chesterfield.gov.uk",
"E07000035": "https://derbyshiredales.gov.uk",
"E07000036": "https://erewash.gov.uk",
"E07000037": "https://highpeak.gov.uk",
"E07000038": "https://ne-derbyshire.gov.uk",
"E07000039": "https://southderbyshire.gov.uk",
"E07000040": "https://eastdevon.gov.uk",
"E07000041": "https://exeter.gov.uk",
"E07000042": "https://middevon.gov.uk",
"E07000043": "https://northdevon.gov.uk",
"E07000044": "https://southhams.gov.uk",
"E07000045": "https://teignbridge.gov.uk",
"E07000046": "https://torridge.gov.uk",
"E07000047": "https://westdevon.gov.uk",
"E07000061": "https://lewes-eastbourne.gov.uk",
"E07000062": "https://hastings.gov.uk",
"E07000063": "https://lewes-eastbourne.gov.uk",
"E07000064": "https://rother.gov.uk",
"E07000065": "https://wealden.gov.uk",
"E07000066": "https://basildon.gov.uk",
"E07000067": "https://braintree.gov.uk",
"E07000068": "https://brentwood.gov.uk",
"E07000069": "https://castlepoint.gov.uk",
"E07000070": "https://chelmsford.gov.uk",
"E07000071": "https://colchester.gov.uk",
"E07000072": "https://eppingforestdc.gov.uk",
"E07000073": "https://harlow.gov.uk",
"E07000074": "https://maldon.gov.uk",
"E07000075": "https://rochford.gov.uk",
"E07000076": "https://tendringdc.gov.uk",
"E07000077": "https://uttlesford.gov.uk",
"E07000078": "https://cheltenham.gov.uk",
"E07000079": "https://cotswold.gov.uk",
"E07000080": "https://fdean.gov.uk",
"E07000081": "https://gloucester.gov.uk",
"E07000082": "https://stroud.gov.uk",
"E07000083": "https://tewkesbury.gov.uk",
"E07000084": "https://basingstoke.gov.uk",
"E07000085": "https://easthants.gov.uk",
"E07000086": "https://eastleigh.gov.uk",
"E07000087": "https://fareham.gov.uk",
"E07000088": "https://gosport.gov.uk",
"E07000089": "https://hart.gov.uk",
"E07000090": "https://havant.gov.uk",
"E07000091": "https://newforest.gov.uk",
"E07000092": "https://rushmoor.gov.uk",
"E07000093": "https://testvalley.gov.uk",
"E07000094": "https://winchester.gov.uk",
"E07000095": "https://broxbourne.gov.uk",
"E07000096": "https://dacorum.gov.uk",
"E07000098": "https://hertsmere.gov.uk",
"E07000099": "https://north-herts.gov.uk",
"E07000102": "https://threerivers.gov.uk",
"E07000103": "https://watford.gov.uk",
"E07000105": "https://ashford.gov.uk",
"E07000106": "https://canterbury.gov.uk",
"E07000107": "https://dartford.gov.uk",
"E07000108": "https://dover.gov.uk",
"E07000109": "https://gravesham.gov.uk",
"E07000110": "https://maidstone.gov.uk",
"E07000111": "https://sevenoaks.gov.uk",
"E07000112": "https://folkestone-hythe.gov.uk",
"E07000113": "https://swale.gov.uk",
"E07000114": "https://thanet.gov.uk",
"E07000115": "https://tmbc.gov.uk",
"E07000116": "https://tunbridgewells.gov.uk",
"E07000117": "https://burnley.gov.uk",
"E07000118": "https://chorley.gov.uk",
"E07000119": "https://fylde.gov.uk",
"E07000120": "https://hyndburnbc.gov.uk",
"E07000121": "https://lancaster.gov.uk",
"E07000122": "https://pendle.gov.uk",
"E07000123": "https://preston.gov.uk",
"E07000124": "https://ribblevalley.gov.uk",
"E07000125": "https://rossendale.gov.uk",
"E07000126": "https://southribble.gov.uk",
"E07000127": "https://westlancs.gov.uk",
"E07000128": "https://wyre.gov.uk",
"E07000129": "https://blaby.gov.uk",
"E07000130": "https://charnwood.gov.uk",
"E07000131": "https://harborough.gov.uk",
"E07000132": "https://hinckley-bosworth.gov.uk",
"E07000133": "https://melton.gov.uk",
"E07000134": "https://nwleics.gov.uk",
"E07000135": "https://oadby-wigston.gov.uk",
"E07000136": "https://boston.gov.uk",
"E07000137": "https://e-lindsey.gov.uk",
"E07000138": "https://lincoln.gov.uk",
"E07000139": "https://n-kesteven.gov.uk",
"E07000140": "https://sholland.gov.uk",
"E07000141": "https://southkesteven.gov.uk",
"E07000142": "https://west-lindsey.gov.uk",
"E07000143": "https://breckland.gov.uk",
"E07000144": "https://southnorfolkandbroadland.gov.uk",
"E07000145": "https://great-yarmouth.gov.uk",
"E07000146": "https://west-norfolk.gov.uk",
"E07000147": "https://north-norfolk.gov.uk",
"E07000148": "https://norwich.gov.uk",
"E07000149": "https://southnorfolkandbroadland.gov.uk",
"E07000170": "https://ashfield.gov.uk",
"E07000171": "https://bassetlaw.gov.uk",
"E07000172": "https://broxtowe.gov.uk",
"E07000173": "https://gedling.gov.uk",
"E07000174": "https://mansfield.gov.uk",
"E07000175": "https://newark-sherwooddc.gov.uk",
"E07000176": "https://rushcliffe.gov.uk",
"E07000177": "https://cherwell.gov.uk",
"E07000178": "https://oxford.gov.uk",
"E07000179": "https://southoxon.gov.uk",
"E07000180": "https://whitehorsedc.gov.uk",
"E07000181": "https://westoxon.gov.uk",
"E07000192": "https://cannockchasedc.gov.uk",
"E07000193": "https://eaststaffsbc.gov.uk",
"E07000194": "https://lichfielddc.gov.uk",
"E07000195": "https://newcastle-staffs.gov.uk",
"E07000196": "https://sstaffs.gov.uk",
"E07000197": "https://staffordbc.gov.uk",
"E07000198": "https://staffsmoorlands.gov.uk",
"E07000199": "https://tamworth.gov.uk",
"E07000200": "https://babergh.gov.uk",
"E07000202": "https://ipswich.gov.uk",
"E07000203": "https://midsuffolk.gov.uk",
"E07000207": "https://elmbridge.gov.uk",
"E07000208": "https://epsom-ewell.gov.uk",
"E07000209": "https://guildford.gov.uk",
"E07000210": "https://molevalley.gov.uk",
"E07000211": "https://reigate-banstead.gov.uk",
"E07000212": "https://runnymede.gov.uk",
"E07000213": "https://spelthorne.gov.uk",
"E07000214": "https://surreyheath.gov.uk",
"E07000215": "https://tandridge.gov.uk",
"E07000216": "https://waverley.gov.uk",
"E07000217": "https://woking.gov.uk",
"E07000218": "https://northwarks.gov.uk",
"E07000219": "https://nuneatonandbedworth.gov.uk",
"E07000220": "https://rugby.gov.uk",
"E07000221": "https://stratford.gov.uk",
"E07000222": "https://warwickdc.gov.uk",
"E07000223": "https://adur-worthing.gov.uk",
"E07000224": "https://arun.gov.uk",
"E07000225": "https://chichester.gov.uk",
"E07000226": "https://crawley.gov.uk",
"E07000227": "https://horsham.gov.uk",
"E07000228": "https://midsussex.gov.uk",
"E07000229": "https://adur-worthing.gov.uk",
"E07000234": "https://bromsgrove.gov.uk",
"E07000235": "https://malvernhills.gov.uk",
"E07000236": "https://redditchbc.gov.uk",
"E07000237": "https://worcester.gov.uk",
"E07000238": "https://wychavon.gov.uk",
"E07000239": "https://wyreforestdc.gov.uk",
"E07000240": "https://stalbans.gov.uk",
"E07000241": "https://welhat.gov.uk",
"E07000242": "https://eastherts.gov.uk",
"E07000243": "https://stevenage.gov.uk",
"E07000244": "https://eastsuffolk.gov.uk",
"E07000245": "https://westsuffolk.gov.uk",
"E08000001": "https://bolton.gov.uk",
"E08000002": "https://bury.gov.uk",
"E08000003": "https://manchester.gov.uk",
"E08000004": "https://oldham.gov.uk",
"E08000005": "https://rochdale.gov.uk",
"E08000006": "https://salford.gov.uk",
"E08000007": "https://stockport.gov.uk",
"E08000008": "https://tameside.gov.uk",
"E08000009": "https://trafford.gov.uk",
"E08000010": "https://wigan.gov.uk",
"E08000011": "https://knowsley.gov.uk",
"E08000012": "https://liverpool.gov.uk",
"E08000013": "https://sthelens.gov.uk",
"E08000014": "https://sefton.gov.uk",
"E08000015": "https://wirral.gov.uk",
"E08000017": "https://doncaster.gov.uk",
"E08000018": "https://rotherham.gov.uk",
"E08000021": "https://newcastle.gov.uk",
"E08000022": "https://my.northtyneside.gov.uk",
"E08000023": "https://southtyneside.gov.uk",
"E08000024": "https://sunderland.gov.uk",
"E08000025": "https://birmingham.gov.uk",
"E08000026": "https://coventry.gov.uk",
"E08000027": "https://dudley.gov.uk",
"E08000028": "https://sandwell.gov.uk",
"E08000029": "https://solihull.gov.uk",
"E08000030": "https://go.walsall.gov.uk",
"E08000031": "https://wolverhampton.gov.uk",
"E08000032": "https://bradford.gov.uk",
"E08000033": "https://calderdale.gov.uk",
"E08000034": "https://kirklees.gov.uk",
"E08000035": "https://leeds.gov.uk",
"E08000036": "https://wakefield.gov.uk",
"E08000037": "https://gateshead.gov.uk",
"E09000001": "https://cityoflondon.gov.uk",
"E09000002": "https://lbbd.gov.uk",
"E09000003": "https://barnet.gov.uk",
"E09000004": "https://bexley.gov.uk",
"E09000005": "https://brent.gov.uk",
"E09000006": "https://bromley.gov.uk",
"E09000007": "https://camden.gov.uk",
"E09000008": "https://croydon.gov.uk",
"E09000009": "https://ealing.gov.uk",
"E09000010": "https://new.enfield.gov.uk",
"E09000011": "https://royalgreenwich.gov.uk",
"E09000012": "https://hackney.gov.uk",
"E09000013": "https://lbhf.gov.uk",
"E09000014": "https://haringey.gov.uk",
"E09000015": "https://harrow.gov.uk",
"E09000016": "https://havering.gov.uk",
"E09000017": "https://hillingdon.gov.uk",
"E09000018": "https://hounslow.gov.uk",
"E09000019": "https://islington.gov.uk",
"E09000020": "https://rbkc.gov.uk",
"E09000021": "https://kingston.gov.uk",
"E09000022": "https://lambeth.gov.uk",
"E09000023": "https://lewisham.gov.uk",
"E09000024": "https://merton.gov.uk",
"E09000025": "https://newham.gov.uk",
"E09000026": "https://redbridge.gov.uk",
"E09000027": "https://richmond.gov.uk",
"E09000028": "https://southwark.gov.uk",
"E09000029": "https://sutton.gov.uk",
"E09000030": "https://towerhamlets.gov.uk",
"E09000031": "https://walthamforest.gov.uk",
"E09000032": "https://wandsworth.gov.uk",
"E09000033": "https://westminster.gov.uk",
"N09000001": "https://antrimandnewtownabbey.gov.uk",
"N09000002": "https://armaghbanbridgecraigavon.gov.uk",
"N09000003": "https://belfastcity.gov.uk",
"N09000004": "https://causewaycoastandglens.gov.uk",
"N09000005": "https://derrystrabane.com",
"N09000006": "https://fermanaghomagh.com",
"N09000007": "https://lisburncastlereagh.gov.uk",
"N09000008": "https://midandeastantrim.gov.uk",
"N09000009": "https://midulstercouncil.org",
"N09000010": "https://newrymournedown.org",
"N09000011": "https://ardsandnorthdown.gov.uk",
"S12000005": "https://clacks.gov.uk",
"S12000006": "https://dumfriesandgalloway.gov.uk",
"S12000008": "https://east-ayrshire.gov.uk",
"S12000010": "https://eastlothian.gov.uk",
"S12000011": "https://eastrenfrewshire.gov.uk",
"S12000013": "https://cne-siar.gov.uk",
"S12000014": "https://falkirk.gov.uk",
"S12000017": "https://highland.gov.uk",
"S12000018": "https://inverclyde.gov.uk",
"S12000019": "https://midlothian.gov.uk",
"S12000020": "https://moray.gov.uk",
"S12000021": "https://north-ayrshire.gov.uk",
"S12000023": "https://orkney.gov.uk",
"S12000026": "https://scotborders.gov.uk",
"S12000027": "https://shetland.gov.uk",
"S12000028": "https://south-ayrshire.gov.uk",
"S12000029": "https://southlanarkshire.gov.uk",
"S12000030": "https://stirling.gov.uk",
"S12000033": "https://aberdeencity.gov.uk",
"S12000034": "https://aberdeenshire.gov.uk",
"S12000035": "https://argyll-bute.gov.uk",
"S12000036": "https://edinburgh.gov.uk",
"S12000038": "https://renfrewshire.gov.uk",
"S12000039": "https://west-dunbarton.gov.uk",
"S12000040": "https://westlothian.gov.uk",
"S12000041": "https://angus.gov.uk",
"S12000042": "https://dundeecity.gov.uk",
"S12000045": "https://eastdunbarton.gov.uk",
"W06000001": "https://anglesey.gov.uk",
"W06000002": "https://gwynedd.llyw.cymru",
"W06000003": "https://conwy.gov.uk",
"W06000004": "https://denbighshire.gov.uk",
"W06000005": "https://flintshire.gov.uk",
"W06000006": "https://wrexham.gov.uk",
"W06000008": "https://ceredigion.gov.uk",
"W06000009": "https://pembrokeshire.gov.uk",
"W06000010": "https://carmarthenshire.gov.wales",
"W06000011": "https://swansea.gov.uk",
"W06000012": "https://npt.gov.uk",
"W06000013": "https://bridgend.gov.uk",
"W06000014": "https://valeofglamorgan.gov.uk",
"W06000015": "https://cardiff.gov.uk",
"W06000016": "https://rctcbc.gov.uk",
"W06000018": "https://caerphilly.gov.uk",
"W06000019": "https://blaenau-gwent.gov.uk",
"W06000020": "https://torfaen.gov.uk",
"W06000021": "https://monmouthshire.gov.uk",
"W06000022": "https://newport.gov.uk",
"W06000023": "https://powys.gov.uk",
"W06000024": "https://merthyr.gov.uk"
}


def _gov_link(postcode):
    return "https://www.gov.uk/find-local-council?postcode=" + quote(postcode)


def council_link(code, postcode):
    return COUNCIL_SITES.get(code) or _gov_link(postcode)


def lookup(postcode):
    if WIB_ENABLED:
        name, addresses = _cached("wib-addr:" + postcode, lambda: _wib_addresses(postcode))
        if addresses:
            return {"postcode": postcode, "council": name, "status": "addresses",
                    "addresses": addresses, "council_page": _gov_link(postcode)}, 200
    council = resolve_council(postcode)
    if not council or not council.get("code"):
        return {"error": "We could not find that postcode."}, 404
    conn = CONNECTORS.get(council["code"])
    if conn:
        addresses = _cached("addr:" + postcode, lambda: conn["addresses"](postcode))
        if addresses:
            return {"postcode": postcode, "council": council["name"], "status": "addresses",
                    "addresses": addresses, "council_page": conn["page"]}, 200
    return {"postcode": postcode, "council": council["name"], "status": "link",
            "council_page": (conn or {}).get("page") or council_link(council["code"], postcode),
            "message": f"Check {council['name']} council's own bin checker for your collection days."}, 200


def register_bins_lookup(app):
    @app.route("/api/bins/lookup")
    def api_bins_lookup():
        pc = (request.args.get("postcode") or "").strip()
        if not pc:
            return jsonify({"error": "Enter a postcode."}), 400
        body, code = lookup(pc)
        return jsonify(body), code

    @app.route("/api/bins/dates")
    def api_bins_dates():
        body, code = dates_for((request.args.get("postcode") or "").strip(),
                               (request.args.get("uprn") or "").strip())
        return jsonify(body), code


def dates_for(pc, uprn):
    """Collection dates for one address. Returns (body, http_code). Used by the route and by reminders."""
    if WIB_ENABLED and uprn.startswith("p:") and pc:
        out = _cached("wib-dates:" + uprn, lambda: _wib_dates(pc, uprn))
        if out:
            out["council_page"] = out.get("council_page") or _gov_link(pc)
            return out, 200
        return {"error": "Collection days are not available for this address right now.",
                "council_page": _gov_link(pc)}, 501
    if not pc or not uprn.isdigit():
        return {"error": "Choose your address first."}, 400
    council = resolve_council(pc) or {}
    conn = CONNECTORS.get(council.get("code"))
    if not conn or not conn.get("dates"):
        return {"error": "Dates for this council are not connected yet.",
                "council_page": (conn or {}).get("page") or council_link(council.get("code"), pc)}, 501
    try:
        out = _cached(f"dates:{council.get('code')}:{uprn}", lambda: conn["dates"](uprn))
    except requests.RequestException:
        out = None
    if not out or not out.get("collections"):
        _cache.pop(f"dates:{council.get('code')}:{uprn}", None)
        return {"error": "The council's checker didn't give dates for this address. Check on their site.",
                "council_page": conn.get("page"),
                "detail": _SP_LAST if council.get("code") == "E07000213" else ""}, 502
    return out, 200
