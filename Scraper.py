#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
बिहार शिक्षक भर्ती अपडेट - स्क्रैपर

sources.json में लिखी हर सरकारी साइट को खोलता है, उसके लिंक पढ़ता है,
पिछली बार (data.json) से मिलाकर बताता है कि क्या नया आया, कौन सी साइट बदली
या नहीं खुली, और नतीजा data.json में लिख देता है। वेबसाइट (index.html) वही data.json पढ़ती है।

चलाने का तरीका:   python scraper.py
खाली data.json बनाने का तरीका (बिना नेट के):   python scraper.py --init

वैकल्पिक: टेलीग्राम पर नई सूचना भेजने के लिए गिटहब के Secrets में
TELEGRAM_BOT_TOKEN और TELEGRAM_CHAT_ID रखिए।
"""
import hashlib
import json
import os
import re
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from urllib.parse import unquote, urljoin, urlparse

import requests
import urllib3
from bs4 import BeautifulSoup

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

try:
    import lxml  # noqa: F401
    PARSER = "lxml"
except ImportError:  # lxml न हो तो सादा पार्सर
    PARSER = "html.parser"

BASE = os.path.dirname(os.path.abspath(__file__))
SOURCES_FILE = os.environ.get("SOURCES_FILE", os.path.join(BASE, "sources.json"))
DATA_FILE = os.environ.get("DATA_FILE", os.path.join(BASE, "data.json"))

NEW_WINDOW_HOURS = 48        # इतने घंटे तक सूचना "नई" दिखेगी
KEEP_DAYS = 120              # पुरानी सूचना इतने दिन तक रखी जाएगी
MAX_ITEMS_PER_SOURCE = 200
MAX_TOTAL_ITEMS = 5000
MAX_CHANGES = 300
WORKERS = 6

UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/124.0 Safari/537.36")


def rx(pattern):
    return re.compile(pattern, re.I)


# ---------------------------------------------------------------- वर्गीकरण
TOPIC_RX = {
    "deled": rx(r"d\.?\s?el\.?\s?ed|deled|डी\.?\s?एल\.?\s?एड|डीएलएड"),
    "bed": rx(r"(?<![a-z])b\.?\s?ed(?![a-z])|बी\.?\s?एड|बीएड|शिक्षा\s?शास्त्री|shiksha\s?shastri"),
    "ctet": rx(r"(?<![a-z])ctet(?![a-z])|सीटेट|केंद्रीय शिक्षक पात्रता"),
    "stet": rx(r"(?<![a-z])stet(?![a-z])|एसटीईटी|secondary teacher eligibility"),
    "tet": rx(r"(?<![a-z])b?tet(?![a-z])|टीईटी|शिक्षक पात्रता"),
    "bpsc_tre": rx(r"(?<![a-z])tre(?![a-z])|teacher recruitment|शिक्षक नियोजन|शिक्षक भर्ती|"
                   r"शिक्षक अभ्यर्थी|विद्यालय अध्यापक|school teacher|head ?master|head teacher|प्रधानाध्यापक|"
                   r"(?<![a-z])(?:prt|tgt|pgt)(?![a-z])"),
    "asst_prof": rx(r"assistant professor|सहायक प्राध्यापक|सहायक प्रोफेसर|सहायक आचार्य|lecturer"),
    "net": rx(r"ugc[- ]?net|(?<![a-z])net(?![a-z])|(?<![a-z])jrf(?![a-z])"),
    "ma": rx(r"स्नातकोत्तर|post[- ]?graduate|(?<![a-z])m\.?\s?a\.?(?![a-z])|(?<![a-z])pg(?![a-z])|एम\.?\s?ए"),
    "other_jobs": rx(r"kvs|kendriya vidyalaya|केंद्रीय विद्यालय|navodaya|नवोदय|special educator|विशेष शिक्षक|"
                     r"शारीरिक शिक्षक|physical education teacher"),
}

TYPE_RX = {
    "notification": rx(r"notification|अधिसूचना|विज्ञापन|advertisement|vacancy|रिक्ति|recruitment|भर्ती|नियोजन|corrigendum|शुद्धिपत्र"),
    "form": rx(r"apply|application|आवेदन|registration|पंजीयन|पंजीकरण|(?<![a-z])form(?![a-z])|फॉर्म|फार्म|admission|नामांकन|प्रवेश(?!\s?पत्र)|last date|अंतिम तिथि|अंतिम तिथी"),
    "admit": rx(r"admit card|प्रवेश\s?पत्र|hall ticket|एडमिट|e-?admit"),
    "result": rx(r"result|परिणाम|रिजल्ट|merit list|मेधा सूची|cut[- ]?off|scorecard|score card|final list|चयन सूची"),
    "answer": rx(r"answer key|आंसर की|आन्सर की|उत्तर कुंजी|objection|आपत्ति|response sheet"),
    "exam": rx(r"exam date|schedule|time ?table|date ?sheet|परीक्षा\s?(?:कार्यक्रम|तिथि|तारीख|की तिथि)|परीक्षा कब|syllabus|पाठ्यक्रम|city intimation|exam city|परीक्षा केंद्र"),
    "counselling": rx(r"counsel|काउंसलिंग|कॉउंसलिंग|काउन्सलिंग|allotment|आवंटन|slide[- ]?up|choice filling|seat|सीट|document verification|दस्तावेज़? सत्यापन|दस्तावेज सत्यापन"),
}

LEVEL_RX = {
    "6-8": rx(r"(?<!\d)6\s*(?:से|-|–|to)\s*8(?!\d)|उच्च प्राथमिक|upper primary|मध्य विद्यालय|middle school"),
    "1-5": rx(r"(?<!\d)1\s*(?:से|-|–|to)\s*5(?!\d)|(?<!उच्च )प्राथमिक|(?<!upper )primary|(?<![a-z])prt(?![a-z])"),
    "9-10": rx(r"(?<!\d)9\s*(?:से|-|–|to)\s*10(?!\d)|(?<!उच्च )माध्यमिक(?! शिक्षक पात्रता)|(?<!senior )(?<!higher )secondary(?! teacher)|(?<![a-z])tgt(?![a-z])"),
    "11-12": rx(r"(?<!\d)11\s*(?:से|-|–|to)\s*12(?!\d)|उच्च माध्यमिक|senior secondary|higher secondary|(?<![a-z])pgt(?![a-z])"),
}

SUBJECT_RX = {
    "हिंदी": rx(r"hindi|हिंदी|हिन्दी"),
    "अंग्रेज़ी": rx(r"english|अंग्रेजी|अंग्रेज़ी"),
    "गणित": rx(r"math|गणित"),
    "भौतिकी": rx(r"physics|भौतिक"),
    "रसायन विज्ञान": rx(r"chemistry|रसायन"),
    "जीव विज्ञान": rx(r"biology|जीव विज्ञान|botany|zoology|वनस्पति|प्राणी विज्ञान"),
    "विज्ञान": rx(r"(?<!social )(?<!political )(?<!life )(?<!home )science|(?<!सामाजिक )(?<!जीव )(?<!राजनीति )(?<!गृह )विज्ञान"),
    "सामाजिक विज्ञान": rx(r"social science|सामाजिक विज्ञान|सामाजिक अध्ययन"),
    "समाजशास्त्र": rx(r"sociology|समाजशास्त्र|समाज शास्त्र"),
    "इतिहास": rx(r"history|इतिहास"),
    "भूगोल": rx(r"geography|भूगोल"),
    "राजनीति विज्ञान": rx(r"political science|राजनीति विज्ञान|राजनीतिशास्त्र"),
    "अर्थशास्त्र": rx(r"economics|अर्थशास्त्र"),
    "संस्कृत": rx(r"sanskrit|संस्कृत"),
    "उर्दू": rx(r"urdu|उर्दू"),
    "बांग्ला": rx(r"bangla|bengali|बांग्ला|बंगला"),
    "मैथिली": rx(r"maithili|मैथिली"),
    "मनोविज्ञान": rx(r"psychology|मनोविज्ञान"),
    "दर्शनशास्त्र": rx(r"philosophy|दर्शनशास्त्र|दर्शन शास्त्र"),
    "वाणिज्य": rx(r"commerce|वाणिज्य"),
    "कृषि": rx(r"agriculture|कृषि"),
    "गृह विज्ञान": rx(r"home science|गृह विज्ञान"),
    "शारीरिक शिक्षा": rx(r"physical education|शारीरिक शिक्षा"),
    "संगीत": rx(r"music|संगीत"),
    "कला/चित्रकला": rx(r"(?<![a-z])art(?![a-z])|drawing|चित्रकला"),
    "कंप्यूटर": rx(r"computer|कंप्यूटर"),
}

GENERIC_TEACH = rx(r"teacher|शिक्षक|अध्यापक|प्राध्यापक|आचार्य|school|विद्यालय")
GENERIC_EDU = rx(r"notice|सूचना|circular|परिपत्र|निर्देश|date|तिथि|time ?table|routine|exam|परीक्षा|"
                 r"result|परिणाम|admission|प्रवेश|नामांकन|form|फॉर्म|फार्म|admit|enrol|session|सत्र|"
                 r"b\.?\s?ed|m\.?\s?a\b|ba\b|part[- ]?[123i]+|semester|सेमेस्टर")

NAV_RX = re.compile(
    r"^(home|होम|contact( us)?|संपर्क( करें)?|about( us)?|हमारे बारे में|login|log in|लॉगिन|sitemap|साइट ?मैप|"
    r"privacy( policy)?|गोपनीयता नीति|disclaimer|accessibility|feedback|फीडबैक|faq|faqs|help|हेल्प|"
    r"हिन्दी|हिंदी|english|skip to .*|screen reader.*|more|और देखें|read more|view all|सभी देखें|"
    r"terms.*|copyright.*|gallery|गैलरी|photo gallery|rti|आरटीआई|tenders?|निविदा|careers?|"
    r"a\+|a-|a|text size.*)$", re.I)

GENERIC_TEXT = re.compile(
    r"^(click here|here|download|view|details?|pdf|read more|more|यहाँ क्लिक करें|यहां क्लिक करें|"
    r"क्लिक करें|डाउनलोड|देखें|विवरण|पढ़ें|link|new|नया|open|pdf file|download pdf)$", re.I)

SOCIAL = ("facebook.com", "twitter.com", "x.com", "youtube.com", "youtu.be", "instagram.com",
          "whatsapp.com", "t.me", "linkedin.com", "play.google.com", "apps.apple.com")

DATE_RX = re.compile(r"(?<!\d)(\d{1,2})[./-](\d{1,2})[./-](20\d{2})(?!\d)")


def clean(s):
    s = re.sub(r"\s+", " ", s or "").strip()
    s = re.sub(r"^(new|नया)\b[\s!:.-]*", "", s, flags=re.I)
    s = re.sub(r"[\s!:.-]*\b(new|नया)$", "", s, flags=re.I)
    return s.strip(" -–|:•·")


def now_utc():
    return datetime.now(timezone.utc)


def iso(dt):
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def parse_iso(s):
    try:
        return datetime.strptime(s, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
    except Exception:
        return None


def link_title(a):
    txt = clean(a.get_text(" "))
    if not txt:
        img = a.find("img")
        txt = clean((img.get("alt") or img.get("title") or "") if img else "")
    if not txt:
        txt = clean(a.get("title") or "")
    if (not txt) or GENERIC_TEXT.match(txt) or len(txt) < 6:
        parent = a.find_parent(["li", "td", "tr", "p", "div"])
        if parent is not None:
            ptxt = clean(parent.get_text(" "))
            if len(ptxt) > len(txt):
                txt = ptxt
    return txt[:220]


def classify(text, src):
    topics = {k for k, r in TOPIC_RX.items() if r.search(text)}
    base = set(src.get("topics", []))
    if src.get("topics_fallback"):
        topics = topics or base
    else:
        topics |= base
    types = [k for k, r in TYPE_RX.items() if r.search(text)]
    levels = [k for k, r in LEVEL_RX.items() if r.search(text)]
    subjects = [k for k, r in SUBJECT_RX.items() if r.search(text)]
    date_hint = None
    for m in DATE_RX.finditer(text):
        d, mo, y = int(m.group(1)), int(m.group(2)), int(m.group(3))
        try:
            date_hint = datetime(y, mo, d).strftime("%Y-%m-%d")
            break
        except ValueError:
            continue
    return sorted(topics), types, levels, subjects, date_hint


def passes(mode, text):
    if mode == "all":
        return True
    teach = GENERIC_TEACH.search(text) or any(
        TOPIC_RX[k].search(text) for k in
        ("deled", "bed", "ctet", "stet", "tet", "bpsc_tre", "asst_prof", "net", "other_jobs"))
    if mode == "teach":
        return bool(teach)
    # edu
    return bool(teach or GENERIC_EDU.search(text) or TOPIC_RX["ma"].search(text))


# ---------------------------------------------------------------- नेट से पन्ना लाना
def fetch(url):
    """(response, ssl_insecure, error) लौटाता है।"""
    s = requests.Session()
    s.headers.update({"User-Agent": UA, "Accept-Language": "hi-IN,hi;q=0.9,en;q=0.8",
                      "Accept": "text/html,application/xhtml+xml,*/*;q=0.8"})
    last_err = "अज्ञात त्रुटि"
    for attempt in range(3):
        for verify in (True, False):
            try:
                r = s.get(url, timeout=(10, 30), verify=verify, allow_redirects=True)
                r.raise_for_status()
                return r, (not verify), None
            except requests.exceptions.SSLError as e:
                last_err = "SSL प्रमाणपत्र की दिक्कत: " + str(e)[:120]
                continue  # अगली बार बिना जाँच के कोशिश
            except requests.exceptions.HTTPError as e:
                code = e.response.status_code if e.response is not None else 0
                last_err = "HTTP %s" % code
                if code in (401, 403, 404, 410):
                    return None, False, last_err
                break
            except requests.RequestException as e:
                last_err = "%s: %s" % (type(e).__name__, str(e)[:140])
                break
        time.sleep(3)
    return None, False, last_err


def extract(content, base_url, src):
    soup = BeautifulSoup(content, PARSER)
    for t in soup(["script", "style", "noscript", "template"]):
        t.decompose()
    mode = src.get("mode", "teach")
    out, seen = [], set()
    total_links = 0
    for a in soup.find_all("a", href=True):
        href = a["href"].strip()
        if not href or href.startswith(("#", "javascript:", "mailto:", "tel:", "whatsapp:", "sms:")):
            continue
        url = urljoin(base_url, href).split("#")[0]
        host = urlparse(url).netloc.lower()
        if any(h in host for h in SOCIAL):
            continue
        total_links += 1
        title = link_title(a)
        if len(title) < 6 or NAV_RX.match(title):
            continue
        match_text = title + " " + unquote(urlparse(url).path.rsplit("/", 1)[-1])
        if not passes(mode, match_text):
            continue
        norm = re.sub(r"\s+", " ", title.lower())
        iid = hashlib.sha1(("%s|%s|%s" % (src["id"], norm, url)).encode("utf-8")).hexdigest()[:16]
        if iid in seen:
            continue
        seen.add(iid)
        topics, types, levels, subjects, date_hint = classify(match_text, src)
        out.append({
            "id": iid, "title": title, "url": url, "source": src["id"],
            "source_name": src["name"], "region": src.get("region", "bihar"),
            "state": src.get("state", ""), "topics": topics, "types": types,
            "levels": levels, "subjects": subjects, "date_hint": date_hint,
            "rank": len(out),
        })
        if len(out) >= MAX_ITEMS_PER_SOURCE:
            break
    return out, total_links


def check_source(src):
    r, insecure, err = fetch(src["url"])
    if r is None:
        return {"src": src, "ok": False, "error": err}
    try:
        items, total_links = extract(r.content, r.url, src)
    except Exception as e:  # पार्सिंग में गड़बड़ी
        return {"src": src, "ok": False, "error": "पन्ना पढ़ने में गड़बड़ी: %s" % str(e)[:120]}
    return {"src": src, "ok": True, "items": items, "total_links": total_links,
            "insecure": insecure, "final_url": r.url}


# ---------------------------------------------------------------- फ़ाइलें
def load_json(path, default=None):
    try:
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return default


def save_json(path, obj):
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, separators=(",", ":"))
    os.replace(tmp, path)


def empty_data(cfg):
    return {
        "generated": None, "last_checked": None,
        "interval_hours": cfg.get("interval_hours", 2),
        "new_window_hours": NEW_WINDOW_HOURS,
        "meta": {"subjects": list(SUBJECT_RX.keys())},
        "sources": {}, "items": [], "changes": [], "run": {"first_run": True},
    }


# ---------------------------------------------------------------- टेलीग्राम (वैकल्पिक)
def telegram(new_items):
    token = os.environ.get("TELEGRAM_BOT_TOKEN")
    chat = os.environ.get("TELEGRAM_CHAT_ID")
    if not token or not chat or not new_items:
        return
    lines = ["🆕 %d नई सूचनाएँ" % len(new_items), ""]
    for it in new_items[:25]:
        lines.append("• %s\n  (%s)\n  %s" % (it["title"], it["source_name"], it["url"]))
    if len(new_items) > 25:
        lines.append("\n… और %d सूचनाएँ वेबसाइट पर देखिए" % (len(new_items) - 25))
    text = "\n".join(lines)
    chunks, cur = [], ""
    for line in text.split("\n"):
        if len(cur) + len(line) + 1 > 3500:
            chunks.append(cur)
            cur = ""
        cur += line + "\n"
    if cur:
        chunks.append(cur)
    for c in chunks:
        try:
            requests.post("https://api.telegram.org/bot%s/sendMessage" % token,
                          json={"chat_id": chat, "text": c, "disable_web_page_preview": True}, timeout=20)
        except Exception as e:
            print("टेलीग्राम नहीं गया:", e)


# ---------------------------------------------------------------- मुख्य काम
def main():
    cfg = load_json(SOURCES_FILE, {"sources": []})
    sources = cfg.get("sources", [])
    if "--init" in sys.argv:
        data = empty_data(cfg)
        for s in sources:
            data["sources"][s["id"]] = {
                "name": s["name"], "url": s["url"], "region": s.get("region", "bihar"),
                "state": s.get("state", ""), "status": "pending", "item_count": 0,
                "consecutive_failures": 0, "last_ok": None, "last_error": None,
            }
        save_json(DATA_FILE, data)
        print("खाली data.json बन गई:", DATA_FILE)
        return

    prev = load_json(DATA_FILE) or empty_data(cfg)
    prev_sources = prev.get("sources", {})
    prev_items = {it["id"]: it for it in prev.get("items", [])}
    now = now_utc()
    now_s = iso(now)

    with ThreadPoolExecutor(max_workers=WORKERS) as ex:
        results = list(ex.map(check_source, sources))

    items_by_id = dict(prev_items)
    new_items, changes = [], []
    statuses = {}

    for res in results:
        src = res["src"]
        sid = src["id"]
        ps = prev_sources.get(sid, {})
        st = {
            "name": src["name"], "url": src["url"], "region": src.get("region", "bihar"),
            "state": src.get("state", ""), "last_ok": ps.get("last_ok"),
            "last_error": ps.get("last_error"), "page_hash": ps.get("page_hash"),
            "item_count": ps.get("item_count", 0), "consecutive_failures": ps.get("consecutive_failures", 0),
        }
        if not res["ok"]:
            st["status"] = "error"
            st["last_error"] = res["error"]
            st["consecutive_failures"] += 1
            f = st["consecutive_failures"]
            if f == 1 or f % 12 == 0:
                changes.append({"time": now_s, "source": sid, "source_name": src["name"], "kind": "down",
                                "text": "साइट नहीं खुली (%s)" % res["error"], "url": src["url"]})
            statuses[sid] = st
            print("[गड़बड़]", sid, res["error"])
            continue

        first_time = not ps.get("last_ok")
        found = res["items"]
        ids_now = []
        added = []
        for it in found:
            ids_now.append(it["id"])
            old = items_by_id.get(it["id"])
            if old:
                old.update({k: it[k] for k in ("title", "url", "topics", "types", "levels", "subjects",
                                               "date_hint", "rank", "source_name", "region", "state")})
                old["last_seen"] = now_s
            else:
                it["first_seen"] = now_s
                it["last_seen"] = now_s
                it["baseline"] = bool(first_time)
                items_by_id[it["id"]] = it
                if not first_time:
                    added.append(it)
        new_items.extend(added)

        page_hash = hashlib.sha1("\n".join(sorted(ids_now)).encode("utf-8")).hexdigest()
        prev_count = ps.get("item_count", 0)
        warn = None
        if res["total_links"] == 0:
            warn = "इस पन्ने पर एक भी लिंक नहीं मिला। पन्ना JavaScript से बनता हो सकता है, या ढाँचा बदल गया है।"
        elif prev_count >= 5 and len(found) == 0:
            warn = "पहले %d सूचनाएँ मिलती थीं, अब 0। साइट का ढाँचा बदला हो सकता है।" % prev_count
        elif prev_count >= 10 and len(found) < prev_count * 0.3:
            warn = "सूचनाएँ %d से घटकर %d रह गईं। साइट का ढाँचा बदला हो सकता है।" % (prev_count, len(found))

        if ps.get("status") == "error":
            changes.append({"time": now_s, "source": sid, "source_name": src["name"], "kind": "recovered",
                            "text": "साइट फिर खुलने लगी", "url": src["url"]})
        if added:
            changes.append({"time": now_s, "source": sid, "source_name": src["name"], "kind": "new_items",
                            "text": "%d नई सूचना मिली" % len(added), "url": src["url"]})
        elif ps.get("page_hash") and ps["page_hash"] != page_hash:
            changes.append({"time": now_s, "source": sid, "source_name": src["name"], "kind": "page_changed",
                            "text": "पन्ने के लिंक बदले (कोई नई सूचना नहीं)", "url": src["url"]})
        if warn and warn != ps.get("warning"):
            changes.append({"time": now_s, "source": sid, "source_name": src["name"], "kind": "structure",
                            "text": warn, "url": src["url"]})

        st.update({"status": "warn" if warn else "ok", "warning": warn, "last_ok": now_s,
                   "last_error": None, "page_hash": page_hash, "item_count": len(found),
                   "consecutive_failures": 0, "ssl_insecure": bool(res.get("insecure"))})
        if res.get("final_url") and res["final_url"] != src["url"]:
            st["final_url"] = res["final_url"]
        statuses[sid] = st
        print("[ठीक]" if not warn else "[चेतावनी]", sid, "लिंक:", len(found), "नए:", len(added))

    # पुरानी सूचनाएँ हटाना, गिनती सीमित करना
    cutoff = now - timedelta(days=KEEP_DAYS)
    kept = []
    for it in items_by_id.values():
        ls = parse_iso(it.get("last_seen", "")) or now
        if ls >= cutoff:
            kept.append(it)
    kept.sort(key=lambda x: (x.get("first_seen", ""), -x.get("rank", 0)), reverse=True)
    kept = kept[:MAX_TOTAL_ITEMS]

    all_changes = (changes + prev.get("changes", []))[:MAX_CHANGES]

    data = {
        "generated": now_s, "last_checked": now_s,
        "interval_hours": cfg.get("interval_hours", 2),
        "new_window_hours": NEW_WINDOW_HOURS,
        "meta": {"subjects": list(SUBJECT_RX.keys())},
        "sources": statuses, "items": kept, "changes": all_changes,
        "run": {"first_run": not prev.get("items"), "new_count": len(new_items),
                "ok": sum(1 for s in statuses.values() if s["status"] in ("ok", "warn")),
                "failed": sum(1 for s in statuses.values() if s["status"] == "error"),
                "total": len(statuses)},
    }
    save_json(DATA_FILE, data)
    print("कुल %d स्रोत, चालू %d, बंद %d, नई सूचनाएँ %d" %
          (data["run"]["total"], data["run"]["ok"], data["run"]["failed"], len(new_items)))
    telegram(new_items)


if __name__ == "__main__":
    main()
