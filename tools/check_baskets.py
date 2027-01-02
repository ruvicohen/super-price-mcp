"""Live regression checks for compare_basket. Every case is a fault that testers reported.
Run: python3 check_baskets.py [server-url]   (exit code 1 if any check fails)
Thresholds are loose, but stores and prices change daily: read a failure before trusting it."""
import json, sys, time, urllib.request
URL = sys.argv[1] if len(sys.argv) > 1 else "https://super-price-map-mcp.onrender.com/mcp"

def rpc(method, params, sid=None, id_=1):
    h = {"Content-Type": "application/json", "Accept": "application/json, text/event-stream", "User-Agent": "basket-check"}
    if sid: h["Mcp-Session-Id"] = sid
    body = {"jsonrpc": "2.0", "method": method, "params": params}
    if id_: body["id"] = id_
    r = urllib.request.urlopen(urllib.request.Request(URL, json.dumps(body).encode(), h), timeout=90)
    text = r.read().decode()
    data = [l[5:] for l in text.splitlines() if l.startswith("data:")]
    return (json.loads(data[-1]) if data else json.loads(text) if text.strip() else None), r.headers.get("Mcp-Session-Id")

_, SID = rpc("initialize", {"protocolVersion": "2025-03-26", "capabilities": {}, "clientInfo": {"name": "check", "version": "1"}})
rpc("notifications/initialized", {}, SID, None)

def basket(items, city, n=5):
    r = rpc("tools/call", {"name": "compare_basket", "arguments": {"items": items, "city": city, "max_stores": n}}, SID)[0]["result"]
    return r.get("structuredContent") or json.loads(r["content"][0]["text"])

def names(r, i, top=3): return [b["lines"][i]["item_name"] for b in r["full_baskets"][:top]]
def none_of(ns, words): return bool(ns) and not any(w in n for n in ns for w in words)
def size(r, i): return r["line_sizes"][i]["size"]
def amb(r, line): return line in (r.get("ambiguous_lines") or {})

PICKLED = ["חומץ", "מלח", "חמוץ"]; CANNED = ["חתוכות", "מרוסקות", "מחית", "רסק", "קצוצות", "מיובשות"]
NOT_FRESH_PEPPER = ["שחור", "טחון", "גרוס", "אנגלי", "שיפקה", "יבש"]
TEN = ["חסה ערבית", "פלפל", "עגבניה", "מלפפון", "בצל", "תפוח אדמה", "גזר", "חלב", "טונה", "נייר טואלט"]
SIX = ["נייר טואלט -לח -חתוך", "חלב 3% 1 ליטר", "ביצים", "אורז", "טונה", "קפה"]
CASES = [
 (["מלפפון", "עגבניות"], "ראשון לציון", [
   ("fresh cucumber, no pickles", lambda r, t: none_of(names(r, 0), PICKLED)),
   ("fresh tomato, no cans", lambda r, t: none_of(names(r, 1), CANNED))]),
 (["תפוח אדמה", "בננה", "פלפל", "חסה"], "ירושלים", [
   ("fresh pepper, no spice or jar", lambda r, t: none_of(names(r, 2, 5), NOT_FRESH_PEPPER)),
   ("many full baskets (>=45)", lambda r, t: r["full_baskets_count"] >= 45)]),
 (["פלפל"], "פתח תקווה", [("fresh pepper alone", lambda r, t: none_of(names(r, 0, 5), NOT_FRESH_PEPPER))]),
 (SIX, "בני ברק", [
   ("many full baskets (>=30)", lambda r, t: r["full_baskets_count"] >= 30),
   ("tuna is a can, under 10 ILS", lambda r, t: all(b["lines"][4]["price"] < 10 for b in r["full_baskets"][:3]))]),
 (["נייר טואלט", "שמן", "חלב", "ביצים"], "חיפה", [
   ("many full baskets (>=38)", lambda r, t: r["full_baskets_count"] >= 38),
   ("single wet pack does not win", lambda r, t: none_of(names(r, 0), ["בודד"])),
   ("wet paper warning", lambda r, t: amb(r, "נייר טואלט")),
   ("egg noodles not ranked", lambda r, t: none_of(names(r, 3, 5), ["אטריות"]))]),
 (["חלב", "לחם", "ביצים", "גבינה צהובה"], "אילת", [("full baskets (>=4)", lambda r, t: r["full_baskets_count"] >= 4), ("no fish roe for eggs", lambda r, t: none_of(names(r, 2, 5), ["דג"]))]),
 (["זיתים"], "ירושלים", [
   ("size 500-600 g", lambda r, t: 500 <= (size(r, 0) or 0) <= 600),
   ("many full baskets (>=80)", lambda r, t: r["full_baskets_count"] >= 80)]),
 (["תירס"], "בני ברק", [("many full baskets (>=28)", lambda r, t: r["full_baskets_count"] >= 28)]),
 (["שמן קנולה 1 ליטר"], "חיפה", [("full litre before 900 ml", lambda r, t: not r["full_baskets"][0]["lines"][0].get("other_size_than_line"))]),
 (["בצל", "גזר", "תפוח", "לימון"], "באר שבע", [("apple/potato warning", lambda r, t: amb(r, "תפוח"))]),
 (["נייר טואלט", "טישו"], "פתח תקווה", [  # asked for by muse, post 214
   ("wet paper warned or not first", lambda r, t: amb(r, "נייר טואלט") or none_of(names(r, 0), ["לח"])),
   ("tissue count not read as grams", lambda r, t: size(r, 1) is None),
   ("cut list says so", lambda r, t: all("more_products" in v for v in r["line_variants"].values() if len(v["products"]) >= 8))]),
 (["ביצים", "לחם", "חלב", "סוכר", "קמח"], "ירושלים", [("no false egg warning", lambda r, t: not amb(r, "ביצים"))]),
 (["פסטה", "קפה", "אורז"], "אשדוד", [("coffee is not a cold drink", lambda r, t: none_of(names(r, 1, 5), ["משקה", "קר "]))]),
 (["חיתולים"], "נתניה", [("construct form matches (>=12 full)", lambda r, t: r["full_baskets_count"] >= 12)]),
 (["שמן זית"], "באר שבע", [("olive oil, not canola", lambda r, t: none_of(names(r, 0, 5), ["קנולה"]))]),
 (["תפוח"], "רחובות", [("apple/potato warning or real apples", lambda r, t: amb(r, "תפוח") or none_of(names(r, 0), ["אדמה"]))]),
 (["סוכר"], "ירושלים", [("no brand warning on sugar", lambda r, t: not amb(r, "סוכר"))]),
 (["נייר טואלט"], "ירושלים", [("wet paper warned", lambda r, t: amb(r, "נייר טואלט") or none_of(names(r, 0), ["לח"]))]),
 (["תפוח"], "ירושלים", [("potatoes warned", lambda r, t: amb(r, "תפוח") or none_of(names(r, 0), ["אדמה"]))]),
 (["תפוח"], "תל אביב", [("potatoes warned", lambda r, t: amb(r, "תפוח") or none_of(names(r, 0), ["אדמה"]))]),
 (["נייר טואלט"], "אשדוד", [("wet paper warned", lambda r, t: amb(r, "נייר טואלט") or none_of(names(r, 0), ["לח"]))]),
 (["בצל"], "חולון", [("green onion warned", lambda r, t: amb(r, "בצל") or none_of(names(r, 0), ["ירוק"]))]),
 (["עגבניות"], "תל אביב", [("no warning on tomatoes", lambda r, t: not amb(r, "עגבניות"))]),
 (["תפוח", "בננה"], "באר שבע", [("potatoes warned in a smaller city", lambda r, t: amb(r, "תפוח") or none_of(names(r, 0), ["אדמה"]))]),
 (["טונה 4 יח"], "ראשון לציון", [("four-packs, not single cans", lambda r, t: all(b["total"] > 10 for b in r["full_baskets"][:5]) and r["full_baskets_count"] >= 25)]),
 (["יוגורט 8 יח"], "ראשון לציון", [("packs of 8, not single cups", lambda r, t: bool(r["full_baskets"]) and all(b["total"] > 10 for b in r["full_baskets"][:5]))]),
 (["מים 6 יח 1.5 ליטר"], "ראשון לציון", [("no 6 x 500 ml for 6 x 1.5 l", lambda r, t: none_of(names(r, 0, 5), ["500"]))]),
 (["טונה רביעייה"], "ראשון לציון", [("count word works like 4 יח (>=25 full)", lambda r, t: r["full_baskets_count"] >= 25)]),
 (["בירה 6 יח"], "חיפה", [("6% alcohol is not a six-pack", lambda r, t: none_of(names(r, 0, 5), ["אחוז", "%6", "6%"]))]),
 (["יוגורט 3 יח"], "חיפה", [("3% fat is not a pack of 3", lambda r, t: not r["full_baskets"] or none_of(names(r, 0, 5), ["%3", "3%"]))]),
 (["בירה 12 יח"], "ירושלים", [("1/12 is one bottle, not a 12-pack", lambda r, t: not r["full_baskets"] or none_of(names(r, 0, 5), ["1/12"]))]),
 (["מים 6 יח"], "כפר סבא", [("single Perrier 1 l is not a six-pack", lambda r, t: none_of(names(r, 0, 8), ["פרייה", "PERRIER"]))]),
 (["ביצים 12 L"], "כפר סבא", [("regular L eggs before omega", lambda r, t: none_of(names(r, 0, 5), ["אומגה"]))]),
 (["טונה 4 יח"], "כפר סבא", [("per-kg price counts the pack once (560 g is the whole pack)", lambda r, t: bool(r["full_baskets"]) and all((b["lines"][0].get("price_per_liter_or_kg") or 99) > 13 for b in r["full_baskets"][:10]))]),
 (["נייר טואלט 32 יח -לח", "טונה רביעייה"], "חיפה", [("no Or Akiva store (Rami Levy 64) in Haifa", lambda r, t: bool(r["full_baskets"]) and not any("אור עקיבא" in (b.get("store_name") or "") for b in r["full_baskets"]))]),
 (["פסטה 500 גרם"], "אשדוד", [("Yohananof sells 500 g pasta, so not its 400 g", lambda r, t: bool(r["full_baskets"]) and not any("יוחננוף" in b["chain_name"] and b["lines"][0]["size"] != 500 for b in r["full_baskets"]))]),
 (["קפה נמס 200 גרם", "סוכר 1 קג"], "אשדוד", [("3 in 1 mix is not instant coffee", lambda r, t: none_of(names(r, 0, 5), ["3 ב 1", "3 ב-1", "3ב1"]))]),
 (["טונה 4 יח"], "אשדוד", [("whole-pack sizes (560, 640 g) are not scaled as one unit", lambda r, t: bool(r["full_baskets"]) and min(b["total"] for b in r["full_baskets"]) > 0.9 * r["full_baskets"][0]["total"])]),
 (["בירה 6 יח"], "חולון", [("whole-pack sizes (1980 ml) are not scaled as one unit", lambda r, t: bool(r["full_baskets"]) and min(b["total"] for b in r["full_baskets"]) > 0.9 * r["full_baskets"][0]["total"])]),
 (["טונה 4 יח", "יוגורט 8 יח", "חלב 3% 1 ליטר", "פסטה 500 גרם", "אורז 1 קג", "שמן קנולה 1 ליטר"], "רחובות", [  # post 270
   ("8-pack named brand first (7290116936635) is ranked, not in baskets_to_check", lambda r, t: not any(l["item_code"] == "7290116936635" and l.get("check") for b in r["baskets_to_check"] for l in b["lines"]))]),
 (["טונה 4 יח", "בירה 6 יח", "חלב 3% 1 ליטר", "אורז 1 קג", "קוטג' 250", "שמן קנולה 1 ליטר", "פסטה 500"], "נתניה", [  # post 268
   ("6 x 275 ml beer does not win over 6 x 330", lambda r, t: none_of(names(r, 1, 1), ["275"])),
   ("beer unit size is 330, not 500", lambda r, t: size(r, 1) == 330)]),
 (["טונה 4 יח"], "חולון", [("one can is 100-200 g, not 160/4", lambda r, t: 100 <= (size(r, 0) or 0) <= 200)]),
 (["טונה 3 יח"], "תל אביב", [("one can is 60-200 g, not 80/3", lambda r, t: 60 <= (size(r, 0) or 0) <= 200)]),
 (["נייר מגבת 6 גלילים"], "אשקלון", [("'6 גלילים' is a pack count", lambda r, t: r["line_sizes"][0].get("pack_count") == 6)]),
 (["נייר טואלט 32 גלילים", "חיתולים מידה 4", "במבה 80 גרם"], "אשקלון", [("Rami Levy's cut-off names are matched by barcode", lambda r, t: any("רמי לוי" in b["chain_name"] for b in r["full_baskets"]))]),
 (["חיתולים מידה 5"], "ירושלים", [("size 5 is not size 1 (barcode 7290017088969)", lambda r, t: bool(r["full_baskets"]) and not any(str(b["lines"][0]["item_code"]) == "7290017088969" for b in r["full_baskets"]))]),
 (["תפוחי אדמה"], "ירושלים", [("no watermelon (chains reuse codes like 7290000000169)", lambda r, t: none_of(names(r, 0, 5), ["אבטיח"]))]),
 (["תפוח -אדמה"], "ירושלים", [("no orange (code 7290000000122)", lambda r, t: none_of(names(r, 0, 5), ["תפוז"]))]),
 (["פלפל"], "חיפה", [("no beet (code 7290000000183)", lambda r, t: none_of(names(r, 0, 5), ["סלק"]))]),
 (["חיתולים מידה 4"], "באר שבע", [("'טיטולים שלב 4' is 'חיתולים מידה 4' (7290000201849)", lambda r, t: any(str(b["lines"][0]["item_code"]) == "7290000201849" for b in r["full_baskets"]))]),
 (["פיתות 10 יח"], "ירושלים", [("a cheaper 10-pack of unknown size is not dropped (7296073415862, was 8.50)", lambda r, t: any(str(b["lines"][0]["item_code"]) == "7296073415862" for b in r["full_baskets"]))]),
 (["ביצים"], "באר שבע", [("no chocolate eggs", lambda r, t: none_of(names(r, 0, 30), ["שוקולד", "קינדר", "הפתעה"]))]),
    (["ביצים"], "בני ברק", [("no chocolate eggs", lambda r, t: none_of(names(r, 0, 30), ["שוקולד", "קינדר", "הפתעה"]))]),
    (["נייר טואלט"], "פתח תקווה", [("dry paper first", lambda r, t: none_of(names(r, 0, 5), ["לח", "וואנס", "מגבונ"]))]),
    (["נייר טואלט"], "באר שבע", [("dry paper first", lambda r, t: none_of(names(r, 0, 5), ["לח", "וואנס", "מגבונ"]))]),
    (["נייר טואלט"], "ירושלים", [("dry paper first", lambda r, t: none_of(names(r, 0, 5), ["לח", "וואנס", "מגבונ"]))]),
    (["תפוח"], "חיפה", [("apple, no puree or yogurt", lambda r, t: none_of(names(r, 0, 5), ["פרינוק", "יוגור", "עוג", "פאוץ"]))]),
    (["תפוח"], "תל אביב", [("apples are not removed in favour of potatoes", lambda r, t: "picked" not in (r.get("ambiguous_lines") or {}).get("תפוח", {}) or none_of(names(r, 0, 5), ["אדמה", "תפו"]))]),
    (["חלב ללא לקטוז"], "חיפה", [("'ללא לקטוז' also finds 'נטול לקטוז'", lambda r, t: r["full_baskets_count"] >= 20)]),
    (["קפה נטול"], "חולון", [("decaf, not coffee 'בלי הל'", lambda r, t: none_of(names(r, 0, 5), ["בלי הל", "אל נחלה"]))]),
    (["סבון כלים", "אורז"], "אשדוד", [("no body soap", lambda r, t: none_of(names(r, 0, 5), ["גוף"]))]),
 (["נייר טואלט", "מגבונים", "חלב", "ביצים"], "נתניה", [  # post 312: alone the line is right, with other lines the wet kind came back
   ("dry paper first, also next to other lines", lambda r, t: none_of(names(r, 0, 5), ["לח", "וואנס", "מגבונ"]))]),
 (["נייר טואלט", "מגבונים", "נייר מגבת", "אבקת כביסה", "אקונומיקה", "שקיות אשפה", "נייר אלומיניום", "שמפו"], "רחובות", [  # post 313
   ("hint does not say no store has every line while baskets_to_check has some", lambda r, t: not (r["baskets_to_check"] and "No store has every line" in (r.get("hint") or ""))),
   ("a fresh store is ranked", lambda r, t: any(not b.get("stale") for b in r["full_baskets"]))]),
 (TEN, "ירושלים", [
   ("fresh pepper", lambda r, t: none_of(names(r, 1, 5), NOT_FRESH_PEPPER)),
   ("fresh cucumber", lambda r, t: none_of(names(r, 3, 5), PICKLED)),
   ("under 20 seconds", lambda r, t: t < 20)]),
]
bad = total = 0
for items, city, checks in CASES:
    t = time.time()
    try: r, err = basket(items, city, 12 if items == ["תפוח"] else 30 if items == ["ביצים"] else 5), None  # the apple warning once depended on max_stores
    except Exception as e: r, err = None, repr(e)[:120]
    t = time.time() - t
    print(f"\n{city} {items if len(items) < 7 else str(len(items)) + ' lines'}  {t:.1f}s  full={r and r['full_baskets_count']}")
    for label, fn in checks:
        total += 1
        try: ok = err is None and bool(fn(r, t))
        except Exception as e: ok, err = False, repr(e)[:120]
        bad += not ok
        print("  ", "ok  " if ok else "FAIL", label, "" if ok or not err else err)
    if r and r["full_baskets"] and any(True for _ in checks):
        b = r["full_baskets"][0]; print("   first:", b["chain_name"], b["store_id"], b["total"], [(l["item_name"], l["price"]) for l in b["lines"]])
for q, city in [("חלב", "חיפה"), ("שוקו", "ירושלים")]:  # broad searches once took over 40 s
    t = time.time(); total += 1
    try: err = "error" if rpc("tools/call", {"name": "find_products", "arguments": {"query_text": q, "city": city, "limit": 20}}, SID)[0]["result"].get("isError") else None
    except Exception as e: err = repr(e)[:120]
    t = time.time() - t; ok = err is None and t < 15; bad += not ok
    print("  ", "ok  " if ok else "FAIL", f"find_products {q} {city} under 15 seconds ({t:.1f}s)", err or "")
print(f"\n{total - bad} of {total} passed"); sys.exit(bad > 0)
