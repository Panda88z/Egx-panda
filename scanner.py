#!/usr/bin/env python3
"""Egx-panda — EGX breakout -> retest -> entry-candle scanner.

Scans ALL stocks listed on the Egyptian Exchange (universe pulled live
from TradingView, ~300 symbols; EGX30 / EGX70 / EGX33 membership is kept
as a tag on the stocks that belong to an index) for one specific
price-action model:

    1. BREAKOUT      a daily close above the prior 20-session high,
                     on volume >= 1.4x the prior 20-session average
    2. RETEST        price pulls back and its low touches the breakout
                     level (within -3% / +3%) without a daily close
                     more than 2% below it
    3. ENTRY CANDLE  the latest session prints a strong bullish candle
                     closing in the top 30% of its range and above the
                     prior session's high — or a hammer at the level

Every stock is classified into one stage, with the NUMBERS behind the
call: why a breakout is holding or failed (dates, closes, % distances,
volumes), and exactly what signal is still being waited for (the trigger
price, the volume needed, the invalidation level).

    FULL_PATTERN    breakout + retest + entry candle  (model complete)
    IN_RETEST       breakout + retest, waiting for an entry candle
    BROKE_OUT       broke out on the latest session, no retest yet
    WAITING_RETEST  broke out earlier, pullback has not touched yet
    NEAR_BREAKOUT   within 3% of the 20-day high and above MA50
    FAILED          a close >2% below the breakout level killed it
    NO_BREAKOUT     nothing in the model right now

Data source: TradingView (screener + chart feed, data.tradingview.com).
No Yahoo data is used anywhere.

This is a pattern filter for further human review. It is NOT investment
advice and it does not place trades.

Usage:
    pip install -r requirements.txt
    python scanner.py                    # ALL EGX stocks + Excel + report
    python scanner.py EFID LCSW          # only these tickers
    python scanner.py --indices-only     # only EGX30/EGX70/EGX33 members
    python scanner.py --no-excel         # skip the Excel workbook

Outputs (next to this file):
    scan_results.json   full machine-readable result
    scan_report.md      human-readable summary
    scan_report.xlsx    organised workbook: summary + one sheet per stage,
                        with reasons and "waiting for" columns
"""

import datetime
import json
import os
import random
import re
import string
import sys
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor

import websocket  # websocket-client

HERE = os.path.dirname(os.path.abspath(__file__))

# --------------------------------------------------------------------------
# Index membership (tags). The full tradable universe is fetched live from
# TradingView below; these lists only mark which index a stock belongs to.
# --------------------------------------------------------------------------
EGX30 = ["CCAP", "COMI", "TMGH", "ETEL", "HRHO", "ORAS", "BTFH", "AMOC", "GBCO",
         "ORHD", "EAST", "VLMRA", "SKPC", "FWRY", "ABUK", "EMFD", "PHDC", "EFIH",
         "RAYA", "MFPC", "HELI", "EGAL", "JUFO", "CLHO", "ISPH", "MCQE", "EFID",
         "ADIB", "RMDA", "ALCN", "VLMR"]
EGX33_SHARIAH = ["TMGH", "ETEL", "MTIE", "ORAS", "AMOC", "MPCO", "ORHD", "SKPC",
                 "PHDC", "EFIH", "EGAL", "JUFO", "CLHO", "ISPH", "ATQA", "OCDI",
                 "MCQE", "MASR", "EFID", "ARCC", "ADIB", "LCSW", "ICFC", "GOUR",
                 "RMDA", "ORWE", "ACGC", "ETRS", "SAUD", "IFAP", "RACC", "FAIT",
                 "EGAS", "FAITA"]
EGX70 = ["SWDY", "QNBE", "CIEB", "EXPA", "HDBK", "BINV", "OIH", "EGCH", "ARCC",
         "ORWE", "SUGR", "TALM", "CIRA", "ELKA", "UNIT", "ELSH", "EGTS", "MOIL",
         "ETRS", "LCSW", "ATQA", "ACGC", "RACC", "IFAP", "MASR", "PHAR", "CNFN",
         "ACTF", "ASPI", "AIH", "GDWA", "BONY", "ELEC", "AFMC", "ATLC", "UEGC",
         "MENA", "ODIN", "MOED", "SIPC", "ZEOT", "BIOC", "UBEE", "EGBE", "AMIA",
         "ASCM", "ISMA", "CCRS", "ACAMD", "AJWA", "AMER", "ARAB", "AREH", "ECAP",
         "ISMQ", "KABO", "MBSC", "MPRC", "MPCI", "OLFI", "DOMT", "MTIE", "OCDI",
         "GOUR", "EGAS", "FAIT", "MPCO", "ICFC", "DSCW", "PRMH", "NAHO", "KRDI",
         "EASB", "UNIP", "WATP", "RAKT", "CEFM", "MICH", "POUL", "MEPA"]

NAMES_AR = {
    "COMI": "التجاري الدولي", "TMGH": "طلعت مصطفى", "FWRY": "فوري", "HRHO": "هيرميس",
    "EFIH": "إي فاينانس", "ADIB": "أبوظبي الإسلامي", "SAUD": "البركة",
    "CIEB": "كريدي أجريكول", "FAIT": "بنك فيصل الإسلامي", "QNBE": "قطر الوطني",
    "HDBK": "التعمير والإسكان", "EGBE": "المصري الخليجي", "CCAP": "القلعة",
    "OIH": "أوراسكوم للاستثمار", "PHDC": "بالم هيلز", "HELI": "مصر الجديدة",
    "OCDI": "سوديك", "EMFD": "إعمار مصر", "ORHD": "أوراسكوم للتنمية",
    "ORAS": "أوراسكوم للإنشاء", "ELSH": "الشمس للإسكان", "AMER": "عامر جروب",
    "UNIT": "المتحدة للإسكان", "SWDY": "السويدي إليكتريك", "ABUK": "أبوقير للأسمدة",
    "EGCH": "كيما", "SKPC": "سيدي كرير", "AMOC": "أموك", "EGAL": "مصر للألومنيوم",
    "ORWE": "النساجون الشرقيون", "EGAS": "غاز مصر", "SUGR": "الدلتا للسكر",
    "MICH": "مصر للكيماويات", "ASCM": "أسيك للتعدين", "ARCC": "العربية للأسمنت",
    "JUFO": "جهينة", "EFID": "إيديتا", "DOMT": "دومتي", "OLFI": "عبور لاند",
    "EAST": "الشرقية للدخان", "POUL": "القاهرة للدواجن", "MPCO": "المنصورة للدواجن",
    "AJWA": "أجواء", "DSCW": "دايس", "PHAR": "إيبيكو", "RMDA": "راميدا",
    "CLHO": "كليوباترا", "ISPH": "ابن سينا فارما", "ETEL": "المصرية للاتصالات",
    "RAYA": "راية", "ALCN": "الإسكندرية للحاويات", "MOIL": "ماريديف",
    "LCSW": "ليسيكو", "ICFC": "الدولية للأسمدة", "MENA": "مينا للاستثمار",
    "UBEE": "المصرف المتحد", "KABO": "كابو", "ELEC": "الكابلات الكهربائية",
    "CRST": "كرستمارك", "TALM": "تعليم", "CIRA": "سيرا للتعليم",
}


def index_map():
    u = {}
    for t in EGX30:
        u.setdefault(t, set()).add("EGX30")
    for t in EGX70:
        u.setdefault(t, set()).add("EGX70")
    for t in EGX33_SHARIAH:
        u.setdefault(t, set()).add("EGX33")
    return u


def fetch_all_egx():
    """All EGX-listed common stocks from TradingView's screener.
    Returns {ticker: english_description}. Raises on failure."""
    body = {"markets": ["egypt"],
            "symbols": {"query": {"types": []}, "tickers": []},
            "options": {"lang": "en"},
            "columns": ["name", "description", "type", "subtype"],
            "range": [0, 1000],
            "filter": [{"left": "exchange", "operation": "equal", "right": "EGX"},
                       {"left": "type", "operation": "equal", "right": "stock"}]}
    req = urllib.request.Request(
        "https://scanner.tradingview.com/global/scan?label-product=symbols",
        data=json.dumps(body).encode(),
        headers={"Content-Type": "application/json", "User-Agent": "Mozilla/5.0",
                 "Origin": "https://www.tradingview.com"})
    d = json.load(urllib.request.urlopen(req, timeout=30))
    out = {}
    for x in d.get("data", []):
        name, desc = x["d"][0], x["d"][1]
        out[name] = desc or name
    if len(out) < 150:
        raise RuntimeError(f"suspiciously small EGX universe: {len(out)}")
    return out


# --------------------------------------------------------------------------
# TradingView chart-feed history (guest token, read-only).
# --------------------------------------------------------------------------
def _frame(obj):
    s = json.dumps(obj, separators=(",", ":"))
    return f"~m~{len(s)}~m~{s}"


def _parse(raw):
    out = []
    for part in re.split(r"~m~\d+~m~", raw):
        if not part:
            continue
        if part.startswith("~h~"):
            out.append(("heartbeat", part[3:]))
            continue
        try:
            out.append(("json", json.loads(part)))
        except Exception:
            pass
    return out


def fetch_history(symbol, exchange="EGX", n_bars=120, timeout=25):
    cs = "cs_" + "".join(random.choices(string.ascii_lowercase, k=12))
    ws = websocket.create_connection(
        "wss://data.tradingview.com/socket.io/websocket?from=symbols%2F&date=2026-01-01",
        header={"Origin": "https://www.tradingview.com",
                "User-Agent": "Mozilla/5.0"},
        timeout=timeout)
    bars = {}
    try:
        ws.send(_frame({"m": "set_auth_token", "p": ["unauthorized_user_token"]}))
        ws.send(_frame({"m": "chart_create_session", "p": [cs, ""]}))
        sym = json.dumps({"symbol": f"{exchange}:{symbol}",
                          "adjustment": "splits", "session": "regular"})
        ws.send(_frame({"m": "resolve_symbol", "p": [cs, "symbol_1", "=" + sym]}))
        ws.send(_frame({"m": "create_series", "p": [cs, "s1", "s1", "symbol_1", "1D", n_bars]}))
        deadline = time.time() + timeout
        while time.time() < deadline:
            try:
                raw = ws.recv()
            except websocket.WebSocketTimeoutException:
                break
            for kind, payload in _parse(raw):
                if kind == "heartbeat":
                    ws.send(f"~m~{len('~h~' + payload)}~m~~h~{payload}")
                    continue
                if not isinstance(payload, dict):
                    continue
                if payload.get("m") == "timescale_update":
                    for series in payload["p"][1].values():
                        for bar in series.get("s", []):
                            v = bar["v"]  # [time, open, high, low, close, volume]
                            bars[int(v[0])] = v
                    if bars:
                        return [bars[k] for k in sorted(bars)]
                if payload.get("m") in ("critical_error", "protocol_error", "symbol_error"):
                    raise RuntimeError(f"TradingView error: {payload}")
        return [bars[k] for k in sorted(bars)]
    finally:
        ws.close()


# --------------------------------------------------------------------------
# Indicators
# --------------------------------------------------------------------------
def sma(vals, n, end):  # end exclusive
    return sum(vals[end - n:end]) / n if end >= n else None


def rsi(closes, n=14):
    if len(closes) <= n:
        return None
    g = [max(closes[i] - closes[i - 1], 0) for i in range(1, len(closes))]
    l = [max(closes[i - 1] - closes[i], 0) for i in range(1, len(closes))]
    ag, al = sum(g[-n:]) / n, sum(l[-n:]) / n
    return 100.0 if al == 0 else 100 - 100 / (1 + ag / al)


def fmt_vol(v):
    if v >= 1e6:
        return f"{v / 1e6:.2f}م سهم"
    if v >= 1e3:
        return f"{v / 1e3:.0f} ألف سهم"
    return f"{v:.0f} سهم"


# --------------------------------------------------------------------------
# The model: breakout -> retest -> entry candle, with reasons in numbers
# --------------------------------------------------------------------------
STAGE_ORDER = {
    "FULL_PATTERN": 0, "IN_RETEST": 1, "BROKE_OUT": 2, "WAITING_RETEST": 3,
    "NEAR_BREAKOUT": 4, "FAILED": 5, "NO_BREAKOUT": 6,
}
STAGE_AR = {
    "FULL_PATTERN": "نموذج مكتمل", "IN_RETEST": "في الريتست — منتظر شمعة دخول",
    "BROKE_OUT": "اخترق آخر جلسة", "WAITING_RETEST": "منتظر الريتست",
    "NEAR_BREAKOUT": "قريب من الاختراق", "FAILED": "اختراق فاشل",
    "NO_BREAKOUT": "لا يوجد اختراق حديث",
}


def analyze(sym, idxs, name_en, bars):
    rows = [{"date": datetime.datetime.utcfromtimestamp(v[0]).date().isoformat(),
             "open": v[1], "high": v[2], "low": v[3], "close": v[4], "vol": v[5]}
            for v in bars]
    if len(rows) < 70:
        return None
    closes = [r["close"] for r in rows]
    highs = [r["high"] for r in rows]
    lows = [r["low"] for r in rows]
    vols = [r["vol"] for r in rows]
    last = len(rows) - 1
    r = rsi(closes)
    avgv20 = sum(vols[last - 19:last + 1]) / 20
    out = {
        "ticker": sym, "name_ar": NAMES_AR.get(sym, ""), "name_en": name_en or sym,
        "indices": sorted(idxs), "last_date": rows[last]["date"],
        "close": round(closes[last], 2),
        "ma20": round(sma(closes, 20, last + 1), 2),
        "ma50": round(sma(closes, 50, last + 1), 2),
        "rsi": round(r, 1) if r else None,
        "avg_traded_value_m_egp": round(
            sum(closes[i] * vols[i] for i in range(last - 19, last + 1)) / 20 / 1e6, 1),
        "reasons": [], "waiting_for": "",
    }
    level_fail = None  # filled once a breakout is found: level * 0.98

    # 1) most recent breakout in the last 20 sessions
    breakout = None
    for b in range(last, max(50, last - 20), -1):
        res = max(highs[b - 20:b])
        avgv = sum(vols[b - 20:b]) / 20
        if closes[b] > res and avgv > 0 and vols[b] >= 1.4 * avgv:
            breakout = {"idx": b, "date": rows[b]["date"], "level": round(res, 2),
                        "close": round(closes[b], 2),
                        "vol_ratio": round(vols[b] / avgv, 2)}
            break
    out["stage"] = "NO_BREAKOUT"
    if not breakout:
        res = max(highs[last - 20:last])
        dist = round((closes[last] / res - 1) * 100, 1)
        out["dist_to_20d_high_pct"] = dist
        need_vol = 1.4 * (sum(vols[last - 20:last]) / 20)
        out["resistance_20d"] = round(res, 2)
        out["vol_needed_for_breakout"] = int(need_vol)
        if closes[last] >= 0.97 * res and closes[last] > out["ma50"]:
            out["stage"] = "NEAR_BREAKOUT"
            out["reasons"] = [
                f"السعر على بعد {abs(dist)}٪ فقط تحت قمة 20 يوم {res:.2f} وفوق متوسط 50 يوم {out['ma50']}",
                f"حجم آخر جلسة {fmt_vol(vols[last])} مقابل المطلوب للاختراق {fmt_vol(need_vol)}",
            ]
            out["waiting_for"] = (
                f"إغلاق يومي فوق {res:.2f} بحجم ≥ {fmt_vol(need_vol)} "
                f"(1.4× متوسط 20 يوم). الاختراق يتلغي كفكرة لو قفل تحت متوسط 50 يوم {out['ma50']}")
        else:
            out["waiting_for"] = (
                f"لا نموذج حاليًا — أول خطوة: إغلاق فوق قمة 20 يوم {res:.2f} "
                f"بحجم ≥ {fmt_vol(need_vol)}")
        return out

    out["breakout"] = breakout
    b, level = breakout["idx"], breakout["level"]
    level_fail = round(level * 0.98, 2)
    out["sessions_since_breakout"] = last - b
    dist_now = round((closes[last] / level - 1) * 100, 1)
    hold_min_close = min(closes[b + 1:last + 1]) if last > b else closes[last]
    hold_pct = round((hold_min_close / level - 1) * 100, 1)

    if last == b:
        out["stage"] = "BROKE_OUT"
        out["reasons"] = [
            f"اخترق اليوم: إغلاق {closes[last]:.2f} فوق قمة 20 يوم {level:.2f} بحجم {breakout['vol_ratio']}× متوسط 20 يوم ({fmt_vol(vols[last])})",
            f"RSI عند {out['rsi']}" + (" — منطقة تشبع شرائي، الحذر واجب" if out["rsi"] and out["rsi"] >= 70 else ""),
        ]
        out["waiting_for"] = (
            f"ريتست: رجوع السعر ولمس نطاق {level * 0.97:.2f} – {level * 1.03:.2f} بحجم أهدى من حجم الاختراق، "
            f"من غير إغلاق تحت {level_fail:.2f}. لا دخول قبل الريتست وشمعة الدخول")
        return out

    # failure: first close more than 2% under the breakout level
    fail_idx = None
    for i in range(b + 1, last + 1):
        if closes[i] < level * 0.98:
            fail_idx = i
            break
    if fail_idx is not None:
        out["stage"] = "FAILED"
        out["fail_date"] = rows[fail_idx]["date"]
        out["fail_close"] = round(closes[fail_idx], 2)
        out["fail_pct_below_level"] = round((closes[fail_idx] / level - 1) * 100, 1)
        res_now = max(highs[last - 20:last])
        out["reasons"] = [
            f"الاختراق كان {breakout['date']} عند {level:.2f} بحجم {breakout['vol_ratio']}× — الحجم وحده لم يكفِ",
            f"أول كسر: إغلاق {rows[fail_idx]['date']} عند {closes[fail_idx]:.2f}، تحت المستوى بـ {abs(out['fail_pct_below_level'])}٪ (حد الفشل {level_fail:.2f})",
            f"الإغلاق الحالي {closes[last]:.2f} على بعد {dist_now}٪ من مستوى الاختراق، وRSI الآن {out['rsi']}",
        ]
        out["waiting_for"] = (
            f"بره النموذج — لا عودة إلا باختراق جديد: إغلاق فوق قمة 20 يوم الحالية {res_now:.2f} "
            f"بحجم ≥ 1.4× متوسط 20 يوم، وبعدها ريتست جديد. مجرد الرجوع فوق {level:.2f} لا يكفي")
        return out

    # 2) retest: a post-breakout low touching the level band
    retest_idx = None
    for i in range(b + 1, last + 1):
        if level * 0.97 <= lows[i] <= level * 1.03:
            retest_idx = i  # keep the latest touch
    if retest_idx is None:
        out["stage"] = "WAITING_RETEST"
        out["reasons"] = [
            f"الاختراق {breakout['date']} عند {level:.2f} بحجم {breakout['vol_ratio']}× ولسه صامد: أقل إغلاق بعده {hold_min_close:.2f} ({hold_pct:+}٪ من المستوى)",
            f"السعر الحالي {closes[last]:.2f} لسه فوق المستوى بـ {dist_now}٪ — الرجوع لم يلمس نطاق الريتست بعد",
        ]
        out["waiting_for"] = (
            f"لمس نطاق الريتست {level * 0.97:.2f} – {level * 1.03:.2f} في جلسة قادمة بحجم أهدى، "
            f"ثم شمعة دخول. الإبطال: إغلاق تحت {level_fail:.2f}")
        return out

    out["retest_date"] = rows[retest_idx]["date"]
    out["retest_low"] = round(lows[retest_idx], 2)
    rv = vols[b + 1:retest_idx + 1]
    vol_contract = round((sum(rv) / len(rv)) / vols[b], 2) if vols[b] else None
    out["retest_vol_vs_breakout"] = vol_contract

    stop = round(min(lows[retest_idx:last + 1]) * 0.99, 2)
    out["stop_below_retest_low"] = stop
    risk = closes[last] - stop
    if risk > 0:
        out["risk_pct"] = round(risk / closes[last] * 100, 1)
        out["target_1r"] = round(closes[last] + risk, 2)
        out["target_2r"] = round(closes[last] + 2 * risk, 2)

    # 3) entry candle on the latest session
    bar = rows[last]
    rng = bar["high"] - bar["low"]
    body = bar["close"] - bar["open"]
    entry, etype = False, ""
    if rng > 0:
        bullish = bar["close"] > bar["open"]
        strong = body >= 0.5 * rng
        high_close = (bar["close"] - bar["low"]) / rng >= 0.7
        above_prev = bar["close"] > highs[last - 1]
        hammer = (min(bar["open"], bar["close"]) - bar["low"]) >= 2 * abs(body) and high_close
        if bullish and strong and high_close and above_prev:
            entry, etype = True, "شمعة صاعدة قوية قافلة فوق قمة الجلسة اللي قبلها"
        elif hammer:
            entry, etype = True, "شمعة مطرقة عند الدعم"
    out["entry_candle"] = entry
    out["entry_type"] = etype
    out["last_high"] = round(highs[last], 2)
    out["prev_high"] = round(highs[last - 1], 2)
    entry_vol_ratio = round(vols[last] / avgv20, 2) if avgv20 else None
    out["entry_vol_ratio"] = entry_vol_ratio

    base_reasons = [
        f"اختراق {breakout['date']} عند {level:.2f} بحجم {breakout['vol_ratio']}× متوسط 20 يوم",
        f"الريتست لمس {lows[retest_idx]:.2f} يوم {rows[retest_idx]['date']} وصمد: لا إغلاق تحت {level_fail:.2f}، وأقل إغلاق بعد الاختراق {hold_min_close:.2f} ({hold_pct:+}٪)",
        (f"حجم الريتست أهدى: متوسطه {vol_contract}× حجم الاختراق — انكماش صحي" if vol_contract and vol_contract < 1
         else f"حجم الريتست {vol_contract}× حجم الاختراق — مش أهدى، نقطة حذر"),
    ]
    if entry:
        out["stage"] = "FULL_PATTERN"
        out["reasons"] = base_reasons + [
            f"شمعة الدخول: {etype} — إغلاق {closes[last]:.2f} فوق قمة امبارح {highs[last - 1]:.2f}، بحجم {entry_vol_ratio}× المتوسط"
            + (" (الحجم أقل من المتوسط — تأكيد ناقص)" if entry_vol_ratio and entry_vol_ratio < 1 else ""),
            f"RSI عند {out['rsi']}" + (" — تشبع شرائي، الحجم أهم من السعر هنا" if out["rsi"] and out["rsi"] >= 70 else " — منطقة زخم سليمة"),
        ]
        out["waiting_for"] = (
            f"متابعة التنفيذ: الثبات فوق {stop:.2f} (الوقف المرجعي)، والهدف الأول 1R عند {out.get('target_1r')} "
            f"ثم 2R عند {out.get('target_2r')}. الإبطال: إغلاق يومي تحت {stop:.2f}")
    else:
        out["stage"] = "IN_RETEST"
        out["reasons"] = base_reasons + [
            f"شمعة آخر جلسة ({rows[last]['date']}) مش شمعة دخول: إغلاق {closes[last]:.2f}، والمطلوب تجاوز قمة {highs[last - 1]:.2f}",
        ]
        out["waiting_for"] = (
            f"شمعة دخول: شمعة صاعدة جسمها ≥ 50٪ من مداها، قافلة في أعلى 30٪ من المدى وفوق {highs[last - 1]:.2f} "
            f"(قمة الجلسة السابقة)، أو مطرقة عند المستوى. الإبطال: إغلاق تحت {level_fail:.2f}، والوقف المرجعي بعد الدخول {stop:.2f}")
    return out


# --------------------------------------------------------------------------
# Reports
# --------------------------------------------------------------------------
def build_report_md(results, errors, asof, universe_size):
    lines = ["# مسح Egx-panda — نموذج الاختراق والريتست وشمعة الدخول",
             f"آخر جلسة في البيانات: {asof} · المصدر: TradingView · "
             f"الكون: {universe_size} سهم (كل أسهم البورصة المصرية) · "
             f"اتمسح {len(results)}، أخطاء {len(errors)}",
             "",
             "ملاحظات نموذج فني للمراجعة الشخصية — ليست توصيات شراء أو بيع.",
             ""]
    for stage in ["FULL_PATTERN", "IN_RETEST", "BROKE_OUT", "WAITING_RETEST",
                  "NEAR_BREAKOUT", "FAILED"]:
        group = [r for r in results if r["stage"] == stage]
        if not group:
            continue
        lines.append(f"## {STAGE_AR[stage]} ({len(group)})")
        for r in group:
            name = f" ({r['name_ar']})" if r["name_ar"] else ""
            lines.append(f"- **{r['ticker']}**{name} — إغلاق {r['close']} · RSI {r['rsi']} · سيولة {r['avg_traded_value_m_egp']}م")
            for why in r["reasons"]:
                lines.append(f"  - ليه: {why}")
            if r["waiting_for"]:
                lines.append(f"  - مستنيين: {r['waiting_for']}")
        lines.append("")
    if errors:
        lines.append("## أخطاء الجلب")
        lines += [f"- {e}" for e in errors]
    return "\n".join(lines) + "\n"


EXCEL_COLS = [
    ("ticker", "التيكر", 10), ("name_ar", "الاسم", 18), ("indices", "المؤشر", 14),
    ("close", "الإغلاق", 10), ("stage_ar", "المرحلة", 22),
    ("breakout_date", "تاريخ الاختراق", 13), ("breakout_level", "مستوى الاختراق", 13),
    ("breakout_vol_ratio", "حجم الاختراق ×", 12),
    ("retest_date", "تاريخ الريتست", 13), ("retest_low", "قاع الريتست", 11),
    ("retest_vol", "حجم الريتست ×حجم الاختراق", 16),
    ("entry_type", "شمعة الدخول", 30), ("stop", "الوقف المرجعي", 12),
    ("risk_pct", "المخاطرة ٪", 10), ("target_1r", "هدف 1R", 10), ("target_2r", "هدف 2R", 10),
    ("rsi", "RSI", 8), ("ma20", "MA20", 10), ("ma50", "MA50", 10),
    ("liq_m", "متوسط السيولة (م جنيه)", 16),
    ("reasons", "الأسباب بالأرقام", 90), ("waiting_for", "مستنيين إيه بالظبط", 90),
]


def _excel_row(r):
    bo = r.get("breakout", {})
    return {
        "ticker": r["ticker"], "name_ar": r["name_ar"] or r["name_en"],
        "indices": "/".join(r["indices"]) or "—", "close": r["close"],
        "stage_ar": STAGE_AR[r["stage"]],
        "breakout_date": bo.get("date", ""), "breakout_level": bo.get("level", ""),
        "breakout_vol_ratio": bo.get("vol_ratio", ""),
        "retest_date": r.get("retest_date", ""), "retest_low": r.get("retest_low", ""),
        "retest_vol": r.get("retest_vol_vs_breakout", ""),
        "entry_type": r.get("entry_type", "") if r.get("entry_candle") else "",
        "stop": r.get("stop_below_retest_low", ""), "risk_pct": r.get("risk_pct", ""),
        "target_1r": r.get("target_1r", ""), "target_2r": r.get("target_2r", ""),
        "rsi": r["rsi"], "ma20": r["ma20"], "ma50": r["ma50"],
        "liq_m": r["avg_traded_value_m_egp"],
        "reasons": "\n".join("• " + x for x in r["reasons"]),
        "waiting_for": r["waiting_for"],
    }


def build_excel(results, errors, asof, universe_size, path):
    from openpyxl import Workbook
    from openpyxl.styles import Alignment, Font, PatternFill
    from openpyxl.utils import get_column_letter

    wb = Workbook()
    hdr_fill = PatternFill("solid", fgColor="1F4E79")
    hdr_font = Font(bold=True, color="FFFFFF")
    title_font = Font(bold=True, size=14)
    wrap = Alignment(wrap_text=True, vertical="top")
    stage_fill = {
        "نموذج مكتمل": PatternFill("solid", fgColor="C6EFCE"),
        "اختراق فاشل": PatternFill("solid", fgColor="FFC7CE"),
        "في الريتست — منتظر شمعة دخول": PatternFill("solid", fgColor="FFEB9C"),
    }

    def add_sheet(ws, group):
        for ci, (_, title, width) in enumerate(EXCEL_COLS, 1):
            c = ws.cell(row=1, column=ci, value=title)
            c.fill, c.font = hdr_fill, hdr_font
            ws.column_dimensions[get_column_letter(ci)].width = width
        for ri, r in enumerate(group, 2):
            row = _excel_row(r)
            for ci, (key, _, _) in enumerate(EXCEL_COLS, 1):
                cell = ws.cell(row=ri, column=ci, value=row[key])
                cell.alignment = wrap
                if key == "stage_ar" and row[key] in stage_fill:
                    cell.fill = stage_fill[row[key]]
            ws.row_dimensions[ri].height = 60
        ws.freeze_panes = "A2"
        ws.auto_filter.ref = f"A1:{get_column_letter(len(EXCEL_COLS))}{max(1, len(group) + 1)}"
        ws.sheet_view.rightToLeft = True

    ws = wb.active
    ws.title = "ملخص"
    ws.sheet_view.rightToLeft = True
    ws["A1"] = "مسح Egx-panda — الاختراق ← الريتست ← شمعة الدخول"
    ws["A1"].font = title_font
    ws["A2"] = f"آخر جلسة: {asof} · المصدر: TradingView · الكون: {universe_size} سهم (كل البورصة) · اتمسح بنجاح: {len(results)} · أخطاء: {len(errors)}"
    ws["A4"] = "المرحلة"
    ws["B4"] = "العدد"
    for c in ("A4", "B4"):
        ws[c].fill, ws[c].font = hdr_fill, hdr_font
    counts = {}
    for r in results:
        counts[r["stage"]] = counts.get(r["stage"], 0) + 1
    ri = 5
    for stage in STAGE_ORDER:
        if counts.get(stage):
            ws.cell(row=ri, column=1, value=STAGE_AR[stage])
            ws.cell(row=ri, column=2, value=counts[stage])
            ri += 1
    ws.cell(row=ri + 1, column=1,
            value="ملاحظات نموذج فني للمراجعة الشخصية — ليست توصيات شراء أو بيع. التفاصيل والأسباب بالأرقام في أوراق المراحل.")
    ws.column_dimensions["A"].width = 45
    ws.column_dimensions["B"].width = 10

    sheets = [("الكل", results),
              ("نموذج مكتمل", [r for r in results if r["stage"] == "FULL_PATTERN"]),
              ("في الريتست", [r for r in results if r["stage"] == "IN_RETEST"]),
              ("اخترق ومنتظر ريتست", [r for r in results if r["stage"] in ("BROKE_OUT", "WAITING_RETEST")]),
              ("قريب من اختراق", [r for r in results if r["stage"] == "NEAR_BREAKOUT"]),
              ("اختراقات فاشلة", [r for r in results if r["stage"] == "FAILED"])]
    for title, group in sheets:
        add_sheet(wb.create_sheet(title), group)
    wb.save(path)


# --------------------------------------------------------------------------
# Main
# --------------------------------------------------------------------------
def main():
    flags = {a for a in sys.argv[1:] if a.startswith("--")}
    args = [a.upper() for a in sys.argv[1:] if not a.startswith("--")]
    idx = index_map()

    if args:
        tickers = args
        names = {t: "" for t in tickers}
        scope = {t: idx.get(t, set()) for t in tickers}
    elif "--indices-only" in flags:
        tickers = sorted(idx)
        names = {t: "" for t in tickers}
        scope = idx
    else:
        try:
            names = fetch_all_egx()
        except Exception as e:
            print(f"WARN: could not fetch full EGX universe ({e}); "
                  f"falling back to index members only")
            names = {t: "" for t in idx}
        tickers = sorted(names)
        scope = {t: idx.get(t, set()) for t in tickers}

    def work(t):
        try:
            bars = fetch_history(t, n_bars=120, timeout=20)
            a = analyze(t, scope.get(t, set()), names.get(t, ""), bars)
            return t, a, None
        except Exception as e:
            return t, None, str(e)

    results, errors = [], []
    with ThreadPoolExecutor(max_workers=4) as ex:
        for t, a, err in ex.map(work, tickers):
            if err:
                errors.append(f"{t}: {err}")
            elif a:
                results.append(a)
            else:
                errors.append(f"{t}: insufficient history")
    results.sort(key=lambda x: STAGE_ORDER.get(x["stage"], 9))

    asof = max((r["last_date"] for r in results), default="n/a")
    with open(os.path.join(HERE, "scan_results.json"), "w", encoding="utf-8") as f:
        json.dump({"source": "TradingView (screener + chart feed)",
                   "asof": asof, "universe_size": len(tickers),
                   "results": results, "errors": errors},
                  f, ensure_ascii=False, indent=1)
    with open(os.path.join(HERE, "scan_report.md"), "w", encoding="utf-8") as f:
        f.write(build_report_md(results, errors, asof, len(tickers)))
    if "--no-excel" not in flags:
        try:
            build_excel(results, errors, asof, len(tickers),
                        os.path.join(HERE, "scan_report.xlsx"))
        except ImportError:
            print("WARN: openpyxl not installed — Excel skipped "
                  "(pip install openpyxl)")

    print(f"universe: {len(tickers)}  scanned ok: {len(results)}  "
          f"errors: {len(errors)}  asof: {asof}")
    for e in errors:
        print("ERR", e)
    for r in results:
        if r["stage"] != "NO_BREAKOUT":
            print(json.dumps(r, ensure_ascii=False))


if __name__ == "__main__":
    main()
