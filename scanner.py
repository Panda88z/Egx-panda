#!/usr/bin/env python3
"""Egx-panda — EGX breakout -> retest -> entry-candle scanner.

Scans the EGX30, EGX70 and EGX33 (Shariah) universes for one specific
price-action model:

    1. BREAKOUT      a daily close above the prior 20-session high,
                     on volume >= 1.4x the prior 20-session average
    2. RETEST        price pulls back and its low touches the breakout
                     level (within -3% / +3%) without a daily close
                     more than 2% below it
    3. ENTRY CANDLE  the latest session prints a strong bullish candle
                     closing in the top 30% of its range and above the
                     prior session's high — or a hammer at the level

Every stock is classified into one stage:

    FULL_PATTERN            breakout + retest + entry candle  (model complete)
    IN_RETEST               breakout + retest, waiting for an entry candle
    BROKE_OUT               broke out on the latest session, no retest yet
    WAITING_RETEST          broke out earlier, pullback has not touched yet
    NEAR_BREAKOUT           within 3% of the 20-day high and above MA50
    FAILED                  a close >2% below the breakout level killed it
    NO_BREAKOUT             nothing in the model right now

Data source: TradingView's chart feed (data.tradingview.com) — the same
bars shown on tradingview.com. No Yahoo data is used anywhere.

This is a pattern filter for further human review. It is NOT investment
advice and it does not place trades.

Usage:
    pip install -r requirements.txt
    python scanner.py                 # full universe, writes report + JSON
    python scanner.py EFID LCSW       # only these tickers
    python scanner.py --json-only     # skip the markdown report

Outputs (next to this file):
    scan_results.json   full machine-readable result
    scan_report.md      human-readable summary (Arabic names included)
"""

import datetime
import json
import os
import random
import re
import string
import sys
import time
from concurrent.futures import ThreadPoolExecutor

import websocket  # websocket-client

HERE = os.path.dirname(os.path.abspath(__file__))

# --------------------------------------------------------------------------
# Universe: EGX30 + EGX70 + EGX33 (Shariah) constituents.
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
}


def universe():
    u = {}
    for t in EGX30:
        u.setdefault(t, set()).add("EGX30")
    for t in EGX70:
        u.setdefault(t, set()).add("EGX70")
    for t in EGX33_SHARIAH:
        u.setdefault(t, set()).add("EGX33")
    return u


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


# --------------------------------------------------------------------------
# The model: breakout -> retest -> entry candle
# --------------------------------------------------------------------------
STAGE_ORDER = {
    "FULL_PATTERN": 0, "IN_RETEST": 1, "BROKE_OUT": 2, "WAITING_RETEST": 3,
    "NEAR_BREAKOUT": 4, "FAILED": 5, "NO_BREAKOUT": 6,
}


def analyze(sym, idxs, bars):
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
    out = {
        "ticker": sym,
        "name_ar": NAMES_AR.get(sym, ""),
        "indices": sorted(idxs),
        "last_date": rows[last]["date"],
        "close": round(closes[last], 2),
        "ma20": round(sma(closes, 20, last + 1), 2),
        "ma50": round(sma(closes, 50, last + 1), 2),
        "rsi": round(r, 1) if r else None,
        "avg_traded_value_m_egp": round(
            sum(closes[i] * vols[i] for i in range(last - 19, last + 1)) / 20 / 1e6, 1),
    }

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
        out["dist_to_20d_high_pct"] = round((closes[last] / res - 1) * 100, 1)
        if closes[last] >= 0.97 * res and closes[last] > out["ma50"]:
            out["stage"] = "NEAR_BREAKOUT"
        return out

    out["breakout"] = breakout
    b, level = breakout["idx"], breakout["level"]
    out["sessions_since_breakout"] = last - b
    if last == b:
        out["stage"] = "BROKE_OUT"
        return out

    # failure: any close more than 2% under the breakout level
    if any(closes[i] < level * 0.98 for i in range(b + 1, last + 1)):
        out["stage"] = "FAILED"
        return out

    # 2) retest: a post-breakout low touching the level band
    retest_idx = None
    for i in range(b + 1, last + 1):
        if level * 0.97 <= lows[i] <= level * 1.03:
            retest_idx = i  # keep the latest touch
    if retest_idx is None:
        out["stage"] = "WAITING_RETEST"
        return out
    out["retest_date"] = rows[retest_idx]["date"]
    out["retest_low"] = round(lows[retest_idx], 2)
    rv = vols[b + 1:retest_idx + 1]
    out["retest_vol_vs_breakout"] = round((sum(rv) / len(rv)) / vols[b], 2) if vols[b] else None

    # risk reference: 1% under the lowest low since the retest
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
            entry, etype = True, "strong bullish candle closing above prior high"
        elif hammer:
            entry, etype = True, "hammer at support"
    out["entry_candle"] = entry
    out["entry_type"] = etype
    out["stage"] = "FULL_PATTERN" if entry else "IN_RETEST"
    return out


# --------------------------------------------------------------------------
# Report
# --------------------------------------------------------------------------
STAGE_TITLES = {
    "FULL_PATTERN": "✅ نموذج مكتمل — اختراق + ريتست + شمعة دخول",
    "IN_RETEST": "⏳ في الريتست — مستني شمعة دخول",
    "BROKE_OUT": "🚀 اخترق في آخر جلسة — لسه من غير ريتست",
    "WAITING_RETEST": "👀 اخترق قبل كده — مستني الرجوع للريتست",
    "NEAR_BREAKOUT": "📍 قريب من الاختراق",
    "FAILED": "❌ اختراق فاشل — قفل تحت المستوى",
}


def build_report(results, errors, asof):
    lines = [f"# مسح Egx-panda — نموذج الاختراق والريتست وشمعة الدخول",
             f"آخر جلسة في البيانات: {asof} · المصدر: TradingView · "
             f"اتمسح {len(results)} سهم، أخطاء {len(errors)}",
             "",
             "ملاحظات نموذج فني للمراجعة الشخصية — ليست توصيات شراء أو بيع.",
             ""]
    for stage in ["FULL_PATTERN", "IN_RETEST", "BROKE_OUT", "WAITING_RETEST",
                  "NEAR_BREAKOUT", "FAILED"]:
        group = [r for r in results if r["stage"] == stage]
        if not group:
            continue
        lines.append(f"## {STAGE_TITLES[stage]} ({len(group)})")
        for r in group:
            name = f" ({r['name_ar']})" if r["name_ar"] else ""
            s = (f"- **{r['ticker']}**{name} — إغلاق {r['close']} · RSI {r['rsi']} · "
                 f"متوسط سيولة {r['avg_traded_value_m_egp']}م جنيه")
            if "breakout" in r:
                bo = r["breakout"]
                s += f" · اختراق {bo['date']} عند {bo['level']} بحجم {bo['vol_ratio']}x"
            if "retest_low" in r:
                s += f" · ريتست {r['retest_date']} عند {r['retest_low']}"
            if r.get("entry_candle"):
                s += f" · شمعة دخول: {r['entry_type']}"
            if "stop_below_retest_low" in r:
                s += (f" · وقف مرجعي {r['stop_below_retest_low']} "
                      f"(مخاطرة {r.get('risk_pct')}٪، هدف 1R ‏{r.get('target_1r')}، 2R ‏{r.get('target_2r')})")
            if "dist_to_20d_high_pct" in r:
                s += f" · على بعد {r['dist_to_20d_high_pct']}٪ من قمة 20 يوم"
            lines.append(s)
        lines.append("")
    if errors:
        lines.append("## أخطاء الجلب")
        lines += [f"- {e}" for e in errors]
    return "\n".join(lines) + "\n"


def main():
    args = [a for a in sys.argv[1:] if not a.startswith("--")]
    json_only = "--json-only" in sys.argv
    uni = universe()
    tickers = [t.upper() for t in args] or sorted(uni)

    def work(t):
        try:
            bars = fetch_history(t, n_bars=120, timeout=20)
            a = analyze(t, uni.get(t, {"custom"}), bars)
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
        json.dump({"source": "TradingView chart feed (data.tradingview.com)",
                   "asof": asof, "results": results, "errors": errors},
                  f, ensure_ascii=False, indent=1)
    if not json_only:
        with open(os.path.join(HERE, "scan_report.md"), "w", encoding="utf-8") as f:
            f.write(build_report(results, errors, asof))

    print(f"scanned ok: {len(results)}  errors: {len(errors)}  asof: {asof}")
    for e in errors:
        print("ERR", e)
    for r in results:
        if r["stage"] != "NO_BREAKOUT":
            print(json.dumps(r, ensure_ascii=False))


if __name__ == "__main__":
    main()
