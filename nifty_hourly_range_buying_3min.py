import time
import pytz
import requests
from datetime import datetime, timedelta, time as dtime
from dotenv import load_dotenv
import os
from dhanhq import DhanContext, dhanhq
from dhan_token import get_access_token
from find_security import load_fno_master, find_option_security
import threading
from signal_emitter import emit_signal
from dispatcher import subscribe
from queue import Queue
import asyncio
from find_instrument import FindInstrument


# =========================================================
# NIFTY HOURLY HIGH-LOW TOUCH & CONFIRMATION (3-min entries)
# ---------------------------------------------------------
# Ranges  : 1-hour NIFTY index candles 09:15, 10:15, 11:15, 12:15, 13:15 -> High / Low lines
# Cycles  : cycle N trades in the hour AFTER its range (10:15-11:15 ... 14:15-15:15)
# Entry   : index tick touches the cycle's High or Low line, then a completed 3-min
#           index candle closes beyond the touched line with average confirmation
#             CE : close > line, avg > line, avg < close
#             PE : close < line, avg < line, avg > close
#           avg = (O + H + L + C) / 4
# Strike  : ITM1 at entry -> CE = ATM - 50, PE = ATM + 50 ; always 1 lot
# SL      : 3-min close back across the entry line (CE close < line / PE close > line)
# Cycle   : own P&L (closed + open), checked every tick -> -3500 or +5000 ends the cycle
#           max 2 entries per cycle, one trade at a time, fresh touch after every exit
# Lock    : an open trade stays with its cycle; later cycles are skipped until it closes,
#           then the cycle whose trading hour is running starts fresh (P&L 0)
# Day     : no entries after 15:15, open trade closed at 15:15
# =========================================================


# =========================
# CONFIG
# =========================

load_dotenv()

STRATEGY_NAME = "NIFTY_HOURLY_RANGE_BUYING"

# 🔥 PUT THE NEW STRATEGY UUID HERE (deployments / logs / telemetry use this)
COMMON_ID = "fce4ca73-82bc-42ff-9a77-428ec67078b8"
strategy_id = COMMON_ID

SYMBOL = "NIFTY"

TRADE_LOG_URL = "https://algoapi.dreamintraders.in/api/paperlogger/event"
EVENT_LOG_URL = "https://algoapi.dreamintraders.in/api/paperlogger/paperlogger"
TELEMETRY_URL = "https://algoapi.dreamintraders.in/api/telemetry"
TRADELEG_URL = "https://algoapi.dreamintraders.in/api/tradelegs/create"
DEPLOYMENTS_URL = f"https://algoapi.dreamintraders.in/api/deployments/today/{strategy_id}"

IST = pytz.timezone("Asia/Kolkata")

INDEX_TOKEN   = "13"
SESSION_START = dtime(9, 15)
DAY_END       = dtime(15, 15)    # no entries after this, open trade closed
NUM_CYCLES    = 5
CANDLE_MIN    = 3                # entry timeframe

STRIKE_STEP   = 50
ITM_STEPS     = 1                # ITM1
LTP_BAND      = 20               # strikes each side of ATM kept in the option LTP cache

LOT           = 1
LOTSIZE       = 65

CYCLE_STOPLOSS = -3500           # cycle P&L (closed + open)
CYCLE_TARGET   = 5000            # 1:2 plan
MAX_ENTRIES_PER_CYCLE = 2

PENDING_FILL_SECONDS  = 20
USERS_REFRESH_SECONDS = 30

today = datetime.now(IST).strftime("%Y-%m-%d")


# =========================
# LOGIN
# =========================

client_id = os.getenv("CLIENT_ID")
access_token = get_access_token()

dhan_context = DhanContext(client_id, access_token)
dhan = dhanhq(dhan_context)
fno_df = load_fno_master()
finder = FindInstrument()

state_lock = threading.RLock()


# =========================
# ASYNC BRIDGE (signals)
# =========================

loop = asyncio.new_event_loop()

def start_loop():
    asyncio.set_event_loop(loop)
    loop.run_forever()

threading.Thread(target=start_loop, daemon=True).start()

def _signal_done(fut):
    try:
        exc = fut.exception()
        if exc:
            print("❌ SIGNAL EMIT FAILED:", exc)
    except Exception as e:
        print("❌ SIGNAL FUTURE ERROR:", e)

def run_async(coro):
    try:
        if asyncio.iscoroutine(coro):
            f = asyncio.run_coroutine_threadsafe(coro, loop)
            f.add_done_callback(_signal_done)
        else:
            print("❌ Not coroutine:", coro)
    except Exception as e:
        print("WS error: ", e)


# =========================
# HTTP LOG QUEUE (non-blocking)
# =========================

http_queue = Queue()

def http_worker():
    while True:
        url, payload = http_queue.get()
        try:
            requests.post(url, json=payload, timeout=3)
        except Exception as e:
            print("LOG POST ERROR:", url, e)
        finally:
            http_queue.task_done()

threading.Thread(target=http_worker, daemon=True).start()


# =========================
# DEPLOYMENTS / USERS (cached)
# =========================

users_cache = {"users": {}}

def get_today_deployments():
    try:
        response = requests.get(DEPLOYMENTS_URL, timeout=10)
        response.raise_for_status()
        return response.json()
    except requests.exceptions.RequestException as e:
        print("API Error:", e)
        return None

def group_users_by_broker(deployments):
    grouped = {}
    if not deployments:
        return grouped
    for d in deployments:
        if d.get("type") == "paper":
            continue
        broker = d.get("broker_name")
        if not broker:
            continue
        grouped.setdefault(broker, []).append(d)
    return grouped

def refresh_users():
    deployments = get_today_deployments()
    if deployments is not None:
        users_cache["users"] = group_users_by_broker(deployments)

def users_refresher():
    while True:
        time.sleep(USERS_REFRESH_SECONDS)
        refresh_users()

def get_users():
    return users_cache["users"]


# =========================
# LOGGING HELPERS
# =========================

def logtradeleg(strategyid, leg, symbol, strike_price, date, token):
    payload = {
        "strategy_id": strategyid,
        "leg": leg,
        "symbol": symbol,
        "strike_price": strike_price,
        "date": date,
        "token": str(token)
    }
    try:
        response = requests.post(TRADELEG_URL, json=payload, timeout=5)
        if response.status_code in (200, 201):
            print("✅ Trade leg logged successfully")
            return response.json()
        print(f"❌ Failed to log trade leg: {response.status_code}")
        print(response.text)
    except Exception as e:
        print(f"⚠️ Error while calling API: {e}")
    return None

def logtradeleg_async(side, strike, token):
    threading.Thread(
        target=logtradeleg,
        args=(COMMON_ID, side, f"NIFTY {side} {strike}", str(strike), str(today), token),
        daemon=True
    ).start()

def log_event(leg_name, token, action, price, remark=""):
    payload = {
        "run_id": COMMON_ID,
        "strategy_id": COMMON_ID,
        "leg_name": leg_name,
        "token": int(token),
        "symbol": SYMBOL,
        "action": action,
        "price": price,
        "log_type": "TRADE_EVENT",
        "remark": remark
    }
    http_queue.put((EVENT_LOG_URL, payload))

def log_trade_event(event_type, leg_name, token, symbol, side, lot, price, reason, pnl, cum_pnl):
    payload = {
        "run_id": COMMON_ID,
        "strategy_id": COMMON_ID,
        "trade_id": COMMON_ID,
        "event_type": event_type,
        "leg_name": leg_name,
        "token": int(token),
        "symbol": symbol,
        "side": side,
        "lots": lot,
        "quantity": lot * LOTSIZE,
        "price": price,
        "reason": reason,
        "deployed_by": COMMON_ID,
        "pnl": str(pnl),
        "cum_pnl": str(cum_pnl)
    }
    http_queue.put((TRADE_LOG_URL, payload))


# =========================
# SIGNAL PAYLOAD
# =========================

def build_payload(contract, side, reason, event_type, price, pnl, cum_pnl):
    name = contract["name"]
    strike = int(float(contract["strike"]))
    dhan_row = contract["dhan_row"]
    angel_row = contract["angel_row"]

    expiry_date = dhan_row["SM_EXPIRY_DATE"]
    day = expiry_date.strftime("%d")
    month = expiry_date.strftime("%b").upper()
    year = expiry_date.strftime("%y")

    symbol = f"NIFTY{day}{month}{year}{strike}{name}"
    expiry = expiry_date.strftime("%Y-%m-%d")

    print(f"📦 PAYLOAD {symbol} | {side} | {event_type} | {reason} | price {price} | lot {LOT}")

    return {
        "strategy_id": COMMON_ID,
        "users": get_users(),
        "option": name,
        "side": side,
        "quantity": LOT * LOTSIZE,
        "security_id": contract["token"],
        "token": int(angel_row["token"]),
        "event_type": event_type,
        "leg_name": name,
        "symbol": str(symbol),
        "exchange": "NFO",
        "expiry": expiry,
        "strike": str(strike),
        "price": price,
        "pnl": pnl,
        "cum_pnl": cum_pnl,
        "zebusymbol": "NIFTY",
        "is_ce": name == "CE",
        "is_fno": True,
        "antsymbol": "NIFTY",
        "reason": reason
    }


# =========================
# TELEMETRY
# =========================

telemetry = {
    "strategy_id": COMMON_ID,
    "run_id": COMMON_ID,
    "status": "ACTIVE",
    "pnl": 0.0,
    "pnl_percentage": 0.0,
    "ce_ltp": 0.0,
    "pe_ltp": 0.0,
    "ce_pnl": 0.0,
    "pe_pnl": 0.0
}

NUMERIC_KEYS = ["pnl", "ce_pnl", "pe_pnl", "ce_ltp", "pe_ltp", "pnl_percentage"]

def safe_number(x):
    try:
        return float(x)
    except Exception:
        return 0.0

def telemetry_broadcaster():
    while True:
        try:
            payload = telemetry.copy()
            payload = {k: safe_number(v) if k in NUMERIC_KEYS else v for k, v in payload.items()}
            res = requests.post(TELEMETRY_URL, json=payload, timeout=0.5)
            if res.status_code != 200:
                print("Telemetry failed:", res.status_code)
        except Exception as e:
            print("Telemetry error:", e)
        time.sleep(1)

threading.Thread(target=telemetry_broadcaster, daemon=True).start()


# =========================
# TIME HELPERS
# =========================

def at(t, day=None):
    d = day or datetime.now(IST).date()
    return IST.localize(datetime.combine(d, t)) if hasattr(IST, "localize") \
        else datetime.combine(d, t, tzinfo=IST)

def range_window(n):
    """Cycle n (1..5): range hour [start, end)."""
    start = at(SESSION_START) + timedelta(hours=n - 1)
    return start, start + timedelta(hours=1)

def trade_window(n):
    """Cycle n trades in the hour after its range; the last one stops at 15:15."""
    _, r_end = range_window(n)
    return r_end, min(r_end + timedelta(hours=1), at(DAY_END))

def cycle_for_time(now):
    for n in range(1, NUM_CYCLES + 1):
        s, e = trade_window(n)
        if s <= now < e:
            return n
    return None

def floor_bucket(dt, minutes=CANDLE_MIN):
    m = dt.hour * 60 + dt.minute
    m = (m // minutes) * minutes          # 09:15 = 555 min, divisible by 3
    return dt.replace(hour=m // 60, minute=m % 60, second=0, microsecond=0)


# =========================
# STATE
# =========================

index = {
    "ltp": 0.0,
    "prev_ltp": None,
    "first_tick": None,
    "bucket": None,          # current 3-min candle being built
}

ranges = {}                  # cycle n -> {"high", "low", "source"}
tick_ranges = {}             # cycle n -> {"high", "low"} from live ticks (fallback)

cycle = {                    # the active cycle (lines in use)
    "n": None,
    "high": None,
    "low": None,
    "pnl": 0.0,              # realized for this cycle
    "entries": 0,
    "done": False,
    "touched": set(),        # "HIGH" / "LOW" touched since activation / last exit
}

position = None              # one trade at a time: dict, see open_trade()
pending = None               # entry waiting for the first tick of its strike

side_pnl = {"CE": 0.0, "PE": 0.0}     # day realized per side (telemetry)
side_ltp = {"CE": 0.0, "PE": 0.0}     # last traded CE / PE contract ltp (telemetry)

ltp_cache = {}               # option security_id -> ltp
option_tokens = set()
day_closed = False


# =========================
# PNL / TELEMETRY
# =========================

def running_pnl():
    if position is None:
        return 0.0
    return (position["ltp"] - position["entry_price"]) * LOTSIZE * LOT

def cycle_pnl_live():
    """P&L of the cycle the open trade (or the active cycle) belongs to."""
    return cycle["pnl"] + running_pnl()

def update_telemetry():
    ce_run = running_pnl() if position and position["name"] == "CE" else 0.0
    pe_run = running_pnl() if position and position["name"] == "PE" else 0.0
    telemetry["ce_ltp"] = float(side_ltp["CE"] or 0)
    telemetry["pe_ltp"] = float(side_ltp["PE"] or 0)
    telemetry["ce_pnl"] = side_pnl["CE"] + ce_run
    telemetry["pe_pnl"] = side_pnl["PE"] + pe_run
    telemetry["pnl"] = telemetry["ce_pnl"] + telemetry["pe_pnl"]

    if day_closed:
        telemetry["status"] = "CLOSED"
    elif position is not None:
        telemetry["status"] = "RUNNING"
    else:
        telemetry["status"] = "ACTIVE"


# =========================
# RANGES (hourly High / Low)
# =========================

def fetch_range_from_history(n):
    """High / Low of cycle n's range hour from Dhan 1-min index candles."""
    r_start, r_end = range_window(n)
    try:
        res = dhan.intraday_minute_data(
            security_id=INDEX_TOKEN,
            exchange_segment="IDX_I",
            instrument_type="INDEX",
            from_date=today,
            to_date=today,
            interval=1
        )
    except Exception as e:
        print(f"❌ Range {n} history error:", e)
        return None

    data = res.get("data") if isinstance(res, dict) else None
    if not isinstance(data, dict) or not data.get("timestamp"):
        print(f"❌ Range {n} history failed: status={res.get('status') if isinstance(res, dict) else None} "
              f"remarks={res.get('remarks') if isinstance(res, dict) else res}")
        return None

    highs, lows, last = [], [], None
    for i, ts in enumerate(data["timestamp"]):
        t = datetime.fromtimestamp(ts, IST)
        if r_start <= t < r_end:
            highs.append(float(data["high"][i]))
            lows.append(float(data["low"][i]))
            last = t

    # the hour's last 1-min candle (e.g. 10:14) must be published before marking
    if last is None or last < r_end - timedelta(minutes=1):
        print(f"⏳ Range {n}: last 1-min candle not published yet ({len(highs)} so far)")
        return None

    return {"high": max(highs), "low": min(lows), "source": "history"}

def range_worker():
    """At each range-hour end (10:15 ... 14:15) mark that cycle's High / Low."""
    for n in range(1, NUM_CYCLES + 1):
        _, r_end = range_window(n)
        while datetime.now(IST) < r_end + timedelta(seconds=3):
            time.sleep(1)

        if datetime.now(IST) >= trade_window(n)[1]:
            continue                       # strategy started after this cycle's hour

        rng = None
        for attempt in range(20):
            rng = fetch_range_from_history(n)
            if rng:
                break
            time.sleep(3)

        if rng is None:
            tr = tick_ranges.get(n)
            if tr:
                rng = {"high": tr["high"], "low": tr["low"], "source": "live ticks (partial hour?)"}

        with state_lock:
            if rng:
                ranges[n] = rng
                s, e = trade_window(n)
                print(f"📏 RANGE {n} ({range_window(n)[0].strftime('%H:%M')}-{range_window(n)[1].strftime('%H:%M')}) "
                      f"HIGH {rng['high']} | LOW {rng['low']} [{rng['source']}] | "
                      f"trades {s.strftime('%H:%M')}-{e.strftime('%H:%M')}")
            else:
                print(f"❌ RANGE {n} not available — cycle {n} will not trade")


# =========================
# CYCLE MANAGEMENT
# =========================

def activate_cycle(n):
    cycle["n"] = n
    cycle["high"] = ranges[n]["high"]
    cycle["low"] = ranges[n]["low"]
    cycle["pnl"] = 0.0
    cycle["entries"] = 0
    cycle["done"] = False
    cycle["touched"] = set()
    index["prev_ltp"] = None          # only touches AFTER activation count
    print(f"🔵 CYCLE {n} ACTIVE | HIGH {cycle['high']} | LOW {cycle['low']} | P&L 0 | "
          f"waiting for a fresh line touch")

def refresh_cycle(now):
    """While flat, follow the cycle whose trading hour is running."""
    if position is not None or pending is not None:
        return                                   # cycle lock while a trade is open
    n = cycle_for_time(now)
    if n is None or n == cycle["n"]:
        return
    if n not in ranges:
        return                                   # range not marked yet
    activate_cycle(n)

def can_enter(now):
    return (
        not day_closed
        and position is None
        and pending is None
        and cycle["n"] is not None
        and not cycle["done"]
        and cycle["entries"] < MAX_ENTRIES_PER_CYCLE
        and cycle_for_time(now) == cycle["n"]
        and now.time() < DAY_END
    )

def end_cycle(reason):
    cycle["done"] = True
    print(f"🏁 CYCLE {cycle['n']} FINISHED -> {reason} | cycle P&L {cycle['pnl']:.2f}")

def check_cycle_limits():
    if position is None or cycle["done"]:
        return
    total = cycle_pnl_live()
    if total <= CYCLE_STOPLOSS:
        close_trade(position["ltp"], f"Cycle {cycle['n']} stoploss {total:.2f} <= {CYCLE_STOPLOSS}")
        end_cycle("cycle stoploss -3500")
    elif total >= CYCLE_TARGET:
        close_trade(position["ltp"], f"Cycle {cycle['n']} target {total:.2f} >= {CYCLE_TARGET}")
        end_cycle("cycle target +5000")


# =========================
# STRIKES
# =========================

def itm1_strike(side, spot):
    atm = int(round(spot / STRIKE_STEP) * STRIKE_STEP)
    return atm - ITM_STEPS * STRIKE_STEP if side == "CE" else atm + ITM_STEPS * STRIKE_STEP

def resolve_rows(side, strike):
    dhan_row = find_option_security(fno_df, strike, side, today, "NIFTY")
    angel_row = finder.get_option("NIFTY", int(strike), side)
    try:
        d_exp = dhan_row["SM_EXPIRY_DATE"].strftime("%Y-%m-%d")
        a_exp = str(angel_row["expiry"])[:10]
        if d_exp != a_exp:
            print(f"🚨 ANGEL EXPIRY MISMATCH {side} {int(strike)} -> Dhan {d_exp} | Angel {a_exp} "
                  f"(token {angel_row['token']}) — Angel users would get the WRONG contract")
    except Exception as e:
        print("Expiry check error:", e)
    return dhan_row, angel_row

def watch_option(token):
    token = str(token)
    if token not in option_tokens:
        option_tokens.add(token)
        subscribe(token, on_tick)

def watch_band(spot):
    atm = int(round(spot / STRIKE_STEP) * STRIKE_STEP)
    added = 0
    for i in range(-LTP_BAND, LTP_BAND + 1):
        strike = atm + i * STRIKE_STEP
        for side in ("CE", "PE"):
            try:
                row = find_option_security(fno_df, strike, side, today, "NIFTY")
                if row is not None and str(row["SECURITY_ID"]) not in option_tokens:
                    watch_option(row["SECURITY_ID"])
                    added += 1
            except Exception:
                pass
    if added:
        print(f"📡 Watching {added} more option tokens around ATM {atm}")


# =========================
# ORDER EVENTS
# =========================

def request_entry(side, line_name, line, reason):
    global pending
    spot = index["ltp"]
    strike = itm1_strike(side, spot)

    try:
        dhan_row, angel_row = resolve_rows(side, strike)
    except Exception as e:
        print(f"❌ {side} {strike} contract lookup failed — entry skipped:", e)
        return

    contract = {
        "name": side,
        "strike": strike,
        "token": str(dhan_row["SECURITY_ID"]),
        "dhan_row": dhan_row,
        "angel_row": angel_row,
    }
    watch_option(contract["token"])
    logtradeleg_async(side, strike, contract["token"])

    full_reason = f"{reason} | spot {spot} | ITM1 {strike}"
    ltp = ltp_cache.get(contract["token"])
    if ltp:
        open_trade(contract, ltp, line_name, line, full_reason)
    else:
        pending = {"contract": contract, "line_name": line_name, "line": line,
                   "reason": full_reason, "since": time.time()}
        print(f"⏳ {side} {strike} [{contract['token']}] no LTP yet — buying on its first tick")

def open_trade(contract, price, line_name, line, reason):
    global position
    position = dict(contract)
    position.update({
        "entry_price": price,
        "entry_time": datetime.now(IST).isoformat(),
        "ltp": price,
        "line_name": line_name,     # "HIGH" / "LOW"
        "line": line,               # original line value (never changes)
        "cycle": cycle["n"],
    })
    cycle["entries"] += 1
    side_ltp[contract["name"]] = price

    sl_txt = f"3m close {'<' if contract['name'] == 'CE' else '>'} {line_name} {line}"
    print(f"🟢 BUY {contract['name']} {int(contract['strike'])} @ {price} | lot {LOT} | cycle {cycle['n']} "
          f"entry {cycle['entries']}/{MAX_ENTRIES_PER_CYCLE} | {reason} | SL {sl_txt}")

    run_async(emit_signal(build_payload(position, "BUY", "entry", "ENTRY", price,
                                        side_pnl[contract["name"]], side_pnl["CE"] + side_pnl["PE"])))
    log_trade_event("ENTRY", contract["name"], contract["token"], SYMBOL, "BUY",
                    LOT, price, reason, side_pnl[contract["name"]], side_pnl["CE"] + side_pnl["PE"])
    log_event(f"{contract['name']} BUY", contract["token"], "ENTRY_EXECUTED", price, reason)

def close_trade(price, reason):
    global position
    if position is None:
        return
    name = position["name"]
    trade_pnl = (price - position["entry_price"]) * LOTSIZE * LOT
    side_pnl[name] += trade_pnl
    cycle["pnl"] += trade_pnl
    day_total = side_pnl["CE"] + side_pnl["PE"]

    print(f"🔴 EXIT {name} {int(position['strike'])} @ {price} | {reason} | trade {trade_pnl:.2f} | "
          f"cycle {position['cycle']} P&L {cycle['pnl']:.2f} | day {day_total:.2f}")

    run_async(emit_signal(build_payload(position, "SELL", "exit", "EXIT", price, trade_pnl, day_total)))
    log_trade_event("EXIT", name, position["token"], SYMBOL, "SELL",
                    LOT, price, reason, side_pnl[name], day_total)
    log_event(f"{name} SELL", position["token"], "EXIT_EXECUTED", price, reason)

    position = None
    cycle["touched"] = set()          # fresh touch needed before the next entry

def check_day_end(now):
    global day_closed, pending
    if day_closed or now.time() < DAY_END:
        return False
    pending = None
    if position is not None:
        close_trade(position["ltp"], "DAY END 15:15")
    day_closed = True
    print(f"🛑 DAY CLOSED 15:15 | day P&L {side_pnl['CE'] + side_pnl['PE']:.2f}")
    return True


# =========================
# INDEX ENGINE
# =========================

def update_touch(ltp):
    """A touch = price REACHES the line on this tick."""
    prev = index["prev_ltp"]
    if prev is None:
        return
    for name in ("HIGH", "LOW"):
        line = cycle[name.lower()]
        if line is None or name in cycle["touched"]:
            continue
        hit = (prev < line <= ltp) or (ltp <= line < prev)
        if hit:
            cycle["touched"].add(name)
            print(f"🎯 CYCLE {cycle['n']} {name} {line} touched (ltp {ltp}) -> armed")

def on_3m_candle(c):
    close = c["close"]
    avg = (c["open"] + c["high"] + c["low"] + c["close"]) / 4
    print(f"🕯 NIFTY 3m {c['start'].strftime('%H:%M')} O {c['open']} H {c['high']} L {c['low']} "
          f"C {close} | avg {avg:.2f} | cycle {cycle['n']} H {cycle['high']} L {cycle['low']} "
          f"touched {sorted(cycle['touched'])}")

    # ---- SL: close back across the ORIGINAL entry line ----
    if position is not None:
        line = position["line"]
        if position["name"] == "CE" and close < line:
            close_trade(position["ltp"], f"3m close {close} < {position['line_name']} {line}")
        elif position["name"] == "PE" and close > line:
            close_trade(position["ltp"], f"3m close {close} > {position['line_name']} {line}")
        return                                   # no entry on the exit candle

    now = datetime.now(IST)
    refresh_cycle(now)
    if not can_enter(now) or not cycle["touched"]:
        return

    # CE: prefer the higher touched line; PE: prefer the lower touched line
    for name in ("HIGH", "LOW"):
        if name not in cycle["touched"]:
            continue
        line = cycle[name.lower()]
        if close > line and avg > line and avg < close:
            request_entry("CE", name, line,
                          f"{name} {line} touched, 3m close {close} > line, avg {avg:.2f}")
            return

    for name in ("LOW", "HIGH"):
        if name not in cycle["touched"]:
            continue
        line = cycle[name.lower()]
        if close < line and avg < line and avg > close:
            request_entry("PE", name, line,
                          f"{name} {line} touched, 3m close {close} < line, avg {avg:.2f}")
            return

def track_tick_range(now, ltp):
    for n in range(1, NUM_CYCLES + 1):
        s, e = range_window(n)
        if s <= now < e:
            r = tick_ranges.setdefault(n, {"high": ltp, "low": ltp})
            r["high"] = max(r["high"], ltp)
            r["low"] = min(r["low"], ltp)
            return

def on_index_tick(ltp):
    now = datetime.now(IST)
    if index["first_tick"] is None:
        index["first_tick"] = now
    index["ltp"] = ltp
    track_tick_range(now, ltp)

    # ---- 3-min candle building (aligned to 09:15) ----
    start = floor_bucket(now)
    b = index["bucket"]
    completed = None
    if b is None or start != b["start"]:
        if b is not None:
            completed = b
        index["bucket"] = {"start": start, "open": ltp, "high": ltp, "low": ltp, "close": ltp,
                           "partial": now - start > timedelta(seconds=5) and b is None}
    else:
        b["high"] = max(b["high"], ltp)
        b["low"] = min(b["low"], ltp)
        b["close"] = ltp

    if check_day_end(now):
        index["prev_ltp"] = ltp
        return

    exited_or_closed = False
    if completed is not None:
        if completed.get("partial"):
            print(f"⏭ 3m {completed['start'].strftime('%H:%M')} candle was partial (feed started mid-candle) — skipped")
        else:
            had_position = position is not None
            on_3m_candle(completed)
            exited_or_closed = had_position and position is None

    if position is None and pending is None:
        refresh_cycle(now)
        # touches count only while the cycle can trade, and not on the exit tick
        if not exited_or_closed and can_enter(now):
            update_touch(ltp)

    index["prev_ltp"] = ltp


# =========================
# OPTION ENGINE
# =========================

def on_option_tick(token, ltp):
    global pending
    ltp_cache[token] = ltp

    if pending is not None and pending["contract"]["token"] == token and not day_closed:
        p = pending
        pending = None
        open_trade(p["contract"], ltp, p["line_name"], p["line"], p["reason"])

    if position is not None and position["token"] == token:
        position["ltp"] = ltp
        side_ltp[position["name"]] = ltp

def expire_pending():
    global pending
    if pending and time.time() - pending["since"] > PENDING_FILL_SECONDS:
        c = pending["contract"]
        pending = None
        print(f"⚠️ {c['name']} {c['strike']} [{c['token']}] got no tick in {PENDING_FILL_SECONDS}s "
              f"— entry cancelled (token probably not in the feed)")


# =========================
# CALLBACKS
# =========================

def on_message(msg):
    if msg.get("type") != "Quote Data":
        return

    token = str(msg["security_id"])
    ltp = float(msg.get("LTP") or 0)
    if ltp <= 0:
        return

    with state_lock:
        if token == INDEX_TOKEN:
            on_index_tick(ltp)
        elif token in option_tokens:
            on_option_tick(token, ltp)
        else:
            return

        expire_pending()
        check_cycle_limits()
        update_telemetry()


def on_tick(token, msg):
    t = str(token)
    if t != INDEX_TOKEN and t not in option_tokens:
        return
    try:
        on_message(msg)
    except Exception as e:
        print("HOURLY RANGE STRATEGY ERROR:", e)


# =========================
# SETUP (background — never blocks main.py)
# =========================

def setup():
    try:
        print(f"\n🚀 {STRATEGY_NAME} STARTED\n")
        refresh_users()
        threading.Thread(target=users_refresher, daemon=True).start()
        threading.Thread(target=range_worker, daemon=True).start()

        # option LTP cache around ATM once the first range is done (refreshed hourly)
        while not day_closed and datetime.now(IST).time() < DAY_END:
            if index["ltp"] and datetime.now(IST) >= range_window(1)[1]:
                with state_lock:
                    watch_band(index["ltp"])
                time.sleep(3600)
            else:
                time.sleep(5)

    except Exception as e:
        import traceback
        print("❌ HOURLY RANGE STRATEGY setup FAILED:", e)
        traceback.print_exc()


# =====================
# START FEED
# =====================

subscribe(INDEX_TOKEN, on_tick)
threading.Thread(target=setup, daemon=True).start()