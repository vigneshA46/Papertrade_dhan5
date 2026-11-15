"""
NIFTY INDEX-SIGNAL OPTION BUYING - STANDARD DEVIATION + FIBONACCI (BOTH SIDES)
==============================================================================

Signals, targets and trailing are read from the NIFTY INDEX 3-min chart.
The traded instrument is the ITM-1 CE (long signals) or ITM-1 PE (short signals).

09:16 SETUP (index only)
------------------------
  Daily volatility - SAME METHOD AS THE SHEET:
      360 completed daily closes listed newest -> oldest
      LOG N      = LN(older close / newer close)        (sheet: H = LN(F_next / F_this))
      daily_vol  = AVERAGE(LOG N) + 1 * STDEV(LOG N)    (no x100 on the index)
  Index open    = NIFTY 09:15 one-minute candle OPEN
  1SD range     = ROUNDUP(open * daily_vol, 2)
  fib range     = ROUND(factor * 1SD, 2)
  Upward        = open + fib range   -> BUY ABOVE, TGT-1, TGT-2, ...
  Downward      = open - fib range   -> SELL BELOW, TGT-1, TGT-2, ...
  Supertrend(10, 2) on the index 3-min chart (warmed up from history)

CE TRADE                                    PE TRADE (mirror)
  Entry : 3-min index close > BUY ABOVE       3-min index close < SELL BELOW
          + Supertrend BULLISH                + Supertrend BEARISH
          + armed: index ticked below          + armed: index ticked above
            BUY ABOVE since the last trade       SELL BELOW since the last trade
          -> buy 1 lot ITM-1 CE (ATM - 50)    -> buy 1 lot ITM-1 PE (ATM + 50)
             ATM from index LTP at entry
  SL    : option LTP <= entry - 20            same
  Trail : index touches up TGT-1 ->           index touches down TGT-1 ->
          option SL removed; exit on 3-min    option SL removed; exit on 3-min
          index close < up TGT-1              index close > down TGT-1
  Target: index touches up TGT-2              index touches down TGT-2
  ST    : Supertrend flips BEARISH -> exit    Supertrend flips BULLISH -> exit
  Time  : 15:14 square off                    same

One open trade at a time. Re-entry allowed. No new entry on the candle close of an exit.
"""

import math
import os
import statistics
import threading
import time
from datetime import datetime, date, timedelta, time as dtime
from queue import Queue

import asyncio
import pytz
import requests
from dotenv import load_dotenv

from dhanhq import MarketFeed, DhanContext, dhanhq

from dhan_token import get_access_token
from find_security import load_fno_master, find_option_security
from find_instrument import FindInstrument
from signal_emitter import emit_signal


# ==========================================================
# STRATEGY CONFIG
# ==========================================================

STRATEGY_NAME = "NIFTY_INDEX_SD_FIB_ST"
COMMON_ID = "0b240101-5d33-45bc-ac86-ac3a3a07d94d"          # <-- set the new strategy id
SYMBOL = "NIFTY"
LOTSIZE = 65
LOTS_PER_ENTRY = 1

NIFTY_INDEX_SECURITY_ID = 13
STRIKE_STEP = 50
ITM_STEPS = 1                    # ITM-1
OPTION_BAND_STRIKES = 15         # pre-subscribe ATM +/- 15 strikes (CE & PE) for live LTP

# --- Volatility (sheet method) ---
VOL_LOOKBACK_DAYS = 360
VOL_SD_MULTIPLE = 1

# --- Levels ---
FIB_LEVELS = [
    ("BUY ABOVE",  0.2611),      # SELL BELOW on the downward side
    ("TGT-1",      0.382),
    ("TGT-2",      0.5),
    ("REV.ZONE 1", 0.618),
    ("REV.ZONE 2", 0.786),
    ("TGT-3",      1.0),
    ("TGT-4",      1.382),
    ("TGT-5",      1.618),
    ("TGT-6",      1.786),
    ("TGT-7",      2.0),
    ("TGT-8",      2.5),
    ("TGT-9",      3.0),
    ("TGT-10",     3.5),
    ("TGT-11",     4.0),
    ("TGT-12",     4.5),
]

# --- Entry / exit ---
OPTION_SL_POINTS = 20            # on the option, below entry LTP
CANDLE_MINUTES = 3
SUPERTREND_PERIOD = 10
SUPERTREND_MULTIPLIER = 2
SUPERTREND_HISTORY_DAYS = 7      # calendar days of index 1-min history for warm-up

# --- Timings (IST) ---
SETUP_TIME = dtime(9, 16, 5)
TRADE_START = dtime(9, 15)
ENTRY_CUTOFF = dtime(15, 14)
TRADE_END = dtime(15, 14)

IST = pytz.timezone("Asia/Kolkata")

NSE_HOLIDAYS = {
    date(2026, 1, 15), date(2026, 1, 26), date(2026, 3, 3), date(2026, 3, 26),
    date(2026, 3, 31), date(2026, 4, 3), date(2026, 4, 14), date(2026, 5, 1),
    date(2026, 5, 28), date(2026, 6, 26), date(2026, 9, 14), date(2026, 10, 2),
    date(2026, 10, 20), date(2026, 11, 10), date(2026, 11, 24), date(2026, 12, 25),
}

TRADE_LOG_URL = "https://algoapi.dreamintraders.in/api/paperlogger/event"
TELEMETRY_URL = "https://algoapi.dreamintraders.in/api/telemetry"
TRADELEG_URL = "https://algoapi.dreamintraders.in/api/tradelegs/create"
DEPLOYMENTS_URL = "https://algoapi.dreamintraders.in/api/deployments/today/{}"


# ==========================================================
# GLOBAL RUNTIME STATE (each declared once)
# ==========================================================

dhan = None
dhan_context = None
loop = asyncio.new_event_loop()
trade_log_queue = Queue()

combined_pnl = 0.0
today_str = datetime.now(IST).strftime("%Y-%m-%d")

telemetry = {
    "strategy_id": COMMON_ID,
    "run_id": COMMON_ID,
    "status": "ACTIVE",
    "pnl": 0,
    "pnl_percentage": 0,
    "ce_ltp": 0,
    "pe_ltp": 0,
    "ce_pnl": 0,
    "pe_pnl": 0,
}


# ==========================================================
# BACKGROUND WORKERS (async loop, trade log, telemetry)
# ==========================================================

def start_loop():
    asyncio.set_event_loop(loop)
    loop.run_forever()


def run_async(coro):
    try:
        if asyncio.iscoroutine(coro):
            asyncio.run_coroutine_threadsafe(coro, loop)
        else:
            print("❌ Not coroutine:", coro)
    except Exception as e:
        print("WS error:", e)


def trade_log_worker():
    while True:
        payload = trade_log_queue.get()
        try:
            requests.post(TRADE_LOG_URL, json=payload, timeout=2)
        except Exception as e:
            print("TRADE EVENT LOG ERROR:", e)
        finally:
            trade_log_queue.task_done()


def telemetry_broadcaster():
    numeric = ("pnl", "ce_pnl", "pe_pnl", "ce_ltp", "pe_ltp", "pnl_percentage")
    while True:
        try:
            payload = {}
            for k, v in telemetry.copy().items():
                if k in numeric:
                    try:
                        v = float(v)
                    except (TypeError, ValueError):
                        v = 0
                payload[k] = v
            res = requests.post(TELEMETRY_URL, json=payload, timeout=0.5)
            if res.status_code != 200:
                print("Telemetry failed:", res.status_code)
        except Exception as e:
            print("Telemetry error:", e)
        time.sleep(1)


# ==========================================================
# DEPLOYMENTS / LOGGING
# ==========================================================

def get_today_deployments():
    try:
        response = requests.get(DEPLOYMENTS_URL.format(COMMON_ID), timeout=10)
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


def logtradeleg(leg, symbol, strike_price, token):
    payload = {
        "strategy_id": COMMON_ID,
        "leg": leg,
        "symbol": symbol,
        "strike_price": strike_price,
        "date": today_str,
        "token": str(token),
    }
    try:
        response = requests.post(TRADELEG_URL, json=payload, timeout=5)
        if response.status_code in (200, 201):
            print(f"✅ Trade leg logged: {leg}")
            return response.json()
        print(f"❌ Failed to log trade leg: {response.status_code} {response.text}")
    except Exception as e:
        print(f"⚠️ Error while logging trade leg: {e}")
    return None


def log_trade_event(event_type, leg_name, token, side, lot, price, reason, pnl, cum_pnl):
    trade_log_queue.put({
        "run_id": COMMON_ID,
        "strategy_id": COMMON_ID,
        "trade_id": COMMON_ID,
        "event_type": event_type,
        "leg_name": leg_name,
        "token": int(token),
        "symbol": SYMBOL,
        "side": side,
        "lots": lot,
        "quantity": lot * LOTSIZE,
        "price": float(price),
        "reason": reason,
        "deployed_by": COMMON_ID,
        "pnl": str(pnl),
        "cum_pnl": str(cum_pnl),
    })


def build_payload(state, side, event_type, reason, price, pnl, cum_pnl, users):
    name = state["leg_name"]
    expiry_date = state["dhan_row"]["SM_EXPIRY_DATE"]
    symbol = (
        f"NIFTY{expiry_date.strftime('%d')}{expiry_date.strftime('%b').upper()}"
        f"{expiry_date.strftime('%y')}{int(float(state['strike']))}{name}"
    )
    return {
        "strategy_id": COMMON_ID,
        "users": users,
        "option": name,
        "side": side,
        "quantity": state["lot"] * LOTSIZE,
        "security_id": state["token"],
        "token": int(state["angel_row"]["token"]),
        "event_type": event_type,
        "leg_name": name,
        "symbol": symbol,
        "exchange": "NFO",
        "expiry": expiry_date.strftime("%Y-%m-%d"),
        "strike": int(float(state["strike"])),
        "price": price,
        "pnl": pnl,
        "cum_pnl": cum_pnl,
        "zebusymbol": "NIFTY",
        "is_ce": name == "CE",
        "is_fno": True,
        "antsymbol": "NIFTY",
        "reason": reason,
    }


def send_order(state, side, event_type, reason, price, trade_pnl):
    """Broker signal + trade log for one entry / exit."""
    users = group_users_by_broker(get_today_deployments())
    run_async(emit_signal(build_payload(
        state, side, event_type, reason.lower(), price, trade_pnl, combined_pnl, users
    )))
    log_trade_event(
        event_type=event_type,
        leg_name=state["leg_name"],
        token=state["token"],
        side=side,
        lot=state["lot"],
        price=price,
        reason=reason,
        pnl=state["pnl"],
        cum_pnl=combined_pnl,
    )


# ==========================================================
# MARKET CALENDAR / TIME HELPERS
# ==========================================================

def is_market_holiday(check_date):
    if isinstance(check_date, datetime):
        check_date = check_date.date()
    return check_date.weekday() >= 5 or check_date in NSE_HOLIDAYS


def now_ist():
    return datetime.now(IST)


def wait_until(target_time, label):
    print(f"⏳ Waiting for {label} ({target_time.strftime('%H:%M:%S')}) ...")
    while now_ist().time() < target_time:
        time.sleep(0.5)
    print(f"✅ {label} reached")


# ==========================================================
# STEP 1 : DAILY VOLATILITY (NIFTY INDEX)
# ==========================================================

def fetch_index_daily_closes(lookback_days=VOL_LOOKBACK_DAYS):
    """
    Returns the last (lookback_days + 1) COMPLETED daily closes of NIFTY,
    oldest -> newest. Today's (live) candle is excluded.
    """
    today = now_ist().date()
    from_date = today - timedelta(days=int(lookback_days * 1.6) + 30)  # calendar buffer

    data = dhan.historical_daily_data(
        security_id=str(NIFTY_INDEX_SECURITY_ID),
        exchange_segment="IDX_I",
        instrument_type="INDEX",
        from_date=from_date.strftime("%Y-%m-%d"),
        to_date=today.strftime("%Y-%m-%d"),
    )

    if not isinstance(data, dict) or data.get("status") != "success":
        raise RuntimeError(f"Daily history failed: {data}")

    raw = data["data"]
    rows = []
    for ts, close in zip(raw["timestamp"], raw["close"]):
        d = datetime.fromtimestamp(ts, IST).date()
        if d < today:
            rows.append((d, float(close)))

    rows.sort(key=lambda r: r[0])
    closes = [c for _, c in rows]

    needed = lookback_days + 1
    if len(closes) < needed:
        raise RuntimeError(f"Only {len(closes)} daily closes, need {needed}")

    print(f"Index closes: {rows[-needed][0]} -> {rows[-1][0]} ({needed} days)")
    return closes[-needed:]

# ==========================================================
# STEP 2 : EXPIRY + STRIKE SELECTION
# ==========================================================

def get_next_expiry():
    expiries = dhan.expiry_list(
        under_security_id=NIFTY_INDEX_SECURITY_ID,
        under_exchange_segment="IDX_I",
    )
    return expiries["data"]["data"][0]





# ==========================================================
# HISTORICAL 1-MIN DATA (09:15 candle, Supertrend warm-up)
# ==========================================================

def fetch_minute_candles(security_id, segment, instrument_type, from_dt, to_dt):
    data = dhan.intraday_minute_data(
        security_id=str(security_id),
        exchange_segment=segment,
        instrument_type=instrument_type,
        from_date=from_dt.strftime("%Y-%m-%d %H:%M:%S"),
        to_date=to_dt.strftime("%Y-%m-%d %H:%M:%S"),
        interval=1,
    )
    raw = data.get("data", {}) if isinstance(data, dict) else {}
    if not isinstance(raw, dict) or not raw.get("timestamp"):
        return []
    candles = []
    for i, ts in enumerate(raw["timestamp"]):
        candles.append({
            "datetime": datetime.fromtimestamp(ts, IST),
            "open": float(raw["open"][i]),
            "high": float(raw["high"][i]),
            "low": float(raw["low"][i]),
            "close": float(raw["close"][i]),
        })
    candles.sort(key=lambda c: c["datetime"])
    return candles


def get_first_candle_mark(security_id, segment, instrument_type, label, field="close"):
    """
    `field` ("open" or "close") of today's 09:15 one-minute candle.
    Same call as the existing option-side helper; keeps retrying until it succeeds.
    """
    today = now_ist().strftime("%Y-%m-%d")
    attempt = 0
    while True:
        attempt += 1
        try:
            hist = dhan.intraday_minute_data(
                security_id=str(security_id),
                exchange_segment=segment,
                instrument_type=instrument_type,
                from_date=today,
                to_date=today,
            )
            data = hist.get("data", {}) if isinstance(hist, dict) else {}
            values = data.get(field, []) if isinstance(data, dict) else []
            timestamps = data.get("timestamp", []) if isinstance(data, dict) else []

            for i in range(len(timestamps)):
                ts = datetime.fromtimestamp(timestamps[i], IST)
                if ts.hour == 9 and ts.minute == 15:
                    mark = float(values[i])
                    print(f"📍 HIST MARK {label} ({security_id}) 09:15 {field} @ {mark}")
                    return mark

            print(f"❌ {label} 09:15 candle not found (attempt {attempt}), retrying...")
        except Exception as e:
            print(f"❌ {label} 09:15 candle error (attempt {attempt}): {e}, retrying...")
        time.sleep(2)


def aggregate_candles(candles_1m, minutes=CANDLE_MINUTES):
    """1-min -> N-min candles aligned to 09:15. Returns (completed, forming)."""
    buckets = {}
    for c in candles_1m:
        dt = c["datetime"]
        m = dt.hour * 60 + dt.minute
        start_min = (m // minutes) * minutes
        start = dt.replace(hour=start_min // 60, minute=start_min % 60, second=0, microsecond=0)
        b = buckets.get(start)
        if b is None:
            buckets[start] = dict(c, datetime=start)
        else:
            b["high"] = max(b["high"], c["high"])
            b["low"] = min(b["low"], c["low"])
            b["close"] = c["close"]

    now = now_ist()
    completed, forming = [], None
    for start in sorted(buckets):
        if start + timedelta(minutes=minutes) <= now:
            completed.append(buckets[start])
        else:
            forming = buckets[start]
    return completed, forming


# ==========================================================
# LEVELS
# ==========================================================

def round_up(value, decimals=2):
    factor = 10 ** decimals
    return math.ceil(round(value * factor, 6)) / factor




# ==========================================================
# 3-MIN CANDLE BUILDER (aligned to 09:15)
# ==========================================================

class CandleBuilder:
    """process_tick(ltp, ts) -> COMPLETED candle when a tick lands in a new bucket."""

    def __init__(self, minutes=CANDLE_MINUTES):
        self.minutes = minutes
        self.current = None

    def _bucket_start(self, ts):
        m = ts.hour * 60 + ts.minute
        start = (m // self.minutes) * self.minutes
        return ts.replace(hour=start // 60, minute=start % 60, second=0, microsecond=0)

    def seed(self, forming_candle):
        """Continue the candle that was already forming before the feed started."""
        if forming_candle:
            self.current = dict(forming_candle)

    def process_tick(self, ltp, ts):
        start = self._bucket_start(ts)
        completed = None
        if self.current is not None and start != self.current["datetime"]:
            completed = self.current
            self.current = None
        if self.current is None:
            self.current = {"datetime": start, "open": ltp, "high": ltp, "low": ltp, "close": ltp}
        else:
            c = self.current
            c["high"] = max(c["high"], ltp)
            c["low"] = min(c["low"], ltp)
            c["close"] = ltp
        return completed




# ==========================================================
# VOLATILITY - SHEET METHOD
# ==========================================================

def calculate_daily_volatility_sheet(closes_oldest_first):
    """
    Replicates the sheet exactly: closes listed newest -> oldest,
    LOG N = LN(next row close / this row close) = LN(older / newer).
    Returns (mean, sd, daily_vol).
    """
    desc = list(reversed(closes_oldest_first))
    log_n = [math.log(desc[i + 1] / desc[i]) for i in range(len(desc) - 1)]
    mean = sum(log_n) / len(log_n)
    sd = statistics.stdev(log_n)
    return mean, sd, mean + VOL_SD_MULTIPLE * sd


def get_index_volatility():
    for attempt in range(1, 4):
        try:
            closes = fetch_index_daily_closes()
            mean, sd, daily_vol = calculate_daily_volatility_sheet(closes)
            print("\n========== DAILY VOLATILITY (sheet method) ==========")
            print(f"Mean        : {mean * 100:.4f}%")
            print(f"Std Dev     : {sd * 100:.4f}%")
            print(f"Daily Vol   : {daily_vol * 100:.4f}%")
            print("=====================================================\n")
            return daily_vol
        except Exception as e:
            print(f"Volatility attempt {attempt} failed:", e)
            time.sleep(3)
    raise RuntimeError("Could not calculate daily volatility")


# ==========================================================
# INDEX LEVELS (both sides)
# ==========================================================

def build_index_levels(open_price, daily_vol):
    one_sd = round_up(open_price * daily_vol, 2)
    up, down = {}, {}
    for name, factor in FIB_LEVELS:
        fib_range = round(factor * one_sd, 2)
        up[name] = round(open_price + fib_range, 2)
        down_name = "SELL BELOW" if name == "BUY ABOVE" else name
        down[down_name] = round(open_price - fib_range, 2)
    return one_sd, up, down


def print_index_levels():
    ix = index_state
    print("\n================ NIFTY INDEX LEVELS ================")
    print(f"Open (09:15 candle): {ix['open']}   Vol: {ix['daily_vol'] * 100:.4f}%   "
          f"1SD: {ix['one_sd']}")
    print(f"{'LEVEL':<12}{'FACTOR':>8}{'UPWARD':>12}{'DOWNWARD':>12}")
    for (name, factor), dn in zip(FIB_LEVELS, ix["down"].values()):
        label = "BUY/SELL" if name == "BUY ABOVE" else name
        print(f"{label:<12}{factor:>8}{ix['up'][name]:>12.2f}{dn:>12.2f}")
    st = ix["supertrend"]
    print(f"Supertrend({SUPERTREND_PERIOD},{SUPERTREND_MULTIPLIER}) 3M: "
          f"{st.trend_name()} {st.line()}")
    print("=" * 52 + "\n")


# ==========================================================
# SUPERTREND (10, 2) - TradingView method (hl2, Wilder ATR)
# ==========================================================

class SuperTrend:
    """update(candle) -> +1 on flip to BULL, -1 on flip to BEAR, 0 otherwise."""

    def __init__(self, period=SUPERTREND_PERIOD, multiplier=SUPERTREND_MULTIPLIER):
        self.period = period
        self.multiplier = multiplier
        self.prev_close = None
        self.tr_seed = []
        self.atr = None
        self.upper = None
        self.lower = None
        self.trend = 1

    @property
    def ready(self):
        return self.upper is not None

    @property
    def bullish(self):
        return self.ready and self.trend == 1

    @property
    def bearish(self):
        return self.ready and self.trend == -1

    def trend_name(self):
        if not self.ready:
            return "WARMING"
        return "BULL" if self.trend == 1 else "BEAR"

    def line(self):
        if not self.ready:
            return None
        return round(self.lower if self.trend == 1 else self.upper, 2)

    def update(self, candle):
        high, low, close = candle["high"], candle["low"], candle["close"]
        if self.prev_close is None:
            tr = high - low
        else:
            tr = max(high - low, abs(high - self.prev_close), abs(low - self.prev_close))

        if self.atr is None:
            self.tr_seed.append(tr)
            if len(self.tr_seed) < self.period:
                self.prev_close = close
                return 0
            self.atr = sum(self.tr_seed) / self.period
        else:
            self.atr = (self.atr * (self.period - 1) + tr) / self.period

        hl2 = (high + low) / 2
        basic_upper = hl2 + self.multiplier * self.atr
        basic_lower = hl2 - self.multiplier * self.atr

        if self.upper is None:
            self.upper, self.lower = basic_upper, basic_lower
            self.prev_close = close
            return 0

        prev_upper, prev_lower, prev_close = self.upper, self.lower, self.prev_close
        self.lower = max(basic_lower, prev_lower) if prev_close > prev_lower else basic_lower
        self.upper = min(basic_upper, prev_upper) if prev_close < prev_upper else basic_upper

        prev_trend = self.trend
        if self.trend == -1 and close > prev_upper:
            self.trend = 1
        elif self.trend == 1 and close < prev_lower:
            self.trend = -1

        self.prev_close = close
        if prev_trend != self.trend:
            return self.trend
        return 0


def warm_up_index_candles():
    """Index 1-min history -> 3-min candles -> Supertrend; seed the live builder."""
    ix = index_state
    today = now_ist().date()
    from_dt = datetime.combine(today - timedelta(days=SUPERTREND_HISTORY_DAYS), dtime(9, 15))
    to_dt = now_ist().replace(tzinfo=None)
    try:
        candles_1m = fetch_minute_candles(NIFTY_INDEX_SECURITY_ID, "IDX_I", "INDEX", from_dt, to_dt)
    except Exception as e:
        print("Index history error:", e)
        candles_1m = []

    completed, forming = aggregate_candles(candles_1m)
    for c in completed:
        ix["supertrend"].update(c)
    ix["builder"].seed(forming if forming and forming["datetime"].date() == today else None)

    st = ix["supertrend"]
    print(f"Index Supertrend warmed with {len(completed)} candles -> {st.trend_name()} {st.line()}")
    if not st.ready:
        print(f"⚠️ Supertrend not ready: NO ENTRIES until {SUPERTREND_PERIOD} candles are built.")


# ==========================================================
# OPTION UNIVERSE (strike -> security id) + LIVE LTP CACHE
# ==========================================================

option_chain_ids = {}      # (strike:int, "CE"/"PE") -> security_id(str)
option_ltp = {}            # security_id -> last LTP
subscribed = set()
feed = None
fno_df = None
finder = None
next_expiry = None


def load_option_chain_ids():
    oc = dhan.option_chain(
        under_security_id=NIFTY_INDEX_SECURITY_ID,
        under_exchange_segment="IDX_I",
        expiry=str(next_expiry),
    )
    for strike, contracts in oc["data"]["data"]["oc"].items():
        k = int(round(float(strike)))
        for side in ("ce", "pe"):
            c = contracts.get(side) or {}
            sid = c.get("security_id")
            if sid:
                option_chain_ids[(k, side.upper())] = str(sid)
                ltp = float(c.get("last_price", 0) or 0)
                if ltp > 0:
                    option_ltp.setdefault(str(sid), ltp)
    print(f"Option chain loaded: {len(option_chain_ids)} contracts for {next_expiry}")


def option_band_instruments(atm):
    out = []
    for i in range(-OPTION_BAND_STRIKES, OPTION_BAND_STRIKES + 1):
        strike = atm + i * STRIKE_STEP
        for side in ("CE", "PE"):
            sid = option_chain_ids.get((strike, side))
            if sid:
                out.append(sid)
    return out


def ensure_subscribed(sid):
    if sid in subscribed or feed is None:
        return
    try:
        feed.subscribe_symbols([(MarketFeed.NSE_FNO, sid, MarketFeed.Quote)])
        subscribed.add(sid)
        print(f"➕ subscribed option {sid}")
    except Exception as e:
        print(f"Subscribe error {sid}:", e)


def get_option_ltp(sid):
    """Live cached LTP; REST fallback if no tick has arrived yet."""
    ltp = option_ltp.get(sid)
    if ltp:
        return ltp
    try:
        res = dhan.ticker_data(securities={"NSE_FNO": [int(sid)]})
        ltp = float(res["data"]["data"]["NSE_FNO"][str(sid)]["last_price"])
        option_ltp[sid] = ltp
        return ltp
    except Exception as e:
        print(f"LTP fallback error {sid}:", e)
        return None


def itm1_strike(index_ltp, side):
    atm = int(round(index_ltp / STRIKE_STEP) * STRIKE_STEP)
    if side == "CE":
        return atm - ITM_STEPS * STRIKE_STEP
    return atm + ITM_STEPS * STRIKE_STEP


# ==========================================================
# RUNTIME STATE
# ==========================================================

index_state = {
    "open": None, "daily_vol": None, "one_sd": None,
    "up": {}, "down": {},
    "buy_above": None, "up_tgt1": None, "up_tgt2": None,
    "sell_below": None, "dn_tgt1": None, "dn_tgt2": None,
    "ltp": None,
    "armed_ce": True,           # index ticked below BUY ABOVE since last CE trade
    "armed_pe": True,           # index ticked above SELL BELOW since last PE trade
    "supertrend": SuperTrend(),
    "builder": CandleBuilder(),
    "ready": False,
    "trading_disabled": False,
}

position = None                 # one open trade at a time (dict) or None
side_pnl = {"CE": 0.0, "PE": 0.0}
trade_count = 0


def setup_index(open_price, daily_vol):
    ix = index_state
    ix["open"] = float(open_price)
    ix["daily_vol"] = daily_vol
    ix["one_sd"], ix["up"], ix["down"] = build_index_levels(ix["open"], daily_vol)
    ix["buy_above"], ix["up_tgt1"], ix["up_tgt2"] = ix["up"]["BUY ABOVE"], ix["up"]["TGT-1"], ix["up"]["TGT-2"]
    ix["sell_below"], ix["dn_tgt1"], ix["dn_tgt2"] = ix["down"]["SELL BELOW"], ix["down"]["TGT-1"], ix["down"]["TGT-2"]
    ix["ready"] = True


# ==========================================================
# ENTRY / EXIT
# ==========================================================

def enter_trade(side, index_ltp, candle_close):
    global position, trade_count
    ix = index_state

    strike = itm1_strike(index_ltp, side)
    sid = option_chain_ids.get((strike, side))
    if sid is None:
        load_option_chain_ids()
        sid = option_chain_ids.get((strike, side))
    if sid is None:
        print(f"❌ {side} {strike} not in option chain, entry skipped")
        return

    ensure_subscribed(sid)
    opt_ltp = get_option_ltp(sid)
    if not opt_ltp:
        print(f"❌ no LTP for {side} {strike}, entry skipped")
        return

    trade_count += 1
    position = {
        "leg_name": side,
        "token": sid,
        "strike": strike,
        "dhan_row": find_option_security(fno_df, strike, side, today_str, SYMBOL),
        "angel_row": finder.get_option(SYMBOL, int(strike), side),
        "lot": LOTS_PER_ENTRY,
        "pnl": side_pnl[side],
        "entry_price": opt_ltp,
        "stoploss": round(opt_ltp - OPTION_SL_POINTS, 2),
        "trailing": False,
        "entry_index": index_ltp,
        "entry_time": now_ist(),
    }
    if side == "CE":
        ix["armed_ce"] = False
        level = f"BUY ABOVE {ix['buy_above']}"
        trail, tgt = ix["up_tgt1"], ix["up_tgt2"]
    else:
        ix["armed_pe"] = False
        level = f"SELL BELOW {ix['sell_below']}"
        trail, tgt = ix["dn_tgt1"], ix["dn_tgt2"]

    reason = (f"IDX 3M CLOSE {candle_close} vs {level} | ST {ix['supertrend'].trend_name()} "
              f"{ix['supertrend'].line()}")
    print(f"🟢 BUY {side} {strike} @ {opt_ltp} | {reason} | opt SL {position['stoploss']} | "
          f"idx TRAIL@{trail} TGT@{tgt} | trade #{trade_count}")

    logtradeleg(side, f"NIFTY {side} {strike}", str(strike), sid)
    send_order(position, "BUY", "ENTRY", reason, opt_ltp, 0)


def exit_trade(reason):
    global position, combined_pnl
    pos = position
    if pos is None:
        return
    ix = index_state

    exit_price = get_option_ltp(pos["token"]) or pos["entry_price"]
    trade_pnl = (exit_price - pos["entry_price"]) * LOTSIZE * pos["lot"]
    side_pnl[pos["leg_name"]] += trade_pnl
    combined_pnl += trade_pnl
    pos["pnl"] = side_pnl[pos["leg_name"]]

    print(f"🔴 SELL {pos['leg_name']} {pos['strike']} @ {exit_price} | {reason} | "
          f"PNL {trade_pnl:.2f} | TOTAL {combined_pnl:.2f}")
    send_order(pos, "SELL", "EXIT", reason, exit_price, trade_pnl)

    # a new trade on this side needs the index to come back across the level (tick based)
    idx = ix["ltp"]
    if pos["leg_name"] == "CE":
        ix["armed_ce"] = idx is not None and idx < ix["buy_above"]
    else:
        ix["armed_pe"] = idx is not None and idx > ix["sell_below"]
    position = None


def entry_window(now):
    return TRADE_START <= now < ENTRY_CUTOFF


# ==========================================================
# EVENT HANDLERS
# ==========================================================

def on_index_tick(ltp, now_dt):
    ix = index_state
    if not ix["ready"] or ix["trading_disabled"]:
        return
    now = now_dt.time()
    ix["ltp"] = ltp
    telemetry["index_ltp"] = ltp

    candle = ix["builder"].process_tick(ltp, now_dt)

    if now >= TRADE_END:
        if position:
            exit_trade("TIME EXIT")
        ix["trading_disabled"] = True
        telemetry["status"] = "CLOSED"
        return

    # tick-based arming (fresh cross)
    if ltp < ix["buy_above"]:
        ix["armed_ce"] = True
    if ltp > ix["sell_below"]:
        ix["armed_pe"] = True

    if position:
        if position["leg_name"] == "CE":
            if ltp >= ix["up_tgt2"]:
                exit_trade(f"IDX TGT-2 {ix['up_tgt2']}")
            elif not position["trailing"] and ltp >= ix["up_tgt1"]:
                position["trailing"] = True
                print(f"🔒 IDX touched up TGT-1 {ix['up_tgt1']}: option SL removed, "
                      f"exit on 3M close < {ix['up_tgt1']}")
        else:
            if ltp <= ix["dn_tgt2"]:
                exit_trade(f"IDX TGT-2 {ix['dn_tgt2']}")
            elif not position["trailing"] and ltp <= ix["dn_tgt1"]:
                position["trailing"] = True
                print(f"🔒 IDX touched down TGT-1 {ix['dn_tgt1']}: option SL removed, "
                      f"exit on 3M close > {ix['dn_tgt1']}")

    if candle:
        on_index_candle_close(candle, ltp, now)


def on_index_candle_close(candle, ltp, now):
    ix = index_state
    st = ix["supertrend"]
    flip = st.update(candle)
    print(f"🕯️ NIFTY {CANDLE_MINUTES}M {candle['datetime'].strftime('%H:%M')} "
          f"O {candle['open']} H {candle['high']} L {candle['low']} C {candle['close']} | "
          f"ST {st.trend_name()} {st.line()}")
    close = candle["close"]

    if position:
        side = position["leg_name"]
        if side == "CE":
            if flip == -1:
                exit_trade(f"SUPERTREND FLIP BEAR ({st.line()})")
            elif position["trailing"] and close < ix["up_tgt1"]:
                exit_trade(f"IDX 3M CLOSE {close} < TGT-1 {ix['up_tgt1']}")
        else:
            if flip == 1:
                exit_trade(f"SUPERTREND FLIP BULL ({st.line()})")
            elif position["trailing"] and close > ix["dn_tgt1"]:
                exit_trade(f"IDX 3M CLOSE {close} > TGT-1 {ix['dn_tgt1']}")
        return      # no new entry on the candle close of an exit / while in a trade

    if not entry_window(now):
        return
    if close > ix["buy_above"] and ix["armed_ce"] and st.bullish:
        enter_trade("CE", ltp, close)
    elif close < ix["sell_below"] and ix["armed_pe"] and st.bearish:
        enter_trade("PE", ltp, close)


def on_option_tick(sid, ltp):
    option_ltp[sid] = ltp
    pos = position
    if pos is None or pos["token"] != sid:
        return
    telemetry[f"{pos['leg_name'].lower()}_ltp"] = ltp
    if not pos["trailing"] and ltp <= pos["stoploss"]:
        exit_trade(f"OPTION SL {pos['stoploss']}")


def update_telemetry():
    running = 0.0
    if position:
        ltp = option_ltp.get(position["token"])
        if ltp:
            running = (ltp - position["entry_price"]) * LOTSIZE * position["lot"]
    ce_run = running if position and position["leg_name"] == "CE" else 0.0
    pe_run = running if position and position["leg_name"] == "PE" else 0.0
    telemetry["ce_pnl"] = side_pnl["CE"] + ce_run
    telemetry["pe_pnl"] = side_pnl["PE"] + pe_run
    telemetry["pnl"] = telemetry["ce_pnl"] + telemetry["pe_pnl"]


def on_message(msg):
    if msg.get("type") not in ("Ticker Data", "Quote Data", "Full Data"):
        return
    ltp = float(msg.get("LTP", 0) or 0)
    if ltp <= 0:
        return
    sid = str(msg.get("security_id"))
    if sid == str(NIFTY_INDEX_SECURITY_ID):
        on_index_tick(ltp, now_ist())
    else:
        on_option_tick(sid, ltp)
    update_telemetry()


def square_off_if_due():
    """Safety net: time exit even if the index stops ticking."""
    ix = index_state
    if ix["trading_disabled"] or now_ist().time() < TRADE_END:
        return
    if position:
        exit_trade("TIME EXIT")
    ix["trading_disabled"] = True
    telemetry["status"] = "CLOSED"


# ==========================================================
# MAIN
# ==========================================================

def main():
    global dhan, dhan_context, feed, fno_df, finder, next_expiry

    if is_market_holiday(now_ist()):
        print("Market holiday / weekend. Exiting.")
        return

    load_dotenv()
    dhan_context = DhanContext(os.getenv("CLIENT_ID"), get_access_token())
    dhan = dhanhq(dhan_context)
    fno_df = load_fno_master()
    finder = FindInstrument()

    threading.Thread(target=start_loop, daemon=True).start()
    threading.Thread(target=trade_log_worker, daemon=True).start()
    threading.Thread(target=telemetry_broadcaster, daemon=True).start()

    wait_until(SETUP_TIME, "09:16 setup")

    daily_vol = get_index_volatility()
    idx_open = get_first_candle_mark(NIFTY_INDEX_SECURITY_ID, "IDX_I", "INDEX", "NIFTY",
                                     field="open")
    idx_close = get_first_candle_mark(NIFTY_INDEX_SECURITY_ID, "IDX_I", "INDEX", "NIFTY",
                                      field="close")
    setup_index(idx_open, daily_vol)
    warm_up_index_candles()
    print_index_levels()

    next_expiry = get_next_expiry()
    print("Next expiry:", next_expiry)
    load_option_chain_ids()
    atm = int(round(idx_close / STRIKE_STEP) * STRIKE_STEP)
    band = option_band_instruments(atm)

    instruments = [(MarketFeed.IDX, str(NIFTY_INDEX_SECURITY_ID), MarketFeed.Ticker)]
    instruments += [(MarketFeed.NSE_FNO, sid, MarketFeed.Quote) for sid in band]
    subscribed.update(band)
    print(f"Subscribing NIFTY + {len(band)} options around ATM {atm}")
    feed = MarketFeed(dhan_context, instruments, "v2")

    while True:
        try:
            feed.run_forever()
            msg = feed.get_data()
            if msg:
                on_message(msg)
            square_off_if_due()
            if index_state["trading_disabled"] and position is None:
                print(f"\n✅ Day done. CE {side_pnl['CE']:.2f} | PE {side_pnl['PE']:.2f} | "
                      f"TOTAL {combined_pnl:.2f} | trades {trade_count}")
                time.sleep(3)
                break
        except Exception as e:
            print("WS ERROR:", e)
            time.sleep(1)


if __name__ == "__main__":
    main()