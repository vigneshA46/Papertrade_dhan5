"""
NIFTY OPTION BUYING - STANDARD DEVIATION + FIBONACCI (BUY ABOVE ONLY)  v2
=========================================================================

DAILY FLOW
----------
09:16  (after the 09:15 one-minute candle has closed)
       1. Daily volatility from NIFTY index (last 360 completed daily closes)
            r_t        = ln(close_t / close_t-1)
            daily_vol  = mean(r) + 1 * stdev(r)            (sample stdev, like Excel STDEV)
            option_vol = daily_vol * VOL_MULTIPLIER (100)
       2. Index 09:15 one-minute candle -> its CLOSE -> ATM (nearest 50)
          CE and PE of the ATM strike (nearest expiry) are the day's two legs.
       3. Each option's 09:15 one-minute candle OPEN = that option's open price
          (fetched from history; retried until it succeeds)
            1SD range  = ROUNDUP(open * option_vol, 2)
            level      = open + ROUND(factor * 1SD, 2)
          Only BUY ABOVE (entry), TGT-1 (SL trail) and TGT-2 (target) are traded.

ENTRY  (1 lot, one open position per option at a time) - all must be true:
       - Supertrend(10, 2) on the 3-min option chart is BULLISH
       - Price comes from BELOW BUY ABOVE (fresh cross):
           a) 3-min candle: previous close <= BUY ABOVE and this close > BUY ABOVE
           b) tick        : LTP crosses up through BUY ABOVE + 8
       - BUY ABOVE is "armed": price has traded below BUY ABOVE since the last
         entry (so after an exit, price must drop back below it before a new trade)
       - Tick + candle on the same 3-min candle = only 1 trade

EXIT
       every tick : TIME 15:14 -> STOP LOSS (entry - 20) -> TGT-2 hit
       TGT-1 touch: entry - 20 SL is removed; SL becomes TGT-1, checked only on
                    3-min CLOSE (close < TGT-1 -> exit)
       3-min close: Supertrend flips to bearish -> exit
       No new entry on the same candle close as an exit.

Re-entry allowed any number of times, same rules on expiry day.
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

STRATEGY_NAME = "NIFTY_SD_FIB_BUY_ABOVE_ST"
COMMON_ID = "3f357707-f543-4491-8fbe-5e2e21922abc"          # <-- set the new strategy id
SYMBOL = "NIFTY"
LOTSIZE = 65
LOTS_PER_ENTRY = 1

NIFTY_INDEX_SECURITY_ID = 13
STRIKE_STEP = 50

# --- Volatility ---
VOL_LOOKBACK_DAYS = 360          # number of daily log returns
VOL_SD_MULTIPLE = 1              # mean + 1 * SD
VOL_MULTIPLIER = 100             # index vol -> option vol (sheet: K8 = L30*100)

# --- Levels (full table is printed; BUY ABOVE / TGT-1 / TGT-2 are traded) ---
FIB_LEVELS = [
    ("BUY ABOVE",  0.2611),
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
ENTRY_LEVEL = "BUY ABOVE"
TRAIL_LEVEL = "TGT-1"
TARGET_LEVEL = "TGT-2"

# --- Entry / exit ---
TICK_TRIGGER_POINTS = 8
SL_POINTS = 20                   # below the ENTRY PRICE
CANDLE_MINUTES = 3
SUPERTREND_PERIOD = 10
SUPERTREND_MULTIPLIER = 2
SUPERTREND_HISTORY_DAYS = 7      # calendar days of 1-min history used to warm up the Supertrend

# --- Timings (IST) ---
SETUP_TIME = dtime(9, 16, 5)     # 09:15 one-minute candle is complete by now
TRADE_START = dtime(9, 15)
ENTRY_CUTOFF = dtime(15, 14)     # no new entries at/after this time
TRADE_END = dtime(15, 14)        # square off everything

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
legs = {}                 # security_id(str) -> leg state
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


def calculate_daily_volatility(closes):
    """closes oldest -> newest. Returns (mean, sd, daily_vol)."""
    returns = [math.log(closes[i] / closes[i - 1]) for i in range(1, len(closes))]
    mean = sum(returns) / len(returns)
    sd = statistics.stdev(returns)                 # sample SD == Excel STDEV
    daily_vol = mean + VOL_SD_MULTIPLE * sd
    return mean, sd, daily_vol


def get_option_volatility():
    for attempt in range(1, 4):
        try:
            closes = fetch_index_daily_closes()
            mean, sd, daily_vol = calculate_daily_volatility(closes)
            option_vol = daily_vol * VOL_MULTIPLIER
            print("\n========== DAILY VOLATILITY ==========")
            print(f"Mean        : {mean:.8f}")
            print(f"Std Dev     : {sd:.8f}")
            print(f"Daily Vol   : {daily_vol:.8f}  ({daily_vol * 100:.4f}%)")
            print(f"Option Vol  : {option_vol:.6f}  ({option_vol * 100:.2f}%)")
            print("======================================\n")
            return option_vol
        except Exception as e:
            print(f"Volatility attempt {attempt} failed:", e)
            time.sleep(3)
    raise RuntimeError("Could not calculate daily volatility")


# ==========================================================
# STEP 2 : EXPIRY + STRIKE SELECTION
# ==========================================================

def get_next_expiry():
    expiries = dhan.expiry_list(
        under_security_id=NIFTY_INDEX_SECURITY_ID,
        under_exchange_segment="IDX_I",
    )
    return expiries["data"]["data"][0]




def get_atm_options(expiry, atm):
    """CE and PE security ids of the ATM strike from the option chain."""
    oc = dhan.option_chain(
        under_security_id=NIFTY_INDEX_SECURITY_ID,
        under_exchange_segment="IDX_I",
        expiry=str(expiry),
    )
    chain = oc["data"]["data"]["oc"]
    for strike, contracts in chain.items():
        if abs(float(strike) - atm) < 0.01:
            ce = (contracts.get("ce") or {}).get("security_id")
            pe = (contracts.get("pe") or {}).get("security_id")
            if ce and pe:
                return {"strike": float(atm), "security_id": str(ce)}, \
                       {"strike": float(atm), "security_id": str(pe)}
    raise RuntimeError(f"ATM strike {atm} not found in option chain for {expiry}")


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


def build_levels(open_price, option_vol):
    one_sd = round_up(open_price * option_vol, 2)
    levels = {}
    for name, factor in FIB_LEVELS:
        fib_range = round(factor * one_sd, 2)
        levels[name] = {"factor": factor, "fib_range": fib_range,
                        "price": round(open_price + fib_range, 2)}
    return one_sd, levels


def print_levels(state):
    print(f"\n========== {state['leg_name']} {int(state['strike'])} LEVELS ==========")
    print(f"Open (09:15 candle): {state['open']}   Vol: {state['option_vol'] * 100:.2f}%   1SD: {state['one_sd']}")
    print(f"{'LEVEL':<12}{'FACTOR':>8}{'RANGE':>10}{'PRICE':>10}")
    for name, lv in state["levels"].items():
        tag = {ENTRY_LEVEL: "  <- entry", TRAIL_LEVEL: "  <- SL trail",
               TARGET_LEVEL: "  <- target"}.get(name, "")
        print(f"{name:<12}{lv['factor']:>8}{lv['fib_range']:>10.2f}{lv['price']:>10.2f}{tag}")
    print(f"Tick trigger: {state['entry_price_level'] + TICK_TRIGGER_POINTS:.2f}")
    print("=" * 60 + "\n")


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
# SUPERTREND (10, 2) - TradingView method (hl2, Wilder ATR)
# ==========================================================

class SuperTrend:
    """update(candle) -> True only on the candle where trend flips UP -> DOWN."""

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
                return False
            self.atr = sum(self.tr_seed) / self.period
        else:
            self.atr = (self.atr * (self.period - 1) + tr) / self.period

        hl2 = (high + low) / 2
        basic_upper = hl2 + self.multiplier * self.atr
        basic_lower = hl2 - self.multiplier * self.atr

        if self.upper is None:
            self.upper, self.lower = basic_upper, basic_lower
            self.prev_close = close
            return False

        prev_upper, prev_lower, prev_close = self.upper, self.lower, self.prev_close
        self.lower = max(basic_lower, prev_lower) if prev_close > prev_lower else basic_lower
        self.upper = min(basic_upper, prev_upper) if prev_close < prev_upper else basic_upper

        prev_trend = self.trend
        if self.trend == -1 and close > prev_upper:
            self.trend = 1
        elif self.trend == 1 and close < prev_lower:
            self.trend = -1

        self.prev_close = close
        return prev_trend == 1 and self.trend == -1


def warm_up_candles(state):
    """Past + today's 1-min option data -> 3-min candles -> Supertrend; seed live builder."""
    today = now_ist().date()
    from_dt = datetime.combine(today - timedelta(days=SUPERTREND_HISTORY_DAYS), dtime(9, 15))
    to_dt = now_ist().replace(tzinfo=None)
    try:
        candles_1m = fetch_minute_candles(state["token"], "NSE_FNO", "OPTIDX", from_dt, to_dt)
    except Exception as e:
        print("History error:", e)
        candles_1m = []

    completed, forming = aggregate_candles(candles_1m)
    st = state["supertrend"]
    for c in completed:
        st.update(c)
    state["candle_builder"].seed(forming if forming and forming["datetime"].date() == today else None)

    print(f"{state['leg_name']} Supertrend warmed with {len(completed)} candles -> "
          f"{st.trend_name()} {st.line()}")
    if not st.ready:
        print(f"⚠️ {state['leg_name']} Supertrend not ready: NO ENTRIES until "
              f"{SUPERTREND_PERIOD} candles are built.")


# ==========================================================
# LEG STATE
# ==========================================================

def init_state(leg_name, token, strike, dhan_row, angel_row, option_vol):
    return {
        "leg_name": leg_name,
        "token": str(token),
        "strike": strike,
        "dhan_row": dhan_row,
        "angel_row": angel_row,
        "lot": LOTS_PER_ENTRY,

        "option_vol": option_vol,
        "open": None,
        "one_sd": None,
        "levels": {},
        "entry_price_level": None,    # BUY ABOVE
        "trail_price_level": None,    # TGT-1
        "target_price_level": None,   # TGT-2
        "ready": False,

        "armed": True,                # price has been below BUY ABOVE since last entry
        "prev_ltp": None,
        "prev_candle_close": None,

        "position": False,
        "entry_price": None,
        "stoploss": None,
        "trailing": False,            # TGT-1 touched -> close-below-TGT-1 exit active
        "entry_bucket": None,
        "entry_time": None,

        "pnl": 0.0,
        "trades": 0,
        "last_ltp": None,
        "trading_disabled": False,
        "candle_builder": CandleBuilder(),
        "supertrend": SuperTrend(),
    }


def setup_levels(state, open_price):
    state["open"] = float(open_price)
    state["one_sd"], state["levels"] = build_levels(state["open"], state["option_vol"])
    state["entry_price_level"] = state["levels"][ENTRY_LEVEL]["price"]
    state["trail_price_level"] = state["levels"][TRAIL_LEVEL]["price"]
    state["target_price_level"] = state["levels"][TARGET_LEVEL]["price"]
    state["prev_candle_close"] = state["open"]      # the open is always below BUY ABOVE
    state["ready"] = True
    print_levels(state)


# ==========================================================
# CORE ENGINE
# ==========================================================

def enter_trade(state, ltp, reason):
    current = state["candle_builder"].current
    state["position"] = True
    state["entry_price"] = ltp
    state["stoploss"] = round(ltp - SL_POINTS, 2)
    state["trailing"] = False
    state["armed"] = False
    state["entry_bucket"] = current["datetime"] if current else None
    state["entry_time"] = now_ist()
    state["trades"] += 1

    st = state["supertrend"]
    full_reason = f"{reason} | ST BULL {st.line()}"
    print(f"🟢 {state['leg_name']} BUY @ {ltp} | {full_reason} | SL {state['stoploss']} | "
          f"TRAIL@{state['trail_price_level']} | TGT {state['target_price_level']} | "
          f"trade #{state['trades']}")
    send_order(state, "BUY", "ENTRY", full_reason, ltp, 0)


def exit_trade(state, ltp, reason):
    global combined_pnl

    trade_pnl = (ltp - state["entry_price"]) * LOTSIZE * state["lot"]
    state["pnl"] += trade_pnl
    combined_pnl += trade_pnl

    print(f"🔴 {state['leg_name']} SELL @ {ltp} | {reason} | PNL {trade_pnl:.2f} | "
          f"LEG {state['pnl']:.2f} | TOTAL {combined_pnl:.2f}")
    send_order(state, "SELL", "EXIT", reason, ltp, trade_pnl)

    state["position"] = False
    state["entry_price"] = None
    state["stoploss"] = None
    state["trailing"] = False
    state["entry_time"] = None
    # a new trade needs price to come back from below BUY ABOVE after this exit
    state["armed"] = ltp < state["entry_price_level"]


def entry_window(now):
    return TRADE_START <= now < ENTRY_CUTOFF


def manage_tick(state, ltp, now):
    """Every tick: TIME -> SL -> TGT-2 -> TGT-1 touch -> tick entry."""
    if state["trading_disabled"] or not state["ready"]:
        return

    prev_ltp = state["prev_ltp"]
    state["prev_ltp"] = ltp

    if now >= TRADE_END:
        if state["position"]:
            exit_trade(state, ltp, "TIME EXIT")
        state["trading_disabled"] = True
        return

    if ltp < state["entry_price_level"]:
        state["armed"] = True

    if state["position"]:
        # entry - 20 SL is active only until TGT-1 is touched
        if not state["trailing"] and ltp <= state["stoploss"]:
            exit_trade(state, ltp, f"STOP LOSS ({state['stoploss']})")
            if ltp < state["entry_price_level"]:
                state["armed"] = True
            return
        if ltp >= state["target_price_level"]:
            exit_trade(state, ltp, f"TARGET {TARGET_LEVEL} ({state['target_price_level']})")
            return
        if not state["trailing"] and ltp >= state["trail_price_level"]:
            state["trailing"] = True
            print(f"🔒 {state['leg_name']} {TRAIL_LEVEL} {state['trail_price_level']} touched: "
                  f"SL moved to {TRAIL_LEVEL} (3-min close below exits)")
        return

    # ---------- TICK ENTRY: fresh cross of BUY ABOVE + 8 ----------
    trigger = state["entry_price_level"] + TICK_TRIGGER_POINTS
    crossed = prev_ltp is not None and prev_ltp < trigger <= ltp
    if (crossed and state["armed"] and state["supertrend"].bullish and entry_window(now)):
        enter_trade(state, ltp, f"TICK cross {trigger:.2f} ({ENTRY_LEVEL}+{TICK_TRIGGER_POINTS})")


def on_candle_close(state, candle, ltp, now):
    st = state["supertrend"]
    flipped_bearish = st.update(candle)
    prev_close = state["prev_candle_close"]
    state["prev_candle_close"] = candle["close"]

    print(f"🕯️ {state['leg_name']} {CANDLE_MINUTES}M {candle['datetime'].strftime('%H:%M')} "
          f"O {candle['open']} H {candle['high']} L {candle['low']} C {candle['close']} | "
          f"ST {st.trend_name()} {st.line()}")

    if state["trading_disabled"] or not state["ready"]:
        return

    if state["position"]:
        if flipped_bearish:
            exit_trade(state, ltp, f"SUPERTREND FLIP BEAR ({st.line()})")
        elif state["trailing"] and candle["close"] < state["trail_price_level"]:
            exit_trade(state, ltp, f"{CANDLE_MINUTES}M CLOSE {candle['close']} < "
                                   f"{TRAIL_LEVEL} ({state['trail_price_level']})")
        return      # no fresh entry on the same candle close as an exit / while in trade

    # ---------- CANDLE ENTRY: close crosses above BUY ABOVE ----------
    ba = state["entry_price_level"]
    came_from_below = (prev_close is not None and prev_close <= ba) or candle["low"] < ba
    crossed = came_from_below and candle["close"] > ba
    if (crossed and state["armed"] and st.bullish and entry_window(now)
            and state["entry_bucket"] != candle["datetime"]):
        enter_trade(state, ltp, f"{CANDLE_MINUTES}M CLOSE {candle['close']} > "
                                f"{ENTRY_LEVEL} ({ba})")


def update_telemetry():
    pnl_by_leg = {}
    for st in legs.values():
        running = 0.0
        if st["position"] and st["last_ltp"] is not None:
            running = (st["last_ltp"] - st["entry_price"]) * LOTSIZE * st["lot"]
        pnl_by_leg[st["leg_name"]] = st["pnl"] + running
        telemetry[f"{st['leg_name'].lower()}_ltp"] = st["last_ltp"] or 0
    telemetry["ce_pnl"] = pnl_by_leg.get("CE", 0)
    telemetry["pe_pnl"] = pnl_by_leg.get("PE", 0)
    telemetry["pnl"] = telemetry["ce_pnl"] + telemetry["pe_pnl"]


def on_message(msg):
    if msg.get("type") != "Quote Data":
        return
    state = legs.get(str(msg.get("security_id")))
    if state is None:
        return
    ltp = float(msg.get("LTP", 0) or 0)
    if ltp <= 0:
        return

    now_dt = now_ist()
    now = now_dt.time()
    state["last_ltp"] = ltp

    candle = state["candle_builder"].process_tick(ltp, now_dt)
    manage_tick(state, ltp, now)
    if candle:
        on_candle_close(state, candle, ltp, now)
    update_telemetry()


def square_off_all_if_due():
    """Safety net: time exit even if a leg stops ticking."""
    if now_ist().time() < TRADE_END:
        return
    for st in legs.values():
        if st["trading_disabled"]:
            continue
        if st["position"] and st["last_ltp"] is not None:
            exit_trade(st, st["last_ltp"], "TIME EXIT")
        st["trading_disabled"] = True
    telemetry["status"] = "CLOSED"


def legs_pnl(leg_name):
    return sum(st["pnl"] for st in legs.values() if st["leg_name"] == leg_name)


# ==========================================================
# MAIN
# ==========================================================

def main():
    global dhan, dhan_context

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

    # ---------- 1. volatility ----------
    option_vol = get_option_volatility()

    # ---------- 2. ATM from index 09:15 candle close ----------
    idx_mark = get_first_candle_mark(NIFTY_INDEX_SECURITY_ID, "IDX_I", "INDEX", "NIFTY",
                                     field="close")
    atm = int(round(idx_mark / STRIKE_STEP) * STRIKE_STEP)
    print(f"📌 NIFTY 09:15 close {idx_mark} | ATM {atm}")

    next_expiry = get_next_expiry()
    print("Next expiry:", next_expiry)
    ce, pe = get_atm_options(next_expiry, atm)

    # ---------- 3. legs: open price, levels, Supertrend ----------
    for leg_name, pick in (("CE", ce), ("PE", pe)):
        dhan_row = find_option_security(fno_df, pick["strike"], leg_name, today_str, SYMBOL)
        angel_row = finder.get_option(SYMBOL, int(pick["strike"]), leg_name)
        state = init_state(leg_name, pick["security_id"], pick["strike"],
                           dhan_row, angel_row, option_vol)
        legs[pick["security_id"]] = state
        logtradeleg(leg_name, f"NIFTY {leg_name} {atm}", str(atm), pick["security_id"])

        option_open = get_first_candle_mark(pick["security_id"], "NSE_FNO", "OPTIDX",
                                            f"{leg_name} {atm}", field="open")
        warm_up_candles(state)
        setup_levels(state, option_open)

    # ---------- live feed ----------
    instruments = [(MarketFeed.NSE_FNO, sid, MarketFeed.Quote) for sid in legs]
    feed = MarketFeed(dhan_context, instruments, "v2")

    while True:
        try:
            feed.run_forever()
            msg = feed.get_data()
            if msg:
                on_message(msg)
            square_off_all_if_due()
            if all(st["trading_disabled"] for st in legs.values()):
                print(f"\n✅ Day done. CE {legs_pnl('CE'):.2f} | PE {legs_pnl('PE'):.2f} | "
                      f"TOTAL {combined_pnl:.2f}")
                time.sleep(3)
                break
        except Exception as e:
            print("WS ERROR:", e)
            time.sleep(1)


if __name__ == "__main__":
    main()