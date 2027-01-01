#!/usr/bin/env python3
"""
================================================================================
Live WebSockets Intraday Index Option Engine — Reverse Supertrend Selling
================================================================================
PRODUCTION ARCHITECTURE OVERVIEW:
  - Zero-Pandas / Zero-NumPy runtime targeting < 30 MB RSS via glibc mallopt,
    malloc_trim, gc.freeze(), __slots__, fixed IST timezone, and 2-pass
    pre-filtered CSV loading of /app/data/instrument_tokens.csv.
  - Built-in Supervisor / --worker architecture (09:00 IST weekday wake-up +
    automatic mid-day relaunch on Docker container restart between 09:00 and
    exit_time, resuming atomically from intraday_state.json with broker
    reconciliation against kite.positions()).
  - Dual-Cadence Engine ('DUAL', '1S_ONLY', '60S_ONLY') inside one worker:
      * 1s Engine  : Evaluates Global Day Stop and Spot ATR Stop/Target every
                     second on RedisTickClient LTP.
      * 60s Engine : Evaluates strictly on :00s minute boundaries (1m parity).
      * Per-weekday live_mode_1s / live_mode_60s assignment with a hard
        startup safety lock blocking simultaneous LIVE execution in DUAL mode.
      * LIVE-first execution ordering so paper shadowing adds zero latency.
      * Separate tradebook and daily PnL CSV files per cadence.
  - Exact Reverse Supertrend Strategy Parity:
      * Morning trend consistency gate (09:15 - consistency_time 5m bars).
      * Optional immediate entry on consistency pass (entry_on_open == 1).
      * 5-minute Wilder's RMA Supertrend(3) + ATR_EMA(200) reversal engine.
      * Per-engine independent position, gate, and day-stop lifecycle.
      * Light-mode Dozzle ANSI color hierarchy (stripped cleanly in .log files).
================================================================================
"""

import os
import sys
import csv
import gc
import time
import subprocess
import threading
from datetime import datetime, timedelta, timezone

# ─────────────────────────────────────────────────────────────────────────────
# 1. OS-LEVEL MEMORY MANAGEMENT (< 30 MB RAM CEILING)
# ─────────────────────────────────────────────────────────────────────────────
try:
    import ctypes
    _libc = ctypes.CDLL("libc.so.6")
    # M_ARENA_MAX = -8 in glibc: restricts per-thread malloc arenas
    _libc.mallopt(-8, 2)

    def trim_memory():
        gc.collect()
        _libc.malloc_trim(0)
except Exception:
    def trim_memory():
        gc.collect()

# Cap worker thread stacks (RedisTickClient) to 256 KB instead of Linux 8 MB default
try:
    threading.stack_size(256 * 1024)
except Exception:
    pass

# Fixed IST timezone (India has no DST; avoids zoneinfo/tzdata RAM overhead)
IST = timezone(timedelta(hours=5, minutes=30))

# ─────────────────────────────────────────────────────────────────────────────
# 2. TOP-LEVEL UNIFIED CONFIGURATION & DUAL-CADENCE CONTROLS
# ─────────────────────────────────────────────────────────────────────────────
SYMBOL                          = 'SENSEX'       # 'SENSEX' or 'NIFTY 50'
CANDLE_FETCH_BUFFER_SECONDS     = 5              # Buffer seconds after bar close before fetch
TOKEN_SWAP_TIME                 = "09:00"        # Supervisor wake-up time
RESULTS_FOLDER                  = 'Sensex_reverse_supertrend_selling_websockets_results'
GD_PATH                         = '/app/data/'
CONFIG_PATH                     = '/app/config/'

# ---- Dual-Cadence Monitoring Mode & Default Execution Flags ----
# 'DUAL'     -> Run 1s and 60s engines simultaneously (separate CSVs)
# '1S_ONLY'  -> Run only the 1s monitoring engine
# '60S_ONLY' -> Run only the 60s monitoring engine
MONITOR_MODE                    = 'DUAL'
DEFAULT_LIVE_MODE_1S            = 0              # Fallback if omitted in DAY_CONFIG (0=Paper, 1=Live)
DEFAULT_LIVE_MODE_60S           = 0              # Fallback if omitted in DAY_CONFIG (0=Paper, 1=Live)
USE_ANSI_COLORS                 = True           # Light-mode Dozzle ANSI colors
LOG_TO_FILE                     = True           # Writes plain text to reverse_st_live_YYYY-MM-DD.log

# Symbol-specific market parameters
if SYMBOL == 'SENSEX':
    SCRIP                = 'SENSEX'
    IND                  = 'SENSEX'
    EXCHANGE             = 'BFO'
    INDEX_EXCHANGE       = 'BSE'
    INSTRUMENT_TOKEN     = 265                   # BSE SENSEX Index Token
    LOT_SIZE             = 25                    # Fallback SENSEX lot size (Jan 2027 BSE standard); overridden dynamically
    STRIKE_DIFFERENCE    = 100
    STRIKE_HEDGE_GAP     = 10
elif SYMBOL == 'NIFTY 50':
    SCRIP                = 'NIFTY 50'
    IND                  = 'NIFTY'
    EXCHANGE             = 'NFO'
    INDEX_EXCHANGE       = 'NSE'
    INSTRUMENT_TOKEN     = 256265                # NSE NIFTY 50 Index Token
    LOT_SIZE             = 65                    # Fallback NIFTY lot size; overridden dynamically
    STRIKE_DIFFERENCE    = 50
    STRIKE_HEDGE_GAP     = 10
else:
    raise ValueError(f"Unsupported SYMBOL: {SYMBOL}")

# ─────────────────────────────────────────────────────────────────────────────
# 3. DAY-OF-WEEK TRADING CONFIGURATION
# Keys: 0=Monday, 1=Tuesday, 2=Wednesday, 3=Thursday, 4=Friday
# Safety lock: live_mode_1s and live_mode_60s CANNOT both be 1 in DUAL mode.
# Any weekday may also optionally override 'monitor_mode' ('DUAL'/'1S_ONLY'/'60S_ONLY').
# ─────────────────────────────────────────────────────────────────────────────
DAY_CONFIG = {
    ######## Monday #######
    0: {'lots_num': 3, 'live_mode_1s': 0, 'live_mode_60s': 0, 'start_time': '09:20', 'consistency_time': '09:30',
        'supertrend_period': 3, 'stop_percent': 75, 'global_stop_per_lot': 3000,
        'hedgeless_mode': 1, 'itm_gap': 2, 'atr_stop_multiplier': 20.0, 'atr_tp_multiplier': 20.0,
        'max_positions_per_day': 2, 'entry_on_open': 0, 'position_cutoff_time': '15:15', 'exit_time': '15:25'},
    ######## Tuesday #######
    1: {'lots_num': 3, 'live_mode_1s': 0, 'live_mode_60s': 0, 'start_time': '09:20', 'consistency_time': '09:30',
        'supertrend_period': 3, 'stop_percent': 75, 'global_stop_per_lot': 3000,
        'hedgeless_mode': 1, 'itm_gap': 2, 'atr_stop_multiplier': 20.0, 'atr_tp_multiplier': 20.0,
        'max_positions_per_day': 2, 'entry_on_open': 0, 'position_cutoff_time': '15:15', 'exit_time': '15:25'},
    ######## Wednesday #######
    2: {'lots_num': 3, 'live_mode_1s': 0, 'live_mode_60s': 0, 'start_time': '09:20', 'consistency_time': '09:30',
        'supertrend_period': 3, 'stop_percent': 75, 'global_stop_per_lot': 3000,
        'hedgeless_mode': 1, 'itm_gap': 2, 'atr_stop_multiplier': 20.0, 'atr_tp_multiplier': 20.0,
        'max_positions_per_day': 2, 'entry_on_open': 0, 'position_cutoff_time': '15:15', 'exit_time': '15:25'},
    ######## Thursday #######
    3: {'lots_num': 3, 'live_mode_1s': 0, 'live_mode_60s': 0, 'start_time': '09:20', 'consistency_time': '09:30',
        'supertrend_period': 3, 'stop_percent': 75, 'global_stop_per_lot': 3000,
        'hedgeless_mode': 1, 'itm_gap': 2, 'atr_stop_multiplier': 20.0, 'atr_tp_multiplier': 20.0,
        'max_positions_per_day': 2, 'entry_on_open': 0, 'position_cutoff_time': '15:15', 'exit_time': '15:25'},
    ######## Friday #######
    4: {'lots_num': 3, 'live_mode_1s': 0, 'live_mode_60s': 0, 'start_time': '09:20', 'consistency_time': '09:30',
        'supertrend_period': 3, 'stop_percent': 75, 'global_stop_per_lot': 3000,
        'hedgeless_mode': 1, 'itm_gap': 2, 'atr_stop_multiplier': 20.0, 'atr_tp_multiplier': 20.0,
        'max_positions_per_day': 2, 'entry_on_open': 0, 'position_cutoff_time': '15:15', 'exit_time': '15:25'},
}


def resolve_day_config(today_date=None):
    """Merges top-level cadence defaults with DAY_CONFIG[weekday] (0=Mon..4=Fri)."""
    if today_date is None:
        today_date = datetime.now(IST).date()
    base = {
        'monitor_mode': MONITOR_MODE,
        'default_live_mode_1s': DEFAULT_LIVE_MODE_1S,
        'default_live_mode_60s': DEFAULT_LIVE_MODE_60S,
    }
    day_ov = DAY_CONFIG.get(today_date.weekday(), DAY_CONFIG[0])
    return {**base, **day_ov}


def resolve_active_cadences(day_cfg):
    """
    Returns (monitor_mode, [(cadence, live_mode), ...]) sorted LIVE-first,
    enforcing the hard Dual-Live safety lock.
    """
    mon_mode = str(day_cfg.get('monitor_mode', 'DUAL')).strip().upper()
    lm_1s = int(day_cfg.get('live_mode_1s', day_cfg.get('default_live_mode_1s', 0)))
    lm_60s = int(day_cfg.get('live_mode_60s', day_cfg.get('default_live_mode_60s', 0)))

    if mon_mode == 'DUAL':
        if lm_1s == 1 and lm_60s == 1:
            raise RuntimeError(
                "SAFETY LOCK ABORT: Both live_mode_1s=1 and live_mode_60s=1 in DUAL mode! "
                "Set at most one engine to Live (1) or switch monitor_mode to '1S_ONLY' / '60S_ONLY'."
            )
        pairs = [('1s', lm_1s), ('60s', lm_60s)]
    elif mon_mode == '1S_ONLY':
        pairs = [('1s', lm_1s)]
    elif mon_mode == '60S_ONLY':
        pairs = [('60s', lm_60s)]
    else:
        raise ValueError(f"Invalid monitor_mode={mon_mode!r}; expected 'DUAL', '1S_ONLY', or '60S_ONLY'.")

    # LIVE-first ordering: paper shadowing adds zero latency to live fills
    pairs.sort(key=lambda item: (-item[1], 0 if item[0] == '1s' else 1))
    return mon_mode, pairs


# Global streaming tick storage shared with RedisTickClient
live_market_data = {}
tick_lock = threading.Lock()


# ─────────────────────────────────────────────────────────────────────────────
# 4. LIGHT-MODE DOZZLE LOGGER (PER-LINE ANSI + PLAIN FILE MIRROR)
# ─────────────────────────────────────────────────────────────────────────────
class DozzleLogger:
    """
    High-contrast light-mode ANSI logger built for Dozzle subprocess streaming:
      - Whole-line ANSI open + reset on every line (preserves Dozzle search).
      - No empty spacer print lines (prevents blank timestamp rows in Dozzle).
      - Automatically writes plain stripped text to the daily .log file.
    """
    __slots__ = ('use_ansi', '_fh')

    ANSI = {
        'plain':     '',
        'header':    '\033[1m',      # Bold Black
        'heartbeat': '\033[90m',     # Muted Dark Grey
        'bar_5m':    '\033[1;34m',   # Bold Deep Blue
        'signal':    '\033[1;35m',   # Bold Magenta
        'profit':    '\033[1;32m',   # Bold Green
        'loss':      '\033[1;31m',   # Bold Red
    }
    RESET = '\033[0m'

    def __init__(self, use_ansi=True, log_file_path=None):
        self.use_ansi = bool(use_ansi)
        self._fh = open(log_file_path, 'a', encoding='utf-8') if log_file_path else None

    def _emit(self, text, style='plain'):
        code = self.ANSI.get(style, '') if self.use_ansi else ''
        if code:
            print(f"{code}{text}{self.RESET}", flush=True)
        else:
            print(text, flush=True)
        if self._fh is not None:
            self._fh.write(text + '\n')
            self._fh.flush()

    def sep(self, char='=', width=95, style='header'):
        self._emit(char * width, style=style)

    def raw(self, text, style='plain'):
        self._emit(text, style=style)

    def sys(self, tag, msg, style='header', ts=None):
        ts_str = (ts or datetime.now(IST)).strftime('%Y-%m-%d %H:%M:%S')
        self._emit(f"[{ts_str}] [SYS    ] {tag:<8} | {msg}", style=style)

    def event(self, eng_tag, tag, msg, style='plain', ts=None):
        ts_str = (ts or datetime.now(IST)).strftime('%Y-%m-%d %H:%M:%S')
        self._emit(f"[{ts_str}] [{eng_tag}] {tag:<8} | {msg}", style=style)

    def signal(self, eng_tag, tag, msg, ts=None):
        ts_str = (ts or datetime.now(IST)).strftime('%H:%M:%S')
        self._emit(f">>> [{ts_str}] [{eng_tag}] {tag:<8} | {msg}", style='signal')

    def banner(self, eng_tag, tag, msg, style='profit', ts=None):
        ts_str = (ts or datetime.now(IST)).strftime('%H:%M:%S')
        self._emit("=" * 95, style=style)
        self._emit(f"[{ts_str}] [{eng_tag}] {tag:<8} | {msg}", style=style)
        self._emit("=" * 95, style=style)

    def heartbeat(self, eng_tag, tag, msg, ts=None):
        ts_str = (ts or datetime.now(IST)).strftime('%H:%M:%S')
        self._emit(f"   · {ts_str} [{eng_tag}] {tag:<8} | {msg}", style='heartbeat')

    def bar_5m(self, bar, fetch_dt=None):
        """Renders a high-contrast box for completed 5m bars + Supertrend indicators."""
        b_time = bar['date'].strftime('%H:%M')
        end_time = (bar['date'] + timedelta(minutes=5)).strftime('%H:%M')
        now_s = (fetch_dt or datetime.now(IST)).strftime('%H:%M:%S')
        d_label = "BULLISH (+1)" if bar['direction'] == 1 else "BEARISH (-1)"
        candle_lbl = "▲ GREEN" if bar['close'] >= bar['open'] else "▼ RED  "

        hdr = f"┌── [5M BAR] {b_time}-{end_time} IST ({now_s}) "
        hdr = hdr + "─" * max(4, 95 - len(hdr))
        self._emit(hdr, style='bar_5m')
        self._emit(
            f"│ {candle_lbl} | O: {bar['open']:,.2f}  H: {bar['high']:,.2f}  L: {bar['low']:,.2f}  "
            f"C: {bar['close']:,.2f}  V: {int(bar['volume'])}",
            style='bar_5m',
        )
        self._emit(
            f"│ Supertrend: {bar['supertrend']:,.2f} | Direction: {d_label} | "
            f"Wilder ATR: {bar['atr']:.2f} | ATR EMA(200): {bar['atr_ema']:.2f}",
            style='bar_5m',
        )
        self._emit("└" + "─" * 94, style='bar_5m')

    def close(self):
        if self._fh is not None:
            self._fh.close()
            self._fh = None


# ─────────────────────────────────────────────────────────────────────────────
# 5. TIME HELPERS & ZERO-PANDAS / ZERO-NUMPY SUPERTREND + EMA ENGINE
# ─────────────────────────────────────────────────────────────────────────────
def normalize_ist_dt(dt):
    """Converts a datetime object or ISO string to a naive IST datetime."""
    if isinstance(dt, str):
        dt = datetime.fromisoformat(dt)
    if dt.tzinfo is not None:
        return dt.astimezone(IST).replace(tzinfo=None)
    return dt


def hhmm_to_sec(hhmm_str):
    h, m = hhmm_str.split(':')
    return int(h) * 3600 + int(m) * 60


def dt_to_sec(dt_obj):
    return dt_obj.hour * 3600 + dt_obj.minute * 60 + dt_obj.second


def get_latest_completed_5m_open(now_naive):
    """
    Returns the bar_open_time of the latest COMPLETED 5m candle at `now_naive`,
    respecting CANDLE_FETCH_BUFFER_SECONDS so forming candles are NEVER ingested.
    """
    floored = now_naive.replace(minute=(now_naive.minute // 5) * 5, second=0, microsecond=0)
    if now_naive.minute % 5 == 0 and now_naive.second < CANDLE_FETCH_BUFFER_SECONDS:
        return floored - timedelta(minutes=10)
    return floored - timedelta(minutes=5)


def calculate_ema(data, period=200):
    """Calculates EMA over a float list matching TA-Lib EMA exactly."""
    n = len(data)
    ema = [0.0] * n
    if n < period:
        if n > 0:
            m = sum(data) / n
            ema = [m] * n
        return ema

    seed = sum(data[:period]) / period
    for i in range(period):
        ema[i] = seed

    alpha = 2.0 / (period + 1.0)
    for i in range(period, n):
        ema[i] = ema[i - 1] * (1.0 - alpha) + data[i] * alpha

    return ema


def calculate_supertrend_data(candles, supertrend_multiplier):
    """
    Wilder's RMA Supertrend matching TradingView ta.supertrend() verbatim.
    Pure Python math runs on 300 bars in ~0.05ms with zero C-extension allocations.
    """
    n = len(candles)
    if n == 0:
        return candles

    highs = [float(c['high']) for c in candles]
    lows = [float(c['low']) for c in candles]
    closes = [float(c['close']) for c in candles]

    # 1. True Range
    tr = [0.0] * n
    tr[0] = highs[0] - lows[0]
    for i in range(1, n):
        hl = highs[i] - lows[i]
        hpc = abs(highs[i] - closes[i - 1])
        lpc = abs(lows[i] - closes[i - 1])
        tr[i] = hl if (hl >= hpc and hl >= lpc) else (hpc if hpc >= lpc else lpc)

    # 2. Wilder's RMA ATR (Period 10)
    atr_period = 10
    atr = [0.0] * n
    if n >= atr_period:
        seed = sum(tr[:atr_period]) / atr_period
        atr[atr_period - 1] = seed
        alpha = 1.0 / atr_period
        for i in range(atr_period, n):
            atr[i] = atr[i - 1] * (1.0 - alpha) + tr[i] * alpha

    # 3. Supertrend Upper and Lower Bands
    final_ub = [0.0] * n
    final_lb = [0.0] * n
    st = [0.0] * n
    direction = [0] * n

    p = atr_period - 1
    if n > p:
        hl2_p = (highs[p] + lows[p]) * 0.5
        final_ub[p] = hl2_p + supertrend_multiplier * atr[p]
        final_lb[p] = hl2_p - supertrend_multiplier * atr[p]
        st[p] = final_ub[p]
        direction[p] = -1

        for i in range(p + 1, n):
            hl2 = (highs[i] + lows[i]) * 0.5
            basic_ub = hl2 + supertrend_multiplier * atr[i]
            basic_lb = hl2 - supertrend_multiplier * atr[i]

            if basic_ub < final_ub[i - 1] or closes[i - 1] > final_ub[i - 1]:
                final_ub[i] = basic_ub
            else:
                final_ub[i] = final_ub[i - 1]

            if basic_lb > final_lb[i - 1] or closes[i - 1] < final_lb[i - 1]:
                final_lb[i] = basic_lb
            else:
                final_lb[i] = final_lb[i - 1]

            if st[i - 1] == final_ub[i - 1]:
                if closes[i] > final_ub[i]:
                    st[i] = final_lb[i]
                    direction[i] = 1
                else:
                    st[i] = final_ub[i]
                    direction[i] = -1
            else:
                if closes[i] < final_lb[i]:
                    st[i] = final_ub[i]
                    direction[i] = -1
                else:
                    st[i] = final_lb[i]
                    direction[i] = 1

    # 4. 200-Period EMA of Wilder's ATR
    atr_ema = calculate_ema(atr, period=200)

    for i in range(n):
        candles[i]['atr'] = atr[i]
        candles[i]['supertrend'] = st[i]
        candles[i]['direction'] = direction[i]
        candles[i]['atr_ema'] = atr_ema[i]

    return candles


# ─────────────────────────────────────────────────────────────────────────────
# 6. STATUTORY COST & TWO-PASS PRE-FILTERED COMPACT INSTRUMENT CACHE (< 200 KB)
# ─────────────────────────────────────────────────────────────────────────────
def commission(quantity, buy_price, sell_price):
    buy_turnover = quantity * buy_price
    sell_turnover = quantity * sell_price
    total_turnover = buy_turnover + sell_turnover

    zerodha_brokerage = 20 + 20
    stt = 0.0015 * sell_turnover
    exchange_txn_charge = 0.0003503 * total_turnover
    sebi_charges = 0.000001 * total_turnover
    gst = 0.18 * (zerodha_brokerage + exchange_txn_charge + sebi_charges)
    stamp_duty = 0.00003 * buy_turnover
    ipft = 0.00000005 * total_turnover

    return round(zerodha_brokerage + stt + exchange_txn_charge + sebi_charges + gst + stamp_duty + ipft, 2)


def load_instruments_compact(filepath, target_ind, target_segment, today_date=None, fallback_lot_size=None, logger=None):
    """
    Two-pass pre-filtered CSV loader: finds nearest upcoming expiry (>= today_date)
    and loads only that expiry's contracts into options_map[strike][itype].
    Also resolves lot_size dynamically for that active expiry with consistency,
    staleness, and fallback-mismatch warnings.
    Returns (options_map, nearest_expiry, resolved_lot_size).
    """
    def _warn(msg):
        if logger is not None:
            logger.sys('WARN', msg, style='loss')
        else:
            print(f"[WARNING] {msg}", flush=True)

    if today_date is None:
        today_date = datetime.now(IST).date()
    today_str = today_date.strftime('%Y-%m-%d')
    if fallback_lot_size is None:
        fallback_lot_size = LOT_SIZE

    try:
        csv_mtime_date = datetime.fromtimestamp(os.path.getmtime(filepath), tz=IST).date()
        if csv_mtime_date != today_date:
            _warn(f"STALE INSTRUMENT CSV: {filepath} last modified {csv_mtime_date} (expected {today_date}).")
    except Exception as exc:
        _warn(f"Could not check mtime for {filepath}: {exc}")

    nearest_expiry = None
    with open(filepath, mode='r', encoding='utf-8') as f:
        header = next(csv.reader([f.readline()]))
        idx_name = header.index('name')
        idx_seg = header.index('segment')
        idx_exp = header.index('expiry')
        idx_strike = header.index('strike')
        idx_itype = header.index('instrument_type')
        idx_tok = header.index('instrument_token')
        idx_tsym = header.index('tradingsymbol')
        idx_lot = header.index('lot_size') if 'lot_size' in header else None

        for raw_line in f:
            if target_segment not in raw_line:
                continue
            row = next(csv.reader([raw_line]))
            if row[idx_name] != target_ind or row[idx_seg] != target_segment:
                continue
            exp = row[idx_exp]
            if not exp or exp < today_str:
                continue
            if nearest_expiry is None or exp < nearest_expiry:
                nearest_expiry = exp

    if nearest_expiry is None:
        raise ValueError(f"No option contracts found for {target_ind} ({target_segment}) >= {today_str}")

    options_map = {}
    lot_counts = {}
    with open(filepath, mode='r', encoding='utf-8') as f:
        f.readline()  # Skip header already parsed in Pass 1
        for raw_line in f:
            if target_segment not in raw_line or nearest_expiry not in raw_line:
                continue
            row = next(csv.reader([raw_line]))
            if row[idx_name] != target_ind or row[idx_seg] != target_segment or row[idx_exp] != nearest_expiry:
                continue
            strike = int(float(row[idx_strike]))
            itype = row[idx_itype]
            if strike not in options_map:
                options_map[strike] = {}
            options_map[strike][itype] = {
                'tradingsymbol': row[idx_tsym],
                'token': int(row[idx_tok]),
            }
            if idx_lot is not None and idx_lot < len(row):
                raw_lot = row[idx_lot]
                try:
                    lv = int(round(float(raw_lot))) if str(raw_lot).strip() != '' else 0
                except (ValueError, TypeError):
                    lv = 0
                if lv > 0:
                    lot_counts[lv] = lot_counts.get(lv, 0) + 1

    if not lot_counts:
        resolved_lot = fallback_lot_size
        _warn(f"lot_size missing/invalid for {target_ind} (expiry {nearest_expiry}) in {os.path.basename(filepath)}; using fallback={fallback_lot_size}.")
    else:
        if len(lot_counts) > 1:
            resolved_lot = max(lot_counts.items(), key=lambda kv: (kv[1], kv[0]))[0]
            _warn(f"Multiple lot_size values found for {target_ind} (expiry {nearest_expiry}): {lot_counts}. Using mode={resolved_lot}.")
        else:
            resolved_lot = next(iter(lot_counts))
        if resolved_lot != fallback_lot_size:
            _warn(f"LOT SIZE MISMATCH for {target_ind} (expiry {nearest_expiry}): live/CSV lot_size={resolved_lot} differs from fallback={fallback_lot_size}. Using {resolved_lot}.")

    trim_memory()
    return options_map, nearest_expiry, resolved_lot


def get_symbol_and_token(options_map, strike, instrument_type):
    strike = int(strike)
    if strike in options_map and instrument_type in options_map[strike]:
        return options_map[strike][instrument_type]['tradingsymbol'], options_map[strike][instrument_type]['token']
    raise KeyError(f"Option strike {strike} {instrument_type} not found in instrument map")


# ─────────────────────────────────────────────────────────────────────────────
# 7. REF-COUNTED TICK SUBSCRIPTIONS, ATM SELECTION & DEFENSIVE ORDER ROUTING
# ─────────────────────────────────────────────────────────────────────────────
class TokenSubscriptionManager:
    """Reference-counted RedisTickClient subscriptions across 1s/60s engines."""
    __slots__ = ('tick_client', 'counts')

    def __init__(self, tick_client):
        self.tick_client = tick_client
        self.counts = {}

    def acquire(self, tokens):
        to_sub = []
        for tok in tokens:
            if tok is None:
                continue
            prev = self.counts.get(tok, 0)
            self.counts[tok] = prev + 1
            if prev == 0:
                to_sub.append(tok)
        if to_sub:
            self.tick_client.subscribe(to_sub)

    def release(self, tokens):
        to_unsub = []
        for tok in tokens:
            if tok is None or tok not in self.counts:
                continue
            new_c = self.counts[tok] - 1
            if new_c <= 0:
                del self.counts[tok]
                to_unsub.append(tok)
            else:
                self.counts[tok] = new_c
        if to_unsub:
            if hasattr(self.tick_client, 'unsubscribe'):
                try:
                    self.tick_client.unsubscribe(to_unsub)
                except Exception:
                    pass
            with tick_lock:
                for tok in to_unsub:
                    live_market_data.pop(tok, None)


def get_live_price(token, fallback=0.0):
    if token is None:
        return fallback
    with tick_lock:
        px = live_market_data.get(token, 0.0)
    return float(px) if px and px > 0.0 else fallback


def extract_bid_ask_ltp(quote_item):
    """Extracts (best_bid, best_ask, ltp) from a Kite quote object with safe fallbacks."""
    if not quote_item:
        return 0.0, 0.0, 0.0
    ltp = float(quote_item.get('last_price') or 0.0)
    depth = quote_item.get('depth') or {}
    bid = 0.0
    ask = 0.0
    for lvl in depth.get('buy') or ():
        px = float(lvl.get('price') or 0.0)
        if px > 0.0:
            bid = px
            break
    for lvl in depth.get('sell') or ():
        px = float(lvl.get('price') or 0.0)
        if px > 0.0:
            ask = px
            break
    if bid <= 0.0:
        bid = ltp
    if ask <= 0.0:
        ask = ltp
    return bid, ask, ltp


def fetch_quotes_batched(kite, exchange, tradingsymbols, retries=4):
    """Single batched kite.quote() returning {tradingsymbol: (bid, ask, ltp)}."""
    if not tradingsymbols:
        return {}
    keys = [f"{exchange}:{s}" for s in tradingsymbols]
    for _ in range(retries):
        try:
            resp = kite.quote(keys)
            if resp:
                out = {}
                for s, k in zip(tradingsymbols, keys):
                    if k in resp:
                        out[s] = extract_bid_ask_ltp(resp[k])
                if out:
                    return out
        except Exception:
            time.sleep(0.25)
    return {}


def get_best_atm_strike(kite, raw_atm, options_map):
    symbols_to_fetch = []
    strike_symbol_map = {}

    for x1 in range(-4, 5):
        test_strike = int(raw_atm + (x1 * STRIKE_DIFFERENCE))
        try:
            ce_sym, _ = get_symbol_and_token(options_map, test_strike, 'CE')
            pe_sym, _ = get_symbol_and_token(options_map, test_strike, 'PE')
            symbols_to_fetch.extend([f"{EXCHANGE}:{ce_sym}", f"{EXCHANGE}:{pe_sym}"])
            strike_symbol_map[test_strike] = {'CE': f"{EXCHANGE}:{ce_sym}", 'PE': f"{EXCHANGE}:{pe_sym}"}
        except KeyError:
            continue

    if not symbols_to_fetch:
        return raw_atm

    all_quotes = {}
    for _ in range(5):
        try:
            all_quotes = kite.quote(symbols_to_fetch)
            if all_quotes:
                break
        except Exception:
            time.sleep(0.3)

    best_strike = raw_atm
    min_diff = 9999999.0

    for strike, syms in strike_symbol_map.items():
        ce_key = syms['CE']
        pe_key = syms['PE']
        if ce_key in all_quotes and pe_key in all_quotes:
            c_bid, _, c_ltp = extract_bid_ask_ltp(all_quotes[ce_key])
            p_bid, _, p_ltp = extract_bid_ask_ltp(all_quotes[pe_key])
            c_px = c_bid if c_bid > 0.0 else c_ltp
            p_px = p_bid if p_bid > 0.0 else p_ltp
            if c_px > 0.0 and p_px > 0.0:
                diff = abs(c_px - p_px)
                if diff < min_diff:
                    min_diff = diff
                    best_strike = strike

    return best_strike


def place_order(kite, sym, qty, side, live_mode, ref_ltp=0.0, logger=None, eng_tag='SYS', is_exit=False):
    """
    Defensive chasing LIMIT order routine matching original 10-- parameters
    (+/-5% above Rs. 50, +/-3.0 below Rs. 50, 0.05 tick rounding).
    Returns (success: bool, order_id: str|None, fill_price: float).
    """
    if live_mode == 0:
        return True, "PAPER_SIMULATED_ORDER", 0.0

    ltp_sym = f"{EXCHANGE}:{sym}"
    order_side = kite.TRANSACTION_TYPE_BUY if side == 'BUY' else kite.TRANSACTION_TYPE_SELL

    current_ltp = float(ref_ltp) if ref_ltp and ref_ltp > 0.0 else 0.0
    if current_ltp <= 0.0:
        for _ in range(5):
            try:
                resp = kite.ltp(ltp_sym)
                current_ltp = float(resp[ltp_sym]['last_price'])
                if current_ltp > 0.0:
                    break
            except Exception:
                time.sleep(0.3)

    if current_ltp <= 0.0:
        if logger:
            logger.event(eng_tag, 'ORD_ERR', f"Unable to fetch LTP for {sym}", style='loss')
        return False, None, 0.0

    def _calc_limit(ltp_px):
        if side == 'BUY':
            raw_lim = ltp_px * 1.05 if ltp_px > 50.0 else ltp_px + 3.0
        else:
            raw_lim = ltp_px * 0.95 if ltp_px > 50.0 else ltp_px - 3.0
        return round(round(max(raw_lim, 0.05) / 0.05) * 0.05, 2)

    limit_price = _calc_limit(current_ltp)

    order_id = None
    for _ in range(5):
        try:
            order_id = kite.place_order(
                tradingsymbol=sym,
                exchange=EXCHANGE,
                transaction_type=order_side,
                quantity=qty,
                order_type=kite.ORDER_TYPE_LIMIT,
                price=limit_price,
                variety=kite.VARIETY_REGULAR,
                product=kite.PRODUCT_MIS,
            )
            break
        except Exception as exc:
            if logger:
                logger.event(eng_tag, 'ORD_RETRY', f"{side} {sym} place_order error: {exc}", style='loss')
            time.sleep(0.5)

    if not order_id:
        return False, None, 0.0

    last_avg_px = current_ltp
    last_filled_qty = 0
    for attempt in range(10):
        time.sleep(0.3 if attempt == 0 else 0.8)
        try:
            history = kite.order_history(order_id)
            if not history:
                continue
            latest = history[-1]
            status = latest.get('status', '')
            avg_px = float(latest.get('average_price') or 0.0)
            filled_qty = int(latest.get('filled_quantity') or 0)
            if avg_px > 0.0:
                last_avg_px = avg_px
            if filled_qty > 0:
                last_filled_qty = filled_qty

            if status == 'COMPLETE':
                return True, str(order_id), last_avg_px
            if status in ('REJECTED', 'CANCELLED'):
                msg = latest.get('status_message', '')
                if logger:
                    logger.event(eng_tag, 'ORD_FAIL', f"{side} {sym} {status} ({order_id}): {msg}", style='loss')
                return False, str(order_id), 0.0

            resp = kite.ltp(ltp_sym)
            new_ltp = float(resp[ltp_sym]['last_price'])
            if new_ltp > 0.0:
                new_limit = _calc_limit(new_ltp)
                kite.modify_order(
                    variety=kite.VARIETY_REGULAR,
                    order_id=order_id,
                    order_type=kite.ORDER_TYPE_LIMIT,
                    price=new_limit,
                )
        except Exception:
            pass

    if not is_exit and last_filled_qty == 0:
        try:
            kite.cancel_order(variety=kite.VARIETY_REGULAR, order_id=order_id)
        except Exception:
            pass
        if logger:
            logger.event(eng_tag, 'ORD_FAIL', f"{side} {sym} ({order_id}) unfilled after 10 chases -> Cancelled", style='loss')
        return False, str(order_id), 0.0

    if logger:
        logger.event(
            eng_tag, 'ORD_WARN',
            f"{side} {sym} ({order_id}) not COMPLETE after 10 chases (filled={last_filled_qty}/{qty}); px={last_avg_px:.2f}",
            style='loss',
        )
    return True, str(order_id), last_avg_px


# ─────────────────────────────────────────────────────────────────────────────
# 8. HISTORICAL DATA INGESTION & DETERMINISTIC CANDLE FILTERING
# ─────────────────────────────────────────────────────────────────────────────
def fetch_verified_5m_candles(kite, instrument_token, expected_start_time, retries=5):
    """
    Fetches 5m candles over the trailing 10 days (IST) and immediately strips out
    any currently forming / incomplete bars (timestamp > expected_start_time).
    """
    ed = datetime.now(IST).replace(tzinfo=None)
    sd = ed - timedelta(days=10)
    filtered = []

    for _ in range(retries):
        try:
            raw_data = kite.historical_data(instrument_token, sd, ed, '5minute')
            if not raw_data:
                time.sleep(0.5)
                continue

            filtered = []
            for c in raw_data:
                c_dt = normalize_ist_dt(c['date'])
                if expected_start_time is None or c_dt <= expected_start_time:
                    c_copy = dict(c)
                    c_copy['date'] = c_dt
                    filtered.append(c_copy)

            if not filtered:
                time.sleep(0.5)
                continue

            latest_dt = filtered[-1]['date']
            if expected_start_time is None:
                return filtered

            if (
                latest_dt.year == expected_start_time.year
                and latest_dt.month == expected_start_time.month
                and latest_dt.day == expected_start_time.day
                and latest_dt.hour == expected_start_time.hour
                and latest_dt.minute == expected_start_time.minute
            ):
                return filtered

            time.sleep(0.3)
        except Exception:
            time.sleep(0.3)

    return filtered


# ─────────────────────────────────────────────────────────────────────────────
# 9. CSV PERSISTENCE HELPERS (PER-CADENCE TRADEBOOK & DAILY PNL)
# ─────────────────────────────────────────────────────────────────────────────
TRADEBOOK_HEADER = [
    'Timestamp', 'Cadence', 'Exec_Mode', 'Strike', 'Type',
    'Entry_Price', 'Exit_Price', 'PnL', 'Cumulative_PnL', 'Status',
]
DAILY_PNL_HEADER = [
    'Date', 'Cadence', 'Exec_Mode', 'Symbol', 'Trades_Taken', 'Final_PnL',
]


def write_tradebook_entry(filepath, cadence, exec_mode, strike, side, entry_px, exit_px, pnl, cum_pnl, status):
    file_exists = os.path.exists(filepath)
    with open(filepath, mode='a', newline='', encoding='utf-8') as f:
        writer = csv.writer(f)
        if not file_exists:
            writer.writerow(TRADEBOOK_HEADER)
        writer.writerow([
            datetime.now(IST).strftime('%Y-%m-%d %H:%M:%S'),
            cadence, exec_mode, strike, side, entry_px, exit_px,
            round(pnl, 2), round(cum_pnl, 2), status,
        ])


def write_daily_pnl_row(filepath, today_date, cadence, exec_mode, symbol, trades_pnl_list, final_pnl):
    summary_exists = os.path.exists(filepath)
    with open(filepath, mode='a', newline='', encoding='utf-8') as f:
        writer = csv.writer(f)
        if not summary_exists:
            writer.writerow(DAILY_PNL_HEADER)
        writer.writerow([
            today_date, cadence, exec_mode, symbol,
            str([round(x, 2) for x in trades_pnl_list]), round(final_pnl, 2),
        ])


# ─────────────────────────────────────────────────────────────────────────────
# 10. ISOLATED INTRADAY STRATEGY ENGINE (INSTANTIATED FOR 1S AND/OR 60S)
# ─────────────────────────────────────────────────────────────────────────────
class ReverseSupertrendEngine:
    """
    Self-contained Reverse Supertrend state machine for one monitoring cadence
    ('1s' or '60s'). Uses __slots__ for minimal RAM footprint in the 1s loop.
    """
    __slots__ = (
        'cadence', 'live_mode', 'exec_mode', 'tag', 'today_date', 'kite',
        'options_map', 'token_mgr', 'logger', 'tradebook_path', 'daily_pnl_path',
        'lots_num', 'lot_size', 'qty', 'global_day_stop', 'hedgeless_mode', 'itm_gap',
        'atr_stop_multiplier', 'atr_tp_multiplier', 'max_positions',
        'cutoff_sec', 'exit_sec', 'exit_time_str',
        'state', 'active_trade', 'trades_taken', 'trades_pnl_list',
        'cumulative_realized_pnl', 'summary_written',
    )

    def __init__(self, cadence, live_mode, today_date, day_cfg, kite, options_map, token_mgr, logger, results_dir, lot_size=None):
        self.cadence = cadence  # '1s' or '60s'
        self.live_mode = int(live_mode)
        self.exec_mode = 'LIVE' if self.live_mode == 1 else 'PAPER'
        if cadence == '1s':
            self.tag = '1S|LIVE' if self.live_mode == 1 else '1S|PPR '
        else:
            self.tag = '60S|LIV' if self.live_mode == 1 else '60S|PPR'

        self.today_date = today_date
        self.kite = kite
        self.options_map = options_map
        self.token_mgr = token_mgr
        self.logger = logger

        self.tradebook_path = os.path.join(results_dir, f"Intraday_options_tradebook_{cadence}.csv")
        self.daily_pnl_path = os.path.join(results_dir, f"Final_daily_pnl_{cadence}.csv")

        self.lots_num = int(day_cfg['lots_num'])
        self.lot_size = int(lot_size) if (lot_size and int(lot_size) > 0) else LOT_SIZE
        self.qty = self.lots_num * self.lot_size
        self.global_day_stop = -abs(float(day_cfg['global_stop_per_lot']) * self.lots_num)
        self.hedgeless_mode = int(day_cfg['hedgeless_mode'])
        self.itm_gap = int(day_cfg['itm_gap'])
        self.atr_stop_multiplier = float(day_cfg['atr_stop_multiplier'])
        self.atr_tp_multiplier = float(day_cfg['atr_tp_multiplier'])
        self.max_positions = int(day_cfg['max_positions_per_day'])
        self.cutoff_sec = hhmm_to_sec(day_cfg['position_cutoff_time'])
        self.exit_time_str = str(day_cfg['exit_time'])
        self.exit_sec = hhmm_to_sec(self.exit_time_str)

        # Mutable per-day state (persisted in intraday_state.json)
        self.state = 'ACTIVE'
        self.active_trade = None
        self.trades_taken = 0
        self.trades_pnl_list = []
        self.cumulative_realized_pnl = 0.0
        self.summary_written = False

    # ---- Serialization for Atomic Mid-Day Restart Recovery ----
    @staticmethod
    def _dt_to_str(dt_obj):
        return dt_obj.strftime('%Y-%m-%d %H:%M:%S') if dt_obj is not None else None

    @staticmethod
    def _str_to_dt(s):
        return datetime.strptime(s, '%Y-%m-%d %H:%M:%S') if s else None

    def to_dict(self):
        trade_copy = None
        if self.active_trade is not None:
            trade_copy = dict(self.active_trade)
            trade_copy['entry_time'] = self._dt_to_str(self.active_trade['entry_time'])
        return {
            'cadence': self.cadence,
            'live_mode': self.live_mode,
            'state': self.state,
            'active_trade': trade_copy,
            'trades_taken': self.trades_taken,
            'trades_pnl_list': list(self.trades_pnl_list),
            'cumulative_realized_pnl': self.cumulative_realized_pnl,
            'summary_written': self.summary_written,
        }

    def load_from_dict(self, d):
        self.state = d.get('state', 'ACTIVE')
        raw_trade = d.get('active_trade')
        if raw_trade is not None:
            raw_trade = dict(raw_trade)
            raw_trade['entry_time'] = self._str_to_dt(raw_trade.get('entry_time'))
        self.active_trade = raw_trade
        self.trades_taken = int(d.get('trades_taken', 0))
        self.trades_pnl_list = list(d.get('trades_pnl_list', []))
        self.cumulative_realized_pnl = float(d.get('cumulative_realized_pnl', 0.0))
        self.summary_written = bool(d.get('summary_written', False))

    # ---- Entry & Exit Execution ----
    def _enter_trade(self, direction, underlying_price, atr_ema, now_naive):
        trade_num = self.trades_taken + 1
        raw_atm = int(round(underlying_price / STRIKE_DIFFERENCE) * STRIKE_DIFFERENCE)
        atm_strike = get_best_atm_strike(self.kite, raw_atm, self.options_map)

        gap = self.itm_gap if trade_num == 1 else 2

        if direction == 1:
            side = 'PE'
            main_strike = atm_strike + (gap * STRIKE_DIFFERENCE)
            hedge_strike = main_strike - (STRIKE_HEDGE_GAP * STRIKE_DIFFERENCE)
            spot_stop = underlying_price - (self.atr_stop_multiplier * atr_ema)
            spot_tp = underlying_price + (self.atr_tp_multiplier * atr_ema)
        else:
            side = 'CE'
            main_strike = atm_strike - (gap * STRIKE_DIFFERENCE)
            hedge_strike = main_strike + (STRIKE_HEDGE_GAP * STRIKE_DIFFERENCE)
            spot_stop = underlying_price + (self.atr_stop_multiplier * atr_ema)
            spot_tp = underlying_price - (self.atr_tp_multiplier * atr_ema)

        main_sym, main_token = get_symbol_and_token(self.options_map, main_strike, side)
        hedge_sym, hedge_token = (None, None)
        if self.hedgeless_mode == 0:
            hedge_sym, hedge_token = get_symbol_and_token(self.options_map, hedge_strike, side)

        main_entry_px = 0.0
        hedge_entry_px = 0.0
        if self.live_mode == 0:
            # Paper Mode: simulate SELL main at Best Bid, BUY hedge at Best Ask (matches backtest)
            syms = [main_sym] + ([hedge_sym] if (self.hedgeless_mode == 0 and hedge_sym) else [])
            quotes = fetch_quotes_batched(self.kite, EXCHANGE, syms)
            q_main = quotes.get(main_sym)
            if q_main:
                main_entry_px = q_main[0] if q_main[0] > 0.0 else q_main[2]
            if self.hedgeless_mode == 0 and hedge_sym:
                q_hedge = quotes.get(hedge_sym)
                if q_hedge:
                    hedge_entry_px = q_hedge[1] if q_hedge[1] > 0.0 else q_hedge[2]

        if main_entry_px <= 0.0 or (self.hedgeless_mode == 0 and hedge_sym and hedge_entry_px <= 0.0):
            # Fallback (and standard path for Live Mode reference LTP)
            ltp_keys = [f"{EXCHANGE}:{main_sym}"]
            if self.hedgeless_mode == 0 and hedge_sym:
                ltp_keys.append(f"{EXCHANGE}:{hedge_sym}")

            for _ in range(5):
                try:
                    q = self.kite.ltp(ltp_keys)
                    if q:
                        if main_entry_px <= 0.0:
                            main_entry_px = float((q.get(f"{EXCHANGE}:{main_sym}") or {}).get('last_price') or 0.0)
                        if self.hedgeless_mode == 0 and hedge_sym and hedge_entry_px <= 0.0:
                            hedge_entry_px = float((q.get(f"{EXCHANGE}:{hedge_sym}") or {}).get('last_price') or 0.0)
                        if main_entry_px > 0.0 and (self.hedgeless_mode == 1 or hedge_entry_px > 0.0):
                            break
                except Exception:
                    time.sleep(0.3)

        # Live order sequencing: BUY hedge wing first (margin benefit), then SELL main leg
        hedge_bought = False
        if self.hedgeless_mode == 0:
            h_ok, _, h_fill = place_order(
                self.kite, hedge_sym, self.qty, 'BUY', self.live_mode,
                ref_ltp=hedge_entry_px, logger=self.logger, eng_tag=self.tag, is_exit=False,
            )
            if h_ok:
                hedge_bought = True
                if self.live_mode == 1 and h_fill > 0.0:
                    hedge_entry_px = h_fill
            elif self.live_mode == 1:
                self.logger.event(self.tag, 'WARN', f"Trade {trade_num} LIVE HEDGE BUY FAILED ({hedge_sym}) -> Skipping entry", style='loss')
                return False

        ok, ord_id, fill_px = place_order(
            self.kite, main_sym, self.qty, 'SELL', self.live_mode,
            ref_ltp=main_entry_px, logger=self.logger, eng_tag=self.tag, is_exit=False,
        )
        if not ok and self.live_mode == 1:
            if hedge_bought and hedge_sym is not None:
                self.logger.event(self.tag, 'WARN', f"Unwinding orphan hedge {hedge_sym} after SELL failure", style='loss')
                place_order(
                    self.kite, hedge_sym, self.qty, 'SELL', self.live_mode,
                    ref_ltp=hedge_entry_px, logger=self.logger, eng_tag=self.tag, is_exit=True,
                )
            self.logger.event(self.tag, 'WARN', f"Trade {trade_num} LIVE SELL FAILED ({main_sym}) -> Skipping entry", style='loss')
            return False

        if self.live_mode == 1 and fill_px > 0.0:
            main_entry_px = fill_px

        self.trades_taken = trade_num
        self.token_mgr.acquire([main_token, hedge_token])

        self.active_trade = {
            'trades_taken': trade_num,
            'side': side,
            'direction': direction,
            'opt_sym': main_sym,
            'opt_token': main_token,
            'opt_strike': main_strike,
            'opt_entry_px': round(main_entry_px, 2),
            'hedge_sym': hedge_sym,
            'hedge_token': hedge_token,
            'hedge_strike': hedge_strike,
            'hedge_entry_px': round(hedge_entry_px, 2),
            'qty': self.qty,
            'spot_stop': spot_stop,
            'spot_tp': spot_tp,
            'entry_time': now_naive,
        }

        dir_lbl = 'BULLISH (SELL PE)' if direction == 1 else 'BEARISH (SELL CE)'
        px_tag = " [Bid]" if self.live_mode == 0 else ""
        hedge_px_tag = " [Ask]" if self.live_mode == 0 else ""
        hedge_str = f" | Hedge: {hedge_sym} ({side} {hedge_strike}) @ {hedge_entry_px:.2f}{hedge_px_tag}" if self.hedgeless_mode == 0 else ""
        ord_str = f" | Ord: {ord_id}" if self.live_mode == 1 else ""
        self.logger.banner(
            self.tag, f"T{trade_num}_ENTRY",
            f"{dir_lbl} | Sold: {main_sym} ({side} {main_strike}) @ {main_entry_px:.2f}{px_tag} | Qty: {self.qty}{ord_str}"
            f"{hedge_str} | Spot: {underlying_price:,.2f} (ATR EMA: {atr_ema:.2f}) | "
            f"Stop: {spot_stop:,.2f} | TP: {spot_tp:,.2f}",
            style='profit',
        )

        write_tradebook_entry(
            self.tradebook_path, self.cadence, self.exec_mode, main_strike, side,
            round(main_entry_px, 2), 0.0, 0.0, self.cumulative_realized_pnl,
            f"Open - Trade_{trade_num}",
        )
        trim_memory()
        return True

    def _close_trade(self, reason):
        trade = self.active_trade
        qty = trade['qty']

        if self.live_mode == 0:
            # Paper Mode: simulate BUY main exit at Best Ask, SELL hedge exit at Best Bid (matches backtest)
            syms = [trade['opt_sym']] + ([trade['hedge_sym']] if (self.hedgeless_mode == 0 and trade['hedge_sym']) else [])
            quotes = fetch_quotes_batched(self.kite, EXCHANGE, syms)
            q_main = quotes.get(trade['opt_sym'])
            q_hedge = quotes.get(trade['hedge_sym']) if (self.hedgeless_mode == 0 and trade['hedge_sym']) else None

            if not q_main or (self.hedgeless_mode == 0 and trade['hedge_sym'] and not q_hedge):
                stale_map = {trade['opt_token']: f"{EXCHANGE}:{trade['opt_sym']}"}
                if self.hedgeless_mode == 0 and trade['hedge_token'] and trade['hedge_sym']:
                    stale_map[trade['hedge_token']] = f"{EXCHANGE}:{trade['hedge_sym']}"
                self.token_mgr.tick_client.refresh_if_stale(
                    self.kite, stale_map, max_age=5.0, cooldown=0.0,
                    warn_cb=lambda m: self.logger.sys('WARN', m, style='loss'),
                )

            if q_main:
                exit_opt_px = q_main[1] if q_main[1] > 0.0 else (q_main[2] if q_main[2] > 0.0 else get_live_price(trade['opt_token'], trade['opt_entry_px']))
            else:
                exit_opt_px = get_live_price(trade['opt_token'], trade['opt_entry_px'])

            if self.hedgeless_mode == 0 and trade['hedge_sym'] is not None:
                if q_hedge:
                    exit_hedge_px = q_hedge[0] if q_hedge[0] > 0.0 else (q_hedge[2] if q_hedge[2] > 0.0 else get_live_price(trade['hedge_token'], trade['hedge_entry_px']))
                else:
                    exit_hedge_px = get_live_price(trade['hedge_token'], trade['hedge_entry_px'])
            else:
                exit_hedge_px = 0.0
            ord_id = "PAPER_SIMULATED_ORDER"
        else:
            stale_map = {trade['opt_token']: f"{EXCHANGE}:{trade['opt_sym']}"}
            if self.hedgeless_mode == 0 and trade['hedge_token'] and trade['hedge_sym']:
                stale_map[trade['hedge_token']] = f"{EXCHANGE}:{trade['hedge_sym']}"
            self.token_mgr.tick_client.refresh_if_stale(
                self.kite, stale_map, max_age=5.0, cooldown=0.0,
                warn_cb=lambda m: self.logger.sys('WARN', m, style='loss'),
            )

            exit_opt_px = get_live_price(trade['opt_token'], trade['opt_entry_px'])
            exit_hedge_px = get_live_price(trade['hedge_token'], trade['hedge_entry_px']) if self.hedgeless_mode == 0 else 0.0

            ok, ord_id, fill_px = place_order(
                self.kite, trade['opt_sym'], qty, 'BUY', self.live_mode,
                ref_ltp=exit_opt_px, logger=self.logger, eng_tag=self.tag, is_exit=True,
            )
            if ok and fill_px > 0.0:
                exit_opt_px = fill_px

            if self.hedgeless_mode == 0 and trade['hedge_sym'] is not None:
                h_ok, _, h_fill = place_order(
                    self.kite, trade['hedge_sym'], qty, 'SELL', self.live_mode,
                    ref_ltp=exit_hedge_px, logger=self.logger, eng_tag=self.tag, is_exit=True,
                )
                if h_ok and h_fill > 0.0:
                    exit_hedge_px = h_fill

        opt_gross = qty * (trade['opt_entry_px'] - exit_opt_px)
        opt_comm = commission(qty, exit_opt_px, trade['opt_entry_px'])

        hedge_gross = (qty * (exit_hedge_px - trade['hedge_entry_px'])) if self.hedgeless_mode == 0 else 0.0
        hedge_comm = commission(qty, trade['hedge_entry_px'], exit_hedge_px) if self.hedgeless_mode == 0 else 0.0

        net_pnl = (opt_gross - opt_comm) + (hedge_gross - hedge_comm)
        self.cumulative_realized_pnl += net_pnl
        self.trades_pnl_list.append(round(net_pnl, 2))

        ord_str = f" (Ord: {ord_id})" if self.live_mode == 1 else " [Ask]"
        hedge_px_tag = " [Bid]" if self.live_mode == 0 else ""
        hedge_str = f" | Hedge: {trade['hedge_sym']}@{exit_hedge_px:.2f}{hedge_px_tag}" if self.hedgeless_mode == 0 else ""
        style = 'profit' if net_pnl >= 0.0 else 'loss'
        self.logger.banner(
            self.tag, f"T{trade['trades_taken']}_EXIT",
            f"{reason.upper()} | {trade['opt_sym']} @ {exit_opt_px:.2f} (Ent: {trade['opt_entry_px']:.2f}){ord_str}"
            f"{hedge_str} | Gross: {(opt_gross + hedge_gross):+,.2f} | Chg: {(opt_comm + hedge_comm):,.2f} | "
            f"Net: {net_pnl:+,.2f} | Cum: {self.cumulative_realized_pnl:+,.2f}",
            style=style,
        )

        write_tradebook_entry(
            self.tradebook_path, self.cadence, self.exec_mode, trade['opt_strike'],
            trade['side'], trade['opt_entry_px'], round(exit_opt_px, 2),
            net_pnl, self.cumulative_realized_pnl, f"Close - {reason}",
        )

        self.token_mgr.release([trade['opt_token'], trade['hedge_token']])
        self.active_trade = None
        trim_memory()
        return net_pnl

    def _finish_day(self):
        self.state = 'DONE_FOR_DAY'
        if not self.summary_written:
            self.summary_written = True
            self.logger.event(
                self.tag, 'DAY_SUM',
                f"{SYMBOL} | Trades: {self.trades_taken}/{self.max_positions} | "
                f"PnL List: {self.trades_pnl_list} | Final Net: Rs. {self.cumulative_realized_pnl:+,.2f} | "
                f"CSV: {os.path.basename(self.daily_pnl_path)}",
                style='header',
            )
            write_daily_pnl_row(
                self.daily_pnl_path, self.today_date, self.cadence, self.exec_mode,
                SYMBOL, self.trades_pnl_list, self.cumulative_realized_pnl,
            )

    # ---- Event 0: Entry on Open (After Morning Consistency Gate Passes) ----
    def on_open_entry(self, first_dir, latest_bar, now_naive):
        if self.state == 'DONE_FOR_DAY':
            return False
        self.logger.signal(self.tag, 'OPEN_ENT', "ENTRY ON OPEN: Taking initial position in morning trend direction")
        return self._enter_trade(first_dir, latest_bar['close'], latest_bar['atr_ema'], now_naive)

    # ---- Event 1: Completed 5-Minute Supertrend Reversal ----
    def on_5m_reversal(self, curr_dir, prev_dir, latest_bar, now_sec, now_naive):
        if self.state == 'DONE_FOR_DAY':
            return False

        changed = False
        if self.active_trade is not None:
            self._close_trade("ST Reversal Exit")
            changed = True

        if self.trades_taken >= self.max_positions:
            self.logger.signal(self.tag, 'GATE', f"Max positions per day ({self.max_positions}) reached. Skipping entry.")
            return changed
        if now_sec >= self.cutoff_sec:
            self.logger.signal(self.tag, 'GATE', f"Current time {now_naive.strftime('%H:%M:%S')} past cutoff. Skipping entry.")
            return changed
        if self.cumulative_realized_pnl <= self.global_day_stop:
            self.logger.signal(self.tag, 'GATE', f"Global Day Stop breached ({self.cumulative_realized_pnl:.2f}). Skipping entry.")
            return changed

        if self._enter_trade(curr_dir, latest_bar['close'], latest_bar['atr_ema'], now_naive):
            changed = True
        return changed

    # ---- Event 2: Engine Monitoring Tick (1s for '1s', :00s for '60s') ----
    def on_monitor_tick(self, now_naive, now_sec, spot_px):
        if self.state == 'DONE_FOR_DAY':
            return False

        # Check 1: Hard EOD Square-Off
        if now_sec >= self.exit_sec:
            if self.active_trade is not None:
                self._close_trade(f"EOD Exit ({self.exit_time_str})")
            self._finish_day()
            return True

        if self.active_trade is None:
            return False

        trade = self.active_trade
        stale_map = {trade['opt_token']: f"{EXCHANGE}:{trade['opt_sym']}"}
        if self.hedgeless_mode == 0 and trade['hedge_token'] and trade['hedge_sym']:
            stale_map[trade['hedge_token']] = f"{EXCHANGE}:{trade['hedge_sym']}"
        self.token_mgr.tick_client.refresh_if_stale(
            self.kite, stale_map, max_age=20.0, cooldown=10.0,
            warn_cb=lambda m: self.logger.sys('WARN', m, style='loss'),
        )

        cur_opt_px = get_live_price(trade['opt_token'], trade['opt_entry_px'])
        cur_hedge_px = get_live_price(trade['hedge_token'], trade['hedge_entry_px']) if self.hedgeless_mode == 0 else 0.0

        opt_pnl = self.qty * (trade['opt_entry_px'] - cur_opt_px) - commission(self.qty, cur_opt_px, trade['opt_entry_px'])
        hedge_pnl = (
            self.qty * (cur_hedge_px - trade['hedge_entry_px']) - commission(self.qty, trade['hedge_entry_px'], cur_hedge_px)
        ) if self.hedgeless_mode == 0 else 0.0
        total_day_pnl = self.cumulative_realized_pnl + opt_pnl + hedge_pnl

        # Check 2: Global Day Circuit Breaker (exits ONLY this engine for the day)
        if total_day_pnl <= self.global_day_stop:
            self.logger.signal(
                self.tag, 'GLB_STOP',
                f"Total PnL ({total_day_pnl:+,.2f}) <= Limit ({self.global_day_stop:,.2f}) -> Locking {self.cadence.upper()} for day",
            )
            self._close_trade("Global Day Stop Hit")
            self._finish_day()
            return True

        # Check 3 & 4: Spot ATR Stop Loss & Spot ATR Target (requires valid spot_px > 0)
        if spot_px > 0.0:
            spot_stop_hit = (
                (trade['side'] == 'CE' and spot_px >= trade['spot_stop'])
                or (trade['side'] == 'PE' and spot_px <= trade['spot_stop'])
            )
            if spot_stop_hit:
                self.logger.signal(
                    self.tag, 'SPOT_SL',
                    f"Spot {spot_px:,.2f} crossed stop {trade['spot_stop']:,.2f}",
                )
                self._close_trade("Spot ATR Stop Hit")
                return True

            spot_tp_hit = (
                (trade['side'] == 'CE' and spot_px <= trade['spot_tp'])
                or (trade['side'] == 'PE' and spot_px >= trade['spot_tp'])
            )
            if spot_tp_hit:
                self.logger.signal(
                    self.tag, 'SPOT_TP',
                    f"Spot {spot_px:,.2f} hit target {trade['spot_tp']:,.2f}",
                )
                self._close_trade("Spot ATR Target Hit")
                return True

        return False

    # ---- Event 3: Throttled 1-Minute Heartbeat Log (:00s) ----
    def log_minute_heartbeat(self, spot_px, prev_dir, now_ist):
        if self.state == 'DONE_FOR_DAY':
            return
        if self.active_trade is not None:
            trade = self.active_trade
            cur_opt_px = get_live_price(trade['opt_token'], trade['opt_entry_px'])
            cur_hedge_px = get_live_price(trade['hedge_token'], trade['hedge_entry_px']) if self.hedgeless_mode == 0 else 0.0
            opt_pnl = self.qty * (trade['opt_entry_px'] - cur_opt_px) - commission(self.qty, cur_opt_px, trade['opt_entry_px'])
            hedge_pnl = (
                self.qty * (cur_hedge_px - trade['hedge_entry_px']) - commission(self.qty, trade['hedge_entry_px'], cur_hedge_px)
            ) if self.hedgeless_mode == 0 else 0.0
            unrealized_pnl = opt_pnl + hedge_pnl
            total_day_pnl = self.cumulative_realized_pnl + unrealized_pnl
            self.logger.heartbeat(
                self.tag, 'MONITOR',
                f"Spot: {spot_px:,.2f} | Stop: {trade['spot_stop']:,.2f} | Target: {trade['spot_tp']:,.2f} | "
                f"{trade['side']} LTP: {cur_opt_px:.2f} (Ent: {trade['opt_entry_px']:.2f}) | "
                f"Pos PnL: {unrealized_pnl:+,.2f} | Day Net: {total_day_pnl:+,.2f}",
                ts=now_ist,
            )
        elif now_ist.minute % 5 == 0:
            self.logger.heartbeat(
                self.tag, 'STANDBY',
                f"Spot: {spot_px:,.2f} | ST Dir: {prev_dir:+d} | Day Realized: Rs. {self.cumulative_realized_pnl:+,.2f}",
                ts=now_ist,
            )


# ─────────────────────────────────────────────────────────────────────────────
# 11. ATOMIC INTRADAY JSON STATE & BROKER RECONCILIATION
# ─────────────────────────────────────────────────────────────────────────────
def save_intraday_state(json_mod, state_path, session_meta, engines):
    payload = {
        'date': session_meta['date'],
        'symbol': session_meta['symbol'],
        'current_expiry': session_meta['current_expiry'],
        'lot_size': session_meta.get('lot_size'),
        'consistency_checked': session_meta['consistency_checked'],
        'consistency_passed': session_meta['consistency_passed'],
        'prev_dir': session_meta['prev_dir'],
        'last_processed_5m_bar': ReverseSupertrendEngine._dt_to_str(session_meta['last_processed_5m_bar']),
        'engines': {eng.cadence: eng.to_dict() for eng in engines},
    }
    tmp_path = state_path + '.tmp'
    with open(tmp_path, mode='w', encoding='utf-8') as f:
        json_mod.dump(payload, f, indent=2)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp_path, state_path)


def reconcile_live_engine_with_broker(kite, eng, logger):
    """
    On mid-day Docker restart, verifies any restored LIVE open position against
    kite.positions(). If broker net quantity is already 0, releases tokens,
    clears active_trade, and locks engine to DONE_FOR_DAY.
    """
    if eng.live_mode != 1 or eng.state != 'ACTIVE' or eng.active_trade is None:
        return False

    opt_sym = eng.active_trade['opt_sym']
    positions_data = None
    for _ in range(4):
        try:
            positions_data = kite.positions()
            if positions_data is not None:
                break
        except Exception:
            time.sleep(0.4)

    if positions_data is None:
        logger.event(eng.tag, 'WARN', f"Broker reconciliation failed (API unreachable); keeping active trade for {opt_sym}", style='loss')
        return False

    net_qty = 0
    found = False
    for bucket_name in ('net', 'day'):
        for row in positions_data.get(bucket_name, []):
            if row.get('tradingsymbol') == opt_sym and row.get('product', 'MIS') == 'MIS':
                net_qty = int(row.get('quantity', 0))
                found = True
                break
        if found:
            break

    if net_qty == 0:
        if eng.hedgeless_mode == 0 and eng.active_trade.get('hedge_sym'):
            h_sym = eng.active_trade['hedge_sym']
            for bucket_name in ('net', 'day'):
                for row in positions_data.get(bucket_name, []):
                    if row.get('tradingsymbol') == h_sym and row.get('product', 'MIS') == 'MIS':
                        h_qty = int(row.get('quantity', 0))
                        if h_qty != 0:
                            logger.event(eng.tag, 'WARN', f"Broker still holds hedge {h_sym} net qty {h_qty:+d} while main {opt_sym} is FLAT", style='loss')
                        break
        logger.event(
            eng.tag, 'RECON_FL',
            f"Broker position is FLAT (0 qty) for {opt_sym} -> Releasing tokens & locking DONE_FOR_DAY",
            style='loss',
        )
        eng.token_mgr.release([eng.active_trade['opt_token'], eng.active_trade['hedge_token']])
        eng.active_trade = None
        eng._finish_day()
        return True

    logger.event(
        eng.tag, 'RECON_OK',
        f"Broker confirmed {opt_sym} net qty {net_qty:+d} | Resuming T{eng.active_trade['trades_taken']} "
        f"(Stop: {eng.active_trade['spot_stop']:,.2f}, TP: {eng.active_trade['spot_tp']:,.2f})",
        style='profit',
    )
    return False


# ─────────────────────────────────────────────────────────────────────────────
# 12. LIVE TRADING WORKER PROCESS
# ─────────────────────────────────────────────────────────────────────────────
def run_trading_worker():
    # Lazy-load heavy networking and JSON clients inside --worker only
    import json
    from kiteconnect import KiteConnect
    from redis_tick_client import RedisTickClient

    now_ist = datetime.now(IST)
    today_date = now_ist.date()
    today_str = today_date.strftime('%Y-%m-%d')

    if today_date.weekday() in (5, 6):
        print("[SUPERVISOR] Today is a weekend. Terminating worker.", flush=True)
        return

    results_dir = os.path.join(GD_PATH, RESULTS_FOLDER)
    os.makedirs(results_dir, exist_ok=True)
    log_path = os.path.join(results_dir, f"reverse_st_live_{today_str}.log") if LOG_TO_FILE else None
    state_path = os.path.join(results_dir, "intraday_state.json")
    logger = DozzleLogger(use_ansi=USE_ANSI_COLORS, log_file_path=log_path)

    try:
        day_cfg = resolve_day_config(today_date)
        mon_mode, cadence_pairs = resolve_active_cadences(day_cfg)

        with open(os.path.join(CONFIG_PATH, 'auth.txt'), 'r', encoding='utf-8') as f:
            auth_data = f.read().strip().split(',')
        api_key, access_token = auth_data[0].strip(), auth_data[1].strip()

        kite = KiteConnect(api_key=api_key)
        kite.set_access_token(access_token)

        # ---- Check for Same-Day Intraday State (Mid-Day Docker Restart Resume) ----
        saved_state = None
        if os.path.exists(state_path):
            try:
                with open(state_path, mode='r', encoding='utf-8') as sf:
                    cand = json.load(sf)
                if cand.get('date') == today_str:
                    saved_state = cand
            except Exception as exc:
                logger.sys('WARN', f"Ignoring unreadable intraday_state.json: {exc}", style='loss')

        if saved_state is not None and saved_state.get('consistency_checked') and not saved_state.get('consistency_passed'):
            logger.sys('DAY_SKIP', f"Resumed {today_str}: Morning Consistency Gate already FAILED today. Standing down.", style='header')
            return

        options_map, current_expiry, active_lot_size = load_instruments_compact(
            os.path.join(GD_PATH, 'instrument_tokens.csv'), IND, f"{EXCHANGE}-OPT",
            today_date=today_date, fallback_lot_size=LOT_SIZE, logger=logger,
        )

        if saved_state is not None and saved_state.get('lot_size') is not None:
            saved_lot = int(saved_state['lot_size'])
            if saved_lot != active_lot_size:
                logger.sys(
                    'WARN',
                    f"Saved intraday_state.json lot_size={saved_lot} differs from current CSV lot_size={active_lot_size}.",
                    style='loss',
                )

        tick_client = RedisTickClient(live_market_data, tick_lock)
        tick_client.start()
        token_mgr = TokenSubscriptionManager(tick_client)
        token_mgr.acquire([INSTRUMENT_TOKEN])

        # Instantiate active engines (LIVE-first order)
        engines = [
            ReverseSupertrendEngine(
                cadence=cad, live_mode=lm, today_date=today_date, day_cfg=day_cfg,
                kite=kite, options_map=options_map, token_mgr=token_mgr,
                logger=logger, results_dir=results_dir, lot_size=active_lot_size,
            )
            for cad, lm in cadence_pairs
        ]

        lots_num = int(day_cfg['lots_num'])
        qty = lots_num * active_lot_size
        supertrend_period = int(day_cfg['supertrend_period'])
        global_day_stop = -abs(float(day_cfg['global_stop_per_lot']) * lots_num)
        hedgeless_mode = int(day_cfg['hedgeless_mode'])
        itm_gap = int(day_cfg['itm_gap'])
        atr_stop_multiplier = float(day_cfg['atr_stop_multiplier'])
        atr_tp_multiplier = float(day_cfg['atr_tp_multiplier'])
        max_positions = int(day_cfg['max_positions_per_day'])
        entry_on_open = int(day_cfg.get('entry_on_open', 0))
        consistency_time_str = str(day_cfg.get('consistency_time', '09:30'))
        exit_sec = hhmm_to_sec(str(day_cfg['exit_time']))

        cons_hour, cons_minute = map(int, consistency_time_str.split(':'))
        expected_consistency_bar = datetime(today_date.year, today_date.month, today_date.day, cons_hour, cons_minute, 0)
        fetch_time_dt = expected_consistency_bar + timedelta(minutes=5, seconds=CANDLE_FETCH_BUFFER_SECONDS)

        mode_desc = ", ".join(f"{c.upper()}={'LIVE' if lm == 1 else 'PPR'}" for c, lm in cadence_pairs)
        logger.sep('=')
        logger.sys('INIT', f"LOW-RAM {SYMBOL} REVERSE SUPERTREND ENGINE ({today_date.strftime('%a')}) | Mode: {mon_mode} ({mode_desc})")
        logger.sys('CONFIG', f"Lots: {lots_num} ({qty} Qty | Lot Size: {active_lot_size}, Fallback: {LOT_SIZE}) | Global Day Stop: Rs. {global_day_stop:,.2f} | ST Period: {supertrend_period} | ITM Gap: {itm_gap}")
        logger.sys('CONFIG', f"ATR Stop/TP: {atr_stop_multiplier}x / {atr_tp_multiplier}x | Max Pos: {max_positions} | Hedges: {'OFF' if hedgeless_mode == 1 else 'ON'} | Expiry: {current_expiry}")
        logger.sys('CONFIG', f"Consistency: {consistency_time_str} (Ready {fetch_time_dt.strftime('%H:%M:%S')}) | EntryOnOpen: {'ON' if entry_on_open == 1 else 'OFF'} | Exit: {day_cfg['exit_time']}")
        logger.sep('=')

        session_meta = {
            'date': today_str,
            'symbol': SYMBOL,
            'current_expiry': current_expiry,
            'lot_size': active_lot_size,
            'consistency_checked': False,
            'consistency_passed': False,
            'prev_dir': 0,
            'last_processed_5m_bar': expected_consistency_bar,
        }

        resumed_after_gate = False
        if saved_state is not None:
            saved_engines = saved_state.get('engines', {})
            for eng in engines:
                if eng.cadence in saved_engines:
                    eng.load_from_dict(saved_engines[eng.cadence])
                    if eng.active_trade is not None:
                        token_mgr.acquire([eng.active_trade['opt_token'], eng.active_trade['hedge_token']])

            if all(e.state == 'DONE_FOR_DAY' for e in engines):
                logger.sys('DONE', f"Resumed {today_str}: All active engines already DONE_FOR_DAY. Exiting.", style='header')
                return

            if saved_state.get('consistency_checked'):
                resumed_after_gate = True
                session_meta['consistency_checked'] = True
                session_meta['consistency_passed'] = bool(saved_state.get('consistency_passed', False))
                session_meta['prev_dir'] = int(saved_state.get('prev_dir', 0))
                saved_bar = ReverseSupertrendEngine._str_to_dt(saved_state.get('last_processed_5m_bar'))
                if saved_bar is not None:
                    session_meta['last_processed_5m_bar'] = saved_bar

                now_naive = datetime.now(IST).replace(tzinfo=None, microsecond=0)
                latest_done_open = get_latest_completed_5m_open(now_naive)
                if latest_done_open >= expected_consistency_bar:
                    sync_candles = fetch_verified_5m_candles(kite, INSTRUMENT_TOKEN, latest_done_open, retries=5)
                    sync_candles = calculate_supertrend_data(sync_candles, supertrend_period)
                    if sync_candles:
                        session_meta['prev_dir'] = int(sync_candles[-1]['direction'])
                        session_meta['last_processed_5m_bar'] = sync_candles[-1]['date']

                logger.sys(
                    'RESUME',
                    f"Loaded intraday_state.json ({today_str}) | ST Dir: {session_meta['prev_dir']:+d} | "
                    f"LastBar: {session_meta['last_processed_5m_bar'].strftime('%H:%M:%S')}",
                    style='signal',
                )

                recon_dirty = False
                for eng in engines:
                    if eng.live_mode == 1 and eng.state == 'ACTIVE' and eng.active_trade is not None:
                        if reconcile_live_engine_with_broker(kite, eng, logger):
                            recon_dirty = True
                    elif eng.state == 'ACTIVE' and eng.active_trade is not None:
                        t = eng.active_trade
                        logger.event(
                            eng.tag, 'RESUMED',
                            f"T{t['trades_taken']} OPEN | {t['opt_sym']} @ {t['opt_entry_px']:.2f} | "
                            f"Stop: {t['spot_stop']:,.2f} | TP: {t['spot_tp']:,.2f}",
                            style='signal',
                        )
                    else:
                        logger.event(eng.tag, 'RESUMED', f"State: {eng.state} | DayNet: {eng.cumulative_realized_pnl:+,.2f}", style='signal')

                if recon_dirty:
                    save_intraday_state(json, state_path, session_meta, engines)

        # ─────────────────────────────────────────────────────────────────────
        # MORNING TREND CONSISTENCY GATE (09:15 - consistency_time)
        # ─────────────────────────────────────────────────────────────────────
        if not resumed_after_gate:
            now_naive = datetime.now(IST).replace(tzinfo=None)
            time_to_wait = (fetch_time_dt - now_naive).total_seconds()
            if time_to_wait > 0:
                logger.sys('STANDBY', f"Waiting {time_to_wait:.1f}s until {fetch_time_dt.strftime('%H:%M:%S')} IST for {consistency_time_str} candle close...", style='plain')
                time.sleep(time_to_wait)

            candles = fetch_verified_5m_candles(kite, INSTRUMENT_TOKEN, expected_consistency_bar, retries=5)
            candles = calculate_supertrend_data(candles, supertrend_period)
            if len(candles) > 300:
                candles = candles[-300:]

            today_candles = [c for c in candles if c['date'].date() == today_date]

            logger.sep('=', width=115, style='bar_5m')
            logger.raw(f"  TODAY'S INTRADAY 5-MINUTE CANDLES (09:15 - {consistency_time_str})", style='bar_5m')
            logger.sep('=', width=115, style='bar_5m')
            logger.raw(f"{'Timestamp (IST)':<20} | {'Open':<9} | {'High':<9} | {'Low':<9} | {'Close':<9} | {'Volume':<10} | {'Supertrend':<10} | {'ST Direction'}", style='bar_5m')
            logger.sep('-', width=115, style='bar_5m')
            for c in today_candles:
                dir_str = "BULLISH (+1)" if c['direction'] == 1 else "BEARISH (-1)"
                t_str = c['date'].strftime('%Y-%m-%d %H:%M:%S')
                logger.raw(
                    f"{t_str:<20} | {c['open']:<9.2f} | {c['high']:<9.2f} | {c['low']:<9.2f} | "
                    f"{c['close']:<9.2f} | {int(c['volume']):<10} | {c['supertrend']:<10.2f} | {dir_str}",
                    style='bar_5m',
                )
            logger.sep('=', width=115, style='bar_5m')

            t_0915 = datetime.strptime('09:15', '%H:%M').time()
            t_cons = datetime.strptime(consistency_time_str, '%H:%M').time()
            consistency_candles = [c for c in today_candles if t_0915 <= c['date'].time() <= t_cons]
            dirs = [c['direction'] for c in consistency_candles if c['direction'] != 0]

            if len(dirs) == 0:
                logger.sys('ERROR', "No valid candles found in consistency window (likely exchange holiday). Terminating.", style='loss')
                return

            first_dir = dirs[0]
            is_consistent = all(d == first_dir for d in dirs)
            session_meta['consistency_checked'] = True
            session_meta['consistency_passed'] = is_consistent

            if not is_consistent:
                logger.sys('GATE_FAIL', f"MORNING CONSISTENCY GATE FAILED (Direction flipped between 09:15 and {consistency_time_str}). Dormant today.", style='loss')
                save_intraday_state(json, state_path, session_meta, engines)
                return

            session_meta['prev_dir'] = int(first_dir)
            session_meta['last_processed_5m_bar'] = expected_consistency_bar
            logger.sys('GATE_PASS', f"Trend confirmed: {'BULLISH (+1)' if first_dir == 1 else 'BEARISH (-1)'}. Listening for reversals...", style='profit')

            # Optional immediate entry on consistency confirmation (guarded against late fresh start)
            now_after_gate = datetime.now(IST).replace(tzinfo=None, microsecond=0)
            late_cutoff_dt = fetch_time_dt + timedelta(minutes=10)
            if entry_on_open == 1:
                if now_after_gate <= late_cutoff_dt:
                    latest_bar = candles[-1]
                    for eng in engines:
                        eng.on_open_entry(first_dir, latest_bar, now_after_gate)
                else:
                    logger.sys(
                        'LATE_SKIP',
                        f"Fresh start at {now_after_gate.strftime('%H:%M:%S')} > {late_cutoff_dt.strftime('%H:%M:%S')}; "
                        f"skipping entry_on_open and syncing to latest bar",
                        style='loss',
                    )
                    latest_done_open = get_latest_completed_5m_open(now_after_gate)
                    if latest_done_open > expected_consistency_bar:
                        sync_candles = fetch_verified_5m_candles(kite, INSTRUMENT_TOKEN, latest_done_open, retries=5)
                        sync_candles = calculate_supertrend_data(sync_candles, supertrend_period)
                        if sync_candles:
                            session_meta['prev_dir'] = int(sync_candles[-1]['direction'])
                            session_meta['last_processed_5m_bar'] = sync_candles[-1]['date']

            save_intraday_state(json, state_path, session_meta, engines)
            trim_memory()

        # Freeze long-lived startup objects out of cyclic GC scans for jitter-free 1s loop
        trim_memory()
        if hasattr(gc, 'freeze'):
            gc.freeze()

        # ─────────────────────────────────────────────────────────────────────
        # WALL-CLOCK ALIGNED DUAL-CADENCE EXECUTION LOOP
        # ─────────────────────────────────────────────────────────────────────
        last_5m_retry_sec = -10
        last_sec_processed = -1
        last_min_processed = -1

        while True:
            if all(e.state == 'DONE_FOR_DAY' for e in engines):
                logger.sys('DONE', "All active engines reached DONE_FOR_DAY. Concluding worker.", style='header')
                break

            # Wall-clock aligned sleep to exact 1-second boundary (zero drift)
            time.sleep(max(0.05, 1.0 - (time.time() % 1.0)))

            now_ist = datetime.now(IST)
            now_naive = now_ist.replace(tzinfo=None, microsecond=0)
            now_sec = dt_to_sec(now_naive)

            if now_sec == last_sec_processed:
                continue
            last_sec_processed = now_sec

            state_dirty = False

            # ── 1. Every 5 Minutes at :05s: Fetch Completed Bar (Bounded Retry up to :45s) ──
            if (now_naive.minute % 5 == 0) and (CANDLE_FETCH_BUFFER_SECONDS <= now_naive.second <= 45):
                expected_bar = now_naive.replace(second=0) - timedelta(minutes=5)
                if (
                    expected_bar > session_meta['last_processed_5m_bar']
                    and now_sec <= (exit_sec + 30)
                    and (now_sec - last_5m_retry_sec >= 3)
                ):
                    last_5m_retry_sec = now_sec
                    candles = fetch_verified_5m_candles(kite, INSTRUMENT_TOKEN, expected_bar, retries=3)
                    candles = calculate_supertrend_data(candles, supertrend_period)
                    if len(candles) > 300:
                        candles = candles[-300:]

                    if candles:
                        latest_bar = candles[-1]
                        got_expected = latest_bar['date'] >= expected_bar
                        if got_expected:
                            session_meta['last_processed_5m_bar'] = expected_bar
                            state_dirty = True

                            curr_dir = int(latest_bar['direction'])
                            logger.bar_5m(latest_bar, fetch_dt=now_ist)

                            if curr_dir != session_meta['prev_dir']:
                                prev_d = session_meta['prev_dir']
                                logger.sys(
                                    'REVERSAL',
                                    f"Supertrend direction flipped from {prev_d:+d} to {curr_dir:+d}",
                                    style='signal',
                                )
                                session_meta['prev_dir'] = curr_dir
                                for eng in engines:
                                    if eng.on_5m_reversal(curr_dir, prev_d, latest_bar, now_sec, now_naive):
                                        state_dirty = True
                        elif now_naive.second >= 42:
                            session_meta['last_processed_5m_bar'] = expected_bar
                            logger.sys('WARN', f"5m bar {expected_bar.strftime('%H:%M')} still unavailable at :42s; skipping", style='loss')
                            state_dirty = True

                    if state_dirty:
                        save_intraday_state(json, state_path, session_meta, engines)
                        state_dirty = False
                    trim_memory()

            # ── 2. Cadence-Specific Monitoring Ticks (LIVE-first order preserved) ──
            tick_client.refresh_if_stale(
                kite, {INSTRUMENT_TOKEN: f"{INDEX_EXCHANGE}:{SCRIP}"},
                max_age=20.0, cooldown=10.0,
                warn_cb=lambda m: logger.sys('WARN', m, style='loss'),
            )
            spot_px = get_live_price(INSTRUMENT_TOKEN, 0.0)
            is_minute_boundary = (now_naive.second == 0) and (now_naive.minute != last_min_processed)
            if is_minute_boundary:
                last_min_processed = now_naive.minute

            for eng in engines:
                if eng.state == 'DONE_FOR_DAY':
                    continue
                if eng.cadence == '1s' or is_minute_boundary or now_sec >= exit_sec:
                    if eng.on_monitor_tick(now_naive, now_sec, spot_px):
                        state_dirty = True

            if state_dirty:
                save_intraday_state(json, state_path, session_meta, engines)

            # ── 3. Throttled 1-Minute Heartbeat Logs at :00s ──
            if is_minute_boundary:
                for eng in engines:
                    eng.log_minute_heartbeat(spot_px, session_meta['prev_dir'], now_ist)

            # ── 4. Hard EOD Guard ──
            if now_sec >= exit_sec:
                for eng in engines:
                    if eng.state != 'DONE_FOR_DAY':
                        eng._finish_day()
                save_intraday_state(json, state_path, session_meta, engines)
                break

        logger.sep('=')
    finally:
        if hasattr(gc, 'unfreeze'):
            gc.unfreeze()
        logger.close()
        trim_memory()


# ─────────────────────────────────────────────────────────────────────────────
# 13. SUPERVISOR PROCESS (09:00 WAKE-UP + MID-DAY DOCKER RESTART AUTO-LAUNCH)
# ─────────────────────────────────────────────────────────────────────────────
def _launch_worker_subprocess():
    return subprocess.Popen(
        [sys.executable, __file__, "--worker"],
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        bufsize=1,
    )


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "--worker":
        run_trading_worker()
    else:
        worker_process = None
        last_launched_date = None
        wake_sec = hhmm_to_sec(TOKEN_SWAP_TIME)

        print(
            f"[SUPERVISOR] Active | Wake-up: {TOKEN_SWAP_TIME} IST | "
            f"Mid-day restart auto-resume window: {TOKEN_SWAP_TIME}-EOD IST",
            flush=True,
        )

        try:
            while True:
                now_ist = datetime.now(IST)
                today = now_ist.date()
                now_sec = dt_to_sec(now_ist)
                today_eod_sec = hhmm_to_sec(resolve_day_config(today)['exit_time'])

                if (
                    today.isoweekday() <= 5
                    and wake_sec <= now_sec < today_eod_sec
                    and last_launched_date != today
                ):
                    last_launched_date = today
                    print("*" * 60, flush=True)
                    print(f"[SUPERVISOR] LAUNCHING DAILY WORKER: {today} ({now_ist.strftime('%H:%M:%S')} IST)", flush=True)
                    print("*" * 60, flush=True)

                    try:
                        worker_process = _launch_worker_subprocess()
                        for line in worker_process.stdout:
                            print(line, end='', flush=True)
                        worker_process.wait()
                    except Exception as exc:
                        print(f"[SUPERVISOR ERROR] Worker failure: {exc}", flush=True)

                    print(f"[SUPERVISOR] Worker concluded for {today}. Standing by until next session.", flush=True)
                    worker_process = None

                time.sleep(15)

        except KeyboardInterrupt:
            print("\n[SUPERVISOR] Termination signal received (Ctrl+C).", flush=True)

        finally:
            if worker_process and worker_process.poll() is None:
                print("[SUPERVISOR] Safely shutting down worker process...", flush=True)
                try:
                    worker_process.terminate()
                    worker_process.wait(timeout=5)
                except Exception:
                    worker_process.kill()
                print("[SUPERVISOR] Worker terminated.", flush=True)
