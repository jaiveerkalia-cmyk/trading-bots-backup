#!/usr/bin/env python3
"""
================================================================================
Live WebSockets Intraday Index Option Engine — S3b Regime-Gated Short Straddle
================================================================================
PRODUCTION ARCHITECTURE OVERVIEW:
  - Zero-Pandas / Zero-NumPy runtime targeting < 22 MB RSS via glibc mallopt,
    malloc_trim, gc.freeze() post-entry, flat __slots__ engine state, fixed IST
    timezone, 2-pass pre-filtered CSV loading of /app/data/instrument_tokens.csv,
    and immediate disposal of options_map & historical candle buffers after 10:15.
  - Built-in Supervisor / --worker architecture (09:00 IST weekday wake-up +
    automatic mid-day relaunch on Docker container restart between 09:00 and
    exit_time, resuming atomically from intraday_state.json with dual-leg
    broker reconciliation against kite.positions()).
  - Dual-Cadence Engine ('DUAL', '1S_ONLY', '60S_ONLY') inside one worker:
      * 1s Engine  : Evaluates MTM kill-switch, per-leg SLs, and time exit
                     every second on single-lock RedisTickClient LTP snapshots.
      * 60s Engine : Evaluates strictly on :00s minute boundaries (1m parity).
      * Per-weekday day_overrides support (including SINGLE_SYMBOL mode) with a
        hard startup safety lock blocking simultaneous LIVE execution in DUAL.
      * LIVE-first execution ordering so paper shadowing adds zero latency.
      * Separate tradebook and daily PnL CSV files per cadence.
  - Exact Backtest_IB_Straddle_Strategy.py (S3b) Parity:
      * Single-symbol NIFTY 50 (NFO/NSE, Lot 65, Strike Step 50, Strictly Naked).
      * Causal ATR14_prev% from prior completed daily spot bars (bar_date < today).
      * Exchange holiday guard (EXCHANGE_HOLIDAYS calendar + 09:20:05 live check).
      * Causal OR_60m% from 09:15-10:14 1-minute spot OHLC fetched once at 10:15:05
        (zero intraday historical REST polling after 10:15).
      * 5-minute fresh-start late-entry guard (refuses fresh entries past 10:20).
      * Regime Gate: Skip Expansion Days (OR_60m% / ATR14_prev% >= 0.75) -> Cash.
      * Synthetic ATM Straddle: min |Bid_PE - Bid_CE| across [-4, +3] steps in
        a single batched kite.quote() call + optional itm_gap / strike balance.
      * Dynamic 1% daily risk lot sizing (capped at max_lots_naked = 6).
      * Atomic 2-leg MIS chasing LIMIT entry with automatic Leg-1 unwind if Leg 2
        fails; risk-first sequencing on simultaneous 2-leg exits.
      * Hard -1% daily MTM kill-switch evaluated before independent 50% per-leg
        SLs + optional move_sl_to_cost (default False, effective next tick).
      * Post-April 1, 2026 Zerodha NSE/BSE statutory charges schedule.
      * Light-mode Dozzle ANSI color hierarchy (stripped cleanly in .log files).
================================================================================
"""

import os
import sys
import csv
import gc
import math
import time
import subprocess
import threading
from datetime import datetime, timedelta, timezone

# ─────────────────────────────────────────────────────────────────────────────
# 1. OS-LEVEL MEMORY MANAGEMENT (< 22 MB RAM TARGET)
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
# 2. INFRASTRUCTURE PATHS, PHYSICS CONSTANTS & INSTRUMENT SPECIFICATIONS
# ─────────────────────────────────────────────────────────────────────────────
TOKEN_SWAP_TIME             = "09:00"
CANDLE_FETCH_BUFFER_SECONDS = 5
RESULTS_FOLDER              = "IB_Straddle_Strategy_Results"
GD_PATH                     = "/app/data/"
CONFIG_PATH                 = "/app/config/"

# Frozen physical variance-clock constants (for T_eff reporting / optional filter)
W_INTRA        = 0.6738
W_WKND         = 0.3006
F_NON0_AT_1015 = 0.7024
F_0DTE_AT_1015 = 0.6656

INSTRUMENT_SPECS = {
    'NIFTY 50': {
        'sym': 'NIFTY',             # Underlying name matched in instrument_tokens.csv
        'exchange': 'NFO',          # Derivatives exchange for option quotes and orders
        'index_exchange': 'NSE',    # Cash exchange for underlying spot index
        'charge_exchange': 'NSE',   # Exchange rate used in commission() (0.03553% txn fee)
        'instrument_token': 256265, # Kite token for NIFTY 50 spot historical & Redis ticks
        'lot_size': 65,             # Fallback contract multiplier (overridden dynamically from instrument_tokens.csv)
        'strike_step': 50,          # Strike interval in index points
        'max_lots_naked': 6,        # Default max lots cap for dynamic risk sizing
    },
}

_INDEX_ALIASES = {
    'NIFTY': 'NIFTY 50',
    'NIFTY 50': 'NIFTY 50',
    'NIFTY50': 'NIFTY 50',
}

# Pre-bound post-April 1, 2026 statutory charge rate tuples per exchange:
# (txn_plus_ipft_rate, sebi_rate, stt_sell_rate, stamp_buy_rate, rt_brokerage)
_CHARGE_RATES = {
    'NSE': (0.0003553, 0.000001, 0.0015, 0.00003, 40.0),
    'BSE': (0.0003250, 0.000001, 0.0015, 0.00003, 40.0),
}

# ─────────────────────────────────────────────────────────────────────────────
# 3. MASTER LIVE CONFIGURATION (1:1 PARITY WITH S3b BACKTEST + DUAL CADENCE)
# ─────────────────────────────────────────────────────────────────────────────
CONFIG = {
    # ---- Monitoring Mode & Default Execution Flags ----
    # 'DUAL'     -> Run 1s and 60s engines simultaneously (separate CSVs)
    # '1S_ONLY'  -> Run only the 1s monitoring engine
    # '60S_ONLY' -> Run only the 60s monitoring engine
    'monitor_mode': 'DUAL',
    'default_live_mode_1s': 0,            # Fallback if omitted in day_overrides (0=Paper, 1=Live)
    'default_live_mode_60s': 0,           # Fallback if omitted in day_overrides (0=Paper, 1=Live)

    # ---- Instrument Mode & Weekday Overrides (1=Mon .. 5=Fri) ----
    'run_mode': 'SINGLE_SYMBOL',          # Single-symbol NIFTY 50 container
    'symbol': 'NIFTY 50',
    'use_day_overrides': True,            # Applies day_overrides[iso_wd] in SINGLE_SYMBOL mode
    'day_overrides': {
        # Per-weekday schedule & parameter overrides (1=Mon .. 5=Fri).
        # Safety lock: live_mode_1s and live_mode_60s CANNOT both be 1 in DUAL mode.
        # Any strategy parameter (capital, max_daily_risk_pct, max_lots_override,
        # stop_percent, move_sl_to_cost, dte_filter_mode, exit_time, etc.) may
        # also be overridden per weekday here.
        1: {  # Monday
            'index': 'NIFTY 50',
            'skip': False,
            'live_mode_1s': 0,
            'live_mode_60s': 0,
        },
        2: {  # Tuesday
            'index': 'NIFTY 50',
            'skip': False,
            'live_mode_1s': 0,
            'live_mode_60s': 0,
        },
        3: {  # Wednesday
            'index': 'NIFTY 50',
            'skip': False,
            'live_mode_1s': 0,
            'live_mode_60s': 0,
        },
        4: {  # Thursday
            'index': 'NIFTY 50',
            'skip': False,
            'live_mode_1s': 0,
            'live_mode_60s': 0,
        },
        5: {  # Friday
            'index': 'NIFTY 50',
            'skip': False,
            'live_mode_1s': 0,
            'live_mode_60s': 0,
        },
    },

    # ---- S3b Core Timing & Regime Gate (Retained from Backtest CONFIG) ----
    'entry_time': '10:15',                # Wait 60m after open to let OR_60m form
    'entry_grace_minutes': 5,             # Refuse fresh entries if started past 10:20:00 IST
    'exit_time': '15:19',                 # Mandatory MIS EOD exit (1m ahead of 15:20 auto-sqoff)
    'use_or_regime_gate': True,           # Skip Expansion Days (OR_60m / ATR14_prev >= 0.75) -> Cash
    'or_atr_threshold': 0.75,
    'atr_period': 14,

    # ---- DTE Filter Mode (OFF by default: 'all') ----
    # 'all'     : Trade all DTEs (DTE filters OFF)
    # 'max_dte' : Only trade when trading-day DTE <= max_dte
    # 'teff'    : Only trade when Physics T_eff <= teff_max_threshold
    'dte_filter_mode': 'all',
    'teff_max_threshold': 2.75,
    'max_dte': 2,

    # ---- Capital & 1% Max Daily Risk Sizing ----
    'capital': 1_000_000.0,               # Rs. 10,00,000
    'max_daily_risk_pct': 1.0,            # 1.0% = Rs. 10,000 max daily risk
    'use_dynamic_risk_sizing': True,      # True = auto-size lots so 1-leg SL <= 1% capital
    'fixed_lots': 2,                      # Only used if use_dynamic_risk_sizing = False
    'max_lots_override': 4,            # None = use INSTRUMENT_SPECS max_lots_naked (6)
    'sl_sizing_buffer_pts': 2.0,          # Slippage buffer included in lot-sizing risk estimate
    'est_charges_per_lot': 150.0,         # Charge buffer per lot included in lot-sizing estimate

    # ---- Per-Leg Stop-Loss, Cost Trail & Kill-Switch ----
    'stop_percent': 50.0,                 # 50% independent per-leg SL
    'move_sl_to_cost': False,             # Move surviving leg SL to entry price after 1st leg stops
    'use_daily_risk_cap': True,           # Hard intraday MTM kill-switch at -1% capital (-Rs. 10,000)

    # ---- Strike Selection Settings ----
    'itm_gap': 0,                         # 0 = pure ATM straddle
    'strike_balance_mode': 0,             # 0 = pure synthetic ATM
    'strike_balance_mode_percent': 25,

    # ---- Exchange Trading Holidays (Official 2026 NSE Equity/F&O Calendar) ----
    # Used for exact mid-week DTE / T_eff math and instant holiday exits.
    # Update with official 2027 NSE circular dates once published (e.g. '2027-01-26').
    'exchange_holidays': [
        '2026-01-15',  # Municipal Corporation Election - Maharashtra
        '2026-01-26',  # Republic Day
        '2026-03-03',  # Holi
        '2026-03-26',  # Shri Ram Navami
        '2026-03-31',  # Shri Mahavir Jayanti
        '2026-04-03',  # Good Friday
        '2026-04-14',  # Dr. Baba Saheb Ambedkar Jayanti
        '2026-05-01',  # Maharashtra Day
        '2026-05-28',  # Bakri Id
        '2026-06-26',  # Muharram
        '2026-09-14',  # Ganesh Chaturthi
        '2026-10-02',  # Mahatma Gandhi Jayanti
        '2026-10-20',  # Dussehra
        '2026-11-10',  # Diwali-Balipratipada
        '2026-11-24',  # Prakash Gurpurb Sri Guru Nanak Dev
        '2026-12-25',  # Christmas
    ],

    # ---- Logging (Light-Mode Dozzle ANSI + Plain File Mirror) ----
    'use_ansi_colors': True,
    'log_to_file': True,                  # Writes plain text to ib_straddle_live_YYYY-MM-DD.log
}

# Global streaming tick store shared with RedisTickClient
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
        'gate':      '\033[1;34m',   # Bold Deep Blue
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

    def sep(self, char='=', width=98, style='header'):
        self._emit(char * width, style=style)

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
        self._emit("=" * 98, style=style)
        self._emit(f"[{ts_str}] [{eng_tag}] {tag:<8} | {msg}", style=style)
        self._emit("=" * 98, style=style)

    def heartbeat(self, eng_tag, tag, msg, ts=None):
        ts_str = (ts or datetime.now(IST)).strftime('%H:%M:%S')
        self._emit(f"   · {ts_str} [{eng_tag}] {tag:<8} | {msg}", style='heartbeat')

    def gate_box(self, title, lines):
        hdr = f"┌── [{title}] "
        hdr = hdr + "─" * max(4, 98 - len(hdr))
        self._emit(hdr, style='gate')
        for ln in lines:
            self._emit(f"│ {ln}", style='gate')
        self._emit("└" + "─" * 97, style='gate')

    def close(self):
        if self._fh is not None:
            self._fh.close()
            self._fh = None


# ─────────────────────────────────────────────────────────────────────────────
# 5. TIME, HOLIDAY-AWARE DTE, STATUTORY CHARGES & HELPERS
# ─────────────────────────────────────────────────────────────────────────────
def normalize_ist_dt(dt_val):
    """Converts datetime or ISO string to naive IST datetime."""
    if isinstance(dt_val, str):
        dt_val = datetime.fromisoformat(dt_val)
    if dt_val.tzinfo is not None:
        return dt_val.astimezone(IST).replace(tzinfo=None)
    return dt_val


def hhmm_to_sec(hhmm_str):
    h, m = hhmm_str.split(':')
    return int(h) * 3600 + int(m) * 60


def dt_to_sec(dt_obj):
    return dt_obj.hour * 3600 + dt_obj.minute * 60 + dt_obj.second


def _valid_px(val):
    return val is not None and math.isfinite(val) and val > 0.0


def normalize_index_name(raw_name):
    if raw_name is None:
        return None
    key = str(raw_name).strip().upper()
    if key in _INDEX_ALIASES:
        return _INDEX_ALIASES[key]
    raise ValueError(f"Unsupported symbol {raw_name!r}; currently configured for NIFTY 50.")


def parse_holiday_set(cfg):
    out = set()
    for ds in cfg.get('exchange_holidays') or ():
        s = str(ds).strip()
        if s:
            out.add(datetime.strptime(s, '%Y-%m-%d').date())
    return out


def count_trading_dte(today_d, expiry_d, holiday_set):
    """
    Counts exchange trading days strictly in (today_d, expiry_d], excluding
    weekends and configured EXCHANGE_HOLIDAYS. Exact 0DTE when expiry_d == today_d.
    """
    if expiry_d <= today_d:
        return 0
    dte = 0
    cur = today_d + timedelta(days=1)
    while cur <= expiry_d:
        if cur.weekday() < 5 and cur not in holiday_set:
            dte += 1
        cur += timedelta(days=1)
    return dte


def compute_teff_1015(today_d, expiry_d, dte_val):
    """Exact Backtest_IB_Straddle_Strategy.py physical variance-clock T_eff at 10:15."""
    cal_days = max(0, (expiry_d - today_d).days)
    ext_days = max(0, cal_days - dte_val)
    f_1015 = F_0DTE_AT_1015 if dte_val == 0 else F_NON0_AT_1015
    return ext_days, round(dte_val + ext_days * W_WKND + W_INTRA * f_1015, 2)


def commission(quantity, buy_price, sell_price, charge_exchange='NSE'):
    """
    Exact post-April 1, 2026 Zerodha + statutory charges for Indian index options:
      - Brokerage   : Rs. 20 per executed order (Rs. 40 round-trip)
      - STT         : 0.15% on SELL-side premium turnover
      - Exch Txn    : NSE = 0.03503% + 0.0005% IPFT = 0.03553%; BSE = 0.03250%
      - SEBI        : Rs. 10 / crore (0.0001%) on total turnover
      - GST         : 18% on (Brokerage + Exch Txn + IPFT + SEBI)
      - Stamp Duty  : 0.003% on BUY-side premium turnover
    """
    if quantity <= 0:
        return 0.0
    txn_rate, sebi_rate, stt_rate, stamp_rate, brokerage = _CHARGE_RATES.get(
        charge_exchange.upper(), _CHARGE_RATES['NSE']
    )
    buy_to = quantity * buy_price
    sell_to = quantity * sell_price
    tot_to = buy_to + sell_to

    stt = stt_rate * sell_to
    exch_txn = txn_rate * tot_to
    sebi = sebi_rate * tot_to
    gst = 0.18 * (brokerage + exch_txn + sebi)
    stamp = stamp_rate * buy_to
    return round(brokerage + stt + exch_txn + sebi + gst + stamp, 2)


def sleep_until_ist(target_naive_dt):
    """Sleeps in short chunks until `target_naive_dt` (responsive to SIGTERM/Ctrl+C)."""
    while True:
        now_naive = datetime.now(IST).replace(tzinfo=None)
        rem = (target_naive_dt - now_naive).total_seconds()
        if rem <= 0.0:
            return
        time.sleep(min(5.0, rem))


# ─────────────────────────────────────────────────────────────────────────────
# 6. TWO-PASS PRE-FILTERED COMPACT INSTRUMENT LOADER (< 150 KB RAM)
# ─────────────────────────────────────────────────────────────────────────────
def scan_active_expiry(filepath, target_sym, target_segment, today_date, holiday_set):
    """
    Pass 1: Raw substring pre-filter + index-based csv.reader.
    Finds the nearest expiry date (>= today_date) without loading any contracts.
    """
    today_str = today_date.strftime('%Y-%m-%d')
    nearest_exp = None

    with open(filepath, mode='r', encoding='utf-8') as f:
        header = next(csv.reader([f.readline()]))
        idx_name = header.index('name')
        idx_seg = header.index('segment')
        idx_exp = header.index('expiry')

        for raw_line in f:
            if target_segment not in raw_line:
                continue
            row = next(csv.reader([raw_line]))
            if row[idx_name] != target_sym or row[idx_seg] != target_segment:
                continue
            exp = row[idx_exp]
            if not exp or exp < today_str:
                continue
            if nearest_exp is None or exp < nearest_exp:
                nearest_exp = exp

    if nearest_exp is None:
        return None

    exp_date = datetime.strptime(nearest_exp, '%Y-%m-%d').date()
    dte_val = count_trading_dte(today_date, exp_date, holiday_set)
    ext_days, t_eff = compute_teff_1015(today_date, exp_date, dte_val)
    return {
        'expiry_date': exp_date,
        'expiry_str': nearest_exp,
        'dte': dte_val,
        'ext_days': ext_days,
        't_eff_1015': t_eff,
    }


def load_expiry_contracts(filepath, target_sym, target_segment, target_expiry_str, fallback_lot_size=None, today_date=None, logger=None):
    """
    Pass 2: Loads ONLY the single required expiry into a compact dict:
    options_map[int_strike] = {'CE': (tradingsymbol, int_token), 'PE': (tradingsymbol, int_token)}.
    Also resolves lot_size dynamically for target_expiry_str with staleness,
    multi-value consistency, and fallback-mismatch warnings.
    Immediately deleted after 10:15 entry to free RAM for the live loop.
    Returns (options_map, resolved_lot_size).
    """
    def _warn(msg):
        if logger is not None:
            logger.sys('WARN', msg, style='loss')
        else:
            print(f"[WARNING] {msg}", flush=True)

    if today_date is None:
        today_date = datetime.now(IST).date()

    try:
        csv_mtime_date = datetime.fromtimestamp(os.path.getmtime(filepath), tz=IST).date()
        if csv_mtime_date != today_date:
            _warn(f"STALE INSTRUMENT CSV: {filepath} last modified {csv_mtime_date} (expected {today_date}).")
    except Exception as exc:
        _warn(f"Could not check mtime for {filepath}: {exc}")

    options_map = {}
    lot_counts = {}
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
            if target_segment not in raw_line or target_expiry_str not in raw_line:
                continue
            row = next(csv.reader([raw_line]))
            if row[idx_name] != target_sym or row[idx_seg] != target_segment or row[idx_exp] != target_expiry_str:
                continue
            strike = int(float(row[idx_strike]))
            itype = row[idx_itype]
            if itype not in ('CE', 'PE'):
                continue
            bucket = options_map.get(strike)
            if bucket is None:
                bucket = {}
                options_map[strike] = bucket
            bucket[itype] = (row[idx_tsym], int(row[idx_tok]))
            if idx_lot is not None and idx_lot < len(row):
                raw_lot = row[idx_lot]
                try:
                    lv = int(round(float(raw_lot))) if str(raw_lot).strip() != '' else 0
                except (ValueError, TypeError):
                    lv = 0
                if lv > 0:
                    lot_counts[lv] = lot_counts.get(lv, 0) + 1

    if not options_map:
        raise ValueError(f"No option contracts found for {target_sym} ({target_segment}) expiry {target_expiry_str}")

    if not lot_counts:
        resolved_lot = int(fallback_lot_size) if fallback_lot_size else 0
        _warn(f"lot_size missing/invalid for {target_sym} (expiry {target_expiry_str}) in {os.path.basename(filepath)}; using fallback={resolved_lot}.")
    else:
        if len(lot_counts) > 1:
            resolved_lot = max(lot_counts.items(), key=lambda kv: (kv[1], kv[0]))[0]
            _warn(f"Multiple lot_size values found for {target_sym} (expiry {target_expiry_str}): {lot_counts}. Using mode={resolved_lot}.")
        else:
            resolved_lot = next(iter(lot_counts))
        if fallback_lot_size is not None and resolved_lot != int(fallback_lot_size):
            _warn(f"LOT SIZE MISMATCH for {target_sym} (expiry {target_expiry_str}): live/CSV lot_size={resolved_lot} differs from fallback={fallback_lot_size}. Using {resolved_lot}.")

    trim_memory()
    return options_map, resolved_lot


# ─────────────────────────────────────────────────────────────────────────────
# 7. DAY CONFIG & CADENCE RESOLUTION
# ─────────────────────────────────────────────────────────────────────────────
def resolve_day_config(cfg, today_date):
    """
    Applies day_overrides[iso_wd] when use_day_overrides=True (works in
    SINGLE_SYMBOL mode so per-weekday skip, live_mode_1s/60s, and strategy
    overrides are active Mon-Fri).
    """
    merged = dict(cfg)
    merged['_day_skip'] = False
    if not cfg.get('use_day_overrides', False):
        merged['symbol'] = normalize_index_name(merged.get('symbol', 'NIFTY 50'))
        return merged

    iso_wd = today_date.isoweekday()
    day_ov = cfg.get('day_overrides', {}).get(iso_wd)
    if day_ov:
        for k, v in day_ov.items():
            if k == 'index':
                if v is not None:
                    merged['symbol'] = normalize_index_name(v)
            elif k == 'skip':
                merged['_day_skip'] = bool(v)
            else:
                merged[k] = v

    merged['symbol'] = normalize_index_name(merged.get('symbol', 'NIFTY 50'))
    return merged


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


# ─────────────────────────────────────────────────────────────────────────────
# 8. KITE DATA (CAUSAL ATR14, HOLIDAY CHECK, OR_60M), QUOTES & ORDERS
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


def snapshot_ltps(tok1, tok2=None, tok3=None):
    """Single-lock read of up to 3 streaming LTPs for the 1s hot path."""
    with tick_lock:
        p1 = live_market_data.get(tok1, 0.0) if tok1 is not None else 0.0
        p2 = live_market_data.get(tok2, 0.0) if tok2 is not None else 0.0
        p3 = live_market_data.get(tok3, 0.0) if tok3 is not None else 0.0
    return (
        float(p1) if p1 and p1 > 0.0 else 0.0,
        float(p2) if p2 and p2 > 0.0 else 0.0,
        float(p3) if p3 and p3 > 0.0 else 0.0,
    )


def compute_causal_atr14_prev(daily_bars, today_date, atr_period=14):
    """
    Exact parity with Backtest_IB_Straddle_Strategy.py compute_atr14_prev_map():
    Strictly filters bars with date < today_date, computes True Range, takes the
    simple mean of the last `atr_period` True Ranges, and divides by prev_close * 100.
    Returns (atr14_prev_pct: float|None, prev_close: float|None, n_bars_used: int).
    """
    prior = []
    for c in daily_bars:
        c_dt = normalize_ist_dt(c['date'])
        if c_dt.date() < today_date:
            prior.append((
                c_dt.date(),
                float(c['high']),
                float(c['low']),
                float(c['close']),
            ))
    if not prior:
        return None, None, 0

    prior.sort(key=lambda x: x[0])
    trs = []
    prev_c = None
    for _, h, l, c_px in prior:
        hl = h - l
        if prev_c is not None:
            tr = max(hl, abs(h - prev_c), abs(l - prev_c))
        else:
            tr = hl
        trs.append(tr)
        prev_c = c_px

    window = trs[-atr_period:]
    if not window or prev_c is None or prev_c <= 0.0:
        return None, prev_c, 0
    atr_val = sum(window) / len(window)
    atr_pct = (atr_val / prev_c) * 100.0
    return atr_pct, prev_c, len(window)


def fetch_causal_atr14_prev(kite, spot_token, today_date, atr_period=14, retries=5):
    """Fetches prior ~45 calendar days of daily spot candles and immediately discards raw bars."""
    to_dt = datetime(today_date.year, today_date.month, today_date.day, 23, 59, 0)
    from_dt = to_dt - timedelta(days=max(45, atr_period * 3))
    for _ in range(retries):
        try:
            raw = kite.historical_data(spot_token, from_dt, to_dt, 'day')
            if raw:
                atr_pct, prev_c, n_used = compute_causal_atr14_prev(raw, today_date, atr_period=atr_period)
                del raw
                if atr_pct is not None:
                    return atr_pct, prev_c, n_used
        except Exception:
            time.sleep(0.4)
    return None, None, 0


def verify_market_open_today(kite, spot_token, today_date, retries=5):
    """
    Exchange holiday guard at 09:20:05 IST: confirms today's 09:15 candle exists.
    Returns (is_open: bool, open_px: float, close_px: float).
    """
    from_dt = datetime(today_date.year, today_date.month, today_date.day, 9, 15, 0)
    to_dt = datetime.now(IST).replace(tzinfo=None)
    for _ in range(retries):
        try:
            raw = kite.historical_data(spot_token, from_dt, to_dt, '5minute')
            if raw:
                for c in raw:
                    if normalize_ist_dt(c['date']).date() == today_date:
                        o_px, c_px = float(c['open']), float(c['close'])
                        del raw
                        return True, o_px, c_px
            # Fallback to 1-minute in case 5m bar lagged by a second
            raw_1m = kite.historical_data(spot_token, from_dt, to_dt, 'minute')
            if raw_1m:
                for c in raw_1m:
                    if normalize_ist_dt(c['date']).date() == today_date:
                        o_px, c_px = float(c['open']), float(c['close'])
                        del raw_1m
                        return True, o_px, c_px
        except Exception:
            pass
        time.sleep(0.5)
    return False, 0.0, 0.0


def fetch_or60_stats(kite, spot_token, today_date, entry_time_str, retries=8):
    """
    Fetches 1-minute spot candles in [09:15, entry_time) once at entry_time + 5s.
    Strictly filters `bar_dt.time() < entry_time` (zero lookahead, 100% parity
    with backtest load_external_spot_ohlc) and verifies the final pre-entry
    candle (e.g. 10:14) has landed before computing OR_60m%.
    Immediately discards the raw candle list after extracting scalars.
    """
    entry_t = datetime.strptime(entry_time_str, '%H:%M').time()
    from_dt = datetime(today_date.year, today_date.month, today_date.day, 9, 15, 0)
    entry_dt = datetime.combine(today_date, entry_t)
    expected_last_open = entry_dt - timedelta(minutes=1)

    best_stats = None
    for attempt in range(retries):
        try:
            to_dt = datetime.now(IST).replace(tzinfo=None)
            raw = kite.historical_data(spot_token, from_dt, to_dt, 'minute')
            if raw:
                first_open = None
                hi = -1e18
                lo = 1e18
                last_close = 0.0
                last_open_dt = None
                n_bars = 0

                for c in raw:
                    c_dt = normalize_ist_dt(c['date'])
                    if c_dt.date() != today_date or c_dt.time() >= entry_t:
                        continue
                    o_px = float(c['open'])
                    h_px = float(c['high'])
                    l_px = float(c['low'])
                    cl_px = float(c['close'])
                    if first_open is None:
                        first_open = o_px
                    if h_px > hi:
                        hi = h_px
                    if l_px < lo:
                        lo = l_px
                    last_close = cl_px
                    last_open_dt = c_dt
                    n_bars += 1
                del raw

                if n_bars >= 3 and first_open and first_open > 0.0:
                    or_pct = ((hi - lo) / first_open) * 100.0
                    best_stats = (or_pct, first_open, hi, lo, last_close, n_bars, last_open_dt)
                    if last_open_dt is not None and last_open_dt >= expected_last_open:
                        return best_stats
        except Exception:
            pass
        if attempt < retries - 1:
            time.sleep(0.6)

    return best_stats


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


def place_live_order(kite, exchange, sym, qty, side, ref_ltp=0.0, logger=None, eng_tag='SYS', is_exit=False):
    """
    Defensive chasing LIMIT order routine (PRODUCT_MIS, VARIETY_REGULAR,
    +/-5% above Rs.50 or +/-3.0 below Rs.50, 0.05 tick rounding), reusing
    ref_ltp to skip redundant kite.ltp() calls before submission.
    Returns (success: bool, order_id: str|None, fill_price: float, filled_qty: int).
    """
    ltp_sym = f"{exchange}:{sym}"
    order_side = kite.TRANSACTION_TYPE_BUY if side == 'BUY' else kite.TRANSACTION_TYPE_SELL

    current_ltp = float(ref_ltp) if _valid_px(ref_ltp) else 0.0
    if current_ltp <= 0.0:
        for _ in range(5):
            try:
                resp = kite.ltp([ltp_sym])
                current_ltp = float(resp[ltp_sym]['last_price'])
                if current_ltp > 0.0:
                    break
            except Exception:
                time.sleep(0.25)

    if current_ltp <= 0.0:
        if logger:
            logger.event(eng_tag, 'ORD_ERR', f"Unable to fetch LTP for {sym}", style='loss')
        return False, None, 0.0, 0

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
                exchange=exchange,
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
            time.sleep(0.35)

    if not order_id:
        return False, None, 0.0, 0

    last_avg_px = current_ltp
    last_filled_qty = 0
    for attempt in range(10):
        time.sleep(0.20 if attempt == 0 else 0.50)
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
                return True, str(order_id), last_avg_px, last_filled_qty
            if status in ('REJECTED', 'CANCELLED'):
                msg = latest.get('status_message', '')
                if logger:
                    logger.event(eng_tag, 'ORD_FAIL', f"{side} {sym} {status} ({order_id}): {msg}", style='loss')
                return False, str(order_id), last_avg_px if last_filled_qty > 0 else 0.0, last_filled_qty

            resp = kite.ltp([ltp_sym])
            new_ltp = float(resp[ltp_sym]['last_price'])
            if new_ltp > 0.0:
                new_lim = _calc_limit(new_ltp)
                kite.modify_order(
                    variety=kite.VARIETY_REGULAR,
                    order_id=order_id,
                    order_type=kite.ORDER_TYPE_LIMIT,
                    price=new_lim,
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
        return False, str(order_id), 0.0, 0

    if logger:
        logger.event(
            eng_tag, 'ORD_WARN',
            f"{side} {sym} ({order_id}) not COMPLETE after 10 chases (filled={last_filled_qty}/{qty}); px={last_avg_px:.2f}",
            style='loss',
        )
    return True, str(order_id), last_avg_px, last_filled_qty


# ─────────────────────────────────────────────────────────────────────────────
# 9. SYNTHETIC ATM STRADDLE SELECTION & DYNAMIC 1% RISK LOT SIZING
# ─────────────────────────────────────────────────────────────────────────────
def select_atm_straddle_live(kite, spot_price, options_map, spec, cfg):
    """
    Exact parity with Backtest_IB_Straddle_Strategy.py select_atm_straddle():
      - Finds spot-nearest base strike and searches [-4, +3] steps in ONE
        batched kite.quote() call to minimize |Bid_PE - Bid_CE|.
      - Applies optional itm_gap and strike_balance_mode.
      - Computes dynamic 1% daily risk lot count (or fixed_lots).
    """
    exchange = spec['exchange']
    strike_step = spec['strike_step']
    lot_size = spec['lot_size']
    max_lots_naked = cfg.get('max_lots_override') or spec['max_lots_naked']

    avail = [k for k, v in options_map.items() if 'CE' in v and 'PE' in v]
    if not avail:
        return None, 'EMPTY_CHAIN'

    base_atm = min(avail, key=lambda k: abs(k - spot_price))
    itm_gap = int(cfg.get('itm_gap', 0))
    bal_mode = int(cfg.get('strike_balance_mode', 0))
    bal_pct = float(cfg.get('strike_balance_mode_percent', 25))
    pad = abs(itm_gap) + (1 if bal_mode == 1 else 0)

    cand_strikes = []
    for step_off in range(-4 - pad, 4 + pad):
        k = base_atm + step_off * strike_step
        if k in options_map and 'CE' in options_map[k] and 'PE' in options_map[k]:
            cand_strikes.append(k)

    if base_atm not in cand_strikes:
        return None, f'BASE_ATM_MISSING_{base_atm}'

    syms = []
    for k in cand_strikes:
        syms.append(options_map[k]['CE'][0])
        syms.append(options_map[k]['PE'][0])

    quotes = fetch_quotes_batched(kite, exchange, syms)
    if not quotes:
        return None, 'QUOTE_FETCH_FAILED'

    def _leg_q(k, itype):
        s = options_map[k][itype][0]
        return quotes.get(s, (0.0, 0.0, 0.0))

    base_ce_bid = _leg_q(base_atm, 'CE')[0]
    base_pe_bid = _leg_q(base_atm, 'PE')[0]
    if not (_valid_px(base_ce_bid) and _valid_px(base_pe_bid)):
        return None, f'INVALID_BASE_QUOTES_{base_atm}'

    atm_strike = base_atm
    org_diff = abs(base_pe_bid - base_ce_bid)
    for x1 in range(-4, 4):
        test_k = base_atm + x1 * strike_step
        if test_k not in options_map or 'CE' not in options_map[test_k] or 'PE' not in options_map[test_k]:
            continue
        ce_b = _leg_q(test_k, 'CE')[0]
        pe_b = _leg_q(test_k, 'PE')[0]
        if not (_valid_px(ce_b) and _valid_px(pe_b)):
            continue
        diff = abs(pe_b - ce_b)
        if diff < org_diff:
            org_diff = diff
            atm_strike = test_k

    sell_entry_put = atm_strike + itm_gap * strike_step
    sell_entry_call = atm_strike - itm_gap * strike_step
    if sell_entry_put not in options_map or sell_entry_call not in options_map:
        return None, 'ITM_GAP_STRIKE_MISSING'

    if bal_mode == 1:
        put_p = _leg_q(sell_entry_put, 'PE')[0]
        call_p = _leg_q(sell_entry_call, 'CE')[0]
        if _valid_px(put_p) and _valid_px(call_p):
            if put_p > (1.0 + 0.01 * bal_pct) * call_p:
                cand_call = sell_entry_call - strike_step
                if cand_call in options_map and _valid_px(_leg_q(cand_call, 'CE')[0]):
                    sell_entry_call = cand_call
            if (1.0 + 0.01 * bal_pct) * put_p < call_p:
                cand_put = sell_entry_put + strike_step
                if cand_put in options_map and _valid_px(_leg_q(cand_put, 'PE')[0]):
                    sell_entry_put = cand_put

    ce_bid, ce_ask, ce_ltp = _leg_q(sell_entry_call, 'CE')
    pe_bid, pe_ask, pe_ltp = _leg_q(sell_entry_put, 'PE')
    if not (_valid_px(ce_bid) and _valid_px(pe_bid)):
        return None, 'INVALID_SELECTED_QUOTES'

    # Dynamic 1% Risk Lot Sizing (exact backtest parity)
    max_daily_risk = float(cfg['capital']) * (float(cfg['max_daily_risk_pct']) / 100.0)
    stop_percent = float(cfg['stop_percent'])
    if cfg.get('use_dynamic_risk_sizing', True):
        planned_sl_pts = (stop_percent / 100.0) * max(ce_bid, pe_bid) + float(cfg['sl_sizing_buffer_pts'])
        est_risk_per_lot = planned_sl_pts * lot_size + float(cfg['est_charges_per_lot'])
        raw_lots = int(math.floor(max_daily_risk / max(est_risk_per_lot, 1.0)))
        lots = max(1, min(int(max_lots_naked), raw_lots))
    else:
        lots = int(cfg['fixed_lots'])

    ce_sym, ce_tok = options_map[sell_entry_call]['CE']
    pe_sym, pe_tok = options_map[sell_entry_put]['PE']

    return {
        'atm_strike': atm_strike,
        'ce_strike': sell_entry_call,
        'pe_strike': sell_entry_put,
        'ce_sym': ce_sym,
        'pe_sym': pe_sym,
        'ce_token': ce_tok,
        'pe_token': pe_tok,
        'ce_bid': ce_bid,
        'ce_ask': ce_ask if _valid_px(ce_ask) else ce_bid,
        'ce_ltp': ce_ltp if _valid_px(ce_ltp) else ce_bid,
        'pe_bid': pe_bid,
        'pe_ask': pe_ask if _valid_px(pe_ask) else pe_bid,
        'pe_ltp': pe_ltp if _valid_px(pe_ltp) else pe_bid,
        'lots': lots,
        'qty': lots * lot_size,
    }, None


# ─────────────────────────────────────────────────────────────────────────────
# 10. CSV PERSISTENCE HELPERS (PER-CADENCE TRADEBOOK & DAILY PNL)
# ─────────────────────────────────────────────────────────────────────────────
TRADEBOOK_HEADER = [
    'Timestamp', 'Cadence', 'Exec_Mode', 'Symbol', 'Expiry_Date', 'DTE',
    'T_eff_1015', 'Leg', 'Action', 'Strike', 'Lots', 'Qty',
    'Entry_Price', 'Exit_Price', 'SL_Price', 'SL_Type', 'Exit_Reason',
    'Charges', 'Leg_Net_PnL', 'Combined_Day_PnL', 'Status',
]

DAILY_PNL_HEADER = [
    'Date', 'Cadence', 'Exec_Mode', 'Symbol', 'Expiry_Date', 'DTE',
    'T_eff_1015', 'OR60_Pct', 'ATR14_Prev_Pct', 'OR_to_ATR_Ratio',
    'Lots', 'Qty', 'ATM_Strike', 'Call_Strike', 'Put_Strike',
    'CE_Entry', 'PE_Entry', 'Call_SL_Hit', 'Put_SL_Hit',
    'Call_SL_Type', 'Put_SL_Type', 'Exit_Reason',
    'CE_Net_PnL', 'PE_Net_PnL', 'Final_Net_PnL', 'Points',
]


def append_csv_row(filepath, header, row_values):
    exists = os.path.exists(filepath)
    with open(filepath, mode='a', newline='', encoding='utf-8') as f:
        w = csv.writer(f)
        if not exists:
            w.writerow(header)
        w.writerow(row_values)


# ─────────────────────────────────────────────────────────────────────────────
# 11. FLAT __slots__ STRADDLE ENGINE (INSTANTIATED FOR 1S AND/OR 60S)
# ─────────────────────────────────────────────────────────────────────────────
class StraddleEngine:
    """
    Zero-dict-allocation S3b Naked Short Straddle engine for one monitoring
    cadence ('1s' or '60s'). Flat __slots__ keeps RAM minimal and hot-loop
    attribute access fast.
    """
    __slots__ = (
        'cadence', 'live_mode', 'tag', 'symbol', 'exchange', 'charge_exchange',
        'today_str', 'active_exp_str', 'dte', 't_eff_1015',
        'cfg', 'kite', 'token_mgr', 'logger', 'tradebook_path', 'daily_pnl_path',
        'exit_sec', 'max_daily_risk', 'stop_mult', 'move_sl_to_cost', 'use_daily_risk_cap',
        'state', 'summary_written', 'entry_ts',
        'lots', 'qty', 'atm_strike',
        'ce_strike', 'ce_sym', 'ce_token', 'ce_pos', 'ce_entry_price', 'ce_sl_price',
        'ce_exit_price', 'ce_last_px', 'ce_realized_pnl', 'ce_sl_hit', 'ce_sl_type',
        'pe_strike', 'pe_sym', 'pe_token', 'pe_pos', 'pe_entry_price', 'pe_sl_price',
        'pe_exit_price', 'pe_last_px', 'pe_realized_pnl', 'pe_sl_hit', 'pe_sl_type',
        'exit_reason',
    )

    def __init__(
        self, cadence, live_mode, symbol, today_str, active_exp_str,
        dte, t_eff_1015, cfg, kite, token_mgr, logger, results_dir
    ):
        self.cadence = cadence  # '1s' or '60s'
        self.live_mode = int(live_mode)
        if cadence == '1s':
            self.tag = '1S|LIVE' if self.live_mode == 1 else '1S|PPR '
        else:
            self.tag = '60S|LIV' if self.live_mode == 1 else '60S|PPR'

        spec = INSTRUMENT_SPECS[symbol]
        self.symbol = symbol
        self.exchange = spec['exchange']
        self.charge_exchange = spec['charge_exchange']
        self.today_str = today_str
        self.active_exp_str = active_exp_str
        self.dte = int(dte)
        self.t_eff_1015 = float(t_eff_1015)
        self.cfg = cfg
        self.kite = kite
        self.token_mgr = token_mgr
        self.logger = logger

        self.tradebook_path = os.path.join(results_dir, f"Intraday_options_tradebook_{cadence}.csv")
        self.daily_pnl_path = os.path.join(results_dir, f"Final_daily_pnl_{cadence}.csv")

        self.exit_sec = hhmm_to_sec(cfg['exit_time'])
        self.max_daily_risk = float(cfg['capital']) * (float(cfg['max_daily_risk_pct']) / 100.0)
        self.stop_mult = 1.0 + float(cfg['stop_percent']) * 0.01
        self.move_sl_to_cost = bool(cfg.get('move_sl_to_cost', False))
        self.use_daily_risk_cap = bool(cfg.get('use_daily_risk_cap', True))

        # Mutable state (persisted atomically in intraday_state.json)
        self.state = 'WAIT_ENTRY'  # WAIT_ENTRY -> IN_TRADE -> DONE_FOR_DAY
        self.summary_written = False
        self.entry_ts = None

        self.lots = 0
        self.qty = 0
        self.atm_strike = 0

        self.ce_strike = 0
        self.ce_sym = ''
        self.ce_token = None
        self.ce_pos = 0            # 0=none, 1=open, 2=closed
        self.ce_entry_price = 0.0
        self.ce_sl_price = 0.0
        self.ce_exit_price = 0.0
        self.ce_last_px = 0.0
        self.ce_realized_pnl = 0.0
        self.ce_sl_hit = 0
        self.ce_sl_type = ''

        self.pe_strike = 0
        self.pe_sym = ''
        self.pe_token = None
        self.pe_pos = 0            # 0=none, 1=open, 2=closed
        self.pe_entry_price = 0.0
        self.pe_sl_price = 0.0
        self.pe_exit_price = 0.0
        self.pe_last_px = 0.0
        self.pe_realized_pnl = 0.0
        self.pe_sl_hit = 0
        self.pe_sl_type = ''

        self.exit_reason = ''

    # ---- Atomic JSON State Serialization ----
    def to_dict(self):
        return {
            'cadence': self.cadence,
            'live_mode': self.live_mode,
            'state': self.state,
            'summary_written': self.summary_written,
            'entry_ts': self.entry_ts.strftime('%Y-%m-%d %H:%M:%S') if self.entry_ts else None,
            'lots': self.lots,
            'qty': self.qty,
            'atm_strike': self.atm_strike,
            'ce_strike': self.ce_strike,
            'ce_sym': self.ce_sym,
            'ce_token': self.ce_token,
            'ce_pos': self.ce_pos,
            'ce_entry_price': self.ce_entry_price,
            'ce_sl_price': self.ce_sl_price,
            'ce_exit_price': self.ce_exit_price,
            'ce_last_px': self.ce_last_px,
            'ce_realized_pnl': self.ce_realized_pnl,
            'ce_sl_hit': self.ce_sl_hit,
            'ce_sl_type': self.ce_sl_type,
            'pe_strike': self.pe_strike,
            'pe_sym': self.pe_sym,
            'pe_token': self.pe_token,
            'pe_pos': self.pe_pos,
            'pe_entry_price': self.pe_entry_price,
            'pe_sl_price': self.pe_sl_price,
            'pe_exit_price': self.pe_exit_price,
            'pe_last_px': self.pe_last_px,
            'pe_realized_pnl': self.pe_realized_pnl,
            'pe_sl_hit': self.pe_sl_hit,
            'pe_sl_type': self.pe_sl_type,
            'exit_reason': self.exit_reason,
        }

    def load_from_dict(self, d):
        self.state = d.get('state', 'WAIT_ENTRY')
        self.summary_written = bool(d.get('summary_written', False))
        ets = d.get('entry_ts')
        self.entry_ts = datetime.strptime(ets, '%Y-%m-%d %H:%M:%S') if ets else None
        self.lots = int(d.get('lots', 0))
        self.qty = int(d.get('qty', 0))
        self.atm_strike = int(d.get('atm_strike', 0))

        self.ce_strike = int(d.get('ce_strike', 0))
        self.ce_sym = d.get('ce_sym', '')
        self.ce_token = d.get('ce_token')
        self.ce_pos = int(d.get('ce_pos', 0))
        self.ce_entry_price = float(d.get('ce_entry_price', 0.0))
        self.ce_sl_price = float(d.get('ce_sl_price', 0.0))
        self.ce_exit_price = float(d.get('ce_exit_price', 0.0))
        self.ce_last_px = float(d.get('ce_last_px', 0.0))
        self.ce_realized_pnl = float(d.get('ce_realized_pnl', 0.0))
        self.ce_sl_hit = int(d.get('ce_sl_hit', 0))
        self.ce_sl_type = d.get('ce_sl_type', '')

        self.pe_strike = int(d.get('pe_strike', 0))
        self.pe_sym = d.get('pe_sym', '')
        self.pe_token = d.get('pe_token')
        self.pe_pos = int(d.get('pe_pos', 0))
        self.pe_entry_price = float(d.get('pe_entry_price', 0.0))
        self.pe_sl_price = float(d.get('pe_sl_price', 0.0))
        self.pe_exit_price = float(d.get('pe_exit_price', 0.0))
        self.pe_last_px = float(d.get('pe_last_px', 0.0))
        self.pe_realized_pnl = float(d.get('pe_realized_pnl', 0.0))
        self.pe_sl_hit = int(d.get('pe_sl_hit', 0))
        self.pe_sl_type = d.get('pe_sl_type', '')

        self.exit_reason = d.get('exit_reason', '')

    # ---- Allocation-Free Per-Leg Net PnL ----
    def _leg_net_pnl(self, entry_px, exit_px):
        chg = commission(self.qty, exit_px, entry_px, self.charge_exchange)
        return self.qty * (entry_px - exit_px) - chg, chg

    def _leg_net_pnl_fast(self, entry_px, exit_px):
        return self.qty * (entry_px - exit_px) - commission(self.qty, exit_px, entry_px, self.charge_exchange)

    # ---- 2-Leg Entry with Atomic Leg-1 Unwind on Failure ----
    def enter_straddle(self, sel, spot_px, session_meta, now_naive):
        qty = sel['qty']
        lots = sel['lots']
        exec_lbl = 'LIVE' if self.live_mode == 1 else 'PAPER'

        if self.live_mode == 1:
            ce_ok, ce_oid, ce_fill, ce_fqty = place_live_order(
                self.kite, self.exchange, sel['ce_sym'], qty, 'SELL',
                ref_ltp=sel['ce_ltp'], logger=self.logger, eng_tag=self.tag, is_exit=False,
            )
            if not ce_ok or ce_fqty <= 0:
                self.logger.event(self.tag, 'ENT_FAIL', f"CE SELL failed ({sel['ce_sym']}) -> Locking day", style='loss')
                self.exit_reason = 'Entry_Fail_CE'
                self.finish_day(session_meta)
                return False

            pe_ok, pe_oid, pe_fill, pe_fqty = place_live_order(
                self.kite, self.exchange, sel['pe_sym'], qty, 'SELL',
                ref_ltp=sel['pe_ltp'], logger=self.logger, eng_tag=self.tag, is_exit=False,
            )
            if not pe_ok or pe_fqty <= 0:
                # Atomic protection: unwind filled CE immediately so no orphan directional leg remains
                self.logger.banner(
                    self.tag, 'UNWIND',
                    f"PE SELL failed ({sel['pe_sym']}) after CE filled {ce_fqty}@{ce_fill:.2f} -> Unwinding CE immediately!",
                    style='loss',
                )
                uw_ok, uw_oid, uw_fill, _ = place_live_order(
                    self.kite, self.exchange, sel['ce_sym'], ce_fqty, 'BUY',
                    ref_ltp=sel['ce_ask'], logger=self.logger, eng_tag=self.tag, is_exit=True,
                )
                ce_ent = ce_fill if _valid_px(ce_fill) else sel['ce_bid']
                ce_ex = uw_fill if (uw_ok and _valid_px(uw_fill)) else sel['ce_ask']
                self.lots = lots
                self.qty = ce_fqty
                self.atm_strike = sel['atm_strike']
                self.ce_strike = sel['ce_strike']
                self.pe_strike = sel['pe_strike']
                self.ce_entry_price = round(ce_ent, 2)
                self.ce_exit_price = round(ce_ex, 2)
                self.ce_pos = 2
                self.pe_pos = 0
                uw_net, uw_chg = self._leg_net_pnl(ce_ent, ce_ex)
                self.ce_realized_pnl = round(uw_net, 2)
                self.exit_reason = 'Entry_Unwind_PE_Fail'
                ts_s = now_naive.strftime('%Y-%m-%d %H:%M:%S')
                append_csv_row(self.tradebook_path, TRADEBOOK_HEADER, [
                    ts_s, self.cadence, exec_lbl, self.symbol, self.active_exp_str, self.dte,
                    self.t_eff_1015, 'CE', 'SELL', sel['ce_strike'], lots, ce_fqty,
                    round(ce_ent, 2), 0.0, 0.0, '', '', 0.0, 0.0, 0.0, 'OPEN_CE',
                ])
                append_csv_row(self.tradebook_path, TRADEBOOK_HEADER, [
                    ts_s, self.cadence, exec_lbl, self.symbol, self.active_exp_str, self.dte,
                    self.t_eff_1015, 'CE', 'BUY', sel['ce_strike'], lots, ce_fqty,
                    round(ce_ent, 2), round(ce_ex, 2), 0.0, '', self.exit_reason,
                    uw_chg, round(uw_net, 2), round(uw_net, 2), 'CLOSE_UNWIND',
                ])
                self.finish_day(session_meta)
                return False

            ce_ent = ce_fill if _valid_px(ce_fill) else sel['ce_bid']
            pe_ent = pe_fill if _valid_px(pe_fill) else sel['pe_bid']
            px_lbl = f"Fill CE:{ce_ent:.2f}({ce_oid}) PE:{pe_ent:.2f}({pe_oid})"
        else:
            ce_ent = sel['ce_bid']
            pe_ent = sel['pe_bid']
            px_lbl = f"Bid CE:{ce_ent:.2f} PE:{pe_ent:.2f}"

        self.lots = lots
        self.qty = qty
        self.atm_strike = sel['atm_strike']
        self.entry_ts = now_naive

        self.ce_strike = sel['ce_strike']
        self.ce_sym = sel['ce_sym']
        self.ce_token = sel['ce_token']
        self.ce_pos = 1
        self.ce_entry_price = round(ce_ent, 2)
        self.ce_sl_price = round(ce_ent * self.stop_mult, 2)
        self.ce_last_px = sel['ce_ask']
        self.ce_realized_pnl = 0.0
        self.ce_sl_hit = 0
        self.ce_sl_type = ''

        self.pe_strike = sel['pe_strike']
        self.pe_sym = sel['pe_sym']
        self.pe_token = sel['pe_token']
        self.pe_pos = 1
        self.pe_entry_price = round(pe_ent, 2)
        self.pe_sl_price = round(pe_ent * self.stop_mult, 2)
        self.pe_last_px = sel['pe_ask']
        self.pe_realized_pnl = 0.0
        self.pe_sl_hit = 0
        self.pe_sl_type = ''

        self.state = 'IN_TRADE'
        self.token_mgr.acquire([self.ce_token, self.pe_token])

        strad_sum = self.ce_entry_price + self.pe_entry_price
        self.logger.banner(
            self.tag, 'ENTRY',
            f"SELL STRADDLE ATM:{self.atm_strike} | CE {self.ce_strike} (SL:{self.ce_sl_price:.2f}) + "
            f"PE {self.pe_strike} (SL:{self.pe_sl_price:.2f}) | {px_lbl} | Sum:{strad_sum:.2f} | "
            f"Lots:{lots} (Qty:{qty}) | Spot:{spot_px:,.2f}",
            style='profit',
        )

        ts_s = now_naive.strftime('%Y-%m-%d %H:%M:%S')
        append_csv_row(self.tradebook_path, TRADEBOOK_HEADER, [
            ts_s, self.cadence, exec_lbl, self.symbol, self.active_exp_str, self.dte,
            self.t_eff_1015, 'CE', 'SELL', self.ce_strike, lots, qty,
            self.ce_entry_price, 0.0, self.ce_sl_price, '', '', 0.0, 0.0, 0.0, 'OPEN_CE',
        ])
        append_csv_row(self.tradebook_path, TRADEBOOK_HEADER, [
            ts_s, self.cadence, exec_lbl, self.symbol, self.active_exp_str, self.dte,
            self.t_eff_1015, 'PE', 'SELL', self.pe_strike, lots, qty,
            self.pe_entry_price, 0.0, self.pe_sl_price, '', '', 0.0, 0.0, 0.0, 'OPEN_PE',
        ])
        return True

    # ---- Close Single Leg (Live Chasing LIMIT / Paper Batched Ask) ----
    def _close_leg(self, leg, reason, trig_px, sl_type, now_naive, paper_ask_override=None):
        is_ce = (leg == 'CE')
        sym = self.ce_sym if is_ce else self.pe_sym
        tok = self.ce_token if is_ce else self.pe_token
        strike = self.ce_strike if is_ce else self.pe_strike
        ent_px = self.ce_entry_price if is_ce else self.pe_entry_price
        sl_px = self.ce_sl_price if is_ce else self.pe_sl_price
        fallback_px = self.ce_last_px if is_ce else self.pe_last_px
        ref_px = trig_px if _valid_px(trig_px) else fallback_px

        if self.live_mode == 1:
            if tok and sym:
                refreshed = self.token_mgr.tick_client.refresh_if_stale(
                    self.kite, {tok: f"{self.exchange}:{sym}"}, max_age=5.0, cooldown=0.0,
                    warn_cb=lambda m: self.logger.sys('WARN', m, style='loss'),
                )
                if tok in refreshed:
                    ref_px = refreshed[tok]
            ok, oid, fill_px, _ = place_live_order(
                self.kite, self.exchange, sym, self.qty, 'BUY',
                ref_ltp=ref_px, logger=self.logger, eng_tag=self.tag, is_exit=True,
            )
            exit_px = fill_px if (ok and _valid_px(fill_px)) else ref_px
            px_info = f"Trig:{ref_px:.2f} Fill:{exit_px:.2f} (Ord:{oid})"
        else:
            if _valid_px(paper_ask_override):
                exit_px = paper_ask_override
            else:
                quotes = fetch_quotes_batched(self.kite, self.exchange, [sym])
                q = quotes.get(sym)
                if q and _valid_px(q[1]):
                    exit_px = q[1]
                elif q and _valid_px(q[2]):
                    exit_px = q[2]
                else:
                    exit_px = ref_px
            px_info = f"Trig:{ref_px:.2f} Ask:{exit_px:.2f}"

        net_pnl, chg = self._leg_net_pnl(ent_px, exit_px)
        net_pnl = round(net_pnl, 2)
        exit_px = round(exit_px, 2)

        if is_ce:
            self.ce_pos = 2
            self.ce_exit_price = exit_px
            self.ce_realized_pnl = net_pnl
            if sl_type:
                self.ce_sl_hit = 1
                self.ce_sl_type = sl_type
            other_pnl = self.pe_realized_pnl if self.pe_pos == 2 else (
                self._leg_net_pnl_fast(self.pe_entry_price, self.pe_last_px) if self.pe_pos == 1 and self.pe_last_px > 0.0 else 0.0
            )
        else:
            self.pe_pos = 2
            self.pe_exit_price = exit_px
            self.pe_realized_pnl = net_pnl
            if sl_type:
                self.pe_sl_hit = 1
                self.pe_sl_type = sl_type
            other_pnl = self.ce_realized_pnl if self.ce_pos == 2 else (
                self._leg_net_pnl_fast(self.ce_entry_price, self.ce_last_px) if self.ce_pos == 1 and self.ce_last_px > 0.0 else 0.0
            )

        self.token_mgr.release([tok])
        comb_pnl = round(net_pnl + other_pnl, 2)
        style = 'profit' if net_pnl >= 0.0 else 'loss'
        sl_lbl = f" [{sl_type}]" if sl_type else ""
        self.logger.banner(
            self.tag, f"{leg}_EXIT",
            f"{reason}{sl_lbl} | {leg} {strike} | {px_info} | SL:{sl_px:.2f} | "
            f"Chg:{chg:.2f} | LegNet:{net_pnl:+,.2f} | Comb:{comb_pnl:+,.2f}",
            style=style,
        )

        append_csv_row(self.tradebook_path, TRADEBOOK_HEADER, [
            now_naive.strftime('%Y-%m-%d %H:%M:%S'), self.cadence,
            'LIVE' if self.live_mode == 1 else 'PAPER',
            self.symbol, self.active_exp_str, self.dte, self.t_eff_1015,
            leg, 'BUY', strike, self.lots, self.qty,
            ent_px, exit_px, sl_px, sl_type, reason,
            chg, net_pnl, comb_pnl, f"CLOSE_{leg}",
        ])
        return net_pnl

    # ---- Simultaneous Dual-Leg Exit (Risk-First Order) ----
    def _close_remaining_legs(self, reason, ce_px, pe_px, ce_sl_type, pe_sl_type, now_naive):
        open_legs = []
        if self.ce_pos == 1:
            ce_p = ce_px if ce_px > 0.0 else self.ce_last_px
            open_legs.append(('CE', ce_p, ce_sl_type, self._leg_net_pnl_fast(self.ce_entry_price, ce_p)))
        if self.pe_pos == 1:
            pe_p = pe_px if pe_px > 0.0 else self.pe_last_px
            open_legs.append(('PE', pe_p, pe_sl_type, self._leg_net_pnl_fast(self.pe_entry_price, pe_p)))

        if not open_legs:
            return

        # Risk-first: exit worse-PnL leg first so adverse exposure drops fastest
        open_legs.sort(key=lambda item: item[3])

        # Paper mode: single batched quote call for both legs if both are open
        paper_asks = {}
        if self.live_mode == 0 and len(open_legs) == 2:
            qmap = fetch_quotes_batched(self.kite, self.exchange, [self.ce_sym, self.pe_sym])
            q_ce = qmap.get(self.ce_sym)
            q_pe = qmap.get(self.pe_sym)
            if q_ce:
                paper_asks['CE'] = q_ce[1] if _valid_px(q_ce[1]) else q_ce[2]
            if q_pe:
                paper_asks['PE'] = q_pe[1] if _valid_px(q_pe[1]) else q_pe[2]

        for leg, l_px, l_sl_type, _ in open_legs:
            self._close_leg(leg, reason, l_px, l_sl_type, now_naive, paper_ask_override=paper_asks.get(leg))

    # ---- Hot-Path Monitoring Tick (Zero Allocations) ----
    def on_monitor_tick(self, now_naive, now_sec, ce_ltp, pe_ltp, session_meta):
        if self.state != 'IN_TRADE':
            return False

        if self.ce_pos == 1 and ce_ltp > 0.0:
            self.ce_last_px = ce_ltp
        if self.pe_pos == 1 and pe_ltp > 0.0:
            self.pe_last_px = pe_ltp

        # Skip exit checks on exact entry second (matches backtest entry-bar handling)
        if self.entry_ts is not None and now_naive <= self.entry_ts and now_sec < self.exit_sec:
            return False

        # Compute live net PnL across both legs
        ce_pnl = (
            self._leg_net_pnl_fast(self.ce_entry_price, self.ce_last_px)
            if (self.ce_pos == 1 and self.ce_last_px > 0.0)
            else self.ce_realized_pnl
        )
        pe_pnl = (
            self._leg_net_pnl_fast(self.pe_entry_price, self.pe_last_px)
            if (self.pe_pos == 1 and self.pe_last_px > 0.0)
            else self.pe_realized_pnl
        )
        total_pnl = ce_pnl + pe_pnl

        # CHECK 1 (Highest Precedence): Hard -1% Daily MTM Kill-Switch OR Time Exit
        has_live_tick = (
            (self.ce_pos == 1 and ce_ltp > 0.0)
            or (self.pe_pos == 1 and pe_ltp > 0.0)
        )
        hit_risk_cap = self.use_daily_risk_cap and has_live_tick and (total_pnl <= -self.max_daily_risk)
        hit_time_exit = (now_sec >= self.exit_sec)

        if hit_risk_cap or hit_time_exit:
            reason = 'Daily_Risk_Cap_1pct' if hit_risk_cap else 'Time_Exit'
            self.exit_reason = reason
            self._close_remaining_legs(reason, ce_ltp, pe_ltp, '', '', now_naive)
            self.finish_day(session_meta)
            return True

        # CHECK 2: Independent Per-Leg Stop-Losses (+ Optional Move Surviving Leg to Cost)
        ce_trig = (self.ce_pos == 1) and (ce_ltp > 0.0) and (ce_ltp >= self.ce_sl_price)
        pe_trig = (self.pe_pos == 1) and (pe_ltp > 0.0) and (pe_ltp >= self.pe_sl_price)

        if not ce_trig and not pe_trig:
            return False

        ce_slt = ''
        pe_slt = ''
        if ce_trig:
            ce_slt = (
                'Cost_SL'
                if (self.move_sl_to_cost and self.pe_sl_hit == 1 and self.ce_sl_price <= self.ce_entry_price + 1e-9)
                else 'Init_SL'
            )
        if pe_trig:
            pe_slt = (
                'Cost_SL'
                if (self.move_sl_to_cost and self.ce_sl_hit == 1 and self.pe_sl_price <= self.pe_entry_price + 1e-9)
                else 'Init_SL'
            )

        if ce_trig and pe_trig:
            self._close_remaining_legs('Both_Legs_SL', ce_ltp, pe_ltp, ce_slt, pe_slt, now_naive)
        elif ce_trig:
            self._close_leg('CE', ce_slt, ce_ltp, ce_slt, now_naive)
            if self.move_sl_to_cost and self.pe_pos == 1:
                new_pe_sl = min(self.pe_sl_price, self.pe_entry_price)
                if new_pe_sl < self.pe_sl_price:
                    self.pe_sl_price = round(new_pe_sl, 2)
                    self.logger.signal(
                        self.tag, 'SL_TRAIL',
                        f"PE_TRAIL_COST | Surviving PE {self.pe_strike} SL -> {self.pe_sl_price:.2f} (Entry Cost, next tick)",
                    )
        else:
            self._close_leg('PE', pe_slt, pe_ltp, pe_slt, now_naive)
            if self.move_sl_to_cost and self.ce_pos == 1:
                new_ce_sl = min(self.ce_sl_price, self.ce_entry_price)
                if new_ce_sl < self.ce_sl_price:
                    self.ce_sl_price = round(new_ce_sl, 2)
                    self.logger.signal(
                        self.tag, 'SL_TRAIL',
                        f"CE_TRAIL_COST | Surviving CE {self.ce_strike} SL -> {self.ce_sl_price:.2f} (Entry Cost, next tick)",
                    )

        # If both legs are now closed, finish the day immediately
        if self.ce_pos == 2 and self.pe_pos == 2:
            if self.ce_sl_type == 'Cost_SL' or self.pe_sl_type == 'Cost_SL':
                self.exit_reason = 'Leg1_SL_Leg2_Cost'
            else:
                self.exit_reason = 'Both_Legs_SL'
            self.finish_day(session_meta)

        return True

    # ---- Finish Day & Append Daily PnL CSV (Trades AND Skips) ----
    def finish_day(self, session_meta, skip_reason=None):
        self.state = 'DONE_FOR_DAY'
        if skip_reason:
            self.exit_reason = skip_reason
        if self.summary_written:
            return
        self.summary_written = True

        ce_net = round(self.ce_realized_pnl, 2)
        pe_net = round(self.pe_realized_pnl, 2)
        final_net = round(ce_net + pe_net, 2)
        pts = round(final_net / self.qty, 2) if self.qty > 0 else 0.0

        or60 = session_meta.get('or60_pct')
        atr14 = session_meta.get('atr14_prev_pct')
        ratio = session_meta.get('or_ratio')

        self.logger.event(
            self.tag, 'DAY_SUM',
            f"{self.symbol:<8} | Reason:{self.exit_reason} | Lots:{self.lots} | "
            f"CE:{ce_net:+,.2f} | PE:{pe_net:+,.2f} | Final:{final_net:+,.2f} ({pts:+.2f} pts) | "
            f"CSV:{os.path.basename(self.daily_pnl_path)}",
            style='header' if skip_reason else ('profit' if final_net >= 0.0 else 'loss'),
        )

        append_csv_row(self.daily_pnl_path, DAILY_PNL_HEADER, [
            self.today_str, self.cadence,
            'LIVE' if self.live_mode == 1 else 'PAPER',
            self.symbol, self.active_exp_str, self.dte, self.t_eff_1015,
            round(or60, 3) if or60 is not None else '',
            round(atr14, 3) if atr14 is not None else '',
            round(ratio, 3) if ratio is not None else '',
            self.lots, self.qty, self.atm_strike, self.ce_strike, self.pe_strike,
            self.ce_entry_price, self.pe_entry_price,
            self.ce_sl_hit, self.pe_sl_hit, self.ce_sl_type, self.pe_sl_type,
            self.exit_reason, ce_net, pe_net, final_net, pts,
        ])

    # ---- Throttled 1-Minute Heartbeat Log (:00s) ----
    def log_minute_heartbeat(self, spot_ltp, now_ist):
        if self.state != 'IN_TRADE':
            return
        if self.ce_pos == 1:
            ce_p = self.ce_last_px
            ce_net = self._leg_net_pnl_fast(self.ce_entry_price, ce_p) if ce_p > 0.0 else 0.0
            ce_s = f"CE {self.ce_strike}: {ce_p:.2f}/{self.ce_sl_price:.2f} ({ce_net:+,.0f})"
        else:
            ce_net = self.ce_realized_pnl
            ce_s = f"CE {self.ce_strike}: [{self.ce_sl_type or 'CLOSED'}:{ce_net:+,.0f}]"

        if self.pe_pos == 1:
            pe_p = self.pe_last_px
            pe_net = self._leg_net_pnl_fast(self.pe_entry_price, pe_p) if pe_p > 0.0 else 0.0
            pe_s = f"PE {self.pe_strike}: {pe_p:.2f}/{self.pe_sl_price:.2f} ({pe_net:+,.0f})"
        else:
            pe_net = self.pe_realized_pnl
            pe_s = f"PE {self.pe_strike}: [{self.pe_sl_type or 'CLOSED'}:{pe_net:+,.0f}]"

        tot = ce_net + pe_net
        cap_s = f" | Cap:-{self.max_daily_risk:,.0f}" if self.use_daily_risk_cap else ""
        self.logger.heartbeat(
            self.tag, 'MONITOR',
            f"Spot:{spot_ltp:,.2f} | {ce_s} | {pe_s} | Net:{tot:+,.2f}{cap_s}",
            ts=now_ist,
        )


# ─────────────────────────────────────────────────────────────────────────────
# 12. ATOMIC INTRADAY JSON STATE & DUAL-LEG BROKER RECONCILIATION
# ─────────────────────────────────────────────────────────────────────────────
def save_intraday_state(json_mod, state_path, session_meta, engines):
    payload = {
        'date': session_meta['date'],
        'symbol': session_meta['symbol'],
        'active_exp_str': session_meta['active_exp_str'],
        'dte': session_meta['dte'],
        'ext_days': session_meta['ext_days'],
        't_eff_1015': session_meta['t_eff_1015'],
        'atr14_prev_pct': session_meta['atr14_prev_pct'],
        'or60_pct': session_meta['or60_pct'],
        'or_ratio': session_meta['or_ratio'],
        'or_checked': session_meta['or_checked'],
        'entry_attempted': session_meta['entry_attempted'],
        'engines': {eng.cadence: eng.to_dict() for eng in engines},
    }
    tmp_path = state_path + '.tmp'
    with open(tmp_path, mode='w', encoding='utf-8') as f:
        json_mod.dump(payload, f, indent=2)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp_path, state_path)


def _lookup_broker_mis_row(positions_data, tradingsymbol):
    for bucket in ('net', 'day'):
        for row in positions_data.get(bucket, ()):
            if row.get('tradingsymbol') == tradingsymbol and row.get('product', 'MIS') == 'MIS':
                return row
    return None


def reconcile_live_engine_with_broker(kite, eng, session_meta, logger):
    """
    On mid-day Docker restart, verifies both CE and PE independently against
    kite.positions(). Handles both-open, single-leg-externally-flat (applying
    move_sl_to_cost to survivor if enabled), and both-flat cases cleanly.
    """
    if eng.live_mode != 1 or eng.state != 'IN_TRADE':
        return False

    positions_data = None
    for _ in range(4):
        try:
            positions_data = kite.positions()
            if positions_data is not None:
                break
        except Exception:
            time.sleep(0.4)

    if positions_data is None:
        logger.event(eng.tag, 'WARN', "Broker reconciliation failed (API unreachable); keeping IN_TRADE", style='loss')
        return False

    changed = False
    for leg in ('CE', 'PE'):
        is_ce = (leg == 'CE')
        pos_flag = eng.ce_pos if is_ce else eng.pe_pos
        if pos_flag != 1:
            continue
        sym = eng.ce_sym if is_ce else eng.pe_sym
        tok = eng.ce_token if is_ce else eng.pe_token
        ent_px = eng.ce_entry_price if is_ce else eng.pe_entry_price
        sl_px = eng.ce_sl_price if is_ce else eng.pe_sl_price

        row = _lookup_broker_mis_row(positions_data, sym)
        net_qty = int(row.get('quantity', 0)) if row else 0

        if net_qty == 0:
            # Estimate realized PnL from broker average buy_price if available
            est_pnl = 0.0
            est_exit = 0.0
            if row:
                b_px = float(row.get('buy_price') or 0.0)
                if _valid_px(b_px):
                    est_exit = round(b_px, 2)
                    est_pnl = round(eng._leg_net_pnl_fast(ent_px, b_px), 2)
                else:
                    est_pnl = round(float(row.get('pnl') or 0.0), 2)

            if is_ce:
                eng.ce_pos = 2
                eng.ce_exit_price = est_exit
                eng.ce_realized_pnl = est_pnl
                eng.ce_sl_hit = 1
                eng.ce_sl_type = 'External_Flat'
            else:
                eng.pe_pos = 2
                eng.pe_exit_price = est_exit
                eng.pe_realized_pnl = est_pnl
                eng.pe_sl_hit = 1
                eng.pe_sl_type = 'External_Flat'

            eng.token_mgr.release([tok])
            changed = True
            logger.event(
                eng.tag, 'RECON_FL',
                f"Broker FLAT for {leg} {sym} -> Marked closed (EstExit:{est_exit:.2f}, EstNet:{est_pnl:+,.2f})",
                style='loss',
            )
        else:
            qty_warn = f" (WARN expected -{eng.qty})" if net_qty != -eng.qty else ""
            logger.event(
                eng.tag, 'RECON_OK',
                f"Broker confirmed {leg} {sym} net qty {net_qty:+d}{qty_warn} | Active SL:{sl_px:.2f}",
                style='profit',
            )

    # Apply move_sl_to_cost if one leg reconciled flat and survivor is still open
    if changed and eng.move_sl_to_cost:
        if eng.ce_pos == 2 and eng.pe_pos == 1 and eng.pe_entry_price < eng.pe_sl_price:
            eng.pe_sl_price = round(eng.pe_entry_price, 2)
            logger.signal(eng.tag, 'SL_TRAIL', f"Post-reconcile PE {eng.pe_strike} SL -> {eng.pe_sl_price:.2f} (Cost)")
        elif eng.pe_pos == 2 and eng.ce_pos == 1 and eng.ce_entry_price < eng.ce_sl_price:
            eng.ce_sl_price = round(eng.ce_entry_price, 2)
            logger.signal(eng.tag, 'SL_TRAIL', f"Post-reconcile CE {eng.ce_strike} SL -> {eng.ce_sl_price:.2f} (Cost)")

    if eng.ce_pos == 2 and eng.pe_pos == 2:
        eng.exit_reason = 'Reconciled_Flat'
        eng.finish_day(session_meta)
        changed = True

    return changed


# ─────────────────────────────────────────────────────────────────────────────
# 13. LIVE TRADING WORKER PROCESS
# ─────────────────────────────────────────────────────────────────────────────
def run_trading_worker():
    # Lazy-load networking and JSON libraries inside --worker only
    import json
    from kiteconnect import KiteConnect
    from redis_tick_client import RedisTickClient

    now_ist = datetime.now(IST)
    today_date = now_ist.date()
    today_str = today_date.strftime('%Y-%m-%d')

    if today_date.isoweekday() in (6, 7):
        print("[SUPERVISOR] Weekend detected. Terminating worker.", flush=True)
        return

    results_dir = os.path.join(GD_PATH, RESULTS_FOLDER)
    os.makedirs(results_dir, exist_ok=True)
    log_path = os.path.join(results_dir, f"ib_straddle_live_{today_str}.log") if CONFIG.get('log_to_file', True) else None
    state_path = os.path.join(results_dir, "intraday_state.json")
    logger = DozzleLogger(use_ansi=CONFIG.get('use_ansi_colors', True), log_file_path=log_path)

    try:
        day_cfg = resolve_day_config(CONFIG, today_date)
        holiday_set = parse_holiday_set(day_cfg)

        # Fast Holiday Check (configured NSE calendar -> exit cleanly, no CSV row)
        if today_date in holiday_set:
            logger.sys('HOLIDAY', f"{today_str} ({today_date.strftime('%a')}) is in EXCHANGE_HOLIDAYS. Exiting.", style='header')
            return

        mon_mode, cadence_pairs = resolve_active_cadences(day_cfg)
        symbol = day_cfg['symbol']
        if symbol not in INSTRUMENT_SPECS:
            raise ValueError(f"Unsupported symbol {symbol!r}. Configured: {list(INSTRUMENT_SPECS.keys())}")
        spec = INSTRUMENT_SPECS[symbol]

        with open(os.path.join(CONFIG_PATH, 'auth.txt'), mode='r', encoding='utf-8') as f:
            auth_parts = f.read().strip().split(',')
        api_key, access_token = auth_parts[0].strip(), auth_parts[1].strip()

        kite = KiteConnect(api_key=api_key)
        kite.set_access_token(access_token)

        # ---- Check Same-Day Intraday State (Mid-Day Docker Restart Resume) ----
        saved_state = None
        if os.path.exists(state_path):
            try:
                with open(state_path, mode='r', encoding='utf-8') as sf:
                    cand = json.load(sf)
                if cand.get('date') == today_str:
                    saved_state = cand
            except Exception as exc:
                logger.sys('WARN', f"Ignoring unreadable intraday_state.json: {exc}", style='loss')

        inst_csv_path = os.path.join(GD_PATH, 'instrument_tokens.csv')
        entry_t = datetime.strptime(day_cfg['entry_time'], '%H:%M').time()
        entry_dt = datetime.combine(today_date, entry_t)
        entry_trigger_dt = entry_dt + timedelta(seconds=CANDLE_FETCH_BUFFER_SECONDS)
        entry_grace_dt = entry_dt + timedelta(minutes=int(day_cfg.get('entry_grace_minutes', 5)))
        holiday_check_dt = datetime(today_date.year, today_date.month, today_date.day, 9, 20, CANDLE_FETCH_BUFFER_SECONDS)
        exit_sec = hhmm_to_sec(day_cfg['exit_time'])

        if saved_state is not None:
            active_exp_str = saved_state['active_exp_str']
            dte_val = int(saved_state['dte'])
            ext_days = int(saved_state.get('ext_days', 0))
            t_eff_1015 = float(saved_state['t_eff_1015'])
            atr14_prev_pct = saved_state.get('atr14_prev_pct')
            or60_pct = saved_state.get('or60_pct')
            or_ratio = saved_state.get('or_ratio')
            or_checked = bool(saved_state.get('or_checked', False))
            entry_attempted = bool(saved_state.get('entry_attempted', False))
        else:
            exp_info = scan_active_expiry(
                inst_csv_path, spec['sym'], f"{spec['exchange']}-OPT", today_date, holiday_set
            )
            if exp_info is None:
                logger.sys('WARN', f"No active expiry found for {symbol} in {inst_csv_path}. Exiting.", style='loss')
                return

            active_exp_str = exp_info['expiry_str']
            dte_val = exp_info['dte']
            ext_days = exp_info['ext_days']
            t_eff_1015 = exp_info['t_eff_1015']
            atr14_prev_pct = None
            or60_pct = None
            or_ratio = None
            or_checked = False
            entry_attempted = False

        session_meta = {
            'date': today_str,
            'symbol': symbol,
            'active_exp_str': active_exp_str,
            'dte': dte_val,
            'ext_days': ext_days,
            't_eff_1015': t_eff_1015,
            'atr14_prev_pct': atr14_prev_pct,
            'or60_pct': or60_pct,
            'or_ratio': or_ratio,
            'or_checked': or_checked,
            'entry_attempted': entry_attempted,
        }

        # Instantiate engines (LIVE-first); attach token_mgr once Redis starts
        engines = [
            StraddleEngine(
                cadence=cad, live_mode=lm, symbol=symbol, today_str=today_str,
                active_exp_str=active_exp_str, dte=dte_val, t_eff_1015=t_eff_1015,
                cfg=day_cfg, kite=kite, token_mgr=None, logger=logger,
                results_dir=results_dir,
            )
            for cad, lm in cadence_pairs
        ]

        if saved_state is not None:
            saved_engines = saved_state.get('engines', {})
            for eng in engines:
                if eng.cadence in saved_engines:
                    eng.load_from_dict(saved_engines[eng.cadence])
            if all(e.state == 'DONE_FOR_DAY' for e in engines):
                logger.sys('DONE', f"Resumed {today_str}: all active engines already DONE_FOR_DAY. Exiting.", style='header')
                return

        # ---- Print Startup Banner ----
        mode_desc = ", ".join(f"{c.upper()}={'LIVE' if lm == 1 else 'PPR'}" for c, lm in cadence_pairs)
        max_risk = float(day_cfg['capital']) * (float(day_cfg['max_daily_risk_pct']) / 100.0)
        logger.sep('=')
        logger.sys(
            'DAY_INIT',
            f"{symbol:<8} ({today_date.strftime('%a')}) | Exp:{active_exp_str} ({dte_val}DTE, T_eff:{t_eff_1015:.2f}) | "
            f"Mode:{mon_mode} ({mode_desc})",
        )
        logger.sys(
            'CONFIG',
            f"Entry:{day_cfg['entry_time']} (+{day_cfg['entry_grace_minutes']}m grace) | Exit:{day_cfg['exit_time']} | "
            f"Cap:Rs.{day_cfg['capital']:,.0f} (1%={max_risk:,.0f}) | SL:{day_cfg['stop_percent']:.0f}% | "
            f"MoveCost:{'ON' if day_cfg['move_sl_to_cost'] else 'OFF'} | RiskCap:{'ON' if day_cfg['use_daily_risk_cap'] else 'OFF'} | "
            f"DTE_Mode:{day_cfg['dte_filter_mode']} | OR_Gate:{'ON (<' + str(day_cfg['or_atr_threshold']) + ')' if day_cfg['use_or_regime_gate'] else 'OFF'}",
        )

        # ---- Pre-Market / Startup Skips (No 09:20 Wait Needed; Append 0.00 PnL Row) ----
        if not entry_attempted:
            skip_reason = None
            if day_cfg.get('_day_skip', False):
                skip_reason = 'SKIP_DAY_OVERRIDE'
            else:
                dte_mode = str(day_cfg.get('dte_filter_mode', 'all')).strip().lower()
                if dte_mode == 'max_dte' and dte_val > int(day_cfg['max_dte']):
                    skip_reason = f"SKIP_DTE ({dte_val}>{day_cfg['max_dte']})"
                elif dte_mode == 'teff' and t_eff_1015 > float(day_cfg['teff_max_threshold']):
                    skip_reason = f"SKIP_TEFF ({t_eff_1015:.2f}>{day_cfg['teff_max_threshold']})"

            if skip_reason is not None:
                logger.sys('DAY_SKIP', f"{today_str} | {skip_reason} -> Writing 0.00 PnL row & exiting.", style='header')
                for eng in engines:
                    eng.finish_day(session_meta, skip_reason=skip_reason)
                save_intraday_state(json, state_path, session_meta, engines)
                return

            # Late Fresh-Start Guard (refuse fresh entries past entry_time + grace window)
            now_naive = datetime.now(IST).replace(tzinfo=None)
            if now_naive > entry_grace_dt:
                logger.sys(
                    'LATE_SKIP',
                    f"Fresh start at {now_naive.strftime('%H:%M:%S')} > {entry_grace_dt.strftime('%H:%M:%S')} grace cutoff -> "
                    f"Refusing late entry. Exiting without trading.",
                    style='loss',
                )
                return

        # ---- Fetch Causal ATR14_prev% Once (If Not Already Saved) ----
        if session_meta['atr14_prev_pct'] is None and not entry_attempted:
            atr_pct, prev_c, n_used = fetch_causal_atr14_prev(
                kite, spec['instrument_token'], today_date, atr_period=int(day_cfg['atr_period'])
            )
            session_meta['atr14_prev_pct'] = atr_pct
            if atr_pct is not None:
                logger.sys('ATR_LOCK', f"Causal ATR{n_used}_prev: {atr_pct:.3f}% (PrevClose: {prev_c:,.2f})", style='plain')
            else:
                logger.sys('WARN', "Could not compute ATR14_prev%; OR regime gate will pass by default.", style='loss')
            save_intraday_state(json, state_path, session_meta, engines)

        # ---- Mid-Day Resume Path (Straddle Already Entered) ----
        if entry_attempted:
            tick_client = RedisTickClient(live_market_data, tick_lock)
            tick_client.start()
            token_mgr = TokenSubscriptionManager(tick_client)
            token_mgr.acquire([spec['instrument_token']])
            for eng in engines:
                eng.token_mgr = token_mgr
                if eng.ce_pos == 1:
                    token_mgr.acquire([eng.ce_token])
                if eng.pe_pos == 1:
                    token_mgr.acquire([eng.pe_token])

            logger.sys('RESUME', f"Loaded intraday_state.json ({today_str}) | Skipping options_map load.", style='signal')
            recon_dirty = False
            for eng in engines:
                if eng.live_mode == 1 and eng.state == 'IN_TRADE':
                    if reconcile_live_engine_with_broker(kite, eng, session_meta, logger):
                        recon_dirty = True
                elif eng.state == 'IN_TRADE':
                    logger.event(
                        eng.tag, 'RESUMED',
                        f"IN_TRADE | CE:{eng.ce_strike}({'OPEN' if eng.ce_pos == 1 else 'CLOSED'}) | "
                        f"PE:{eng.pe_strike}({'OPEN' if eng.pe_pos == 1 else 'CLOSED'})",
                        style='signal',
                    )
            if recon_dirty:
                save_intraday_state(json, state_path, session_meta, engines)
            if all(e.state == 'DONE_FOR_DAY' for e in engines):
                logger.sys('DONE', "All active engines finished during broker reconciliation. Exiting.", style='header')
                return

        else:
            # ---- Step A: Exchange Holiday Guard at 09:20:05 IST ----
            now_naive = datetime.now(IST).replace(tzinfo=None)
            if now_naive < holiday_check_dt:
                wait_s = (holiday_check_dt - now_naive).total_seconds()
                logger.sys('STANDBY', f"Waiting {wait_s:.0f}s until {holiday_check_dt.strftime('%H:%M:%S')} IST for holiday check...", style='plain')
                sleep_until_ist(holiday_check_dt)

            is_open, o_px, c_px = verify_market_open_today(kite, spec['instrument_token'], today_date)
            if not is_open:
                logger.sys('HOLIDAY', f"No 09:15 spot candle returned for {today_str} -> Unlisted exchange holiday. Exiting.", style='header')
                return
            logger.sys(
                'MKT_OPEN',
                f"Verified 09:15 session (O:{o_px:,.2f} C:{c_px:,.2f}) | Standing by until {entry_trigger_dt.strftime('%H:%M:%S')} IST...",
                style='plain',
            )

            # ---- Step B: Warm Redis 10s Before Entry, Then Compute OR_60m & Regime Gate at 10:15:05 ----
            redis_warm_dt = entry_dt - timedelta(seconds=10)
            if datetime.now(IST).replace(tzinfo=None) < redis_warm_dt:
                sleep_until_ist(redis_warm_dt)

            tick_client = RedisTickClient(live_market_data, tick_lock)
            tick_client.start()
            token_mgr = TokenSubscriptionManager(tick_client)
            token_mgr.acquire([spec['instrument_token']])
            for eng in engines:
                eng.token_mgr = token_mgr

            if datetime.now(IST).replace(tzinfo=None) < entry_trigger_dt:
                sleep_until_ist(entry_trigger_dt)

            or_stats = fetch_or60_stats(kite, spec['instrument_token'], today_date, day_cfg['entry_time'])
            if or_stats is None:
                logger.sys('WARN', "Missing 09:15-10:14 1m spot candles -> Cannot evaluate OR_60m. Exiting.", style='loss')
                return

            or60_pct, or_open, or_hi, or_lo, last_1m_close, n_or_bars, last_1m_dt = or_stats
            atr14_prev_pct = session_meta['atr14_prev_pct']
            or_ratio = (or60_pct / atr14_prev_pct) if (atr14_prev_pct is not None and atr14_prev_pct > 0.0) else None

            session_meta['or60_pct'] = or60_pct
            session_meta['or_ratio'] = or_ratio
            session_meta['or_checked'] = True

            is_expansion = (
                bool(day_cfg.get('use_or_regime_gate', True))
                and (or_ratio is not None)
                and (or_ratio >= float(day_cfg['or_atr_threshold']))
            )
            verdict = "CASH_SKIP (EXPANSION DAY)" if is_expansion else "PASS -> ENTER STRADDLE"
            ratio_s = f"{or_ratio:.3f}" if or_ratio is not None else "NA"
            atr_s = f"{atr14_prev_pct:.3f}%" if atr14_prev_pct is not None else "NA"
            logger.gate_box(
                f"OR_60M REGIME GATE @ {datetime.now(IST).strftime('%H:%M:%S')} IST",
                [
                    f"Bars: {n_or_bars} (Last:{last_1m_dt.strftime('%H:%M')}) | Open:{or_open:,.2f} | High:{or_hi:,.2f} | Low:{or_lo:,.2f}",
                    f"OR_60m%: {or60_pct:.3f}% | ATR14_prev%: {atr_s} | Ratio: {ratio_s} (Thresh: < {day_cfg['or_atr_threshold']}) -> {verdict}",
                ],
            )

            if is_expansion:
                for eng in engines:
                    eng.finish_day(session_meta, skip_reason='SKIP_EXPANSION')
                save_intraday_state(json, state_path, session_meta, engines)
                return

            # ---- Step C: Load Single-Expiry Chain, Select Synthetic ATM, Enter, Then Dispose Chain ----
            options_map, active_lot_size = load_expiry_contracts(
                inst_csv_path, spec['sym'], f"{spec['exchange']}-OPT", active_exp_str,
                fallback_lot_size=spec['lot_size'], today_date=today_date, logger=logger,
            )
            runtime_spec = dict(spec)
            runtime_spec['lot_size'] = active_lot_size
            logger.sys('CONFIG', f"Resolved Lot Size for {symbol} ({active_exp_str}): {active_lot_size} (Fallback: {spec['lot_size']})")
            spot_px, _, _ = snapshot_ltps(spec['instrument_token'])
            if spot_px <= 0.0:
                spot_px = last_1m_close

            sel, sel_err = select_atm_straddle_live(kite, spot_px, options_map, runtime_spec, day_cfg)

            # Immediately discard options_map to reclaim RAM before the 5-hour loop
            del options_map
            trim_memory()

            if sel is None:
                logger.sys('WARN', f"ATM Straddle selection failed ({sel_err}) -> Exiting day.", style='loss')
                for eng in engines:
                    eng.finish_day(session_meta, skip_reason=f'SKIP_SEL_{sel_err}')
                save_intraday_state(json, state_path, session_meta, engines)
                return

            now_naive = datetime.now(IST).replace(tzinfo=None, microsecond=0)
            session_meta['entry_attempted'] = True
            for eng in engines:
                eng.enter_straddle(sel, spot_px, session_meta, now_naive)

            del sel
            save_intraday_state(json, state_path, session_meta, engines)
            logger.sep('-', style='header')

        # Freeze all startup / entry objects out of cyclic GC for zero-jitter, minimal-RAM hot loop
        trim_memory()
        if hasattr(gc, 'freeze'):
            gc.freeze()

        # ---- Step D: Wall-Clock Aligned Zero-Allocation Dual-Cadence Loop ----
        spot_tok = spec['instrument_token']
        last_sec_processed = -1
        last_min_processed = -1

        # Pre-cache primary CE/PE tokens (identical across 1s/60s engines)
        ref_ce_tok = next((e.ce_token for e in engines if e.ce_token is not None), None)
        ref_pe_tok = next((e.pe_token for e in engines if e.pe_token is not None), None)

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

            # Single-lock tick read for Spot, CE, PE (with stale-tick REST recovery)
            stale_map = {spot_tok: f"{spec['index_exchange']}:{symbol}"}
            for eng in engines:
                if eng.state == 'IN_TRADE':
                    if eng.ce_pos == 1 and eng.ce_token and eng.ce_sym:
                        stale_map[eng.ce_token] = f"{eng.exchange}:{eng.ce_sym}"
                    if eng.pe_pos == 1 and eng.pe_token and eng.pe_sym:
                        stale_map[eng.pe_token] = f"{eng.exchange}:{eng.pe_sym}"
            tick_client.refresh_if_stale(
                kite, stale_map, max_age=20.0, cooldown=10.0,
                warn_cb=lambda m: logger.sys('WARN', m, style='loss'),
            )
            spot_ltp, ce_ltp, pe_ltp = snapshot_ltps(spot_tok, ref_ce_tok, ref_pe_tok)

            is_minute_boundary = (now_naive.second == 0) and (now_naive.minute != last_min_processed)
            if is_minute_boundary:
                last_min_processed = now_naive.minute

            state_dirty = False
            for eng in engines:
                if eng.state != 'IN_TRADE':
                    continue
                if eng.cadence == '1s' or is_minute_boundary or now_sec >= exit_sec:
                    e_ce_ltp = ce_ltp if eng.ce_token == ref_ce_tok else snapshot_ltps(eng.ce_token)[0]
                    e_pe_ltp = pe_ltp if eng.pe_token == ref_pe_tok else snapshot_ltps(eng.pe_token)[0]
                    if eng.on_monitor_tick(now_naive, now_sec, e_ce_ltp, e_pe_ltp, session_meta):
                        state_dirty = True

            if state_dirty:
                save_intraday_state(json, state_path, session_meta, engines)

            if is_minute_boundary:
                for eng in engines:
                    eng.log_minute_heartbeat(spot_ltp, now_ist)

            if now_sec >= exit_sec:
                for eng in engines:
                    if eng.state != 'DONE_FOR_DAY':
                        eng.finish_day(session_meta, skip_reason='Time_Exit_Guard')
                save_intraday_state(json, state_path, session_meta, engines)
                break

        logger.sep('=')
    finally:
        if hasattr(gc, 'unfreeze'):
            gc.unfreeze()
        logger.close()
        trim_memory()


# ─────────────────────────────────────────────────────────────────────────────
# 14. SUPERVISOR PROCESS (09:00 WAKE-UP + MID-DAY DOCKER RESTART AUTO-LAUNCH)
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
            f"Mid-day restart auto-resume window: {TOKEN_SWAP_TIME}-{CONFIG['exit_time']} IST",
            flush=True,
        )

        try:
            while True:
                now_ist = datetime.now(IST)
                today = now_ist.date()
                now_sec = dt_to_sec(now_ist)
                today_eod_sec = hhmm_to_sec(resolve_day_config(CONFIG, today)['exit_time'])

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
            print("[SUPERVISOR] Termination signal received (Ctrl+C).", flush=True)

        finally:
            if worker_process and worker_process.poll() is None:
                print("[SUPERVISOR] Safely shutting down worker process...", flush=True)
                try:
                    worker_process.terminate()
                    worker_process.wait(timeout=5)
                except Exception:
                    worker_process.kill()
                print("[SUPERVISOR] Worker terminated.", flush=True)
