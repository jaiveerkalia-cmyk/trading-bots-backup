#!/usr/bin/env python3
"""
================================================================================
Live WebSockets Intraday Index Option Engine — v3.1 ORB-TWAP Playbook
================================================================================
PRODUCTION ARCHITECTURE OVERVIEW:
  - Zero-Pandas / Zero-NumPy runtime targeting < 30 MB RSS via glibc mallopt,
    malloc_trim, gc.freeze(), __slots__, fixed IST timezone, and 2-pass
    pre-filtered CSV loading of /app/data/instrument_tokens.csv.
  - Built-in Supervisor / --worker architecture (09:00 IST weekday wake-up +
    automatic mid-day relaunch on Docker container restart between 09:00 and
    EOD, resuming atomically from intraday_state.json with broker reconciliation).
  - Dual-Cadence Engine ('DUAL', '1S_ONLY', '60S_ONLY') inside one worker:
      * 1s Engine  : Evaluates stops, targets, dust exits, and HIGH_LOW spot
                     confirmations every second on RedisTickClient LTP.
      * 60s Engine : Evaluates strictly on :00s minute boundaries (1m parity).
      * Per-day live_mode_1s / live_mode_60s assignment with a hard startup
        guard blocking simultaneous LIVE execution in DUAL mode.
      * LIVE-first execution ordering so paper shadowing adds zero latency.
      * Separate tradebook and daily PnL CSV files per cadence.
  - Exact v3.1 Strategy Parity:
      * Dynamic NIFTY 50 (NFO/NSE) & SENSEX (BFO/BSE) rotation via day_overrides
        with automatic Wed Sensex 0-DTE holiday-shift override (or pure DTE /
        SINGLE_SYMBOL mode).
      * Prior-day India VIX close lock -> LOW / NORMAL / ELEVATED /
        HIGH_THROTTLE / CRISIS (Sit Out or Deep-ITM ~0.75D Crisis Buy).
      * 1-Hour Opening Range (09:15-10:15 IST) & 09:15-anchored expanding TWAP
        maintained in memory with tiny 15-minute delta fetches every 5 minutes.
      * Full state machine: WAIT_B1 -> WAIT_B1_CONFIRM -> IN_TRADE ->
        WAIT_B2_BAR_CLOSE (one-shot TWAP gate) -> WAIT_B2_CONFIRM ->
        WAIT_B3 (red day, non-Fri) -> WAIT_B3_CONFIRM -> DONE_FOR_DAY.
      * Strict exit hierarchy: EOD (15:25) -> Trail Floor / SL -> Fixed Target
        -> Dust Exit -> Intrabar Risk Diagnostic -> BE / Step-Trail Ratchets.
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
# 2. INFRASTRUCTURE PATHS & INSTRUMENT SPECIFICATIONS
# ─────────────────────────────────────────────────────────────────────────────
TOKEN_SWAP_TIME             = "09:00"
CANDLE_FETCH_BUFFER_SECONDS = 5
RESULTS_FOLDER              = "ORB_TWAP_live_results"
GD_PATH                     = "/app/data/"
CONFIG_PATH                 = "/app/config/"
INDIA_VIX_TOKEN             = 264969
INDIA_VIX_QUOTE_SYM         = "NSE:INDIA VIX"

INSTRUMENT_SPECS = {
    'NIFTY 50': {
        'sym': 'NIFTY',             # Underlying name matched in instrument_tokens.csv
        'exchange': 'NFO',          # Derivatives exchange for option quotes and orders
        'index_exchange': 'NSE',    # Cash exchange for the underlying spot index
        'charge_exchange': 'NSE',   # Exchange rate used in commission() (0.03553% txn fee)
        'instrument_token': 256265, # Kite token for NIFTY 50 spot 5m candles and Redis ticks
        'lot_size': 65,             # Fallback contract multiplier (overridden dynamically from instrument_tokens.csv)
        'strike_diff': 50,          # Strike interval in index points
        'sl_2l_b12': 24.5,          # Fallback Hard SL (option pts) for B1/B2 on 2 lots
        'sl_1l_b12': 49.0,          # Fallback Hard SL (option pts) for B1/B2 on 1 lot (VIX 20-35)
        'sl_2l_b3': 22.0,           # Fallback tighter Hard SL (option pts) for B3 on 2 lots
        'sl_1l_b3': 44.0,           # Fallback tighter Hard SL (option pts) for B3 on 1 lot (VIX 20-35)
        'crisis_buy_sl': 49.0,      # Fallback Hard SL (option pts below entry) for VIX > 35 Crisis Buy
        'floor_low_vix': 85.0,      # Fallback min ATM Bid (Rs.) in Low VIX before stepping 1-ITM
        'floor_normal_0dte': 85.0,  # Fallback min ATM Bid (Rs.) in Low/Normal VIX (< 17) before 1-ITM
        'dust_default': 1.0,        # Fallback Dust Exit price (Rs.) to close near-zero shorts early
    },
    'SENSEX': {
        'sym': 'SENSEX',            # Underlying name matched in instrument_tokens.csv
        'exchange': 'BFO',          # Derivatives exchange for option quotes and orders
        'index_exchange': 'BSE',    # Cash exchange for the underlying spot index
        'charge_exchange': 'BSE',   # Exchange rate used in commission() (0.03250% txn fee)
        'instrument_token': 265,    # Kite token for SENSEX spot 5m candles and Redis ticks
        'lot_size': 25,             # Fallback contract multiplier (Jan 2027 BSE standard; overridden dynamically)
        'strike_diff': 100,         # Strike interval in index points
        'sl_2l_b12': 79.5,          # Fallback Hard SL (option pts) for B1/B2 on 2 lots
        'sl_1l_b12': 159.0,         # Fallback Hard SL (option pts) for B1/B2 on 1 lot (VIX 20-35)
        'sl_2l_b3': 71.5,           # Fallback tighter Hard SL (option pts) for B3 on 2 lots
        'sl_1l_b3': 143.0,          # Fallback tighter Hard SL (option pts) for B3 on 1 lot (VIX 20-35)
        'crisis_buy_sl': 159.0,     # Fallback Hard SL (option pts below entry) for VIX > 35 Crisis Buy
        'floor_low_vix': 275.0,     # Fallback min ATM Bid (Rs.) in Low VIX before stepping 1-ITM
        'floor_normal_0dte': 275.0, # Fallback min ATM Bid (Rs.) in Low/Normal VIX (< 17) before 1-ITM
        'dust_default': 3.0,        # Fallback Dust Exit price (Rs.) to close near-zero shorts early
    },
}

_INDEX_ALIASES = {
    'NIFTY': 'NIFTY 50',
    'NIFTY 50': 'NIFTY 50',
    'NIFTY50': 'NIFTY 50',
    'SENSEX': 'SENSEX',
    'BSE SENSEX': 'SENSEX',
}

# ─────────────────────────────────────────────────────────────────────────────
# 3. MASTER LIVE CONFIGURATION (1:1 PARITY WITH v3.1 BACKTEST + DUAL CADENCE)
# ─────────────────────────────────────────────────────────────────────────────
CONFIG = {
    # ---- Monitoring Mode & Default Execution Flags ----
    # 'DUAL'     -> Run 1s and 60s engines simultaneously (separate CSVs)
    # '1S_ONLY'  -> Run only the 1s monitoring engine
    # '60S_ONLY' -> Run only the 60s monitoring engine
    'monitor_mode': 'DUAL',
    'default_live_mode_1s': 0,            # Fallback if omitted in day_overrides (0=Paper, 1=Live)
    'default_live_mode_60s': 0,           # Fallback if omitted in day_overrides (0=Paper, 1=Live)

    # ---- Run Mode & Weekday Schedule (1=Mon .. 5=Fri) ----
    'run_mode': 'ROTATION',               # 'ROTATION' or 'SINGLE_SYMBOL'
    'single_symbol': 'SENSEX',
    'single_symbol_skip_4dte': False,
    'single_symbol_skip_weekdays': [],    # ISO weekdays (1=Mon..5=Fri) if used
    'trade_wed_sensex': False,            # Used only if use_day_overrides=False
    'use_day_overrides': True,
    'day_overrides': {
        # Per-weekday schedule & overrides (1=Mon .. 5=Fri).
        # Safety lock: live_mode_1s and live_mode_60s CANNOT both be 1 in DUAL mode.
        # Any strategy parameter (base_lots, sl_2l_b12, entry_mode, use_breakeven,
        # use_step_trail, use_fixed_target, enable_bullet_3, etc.) may be overridden here.
        1: {  # Monday — Nifty 50 (1-2 DTE)
            'index': 'NIFTY 50',
            'skip': False,
            'live_mode_1s': 0,
            'live_mode_60s': 0,
            'low_normal_atm_floor': 85.0,    # VIX < 17: min ATM Bid (Rs.); if lower, step 1-ITM
            'elevated_strike_rule': 'ATM',   # VIX 17-20: sell ATM (avoids 1-OTM on Nifty)
            'elevated_otm_floor': 0.0,       # VIX 17-20: N/A for ATM rule (0 = no OTM floor)
        },
        2: {  # Tuesday — Sensex (2 DTE)
            'index': 'SENSEX',
            'skip': False,
            'live_mode_1s': 0,
            'live_mode_60s': 0,
            'low_normal_atm_floor': 275.0,   # VIX < 17: min ATM Bid (Rs.); if lower, step 1-ITM
            'elevated_strike_rule': '1OTM',  # VIX 17-20: sell 1-OTM on Sensex
            'elevated_otm_floor': 0.0,       # VIX 17-20: no Bid floor on non-0-DTE (pure 1-OTM)
        },
        3: {  # Wednesday — Sit Out (auto-runs SENSEX 0-DTE if Thu is exchange holiday)
            'index': 'SENSEX',
            'skip': False,
            'live_mode_1s': 0,
            'live_mode_60s': 0,
            'low_normal_atm_floor': 275.0,   # VIX < 17: min ATM Bid (Rs.); if lower, step 1-ITM
            'elevated_strike_rule': '1OTM',  # VIX 17-20: sell 1-OTM on Sensex
            'elevated_otm_floor': 125.0,     # VIX 17-20: min 1-OTM Bid (Rs.) on shifted 0-DTE; else ATM
        },
        4: {  # Thursday — Sensex (0 DTE)
            'index': 'SENSEX',
            'skip': False,
            'live_mode_1s': 0,
            'live_mode_60s': 0,
            'low_normal_atm_floor': 275.0,   # VIX < 17: min ATM Bid (Rs.); if lower, step 1-ITM
            'elevated_strike_rule': '1OTM',  # VIX 17-20: sell 1-OTM on Sensex
            'elevated_otm_floor': 125.0,     # VIX 17-20: min 1-OTM Bid (Rs.) on 0-DTE; else fall back to ATM
        },
        5: {  # Friday — Nifty 50 (1-2 DTE)
            'index': 'NIFTY 50',
            'skip': False,
            'live_mode_1s': 0,
            'live_mode_60s': 0,
            'low_normal_atm_floor': 85.0,    # VIX < 17: min ATM Bid (Rs.); if lower, step 1-ITM
            'elevated_strike_rule': 'ATM',   # VIX 17-20: sell ATM (avoids 1-OTM on Nifty)
            'elevated_otm_floor': 0.0,       # VIX 17-20: N/A for ATM rule (0 = no OTM floor)
        },


    },

    # ---- Capital Base (for Fixed Target % Calculation) & Lot Sizing ----
    'starting_capital': 1000000.0,        # Rs. 10,00,000 base
    'base_lots_nifty': 2,                 # VIX < 20: 2 Lots = 130 qty
    'base_lots_sensex': 2,                # VIX < 20: 2 Lots (qty = 2 * dynamic lot_size)
    'high_vix_lots_nifty': 1,             # VIX 20-35: 1 Lot = 65 qty (0 = sit out)
    'high_vix_lots_sensex': 1,            # VIX 20-35: 1 Lot (qty = 1 * dynamic lot_size; 0 = sit out)
    'crisis_buy_lots_nifty': 1,           # VIX > 35 Crisis Buy lots
    'crisis_buy_lots_sensex': 1,          # VIX > 35 Crisis Buy lots
    'crisis_buy_target_delta': 0.75,      # Deep-ITM target absolute delta

    # ---- Hard SL Distances (Option Points) ----
    'sl_2l_b12_nifty': 24.5,                 # Hard SL (pts above entry) for Nifty B1/B2 on 2 lots
    'sl_2l_b3_nifty': 22.0,                  # Tighter Hard SL (pts) for Nifty B3 on 2 lots
    'crisis_buy_sl_nifty': 49.0,             # Hard SL (pts below entry) for Nifty VIX > 35 Crisis Buy

    'sl_2l_b12_sensex': 79.5,                # Hard SL (pts above entry) for Sensex B1/B2 on 2 lots
    'sl_2l_b3_sensex': 71.5,                 # Tighter Hard SL (pts) for Sensex B3 on 2 lots
    'crisis_buy_sl_sensex': 159.0,           # Hard SL (pts below entry) for Sensex VIX > 35 Crisis Buy
    'high_vix_sl_mult': 2.0,                 # SL multiplier in VIX 20-35 (1L) unless sl_1l_* overridden

    # ---- VIX Regime Thresholds (Prior-Day India VIX Close) ----
    'vix_low_thresh': 12.0,                  # Upper bound for LOW regime (< 12)
    'vix_normal_thresh': 17.0,               # Upper bound for NORMAL regime (12 to < 17)
    'vix_elevated_thresh': 20.0,             # Upper bound for ELEVATED regime (17 to < 20)
    'vix_crisis_thresh': 35.0,               # Upper bound for HIGH_THROTTLE (20 to <= 35); > 35 = CRISIS
    'enable_crisis_buy': True,               # True = Deep-ITM next-week buy at VIX > 35; False = sit out

    # ---- Default Strike & Bid-Floor Rules ----
    'low_normal_strike_rule': 'ATM_OR_1ITM', # Strike rule for VIX < 17 (ATM, stepping 1-ITM below floor)
    'low_normal_atm_floor_nifty': 85.0,      # Min Nifty ATM Bid (Rs.) in VIX < 17 before stepping 1-ITM
    'low_normal_atm_floor_sensex': 275.0,    # Min Sensex ATM Bid (Rs.) in VIX < 17 before stepping 1-ITM
    'elevated_strike_nifty': 'ATM',          # Nifty strike rule in VIX 17-20 (avoids 1-OTM)
    'elevated_strike_sensex': '1OTM',        # Sensex strike rule in VIX 17-20
    'elevated_atm_floor': 0.0,               # Optional ATM Bid floor (Rs.) if elevated rule is ATM_OR_1ITM
    'elevated_otm_floor_sensex_0dte': 125.0, # Min Sensex 0-DTE 1-OTM Bid (Rs.) in VIX 17-20; else ATM
    'elevated_otm_floor_sensex_nondte': 0.0, # Min Sensex non-0-DTE 1-OTM Bid (Rs.) in VIX 17-20 (0 = none)
    'high_vix_strike_rule': 'ATM',           # Strike rule in VIX 20-35 ('ATM', 'ATM_OR_1ITM', or '1OTM')
    'high_vix_atm_floor': 0.0,               # Optional ATM Bid floor (Rs.) in VIX 20-35
    'high_vix_otm_floor': 0.0,               # Optional 1-OTM Bid floor (Rs.) in VIX 20-35
    'spot_room_pct_normal': 0.0020,          # 5m intrabar SL-miss audit warning (0.20% spot move, VIX < 20)
    'spot_room_pct_high': 0.0040,            # 5m intrabar SL-miss audit warning (0.40% spot move, VIX >= 20)

    # ---- Session Timing (IST) ----
    'or_start_time': '09:15',                # Start of Opening Range and daily anchored TWAP
    'or_end_time': '10:15',                  # End of 1-Hr Opening Range (locks ORH/ORL after 10:10 bar)
    'b1_cutoff_0dte': '14:00',               # Latest B1 entry/confirmation time on 0-DTE expiry days
    'b1_cutoff_non_expiry': '14:30',         # Latest B1 entry/confirmation time on non-expiry days
    'b2_stop_cutoff': '14:00',               # Latest B1 stop-out time eligible to trigger B2 TWAP gate
    'b3_cutoff': '14:30',                    # Latest time for B2 confirmation, B3 arm/reclaim, & B3 confirm
    'eod_exit_time': '15:25',                # Mandatory EOD square-off time for any open position

    # ---- Bullet Rules & Toggles ----
    'entry_mode': 'HIGH_LOW',                # 'CLOSE' = 5m close entry; 'HIGH_LOW' = spot break of bar H/L
    'b2_allow_after_be': True,               # True = allow B2 flip after BE_SLM exit (not only HARD_SLM)
    'b2_confirm_bar_break': False,           # In 'CLOSE' mode, require stop-bar H/L break before B2 entry
    'enable_bullet_3': True,                 # Enable B3 ORH/ORL reclaim on red days (<= 14:30, non-Friday)

    # ---- Trade Management Toggles (Evaluated on NET MTM) ----
    'use_breakeven': False,                  # Toggle Stage 2 move-to-net-breakeven SL ratchet
    'be_trigger_2l': 5000.0,                 # Trade Net MTM (Rs.) to move SL to net BE on 2 lots (VIX < 20)
    'be_trigger_1l': 2500.0,                 # Trade Net MTM (Rs.) to move SL to net BE on 1 lot (VIX 20-35)
    'be_confirm_on_5m_close': True,          # True = check BE only on 5m bar close; False = every monitor tick

    'use_step_trail': False,                 # Toggle Stage 3 uncapped Day Net MTM profit-floor trail
    'trail_start_mtm': 10000.0,              # Day Net MTM (Rs.) required to arm the step-trail floor
    'trail_step_mtm': 2500.0,                # Day Net MTM increment (Rs.) per upward floor ratchet
    'trail_lock_offset': 2500.0,             # Buffer (Rs.) locked below each reached trail milestone
    'trail_confirm_on_5m_close': True,       # True = ratchet floor only on 5m close; False = every monitor tick

    'use_fixed_target': False,               # True = exit immediately and lock day at fixed Day Net MTM target
    'fixed_target_mtm': 1.0,                 # Fixed target as % of starting_capital (1.0 = Rs. 10,000 on 10L)

    'use_dust_exit': True,                   # Close short option early when LTP drops below dust threshold
    'dust_price_nifty': 1.0,                 # Exit short Nifty option if LTP < Rs. 1.0
    'dust_price_sensex': 3.0,                # Exit short Sensex option if LTP < Rs. 3.0

    # ---- Optional Step 0 Crash Wings ----
    'use_crash_wings': False,                # Buy far-OTM same-side hedge wing before shorting main leg
    'wing_min_price': 2.0,                   # Minimum acceptable Ask price (Rs.) when scanning crash wings
    'wing_max_price': 5.0,                   # Maximum acceptable Ask price (Rs.) when scanning crash wings
    'wing_target_price': 3.5,                # Preferred Ask price (Rs.) to pick closest matching wing

    # ---- Logging (Light-Mode Dozzle ANSI + Plain File Mirror) ----
    'use_ansi_colors': True,
    'log_to_file': True,                  # Writes plain text to v31_live_YYYY-MM-DD.log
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

    def bar_5m(self, bar, twap, orh, orl, fetch_dt=None):
        """Renders a high-contrast 4-line open-right box for completed 5m bars."""
        o_dt = bar['open_dt']
        c_dt = bar['close_dt']
        now_s = (fetch_dt or datetime.now(IST)).strftime('%H:%M:%S')
        o_px, h_px, l_px, c_px = bar['open'], bar['high'], bar['low'], bar['close']
        candle_lbl = "▲ GREEN" if c_px >= o_px else "▼ RED  "
        twap_diff = c_px - twap

        if orh is not None and orl is not None:
            if c_px > orh:
                or_lbl = f"ABOVE ORH (+{c_px - orh:.2f})"
            elif c_px < orl:
                or_lbl = f"BELOW ORL (-{orl - c_px:.2f})"
            else:
                or_lbl = f"INSIDE [{orl:,.2f} .. {orh:,.2f}]"
        else:
            or_lbl = "FORMING OR"

        hdr = f"┌── [5M BAR] {o_dt.strftime('%H:%M')}-{c_dt.strftime('%H:%M')} IST ({now_s}) "
        hdr = hdr + "─" * max(4, 95 - len(hdr))
        self._emit(hdr, style='bar_5m')
        self._emit(
            f"│ {candle_lbl} | O: {o_px:,.2f}  H: {h_px:,.2f}  L: {l_px:,.2f}  C: {c_px:,.2f}",
            style='bar_5m',
        )
        self._emit(
            f"│ TWAP: {twap:,.2f} ({twap_diff:+.2f}) | OR: {or_lbl}",
            style='bar_5m',
        )
        self._emit("└" + "─" * 94, style='bar_5m')

    def close(self):
        if self._fh is not None:
            self._fh.close()
            self._fh = None


# ─────────────────────────────────────────────────────────────────────────────
# 5. TIME, STATUTORY CHARGES & BLACK-SCHOLES DELTA HELPERS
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


def get_latest_completed_5m_open(now_naive):
    """
    Returns the bar_open_time of the latest COMPLETED 5m candle at `now_naive`,
    respecting CANDLE_FETCH_BUFFER_SECONDS so forming candles are NEVER ingested.
      - 09:20:05 -> 09:15:00
      - 10:15:05 -> 10:10:00
      - 10:16:00 -> 10:10:00 (excludes forming 10:15 bar)
      - 10:20:02 -> 10:10:00 (before buffer at 10:20:05)
      - 10:20:05 -> 10:15:00
    """
    floored = now_naive.replace(minute=(now_naive.minute // 5) * 5, second=0, microsecond=0)
    if now_naive.minute % 5 == 0 and now_naive.second < CANDLE_FETCH_BUFFER_SECONDS:
        return floored - timedelta(minutes=10)
    return floored - timedelta(minutes=5)


def get_enclosing_5m_close(dt_naive):
    """
    Maps any naive IST timestamp to the close timestamp of its enclosing 5m bar:
      - 11:08:14 -> 11:10:00 (11:05-11:10 bar)
      - 11:10:00 -> 11:10:00 (exact close boundary of 11:05-11:10 bar)
      - 11:10:02 -> 11:15:00 (inside 11:10-11:15 bar; zero lookahead)
    """
    total_mins = dt_naive.hour * 60 + dt_naive.minute
    if dt_naive.second == 0 and (total_mins % 5 == 0):
        return dt_naive.replace(second=0, microsecond=0)
    next_mins = ((total_mins // 5) + 1) * 5
    return datetime(
        dt_naive.year, dt_naive.month, dt_naive.day,
        next_mins // 60, next_mins % 60, 0
    )


def count_weekday_dte(today_d, expiry_d):
    """
    Counts trading weekdays (Mon-Fri) strictly in (today_d, expiry_d].
    0-DTE is exact (expiry_d == today_d -> 0). Matches actual exchange DTE
    including weekend skips and exchange holiday expiry shifts.
    """
    if expiry_d <= today_d:
        return 0
    dte = 0
    cur = today_d + timedelta(days=1)
    while cur <= expiry_d:
        if cur.weekday() < 5:
            dte += 1
        cur += timedelta(days=1)
    return dte


def normalize_index_name(raw_name):
    if raw_name is None:
        return None
    key = str(raw_name).strip().upper()
    if key in _INDEX_ALIASES:
        return _INDEX_ALIASES[key]
    raise ValueError(f"Unknown index {raw_name!r}; expected 'NIFTY 50'/'NIFTY' or 'SENSEX'.")


def commission(quantity, buy_price, sell_price, charge_exchange='NSE'):
    """
    Exact post-April 1, 2026 Zerodha + statutory charges for Indian index options:
      - Brokerage   : Rs. 20 per executed order (Rs. 40 round-trip)
      - STT         : 0.15% on SELL-side premium turnover
      - Exch Txn    : NSE = 0.03553% (incl. IPFT); BSE = 0.03250%
      - SEBI        : Rs. 10 / crore (0.0001%) on total turnover
      - GST         : 18% on (Brokerage + Exch Txn + SEBI)
      - Stamp Duty  : 0.003% on BUY-side premium turnover
    """
    buy_turnover = max(0.0, float(quantity) * float(buy_price))
    sell_turnover = max(0.0, float(quantity) * float(sell_price))
    total_turnover = buy_turnover + sell_turnover

    zerodha_brokerage = 40.0
    stt = 0.0015 * sell_turnover
    if charge_exchange.upper() == 'BSE':
        exchange_txn_charge = 0.000325 * total_turnover
    else:
        exchange_txn_charge = 0.0003553 * total_turnover
    sebi_charges = 0.000001 * total_turnover
    gst = 0.18 * (zerodha_brokerage + exchange_txn_charge + sebi_charges)
    stamp_duty = 0.00003 * buy_turnover

    return round(zerodha_brokerage + stt + exchange_txn_charge + sebi_charges + gst + stamp_duty, 2)


def _norm_cdf(x):
    return 0.5 * (1.0 + math.erf(x / math.sqrt(2.0)))


def _bs_price(S, K, T, r, sigma, opt_type):
    if T <= 0.0 or sigma <= 0.0 or S <= 0.0 or K <= 0.0:
        return max(0.0, S - K) if opt_type == 'CE' else max(0.0, K - S)
    sqrt_T = math.sqrt(T)
    d1 = (math.log(S / K) + (r + 0.5 * sigma * sigma) * T) / (sigma * sqrt_T)
    d2 = d1 - sigma * sqrt_T
    disc = math.exp(-r * T)
    if opt_type == 'CE':
        return S * _norm_cdf(d1) - K * disc * _norm_cdf(d2)
    return K * disc * _norm_cdf(-d2) - S * _norm_cdf(-d1)


def _bs_delta(S, K, T, r, sigma, opt_type):
    if T <= 0.0 or sigma <= 0.0 or S <= 0.0 or K <= 0.0:
        if opt_type == 'CE':
            return 1.0 if S > K else 0.0
        return 1.0 if K > S else 0.0
    sqrt_T = math.sqrt(T)
    d1 = (math.log(S / K) + (r + 0.5 * sigma * sigma) * T) / (sigma * sqrt_T)
    if opt_type == 'CE':
        return _norm_cdf(d1)
    return abs(_norm_cdf(d1) - 1.0)


def estimate_option_abs_delta(S, K, T, opt_type, mid_price, fallback_sigma, r=0.065):
    """Dependency-free Black-Scholes implied delta via 28-step bisection."""
    intrinsic = max(0.0, S - K) if opt_type == 'CE' else max(0.0, K - S)
    if mid_price is None or not math.isfinite(mid_price) or mid_price <= intrinsic + 0.05:
        return _bs_delta(S, K, T, r, max(fallback_sigma, 0.10), opt_type)

    lo, hi = 0.03, 3.00
    p_lo = _bs_price(S, K, T, r, lo, opt_type)
    p_hi = _bs_price(S, K, T, r, hi, opt_type)
    if mid_price <= p_lo or mid_price >= p_hi:
        return _bs_delta(S, K, T, r, max(fallback_sigma, 0.10), opt_type)

    for _ in range(28):
        mid_sig = 0.5 * (lo + hi)
        if _bs_price(S, K, T, r, mid_sig, opt_type) > mid_price:
            hi = mid_sig
        else:
            lo = mid_sig
    return _bs_delta(S, K, T, r, 0.5 * (lo + hi), opt_type)


def _valid_px(val):
    return val is not None and math.isfinite(val) and val > 0.0


# ─────────────────────────────────────────────────────────────────────────────
# 6. TWO-PASS PRE-FILTERED COMPACT INSTRUMENT LOADER (< 200 KB RAM)
# ─────────────────────────────────────────────────────────────────────────────
def scan_upcoming_expiries(filepath, today_date):
    """
    Pass 1: Raw substring pre-filter + index-based csv.reader.
    Collects sorted upcoming expiry dates (>= today) for NIFTY and SENSEX
    without allocating row dicts or loading any contract strikes.
    """
    expiries = {'NIFTY 50': set(), 'SENSEX': set()}
    today_str = today_date.strftime('%Y-%m-%d')

    with open(filepath, mode='r', encoding='utf-8') as f:
        header = next(csv.reader([f.readline()]))
        idx_name = header.index('name')
        idx_seg = header.index('segment')
        idx_exp = header.index('expiry')

        for raw_line in f:
            if 'NFO-OPT' not in raw_line and 'BFO-OPT' not in raw_line:
                continue
            row = next(csv.reader([raw_line]))
            name = row[idx_name]
            seg = row[idx_seg]
            exp = row[idx_exp]
            if not exp or exp < today_str:
                continue
            if name == 'NIFTY' and seg == 'NFO-OPT':
                expiries['NIFTY 50'].add(exp)
            elif name == 'SENSEX' and seg == 'BFO-OPT':
                expiries['SENSEX'].add(exp)

    result = {}
    for sym_key, exp_set in expiries.items():
        sorted_exps = sorted(exp_set)
        if not sorted_exps:
            result[sym_key] = None
            continue
        cur_str = sorted_exps[0]
        cur_dt = datetime.strptime(cur_str, '%Y-%m-%d').date()
        next_info = None
        if len(sorted_exps) > 1:
            nxt_str = sorted_exps[1]
            nxt_dt = datetime.strptime(nxt_str, '%Y-%m-%d').date()
            next_info = (nxt_dt, nxt_str)
        dte = count_weekday_dte(today_date, cur_dt)
        result[sym_key] = {
            'expiry_date': cur_dt,
            'expiry_str': cur_str,
            'dte': dte,
            'calendar_dte': (cur_dt - today_date).days,
            'is_fresh_cycle': (dte >= 4),
            'next_expiry': next_info,
        }
    return result


def load_expiry_contracts(filepath, target_ind, target_segment, target_expiry_str, fallback_lot_size=None, today_date=None, logger=None):
    """
    Pass 2: Loads ONLY the single required expiry for the active symbol into
    a compact dict: options_map[int_strike] = {'CE': (sym, tok), 'PE': (sym, tok)}.
    Also resolves lot_size dynamically for target_expiry_str with staleness,
    multi-value consistency, and fallback-mismatch warnings.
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
            if row[idx_name] != target_ind or row[idx_seg] != target_segment or row[idx_exp] != target_expiry_str:
                continue
            strike = int(float(row[idx_strike]))
            itype = row[idx_itype]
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
        raise ValueError(f"No option contracts found for {target_ind} ({target_segment}) expiry {target_expiry_str}")

    if not lot_counts:
        resolved_lot = int(fallback_lot_size) if fallback_lot_size else 0
        _warn(f"lot_size missing/invalid for {target_ind} (expiry {target_expiry_str}) in {os.path.basename(filepath)}; using fallback={resolved_lot}.")
    else:
        if len(lot_counts) > 1:
            resolved_lot = max(lot_counts.items(), key=lambda kv: (kv[1], kv[0]))[0]
            _warn(f"Multiple lot_size values found for {target_ind} (expiry {target_expiry_str}): {lot_counts}. Using mode={resolved_lot}.")
        else:
            resolved_lot = next(iter(lot_counts))
        if fallback_lot_size is not None and resolved_lot != int(fallback_lot_size):
            _warn(f"LOT SIZE MISMATCH for {target_ind} (expiry {target_expiry_str}): live/CSV lot_size={resolved_lot} differs from fallback={fallback_lot_size}. Using {resolved_lot}.")

    trim_memory()
    return options_map, resolved_lot


# ─────────────────────────────────────────────────────────────────────────────
# 7. DAY CONFIG, ROTATION & VIX REGIME RESOLUTION
# ─────────────────────────────────────────────────────────────────────────────
def resolve_day_config(cfg, today_date):
    if cfg.get('run_mode') != 'ROTATION' or not cfg.get('use_day_overrides', False):
        return dict(cfg)
    iso_wd = today_date.isoweekday()
    day_ov = cfg.get('day_overrides', {}).get(iso_wd)
    if not day_ov:
        return dict(cfg)
    extra_ov = {k: v for k, v in day_ov.items() if k not in ('index', 'skip')}
    return {**cfg, **extra_ov} if extra_ov else dict(cfg)


def select_session_instrument(today_date, expiry_map, cfg, logger):
    """
    Matches backtest select_session_instrument() for ROTATION (with day_overrides
    + Wednesday Sensex 0-DTE holiday-shift override) and SINGLE_SYMBOL modes.
    """
    iso_wd = today_date.isoweekday()
    weekday_name = today_date.strftime('%a')

    if cfg['run_mode'] == 'SINGLE_SYMBOL':
        sym_name = normalize_index_name(cfg['single_symbol'])
        if cfg['single_symbol_skip_weekdays'] and iso_wd in set(cfg['single_symbol_skip_weekdays']):
            return None, None, f"Weekday {weekday_name} in skip list"
        exp_info = expiry_map.get(sym_name)
        if exp_info is None:
            return None, None, f"No active expiry found for {sym_name}"
        if cfg['single_symbol_skip_4dte'] and (exp_info['dte'] >= 4 or exp_info['is_fresh_cycle']):
            return None, None, f"{sym_name} {exp_info['dte']}-DTE Fresh Cycle skipped"
        return sym_name, exp_info, None

    nf_exp = expiry_map.get('NIFTY 50')
    sx_exp = expiry_map.get('SENSEX')

    if cfg.get('use_day_overrides', False):
        day_ov = cfg.get('day_overrides', {}).get(iso_wd)

        # Holiday Exception: Thu Sensex expiry shifted to Wed -> override Wed skip
        if iso_wd == 3 and sx_exp is not None and sx_exp['dte'] == 0:
            logger.sys(
                'ROTATION',
                f"Thu Holiday Shift -> Overriding Wed skip to trade SENSEX 0-DTE ({today_date})",
                style='signal',
            )
            return 'SENSEX', sx_exp, None

        if not day_ov or day_ov.get('skip', False):
            return None, None, f"Day Override Skip ({weekday_name})"

        target_sym = normalize_index_name(day_ov.get('index'))
        if target_sym is None:
            return None, None, f"Day Override has no index for {weekday_name}"

        exp_info = nf_exp if target_sym == 'NIFTY 50' else sx_exp
        if exp_info is None:
            return None, None, f"No active expiry found for {target_sym}"
        return target_sym, exp_info, None

    # Pure Exchange-DTE rotation fallback (when use_day_overrides=False)
    if sx_exp is not None and sx_exp['dte'] == 0:
        return 'SENSEX', sx_exp, None
    if nf_exp is not None and nf_exp['dte'] in (0, 1, 2) and not nf_exp['is_fresh_cycle']:
        return 'NIFTY 50', nf_exp, None
    if sx_exp is not None and sx_exp['dte'] == 1 and cfg.get('trade_wed_sensex', False):
        return 'SENSEX', sx_exp, None
    if nf_exp is not None and nf_exp['dte'] == 3 and not nf_exp['is_fresh_cycle']:
        if sx_exp is None or sx_exp['dte'] >= 4:
            return 'NIFTY 50', nf_exp, None

    nf_lbl = f"NF {nf_exp['dte']}-DTE" if nf_exp else "NF N/A"
    sx_lbl = f"SX {sx_exp['dte']}-DTE" if sx_exp else "SX N/A"
    return None, None, f"Sit Out ({nf_lbl} | {sx_lbl})"


def resolve_vix_regime(prev_vix, symbol, dte, cfg):
    """Locks daily regime parameters from strictly prior-day India VIX close."""
    spec = INSTRUMENT_SPECS[symbol]
    sym_key = 'nifty' if symbol == 'NIFTY 50' else 'sensex'

    sl_2l_b12 = float(cfg.get('sl_2l_b12', cfg.get(f'sl_2l_b12_{sym_key}', spec['sl_2l_b12'])))
    sl_2l_b3 = float(cfg.get('sl_2l_b3', cfg.get(f'sl_2l_b3_{sym_key}', spec['sl_2l_b3'])))
    high_vix_sl_mult = float(cfg.get('high_vix_sl_mult', 2.0))

    sl_1l_b12_ovr = cfg.get('sl_1l_b12', cfg.get(f'sl_1l_b12_{sym_key}'))
    sl_1l_b3_ovr = cfg.get('sl_1l_b3', cfg.get(f'sl_1l_b3_{sym_key}'))
    sl_1l_b12 = float(sl_1l_b12_ovr) if sl_1l_b12_ovr is not None else round(sl_2l_b12 * high_vix_sl_mult, 2)
    sl_1l_b3 = float(sl_1l_b3_ovr) if sl_1l_b3_ovr is not None else round(sl_2l_b3 * high_vix_sl_mult, 2)
    crisis_buy_sl = float(cfg.get('crisis_buy_sl', cfg.get(f'crisis_buy_sl_{sym_key}', spec['crisis_buy_sl'])))

    base_lots = int(cfg.get('base_lots', cfg[f'base_lots_{sym_key}']))
    high_vix_lots = int(cfg.get('high_vix_lots', cfg.get(f'high_vix_lots_{sym_key}', max(1, base_lots // 2))))
    crisis_buy_lots = int(cfg.get('crisis_buy_lots', cfg.get(f'crisis_buy_lots_{sym_key}', 1)))

    low_normal_strike_rule = str(cfg.get('low_normal_strike_rule', 'ATM_OR_1ITM')).strip().upper()
    low_normal_atm_floor = float(cfg.get('low_normal_atm_floor', cfg.get(f'low_normal_atm_floor_{sym_key}', spec['floor_normal_0dte'])))
    elevated_strike_rule = str(cfg.get('elevated_strike_rule', cfg.get(f'elevated_strike_{sym_key}', 'ATM' if symbol == 'NIFTY 50' else '1OTM'))).strip().upper()
    elevated_atm_floor = float(cfg.get('elevated_atm_floor', 0.0))

    if symbol == 'SENSEX':
        def_otm = cfg.get('elevated_otm_floor_sensex_0dte', 125.0) if dte == 0 else cfg.get('elevated_otm_floor_sensex_nondte', 0.0)
    else:
        def_otm = cfg.get('elevated_otm_floor_nifty', 0.0)
    elevated_otm_floor = float(cfg.get('elevated_otm_floor', def_otm))

    high_vix_strike_rule = str(cfg.get('high_vix_strike_rule', 'ATM')).strip().upper()
    high_vix_atm_floor = float(cfg.get('high_vix_atm_floor', 0.0))
    high_vix_otm_floor = float(cfg.get('high_vix_otm_floor', 0.0))

    spot_room_normal = float(cfg.get('spot_room_pct_normal', 0.0020))
    spot_room_high = float(cfg.get('spot_room_pct_high', 0.0040))

    atm_floor = 0.0
    otm_floor = 0.0

    if prev_vix < cfg['vix_low_thresh']:
        regime, mode = 'LOW', 'SELL'
        strike_rule, atm_floor = low_normal_strike_rule, low_normal_atm_floor
        lots, sl_b12, sl_b3 = base_lots, sl_2l_b12, sl_2l_b3
        be_trigger, spot_room_pct = float(cfg['be_trigger_2l']), spot_room_normal
    elif prev_vix < cfg['vix_normal_thresh']:
        regime, mode = 'NORMAL', 'SELL'
        strike_rule, atm_floor = low_normal_strike_rule, low_normal_atm_floor
        lots, sl_b12, sl_b3 = base_lots, sl_2l_b12, sl_2l_b3
        be_trigger, spot_room_pct = float(cfg['be_trigger_2l']), spot_room_normal
    elif prev_vix < cfg['vix_elevated_thresh']:
        regime, mode = 'ELEVATED', 'SELL'
        strike_rule, atm_floor, otm_floor = elevated_strike_rule, elevated_atm_floor, elevated_otm_floor
        lots, sl_b12, sl_b3 = base_lots, sl_2l_b12, sl_2l_b3
        be_trigger, spot_room_pct = float(cfg['be_trigger_2l']), spot_room_normal
    elif prev_vix <= cfg['vix_crisis_thresh']:
        regime, mode = 'HIGH_THROTTLE', 'SELL'
        strike_rule, atm_floor, otm_floor = high_vix_strike_rule, high_vix_atm_floor, high_vix_otm_floor
        lots, sl_b12, sl_b3 = high_vix_lots, sl_1l_b12, sl_1l_b3
        be_trigger, spot_room_pct = float(cfg['be_trigger_1l']), spot_room_high
    else:
        regime = 'CRISIS'
        if cfg.get('enable_crisis_buy', False):
            mode, strike_rule = 'CRISIS_BUY', 'DEEP_ITM_75D'
            lots, sl_b12, sl_b3 = crisis_buy_lots, crisis_buy_sl, crisis_buy_sl
            be_trigger, spot_room_pct = None, spot_room_high
        else:
            mode, strike_rule = 'SIT_OUT', 'NONE'
            lots, sl_b12, sl_b3 = 0, 0.0, 0.0
            be_trigger, spot_room_pct = None, 0.0

    if lots <= 0 and mode != 'SIT_OUT':
        mode, strike_rule, lots, sl_b12, sl_b3, be_trigger, spot_room_pct = (
            'SIT_OUT', 'NONE', 0, 0.0, 0.0, None, 0.0
        )

    return {
        'regime': regime,
        'mode': mode,
        'strike_rule': strike_rule,
        'atm_floor': atm_floor,
        'otm_floor': otm_floor,
        'lots': lots,
        'qty': lots * spec['lot_size'],
        'sl_b12': sl_b12,
        'sl_b3': sl_b3,
        'be_trigger': be_trigger,
        'spot_room_pct': spot_room_pct,
        'trail_start': float(cfg['trail_start_mtm']),
        'trail_step': float(cfg['trail_step_mtm']),
        'trail_offset': float(cfg['trail_lock_offset']),
    }


# ─────────────────────────────────────────────────────────────────────────────
# 8. KITE DATA, QUOTE DEPTH, ORDER ROUTING & REF-COUNTED SUBSCRIPTIONS
# ─────────────────────────────────────────────────────────────────────────────
class TokenSubscriptionManager:
    """Reference-counted RedisTickClient subscriptions across 1s/60s engines."""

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


def get_live_ltp(token):
    """Returns live Redis LTP (>0) or 0.0 if not yet received."""
    with tick_lock:
        px = live_market_data.get(token, 0.0)
    return float(px) if px and px > 0.0 else 0.0


def fetch_prior_day_vix(kite, today_date, logger):
    """Fetches strictly prior trading day's India VIX close (`bar_date < today`)."""
    ed = datetime.now(IST).replace(tzinfo=None)
    sd = ed - timedelta(days=15)
    for _ in range(5):
        try:
            raw = kite.historical_data(INDIA_VIX_TOKEN, sd, ed, 'day')
            if raw:
                prior = [c for c in raw if normalize_ist_dt(c['date']).date() < today_date]
                if prior:
                    return float(prior[-1]['close'])
        except Exception:
            time.sleep(0.4)

    # Fallback: Kite quote previous close
    for _ in range(3):
        try:
            q = kite.quote([INDIA_VIX_QUOTE_SYM])
            prev_c = float(q[INDIA_VIX_QUOTE_SYM]['ohlc']['close'])
            if prev_c > 0:
                logger.sys('WARN', f"Used kite.quote fallback for PrevVIX: {prev_c:.2f}", style='loss')
                return prev_c
        except Exception:
            time.sleep(0.4)

    raise RuntimeError("Unable to fetch prior-day INDIA VIX close from Kite API.")


def fetch_verified_5m_candles(kite, instrument_token, from_dt, to_dt, expected_open_dt=None, retries=5):
    """
    Fetches 5m candles over [from_dt, to_dt], normalizes to naive IST, and strips
    any incomplete/forming candle (`open_dt > expected_open_dt`).
    """
    filtered = []
    for _ in range(retries):
        try:
            raw = kite.historical_data(instrument_token, from_dt, to_dt, '5minute')
            if not raw:
                time.sleep(0.4)
                continue

            filtered = []
            for c in raw:
                c_dt = normalize_ist_dt(c['date'])
                if expected_open_dt is not None and c_dt > expected_open_dt:
                    continue
                filtered.append({
                    'open_dt': c_dt,
                    'close_dt': c_dt + timedelta(minutes=5),
                    'open': float(c['open']),
                    'high': float(c['high']),
                    'low': float(c['low']),
                    'close': float(c['close']),
                    'volume': int(c.get('volume', 0)),
                })

            if not filtered:
                time.sleep(0.4)
                continue

            if expected_open_dt is None:
                return filtered

            latest = filtered[-1]['open_dt']
            if (
                latest.year == expected_open_dt.year
                and latest.month == expected_open_dt.month
                and latest.day == expected_open_dt.day
                and latest.hour == expected_open_dt.hour
                and latest.minute == expected_open_dt.minute
            ):
                return filtered
            time.sleep(0.4)
        except Exception:
            time.sleep(0.4)
    return filtered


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
    Matches scaffolding's defensive chasing LIMIT order routine (PRODUCT_MIS,
    VARIETY_REGULAR, +/-5% above Rs.50 or +/-3.0 below Rs.50, 0.05 tick rounding),
    accelerated by reusing ref_ltp on submission and tightening initial fill check.
    Returns (success: bool, order_id: str|None, fill_price: float).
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
            time.sleep(0.4)

    if not order_id:
        return False, None, 0.0

    last_avg_px = current_ltp
    last_filled_qty = 0
    for attempt in range(10):
        time.sleep(0.25 if attempt == 0 else 0.5)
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

    # Order did not reach COMPLETE in 10 chases: cancel if unfilled on entry so no phantom trade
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
# 9. STRIKE SELECTION (SPOT-NEAREST ATM, BID/ASK FLOORS, WINGS & CRISIS BUY)
# ─────────────────────────────────────────────────────────────────────────────
def select_sell_strike_live(kite, spot_price, options_map, opt_type, symbol, rcfg):
    """
    Spot-nearest ATM + single batched kite.quote() on candidate strikes (ATM,
    1-ITM, 1-OTM) to enforce exact backtest Bid floors and return (strike, sym,
    token, bid, ask, ltp, note_str).
    """
    spec = INSTRUMENT_SPECS[symbol]
    step = spec['strike_diff']
    exchange = spec['exchange']

    avail = [k for k, v in options_map.items() if opt_type in v]
    if not avail:
        return None, None, None, 0.0, 0.0, 0.0, 'EMPTY_CHAIN'

    atm_strike = min(avail, key=lambda k: abs(k - spot_price))
    itm_strike = atm_strike + (step if opt_type == 'PE' else -step)
    otm_strike = atm_strike + (-step if opt_type == 'PE' else step)

    cand_strikes = [s for s in (atm_strike, itm_strike, otm_strike) if s in options_map and opt_type in options_map[s]]
    sym_by_strike = {s: options_map[s][opt_type][0] for s in cand_strikes}
    quotes = fetch_quotes_batched(kite, exchange, list(sym_by_strike.values()))

    def _q(strike_k):
        s = sym_by_strike.get(strike_k)
        if not s or s not in quotes:
            return 0.0, 0.0, 0.0
        return quotes[s]

    strike_rule = rcfg['strike_rule']
    atm_floor = rcfg['atm_floor']
    otm_floor = rcfg['otm_floor']

    chosen = atm_strike
    note = 'ATM'

    if strike_rule == '1OTM':
        b_otm, _, _ = _q(otm_strike)
        if not _valid_px(b_otm):
            note = 'ATM(1-OTM_MISSING)'
        elif otm_floor > 0.0 and b_otm < otm_floor:
            note = f"ATM(1-OTM<{otm_floor:.0f})"
        else:
            chosen = otm_strike
            note = '1-OTM'
    elif strike_rule in ('ATM_OR_1ITM', 'ATM_OR_1ITM_LOW', 'ATM_OR_1ITM_0DTE'):
        b_atm, _, _ = _q(atm_strike)
        if (not _valid_px(b_atm)) or (atm_floor > 0.0 and b_atm < atm_floor):
            b_itm, _, _ = _q(itm_strike)
            if _valid_px(b_itm):
                chosen = itm_strike
                note = f"1-ITM(ATM<{atm_floor:.0f})" if _valid_px(b_atm) else "1-ITM(ATM_MISSING)"
            else:
                note = 'ATM(1-ITM_MISSING)'

    bid, ask, ltp = _q(chosen)
    if not _valid_px(bid):
        return None, None, None, 0.0, 0.0, 0.0, f'NO_VALID_BID_{chosen}'
    if not _valid_px(ask):
        ask = bid
    if not _valid_px(ltp):
        ltp = bid
    sym, tok = options_map[chosen][opt_type]
    return chosen, sym, tok, bid, ask, ltp, note


def select_crash_wing_live(kite, short_strike, options_map, opt_type, symbol, cfg):
    """Scans far-OTM same-side strikes in 1 batched quote call for Ask in [min, max]."""
    spec = INSTRUMENT_SPECS[symbol]
    step = spec['strike_diff']
    exchange = spec['exchange']
    min_px = float(cfg['wing_min_price'])
    max_px = float(cfg['wing_max_price'])
    target_px = float(cfg['wing_target_price'])

    if opt_type == 'CE':
        far_strikes = sorted(k for k, v in options_map.items() if k > short_strike and opt_type in v)
    else:
        far_strikes = sorted((k for k, v in options_map.items() if k < short_strike and opt_type in v), reverse=True)

    # Filter a reasonable far-OTM band (up to 40 strikes away) to keep quote payload lean
    far_strikes = [k for k in far_strikes if abs(k - short_strike) <= 40 * step][:35]
    if not far_strikes:
        return None, None, None, 0.0, 0.0, 0.0

    syms = [options_map[k][opt_type][0] for k in far_strikes]
    quotes = fetch_quotes_batched(kite, exchange, syms)
    best = None
    for k, s in zip(far_strikes, syms):
        q = quotes.get(s)
        if not q:
            continue
        bid, ask, ltp = q
        if _valid_px(ask) and min_px <= ask <= max_px:
            err = abs(ask - target_px)
            if best is None or err < best[0]:
                tok = options_map[k][opt_type][1]
                best = (err, k, s, tok, ask, bid if _valid_px(bid) else 0.05, ltp if _valid_px(ltp) else ask)

    if best is None:
        return None, None, None, 0.0, 0.0, 0.0
    _, k, s, tok, ask, bid, ltp = best
    return k, s, tok, ask, bid, ltp


def select_crisis_buy_strike_live(kite, spot_price, options_map, opt_type, symbol, calendar_dte, prev_vix, target_delta=0.75):
    """Picks next-week Deep-ITM (~0.75 delta) strike via 1 batched quote + BS delta."""
    spec = INSTRUMENT_SPECS[symbol]
    step = spec['strike_diff']
    exchange = spec['exchange']
    T = max(float(calendar_dte), 0.25) / 365.0
    fallback_sigma = max(prev_vix / 100.0, 0.20)

    if opt_type == 'CE':
        itm_strikes = sorted((k for k, v in options_map.items() if k <= spot_price and opt_type in v), reverse=True)
    else:
        itm_strikes = sorted(k for k, v in options_map.items() if k >= spot_price and opt_type in v)

    # Scan closest 18 ITM strikes (covers ~0.50 to ~0.95 delta cleanly)
    cand_strikes = [k for k in itm_strikes if abs(k - spot_price) <= 25 * step][:18]
    if not cand_strikes:
        return None, None, None, 0.0, 0.0, 0.0, 0.0

    syms = [options_map[k][opt_type][0] for k in cand_strikes]
    quotes = fetch_quotes_batched(kite, exchange, syms)
    best = None
    for k, s in zip(cand_strikes, syms):
        q = quotes.get(s)
        if not q:
            continue
        bid, ask, ltp = q
        if not _valid_px(ask):
            continue
        mid = 0.5 * (bid + ask) if _valid_px(bid) else ask
        abs_d = estimate_option_abs_delta(spot_price, k, T, opt_type, mid, fallback_sigma)
        err = abs(abs_d - float(target_delta))
        if best is None or err < best[0]:
            tok = options_map[k][opt_type][1]
            best = (err, k, s, tok, ask, bid if _valid_px(bid) else ask, ltp if _valid_px(ltp) else ask, abs_d)

    if best is None:
        return None, None, None, 0.0, 0.0, 0.0, 0.0
    _, k, s, tok, ask, bid, ltp, est_d = best
    return k, s, tok, ask, bid, ltp, est_d


# ─────────────────────────────────────────────────────────────────────────────
# 10. CSV PERSISTENCE HELPERS (PER-CADENCE TRADEBOOK & DAILY PNL)
# ─────────────────────────────────────────────────────────────────────────────
TRADEBOOK_HEADER = [
    'Timestamp', 'Cadence', 'Exec_Mode', 'Symbol', 'Expiry_Date', 'DTE',
    'Bullet', 'Side', 'Option_Type', 'Strike', 'Strike_Rule', 'Qty',
    'Entry_Price', 'Exit_Price', 'SL_Price', 'Exit_Reason', 'Charges',
    'Wing_Strike', 'Wing_Net_PnL', 'Net_PnL', 'Cumulative_PnL', 'Status',
]


def append_tradebook_row(filepath, row_values):
    exists = os.path.exists(filepath)
    with open(filepath, mode='a', newline='', encoding='utf-8') as f:
        w = csv.writer(f)
        if not exists:
            w.writerow(TRADEBOOK_HEADER)
        w.writerow(row_values)


def append_daily_pnl_row(filepath, today_date, cadence, exec_mode, symbol, exp_str, dte, prev_vix, regime, trades_pnl_list, final_pnl):
    exists = os.path.exists(filepath)
    with open(filepath, mode='a', newline='', encoding='utf-8') as f:
        w = csv.writer(f)
        if not exists:
            w.writerow([
                'Date', 'Cadence', 'Exec_Mode', 'Symbol', 'Expiry_Date', 'DTE',
                'Prev_VIX', 'Regime', 'Trades_Count', 'Trades_PnL_List', 'Final_PnL',
            ])
        w.writerow([
            today_date.strftime('%Y-%m-%d'), cadence, exec_mode, symbol, exp_str,
            dte, round(prev_vix, 2), regime, len(trades_pnl_list),
            str([round(x, 2) for x in trades_pnl_list]), round(final_pnl, 2),
        ])


# ─────────────────────────────────────────────────────────────────────────────
# 11. ISOLATED INTRADAY STRATEGY ENGINE (INSTANTIATED FOR 1S AND/OR 60S)
# ─────────────────────────────────────────────────────────────────────────────
class StrategyEngine:
    """
    Self-contained v3.1 state machine for one monitoring cadence ('1s' or '60s').
    Uses __slots__ for minimal RAM footprint in the 1s hot loop.
    """
    __slots__ = (
        'cadence', 'live_mode', 'tag', 'symbol', 'spec', 'exchange', 'charge_exchange',
        'today_date', 'is_friday', 'active_exp_str', 'dte', 'active_cal_dte',
        'prev_vix', 'rcfg', 'cfg', 'kite', 'options_map', 'token_mgr', 'logger',
        'tradebook_path', 'daily_pnl_path', 'entry_mode', 'use_hl_entry', 'use_b2_hl',
        'b1_cutoff_sec', 'b2_cutoff_sec', 'b3_cutoff_sec', 'eod_sec',
        'dust_thresh', 'fixed_target_inr',
        'state', 'pos', 'realized_day_net_pnl', 'trades_pnl_list', 'trades_taken',
        'summary_written',
        'b1_sig_ts', 'b1_dir', 'b1_opt_type', 'b1_side', 'b1_confirm_level',
        'b1_failed_opt_type', 'b2_eval_ts', 'b2_target_opt_type', 'b2_confirm_level',
        'b2_exit_ts', 'b3_sig_ts', 'b3_target_opt_type', 'b3_confirm_level',
    )

    def __init__(
        self, cadence, live_mode, symbol, today_date, active_exp_str, dte,
        active_cal_dte, prev_vix, rcfg, cfg, kite, options_map, token_mgr,
        logger, results_dir
    ):
        self.cadence = cadence  # '1s' or '60s'
        self.live_mode = int(live_mode)
        if cadence == '1s':
            self.tag = '1S|LIVE' if self.live_mode == 1 else '1S|PPR '
        else:
            self.tag = '60S|LIV' if self.live_mode == 1 else '60S|PPR'

        self.symbol = symbol
        self.spec = INSTRUMENT_SPECS[symbol]
        self.exchange = self.spec['exchange']
        self.charge_exchange = self.spec['charge_exchange']
        self.today_date = today_date
        self.is_friday = (today_date.isoweekday() == 5)
        self.active_exp_str = active_exp_str
        self.dte = int(dte)
        self.active_cal_dte = int(active_cal_dte)
        self.prev_vix = float(prev_vix)
        self.rcfg = rcfg
        self.cfg = cfg
        self.kite = kite
        self.options_map = options_map
        self.token_mgr = token_mgr
        self.logger = logger

        self.tradebook_path = os.path.join(results_dir, f"Intraday_options_tradebook_{cadence}.csv")
        self.daily_pnl_path = os.path.join(results_dir, f"Final_daily_pnl_{cadence}.csv")

        self.entry_mode = str(cfg.get('entry_mode', 'CLOSE')).strip().upper()
        if self.entry_mode not in ('CLOSE', 'HIGH_LOW'):
            raise ValueError(f"Invalid entry_mode: {self.entry_mode!r}")
        self.use_hl_entry = (self.entry_mode == 'HIGH_LOW')
        self.use_b2_hl = self.use_hl_entry or bool(cfg.get('b2_confirm_bar_break', False))

        self.b1_cutoff_sec = hhmm_to_sec(cfg['b1_cutoff_0dte'] if self.dte == 0 else cfg['b1_cutoff_non_expiry'])
        self.b2_cutoff_sec = hhmm_to_sec(cfg['b2_stop_cutoff'])
        self.b3_cutoff_sec = hhmm_to_sec(cfg['b3_cutoff'])
        self.eod_sec = hhmm_to_sec(cfg['eod_exit_time'])

        self.dust_thresh = float(cfg['dust_price_nifty'] if symbol == 'NIFTY 50' else cfg['dust_price_sensex'])
        self.fixed_target_inr = float(cfg['starting_capital']) * (float(cfg['fixed_target_mtm']) / 100.0)

        # Mutable state machine fields (persisted in intraday_state.json)
        self.state = 'WAIT_B1'
        self.pos = None
        self.realized_day_net_pnl = 0.0
        self.trades_pnl_list = []
        self.trades_taken = 0
        self.summary_written = False

        self.b1_sig_ts = None
        self.b1_dir = None
        self.b1_opt_type = None
        self.b1_side = None
        self.b1_confirm_level = None

        self.b1_failed_opt_type = None
        self.b2_eval_ts = None
        self.b2_target_opt_type = None
        self.b2_confirm_level = None
        self.b2_exit_ts = None

        self.b3_sig_ts = None
        self.b3_target_opt_type = None
        self.b3_confirm_level = None

    # ---- Serialization for Atomic Mid-Day Restart Recovery ----
    @staticmethod
    def _dt_to_str(dt_obj):
        return dt_obj.strftime('%Y-%m-%d %H:%M:%S') if dt_obj is not None else None

    @staticmethod
    def _str_to_dt(s):
        return datetime.strptime(s, '%Y-%m-%d %H:%M:%S') if s else None

    def to_dict(self):
        pos_copy = None
        if self.pos is not None:
            pos_copy = dict(self.pos)
            pos_copy['entry_ts'] = self._dt_to_str(self.pos['entry_ts'])
        return {
            'cadence': self.cadence,
            'live_mode': self.live_mode,
            'state': self.state,
            'pos': pos_copy,
            'realized_day_net_pnl': self.realized_day_net_pnl,
            'trades_pnl_list': list(self.trades_pnl_list),
            'trades_taken': self.trades_taken,
            'summary_written': self.summary_written,
            'b1_sig_ts': self._dt_to_str(self.b1_sig_ts),
            'b1_dir': self.b1_dir,
            'b1_opt_type': self.b1_opt_type,
            'b1_side': self.b1_side,
            'b1_confirm_level': self.b1_confirm_level,
            'b1_failed_opt_type': self.b1_failed_opt_type,
            'b2_eval_ts': self._dt_to_str(self.b2_eval_ts),
            'b2_target_opt_type': self.b2_target_opt_type,
            'b2_confirm_level': self.b2_confirm_level,
            'b2_exit_ts': self._dt_to_str(self.b2_exit_ts),
            'b3_sig_ts': self._dt_to_str(self.b3_sig_ts),
            'b3_target_opt_type': self.b3_target_opt_type,
            'b3_confirm_level': self.b3_confirm_level,
        }

    def load_from_dict(self, d):
        self.state = d.get('state', 'WAIT_B1')
        raw_pos = d.get('pos')
        if raw_pos is not None:
            raw_pos = dict(raw_pos)
            raw_pos['entry_ts'] = self._str_to_dt(raw_pos['entry_ts'])
        self.pos = raw_pos
        self.realized_day_net_pnl = float(d.get('realized_day_net_pnl', 0.0))
        self.trades_pnl_list = list(d.get('trades_pnl_list', []))
        self.trades_taken = int(d.get('trades_taken', 0))
        self.summary_written = bool(d.get('summary_written', False))

        self.b1_sig_ts = self._str_to_dt(d.get('b1_sig_ts'))
        self.b1_dir = d.get('b1_dir')
        self.b1_opt_type = d.get('b1_opt_type')
        self.b1_side = d.get('b1_side')
        self.b1_confirm_level = d.get('b1_confirm_level')

        self.b1_failed_opt_type = d.get('b1_failed_opt_type')
        self.b2_eval_ts = self._str_to_dt(d.get('b2_eval_ts'))
        self.b2_target_opt_type = d.get('b2_target_opt_type')
        self.b2_confirm_level = d.get('b2_confirm_level')
        self.b2_exit_ts = self._str_to_dt(d.get('b2_exit_ts'))

        self.b3_sig_ts = self._str_to_dt(d.get('b3_sig_ts'))
        self.b3_target_opt_type = d.get('b3_target_opt_type')
        self.b3_confirm_level = d.get('b3_confirm_level')

    # ---- Net MTM Computation (Exact Post-April 2026 Charges) ----
    def compute_open_net_mtm(self, curr_exit_px, curr_wing_bid):
        pos = self.pos
        q = pos['qty']
        if pos['side'] == 'SELL':
            main_gross = q * (pos['entry_price'] - curr_exit_px)
            main_chg = commission(q, curr_exit_px, pos['entry_price'], self.charge_exchange)
        else:
            main_gross = q * (curr_exit_px - pos['entry_price'])
            main_chg = commission(q, pos['entry_price'], curr_exit_px, self.charge_exchange)
        main_net = main_gross - main_chg

        wing_gross = 0.0
        wing_chg = 0.0
        wing_net = 0.0
        if pos['wing_strike'] is not None:
            w_bid = curr_wing_bid if _valid_px(curr_wing_bid) else 0.05
            wing_gross = q * (w_bid - pos['wing_entry_ask'])
            wing_chg = commission(q, pos['wing_entry_ask'], w_bid, self.charge_exchange)
            wing_net = wing_gross - wing_chg

        return {
            'main_gross': main_gross,
            'main_chg': main_chg,
            'main_net': main_net,
            'wing_gross': wing_gross,
            'wing_chg': wing_chg,
            'wing_net': wing_net,
            'total_gross': main_gross + wing_gross,
            'total_chg': main_chg + wing_chg,
            'total_net': main_net + wing_net,
        }

    # ---- Entry Execution (Single-Hop Live / Best Bid-Ask Paper) ----
    def _open_position(self, bullet_num, opt_type, side, spot_px, now_naive):
        qty = self.rcfg['qty']
        sl_pts = self.rcfg['sl_b12'] if bullet_num <= 2 else self.rcfg['sl_b3']

        if side == 'SELL':
            strike, opt_sym, opt_tok, bid, ask, ltp, strike_note = select_sell_strike_live(
                self.kite, spot_px, self.options_map, opt_type, self.symbol, self.rcfg
            )
            if strike is None:
                self.logger.event(self.tag, 'WARN', f"B{bullet_num} ENTRY SKIPPED | Strike lookup failed ({strike_note})", style='loss')
                return False

            wing_k, wing_sym, wing_tok, wing_ask, wing_bid, wing_ltp = (None, None, None, None, None, 0.0)
            if self.cfg.get('use_crash_wings', False):
                wing_k, wing_sym, wing_tok, wing_ask, wing_bid, wing_ltp = select_crash_wing_live(
                    self.kite, strike, self.options_map, opt_type, self.symbol, self.cfg
                )

            # Live order sequencing: BUY crash wing first (margin benefit), then SELL main leg
            wing_entry_px = wing_ask
            if self.live_mode == 1:
                wing_bought = False
                if wing_sym is not None:
                    w_ok, _, w_fill = place_live_order(
                        self.kite, self.exchange, wing_sym, qty, 'BUY',
                        ref_ltp=wing_ltp, logger=self.logger, eng_tag=self.tag, is_exit=False,
                    )
                    if w_ok:
                        wing_bought = True
                        if _valid_px(w_fill):
                            wing_entry_px = w_fill
                    else:
                        wing_k, wing_sym, wing_tok, wing_entry_px, wing_bid = (None, None, None, None, None)

                ok, ord_id, fill_px = place_live_order(
                    self.kite, self.exchange, opt_sym, qty, 'SELL',
                    ref_ltp=ltp, logger=self.logger, eng_tag=self.tag, is_exit=False,
                )
                if not ok:
                    if wing_bought and wing_sym is not None:
                        self.logger.event(self.tag, 'WARN', f"Unwinding orphan crash wing {wing_sym} after SELL failure", style='loss')
                        place_live_order(
                            self.kite, self.exchange, wing_sym, qty, 'SELL',
                            ref_ltp=wing_bid or wing_ltp, logger=self.logger, eng_tag=self.tag, is_exit=True,
                        )
                    self.logger.event(self.tag, 'WARN', f"B{bullet_num} LIVE SELL FAILED ({opt_sym}) -> Locking day", style='loss')
                    return False
                entry_px = fill_px if _valid_px(fill_px) else bid
                px_info = f"Fill: {entry_px:.2f} (Ord: {ord_id})"
            else:
                entry_px = bid
                spread = max(0.0, ask - bid)
                px_info = f"Bid: {entry_px:.2f} (Sprd: {spread:.2f})"

            init_sl = round(entry_px + sl_pts, 2)
            self.token_mgr.acquire([opt_tok, wing_tok])
            self.trades_taken += 1

            self.pos = {
                'bullet': bullet_num,
                'side': 'SELL',
                'opt_type': opt_type,
                'strike': strike,
                'opt_sym': opt_sym,
                'opt_token': opt_tok,
                'strike_note': strike_note,
                'qty': qty,
                'entry_ts': now_naive,
                'entry_price': round(entry_px, 2),
                'entry_spot': float(spot_px),
                'init_sl_price': init_sl,
                'active_sl_price': init_sl,
                'be_moved': False,
                'profit_floor': None,
                'wing_strike': wing_k,
                'wing_sym': wing_sym,
                'wing_token': wing_tok,
                'wing_entry_ask': round(wing_entry_px, 2) if wing_entry_px is not None else None,
                'last_valid_exit_px': float(ask),
                'last_valid_wing_bid': float(wing_bid) if wing_k is not None else None,
                'missing_quotes': 0,
                'intrabar_flags': 0,
            }

            wing_str = f" | Wing: BUY {opt_type} {wing_k}@{wing_entry_px:.2f}" if wing_k else ""
            self.logger.banner(
                self.tag, f"B{bullet_num}_ENTRY",
                f"SELL {opt_type} {strike} ({strike_note}) | {px_info} | SL: {init_sl:.2f} (+{sl_pts}) | "
                f"Qty: {qty} | Spot: {spot_px:,.2f}{wing_str}",
                style='profit',
            )
            append_tradebook_row(self.tradebook_path, [
                now_naive.strftime('%Y-%m-%d %H:%M:%S'), self.cadence,
                'LIVE' if self.live_mode == 1 else 'PAPER',
                self.symbol, self.active_exp_str, self.dte, bullet_num, 'SELL',
                opt_type, strike, strike_note, qty, round(entry_px, 2), 0.0,
                init_sl, '', 0.0, wing_k or '', 0.0, 0.0,
                round(self.realized_day_net_pnl, 2), f"OPEN_B{bullet_num}",
            ])
            return True

        else:
            # CRISIS_BUY: Long Deep-ITM (~0.75D) on Next-Week Expiry
            strike, opt_sym, opt_tok, ask, bid, ltp, est_d = select_crisis_buy_strike_live(
                self.kite, spot_px, self.options_map, opt_type, self.symbol,
                self.active_cal_dte, self.prev_vix,
                target_delta=float(self.cfg.get('crisis_buy_target_delta', 0.75)),
            )
            if strike is None:
                self.logger.event(self.tag, 'WARN', f"B{bullet_num} CRISIS BUY SKIPPED | No Deep-ITM strike", style='loss')
                return False

            if self.live_mode == 1:
                ok, ord_id, fill_px = place_live_order(
                    self.kite, self.exchange, opt_sym, qty, 'BUY',
                    ref_ltp=ltp, logger=self.logger, eng_tag=self.tag, is_exit=False,
                )
                if not ok:
                    self.logger.event(self.tag, 'WARN', f"B{bullet_num} LIVE CRISIS BUY FAILED ({opt_sym})", style='loss')
                    return False
                entry_px = fill_px if _valid_px(fill_px) else ask
                px_info = f"Fill: {entry_px:.2f} (Ord: {ord_id})"
            else:
                entry_px = ask
                spread = max(0.0, ask - bid)
                px_info = f"Ask: {entry_px:.2f} (Sprd: {spread:.2f})"

            init_sl = round(max(0.05, entry_px - sl_pts), 2)
            strike_note = f"CRISIS_75D({est_d:.2f})"
            self.token_mgr.acquire([opt_tok])
            self.trades_taken += 1

            self.pos = {
                'bullet': bullet_num,
                'side': 'BUY',
                'opt_type': opt_type,
                'strike': strike,
                'opt_sym': opt_sym,
                'opt_token': opt_tok,
                'strike_note': strike_note,
                'qty': qty,
                'entry_ts': now_naive,
                'entry_price': round(entry_px, 2),
                'entry_spot': float(spot_px),
                'init_sl_price': init_sl,
                'active_sl_price': init_sl,
                'be_moved': False,
                'profit_floor': None,
                'wing_strike': None,
                'wing_sym': None,
                'wing_token': None,
                'wing_entry_ask': None,
                'last_valid_exit_px': float(bid),
                'last_valid_wing_bid': None,
                'missing_quotes': 0,
                'intrabar_flags': 0,
            }

            self.logger.banner(
                self.tag, f"B{bullet_num}_ENTRY",
                f"BUY  {opt_type} {strike} ({strike_note}) | {px_info} | SL: {init_sl:.2f} (-{sl_pts}) | "
                f"Qty: {qty} | Spot: {spot_px:,.2f}",
                style='profit',
            )
            append_tradebook_row(self.tradebook_path, [
                now_naive.strftime('%Y-%m-%d %H:%M:%S'), self.cadence,
                'LIVE' if self.live_mode == 1 else 'PAPER',
                self.symbol, self.active_exp_str, self.dte, bullet_num, 'BUY',
                opt_type, strike, strike_note, qty, round(entry_px, 2), 0.0,
                init_sl, '', 0.0, '', 0.0, 0.0,
                round(self.realized_day_net_pnl, 2), f"OPEN_B{bullet_num}",
            ])
            return True

    # ---- Exit Execution (Single-Hop Live / Best Ask-Bid Paper) ----
    def _close_position(self, exit_reason, trig_ltp, now_naive):
        pos = self.pos
        qty = pos['qty']
        exit_side = 'BUY' if pos['side'] == 'SELL' else 'SELL'
        wing_exit_px = pos['last_valid_wing_bid']

        if self.live_mode == 1:
            stale_map = {}
            if pos.get('opt_token') and pos.get('opt_sym'):
                stale_map[pos['opt_token']] = f"{self.exchange}:{pos['opt_sym']}"
            if pos.get('wing_token') and pos.get('wing_sym'):
                stale_map[pos['wing_token']] = f"{self.exchange}:{pos['wing_sym']}"
            if stale_map:
                refreshed = self.token_mgr.tick_client.refresh_if_stale(
                    self.kite, stale_map, max_age=5.0, cooldown=0.0,
                    warn_cb=lambda m: self.logger.sys('WARN', m, style='loss'),
                )
                if pos.get('opt_token') in refreshed:
                    trig_ltp = refreshed[pos['opt_token']]
                    pos['last_valid_exit_px'] = trig_ltp
            # Close main leg first, then unwind crash wing
            ok, ord_id, fill_px = place_live_order(
                self.kite, self.exchange, pos['opt_sym'], qty, exit_side,
                ref_ltp=trig_ltp if _valid_px(trig_ltp) else pos['last_valid_exit_px'],
                logger=self.logger, eng_tag=self.tag, is_exit=True,
            )
            exit_px = fill_px if (ok and _valid_px(fill_px)) else (trig_ltp if _valid_px(trig_ltp) else pos['last_valid_exit_px'])

            if pos['wing_sym'] is not None:
                w_ltp = get_live_ltp(pos['wing_token'])
                w_ok, _, w_fill = place_live_order(
                    self.kite, self.exchange, pos['wing_sym'], qty, 'SELL',
                    ref_ltp=w_ltp if _valid_px(w_ltp) else (pos['last_valid_wing_bid'] or 0.05),
                    logger=self.logger, eng_tag=self.tag, is_exit=True,
                )
                if w_ok and _valid_px(w_fill):
                    wing_exit_px = w_fill
            px_info = f"Trig: {trig_ltp:.2f} | Fill: {exit_px:.2f} (Ord: {ord_id})"
        else:
            # Paper Mode: call kite.quote() strictly on actual fill for real-world Ask/Bid
            syms = [pos['opt_sym']] + ([pos['wing_sym']] if pos['wing_sym'] else [])
            quotes = fetch_quotes_batched(self.kite, self.exchange, syms)
            q_main = quotes.get(pos['opt_sym'])
            if q_main:
                bid, ask, ltp = q_main
                exit_px = ask if pos['side'] == 'SELL' else bid
                if not _valid_px(exit_px):
                    exit_px = ltp if _valid_px(ltp) else trig_ltp
            else:
                exit_px = trig_ltp if _valid_px(trig_ltp) else pos['last_valid_exit_px']

            if pos['wing_sym'] is not None:
                q_wing = quotes.get(pos['wing_sym'])
                if q_wing and _valid_px(q_wing[0]):
                    wing_exit_px = q_wing[0]
            px_lbl = 'Ask' if pos['side'] == 'SELL' else 'Bid'
            px_info = f"Trig: {trig_ltp:.2f} | {px_lbl}: {exit_px:.2f}"

        mtm = self.compute_open_net_mtm(exit_px, wing_exit_px)
        self.realized_day_net_pnl += mtm['total_net']
        self.trades_pnl_list.append(round(mtm['total_net'], 2))

        slip_str = ""
        if exit_reason in ('HARD_SLM', 'BE_SLM'):
            slip = exit_px - pos['active_sl_price']
            slip_str = f" (SL: {pos['active_sl_price']:.2f}, Slip: {slip:+.2f})"
        elif exit_reason == 'CRISIS_SLM':
            slip = pos['active_sl_price'] - exit_px
            slip_str = f" (SL: {pos['active_sl_price']:.2f}, Slip: {slip:+.2f})"

        wing_str = f" | Wing: {mtm['wing_net']:+.2f}" if pos['wing_strike'] is not None else ""
        style = 'profit' if mtm['total_net'] >= 0.0 else 'loss'
        self.logger.banner(
            self.tag, f"B{pos['bullet']}_EXIT",
            f"{exit_reason:<12} | {pos['opt_type']} {pos['strike']} | {px_info}{slip_str} | "
            f"Gross: {mtm['main_gross']:+,.2f} | Chg: {mtm['total_chg']:.2f}{wing_str} | Net: {mtm['total_net']:+,.2f}",
            style=style,
        )

        append_tradebook_row(self.tradebook_path, [
            now_naive.strftime('%Y-%m-%d %H:%M:%S'), self.cadence,
            'LIVE' if self.live_mode == 1 else 'PAPER',
            self.symbol, self.active_exp_str, self.dte, pos['bullet'], pos['side'],
            pos['opt_type'], pos['strike'], pos['strike_note'], qty,
            pos['entry_price'], round(exit_px, 2), pos['active_sl_price'],
            exit_reason, round(mtm['total_chg'], 2),
            pos['wing_strike'] or '', round(mtm['wing_net'], 2),
            round(mtm['total_net'], 2), round(self.realized_day_net_pnl, 2),
            f"CLOSE_{exit_reason}",
        ])

        self.token_mgr.release([pos['opt_token'], pos['wing_token']])
        closed_meta = (pos['bullet'], pos['side'], pos['opt_type'])
        self.pos = None
        trim_memory()
        return closed_meta

    def _finish_day(self):
        self.state = 'DONE_FOR_DAY'
        if not self.summary_written:
            self.summary_written = True
            b_summary = ', '.join(f"B{i+1}: {p:+,.2f}" for i, p in enumerate(self.trades_pnl_list))
            self.logger.event(
                self.tag, 'DAY_SUM',
                f"{self.symbol:<8} | Trades: {len(self.trades_pnl_list)} [{b_summary}] | "
                f"DayNet: {self.realized_day_net_pnl:+,.2f} | CSV: {os.path.basename(self.daily_pnl_path)}",
                style='header',
            )
            append_daily_pnl_row(
                self.daily_pnl_path, self.today_date, self.cadence,
                'LIVE' if self.live_mode == 1 else 'PAPER',
                self.symbol, self.active_exp_str, self.dte,
                self.prev_vix, self.rcfg['regime'],
                self.trades_pnl_list, self.realized_day_net_pnl,
            )

    def _evaluate_ratchets(self, trade_net_mtm, day_net_mtm, is_5m_close):
        """Stage 2 (Net-MTM Breakeven) & Stage 3 (Uncapped Step-Trail). Returns True if state changed."""
        pos = self.pos
        if pos is None or pos['side'] != 'SELL':
            return False
        changed = False

        if (
            self.cfg['use_breakeven']
            and (not pos['be_moved'])
            and (is_5m_close or not self.cfg['be_confirm_on_5m_close'])
            and (trade_net_mtm >= self.rcfg['be_trigger'])
        ):
            pos['be_moved'] = True
            est_chg = commission(pos['qty'], pos['entry_price'], pos['entry_price'], self.charge_exchange)
            net_be_sl = round(max(0.05, pos['entry_price'] - (est_chg / pos['qty'])), 2)
            pos['active_sl_price'] = net_be_sl
            self.logger.signal(
                self.tag, f"B{pos['bullet']}_MGMT",
                f"MOVE_TO_BE | TradeNet: {trade_net_mtm:+,.2f} >= +{self.rcfg['be_trigger']:,.0f} | "
                f"Active SL -> {net_be_sl:.2f} (Net BE)",
            )
            changed = True

        if (
            self.cfg['use_step_trail']
            and (is_5m_close or not self.cfg['trail_confirm_on_5m_close'])
            and (day_net_mtm >= self.rcfg['trail_start'])
        ):
            steps = math.floor((day_net_mtm - self.rcfg['trail_start']) / self.rcfg['trail_step'])
            milestone = self.rcfg['trail_start'] + steps * self.rcfg['trail_step']
            new_floor = milestone - self.rcfg['trail_offset']
            if pos['profit_floor'] is None or new_floor > pos['profit_floor']:
                ev = 'TRAIL_ARMED' if pos['profit_floor'] is None else 'TRAIL_STEP'
                pos['profit_floor'] = new_floor
                self.logger.signal(
                    self.tag, f"B{pos['bullet']}_MGMT",
                    f"{ev:<11} | DayNet: {day_net_mtm:+,.2f} >= +{milestone:,.0f} | Profit Floor -> {new_floor:+,.2f}",
                )
                changed = True

        return changed

    def _evaluate_b2_twap_gate(self, eval_bar, bar_twap, now_naive):
        """One-shot B2 TWAP gate on the stop-out enclosing 5m bar close."""
        bar_close = eval_bar['close']
        bar_lbl = f"{eval_bar['open_dt'].strftime('%H:%M')}-{eval_bar['close_dt'].strftime('%H:%M')}"

        if self.b1_failed_opt_type == 'PE':
            if bar_close < bar_twap:
                if self.use_b2_hl:
                    self.b2_target_opt_type = 'CE'
                    self.b2_confirm_level = eval_bar['low']
                    self.state = 'WAIT_B2_CONFIRM'
                    self.logger.signal(
                        self.tag, 'B2_GATE',
                        f"PASS (SELL CE) | StopBar {bar_lbl} Close: {bar_close:,.2f} < TWAP: {bar_twap:,.2f} | "
                        f"Wait Spot < {self.b2_confirm_level:,.2f}",
                    )
                else:
                    self.logger.signal(
                        self.tag, 'B2_GATE',
                        f"PASS (SELL CE) | StopBar {bar_lbl} Close: {bar_close:,.2f} < TWAP: {bar_twap:,.2f}",
                    )
                    spot_px = get_live_ltp(self.spec['instrument_token']) or bar_close
                    if self._open_position(2, 'CE', 'SELL', spot_px, now_naive):
                        self.state = 'IN_TRADE'
                    else:
                        self._finish_day()
            else:
                self.logger.signal(
                    self.tag, 'B2_GATE',
                    f"FAIL (STAND DOWN) | StopBar {bar_lbl} Close: {bar_close:,.2f} >= TWAP: {bar_twap:,.2f}",
                )
                self._finish_day()
        else:
            if bar_close > bar_twap:
                if self.use_b2_hl:
                    self.b2_target_opt_type = 'PE'
                    self.b2_confirm_level = eval_bar['high']
                    self.state = 'WAIT_B2_CONFIRM'
                    self.logger.signal(
                        self.tag, 'B2_GATE',
                        f"PASS (SELL PE) | StopBar {bar_lbl} Close: {bar_close:,.2f} > TWAP: {bar_twap:,.2f} | "
                        f"Wait Spot > {self.b2_confirm_level:,.2f}",
                    )
                else:
                    self.logger.signal(
                        self.tag, 'B2_GATE',
                        f"PASS (SELL PE) | StopBar {bar_lbl} Close: {bar_close:,.2f} > TWAP: {bar_twap:,.2f}",
                    )
                    spot_px = get_live_ltp(self.spec['instrument_token']) or bar_close
                    if self._open_position(2, 'PE', 'SELL', spot_px, now_naive):
                        self.state = 'IN_TRADE'
                    else:
                        self._finish_day()
            else:
                self.logger.signal(
                    self.tag, 'B2_GATE',
                    f"FAIL (STAND DOWN) | StopBar {bar_lbl} Close: {bar_close:,.2f} <= TWAP: {bar_twap:,.2f}",
                )
                self._finish_day()

    # ---- Event 1: Completed 5-Minute Spot Candle ----
    def on_5m_candle_close(self, bar, bar_twap, bars_by_close, orh, orl, now_naive):
        """Handles 5m-bar signals, opposite flips, B2 TWAP gate, diagnostics & ratchets. Returns True if state changed."""
        if self.state == 'DONE_FOR_DAY':
            return False

        changed = False
        bar_close_dt = bar['close_dt']
        bar_close_sec = dt_to_sec(bar_close_dt)
        c_px = bar['close']

        # 1. IN_TRADE 5m Diagnostics & 5m-Gated Ratchets
        if self.state == 'IN_TRADE' and self.pos is not None:
            if bar_close_dt > self.pos['entry_ts']:
                pos = self.pos
                opt_ltp = get_live_ltp(pos['opt_token'])
                curr_px = opt_ltp if opt_ltp > 0.0 else pos['last_valid_exit_px']
                wing_ltp = get_live_ltp(pos['wing_token']) if pos['wing_token'] else None
                curr_wing = wing_ltp if (wing_ltp and wing_ltp > 0.0) else pos['last_valid_wing_bid']

                # Intrabar SL-Miss Diagnostic (Audit Warning Only)
                if pos['side'] == 'SELL' and pos['entry_spot'] > 0.0:
                    adverse_breach = False
                    adv_pct = 0.0
                    if not pos['be_moved']:
                        if pos['opt_type'] == 'PE':
                            adv_pct = (pos['entry_spot'] - bar['low']) / pos['entry_spot']
                            adverse_breach = adv_pct >= self.rcfg['spot_room_pct']
                        else:
                            adv_pct = (bar['high'] - pos['entry_spot']) / pos['entry_spot']
                            adverse_breach = adv_pct >= self.rcfg['spot_room_pct']
                    else:
                        if pos['opt_type'] == 'PE' and bar['low'] <= pos['entry_spot']:
                            adverse_breach = True
                            adv_pct = (pos['entry_spot'] - bar['low']) / pos['entry_spot']
                        elif pos['opt_type'] == 'CE' and bar['high'] >= pos['entry_spot']:
                            adverse_breach = True
                            adv_pct = (bar['high'] - pos['entry_spot']) / pos['entry_spot']

                    if adverse_breach:
                        pos['intrabar_flags'] += 1
                        ext_lbl = 'Low' if pos['opt_type'] == 'PE' else 'High'
                        ext_val = bar['low'] if pos['opt_type'] == 'PE' else bar['high']
                        self.logger.event(
                            self.tag, 'WARN',
                            f"INTRABAR_RISK | 5m Spot {ext_lbl} {ext_val:,.2f} ({adv_pct*100:+.2f}% adv) | "
                            f"Opt LTP {curr_px:.2f} < SL {pos['active_sl_price']:.2f}",
                            style='loss',
                        )

                # Stage 2 BE & Stage 3 Step-Trail Ratchets
                if pos['side'] == 'SELL' and (self.cfg['use_breakeven'] or self.cfg['use_step_trail']):
                    mtm = self.compute_open_net_mtm(curr_px, curr_wing)
                    if self._evaluate_ratchets(mtm['total_net'], self.realized_day_net_pnl + mtm['total_net'], is_5m_close=True):
                        changed = True
            return changed

        # 2. WAIT_B1 (1-Hour Opening Range Breakout)
        if self.state == 'WAIT_B1':
            if bar_close_sec > self.b1_cutoff_sec:
                self.logger.signal(
                    self.tag, 'NO_TRADE',
                    f"{'0-DTE ' if self.dte == 0 else ''}B1 Cutoff Reached | No Breakout",
                )
                self._finish_day()
                return True

            if c_px > orh:
                opt_type = 'PE' if self.rcfg['mode'] == 'SELL' else 'CE'
                side = 'SELL' if self.rcfg['mode'] == 'SELL' else 'BUY'
                if self.use_hl_entry:
                    self.b1_dir = 'UP'
                    self.b1_opt_type = opt_type
                    self.b1_side = side
                    self.b1_confirm_level = bar['high']
                    self.b1_sig_ts = bar_close_dt
                    self.state = 'WAIT_B1_CONFIRM'
                    self.logger.signal(
                        self.tag, 'B1_SIG',
                        f"BREAKOUT UP | Close: {c_px:,.2f} > ORH: {orh:,.2f} | Wait Spot > {self.b1_confirm_level:,.2f}",
                    )
                else:
                    self.logger.signal(self.tag, 'B1_SIG', f"BREAKOUT UP | Close: {c_px:,.2f} > ORH: {orh:,.2f}")
                    spot_px = get_live_ltp(self.spec['instrument_token']) or c_px
                    if self._open_position(1, opt_type, side, spot_px, now_naive):
                        self.state = 'IN_TRADE'
                    else:
                        self._finish_day()
                return True

            if c_px < orl:
                opt_type = 'CE' if self.rcfg['mode'] == 'SELL' else 'PE'
                side = 'SELL' if self.rcfg['mode'] == 'SELL' else 'BUY'
                if self.use_hl_entry:
                    self.b1_dir = 'DN'
                    self.b1_opt_type = opt_type
                    self.b1_side = side
                    self.b1_confirm_level = bar['low']
                    self.b1_sig_ts = bar_close_dt
                    self.state = 'WAIT_B1_CONFIRM'
                    self.logger.signal(
                        self.tag, 'B1_SIG',
                        f"BREAKDOWN DN | Close: {c_px:,.2f} < ORL: {orl:,.2f} | Wait Spot < {self.b1_confirm_level:,.2f}",
                    )
                else:
                    self.logger.signal(self.tag, 'B1_SIG', f"BREAKDOWN DN | Close: {c_px:,.2f} < ORL: {orl:,.2f}")
                    spot_px = get_live_ltp(self.spec['instrument_token']) or c_px
                    if self._open_position(1, opt_type, side, spot_px, now_naive):
                        self.state = 'IN_TRADE'
                    else:
                        self._finish_day()
                return True
            return False

        # 3. WAIT_B1_CONFIRM (Opposite Breakout Flip on Unconfirmed Signal)
        if self.state == 'WAIT_B1_CONFIRM':
            if bar_close_sec > self.b1_cutoff_sec:
                self.logger.signal(self.tag, 'NO_TRADE', "B1 Cutoff Reached | Signal Candle H/L Not Broken")
                self._finish_day()
                return True
            if self.b1_sig_ts is not None and bar_close_dt > self.b1_sig_ts:
                if self.b1_dir == 'UP' and c_px < orl:
                    self.b1_dir = 'DN'
                    self.b1_opt_type = 'CE' if self.rcfg['mode'] == 'SELL' else 'PE'
                    self.b1_side = 'SELL' if self.rcfg['mode'] == 'SELL' else 'BUY'
                    self.b1_confirm_level = bar['low']
                    self.b1_sig_ts = bar_close_dt
                    self.logger.signal(
                        self.tag, 'B1_SIG',
                        f"BREAKDOWN DN (Flips unconfirmed UP) | Close: {c_px:,.2f} < ORL: {orl:,.2f} | Wait Spot < {self.b1_confirm_level:,.2f}",
                    )
                    return True
                if self.b1_dir == 'DN' and c_px > orh:
                    self.b1_dir = 'UP'
                    self.b1_opt_type = 'PE' if self.rcfg['mode'] == 'SELL' else 'CE'
                    self.b1_side = 'SELL' if self.rcfg['mode'] == 'SELL' else 'BUY'
                    self.b1_confirm_level = bar['high']
                    self.b1_sig_ts = bar_close_dt
                    self.logger.signal(
                        self.tag, 'B1_SIG',
                        f"BREAKOUT UP (Flips unconfirmed DN) | Close: {c_px:,.2f} > ORH: {orh:,.2f} | Wait Spot > {self.b1_confirm_level:,.2f}",
                    )
                    return True
            return False

        # 4. WAIT_B2_BAR_CLOSE (Evaluate One-Shot TWAP Gate on Enclosing 5m Bar)
        if self.state == 'WAIT_B2_BAR_CLOSE':
            if self.b2_eval_ts is not None and bar_close_dt >= self.b2_eval_ts:
                eval_entry = bars_by_close.get(self.b2_eval_ts)
                if eval_entry is None:
                    self.logger.event(self.tag, 'WARN', f"B2_GATE SKIPPED | Spot bar missing for {self.b2_eval_ts.strftime('%H:%M')}", style='loss')
                    self._finish_day()
                    return True
                self._evaluate_b2_twap_gate(eval_entry[0], eval_entry[1], now_naive)
                return True
            return False

        # 5. WAIT_B3 (Optional Red-Day OR Reclaim — Non-Friday)
        if self.state == 'WAIT_B3':
            if bar_close_sec > self.b3_cutoff_sec:
                self.logger.signal(self.tag, 'B3_DONE', f"B3 Cutoff ({self.cfg['b3_cutoff']}) Reached | No OR Reclaim")
                self._finish_day()
                return True
            if self.b2_exit_ts is not None and bar_close_dt > self.b2_exit_ts:
                if c_px > orh:
                    if self.use_hl_entry:
                        self.b3_target_opt_type = 'PE'
                        self.b3_confirm_level = bar['high']
                        self.b3_sig_ts = bar_close_dt
                        self.state = 'WAIT_B3_CONFIRM'
                        self.logger.signal(
                            self.tag, 'B3_SIG',
                            f"ORH RECLAIM | Close: {c_px:,.2f} > ORH: {orh:,.2f} | Wait Spot > {self.b3_confirm_level:,.2f}",
                        )
                    else:
                        self.logger.signal(self.tag, 'B3_SIG', f"ORH RECLAIM | Close: {c_px:,.2f} > ORH: {orh:,.2f}")
                        spot_px = get_live_ltp(self.spec['instrument_token']) or c_px
                        if self._open_position(3, 'PE', 'SELL', spot_px, now_naive):
                            self.state = 'IN_TRADE'
                        else:
                            self._finish_day()
                    return True
                if c_px < orl:
                    if self.use_hl_entry:
                        self.b3_target_opt_type = 'CE'
                        self.b3_confirm_level = bar['low']
                        self.b3_sig_ts = bar_close_dt
                        self.state = 'WAIT_B3_CONFIRM'
                        self.logger.signal(
                            self.tag, 'B3_SIG',
                            f"ORL RECLAIM | Close: {c_px:,.2f} < ORL: {orl:,.2f} | Wait Spot < {self.b3_confirm_level:,.2f}",
                        )
                    else:
                        self.logger.signal(self.tag, 'B3_SIG', f"ORL RECLAIM | Close: {c_px:,.2f} < ORL: {orl:,.2f}")
                        spot_px = get_live_ltp(self.spec['instrument_token']) or c_px
                        if self._open_position(3, 'CE', 'SELL', spot_px, now_naive):
                            self.state = 'IN_TRADE'
                        else:
                            self._finish_day()
                    return True
            return False

        # 6. WAIT_B3_CONFIRM (Opposite Reclaim Flip)
        if self.state == 'WAIT_B3_CONFIRM':
            if bar_close_sec > self.b3_cutoff_sec:
                self.logger.signal(self.tag, 'B3_DONE', "B3 Confirmation Cutoff Reached | STAND DOWN")
                self._finish_day()
                return True
            if self.b3_sig_ts is not None and bar_close_dt > self.b3_sig_ts:
                if self.b3_target_opt_type == 'PE' and c_px < orl:
                    self.b3_target_opt_type = 'CE'
                    self.b3_confirm_level = bar['low']
                    self.b3_sig_ts = bar_close_dt
                    self.logger.signal(
                        self.tag, 'B3_SIG',
                        f"ORL RECLAIM (Flips unconfirmed UP) | Close: {c_px:,.2f} < ORL: {orl:,.2f} | Wait Spot < {self.b3_confirm_level:,.2f}",
                    )
                    return True
                if self.b3_target_opt_type == 'CE' and c_px > orh:
                    self.b3_target_opt_type = 'PE'
                    self.b3_confirm_level = bar['high']
                    self.b3_sig_ts = bar_close_dt
                    self.logger.signal(
                        self.tag, 'B3_SIG',
                        f"ORH RECLAIM (Flips unconfirmed DN) | Close: {c_px:,.2f} > ORH: {orh:,.2f} | Wait Spot > {self.b3_confirm_level:,.2f}",
                    )
                    return True
        return False

    # ---- Event 2: Engine Monitoring Tick (1s for '1s', :00s for '60s') ----
    def on_monitor_tick(self, now_naive, now_sec, spot_ltp, bars_by_close):
        """
        Zero-allocation hot-path evaluation on Redis LTP.
        Returns True iff engine state mutated (triggering atomic JSON save).
        """
        if self.state == 'DONE_FOR_DAY':
            return False

        # 1. IN_TRADE Exit Precedence
        if self.state == 'IN_TRADE' and self.pos is not None:
            pos = self.pos
            stale_map = {}
            if pos.get('opt_token') and pos.get('opt_sym'):
                stale_map[pos['opt_token']] = f"{self.exchange}:{pos['opt_sym']}"
            if pos.get('wing_token') and pos.get('wing_sym'):
                stale_map[pos['wing_token']] = f"{self.exchange}:{pos['wing_sym']}"
            if stale_map:
                self.token_mgr.tick_client.refresh_if_stale(
                    self.kite, stale_map, max_age=20.0, cooldown=10.0,
                    warn_cb=lambda m: self.logger.sys('WARN', m, style='loss'),
                )
            opt_ltp = get_live_ltp(pos['opt_token'])
            if opt_ltp > 0.0:
                pos['last_valid_exit_px'] = opt_ltp
            wing_ltp = get_live_ltp(pos['wing_token']) if pos['wing_token'] else None
            if wing_ltp and wing_ltp > 0.0:
                pos['last_valid_wing_bid'] = wing_ltp

            # CHECK 1: Hard EOD Exit (15:25 IST)
            if now_sec >= self.eod_sec:
                trig_px = opt_ltp if opt_ltp > 0.0 else pos['last_valid_exit_px']
                self._close_position('EOD_EXIT', trig_px, now_naive)
                self._finish_day()
                return True

            # Skip price checks on the exact entry timestamp or if no valid tick yet
            if now_naive <= pos['entry_ts'] or opt_ltp <= 0.0:
                return False

            # Lazy MTM calculation: only compute charges when MTM-based rules are active
            need_mtm = (
                (pos['profit_floor'] is not None)
                or self.cfg['use_fixed_target']
                or (pos['side'] == 'SELL' and self.cfg['use_breakeven'] and not pos['be_moved'] and not self.cfg['be_confirm_on_5m_close'])
                or (pos['side'] == 'SELL' and self.cfg['use_step_trail'] and not self.cfg['trail_confirm_on_5m_close'])
            )
            trade_net_mtm = 0.0
            day_net_mtm = 0.0
            if need_mtm:
                curr_wing = wing_ltp if (wing_ltp and wing_ltp > 0.0) else pos['last_valid_wing_bid']
                mtm = self.compute_open_net_mtm(opt_ltp, curr_wing)
                trade_net_mtm = mtm['total_net']
                day_net_mtm = self.realized_day_net_pnl + trade_net_mtm

            # CHECK 2: Trail Floor / SL (Before any ratchet)
            exit_reason = None
            if pos['side'] == 'SELL':
                if pos['profit_floor'] is not None and day_net_mtm <= pos['profit_floor']:
                    exit_reason = 'TRAIL_FLOOR'
                elif opt_ltp >= pos['active_sl_price']:
                    exit_reason = 'BE_SLM' if pos['be_moved'] else 'HARD_SLM'
            else:
                if opt_ltp <= pos['active_sl_price']:
                    exit_reason = 'CRISIS_SLM'

            # CHECK 3: Fixed Day Net MTM Target
            if exit_reason is None and self.cfg['use_fixed_target'] and day_net_mtm >= self.fixed_target_inr:
                exit_reason = 'FIXED_TARGET'

            # CHECK 4: Dust Exit (SELL only)
            if exit_reason is None and pos['side'] == 'SELL' and self.cfg['use_dust_exit']:
                if 0.0 < opt_ltp < self.dust_thresh:
                    exit_reason = 'DUST_EXIT'

            if exit_reason is not None:
                closed_bullet, closed_side, closed_opt_type = self._close_position(exit_reason, opt_ltp, now_naive)

                if exit_reason == 'FIXED_TARGET' or closed_side == 'BUY':
                    self._finish_day()
                    return True

                if closed_bullet == 1:
                    eligible = (
                        (exit_reason == 'HARD_SLM')
                        or (exit_reason == 'BE_SLM' and self.cfg['b2_allow_after_be'])
                    )
                    if not eligible:
                        if exit_reason == 'BE_SLM':
                            self.logger.signal(self.tag, 'B2_GATE', "SKIPPED (BE scratch stand-down enabled)")
                        self._finish_day()
                        return True
                    if now_sec > self.b2_cutoff_sec:
                        self.logger.signal(self.tag, 'B2_GATE', f"SKIPPED (Stop-out after {self.cfg['b2_stop_cutoff']} cutoff)")
                        self._finish_day()
                        return True

                    self.b1_failed_opt_type = closed_opt_type
                    self.b2_eval_ts = get_enclosing_5m_close(now_naive)
                    self.state = 'WAIT_B2_BAR_CLOSE'

                    # If the enclosing bar is already fetched in memory, evaluate immediately
                    eval_entry = bars_by_close.get(self.b2_eval_ts)
                    if eval_entry is not None:
                        self._evaluate_b2_twap_gate(eval_entry[0], eval_entry[1], now_naive)
                    else:
                        self.logger.signal(
                            self.tag, 'B2_WAIT',
                            f"Enclosing 5m bar closes at {self.b2_eval_ts.strftime('%H:%M:%S')} | Waiting for TWAP gate",
                        )
                    return True

                if closed_bullet == 2:
                    if (
                        self.cfg['enable_bullet_3']
                        and (not self.is_friday)
                        and (self.realized_day_net_pnl < 0.0)
                        and (now_sec <= self.b3_cutoff_sec)
                        and (exit_reason in ('HARD_SLM', 'BE_SLM'))
                    ):
                        self.b2_exit_ts = now_naive
                        self.state = 'WAIT_B3'
                        self.logger.signal(
                            self.tag, 'B3_ARMED',
                            f"Red Day ({self.realized_day_net_pnl:+,.2f}) <= {self.cfg['b3_cutoff']} | "
                            f"Wait 5m ORH/ORL Reclaim (Tight SL: +{self.rcfg['sl_b3']})",
                        )
                    else:
                        self._finish_day()
                    return True

                # Bullet #3 terminal lock
                self._finish_day()
                return True

            # Survived tick: evaluate intrabar BE / Trail ratchets if 5m confirmation disabled
            if need_mtm and pos['side'] == 'SELL':
                return self._evaluate_ratchets(trade_net_mtm, day_net_mtm, is_5m_close=False)
            return False

        # 2. WAIT_B1 Cutoff Check
        if self.state == 'WAIT_B1':
            if now_sec > self.b1_cutoff_sec:
                self.logger.signal(self.tag, 'NO_TRADE', f"{'0-DTE ' if self.dte == 0 else ''}B1 Cutoff Reached | No Breakout")
                self._finish_day()
                return True
            return False

        # 3. WAIT_B1_CONFIRM (HIGH_LOW Breakout Candle H/L Break)
        if self.state == 'WAIT_B1_CONFIRM':
            if now_sec > self.b1_cutoff_sec:
                self.logger.signal(self.tag, 'NO_TRADE', "B1 Cutoff Reached | Signal Candle H/L Not Broken")
                self._finish_day()
                return True
            if spot_ltp > 0.0 and self.b1_sig_ts is not None and now_naive > self.b1_sig_ts:
                confirmed = (
                    (self.b1_dir == 'UP' and spot_ltp > self.b1_confirm_level)
                    or (self.b1_dir == 'DN' and spot_ltp < self.b1_confirm_level)
                )
                if confirmed:
                    self.logger.signal(
                        self.tag, 'B1_CONF',
                        f"Spot {spot_ltp:,.2f} broke {self.b1_confirm_level:,.2f} | Entering {self.b1_side} {self.b1_opt_type}",
                    )
                    if self._open_position(1, self.b1_opt_type, self.b1_side, spot_ltp, now_naive):
                        self.state = 'IN_TRADE'
                    else:
                        self._finish_day()
                    return True
            return False

        # 4. WAIT_B2_CONFIRM (Stop-Out Candle Low/High Break)
        if self.state == 'WAIT_B2_CONFIRM':
            if now_sec > self.b3_cutoff_sec:
                self.logger.signal(self.tag, 'B2_WAIT', f"Confirmation Cutoff ({self.cfg['b3_cutoff']}) Reached -> STAND DOWN")
                self._finish_day()
                return True
            if spot_ltp > 0.0 and self.b2_eval_ts is not None and now_naive > self.b2_eval_ts:
                confirmed = (
                    (self.b2_target_opt_type == 'CE' and spot_ltp < self.b2_confirm_level)
                    or (self.b2_target_opt_type == 'PE' and spot_ltp > self.b2_confirm_level)
                )
                if confirmed:
                    self.logger.signal(
                        self.tag, 'B2_CONF',
                        f"Spot {spot_ltp:,.2f} broke {self.b2_confirm_level:,.2f} | Entering SELL {self.b2_target_opt_type}",
                    )
                    if self._open_position(2, self.b2_target_opt_type, 'SELL', spot_ltp, now_naive):
                        self.state = 'IN_TRADE'
                    else:
                        self._finish_day()
                    return True
            return False

        # 5. WAIT_B3 Cutoff Check
        if self.state == 'WAIT_B3':
            if now_sec > self.b3_cutoff_sec:
                self.logger.signal(self.tag, 'B3_DONE', f"B3 Cutoff ({self.cfg['b3_cutoff']}) Reached | No OR Reclaim")
                self._finish_day()
                return True
            return False

        # 6. WAIT_B3_CONFIRM (OR-Reclaim Candle H/L Break)
        if self.state == 'WAIT_B3_CONFIRM':
            if now_sec > self.b3_cutoff_sec:
                self.logger.signal(self.tag, 'B3_DONE', "B3 Confirmation Cutoff Reached -> STAND DOWN")
                self._finish_day()
                return True
            if spot_ltp > 0.0 and self.b3_sig_ts is not None and now_naive > self.b3_sig_ts:
                confirmed = (
                    (self.b3_target_opt_type == 'PE' and spot_ltp > self.b3_confirm_level)
                    or (self.b3_target_opt_type == 'CE' and spot_ltp < self.b3_confirm_level)
                )
                if confirmed:
                    self.logger.signal(
                        self.tag, 'B3_CONF',
                        f"Spot {spot_ltp:,.2f} broke {self.b3_confirm_level:,.2f} | Entering SELL {self.b3_target_opt_type}",
                    )
                    if self._open_position(3, self.b3_target_opt_type, 'SELL', spot_ltp, now_naive):
                        self.state = 'IN_TRADE'
                    else:
                        self._finish_day()
                    return True
            return False

        return False

    # ---- Event 3: Throttled 1-Minute Heartbeat Log (:00s) ----
    def log_minute_heartbeat(self, spot_ltp, orh, orl, now_ist):
        if self.state == 'DONE_FOR_DAY':
            return
        if self.state == 'IN_TRADE' and self.pos is not None:
            pos = self.pos
            opt_ltp = get_live_ltp(pos['opt_token'])
            px = opt_ltp if opt_ltp > 0.0 else pos['last_valid_exit_px']
            w_ltp = get_live_ltp(pos['wing_token']) if pos['wing_token'] else None
            w_px = w_ltp if (w_ltp and w_ltp > 0.0) else pos['last_valid_wing_bid']
            mtm = self.compute_open_net_mtm(px, w_px)
            pos_net = mtm['total_net']
            day_net = self.realized_day_net_pnl + pos_net
            flr_str = f" | Flr: {pos['profit_floor']:+,.0f}" if pos['profit_floor'] is not None else ""
            self.logger.heartbeat(
                self.tag, 'MONITOR',
                f"B{pos['bullet']} {pos['opt_type']} {pos['strike']} | LTP: {px:.2f} (Ent: {pos['entry_price']:.2f} | "
                f"SL: {pos['active_sl_price']:.2f}{flr_str}) | Spot: {spot_ltp:,.2f} | Pos: {pos_net:+,.2f} | Day: {day_net:+,.2f}",
                ts=now_ist,
            )
        elif self.state == 'WAIT_B1_CONFIRM':
            cmp_sym = '>' if self.b1_dir == 'UP' else '<'
            self.logger.heartbeat(
                self.tag, 'WAIT_B1C',
                f"Spot: {spot_ltp:,.2f} | Wait {cmp_sym} {self.b1_confirm_level:,.2f} | Day: {self.realized_day_net_pnl:+,.2f}",
                ts=now_ist,
            )
        elif self.state == 'WAIT_B2_CONFIRM':
            cmp_sym = '<' if self.b2_target_opt_type == 'CE' else '>'
            self.logger.heartbeat(
                self.tag, 'WAIT_B2C',
                f"Spot: {spot_ltp:,.2f} | Wait {cmp_sym} {self.b2_confirm_level:,.2f} | Day: {self.realized_day_net_pnl:+,.2f}",
                ts=now_ist,
            )
        elif self.state == 'WAIT_B3_CONFIRM':
            cmp_sym = '>' if self.b3_target_opt_type == 'PE' else '<'
            self.logger.heartbeat(
                self.tag, 'WAIT_B3C',
                f"Spot: {spot_ltp:,.2f} | Wait {cmp_sym} {self.b3_confirm_level:,.2f} | Day: {self.realized_day_net_pnl:+,.2f}",
                ts=now_ist,
            )
        else:
            or_str = f" | OR: [{orl:,.2f}..{orh:,.2f}]" if (orh is not None and orl is not None) else ""
            self.logger.heartbeat(
                self.tag, self.state[:8],
                f"Spot: {spot_ltp:,.2f}{or_str} | Day: {self.realized_day_net_pnl:+,.2f}",
                ts=now_ist,
            )


# ─────────────────────────────────────────────────────────────────────────────
# 12. ATOMIC INTRADAY JSON STATE & BROKER RECONCILIATION
# ─────────────────────────────────────────────────────────────────────────────
def save_intraday_state(json_mod, state_path, session_meta, engines):
    payload = {
        'date': session_meta['date'],
        'symbol': session_meta['symbol'],
        'active_exp_str': session_meta['active_exp_str'],
        'dte': session_meta['dte'],
        'active_cal_dte': session_meta['active_cal_dte'],
        'prev_vix': session_meta['prev_vix'],
        'rcfg': session_meta['rcfg'],
        'orh': session_meta['orh'],
        'orl': session_meta['orl'],
        'or_locked': session_meta['or_locked'],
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
    kite.positions(). If broker net quantity is already 0, locks engine to DONE_FOR_DAY.
    """
    if eng.live_mode != 1 or eng.state != 'IN_TRADE' or eng.pos is None:
        return False

    opt_sym = eng.pos['opt_sym']
    positions_data = None
    for _ in range(4):
        try:
            positions_data = kite.positions()
            if positions_data is not None:
                break
        except Exception:
            time.sleep(0.4)

    if positions_data is None:
        logger.event(eng.tag, 'WARN', f"Broker reconciliation failed (API unreachable); keeping IN_TRADE for {opt_sym}", style='loss')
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
        logger.event(
            eng.tag, 'RECON_FL',
            f"Broker position is FLAT (0 qty) for {opt_sym} -> Releasing token & locking DONE_FOR_DAY",
            style='loss',
        )
        eng.token_mgr.release([eng.pos['opt_token'], eng.pos['wing_token']])
        eng.pos = None
        eng._finish_day()
        return True

    logger.event(
        eng.tag, 'RECON_OK',
        f"Broker confirmed {opt_sym} net qty {net_qty:+d} | Resuming IN_TRADE (SL: {eng.pos['active_sl_price']:.2f})",
        style='profit',
    )
    return False


# ─────────────────────────────────────────────────────────────────────────────
# 13. LIVE TRADING WORKER PROCESS
# ─────────────────────────────────────────────────────────────────────────────
def resolve_active_cadences(day_cfg):
    """
    Returns list of (cadence, live_mode) pairs sorted LIVE-first, enforcing
    the hard Dual-Live safety lock.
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
    log_path = os.path.join(results_dir, f"v31_live_{today_str}.log") if CONFIG.get('log_to_file', True) else None
    state_path = os.path.join(results_dir, "intraday_state.json")
    logger = DozzleLogger(use_ansi=CONFIG.get('use_ansi_colors', True), log_file_path=log_path)

    try:
        day_cfg = resolve_day_config(CONFIG, today_date)
        mon_mode, cadence_pairs = resolve_active_cadences(day_cfg)

        with open(os.path.join(CONFIG_PATH, 'auth.txt'), mode='r', encoding='utf-8') as f:
            auth_parts = f.read().strip().split(',')
        api_key, access_token = auth_parts[0].strip(), auth_parts[1].strip()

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

        inst_csv_path = os.path.join(GD_PATH, 'instrument_tokens.csv')

        if saved_state is not None:
            symbol = saved_state['symbol']
            active_exp_str = saved_state['active_exp_str']
            dte = int(saved_state['dte'])
            active_cal_dte = int(saved_state['active_cal_dte'])
            prev_vix = float(saved_state['prev_vix'])
            rcfg = saved_state['rcfg']
            orh = saved_state.get('orh')
            orl = saved_state.get('orl')
            or_locked = bool(saved_state.get('or_locked', False))
        else:
            expiry_map = scan_upcoming_expiries(inst_csv_path, today_date)
            symbol, exp_info, skip_reason = select_session_instrument(today_date, expiry_map, day_cfg, logger)
            if symbol is None:
                logger.sys('DAY_SKIP', f"{today_str} ({today_date.strftime('%a')}) | {skip_reason}", style='header')
                return

            dte = exp_info['dte']
            prev_vix = fetch_prior_day_vix(kite, today_date, logger)
            rcfg = resolve_vix_regime(prev_vix, symbol, dte, day_cfg)

            if rcfg['mode'] == 'SIT_OUT':
                logger.sys(
                    'DAY_SKIP',
                    f"{symbol:<8} ({today_date.strftime('%a')}) | Exp: {exp_info['expiry_str']} ({dte}-DTE) | "
                    f"PrevVIX: {prev_vix:.2f} [CRISIS > {day_cfg['vix_crisis_thresh']:.0f} -> SIT OUT]",
                    style='header',
                )
                return

            if rcfg['mode'] == 'CRISIS_BUY':
                if exp_info['next_expiry'] is None:
                    logger.sys('WARN', f"{symbol} | CRISIS_BUY skipped: next-week expiry missing", style='loss')
                    return
                nxt_dt, active_exp_str = exp_info['next_expiry']
                active_cal_dte = (nxt_dt - today_date).days
            else:
                active_exp_str = exp_info['expiry_str']
                active_cal_dte = exp_info['calendar_dte']

            orh, orl, or_locked = None, None, False

        spec = INSTRUMENT_SPECS[symbol]
        options_map, active_lot_size = load_expiry_contracts(
            inst_csv_path, spec['sym'], f"{spec['exchange']}-OPT", active_exp_str,
            fallback_lot_size=spec['lot_size'], today_date=today_date, logger=logger,
        )

        if saved_state is None:
            rcfg['lot_size'] = active_lot_size
            rcfg['qty'] = rcfg['lots'] * active_lot_size
        else:
            saved_lot = rcfg.get('lot_size')
            if saved_lot is not None and int(saved_lot) != active_lot_size:
                logger.sys(
                    'WARN',
                    f"Saved intraday_state.json lot_size={saved_lot} differs from current CSV lot_size={active_lot_size}.",
                    style='loss',
                )
            elif saved_lot is None and rcfg.get('qty') != rcfg.get('lots', 0) * active_lot_size:
                logger.sys(
                    'WARN',
                    f"Saved intraday_state.json qty={rcfg.get('qty')} differs from lots*CSV_lot_size={rcfg.get('lots', 0) * active_lot_size}. Keeping saved qty for resume safety.",
                    style='loss',
                )

        # Start RedisTickClient & subscribe index token
        tick_client = RedisTickClient(live_market_data, tick_lock)
        tick_client.start()
        token_mgr = TokenSubscriptionManager(tick_client)
        token_mgr.acquire([spec['instrument_token']])

        # Instantiate active engines (LIVE-first)
        engines = [
            StrategyEngine(
                cadence=cad, live_mode=lm, symbol=symbol, today_date=today_date,
                active_exp_str=active_exp_str, dte=dte, active_cal_dte=active_cal_dte,
                prev_vix=prev_vix, rcfg=rcfg, cfg=day_cfg, kite=kite,
                options_map=options_map, token_mgr=token_mgr, logger=logger,
                results_dir=results_dir,
            )
            for cad, lm in cadence_pairs
        ]

        session_meta = {
            'date': today_str,
            'symbol': symbol,
            'active_exp_str': active_exp_str,
            'dte': dte,
            'active_cal_dte': active_cal_dte,
            'prev_vix': prev_vix,
            'rcfg': rcfg,
            'orh': orh,
            'orl': orl,
            'or_locked': or_locked,
        }

        # ---- Print Startup / Resume Banner ----
        mode_desc = ", ".join(f"{c.upper()}={'LIVE' if lm == 1 else 'PPR'}" for c, lm in cadence_pairs)
        logger.sep('=')
        logger.sys(
            'DAY_INIT',
            f"{symbol:<8} ({today_date.strftime('%a')}) | Exp: {active_exp_str} ({dte}-DTE) | Mode: {mon_mode} ({mode_desc})",
        )
        if rcfg['mode'] == 'SELL':
            flr_lbl = f"ATMFloor:{rcfg['atm_floor']:.0f}" if rcfg['atm_floor'] > 0 else (
                f"OTMFloor:{rcfg['otm_floor']:.0f}" if rcfg['otm_floor'] > 0 else "NoFloor"
            )
            logger.sys(
                'VIX_LOCK',
                f"PrevVIX: {prev_vix:.2f} [{rcfg['regime']}] | Lots: {rcfg['lots']} ({rcfg['qty']} | Lot: {rcfg.get('lot_size', active_lot_size)}, Fallback: {spec['lot_size']}) | "
                f"SL: +{rcfg['sl_b12']} (B3: +{rcfg['sl_b3']}) | Strike: {rcfg['strike_rule']} ({flr_lbl})",
            )
        else:
            logger.sys(
                'VIX_LOCK',
                f"PrevVIX: {prev_vix:.2f} [CRISIS_BUY] | Lots: {rcfg['lots']} ({rcfg['qty']} | Lot: {rcfg.get('lot_size', active_lot_size)}, Fallback: {spec['lot_size']}) | "
                f"SL: -{rcfg['sl_b12']} | Next-Week Deep-ITM ~{day_cfg['crisis_buy_target_delta']:.2f}D",
            )
        dust_px = day_cfg['dust_price_nifty'] if symbol == 'NIFTY 50' else day_cfg['dust_price_sensex']
        logger.sys(
            'CONFIG',
            f"Entry: {day_cfg['entry_mode']} | BE: {'ON' if day_cfg['use_breakeven'] else 'OFF'} | "
            f"Trail: {'ON' if day_cfg['use_step_trail'] else 'OFF'} | Target: {'ON' if day_cfg['use_fixed_target'] else 'OFF'} | "
            f"Dust: {'<' + str(dust_px) if day_cfg['use_dust_exit'] else 'OFF'} | "
            f"Wings: {'ON' if day_cfg['use_crash_wings'] else 'OFF'} | "
            f"B3: {'ON' if (day_cfg['enable_bullet_3'] and today_date.isoweekday() != 5) else 'OFF'}",
        )

        # ---- In-Memory Today's 5m Bars + Expanding TWAP State ----
        today_bars = []
        bars_by_close = {}   # close_dt -> (bar_dict, twap_at_bar)
        twap_sum = 0.0
        twap_count = 0
        last_bar_open_dt = None

        def _ingest_bars(bar_list, reset=False):
            nonlocal twap_sum, twap_count, last_bar_open_dt
            if reset:
                today_bars.clear()
                bars_by_close.clear()
                twap_sum = 0.0
                twap_count = 0
                last_bar_open_dt = None
            newly_added = []
            for b in bar_list:
                if b['open_dt'].date() != today_date:
                    continue
                if last_bar_open_dt is not None and b['open_dt'] <= last_bar_open_dt:
                    continue
                tp = (b['high'] + b['low'] + b['close']) / 3.0
                twap_sum += tp
                twap_count += 1
                twap_val = twap_sum / twap_count
                today_bars.append(b)
                bars_by_close[b['close_dt']] = (b, twap_val)
                last_bar_open_dt = b['open_dt']
                newly_added.append((b, twap_val))
            return newly_added

        or_start_t = datetime.strptime(day_cfg['or_start_time'], '%H:%M').time()
        or_end_t = datetime.strptime(day_cfg['or_end_time'], '%H:%M').time()
        or_lock_dt = datetime.combine(today_date, or_end_t) + timedelta(seconds=CANDLE_FETCH_BUFFER_SECONDS)
        holiday_check_dt = datetime(today_date.year, today_date.month, today_date.day, 9, 20, CANDLE_FETCH_BUFFER_SECONDS)
        eod_sec = hhmm_to_sec(day_cfg['eod_exit_time'])

        # ---- Resume Path vs. Fresh Morning Path ----
        if saved_state is not None:
            saved_engines = saved_state.get('engines', {})
            for eng in engines:
                if eng.cadence in saved_engines:
                    eng.load_from_dict(saved_engines[eng.cadence])
                    if eng.pos is not None:
                        token_mgr.acquire([eng.pos['opt_token'], eng.pos['wing_token']])

            # Backfill today's completed 5m bars from 09:15 (never ingests forming bar)
            now_naive = datetime.now(IST).replace(tzinfo=None, microsecond=0)
            if now_naive >= holiday_check_dt:
                latest_done_open = get_latest_completed_5m_open(now_naive)
                bf_bars = fetch_verified_5m_candles(
                    kite, spec['instrument_token'],
                    datetime.combine(today_date, or_start_t), now_naive,
                    expected_open_dt=latest_done_open, retries=5,
                )
                _ingest_bars(bf_bars)

            cur_twap = (twap_sum / twap_count) if twap_count > 0 else 0.0
            logger.sys(
                'RESUME',
                f"Loaded intraday_state.json ({today_str}) | OR_Locked: {or_locked} | "
                f"Backfilled {len(today_bars)} bars (TWAP: {cur_twap:,.2f})",
                style='signal',
            )

            # Reconcile any restored LIVE open positions + resolve pending B2 gates immediately
            recon_changed = False
            for eng in engines:
                if eng.live_mode == 1 and eng.state == 'IN_TRADE':
                    if reconcile_live_engine_with_broker(kite, eng, logger):
                        recon_changed = True
                elif eng.state == 'IN_TRADE' and eng.pos is not None:
                    logger.event(
                        eng.tag, 'RESUMED',
                        f"State: IN_TRADE | {eng.pos['opt_sym']} (Ent: {eng.pos['entry_price']:.2f}, SL: {eng.pos['active_sl_price']:.2f})",
                        style='signal',
                    )
                else:
                    logger.event(eng.tag, 'RESUMED', f"State: {eng.state} | DayNet: {eng.realized_day_net_pnl:+,.2f}", style='signal')

                if eng.state == 'WAIT_B2_BAR_CLOSE' and eng.b2_eval_ts in bars_by_close:
                    ev_bar, ev_twap = bars_by_close[eng.b2_eval_ts]
                    eng._evaluate_b2_twap_gate(ev_bar, ev_twap, now_naive)
                    recon_changed = True

            if recon_changed:
                save_intraday_state(json, state_path, session_meta, engines)
        else:
            save_intraday_state(json, state_path, session_meta, engines)

        # ---- Step A: Exchange Holiday Guard at 09:20:05 IST ----
        now_naive = datetime.now(IST).replace(tzinfo=None, microsecond=0)
        if now_naive < holiday_check_dt:
            wait_s = (holiday_check_dt - now_naive).total_seconds()
            logger.sys('STANDBY', f"Waiting {wait_s:.0f}s until {holiday_check_dt.strftime('%H:%M:%S')} IST for holiday check...", style='plain')
            time.sleep(max(0.0, wait_s))

        if len(today_bars) == 0:
            exp_0915 = datetime(today_date.year, today_date.month, today_date.day, 9, 15, 0)
            now_naive = datetime.now(IST).replace(tzinfo=None, microsecond=0)
            latest_done_open = get_latest_completed_5m_open(now_naive)
            open_bars = fetch_verified_5m_candles(
                kite, spec['instrument_token'],
                exp_0915, now_naive,
                expected_open_dt=latest_done_open, retries=5,
            )
            today_open_bars = [b for b in open_bars if b['open_dt'].date() == today_date]
            if not today_open_bars:
                logger.sys('HOLIDAY', f"No 09:15 5m bar returned for {today_str} -> Exchange holiday. Exiting.", style='header')
                return
            _ingest_bars(today_open_bars)
            b0 = today_bars[0]
            logger.sys(
                'MKT_OPEN',
                f"Verified 09:15 bar (O: {b0['open']:,.2f} C: {b0['close']:,.2f}) | "
                f"Waiting until {or_lock_dt.strftime('%H:%M:%S')} for OR Lock...",
                style='plain',
            )

        # ---- Step B: Lock 1-Hour Opening Range at 10:15:05 IST ----
        if not or_locked:
            now_naive = datetime.now(IST).replace(tzinfo=None, microsecond=0)
            if now_naive < or_lock_dt:
                wait_s = (or_lock_dt - now_naive).total_seconds()
                time.sleep(max(0.0, wait_s))

            now_naive = datetime.now(IST).replace(tzinfo=None, microsecond=0)
            latest_done_open = get_latest_completed_5m_open(now_naive)
            prev_b0 = today_bars[0] if today_bars else None
            or_fetch = fetch_verified_5m_candles(
                kite, spec['instrument_token'],
                datetime.combine(today_date, or_start_t), now_naive,
                expected_open_dt=latest_done_open, retries=5,
            )
            today_or_fetch = [b for b in or_fetch if b['open_dt'].date() == today_date]
            if today_or_fetch:
                # Rebuild 09:15..10:10 bars from scratch so any Kite backfill since 09:20:05 is captured
                _ingest_bars(today_or_fetch, reset=True)

            or_bars = [
                b for b in today_bars
                if or_start_t <= b['open_dt'].time() and b['close_dt'].time() <= or_end_t
            ]
            if not or_bars:
                logger.sys('WARN', "Missing 09:15-10:15 spot bars -> Cannot lock OR. Exiting.", style='loss')
                return

            b0_cur = or_bars[0]
            if prev_b0 is not None and b0_cur['open_dt'] == prev_b0['open_dt']:
                if (
                    abs(b0_cur['open'] - prev_b0['open']) > 0.05
                    or abs(b0_cur['high'] - prev_b0['high']) > 0.05
                    or abs(b0_cur['low'] - prev_b0['low']) > 0.05
                ):
                    logger.sys(
                        'OR_SYNC',
                        f"Refreshed 09:15 bar at 10:15 | Old(O:{prev_b0['open']:,.2f} H:{prev_b0['high']:,.2f} L:{prev_b0['low']:,.2f}) -> "
                        f"New(O:{b0_cur['open']:,.2f} H:{b0_cur['high']:,.2f} L:{b0_cur['low']:,.2f})",
                        style='signal',
                    )

            orh = max(b['high'] for b in or_bars)
            orl = min(b['low'] for b in or_bars)
            or_locked = True
            session_meta['orh'] = orh
            session_meta['orl'] = orl
            session_meta['or_locked'] = True

            or_w = orh - orl
            or_wpct = (or_w / orl * 100.0) if orl > 0 else 0.0
            or_twap = bars_by_close[or_bars[-1]['close_dt']][1]
            logger.sys(
                'OR_LOCK',
                f"ORH: {orh:,.2f} | ORL: {orl:,.2f} | Width: {or_w:.2f} ({or_wpct:.2f}%) | "
                f"TWAP: {or_twap:,.2f} | Bars: {len(or_bars)}",
                style='header',
            )

            # Diagnostic reconciliation: compare 09:15 bar Open vs kite.ohlc()['open'] (warn only)
            spot_quote_sym = f"{spec['index_exchange']}:{symbol}"
            try:
                ohlc_resp = kite.ohlc([spot_quote_sym]) or {}
                ohlc_open = float(((ohlc_resp.get(spot_quote_sym) or {}).get('ohlc') or {}).get('open') or 0.0)
                if ohlc_open > 0.0:
                    if abs(b0_cur['open'] - ohlc_open) <= 0.05:
                        logger.sys(
                            'OR_CHK',
                            f"09:15 Open {b0_cur['open']:,.2f} matches kite.ohlc open {ohlc_open:,.2f}",
                            style='plain',
                        )
                    else:
                        outside = (ohlc_open > orh) or (ohlc_open < orl)
                        range_note = "OUTSIDE [ORL..ORH]" if outside else "inside [ORL..ORH]"
                        logger.sys(
                            'WARN',
                            f"09:15 Bar (O:{b0_cur['open']:,.2f} H:{b0_cur['high']:,.2f} L:{b0_cur['low']:,.2f}) "
                            f"!= kite.ohlc open {ohlc_open:,.2f} (diff {ohlc_open - b0_cur['open']:+.2f}, {range_note}) "
                            f"— warn only, ORH/ORL unchanged",
                            style='loss',
                        )
                else:
                    logger.sys('WARN', f"kite.ohlc({spot_quote_sym}) returned no open price for 09:15 reconciliation", style='loss')
            except Exception as exc:
                logger.sys('WARN', f"kite.ohlc({spot_quote_sym}) diagnostic fetch failed: {exc}", style='loss')

            logger.sep('-', style='header')
            save_intraday_state(json, state_path, session_meta, engines)

        # Freeze long-lived startup objects out of cyclic GC scans for jitter-free 1s loop
        trim_memory()
        if hasattr(gc, 'freeze'):
            gc.freeze()

        # ---- Step C: Wall-Clock Aligned Dual-Cadence Execution Loop ----
        last_5m_fetch_open = last_bar_open_dt or (datetime.combine(today_date, or_end_t) - timedelta(minutes=5))
        last_5m_retry_sec = -10
        last_sec_processed = -1
        last_min_processed = -1

        while True:
            # Exit cleanly as soon as every active engine finishes for the day
            if all(e.state == 'DONE_FOR_DAY' for e in engines):
                logger.sys('DONE', "All active engines reached DONE_FOR_DAY. Concluding worker.", style='header')
                break

            # Wall-clock aligned sleep to exact 1-second boundary (zero cumulative drift)
            time.sleep(max(0.05, 1.0 - (time.time() % 1.0)))

            now_ist = datetime.now(IST)
            now_naive = now_ist.replace(tzinfo=None, microsecond=0)
            now_sec = dt_to_sec(now_naive)

            if now_sec == last_sec_processed:
                continue
            last_sec_processed = now_sec

            state_dirty = False
            tick_client.refresh_if_stale(
                kite, {spec['instrument_token']: f"{spec['index_exchange']}:{symbol}"},
                max_age=20.0, cooldown=10.0,
                warn_cb=lambda m: logger.sys('WARN', m, style='loss'),
            )
            spot_ltp = get_live_ltp(spec['instrument_token'])

            # 1. Every 5 Minutes at :05s: Delta Fetch (Last 15 Min) + Bounded Retry on API Delay
            if (now_naive.minute % 5 == 0) and (CANDLE_FETCH_BUFFER_SECONDS <= now_naive.second <= 45):
                expected_open = now_naive.replace(second=0) - timedelta(minutes=5)
                if expected_open > last_5m_fetch_open and now_sec <= (eod_sec + 30) and (now_sec - last_5m_retry_sec >= 3):
                    last_5m_retry_sec = now_sec
                    delta_from = expected_open - timedelta(minutes=15)
                    delta_bars = fetch_verified_5m_candles(
                        kite, spec['instrument_token'],
                        delta_from, now_naive,
                        expected_open_dt=expected_open, retries=5,
                    )
                    new_entries = _ingest_bars(delta_bars)

                    # Only mark fetched if expected bar arrived (or give up after :42s until next 5m delta)
                    if (last_bar_open_dt is not None and last_bar_open_dt >= expected_open) or now_naive.second >= 42:
                        last_5m_fetch_open = expected_open

                    for bar, bar_twap in new_entries:
                        # Print & dispatch post-OR bars (close > 10:15)
                        if bar['close_dt'].time() > or_end_t:
                            logger.bar_5m(bar, bar_twap, orh, orl, fetch_dt=now_ist)
                            for eng in engines:
                                if eng.on_5m_candle_close(bar, bar_twap, bars_by_close, orh, orl, now_naive):
                                    state_dirty = True

                    if state_dirty:
                        save_intraday_state(json, state_path, session_meta, engines)
                        state_dirty = False
                    trim_memory()

            # 2. Cadence-Specific Monitoring Ticks (LIVE-first order preserved in `engines`)
            is_minute_boundary = (now_naive.second == 0) and (now_naive.minute != last_min_processed)
            if is_minute_boundary:
                last_min_processed = now_naive.minute

            for eng in engines:
                if eng.state == 'DONE_FOR_DAY':
                    continue
                if eng.cadence == '1s' or is_minute_boundary or now_sec >= eod_sec:
                    if eng.on_monitor_tick(now_naive, now_sec, spot_ltp, bars_by_close):
                        state_dirty = True

            if state_dirty:
                save_intraday_state(json, state_path, session_meta, engines)

            # 3. Throttled 1-Minute Heartbeat Logs at :00s
            if is_minute_boundary:
                for eng in engines:
                    eng.log_minute_heartbeat(spot_ltp, orh, orl, now_ist)

            # 4. Hard EOD Guard (if all positions closed at >= 15:25:00)
            if now_sec >= eod_sec:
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
            f"Mid-day restart auto-resume window: {TOKEN_SWAP_TIME}-{CONFIG['eod_exit_time']} IST",
            flush=True,
        )

        try:
            while True:
                now_ist = datetime.now(IST)
                today = now_ist.date()
                now_sec = dt_to_sec(now_ist)
                today_eod_sec = hhmm_to_sec(resolve_day_config(CONFIG, today)['eod_exit_time'])

                # Launch on weekday if within [09:00, EOD) and not yet run today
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
