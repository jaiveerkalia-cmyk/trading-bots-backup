import os
import sys
import subprocess
import threading
import time
import math
import csv
import gc
from datetime import datetime, timedelta, time as dt_time
from zoneinfo import ZoneInfo

# ==============================================================================
# OS-LEVEL MEMORY MANAGEMENT (< 30 MB RAM CEILING)
# ==============================================================================
try:
    import ctypes
    libc = ctypes.CDLL("libc.so.6")
    # M_ARENA_MAX = -8 in glibc; restricts thread memory pools
    libc.mallopt(-8, 2)
    def trim_memory():
        gc.collect()
        libc.malloc_trim(0)
except Exception:
    def trim_memory():
        gc.collect()

try:
    threading.stack_size(128 * 1024)
except Exception:
    pass

# ==============================================================================
# 1. GLOBAL PATHS & CONFIGURATION
# ==============================================================================

# UPDATE THIS PATH TO YOUR EXACT FOLDER
if sys.platform.startswith('linux'):
    GD_PATH = '/app/data/'
else:
    GD_PATH = 'G:/My Drive/eclipse/eclipse-workspace/Back_testing_engine/Custom_Backtesting/Zerodha_Scripts/Option strategies/'

print(f"Using GD_PATH: {GD_PATH}", flush=True)

AUTH_FILE_PATH = '/app/config/' + 'auth.txt'
INSTRUMENT_FILE_PATH = GD_PATH + 'instrument_tokens.csv'
TRADEBOOK_CSV_PATH = GD_PATH + 'nifty_buy_sell_results/Intraday_options_tradebook.csv'
DAILY_PNL_CSV_PATH = GD_PATH + 'nifty_buy_sell_results/Final_daily_pnl.csv'

# Strategy Constants
SYMBOL_NAME = 'NIFTY 50'      # Name of the index in NSE
INDEX_FILTER = 'NIFTY'        # Name in Instrument file
STRIKE_STEP = 50              # Nifty strike difference
TOKEN_SWAP_TIME = "09:00"     # Time to restart process daily
STANDARD_LOT_SIZE = 65        # Fallback Nifty Lot Size (overridden dynamically from instrument_tokens.csv / API)
ATR_PERIOD = 10
INDEX_ENTRY_ATR_PERIOD = 14
VIX_SYMBOL = 'NSE:INDIA VIX'
MONITORING_INTERVAL_SECONDS = 60  # Cadence for position monitoring (1=every sec, 10=every 10s, 60=every min)

# TARGETS (Per Lot)
TARGET_PROFIT_PER_LOT = 45000 
MAX_LOSS_PER_LOT = 3000
# While skip_till_hour is active, close for the day if net PnL reaches this multiple of GLOBAL_MAX_LOSS. Set 0 to disable.
SKIP_CHECKING_TILL_HOUR_LOSS_BYPASS = 2
# Once one leg is closed, close the other leg when total profit crosses this value.
POST_LEG_CLOSE_PROFIT_TARGET = 100
# PREMIUM THRESHOLDS (For Total_premium_skip)
LOWER_THRESHOLD = 250  # Example value, adjust as needed
UPPER_THRESHOLD = 270  # Example value, adjust as needed

# ------------------------------------------------------------------------------
# INDEX CONSTANTS (Exchange & Instrument Details)
# ------------------------------------------------------------------------------
INDEX_DETAILS = {
    'NIFTY': {
        'index_name': 'NIFTY 50', 
        'spot_exchange': 'NSE', 
        'opt_exchange': 'NFO', 
        'strike_step': 50, 
        'std_lot_size': 65, 
        'index_filter': 'NIFTY',
        'spot_token': 256265
    },
    'SENSEX': {
        'index_name': 'SENSEX', 
        'spot_exchange': 'BSE', 
        'opt_exchange': 'BFO', 
        'strike_step': 100, 
        'std_lot_size': 25,  # Fallback (Jan 2027 BSE standard); overridden dynamically
        'index_filter': 'SENSEX',
        'spot_token': 265
    }
}

# ------------------------------------------------------------------------------
# DAY CONFIGURATION (0=Monday, ... 6=Sunday)
# NOTE:
# - When `vix_stop_mode_on` is enabled, it overrides the normal per-day
#   `max_loss_per_lot`.
# - When `atr_mode_on` is enabled, it computes `max_loss_per_lot` from 60m ATR.
# - When `atr_entry_gap` != 0 (and `index_based_entry` is False), it computes
#   the percentage entry gap from 60m ATR (`latest_atr / atr_entry_gap`),
#   independent of stop mode (`atr_mode_on` / `vix_stop_mode_on`).
# - Set `hedgeless_mode` to True to sell entry strikes without buying hedges.
# ------------------------------------------------------------------------------
DAY_CONFIGURATION = {
    # Monday (NIFTY)
    0: {'target_index': 'NIFTY', 'start': '09:16', 'exit': '15:25', 'entry_gap': 5, 'strike_gap': 2, 'lots': 4, 'live_mode': 0, 'percent_mode': 1, 'find_atm': True,
        'total_premium_skip': False, 'buy_strikes_flag': False, 'total_profit_change': False, 'atr_mode_on': False, 'atr_ema_window': 20,
        'atr_stop_per_lot': 30, 'atr_entry_gap': 0, 'skip_till_hour': 8, 'target_profit_per_lot': TARGET_PROFIT_PER_LOT,
        'max_loss_per_lot': 2500, 'stop_percent': 50, 'vix_stop_mode_on': False, 'hedgeless_mode': False,
        'index_based_entry': False, 'atr_entry_multiplier': 2},
    
    # Tuesday (NIFTY)
    1: {'target_index': 'NIFTY', 'start': '09:20', 'exit': '15:19', 'entry_gap': 5, 'strike_gap': 2, 'lots': 3, 'live_mode': 0, 'percent_mode': 1, 'find_atm': True,
        'total_premium_skip': False, 'buy_strikes_flag': True, 'total_profit_change': True, 'atr_mode_on': False, 'atr_ema_window': 20,
        'atr_stop_per_lot': 30, 'atr_entry_gap': 0, 'skip_till_hour': 8, 'target_profit_per_lot': TARGET_PROFIT_PER_LOT,
        'max_loss_per_lot': MAX_LOSS_PER_LOT, 'stop_percent': 30, 'vix_stop_mode_on': True, 'hedgeless_mode': True,
        'index_based_entry': True, 'atr_entry_multiplier': 1},

    # Wednesday (NIFTY)
    2: {'target_index': 'NIFTY', 'start': '10:45', 'exit': '14:45', 'entry_gap': 8, 'strike_gap': 0, 'lots': 8, 'live_mode': 0, 'percent_mode': 0, 'find_atm': True,
        'total_premium_skip': False, 'buy_strikes_flag': False, 'total_profit_change': False, 'atr_mode_on': False, 'atr_ema_window': 20,
        'atr_stop_per_lot': 30, 'atr_entry_gap': 0, 'skip_till_hour': 8, 'target_profit_per_lot': TARGET_PROFIT_PER_LOT,
        'max_loss_per_lot': MAX_LOSS_PER_LOT, 'stop_percent': 50, 'vix_stop_mode_on': False, 'hedgeless_mode': False,
        'index_based_entry': True, 'atr_entry_multiplier': 2},

    # Thursday (SENSEX)
    3: {'target_index': 'SENSEX', 'start': '09:16', 'exit': '15:19', 'entry_gap': 10, 'strike_gap': 2, 'lots': 3, 'live_mode': 0, 'percent_mode': 1, 'find_atm': True,
        'total_premium_skip': False, 'buy_strikes_flag': False, 'total_profit_change': False, 'atr_mode_on': False, 'atr_ema_window': 20,
        'atr_stop_per_lot': 0, 'atr_entry_gap': 0, 'skip_till_hour': 10, 'skip_checking_till_hour_loss_bypass': 1.5, 'target_profit_per_lot': TARGET_PROFIT_PER_LOT,
        'max_loss_per_lot': MAX_LOSS_PER_LOT, 'stop_percent': 30, 'vix_stop_mode_on': True, 'hedgeless_mode': True,
        'index_based_entry': True, 'atr_entry_multiplier': 1},

    # Friday (NIFTY)
   4: {'target_index': 'NIFTY', 'start': '09:16', 'exit': '15:25', 'entry_gap': 5, 'strike_gap': 0, 'lots': 4, 'live_mode': 0, 'percent_mode': 1, 'find_atm': True,
            'total_premium_skip': False, 'buy_strikes_flag': False, 'total_profit_change': False, 'atr_mode_on': False, 'atr_ema_window': 20,
            'atr_stop_per_lot': 30, 'atr_entry_gap': 0, 'skip_till_hour': 8, 'target_profit_per_lot': TARGET_PROFIT_PER_LOT,
            'max_loss_per_lot': 2500, 'stop_percent': 50, 'vix_stop_mode_on': False, 'hedgeless_mode': False,
            'index_based_entry': False, 'atr_entry_multiplier': 2},

    # Saturday/Sunday (Defaults)
    5: {'target_index': 'NIFTY', 'start': '09:20', 'exit': '15:19', 'entry_gap': 10, 'strike_gap': 0, 'lots': 7, 'live_mode': 0, 'percent_mode': 1, 'find_atm': True,
        'total_premium_skip': False, 'buy_strikes_flag': False, 'total_profit_change': False, 'atr_mode_on': False, 'atr_ema_window': 20,
        'atr_stop_per_lot': 30, 'atr_entry_gap': 0, 'skip_till_hour': 8, 'target_profit_per_lot': TARGET_PROFIT_PER_LOT,
        'max_loss_per_lot': MAX_LOSS_PER_LOT, 'stop_percent': 50, 'vix_stop_mode_on': False,
        'index_based_entry': False, 'atr_entry_multiplier': 1},
    6: {'target_index': 'NIFTY', 'start': '09:20', 'exit': '15:19', 'entry_gap': 10, 'strike_gap': 0, 'lots': 7, 'live_mode': 0, 'percent_mode': 1, 'find_atm': True,
        'total_premium_skip': False, 'buy_strikes_flag': False, 'total_profit_change': False, 'atr_mode_on': False, 'atr_ema_window': 20,
        'atr_stop_per_lot': 30, 'atr_entry_gap': 0, 'skip_till_hour': 8, 'target_profit_per_lot': TARGET_PROFIT_PER_LOT,
        'max_loss_per_lot': MAX_LOSS_PER_LOT, 'stop_percent': 50, 'vix_stop_mode_on': False,
        'index_based_entry': False, 'atr_entry_multiplier': 1}
}

DEFAULT_CONFIGURATION = DAY_CONFIGURATION[0]

# ==============================================================================
# 2. SHARED DATA & HELPER FUNCTIONS
# ==============================================================================

live_market_data = {}
tick_lock = threading.Lock()
IST = ZoneInfo('Asia/Kolkata')


def append_csv_row(csv_path, row):
    with open(csv_path, 'a', newline='', encoding='utf-8') as f:
        csv.writer(f).writerow(row)


def get_current_day_config():
    """Returns the configuration dictionary for the current day of the week."""
    day_index = datetime.now().weekday()
    return DAY_CONFIGURATION.get(day_index, DEFAULT_CONFIGURATION)

def get_day_config_for_day_index(day_index):
    """Returns the configuration dictionary for a specific day index."""
    return DAY_CONFIGURATION.get(day_index, DEFAULT_CONFIGURATION)

def get_next_trading_day_info(now_dt=None):
    """Returns the upcoming trading date and its day configuration, skipping weekends.
    - Before TOKEN_SWAP_TIME (09:00 IST) on a weekday: returns today's upcoming session.
    - At/after 09:00 IST (including after 15:30 close): returns the next weekday session.
    """
    if now_dt is None:
        now_dt = datetime.now(IST)
    swap_h, swap_m = map(int, TOKEN_SWAP_TIME.split(':'))
    before_swap = (now_dt.hour, now_dt.minute) < (swap_h, swap_m)

    if before_swap and now_dt.weekday() not in [5, 6]:
        next_dt = now_dt
    else:
        next_dt = now_dt + timedelta(days=1)
        while next_dt.weekday() in [5, 6]:
            next_dt += timedelta(days=1)
    return next_dt, get_day_config_for_day_index(next_dt.weekday())

def print_next_day_config_summary(header_title="NEXT TRADING DAY CONFIG"):
    """Prints Live Mode status, constant config values, and only True flags for the next trading day."""
    next_dt, cfg = get_next_trading_day_info()
    idx_cfg = INDEX_DETAILS[cfg['target_index']]
    merged = {**cfg, **idx_cfg}

    day_name = next_dt.strftime('%A')
    date_str = next_dt.strftime('%Y-%m-%d')
    lots = merged['lots']
    lot_size = merged['std_lot_size']
    qty = lots * lot_size
    live_mode = merged.get('live_mode', 0)
    percent_mode = merged.get('percent_mode', 1)
    atr_mode = merged.get('atr_mode_on', False)
    vix_stop = merged.get('vix_stop_mode_on', False)
    hedgeless = merged.get('hedgeless_mode', False)
    idx_entry = merged.get('index_based_entry', False)
    find_atm = merged.get('find_atm', True)
    buy_flag = merged.get('buy_strikes_flag', False)
    tot_skip = merged.get('total_premium_skip', False)
    pft_chg = merged.get('total_profit_change', False)
    skip_hour = merged.get('skip_till_hour', 8)
    skip_bypass = merged.get('skip_checking_till_hour_loss_bypass', SKIP_CHECKING_TILL_HOUR_LOSS_BYPASS)
    tgt_lot = merged.get('target_profit_per_lot', TARGET_PROFIT_PER_LOT)
    loss_lot = merged.get('max_loss_per_lot', MAX_LOSS_PER_LOT)
    stop_pct = merged.get('stop_percent', 50)
    atr_mult = merged.get('atr_entry_multiplier', 1)
    atr_entry_gap_val = merged.get('atr_entry_gap', 0)

    mode_label = 'LIVE TRADING (REAL MONEY)' if live_mode else 'PAPER TRADING (SIMULATION)'

    true_flags = []
    flag_specs = [
        ("find_atm", find_atm, ""),
        ("buy_strikes_flag", buy_flag, ""),
        ("total_profit_change", pft_chg, f"post_leg_target: {POST_LEG_CLOSE_PROFIT_TARGET}"),
        ("atr_mode_on", atr_mode, f"atr_ema_window: {merged.get('atr_ema_window', 20)} | atr_stop_per_lot: {merged.get('atr_stop_per_lot', 30)}"),
        ("atr_entry_gap", (not idx_entry) and (atr_entry_gap_val != 0), f"divisor: {atr_entry_gap_val} | atr_ema_window: {merged.get('atr_ema_window', 20)}"),
        ("vix_stop_mode_on", vix_stop, ""),
        ("hedgeless_mode", hedgeless, ""),
        ("index_based_entry", idx_entry, f"atr_entry_multiplier: {atr_mult} | atr_period: {INDEX_ENTRY_ATR_PERIOD}"),
        ("total_premium_skip", tot_skip, f"skip_band: {LOWER_THRESHOLD}-{UPPER_THRESHOLD}"),
    ]

    for key, state, detail in flag_specs:
        if state:
            suffix = f" ({detail})" if detail else ""
            true_flags.append(f"{key:<20} : True{suffix}")

    print(f"\n{'='*60}", flush=True)
    print(f"[{get_now_str()}] {header_title} ({date_str} | {day_name})", flush=True)
    print(f"{'='*60}", flush=True)
    print(f"Live Mode     : {live_mode} -> {mode_label}", flush=True)
    print(f"Index & Size  : {merged['target_index']} ({merged['opt_exchange']}) | Lots: {lots} (Qty: {qty} | Fallback Lot Size: {lot_size})", flush=True)
    print(f"Timing        : Start: {merged['start']} | Exit: {merged['exit']} | Token Swap: {TOKEN_SWAP_TIME} | Cadence: {MONITORING_INTERVAL_SECONDS}s", flush=True)
    print(f"Strikes & Gap : strike_gap: {merged['strike_gap']} | entry_gap: {merged['entry_gap']} | percent_mode: {percent_mode} | stop_percent: {stop_pct}%", flush=True)
    print(f"Risk & Limits : skip_till_hour: {skip_hour} | skip_loss_bypass: {skip_bypass}x", flush=True)
    print(f"                target_profit_per_lot: {tgt_lot} (Global: {tgt_lot * lots})", flush=True)
    print(f"                max_loss_per_lot: {loss_lot} (Global: {loss_lot * lots})", flush=True)
    print("True Flags    :", flush=True)
    if true_flags:
        for item in true_flags:
            print(f"  [ON] {item}", flush=True)
    else:
        print("  (None)", flush=True)
    print(f"{'='*60}\n", flush=True)

def get_now_str():
    """Returns clean timestamp string 'YYYY-MM-DD HH:MM:SS'"""
    return datetime.now(IST).strftime('%Y-%m-%d %H:%M:%S')

def wait_until_epoch(target_ts):
    """Sleeps coarsely until 2ms before target_ts, then spin-waits so wake-up is NEVER before target_ts and within ~1ms after."""
    while True:
        rem = target_ts - time.time()
        if rem <= 0.002:
            break
        if rem > 0.025:
            time.sleep(min(0.5, rem - 0.020))
        else:
            time.sleep(rem - 0.002)
    while time.time() < target_ts:
        pass

def wait_for_next_boundary(interval_secs, exit_time_str, last_fired_ts):
    """Waits until the exact clock-aligned boundary (e.g., HH:MM:00.000 IST for 60s cadence) or exit time."""
    now_ts = time.time()
    now_dt = datetime.fromtimestamp(now_ts, IST)
    exit_h, exit_m = map(int, exit_time_str.split(':'))
    exit_dt = now_dt.replace(hour=exit_h, minute=exit_m, second=0, microsecond=0)
    exit_ts = exit_dt.timestamp()

    if now_ts >= exit_ts:
        return True, now_dt, now_dt, False, False, now_ts

    midnight = now_dt.replace(hour=0, minute=0, second=0, microsecond=0)
    secs_today = now_dt.hour * 3600 + now_dt.minute * 60 + now_dt.second
    step_mon = max(1, int(interval_secs))

    while True:
        next_mon_secs = ((secs_today // step_mon) + 1) * step_mon
        next_min_secs = ((secs_today // 60) + 1) * 60
        target_secs = min(next_mon_secs, next_min_secs)
        target_dt = midnight + timedelta(seconds=target_secs)
        target_ts = target_dt.timestamp()
        if target_ts > last_fired_ts:
            break
        secs_today += 1

    if exit_ts <= target_ts:
        wait_until_epoch(exit_ts)
        return True, exit_dt, datetime.now(IST), False, False, exit_ts

    wait_until_epoch(target_ts)
    capture_dt = datetime.now(IST)
    if time.time() >= exit_ts:
        return True, exit_dt, capture_dt, False, False, exit_ts

    return False, target_dt, capture_dt, (target_secs == next_mon_secs), (target_secs == next_min_secs), target_ts

def commission(quantity, buy_price, sell_price):
    """
    Calculates total charges for NSE Equity Options based on 
    the April 1, 2026 STT hike and current NSE transaction fees.
    """
    buy_turnover = quantity * buy_price
    sell_turnover = quantity * sell_price
    total_turnover = buy_turnover + sell_turnover

    # 1. Brokerage: Standard Rs. 20 per executed order
    # Note: Zerodha may charge 40/order if your cash collateral is < 50%
    zerodha_brokerage = 20 + 20 

    # 2. STT: 0.15% on SELL side premium (Budget 2026 update)
    stt = 0.0015 * sell_turnover

    # 3. NSE Transaction Charges: 0.03503% on premium turnover
    exchange_txn_charge = 0.0003503 * total_turnover

    # 4. SEBI Charges: 10 per crore (0.000001)
    sebi_charges = 0.000001 * total_turnover

    # 5. GST: 18% on (Brokerage + Exchange Charges + SEBI Charges)
    gst = 0.18 * (zerodha_brokerage + exchange_txn_charge + sebi_charges)

    # 6. Stamp Duty: 0.003% on BUY side premium only
    stamp_duty = 0.00003 * buy_turnover
    
    # 7. NSE IPFT: 0.05 per crore (0.0000005) on premium turnover
    ipft = 0.00000005 * total_turnover

    total_charges = (zerodha_brokerage + stt + exchange_txn_charge + 
                     sebi_charges + gst + stamp_duty + ipft)

    return round(total_charges, 2)

last_executed_prices = {}

def get_quote_price(kite, symbol, side, exchange='NFO'):
    """Fetches execution price:
    - In Live mode: returns exact exchange fill price from completed order (0.0ms cache hit).
    - In Paper mode: fetches real-world Bid/Ask from market depth with fast fallback.
    """
    quote_key = f"{exchange}:{symbol}"
    if quote_key in last_executed_prices:
        return last_executed_prices.pop(quote_key)

    delays = [0.1, 0.2, 0.4]
    for attempt in range(len(delays)):
        try:
            quote = kite.quote(quote_key)
            if quote_key in quote:
                depth = quote[quote_key].get('depth', {})
                asks = depth.get('sell', [])
                bids = depth.get('buy', [])
                if side == 'BUY' and asks and float(asks[0].get('price', 0)) > 0:
                    return float(asks[0]['price']) # Real Ask price
                elif side == 'SELL' and bids and float(bids[0].get('price', 0)) > 0:
                    return float(bids[0]['price']) # Real Bid price
                else:
                    last_p = float(quote[quote_key].get('last_price', 0.0))
                    if last_p > 0:
                        return round(last_p + 0.05, 2) if side == 'BUY' else round(max(0.05, last_p - 0.05), 2)
        except Exception as e:
            delay = delays[attempt]
            if attempt < len(delays) - 1:
                time.sleep(delay)
            else:
                print(f"[{get_now_str()}] [QUOTE ERROR] Failed to fetch quote for {quote_key}: {e}", flush=True)
    return 0.0

def place_order_with_retry(kite, symbol, qty, side, live_mode, exchange='NFO', current_ltp=None, is_exit=False):
    """Iron-clad 3-tier order execution with sub-second confirmation, live book-anchored rejection recovery,
    partial-fill tracking, and compliant MARKET + market_protection fallback on exits.
    """
    quote_key = f"{exchange}:{symbol}"
    if live_mode == 0:
        print(f"[PAPER TRADE] Placed {side} order for {symbol} on {exchange} | Qty: {qty}", flush=True)
        return True

    transaction_type = kite.TRANSACTION_TYPE_BUY if side == 'BUY' else kite.TRANSACTION_TYPE_SELL

    def round_tick(price):
        return round(round(max(float(price), 0.05) / 0.05) * 0.05, 2)

    def fetch_live_book_ref():
        """Fetches real-time top Ask (BUY) or Bid (SELL) with LTP fallback."""
        delays = [0.1, 0.2, 0.4]
        for attempt, delay in enumerate(delays):
            try:
                q = kite.quote(quote_key)
                if quote_key in q:
                    depth = q[quote_key].get('depth', {})
                    asks = depth.get('sell', [])
                    bids = depth.get('buy', [])
                    if side == 'BUY' and asks and float(asks[0].get('price', 0)) > 0:
                        return float(asks[0]['price']), True
                    if side == 'SELL' and bids and float(bids[0].get('price', 0)) > 0:
                        return float(bids[0]['price']), True
                    last_p = float(q[quote_key].get('last_price', 0.0))
                    if last_p > 0:
                        return last_p, False
            except Exception as e:
                if attempt == len(delays) - 1:
                    print(f"[{get_now_str()}] Book quote error for {quote_key}: {e}", flush=True)
            time.sleep(delay)
        try:
            resp = kite.ltp(quote_key)
            ltp_val = float(resp.get(quote_key, {}).get('last_price', 0.0))
            if ltp_val > 0:
                return ltp_val, False
        except Exception:
            pass
        return None, False

    def get_limit_price(ref_price, book_anchored=False):
        """Computes exchange-safe marketable limit price rounded to 0.05 tick."""
        if book_anchored:
            if side == 'BUY':
                price = min(max(ref_price * 1.03, ref_price + 0.50), ref_price * 1.15 + 0.25)
            else:
                price = max(min(ref_price * 0.97, ref_price - 0.50), ref_price * 0.85 - 0.25)
        else:
            if side == 'BUY':
                price = min(max(ref_price * 1.10, ref_price + 1.0), ref_price * 1.25 + 0.50)
            else:
                price = max(min(ref_price * 0.90, ref_price - 1.0), ref_price * 0.75 - 0.50)
        return round_tick(price)

    def get_market_protection_pct(ref_price):
        """Indian quant standard tiered MPP buffer for emergency options exits."""
        if ref_price is None or ref_price < 25:
            return 20.0
        if ref_price <= 500:
            return 10.0
        return 5.0

    def supports_market_protection():
        try:
            import inspect
            return 'market_protection' in inspect.signature(kite.place_order).parameters
        except Exception:
            return False

    if current_ltp is None or current_ltp <= 0:
        current_ltp, is_book = fetch_live_book_ref()
    else:
        is_book = False

    if current_ltp is None or current_ltp <= 0:
        print(f"[{get_now_str()}] order_placement_failed: Could not fetch initial price for {quote_key}", flush=True)
        return False

    remaining_qty = int(qty)
    total_filled_qty = 0
    total_filled_val = 0.0

    def record_fill(filled_qty, avg_price):
        nonlocal total_filled_qty, total_filled_val, remaining_qty
        if filled_qty > 0:
            total_filled_qty += filled_qty
            total_filled_val += filled_qty * avg_price
            remaining_qty = max(0, int(qty) - total_filled_qty)

    def finalize_complete(latest_state, fallback_qty):
        f_qty = int(latest_state.get('filled_quantity') or fallback_qty)
        avg_p = float(latest_state.get('average_price', 0.0))
        record_fill(f_qty, avg_p)
        final_avg = round(total_filled_val / total_filled_qty, 4) if total_filled_qty > 0 else avg_p
        last_executed_prices[quote_key] = final_avg
        print(f"[{get_now_str()}] [LIVE ORDER] Complete: {side} {symbol} @ {final_avg} (Filled: {total_filled_qty}/{qty})", flush=True)
        return True

    def submit_order(order_type, limit_px=None, mpp_pct=None, order_qty=1):
        delays_place = [0.1, 0.2, 0.4, 0.8, 1.0]
        for attempt, delay in enumerate(delays_place):
            try:
                kwargs = dict(
                    tradingsymbol=symbol,
                    exchange=exchange,
                    transaction_type=transaction_type,
                    quantity=order_qty,
                    order_type=order_type,
                    variety=kite.VARIETY_REGULAR,
                    product=kite.PRODUCT_MIS
                )
                if order_type == kite.ORDER_TYPE_LIMIT:
                    kwargs['price'] = limit_px
                    desc = f"LIMIT @ {limit_px}"
                else:
                    kwargs['market_protection'] = mpp_pct
                    desc = f"MARKET (MPP {mpp_pct}%)"
                oid = kite.place_order(**kwargs)
                print(f"[{get_now_str()}] [LIVE ORDER] Submitted {side} {symbol} Qty:{order_qty} ({desc})", flush=True)
                return oid
            except Exception as e:
                print(f"[{get_now_str()}] Order submit error attempt {attempt + 1}/{len(delays_place)}: {e}", flush=True)
                if attempt < len(delays_place) - 1:
                    time.sleep(delay)
        return None

    def poll_and_chase(order_id, expected_qty, initial_limit_px=None):
        """Polls order_history starting at 150ms, chases pending qty via live quote, and verifies final modify."""
        poll_delays = [0.15, 0.15, 0.25, 0.50, 0.50, 1.0, 1.0, 1.0]
        latest_state = {}
        last_sent_price = initial_limit_px
        for mod_count, poll_sleep in enumerate(poll_delays):
            time.sleep(poll_sleep)
            try:
                order_history = kite.order_history(order_id)
                if not order_history:
                    continue
                latest_state = order_history[-1]
                status = latest_state.get('status')
                pending_qty = int(latest_state.get('pending_quantity', 0) or 0)

                if status == 'COMPLETE':
                    return 'COMPLETE', latest_state

                if status in ['REJECTED', 'CANCELLED']:
                    reason = latest_state.get('status_message', 'Unknown')
                    print(f"[{get_now_str()}] Order {status}. Reason: {reason}", flush=True)
                    return status, latest_state

                if pending_qty > 0 and mod_count >= 2:
                    fresh_ref, _ = fetch_live_book_ref()
                    if fresh_ref and fresh_ref > 0:
                        new_limit_price = get_limit_price(fresh_ref, book_anchored=True)
                        if new_limit_price != last_sent_price:
                            print(f"[{get_now_str()}] Partial/No Fill. Pending Qty: {pending_qty}. Modifying order {order_id} -> {new_limit_price}...", flush=True)
                            kite.modify_order(variety=kite.VARIETY_REGULAR,
                                              order_id=order_id,
                                              order_type=kite.ORDER_TYPE_LIMIT,
                                              price=new_limit_price)
                            last_sent_price = new_limit_price
            except Exception as e:
                msg = str(e)
                if "order_id" in msg and mod_count < 2:
                    continue
                print(f"[{get_now_str()}] Order status/modification error: {e}", flush=True)

        # Final post-modify status check so the last modification is never left unchecked
        time.sleep(0.35)
        try:
            order_history = kite.order_history(order_id)
            if order_history:
                latest_state = order_history[-1]
                status = latest_state.get('status')
                if status in ['COMPLETE', 'REJECTED', 'CANCELLED']:
                    return status, latest_state
        except Exception as e:
            print(f"[{get_now_str()}] Final status check error: {e}", flush=True)
        return 'PENDING', latest_state

    def cancel_and_reconcile(order_id):
        """Safely cancels an unfilled/partial order and reconciles any fills that happened mid-cancel."""
        try:
            kite.cancel_order(variety=kite.VARIETY_REGULAR, order_id=order_id)
        except Exception as e:
            print(f"[{get_now_str()}] Cancel attempt note for {order_id}: {e}", flush=True)
        time.sleep(0.25)
        try:
            oh = kite.order_history(order_id)
            if oh:
                st = oh[-1]
                status = st.get('status')
                if status == 'COMPLETE':
                    return 'COMPLETE', st
                f_qty = int(st.get('filled_quantity', 0) or 0)
                avg_p = float(st.get('average_price', 0.0) or 0.0)
                if f_qty > 0:
                    record_fill(f_qty, avg_p)
                return status, st
        except Exception as e:
            print(f"[{get_now_str()}] Cancel reconcile error for {order_id}: {e}", flush=True)
        return 'UNKNOWN', {}

    # 3-Tier Execution Ladder
    max_rounds = 4 if is_exit else 3
    has_mpp = supports_market_protection()
    ref_price = current_ltp
    book_anchored = is_book

    for round_idx in range(max_rounds):
        if remaining_qty <= 0:
            break

        # Tier 3: Emergency Exit Fallback -> Compliant MARKET + Market Price Protection
        use_mpp_market = is_exit and has_mpp and (round_idx >= 2)
        sent_limit_px = None
        if use_mpp_market:
            fresh_ref, _ = fetch_live_book_ref()
            if fresh_ref and fresh_ref > 0:
                ref_price = fresh_ref
            mpp_pct = get_market_protection_pct(ref_price)
            order_id = submit_order(kite.ORDER_TYPE_MARKET, mpp_pct=mpp_pct, order_qty=remaining_qty)
        else:
            sent_limit_px = get_limit_price(ref_price, book_anchored=book_anchored)
            order_id = submit_order(kite.ORDER_TYPE_LIMIT, limit_px=sent_limit_px, order_qty=remaining_qty)

        if not order_id:
            fresh_ref, got_book = fetch_live_book_ref()
            if fresh_ref and fresh_ref > 0:
                ref_price = fresh_ref
                book_anchored = True if got_book else book_anchored
            continue

        outcome, state = poll_and_chase(order_id, remaining_qty, initial_limit_px=sent_limit_px)
        if outcome == 'COMPLETE':
            return finalize_complete(state, remaining_qty)

        if outcome == 'REJECTED':
            reason_msg = str(state.get('status_message', '')).lower()
            if not is_exit and ('insufficient' in reason_msg or 'margin' in reason_msg or 'rms' in reason_msg):
                print(f"[{get_now_str()}] Non-retryable entry rejection ({state.get('status_message')}). Aborting entry.", flush=True)
                return False
            print(f"[{get_now_str()}] Recovering from rejection (round {round_idx + 1}/{max_rounds}) via live quote...", flush=True)
            fresh_ref, _ = fetch_live_book_ref()
            if fresh_ref and fresh_ref > 0:
                ref_price = fresh_ref
                book_anchored = True
            continue

        if outcome == 'PENDING':
            print(f"[{get_now_str()}] Order {order_id} still pending after chase. Cancelling to escalate (round {round_idx + 1}/{max_rounds})...", flush=True)
            cancel_status, cancel_state = cancel_and_reconcile(order_id)
            if cancel_status == 'COMPLETE':
                return finalize_complete(cancel_state, remaining_qty)
            if remaining_qty <= 0:
                final_avg = round(total_filled_val / total_filled_qty, 4) if total_filled_qty > 0 else 0.0
                last_executed_prices[quote_key] = final_avg
                print(f"[{get_now_str()}] [LIVE ORDER] Complete: {side} {symbol} @ {final_avg} (Filled: {total_filled_qty}/{qty})", flush=True)
                return True
            fresh_ref, _ = fetch_live_book_ref()
            if fresh_ref and fresh_ref > 0:
                ref_price = fresh_ref
                book_anchored = True
            continue

        # CANCELLED externally
        f_qty = int(state.get('filled_quantity', 0) or 0)
        avg_p = float(state.get('average_price', 0.0) or 0.0)
        if f_qty > 0:
            record_fill(f_qty, avg_p)
        if remaining_qty <= 0:
            last_executed_prices[quote_key] = round(total_filled_val / total_filled_qty, 4) if total_filled_qty > 0 else avg_p
            return True
        fresh_ref, _ = fetch_live_book_ref()
        if fresh_ref and fresh_ref > 0:
            ref_price = fresh_ref
            book_anchored = True

    print(f"[{get_now_str()}] CRITICAL: Order placement incomplete for {quote_key} after {max_rounds} rounds (Filled: {total_filled_qty}/{qty}).", flush=True)
    return False

def get_ltp_safe(kite, symbol_list):
    """Fetches LTP with retries, adaptive fast backoff, and latency/error diagnostics."""
    if not symbol_list:
        return {}

    delays = [0.2, 0.4, 0.8, 1.0, 1.0]
    total_start = time.time()
    last_error = None

    for attempt in range(len(delays)):
        t_req = time.time()
        try:
            res = kite.ltp(symbol_list)
            dur = time.time() - t_req
            if dur > 1.0:
                print(f"[{get_now_str()}] [API LATENCY] kite.ltp took {dur:.2f}s for {len(symbol_list)} symbols (Zerodha server/network load)", flush=True)
            return res
        except Exception as e:
            last_error = e
            dur = time.time() - t_req
            delay = delays[attempt]
            print(f"[{get_now_str()}] [API RETRY {attempt + 1}/{len(delays)}] kite.ltp failed after {dur:.2f}s for {len(symbol_list)} symbols: {e} | Retrying in {delay}s...", flush=True)
            time.sleep(delay)

    total_dur = time.time() - total_start
    print(f"[{get_now_str()}] [API CRITICAL ERROR] All {len(delays)} attempts failed after {total_dur:.2f}s for {symbol_list[:3]}...: {last_error}", flush=True)
    return {}

def get_initial_spot_price(kite, spot_symbol, start_time_str, spot_token=None):
    """Fetches the start spot price from WebSocket if available, else live quote, then falls back to candle open."""
    if spot_token:
        with tick_lock:
            ws_spot = live_market_data.get(spot_token, 0)
        if ws_spot > 0:
            print(f"[{get_now_str()}] Initial spot LTP fetched instantly from WebSocket: {ws_spot}", flush=True)
            return float(ws_spot)
    live_retry_started_at = time.time()
    live_retry_limit_seconds = 60
    live_retry_delays = [1, 1, 1, 1, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10]
    live_attempts = len(live_retry_delays) + 1

    for attempt in range(live_attempts):
        try:
            ltp_data = kite.ltp([spot_symbol])
            spot_ltp = float(ltp_data.get(spot_symbol, {}).get('last_price', 0) or 0)
            if spot_ltp > 0:
                print(f"[{get_now_str()}] Initial spot LTP fetched from live quote on attempt {attempt + 1}: {spot_ltp}", flush=True)
                return spot_ltp
            print(f"[{get_now_str()}] Initial spot LTP attempt {attempt + 1}/{live_attempts} returned invalid price: {spot_ltp}", flush=True)
        except Exception as e:
            print(f"[{get_now_str()}] Initial spot LTP attempt {attempt + 1}/{live_attempts} failed: {e}", flush=True)

        elapsed = time.time() - live_retry_started_at
        if elapsed >= live_retry_limit_seconds or attempt >= len(live_retry_delays):
            break

        sleep_seconds = min(live_retry_delays[attempt], max(0, live_retry_limit_seconds - elapsed))
        if sleep_seconds > 0:
            time.sleep(sleep_seconds)

    try:
        start_hour, start_minute = map(int, start_time_str.split(':'))
        today = datetime.now(IST).date()
        candle_start = datetime.combine(today, datetime.min.time(), tzinfo=IST).replace(hour=start_hour, minute=start_minute, second=0, microsecond=0)
        candle_end = candle_start + timedelta(minutes=1)
        candle_ready_at = candle_start + timedelta(minutes=1, seconds=10)

        while datetime.now(IST) < candle_ready_at:
            wait_seconds = min(1, max(0, (candle_ready_at - datetime.now(IST)).total_seconds()))
            if wait_seconds > 0:
                time.sleep(wait_seconds)

        for attempt in range(5):
            try:
                quote = kite.quote(spot_symbol)
                instrument_token = quote.get(spot_symbol, {}).get('instrument_token')
                if not instrument_token:
                    print(f"[{get_now_str()}] Historical spot fallback attempt {attempt + 1}/5 failed: instrument token missing for {spot_symbol}", flush=True)
                else:
                    candles = kite.historical_data(instrument_token, candle_start, candle_end, 'minute')
                    if candles:
                        spot_open = float(candles[0].get('open', 0) or 0)
                        if spot_open > 0:
                            print(f"[{get_now_str()}] Initial spot price fetched from historical {start_time_str} candle open on attempt {attempt + 1}: {spot_open}", flush=True)
                            return spot_open
                        print(f"[{get_now_str()}] Historical spot fallback attempt {attempt + 1}/5 returned invalid open price: {spot_open}", flush=True)
                    else:
                        print(f"[{get_now_str()}] Historical spot fallback attempt {attempt + 1}/5 returned no candles for {spot_symbol}", flush=True)
            except Exception as e:
                print(f"[{get_now_str()}] Historical spot fallback attempt {attempt + 1}/5 failed: {e}", flush=True)

            time.sleep(1)
    except Exception as e:
        print(f"[{get_now_str()}] Historical spot fallback setup failed for {spot_symbol}: {e}", flush=True)

    return 0

# ─────────────────────────────────────────────────────────────────────────────
# PURE PYTHON INDICATOR ENGINE (ZERO-PANDAS, ZERO-NUMPY, MATCHES TA-LIB & PANDAS VERBATIM)
# ─────────────────────────────────────────────────────────────────────────────

def calculate_atr_talib_equivalent(highs, lows, closes, period=14):
    """Calculates Wilder's ATR matching TA-Lib ATR verbatim without numpy/pandas."""
    n = len(highs)
    if n < period + 1:
        return [None] * n

    tr = [0.0] * n
    for i in range(1, n):
        hl = highs[i] - lows[i]
        hpc = abs(highs[i] - closes[i - 1])
        lpc = abs(lows[i] - closes[i - 1])
        tr[i] = max(hl, hpc, lpc)

    atr = [None] * n
    atr[period] = sum(tr[1:period + 1]) / period
    for i in range(period + 1, n):
        atr[i] = (atr[i - 1] * (period - 1) + tr[i]) / period
    return atr

def calculate_ewm_pandas_equivalent(data, span=20, min_periods=20):
    """Calculates EWM mean matching Pandas .ewm(span=span, adjust=False, min_periods=min_periods).mean() verbatim."""
    n = len(data)
    result = [None] * n
    alpha = 2.0 / (span + 1.0)

    valid_indices = [i for i, v in enumerate(data) if v is not None and not math.isnan(v)]
    if len(valid_indices) < min_periods:
        return result

    start_idx = valid_indices[0]
    ewm_val = float(data[start_idx])
    count = 1

    if count >= min_periods:
        result[start_idx] = ewm_val

    for i in range(start_idx + 1, n):
        val = data[i]
        if val is None or math.isnan(val):
            continue
        count += 1
        ewm_val = ewm_val * (1.0 - alpha) + float(val) * alpha
        if count >= min_periods:
            result[i] = ewm_val

    return result

def get_latest_atr_ema(kite, spot_symbol, current_dt, atr_ema_window=20, lookback_days=60):
    """Fetches 1h candles, calculates ATR and ATR EMA, and returns the latest completed ATR EMA."""
    try:
        quote = kite.quote(spot_symbol)
        instrument_token = quote.get(spot_symbol, {}).get('instrument_token')
        if not instrument_token:
            print(f"ATR fetch failed: instrument token missing for {spot_symbol}", flush=True)
            return None, None

        from_dt = current_dt - timedelta(days=lookback_days)
        candles = kite.historical_data(instrument_token, from_dt, current_dt, '60minute')
        if not candles:
            print(f"ATR fetch failed: no historical candles returned for {spot_symbol}", flush=True)
            return None, None

        candles = sorted(candles, key=lambda c: c['date'])
        highs = [float(c['high']) for c in candles]
        lows = [float(c['low']) for c in candles]
        closes = [float(c['close']) for c in candles]

        atr_series = calculate_atr_talib_equivalent(highs, lows, closes, period=ATR_PERIOD)
        atr_ema_series = calculate_ewm_pandas_equivalent(atr_series, span=atr_ema_window, min_periods=atr_ema_window)

        current_date = current_dt.date()
        eligible_indices = []
        for idx, c in enumerate(candles):
            c_date = c['date'].date() if hasattr(c['date'], 'date') else c['date']
            if c_date < current_date and atr_ema_series[idx] is not None:
                eligible_indices.append(idx)

        if not eligible_indices:
            print(f"ATR fetch failed: no completed ATR EMA value available for {spot_symbol}", flush=True)
            return None, None

        selected_idx = eligible_indices[-1]
        selected_candle = candles[selected_idx]
        print(f"Using ATR candle: {selected_candle['date']}", flush=True)

        latest_atr = float(atr_ema_series[selected_idx])
        trim_memory()
        return latest_atr, None

    except Exception as e:
        print(f"ATR fetch failed for {spot_symbol}: {e}", flush=True)
        return None, None

def get_vix_stop_per_lot(kite, current_dt, lookback_days=400):
    """Fetches 1D VIX candles and returns stop_per_lot based on prior-day 252-day percentile rank."""
    try:
        quote = kite.quote(VIX_SYMBOL)
        instrument_token = quote.get(VIX_SYMBOL, {}).get('instrument_token')
        if not instrument_token:
            print(f"VIX fetch failed: instrument token missing for {VIX_SYMBOL}", flush=True)
            return None, None

        from_dt = current_dt - timedelta(days=lookback_days)
        candles = kite.historical_data(instrument_token, from_dt, current_dt, 'day')
        if not candles:
            print(f"VIX fetch failed: no historical candles returned for {VIX_SYMBOL}", flush=True)
            return None, None

        candles = sorted(candles, key=lambda c: c['date'])
        current_date = current_dt.date()
        eligible_candles = [c for c in candles if (c['date'].date() if hasattr(c['date'], 'date') else c['date']) < current_date]

        if len(eligible_candles) < 252:
            print(f"VIX fetch failed: need at least 252 prior daily candles, found {len(eligible_candles)}", flush=True)
            return None, None

        trailing_window = [float(c['close']) for c in eligible_candles[-252:]]
        last_close = trailing_window[-1]
        count_less = sum(1 for x in trailing_window if x < last_close)
        count_equal = sum(1 for x in trailing_window if x == last_close)
        rank_avg = count_less + (count_equal + 1) / 2.0
        vix_rank_pct = rank_avg / len(trailing_window)
        stop_per_lot = 4000 if vix_rank_pct > 0.5 else 3000

        selected_candle = eligible_candles[-1]
        print(f"Using VIX candle: {selected_candle['date']} | Rank pct over trailing 252: {vix_rank_pct:.4f} | Stop/Lot: {stop_per_lot}", flush=True)

        trim_memory()
        return stop_per_lot, None

    except Exception as e:
        print(f"VIX stop fetch failed for {VIX_SYMBOL}: {e}", flush=True)
        return None, None

def get_index_entry_atr(kite, spot_symbol, current_dt, lookback_days=10):
    """
    Fetches 1-minute OHLC candles for the spot index and returns the 200-period ATR EMA
    from the last eligible candle of the previous trading day.
    Used exclusively for index_based_entry mode.
    """
    try:
        print(f"[INDEX_ENTRY_ATR] Fetching instrument token for {spot_symbol}...", flush=True)
        quote = kite.quote(spot_symbol)
        instrument_token = quote.get(spot_symbol, {}).get('instrument_token')
        if not instrument_token:
            print(f"[INDEX_ENTRY_ATR] FAILED: instrument token missing for {spot_symbol}", flush=True)
            return None

        from_dt = current_dt - timedelta(days=lookback_days)
        print(f"[INDEX_ENTRY_ATR] Fetching 1m candles for {spot_symbol} from {from_dt} to {current_dt}...", flush=True)
        candles = kite.historical_data(instrument_token, from_dt, current_dt, 'minute')
        if not candles:
            print(f"[INDEX_ENTRY_ATR] FAILED: no 1m candles returned for {spot_symbol}", flush=True)
            return None

        candles = sorted(candles, key=lambda c: c['date'])
        cutoff_time = dt_time(15, 14)
        candles = [c for c in candles if (c['date'].time() if hasattr(c['date'], 'time') else c['date']) <= cutoff_time]
        print(f"[INDEX_ENTRY_ATR] Total 1m candles fetched: {len(candles)}", flush=True)

        current_date = current_dt.date()
        prev_day_candles = [c for c in candles if (c['date'].date() if hasattr(c['date'], 'date') else c['date']) < current_date]
        if not prev_day_candles:
            print(f"[INDEX_ENTRY_ATR] FAILED: no candles found before today ({current_date})", flush=True)
            return None

        last_trading_date = max(c['date'].date() if hasattr(c['date'], 'date') else c['date'] for c in prev_day_candles)
        prev_day_only = [c for c in prev_day_candles if (c['date'].date() if hasattr(c['date'], 'date') else c['date']) == last_trading_date]
        print(f"[INDEX_ENTRY_ATR] Previous trading day identified: {last_trading_date} | Candles in that day: {len(prev_day_only)}", flush=True)

        if len(prev_day_candles) < INDEX_ENTRY_ATR_PERIOD + 1:
            print(f"[INDEX_ENTRY_ATR] FAILED: not enough candles ({len(prev_day_candles)}) to compute ATR({INDEX_ENTRY_ATR_PERIOD})", flush=True)
            return None

        highs = [float(c['high']) for c in prev_day_candles]
        lows = [float(c['low']) for c in prev_day_candles]
        closes = [float(c['close']) for c in prev_day_candles]

        atr_series = calculate_atr_talib_equivalent(highs, lows, closes, period=INDEX_ENTRY_ATR_PERIOD)
        atr_ema_series = calculate_ewm_pandas_equivalent(atr_series, span=200, min_periods=200)

        prev_day_with_atr_indices = [
            i for i, c in enumerate(prev_day_candles)
            if (c['date'].date() if hasattr(c['date'], 'date') else c['date']) == last_trading_date
            and atr_ema_series[i] is not None
        ]

        if not prev_day_with_atr_indices:
            print(f"[INDEX_ENTRY_ATR] FAILED: no valid ATR EMA values on previous trading day {last_trading_date}", flush=True)
            return None

        last_idx = prev_day_with_atr_indices[-1]
        atr_value = float(atr_ema_series[last_idx])

        print(f"[INDEX_ENTRY_ATR] ATR({INDEX_ENTRY_ATR_PERIOD}) EMA(200) value from previous day last eligible candle: {atr_value:.4f}", flush=True)
        trim_memory()
        return atr_value

    except Exception as e:
        print(f"[INDEX_ENTRY_ATR] EXCEPTION during fetch for {spot_symbol}: {e}", flush=True)
        import traceback
        traceback.print_exc()
        return None
    
# ==============================================================================
# 3. STRATEGY LOGIC (ATM Finder, Strike Selection)
# ==============================================================================

def _resolve_lot_size(lot_counts, fallback_lot_size, target_ind, current_expiry, source_label):
    if not lot_counts:
        print(f"[{get_now_str()}] [WARNING] lot_size missing/invalid for {target_ind} (expiry {current_expiry}) from {source_label}; using fallback={fallback_lot_size}.", flush=True)
        return fallback_lot_size
    if len(lot_counts) > 1:
        resolved = max(lot_counts.items(), key=lambda kv: (kv[1], kv[0]))[0]
        print(f"[{get_now_str()}] [WARNING] Multiple lot_size values found for {target_ind} (expiry {current_expiry}) from {source_label}: {lot_counts}. Using mode={resolved}.", flush=True)
    else:
        resolved = next(iter(lot_counts))
    if resolved != fallback_lot_size:
        print(f"[{get_now_str()}] [WARNING] LOT SIZE MISMATCH for {target_ind} (expiry {current_expiry}) from {source_label}: live/instrument lot_size={resolved} differs from fallback={fallback_lot_size}. Using {resolved}.", flush=True)
    return resolved


def load_instruments_compact(filepath, target_ind, target_segment, fallback_lot_size):
    """Reads instrument_tokens.csv line-by-line via csv.DictReader with < 2 MB RAM."""
    options_map = {}
    expiries = set()
    today_date = datetime.now(IST).date()
    today_str = today_date.strftime('%Y-%m-%d')

    try:
        csv_mtime_date = datetime.fromtimestamp(os.path.getmtime(filepath), tz=IST).date()
        if csv_mtime_date != today_date:
            print(f"[{get_now_str()}] [WARNING] STALE INSTRUMENT CSV: {filepath} last modified {csv_mtime_date} (expected {today_date}).", flush=True)
    except Exception as exc:
        print(f"[{get_now_str()}] [WARNING] Could not check mtime for {filepath}: {exc}", flush=True)

    with open(filepath, mode='r', encoding='utf-8') as f:
        reader = csv.DictReader(f)
        filtered_rows = []
        for row in reader:
            if row.get('name') == target_ind and row.get('segment') == target_segment:
                exp = row.get('expiry', '')
                if not exp or exp < today_str:
                    continue
                filtered_rows.append(row)
                expiries.add(exp)

    if not expiries:
        raise ValueError(f"No option contracts found for {target_ind} ({target_segment}) >= {today_str} in {filepath}")

    current_expiry = sorted(list(expiries))[0]
    lot_counts = {}

    for row in filtered_rows:
        if row['expiry'] == current_expiry:
            strike_val = int(round(float(row['strike'])))
            itype = str(row['instrument_type'])
            options_map[(strike_val, itype)] = {
                'instrument_token': int(row['instrument_token']),
                'tradingsymbol': str(row['tradingsymbol']),
                'strike': strike_val,
                'instrument_type': itype
            }
            raw_lot = row.get('lot_size', '')
            try:
                lv = int(round(float(raw_lot))) if str(raw_lot).strip() != '' else 0
            except (ValueError, TypeError):
                lv = 0
            if lv > 0:
                lot_counts[lv] = lot_counts.get(lv, 0) + 1

    resolved_lot_size = _resolve_lot_size(lot_counts, fallback_lot_size, target_ind, current_expiry, os.path.basename(filepath))

    del filtered_rows
    trim_memory()
    return options_map, current_expiry, resolved_lot_size


def get_token_and_symbol(options_data, strike, instrument_type):
    """Fast O(1) hash lookup for strike token and symbol."""
    if isinstance(options_data, dict):
        item = options_data.get((int(strike), instrument_type))
        if item:
            return int(item['instrument_token']), item['tradingsymbol']
        return None, None
    for r in options_data:
        if int(round(float(r['strike']))) == int(strike) and r['instrument_type'] == instrument_type:
            return int(r['instrument_token']), r['tradingsymbol']
    return None, None

def find_best_atm_strike(kite, mathematical_atm, options_data, step, exchange='NFO'):
    """Finds the strike with the lowest difference between CE and PE premiums and returns cached prices."""
    print(f"Scanning for Best ATM (Step: {step})...", flush=True)
    best_strike = mathematical_atm
    min_premium_diff = 999999.0
    
    # Expanded candidate range from -4 to +4 (9 strikes) to cover all base entry + skew shifts in a single call
    candidates = [int(mathematical_atm) + (x * step) for x in range(-4, 5)]
    tokens_to_fetch = []
    strike_map = {}
    
    for strike in candidates:
        try:
            ce_tok, ce_sym = get_token_and_symbol(options_data, strike, 'CE')
            pe_tok, pe_sym = get_token_and_symbol(options_data, strike, 'PE')
            
            if not ce_sym or not pe_sym:
                continue
            
            tokens_to_fetch.extend([f"{exchange}:{ce_sym}", f"{exchange}:{pe_sym}"])
            strike_map[strike] = {'CE': f"{exchange}:{ce_sym}", 'PE': f"{exchange}:{pe_sym}"}
        except:
            continue
        
    if not tokens_to_fetch:
        return mathematical_atm, {}

    ltp_data = get_ltp_safe(kite, tokens_to_fetch)
    
    print(f"{'Strike':<10} | {'Diff':<10}", flush=True)
    # Evaluate best ATM difference across the standard 7 central strikes
    for strike in [int(mathematical_atm) + (x * step) for x in range(-3, 4)]:
        symbols = strike_map.get(strike)
        if not symbols:
            continue
        try:
            ce_price = ltp_data.get(symbols['CE'], {}).get('last_price', 0)
            pe_price = ltp_data.get(symbols['PE'], {}).get('last_price', 0)
            
            # Skip if data is missing
            if ce_price == 0 or pe_price == 0:
                continue
            
            diff = abs(ce_price - pe_price)
            print(f"{strike:<10} | {diff:<10.2f}", flush=True)
            if diff < min_premium_diff:
                min_premium_diff = diff
                best_strike = strike
        except:
            continue
    
    print(f"Selected Best ATM: {best_strike}", flush=True)
    return best_strike, ltp_data

def find_otm_buy_strikes(kite, atm_strike, options_list, exchange='NFO', target_premium=15):
    """Finds deep OTM strikes close to target premium for hedging."""
    print(f"Finding OTM Buy Strikes (Target Premium: {target_premium})...", flush=True)
    try:
        records = list(options_list.values()) if isinstance(options_list, dict) else options_list
        upper = sorted([o for o in records if o['strike'] > atm_strike], key=lambda x: x['strike'])[:40]
        lower = sorted([o for o in records if o['strike'] < atm_strike], key=lambda x: x['strike'], reverse=True)[:40]
        all_candidates = upper + lower

        candidate_symbols = list(dict.fromkeys(f"{exchange}:{o['tradingsymbol']}" for o in all_candidates))
        ltp_data = get_ltp_safe(kite, candidate_symbols)

        ce_options = [o for o in all_candidates if o['instrument_type'] == 'CE']
        best_ce_strike = min(ce_options, key=lambda x: abs(ltp_data.get(f"{exchange}:{x['tradingsymbol']}", {}).get('last_price', 999) - target_premium))['strike']

        pe_options = [o for o in all_candidates if o['instrument_type'] == 'PE']
        best_pe_strike = min(pe_options, key=lambda x: abs(ltp_data.get(f"{exchange}:{x['tradingsymbol']}", {}).get('last_price', 999) - target_premium))['strike']

        return best_ce_strike, best_pe_strike
    except Exception as e:
        print(f"Error finding buy strikes: {e}. Using Fallback.", flush=True)
        return atm_strike + 500, atm_strike - 500

# ==============================================================================
# 4. DAILY PROCESS LIFECYCLE (The Worker)
# ==============================================================================

def run_trading_process():
    tick_client = None
    try:
        from kiteconnect import KiteConnect
        from redis_tick_client import RedisTickClient

        print(f"\n{'='*60}", flush=True)
        print(f"[{get_now_str()}] DAILY TRADING PROCESS INITIALIZED", flush=True)
        print(f"{'='*60}", flush=True)
        
        # 1. Configuration (Merged)
        day_config = get_current_day_config()
        idx_key = day_config['target_index']
        idx_config = INDEX_DETAILS[idx_key]
        
        # Merge dictionaries
        config = {**day_config, **idx_config}
        
        # Load Constants
        SYMBOL_NAME = config['index_name']       
        INDEX_FILTER = config['index_filter']    
        SPOT_EXCHANGE = config['spot_exchange']  
        OPT_EXCHANGE = config['opt_exchange']    
        STRIKE_STEP = config['strike_step']      
        FALLBACK_LOT_SIZE = config['std_lot_size']
        STANDARD_LOT_SIZE = FALLBACK_LOT_SIZE
        
        LOTS = config['lots']
        LIVE_MODE = config['live_mode']
        PERCENT_MODE = config.get('percent_mode', 1)
        ATR_MODE_ON = config.get('atr_mode_on', False)
        VIX_STOP_MODE_ON = config.get('vix_stop_mode_on', False)
        HEDGELESS_MODE = config.get('hedgeless_mode', False)
        INDEX_BASED_ENTRY = config.get('index_based_entry', False)
        ATR_ENTRY_MULTIPLIER = config.get('atr_entry_multiplier', 1)
        ATR_ENTRY_GAP = config.get('atr_entry_gap', 0)
        atr_entry_gap_enabled = (not INDEX_BASED_ENTRY) and (ATR_ENTRY_GAP != 0)
        atr_entry_gap_applied = False
        QUANTITY = LOTS * STANDARD_LOT_SIZE
        
        effective_entry_gap = config['entry_gap']
        target_profit_per_lot = config.get('target_profit_per_lot', TARGET_PROFIT_PER_LOT)
        max_loss_per_lot = config.get('max_loss_per_lot', MAX_LOSS_PER_LOT)
        stop_percent = config.get('stop_percent', 50)
        skip_checking_till_hour_loss_bypass = config.get('skip_checking_till_hour_loss_bypass', SKIP_CHECKING_TILL_HOUR_LOSS_BYPASS)
        GLOBAL_PROFIT_TARGET = target_profit_per_lot * LOTS
        GLOBAL_MAX_LOSS = max_loss_per_lot * LOTS

        # 2. Authenticate
        try:
            with open(AUTH_FILE_PATH, 'r', encoding='utf-8') as f:
                data = f.read().split(',')
                api_key, access_token = data[0].strip(), data[1].strip()
            kite = KiteConnect(api_key=api_key)
            kite.set_access_token(access_token)
            print(f"[{get_now_str()}] Kite Session Authenticated.", flush=True)
        except Exception as e:
            print(f"[{get_now_str()}] CRITICAL ERROR: Auth failed. {e}", flush=True)
            return

        # 3. Instruments (Compact Streamed Ingestion - Zero DataFrame bloat)
        print(f"[{get_now_str()}] Fetching Instruments for {OPT_EXCHANGE}...", flush=True)
        try:
            options_by_strike = None
            current_expiry = None
            resolved_lot_size = FALLBACK_LOT_SIZE
            today_date_ist = datetime.now(IST).date()

            # Priority A: Stream from local instrument_tokens.csv if available (< 2 MB RAM)
            if os.path.exists(INSTRUMENT_FILE_PATH):
                try:
                    print(f"[{get_now_str()}] Loading instruments from local cache: {INSTRUMENT_FILE_PATH}", flush=True)
                    options_by_strike, current_expiry, resolved_lot_size = load_instruments_compact(
                        INSTRUMENT_FILE_PATH, INDEX_FILTER, f"{OPT_EXCHANGE}-OPT", FALLBACK_LOT_SIZE
                    )
                except Exception as e:
                    print(f"[{get_now_str()}] Local instrument cache load failed: {e}. Falling back to Kite API.", flush=True)
                    options_by_strike = None

            # Priority B: Fallback to Kite API with pure-Python filtering
            if options_by_strike is None:
                print(f"[{get_now_str()}] Fetching instruments from Kite API ({OPT_EXCHANGE})...", flush=True)
                instruments_list = kite.instruments(OPT_EXCHANGE)
                filtered_instruments = []
                for row in instruments_list:
                    if row.get('name') != INDEX_FILTER or row.get('segment') != f"{OPT_EXCHANGE}-OPT":
                        continue
                    exp_val = row.get('expiry')
                    if not exp_val:
                        continue
                    exp_d = exp_val.date() if hasattr(exp_val, 'date') else (datetime.strptime(exp_val, '%Y-%m-%d').date() if isinstance(exp_val, str) else exp_val)
                    if exp_d < today_date_ist:
                        continue
                    filtered_instruments.append(row)
                del instruments_list
                trim_memory()

                if not filtered_instruments:
                    print(f"[{get_now_str()}] CRITICAL: No instruments found for {INDEX_FILTER} in {OPT_EXCHANGE}. Check filters.", flush=True)
                    return

                all_expiries = sorted(list(set(row['expiry'] for row in filtered_instruments)))
                current_expiry = all_expiries[0]
                lot_counts = {}

                options_by_strike = {}
                for row in filtered_instruments:
                    if row.get('expiry') == current_expiry:
                        strike_val = int(round(float(row['strike'])))
                        itype = str(row['instrument_type'])
                        options_by_strike[(strike_val, itype)] = {
                            'instrument_token': int(row['instrument_token']),
                            'tradingsymbol': str(row['tradingsymbol']),
                            'strike': strike_val,
                            'instrument_type': itype
                        }
                        raw_lot = row.get('lot_size', '')
                        try:
                            lv = int(round(float(raw_lot))) if str(raw_lot).strip() != '' else 0
                        except (ValueError, TypeError):
                            lv = 0
                        if lv > 0:
                            lot_counts[lv] = lot_counts.get(lv, 0) + 1

                resolved_lot_size = _resolve_lot_size(lot_counts, FALLBACK_LOT_SIZE, INDEX_FILTER, current_expiry, 'kite.instruments()')

                del filtered_instruments
                trim_memory()

            STANDARD_LOT_SIZE = resolved_lot_size
            QUANTITY = LOTS * STANDARD_LOT_SIZE
            nifty_options = options_by_strike

            if isinstance(current_expiry, str):
                expiry_date = datetime.strptime(current_expiry, '%Y-%m-%d').date()
            elif hasattr(current_expiry, 'date'):
                expiry_date = current_expiry.date()
            else:
                expiry_date = current_expiry

            is_expiry_day = (datetime.now(IST).date() == expiry_date)
            print(f"[{get_now_str()}] Expiry Date: {current_expiry} (Is Today Expiry? {is_expiry_day})", flush=True)
            
        except Exception as e:
            print(f"[{get_now_str()}] Error fetching instruments: {e}", flush=True)
            return

        print(f"[{get_now_str()}] Configuration Loaded for {SYMBOL_NAME} ({OPT_EXCHANGE}):", flush=True)
        print(f"Mode:              {'LIVE TRADING (REAL MONEY)' if LIVE_MODE else 'PAPER TRADING (SIMULATION)'}", flush=True)
        print(f"Quantity:          {QUANTITY} ({LOTS} Lots x {STANDARD_LOT_SIZE} | Fallback: {FALLBACK_LOT_SIZE})", flush=True)
        print(f"Gap Mode:          {'ATR ENTRY GAP (%)' if atr_entry_gap_enabled else ('PERCENTAGE' if PERCENT_MODE else 'ABSOLUTE POINTS')}", flush=True)
        print(f"Entry Gap:         {f'ATR-DERIVED (/{ATR_ENTRY_GAP})' if atr_entry_gap_enabled else config['entry_gap']}", flush=True)
        print(f"Strike Gap:        {config['strike_gap']}", flush=True)
        print(f"Risk Checks:       Start after {config.get('skip_till_hour', 8)}:59", flush=True)
        print(f"Skip-Hour Bypass:  {skip_checking_till_hour_loss_bypass}x Global Max Loss ({'DISABLED' if skip_checking_till_hour_loss_bypass == 0 else 'ENABLED'})", flush=True)
        print(f"Stop %:            {stop_percent}", flush=True)
        print(f"ATM Finder:        {'ENABLED' if config.get('find_atm', True) else 'DISABLED'}", flush=True)
        print(f"ATR Mode (Stop):   {'ENABLED' if ATR_MODE_ON else 'DISABLED'} | EMA Window: {config.get('atr_ema_window', 20)} | Stop Mult: {config.get('atr_stop_per_lot', 30)}", flush=True)
        print(f"ATR Entry Gap:     {'ENABLED' if atr_entry_gap_enabled else 'DISABLED'} | Divisor: {ATR_ENTRY_GAP} | EMA Window: {config.get('atr_ema_window', 20)}", flush=True)
        print(f"VIX Stop:          {'ENABLED' if VIX_STOP_MODE_ON else 'DISABLED'}", flush=True)
        print(f"Index Based Entry: {'ENABLED' if INDEX_BASED_ENTRY else 'DISABLED'} | ATR Entry Multiplier: {ATR_ENTRY_MULTIPLIER} | ATR Period: {INDEX_ENTRY_ATR_PERIOD}", flush=True)
        print(f"Flags:             Skip: {config['total_premium_skip']} | Buy: {config['buy_strikes_flag']} | PftChg: {config['total_profit_change']} | Hedgeless: {HEDGELESS_MODE}", flush=True)
        print(f"Target/Lot:        {target_profit_per_lot}", flush=True)
        print(f"Max Loss/Lot:      {max_loss_per_lot}", flush=True)
        print(f"Global Target:     {GLOBAL_PROFIT_TARGET}", flush=True)
        print(f"Max Loss:          {GLOBAL_MAX_LOSS}", flush=True)

        # 4. 9:00 AM Setup (ATR / VIX / Index Entry ATR)
        spot_sym_full = f"{SPOT_EXCHANGE}:{SYMBOL_NAME}"
        index_entry_atr = None  # Will be set below if INDEX_BASED_ENTRY is on

        if ATR_MODE_ON or VIX_STOP_MODE_ON or INDEX_BASED_ENTRY or ATR_ENTRY_GAP != 0:
            calc_time = "09:00"
            print(f"[{get_now_str()}] Pre-start setup active. Waiting for calculation time: {calc_time}", flush=True)
            while datetime.now().strftime("%H:%M") < calc_time:
                time.sleep(5)

            reference_dt = datetime.now(IST)

            # Run index-entry check first so if it falls back to False, atr_entry_gap can activate below
            if INDEX_BASED_ENTRY:
                print(f"[{get_now_str()}] Index Based Entry: Fetching 1m ATR({INDEX_ENTRY_ATR_PERIOD}) for {spot_sym_full}...", flush=True)
                index_entry_atr = get_index_entry_atr(kite, spot_sym_full, reference_dt)
                if index_entry_atr is not None:
                    print(f"[{get_now_str()}] Index Based Entry ATR fetched successfully: {index_entry_atr:.4f} | Multiplier: {ATR_ENTRY_MULTIPLIER} | Effective ATR Band: {index_entry_atr * ATR_ENTRY_MULTIPLIER:.4f}", flush=True)
                else:
                    print(f"[{get_now_str()}] WARNING: Index Based Entry ATR fetch FAILED. index_based_entry will be DISABLED for today. Falling back to normal option-price entry logic.", flush=True)
                    INDEX_BASED_ENTRY = False

            need_atr_entry_gap = (not INDEX_BASED_ENTRY) and (ATR_ENTRY_GAP != 0)
            if ATR_MODE_ON or need_atr_entry_gap:
                latest_atr, _ = get_latest_atr_ema(
                    kite,
                    spot_sym_full,
                    reference_dt,
                    atr_ema_window=config.get('atr_ema_window', 20)
                )

                if latest_atr is not None:
                    if ATR_MODE_ON:
                        max_loss_per_lot = config.get('atr_stop_per_lot', 30) * latest_atr
                        GLOBAL_MAX_LOSS = max_loss_per_lot * LOTS
                    if need_atr_entry_gap:
                        effective_entry_gap = latest_atr / ATR_ENTRY_GAP
                        atr_entry_gap_applied = True
                    print(
                        f"[{get_now_str()}] ATR Setup @ 09:00 | Latest ATR EMA: {latest_atr:.2f} | "
                        f"ATR Stop: {'ON' if ATR_MODE_ON else 'OFF'} (Max Loss/Lot: {max_loss_per_lot:.2f}, Global: {GLOBAL_MAX_LOSS:.2f}) | "
                        f"ATR Entry Gap: {'ON' if atr_entry_gap_applied else 'OFF'} (Effective Gap: {effective_entry_gap:.2f})",
                        flush=True
                    )
                else:
                    print(f"[{get_now_str()}] ATR Setup fallback: latest_atr unavailable; using configured entry gap {effective_entry_gap} and max loss/lot {max_loss_per_lot:.2f}.", flush=True)

            if VIX_STOP_MODE_ON:
                vix_stop_per_lot, _ = get_vix_stop_per_lot(kite, reference_dt)
                if vix_stop_per_lot is not None:
                    max_loss_per_lot = vix_stop_per_lot
                    GLOBAL_MAX_LOSS = max_loss_per_lot * LOTS
                    print(f"[{get_now_str()}] VIX Stop Mode Active @ 09:00 | Max Loss/Lot overridden to {max_loss_per_lot:.2f} | Global Max Loss: {GLOBAL_MAX_LOSS:.2f}", flush=True)
                else:
                    print(f"[{get_now_str()}] VIX Stop Mode fallback: using current max loss per lot {max_loss_per_lot}.", flush=True)

            trim_memory()

        # 5. WebSocket (RedisTickClient)
        tick_client = RedisTickClient(live_market_data, tick_lock)
        tick_client.start()
        spot_token = config.get('spot_token')
        if spot_token:
            tick_client.subscribe([spot_token])
            print(f"[{get_now_str()}] Pre-subscribed spot index token {spot_token} ({spot_sym_full}) to WebSocket.", flush=True)
        
        # 6. Wait for Start Time (exact .000 alignment)
        print(f"\n[{get_now_str()}] Waiting for Start Time: {config['start']}:00.000...", flush=True)
        start_h, start_m = map(int, config['start'].split(':'))
        now_ist_start = datetime.now(IST)
        start_target_ts = now_ist_start.replace(hour=start_h, minute=start_m, second=0, microsecond=0).timestamp()
        if time.time() < start_target_ts:
            wait_until_epoch(start_target_ts)
            
        # 7. Levels
        print(f"\n[{get_now_str()}] --- CALCULATING LEVELS ---", flush=True)
        spot_ltp = get_initial_spot_price(kite, spot_sym_full, config['start'], spot_token=config.get('spot_token'))
        
        if spot_ltp == 0:
            print(f"[{get_now_str()}] Error: Could not fetch Spot Price for {spot_sym_full}", flush=True)
            return

        mathematical_atm = int(round(spot_ltp / STRIKE_STEP) * STRIKE_STEP)
        print(f"[{get_now_str()}] Spot Price ({SYMBOL_NAME}): {spot_ltp} | Math ATM: {mathematical_atm}", flush=True)
        
        # --- ATM FINDER LOGIC ---
        if config.get('find_atm', True):
            atm_strike, atm_ltp_data = find_best_atm_strike(kite, mathematical_atm, nifty_options, step=STRIKE_STEP, exchange=OPT_EXCHANGE)
        else:
            print(f"[{get_now_str()}] ATM Finder Disabled. Using Mathematical ATM: {mathematical_atm}", flush=True)
            atm_strike = mathematical_atm
            atm_ltp_data = {}
        
        strike_gap = config['strike_gap']
        entry_put_strike = atm_strike + (strike_gap * STRIKE_STEP)
        entry_call_strike = atm_strike - (strike_gap * STRIKE_STEP)
        
        token_entry_put, sym_entry_put = get_token_and_symbol(nifty_options, entry_put_strike, 'PE')
        token_entry_call, sym_entry_call = get_token_and_symbol(nifty_options, entry_call_strike, 'CE')
        
        sym_put_full = f"{OPT_EXCHANGE}:{sym_entry_put}"
        sym_call_full = f"{OPT_EXCHANGE}:{sym_entry_call}"
        price_put = atm_ltp_data.get(sym_put_full, {}).get('last_price', 0)
        price_call = atm_ltp_data.get(sym_call_full, {}).get('last_price', 0)

        # Cache check: only query Kite if missing from ATM scan cache (0ms on cache hit)
        missing_entry_syms = []
        if price_put == 0: missing_entry_syms.append(sym_put_full)
        if price_call == 0: missing_entry_syms.append(sym_call_full)

        if missing_entry_syms:
            print(f"[{get_now_str()}] [CACHE MISS] Fetching entry strikes not in ATM scan: {missing_entry_syms}", flush=True)
            fresh_prices = get_ltp_safe(kite, missing_entry_syms)
            if price_put == 0: price_put = fresh_prices.get(sym_put_full, {}).get('last_price', 0)
            if price_call == 0: price_call = fresh_prices.get(sym_call_full, {}).get('last_price', 0)
        else:
            print(f"[{get_now_str()}] [CACHE HIT] Entry strikes resolved instantly from ATM scan cache (0ms delay)", flush=True)
        
        print(f"[{get_now_str()}] Skew Balance Check | Before | PE Strike: {entry_put_strike} ({sym_entry_put}) | PE Price: {price_put} | CE Strike: {entry_call_strike} ({sym_entry_call}) | CE Price: {price_call} | Threshold: 1.25x", flush=True)
        if price_put > 1.25 * price_call:
            old_entry_call_strike = entry_call_strike
            print(f"[{get_now_str()}] Skew Balance Decision: Adjustment needed. PE ({price_put}) > 1.25x CE ({price_call}). Shifting CE down by {STRIKE_STEP}.", flush=True)
            entry_call_strike -= STRIKE_STEP
            token_entry_call, sym_entry_call = get_token_and_symbol(nifty_options, entry_call_strike, 'CE')
            print(f"[{get_now_str()}] Skew Balance After | CE Strike: {old_entry_call_strike} -> {entry_call_strike} ({sym_entry_call}) | PE Strike unchanged: {entry_put_strike} ({sym_entry_put})", flush=True)
        elif 1.25 * price_put < price_call:
            old_entry_put_strike = entry_put_strike
            print(f"[{get_now_str()}] Skew Balance Decision: Adjustment needed. CE ({price_call}) > 1.25x PE ({price_put}). Shifting PE up by {STRIKE_STEP}.", flush=True)
            entry_put_strike += STRIKE_STEP
            token_entry_put, sym_entry_put = get_token_and_symbol(nifty_options, entry_put_strike, 'PE')
            print(f"[{get_now_str()}] Skew Balance After | PE Strike: {old_entry_put_strike} -> {entry_put_strike} ({sym_entry_put}) | CE Strike unchanged: {entry_call_strike} ({sym_entry_call})", flush=True)
        else:
            print(f"[{get_now_str()}] Skew Balance Decision: No adjustment needed. PE Strike remains {entry_put_strike} ({sym_entry_put}); CE Strike remains {entry_call_strike} ({sym_entry_call}).", flush=True)
            
        if HEDGELESS_MODE:
            hedge_put_strike, hedge_call_strike = 0, 0
            token_hedge_put, sym_hedge_put = None, None
            token_hedge_call, sym_hedge_call = None, None
        else:
            hedge_put_strike = entry_put_strike - (10 * STRIKE_STEP)
            hedge_call_strike = entry_call_strike + (10 * STRIKE_STEP)
            token_hedge_put, sym_hedge_put = get_token_and_symbol(nifty_options, hedge_put_strike, 'PE')
            token_hedge_call, sym_hedge_call = get_token_and_symbol(nifty_options, hedge_call_strike, 'CE')
        
        buy_strike_ce, buy_strike_pe = 0, 0
        token_buy_ce, sym_buy_ce, token_buy_pe, sym_buy_pe = None, None, None, None
        
        # --- BUY STRIKES FLAG LOGIC ---
        use_buy_legs = config['buy_strikes_flag']
        if use_buy_legs:
            buy_strike_ce, buy_strike_pe = find_otm_buy_strikes(kite, atm_strike, nifty_options, exchange=OPT_EXCHANGE)
            token_buy_ce, sym_buy_ce = get_token_and_symbol(nifty_options, buy_strike_ce, 'CE')
            token_buy_pe, sym_buy_pe = get_token_and_symbol(nifty_options, buy_strike_pe, 'PE')

        # --- INDEX BASED ENTRY: Fetch index token and compute thresholds at start time ---
        index_entry_threshold_put = None   # Index must break ABOVE this to enter PUT
        index_entry_threshold_call = None  # Index must break BELOW this to enter CALL
        token_spot_index = None            # Used by WebSocket (Bot 7 only)

        if INDEX_BASED_ENTRY:
            token_spot_index = config.get('spot_token')
            if token_spot_index:
                print(f"[{get_now_str()}] Index Based Entry | Spot index token (from config): {token_spot_index} ({spot_sym_full})", flush=True)
            else:
                try:
                    spot_quote = kite.quote(spot_sym_full)
                    token_spot_index = spot_quote.get(spot_sym_full, {}).get('instrument_token')
                    print(f"[{get_now_str()}] Index Based Entry | Spot index token: {token_spot_index} ({spot_sym_full})", flush=True)
                except Exception as e:
                    print(f"[{get_now_str()}] Index Based Entry | WARNING: Could not fetch spot index token: {e}. Disabling INDEX_BASED_ENTRY.", flush=True)
                    INDEX_BASED_ENTRY = False
                    token_spot_index = None

        # --- WebSocket subscriptions (Bot 7) ---
        sub_tokens = [t for t in [token_entry_put, token_entry_call, token_hedge_put, token_hedge_call, token_buy_ce, token_buy_pe] if t]
        if INDEX_BASED_ENTRY and token_spot_index:
            if token_spot_index not in sub_tokens:
                sub_tokens.append(token_spot_index)
                print(f"[{get_now_str()}] Index Based Entry | Added spot index token {token_spot_index} to WebSocket subscriptions.", flush=True)
        tick_client.subscribe(sub_tokens)
        time.sleep(0.25) 
        
        snap_symbols = [f"{OPT_EXCHANGE}:{s}" for s in [sym_entry_put, sym_entry_call, sym_hedge_put, sym_hedge_call, sym_buy_pe, sym_buy_ce] if s]
        snapshot = get_ltp_safe(kite, snap_symbols)
        
        initial_ep_price = snapshot.get(f"{OPT_EXCHANGE}:{sym_entry_put}", {}).get('last_price', 0)
        initial_ec_price = snapshot.get(f"{OPT_EXCHANGE}:{sym_entry_call}", {}).get('last_price', 0)
        
        gap_val_put = 0
        gap_val_call = 0
        if atr_entry_gap_applied:
            gap_val_put = (initial_ep_price * effective_entry_gap * 0.01)
            gap_val_call = (initial_ec_price * effective_entry_gap * 0.01)
        elif PERCENT_MODE == 1:
            gap_val_put = (initial_ep_price * config['entry_gap'] * 0.01)
            gap_val_call = (initial_ec_price * config['entry_gap'] * 0.01)
        else:
            gap_val_put = effective_entry_gap
            gap_val_call = effective_entry_gap

        threshold_put = initial_ep_price - gap_val_put
        threshold_call = initial_ec_price - gap_val_call
        stop_put = threshold_put * (1 + stop_percent * 0.01)
        stop_call = threshold_call * (1 + stop_percent * 0.01)
        
        initial_bp_price = snapshot.get(f"{OPT_EXCHANGE}:{sym_buy_pe}", {}).get('last_price', 0) if sym_buy_pe else 0
        initial_bc_price = snapshot.get(f"{OPT_EXCHANGE}:{sym_buy_ce}", {}).get('last_price', 0) if sym_buy_ce else 0

        # --- INDEX BASED ENTRY: Compute index thresholds using spot_ltp fetched at start time (REST) ---
        if INDEX_BASED_ENTRY:
            index_ltp_at_start = spot_ltp
            print(f"[{get_now_str()}] Index Based Entry | Using spot_ltp fetched at start time (REST): {index_ltp_at_start}", flush=True)

            if index_ltp_at_start == 0 or index_entry_atr is None:
                print(f"[{get_now_str()}] Index Based Entry | CRITICAL: Cannot compute index thresholds (index_ltp={index_ltp_at_start}, atr={index_entry_atr}). Disabling INDEX_BASED_ENTRY.", flush=True)
                INDEX_BASED_ENTRY = False
            else:
                atr_band = index_entry_atr * ATR_ENTRY_MULTIPLIER
                index_entry_threshold_put  = index_ltp_at_start + atr_band  # PUT entry when index breaks ABOVE this
                index_entry_threshold_call = index_ltp_at_start - atr_band  # CALL entry when index breaks BELOW this
                print(f"[{get_now_str()}] Index Based Entry THRESHOLDS SET:", flush=True)
                print(f"  Index LTP at Start ({config['start']}): {index_ltp_at_start}", flush=True)
                print(f"  ATR({INDEX_ENTRY_ATR_PERIOD}) from prev day: {index_entry_atr:.4f}", flush=True)
                print(f"  ATR Multiplier:                  {ATR_ENTRY_MULTIPLIER}", flush=True)
                print(f"  ATR Band (ATR x Multiplier):     {atr_band:.4f}", flush=True)
                print(f"  PUT  entry threshold (index > ): {index_entry_threshold_put:.2f}", flush=True)
                print(f"  CALL entry threshold (index < ): {index_entry_threshold_call:.2f}", flush=True)
                print(f"  NOTE: Stop prices will be computed from actual fill price at entry time.", flush=True)
        
        # --- TOTAL PREMIUM SKIP LOGIC ---
        total_premium = threshold_put + threshold_call
        print(f"[{get_now_str()}] Total Premium (Thresholds): {total_premium:.2f}", flush=True)
        
        if config['total_premium_skip'] and LIVE_MODE == 1:
            if LOWER_THRESHOLD <= total_premium <= UPPER_THRESHOLD:
                print(f"[{get_now_str()}] Premium Check Failed: In Skip Range ({LOWER_THRESHOLD} <= {total_premium:.2f} <= {UPPER_THRESHOLD}). SWITCHING TO PAPER TRADING.", flush=True)
                LIVE_MODE = 0
            else:
                print(f"[{get_now_str()}] Premium Check Passed: Outside Skip Range ({total_premium:.2f}). Staying Live.", flush=True)
        
        print(f"\n{'-'*60}", flush=True)
        print(f"[{get_now_str()}] STRATEGY SETUP COMPLETE", flush=True)
        print(f"{'-'*60}", flush=True)
        if ATR_MODE_ON or atr_entry_gap_applied:
            print(f"ATR INFO       | Entry Gap: {effective_entry_gap:.2f} ({'ATR' if atr_entry_gap_applied else 'Config'}) | Max Loss/Lot: {max_loss_per_lot:.2f} | Global Max Loss: {GLOBAL_MAX_LOSS:.2f}", flush=True)
        print(f"PUT LEG        | Strike: {entry_put_strike} PE | Initial: {initial_ep_price} | Threshold: {threshold_put:.2f} | Stop: {stop_put:.2f}", flush=True)
        print(f"CALL LEG       | Strike: {entry_call_strike} CE | Initial: {initial_ec_price} | Threshold: {threshold_call:.2f} | Stop: {stop_call:.2f}", flush=True)
        if INDEX_BASED_ENTRY:
            print(f"INDEX ENTRY    | PUT threshold (index >): {index_entry_threshold_put:.2f} | CALL threshold (index <): {index_entry_threshold_call:.2f} | (option-price entry thresholds above are INACTIVE for sell legs)", flush=True)
            print(f"INDEX ENTRY    | Stop prices will be set from actual fill price at entry time using stop_percent: {stop_percent}%", flush=True)
        if HEDGELESS_MODE:
            print("HEDGES         | DISABLED (hedgeless mode)", flush=True)
        else:
            print(f"HEDGES         | PE: {hedge_put_strike} | CE: {hedge_call_strike}", flush=True)
        if use_buy_legs:
            print(f"BUY LEGS       | PE: {buy_strike_pe} (@ {initial_bp_price}) | CE: {buy_strike_ce} (@ {initial_bc_price})", flush=True)
        print(f"{'-'*60}\n", flush=True)
        
        # Freeze static objects from GC scanning and trim memory
        gc.collect()
        if hasattr(gc, 'freeze'):
            gc.freeze()
        trim_memory()

        # ----------------------------------------------------------------------
        # 7. TRADING LOOP
        # ----------------------------------------------------------------------
        flag_sell_put, flag_sell_call = 0, 0
        flag_buy_put, flag_buy_call = 0, 0
        
        entry_price_put_sold, entry_price_call_sold = 0, 0
        entry_price_hedge_put, entry_price_hedge_call = 0, 0 
        entry_price_put_bought, entry_price_call_bought = 0, 0

        exit_price_put_sold, exit_price_call_sold = 0, 0
        exit_price_hedge_put, exit_price_hedge_call = 0, 0
        exit_price_put_bought, exit_price_call_bought = 0, 0
        
        final_realized_pnl = 0
        final_realized_main_pnl = 0 
        realized_put_main_pnl, realized_put_hedge_pnl, realized_put_leg_pnl = 0, 0, 0
        realized_call_main_pnl, realized_call_hedge_pnl, realized_call_leg_pnl = 0, 0, 0
        
        last_monitored_marker = (-1, -1)
        last_pnl_print_minute = -1
        last_print_minute = datetime.now(IST).minute
        last_boundary_ts = -1.0
        
        # --- CLOSING HELPER FUNCTIONS ---
        
        def close_put_side(reason, sl_price=None):
            nonlocal final_realized_pnl, final_realized_main_pnl, flag_sell_put, exit_price_put_sold, exit_price_hedge_put, realized_put_main_pnl, realized_put_hedge_pnl, realized_put_leg_pnl, GLOBAL_PROFIT_TARGET
            if flag_sell_put != 1: return True

            print(f"\n[{get_now_str()}] !!! CLOSING PUT SIDE | REASON: {reason} !!!", flush=True)
            if sl_price: print(f"    STOP PRICE: {sl_price:.2f}", flush=True)

            if LIVE_MODE:
                _pm = {token_entry_put: f"{OPT_EXCHANGE}:{sym_entry_put}"}
                if not HEDGELESS_MODE and token_hedge_put and sym_hedge_put:
                    _pm[token_hedge_put] = f"{OPT_EXCHANGE}:{sym_hedge_put}"
                tick_client.refresh_if_stale(kite, _pm, max_age=5.0, cooldown=0.0)

            with tick_lock: 
                curr_price = live_market_data.get(token_entry_put, 0)
                curr_hedge = live_market_data.get(token_hedge_put, 0)
            
            main_ok = place_order_with_retry(kite, sym_entry_put, QUANTITY, 'BUY', LIVE_MODE, exchange=OPT_EXCHANGE, current_ltp=curr_price, is_exit=True)
            if not main_ok:
                print(f"[{get_now_str()}] CRITICAL: PUT main exit FAILED for {sym_entry_put}. Keeping flag_sell_put=1 to retry!", flush=True)
                return False

            exec_price = get_quote_price(kite, sym_entry_put, 'BUY', exchange=OPT_EXCHANGE) 
            exit_price_put_sold = exec_price 
            
            main_pnl = QUANTITY * (entry_price_put_sold - exec_price)
            comm_main = commission(QUANTITY, exec_price, entry_price_put_sold)

            if HEDGELESS_MODE:
                exec_hedge = 0
                exit_price_hedge_put = 0
                hedge_pnl = 0
                comm_hedge = 0
            else:
                hedge_ok = place_order_with_retry(kite, sym_hedge_put, QUANTITY, 'SELL', LIVE_MODE, exchange=OPT_EXCHANGE, current_ltp=curr_hedge, is_exit=True)
                if not hedge_ok:
                    print(f"[{get_now_str()}] WARNING: PUT hedge exit FAILED for {sym_hedge_put} (Main leg already exited @ {exec_price}).", flush=True)
                    exec_hedge = 0
                    exit_price_hedge_put = 0
                    hedge_pnl = 0
                    comm_hedge = 0
                else:
                    exec_hedge = get_quote_price(kite, sym_hedge_put, 'SELL', exchange=OPT_EXCHANGE) 
                    exit_price_hedge_put = exec_hedge
                    hedge_pnl = QUANTITY * (exec_hedge - entry_price_hedge_put)
                    comm_hedge = commission(QUANTITY, entry_price_hedge_put, exec_hedge)
            
            total_leg_pnl = main_pnl + hedge_pnl - (comm_main + comm_hedge)
            final_realized_pnl += total_leg_pnl
            final_realized_main_pnl += (main_pnl - comm_main)
            realized_put_main_pnl = main_pnl - comm_main
            realized_put_hedge_pnl = hedge_pnl - comm_hedge
            realized_put_leg_pnl = total_leg_pnl
            
            print(f"    MAIN  | Entry: {entry_price_put_sold} | Exit: {exec_price}", flush=True)
            if HEDGELESS_MODE:
                print("    HEDGE | DISABLED", flush=True)
            else:
                print(f"    HEDGE | Entry: {entry_price_hedge_put} | Exit: {exec_hedge}", flush=True)
            print(f"    STATS | Net PnL: {total_leg_pnl:.2f} (Comm: {comm_main+comm_hedge:.2f})", flush=True)
            
            append_csv_row(TRADEBOOK_CSV_PATH, [get_now_str(), entry_put_strike, 'PE', initial_ep_price, entry_price_put_sold, exec_price, total_leg_pnl, final_realized_pnl, f'Close - Put_Side_{reason}'])
            flag_sell_put = 2 
            
            # --- TOTAL PROFIT CHANGE LOGIC ---
            if config['total_profit_change']:
                GLOBAL_PROFIT_TARGET = POST_LEG_CLOSE_PROFIT_TARGET
                print(f"[{get_now_str()}] Total Profit Change Active. New Global Target: {GLOBAL_PROFIT_TARGET}", flush=True)
            return True

        def close_call_side(reason, sl_price=None):
            nonlocal final_realized_pnl, final_realized_main_pnl, flag_sell_call, exit_price_call_sold, exit_price_hedge_call, realized_call_main_pnl, realized_call_hedge_pnl, realized_call_leg_pnl, GLOBAL_PROFIT_TARGET
            if flag_sell_call != 1: return True

            print(f"\n[{get_now_str()}] !!! CLOSING CALL SIDE | REASON: {reason} !!!", flush=True)
            if sl_price: print(f"    STOP PRICE: {sl_price:.2f}", flush=True)

            if LIVE_MODE:
                _cm = {token_entry_call: f"{OPT_EXCHANGE}:{sym_entry_call}"}
                if not HEDGELESS_MODE and token_hedge_call and sym_hedge_call:
                    _cm[token_hedge_call] = f"{OPT_EXCHANGE}:{sym_hedge_call}"
                tick_client.refresh_if_stale(kite, _cm, max_age=5.0, cooldown=0.0)

            with tick_lock: 
                curr_price = live_market_data.get(token_entry_call, 0)
                curr_hedge = live_market_data.get(token_hedge_call, 0)

            main_ok = place_order_with_retry(kite, sym_entry_call, QUANTITY, 'BUY', LIVE_MODE, exchange=OPT_EXCHANGE, current_ltp=curr_price, is_exit=True)
            if not main_ok:
                print(f"[{get_now_str()}] CRITICAL: CALL main exit FAILED for {sym_entry_call}. Keeping flag_sell_call=1 to retry!", flush=True)
                return False

            exec_price = get_quote_price(kite, sym_entry_call, 'BUY', exchange=OPT_EXCHANGE)
            exit_price_call_sold = exec_price 
            
            main_pnl = QUANTITY * (entry_price_call_sold - exec_price)
            comm_main = commission(QUANTITY, exec_price, entry_price_call_sold)

            if HEDGELESS_MODE:
                exec_hedge = 0
                exit_price_hedge_call = 0
                hedge_pnl = 0
                comm_hedge = 0
            else:
                hedge_ok = place_order_with_retry(kite, sym_hedge_call, QUANTITY, 'SELL', LIVE_MODE, exchange=OPT_EXCHANGE, current_ltp=curr_hedge, is_exit=True)
                if not hedge_ok:
                    print(f"[{get_now_str()}] WARNING: CALL hedge exit FAILED for {sym_hedge_call} (Main leg already exited @ {exec_price}).", flush=True)
                    exec_hedge = 0
                    exit_price_hedge_call = 0
                    hedge_pnl = 0
                    comm_hedge = 0
                else:
                    exec_hedge = get_quote_price(kite, sym_hedge_call, 'SELL', exchange=OPT_EXCHANGE)
                    exit_price_hedge_call = exec_hedge
                    hedge_pnl = QUANTITY * (exec_hedge - entry_price_hedge_call)
                    comm_hedge = commission(QUANTITY, entry_price_hedge_call, exec_hedge)
            
            total_leg_pnl = main_pnl + hedge_pnl - (comm_main + comm_hedge)
            final_realized_pnl += total_leg_pnl
            final_realized_main_pnl += (main_pnl - comm_main)
            realized_call_main_pnl = main_pnl - comm_main
            realized_call_hedge_pnl = hedge_pnl - comm_hedge
            realized_call_leg_pnl = total_leg_pnl
            
            print(f"    MAIN  | Entry: {entry_price_call_sold} | Exit: {exec_price}", flush=True)
            if HEDGELESS_MODE:
                print("    HEDGE | DISABLED", flush=True)
            else:
                print(f"    HEDGE | Entry: {entry_price_hedge_call} | Exit: {exec_hedge}", flush=True)
            print(f"    STATS | Net PnL: {total_leg_pnl:.2f} (Comm: {comm_main+comm_hedge:.2f})", flush=True)

            append_csv_row(TRADEBOOK_CSV_PATH, [get_now_str(), entry_call_strike, 'CE', initial_ec_price, entry_price_call_sold, exec_price, total_leg_pnl, final_realized_pnl, f'Close - Call_Side_{reason}'])
            flag_sell_call = 2

            # --- TOTAL PROFIT CHANGE LOGIC ---
            if config['total_profit_change']:
                GLOBAL_PROFIT_TARGET = POST_LEG_CLOSE_PROFIT_TARGET
                print(f"[{get_now_str()}] Total Profit Change Active. New Global Target: {GLOBAL_PROFIT_TARGET}", flush=True)
            return True

        def close_buy_legs(reason):
            nonlocal final_realized_pnl, final_realized_main_pnl, flag_buy_put, flag_buy_call, exit_price_put_bought, exit_price_call_bought
            all_ok = True

            if flag_buy_put == 1:
                if LIVE_MODE and token_buy_pe and sym_buy_pe:
                    tick_client.refresh_if_stale(kite, {token_buy_pe: f"{OPT_EXCHANGE}:{sym_buy_pe}"}, max_age=5.0, cooldown=0.0)
                with tick_lock: curr_bp = live_market_data.get(token_buy_pe, 0) if token_buy_pe else 0
                if place_order_with_retry(kite, sym_buy_pe, QUANTITY, 'SELL', LIVE_MODE, exchange=OPT_EXCHANGE, current_ltp=curr_bp, is_exit=True):
                    exec_price = get_quote_price(kite, sym_buy_pe, 'SELL', exchange=OPT_EXCHANGE)
                    exit_price_put_bought = exec_price 
                    
                    raw_pnl = QUANTITY * (exec_price - entry_price_put_bought)
                    comm = commission(QUANTITY, entry_price_put_bought, exec_price)
                    net = raw_pnl - comm
                    final_realized_pnl += net
                    final_realized_main_pnl += net 
                    
                    print(f"[{get_now_str()}] CLOSED BUY PUT | Entry: {entry_price_put_bought} | Exit: {exec_price} | PnL: {net:.2f}", flush=True)
                    append_csv_row(TRADEBOOK_CSV_PATH, [get_now_str(), buy_strike_pe, 'PE', initial_bp_price, entry_price_put_bought, exec_price, net, final_realized_pnl, f'Close - Put_Bought_{reason}'])
                    flag_buy_put = 2
                else:
                    print(f"[{get_now_str()}] CRITICAL: BUY PUT exit FAILED for {sym_buy_pe}. Keeping flag_buy_put=1 to retry!", flush=True)
                    all_ok = False

            if flag_buy_call == 1:
                if LIVE_MODE and token_buy_ce and sym_buy_ce:
                    tick_client.refresh_if_stale(kite, {token_buy_ce: f"{OPT_EXCHANGE}:{sym_buy_ce}"}, max_age=5.0, cooldown=0.0)
                with tick_lock: curr_bc = live_market_data.get(token_buy_ce, 0) if token_buy_ce else 0
                if place_order_with_retry(kite, sym_buy_ce, QUANTITY, 'SELL', LIVE_MODE, exchange=OPT_EXCHANGE, current_ltp=curr_bc, is_exit=True):
                    exec_price = get_quote_price(kite, sym_buy_ce, 'SELL', exchange=OPT_EXCHANGE)
                    exit_price_call_bought = exec_price 
                    
                    raw_pnl = QUANTITY * (exec_price - entry_price_call_bought)
                    comm = commission(QUANTITY, entry_price_call_bought, exec_price)
                    net = raw_pnl - comm
                    final_realized_pnl += net
                    final_realized_main_pnl += net
                    
                    print(f"[{get_now_str()}] CLOSED BUY CALL | Entry: {entry_price_call_bought} | Exit: {exec_price} | PnL: {net:.2f}", flush=True)
                    append_csv_row(TRADEBOOK_CSV_PATH, [get_now_str(), buy_strike_ce, 'CE', initial_bc_price, entry_price_call_bought, exec_price, net, final_realized_pnl, f'Close - Call_Bought_{reason}'])
                    flag_buy_call = 2
                else:
                    print(f"[{get_now_str()}] CRITICAL: BUY CALL exit FAILED for {sym_buy_ce}. Keeping flag_buy_call=1 to retry!", flush=True)
                    all_ok = False
            return all_ok

        def close_all_positions(reason):
            print(f"\n[{get_now_str()}] !!! GLOBAL EXIT TRIGGERED: {reason} !!!", flush=True)
            p_ok = close_put_side(reason)
            c_ok = close_call_side(reason)
            b_ok = close_buy_legs(reason)
            return p_ok and c_ok and b_ok

        print(f"[{get_now_str()}] Starting Main Loop (Monitoring Interval: {MONITORING_INTERVAL_SECONDS}s | Exact Boundary Mode)...", flush=True)
        while True:
            is_exit_time, boundary_dt, capture_dt, mon_due, min_due, last_boundary_ts = wait_for_next_boundary(
                MONITORING_INTERVAL_SECONDS, config['exit'], last_boundary_ts
            )

            # Refresh any stale WebSocket ticks via REST before boundary snapshot (0ms no-op when fresh)
            stale_map = {}
            if flag_sell_put != 2 and token_entry_put and sym_entry_put:
                stale_map[token_entry_put] = f"{OPT_EXCHANGE}:{sym_entry_put}"
                if not HEDGELESS_MODE and token_hedge_put and sym_hedge_put:
                    stale_map[token_hedge_put] = f"{OPT_EXCHANGE}:{sym_hedge_put}"
            if flag_sell_call != 2 and token_entry_call and sym_entry_call:
                stale_map[token_entry_call] = f"{OPT_EXCHANGE}:{sym_entry_call}"
                if not HEDGELESS_MODE and token_hedge_call and sym_hedge_call:
                    stale_map[token_hedge_call] = f"{OPT_EXCHANGE}:{sym_hedge_call}"
            if use_buy_legs:
                if flag_buy_put != 2 and token_buy_pe and sym_buy_pe:
                    stale_map[token_buy_pe] = f"{OPT_EXCHANGE}:{sym_buy_pe}"
                if flag_buy_call != 2 and token_buy_ce and sym_buy_ce:
                    stale_map[token_buy_ce] = f"{OPT_EXCHANGE}:{sym_buy_ce}"
            if INDEX_BASED_ENTRY and token_spot_index:
                stale_map[token_spot_index] = spot_sym_full
            if stale_map:
                tick_client.refresh_if_stale(kite, stale_map, max_age=20.0, cooldown=10.0)

            # Immediately snapshot prices under lock BEFORE any checks/logging
            with tick_lock:
                ltp_put = live_market_data.get(token_entry_put, 0)
                ltp_call = live_market_data.get(token_entry_call, 0)
                ltp_hedge_put = live_market_data.get(token_hedge_put, 0)
                ltp_hedge_call = live_market_data.get(token_hedge_call, 0)
                ltp_buy_put = live_market_data.get(token_buy_pe, 0) if token_buy_pe else 0
                ltp_buy_call = live_market_data.get(token_buy_ce, 0) if token_buy_ce else 0
                ltp_index = live_market_data.get(token_spot_index, 0) if (INDEX_BASED_ENTRY and token_spot_index) else 0

            now = boundary_dt

            if is_exit_time:
                if close_all_positions("Time_Exit"):
                    break
                print(f"[{get_now_str()}] [RETRY] One or more legs still open after Time_Exit. Retrying in 1s...", flush=True)
                time.sleep(1)
                continue

            current_second_marker = (now.minute, now.second)
            is_monitoring_tick = mon_due and (current_second_marker != last_monitored_marker)
            is_minute_tick = min_due and (now.minute != last_pnl_print_minute)

            if not is_monitoring_tick and not is_minute_tick:
                continue

            if is_monitoring_tick:
                last_monitored_marker = current_second_marker
            if is_minute_tick:
                last_pnl_print_minute = now.minute
                
            if ltp_put == 0 or ltp_call == 0: continue
            risk_checks_enabled = now.hour > config.get('skip_till_hour', 8)
            position_opened_this_tick = False
            position_stopped_this_tick = False
            
            # --- ENTRIES ---
            if INDEX_BASED_ENTRY:
                if ltp_index == 0:
                    if now.minute != last_print_minute:
                        print(f"[{get_now_str()}] Index Based Entry | WARNING: index LTP is 0 (WebSocket not ticked yet?). Skipping entry checks this iteration.", flush=True)
                    put_entry_condition  = False
                    call_entry_condition = False
                else:
                    put_entry_condition  = ltp_index > index_entry_threshold_put   # Index broke above PUT threshold
                    call_entry_condition = ltp_index < index_entry_threshold_call  # Index broke below CALL threshold
            else:
                put_entry_condition  = ltp_put  < threshold_put
                call_entry_condition = ltp_call < threshold_call

            if put_entry_condition and flag_sell_put == 0:
                if INDEX_BASED_ENTRY:
                    print(f"\n[{get_now_str()}] >>> ENTRY PUT SIDE [INDEX-BASED] | Index LTP: {ltp_index:.2f} > Index Threshold: {index_entry_threshold_put:.2f}", flush=True)
                else:
                    print(f"\n[{get_now_str()}] >>> ENTRY PUT SIDE | LTP: {ltp_put} < Thresh: {threshold_put:.2f}", flush=True)
                hedge_ok_put = True
                if HEDGELESS_MODE:
                    entry_price_hedge_put = 0
                else:
                    hedge_ok_put = place_order_with_retry(kite, sym_hedge_put, QUANTITY, 'BUY', LIVE_MODE, exchange=OPT_EXCHANGE, current_ltp=ltp_hedge_put)
                    if hedge_ok_put:
                        entry_price_hedge_put = get_quote_price(kite, sym_hedge_put, 'BUY', exchange=OPT_EXCHANGE)
                        time.sleep(0.05)
                    else:
                        print(f"[{get_now_str()}] ENTRY ABORTED (PUT): Hedge BUY failed for {sym_hedge_put}. Skipping naked short SELL.", flush=True)

                if hedge_ok_put:
                    sell_ok_put = place_order_with_retry(kite, sym_entry_put, QUANTITY, 'SELL', LIVE_MODE, exchange=OPT_EXCHANGE, current_ltp=ltp_put)
                    if sell_ok_put:
                        entry_price_put_sold = get_quote_price(kite, sym_entry_put, 'SELL', exchange=OPT_EXCHANGE)
                        flag_sell_put = 1
                        position_opened_this_tick = True
                        if INDEX_BASED_ENTRY:
                            stop_put = entry_price_put_sold * (1 + stop_percent * 0.01)
                            print(f"[{get_now_str()}] [INDEX_BASED_ENTRY] PUT stop recomputed from fill price | Fill: {entry_price_put_sold} | Stop: {stop_put:.2f} ({stop_percent}%)", flush=True)
                        print(f"[{get_now_str()}] OPENED PUT SIDE | Main: {entry_price_put_sold} | Hedge: {'DISABLED' if HEDGELESS_MODE else entry_price_hedge_put} | Stop: {stop_put:.2f}", flush=True)
                        append_csv_row(TRADEBOOK_CSV_PATH, [get_now_str(), entry_put_strike, 'PE', initial_ep_price, entry_price_put_sold, 0, 0, final_realized_pnl, 'Open - Put_Sold'])
                    else:
                        print(f"[{get_now_str()}] ENTRY FAILED (PUT): Main SELL failed for {sym_entry_put}. Keeping flag_sell_put=0.", flush=True)
                        if not HEDGELESS_MODE:
                            print(f"[{get_now_str()}] Unwinding orphan PUT hedge {sym_hedge_put}...", flush=True)
                            place_order_with_retry(kite, sym_hedge_put, QUANTITY, 'SELL', LIVE_MODE, exchange=OPT_EXCHANGE, current_ltp=ltp_hedge_put, is_exit=True)
                
            if call_entry_condition and flag_sell_call == 0:
                if INDEX_BASED_ENTRY:
                    print(f"\n[{get_now_str()}] >>> ENTRY CALL SIDE [INDEX-BASED] | Index LTP: {ltp_index:.2f} < Index Threshold: {index_entry_threshold_call:.2f}", flush=True)
                else:
                    print(f"\n[{get_now_str()}] >>> ENTRY CALL SIDE | LTP: {ltp_call} < Thresh: {threshold_call:.2f}", flush=True)
                hedge_ok_call = True
                if HEDGELESS_MODE:
                    entry_price_hedge_call = 0
                else:
                    hedge_ok_call = place_order_with_retry(kite, sym_hedge_call, QUANTITY, 'BUY', LIVE_MODE, exchange=OPT_EXCHANGE, current_ltp=ltp_hedge_call)
                    if hedge_ok_call:
                        entry_price_hedge_call = get_quote_price(kite, sym_hedge_call, 'BUY', exchange=OPT_EXCHANGE)
                        time.sleep(0.05)
                    else:
                        print(f"[{get_now_str()}] ENTRY ABORTED (CALL): Hedge BUY failed for {sym_hedge_call}. Skipping naked short SELL.", flush=True)

                if hedge_ok_call:
                    sell_ok_call = place_order_with_retry(kite, sym_entry_call, QUANTITY, 'SELL', LIVE_MODE, exchange=OPT_EXCHANGE, current_ltp=ltp_call)
                    if sell_ok_call:
                        entry_price_call_sold = get_quote_price(kite, sym_entry_call, 'SELL', exchange=OPT_EXCHANGE)
                        flag_sell_call = 1
                        position_opened_this_tick = True
                        if INDEX_BASED_ENTRY:
                            stop_call = entry_price_call_sold * (1 + stop_percent * 0.01)
                            print(f"[{get_now_str()}] [INDEX_BASED_ENTRY] CALL stop recomputed from fill price | Fill: {entry_price_call_sold} | Stop: {stop_call:.2f} ({stop_percent}%)", flush=True)
                        print(f"[{get_now_str()}] OPENED CALL SIDE | Main: {entry_price_call_sold} | Hedge: {'DISABLED' if HEDGELESS_MODE else entry_price_hedge_call} | Stop: {stop_call:.2f}", flush=True)
                        append_csv_row(TRADEBOOK_CSV_PATH, [get_now_str(), entry_call_strike, 'CE', initial_ec_price, entry_price_call_sold, 0, 0, final_realized_pnl, 'Open - Call_Sold'])
                    else:
                        print(f"[{get_now_str()}] ENTRY FAILED (CALL): Main SELL failed for {sym_entry_call}. Keeping flag_sell_call=0.", flush=True)
                        if not HEDGELESS_MODE:
                            print(f"[{get_now_str()}] Unwinding orphan CALL hedge {sym_hedge_call}...", flush=True)
                            place_order_with_retry(kite, sym_hedge_call, QUANTITY, 'SELL', LIVE_MODE, exchange=OPT_EXCHANGE, current_ltp=ltp_hedge_call, is_exit=True)

            # --- BUYS ---
            if use_buy_legs:
                if flag_buy_put == 0 and ltp_buy_put >= (2 * initial_bp_price):
                    print(f"\n[{get_now_str()}] >>> ENTRY BUY PUT | LTP: {ltp_buy_put} >= Trigger: {2 * initial_bp_price:.2f}", flush=True)
                    if place_order_with_retry(kite, sym_buy_pe, QUANTITY, 'BUY', LIVE_MODE, exchange=OPT_EXCHANGE, current_ltp=ltp_buy_put):
                        entry_price_put_bought = get_quote_price(kite, sym_buy_pe, 'BUY', exchange=OPT_EXCHANGE)
                        flag_buy_put = 1
                        position_opened_this_tick = True
                        print(f"[{get_now_str()}] OPENED BUY PUT | Entry: {entry_price_put_bought}", flush=True)
                        append_csv_row(TRADEBOOK_CSV_PATH, [get_now_str(), buy_strike_pe, 'PE', initial_bp_price, entry_price_put_bought, 0, 0, final_realized_pnl, 'Open - Put_Bought'])
                    else:
                        print(f"[{get_now_str()}] ENTRY FAILED (BUY PUT): Order failed for {sym_buy_pe}. Keeping flag_buy_put=0.", flush=True)
                
                if flag_buy_call == 0 and ltp_buy_call >= (2 * initial_bc_price):
                    print(f"\n[{get_now_str()}] >>> ENTRY BUY CALL | LTP: {ltp_buy_call} >= Trigger: {2 * initial_bc_price:.2f}", flush=True)
                    if place_order_with_retry(kite, sym_buy_ce, QUANTITY, 'BUY', LIVE_MODE, exchange=OPT_EXCHANGE, current_ltp=ltp_buy_call):
                        entry_price_call_bought = get_quote_price(kite, sym_buy_ce, 'BUY', exchange=OPT_EXCHANGE)
                        flag_buy_call = 1
                        position_opened_this_tick = True
                        print(f"[{get_now_str()}] OPENED BUY CALL | Entry: {entry_price_call_bought}", flush=True)
                        append_csv_row(TRADEBOOK_CSV_PATH, [get_now_str(), buy_strike_ce, 'CE', initial_bc_price, entry_price_call_bought, 0, 0, final_realized_pnl, 'Open - Call_Bought'])
                    else:
                        print(f"[{get_now_str()}] ENTRY FAILED (BUY CALL): Order failed for {sym_buy_ce}. Keeping flag_buy_call=0.", flush=True)

            # --- PNL CALCULATION ---
            pnl_sp = (QUANTITY * (entry_price_put_sold - ltp_put)) if flag_sell_put == 1 else 0
            pnl_sc = (QUANTITY * (entry_price_call_sold - ltp_call)) if flag_sell_call == 1 else 0
            pnl_hp = (QUANTITY * (ltp_hedge_put - entry_price_hedge_put)) if flag_sell_put == 1 and not HEDGELESS_MODE else 0
            pnl_hc = (QUANTITY * (ltp_hedge_call - entry_price_hedge_call)) if flag_sell_call == 1 and not HEDGELESS_MODE else 0
            pnl_bp = (QUANTITY * (ltp_buy_put - entry_price_put_bought)) if flag_buy_put == 1 else 0
            pnl_bc = (QUANTITY * (ltp_buy_call - entry_price_call_bought)) if flag_buy_call == 1 else 0
            
            comm_curr = 0
            if flag_sell_put == 1:
                comm_curr += commission(QUANTITY, ltp_put, entry_price_put_sold) 
                if not HEDGELESS_MODE:
                    comm_curr += commission(QUANTITY, entry_price_hedge_put, ltp_hedge_put) 
            if flag_sell_call == 1:
                comm_curr += commission(QUANTITY, ltp_call, entry_price_call_sold)
                if not HEDGELESS_MODE:
                    comm_curr += commission(QUANTITY, entry_price_hedge_call, ltp_hedge_call)
            if flag_buy_put == 1: comm_curr += commission(QUANTITY, entry_price_put_bought, ltp_buy_put)
            if flag_buy_call == 1: comm_curr += commission(QUANTITY, entry_price_call_bought, ltp_buy_call)
            
            gross_pnl = pnl_sp + pnl_sc + pnl_hp + pnl_hc + pnl_bp + pnl_bc
            current_net_pnl = gross_pnl - comm_curr
            total_net_pnl = current_net_pnl + final_realized_pnl

            if (
                not position_opened_this_tick
                and skip_checking_till_hour_loss_bypass > 0
                and not risk_checks_enabled
                and total_net_pnl <= -(GLOBAL_MAX_LOSS * skip_checking_till_hour_loss_bypass)
            ):
                bypass_loss_limit = -(GLOBAL_MAX_LOSS * skip_checking_till_hour_loss_bypass)
                print(f"!!! SKIP-HOUR LOSS BYPASS TRIGGERED: Net PnL {total_net_pnl:.2f} <= {bypass_loss_limit:.2f} while normal risk checks are skipped !!!", flush=True)
                if close_all_positions(f"Skip_Hour_Loss_Bypass_({total_net_pnl:.2f})"):
                    break
                time.sleep(1)
                continue
            
            # --- MINUTE LOG (Runs at exact :00.000s) ---
            if is_minute_tick or (now.minute != last_print_minute and now.second == 0):
                cap_ms = capture_dt.strftime('%H:%M:%S.%f')[:-3]
                print(f"\n[STATUS {now.strftime('%H:%M:%S')} | Capture: {cap_ms}] Net PnL: {round(current_net_pnl + final_realized_pnl, 2)} (Gross: {round(gross_pnl + final_realized_pnl, 2)} - Comm: {round(comm_curr, 2)})", flush=True)
                print(f"STRIKES    | PUT: {entry_put_strike} PE ({sym_entry_put}) | CALL: {entry_call_strike} CE ({sym_entry_call})" + (f" | HEDGE PE: {hedge_put_strike} | HEDGE CE: {hedge_call_strike}" if not HEDGELESS_MODE else " | HEDGES: DISABLED") + (f" | BUY PE: {buy_strike_pe} | BUY CE: {buy_strike_ce}" if use_buy_legs else ""), flush=True)
                print(f"RISK INFO  | Put Thresh: {threshold_put:.2f} | Put Stop: {stop_put:.2f} | Call Thresh: {threshold_call:.2f} | Call Stop: {stop_call:.2f} | Global Stop: {-GLOBAL_MAX_LOSS:.2f} | Stops Active: {'YES' if risk_checks_enabled else 'NO (SKIPPED)'}", flush=True)
                if INDEX_BASED_ENTRY:
                    print(f"INDEX ENTRY | Index LTP: {ltp_index:.2f} | PUT thresh (>): {index_entry_threshold_put:.2f} | CALL thresh (<): {index_entry_threshold_call:.2f} | PUT cond: {put_entry_condition} | CALL cond: {call_entry_condition}", flush=True)
                
                if flag_sell_put == 1:
                    status_p = 'OPEN'
                    put_leg_pnl = pnl_sp + pnl_hp
                    put_main_pnl = pnl_sp
                    put_hedge_pnl = pnl_hp
                    put_main_price_label, put_main_price = 'LTP', ltp_put
                    put_hedge_price_label, put_hedge_price = 'LTP', ltp_hedge_put
                    put_main_exit_price, put_hedge_exit_price = 0, 0
                elif flag_sell_put == 2:
                    status_p = 'CLOSED'
                    put_leg_pnl = realized_put_leg_pnl
                    put_main_pnl = realized_put_main_pnl
                    put_hedge_pnl = realized_put_hedge_pnl
                    put_main_price_label, put_main_price = 'LTP', ltp_put
                    put_hedge_price_label, put_hedge_price = 'LTP', ltp_hedge_put
                    put_main_exit_price, put_hedge_exit_price = exit_price_put_sold, exit_price_hedge_put
                else:
                    status_p = 'WAIT'
                    put_leg_pnl = 0
                    put_main_pnl = 0
                    put_hedge_pnl = 0
                    put_main_price_label, put_main_price = 'LTP', ltp_put
                    put_hedge_price_label, put_hedge_price = 'LTP', ltp_hedge_put
                    put_main_exit_price, put_hedge_exit_price = 0, 0
                print(f"PUT SIDE  | Status: {status_p:<6} | Net Leg PnL: {round(put_leg_pnl, 2)}", flush=True)
                print(f"  > Main  | {put_main_price_label}: {put_main_price:<6} | Entry: {entry_price_put_sold:<6} | Exit: {put_main_exit_price:<6} | PnL: {round(put_main_pnl, 2)}", flush=True)
                print(f"  > Hedge | {put_hedge_price_label}: {put_hedge_price:<6} | Entry: {entry_price_hedge_put:<6} | Exit: {put_hedge_exit_price:<6} | PnL: {round(put_hedge_pnl, 2)}", flush=True)

                if flag_sell_call == 1:
                    status_c = 'OPEN'
                    call_leg_pnl = pnl_sc + pnl_hc
                    call_main_pnl = pnl_sc
                    call_hedge_pnl = pnl_hc
                    call_main_price_label, call_main_price = 'LTP', ltp_call
                    call_hedge_price_label, call_hedge_price = 'LTP', ltp_hedge_call
                    call_main_exit_price, call_hedge_exit_price = 0, 0
                elif flag_sell_call == 2:
                    status_c = 'CLOSED'
                    call_leg_pnl = realized_call_leg_pnl
                    call_main_pnl = realized_call_main_pnl
                    call_hedge_pnl = realized_call_hedge_pnl
                    call_main_price_label, call_main_price = 'LTP', ltp_call
                    call_hedge_price_label, call_hedge_price = 'LTP', ltp_hedge_call
                    call_main_exit_price, call_hedge_exit_price = exit_price_call_sold, exit_price_hedge_call
                else:
                    status_c = 'WAIT'
                    call_leg_pnl = 0
                    call_main_pnl = 0
                    call_hedge_pnl = 0
                    call_main_price_label, call_main_price = 'LTP', ltp_call
                    call_hedge_price_label, call_hedge_price = 'LTP', ltp_hedge_call
                    call_main_exit_price, call_hedge_exit_price = 0, 0
                print(f"CALL SIDE | Status: {status_c:<6} | Net Leg PnL: {round(call_leg_pnl, 2)}", flush=True)
                print(f"  > Main  | {call_main_price_label}: {call_main_price:<6} | Entry: {entry_price_call_sold:<6} | Exit: {call_main_exit_price:<6} | PnL: {round(call_main_pnl, 2)}", flush=True)
                print(f"  > Hedge | {call_hedge_price_label}: {call_hedge_price:<6} | Entry: {entry_price_hedge_call:<6} | Exit: {call_hedge_exit_price:<6} | PnL: {round(call_hedge_pnl, 2)}", flush=True)
                
                if use_buy_legs:
                    print(f"BUY PE    | LTP: {ltp_buy_put:<6} | Trigger: {(2 * initial_bp_price):<6.2f} | Entry: {entry_price_put_bought:<6} | PnL: {round(pnl_bp, 2)}", flush=True)
                    print(f"BUY CE    | LTP: {ltp_buy_call:<6} | Trigger: {(2 * initial_bc_price):<6.2f} | Entry: {entry_price_call_bought:<6} | PnL: {round(pnl_bc, 2)}", flush=True)
                last_print_minute = now.minute
                trim_memory()

            # --- STOP LOSS CHECKS ---
            if risk_checks_enabled and flag_sell_put == 1 and ltp_put >= stop_put:
                print(f"!!! STOP LOSS TRIGGERED: PUT SIDE ({ltp_put} >= {stop_put:.2f}) !!!", flush=True)
                if close_put_side("SL_Put", sl_price=stop_put):
                    position_stopped_this_tick = True
                
            if risk_checks_enabled and flag_sell_call == 1 and ltp_call >= stop_call:
                print(f"!!! STOP LOSS TRIGGERED: CALL SIDE ({ltp_call} >= {stop_call:.2f}) !!!", flush=True)
                if close_call_side("SL_Call", sl_price=stop_call):
                    position_stopped_this_tick = True

            # Re-calculate open pnl
            pnl_sp = (QUANTITY * (entry_price_put_sold - ltp_put)) if flag_sell_put == 1 else 0
            pnl_sc = (QUANTITY * (entry_price_call_sold - ltp_call)) if flag_sell_call == 1 else 0
            pnl_bp = (QUANTITY * (ltp_buy_put - entry_price_put_bought)) if flag_buy_put == 1 else 0
            pnl_bc = (QUANTITY * (ltp_buy_call - entry_price_call_bought)) if flag_buy_call == 1 else 0
            
            # --- GLOBAL TARGET CHECKS (MAIN STRIKES ONLY) ---
            open_main_gross = pnl_sp + pnl_sc + pnl_bp + pnl_bc
            
            open_main_comm = 0
            if flag_sell_put == 1: open_main_comm += commission(QUANTITY, ltp_put, entry_price_put_sold)
            if flag_sell_call == 1: open_main_comm += commission(QUANTITY, ltp_call, entry_price_call_sold)
            if flag_buy_put == 1: open_main_comm += commission(QUANTITY, entry_price_put_bought, ltp_buy_put)
            if flag_buy_call == 1: open_main_comm += commission(QUANTITY, entry_price_call_bought, ltp_buy_call)
            
            net_main_total = (open_main_gross - open_main_comm) + final_realized_main_pnl
            
            # Defer global stop/target check if a position was opened or stopped on this tick
            if position_opened_this_tick or position_stopped_this_tick:
                action_reasons = []
                if position_opened_this_tick: action_reasons.append("opened")
                if position_stopped_this_tick: action_reasons.append("stopped")
                print(f"[{get_now_str()}] Position {' & '.join(action_reasons)} this tick. Deferring global stop/target check to next tick.", flush=True)
                continue

            if risk_checks_enabled and (net_main_total > GLOBAL_PROFIT_TARGET or net_main_total < -GLOBAL_MAX_LOSS):
                if close_all_positions(f"Global_Target_({net_main_total:.2f})"):
                    break
                time.sleep(1)

        # 8. End of Day Cleanup
        if tick_client:
            tick_client.stop()
        
        print(f"\n{'='*30}", flush=True)
        print(f"FINAL DAY PNL: {final_realized_pnl:.2f}", flush=True)
        print(f"{'='*30}\n", flush=True)
        
        print("Tradebook Saved to CSV.", flush=True)
        
        file_exists = os.path.exists(DAILY_PNL_CSV_PATH)
        pnl_row = [
            get_now_str(), entry_call_strike, entry_put_strike, buy_strike_ce, buy_strike_pe, 
            entry_price_call_sold, entry_price_put_sold, entry_price_call_bought, entry_price_put_bought, 
            exit_price_call_sold, exit_price_put_sold, exit_price_call_bought, exit_price_put_bought, 
            final_realized_pnl
        ]
        if not file_exists or os.path.getsize(DAILY_PNL_CSV_PATH) == 0:
            append_csv_row(DAILY_PNL_CSV_PATH, [
                'timestamp', 'entry_call_strike', 'entry_put_strike', 'buy_strike_ce', 'buy_strike_pe',
                'entry_price_call_sold', 'entry_price_put_sold', 'entry_price_call_bought', 'entry_price_put_bought',
                'exit_price_call_sold', 'exit_price_put_sold', 'exit_price_call_bought', 'exit_price_put_bought',
                'final_realized_pnl'
            ])
        append_csv_row(DAILY_PNL_CSV_PATH, pnl_row)
        print("Daily Process Finished Successfully.", flush=True)
        print_next_day_config_summary(header_title="NEXT TRADING DAY CONFIG")

    except Exception as e:
        if tick_client:
            try:
                tick_client.stop()
            except Exception:
                pass
        print(f"\nCRITICAL PROCESS CRASH: {e}", flush=True)
        import traceback
        traceback.print_exc()
        try:
            input("Press Enter to Exit Process...")
        except: pass

        
# ==============================================================================
# 5. PHOENIX SUPERVISOR (Pipe Proxy for IDLE Support + Safety Block)
# ==============================================================================
if __name__ == "__main__":
    
    # 1. AM I THE WORKER?
    if len(sys.argv) > 1 and sys.argv[1] == "--worker":
        run_trading_process()
        
    # 2. I AM THE SUPERVISOR
    else:
        worker_process = None
        now_ist = datetime.now(IST)
        next_trading_dt, upcoming_day_config = get_next_trading_day_info(now_ist)
        upcoming_live_mode = 'LIVE TRADING (REAL MONEY)' if upcoming_day_config.get('live_mode', 0) else 'PAPER TRADING (SIMULATION)'
        print(f"Supervisor Active. Waiting for {TOKEN_SWAP_TIME} to start...", flush=True)
        swap_h, swap_m = map(int, TOKEN_SWAP_TIME.split(':'))
        if (now_ist.hour, now_ist.minute) >= (15, 30) or (now_ist.hour, now_ist.minute) < (swap_h, swap_m) or now_ist.weekday() in [5, 6]:
            print_next_day_config_summary(header_title="ACTIVE CONFIG FOR NEXT SESSION")
        else:
            print(f"Next Trading Day Mode ({next_trading_dt.strftime('%Y-%m-%d')} | {next_trading_dt.strftime('%A')}): {upcoming_live_mode}", flush=True)
        
        try:
            while True:
                # Check Start Time
                if datetime.now().strftime("%H:%M") == TOKEN_SWAP_TIME:
                    
                    # Weekend Check
                    if datetime.now().weekday() in [5, 6]:
                        print(f"Today is Weekend. Skipping.", flush=True)
                        time.sleep(70)
                        continue

                    print(f"\n{'*'*40}", flush=True)
                    print(f"LAUNCHING DAILY TRADING WORKER: {datetime.now().date()}", flush=True)
                    launch_day_config = get_day_config_for_day_index(datetime.now().weekday())
                    launch_live_mode = 'LIVE TRADING (REAL MONEY)' if launch_day_config.get('live_mode', 0) else 'PAPER TRADING (SIMULATION)'
                    print(f"DAY LIVE MODE: {launch_live_mode}", flush=True)
                    print(f"{'*'*40}\n", flush=True)

                    try:
                        # START WORKER WITH PIPE
                        worker_process = subprocess.Popen(
                            [sys.executable, __file__, "--worker"],
                            stdout=subprocess.PIPE,
                            stderr=subprocess.STDOUT,
                            text=True,
                            bufsize=1
                        )

                        # PROXY LOOP: READ FROM WORKER -> PRINT TO IDLE
                        for line in worker_process.stdout:
                            print(line, end='', flush=True)
                        
                        # Wait for clean exit
                        worker_process.wait()

                    except Exception as e:
                        print(f"Worker Crash/Interruption: {e}", flush=True)
                    
                    print(f"\nWorker Finished. Supervisor sleeping until tomorrow.", flush=True)
                    worker_process = None # Reset handle
                    time.sleep(70) 
                
                time.sleep(30)

        except KeyboardInterrupt:
            print("\nSupervisor stopping by User Request (Ctrl+C).", flush=True)
        
        finally:
            # SAFETY BLOCK: KILL ORPHAN WORKER IF IDLE RESTARTS
            if worker_process and worker_process.poll() is None:
                print("\n[SAFETY] Killing background Worker process...", flush=True)
                try:
                    worker_process.terminate()
                    worker_process.wait(timeout=5)
                except:
                    worker_process.kill()
                print("[SAFETY] Worker terminated.", flush=True)
