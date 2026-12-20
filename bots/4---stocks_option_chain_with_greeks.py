import csv
import gc
import os
import re
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import traceback
from collections import defaultdict
from dataclasses import dataclass
from datetime import date, datetime, time as dt_time, timedelta
from typing import Callable, Dict, Iterable, List, Optional, Sequence, Tuple
from urllib.request import Request, urlopen

from bs4 import BeautifulSoup
from concurrent.futures import ThreadPoolExecutor, as_completed
from kiteconnect import KiteConnect


BASE_DIR = os.path.dirname(os.path.abspath(__file__))
COMMON_DIR = os.path.abspath(os.path.join(BASE_DIR, '..', 'common'))

AUTH_PATH = '/app/config/auth.txt'
PARQUET_OUTPUT_ROOT = '/app/data/stock_options_data'
DATA_ROOT = PARQUET_OUTPUT_ROOT
LIVE_TMP_ROOT = os.environ.get('STOCK_OPTIONS_LIVE_TMP_DIR') or '/app/data/_stock_options_live_tmp'
LOG_DIR_ROOT = '/app/data/logs/stock_options_chain'

SYMBOL_CSV_PATH = '/app/data/fo_mktlots.csv'
LOT_SIZE_CSV_PATH = '/app/data/Symbols_lot_size.csv'
INSTRUMENT_CACHE_PATH = '/app/data/instrument_list.csv'
MARGIN_PAGE_URL = 'https://zerodha.com/margin-calculator/Futures/'
MARGIN_PAGE_USER_AGENT = (
    'Mozilla/5.0 (Windows NT 10.0; Win64; x64) '
    'AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36'
)
OPTION_EXCHANGE = 'NFO'
OPTION_SEGMENT = 'NFO-OPT'
SPOT_EXCHANGE = 'NSE'
HEADER = [
    'Expiry date',
    'Date',
    'OI-Call',
    'Volume Call',
    'Buy Call',
    'Sell Call',
    'Strike',
    'Buy Put',
    'Sell Put',
    'Volume Put',
    'OI-Put',
    'Underlying Price',
]
BLACKLIST = {'BANKNIFTY', 'NIFTY'}
INDEX_SPOT_SYMBOLS = {
    'FINNIFTY': 'NSE:NIFTY FIN SERVICE',
    'MIDCPNIFTY': 'NSE:NIFTY MID SELECT',
    'NIFTYFPI': 'NSE:NIFTY FPI 150',
    'NIFTYNXT50': 'NSE:NIFTY NEXT 50',
}
POLL_INTERVAL_MINUTES = 15
PREP_START_TIME = dt_time(9, 0)
MARKET_OPEN_TIME = dt_time(9, 15)
LAST_COLLECTION_SLOT = dt_time(15, 45)
LAST_SLOT_TRIGGER_TIME = dt_time(15, 44, 45)
COLLECTION_OFFSET_SECONDS = 20
COLLECTION_GRACE_SECONDS = 20
RETRY_DELAY_SECONDS = 30

INITIAL_QUOTE_CHUNK_SIZE = 250
MIN_QUOTE_CHUNK_SIZE = 100
QUOTE_REQUEST_INTERVAL_SECONDS = 1.05
QUOTE_FETCH_MAX_ATTEMPTS = 10
QUOTE_FETCH_RETRY_DELAYS_SECONDS = (5, 10, 15, 20, 30, 30, 30, 30, 30)

# Yield around every :00 mark so priority index bots (bot1-bot3) get uncontested Kite bandwidth
MINUTE_YIELD_ENABLED = True
MINUTE_YIELD_START_SECOND = 59
MINUTE_YIELD_END_SECOND = 4

MAX_EXPIRIES_PER_SYMBOL = 3
MAX_BOOK_WORKERS = max(4, min(16, (os.cpu_count() or 8)))
EOD_MERGE_WORKERS = 2

_LOG_LOCK = threading.Lock()
_LOG_FILENAME = 'stocks_option_chain.log'
_FILE_LOGGING_ENABLED = True

_RATE_LIMIT_LOCK = threading.Lock()
_rate_limit_day: Optional[date] = None
_rate_limit_hits_today = 0
_rate_limit_slots_today: List[str] = []
_rate_limit_events_today: List[str] = []
_RATE_LIMIT_EVENT_CAP = 25

# Compact quote tuple indices: (oi, volume, sell_depth_price, buy_depth_price, last_price)
Q_OI = 0
Q_VOLUME = 1
Q_SELL = 2
Q_BUY = 3
Q_LTP = 4


@dataclass(frozen=True, slots=True)
class StrikePair:
    strike: float
    call_symbol: str
    put_symbol: str


@dataclass(frozen=True, slots=True)
class OptionBook:
    symbol: str
    expiry_date: date
    expiry_text: str
    spot_symbol: str
    output_path: str
    parquet_path: str
    pairs: Tuple[StrikePair, ...]


@dataclass(slots=True)
class MarketState:
    kite: KiteConnect
    trading_day: date
    quote_symbols: Tuple[str, ...]
    books: Tuple[OptionBook, ...]


def _append_file_log(lines: Sequence[str]) -> None:
    if not _FILE_LOGGING_ENABLED or not lines:
        return
    day_str = datetime.now().strftime('%Y-%m-%d')
    payload = '\n'.join(lines) + '\n'
    for attempt in range(3):
        try:
            day_dir = os.path.join(LOG_DIR_ROOT, day_str)
            os.makedirs(day_dir, exist_ok=True)
            log_path = os.path.join(day_dir, _LOG_FILENAME)
            with open(log_path, 'a', encoding='utf-8') as fh:
                fh.write(payload)
            return
        except OSError:
            if attempt < 2:
                time.sleep(0.05 * (attempt + 1))
    try:
        fb_dir = os.path.join(tempfile.gettempdir(), 'stock_options_chain_logs', day_str)
        os.makedirs(fb_dir, exist_ok=True)
        with open(os.path.join(fb_dir, _LOG_FILENAME), 'a', encoding='utf-8') as fh:
            fh.write(payload)
    except OSError:
        pass


def log(message: str, *, level: str = 'INFO', console: bool = True) -> None:
    ts = f'{datetime.now():%Y-%m-%d %H:%M:%S}'
    console_line = f'[{ts}] {message}'
    file_line = f'[{ts}] [{level}] {message}'
    with _LOG_LOCK:
        if console:
            print(console_line, flush=True)
        _append_file_log([file_line])


def log_exception(context: str, exc: BaseException, *, level: str = 'ERROR', console: bool = True) -> None:
    ts = f'{datetime.now():%Y-%m-%d %H:%M:%S}'
    tb = traceback.format_exc().rstrip()
    summary = f'{context}: {type(exc).__name__}: {exc}'
    with _LOG_LOCK:
        if console:
            print(f'[{ts}] [{level}] {summary}', flush=True)
        lines = [f'[{ts}] [{level}] {summary}']
        if tb and tb != 'NoneType: None':
            lines.append(tb)
        _append_file_log(lines)


def parse_auth_file(auth_path: str) -> Tuple[str, str]:
    with open(auth_path, 'r', encoding='utf-8') as handle:
        parts = [part.strip() for part in handle.read().strip().split(',') if part.strip()]
    if len(parts) < 2:
        raise ValueError('auth.txt must contain api_key,access_token')
    return parts[0], parts[1]


def ensure_date(value) -> Optional[date]:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    value_text = str(value).strip()
    if not value_text or value_text.lower() == 'nat':
        return None
    return datetime.strptime(value_text[:10], '%Y-%m-%d').date()


def fetch_margin_page_soup() -> BeautifulSoup:
    request = Request(MARGIN_PAGE_URL, headers={'User-Agent': MARGIN_PAGE_USER_AGENT})
    with urlopen(request, timeout=30) as response:
        return BeautifulSoup(response.read(), 'lxml')


def parse_margin_symbols(page_soup: BeautifulSoup) -> List[str]:
    symbols: List[str] = []
    for cell in page_soup.find_all('td', class_='scrip text-left'):
        strong = cell.find('strong')
        if strong is None:
            continue
        symbol = strong.get_text(strip=True)
        if symbol:
            symbols.append(symbol)
    return list(dict.fromkeys(symbols))


def parse_margin_lot_sizes(page_soup: BeautifulSoup) -> List[Tuple[str, int]]:
    results: List[Tuple[str, int]] = []
    seen = set()
    table = page_soup.find('table', {'id': 'table'})
    if table is None:
        return results
    tbody = table.find('tbody')
    if tbody is None:
        return results
    for row in tbody.find_all('tr'):
        attrs = row.attrs
        symbol = str(attrs.get('data-scrip') or '').strip()
        lot_size_text = str(attrs.get('data-lot_size') or '').strip()
        if not symbol or not lot_size_text:
            continue
        try:
            lot_size = int(float(lot_size_text))
        except ValueError:
            continue
        key = (symbol, lot_size)
        if key in seen:
            continue
        seen.add(key)
        results.append(key)
    return results


def _replace_file_atomic(tmp_path: str, final_path: str, retries: int = 8) -> None:
    delay = 0.1
    for attempt in range(retries):
        try:
            os.replace(tmp_path, final_path)
            return
        except PermissionError:
            if attempt == retries - 1:
                raise
            time.sleep(delay)
            delay = min(delay * 1.8, 2.0)


def write_symbol_csv(symbols: Sequence[str]) -> None:
    os.makedirs(os.path.dirname(SYMBOL_CSV_PATH), exist_ok=True)
    tmp_path = f'{SYMBOL_CSV_PATH}.tmp'
    try:
        with open(tmp_path, 'w', newline='', encoding='utf-8') as handle:
            writer = csv.writer(handle)
            writer.writerow(['Symbol'])
            for symbol in symbols:
                writer.writerow([symbol])
            handle.flush()
        _replace_file_atomic(tmp_path, SYMBOL_CSV_PATH)
    except Exception:
        try:
            if os.path.exists(tmp_path):
                os.unlink(tmp_path)
        except OSError:
            pass
        raise


def write_lot_size_csv(rows: Sequence[Tuple[str, int]]) -> None:
    os.makedirs(os.path.dirname(LOT_SIZE_CSV_PATH), exist_ok=True)
    tmp_path = f'{LOT_SIZE_CSV_PATH}.tmp'
    try:
        with open(tmp_path, 'w', newline='', encoding='utf-8') as handle:
            writer = csv.writer(handle)
            writer.writerow(['Scrip', 'Lot_Size'])
            for symbol, lot_size in rows:
                writer.writerow([symbol, lot_size])
            handle.flush()
        _replace_file_atomic(tmp_path, LOT_SIZE_CSV_PATH)
    except Exception:
        try:
            if os.path.exists(tmp_path):
                os.unlink(tmp_path)
        except OSError:
            pass
        raise


def read_cached_symbols() -> List[str]:
    if not os.path.exists(SYMBOL_CSV_PATH):
        return []
    with open(SYMBOL_CSV_PATH, 'r', encoding='utf-8') as handle:
        reader = csv.DictReader(handle)
        return [str(row.get('Symbol') or '').strip() for row in reader if str(row.get('Symbol') or '').strip()]


def get_symbols(page_soup: Optional[BeautifulSoup] = None) -> List[str]:
    soup_obj = page_soup or fetch_margin_page_soup()
    symbols = parse_margin_symbols(soup_obj)
    if symbols:
        write_symbol_csv(symbols)
        log('symbols_updated')
        return symbols
    raise ValueError('No symbols found on Zerodha futures margin page')


def get_lot_size(page_soup: Optional[BeautifulSoup] = None) -> List[Tuple[str, int]]:
    soup_obj = page_soup or fetch_margin_page_soup()
    lot_sizes = parse_margin_lot_sizes(soup_obj)
    if lot_sizes:
        write_lot_size_csv(lot_sizes)
        return lot_sizes
    raise ValueError('No lot-size rows found on Zerodha futures margin page')


def load_symbol_universe(instruments: Sequence[dict]) -> List[str]:
    try:
        margin_soup = fetch_margin_page_soup()
        symbols = get_symbols(margin_soup)
        get_lot_size(margin_soup)
        del margin_soup
        gc.collect()
        return symbols
    except Exception as exc:
        log_exception('Unable to refresh symbol/lot-size scrape', exc, level='WARN')

    cached_symbols = read_cached_symbols()
    if cached_symbols:
        log(f'Using cached stock symbol list with {len(cached_symbols)} symbols')
        return cached_symbols

    derived_symbols = sorted(
        {
            str(instrument.get('name') or '').strip()
            for instrument in instruments
            if instrument.get('segment') == OPTION_SEGMENT and str(instrument.get('name') or '').strip()
        }
    )
    if derived_symbols:
        write_symbol_csv(derived_symbols)
        return derived_symbols
    raise ValueError('Unable to build stock symbol universe')


def fetch_nfo_instruments(kite: KiteConnect) -> List[dict]:
    tries = 0
    while True:
        try:
            instruments = list(kite.instruments(exchange=OPTION_EXCHANGE))
            os.makedirs(os.path.dirname(INSTRUMENT_CACHE_PATH), exist_ok=True)
            if instruments:
                fieldnames = sorted({key for row in instruments for key in row.keys()})
                tmp_path = f'{INSTRUMENT_CACHE_PATH}.tmp'
                try:
                    with open(tmp_path, 'w', newline='', encoding='utf-8') as handle:
                        writer = csv.DictWriter(handle, fieldnames=fieldnames)
                        writer.writeheader()
                        writer.writerows(instruments)
                        handle.flush()
                    _replace_file_atomic(tmp_path, INSTRUMENT_CACHE_PATH)
                except Exception:
                    try:
                        if os.path.exists(tmp_path):
                            os.unlink(tmp_path)
                    except OSError:
                        pass
                    raise
            return instruments
        except Exception as exc:
            tries += 1
            if tries > 5:
                if os.path.exists(INSTRUMENT_CACHE_PATH):
                    log_exception(
                        'Unable to download NFO instrument master after 5 retries; using cached CSV',
                        exc,
                        level='WARN',
                    )
                    with open(INSTRUMENT_CACHE_PATH, 'r', encoding='utf-8') as handle:
                        return list(csv.DictReader(handle))
                raise exc
            log_exception(f'Unable to download NFO instrument master, retrying ({tries}/5)', exc, level='WARN')
            time.sleep(2)


def build_temp_csv_path(
    trading_day: date,
    symbol: str,
    expiry_text: str,
    tmp_root: str = LIVE_TMP_ROOT,
) -> str:
    return os.path.join(tmp_root, trading_day.strftime('%Y-%m-%d'), symbol, f'{symbol}-{expiry_text}.csv')


def build_parquet_path(
    symbol: str,
    expiry_text: str,
    parquet_root: str = PARQUET_OUTPUT_ROOT,
) -> str:
    return os.path.join(parquet_root, symbol, f'{symbol}-{expiry_text}.parquet')


def resolve_spot_symbol(symbol: str) -> str:
    return sys.intern(INDEX_SPOT_SYMBOLS.get(symbol, f'{SPOT_EXCHANGE}:{symbol}'))


def _parse_int_quote_val(value) -> int:
    try:
        return int(round(float(value or 0)))
    except (TypeError, ValueError):
        return 0


def extract_compact_quote(quote: Optional[dict]) -> Tuple[int, int, float, float, float]:
    """Extract only the required 5 values into a compact tuple:
    (oi, volume, sell_depth_price, buy_depth_price, last_price).
    Immediately discards heavy nested depth/ohlc dicts to minimize container RAM.
    """
    if not isinstance(quote, dict):
        return (0, 0, 0.0, 0.0, 0.0)

    oi = _parse_int_quote_val(quote.get('oi'))
    volume = _parse_int_quote_val(quote.get('volume'))
    try:
        last_price = float(quote.get('last_price') or 0)
    except (TypeError, ValueError):
        last_price = 0.0

    sell_price = 0.0
    buy_price = 0.0
    depth = quote.get('depth')
    if isinstance(depth, dict):
        sell_list = depth.get('sell')
        if sell_list and isinstance(sell_list, list):
            first_sell = sell_list[0]
            if isinstance(first_sell, dict):
                try:
                    sell_price = float(first_sell.get('price') or 0)
                except (TypeError, ValueError):
                    sell_price = 0.0
        buy_list = depth.get('buy')
        if buy_list and isinstance(buy_list, list):
            first_buy = buy_list[0]
            if isinstance(first_buy, dict):
                try:
                    buy_price = float(first_buy.get('price') or 0)
                except (TypeError, ValueError):
                    buy_price = 0.0

    return (oi, volume, sell_price, buy_price, last_price)


def prepare_market_state(
    trading_day: Optional[date] = None,
    tmp_root: str = LIVE_TMP_ROOT,
) -> MarketState:
    api_key, access_token = parse_auth_file(AUTH_PATH)
    kite = KiteConnect(api_key=api_key)
    kite.set_access_token(access_token)

    day_obj = trading_day or datetime.now().date()
    instruments = fetch_nfo_instruments(kite)
    symbols = [
        symbol
        for symbol in load_symbol_universe(instruments)
        if symbol and symbol not in BLACKLIST
    ]
    symbol_set = set(symbols)
    # Ensure tracked non-blacklisted indices remain included even if the margin table changes
    symbol_set.update(k for k in INDEX_SPOT_SYMBOLS if k not in BLACKLIST)

    option_rows: Dict[Tuple[str, date, float], Dict[str, str]] = {}
    expiries_by_symbol: Dict[str, set] = defaultdict(set)

    for instrument in instruments:
        symbol = str(instrument.get('name') or '').strip()
        if symbol not in symbol_set:
            continue
        if instrument.get('segment') != OPTION_SEGMENT:
            continue

        expiry_date = ensure_date(instrument.get('expiry'))
        tradingsymbol = str(instrument.get('tradingsymbol') or '').strip()
        strike = instrument.get('strike')
        instrument_type = instrument.get('instrument_type')
        if not expiry_date or not tradingsymbol or strike is None:
            continue
        if instrument_type not in {'CE', 'PE'}:
            continue

        symbol_interned = sys.intern(symbol)
        quote_symbol = sys.intern(f'{OPTION_EXCHANGE}:{tradingsymbol}')
        strike_value = float(strike)
        option_rows.setdefault((symbol_interned, expiry_date, strike_value), {})[instrument_type] = quote_symbol
        expiries_by_symbol[symbol_interned].add(expiry_date)

    del instruments

    active_expiries: Dict[str, set] = {}
    for symbol, expiry_dates in expiries_by_symbol.items():
        unexpired = sorted(d for d in expiry_dates if d >= day_obj)
        ordered_expiries = unexpired if unexpired else sorted(expiry_dates)
        active_expiries[symbol] = set(ordered_expiries[:MAX_EXPIRIES_PER_SYMBOL])

    books: List[OptionBook] = []
    quote_symbols = set()
    prepared_labels: List[str] = []
    grouped_pairs: Dict[Tuple[str, date], List[StrikePair]] = defaultdict(list)

    for (symbol, expiry_date, strike), contracts in option_rows.items():
        if expiry_date not in active_expiries.get(symbol, set()):
            continue
        call_symbol = contracts.get('CE')
        put_symbol = contracts.get('PE')
        if not call_symbol or not put_symbol:
            continue
        grouped_pairs[(symbol, expiry_date)].append(
            StrikePair(strike=strike, call_symbol=call_symbol, put_symbol=put_symbol)
        )

    del option_rows, expiries_by_symbol, active_expiries

    for (symbol, expiry_date), pairs in grouped_pairs.items():
        pairs.sort(key=lambda item: item.strike)
        expiry_text = sys.intern(expiry_date.strftime('%Y-%m-%d'))
        output_path = build_temp_csv_path(day_obj, symbol, expiry_text, tmp_root=tmp_root)
        parquet_path = build_parquet_path(symbol, expiry_text)
        spot_symbol = resolve_spot_symbol(symbol)
        book = OptionBook(
            symbol=symbol,
            expiry_date=expiry_date,
            expiry_text=expiry_text,
            spot_symbol=spot_symbol,
            output_path=output_path,
            parquet_path=parquet_path,
            pairs=tuple(pairs),
        )
        books.append(book)
        prepared_labels.append(f'{symbol} {expiry_text}')
        quote_symbols.add(book.spot_symbol)
        for pair in pairs:
            quote_symbols.add(pair.call_symbol)
            quote_symbols.add(pair.put_symbol)

    del grouped_pairs
    gc.collect()

    books.sort(key=lambda item: (item.symbol, item.expiry_date))
    if not books:
        raise ValueError('No stock option books found from the instrument master')

    for label in prepared_labels:
        log(f'Prepared expiry {label}')

    return MarketState(
        kite=kite,
        trading_day=day_obj,
        quote_symbols=tuple(sorted(quote_symbols)),
        books=tuple(books),
    )


def compute_minute_yield_seconds(now_dt: datetime) -> float:
    """Return seconds to pause if inside [:59, :04) around minute boundary, else 0.0."""
    if not MINUTE_YIELD_ENABLED:
        return 0.0
    sec = now_dt.second + (now_dt.microsecond / 1_000_000.0)
    if sec >= MINUTE_YIELD_START_SECOND:
        return max(0.0, (60.0 - sec) + MINUTE_YIELD_END_SECOND)
    if sec < MINUTE_YIELD_END_SECOND:
        return max(0.0, MINUTE_YIELD_END_SECOND - sec)
    return 0.0


def wait_for_quote_window(
    last_request_at: Optional[float],
    now_fn: Callable[[], datetime] = datetime.now,
    monotonic_fn: Callable[[], float] = time.monotonic,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> float:
    """
    Respect bot4's 1.05s per-chunk pacing AND yield during [:59, :04) so priority
    index bots (bot1-bot3) have uncontested Kite bandwidth at every :00 mark.
    """
    total_slept = 0.0
    for _ in range(3):
        sleep_needed = 0.0
        if last_request_at is not None:
            elapsed = monotonic_fn() - last_request_at
            if elapsed < QUOTE_REQUEST_INTERVAL_SECONDS:
                sleep_needed = QUOTE_REQUEST_INTERVAL_SECONDS - elapsed
        yield_needed = compute_minute_yield_seconds(now_fn())
        wait_sec = max(sleep_needed, yield_needed)
        if wait_sec <= 0.0:
            break
        sleep_fn(wait_sec)
        total_slept += wait_sec
    return total_slept


def fetch_quotes(
    kite: KiteConnect,
    symbols: Tuple[str, ...],
    slot_label_text: str = '',
) -> Dict[str, Tuple[int, int, float, float, float]]:
    """
    Fetch Kite quotes into compact 5-tuples with per-chunk retry and :59-:04
    minute-boundary yield so transient network/429 blips never restart from chunk 0.
    """
    quotes: Dict[str, Tuple[int, int, float, float, float]] = {}
    start_index = 0
    chunk_size = min(INITIAL_QUOTE_CHUNK_SIZE, len(symbols))
    last_request_at: Optional[float] = None
    chunk_attempt = 0

    while start_index < len(symbols):
        end_index = min(start_index + chunk_size, len(symbols))
        chunk = list(symbols[start_index:end_index])
        try:
            wait_for_quote_window(last_request_at)
            raw_quotes = kite.quote(chunk)
            last_request_at = time.monotonic()
            for sym, raw_quote in raw_quotes.items():
                quotes[sys.intern(sym)] = extract_compact_quote(raw_quote)
            del raw_quotes
            start_index = end_index
            chunk_attempt = 0
        except Exception as exc:
            last_request_at = time.monotonic()
            message = str(exc).lower()
            if 'invalid request' in message and chunk_size > MIN_QUOTE_CHUNK_SIZE:
                chunk_size = max(MIN_QUOTE_CHUNK_SIZE, chunk_size - 25)
                log(f'Reducing quote chunk size to {chunk_size}')
                continue
            if should_reset_session(exc):
                raise
            rate_limited = is_rate_limit_error(exc)
            hit_num = 0
            if rate_limited:
                hit_num = record_rate_limit_hit(
                    slot_label_text,
                    f'chunk [{start_index}:{end_index}] attempt {chunk_attempt + 1}/{QUOTE_FETCH_MAX_ATTEMPTS}: {exc}',
                )
            chunk_attempt += 1
            if chunk_attempt >= QUOTE_FETCH_MAX_ATTEMPTS:
                prefix = f'[RATE LIMIT] (hit #{hit_num} today) ' if rate_limited else ''
                log_exception(
                    f'{prefix}Quote chunk [{start_index}:{end_index}] (size={len(chunk)}, sample={chunk[:2]}) exhausted retries',
                    exc,
                )
                raise
            delay = QUOTE_FETCH_RETRY_DELAYS_SECONDS[
                min(chunk_attempt - 1, len(QUOTE_FETCH_RETRY_DELAYS_SECONDS) - 1)
            ]
            if rate_limited:
                log_exception(
                    f'[RATE LIMIT] Kite API rate limit hit (#{hit_num} today, slot={slot_label_text or "live"}) '
                    f'on chunk [{start_index}:{end_index}] (attempt {chunk_attempt}/{QUOTE_FETCH_MAX_ATTEMPTS}, '
                    f'sample={chunk[:2]}); retrying in {delay}s',
                    exc,
                    level='WARN',
                )
            else:
                log_exception(
                    f'Quote chunk [{start_index}:{end_index}] (attempt {chunk_attempt}/{QUOTE_FETCH_MAX_ATTEMPTS}, '
                    f'sample={chunk[:2]}) failed; retrying in {delay}s',
                    exc,
                    level='WARN',
                )
            time.sleep(delay)

    return quotes


def build_rows_for_book(
    book: OptionBook,
    quotes: Dict[str, Tuple[int, int, float, float, float]],
    slot_time: datetime,
) -> Tuple[List[list], Optional[str]]:
    spot_quote = quotes.get(book.spot_symbol)
    spot_price = spot_quote[Q_LTP] if spot_quote else 0.0
    if spot_price == 0:
        return [], f'underlying spot price is 0 for {book.spot_symbol}'

    timestamp_text = slot_time.strftime('%Y-%m-%d %H:%M')
    rows: List[list] = []
    missing_pairs = 0
    expiry_text = book.expiry_text

    for pair in book.pairs:
        call_quote = quotes.get(pair.call_symbol)
        put_quote = quotes.get(pair.put_symbol)
        if not call_quote or not put_quote:
            missing_pairs += 1
            continue

        rows.append(
            [
                expiry_text,
                timestamp_text,
                call_quote[Q_OI],
                call_quote[Q_VOLUME],
                call_quote[Q_SELL],
                call_quote[Q_BUY],
                pair.strike,
                put_quote[Q_SELL],
                put_quote[Q_BUY],
                put_quote[Q_VOLUME],
                put_quote[Q_OI],
                spot_price,
            ]
        )

    if rows:
        return rows, None
    if missing_pairs:
        return [], f'no complete CE/PE quote pairs available, missing {missing_pairs} strike pairs'
    return [], 'no rows could be built for this expiry'


def append_rows(output_path: str, rows: Sequence[Sequence[object]]) -> None:
    if not rows:
        return
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    needs_header = not os.path.exists(output_path) or os.path.getsize(output_path) == 0
    with open(output_path, 'a', newline='', encoding='utf-8') as handle:
        writer = csv.writer(handle)
        if needs_header:
            writer.writerow(HEADER)
        writer.writerows(rows)


def process_book(
    book: OptionBook,
    quotes: Dict[str, Tuple[int, int, float, float, float]],
    slot_time: datetime,
) -> Tuple[str, str, int, Optional[str], bool]:
    try:
        rows, skip_reason = build_rows_for_book(book, quotes, slot_time)
        if not rows:
            return book.symbol, book.expiry_text, 0, skip_reason, False
        append_rows(book.output_path, rows)
        return book.symbol, book.expiry_text, len(rows), None, False
    except Exception as exc:
        log_exception(
            f'Book write error {book.symbol} {book.expiry_text} (spot={book.spot_symbol}, path={book.output_path})',
            exc,
            console=False,
        )
        return book.symbol, book.expiry_text, 0, summarize_collection_error(exc), True


def collect_option_chain(state: MarketState, slot_time: datetime) -> None:
    started_at = time.time()
    quotes: Optional[Dict[str, Tuple[int, int, float, float, float]]] = None
    gc_was_enabled = gc.isenabled()
    if gc_was_enabled:
        gc.disable()
    try:
        quotes = fetch_quotes(state.kite, state.quote_symbols, slot_label_text=f'{slot_time:%Y-%m-%d %H:%M}')

        written_files = 0
        written_rows = 0
        write_errors = 0
        symbol_file_counts: Dict[str, int] = defaultdict(int)
        symbol_errors: Dict[str, str] = {}
        book_skips: List[str] = []

        workers = min(MAX_BOOK_WORKERS, len(state.books))
        with ThreadPoolExecutor(max_workers=workers) as executor:
            futures = [executor.submit(process_book, book, quotes, slot_time) for book in state.books]
            for future in as_completed(futures):
                symbol, expiry_text, row_count, skip_reason, is_exc = future.result()
                if skip_reason:
                    symbol_errors.setdefault(symbol, skip_reason)
                    book_skips.append(f'{symbol} {expiry_text}: {skip_reason}')
                    if is_exc:
                        write_errors += 1
                    continue
                written_files += 1
                written_rows += row_count
                symbol_file_counts[symbol] += 1

        quotes.clear()
        del quotes
        quotes = None
    finally:
        if quotes is not None:
            quotes.clear()
            del quotes
        if gc_was_enabled:
            gc.enable()
        gc.collect()

    elapsed = time.time() - started_at
    not_done_labels = [
        f"{symbol} not done due to '{reason}'"
        for symbol, reason in sorted(symbol_errors.items())
        if symbol_file_counts[symbol] == 0
    ]
    summary = f'It took {elapsed:0.2f}s | {written_rows} rows across {written_files} files'
    if write_errors:
        summary = f'{summary} | write_errors={write_errors}'
    if not_done_labels:
        summary = f"{summary} | {', '.join(not_done_labels)}"
    log(summary)
    if book_skips:
        log(
            f'Slot {slot_time:%Y-%m-%d %H:%M} skipped {len(book_skips)} book(s): ' + ' ; '.join(book_skips[:25]),
            level='WARN',
            console=False,
        )


def slot_trigger_time(slot: datetime) -> datetime:
    if slot.time() == LAST_COLLECTION_SLOT:
        return slot.replace(
            hour=LAST_SLOT_TRIGGER_TIME.hour,
            minute=LAST_SLOT_TRIGGER_TIME.minute,
            second=LAST_SLOT_TRIGGER_TIME.second,
            microsecond=0,
        )
    return slot + timedelta(seconds=COLLECTION_OFFSET_SECONDS)


def floor_to_collection_slot(now: datetime) -> Optional[datetime]:
    if now.weekday() >= 5:
        return None
    slot_minute = (now.minute // POLL_INTERVAL_MINUTES) * POLL_INTERVAL_MINUTES
    slot = now.replace(minute=slot_minute, second=0, microsecond=0)
    if MARKET_OPEN_TIME <= slot.time() <= LAST_COLLECTION_SLOT:
        return slot
    return None


def resolve_target_slot(now: datetime, last_processed_slot: Optional[datetime]) -> Optional[datetime]:
    if (
        last_processed_slot is not None
        and last_processed_slot.date() == now.date()
        and last_processed_slot.time() >= LAST_COLLECTION_SLOT
    ):
        return None

    current_slot = floor_to_collection_slot(now)
    if current_slot is None:
        return None

    if last_processed_slot is not None:
        next_due_slot = last_processed_slot + timedelta(minutes=POLL_INTERVAL_MINUTES)
        next_due_time = slot_trigger_time(next_due_slot)
        if next_due_slot < current_slot or now > next_due_time + timedelta(seconds=COLLECTION_GRACE_SECONDS):
            log(f'Previous cycle crossed into next slot, catching up {next_due_slot:%Y-%m-%d %H:%M}')
            return next_due_slot

    slot_start_time = slot_trigger_time(current_slot)
    if (
        current_slot.time() in {MARKET_OPEN_TIME, LAST_COLLECTION_SLOT}
        and now <= slot_start_time + timedelta(seconds=59)
    ):
        return current_slot
    if now <= slot_start_time + timedelta(seconds=COLLECTION_GRACE_SECONDS):
        return current_slot

    next_slot = current_slot + timedelta(minutes=POLL_INTERVAL_MINUTES)
    if next_slot.time() <= LAST_COLLECTION_SLOT:
        return next_slot
    return None


def sleep_until_next_open(
    now: datetime,
    reason: str,
    last_closed_until: Optional[datetime],
) -> datetime:
    sleep_until = next_prep_or_market_open(now)
    sleep_seconds = max(1, int((sleep_until - now).total_seconds()))
    if last_closed_until != sleep_until:
        log(f'{reason}, sleeping until {sleep_until:%Y-%m-%d %H:%M:%S}')
    time.sleep(min(sleep_seconds, 300))
    return sleep_until


def next_prep_or_market_open(now: datetime) -> datetime:
    next_time = now.replace(
        hour=PREP_START_TIME.hour,
        minute=PREP_START_TIME.minute,
        second=0,
        microsecond=0,
    )
    if now.weekday() >= 5 or now >= next_time:
        next_time += timedelta(days=1)
    while next_time.weekday() >= 5:
        next_time += timedelta(days=1)
    return next_time


def add_missed_slot(missed_slots_today: List[str], slot_time: datetime) -> None:
    slot_label = slot_time.strftime('%Y-%m-%d %H:%M')
    if slot_label not in missed_slots_today:
        missed_slots_today.append(slot_label)


def mark_overdue_slots(
    now: datetime,
    last_processed_slot: Optional[datetime],
    missed_slots_today: List[str],
) -> Optional[datetime]:
    current_slot = floor_to_collection_slot(now)
    if current_slot is None:
        return last_processed_slot

    if last_processed_slot is None:
        next_due_slot = now.replace(
            hour=MARKET_OPEN_TIME.hour,
            minute=MARKET_OPEN_TIME.minute,
            second=0,
            microsecond=0,
        )
    else:
        next_due_slot = last_processed_slot + timedelta(minutes=POLL_INTERVAL_MINUTES)

    while next_due_slot < current_slot:
        add_missed_slot(missed_slots_today, next_due_slot)
        last_processed_slot = next_due_slot
        next_due_slot = last_processed_slot + timedelta(minutes=POLL_INTERVAL_MINUTES)

    slot_start_time = slot_trigger_time(current_slot)
    edge_slot_still_allowed = (
        current_slot.time() in {MARKET_OPEN_TIME, LAST_COLLECTION_SLOT}
        and now <= slot_start_time + timedelta(seconds=59)
    )
    if (
        next_due_slot == current_slot
        and now > slot_start_time + timedelta(seconds=COLLECTION_GRACE_SECONDS)
        and not edge_slot_still_allowed
    ):
        add_missed_slot(missed_slots_today, current_slot)
        last_processed_slot = current_slot

    return last_processed_slot


def is_rate_limit_error(exc: BaseException) -> bool:
    code = getattr(exc, 'code', None)
    resp_code = getattr(getattr(exc, 'response', None), 'status_code', None)
    if code == 429 or resp_code == 429:
        return True
    lowered = ' '.join(str(exc).split()).lower()
    if (
        'too many requests' in lowered
        or 'rate limit' in lowered
        or 'ratelimit' in lowered
        or 'rate_limit' in lowered
        or 'throttl' in lowered
        or 'requests exceeded' in lowered
        or 'limit exceeded' in lowered
    ):
        return True
    return bool(re.search(r'\b429\b', lowered))


def reset_rate_limit_tracker_if_needed(current_day: Optional[date] = None) -> None:
    day_obj = current_day or datetime.now().date()
    with _RATE_LIMIT_LOCK:
        global _rate_limit_day, _rate_limit_hits_today
        if _rate_limit_day != day_obj:
            _rate_limit_day = day_obj
            _rate_limit_hits_today = 0
            _rate_limit_slots_today.clear()
            _rate_limit_events_today.clear()


def record_rate_limit_hit(slot_label_text: str, detail: str) -> int:
    now_dt = datetime.now()
    slot_key = slot_label_text or now_dt.strftime('%Y-%m-%d %H:%M')
    compact_detail = ' '.join(str(detail).split())
    if len(compact_detail) > 120:
        compact_detail = f'{compact_detail[:117]}...'
    with _RATE_LIMIT_LOCK:
        global _rate_limit_day, _rate_limit_hits_today
        if _rate_limit_day != now_dt.date():
            _rate_limit_day = now_dt.date()
            _rate_limit_hits_today = 0
            _rate_limit_slots_today.clear()
            _rate_limit_events_today.clear()
        _rate_limit_hits_today += 1
        hits = _rate_limit_hits_today
        if slot_key not in _rate_limit_slots_today:
            _rate_limit_slots_today.append(slot_key)
        if len(_rate_limit_events_today) < _RATE_LIMIT_EVENT_CAP:
            _rate_limit_events_today.append(f'{slot_key}: {compact_detail}')
    return hits


def get_rate_limit_snapshot() -> Tuple[int, Tuple[str, ...], Tuple[str, ...]]:
    with _RATE_LIMIT_LOCK:
        return (
            _rate_limit_hits_today,
            tuple(_rate_limit_slots_today),
            tuple(_rate_limit_events_today),
        )


def report_eod_summary(missed_slots_today: Sequence[str]) -> None:
    if missed_slots_today:
        log(f"Missed slots today: {', '.join(missed_slots_today)}")
    else:
        log('Missed slots today: none')
    hits, slots, events = get_rate_limit_snapshot()
    if hits > 0:
        log(
            f'[RATE LIMIT EOD] Rate limits hit today: {hits} time(s) across '
            f"slot(s): {', '.join(slots)} | Sample events: {' ; '.join(events[:10])}",
            level='WARN',
        )
    else:
        log('Rate limits hit today: 0')


def should_reset_session(exc: Exception) -> bool:
    if is_rate_limit_error(exc):
        return False
    message = str(exc).lower()
    if any(
        net_tok in message
        for net_tok in (
            'httpsconnectionpool',
            'connection',
            'timeout',
            'timed out',
            'remotedisconnected',
            'name or service not known',
            'temporary failure',
            'max retries',
            'ssl',
            'socket',
            'broken pipe',
        )
    ):
        return False
    return any(
        text in message
        for text in (
            'token',
            'access',
            'author',
            'forbidden',
            'permission',
            'login',
            'session',
        )
    )


def summarize_collection_error(exc: Exception) -> str:
    if is_rate_limit_error(exc):
        message = ' '.join(str(exc).split())
        if len(message) > 100:
            message = f'{message[:97]}...'
        return f'Kite API rate limit (429 / too many requests): {message}'
    message = ' '.join(str(exc).split())
    lowered = message.lower()
    if any(
        text in lowered
        for text in (
            'httpsconnectionpool',
            'max retries exceeded',
            'connection',
            'timed out',
            'timeout',
            'network',
            'temporarily unavailable',
            'remote end closed',
            'name resolution',
            'dns',
        )
    ):
        return 'network issue while reaching Kite quote API'
    if should_reset_session(exc):
        return 'auth/session issue while talking to Kite'
    if not message:
        return 'unexpected error while collecting quotes'
    if len(message) > 140:
        return f'{message[:137]}...'
    return message


# ==============================================================================
# EOD PARQUET MERGE SUBPROCESS (LAZY PYARROW IMPORT - ZERO DAEMON RAM BLOAT)
# ==============================================================================
def _list_pending_temp_dates(tmp_root: str, max_date_str: str) -> List[str]:
    if not os.path.isdir(tmp_root):
        return []
    pending: List[str] = []
    for name in sorted(os.listdir(tmp_root)):
        full = os.path.join(tmp_root, name)
        if not os.path.isdir(full):
            continue
        try:
            datetime.strptime(name, '%Y-%m-%d')
        except ValueError:
            continue
        if name <= max_date_str:
            pending.append(name)
    return pending


def trigger_eod_merge_subprocess(
    max_date_str: str,
    tmp_root: str = LIVE_TMP_ROOT,
    parquet_root: str = PARQUET_OUTPUT_ROOT,
    workers: int = EOD_MERGE_WORKERS,
) -> bool:
    """
    Launch `--eod-merge` in an isolated child process with MALLOC_ARENA_MAX=2 so
    PyArrow/Pandas memory is returned completely to the OS right after merge.
    """
    pending_dates = _list_pending_temp_dates(tmp_root, max_date_str)
    if not pending_dates:
        return True

    log(f'Starting EOD Parquet merge subprocess for date(s): {", ".join(pending_dates)}')
    cmd = [
        sys.executable,
        '-u',
        os.path.abspath(__file__),
        '--eod-merge',
        '--eod-child',
        '--max-date', max_date_str,
        '--tmp-root', tmp_root,
        '--parquet-root', parquet_root,
        '--workers', str(workers),
    ]
    child_env = os.environ.copy()
    child_env.setdefault('MALLOC_ARENA_MAX', '2')
    child_env.setdefault('MALLOC_TRIM_THRESHOLD_', '65536')

    proc = subprocess.Popen(
        cmd,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        env=child_env,
    )
    if proc.stdout is not None:
        for line in proc.stdout:
            text = line.rstrip()
            if text:
                log(f'[CHILD] {text}')
    rc = proc.wait()
    if rc != 0:
        log(f'EOD merge subprocess exited with code {rc}; remaining temp files retained for retry', level='ERROR')
        return False
    return True


def _dedup_canonical_table(table, io_mod, pa):
    df = (
        table.to_pandas()
        .drop_duplicates(subset=[io_mod.DATE_COLUMN, 'Strike'], keep='last')
        .sort_values([io_mod.DATE_COLUMN, 'Strike'])
        .reset_index(drop=True)
    )
    return pa.Table.from_pandas(df, schema=io_mod.CANONICAL_SCHEMA, preserve_index=False)


def _merge_single_temp_csv(
    temp_csv_path,
    target_pq_path,
    io_mod,
    pa,
    pc,
    pd,
    gate,
) -> Tuple[str, int, str]:
    """
    Merge one daily temp CSV into target_pq_path at Zstd-19, verify PAR1 + row-group
    parity in RAM, replace atomically, and permanently unlink temp_csv_path.
    """
    raw_bytes, _, _, err, is_trunc = io_mod.read_bytes_resilient(temp_csv_path, gate=gate)
    if err is not None and not is_trunc:
        raise OSError(f'Temp CSV read failed: {err}')
    if not raw_bytes:
        os.unlink(temp_csv_path)
        return 'EMPTY_TEMP', 0, ''

    # A crash mid-append can leave a partial trailing line without newline even when st_size matches
    effective_trunc = is_trunc or not raw_bytes.endswith((b'\n', b'\r'))
    new_tbl, _, _ = io_mod.csv_bytes_to_canonical_table(
        raw_bytes,
        is_truncated=effective_trunc,
        use_threads=False,
    )
    del raw_bytes
    if new_tbl.num_rows == 0:
        os.unlink(temp_csv_path)
        return 'EMPTY_TEMP', 0, ''

    if new_tbl.num_rows > 1:
        has_intraday_dupes = bool(
            new_tbl.select([io_mod.DATE_COLUMN, 'Strike'])
            .to_pandas()
            .duplicated()
            .any()
        )
        if has_intraday_dupes:
            new_tbl = _dedup_canonical_table(new_tbl, io_mod, pa)

    if io_mod.check_existing_parquet_resilient(target_pq_path, gate=gate):
        max_existing_dt = io_mod.read_parquet_max_date_fast(target_pq_path, gate=gate)
        old_tbl = io_mod.read_parquet_table_resilient(target_pq_path, gate=gate)

        if old_tbl.num_rows == 0:
            combined = new_tbl
        elif max_existing_dt is not None:
            min_new_dt = pc.min_max(new_tbl[io_mod.DATE_COLUMN]).as_py()['min']
            if min_new_dt is not None and pd.Timestamp(min_new_dt) > max_existing_dt:
                combined = pa.concat_tables([old_tbl, new_tbl])
            else:
                combined = _dedup_canonical_table(pa.concat_tables([old_tbl, new_tbl]), io_mod, pa)
        else:
            combined = pa.concat_tables([old_tbl, new_tbl])
        del old_tbl
    else:
        combined = new_tbl

    new_rows = new_tbl.num_rows
    total_rows = combined.num_rows
    del new_tbl

    pq_buf, _ = io_mod.serialize_and_validate_parquet(
        combined,
        compression_level=io_mod.DEFAULT_COMPRESSION_LEVEL,
        validate=True,
    )
    del combined

    pq_bytes = io_mod.write_bytes_atomic_resilient(pq_buf, target_pq_path, gate=gate)
    del pq_buf

    os.unlink(temp_csv_path)
    return 'MERGED', total_rows, f'+{new_rows} rows -> {pq_bytes:,} B'


def run_eod_merge(
    tmp_root: str = LIVE_TMP_ROOT,
    parquet_root: str = PARQUET_OUTPUT_ROOT,
    max_date_str: Optional[str] = None,
    workers: int = EOD_MERGE_WORKERS,
) -> int:
    """Standalone low-RAM EOD merger entrypoint invoked inside child subprocess."""
    from pathlib import Path
    import pandas as pd
    import pyarrow as pa
    import pyarrow.compute as pc

    if COMMON_DIR not in sys.path:
        sys.path.insert(0, COMMON_DIR)
    import stock_options_parquet_io as io_mod  # noqa: E402

    pa.set_cpu_count(1)
    pa.set_io_thread_count(1)
    io_mod.set_low_process_priority('below_normal')

    cutoff = max_date_str or datetime.now().strftime('%Y-%m-%d')
    pending_dates = _list_pending_temp_dates(tmp_root, cutoff)
    if not pending_dates:
        log('[EOD MERGE] No pending temp date folders to merge.')
        return 0

    pq_root_path = Path(parquet_root).resolve()
    tmp_root_path = Path(tmp_root).resolve()
    gate = io_mod.DriveGate([pq_root_path])
    if not gate.is_drive_healthy():
        if not gate.wait_until_ready('EOD merge startup storage check'):
            return 1
    overall_failures = 0

    for day_str in pending_dates:
        day_dir = tmp_root_path / day_str
        csv_files = sorted(day_dir.rglob('*.csv'))
        if not csv_files:
            shutil.rmtree(day_dir, ignore_errors=True)
            continue

        t0 = time.perf_counter()
        merged_count = 0
        failed_count = 0
        work_items = []
        for src_csv in csv_files:
            sym = src_csv.parent.name
            target_pq = pq_root_path / sym / (src_csv.stem + '.parquet')
            work_items.append((src_csv, target_pq))

        with ThreadPoolExecutor(max_workers=max(1, workers)) as pool:
            futs = {
                pool.submit(
                    _merge_single_temp_csv,
                    src_csv,
                    target_pq,
                    io_mod,
                    pa,
                    pc,
                    pd,
                    gate,
                ): (src_csv, target_pq)
                for src_csv, target_pq in work_items
            }
            for fut in as_completed(futs):
                src_csv, target_pq = futs[fut]
                try:
                    status, _, _ = fut.result()
                    if status in ('MERGED', 'EMPTY_TEMP'):
                        merged_count += 1
                except Exception as exc:
                    failed_count += 1
                    overall_failures += 1
                    log_exception(f'[EOD MERGE ERROR] {src_csv} -> {target_pq}', exc)

        for sym_dir in sorted(day_dir.iterdir()):
            if sym_dir.is_dir():
                try:
                    if not any(sym_dir.iterdir()):
                        sym_dir.rmdir()
                except OSError:
                    pass
        if failed_count == 0:
            shutil.rmtree(day_dir, ignore_errors=True)

        io_mod.release_memory()
        elapsed = time.perf_counter() - t0
        ram_now = io_mod.get_process_ram_mb()
        log(
            f'[EOD MERGE] {day_str}: merged={merged_count}/{len(work_items)} '
            f'failed={failed_count} | {elapsed:.1f}s | RAM={ram_now:.1f} MB'
        )

    return 1 if overall_failures > 0 else 0


def main() -> None:
    state: Optional[MarketState] = None
    last_processed_slot: Optional[datetime] = None
    last_wait_target: Optional[datetime] = None
    last_closed_until: Optional[datetime] = None
    missed_slots_today: List[str] = []
    missed_slots_day: Optional[date] = None
    missed_slots_reported_for_day: Optional[date] = None
    eod_merged_for_day: Optional[date] = None
    startup_merge_checked_for_day: Optional[date] = None

    while True:
        now = datetime.now()
        today_str = now.strftime('%Y-%m-%d')
        last_slot_deadline = now.replace(
            hour=LAST_COLLECTION_SLOT.hour,
            minute=LAST_COLLECTION_SLOT.minute,
            second=59,
            microsecond=999999,
        )

        # Recover any stranded prior-day temp CSV folders once per calendar day (with 300s retry on failure)
        if startup_merge_checked_for_day != now.date() and (
            'next_eod_retry_at' not in locals() or next_eod_retry_at is None or now >= next_eod_retry_at
        ):
            yesterday_str = (now.date() - timedelta(days=1)).strftime('%Y-%m-%d')
            if trigger_eod_merge_subprocess(yesterday_str):
                startup_merge_checked_for_day = now.date()
                next_eod_retry_at = None
            else:
                next_eod_retry_at = now + timedelta(seconds=300)

        if missed_slots_day != now.date():
            missed_slots_today = []
            missed_slots_day = now.date()
            missed_slots_reported_for_day = None
            reset_rate_limit_tracker_if_needed(now.date())

        if state is not None and state.trading_day != now.date():
            log('New trading day detected, refreshing instrument state')
            state = None
            last_processed_slot = None
            last_wait_target = None

        if now.weekday() >= 5 or now.time() < PREP_START_TIME or now > last_slot_deadline:
            if now.weekday() < 5 and now > last_slot_deadline and missed_slots_reported_for_day != now.date():
                report_eod_summary(missed_slots_today)
                missed_slots_reported_for_day = now.date()

            if (
                eod_merged_for_day != now.date()
                and (now.weekday() >= 5 or now > last_slot_deadline)
                and (next_eod_retry_at is None or now >= next_eod_retry_at)
            ):
                if trigger_eod_merge_subprocess(today_str):
                    eod_merged_for_day = now.date()
                    next_eod_retry_at = None
                else:
                    next_eod_retry_at = now + timedelta(seconds=300)

            last_closed_until = sleep_until_next_open(now, 'Market window closed', last_closed_until)
            continue

        last_closed_until = None
        if state is None:
            try:
                log('Loading auth and stock option instrument metadata')
                state = prepare_market_state()
                log(
                    f'Market state ready with {len(state.books)} expiry files and '
                    f'{len(state.quote_symbols)} quote symbols'
                )
            except Exception as exc:
                if is_rate_limit_error(exc):
                    hit_num = record_rate_limit_hit(now.strftime('%Y-%m-%d %H:%M'), f'instruments: {exc}')
                    log_exception(
                        f'[RATE LIMIT] Hit #{hit_num} today while loading stock instrument metadata',
                        exc,
                        level='WARN',
                    )
                else:
                    log_exception('Unable to prepare market state', exc)
                time.sleep(RETRY_DELAY_SECONDS)
                continue

        if now.time() < MARKET_OPEN_TIME:
            market_open_dt = now.replace(
                hour=MARKET_OPEN_TIME.hour,
                minute=MARKET_OPEN_TIME.minute,
                second=COLLECTION_OFFSET_SECONDS,
                microsecond=0,
            )
            if last_wait_target != market_open_dt:
                log(
                    'Setup complete, waiting for first collection slot at '
                    f'{market_open_dt:%Y-%m-%d %H:%M:%S}'
                )
                last_wait_target = market_open_dt
            sleep_seconds = max(1, int((market_open_dt - now).total_seconds()))
            time.sleep(sleep_seconds)
            continue

        now = datetime.now()
        last_processed_slot = mark_overdue_slots(now, last_processed_slot, missed_slots_today)
        target_slot = resolve_target_slot(now, last_processed_slot)
        if target_slot is None:
            if now.weekday() < 5 and missed_slots_reported_for_day != now.date():
                report_eod_summary(missed_slots_today)
                missed_slots_reported_for_day = now.date()
            if (
                eod_merged_for_day != now.date()
                and (next_eod_retry_at is None or now >= next_eod_retry_at)
            ):
                if trigger_eod_merge_subprocess(today_str):
                    eod_merged_for_day = now.date()
                    next_eod_retry_at = None
                else:
                    next_eod_retry_at = now + timedelta(seconds=300)
            last_closed_until = sleep_until_next_open(now, 'No collection slot left today', last_closed_until)
            continue

        target_time = slot_trigger_time(target_slot)
        if now < target_time:
            if last_wait_target != target_time:
                log(
                    'Setup complete, waiting for next collection slot at '
                    f'{target_time:%Y-%m-%d %H:%M:%S}'
                )
                last_wait_target = target_time
            sleep_seconds = max(1, int((target_time - now).total_seconds()))
            time.sleep(sleep_seconds)
            continue

        last_wait_target = None
        if last_processed_slot == target_slot:
            next_slot = target_slot + timedelta(minutes=POLL_INTERVAL_MINUTES)
            if next_slot.time() > LAST_COLLECTION_SLOT:
                if now.weekday() < 5 and missed_slots_reported_for_day != target_slot.date():
                    report_eod_summary(missed_slots_today)
                    missed_slots_reported_for_day = target_slot.date()
                if (
                    eod_merged_for_day != target_slot.date()
                    and (next_eod_retry_at is None or now >= next_eod_retry_at)
                ):
                    if trigger_eod_merge_subprocess(target_slot.strftime('%Y-%m-%d')):
                        eod_merged_for_day = target_slot.date()
                        next_eod_retry_at = None
                    else:
                        next_eod_retry_at = now + timedelta(seconds=300)
                last_closed_until = sleep_until_next_open(now, 'No collection slot left today', last_closed_until)
                continue
            next_time = slot_trigger_time(next_slot)
            sleep_seconds = max(1, int((next_time - now).total_seconds()))
            time.sleep(max(1, sleep_seconds))
            continue

        try:
            log(f'Starting collection for slot {target_slot:%Y-%m-%d %H:%M}')
            collect_option_chain(state, target_slot)
            last_processed_slot = target_slot
        except Exception as exc:
            log_exception(f'Skipping slot {target_slot:%Y-%m-%d %H:%M} ({summarize_collection_error(exc)})', exc)
            add_missed_slot(missed_slots_today, target_slot)
            last_processed_slot = target_slot
            if should_reset_session(exc):
                log('Resetting Kite session state and waiting for valid auth', level='WARN')
                state = None
            time.sleep(RETRY_DELAY_SECONDS)


if __name__ == '__main__':
    if '--eod-merge' in sys.argv:
        import argparse

        parser = argparse.ArgumentParser()
        parser.add_argument('--eod-merge', action='store_true')
        parser.add_argument('--eod-child', action='store_true')
        parser.add_argument('--max-date', default=None)
        parser.add_argument('--tmp-root', default=LIVE_TMP_ROOT)
        parser.add_argument('--parquet-root', default=PARQUET_OUTPUT_ROOT)
        parser.add_argument('--workers', type=int, default=EOD_MERGE_WORKERS)
        eod_args = parser.parse_args()
        if eod_args.eod_child:
            _FILE_LOGGING_ENABLED = False
        else:
            _LOG_FILENAME = 'stocks_option_chain_eod.log'
        sys.exit(
            run_eod_merge(
                tmp_root=eod_args.tmp_root,
                parquet_root=eod_args.parquet_root,
                max_date_str=eod_args.max_date,
                workers=eod_args.workers,
            )
        )
    try:
        main()
    except KeyboardInterrupt:
        log('Stopped by KeyboardInterrupt', level='WARN')
    except Exception as fatal_exc:
        log_exception('Fatal unhandled exception in main loop', fatal_exc, level='CRITICAL')
        raise
