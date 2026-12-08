"""order_log.py -- per-order log, Kite-terminal style: one row per leg order actually sent
(MAIN / HEDGE), written to orders_log.csv next to options_tradebook.csv.

Used ONLY when env ZB_ORDER_LOG=1 (wired in auto_run.py). options_tradebook.csv, final_daily_pnl.csv
and the daily logs are not touched. Standard library only.

Flow
  LogicEngine._place_live_order -> note_placed(symbol, txn, order_id)   (after each accepted broker order)
  PositionsEngine               -> leg(...) / failed(...)               (once the engine fill is known)
  Paper mode : row is COMPLETE immediately, Order_ID blank.
  Live mode  : row starts PENDING with the engine price; a daemon thread polls
               kite.order_history(order_id) every poll_gap s for up to poll_seconds and rewrites
               Price (broker average_price) + Status (COMPLETE / REJECTED / CANCELLED). No final status in
               time -> UNCONFIRMED (engine price kept). DISPLAY ONLY: PnL, commission and positions keep
               using the engine prices.
"""
import csv
import os
import threading
import time
import uuid
from datetime import datetime

from config import TRADEBOOK_FILE, params

ORDERS_LOG_FILE = os.path.join(os.path.dirname(TRADEBOOK_FILE), 'orders_log.csv')
COLUMNS = ['Seq', 'Date', 'Time', 'Type', 'Instrument', 'Role', 'Action', 'Qty', 'Price', 'Status',
           'Index', 'Reason', 'Pos', 'Order_ID', 'PnL', 'Note']
FINAL_STATUSES = ('COMPLETE', 'REJECTED', 'CANCELLED')
POLL_SECONDS = 10.0
POLL_GAP = 1.0
STALE_NOTE_SEC = 120.0


def _num(x, default=0.0):
    try:
        return float(x)
    except (TypeError, ValueError):
        return default


def _fmt(x):
    """'' for blank / non-numeric, else 2-decimal string."""
    if x is None or x == '':
        return ''
    try:
        return f"{float(x):.2f}"
    except (TypeError, ValueError):
        return ''


def read_rows(path=None):
    """All rows of orders_log.csv in file (chronological) order; [] if the file is missing."""
    path = path or ORDERS_LOG_FILE
    try:
        with open(path, newline='', encoding='utf-8') as f:
            return list(csv.DictReader(f))
    except OSError:
        return []


class OrderLog:
    def __init__(self, logic, kite=None, path=None, poll_seconds=POLL_SECONDS, poll_gap=POLL_GAP):
        self.logic = logic
        self.kite = kite
        self.path = path or ORDERS_LOG_FILE
        self.poll_seconds = poll_seconds
        self.poll_gap = poll_gap
        self._lock = threading.RLock()
        self._placed = {}          # (symbol, TXN) -> (order_id, time placed)
        self._ensure()

    # ---------------------------------------------------------------- file helpers
    def _ensure(self):
        with self._lock:
            if not os.path.exists(self.path) or os.path.getsize(self.path) == 0:
                with open(self.path, 'w', newline='', encoding='utf-8') as f:
                    csv.writer(f).writerow(COLUMNS)

    def _append(self, row):
        with self._lock:
            self._ensure()
            with open(self.path, 'a', newline='', encoding='utf-8') as f:
                csv.DictWriter(f, fieldnames=COLUMNS).writerow(row)

    def _update(self, seq, **fields):
        with self._lock:
            rows = read_rows(self.path)
            hit = False
            for r in rows:
                if r.get('Seq') == seq:
                    r.update(fields)
                    hit = True
            if not hit:
                return
            tmp = self.path + '.tmp'
            with open(tmp, 'w', newline='', encoding='utf-8') as f:
                w = csv.DictWriter(f, fieldnames=COLUMNS)
                w.writeheader()
                w.writerows(rows)
            os.replace(tmp, self.path)

    def _row(self, symbol, txn, role, action, qty, price, status, index_price, reason, pos, order_id, pnl, note):
        now = datetime.now()
        try:
            qty = int(float(qty))
        except (TypeError, ValueError):
            qty = ''
        return {'Seq': uuid.uuid4().hex[:10], 'Date': now.strftime('%Y-%m-%d'), 'Time': now.strftime('%H:%M:%S'),
                'Type': str(txn).upper(), 'Instrument': symbol, 'Role': role, 'Action': action, 'Qty': qty,
                'Price': _fmt(price), 'Status': status, 'Index': _fmt(index_price), 'Reason': str(reason or ''),
                'Pos': pos, 'Order_ID': order_id, 'PnL': _fmt(pnl), 'Note': note}

    # ---------------------------------------------------------------- order ids
    def note_placed(self, symbol, txn, order_id):
        """Called by LogicEngine._place_live_order for every order the broker accepted."""
        with self._lock:
            self._placed[(str(symbol), str(txn).upper())] = (str(order_id), time.time())

    def _take(self, symbol, txn):
        with self._lock:
            hit = self._placed.pop((str(symbol), str(txn).upper()), None)
        if hit and time.time() - hit[1] <= STALE_NOTE_SEC:
            return hit[0]
        return ''

    # ---------------------------------------------------------------- public API
    def leg(self, symbol, txn, role, action, qty, price, index_price, reason, pos, pnl=''):
        """Log one leg order that went out. Returns the row Seq."""
        live = params.get('live_trading') == 'On'
        oid = self._take(symbol, txn)
        if not live:
            status, note = 'COMPLETE', ''
        elif oid:
            status, note = 'PENDING', ''
        else:
            status, note = 'REJECTED', 'order not placed'
        row = self._row(symbol, txn, role, action, qty, price, status, index_price, reason, pos, oid, pnl, note)
        self._append(row)
        if live and oid and self.kite is not None:
            threading.Thread(target=self._poll, args=(row['Seq'], symbol, oid), daemon=True).start()
        return row['Seq']

    def failed(self, symbol, txn, role, action, qty, index_price, reason, pos, why):
        """Log a leg order that could not be placed (engine returned Hedge Fail / Main Fail / Cover Fail)."""
        row = self._row(symbol, txn, role, action, qty, '', 'REJECTED', index_price, reason, pos, '', '', why)
        self._append(row)
        return row['Seq']

    # ---------------------------------------------------------------- broker confirmation (live)
    def _poll(self, seq, symbol, oid):
        deadline = time.time() + self.poll_seconds
        while time.time() < deadline:
            time.sleep(self.poll_gap)
            try:
                hist = self.kite.order_history(oid)
                last = hist[-1] if hist else None
            except Exception:
                continue
            if not last:
                continue
            st = str(last.get('status', '')).upper()
            if st not in FINAL_STATUSES:
                continue
            fields = {'Status': st}
            avg = _num(last.get('average_price'))
            if st == 'COMPLETE' and avg > 0:
                fields['Price'] = f"{avg:.2f}"
            if st != 'COMPLETE':
                fields['Note'] = str(last.get('status_message') or last.get('status_message_raw') or '')[:200]
            self._update(seq, **fields)
            if st != 'COMPLETE':
                try:
                    self.logic.log_action(f"❌ BROKER {st}: {symbol} (order {oid}) {fields.get('Note', '')}")
                except Exception:
                    pass
            return
        self._update(seq, Status='UNCONFIRMED', Note=f'no final broker status in {self.poll_seconds:g}s')
