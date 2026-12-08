"""Order History (individual orders, Kite style) and Closed Positions cards.

Rendered by auto_run._build_v2_page ONLY when env ZB_ORDER_LOG=1; with the flag off this module is
never imported. Orders come from orders_log.csv (order_log.py), closed positions from the unchanged
options_tradebook.csv (rows with Status = CLOSED). Standard library + NiceGUI only (no pandas)."""
import csv
from datetime import datetime

from nicegui import ui

from config import TRADEBOOK_FILE
from order_log import read_rows

SCOPES = ['Today', 'All']


def _col(name, label, align='left'):
    return {'name': name, 'label': label, 'field': name, 'align': align, 'sortable': False}


def orders_columns(scope):
    cols = [_col('Date', 'Date')] if scope == 'All' else []
    cols += [_col('Time', 'Time'), _col('Type', 'Type'), _col('Instrument', 'Instrument'), _col('Role', 'Role'),
             _col('Action', 'Action'), _col('Qty', 'Qty', 'right'), _col('Price', 'Price', 'right'),
             _col('Status', 'Status'), _col('Index', 'Index', 'right'), _col('Reason', 'Reason'),
             _col('Pos', 'Pos'), _col('Order_ID', 'Order ID'), _col('PnL', 'PnL', 'right')]
    return cols


def orders_table_rows(scope, today=None, path=None):
    """Newest first; 'Today' keeps only today's rows."""
    today = today or datetime.now().strftime('%Y-%m-%d')
    rows = [r for r in read_rows(path) if scope == 'All' or r.get('Date') == today]
    rows.reverse()
    return rows


def closed_columns(scope):
    cols = [_col('Date', 'Date')] if scope == 'All' else []
    cols += [_col('Index', 'Index'), _col('Side', 'Side'), _col('Strike', 'Strike', 'right'), _col('Qty', 'Qty', 'right'),
             _col('Open', 'Open'), _col('Close', 'Close'), _col('Entry', 'Entry', 'right'), _col('Exit', 'Exit', 'right'),
             _col('Hedge', 'Hedge'), _col('Index_In', 'Index In', 'right'), _col('Index_Out', 'Index Out', 'right'),
             _col('PnL', 'PnL', 'right'), _col('Trade_ID', 'ID')]
    return cols


def _f(x):
    try:
        return float(x)
    except (TypeError, ValueError):
        return 0.0


def _closed_row(r, k):
    opt = str(r.get('Type', '')).upper()
    kind = 'Call' if opt in ('CE', 'CALL') else ('Put' if opt in ('PE', 'PUT') else opt)
    side = f"{str(r.get('Direction') or 'SELL').title()} {kind}"
    hs = _f(r.get('Hedge_Strike'))
    hedge = (f"{hs:.0f} {_f(r.get('Open_Hedge_Price')):.2f}→{_f(r.get('Close_Hedge_Price')):.2f}") if hs > 0 else '—'
    return {'_k': k, 'Date': r.get('Date', ''), 'Index': r.get('Index_Type', ''), 'Side': side,
            'Strike': f"{_f(r.get('Main_Strike')):.0f}", 'Qty': f"{_f(r.get('Qty')):.0f}",
            'Open': r.get('Open_Time', ''), 'Close': r.get('Close_Time', ''),
            'Entry': f"{_f(r.get('Open_Main_Price')):.2f}", 'Exit': f"{_f(r.get('Close_Main_Price')):.2f}",
            'Hedge': hedge, 'Index_In': f"{_f(r.get('Open_Index_Price')):.2f}",
            'Index_Out': f"{_f(r.get('Close_Index_Price')):.2f}", 'PnL': f"{_f(r.get('Profit')):.2f}",
            'Trade_ID': r.get('Trade_ID', '')}


def closed_table_rows(scope, today=None, path=None):
    """CLOSED rows of options_tradebook.csv, newest close first; 'Today' keeps only today's rows."""
    today = today or datetime.now().strftime('%Y-%m-%d')
    try:
        with open(path or TRADEBOOK_FILE, newline='', encoding='utf-8') as f:
            raw = list(csv.DictReader(f))
    except OSError:
        return []
    out = [_closed_row(r, i) for i, r in enumerate(raw)
           if r.get('Status') == 'CLOSED' and (scope == 'All' or r.get('Date') == today)]
    out.sort(key=lambda r: (r['Date'], r['Close'], r['_k']), reverse=True)
    return out


def _make_table(cols, row_key):
    try:
        return ui.table(columns=cols, rows=[], row_key=row_key, pagination=0).classes('w-full text-xs').props('dense flat')
    except TypeError:       # older NiceGUI without the pagination argument
        return ui.table(columns=cols, rows=[], row_key=row_key).classes('w-full text-xs').props('dense flat')


def _card(title, scope_cb_holder):
    """Card shell: title, scope select (Today / All), Refresh button. Returns (select, scroll area ctx)."""
    with ui.row().classes('w-full justify-between items-center'):
        ui.label(title).classes('font-bold text-sm text-gray-700')
        with ui.row().classes('items-center gap-2'):
            sel = ui.select(SCOPES, value='Today', on_change=lambda e: scope_cb_holder['refresh']()).props(
                'dense outlined options-dense').classes('w-24 text-xs')
            ui.button('Refresh', on_click=lambda: scope_cb_holder['refresh']()).props('dense flat').classes('text-xs')
    return sel


def _safe(fn):
    def run():
        try:
            fn()
        except RuntimeError:
            pass            # browser client deleted; its timer dies with it
        except Exception as e:
            print(f"order_log_ui refresh error: {e}")
    return run


def render_order_history():
    """ORDER HISTORY (individual orders): one row per leg order, newest first."""
    holder = {}
    with ui.card().classes('w-full p-2 gap-2 border border-gray-300 rounded-xl shadow-sm mb-4'):
        sel = _card('ORDER HISTORY (Individual Orders)', holder)
        with ui.scroll_area().classes('w-full h-72'):
            tbl = _make_table(orders_columns('Today'), 'Seq')
            tbl.add_slot('body-cell-Type', '''<q-td :props="props"><q-badge :color="props.value === 'BUY' ? 'blue' : 'red'">{{ props.value }}</q-badge></q-td>''')
            tbl.add_slot('body-cell-Status', '''<q-td :props="props"><q-badge :color="props.value === 'COMPLETE' ? 'green' : (props.value === 'PENDING' ? 'orange' : (props.value === 'UNCONFIRMED' ? 'grey' : 'red'))">{{ props.value }}<q-tooltip v-if="props.row.Note">{{ props.row.Note }}</q-tooltip></q-badge></q-td>''')
            tbl.add_slot('body-cell-PnL', '''<q-td :props="props" :class="props.value > 0 ? 'text-green-700 text-weight-bold' : (props.value < 0 ? 'text-red-700 text-weight-bold' : '')">{{ props.value }}</q-td>''')

    def refresh():
        tbl.columns = orders_columns(sel.value)
        tbl.rows = orders_table_rows(sel.value)
        tbl.update()

    holder['refresh'] = _safe(refresh)
    holder['refresh']()
    ui.timer(10.0, holder['refresh'])


def render_closed_positions():
    """CLOSED POSITIONS: one row per closed position (or partial-exit chunk) from options_tradebook.csv."""
    holder = {}
    with ui.card().classes('w-full p-2 gap-2 border border-gray-300 rounded-xl shadow-sm mb-4'):
        sel = _card('CLOSED POSITIONS', holder)
        with ui.scroll_area().classes('w-full h-64'):
            tbl = _make_table(closed_columns('Today'), '_k')
            tbl.add_slot('body-cell-Side', '''<q-td :props="props" :class="props.value.startsWith('Buy') ? 'text-green-700' : 'text-red-700'">{{ props.value }}</q-td>''')
            tbl.add_slot('body-cell-PnL', '''<q-td :props="props" :class="props.value > 0 ? 'text-green-700 text-weight-bold' : (props.value < 0 ? 'text-red-700 text-weight-bold' : '')">{{ props.value }}</q-td>''')

    def refresh():
        tbl.columns = closed_columns(sel.value)
        tbl.rows = closed_table_rows(sel.value)
        tbl.update()

    holder['refresh'] = _safe(refresh)
    holder['refresh']()
    ui.timer(10.0, holder['refresh'])
