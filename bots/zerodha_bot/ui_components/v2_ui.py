"""
ui_components/v2_ui.py -- Positions V2 UI (used only when logic.v2 is set; see auto_run._build_v2_page).

Four entry cards (Sell Call / Buy Put on the red side, Sell Put / Buy Call on the green side),
Open Positions (one row per position, EXIT + CLOSE always visible, a collapsible Stops / Targets
editor), and Open Orders (pending entries + every premium/index exit, editable in place).

All trading logic lives in positions_engine.PositionsEngine; this module only reads its state and
calls its public methods (open_from_card, preview_card, validate_strike, set_exit, cancel_exit,
partial_exit, close_position, breached_now). Drafts (typed-but-unsaved values) never touch the
engine until Set / Modify / OPEN NOW / ARM is clicked.
"""
import csv
import os
from datetime import datetime

from nicegui import ui

from config import params, INDICES, ui_refs, TRADEBOOK_FILE
from positions_engine import CARDS, EXIT_KINDS

ORDER_TYPES = ['Market', 'Limit', 'Stop-Market']
STRIKE_MODES = ['ATM', 'ITM', 'OTM', 'Exact']
FIRE_ON = ['Live', '1m', '5m', '15m', '60m']
PERIODS = ['Current', '1m', '5m', '15m']
SLOT_KINDS = ('prem_stop', 'prem_tgt', 'idx_stop', 'idx_tgt')          # editable in Open Orders
EXIT_LABEL = {'pnl_stop': 'PnL stop ₹', 'pnl_tgt': 'PnL target ₹', 'prem_stop': 'Prem stop',
              'prem_tgt': 'Prem target', 'idx_stop': 'Idx stop', 'idx_tgt': 'Idx target'}
CHIP_LABEL = {'pnl_stop': 'PnL Stop', 'pnl_tgt': 'PnL Tgt', 'prem_stop': 'Prem Stop',
              'prem_tgt': 'Prem Tgt', 'idx_stop': 'Idx Stop', 'idx_tgt': 'Idx Tgt'}
CARD_STYLE = {
    'call': dict(title='Sell Call', sub='Open Short', red=True),
    'bput': dict(title='Buy Put', sub='Bearish', red=True),
    'put': dict(title='Sell Put', sub='Open Long', red=False),
    'bcall': dict(title='Buy Call', sub='Bullish', red=False),
}
DEFAULT_DRAFT = {'order_type': 'Market', 'trigger': '', 'mode': 'ITM', 'steps': '1', 'exact': '', 'qty': '1', 'fire_on': 'Live'}
CSS = """<style>
.zb-sm .q-field__control{height:32px!important;min-height:32px!important}
.zb-sm .q-field__native,.zb-sm .q-field__input{font-size:12px!important;padding:0 6px!important;min-height:32px!important}
.zb-lg .q-field__control{height:40px!important;min-height:40px!important}
.zb-lg .q-field__native{font-size:14px!important}
.zb-md .q-field__control{height:36px!important;min-height:36px!important}
.zb-md .q-field__native,.zb-md .q-field__input{font-size:14px!important;min-height:36px!important}
</style>"""
CHIP_BASE = 'text-[10px] px-2 py-0.5 rounded-full border '
CHIP_OFF = CHIP_BASE + 'bg-gray-100 text-gray-500 border-gray-200'
CHIP_WORKING = CHIP_BASE + 'bg-green-100 text-green-800 border-green-300'
CHIP_DEFERRED = CHIP_BASE + 'bg-amber-100 text-amber-800 border-amber-300'


# ------------------------------------------------------------------ small helpers
def _lot_size(index):
    return int(INDICES[index]['lot_size'])


def _fmt(v):
    try:
        v = float(v)
        s = f"{v:.2f}"
        return s if float(s) == v else f"{v:.10g}"      # always >= 2 decimals, never rounded
    except (ValueError, TypeError):
        return ''


def _pnl_cls(v):
    r = round(v)
    return 'text-green-600' if r > 0 else ('text-red-600' if r < 0 else 'text-gray-500')


def _label(pos):
    return f"{pos['index']} {int(pos['main']['strike'])} {pos['type']}"


def _decode_offset(v):
    """strike_offset -> (mode, steps, exact text): |v|<1000 relative, >=1000 explicit strike."""
    try:
        v = float(v)
    except (ValueError, TypeError):
        v = 1.0
    if abs(v) >= 1000:
        return 'Exact', 1, f"{v:g}"
    if v == 0:
        return 'ATM', 1, ''
    return ('ITM' if v > 0 else 'OTM'), max(1, int(round(abs(v)))), ''


def _confirm(title, body, on_confirm, label='Continue'):
    with ui.dialog() as dlg, ui.card().classes('p-4 gap-2 max-w-md'):
        ui.label(title).classes('font-bold text-base')
        ui.label(body).classes('text-sm text-gray-700')
        with ui.row().classes('w-full justify-end gap-2 mt-2'):
            ui.button('Cancel', on_click=dlg.close).props('flat dense')

            def _go():
                dlg.close()
                on_confirm()
            ui.button(label, on_click=_go).props('dense color=primary')
    dlg.open()


def _inject_css():
    """Once per page: small input / big dropdown helper classes used by the exit editors and orders table."""
    client = ui.context.client
    if getattr(client, '_zb_css', False):
        return
    ui.add_head_html(CSS)
    client._zb_css = True


def _stale(e):
    """True for the 'client has been deleted' RuntimeError raised by a tab that disconnected."""
    return 'client' in str(e).lower() and 'deleted' in str(e).lower()


# ------------------------------------------------------------------ banner index selector
def index_selector(engine):
    """Banner NIFTY/SENSEX control for Positions V2: pick, then press Set to apply the index to the
    global default and to all four entry cards at once (each card can still be changed alone)."""
    draft = {'index': params['trading_index']}
    ui.radio(list(INDICES.keys()), value=draft['index']).bind_value(draft, 'index').props('inline dense')

    def apply():
        idx = draft['index']
        if idx not in INDICES:
            return
        params['trading_index'] = idx
        for c in CARDS:
            params[f'{c}_index'] = idx
        ui.notify(f"Index {idx} set on all four entry cards", type='positive')
    ui.button('Set', on_click=apply).props('dense size=sm color=orange-8 no-caps')
    return {'draft': draft, 'apply': apply}


def adapt_banner(engine):
    """Called right after the banner is built (V2 page only), without touching the banner code:
    (1) hides the CALL/PUT POSITION cards (they stay in the page and keep being updated by
    update_ui, so nothing else changes); (2) hides the banner's global NIFTY/SENSEX radio and
    puts index_selector (radio + Set) in its place."""
    el = ui_refs.get('call_status')
    card = el
    while card is not None and not isinstance(card, ui.card):
        card = card.parent_slot.parent if getattr(card, 'parent_slot', None) else None
    if card is not None and getattr(card, 'parent_slot', None) is not None:
        card.parent_slot.parent.style('display: none !important')       # the row holding both position cards
    wanted = list(INDICES.keys())
    radio = None
    for e in list(ui.context.client.elements.values()):
        if isinstance(e, ui.radio) and list(getattr(e, 'options', [])) == wanted:
            radio = e
            break
    if radio is None or getattr(radio, 'parent_slot', None) is None:
        return
    parent = radio.parent_slot.parent
    pos = list(parent.default_slot.children).index(radio)
    radio.style('display: none !important')
    with parent:
        wrapper = ui.row().classes('items-center gap-1 no-wrap')
        with wrapper:
            index_selector(engine)
    wrapper.move(parent, target_index=pos + 1)


# ------------------------------------------------------------------ entry cards
def entry_card(engine, card):
    st = CARD_STYLE[card]
    opt, direction = CARDS[card]
    red = st['red']
    bg = 'bg-red-50 border-red-200' if red else 'bg-green-50 border-green-200'
    btn_color = 'red-6' if red else 'green-6'
    draft = dict(DEFAULT_DRAFT)            # fixed blank form: CLEAR / CANCEL / ARM always return to this
    index_key = f'{card}_index'
    armed_key = f'{card}_armed'
    refs = {}

    def reset_form():
        """Puts every typed value (order type, trigger, strike mode/steps/exact, qty, fire on) back to
        the fixed blank defaults. Never touches an armed order or a position."""
        draft.update(DEFAULT_DRAFT)
        _show_exact_msg(True, '')

    def parse_lots():
        try:
            n = int(float(str(draft['qty']).strip()))
        except (ValueError, TypeError):
            return None
        return n if n >= 1 else None

    def offset_from_draft():
        mode = draft['mode']
        if mode == 'ATM':
            return True, 0
        if mode in ('ITM', 'OTM'):
            try:
                n = int(float(str(draft['steps']).strip()))
            except (ValueError, TypeError):
                return False, 'Check steps: enter a whole number, 1 or more'
            if n < 1:
                return False, 'Check steps: enter a whole number, 1 or more'
            return True, (n if mode == 'ITM' else -n)
        raw = str(draft['exact']).strip().replace(',', '')
        if not raw:
            return False, 'Check strike: enter a strike'
        ok, msg = engine.validate_strike(card, raw)
        _show_exact_msg(ok, msg)
        if not ok:
            return False, f'Check strike: {msg}'
        f = float(raw)
        return True, (int(f) if f.is_integer() else f)

    def _show_exact_msg(ok, msg):
        lbl = refs.get('exact_msg')
        if lbl is None:
            return
        lbl.set_text(msg)
        lbl.classes(add='text-green-700' if ok else 'text-red-600', remove='text-red-600' if ok else 'text-green-700')
        lbl.set_visibility(bool(msg))

    def on_exact_blur(_=None):
        raw = str(draft['exact']).strip()
        if not raw:
            _show_exact_msg(True, '')
            return
        ok, msg = engine.validate_strike(card, raw)
        _show_exact_msg(ok, msg if ok else f'Check strike: {msg}')

    def step_field(key, delta, minimum=1):
        try:
            n = int(float(str(draft[key]).strip()))
        except (ValueError, TypeError):
            n = minimum
        draft[key] = str(max(minimum, n + delta))
        refs[key].set_value(draft[key])

    def submit():
        lots = parse_lots()
        if lots is None:
            ui.notify('Qty must be a whole number of lots, 1 or more', type='warning')
            return
        ok, off = offset_from_draft()
        if not ok:
            ui.notify(off, type='warning')
            return
        order_type = draft['order_type']
        trig = 0.0
        if order_type != 'Market':
            try:
                trig = float(str(draft['trigger']).strip())
            except (ValueError, TypeError):
                trig = 0.0
            if trig <= 0:
                ui.notify('Enter a trigger price above 0', type='warning')
                return
        pv = engine.preview_card(card, lots, off)
        if pv['action'] == 'block':
            ui.notify(f"Blocked: {pv['msg']}", type='negative')
            return
        if pv['action'] == 'error' and order_type == 'Market':
            ui.notify(pv['msg'], type='negative')
            return
        if pv['action'] == 'net':
            ex = pv['existing']
            lot = _lot_size(ex['index'])
            new_lots = pv['qty'] // lot
            ex_lots = ex['qty'] // lot
            matched = min(new_lots, ex_lots)
            rest = ex_lots - matched
            extra = new_lots - matched
            tail = (f"and leave {rest} lot{'s' if rest != 1 else ''} open." if extra == 0 else
                    f"and open the other {extra} lot{'s' if extra != 1 else ''} as a new {direction} position.")
            body = (f"{st['title']} {pv['label']} x {new_lots} lots meets your open {ex['direction']} {_label(ex)} "
                    f"x {ex_lots} lots. Continuing will cover {matched} lot{'s' if matched != 1 else ''} of it "
                    f"(and sell the matching hedge, if any), realize its PnL, {tail}")
            _confirm('This order may offset an existing position', body,
                     lambda: proceed(lots, off, order_type, trig, True))
            return
        proceed(lots, off, order_type, trig, False)

    def proceed(lots, off, order_type, trig, net_ok):
        if order_type == 'Market':
            ok, msg = engine.open_from_card(card, lots, off, reason='Market (Immediate)', net_ok=net_ok)
            ui.notify(msg, type='positive' if ok else 'negative')
            return
        params[f'{card}_order_type'] = order_type
        params[f'{card}_trigger_price'] = trig
        params[f'{card}_fire_on'] = draft['fire_on']
        params[f'{card}_qty'] = lots
        params[f'{card}_strike_offset'] = off
        params[f'{card}_new_stop'] = ''
        params[f'{card}_new_target'] = ''
        params[f'{card}_net_ok'] = bool(net_ok)
        params[f'{card}_armed_at'] = datetime.now()
        params[armed_key] = True
        ui.notify(f"{st['title']} ARMED: {order_type} @ {_fmt(trig)} ({draft['fire_on']})", type='positive')
        reset_form()                 # the order now lives in Open Orders: leave the form empty

    def cancel():
        was = params.get(armed_key, False)
        _se = getattr(engine, 'stop_engine', None)
        if _se is not None and hasattr(_se, 'cancel_card_job'):
            _se.cancel_card_job(card)          # also drops an entry that is waiting for its candle
        params[armed_key] = False
        params[f'{card}_armed_at'] = None
        params[f'{card}_net_ok'] = False
        params[f'{card}_new_stop'] = ''
        params[f'{card}_new_target'] = ''
        reset_form()
        if was:
            engine.logic.log_action(f"{st['title']} order cancelled")
        ui.notify(f"{st['title']} order cancelled" if was else f"{st['title']} form cleared", type='info')

    def clear():
        reset_form()
        ui.notify(f"{st['title']} form cleared", type='info')

    with ui.card().classes(f'w-full p-3 gap-1 {bg} border shadow-sm rounded-xl'):
        with ui.row().classes('w-full items-center justify-between'):
            with ui.row().classes('items-baseline gap-1'):
                ui.label(st['title']).classes('font-bold text-sm uppercase')
                ui.label(st['sub']).classes('text-[10px] text-gray-500')
            ui.toggle(list(INDICES.keys()), value=params.get(index_key, params['trading_index'])) \
                .bind_value(params, index_key).props('dense size=sm no-caps')
        ui.label('Stop-Market fires on breakout confirmation; Limit fires on a better price.') \
            .classes('text-[10px] text-gray-500')
        with ui.row().classes('w-full items-center gap-x-3 gap-y-0'):
            ui.radio(ORDER_TYPES, value=draft['order_type']).bind_value(draft, 'order_type').props('inline dense')
            ui.element('div').classes('w-px h-4 bg-gray-400 self-center')
            ui.radio(STRIKE_MODES, value=draft['mode']).bind_value(draft, 'mode').props('inline dense')
        with ui.row().classes('w-full gap-2 items-center'):
            ui.input('Trigger Price').bind_value(draft, 'trigger').props('outlined dense bg-color=white').classes('grow')
            steps_row = ui.row().classes('grow items-center gap-1 no-wrap')
            steps_row.bind_visibility_from(draft, 'mode', backward=lambda m: m in ('ITM', 'OTM'))
            with steps_row:
                ui.button(icon='remove', on_click=lambda: step_field('steps', -1)).props('flat dense round size=sm')
                refs['steps'] = ui.input('Steps').bind_value(draft, 'steps') \
                    .props('outlined dense bg-color=white hide-bottom-space').classes('grow text-center')
                ui.button(icon='add', on_click=lambda: step_field('steps', 1)).props('flat dense round size=sm')
            refs['exact'] = ui.input('Strike (e.g. 25000)').bind_value(draft, 'exact') \
                .props('outlined dense bg-color=white hide-bottom-space').classes('grow')
            refs['exact'].bind_visibility_from(draft, 'mode', backward=lambda m: m == 'Exact')
            refs['exact'].on('blur', on_exact_blur)
        refs['exact_msg'] = ui.label('').classes('w-full text-xs')
        refs['exact_msg'].set_visibility(False)
        with ui.row().classes('w-full gap-2 items-center'):
            with ui.row().classes('grow items-center gap-1 no-wrap'):
                ui.button(icon='remove', on_click=lambda: step_field('qty', -1)).props('flat dense round size=sm')
                refs['qty'] = ui.input('Qty (Lots)').bind_value(draft, 'qty') \
                    .props('outlined dense bg-color=white hide-bottom-space').classes('grow text-center')
                ui.button(icon='add', on_click=lambda: step_field('qty', 1)).props('flat dense round size=sm')
            ui.select(FIRE_ON, value=draft['fire_on'], label='Fire on').bind_value(draft, 'fire_on') \
                .props('outlined dense bg-color=white').classes('grow')
        ui.label().classes('text-[10px] text-gray-500 -mt-1').bind_text_from(
            params, index_key, backward=lambda i: f"1 lot = {_lot_size(i)} qty ({i})")
        armed = ui.label().classes('w-full text-center text-xs font-bold text-white bg-green-600 rounded p-1')
        armed.bind_visibility_from(params, armed_key)
        armed.bind_text_from(params, armed_key, backward=lambda a: (
            f"ARMED: {params.get(f'{card}_order_type')} @ {_fmt(params.get(f'{card}_trigger_price'))} "
            f"({params.get(f'{card}_fire_on')})" if a else ''))
        with ui.row().classes('w-full gap-2'):
            primary = ui.button(on_click=submit).props(f'color={btn_color} no-caps').classes('grow font-bold')
            primary.bind_text_from(draft, 'order_type', backward=lambda t: 'OPEN NOW' if t == 'Market' else 'ARM')
            primary.bind_enabled_from(params, armed_key, backward=lambda a: not a)
            ui.button('CANCEL', on_click=cancel).props('color=blue-grey-5 no-caps').classes('grow font-bold')
            ui.button('CLEAR', on_click=clear).props('color=blue-grey-3 no-caps').classes('grow font-bold')
    return {'draft': draft, 'submit': submit, 'cancel': cancel, 'clear': clear, 'refs': refs}


# ------------------------------------------------------------------ exit editors (shared by rows and orders)
def _slot_text(kind, slot, pos):
    if slot['state'] == 'off' or slot['val'] == '':
        return f"{CHIP_LABEL[kind]}: not set", CHIP_OFF
    t = f"{CHIP_LABEL[kind]} {_fmt(slot['val'])}"
    if not kind.startswith('pnl'):
        t += f" {slot['period']}"
    t += f" {slot['state']}"
    if str(slot.get('lots', '')).strip() != '':
        t += f" ({slot['lots']} of {pos['qty'] // _lot_size(pos['index'])} lots)"
    return t, (CHIP_WORKING if slot['state'] == 'working' else CHIP_DEFERRED)


class _ExitDraft:
    """Typed-but-unsaved values of one exit slot, shared by a Set/Modify control. Re-syncs from
    the engine's slot whenever the user hasn't touched it (dirty=False)."""

    def __init__(self, engine, pid, kind):
        self.engine, self.pid, self.kind = engine, pid, kind
        self.dirty = False
        self.busy = False
        self.widgets = {}

    def touch(self, _=None):
        if not self.busy:
            self.dirty = True

    def sync(self):
        pos = self.engine.find(self.pid)
        if not pos or self.dirty:
            return
        slot = pos['exits'][self.kind]
        self.busy = True
        try:
            self.widgets['val'].set_value(_fmt(slot['val']) if slot['val'] != '' else '')
            if 'period' in self.widgets:
                self.widgets['period'].set_value(slot['period'])
                self.widgets['lots'].set_value(str(slot['lots']) if str(slot['lots']).strip() != '' else '')
        finally:
            self.busy = False

    def values(self):
        w = self.widgets
        return (w['val'].value, w['period'].value if 'period' in w else 'Current',
                w['lots'].value if 'lots' in w else '')

    def apply(self):
        pos = self.engine.find(self.pid)
        if not pos:
            ui.notify('Position no longer open', type='warning')
            return
        val, period, lots = self.values()
        label = EXIT_LABEL[self.kind]

        def do_set():
            ok, msg = self.engine.set_exit(self.pid, self.kind, val, period, lots)
            if ok:
                self.dirty = False
                ui.notify(f"{_label(pos)} {label} set", type='positive')
            else:
                ui.notify(msg, type='negative')

        if self.engine.breached_now(self.pid, self.kind, val):
            _confirm('Already breached',
                     f"{label} {_fmt(val)} on {_label(pos)} is already breached at the current price, so it will "
                     f"exit on the next tick (or the next candle close for 1m/5m/15m). Set it anyway?", do_set, 'Set anyway')
        else:
            do_set()

    def reset(self):
        ok, msg = self.engine.cancel_exit(self.pid, self.kind)
        self.dirty = False
        if ok:
            ui.notify(f"{EXIT_LABEL[self.kind]} cancelled", type='info')
        else:
            ui.notify(msg, type='negative')


def _exit_line(engine, pid, kind):
    """One Stop / Target line: colour chip, small value box, big period dropdown, small lots box,
    big Set and clear buttons. Returns the _ExitDraft."""
    d = _ExitDraft(engine, pid, kind)
    is_pnl = kind.startswith('pnl')
    is_stop = kind.endswith('stop')
    ui.label('STOP' if is_stop else 'TARGET').classes(
        'text-[10px] font-bold tracking-wider rounded text-center py-1 w-14 '
        + ('bg-red-100 text-red-700' if is_stop else 'bg-green-100 text-green-700'))
    d.widgets['val'] = ui.input(on_change=d.touch).props('outlined dense bg-color=white hide-bottom-space').classes('zb-sm w-24')
    if not is_pnl:
        d.widgets['period'] = ui.select(PERIODS, value='Current', on_change=d.touch) \
            .props('outlined dense bg-color=white hide-bottom-space').classes('zb-lg w-32')
        d.widgets['lots'] = ui.input(on_change=d.touch) \
            .props('outlined dense bg-color=white hide-bottom-space placeholder=all').classes('zb-sm w-16')
    ui.element('div').classes('grow')
    ui.button('Set', on_click=d.apply).props('no-caps unelevated color=primary').classes('h-10 px-5 font-semibold text-sm')
    ui.button('×', on_click=d.reset).props('no-caps outline color=grey-7').classes('h-10 w-10 text-lg')
    d.sync()
    return d


# ------------------------------------------------------------------ open positions
def _kv(title, cls='font-mono text-sm'):
    """A small right-aligned title/value pair; returns the value label."""
    with ui.column().classes('gap-0 items-end'):
        ui.label(title).classes('text-[9px] uppercase text-gray-500')
        return ui.label('-').classes(cls)


def _group(first=False):
    return ui.row().classes('items-center no-wrap gap-3 px-3 ' + ('' if first else 'border-l border-gray-400'))


def _position_row(engine, pid):
    pos = engine.find(pid)
    bearish = (pos['type'] == 'CE') == (pos['direction'] == 'SELL')     # same red/green as the entry cards
    tint = 'bg-red-50 border-red-200' if bearish else 'bg-green-50 border-green-200'
    refs, drafts = {}, {}
    with ui.card().classes(f'w-full p-2 gap-1 {tint} border shadow-sm'):
        with ui.row().classes('w-full items-center gap-y-1'):
            refs['sym'] = ui.label(_label(pos)).classes('font-mono font-bold text-sm')
            ui.label('BUY' if pos['direction'] == 'BUY' else 'SELL').classes('text-[10px] font-bold px-2 py-0.5 rounded bg-white mx-2')
            ui.label(f"pos {pos['pos_no']}").classes('text-[10px] text-gray-500')
            ui.element('div').classes('grow')
            with _group(first=True):
                refs['idx_entry'] = _kv('Index entry')
                refs['idx_now'] = _kv('Index now')
            with _group():
                refs['entry'] = _kv('Entry')
                refs['ltp'] = _kv('LTP')
            with _group():
                refs['qty'] = _kv('Qty')
            with _group():
                refs['realized'] = _kv('Realized')
                refs['unrealized'] = _kv('Unrealized')
                refs['total'] = _kv('Total')
        with ui.row().classes('w-full gap-1'):
            for kind in EXIT_KINDS:
                refs[f'chip_{kind}'] = ui.label('').classes(CHIP_OFF)
        # Always-visible actions (outside the collapsible editor)
        with ui.row().classes('w-full items-center gap-2 mt-1'):
            ui.label('Exit lots').classes('text-[11px] text-gray-500')
            refs['exit_lots'] = ui.input(value='1').props('outlined dense bg-color=white hide-bottom-space').classes('zb-sm w-16')

            def do_exit():
                p = engine.find(pid)
                if not p:
                    return
                try:
                    n = int(float(str(refs['exit_lots'].value).strip()))
                except (ValueError, TypeError):
                    ui.notify('Exit lots must be a whole number', type='warning')
                    return
                lot = _lot_size(p['index'])
                if n < 1:
                    ui.notify('Exit at least 1 lot', type='warning')
                    return
                if n * lot >= p['qty']:
                    ui.notify('That is the whole position: use CLOSE', type='warning')
                    return

                def go():
                    ok, msg = engine.partial_exit(pid, n)
                    ui.notify(msg, type='positive' if ok else 'negative')
                _confirm('Exit at market', f"Exit {n} lot{'s' if n != 1 else ''} of {_label(p)} at market?", go, 'Exit')

            def do_close():
                ok, msg = engine.close_position(pid, 'Manual Close')
                ui.notify(msg, type='positive' if ok else 'negative')
            def do_add():
                p = engine.find(pid)
                if not p:
                    return
                n = engine._lots_int(refs['add_lots'].value)
                if n is None:
                    ui.notify('Add lots must be a whole number, 1 or more', type='warning')
                    return
                if refs['add_type'].value == 'Market':
                    def go():
                        ok, msg = engine.add_market(pid, n)
                        ui.notify(msg, type='positive' if ok else 'negative')
                    _confirm('Add at market', f"Add {n} lot{'s' if n != 1 else ''} to {_label(p)} at market?", go, 'Add')
                    return
                try:
                    price = float(str(refs['add_price'].value).strip())
                except (ValueError, TypeError):
                    price = 0.0
                if price <= 0:
                    ui.notify('Enter the index price for the limit add', type='warning')
                    return

                def place():
                    ok, msg, _ = engine.place_add_limit(pid, n, price)
                    ui.notify(msg, type='positive' if ok else 'negative')
                if engine.add_limit_breached_now(pid, price):
                    _confirm('Already reachable', f"The index is already at or past {_fmt(price)}, so this add will fill on the next "
                             f"tick. Place it anyway?", place, 'Place anyway')
                else:
                    place()
            ui.button('EXIT (Market)', on_click=do_exit).props('no-caps unelevated color=orange-8').classes('h-9 px-4 text-sm font-semibold')
            ui.element('div').classes('w-px h-7 bg-gray-400 mx-2')
            ui.label('Add lots').classes('text-[11px] text-gray-500')
            refs['add_lots'] = ui.input(value='1').props('outlined dense bg-color=white hide-bottom-space').classes('zb-sm w-16')
            refs['add_type'] = ui.select(['Market', 'Limit'], value='Market') \
                .props('outlined dense bg-color=white hide-bottom-space').classes('zb-lg w-32')
            refs['add_price'] = ui.input(label='Index price').props('outlined dense bg-color=white hide-bottom-space').classes('zb-sm w-28')
            refs['add_price'].bind_enabled_from(refs['add_type'], 'value', backward=lambda v: v == 'Limit')
            ui.button('ADD', on_click=do_add).props('no-caps unelevated color=green-7').classes('h-9 px-4 text-sm font-semibold')
            ui.element('div').classes('grow')
            ui.button('CLOSE', on_click=do_close).props('no-caps unelevated color=red-6').classes('h-9 px-4 text-sm font-semibold')
        with ui.expansion('Stops / Targets').classes('w-full').props('dense'):
            with ui.row().classes('w-full gap-3 items-start'):
                for title, accent, dot, pair in (
                        ('PnL (₹)', 'border-t-amber-500', 'bg-amber-500', ('pnl_stop', 'pnl_tgt')),
                        ('Index', 'border-t-blue-500', 'bg-blue-500', ('idx_stop', 'idx_tgt')),
                        ('Premium', 'border-t-purple-500', 'bg-purple-500', ('prem_stop', 'prem_tgt'))):
                    with ui.card().classes(f'grow basis-0 min-w-[340px] p-3 gap-3 bg-white border border-gray-200 border-t-4 {accent} shadow-none'):
                        with ui.row().classes('items-center gap-2'):
                            ui.element('div').classes(f'w-2.5 h-2.5 rounded-full {dot}')
                            ui.label(title).classes('text-sm font-bold text-gray-800')
                        for kind in pair:
                            with ui.row().classes('w-full items-center gap-2 no-wrap'):
                                drafts[kind] = _exit_line(engine, pid, kind)

    def update():
        p = engine.find(pid)
        if not p:
            return
        lot = _lot_size(p['index'])
        real = p.get('realized', 0.0)
        refs['sym'].set_text(_label(p))
        refs['idx_entry'].set_text(_fmt(p['index_entry_price']))
        refs['idx_now'].set_text(_fmt(p['index_current_price']))
        refs['entry'].set_text(f"{p['main']['entry_price']:.2f}")
        refs['ltp'].set_text(f"{p['main']['current_price']:.2f}")
        refs['qty'].set_text(f"{p['qty']} ({p['qty'] // lot} lot{'s' if p['qty'] // lot != 1 else ''})")
        for key, val in (('realized', real), ('unrealized', p['pnl']), ('total', real + p['pnl'])):
            refs[key].set_text(f"{val:+,.0f}" if round(val) != 0 else '0')
            refs[key].classes(replace=f"font-mono text-sm font-bold {_pnl_cls(val)}")
        for kind in EXIT_KINDS:
            text, cls = _slot_text(kind, p['exits'][kind], p)
            refs[f'chip_{kind}'].set_text(text)
            refs[f'chip_{kind}'].classes(replace=cls)
        for d in drafts.values():
            d.sync()
    update()
    return {'update': update, 'drafts': drafts, 'refs': refs, 'do_exit': do_exit, 'do_close': do_close, 'do_add': do_add}


_closed_cache = {'key': None, 'val': (0.0, [])}


def _closed_today():
    """(total, rows) of today's CLOSED rows in the tradebook CSV (stdlib csv, so it works with and
    without pandas, and it survives bot restarts). Partial exits are separate -P rows, so the sum is
    exactly the realized PnL of everything closed today."""
    try:
        key = (os.path.getmtime(TRADEBOOK_FILE), datetime.now().strftime('%Y-%m-%d'))
    except OSError:
        return 0.0, []
    if _closed_cache['key'] == key:
        return _closed_cache['val']
    rows, total = [], 0.0
    try:
        with open(TRADEBOOK_FILE, newline='', encoding='utf-8') as f:
            for r in csv.DictReader(f):
                if r.get('Date') != key[1] or r.get('Status') != 'CLOSED':
                    continue
                try:
                    pnl = float(r.get('Profit') or 0)
                    strike = float(r.get('Main_Strike') or 0)
                except ValueError:
                    continue
                total += pnl
                tid = str(r.get('Trade_ID', ''))
                rows.append({'time': r.get('Close_Time', ''), 'inst': f"{r.get('Index_Type', '')} {strike:g} {r.get('Type', '')}",
                             'dir': r.get('Direction', ''), 'qty': r.get('Qty', ''), 'pnl': pnl, 'partial': '-P' in tid})
    except (OSError, csv.Error):
        return 0.0, []
    rows.sort(key=lambda x: x['time'], reverse=True)
    _closed_cache['key'], _closed_cache['val'] = key, (round(total, 2), rows)
    return _closed_cache['val']


def render_positions(engine):
    _inject_css()
    state = {'ids': None, 'rows': {}, 'closed_sig': None}
    with ui.card().classes('w-full p-3 gap-2 shadow-sm'):
        with ui.row().classes('w-full items-center gap-3'):
            ui.label('OPEN POSITIONS').classes('font-bold text-sm text-gray-700')
            count = ui.label('0 positions').classes('text-[11px] text-gray-500')
            ui.element('div').classes('grow')
            with ui.column().classes('gap-0 items-end'):
                ui.label('Closed PnL today').classes('text-[10px] uppercase text-gray-500')
                with ui.row().classes('items-baseline gap-2'):
                    closed_total = ui.label('0').classes('font-mono text-lg font-bold text-gray-500')
                    closed_count = ui.label('0 trades').classes('text-[11px] text-gray-500')
                closed_chips = ui.row().classes('justify-end gap-1 max-w-[760px]')     # each closed trade's own PnL
        container = ui.column().classes('w-full gap-2')
        with ui.expansion('Closed trades today').classes('w-full').props('dense'):
            closed_box = ui.column().classes('w-full gap-0')

    def refresh_closed():
        total, rows = _closed_today()
        sig = (total, len(rows))
        closed_total.set_text(f"{total:+,.0f}" if round(total) != 0 else '0')
        closed_total.classes(replace=f"font-mono text-lg font-bold {_pnl_cls(total)}")
        closed_count.set_text(f"{len(rows)} trade{'s' if len(rows) != 1 else ''}")
        if sig == state['closed_sig']:
            return
        state['closed_sig'] = sig
        closed_chips.clear()
        with closed_chips:
            for r in rows[:8]:
                cls = ('bg-green-100 text-green-800 border-green-300' if round(r['pnl']) > 0 else
                       ('bg-red-100 text-red-800 border-red-300' if round(r['pnl']) < 0 else 'bg-gray-100 text-gray-600 border-gray-300'))
                ui.label(f"{str(r['time'])[:5]} {r['inst']} {r['pnl']:+,.0f}" + (' (partial)' if r['partial'] else '')) \
                    .classes(f'font-mono text-xs px-2 py-0.5 rounded-full border {cls}')
            if len(rows) > 8:
                ui.label(f'+{len(rows) - 8} more below').classes('text-xs text-gray-500 self-center')
        closed_box.clear()
        with closed_box:
            if not rows:
                ui.label('No trades closed yet today').classes('text-xs text-gray-400')
                return
            with ui.row().classes('w-full items-center gap-2 text-[10px] uppercase text-gray-400 border-b pb-1'):
                for text, w in (('Time', 'w-20'), ('Instrument', 'w-48'), ('Side', 'w-16'), ('Qty', 'w-16'), ('PnL', 'w-24')):
                    ui.label(text).classes(w)
            for r in rows:
                with ui.row().classes('w-full items-center gap-2 text-sm py-0.5'):
                    ui.label(str(r['time'])).classes('w-20 font-mono')
                    ui.label(r['inst'] + (' (partial)' if r['partial'] else '')).classes('w-48 font-mono')
                    ui.label(str(r['dir'])).classes('w-16')
                    ui.label(str(r['qty'])).classes('w-16')
                    ui.label(f"{r['pnl']:+,.0f}" if round(r['pnl']) != 0 else '0').classes(f"w-24 font-mono font-bold {_pnl_cls(r['pnl'])}")

    def tick():
        try:
            ids = tuple(p['id'] for p in engine.positions)
            if ids != state['ids']:
                state['ids'] = ids
                state['rows'].clear()
                container.clear()
                with container:
                    if not ids:
                        ui.label('No open positions').classes('text-xs text-gray-400')
                    for p in list(engine.positions):
                        state['rows'][p['id']] = _position_row(engine, p['id'])
            for r in state['rows'].values():
                r['update']()
            n = len(ids)
            count.set_text(f"{n} position{'s' if n != 1 else ''}")
            refresh_closed()
        except RuntimeError as e:
            if _stale(e):
                return
            raise
    tick()
    ui.timer(1.0, tick)
    return {'tick': tick, 'state': state, 'closed_total': closed_total, 'closed_count': closed_count, 'closed_box': closed_box,
            'closed_chips': closed_chips}


def render_chart_and_log(comp):
    """PnL curve (left) and Trade Event Log (right) side by side, same height. The legacy components
    are full-width cards, so each goes into its own half-width column; the log's scroll area is made
    taller so both cards line up."""
    with ui.row().classes('w-full no-wrap gap-2 px-0'):
        with ui.column().classes('w-1/2 min-w-0 gap-0'):
            comp.render_chart_row()
        with ui.column().classes('w-1/2 min-w-0 gap-0'):
            comp.render_log_row()
    box = ui_refs.get('activity_log_container')
    area = box.parent_slot.parent if box is not None and getattr(box, 'parent_slot', None) is not None else None
    if area is not None:
        area.classes(remove='h-32', add='h-[220px]')


# ------------------------------------------------------------------ open orders
# One standard table for pending entries, limit adds and exits. Fixed column widths so every row lines up.
COLS = {'type': 'w-20', 'inst': 'w-56', 'order': 'w-32', 'value': 'w-28', 'when': 'w-28', 'lots': 'w-20',
        'status': 'w-28', 'actions': 'w-44'}
ROW = 'w-full items-center gap-2 no-wrap py-1 border-b border-gray-100'
KIND_CLS = {'ENTRY': 'bg-blue-100 text-blue-700', 'ADD': 'bg-violet-100 text-violet-700', 'EXIT': 'bg-amber-100 text-amber-700'}
STATUS_CLS = {'armed': 'bg-green-100 text-green-800', 'working': 'bg-green-100 text-green-800',
              'deferred': 'bg-amber-100 text-amber-800', 'waiting': 'bg-gray-100 text-gray-700'}


def _order_signature(engine):
    exits = tuple((p['id'], k, p['exits'][k]['state'], str(p['exits'][k]['val']))
                  for p in engine.positions for k in SLOT_KINDS if p['exits'][k]['state'] != 'off')
    armed = tuple((c, params.get(f'{c}_order_type'), str(params.get(f'{c}_trigger_price')), params.get(f'{c}_fire_on'),
                   str(params.get(f'{c}_qty')), params.get(f'{c}_index'), str(params.get(f'{c}_strike_offset')))
                  for c in CARDS if params.get(f'{c}_armed'))
    adds = tuple((o['id'], o['pos_id'], o['lots'], o['price']) for o in engine.add_orders)
    return exits, armed, adds


class _RowDraft:
    """Typed-but-unsaved values of one Open Orders row; re-syncs from the live order while untouched."""

    def __init__(self, getter):
        self.getter, self.dirty, self.busy, self.w = getter, False, False, {}

    def touch(self, _=None):
        if not self.busy:
            self.dirty = True

    def sync(self):
        if self.dirty:
            return
        vals = self.getter()
        if vals is None:
            return
        self.busy = True
        try:
            for k, v in vals.items():
                self.w[k].set_value(v)
        finally:
            self.busy = False


def _modify_entry(engine, card, d):
    title = CARD_STYLE[card]['title']
    try:
        trig = float(str(d.w['val'].value).strip())
    except (ValueError, TypeError):
        trig = 0.0
    if trig <= 0:
        ui.notify('Enter a trigger price above 0', type='warning')
        return
    fire_on = d.w['when'].value
    if fire_on not in FIRE_ON:
        ui.notify('Pick when the order should fire', type='warning')
        return
    n = engine._lots_int(d.w['lots'].value)
    if n is None:
        ui.notify('Lots must be a whole number, 1 or more', type='warning')
        return
    if not params.get(f'{card}_armed'):
        ui.notify('That order is no longer pending', type='warning')
        return
    params[f'{card}_trigger_price'] = trig
    params[f'{card}_fire_on'] = fire_on
    params[f'{card}_qty'] = n
    params[f'{card}_armed_at'] = datetime.now()       # candle-based timing restarts from now
    engine.logic.log_action(f"{title} entry modified: trigger {_fmt(trig)}, fire on {fire_on}, {n} lot{'s' if n != 1 else ''}")
    d.dirty = False
    ui.notify(f"{title} entry modified", type='positive')


def render_open_orders(engine):
    _inject_css()
    state = {'sig': None, 'drafts': []}
    with ui.card().classes('w-full p-3 gap-2 shadow-sm'):
        with ui.row().classes('w-full items-center gap-3'):
            ui.label('OPEN ORDERS').classes('font-bold text-sm text-gray-700')
            count = ui.label('0 orders').classes('text-[11px] text-gray-500')
        with ui.element('div').classes('w-full overflow-x-auto'):
            body = ui.column().classes('w-full gap-0 min-w-[1120px]')

    def header():
        with ui.row().classes('w-full items-center gap-2 no-wrap pb-1 border-b-2 border-gray-200'):
            for key, text in (('type', 'Type'), ('inst', 'Instrument'), ('order', 'Order'), ('value', 'Value'),
                              ('when', 'When'), ('lots', 'Lots'), ('status', 'Status'), ('actions', 'Actions')):
                ui.label(text).classes(f'{COLS[key]} text-[11px] font-bold tracking-wider uppercase text-gray-500')

    def kind_chip(kind):
        ui.label(kind).classes(f"{COLS['type']} text-[11px] font-bold rounded text-center py-1 {KIND_CLS[kind]}")

    def status_pill(text):
        ui.label(text).classes(f"{COLS['status']} text-xs font-semibold rounded-full text-center py-1 {STATUS_CLS.get(text, STATUS_CLS['waiting'])}")

    def actions(modify_cb, cancel_cb):
        with ui.row().classes(f"{COLS['actions']} gap-1 no-wrap"):
            ui.button('Modify', on_click=modify_cb).props('no-caps unelevated color=primary').classes('h-9 px-3 text-sm font-semibold')
            ui.button('Cancel', on_click=cancel_cb).props('no-caps outline color=red-6').classes('h-9 px-3 text-sm font-semibold')

    def pos_cell(pos):
        with ui.column().classes(f"{COLS['inst']} gap-0"):
            ui.label(_label(pos)).classes('text-sm font-bold font-mono')
            ui.label(f"{pos['direction']} · pos {pos['pos_no']}").classes('text-xs text-gray-500')

    def entry_row(card):
        st = CARD_STYLE[card]
        mode, steps, exact = _decode_offset(params.get(f'{card}_strike_offset', 1))
        mode_txt = 'ATM' if mode == 'ATM' else (f'{mode} {steps}' if mode in ('ITM', 'OTM') else f'Exact {exact}')
        pv = engine.preview_card(card, params.get(f'{card}_qty', 1), params.get(f'{card}_strike_offset', 1))
        sym = pv.get('label') if pv.get('action') not in ('error', None) else None
        d = _RowDraft(lambda: {'val': _fmt(params.get(f'{card}_trigger_price')), 'when': str(params.get(f'{card}_fire_on')),
                               'lots': str(params.get(f'{card}_qty'))} if params.get(f'{card}_armed') else None)
        with ui.row().classes(ROW):
            kind_chip('ENTRY')
            with ui.column().classes(f"{COLS['inst']} gap-0"):
                ui.label(f"{st['title']} · {params.get(f'{card}_index')}").classes('text-sm font-bold')
                ui.label(mode_txt + (f' → {sym}' if sym else '')).classes('text-xs text-gray-500 font-mono')
            ui.label(str(params.get(f'{card}_order_type'))).classes(f"{COLS['order']} text-sm")
            d.w['val'] = ui.input(on_change=d.touch).props('outlined dense bg-color=white hide-bottom-space').classes(f"zb-md {COLS['value']}")
            d.w['when'] = ui.select(FIRE_ON, value='Live', on_change=d.touch).props('outlined dense bg-color=white hide-bottom-space').classes(f"zb-md {COLS['when']}")
            d.w['lots'] = ui.input(on_change=d.touch).props('outlined dense bg-color=white hide-bottom-space').classes(f"zb-md {COLS['lots']}")
            status_pill('armed')

            def cancel(c=card):
                se = getattr(engine, 'stop_engine', None)
                if se is not None and hasattr(se, 'cancel_card_job'):
                    se.cancel_card_job(c)
                params[f'{c}_armed'] = False
                params[f'{c}_armed_at'] = None
                params[f'{c}_net_ok'] = False
                engine.logic.log_action(f"{CARD_STYLE[c]['title']} order cancelled")
                ui.notify(f"{CARD_STYLE[c]['title']} order cancelled", type='info')
            actions(lambda c=card, dd=d: _modify_entry(engine, c, dd), cancel)
        d.sync()
        state['drafts'].append(d)

    def add_row(order):
        pos = engine.find(order['pos_id'])
        if pos is None:
            return
        oid = order['id']
        d = _RowDraft(lambda: next(({'val': _fmt(o['price']), 'lots': str(o['lots'])} for o in engine.add_orders if o['id'] == oid), None))
        with ui.row().classes(ROW):
            kind_chip('ADD')
            pos_cell(pos)
            ui.label('Add limit').classes(f"{COLS['order']} text-sm")
            d.w['val'] = ui.input(on_change=d.touch).props('outlined dense bg-color=white hide-bottom-space').classes(f"zb-md {COLS['value']}")
            ui.label('index price').classes(f"{COLS['when']} text-xs text-gray-500")
            d.w['lots'] = ui.input(on_change=d.touch).props('outlined dense bg-color=white hide-bottom-space').classes(f"zb-md {COLS['lots']}")
            status_pill('working')

            def modify(dd=d):
                ok, msg = engine.modify_add_limit(oid, dd.w['lots'].value, dd.w['val'].value)
                if ok:
                    dd.dirty = False
                ui.notify(msg, type='positive' if ok else 'negative')

            def cancel():
                ok = engine.cancel_add_limit(oid)
                ui.notify('Add limit cancelled' if ok else 'Order no longer pending', type='info' if ok else 'warning')
            actions(modify, cancel)
        d.sync()
        state['drafts'].append(d)

    def exit_row(pos, kind):
        slot = pos['exits'][kind]
        d = _ExitDraft(engine, pos['id'], kind)
        with ui.row().classes(ROW):
            kind_chip('EXIT')
            pos_cell(pos)
            ui.label(EXIT_LABEL[kind]).classes(f"{COLS['order']} text-sm")
            d.widgets['val'] = ui.input(on_change=d.touch).props('outlined dense bg-color=white hide-bottom-space').classes(f"zb-md {COLS['value']}")
            d.widgets['period'] = ui.select(PERIODS, value='Current', on_change=d.touch) \
                .props('outlined dense bg-color=white hide-bottom-space').classes(f"zb-md {COLS['when']}")
            d.widgets['lots'] = ui.input(on_change=d.touch) \
                .props('outlined dense bg-color=white hide-bottom-space placeholder=all').classes(f"zb-md {COLS['lots']}")
            status_pill(slot['state'])
            actions(d.apply, d.reset)
        d.sync()
        state['drafts'].append(d)

    def tick():
        try:
            sig = _order_signature(engine)
            if sig != state['sig']:
                state['sig'] = sig
                state['drafts'].clear()
                body.clear()
                with body:
                    exits, armed, adds = sig
                    if not exits and not armed and not adds:
                        ui.label('No open orders').classes('text-sm text-gray-400 py-2')
                    else:
                        header()
                        for c in CARDS:
                            if params.get(f'{c}_armed'):
                                entry_row(c)
                        for order in list(engine.add_orders):
                            add_row(order)
                        for pos in list(engine.positions):
                            for kind in SLOT_KINDS:
                                if pos['exits'][kind]['state'] != 'off':
                                    exit_row(pos, kind)
                n = len(sig[0]) + len(sig[1]) + len(sig[2])
                count.set_text(f"{n} order{'s' if n != 1 else ''}")
            for d in state['drafts']:
                d.sync()
        except RuntimeError as e:
            if _stale(e):
                return
            raise
    tick()
    ui.timer(1.0, tick)
    return {'tick': tick, 'state': state}
