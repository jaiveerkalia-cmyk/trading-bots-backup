import threading
import time
from redis_tick_client import RedisTickClient
from config import shared_state, INDICES


class TickerClient:
    def __init__(self, api_key, access_token, kite=None):
        # api_key and access_token kept for interface compatibility, not used here
        self.api_key = api_key
        self.access_token = access_token
        self._kite = kite

        self.live_market_data = {}
        self.tick_lock = threading.Lock()
        self.subscribed_tokens = list({v['token'] for v in INDICES.values()})

        self._client = RedisTickClient(self.live_market_data, self.tick_lock)
        self._poll_thread = None
        self._running = False

    def set_kite(self, kite):
        self._kite = kite

    def _build_stale_map(self):
        stale_map = {}
        for name, info in INDICES.items():
            tok = info.get('token')
            if tok:
                stale_map[tok] = f"{info['exchange']}:{info['name']}"
            fut_tok = shared_state.get(name, {}).get('fut_token')
            fut_sym = shared_state.get(name, {}).get('fut_symbol')
            if fut_tok and fut_sym:
                stale_map[fut_tok] = f"{info['segment']}:{fut_sym}"

        for pos in list(shared_state.get('positions') or []):
            if pos.get('status') != 'OPEN':
                continue
            seg = INDICES.get(pos.get('index'), {}).get('segment')
            if not seg:
                continue
            for leg_key in ('main', 'hedge'):
                leg = pos.get(leg_key)
                if leg and leg.get('token') and leg.get('symbol'):
                    stale_map[leg['token']] = f"{seg}:{leg['symbol']}"

        for side in ('Call', 'Put'):
            tr = (shared_state.get('active_trades') or {}).get(side)
            if not tr:
                continue
            idx = tr.get('index')
            seg = INDICES.get(idx, {}).get('segment') if idx else None
            for tok_k, sym_k in (('token', 'symbol'), ('hedge_token', 'hedge_symbol')):
                tok = tr.get(tok_k)
                sym = tr.get(sym_k)
                if tok and sym:
                    eff_seg = seg or ('BFO' if str(sym).startswith('SENSEX') else 'NFO')
                    stale_map[tok] = f"{eff_seg}:{sym}"
        return stale_map

    def subscribe_new(self, tokens_list):
        new_tokens = [t for t in tokens_list if t not in self.subscribed_tokens]
        if new_tokens:
            self._client.subscribe(new_tokens)
            self.subscribed_tokens.extend(new_tokens)

    def refresh_token(self, new_access_token):
        # No-op: Redis system handles auth centrally, no token needed here
        self.access_token = new_access_token

    def _poll_loop(self):
        """Background thread: reads live_market_data and writes into shared_state every second."""
        while self._running:
            try:
                if self._kite is not None:
                    stale_map = self._build_stale_map()
                    if stale_map:
                        self._client.refresh_if_stale(self._kite, stale_map, max_age=20.0, cooldown=10.0)

                with self.tick_lock:
                    data_snapshot = dict(self.live_market_data)

                for token, ltp in data_snapshot.items():
                    if ltp <= 0:
                        continue

                    # Update index (spot) prices
                    for name, info in INDICES.items():
                        if info['token'] == token:
                            shared_state[name]['ltp'] = ltp
                            break

                    # Update near-month futures prices (Futures Mode). Additive: fut_token
                    # is None until instrument_manager.get_near_month_future() resolves it
                    # during the daily scan and auto_run subscribes to it via
                    # subscribe_new(), so this loop is a no-op for futures until then, and
                    # never touches the existing spot 'ltp' path above.
                    for name in INDICES:
                        if shared_state[name].get('fut_token') == token:
                            shared_state[name]['fut_ltp'] = ltp
                            break

                    # Update option chain
                    if token in shared_state['option_chain']:
                        shared_state['option_chain'][token]['ltp'] = ltp

            except Exception as e:
                print(f"⚠️ Ticker Poll Error: {e}")

            time.sleep(0.5)

    def start(self):
        self._running = True
        self._client.subscribe(self.subscribed_tokens)
        self._client.start()
        shared_state['connection_status'] = 'Connected'
        print("✅ Redis Ticker Connected & Ready.")

        self._poll_thread = threading.Thread(target=self._poll_loop, daemon=True)
        self._poll_thread.start()

    def stop(self):
        self._running = False
        try:
            self._client.stop()
        except Exception:
            pass
        shared_state['connection_status'] = 'Disconnected'
        print("🛑 Redis Ticker Stopped.")
