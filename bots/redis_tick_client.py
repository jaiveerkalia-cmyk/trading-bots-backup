"""
redis_tick_client.py
────────────────────
Drop-in Redis subscriber to replace KiteTicker in trading bots.

Usage in your bot:
    from redis_tick_client import RedisTickClient

    client = RedisTickClient(live_market_data, tick_lock)
    client.subscribe([256265, 260105])   # replaces kws.subscribe(tokens)
    client.start()                        # starts background listener thread

    # Later, mid-session:
    client.subscribe([new_token])
    client.unsubscribe([old_token])

    # On shutdown:
    client.stop()
"""

import json
import os
import socket
import threading
import time
import logging
import uuid
from datetime import datetime
from zoneinfo import ZoneInfo
import redis

# ── Config ─────────────────────────────────────────────────────────────────────
REDIS_HOST         = 'redis'         # Docker service name
REDIS_PORT         = 6379
ACTIVE_TOKENS_KEY  = 'active_tokens'
CLIENT_TTL_SECONDS = 120
HEARTBEAT_INTERVAL = 20
IST                = ZoneInfo('Asia/Kolkata')

log = logging.getLogger(__name__)


class RedisTickClient:
    """
    Subscribes to Redis tick channels and populates live_market_data dict,
    using the same threading.Lock pattern your bots already use.

    Each instance registers its tokens in an isolated per-client Redis set
    (`active_tokens:<client_id>`) with a TTL heartbeat so one bot calling
    unsubscribe() never removes tokens still needed by another bot.
    """

    def __init__(self, live_market_data: dict, tick_lock: threading.Lock):
        """
        Args:
            live_market_data : the existing dict your bot reads prices from
            tick_lock        : the existing threading.Lock your bot uses
        """
        self._data         = live_market_data
        self._lock         = tick_lock
        self.client_id     = f"{socket.gethostname()}:{os.getpid()}:{uuid.uuid4().hex[:8]}"
        self._tokens_key   = f"{ACTIVE_TOKENS_KEY}:{self.client_id}"
        self._tokens       = set()
        self._timestamps   = {}
        self._sub_ts       = {}
        self._last_rest_ts = {}
        self._last_warn_ts = {}
        self._thread       = None
        self._stop_event   = threading.Event()
        self._ps_lock      = threading.Lock()

        self._r = redis.Redis(
            host=REDIS_HOST,
            port=REDIS_PORT,
            decode_responses=True,
            health_check_interval=30,
            socket_timeout=5,
            socket_connect_timeout=5,
        )
        self._ps = self._r.pubsub(ignore_subscribe_messages=True)

        try:
            self._r.ping()
            log.info(f"[RedisTickClient] Connected to Redis (client_id={self.client_id})")
        except Exception as e:
            log.error(f"[RedisTickClient] Redis connection failed: {e}")
            raise

    def _sync_tokens_to_redis(self, tokens):
        """Adds tokens to this client's own Redis set and refreshes TTL."""
        if not tokens:
            return
        pipe = self._r.pipeline(transaction=False)
        pipe.sadd(self._tokens_key, *tokens)
        pipe.expire(self._tokens_key, CLIENT_TTL_SECONDS)
        pipe.execute()

    # ── Public API ─────────────────────────────────────────────────────────────

    def subscribe(self, tokens: list):
        """Register tokens and start receiving ticks for them."""
        tokens = [int(t) for t in tokens if t]
        if not tokens:
            return

        now = time.time()
        with self._ps_lock:
            new_tokens = [t for t in tokens if t not in self._tokens]
            if new_tokens:
                # Subscribe Pub/Sub channels first so no initial tick is missed
                channels = {f'tick:{t}': self._on_message for t in new_tokens}
                try:
                    self._ps.subscribe(**channels)
                    self._tokens.update(new_tokens)
                    log.info(f"[RedisTickClient] Subscribed: {new_tokens}")
                except Exception as e:
                    log.error(f"[RedisTickClient] PubSub subscribe error: {e}")

            # Register in this client's own Redis set so publisher subscribes on Kite
            try:
                self._sync_tokens_to_redis(tokens)
            except Exception as e:
                log.error(f"[RedisTickClient] Failed to register tokens in Redis: {e}")

        if new_tokens:
            with self._lock:
                for t in new_tokens:
                    self._sub_ts.setdefault(t, now)

    def unsubscribe(self, tokens: list):
        """Unregister tokens from THIS client only and stop receiving their ticks."""
        tokens = [int(t) for t in tokens if t]
        if not tokens:
            return

        with self._ps_lock:
            existing = [t for t in tokens if t in self._tokens]
            if not existing:
                return

            # Remove ONLY from this client's Redis set (never affects other bots)
            try:
                self._r.srem(self._tokens_key, *existing)
            except Exception as e:
                log.error(f"[RedisTickClient] Failed to remove tokens from Redis: {e}")

            # Unsubscribe from Redis Pub/Sub channels
            channels = [f'tick:{t}' for t in existing]
            try:
                self._ps.unsubscribe(*channels)
                self._tokens.difference_update(existing)
                log.info(f"[RedisTickClient] Unsubscribed: {existing}")
            except Exception as e:
                log.error(f"[RedisTickClient] PubSub unsubscribe error: {e}")

        with self._lock:
            for t in existing:
                self._timestamps.pop(t, None)
                self._sub_ts.pop(t, None)
                self._last_rest_ts.pop(t, None)
                self._last_warn_ts.pop(t, None)

    def touch_token(self, token, ltp=None):
        """Records a fresh external/REST price timestamp for token."""
        if not token:
            return
        tok = int(token)
        now = time.time()
        with self._lock:
            if ltp is not None and float(ltp) > 0.0:
                self._data[tok] = float(ltp)
            self._timestamps[tok] = now

    def get_tick_age(self, token):
        """Seconds since last tick/refresh (or subscription) for token."""
        if not token:
            return float('inf')
        tok = int(token)
        with self._lock:
            last_seen = max(self._timestamps.get(tok, 0.0), self._sub_ts.get(tok, 0.0))
        return (time.time() - last_seen) if last_seen > 0.0 else float('inf')

    def is_stale(self, token, max_age=20.0):
        return self.get_tick_age(token) > max_age

    def refresh_if_stale(self, kite, token_to_key, max_age=20.0, cooldown=10.0, warn_cb=None, market_hours_only=True):
        """
        Checks `token_to_key` ({token: 'EXCHANGE:SYMBOL'}) and, for any token whose
        last tick/refresh exceeds `max_age` seconds (respecting `cooldown`), re-syncs
        its Redis subscription and performs a single batched kite.ltp() fallback.
        """
        if kite is None or not token_to_key:
            return {}

        if market_hours_only:
            now_ist = datetime.now(IST)
            if now_ist.weekday() >= 5:
                return {}
            hms = (now_ist.hour, now_ist.minute, now_ist.second)
            if not ((9, 15, 5) <= hms <= (15, 31, 0)):
                return {}

        now = time.time()
        stale_items = []
        with self._lock:
            for raw_tok, quote_key in token_to_key.items():
                if not raw_tok or not quote_key:
                    continue
                tok = int(raw_tok)
                last_seen = max(self._timestamps.get(tok, 0.0), self._sub_ts.get(tok, 0.0))
                age = (now - last_seen) if last_seen > 0.0 else float('inf')
                since_rest = now - self._last_rest_ts.get(tok, 0.0)
                if age > max_age and since_rest >= cooldown:
                    self._last_rest_ts[tok] = now
                    old_px = float(self._data.get(tok, 0.0) or 0.0)
                    stale_items.append((tok, quote_key, age, old_px))

        if not stale_items:
            return {}

        with self._ps_lock:
            to_resync = [tok for tok, _, _, _ in stale_items if tok in self._tokens]
            if to_resync:
                try:
                    self._sync_tokens_to_redis(to_resync)
                except Exception:
                    pass

        try:
            resp = kite.ltp([qk for _, qk, _, _ in stale_items]) or {}
        except Exception as e:
            err_msg = f"REST stale-LTP fallback failed for {[qk for _, qk, _, _ in stale_items[:3]]}: {e}"
            if warn_cb:
                warn_cb(err_msg)
            else:
                log.warning(f"[RedisTickClient] {err_msg}")
            return {}

        refreshed = {}
        warnings = []
        now_done = time.time()
        with self._lock:
            for tok, qk, age, old_px in stale_items:
                new_px = float((resp.get(qk) or {}).get('last_price') or 0.0)
                if new_px > 0.0:
                    self._data[tok] = new_px
                    self._timestamps[tok] = now_done
                    refreshed[tok] = new_px
                    if old_px > 0.0 and abs(new_px - old_px) > 1e-6:
                        if (now_done - self._last_warn_ts.get(tok, 0.0)) >= 60.0:
                            self._last_warn_ts[tok] = now_done
                            age_str = f"{age:.0f}s" if age < 1e9 else "unseen"
                            warnings.append(
                                f"Stale Redis tick recovered via REST for {qk} "
                                f"(tok={tok}, age={age_str}): {old_px:.2f} -> {new_px:.2f}"
                            )

        for w in warnings:
            if warn_cb:
                warn_cb(w)
            else:
                log.warning(f"[RedisTickClient] {w}")

        return refreshed

    def start(self):
        """Start background thread that listens for ticks."""
        if self._thread and self._thread.is_alive():
            return
        self._stop_event.clear()
        self._thread = threading.Thread(target=self._listen, daemon=True, name='redis-tick-listener')
        self._thread.start()
        log.info("[RedisTickClient] Listener thread started")

    def stop(self):
        """Stop the background listener thread and clean up this client's Redis key."""
        self._stop_event.set()
        with self._ps_lock:
            try:
                self._ps.unsubscribe()
            except Exception:
                pass
            try:
                self._ps.close()
            except Exception:
                pass
            try:
                self._r.delete(self._tokens_key)
            except Exception:
                pass
            self._tokens.clear()
        if self._thread:
            self._thread.join(timeout=3)
        log.info("[RedisTickClient] Stopped")

    # ── Internal ───────────────────────────────────────────────────────────────

    def _on_message(self, message):
        """Called by pubsub listener for every incoming tick."""
        try:
            payload = json.loads(message['data'])
            token   = int(payload['token'])
            ltp     = float(payload['ltp'])

            if ltp <= 0:
                return

            now = time.time()
            with self._lock:
                self._data[token] = ltp
                self._timestamps[token] = now

        except Exception as e:
            log.warning(f"[RedisTickClient] Tick parse error: {e}")

    def _listen(self):
        """Pubsub listen loop + TTL heartbeat, runs in background thread."""
        log.info("[RedisTickClient] Listening for ticks...")
        last_heartbeat = time.time()
        while not self._stop_event.is_set():
            try:
                with self._ps_lock:
                    msg = self._ps.get_message(timeout=0.05)
                if msg is None:
                    time.sleep(0.01)

                now = time.time()
                if (now - last_heartbeat) >= HEARTBEAT_INTERVAL:
                    last_heartbeat = now
                    with self._ps_lock:
                        if self._tokens:
                            try:
                                self._sync_tokens_to_redis(list(self._tokens))
                            except Exception as hb_err:
                                log.warning(f"[RedisTickClient] Heartbeat sync error: {hb_err}")

            except (redis.ConnectionError, redis.TimeoutError) as e:
                log.warning(f"[RedisTickClient] Redis connection lost: {e}. Reconnecting in 2s...")
                time.sleep(2)
                with self._ps_lock:
                    try:
                        if self._ps:
                            try:
                                self._ps.close()
                            except Exception:
                                pass
                        self._ps = self._r.pubsub(ignore_subscribe_messages=True)
                        if self._tokens:
                            channels = {f'tick:{t}': self._on_message for t in self._tokens}
                            self._ps.subscribe(**channels)
                            self._sync_tokens_to_redis(list(self._tokens))
                            log.info(f"[RedisTickClient] Re-subscribed {len(self._tokens)} tokens after reconnect")
                    except Exception as re_err:
                        log.error(f"[RedisTickClient] Reconnect failed: {re_err}")
            except Exception as e:
                log.error(f"[RedisTickClient] Listen error: {e}")
                time.sleep(0.5)
