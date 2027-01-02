import os
import sys

COMMON_DIR = "/app/common"
if COMMON_DIR not in sys.path:
    sys.path.insert(0, COMMON_DIR)

from index_option_chain_collector import CollectorConfig, run_collector_cli

CONFIG = CollectorConfig(
    index_name="BANKNIFTY",
    display_name="Bank Nifty Option Chain",
    bot_log_name="3---bank_nifty_option_chain_with_greeks",
    option_exchange="NFO",
    option_segment="NFO-OPT",
    option_prefix="NFO:",
    spot_symbol="NSE:NIFTY BANK",
    quote_batch_size=420,
    quote_batch_pause=0.25,
    current_or_next_month_only=False,
    eod_stagger_seconds=45,
    script_path=os.path.abspath(__file__),
)

if __name__ == "__main__":
    try:
        raise SystemExit(run_collector_cli(CONFIG))
    except KeyboardInterrupt:
        print("Stopped by user (KeyboardInterrupt).", flush=True)
