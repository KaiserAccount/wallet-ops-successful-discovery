# Successful Wallet Discovery

**Service name:** Successful Wallet Discovery

NINETY PAPER harvest of Solana Tracker mint traders for Wallet Ops Core.

Paper only. `python connect_matrix.py` (or `MATRIX_RUN=1 python discover.py`) finds a working Supabase login. See RAILWAY.md.

## Run

`python discover.py` harvests the top 20% of distinct tokens whose outcomes are within the last 10 hours, then exits. It does not trade.

- **Cron** (Railway schedule `0 */4 * * *` (every 4h UTC since 2026-10-26, was hourly; saves Solana Tracker credits), restart NEVER): leave `DISCOVER_TEST` unset. `DISCOVER_SMOKE` is not required and no longer skips the run.
- **One-shot test:** set `DISCOVER_TEST` to `1`, `true`, or `yes`, then redeploy. The log says `mode=test` and `ONE-SHOT TEST`. `DISCOVER_SMOKE` is a deprecated alias of that switch (same truthy values, test label only).
- **Batch size:** `DISCOVER_TOP_FRACTION` (default `0.20`). `1` harvests the whole ranked window. `20` and `20%` mean the same quintile.
- **Window:** `DISCOVER_WINDOW_HOURS` (default `10`). Only outcomes newer than that many hours are ranked. The Railway cron runs every 4 hours (`0 */4 * * *`).
- **Rescan:** `DISCOVER_RESCAN=1` harvests mints already ledgered `ok` or `empty`. Unset skips those. A ledger row with `status=error` stays eligible either way.
- **Copyability promote:** `DISCOVERY_COPYABILITY_PROMOTE` is `off` (unset), `propose`, or `apply`. Unset keeps the legacy rank promote and does not write the audit table. `propose` still runs that promote, then scores our tape into `wallet_ops.discovery_copyability_audit` without a second `is_active` update. `apply` is off unless Maestro sets it: the rank promote is skipped and `source='tracker_traders'` is set from the replay, capped at 40. `source='copyability_pin'` is never updated. An open cull hold is never turned on.

## Top 20%

A run is the top 20% of distinct tokens whose outcomes are within the last 10 hours.

The ranked set is Solana success rows in `wallet_intel.telegram_call_outcomes` with `message_timestamp` inside that window. That column is the call time. `detected_at` is null on this book and is not the window. A row qualifies when `chain` is null or starts with `sol`, `COALESCE(is_success, roi_multiple >= 2)` is true, `roi_multiple >= 2`, and `token_address` is set. The book can hold several outcomes for one mint. Those are collapsed to one row per token before ranking and before the 20% cut. The kept row is that token's strongest outcome inside the window: highest `roi_multiple`, then latest `message_timestamp`, then highest `id`. An older call cannot represent the token and cannot add a second copy of the mint.

**Top 20%** is `ceil(N × fraction)` of that distinct list (at least 1 when N ≥ 1), default fraction `0.20`. Mints whose `wallet_intel.token_trader_scans.status` is `ok` or `empty` are dropped unless `DISCOVER_RESCAN` is set. `error` is not a completed scan.

`roi_multiple` is the ranking this job already used (`ORDER BY roi_multiple DESC`, previously `LIMIT 1`). Solana Tracker realized PnL sorts traders inside a mint after the mint is chosen. Tracker `/tokens/volume` and `/tokens/trending` also carry liquidity, but they are a different universe (about 100 market leaders), not this success book. Mint rank and wallet rank are separate. `wallet_intel.v_repeat_winners` only supplies the harvest insert: new `source='tracker_traders'` rows go in with `is_active=false`. It does not choose mints and it does not decide who is active.

The rank promote then sets `is_active` for `source='tracker_traders'` only. A wallet qualifies when `won` is true, `COALESCE(last_sell_at, first_buy_at)` is inside the last 30 days, and it has no open row in `wallet_ops.tracked_wallet_cull_hold`. Order is `count(*) * COALESCE(score_7d, 1)` from `wallet_intel.v_wallet_score_7d`, then `sum(realized_usd)`. The cap is 100. A larger mint batch does not raise it.

`DISCOVERY_COPYABILITY_PROMOTE` chooses whether that rank runs:

- **off** (unset, empty, or any other value): run the rank promote. Do not write `wallet_ops.discovery_copyability_audit`.
- **propose:** run the rank promote, then score the tape and insert the audit. Do not update `is_active` a second time.
- **apply:** skip the rank promote. Set `is_active` from the audit (`eligible` and `rank <= 40`) for `source='tracker_traders'` only. This is the only mode that changes active wallets from the copyability score. `source='copyability_pin'` is never updated. An open cull hold is never turned on.

`--mint` / `DISCOVER_MINT` still harvests one mint and still skips it when the ledger is `ok` or `empty`, unless `DISCOVER_RESCAN` is set.

## Failure isolation

One bad mint or wallet does not abort the batch. Tracker errors, timeouts, bad payloads, Postgres data errors, and unexpected exceptions are logged at ERROR on stdout (same flushed handler as the progress lines) with `mint=` and, for a wallet, `wallet=`. The reason is the exception type, not the message, so an API key cannot be echoed. That item is skipped. Transient HTTP and database blips are retried once. A statement timeout is not retried. The process exits 0 after a partial batch.

Exit 1 is reserved for a failed connect, a missing `SOLANA_TRACKER_API_KEY`, or a ledger that cannot be written at all (missing relation, privilege, or a dead connection). A poison mint is recorded as `token_trader_scans.status=error` when the ledger write still works, then the next mint runs.

## Logs

INFO goes to **stdout** through `logging.StreamHandler(stream=sys.stdout)`, and each record is flushed. The Docker image sets `PYTHONUNBUFFERED=1`; set that yourself when you run the script outside Docker. Passwords, API keys, and full DSNs are not logged.

```
run start mode=cron paper=true; scheduled paper harvest of the top ROI quintile, once then exit
connect attempt host=… port=5432 user=postgres.<ref> hostaddr=…
connected host=… port=5432 user=postgres.<ref> hostaddr=…
batch selected ranked=40 quintile=8 chosen=8 fraction=0.2 window_hours=10 rescan=false
mint selected mint=… outcome_id=… roi=…
tracker page=1 kept=12 cumulative=12 hasMore=True
tracker stop page=2 reason=below_realized_floor
upsert progress rows=20 green_usd=1500
mint=… pages=2 upserted=20 green_usd=1500 status=ok
mint=… status=error reason=TimeoutException phase=harvest
batch summary selected=8 ok=7 empty=0 error=1
harvest summary rows=3 source=tracker_traders
promote summary cap=100 rows_updated=100 source=tracker_traders
```
