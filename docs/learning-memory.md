# AEGIS-ONE Long-Term Memory

The first learning-memory release uses the existing SQLite database. It does
not require a separate database server and does not change the trading mode.

## What is stored

- \`market_memory\`: one record per symbol/timeframe/closed bar, including
  market source, close, spread, gate state, strategy decision, score, regime,
  ATR context and a compact feature snapshot.
- \`trade_experiences\`: idempotent closed-position outcomes, including PnL,
  R-multiple, MAE/MFE, fees, close reason, entry context and strategy version.
- \`strategy_versions\`: stable fingerprints for active configurations and
  isolated candidate configurations.
- \`learning_insights\`: aggregate statistics by symbol, direction and regime.
- \`learning_validation_runs\`: durable records of walk-forward/backtest/
  paper-validation results for candidates.

## Learning policy

The initial system follows **observe -> store -> summarize -> validate**.
It does not automatically tune or activate strategy parameters.

Insights are only marked \`needs_validation\` when the minimum sample threshold
is reached (default 10 closed experiences per market-context group). Smaller
groups remain \`insufficient_sample\`. Statistical summaries are observations,
not proof of causation or a promise of future performance.

Candidate configurations are stored separately from the active strategy.
Validation results are recorded, but do not promote candidates automatically.
Human review and out-of-sample / paper validation remain required.

## Runtime visibility

The engine state exposes \`learning_memory\` with counts, sample-qualified
performance groups, insight summaries, and the explicit
\`automatic_strategy_changes=false\` flag.

Existing audit/event/order/position tables are retained. Schema additions are
performed through additive migrations so existing database files are not
intentionally replaced.
