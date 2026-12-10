# 05 Requirements and constraints

The modules below are **PROPOSED** logical capabilities inside Service 2. Inventory and contract verification precede backlog approval.

| Module | Intended analytics |
| --- | --- |
| 1. Option pricing | BSM/Black-76 model eligibility, theoretical value, intrinsic/extrinsic, carry/forward, parity, bounds and residuals |
| 2. Implied volatility | Robust solver, bid/ask/mid and eligible LTP IV, spreads, convergence, diagnostics and labeled fallbacks |
| 3. Greeks | Delta, gamma, theta, vega, rho, vanna, volga/vomma and charm with model-specific units |
| 4. Historical and realized volatility | Close-to-close, Parkinson, Garman–Klass, Rogers–Satchell, Yang–Zhang, realized variance/volatility, overnight treatment, IV rank/percentile and IV/RV comparisons |
| 5. Surface | Smile/skew, delta-based skew, term structure, total variance, interpolation/calibration, arbitrage diagnostics and SVI where justified |
| 6. Futures | Basis and annualization, carry, calendar spread, divergence, implied forward, OI/volume and rollover |
| 7. Option chain | Coverage-aware OI, volume, concentration, PCR, Max Pain, moneyness, straddle/strangle and strike/expiry aggregation |
| 8. Microstructure | Spread, mid, microprice, book/depth imbalance, freshness, liquidity and supported order-flow proxies |
| 9. Cross-market | Spot/futures, constituent returns, breadth, advance/decline, point-in-time weighted contribution, correlation, dispersion and lead/lag |
| 10. Premium attribution | Spot/gamma, volatility, time, rate and cross-Greek contributions, exact model repricing, approximation residual and market residual |
| 11. Exposures | OI-based delta/gamma/vega/vanna/charm magnitudes by strike and expiry; signed dealer estimates require explicit assumptions and labeling |
| 12. Historical analytics | Revision-aware replay, point-in-time recalculation, lineage, reproducibility, correction handling, output datasets and an independent processing lifecycle |

## Operating requirements

- Research policy prioritizes roughly three years of genuinely available NIFTY/BANKNIFTY, index futures/options, OI, India VIX, constituent and effective-dated reference observations. Prefer valid 1m input and session-aware longer bars. Keep instrument, date range, timeframe, model and input revision configurable. Coverage and future training-window choice are independent.
- Track observed, validly derived, proxy, missing and unverified data distinctly. No synthetic replacement of unknown OI, depth, rates or identity. Historical candles cannot recover quotes and Dhan rolling series cannot reconstruct exact historical option identity. A proxy is eligible only under a documented definition and limitations.
- Require independent reference comparisons, explicit absolute/relative errors as appropriate, units/day-count/timing conventions, reproducibility and edge-case tests. Include invalid/no-arbitrage inputs, near expiry, extreme moneyness, low vega, unavailable data and outputs affected by time skew. Separate numerical correctness, model validity, data fidelity and completeness, downstream forecast accuracy and eventual execution accuracy.
- Target 1 million input events/min (~16,667/s), stretching to 3 million/min (~50,000/s). These are unmeasured goals. Track input throughput, analytical fan-out, output volume, function latency, end-to-end latency and batch throughput independently under representative hardware and workload.
- Preserve the frozen S1 contract and read-only S3 context. Reuse existing infrastructure where suitable. Additional runtimes, Flink clusters, Spark, Kubernetes, GPUs, databases or services require demonstrated need. Use authorized retail-provider data only; protect credentials and keep onboarding free of broker activity, orders, infrastructure changes and destructive operations.
- Defer ML features and labels to S3; defer forecasting, GARCH forecasts, calibration and inference to S4. Defer strategy, portfolio/risk, backtesting and execution boundaries to later development.

The owner still needs to approve backlog priority, accepted input eligibility and fallback rules, model/convention and quality targets, historical replay guarantees and supported performance workloads. See [decision questions](06_ONBOARDING_EVIDENCE_AND_OPEN_QUESTIONS.md#owner-decisions).
