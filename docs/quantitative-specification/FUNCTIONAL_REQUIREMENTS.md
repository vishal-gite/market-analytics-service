# Service 2 functional requirements

Prompt 10.1-R2A adds retained source correction authority to the FR06 intraday realized-volatility path and preserves FR10 immutable observation history when current expiry eligibility changes. See the [correction acceptance and limits](../11-roadmap/EXECUTION_TRACKER.md#prompt-101-r2a-correction-and-revision-integrity).

Prompt 7 adds callable FR04 parity bands, FR06 completed windows, FR11 descriptive surfaces, FR12 cohort comparisons and FR14 observed VIX selection. [Evidence and dependencies](../11-roadmap/EXECUTION_TRACKER.md#prompt-7-remediation-and-batch-3)

Batch 2 implements the pure FR02, FR03 and FR05 numerical paths with scalar reusable prepared inputs. The canonical Batch 1 adapter enforces FR01/FR10 where the caller supplies independently valid reference evidence and aligned histories. See the [current tracker](../11-roadmap/EXECUTION_TRACKER.md#batch-2-numerical-implementation).

Service 2 owns deterministic calculations and versioned analytical observations for the platform. Three-year history is a research target subject to coverage. 5m and 15m are primary forecast horizons; 1m, 30m and 60m are extensible configuration for downstream services. S2 calculation windows, bars and cadences are independently configurable. See [traceability](SPECIFICATION_ANALYSIS.md), [math](MATHEMATICAL_SPECIFICATION.md), [inputs](INPUT_DATA_REQUIREMENTS.md) and [test gates](NUMERICAL_VALIDATION_STANDARD.md).

| ID | Priority / committed scope | Minimum acceptance |
| --- | --- | --- |
| FR01 | P0 Contract and input fidelity | Preserve provider-qualified tokens/canonical ID, effective terms and venue/date/session, separate clocks and nullable fields. Reject ambiguous binding. Preserve reported lot/tick/units without fixed exchange defaults. |
| FR02 | P0 European valuation | BSM and fixed-forward Black-76 with correct dividend/carry, unrounded arithmetic, intrinsic definitions, expiry/zero-vol boundaries and model-eligibility rules. Demonstrate carry-equivalent pricing for q≠0. |
| FR03 | P0 IV | Strict eligible quote inputs and LTP timestamp validation if LTP used. Accurate bid/ask/mid inversion and reported residual, bracket, iterations, origin and conditioning. Price out of bounds, endpoint, bracket miss, expiry, missing and nonconvergence distinguishable. |
| FR04 | P0 Futures and parity | Spot/futures basis absolute/relative, annualized if horizon valid, carry, calendar spread and synchronized parity extraction and quote band. Separate observed F, computed F and parity F. |
| FR05 | P0 Eight Greeks | Retain verified five, add Vanna, Volga and Charm because FR08 requires them. Per-unit canonical raw and independently identifiable scaled conventions. Verify both model coordinates and representative extremes. No unrelated higher Greeks. |
| FR06 | P0 Realized volatility | Close-close, Parkinson, GK, RS, YZ and explicit realized variance with sample/coverage, annualization, gaps, overnight and corporate-action checks. |
| FR07 | P0 Microstructure | Validated best depth, mid/spread, microprice, imbalance, quote freshness and observed volume/reset semantics. Expose depth status/missingness; no queues or inferred participant identity. |
| FR08 | P0 Premium attribution | Consistent baseline snapshot and shocks, exact model repricing, documented Taylor terms and error, paired market change and residual where eligible. Hypothetical scenario and realized attribution independently labeled. |
| FR09 | P0 Option chain | Known universe, fresh matched strikes/expiry, moneyness/ATM, premiums and quote coverage. Scope PCR, OI/volume and straddle/strangle to observed eligibility. Max Pain requires sufficiently covered declared chain, effective units and tie policy. |
| FR10 | P0 Point-in-time and replay | Shared mathematical kernel semantics, immutable input provenance, safe replay pins and correction sequencing. Support corrected reconstruction for eligible data. As-known availability inputs mandatory in that mode, fail closed otherwise. No labelling on today's remap. |
| FR11 | P1 Surface diagnostics | Descriptive smile, ATM, term structure, skew/RR/BF and total variance. Track interpolation eligibility, model choice and arbitrage violations. |
| FR12 | P1 Advanced comparisons | IV rank and percentile, IV/RV vol or variance comparisons and regime observations on comparable horizons. Forecast expected future RV belongs to S4. |
| FR13 | P1 OI/relationship and exposure | OI concentration/change, rollover share, synchronized cross-market returns and unweighted breadth where supported. Gross exposures by strike/expiry; signed scenario assumptions and zero crossing only with separate approval and labeling. Feature-window hypotheses belong to S3. |
| FR14 | P1 Observed volatility index | Use observed India VIX with recognized instrument and measured coverage, clearly distinct from contract IV. |
| FR15 | P2 CRR | Reserve for validated discrete dividend/early exercise/new product or independent testing need. Analytical European pricing satisfies initial index scope. |
| FR16 | P2 SVI/advanced interpolation, VIX replication, optional reference analytics | Approve only with sufficient expiry/strike/depth/rate coverage and independent methodology validation. Weighted constituent contributions require accessible effective weights and availability. |
| FR17 | Cross-cutting P0 Performance and operations | Independently measure input, synchronized snapshots, solver, Greek vector, output, persistence and end-to-end latency. Backpressure, recovery and coverage reporting preserve data integrity. |
| FR18 | Excluded downstream scope | S1 acquisition/broker plumbing is frozen. S3 features, labels, datasets and point-in-time model joins. S4 forecasting, GARCH/ML training and inference, prospective risk-premium estimates and forecast evaluation. Strategy selection/ranking, portfolio management/risk, execution, broker auth and live decisions stay in their approved downstream services. |

## Result quality

Recommended separate fields for `numericalValidity`, `convergence`, `freshness`, `inputCompleteness`, `origin`, `model`, `assumptionVersion` and `historicalMode`. A downstream convenience state can derive VALID, ESTIMATED, STALE, INVALID_INPUT, NON_CONVERGENT, UNAVAILABLE or EXPIRED without erasing overlapping dimensions. Out-of-bracket vs out-of-bounds needs distinct machine-readable reasons. Include reasons, residual and tolerances and protect versioned schema compatibility. Invalid results have diagnostic inputs and no invented model value.

## Cadence and technology

Recalculate contract-local analytics on materially changed and eligible synchronized snapshots. Aggregate chain incrementally where dependency scope is proven, and update volatility on closed eligible candles/corrections. Bound surface refits by changed observations, coverage and measured resource needs. Historical batches are explicit and independently resource-bounded. An underlying move or correction can fan out only to verified dependents, with coalescing where semantics allow. Do not use coalescing for research that requires every state.

Calculate workload counts separately from incoming events. Scenarios `1M/5M/10M/30M calculations/min` are approximately `16,667/83,333/166,667/500,000 per second`. Prompt 1's 1M to 3M **input events/min** are separate targets. Keep Java and current infrastructure as baseline. Investigate shared intermediates, primitive representations, incremental aggregation and batching only with representative evidence. Hardware, reproducibility and numerical gates precede SIMD/native/Rust/Flink expansion. [Verification design](NUMERICAL_VALIDATION_STANDARD.md#performance-verification)
