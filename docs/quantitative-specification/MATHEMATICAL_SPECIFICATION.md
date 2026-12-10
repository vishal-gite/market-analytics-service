# Mathematical specification

This document applies to Quantitative Financial Analytics Engine (QFAE), Service 2.

## Batch 3 executable conventions

For narrow width `w = sigma × sqrt(T)`, the European kernel evaluates the central CDF interval through the normal density integral. With `z = -abs(log(F/K))/w`, the interval is `w × phi(z) × (1 + (z²−1)w²/24)` for `w < 10^-4` and `abs(z) <= 8`. This keeps the extrinsic value representable when the two CDF evaluations would lose their difference. The ordinary tail formulas continue outside that domain.

IV conditioning checks whether repricing brackets the required premium interval within the configured numerical or market volatility radius. The local `halfTick / Vega` field remains a linearized diagnostic. A valid exact quote or mathematical limit can be unidentifiable after market tick uncertainty is applied.

Final shortened intraday slots retain the unannualized squared-return sum, with an explicit incompatible-period status for fixed-frequency annualized estimates. The caller supplies a calendar-derived schedule and a single instrument binding. Equal correction sequence requires identical correction identity and lineage. Daily Yang–Zhang requires successive verified sessions and their previous close.

M17–M22 reuse the existing estimators with finite OHLC checks and exact zero variance. Close-to-close requires at least two true adjacent close returns. Parkinson, Garman–Klass and Rogers–Satchell use all accepted window OHLC bars. Yang–Zhang uses successive verified daily sessions and one additional prior close. Intraday realized variance in the explicit window is the unannualized sum of squared adjacent close returns and carries its coverage window. The caller supplies frequency and annualization. Range and daily estimators retain their individual statistical assumptions.

For M23, prior samples use an exact contract/model/premium/reference/version cohort, a strict prior event-time cutoff and a knowledge cutoff. Percentile ties use midpoint rank and a flat sample has no IV rank. Volatility and variance comparisons require a common explicit horizon and convention. M24 uses OTM observed legs, total variance on forward log-moneyness, and bracketed Delta interpolation for RR25/BF25. M25 diagnostic checks are finite-grid checks. Calendar interpolation requires compatible slices at one market cut, and extrapolation is unavailable. SVI fitting remains conditional. M26 supports explicitly identified observed India VIX; official replication requires verified methodology and missing market inputs. M27 forecasting remains Service 4 work.

IR-01 distinguishes the premium tolerance from local volatility conditioning. Verification uses a raw numerical volatility budget and a separate initial five-vol-point half-tick uncertainty limit. The half-tick diagnostic is local linear sensitivity, not a statistical confidence interval.

## Batch 2 executable conventions

`BlackScholesFormula.Prepared` evaluates M01–M03 and M05–M12 per underlying unit. BSM varies spot and holds dividend yield fixed. Black-76 varies the supplied forward and holds it fixed under rate and elapsed-time shocks. The raw vector orders Delta, Gamma, annual elapsed Theta, raw Vega, raw Rho, Vanna, Volga and annual elapsed Charm. Point-scale factors are 0.01 for Vega, Rho and Vanna and 0.0001 for Volga. Daily Theta and Charm use the stated annual basis. At exact expiry the input coordinate gives a mathematical payoff. At zero vol, the deterministic payoff is the discounted bound. Both boundaries withhold the sensitivity vector pending separately specified limiting conventions.

Pricing computes the out-of-the-money value directly and adds the stable discounted intrinsic for the in-the-money side. The stable ATM short-width expansion handles CDF subtraction near zero. The normal routine uses West's rational tail evaluation and a far-tail continued fraction. The model accepts finite positive coordinates with representable discounts and moneyness. A price below the lower bound, the upper asymptote, bracket exhaustion and expired input are distinct IV outcomes.

**32 verified formula groups** M01–M32 below. “Verified” refers to the stated equation under the specified domain, via algebra, derivation, primary methodology, or independent numerical check as applicable. It does not verify that production code always produces that result. Numerical results and executable checks are in [validation](NUMERICAL_VALIDATION_STANDARD.md). Data contracts are in [inputs](INPUT_DATA_REQUIREMENTS.md).

## Valuation and the eight Greeks

Let x be spot S for BSM or matched forward/futures F for Black-76. K>0, x>0, T≥0 in years, σ≥0 and r,q are continuous annual decimal rates. Define b=r−q for BSM and b=0 for Black-76, y=r−b, A=e^(−yT), D=e^(−rT), φ/N standard normal density/CDF and ε=+1 call, −1 put. Rates and dividend assumptions may be negative if finite and admissible. One percent equals 0.01 raw units. Work in INR per underlying unit, or index points before contract conversion.

| ID | Verified equation and use |
| --- | --- |
| M01 | d₁=[ln(x/K)+(b+σ²/2)T]/(σ√T), d₂=d₁−σ√T, V=ε[x A N(ε d₁)−K D N(ε d₂)]. From discounted lognormal payoff under flat deterministic rates/carry and European exercise. BSM uses A=e^(−qT); Black-76 uses A=D. |
| M02 | Theoretical forward F=S exp((r−q)T), so D F=A S and the d₁/d₂ and prices agree for **any** consistent q. Observed futures, curve-implied forward and parity-implied forward carry different source/maturity and assumptions. Daily margining can distinguish forward and futures under stochastic rates. Use a maturity-matched forward or explicitly eligible proxy. |
| M03 | Bounded prices L=max(0, ε(xA−KD)), U=xA for call or KD for put. Spot intrinsic max(0,ε(S−K)) is a separate spot-referenced measure. V−L is discounted-bound extrinsic. V(T=0)=payoff with specified terminal input; V(σ=0,T>0)=L. Negative spot extrinsic is possible for European instruments. |
| M04 | Parity C−P=xA−KD=D(F−K); inversion K+(C−P)/D. From matched terminal payoffs. Executable quote band [K+(Cbid−Pask)/D, K+(Cask−Pbid)/D], conditional on synchronized legs and transaction assumptions. A forward fitted at one strike only enforces that pair's mid identity. |
| M05 | Δ=ε A N(εd₁), INR per one point of x. Fixed forward delta is not spot delta. With F=S exp(bT), the chain rule multiplies forward Δ by exp(bT) for spot sensitivity. |
| M06 | Γ=A φ(d₁)/(xσ√T), Δ change per point; same for call/put under common inputs. Spot gamma under carry multiplies fixed-forward gamma by exp(2bT) with deterministic b. |
| M07 | Θ=−x A φ(d₁)σ/(2√T)+y x Δ−ε r K D N(εd₂), derivative in elapsed years. BSM includes dividend carry terms; fixed F reduces to Θ=−D F φ(d₁)σ/(2√T)+rV. Divide by stated year basis for calendar-day tangent. Positive theta is possible. |
| M08 | ν=x A φ(d₁)√T, raw per unit absolute σ, ×0.01 for one vol percentage point. Same for call/put. A move 15%→17% is Δσ=.02, not a 2% relative change. |
| M09 | BSM ρ=ε K D T N(εd₂) at fixed S,q. Black-76 ρ=−TV at fixed F. ×0.01 per interest-rate percentage point. With recomputed F, add ΔF·∂F/∂r to fixed-forward rho. |
| M10 | Vanna=−A φ(d₁)d₂/σ, derivative of Δ by raw σ, ×.01 per vol point. Sign is −sign(d₂), independent of call/put at same model state. |
| M11 | Volga=ν d₁d₂/σ, same call/put, ×.0001 for a coefficient multiplying squared vol-point changes. May be negative where d₁ and d₂ have opposite signs. |
| M12 | Charm= yΔ−Aφ(d₁)[(b+σ²/2)/(σ√T)−d₁/(2T)], elapsed-time derivative of Δ per year, divide by annual basis for day. Put/call charm differ by yA; hold S or F fixed as specified. |

Derivation. The identity xAφ(d₁)=KDφ(d₂) cancels terms from derivatives of the two CDFs in Δ, ν and spot rho. Differentiating Δ in x, σ and elapsed time yields Γ, Vanna and Charm with ∂d₁/∂σ=−d₂/σ and ∂d₁/∂T=(b+σ²/2)/(σ√T)−d₁/(2T). Differentiating ν gives Volga since φ′(z)=−zφ(z). Differentiating discount factors and diffusion time gives Θ. Holding F fixed leaves r only in the Black-76 discount factor. Different moving-forward sensitivities require an explicit carry shock. Convert per-unit prices and Greeks to a position exactly once using signed lots × effective units per lot. At expiry use the terminal payoff where settlement is known. Mark derivatives at kinks or ill-conditioned limits unavailable or explicitly defined one-sided values. No time or sigma floor should silently change the model.

## Solving and attribution

| ID | Verified equation and acceptance policy |
| --- | --- |
| M13 | Solve V(σ)−premium=0. For T>0, positive x/K and finite input, mathematical vega is positive in the interior. L gives zero-vol limit, U has no finite positive IV. Respect numerical uncertainty and a reported search bracket; supported cap/floor and failed convergence are separate from bounds. Newton step is σ−residual/vega. Bracket before iterating, return finite calibrated IV only on successful checks. |
| M14 | CRR Δt=T/n, u=e^(σ√Δt), d=1/u, p=(e^(bΔt)−d)/(u−d). Discount backward expectations or integrate binomial masses for flat European payoff. Require 0≤p≤1, refine tree/convergence, special-case zero vol. Cash dividend drops generally break recombination; shortcut by changing q is an approximation. American max-with-exercise is a separate model. |
| M15 | Same-contract, same-model Taylor expansion with vector z=(x,σ,r,q,elapsed time) as applicable: ΔV≈∇V·δz+½δzᵀHδz. Explicit named terms Δδx, Γδx²/2, νδσ, Θδt, ρδr, Vanna δxδσ, Volga δσ²/2 and Charm δxδt. Cross coefficient is 1. Include q sensitivity (BSM −TxΔ) when q moves, and other Hessian terms or name the output selected second order. |
| M16 | Exact model change V₁−V₀; Taylor residual=(V₁−V₀)−Taylor; observed change P₁−P₀; market residual=(P₁−P₀)−(V₁−V₀). A model calibrated independently to each endpoint's same premium can make market residual tautologically small. No inferred flow from residual. Scenario results are hypothetical. |

Keep premium source (bid, ask, mid, eligible LTP, candle-close approximation) separate. Invert eligible sides independently, enforce noncrossed synchronized quotes with valid size where required and measured last-trade freshness. Preserve intrinsic/expiry state, numerical validity, solver convergence, freshness, input completeness, and origin (market-implied vs assumed/interpolated) independently. Estimated and stale can coexist. Time remaining is duration to correct contract valuation cutoff under stated day count. A nonuniform variance clock is a separately justified assumption with its own clock derivatives, not a mechanical multiplier inferred from settlement volume.

## Volatility and surfaces

Let o,h,l,c be positive, internally consistent bar values, rᵢ=ln(Cᵢ/Cᵢ₋₁), N the number of valid intended returns, and Aᵧ periods/year for that series. Use stable centered sums and report N, cadence and gaps. Include previous close/open only when both valid adjacent sessions; preserve overnight and intraday variance independently. Corporate-action-consistent prices required when action affects continuity.

| ID | Verified formula |
| --- | --- |
| M17 | Close-to-close sample annual variance = Aᵧ Σ(rᵢ−r̄)²/(N−1); volatility is square root. N returns need N+1 adjacent closes. |
| M18 | Parkinson period variance = mean ln(H/L)²/(4 ln 2). Efficient under continuous driftless assumptions, no universal efficiency or session-gap correction. |
| M19 | Garman–Klass period variance = mean[½ln²(H/L)−(2ln2−1)ln²(C/O)]; assumes compatible OHLC and no opening jumps in that component. |
| M20 | Rogers–Satchell period variance = mean[ln(H/O)ln(H/C)+ln(L/O)ln(L/C)]. Drift robust under its continuous diffusion assumptions, no automatic overnight recovery. |
| M21 | YZ period variance = sampleVar(ln(Oᵢ/Cᵢ₋₁))+k sampleVar(ln(Cᵢ/Oᵢ))+(1−k)RS, k=.34/[1.34+(N+1)/(N−1)]. Annual volatility sqrt(Aᵧ × period variance). Need N≥2 valid pairs and a prior close. True constant series gives zero. |
| M22 | Session realized variance RV=Σ rᵢ² and vol=√RV. Annualize comparable complete daily horizon using √(Aᵧ RV) or √(Aᵧ mean session RV); mean squared fixed intraday returns × comparable intraday frequency is a separate estimator. A partial session cannot silently use 375 minutes. |
| M23 | IV percentile = (count below + .5 count equal)/N for declared prior comparison sample. IV rank = (current−min)/(max−min), undefined on flat range; if current excluded can fall outside [0,1]. IV−RV is a same-horizon volatility spread. Ex-ante variance risk premium can be defined as implied variance minus conditional expected physical variance (later S4). |
| M24 | Log-moneyness k=ln(K/F), total variance w=σ²T. ATM convention nearest K to F or interpolation bracketing k=0, with provenance; RR25=IV(+.25Δ call)−IV(−.25Δ put), BF25=mean wings−ATM, declared delta/model convention. |
| M25 | Raw SVI w=a+b[ρ(k−m)+√((k−m)²+s²)], b≥0, s>0, |ρ|<1 and w>0. Butterfly diagnostic g=(1−k w′/(2w))²−(w′²/4)(1/w+1/4)+w″/2; g≥0 plus correct tails. Calendar diagnostics use nondecreasing w at common forward log-moneyness under compatible carry. Finite-grid check is not a global arbitrage proof. |
| M26 | NSE VIX slice variance = (2/T)Σ ΔKᵢ Q(Kᵢ)/(D Kᵢ²)−(F/K₀−1)²/T. ΔK is half neighbor span, with one-sided endpoint widths. K₀ is first strike strictly below F per whitepaper. Use corresponding futures F, screened OTM mids and method-specific spline if eligible. Interpolate Tσ² to 30 days and divide by 30/365 before square root ×100. No bracketing, insufficient knots, missing reference price or invalid variance means unavailable. Confirm current operational methodology before any official replication claim. |
| M27 | GARCH(1,1), S4: vₜ=ω+αεₜ₋₁²+βvₜ₋₁. With unit-variance shocks and α+β<1, v̄=ω/(1−α−β), conditional h-step v̄+(α+β)^(h−1)(vₜ₊₁−v̄). Averaging finite geometric series gives integrated expected variance per step. Gaussian log likelihood conditional on assumed distribution and initialization. |

Sources for specialized checks. [SVI and static arbitrage](https://arxiv.org/abs/1204.0646), [NSE VIX whitepaper](https://nsearchives.nseindia.com/web/sites/default/files/inline-files/white_paper_IndiaVIX.pdf).

## Direct market analytics and downstream payoff

| ID | Verified equation and conditions |
| --- | --- |
| M28 | Basis F−S, relative F/S−1, simple annual (F/S−1)/T, log carry ln(F/S)/T. All require compatible observed quotes, T>0 to annualize and a minimum meaningful tenor. Calendar spread Fnext−Fnear with side/tenor and synchronized observations. Rollover context via per-contract OI or volume share on known denominator. The shadow cut worker uses the prior compatible cut to report the signed change in F−S in INR per underlying unit and divides by elapsed market-cut seconds for basis velocity. Exact contract maturity, provider and reference generation must match. |
| M29 | PCR=Σ put OI / Σ call OI (or same-horizon traded quantity), undefined if denominator zero. Max Pain minimizes Σ nᶜ max(X−K,0)+nᵖ max(K−X,0) over declared candidates, n in comparable units. Convex piecewise linear; ties need explicit policy. ATM straddle/strangle sum consistent leg price bases. |
| M30 | Mid=(ask+bid)/2, spread=ask−bid, relative spread=spread/mid, microprice=(ask·bidQty+bid·askQty)/(bidQty+askQty), OBI=(Σ bidQty−Σ askQty)/(Σ bidQty+Σ askQty). Full-side validity and positive denominators. Depth/quote deltas are snapshots, and session cumulative-volume differences require reset/baseline handling. |
| M31 | Gross exposure per side sum OI×units×Greek; gamma change in delta-cash for 1% move scales Γ S²·.01, distinct from curvature P&L ½Γ(.01 S)². Preserve coordinate (S vs F); do not multiply quantities already in underlying units by lot again. Signed scenario weights are explicit assumptions, zero crossing hypothetical. Weighted constituent contribution roughly wᵢRᵢ for fixed point-in-time weights and compatible returns; actual index methodology/divisor changes need more. |
| M32 | Downstream common-expiry payoff per unit = Σ signed ratio × (ε-payoff positive part − premium), multiplied by applicable quantity. For equal width W: vertical max profit W−debit, iron condor/fly max loss W−credit, debit butterfly W−debit max profit. Straddle/strangle break-evens are wing strikes shifted by total premium; short upside unbounded, downside bounded by S≥0. Calendar first-expiry value = longer option model value − short terminal payoff − debit, state-dependent. EV/PoP are integrals under a declared future distribution, not guaranteed; risk and execution downstream. |
