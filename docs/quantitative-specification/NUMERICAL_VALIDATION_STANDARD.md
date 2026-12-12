# Numerical validation standard

## Corrected attribution and IV comparisons

Managed correction replay retains the original pricing observations and recalculates at their recorded market cuts. `ShadowKafkaRuntimeTest` verifies the corrected call and put baseline revision identities and compares exact repricing and Taylor terms within the existing 2e-12 INR/unit fixture tolerance. `LiveIvHistoryTest` checks that one superseded input changes the prior-only percentile from 0.5 to zero and changes rank from 0.5 to −1.5. IV rank here retains the existing unclamped definition. The independent Batch 2 through 4 oracles continue to cover the unchanged numerical formulas, including fixed-forward Black-76.

## Daily session observations

An opt-in daily volatility window uses exact trading-session intervals and ordered calendar evidence from MBDC. Its configured periods per year apply per verified session. Consecutive trading sessions can cross verified closures. Close-to-close returns and the Yang–Zhang overnight term use the preceding eligible session close. The other OHLC estimators use the admitted within-session bars. A partial window exposes its observed coverage and keeps incomplete window estimates unavailable. The Friday-close correction fixture compares against independent log-return standard deviation with a tolerance of 1e-14.

## Batch 4 causal shadow fixtures

`SettlementPayoffSweepTest` verifies M29 on strikes 90, 100 and 110. Direct intrinsic payoffs at the three strikes are 40, 20 and 40 INR in the first fixture. A second fixture gives 20 INR at all three strikes, so a spot of 105 selects 100 under the nearest-spot then lower-strike tie rule. The sweep uses exact `BigDecimal` arithmetic and applies no rounding. The shadow worker emits this statistic only for a fenced configured cohort with eligible, quantity-qualified OI across its constituents.

`ShadowFoundationTest` checks intraday realized-window revision lineage and actual slot coverage. `batch2_oracle.py`, `batch3_oracle.py` and `batch4_oracle.py` reproduce independent pricing, volatility and attribution references. The Prompt 9 runs match their starting outputs byte-for-byte.

The M28 basis-change fixture uses a basis of −1.75 INR/unit followed by +0.75 INR/unit after 2.5 elapsed seconds. The expected change is +2.50 INR/unit and the velocity is +1 INR/unit/s. The same fixture with a changed maturity withholds the result.

Batch 4 tests for M15 and M16 compare BSM and fixed-forward Black-76 exact combined shocks and selected Taylor residuals against independent Decimal and finite-difference values. Run `python verification/batch4_oracle.py`. Both fixture tolerances are 2e-12 INR per unit. The selected second-order approximation omits derivatives outside its defined set. Both market-calibrated endpoints are labelled as such.

The adversarial checks independently evaluate tiny OTM premiums for adjacent binary64 spot and strike coordinates. They also establish a nonlinear IV counterexample using an exact Black-76 premium of `0.9544997361036416` at volatility 4. A half-tick of `0.002665` lies beyond the repriced premium at volatility 4.05 even though the local Vega estimate is below five volatility points. Both new fixture rows are reproduced by `python verification/batch2_oracle.py`.

For the two published BSM fixture rows, the maximum observed absolute premium error was `2.48e-12`. The eight maximum absolute errors in fixture units for Delta, Gamma, Theta, Vega, Rho, Vanna, Volga and Charm were `2.56e-13`, `1.66e-13`, `3.52e-13`, `4.77e-13`, `4.14e-13`, `1.88e-13`, `1.89e-13` and `2.45e-13` against the printed Decimal values. The premium-150 IV error was `2.09e-15`. Across the seeded call/put domain, maximum BSM/Black-76 price disagreement was `7.11e-14` and conditioned IV round-trip error was `2.12e-10`.

Run `python verification/batch3_oracle.py` for independent 45-digit M17–M21 arithmetic. `PointInTimeVolatilityTest` compares all five outputs with a 1e-10 volatility budget and exercises a shortened session bucket, flat series, missing evidence and future corrections. `PointInTimeSurfaceTest` exercises nonuniform strikes, total variance and observed-price diagnostics. Separate tests cover low-Vega versus tick conditioning and expiry/knowledge eligibility.

## Batch 2 reproduction

Run `python verification/batch2_oracle.py` from repository root for the 55-digit Decimal price oracle and independently differenced Greeks. The two mandatory reference vectors and four negative-rate dividend/fixed-forward call/put examples are checked by `EuropeanKernelTest`. The test also runs two perturbation sizes and a seeded model-equivalence, convexity and conditioned IV sweep. Run `mvn -o -Dtest=EuropeanKernelTest,AlignedOptionValuationTest,BrentImpliedVolatilitySolverTest test` for focused acceptance.

On the two mandatory vectors, evaluating at the independent volatility inputs gave maximum absolute differences of 2.5e-12 in premium and 2.6e-13, 1.7e-13, 3.6e-13, 4.8e-13, 4.2e-13, 1.9e-13, 1.9e-13 and 2.5e-13 in Delta, Gamma, daily Theta, Vega/point, Rho/point, Vanna/point, Volga/point squared and daily Charm against the 12-decimal oracle display. The seeded domain gave maximum model price difference 7.11e-14 and conditioned IV round-trip error 2.12e-10. A 0.001-spaced CDF probe on [-12,12] versus Python erfc measured 2.22e-16 maximum absolute error and 8.92e-9 maximum relative error below -7. These numbers are sample results. Unrepresentable discount factors and derivatives are outside acceptance; zero-volatility and expiry states intentionally withhold the Greek vector.

## Independent results and golden fixtures

Reference engine uses Python standard-library erfc CDF, IEEE double price calculations, separate bisection and central/mixed price differences, with a 55-digit Decimal normal integral cross-check at the mandatory baseline. All below are theoretical deterministic examples. ACT/365, r=.065, q=0, K=S₀=26,000 and call. Monetary values are per underlying unit.

| Metric | 15% model baseline | ₹150 market-calibrated baseline |
| --- | ---: | ---: |
| Volatility annualized | 0.1500000000 | 0.0927728312 |
| Premium | 231.9101494536 | 150.0000000000 |
| Delta | 0.5280609686 | 0.5411976346 |
| Gamma | 0.0007368291 | 0.0011879259 |
| Theta/day | −17.7559837671 | −11.9470322137 |
| Vega/vol point | 14.3288023322 | 14.2876910509 |
| Rho/rate point | 2.5885952120 | 2.6698073835 |
| Vanna/vol point | −0.0013165353 | −0.0038753546 |
| Volga/vol-point² | 0.0033370261 | 0.0144352298 |
| Charm/day | −0.0020010461 | −0.0029322054 |

The prompt's preliminary values match independent references at their stated precision. The PDF's ₹231.89 and 9.354% do not follow from the stated inputs. Decimal gives 231.91014945356368347758116252. The PDF's Newton seed is approximately correct. Recalculated seed .104425185998 gives premium 166.657227226 and raw vega 1430.179120. Next σ=.092778234232 gives 150.007719691; σ=.092772831199 gives 150.000000002. At σ=.15, ₹150 requires Black-76 F=25,855.2180443 or equivalent q=0 BSM spot 25,823.0076475, holding K,T,r fixed. This is an implied value under fixed sigma, with no independently observed forward.

### Price scenarios

Rows 1–7 are (+50,0,0), (−50,0,0), (0,+.02,0), (0,−.02,0), (0,0,+1 day), (+50,−.02,0), (−50,+.02,0). Row 8 is the pages 23–25 shock (+40,+.012,+.25 day). All rate and yield moves are zero. Column labels name contributions and include the shock factors. First = baseline + delta + vega + theta. Selected second adds gamma, vanna, volga, charm. Residual is exact minus approximation; absolute price error is its magnitude. Relative error is absolute error / exact absolute model change. This denominator highlights when contributions nearly cancel.

**15% starting vol, initial model price 231.910149**

| # | Δ | Γ/2 | Vega | Theta | Vanna | Volga/2 | Charm | Exact | First | Selected second | Residual first | Residual second | Relative absolute errors % first / second |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 26.403048 | 0.921036 | 0.000000 | 0.000000 | 0.000000 | 0.000000 | 0.000000 | 259.230997 | 258.313198 | 259.234234 | 0.917799 | -0.003238 | 3.35934 / 0.01185 |
| 2 | -26.403048 | 0.921036 | 0.000000 | 0.000000 | 0.000000 | 0.000000 | 0.000000 | 206.430074 | 205.507101 | 206.428137 | 0.922973 | 0.001937 | 3.62233 / 0.00760 |
| 3 | 0.000000 | 0.000000 | 28.657605 | 0.000000 | 0.000000 | 0.006674 | 0.000000 | 260.573610 | 260.567754 | 260.574428 | 0.005856 | -0.000818 | 0.02043 / 0.00285 |
| 4 | 0.000000 | 0.000000 | -28.657605 | 0.000000 | 0.000000 | 0.006674 | 0.000000 | 203.260285 | 203.252545 | 203.259219 | 0.007740 | 0.001066 | 0.02702 / 0.00372 |
| 5 | 0.000000 | 0.000000 | 0.000000 | -17.755984 | 0.000000 | 0.000000 | 0.000000 | 213.563093 | 214.154166 | 214.154166 | -0.591073 | -0.591073 | 3.22162 / 3.22162 |
| 6 | 26.403048 | 0.921036 | -28.657605 | 0.000000 | 0.131654 | 0.006674 | 0.000000 | 230.876920 | 229.655593 | 230.714957 | 1.221327 | 0.161963 | 118.20482 / 15.67544 |
| 7 | -26.403048 | 0.921036 | 28.657605 | 0.000000 | 0.131654 | 0.006674 | 0.000000 | 235.098002 | 234.164706 | 235.224070 | 0.933296 | -0.126068 | 29.27664 / 3.95463 |
| 8 | 21.122439 | 0.589463 | 17.194563 | -4.438996 | -0.063194 | 0.002403 | -0.020010 | 265.924977 | 265.788155 | 266.296817 | 0.136821 | -0.371840 | 0.40224 / 1.09317 |

**₹150 calibrated starting vol, initial model price 150.000000**

| # | Δ | Γ/2 | Vega | Theta | Vanna | Volga/2 | Charm | Exact | First | Selected second | Residual first | Residual second | Relative absolute errors % first / second |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 27.059882 | 1.484907 | 0.000000 | 0.000000 | 0.000000 | 0.000000 | 0.000000 | 178.533480 | 177.059882 | 178.544789 | 1.473598 | -0.011309 | 5.16445 / 0.03963 |
| 2 | -27.059882 | 1.484907 | 0.000000 | 0.000000 | 0.000000 | 0.000000 | 0.000000 | 124.430885 | 122.940118 | 124.425026 | 1.490767 | 0.005860 | 5.83034 / 0.02292 |
| 3 | 0.000000 | 0.000000 | 28.575382 | 0.000000 | 0.000000 | 0.028870 | 0.000000 | 178.599113 | 178.575382 | 178.604253 | 0.023731 | -0.005139 | 0.08298 / 0.01797 |
| 4 | 0.000000 | 0.000000 | -28.575382 | 0.000000 | 0.000000 | 0.028870 | 0.000000 | 121.461433 | 121.424618 | 121.453488 | 0.036815 | 0.007945 | 0.12900 / 0.02784 |
| 5 | 0.000000 | 0.000000 | 0.000000 | -11.947032 | 0.000000 | 0.000000 | 0.000000 | 137.690345 | 138.052968 | 138.052968 | -0.362623 | -0.362623 | 2.94584 / 2.94584 |
| 6 | 27.059882 | 1.484907 | -28.575382 | 0.000000 | 0.387535 | 0.028870 | 0.000000 | 150.887495 | 148.484500 | 150.385813 | 2.402995 | 0.501682 | 270.76153 / 56.52785 |
| 7 | -27.059882 | 1.484907 | 28.575382 | 0.000000 | 0.387535 | 0.028870 | 0.000000 | 153.080467 | 151.515500 | 153.416814 | 1.564966 | -0.336347 | 50.80288 / 10.91870 |
| 8 | 21.647905 | 0.950341 | 17.145229 | -2.986758 | -0.186017 | 0.010393 | -0.029322 | 186.151863 | 185.806377 | 186.551772 | 0.345486 | -0.399909 | 0.95565 / 1.10619 |

For cases where elapsed time changes, the full Hessian on the active variable set adds time² and vol×time. The latter is zero in case 5. All other cases have full second-order values equal to the selected column because rates/carry/time do not change. Full 2nd time derivative reference uses two-sided differences in analytic theta with a price-only second/mixed check.

| Baseline / case | Time² term | Vol×time term | Full second price | Exact less full | Relative absolute error |
| --- | ---: | ---: | ---: | ---: | ---: |
| .15 / 5 | −.547962 | 0 | 213.606204 | −.043111 | .23498% |
| .15 / 8 | −.034248 | −.305524 | 265.957045 | −.032069 | .09428% |
| calibrated / 5 | −.336035 | 0 | 137.716933 | −.026588 | .21599% |
| calibrated / 8 | −.021002 | −.302888 | 186.227881 | −.076018 | .21028% |

### Pages 23–25 and ancillary examples

- New T=6.75/365=.018493150685. Intrinsic at S₁=26,040 is 40 on spot basis, while carry-consistent discounted call lower bound is about 71.23. Model A exact = ₹265.924977 (spot-referenced extrinsic ₹225.924977). Model B exact = ₹186.151863 (spot-referenced extrinsic ₹146.151863). Example quote ₹186.90 differs from Model B by approximately ₹0.748137. Model A's separate illustrative price ₹267.05 differs by about ₹1.125023. Residuals do not identify the source of trading flow.
- At ₹186.90 and S₁=26,040, IV = **10.53129834%**, delta .578647819, gamma .001048893, theta/day −13.455787, vega/point 13.851792. Total implied variance ≈.000205104288. At the PDF's 10.554%, w≈.000205989502. k=−.001537279319 specifically if the input forward is set to 26,040; a true forward requires separate evidence.
- Bid ₹186.60 and ask ₹187.20 give spread ₹0.60 and midpoint ₹186.90. The PDF gives no best-level quantities, so actual microprice is indeterminate. A synthetic 190 bid/110 ask reproduces ₹186.98. ₹36.90 × 65 = ₹2,398.50 before fees, conditional on that lot size and price. Quote ₹149.25/150.75 gives mid 150, spread 1.50, and possible LTP swing 1.50 with fixed quotes. Basis +40 to +65 shifts F by 25 points; first-order premium shift =25×fixed-forward delta if other inputs fixed, not an execution guarantee.
- Annualization example 375/5=75 bars. VIX day counts 43,200/525,600=30/365. Quote-grid inputs sufficient to recalculate a full index value are absent from the specification. Risk grid enumerated in PDF has six signed spot and two signed volatility shocks, 12 combinations. No real forecast, SPAN margin, implied forward, order-flow increment or strategy EV can be reproduced without missing market/portfolio/distribution inputs.
- Downstream strategy payoff algebra checked by split across strike regions in M32. Illustrative consistency checks: 100/110 call vertical at debit 3 gives BE 103, max gain 7 and loss 3. Symmetric 90/100/110 butterfly at debit 2 gives BE 92/108, max gain 8 and loss 2. Equal-wing 90/95/105/110 condor with credit 2 gives BE 93/107, gain 2 and loss 3. No concrete quotes and dates in the PDF for ten tradable strategies. The examples here test structure rather than trade viability.
- Independent European CRR at S=K=100, T=1, r=.05, q=.02 and σ=.20 gives 9.16650150, 9.21183287, 9.22320954 and 9.22510729 at n=32, 128, 512 and 1024, versus BSM 9.22700551. This fixture checks convergence for that parameter set and parity remains a separate property. The repository's narrow r=.05, q=0, T=1, σ=.20 benchmarks independently reconcile at 10.450583572 / 5.573526022 for BSM call/put, and 7.577082146 for both fixed-F Black-76 sides at F=K=100.

## Acceptance gates

Proposed numerical envelopes below define architecture input and QA targets. Tune on independent adversarial references and preserve the reason for any change.

| Check | Initial gate |
| --- | --- |
| Price and parity | Use absolute/relative budget max(1e−7 INR/unit, 1e−9 × max(discounted spot/forward and discounted strike)) for ordinary finite unrounded evaluations. Separately check near-zero time value on OTM and parity-restored ITM pricing. Display/persisted rounding gets its own scale/tick tests. Check strike convexity, monotonicity and bound limits; do not approve negative values hidden by clamp. |
| IV | Solver residual target 1e−6 INR/unit on well-conditioned reference grid. Independently reprice the returned result and meet model price error plus solver tolerance. Vol error gate 1e−7 raw where price conditioning and reference precision permit; use residual and bracket/conditioning otherwise. Endpoints, outside bounds and cap misses separate. Unit-aware round-trip check on tick-quantized premium uses local vega and half-tick as price uncertainty, not a numerical solver allowance. |
| Greeks | Analytic oracle vs production use component-specific raw abs starting budgets Δ 1e−7, Γ 1e−8, Θ 1e−5 annual, ν 1e−5, ρ 1e−5, Vanna 1e−7, Volga 1e−5, Charm 1e−6, plus 1e−7 relative. Independent FD adds grid-dependent truncation/cancellation estimate. For supplied reference grid, raw FD error ceilings respectively 2e−8, 2e−6, 5e−7, 4e−7, 2e−8, 1e−6, 1e−5, 8e−6. Near kinks use limits/status, not a single derivative error threshold. |
| Statistical estimators | Fixture tolerance max(1e−12 raw volatility, 1e−9 relative) on stable normal samples; zero on exact constant series. Four sample bars in oracle yield CC .5569959178, P .4266477536, GK .4488370960, RS .4387291081, YZ .5070605887, with CC using three true adjacent returns and YZ using three valid pairs. Validate unit invariance and near-constant stability. |
| Clock and quality | Provisional test profile for active liquid live observations: ≤1s matched-leg skew, fresh two-sided depth ≤3s and spot ≤5s, relative to trustworthy per-leg cutoff. LTP age ≤5s **only if approved** and inside valid quotes, plus explicit quote spread profile. Reject any leg with event or known availability after cutoff, invalid domains or unknown required times. Values are acceptance profiles, not exchange constants or guarantees. |

Expand edge tests to independently justified very short time, zero/near-zero vol, low vega, deep tails, negative rates/dividends, spot vs forward shocks, stale/crossed/missing quotes and exact zero levels. Test nonuniform strikes and arbitrary valid European chains. Use seeded randomized price bounds, strike convexity, parity, both model coordinates, round trips, finite differences at multiple step sizes and model equivalence. Add special sessions, December 7 CAS cutovers, corporate-action/lot changes, gaps, sequence permutations, retries, wire compatibility, missing temporal knowledge, live/replay parity and deterministic rerun IDs. A rounded publish format or recovery behavior can have separate acceptance from math. Current code numerical accuracy against these new budgets remains to be measured.

## Performance verification

Benchmark warm/cold JVM and isolated live/replay lanes on documented affordable hardware. Use deterministic data mixes with realistic underlyings, option universe, quote eligibility, IV evaluation counts, low-vega failures, session transitions, underlying fan-out, surface intervals and historical windows. Measure per-stage p50/p95/p99 and tail lag, compute and persistence throughput separately, CPU, memory/allocations/GC, queue depth, coalesced/skipped work, Kafka lag and PostgreSQL/Redis cost. Compare equivalent output quality and data coverage. Measure bounded backpressure and recovery, then test candidate optimizations against the same baseline. No throughput measurements were taken in this audit.

## Reproduce the reference

Copy the following into a temporary Python file and invoke Python 3. Standard-library only. For Greeks, the repricing differences independently check the analytical derivative forms across both models and both sides.

```python
from math import erfc, exp, log, pi, sqrt
from decimal import Decimal as D, localcontext
from statistics import variance

def n(x):
    return erfc(-x / sqrt(2)) / 2

def price(x, k, t, r, q, s, side=1, black=False):
    a = exp(-(r if black else q) * t)
    d = exp(-r * t)
    if t == 0 or s == 0:
        return max(0., side * (a * x - d * k))
    u = s * sqrt(t)
    z = (log(x / k) + (0 if black else r-q) * t) / u + u / 2
    return side * (a * x * n(side*z) - d * k * n(side*(z-u)))

def greeks(x, k, t, r, q, s, side=1, black=False):
    y = r if black else q
    b = 0 if black else r-q
    a, d, root = exp(-y*t), exp(-r*t), sqrt(t)
    z = (log(x/k) + (b+s*s/2)*t)/(s*root)
    w = z-s*root
    phi = exp(-z*z/2)/sqrt(2*pi)
    delta = side*a*n(side*z)
    gamma = a*phi/(x*s*root)
    vega = a*x*phi*root
    v = price(x,k,t,r,q,s,side,black)
    theta = -a*x*phi*s/(2*root) + (r*v if black else y*x*delta - side*r*d*k*n(side*w))
    rho = -t*v if black else side*d*k*t*n(side*w)
    vanna = -a*phi*w/s
    volga = vega*z*w/s
    charm = y*delta-a*phi*((b+s*s/2)/(s*root)-z/(2*t))
    return delta,gamma,theta,vega,rho,vanna,volga,charm

def bisect(f, lo, hi):
    assert f(lo) <= 0 <= f(hi)
    for _ in range(80):
        mid = (lo+hi)/2
        if f(mid) < 0:
            lo = mid
        else:
            hi = mid
    return (lo+hi)/2

def fd(x,k,t,r,q,s,side,black):
    def p(dx=0,dt=0,dr=0,ds=0):
        return price(x+dx,k,t-dt,r+dr,q,s+ds,side,black)
    h=x*1e-5
    v=min(1e-4,s/16)
    a=min(1e-5,t/100)
    rstep=1e-5
    c=p()
    return ((p(dx=h)-p(dx=-h))/(2*h),
            (p(dx=h)-2*c+p(dx=-h))/h**2,
            (p(dt=a)-p(dt=-a))/(2*a),
            (p(ds=v)-p(ds=-v))/(2*v),
            (p(dr=rstep)-p(dr=-rstep))/(2*rstep),
            (p(dx=h,ds=v)-p(dx=h,ds=-v)-p(dx=-h,ds=v)+p(dx=-h,ds=-v))/(4*h*v),
            (p(ds=v)-2*c+p(ds=-v))/v**2,
            (p(dx=h,dt=a)-p(dx=h,dt=-a)-p(dx=-h,dt=a)+p(dx=-h,dt=-a))/(4*h*a))

def decimal_baseline():
    with localcontext() as ctx:
        ctx.prec=55
        pi_d=D('3.14159265358979323846264338327950288419716939937510582097494')
        def nd(x):
            term=x
            total=term
            for j in range(1,100):
                term *= -x*x/(2*j)
                total += term/(2*j+1)
            return D('0.5')+total/(2*pi_d).sqrt()
        t=D(7)/365
        s=D('.15')
        r=D('.065')
        u=s*t.sqrt()
        d1=(r+s*s/2)*t/u
        return D(26000)*(nd(d1)-(-r*t).exp()*nd(d1-u))

x=k=26000
t,r,q=7/365,.065,0
iv=bisect(lambda s:price(x,k,t,r,q,s)-150,0,1)
f=bisect(lambda x:price(x,k,t,r,q,.15,black=True)-150,24000,27000)
print('Decimal baseline',decimal_baseline())
print('IV, implied forward at 15%, spot equivalent',iv,f,f*exp(-r*t))
cases=[(50,0,0),(-50,0,0),(0,.02,0),(0,-.02,0),(0,0,1),(50,-.02,0),(-50,.02,0),(40,.012,.25)]
for s in (.15,iv):
    p0=price(x,k,t,r,q,s)
    de,ga,th,ve,rh,va,vo,ch=greeks(x,k,t,r,q,s)
    print('BASE',s,p0,'greeks',*[round(z,10) for z in (de,ga,th/365,ve/100,rh/100,va/100,vo/10000,ch/365)])
    for i,(dx,ds,days) in enumerate(cases,1):
        dt=days/365
        exact=price(x+dx,k,t-dt,r,q,s+ds)
        terms=(de*dx,ga*dx*dx/2,ve*ds,th*dt,va*dx*ds,vo*ds*ds/2,ch*dx*dt)
        first=p0+terms[0]+terms[2]+terms[3]
        selected=p0+sum(terms)
        print(i,*[f'{z:.6f}' for z in (*terms,exact,first,selected,exact-first,exact-selected,abs(exact-selected)/abs(exact-p0)*100)])
print('Newton path')
s=sqrt(2*pi/t)*150/x
for _ in range(4):
    p=price(x,k,t,r,q,s)
    print(s,p,greeks(x,k,t,r,q,s)[3])
    s-=(p-150)/greeks(x,k,t,r,q,s)[3]
s=bisect(lambda s:price(26040,k,6.75/365,r,q,s)-186.90,0,1)
print('186.90 IV and Greeks raw',s,greeks(26040,k,6.75/365,r,q,s))
reg=[(100,100,.5,.04,.02,.2),(104,100,.2,-.01,.035,.25),(98,100,2/365,.06,.01,.12),
     (70,100,.25,.05,.02,.15),(145,100,.25,.05,.02,.15),(100,100,.3,.02,.02,.005)]
for black in (False,True):
    maxima=[0.]*8
    for args in reg:
        x,k,t,r,q,s=args
        assert abs(price(*args)-price(*args,side=-1)-(x*exp(-q*t)-k*exp(-r*t))) < 1e-11
        assert abs(price(*args)-price(x*exp((r-q)*t),k,t,r,q,s,black=True)) < 1e-11
        for side in (1,-1):
            exact=greeks(*args,side,black)
            check=fd(*args,side,black)
            maxima=[max(old,abs(a-b)) for old,a,b in zip(maxima,exact,check)]
    print('FD maximum raw absolute error',black,maxima)

bars=[(100,103,99,102),(103,105,101,104),(102,104,100,101),(101,106,100,105)]
ret=[log(c/bars[i-1][3]) for i,(o,h,l,c) in enumerate(bars) if i]
def average(values):
    return sum(values)/len(values)
def rs(samples):
    return average([log(h/o)*log(h/c)+log(l/o)*log(l/c) for o,h,l,c in samples])
jumps=[log(o/bars[i-1][3]) for i,(o,h,l,c) in enumerate(bars) if i]
intra=[log(c/o) for o,h,l,c in bars[1:]]
w=.34/(1.34+4/2)
print('volatility fixture',*[sqrt(252*z) for z in (
    variance(ret),average([log(h/l)**2 for o,h,l,c in bars])/(4*log(2)),
    average([.5*log(h/l)**2-(2*log(2)-1)*log(c/o)**2 for o,h,l,c in bars]),
    rs(bars),variance(jumps)+w*variance(intra)+(1-w)*rs(bars[1:]))])

print('full second-order extension')
for s in (.15,iv):
    x=k=26000
    t,r,q=7/365,.065,0.
    p0=price(x,k,t,r,q,s)
    de,ga,th,ve,rh,va,vo,ch=greeks(x,k,t,r,q,s)
    h=1e-6
    # Derivatives of elapsed-time theta, with independent price-difference check.
    tt=(greeks(x,k,t-h,r,q,s)[2]-greeks(x,k,t+h,r,q,s)[2])/(2*h)
    st=(greeks(x,k,t,r,q,s+h)[2]-greeks(x,k,t,r,q,s-h)[2])/(2*h)
    fdtt=(price(x,k,t-h,r,q,s)-2*p0+price(x,k,t+h,r,q,s))/h**2
    fdst=(price(x,k,t-h,r,q,s+h)-price(x,k,t-h,r,q,s-h)
          -price(x,k,t+h,r,q,s+h)+price(x,k,t+h,r,q,s-h))/(4*h*h)
    assert abs(tt-fdtt)<10 and abs(st-fdst)<10
    for i in (5,8):
        dx,ds,days=cases[i-1]
        dt=days/365
        exact=price(x+dx,k,t-dt,r,q,s+ds)
        extra1=tt*dt*dt/2
        extra2=st*ds*dt
        full=p0+de*dx+ga*dx*dx/2+ve*ds+th*dt+va*dx*ds+vo*ds*ds/2+ch*dx*dt+extra1+extra2
        print(s,i,extra1,extra2,full,exact-full,100*abs(exact-full)/abs(exact-p0))
print('quote arithmetic', (186.60+187.20)/2, (186.90-150)*65)
print('moneyness / variance consistency checks',
      log(26000/26040), .10554**2*(6.75/365), .10531298340424308**2*(6.75/365))

def s2_cdf(x):
    a=abs(x)
    k=1/(1+.2316419*a)
    w=1-exp(-a*a/2)/sqrt(2*pi)*(((((1.330274429*k-1.821255978)*k+1.781477937)*k-.356563782)*k+.319381530)*k)
    return 1-w if x<0 else w

reference_n=n
n=s2_cdf
print('S2 CDF approximation isolated',price(26000,26000,7/365,.065,0,.15),
      bisect(lambda z:price(26000,26000,7/365,.065,0,z)-150,.0001,5))
n=reference_n
print('synthetic microprice', (187.2*190+186.6*110)/300)
print('example basis/annual carry',40/26000,log(26040/26000)/(7/365))
def crr(x,k,t,r,q,s,steps):
    step=t/steps
    u=exp(s*sqrt(step))
    d=1/u
    prob=(exp((r-q)*step)-d)/(u-d)
    assert 0<=prob<=1
    v=[max(0,x*u**j*d**(steps-j)-k) for j in range(steps+1)]
    disc=exp(-r*step)
    for level in range(steps,0,-1):
        v=[disc*((1-prob)*v[j]+prob*v[j+1]) for j in range(level)]
    return v[0]

euro=price(100,100,1,.05,.02,.2)
print('European CRR n=32,128,512,1024 and closed form',
      *[crr(100,100,1,.05,.02,.2,j) for j in (32,128,512,1024)],euro)
print('published research fixture: discounted bound at 6.75d',26040-26000*exp(-.065*6.75/365))
for forward in (100,102):
    print('Black-76 benchmark',forward,price(forward,100,1,.05,0,.2,black=True))
print('BSM benchmark',price(100,100,1,.05,0,.2),price(100,100,1,.05,0,.2,side=-1))
```
