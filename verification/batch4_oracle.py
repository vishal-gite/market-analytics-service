"""Independent M15/M16 fixture using Decimal prices and finite differences."""

from batch2_oracle import D, price, sensitivities


def main():
    for fixed_forward in (False, True):
        for sign in (1, -1):
            def baseline(x, t, r, vol):
                return price(x, t, r, vol, D(100), D(".032"), sign, fixed_forward)

            start = (D(101), D(".4"), D("-.01"), D(".24"))
            premium, delta, gamma, theta_day, vega_pt, rho_pt, vanna_pt, volga_pt2, charm_day = sensitivities(
                baseline, *start
            )
            end = price(D("101.05"), D(".3999"), D("-.0099"), D(".2402"),
                        D(100), D(".0319"), sign, fixed_forward)
            dx, dv, elapsed, dr, dq = map(D, (".05", ".0002", ".0001", ".0001", "-.0001"))
            approx = (delta * dx + gamma * dx ** 2 / 2 + vega_pt * dv * 100
                      + theta_day * elapsed * 365 + rho_pt * dr * 100
                      + vanna_pt * dx * dv * 100 + volga_pt2 * dv ** 2 * 10000 / 2
                      + charm_day * dx * elapsed * 365)
            if not fixed_forward:
                approx -= start[1] * start[0] * delta * dq
            print(f"fixed_forward={fixed_forward} sign={sign} exact={end-premium} residual={end-premium-approx}")


if __name__ == "__main__":
    main()
