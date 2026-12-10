"""Independent Decimal price, bisection and finite-difference oracle for Batch 2.

Run: python verification/batch2_oracle.py
"""
from decimal import Decimal as D, getcontext
from math import inf, nextafter

getcontext().prec = 55
INV_ROOT_2PI = D("0.3989422804014326779399460599343818684758586311649346577")


def cdf(x):
    # Integral of exp(-x*x/2), used on the moderate standardized inputs below.
    term = x
    total = x
    for n in range(1, 180):
        term *= -x * x / (2 * n)
        total += term / (2 * n + 1)
    return D(".5") + INV_ROOT_2PI * total


def price(x, t, r, v, k, q=0, sign=1, fixed_forward=False):
    a = (-t * (r if fixed_forward else q)).exp()
    b = (-r * t).exp()
    carry = 0 if fixed_forward else r - q
    w = v * t.sqrt()
    d1 = ((x / k).ln() + carry * t) / w + w / 2
    d2 = d1 - w
    return sign * (x * a * cdf(sign * d1) - k * b * cdf(sign * d2))


def sensitivities(p, x, t, r, v):
    xh, h = D("1e-8"), D("1e-12")
    def f(dx=0, dt=0, dr=0, dv=0):
        return p(x+dx, t+dt, r+dr, v+dv)
    mid = f()
    return (mid, (f(xh)-f(-xh))/(2*xh), (f(xh)+f(-xh)-2*mid)/(xh*xh),
            (f(dt=-h)-f(dt=h))/(2*h*365), (f(dv=h)-f(dv=-h))/(200*h),
            (f(dr=h)-f(dr=-h))/(200*h),
            (f(xh,dv=h)-f(-xh,dv=h)-f(xh,dv=-h)+f(-xh,dv=-h))/(400*xh*h),
            (f(dv=h)+f(dv=-h)-2*mid)/(10000*h*h),
            (f(xh,dt=-h)-f(-xh,dt=-h)-f(xh,dt=h)+f(-xh,dt=h))/(4*xh*h*365))


def main():
    x, t, r = D(26000), D(7)/365, D(".065")
    def p(x, t, r, v):
        return price(x, t, r, v, D(26000))
    # Initial interval chosen independently inside the region where the series is well conditioned.
    low, high = D(".04"), D(".30")
    for _ in range(115):
        mid = (low + high) / 2
        if p(x,t,r,mid) < 150:
            low = mid
        else:
            high = mid
    print("price delta gamma theta/day vega/point rho/point vanna/point volga/point^2 charm/day")
    for v in (D(".15"), (low+high)/2):
        print("sigma", v)
        print(" ".join(format(n, ".12f") for n in sensitivities(p, x, t, r, v)))
    for fixed in (False, True):
        for sign in (1, -1):
            def variant(x, t, r, v):
                return price(x, t, r, v, D(100), D(".032"), sign, fixed)
            print("fixed_forward", fixed, "side", sign,
                  " ".join(format(n, ".12f") for n in sensitivities(variant, D(101), D(".4"), D("-.01"), D(".24"))))
    for sign in (1, -1):
        print("adjacent-coordinate premium", sign,
              price(D(100), D(1), D(0), D(1e-16), D(nextafter(100., inf)), sign=sign))
    for sigma in (D("3.95"), D(4), D("4.05")):
        print("nonlinear IV test premium", sigma, price(D(1), D(1), D(0), sigma, D(1), fixed_forward=True))


if __name__ == "__main__":
    main()
