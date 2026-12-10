"""Independent M17-M21 statistical fixture. Run with python verification/batch3_oracle.py."""
from decimal import Decimal as D, getcontext

getcontext().prec = 45
bars = [tuple(map(D, row)) for row in [(100, 105, 98, 102), (104, 108, 101, 107),
                                      (106, 109, 100, 101), (103, 107, 102, 106)]]

def mean(xs):
    return sum(xs) / len(xs)

def sample(xs):
    m = mean(xs)
    return sum((x - m)**2 for x in xs) / (len(xs) - 1)

def rs(rows):
    return mean([(h/o).ln() * (h/c).ln() + (l/o).ln() * (l/c).ln() for o,h,l,c in rows])

previous = [row[-1] for row in bars[:-1]]
pairs = list(zip(bars[1:], previous))
n = len(pairs)
weight = D('.34') / (D('1.34') + D(n + 1) / (n - 1))
variance = [
    sample([(c/b).ln() for (_,_,_,c),b in pairs]),
    mean([(h/l).ln()**2 / (4*D(2).ln()) for o,h,l,c in bars]),
    mean([(h/l).ln()**2 / 2 - (2*D(2).ln()-1)*(c/o).ln()**2 for o,h,l,c in bars]),
    rs(bars),
    sample([(o/b).ln() for (o,_,_,_),b in pairs]) + weight * sample([(c/o).ln() for (o,_,_,c),_ in pairs])
    + (1-weight) * rs(bars[1:])
]
for name,v in zip(('CC','Parkinson','Garman-Klass','Rogers-Satchell','Yang-Zhang'), variance):
    print(name, (252*v).sqrt())
