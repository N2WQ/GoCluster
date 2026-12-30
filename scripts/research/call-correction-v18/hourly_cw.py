"""Counts raw CW rows per UTC hour in RBN day archives, before any replay.

usage: python -I hourly_cw.py YYYYMMDD.zip ...
A day with any hour above 100,000 is not an ordinary day for this trial.
"""
import collections, csv, io, sys, zipfile
LIMIT = 100000
for path in sys.argv[1:]:
    hours = collections.Counter()
    with zipfile.ZipFile(path) as z:
        (name,) = [n for n in z.namelist() if n.endswith('.csv')]
        rows = csv.DictReader(io.TextIOWrapper(z.open(name), encoding='latin-1', newline=''))
        for r in rows:
            if r.get('tx_mode') == 'CW': hours[r['date'][:13]] += 1
    assert len(hours) == 24 and len({h[:10] for h in hours}) == 1, (path, len(hours), 'not one full UTC day')
    top, n = hours.most_common(1)[0]
    print(path, 'CW rows', sum(hours.values()), 'busiest hour', top, n, 'QUIET' if n <= LIMIT else 'NOT QUIET')
