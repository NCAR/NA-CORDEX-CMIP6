# Compare published and shifted rsds with each other and with raw WRF output.
#
# Usage: python compare_shift.py PUBFILES_DIR SHIFTED_DIR RAWDIR YEAR [MM-DD ...]
#
#   PUBFILES_DIR  e.g. $pubdir/1hr/rsds/$pubver
#   SHIFTED_DIR   e.g. $test/rsds.1hr
#   RAWDIR        directory with the *_chunk directories
#   MM-DD         days to compare with raw (default: five days through the year)
#
# Test 1 uses every hour and grid cell: shifted[k] must equal published[k+1],
# except where the published value was impossible and has been replaced.
# Test 2 recomputes hourly and daily means from the raw running totals.
# If PATCHDIR is set (see shift_accumulated.sh), hours that raw can't give are
# computed from it.
# Test 3 looks for impossible values in every hour, e.g. where the raw running
# total was reset.  Test 2 can't see these: raw gives the same wrong value.

import os, sys, glob
import datetime as dt
import numpy as np
import netCDF4 as nc

pubdir, newdir, raw = sys.argv[1:4]
year = int(sys.argv[4])
days = sys.argv[5:] or ['01-01', '03-20', '06-21', '09-22', '12-31']

patchdir = os.environ.get('PATCHDIR', '')
sponge = 10      # cells trimmed from each edge by cmorize.sh
tol    = 0.15    # W m-2; rounding from compression (1 decimal) and raw float32

def open_year(d, y):
    m = glob.glob(f'{d}/rsds_*_{y}0101*.nc')
    if len(m) > 1:
        sys.exit(f'Error: more than one {y} file in {d}')
    return nc.Dataset(m[0]) if m else None

def values(ds, k):
    return np.ma.filled(ds['rsds'][k].astype('f8'), np.nan)

pub, new, nxt = open_year(pubdir, year), open_year(newdir, year), open_year(pubdir, year + 1)
if pub is None or new is None:
    sys.exit(f'Error: {year} file not found in both directories')
print(f'published: {pub.filepath()}\nshifted:   {new.filepath()}\n')
allok = True

def report(ok, text):
    global allok
    allok = allok and ok
    print(f'  {"PASS" if ok else "FAIL"}  {text}')

# --- Test 1: shifted file against published files ---------------------------
print('Test 1: every hour, every cell')
n = pub.dimensions['time'].size
same_axis = (new.dimensions['time'].size == n
             and np.array_equal(pub['time'][:], new['time'][:])
             and np.array_equal(pub['time_bnds'][:], new['time_bnds'][:]))
report(same_axis, f'time and time_bnds unchanged ({n} steps)')
if not same_axis:
    sys.exit(1)

nbad = 0
replaced = []       # steps where shifted differs and published was impossible
impossible = []     # (step, min, max)
def check_range(k0, block):
    lo = np.where(np.isnan(block), np.inf, block).min((1, 2))
    hi = np.where(np.isnan(block), -np.inf, block).max((1, 2))
    for m in np.where((lo < -1) | (hi > 1600))[0]:
        impossible.append((k0 + m, lo[m], hi[m]))

for i in range(0, n - 1, 240):
    j = min(i + 240, n - 1)
    a, b = values(new, slice(i, j)), values(pub, slice(i + 1, j + 1))
    check_range(i, a)
    differ = ~((a == b) | (np.isnan(a) & np.isnan(b)))
    for m in np.where(differ.any((1, 2)))[0]:
        if np.isnan(b[m]).all() or np.nanmin(b[m]) < -1 or np.nanmax(b[m]) > 1600:
            replaced.append(i + m)
        else:
            nbad += differ[m].sum()
report(nbad == 0, f'shifted[k] = published[k+1]: {nbad} cells differ'
       + (f', not counting {len(replaced)} replaced hour(s)' if replaced else ''))

end = values(new, n - 1)
check_range(n - 1, end[None])
if np.isnan(end).all():
    # Test 2 for 12-31 checks that raw has no value for this hour either
    report(True, 'last hour is missing')
else:
    report(nxt is not None and np.array_equal(end, values(nxt, 0), equal_nan=True),
           f'last hour = first hour of the {year + 1} file')

# --- Test 2: against raw ----------------------------------------------------
def chunk(y):
    ssp = '/ssp' in pubdir
    return f'{raw}/2015_chunk' if ssp and 2015 <= y <= 2019 else f'{raw}/{y//10*10 - 3}_chunk'

def running_total(chunkdir, day):
    """Raw running total (J m-2) for one day, as {hour: 2-D array}."""
    m = sorted(glob.glob(f'{chunkdir}/wrfout_hour_d01_{day}*'))
    if not m:
        return {}, None
    with nc.Dataset(m[0]) as f:
        run = f.SIMULATION_START_DATE
        hours = [int(s[11:13]) for s in nc.chartostring(f['Times'][:])]
        s = slice(sponge, -sponge)
        tot = f['I_ACSWDNB'][:, s, s].astype('f8') * 1e9 + f['ACSWDNB'][:, s, s].astype('f8')
    return dict(zip(hours, np.ma.filled(tot, np.nan))), run

def raw_flux(date):
    """24 hourly means (W m-2) for one day; NaN where raw steps are absent."""
    nextday = date + dt.timedelta(days=1)
    if (date.month, date.day) == (2, 28) and pub['time'].calendar in ('noleap', '365_day'):
        nextday = dt.date(date.year, 3, 1)
    tot, run = running_total(chunk(year), date)
    after, run_after = running_total(chunk(year), nextday)
    t23 = tot.get(23)
    if nextday.year != year or run_after != run:
        # Year end, or the raw files switch runs overnight: take both readings
        # for the last hour from the chunk that holds the next decade
        c = chunk(year + 1) if nextday.year != year else f'{raw}/{(year + 1)//10*10 - 3}_chunk'
        last, run = running_total(c, date)
        after, run_after = running_total(c, nextday)
        t23 = last.get(23) if run == run_after else None
    tot[24] = after.get(0)
    out = np.full((24,) + end.shape, np.nan)
    for h in range(24):
        a, b = (t23 if h == 23 else tot.get(h)), tot.get(h + 1)
        if a is not None and b is not None:
            x = (b - a) / 3600
            # Impossible: the running total jumps, so raw has no answer here
            if x.min() >= -1 and x.max() <= 1600:
                out[h] = x
    if patchdir:
        p, _  = running_total(patchdir, date)
        p2, _ = running_total(patchdir, nextday)
        p[24] = p2.get(0)
        for h in range(24):
            if np.isnan(out[h]).all() and p.get(h) is not None and p.get(h + 1) is not None:
                out[h] = (p[h + 1] - p[h]) / 3600
    return out

def maxdiff(a, b):
    d = np.abs(a - b)
    return np.nanmax(d) if np.isfinite(d).any() else np.nan

print('\nTest 2: against raw (largest difference over all cells, W m-2)')
print(f'  {"day":12s}{"hourly published":>18s}{"hourly shifted":>16s}'
      f'{"daily published":>17s}{"daily shifted":>15s}')
dates = nc.num2date(pub['time_bnds'][:, 0], pub['time'].units, pub['time'].calendar)
starts = np.array([f'{t.month:02d}-{t.day:02d}' for t in dates])
days += sorted({starts[k] for k in replaced} - set(days))
for md in days:
    k = np.where(starts == md)[0]
    if len(k) != 24:
        sys.exit(f'Error: no such day in {year}: {md}')
    s = slice(k[0], k[-1] + 1)
    r, p, w = raw_flux(dt.date(year, int(md[:2]), int(md[3:]))), values(pub, s), values(new, s)
    if np.isnan(r).all():
        gone = np.isnan(w).all()
        report(gone, f'{year}-{md}: no usable raw data; shifted is ' + ('missing too' if gone else 'NOT missing'))
        continue
    miss = np.isnan(r).all((1, 2)).sum()
    hp, hn = maxdiff(p, r), maxdiff(w, r)
    # Daily means over the same hours for all three (matters when some are missing)
    ok = ~np.isnan(r)
    m = lambda x: np.where(ok, x, 0).sum(0) / ok.sum(0)
    dp, dn = maxdiff(m(p), m(r)), maxdiff(m(w), m(r))
    match = np.array_equal(np.isnan(w), np.isnan(r))
    good = hn < tol and dn < tol and match
    allok = allok and good
    print(f'  {year}-{md}  {hp:16.2f}{hn:16.2f}{dp:17.2f}{dn:15.2f}   {"PASS" if good else "FAIL"}'
          + (f'  ({miss} hours missing in raw)' if miss else '')
          + ('' if match else '  missing hours do not match raw'))

print('\nTest 3: impossible values (below -1 or above 1600 W m-2)')
report(not impossible, f'{len(impossible)} hours in the shifted file')
for k, lo, hi in impossible[:20]:
    print(f'        starting {dates[k]}: min {lo:.1f}, max {hi:.1f}')

print('\nALL PASS' if allok else '\nSOMETHING FAILED')
sys.exit(0 if allok else 1)
