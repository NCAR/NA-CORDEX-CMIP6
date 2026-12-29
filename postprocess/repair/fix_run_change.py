# Repair steps in a shifted file that were differenced across two WRF runs.
# Called by shift_accumulated.sh; edits SHIFTED_FILE in place.
#
# Running totals from different runs start at different times, so a difference
# across them is meaningless.  Runs are told apart by SIMULATION_START_DATE in
# the raw files.  Where it changes from one daily file to the next, the step
# between them is
#   - recomputed from a chunk that has both files from one run, if there is one;
#   - otherwise set to missing if any value is impossible;
#   - otherwise left alone (e.g. entry to a patched gap whose totals were
#     adjusted to line up).
#
# Afterwards, any step that still has an impossible value in any cell is
# recomputed from PATCHDIR if that has both readings, or else set to missing
# everywhere.  PATCHDIR holds the untouched files of a separate run that filled
# a gap; steps that are already missing are recomputed from it too.
#  A jump in the running total affects the whole map, so
# the believable-looking cells in such a step can't be trusted either.
#
# Usage: python fix_run_change.py SHIFTED_FILE RAWDIR VAR YEAR CHUNK NEXT_CHUNK [PATCHDIR]
#   CHUNK, NEXT_CHUNK  chunk directories holding YEAR and YEAR+1

import sys, os, glob
import numpy as np
import netCDF4 as nc

path, raw, var, year, chunk, next_chunk = sys.argv[1:7]
year = int(year)
patchdir = sys.argv[7] if len(sys.argv) > 7 else ''

# (running total, bucket counter, bucket size), as in postproc_vars.py
J = 1e9
fields = {
    'pr':    [('RAINC', 'I_RAINC', 100.), ('RAINNC', 'I_RAINNC', 100.)],
    'rsds':  [('ACSWDNB', 'I_ACSWDNB', J)],
    'rlds':  [('ACLWDNB', 'I_ACLWDNB', J)],
    'rsus':  [('ACSWUPB', 'I_ACSWUPB', J)],
    'rlus':  [('ACLWUPB', 'I_ACLWUPB', J)],
    'rsdt':  [('ACSWDNT', 'I_ACSWDNT', J)],
    'rsut':  [('ACSWUPT', 'I_ACSWUPT', J)],
    'fzra':  [('AFWA_FZRA', None, 0)],
    'mrros': [('SFROFF', None, 0)],
    'mrro':  [('SFROFF', None, 0), ('UDROFF', None, 0)],
    'snm':   [('ACSNOM', None, 0)],
}[var]
prefix = {'fzra': 'wrfout_afwa_d01', 'mrros': 'wrfout_d01', 'mrro': 'wrfout_d01',
          'snm': 'wrfout_d01'}.get(var, 'wrfout_hour_d01')
step   = 6 if prefix == 'wrfout_d01' else 1              # hours
lo, hi = (-1, 1600) if var.startswith('r') else (-1e-5, 0.2)   # impossible outside

def raw_files(chunkdir, pattern):
    return sorted(glob.glob(f'{chunkdir}/{prefix}_{pattern}*'))

def run_start(f):
    with nc.Dataset(f) as ds:
        return ds.SIMULATION_START_DATE

def day(f):
    return os.path.basename(f)[len(prefix) + 1:][:10]

def stamps(f):
    with nc.Dataset(f) as ds:
        return [s[:13] for s in nc.chartostring(ds['Times'][:])]

def patch_step(k):
    """(file, index) in PATCHDIR for the reading at the start of step k, or None."""
    if k >= len(slots):
        return None
    f = raw_files(patchdir, label[k][:10])
    if len(f) != 1:
        return None
    hours = stamps(f[0])
    return (f[0], hours.index(label[k])) if label[k] in hours else None

def running_total(f, k):
    with nc.Dataset(f) as ds:
        tot = 0.
        for acc, bucket, size in fields:
            tot = tot + ds[acc][k].astype('f8')
            if bucket:
                tot = tot + ds[bucket][k].astype('f8') * size
    return np.ma.filled(tot, np.nan)

# Consecutive raw files behind this year's values: all of this year, plus
# Dec 31 to Jan 1 in the chunk that the borrowed last step came from
files = raw_files(f'{raw}/{chunk}', f'{year}-')
pairs = list(zip(files[:-1], files[1:]))
end = raw_files(f'{raw}/{next_chunk}', f'{year}-12-31') + raw_files(f'{raw}/{next_chunk}', f'{year+1}-01-01')
if len(end) == 2:
    pairs.append(tuple(end))
start = {f: run_start(f) for f in set(files + end)}

out = nc.Dataset(path, 'r+')
mask0 = np.ma.getmaskarray(out[var][0])
t = out['time_bnds'][:, 0] + 1/1440       # one minute (days), so rounding can't change the hour
slots = {d.strftime('%Y-%m-%d_%H'): k for k, d in
         enumerate(nc.num2date(t, out['time'].units, out['time'].calendar))}

for f0, f1 in pairs:
    if start[f0] == start[f1]:
        continue
    d0, d1 = day(f0), day(f1)
    label = f'{d0} to {d1}: run changes ({start[f0][:10]} to {start[f1][:10]})'
    s0, s1 = stamps(f0)[-1], stamps(f1)[0]
    if s0 != f'{d0}_{24 - step}' or s1 != f'{d1}_00':
        print(f'    {label}; next to a raw gap, not touched')
        continue
    k = slots[s0]
    if k + 1 < len(slots) and slots.get(s1) != k + 1:
        print(f'    {label}; raw days missing in between, not touched')
        continue
    old = out[var][k]
    if np.ma.getmaskarray(old).all():
        print(f'    {label}; {s0}:00 already missing')
        continue

    # Look for both days from one run, preferring the run of the later file
    found = None
    for c in sorted(glob.glob(f'{raw}/*_chunk')):
        g0, g1 = raw_files(c, d0), raw_files(c, d1)
        if len(g0) == 1 and len(g1) == 1 and run_start(g0[0]) == run_start(g1[0]) \
           and stamps(g0[0])[-1] == s0 and stamps(g1[0])[0] == s1:
            if found is None or run_start(g1[0]) == start[f1]:
                found = (c, g0[0], g1[0])

    if found:
        new = (running_total(found[2], 0) - running_total(found[1], -1)) / (step * 3600.)
        trim = (new.shape[0] - old.shape[0]) // 2         # sponge zone
        new = new[trim:trim + old.shape[0], trim:trim + old.shape[1]]
        if new.shape != old.shape or new.min() < lo or new.max() > hi:
            sys.exit(f'Error: {label}: bad replacement from {found[0]} '
                     f'(shape {new.shape}, min {new.min():.4g}, max {new.max():.4g})')
        # Cells already missing (ocean, for land variables) stay missing
        out[var][k] = np.ma.masked_array(new.astype('f4'), np.ma.getmaskarray(old))
        print(f'    {label}; {s0}:00 recomputed from {os.path.basename(found[0])}')
    elif old.min() < lo or old.max() > hi:
        out[var][k] = np.ma.masked_all(old.shape, 'f4')
        print(f'    {label}; {s0}:00 set to missing')
    else:
        print(f'    {label}; {s0}:00 looks normal, not touched')

# Repair steps that are still impossible, or set them to missing
label = {k: s for s, k in slots.items()}
bad = []
redone = []
n = len(out.dimensions['time'])
for i in range(0, n, 240):
    x = np.ma.filled(out[var][i:min(i + 240, n)].astype('f8'), np.nan)
    with np.errstate(invalid='ignore'):
        wrong = ((x < lo) | (x > hi)).any((1, 2))
        gone  = np.isnan(x).all((1, 2))
    for k in i + np.where(wrong | gone)[0]:
        a, b = (patch_step(k), patch_step(k + 1)) if patchdir else (None, None)
        if a and b:
            new = (running_total(*b) - running_total(*a)) / (step * 3600.)
            shape = out[var].shape[1:]
            trim = (new.shape[0] - shape[0]) // 2
            new = new[trim:trim + shape[0], trim:trim + shape[1]]
            if new.shape == shape and new.min() >= lo and new.max() <= hi:
                # Land variables: keep the ocean mask of the first step of the year
                out[var][k] = np.ma.masked_array(new.astype('f4'), mask0)
                redone.append(k)
                continue
        if wrong[k - i]:
            bad.append(k)
for k in bad:
    out[var][k] = np.ma.masked_all(out[var].shape[1:], 'f4')
if redone:
    print(f'    {len(redone)} steps recomputed from the patch run, '
          f'{label[redone[0]]}:00 to {label[redone[-1]]}:00')
if len(bad) > 24:
    print(f'    WARNING: {len(bad)} impossible steps set to missing, {label[bad[0]]}:00 to '
          f'{label[bad[-1]]}:00; check the raw data for {year}')
elif bad:
    print('    impossible, set to missing: ' + ', '.join(f'{label[k]}:00' for k in bad))

out.close()
