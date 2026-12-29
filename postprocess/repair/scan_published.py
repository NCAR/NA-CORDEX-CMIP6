# List days with impossible daily means in the published accumulated variables.
# One bad hour is enough to show up.  Reads only the daily files.
#
# Usage: python scan_published.py PUBDIR PUBVER

import sys, glob
import numpy as np
import netCDF4 as nc

pubdir, pubver = sys.argv[1:3]

# Lowest and highest believable daily mean (W m-2, or kg m-2 s-1)
limits = {
    'rsds': (-1, 600), 'rlds': (30, 700), 'rsdt': (-1, 700), 'rsut': (-1, 700),
    'rsus': (-1, 600), 'rlus': (30, 1000),
    'pr':   (-1e-5, 0.02), 'fzra':  (-1e-5, 0.02), 'snm': (-1e-5, 0.02),
    'mrro': (-1e-5, 0.05), 'mrros': (-1e-5, 0.05),
}

for var, (lo, hi) in limits.items():
    files = sorted(glob.glob(f'{pubdir}/day/{var}/{pubver}/*.nc'))
    if not files:
        print(f'{var}: not published')
        continue
    nbad = 0
    for f in files:
        with nc.Dataset(f) as ds:
            t = ds['time']
            dates = nc.num2date(t[:], t.units, t.calendar)
            for k in range(len(dates)):
                x = np.ma.masked_invalid(ds[var][k]).compressed()
                if x.size and (x.min() < lo or x.max() > hi):
                    nbad += 1
                    ncell = ((x < lo) | (x > hi)).sum()
                    print(f'{var}  {dates[k].strftime("%Y-%m-%d")}  min {x.min():.4g}  '
                          f'max {x.max():.4g}  ({ncell} of {x.size} cells)')
    print(f'{var}: {nbad} bad days in {len(files)} files')
