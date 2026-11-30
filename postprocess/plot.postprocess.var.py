# Authors: Seth McGinnis, Jacob Stuivenvolt-Allen

# Purpose:
# --------
# Plot a single post-processed CORDEX-CMIP6 NetCDF file for QA purposes.
# Produces a combined figure with a row of 3 map panels (first, middle, last
# timestep) above a full timeseries panel with raw and smoothed overlays.
#
# Maps are plotted in native Lambert Conformal x/y space.
#
# Usage:
#   python plot.postprocess.var.py INFILE OUTDIR
#
#   INFILE   Path to a post-processed NetCDF file
#   OUTDIR   Directory for output figures (created if needed)
#
# Output filename matches the input filename with .png extension.
# Variable name, frequency, and time range are inferred from the filename.

import matplotlib
matplotlib.use('Agg')

import xarray as xr
import cftime
import numpy as np
import pandas as pd
import matplotlib.pyplot as plt
import matplotlib.gridspec as gridspec
import cartopy.crs as ccrs
import cartopy.feature as cfeature
import sys
import os

# -------------------------
# Arguments
# -------------------------
if len(sys.argv) != 3:
    sys.exit(f'Usage: {sys.argv[0]} INFILE OUTDIR')

infile  = sys.argv[1]
outdir  = sys.argv[2]

os.makedirs(outdir, exist_ok=True)

# -------------------------
# Parse filename
# -------------------------
# CORDEX filename format:
#   var_domain_drvsrc_drvexp_drvvar_inst_src_verreal_freq_timespan.nc
basename = os.path.basename(infile)
stem     = basename[:-3]  # strip .nc
parts    = stem.split('_')
var      = parts[0]
freq     = parts[8]
timespan = parts[9] if len(parts) > 9 else ''

outfile = os.path.join(outdir, stem + '.png')

# -------------------------
# Load data
# -------------------------
print(f'Loading {infile}')
# Force cftime decoding so time handling is identical for all calendars
# (noleap, proleptic_gregorian, standard).
ds = xr.open_dataset(infile,
                     decode_times=xr.coders.CFDatetimeCoder(use_cftime=True))
da = ds[var]

# Soil-layer variables (mrsol) have a depth axis; plot the deepest layer,
# since the top layer duplicates mrsos.
if 'depth' in da.dims:
    da = da.isel(depth=-1)
    print(f'  {var} has a depth axis; plotting layer at {float(da.depth):.2f} m')

static = (freq == 'fx')

if static:
    print(f'  var={var}, freq={freq} (static)')
else:
    nt = da.sizes['time']
    print(f'  var={var}, freq={freq}, ntimes={nt}')

units = da.attrs.get('units', '')

# -------------------------
# Projection
# -------------------------
# Data is on a Lambert Conformal grid; plot in native x/y space by using
# pcrs as both the axes projection and the data transform.

crs_var = ds['crs']
sp = crs_var.attrs['standard_parallel']
pcrs = ccrs.LambertConformal(
    central_longitude=float(crs_var.attrs['longitude_of_central_meridian']),
    central_latitude=float(crs_var.attrs['latitude_of_projection_origin']),
    standard_parallels=(float(sp[0]), float(sp[1])),
)

lon = ds['lon'].values
lat = ds['lat'].values

# -------------------------
# Map panel helper
# -------------------------
def format_map(ax):
    ax.add_feature(cfeature.COASTLINE.with_scale('10m'), linewidth=0.2)
    ax.add_feature(cfeature.STATES.with_scale('10m'),  linewidth=0.2, alpha=0.5)
    ax.add_feature(cfeature.BORDERS.with_scale('10m'), linewidth=0.2, alpha=0.5)

# -------------------------
# Static case: single map, no timeseries
# -------------------------
if static:
    vmin, vmax = da.min().item(), da.max().item()

    fig = plt.figure(figsize=(5, 6))
    gs  = gridspec.GridSpec(1, 1, figure=fig,
                            top=0.93, bottom=0.08,
                            left=0.05, right=0.97)
    ax = fig.add_subplot(gs[0, 0], projection=pcrs)

    cf = ax.pcolormesh(lon, lat, da,
                       vmin=vmin, vmax=vmax,
                       cmap='nipy_spectral',
                       transform=ccrs.PlateCarree())
    format_map(ax)

    # Colorbar under map panel
    pos = ax.get_position()
    cbar_ax = fig.add_axes([pos.x0 + 0.01, pos.y0 - 0.025,
                             pos.width - 0.02, 0.012])
    plt.colorbar(cf, cax=cbar_ax, orientation='horizontal', label=units)

    fig.suptitle(f'{var}  |  {freq}  |  {timespan}', fontsize=10)
    plt.savefig(outfile, dpi=150)
    plt.close()
    print(f'Saved: {outfile}')
    sys.exit(0)

# -------------------------
# Time-varying case
# -------------------------

# Timeseries near Boulder
target_lat = 40.0
target_lon = 255.75

dist = np.sqrt((da['lat'] - target_lat)**2 + (da['lon'] - target_lon)**2)
j, i = np.unravel_index(int(dist.argmin()), dist.shape)
ts    = da[:, j, i].values
times = da['time'].values

# Rolling window by frequency; pandas rolling handles edges cleanly
rolling_windows = {'1hr': 24 * 5, '6hr': 4 * 5, 'day': 30, 'mon': 12}
rw = rolling_windows.get(freq, 5)

# -------------------------
# Time slices: first, middle, last
# -------------------------
tidx   = [0, nt // 2, nt - 1]
slices = [da.isel(time=t) for t in tidx]

# Shared color scale across all three slices; masked values skipped automatically
subset = da.isel(time=tidx)
vmin, vmax = subset.min().item(), subset.max().item()

# -------------------------
# Figure layout
# -------------------------
fig = plt.figure(figsize=(14, 8))
gs  = gridspec.GridSpec(2, 3, figure=fig,
                        height_ratios=[3, 1],
                        top=0.93, bottom=0.08,
                        left=0.05, right=0.97,
                        hspace=0.40, wspace=0.12)

map_axes = [fig.add_subplot(gs[0, k], projection=pcrs) for k in range(3)]
ts_ax    = fig.add_subplot(gs[1, :])

# -------------------------
# Map panels
# -------------------------
for k, (ax, t, data) in enumerate(zip(map_axes, tidx, slices)):
    cf = ax.pcolormesh(lon, lat, data,
                       vmin=vmin, vmax=vmax,
                       cmap='nipy_spectral',
                       transform=ccrs.PlateCarree())
    format_map(ax)
    time_str = str(da.time.values[t])[:16]
    ax.set_title(time_str, fontsize=8, loc='left')

    # Colorbar under each map panel
    pos = ax.get_position()
    cbar_ax = fig.add_axes([pos.x0 + 0.01, pos.y0 - 0.025,
                             pos.width - 0.02, 0.012])
    plt.colorbar(cf, cax=cbar_ax, orientation='horizontal',
                 label=units if k == 1 else '')

# -------------------------
# Timeseries panel
# -------------------------
#ts_ax.plot(times, ts, color='cadetblue', lw=0.5, alpha=0.8, label='raw')
#if rw > 1 and nt > rw:
#    smoothed = pd.Series(ts).rolling(rw, center=True, min_periods=1).mean().values
#    ts_ax.plot(times, smoothed,
#               color='darkslategray', lw=1.5, label=f'{rw}-step mean')
#    ts_ax.legend(fontsize=8, loc='upper right')
#
#ts_ax.set_ylabel(units)
#ts_ax.set_title(f'{var} near Boulder ({target_lat}°N, {target_lon}°E)',
#                fontsize=9, loc='left')


# -------------------------
# Timeseries panel
# -------------------------
calendar = times[0].calendar
time_units = f'days since {times[0].strftime("%Y-%m-%d %H:%M:%S")}'
t_num = cftime.date2num(times, units=time_units, calendar=calendar)

ts_ax.plot(t_num, ts, color='cadetblue', lw=0.5, alpha=0.8, label='raw')
if rw > 1 and nt > rw:
    smoothed = pd.Series(ts).rolling(rw, center=True, min_periods=1).mean().values
    ts_ax.plot(t_num, smoothed,
               color='darkslategray', lw=1.5, label=f'{rw}-step mean')
    ts_ax.legend(fontsize=8, loc='upper right')

def _fmt_cftime(x, pos=None):
    return cftime.num2date(x, units=time_units, calendar=calendar).strftime('%Y-%m-%d')

ts_ax.xaxis.set_major_formatter(plt.FuncFormatter(_fmt_cftime))
fig.autofmt_xdate()


# -------------------------
# Figure title and save
# -------------------------
fig.suptitle(f'{var}  |  {freq}  |  {timespan}', fontsize=10)
plt.savefig(outfile, dpi=150)
plt.close()
print(f'Saved: {outfile}')
