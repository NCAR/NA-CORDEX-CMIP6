"""
Patch selected accumulated WRF variables across the nor-370 ssp370 gap,
writing output in the SAME FILE FORMAT as the source WRF files (same
filenames, dims, variables, attributes), so it can be dropped directly
into the simulation directory for post-processing.

Approach: for each day file touched by the interior gap, copy the PATCH
RUN's own file into OUT_DIR (the raw archive has no file at all for these
dates -- that's the reason a patch run exists), then overwrite only the
corrected variables' data at the interior timesteps in that copy. Every
other variable, every non-interior timestep, and all attributes/encoding
are left exactly as they are in the patch run's own file.

Every variable gets the same treatment: a single flat offset from the entry
anchor ("treatment B" in the patch_methods doc).  Each step inside the gap is
then exactly the patch run's own increment.  The linear taper described there
is NOT used: it would add a small constant flux to every hour, night included.
The cost is that the step leaving the gap (03-29 23:00 to 03-30 00:00) is not
valid in the merged files.  Mask it, or take it from the patch run.

The offset is purely additive, and addition distributes over a sum. So RAINC and RAINNC are corrected
INDEPENDENTLY here, each against its own anchor values -- this gives the
exact same total pr correction as correcting (RAINC+RAINNC) as one
quantity, and avoids having to invent a rule for splitting a combined
correction back across two native variables.

For bucket-pair variables (base + I_bucket), the corrected combined value
is decomposed back as:
    bucket_index = floor(combined / BUCKET)
    base_value   = combined - bucket_index * BUCKET
where BUCKET is 100 mm for precipitation and 1e9 J m-2 for radiation.
(Version 03 used 100 for radiation too, which made 2065 radiation 1e7 times
too large.  Both sizes are now checked against the files' global attributes.)
This reproduces the correct combined total on read-back (base + I*BUCKET)
but does not reconstruct WRF's actual historical bucket-tip sequence --
invisible to anything reading combined = I*BUCKET + base, which is how
every downstream consumer in this pipeline uses it.

ASSUMPTIONS TO VERIFY (untested against real files):
  - AFWA_SNOW/AFWA_FZRA/AFWA_SNOWFALL excluded (unconfirmed patch-run AFWA stream).
  - ACLWDNT/ACLWDNTC excluded (base field absent in both raw and patch archives).
  - netCDF4 python package is available in this environment.
  - Source variable dtype is float32 and bucket-index dtype is int32, matching
    the ncdump output seen so far; if a variable differs, its write will
    silently upcast/downcast via netCDF4's assignment, worth spot-checking
    one patched file with ncdump -h afterward.
"""

import shutil
import numpy as np
import pandas as pd
import xarray as xr
import netCDF4 as nc4
from pathlib import Path

RAW_DIR = Path("/glade/campaign/ral/risc/collections/na-cordex-cmip6/raw/"
               "NorESM2-MM/ssp370/2057_chunk")
PATCH_DIR = Path("/glade/derecho/scratch/jsallen/NA-CORDEX-CMIP6/"
                  "patch_NorESM2-MM_SSP370/wrf_d01/2065_chunk")
OUT_DIR = Path("./patched_wrf_files_04")
OUT_DIR.mkdir(exist_ok=True)

BUCKET_MM = 100.0   # precipitation
BUCKET_J = 1.0e9    # radiation
NOMINAL_TA = pd.Timestamp("2065-03-19 23:00")
NOMINAL_TB = pd.Timestamp("2065-03-30 00:00")
ANCHOR_TOL = pd.Timedelta("5min")

FILE_TEMPLATE = {
    "hourly": "wrfout_hour_d01_{:%Y-%m-%d}_00:00:00",
    "6hourly": "wrfout_d01_{:%Y-%m-%d}_00:00:00",
    "afwa": "wrfout_afwa_d01_{:%Y-%m-%d}_00:00:00",
}

# streams with the same cadence as the nominal hourly gap boundary; anchors
# for these use nearest+tolerance rather than directional pad/backfill
HOURLY_CADENCE_STREAMS = {"hourly", "afwa"}

# name, bucket size, stream, [(base_var, bucket_var_or_None), ...]
VARIABLE_GROUPS = [
    dict(name="pr", bucket=BUCKET_MM, stream="hourly",
         vars=[("RAINC", "I_RAINC"), ("RAINNC", "I_RAINNC")]),
    dict(name="ac_heat_flux", bucket=None, stream="hourly",
         vars=[("ACHFX", None), ("ACLHF", None)]),
    dict(name="ac_ground_flux", bucket=None, stream="6hourly",
         vars=[("ACGRDFLX", None)]),
    dict(name="runoff_snowmelt", bucket=None, stream="6hourly",
         vars=[("SFROFF", None), ("UDROFF", None), ("ACSNOM", None)]),
    dict(name="radiation_hourly", bucket=BUCKET_J, stream="hourly",
         vars=[("ACSWUPT", "I_ACSWUPT"), ("ACSWDNT", "I_ACSWDNT"),
               ("ACSWUPB", "I_ACSWUPB"), ("ACSWDNB", "I_ACSWDNB"),
               ("ACLWUPB", "I_ACLWUPB"), ("ACLWDNB", "I_ACLWDNB")]),
    dict(name="radiation_clearsky_6hourly", bucket=BUCKET_J, stream="6hourly",
         vars=[("ACSWUPTC", "I_ACSWUPTC"), ("ACSWDNTC", "I_ACSWDNTC"),
               ("ACSWUPBC", "I_ACSWUPBC"), ("ACSWDNBC", "I_ACSWDNBC"),
               ("ACLWUPT", "I_ACLWUPT"), ("ACLWUPTC", "I_ACLWUPTC"),
               ("ACLWUPBC", "I_ACLWUPBC"), ("ACLWDNBC", "I_ACLWDNBC")]),
    dict(name="afwa_accum", bucket=None, stream="afwa",
         vars=[("AFWA_SNOW", None), ("AFWA_FZRA", None), ("AFWA_SNOWFALL", None)]),
]


def decode_wrf_times(ds):
    raw = ds["Times"].values
    if raw.dtype.kind in ("S", "U"):
        strs = [row.tobytes().decode("utf-8") if isinstance(row, np.ndarray)
                else (row.decode("utf-8") if isinstance(row, bytes) else str(row))
                for row in raw]
    elif raw.dtype.kind in ("i", "u"):
        strs = ["".join(chr(c) for c in row) for row in raw]
    else:
        raise TypeError(f"Unexpected dtype for Times: {raw.dtype}")
    return pd.to_datetime(strs, format="%Y-%m-%d_%H:%M:%S")


def open_range(dir_, stream, day_start, day_end, keep_vars=None):
    template = FILE_TEMPLATE[stream]
    days = pd.date_range(day_start.normalize(), day_end.normalize(), freq="D")
    dss = []
    for d in days:
        ds = xr.open_dataset(dir_ / template.format(d))
        if keep_vars is not None:
            ds = ds[[v for v in keep_vars if v in ds.variables]]
        ds = ds.assign_coords(Time=("Time", decode_wrf_times(ds)))
        dss.append(ds)
    return xr.concat(dss, dim="Time").sortby("Time")


def combined_field(ds, base_var, bucket_var, bucket):
    if bucket_var is None:
        return ds[base_var]
    return ds[bucket_var] * bucket + ds[base_var]


def select_anchor(da, target, tol=ANCHOR_TOL):
    val = da.sel(Time=target, method="nearest")
    actual = pd.Timestamp(val["Time"].values)
    if abs(actual - target) > tol:
        raise ValueError(f"Nearest time to {target} is {actual}, off by "
                          f"{actual - target}.")
    return val


def bracket_anchors(da, nominal_ta, nominal_tb):
    before = da.sel(Time=nominal_ta, method="pad")
    after = da.sel(Time=nominal_tb, method="backfill")
    return before, after


def compute_corrected(group):
    """{base_var: corrected_combined_DataArray} for the interior gap."""
    stream = group["stream"]
    var_names = ["Times", "XTIME"] + [v for pair in group["vars"] for v in pair if v is not None]

    ds_patch = open_range(PATCH_DIR, stream,
                           NOMINAL_TA - pd.Timedelta(hours=6),
                           NOMINAL_TB + pd.Timedelta(hours=6), keep_vars=var_names)
    ds_patch = ds_patch.assign_coords(XTIME=("Time", ds_patch["XTIME"].values))

    ds_orig_before = open_range(RAW_DIR, stream,
                                 NOMINAL_TA - pd.Timedelta(days=1), NOMINAL_TA,
                                 keep_vars=var_names)
    ds_orig_after = open_range(RAW_DIR, stream,
                                NOMINAL_TB, NOMINAL_TB + pd.Timedelta(days=1),
                                keep_vars=var_names)

    corrected = {}
    for base_var, bucket_var in group["vars"]:
        da_patch = combined_field(ds_patch, base_var, bucket_var, group["bucket"])
        if group["stream"] in HOURLY_CADENCE_STREAMS:
            patch_ta = select_anchor(da_patch, NOMINAL_TA)
            patch_tb = select_anchor(da_patch, NOMINAL_TB)
        else:
            patch_ta, patch_tb = bracket_anchors(da_patch, NOMINAL_TA, NOMINAL_TB)

        orig_before = combined_field(ds_orig_before, base_var, bucket_var, group["bucket"])
        orig_after = combined_field(ds_orig_after, base_var, bucket_var, group["bucket"])
        orig_ta = select_anchor(orig_before, pd.Timestamp(patch_ta["Time"].values))

        offset_start = orig_ta - patch_ta

        interior = da_patch.sel(Time=slice(pd.Timestamp(patch_ta["Time"].values),
                                            pd.Timestamp(patch_tb["Time"].values)))
        interior = interior.isel(Time=slice(1, -1))

        corrected[base_var] = interior + offset_start

        # diagnostic only -- NOT applied to the correction. This is the
        # residual mismatch at the exit splice, which the downstream
        # tendency-computation step must mask as missing, not this script
        # (this script only writes corrected accumulations, not tendencies).
        orig_tb = select_anchor(orig_after, pd.Timestamp(patch_tb["Time"].values))
        exit_residual = orig_tb - (patch_tb + offset_start)
        print(f"  {base_var}: exit-splice residual (min/mean/max) = "
              f"{float(exit_residual.min()):.3g} / "
              f"{float(exit_residual.mean()):.3g} / "
              f"{float(exit_residual.max()):.3g}")

    return corrected


def decompose_bucket(combined, bucket):
    bucket_idx = np.floor(combined / bucket)
    base = combined - bucket_idx * bucket
    return base, bucket_idx


def write_group(group, corrected):
    template = FILE_TEMPLATE[group["stream"]]
    bucket_lookup = dict(group["vars"])  # base_var -> bucket_var or None

    all_days = sorted(set(
        pd.Timestamp(t).normalize()
        for da in corrected.values()
        for t in da["Time"].values
    ))

    for day in all_days:
        fname = template.format(day)
        src, dst = PATCH_DIR / fname, OUT_DIR / fname
        if not dst.exists():
            shutil.copy2(src, dst)

        with nc4.Dataset(dst, "r+") as ncf:
            file_times = pd.to_datetime(
                nc4.chartostring(ncf.variables["Times"][:]),
                format="%Y-%m-%d_%H:%M:%S",
            )

            for base_var, da in corrected.items():
                day_da = da.sel(Time=slice(
                    day, day + pd.Timedelta(days=1) - pd.Timedelta(seconds=1)))
                if day_da.sizes.get("Time", 0) == 0:
                    continue

                bucket_var = bucket_lookup.get(base_var)
                for t_val in day_da["Time"].values:
                    t = pd.Timestamp(t_val)
                    matches = np.where(file_times == t)[0]
                    if len(matches) == 0:
                        raise ValueError(
                            f"{t} not found in {fname}'s own Times variable; "
                            "check file coverage before trusting this write."
                        )
                    idx = int(matches[0])
                    combined_val = day_da.sel(Time=t_val).values

                    if bucket_var is None:
                        ncf.variables[base_var][idx, :, :] = combined_val.astype(np.float32)
                    else:
                        base, bucket_idx = decompose_bucket(combined_val, group["bucket"])
                        ncf.variables[base_var][idx, :, :] = base.astype(np.float32)
                        ncf.variables[bucket_var][idx, :, :] = bucket_idx.astype(np.int32)

        print(f"Patched {dst}")


def check_bucket_sizes():
    """Stop if WRF used other bucket sizes than the ones above."""
    for dir_, day in ((PATCH_DIR, NOMINAL_TA), (RAW_DIR, NOMINAL_TA), (RAW_DIR, NOMINAL_TB)):
        path = dir_ / FILE_TEMPLATE["hourly"].format(day)
        with nc4.Dataset(path) as ncf:
            for name, size in (("BUCKET_MM", BUCKET_MM), ("BUCKET_J", BUCKET_J)):
                if name not in ncf.ncattrs():
                    print(f"WARNING: no {name} attribute in {path}, assuming {size:g}")
                elif not np.isclose(ncf.getncattr(name), size):
                    raise ValueError(f"{path}: {name} is {ncf.getncattr(name)}, expected {size:g}")


check_bucket_sizes()
for group in VARIABLE_GROUPS:
    corrected = compute_corrected(group)
    write_group(group, corrected)
