#!/bin/bash
# shift_accumulated.sh - Move published accumulated variables one step earlier.
#
# Variables made by differencing WRF running totals were labeled one output
# step late (see claude/Accumulated_time_shift.md).  For each year this script
#   1. drops the first value and moves the rest one step earlier,
#   2. fills the last step with the first value of the next year's file,
#   3. keeps the original time and time_bnds,
#   4. repairs steps that were differenced across two WRF runs
#      (fix_run_change.py, which must be in the same directory).
# The last step is set to missing if there is no next-year file, or if the raw
# Dec 31 file behind the borrowed value stops early or can't be found.
#
# Published files are only read.  Output goes to OUTDIR/<var>.<freq>/, the
# layout aggregate.sh expects, and what was done to OUTDIR/shift_log.tsv.
#
# WARNING: nothing inside a shifted file says that it was shifted, so this
# script cannot tell.  Always give PUBDIR the ORIGINAL files.  Running it on
# files that are already fixed would move them a second time.
#
# Usage: shift_accumulated.sh PUBDIR PUBVER RAWDIR VAR FREQ OUTDIR YEAR [YEAR...]
#
#   PUBDIR  published v1-r1 directory      ($pubdir in newvars_env.bash)
#   PUBVER  published version              ($pubver)
#   RAWDIR  directory with *_chunk dirs    ($raw)
#   FREQ    1hr or 6hr
#
# Optional: PATCHDIR=/dir/of/patch/run bash shift_accumulated.sh ...
#   Untouched files of a run that filled a gap.  Impossible or missing steps
#   are recomputed from it where it has both readings.

set -euo pipefail

[[ $# -lt 7 ]] && { sed -n '2,/^set/p' "$0" | grep '^#' >&2; exit 1; }
pubdir=$1; pubver=$2; raw=$3; var=$4; freq=$5; outdir=$6; shift 6

fail() { echo "Error: $*" >&2; exit 1; }

fixer=$(dirname "$(realpath "$0")")/fix_run_change.py
[[ -f $fixer ]] || fail "not found: $fixer"
python -c 'import netCDF4' || fail "python needs netCDF4 (conda activate nac6)"

for t in ncks ncrcat ncap2 ncatted uuidgen; do
    command -v $t > /dev/null || fail "$t not found (for NCO: module load nco)"
done

case "$var" in
    pr|rsds|rlds|rsdt|rsut|rsus|rlus) prefix=wrfout_hour_d01; want=1hr ;;
    fzra)                             prefix=wrfout_afwa_d01; want=1hr ;;
    mrro|mrros|snm)                   prefix=wrfout_d01;      want=6hr ;;
    *) fail "$var is not an accumulated variable; it must not be shifted" ;;
esac
[[ $freq == "$want" ]] || fail "$var should be $want, got $freq"
[[ $freq == 1hr ]] && lasthour=23 || lasthour=18

indir=$pubdir/$freq/$var/$pubver
[[ -d $indir ]] || fail "not found: $indir"
out=$outdir/$var.$freq
mkdir -p "$out"
[[ $(realpath "$out") == "$(realpath "$indir")" ]] && fail "OUTDIR is the published directory"

# Same rule as chunk_dir_for_year in extract.sh
chunk_dir() {
    if [[ $indir == */ssp[0-9][0-9][0-9]/* && $1 -ge 2015 && $1 -le 2019 ]]; then
        echo 2015_chunk
    else
        echo "$(( $1 / 10 * 10 - 3 ))_chunk"
    fi
}

# Published file for a year (empty if none)
yearfile() { compgen -G "$indir/${var}_*_${1}0101*.nc" || true; }

for y in "$@"; do
    f=$(yearfile "$y"); next=$(yearfile $((y + 1)))
    [[ $(wc -w <<< "$f") -eq 1 ]] || fail "$y: expected one file in $indir, found: ${f:-none}"
    [[ $(wc -w <<< "$next") -le 1 ]] || fail "$((y+1)): more than one file in $indir"

    dest=$out/$(basename "$f")
    [[ -e $dest ]] && { echo "$y: exists, skipping"; continue; }
    tmp=$dest.tmp
    rm -f "$tmp" "$tmp".*

    n=$(ncks --trd -m -v time "$f" | grep -oE 'time dimension 0: time, size = [0-9]+' | grep -oE '[0-9]+$' | head -1)
    [[ $n -gt 1000 ]] || fail "$y: could not read the number of timesteps"

    # Can the last step be borrowed?  The first value of year y+1 is
    # (Jan 1 00:00) - (last raw step of Dec 31), so that step must be lasthour.
    if [[ -z $next ]]; then
        last="missing (no $((y+1)) file)"
    else
        rawfile=$(compgen -G "$raw/$(chunk_dir $((y+1)))/${prefix}_$y-12-31*" | tail -1 || true)
        stamp=""
        [[ -n $rawfile ]] && stamp=$(ncks --trd -H -C -v Times -d Time,-1 "$rawfile" \
            | grep -oE '[0-9]{4}-[0-9]{2}-[0-9]{2}_[0-9]{2}' | tail -1)
        if [[ $stamp == "$y-12-31_$lasthour" ]]; then
            last="borrowed from $((y+1))"
        else
            last="missing (raw Dec 31 ends at ${stamp:-unknown})"
        fi
    fi

    if [[ $last == borrowed* ]]; then
        # -d counts steps across both files: 1..n skips the first value of
        # year y and ends with the first value of year y+1
        ncrcat -h -O -d time,1,"$n" "$f" "$next" "$tmp"
    else
        ncks   -h -O -d time,$((n-1)) "$f" "$tmp.fill"
        ncap2  -h -O -s "$var(:,:,:)=1.0e20f" "$tmp.fill" "$tmp.fill"
        ncrcat -h -O -d time,1,"$n" "$f" "$tmp.fill" "$tmp"
        rm "$tmp.fill"
    fi

    # Restore the original time axis; every file needs its own tracking_id
    ncks -h -A -C -v time,time_bnds "$f" "$tmp"
    ncatted -h -a tracking_id,global,o,c,"hdl:21.14103/$(uuidgen)" "$tmp"

    repairs=$(python "$fixer" "$tmp" "$raw" "$var" "$y" "$(chunk_dir "$y")" \
        "$(chunk_dir $((y+1)))" "${PATCHDIR:-}")

    mv "$tmp" "$dest"
    echo "$y: done, $n steps, last step $last"
    [[ -n $repairs ]] && echo "$repairs"
    printf '%s\t%s\t%s\t%s\t%s\t%s\n' "$(date +%F)" "$var.$freq" "$y" "$last" \
        "$(tr -s ' \n' ' ' <<< "${repairs:-no run changes}")" "$f" >> "$outdir/shift_log.tsv"
done
