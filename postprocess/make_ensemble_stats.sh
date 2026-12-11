#!/bin/bash
# make_ensemble_stats.sh
#
# Ensemble mean / min / max of bias-adjusted NA-CORDEX-CMIP6 climate indices.
# One output file per input file (ann, mon/_01.._12, seas/_XX; 21yr and 31yr).
# The mean keeps the index name (e.g. R20mm); <index>_min and <index>_max are
# added alongside it. Statistics are taken across members of the already
# smoothed (running-mean) series.
#
# Each file gets a scalar coordinate "ensemble" (int, value = number of
# members, standard_name = realization) whose "members" attribute lists the
# GCM_variant_RCM chains. Global history is not kept.
#
# With a single member the script writes DUMMY files for portal testing:
#   mean = the member, min/max = member -/+ DUMMY_FRAC*|member|
#
# Usage:  bash make_ensemble_stats.sh      (edit the config block first)
# Needs:  module load cdo nco   (ncgen comes with the netcdf module)

set -euo pipefail
shopt -s nullglob

# ---------------- config ----------------
SCN=370
INROOT=/glade/derecho/scratch/mcginnis/na-cordex/index/bias-corrected
MEMBERS=(ece-370)          # later e.g. (mpi-370 ece-370 noresm-370 access-370 cesm2-370)
OUTROOT=/glade/derecho/scratch/$USER/na-cordex/index/bias-corrected/ens-${SCN}
INDICES=()                 # empty = every index dir in the first member
FREQS=(ann mon seas)
WINDOWS=(21yr 31yr)
NJOBS=8                    # files processed at once; each needs roughly 2 GB RAM
DUMMY_FRAC=0.20
NCO_FMT="-4 -L1"           # netCDF4 + deflate 1 (uncompressed is ~1.3 GB per file)
CDO_FMT="--no_history -f nc4 -z zip_1"
# ----------------------------------------

FAILED=$OUTROOT/failed.txt
PROVENANCE="Created by make_ensemble_stats.sh (NCAR/NA-CORDEX-CMIP6 postprocess) from per-member bias-adjusted index files; full processing history is kept in those files."

# filename regex: groups 1=bc/source part, 2=window, 3/4=dates, 5=month/season suffix
re() { echo "^${1}_NAM-12i_[^_]+_[^_]+_[^_]+_(.+)_day_badj_([0-9]+yr)_([0-9]{8})-([0-9]{8})(_[^.]+)?\.nc\$"; }

# string attribute readers
gattr() { ncdump -h "$1" | sed -n "s/^[[:space:]]*:$2 = \"\(.*\)\" ;\$/\1/p"; }
vattr() { ncdump -h "$1" | sed -n "s/^[[:space:]]*$2:$3 = \"\(.*\)\" ;\$/\1/p"; }
esc()   { printf '%s' "${1//,/\\,}"; }    # ncatted treats bare commas as delimiters

# tiny netCDF4 file holding only the scalar "ensemble" coordinate
#   $1 output file, $2 N, $3 members (space separated), $4 institutions (space separated)
make_ens_file() {
  local x ms="" is=""
  for x in $3; do ms+="\"$x\", "; done
  for x in $4; do is+="\"$x\", "; done
  ncgen -k nc4 -o "$1" <<EOF
netcdf ens {
variables:
  int ensemble ;
    ensemble:standard_name = "realization" ;
    ensemble:long_name = "number of ensemble members" ;
    string ensemble:members = ${ms%, } ;
    string ensemble:driving_institution = ${is%, } ;
data:
  ensemble = $2 ;
}
EOF
}

# file in $1 with matching window and suffix; fails unless exactly one
find_match() {
  local dir=$1 idx=$2 win=$3 sfx=$4 r f hits=()
  r=$(re "$idx")
  for f in "$dir/${idx}_"*"_${win}_"*.nc; do
    [[ $(basename "$f") =~ $r ]] || continue
    [[ ${BASH_REMATCH[5]} == "$sfx" ]] && hits+=("$f")
  done
  (( ${#hits[@]} == 1 )) || return 1
  echo "${hits[0]}"
}

process_one() {
  local v=$1 freq=$2 f0=$3 r
  r=$(re "$v")
  [[ $(basename "$f0") =~ $r ]] || { echo "skip, unparsed name: $f0"; return 0; }
  local bcpart=${BASH_REMATCH[1]} win=${BASH_REMATCH[2]} sfx=${BASH_REMATCH[5]}
  [[ " ${WINDOWS[*]} " == *" $win "* ]] || return 0

  # matching file from every other member
  local files=("$f0") m f
  for m in "${MEMBERS[@]:1}"; do
    f=$(find_match "$INROOT/$m/data/$v/$freq" "$v" "$win" "$sfx") \
      || { echo "no unique match in $m for $v $freq $win$sfx" >&2; return 1; }
    files+=("$f")
  done

  # output name uses the actual first/last (window-centre) years
  local yrs outdir out
  yrs=($(cdo -s showyear "$f0"))
  outdir=$OUTROOT/data/$v/$freq
  out=$outdir/${v}_NAM-12i_ensemble_ssp${SCN}_${bcpart}_day_badj_${win}_ensstat_${yrs[0]}-${yrs[-1]}${sfx}.nc
  [[ -s $out ]] && { echo "exists: $(basename "$out")"; return 0; }
  mkdir -p "$outdir"

  if (( ${#files[@]} == 1 )); then
    # DUMMY: synthetic spread, fill values left untouched
    ncap2 -O -h $NCO_FMT -s "${v}_min=${v}; ${v}_max=${v};
      where(${v} < 1.e19f) ${v}_min=${v}-${DUMMY_FRAC}f*abs(${v});
      where(${v} < 1.e19f) ${v}_max=${v}+${DUMMY_FRAC}f*abs(${v});" \
      "$f0" "$TMPD/out.nc"
  else
    local s
    for s in mean min max; do
      cdo -s $CDO_FMT ens$s "${files[@]}" "$TMPD/$s.nc"
    done
    ncrename -h -v "${v},${v}_min" "$TMPD/min.nc"
    ncrename -h -v "${v},${v}_max" "$TMPD/max.nc"
    mv "$TMPD/mean.nc" "$TMPD/out.nc"
    ncks -A -h --no_tmp_fl -v "${v}_min" "$TMPD/min.nc" "$TMPD/out.nc"
    ncks -A -h --no_tmp_fl -v "${v}_max" "$TMPD/max.nc" "$TMPD/out.nc"
  fi

  # ensemble coordinate: one GCM_variant_RCM entry per member
  local mem="" insts="" ln cm wn=${win%yr} extra=()
  for f in "${files[@]}"; do
    mem+="$(gattr "$f" driving_source_id)_$(gattr "$f" driving_variant_label)_$(gattr "$f" source_id) "
    insts+="$(gattr "$f" driving_institution_id) "
  done
  make_ens_file "$TMPD/ens.nc" "${#files[@]}" "$mem" "$insts"
  ncks -A -h --no_tmp_fl "$TMPD/ens.nc" "$TMPD/out.nc"

  ln=$(esc "$(vattr "$f0" "$v" long_name)")
  cm="$(vattr "$f0" "$v" cell_methods) time: mean (interval: ${wn} years)"

  [[ $freq == mon  ]] && extra+=(-a "month,global,o,c,${sfx#_}")
  [[ $freq == seas ]] && extra+=(-a "season,global,o,c,${sfx#_}")
  (( ${#files[@]} == 1 )) && extra+=(-a "comment,global,o,c,DUMMY FILE FOR PORTAL TESTING. Only one member ($(esc "${mem% }")). ${v}_min and ${v}_max are ${v} -/+ ${DUMMY_FRAC} x |${v}| and are NOT a real ensemble spread.")

  ncatted -O -h \
    -a "cell_methods,$v,o,c,$cm ensemble: mean (comment: see ensemble @ members)" \
    -a "coordinates,$v,o,c,ensemble" \
    -a "ancillary_variables,$v,o,c,${v}_min ${v}_max" \
    -a "long_name,${v}_min,o,c,$ln (ensemble minimum)" \
    -a "cell_methods,${v}_min,o,c,$cm ensemble: minimum (comment: see ensemble @ members)" \
    -a "coordinates,${v}_min,o,c,ensemble" \
    -a "long_name,${v}_max,o,c,$ln (ensemble maximum)" \
    -a "cell_methods,${v}_max,o,c,$cm ensemble: maximum (comment: see ensemble @ members)" \
    -a "coordinates,${v}_max,o,c,ensemble" \
    -a "variable_id,global,o,c,$v" \
    -a "driving_experiment_id,global,o,c,historical ssp${SCN}" \
    -a "driving_experiment,global,o,c,historical (1953-2014) followed by ssp${SCN} (2015-2099)" \
    -a "ensemble_statistics,global,o,c,mean / minimum / maximum across members of ${wn}-year running means" \
    -a "product,global,o,c,ensemble-statistics" \
    -a "title,global,o,c,Ensemble statistics of bias-adjusted WRF downscaling (historical + ssp${SCN}) for CORDEX-CMIP6 NAM-12i" \
    -a "creation_date,global,o,c,$(date -u +%Y-%m-%dT%H:%M:%SZ)" \
    -a "provenance,global,o,c,$PROVENANCE" \
    -a "driving_source_id,global,d,," \
    -a "driving_institution_id,global,d,," \
    -a "driving_variant_label,global,d,," \
    -a "ensemble_size,global,d,," \
    -a "history,global,d,," \
    -a "history_of_appended_files,global,d,," \
    ${extra[@]+"${extra[@]}"} \
    "$TMPD/out.nc"

  mv "$TMPD/out.nc" "$out"
  echo "wrote: $(basename "$out")"
}

# ---- worker mode: one file per process so set -e works per job ----
if [[ ${1:-} == --one ]]; then
  TMPD=$(mktemp -d "$OUTROOT/tmp/XXXXXX")
  trap 'rm -rf "$TMPD"' EXIT
  process_one "$2" "$3" "$4"
  exit
fi

# ---- driver ----
for m in "${MEMBERS[@]}"; do
  [[ $m == *-$SCN ]] || { echo "member $m is not scenario $SCN" >&2; exit 1; }
done
mkdir -p "$OUTROOT/tmp"
: > "$FAILED"

if (( ${#INDICES[@]} == 0 )); then
  for d in "$INROOT/${MEMBERS[0]}/data"/*/; do
    d=$(basename "$d")
    [[ $d == cat ]] || INDICES+=("$d")
  done
fi

if (( ${#MEMBERS[@]} == 1 )); then echo "One member: writing DUMMY files."; fi

for idx in "${INDICES[@]}"; do
  for freq in "${FREQS[@]}"; do
    for f0 in "$INROOT/${MEMBERS[0]}/data/$idx/$freq/${idx}_"*.nc; do
      while (( $(jobs -rp | wc -l) >= NJOBS )); do wait -n || true; done
      { bash "$0" --one "$idx" "$freq" "$f0" \
          || echo "$idx $freq $(basename "$f0")" >> "$FAILED"; } &
    done
  done
done
wait

nfail=$(wc -l < "$FAILED")
echo "done. failures: $nfail (see $FAILED)"
