# source newvars_env.bash <id> [year]
#
# Environment for processing ONLY the 2026-10 new/changed variables of a
# simulation that has already been post-processed and moved to campaign.
# Keep this file in postprocess/, next to shell_vars.bash.
#
# Same variables as shell_vars.bash, except:
#   - $topdir becomes <id>-newvars, so old outputs are never touched or reused
#     (with [year] given: <id>-newvars-<year>, and $years is that one year)
#   - $newvars  comma-separated list for extract.sh --vars
#   - $pubdir   published v1-r1 directory for this simulation on campaign
#   - $pubver   version already published there (e.g. v20260618)
#   - launch, checkfiles   helper functions (below)

source "$(dirname "$(realpath "${BASH_SOURCE[0]}")")/shell_vars.bash" "$1" || return 1

# --- separate working directory --------------------------------------------
_old=$topdir
_new=$topdir-newvars
if [[ -n "${2:-}" ]]; then
    years=$2; start_year=$2; end_year=$2
    _new=$_new-$2
fi
for _v in $(compgen -v | grep -E '^(topdir|[a-z]dir|(in|out|cmd|run|tmp)dir[0-9]+(flat)?)$'); do
    [[ "${!_v}" == "$_old"* ]] && printf -v "$_v" '%s' "$_new${!_v#"$_old"}"
done
nyears=$(( end_year - start_year + 1 ))

# --- variables to process (84) ---------------------------------------------
# lai is intentionally absent (dropped from extract.sh).
# wbgtmax is handled separately: it must come from untrimmed wbgt files.
newvars=rsdt,rsut,rlut,rsdsdiff,rsdsdir,alb,ts,zmla,ustar
newvars+=,hfso,clivi,capemu,cinmu,li,zlfc,snc,mrsos,mrsol
newvars+=,rsus,rlus,hfss                                    # changed: 6hr -> 1hr
for _v in ua va ta zg hus; do
    for _l in 1000 925 850 750 600 400 300 200 150 100; do newvars+=,$_v$_l; done
done
for _l in 1000 925 850 750 700 600 500 400 300 250 200 150 100; do newvars+=,hur$_l; done
nvars=$(tr ',' '\n' <<< "$newvars" | wc -l)

# --- what is already published ---------------------------------------------
campaign=/glade/campaign/ral/risc/collections/na-cordex-cmip6
_cfg() { grep "^$1:" "$simconfig" | cut -f2 -d'"'; }
pubdir=$campaign/CORDEX-CMIP6/DD/$(_cfg domain_id)/$(_cfg institution_id)
pubdir+=/$(_cfg driving_source_id)/$(_cfg driving_experiment_id)
pubdir+=/$(_cfg driving_variant_label)/$(_cfg source_id)/$(_cfg version_realization)

# (compgen, not ls: an "ls --color" alias would put color codes in the result)
pubver=$(compgen -G "$pubdir/*/*/v[0-9]*" | xargs -r -n1 basename | sort -u)
if [[ $(wc -w <<< "$pubver") -ne 1 ]]; then
    echo "WARNING: expected exactly one published version, found: ${pubver:-none}"
    echo "         in $pubdir"
    echo "         Set it by hand before Step 6, e.g.: pubver=v20260618"
    pubver=""
fi

# --- launch RUNDIR CMDFILE... ----------------------------------------------
# launch_multi refuses commandfiles with more than 4500 lines; split those
# into 2000-line parts, in a new subdirectory each time.
launch() {
    local rundir=$1 f parts files=(); shift
    for f in "$@"; do
        if [[ $(wc -l < "$f") -gt 4000 ]]; then
            parts=$(mktemp -d "$(dirname "$f")/parts.XXXXXX") || return 1
            split -l 2000 -d --additional-suffix=.cmd "$f" "$parts/$(basename "$f" .cmd)_"
            files+=("$parts"/*.cmd)
        else
            files+=("$f")
        fi
    done
    "$post/launch_multi" --workflow cordex --run "$rundir" $launch_opts "${files[@]}"
}

# --- checkfiles DATADIR -----------------------------------------------------
# For extract and format output: every variable should have one file per year.
checkfiles() {
    local d n bad=0 nd=0
    for d in "$1"/*/; do
        nd=$((nd + 1)); n=$(command ls "$d" | wc -l)
        [[ $n -eq $nyears ]] || { echo "  $(basename "$d"): $n files, expected $nyears"; bad=1; }
    done
    echo "$nd of $nvars variables present"
    [[ $bad -eq 0 && $nd -eq $nvars ]] && echo "OK" || echo "INCOMPLETE"
}

unset _old _new _v _l

echo
echo "NEW-VARIABLE RUN ($nvars variables, $nyears years)"
echo "  topdir: $topdir"
echo "  pubdir: $pubdir"
echo "  pubver: ${pubver:-NOT SET}"
