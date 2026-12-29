#!/usr/bin/env bash
# Sabotage, section 6.3 of the specification: a drill that can never fail proves nothing. Each patch removes one protection of the
# service. Its drill must then turn red, with a sign from the table of that section.
#
#   run.sh           all six patches, one after the other
#   run.sh X4 X6     only these
#   run.sh none      the same drills without a patch. They must stay green.
#
# It copies the last commit to a temporary folder, works only there, and removes it at the end. The patches come from
# this commit too. It builds without the unit tests, the integration tests and the style rules, because a patch breaks
# some of them. It needs Docker and the ports of the drills. The exit code is 0 only when every drill has ended as
# expected. A stop, for example with Ctrl-C, keeps the rounds that were played, but judges nothing. After kill -9 the
# temporary folder stays, and the drill ends by itself.
set -euo pipefail

# Patch, drill, rounds, signs, protection. The signs have the names of sections 6.1 and 6.2, and R1 is the replay. One
# of them is enough, but every red round needs one. For X4, see judge_red_round. X1, X4 and X5 need some luck, so they
# have more rounds. X1 is red in about half of them. X4 can only show when an engine with an old epoch is left after the
# pause. When all four were in the middle of a batch, PostgreSQL can have ended all of them.
readonly TABLE='
X1|R|10|I9,not drained|the check for processed ids
X2|K4|1|I5,I6|ledger and match in one transaction
X3|K2|1|C5|the outbox
X4|P4|5|I4,I5,R1|the epoch check
X5|R|3|I2,I5|the locked update of balances
X6|P3|1|not drained,C4|the sweeper
'
readonly PATCHES='X1 X2 X3 X4 X5 X6'

# Maven can choose a test method, but not one crash point of it. So the copy plays only this point.
readonly POINT_DRILL=exchange-proof/src/test/java/dev/miniexchange/proof/drill/CrashPointDrill.java
readonly ALL_POINTS='Stream\.of(Point\.values())'

# In seconds. After an early end, the drill removes its containers, and that can wait for a busy Docker.
readonly END_LIMIT=300

# With it, cd can also print the folder.
unset CDPATH
folder=$(cd "$(dirname "$0")" && pwd)
repository=$(cd "$folder/../.." && pwd)
# One for the whole run, also when somebody commits in the meantime.
commit=$(git -C "$repository" rev-parse HEAD)
# A relative path leads nowhere from another folder. Then git would apply nothing, see apply_patch.
TMPDIR=$(cd "${TMPDIR:-/tmp}" && pwd)
export TMPDIR
results=
# Has a value as long as the rounds of a drill are not in the summary.
log=
maven=
notes=
stays=

. "$folder/judge.sh"

fail() {
    echo "$*" >&2
    exit 1
}

# Whatever a drill has started ends by itself when Maven is gone. The last command removes the containers, and it needs
# compose.yaml. So the copy must stay until then. All these commands have the name of its folder in them.
await_end_of_drill() {
    local start=$SECONDS
    while pgrep -f "${work##*/}" >/dev/null; do
        if [ $((SECONDS - start)) -gt $END_LIMIT ]; then
            pgrep -fl "${work##*/}" >&2
            fail "These processes of the drill do not end. Their folder $work stays."
        fi
        sleep 1
    done
}

# Every way out says why. fail has done it already, and whoever stops the run knows it. The screen can be gone by then,
# and so can the program that reads the output. So Maven ends first, and nothing that cannot be written ends this.
clean_up() {
    local code=$1 command=$2 over
    trap '' INT TERM HUP PIPE
    set +e
    [ -z "$maven" ] || kill "$maven" 2>/dev/null
    over=$(grep -L ', not finished$' "$copy"/exchange-proof/target/drill/*/report.txt 2>/dev/null)
    case $code:$command in
        129:* | 130:* | 143:* | *:exit*) ;;
        *)
            echo "run.sh has stopped, because this has failed: $command" >&2
            # After the use of a variable without a value, bash 3.2 would end with 0.
            code=1
            ;;
    esac
    [ -z "$maven" ] || echo 'Ends the drill and waits until it has removed its containers' >&2
    # In a subshell, because fail must not end this function.
    (await_end_of_drill) || { stays=true code=1; }
    # Bash 3.2 keeps a text that it could not write to the screen, and would put it into the summary.
    echo >/dev/null
    [ -z "$log" ] || keep_played_rounds "$over"
    [ -z "$notes" ] || tell $'\n'"$notes"
    [ -z "$results" ] || echo "The reports are in $results" >&2
    [ -n "$stays" ] || rm -rf "$work"
    exit "$code"
}

# Leaves out target and everything else that is not committed.
copy_repository() {
    await_end_of_drill
    rm -rf "$copy"
    mkdir "$copy"
    git -C "$repository" archive "$commit" | tar -xf - -C "$copy"
}

# The summary names one commit. So this script and the patches must be the ones of it.
check_commit() {
    copy_repository
    diff -rq -x .DS_Store "$folder" "$copy/exchange-proof/sabotage" >&2 \
        || fail "The folder exchange-proof/sabotage is not the one of the last commit. No drill was played."
    [ -z "$(git -C "$repository" status --porcelain --untracked-files=all)" ] \
        || echo 'There are changes that are not committed. They are not played.' >&2
}

# With a wrong size, the rule about trades without their money would be too strict, or it would never find anything.
read_batch_size() {
    batch_size=$(find_batch_size)
    [ -n "$batch_size" ] || fail "There is no exchange.engine.batch-size in $SETTINGS. No drill was played."
}

# Git must not take the copy for a part of another repository. It would leave out all files there and say nothing.
apply_patch() {
    local patch=$1
    shift
    (cd "$copy" && GIT_CEILING_DIRECTORIES=$work git apply --allow-empty "$@" "exchange-proof/sabotage/$patch.patch")
}

# The row of the table, or nothing. A name is no pattern.
find_row() {
    local row
    while IFS= read -r row; do
        [ "${row%%|*}" != "$1" ] || echo "$row"
    done <<<"$TABLE"
}

# Says it before the first long build, and not only when the turn of this patch comes.
has_its_point() {
    if [[ $(find_row "$1") == *'|K'* ]] && ! grep -q "$ALL_POINTS" "$copy/$POINT_DRILL"; then
        echo "CrashPointDrill has changed, so run.sh cannot choose the crash point of $1" >&2
        return 1
    fi
}

choose_point() {
    sed "s/$ALL_POINTS/Stream.of(Point.$1)/" "$copy/$POINT_DRILL" >"$work/drill"
    mv "$work/drill" "$copy/$POINT_DRILL"
}

# Builds the copy and plays the rounds. After a red round, Maven ends with an error. So its exit code tells nothing.
play() {
    local drill=$1 rounds=$2 test=CrashPointDrill#should_lose_nothing_when_service_dies_at_the_point
    case $drill in
        R) test=RandomKillDrill ;;
        P3) test=InfrastructureDrill#should_lose_nothing_when_kafka_loses_its_data ;;
        P4) test=PausedEngineDrill ;;
        *) choose_point "$drill" ;;
    esac
    (cd "$copy" && exec ./mvnw --batch-mode -pl exchange-proof -am verify -Pdrill \
        -Ddrill.mode=full -Ddrill.rounds="$rounds" -Dit.test="$test" -Dfailsafe.failIfNoSpecifiedTests=false \
        -Dtest=NoUnitTest -Dsurefire.failIfNoSpecifiedTests=false \
        -Dcheckstyle.skip=true -Djacoco.skip=true) >"$log" 2>&1 </dev/null &
    maven=$!
    wait "$maven" || true
    maven=
}

# The reports stay readable. The logs, the client journals and the tables are packed.
keep_results() {
    local target=${log%/*} module=$copy/exchange-proof/target round
    mkdir -p "$module/drill" "$module/failsafe-reports"
    for round in "$module"/drill/*-seed*; do
        [ ! -f "$round/report.txt" ] || cp "$round/report.txt" "$target/${round##*/}.txt"
    done
    tar -czf "$target/everything.tar.gz" -C "$target" maven.log \
        -C "$copy" exchange-proof/target/drill exchange-proof/target/failsafe-reports && return
    stays=true
    echo "The results cannot be stored in $target. They stay in $work" >&2
    return 1
}

# When the run ends before the drill is judged. Nobody may miss a red round then, so the summary gets the first line of
# each report. The list names the reports that were complete when the stop came. The stop has cut off any other round,
# whatever its report says now.
keep_played_rounds() {
    local over=$1 name=${log%/*} round how first
    [ -n "$stays" ] || ! keep_results || rm "$log"
    for round in "$copy"/exchange-proof/target/drill/*-seed*; do
        [ -d "$round" ] || continue
        how='was cut off by the stop'
        if [ -z "$maven" ] || grep -qxF "$round/report.txt" <<<"$over"; then
            how='was played before the stop'
        fi
        first=$(sed -n 1p "$round/report.txt" 2>/dev/null)
        notes+="${name##*/}: ${round##*/} $how. Its report begins with: ${first:-nothing}"$'\n'
    done
}

tell() {
    echo "$*" | tee -a "$results/summary.txt"
}

# Plays the drill of one patch, with the patch or without it, and adds a row to the summary.
sabotage() {
    local patch=$1 without=$2 name=$1 start=$SECONDS drill rounds expected protection
    IFS='|' read -r _ drill rounds expected protection <<<"$(find_row "$patch")"
    copy_repository
    if $without; then
        name=none-$drill expected=none protection=nothing
    else
        apply_patch "$patch"
    fi
    # The log is not in the copy. Whoever reads it there would keep await_end_of_drill waiting.
    mkdir "$results/$name"
    : >"$results/$name/maven.log"
    log=$results/$name/maven.log
    echo "$name: removes $protection, builds without tests and plays drill $drill, rounds: $rounds, log: $log" >&2
    play "$drill" "$rounds"
    # Before anybody reads the reports, because an error there must not cost the evidence.
    keep_results || exit 1
    judge "$name" "$drill" "$rounds" "$expected"
    name_result "$without"
    tell "| $name | $protection | $drill | $rounds | $red | $uncounted | $early | ${signs:-none}" \
        "| ${expected//,/, } | $((SECONDS - start)) s | $result |"
    rm "$log"
    log=
    problems=$(sed "/^$/d; s/^/$name: /" <<<"$problems")
    [ -z "$problems" ] || { echo "$problems" >&2; notes+=$problems$'\n'; }
}

start_summary() {
    results=$(mktemp -d "$TMPDIR/sabotage-$(date +%Y%m%d-%H%M%S)-XXXXXX")
    tell "Commit $commit, $(date '+%Y-%m-%d %H:%M')"
    tell ''
    tell '| Patch | Protection removed | Drill | Rounds | Red rounds | Red, not counted | Ended early | Signs found' \
        '| Signs expected | Time | Result |'
    tell '| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |'
}

# Looks at all patches before the first long build.
play_with_patches() {
    local patch seen=' ' misfits= failed=
    for patch in "$@"; do
        [ -n "$(find_row "$patch")" ] || fail "There is no patch '$patch'. Use: run.sh [none | $PATCHES]"
        [[ $seen != *" $patch "* ]] || fail "$patch is there twice. One run can play it only once."
        seen+="$patch "
        apply_patch "$patch" --check && has_its_point "$patch" || misfits+=" $patch"
    done
    [ -z "$misfits" ] || fail "These patches do not fit the last commit:$misfits. No drill was played."
    start_summary
    for patch in "$@"; do
        sabotage "$patch" false
        [ "$result" = ok ] || failed+=" $patch"
    done
    [ -z "$failed" ] || fail "Not as expected:$failed"
}

# X5 has the same drill as X1, with fewer rounds.
play_without_patches() {
    local patch
    for patch in $PATCHES; do
        has_its_point "$patch" || fail 'No drill was played.'
    done
    start_summary
    for patch in ${PATCHES/X5 /}; do
        sabotage "$patch" true
        [ "$result" = ok ] || fail 'Not green without a patch. Stop all work, see section 9 of the working rules.'
    done
}

work=$(mktemp -d "$TMPDIR/mini-exchange-sabotage.XXXXXX")
copy=$work/copy
trap 'clean_up $? "$BASH_COMMAND"' EXIT
trap 'exit 129' HUP
trap 'exit 130' INT
trap 'exit 143' TERM
check_commit
read_batch_size
# Bash reads the script while it runs. After the last line it needs nothing more, so nobody can change a run that goes.
if [ $# = 0 ]; then
    play_with_patches $PATCHES
elif [ "$*" = none ]; then
    play_without_patches
else
    play_with_patches "$@"
fi; exit
