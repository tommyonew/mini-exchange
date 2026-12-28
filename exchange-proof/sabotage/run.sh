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
# expected.
set -euo pipefail

# Patch, drill, rounds, signs, protection. The signs have the names of sections 6.1 and 6.2, and R1 is the replay. One
# of them is enough, but every red round needs one.
readonly TABLE='
X1|R|10|I9,not drained|the check for processed ids
X2|K4|1|I5,I6|ledger and match in one transaction
X3|K2|1|C5|the outbox
X4|P4|1|I4,I5,R1|the epoch check
X5|R|1|I2,I5|the locked update of balances
X6|P3|1|not drained,C4|the sweeper
'
readonly PATCHES='X1 X2 X3 X4 X5 X6'

# In seconds. After an early end, the drill removes its containers, and that can wait for a busy Docker.
readonly END_LIMIT=300

folder=$(cd "$(dirname "$0")" && pwd)
repository=$(cd "$folder/../.." && pwd)
# One for the whole run, also when somebody commits in the meantime.
commit=$(git -C "$repository" rev-parse HEAD)
temporary=${TMPDIR:-/tmp}
temporary=${temporary%/}
results=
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

# Every way out says why. fail has done it already, and whoever stops the run knows it.
clean_up() {
    local code=$1 command=$2
    trap '' INT TERM HUP
    case $code:$command in
        129:* | 130:* | 143:* | *:exit*) ;;
        *)
            echo "run.sh has stopped, because this has failed: $command" >&2
            # After the use of a variable without a value, bash 3.2 would end with 0.
            code=1
            ;;
    esac
    [ -z "$results" ] || echo "The reports are in $results" >&2
    if [ -n "$maven" ]; then
        echo 'Ends the drill and waits until it has removed its containers' >&2
        kill "$maven" 2>/dev/null || true
    fi
    await_end_of_drill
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

# Git must not take the copy for a part of another repository. It would leave out all files there and say nothing.
apply_patch() {
    local patch=$1
    shift
    (cd "$copy" && GIT_CEILING_DIRECTORIES=$work git apply --allow-empty "$@" "exchange-proof/sabotage/$patch.patch")
}

# Maven can choose a test method, but not one crash point of it. So the copy plays only this point.
choose_point() {
    local drill=$copy/exchange-proof/src/test/java/dev/miniexchange/proof/drill/CrashPointDrill.java
    sed "s/Stream\.of(Point\.values())/Stream.of(Point.$1)/" "$drill" >"$work/drill"
    ! cmp -s "$drill" "$work/drill" || fail "run.sh cannot choose the point $1, because CrashPointDrill has changed"
    mv "$work/drill" "$drill"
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
    local target=$1 module=$copy/exchange-proof/target round
    mkdir -p "$module/drill" "$module/failsafe-reports"
    for round in "$module"/drill/*-seed*; do
        [ ! -f "$round/report.txt" ] || cp "$round/report.txt" "$target/${round##*/}.txt"
    done
    tar -czf "$target/everything.tar.gz" -C "$target" maven.log \
        -C "$copy" exchange-proof/target/drill exchange-proof/target/failsafe-reports
}

tell() {
    echo "$*" | tee -a "$results/summary.txt"
}

# Plays the drill of one patch, with the patch or without it, and adds a row to the summary.
sabotage() {
    local patch=$1 without=$2 name=$1 start=$SECONDS target drill rounds expected protection
    IFS='|' read -r _ drill rounds expected protection <<<"$(grep "^$patch|" <<<"$TABLE")"
    copy_repository
    if $without; then
        name=none-$drill expected=none protection=nothing
    else
        apply_patch "$patch"
    fi
    # The log is not in the copy. Whoever reads it there would keep await_end_of_drill waiting.
    target=$results/$name log=$results/$name/maven.log
    mkdir "$target"
    echo "$name: removes $protection, builds without tests and plays drill $drill, rounds: $rounds, log: $log" >&2
    play "$drill" "$rounds"
    # Before anybody reads the reports, because an error there must not cost the evidence.
    keep_results "$target" || { stays=true; fail "The results cannot be stored in $target. They stay in $work"; }
    judge "$name" "$drill" "$rounds" "$expected"
    rm "$log"
    result=ok
    if $without && [ "$red" != 0 ]; then
        result='RED WITHOUT A PATCH'
    elif [ -n "$problems" ]; then
        result=ERROR
    elif ! $without && [ "$red" = 0 ]; then
        result='red expected, but the drill was GREEN'
    fi
    tell "| $name | $protection | $drill | $rounds | $red | ${signs:-none} | ${expected//,/, }" \
        "| $((SECONDS - start)) s | $result |"
    sed "/^$/d; s/^/$name: /" <<<"$problems" >&2
}

start_summary() {
    results=$(mktemp -d "$temporary/sabotage-$(date +%Y%m%d-%H%M%S)-XXXXXX")
    tell "Commit $commit, $(date '+%Y-%m-%d %H:%M')"
    tell ''
    tell '| Patch | Protection removed | Drill | Rounds | Red rounds | Signs found | Signs expected | Time | Result |'
    tell '| --- | --- | --- | --- | --- | --- | --- | --- | --- |'
}

# Looks at all patches before the first long build.
play_with_patches() {
    local patch misfits= failed=
    for patch in "$@"; do
        grep -q "^$patch|" <<<"$TABLE" || fail "There is no patch $patch. Use: run.sh [none | $PATCHES]"
        apply_patch "$patch" --check || misfits+=" $patch"
    done
    [ -z "$misfits" ] || fail "These patches do not fit the last commit:$misfits. No drill was played."
    start_summary
    for patch in "$@"; do
        sabotage "$patch" false
        [ "$result" = ok ] || failed+=" $patch"
    done
    [ -z "$notes" ] || tell $'\n'"$notes"
    [ -z "$failed" ] || fail "Not as expected:$failed"
}

# X5 has the same drill as X1, with fewer rounds.
play_without_patches() {
    local patch
    start_summary
    for patch in ${PATCHES/X5 /}; do
        sabotage "$patch" true
        [ "$result" = ok ] || fail 'Not green without a patch. Stop all work, see section 9 of the working rules.'
    done
}

work=$(mktemp -d "$temporary/mini-exchange-sabotage.XXXXXX")
copy=$work/copy
trap 'clean_up $? "$BASH_COMMAND"' EXIT
trap 'exit 129' HUP
trap 'exit 130' INT
trap 'exit 143' TERM
check_commit
# Bash reads the script while it runs. After the last line it needs nothing more, so nobody can change a run that goes.
if [ "$*" = none ]; then
    play_without_patches
else
    play_with_patches ${*:-$PATCHES}
fi; exit
