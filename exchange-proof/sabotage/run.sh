#!/usr/bin/env bash
# Sabotage, section 6.3 of the specification: a drill that can never fail proves nothing. Each patch removes one protection of the
# service. Its drill must then turn red, with a sign from the table of that section.
#
#   run.sh           all six patches, one after the other
#   run.sh X4 X6     only these
#   run.sh none      the same drills without a patch. They must stay green.
#
# It copies the last commit to a temporary folder, works only there, and removes it at the end. It builds without the
# unit tests, the integration tests and the style rules, because a patch breaks some of them. It needs Docker and the
# ports of the drills. The exit code is 0 only when every drill has ended as expected.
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

# In milliseconds, step 6 of a round. When draining took less, the service has ended by itself.
readonly DRAIN_LIMIT=60000

folder=$(cd "$(dirname "$0")" && pwd)
repository=$(cd "$folder/../.." && pwd)
temporary=${TMPDIR:-/tmp}
temporary=${temporary%/}
results=
maven=
notes=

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

clean_up() {
    trap '' INT TERM HUP
    [ -z "$results" ] || echo "The reports are in $results" >&2
    if [ -n "$maven" ]; then
        echo 'Ends the drill and waits until it has removed its containers' >&2
        kill "$maven" 2>/dev/null || true
    fi
    await_end_of_drill
    rm -rf "$work"
}

# Leaves out target and everything else that is not committed.
copy_repository() {
    await_end_of_drill
    rm -rf "$copy"
    mkdir "$copy"
    git -C "$repository" archive HEAD | tar -xf - -C "$copy"
}

# Git must not take the copy for a part of another repository. It would leave out all files there and say nothing.
apply_patch() {
    (cd "$copy" && GIT_CEILING_DIRECTORIES=$work git apply --allow-empty "$@")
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
        -Dcheckstyle.skip=true -Djacoco.skip=true) >"$copy/maven.log" 2>&1 </dev/null &
    maven=$!
    wait "$maven" || true
    maven=
}

# What a red round has found, one sign in each line.
find_signs() {
    local line
    sed -n '2,$s/^RED  //p' "$1" | while IFS= read -r line; do
        case $line in
            'pending commands '*)
                [ "$(cut -d ' ' -f 3 <<<"$line")" -lt $DRAIN_LIMIT ] && echo 'a proof line' || echo 'not drained'
                ;;
            'audit: '*) grep -o 'queryId=I[0-9]*' <<<"$line" | cut -d = -f 2 ;;
            'journal: '*) grep -o 'check=C[0-9]*' <<<"$line" | cut -d = -f 2 ;;
            'replay: '*) echo R1 ;;
            *) echo 'a proof line' ;;
        esac
    done
}

# For X3. The drill counts the pending commands in the outbox, and X3 leaves it empty. So the drill does not wait for
# the engine, and C5 also names orders that only wait, even without a crash. Lost is an order that was never sent.
find_lost_orders() {
    local waiting='check=C5, detail=StoredOrder\[orderId=[0-9]*' sent='Kafka has confirmed PLACE:[0-9]*'
    comm -23 <(grep -o "$waiting" "$1/report.txt" | grep -o '[0-9]*$' | sort -u) \
        <(grep -ho "$sent" "$1"/service-*.log | grep -o '[0-9]*$' | sort -u)
}

join_lines() {
    sed '/^$/d' | sort -u | paste -s -d , - | sed 's/,/, /g'
}

# From the test report of Maven.
count_tests() {
    sed -n "s:.*<$1>\([0-9]*\)</$1>.*:\1:p" "$copy/exchange-proof/target/failsafe-reports/failsafe-summary.xml"
}

find_errors() {
    grep '^\[ERROR\]' "$copy/maven.log" | sed -n '1,5p' || tail -n 5 "$copy/maven.log"
}

# A problem is whatever is neither a green round nor a red one with an expected sign.
add_problem() {
    problems+=$*$'\n'
}

judge_red_round() {
    local round=$1 name=$2 expected=$3 found lost
    found=$(find_signs "$round/report.txt")
    if [ "$name" = X3 ]; then
        lost=$(find_lost_orders "$round" | join_lines)
        [ -n "$lost" ] || found=${found//C5/C5 only for orders that wait}
        notes+="X3: orders of C5 that were never sent, so they are lost: ${lost:-none}"$'\n'
    fi
    signs+=$found$'\n'
    grep -qxF "$(tr , '\n' <<<"$expected")" <<<"$found" \
        || add_problem "No expected sign in the red round ${round##*/}: $(join_lines <<<"$found")"
}

# After a very early kill, X1 can stop all engines before the round has enough trades. The round then waits in vain and
# never comes to step 6. That is the work of the patch, but no sign of the table. So this round does not count, and
# another one must be red. Any other early end is a problem. Without a patch, this one is a problem too.
judge_early_end() {
    local round=$1 name=$2 expected=$3 waited='ended early: .* Waited in vain for \[confirmed orders: .* it runs, see '
    if [ "$expected" != none ] && grep -q "$waited" "$round/report.txt" \
        && grep -q ' stands still at offset ' "$round"/service-*.log; then
        notes+="$name: ${round##*/} does not count, because its engines stood still before step 6"$'\n'
    else
        add_problem "A round has not come to its end: $(sed -n 1p "$round/report.txt")"
    fi
}

# Reads the reports of the rounds. An error in the drill itself can leave a green report, or none. So it also compares
# them with the test report of Maven.
judge() {
    local name=$1 drill=$2 rounds=$3 expected=$4 round green=0 early=0
    red=0 signs= problems=
    if [ ! -f "$copy/exchange-proof/target/failsafe-reports/failsafe-summary.xml" ]; then
        add_problem "The build has failed, so no drill was played: $(find_errors)"
        return
    fi
    for round in "$copy"/exchange-proof/target/drill/*-"$drill"-seed*; do
        [ -d "$round" ] || continue
        case $(sed -n 1p "$round/report.txt") in
            GREEN*) green=$((green + 1)) ;;
            *', ended early: '* | *', not finished')
                early=$((early + 1))
                judge_early_end "$round" "$name" "$expected"
                ;;
            *)
                red=$((red + 1))
                judge_red_round "$round" "$name" "$expected"
                ;;
        esac
    done
    signs=$(join_lines <<<"$signs")
    [ $((red + green)) != 0 ] || [ $early = 0 ] || add_problem 'No round has come to its end'
    if [ "$(count_tests skipped)" != 0 ]; then
        add_problem 'Maven has skipped the drill'
    elif [ $((green + red + early)) != "$rounds" ]; then
        add_problem "$((green + red + early)) of $rounds rounds were played: $(find_errors)"
    elif [ $(($(count_tests errors) + $(count_tests failures))) != $((red + early)) ]; then
        add_problem "The test report of Maven counts other red rounds than the reports of the drill: $(find_errors)"
    fi
}

# The reports stay readable. The logs, the client journals and the tables are packed.
keep_results() {
    local target=$results/$1 module=$copy/exchange-proof/target round
    mkdir -p "$target" "$module/drill" "$module/failsafe-reports"
    for round in "$module"/drill/*-seed*; do
        [ ! -d "$round" ] || cp "$round/report.txt" "$target/${round##*/}.txt"
    done
    tar -czf "$target/everything.tar.gz" -C "$copy" \
        maven.log exchange-proof/target/drill exchange-proof/target/failsafe-reports
}

tell() {
    echo "$*" | tee -a "$results/summary.txt"
}

# Plays the drill of one patch, with the patch or without it, and adds a row to the summary.
sabotage() {
    local patch=$1 without=$2 name=$1 start=$SECONDS drill rounds expected protection
    IFS='|' read -r _ drill rounds expected protection <<<"$(grep "^$patch|" <<<"$TABLE")"
    copy_repository
    if $without; then
        name=none-$drill expected=none protection=nothing
    else
        apply_patch "$folder/$patch.patch"
    fi
    echo "$name: removes $protection, builds without tests and plays drill $drill, rounds: $rounds" >&2
    play "$drill" "$rounds"
    judge "$name" "$drill" "$rounds" "$expected"
    keep_results "$name"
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
    git -C "$repository" diff --quiet HEAD -- . ':!exchange-proof/sabotage' \
        || echo 'There are changes that are not committed. They are not in the copy.' >&2
    results=$(mktemp -d "$temporary/sabotage-$(date +%Y%m%d-%H%M%S)-XXXXXX")
    tell "Commit $(git -C "$repository" rev-parse HEAD), $(date '+%Y-%m-%d %H:%M')"
    tell ''
    tell '| Patch | Protection removed | Drill | Rounds | Red rounds | Signs found | Signs expected | Time | Result |'
    tell '| --- | --- | --- | --- | --- | --- | --- | --- | --- |'
}

# Looks at all patches before the first long build.
play_with_patches() {
    local patch misfits= failed=
    copy_repository
    for patch in "$@"; do
        grep -q "^$patch|" <<<"$TABLE" || fail "There is no patch $patch. Use: run.sh [none | $PATCHES]"
        apply_patch --check "$folder/$patch.patch" || misfits+=" $patch"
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
trap clean_up EXIT
trap 'exit 129' HUP
trap 'exit 130' INT
trap 'exit 143' TERM
if [ "$*" = none ]; then
    play_without_patches
else
    play_with_patches ${*:-$PATCHES}
fi
