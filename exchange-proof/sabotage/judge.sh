# run.sh reads this file. These functions judge the rounds of one drill by their reports.

# In milliseconds, step 6 of a round. When draining took less, the service has ended by itself.
readonly DRAIN_LIMIT=60000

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
