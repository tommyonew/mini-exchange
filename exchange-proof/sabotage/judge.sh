# run.sh reads this file. These functions judge the rounds of one drill by their reports.

# In milliseconds, step 6 of a round. When draining took less, the service has ended by itself.
readonly DRAIN_LIMIT=60000

# The clients of a round, see DrillTraffic.java. Each one has only one request under way, so a crash can lose only this
# many orders.
readonly CLIENTS=8

# In the copy, so they are the ones of the commit that is played.
readonly SETTINGS=exchange-service/src/main/resources/application.yaml

# The most commands of one batch: exchange.engine.batch-size. Prints nothing when there is no such number. The relay has
# a batch-size too.
find_batch_size() {
    awk '/^[^ #]/ { part = $1; block = "" }
        /^  [^ #]/ { block = $1 }
        part block == "exchange:engine:" && $1 == "batch-size:" && $2 ~ /^[1-9][0-9]*$/ { print $2 }' \
        "$copy/$SETTINGS"
}

# What a round has found, one sign in each line. A line that is not as expected must not count as a sign.
find_signs() {
    local line drained='^pending commands ([0-9]+) ms after the traffic: [0-9]+$'
    sed -n '2,$s/^RED  //p' "$1" | while IFS= read -r line; do
        case $line in
            pending*)
                if ! [[ $line =~ $drained ]]; then
                    echo "unreadable: ${line:0:99}"
                elif [ "${BASH_REMATCH[1]}" -lt $DRAIN_LIMIT ]; then
                    echo 'a proof line'
                else
                    echo 'not drained'
                fi
                ;;
            audit:* | journal:*)
                grep -oE '(queryId=I|check=C)[0-9]+' <<<"$line" | cut -d = -f 2 || echo "unreadable: ${line:0:99}"
                ;;
            replay:*) echo R1 ;;
            *) echo 'a proof line' ;;
        esac
    done
}

# Trades without their money. A crash can leave some only in X2, between its two commits. In each partition it can hit
# one batch, and the commands of a batch have numbers in a row. How many trades they have does not matter: in 160 real
# logs, 20 commands in a row had up to 32. Prints the partitions whose money is missing over a longer piece. No crash
# explains that, so the patch has broken more than it should.
find_partitions_with_more_than_a_batch() {
    awk -F : -v size="$batch_size" '
        !($2 in first) || $3 + 0 < first[$2] { first[$2] = $3 + 0 }
        !($2 in last) || $3 + 0 > last[$2] { last[$2] = $3 + 0 }
        END { for (partition in first) if (last[partition] - first[partition] >= size) print partition }'
}

# A patch may only remove a protection. When it breaks the normal work, its signs say nothing about the failure of the
# drill. Each report counts the work and says whether it was enough. Prints what was not, or what the report leaves out.
# A trade whose money has never moved is no work.
find_missing_work() {
    local report=$1 work trades needed unpaid number partitions
    for work in 'confirmed orders' trades 'cancels that worked'; do
        grep -q "^ok   $work: [0-9]" "$report" || grep -o "^RED  $work: [0-9]*" "$report" || echo "no line about $work"
    done
    read -r trades needed <<<"$(sed -n 's/^ok   trades: \([0-9]*\), needed: \([0-9]*\)$/\1 \2/p' "$report")"
    unpaid=$(grep -o 'missing TRADE:[0-9]*:[0-9]*:[0-9]*' "$report" | sort -u) || true
    number=$(grep -c . <<<"$unpaid") || true
    partitions=$(find_partitions_with_more_than_a_batch <<<"$unpaid" | join_lines)
    if [ -n "$partitions" ]; then
        echo "$number of $trades trades without their money and more than one batch of partition $partitions"
    elif [ $((${trades:-0} - number)) -lt "${needed:-0}" ]; then
        echo "$number of $trades trades without their money"
    fi
}

# For X3. The drill counts the pending commands in the outbox, and X3 leaves it empty. So the drill does not wait for
# the engine, and C5 also names orders that only wait, even without a crash. Lost is an order that was never sent.
find_lost_orders() {
    local waiting='check=C5, detail=StoredOrder\[orderId=[0-9]*' sent='Kafka has confirmed PLACE:[0-9]*'
    comm -23 <(grep -o "$waiting" "$1/report.txt" | grep -o '[0-9]*$' | sort -u) \
        <(grep -ho "$sent" "$1"/service-*.log | grep -o '[0-9]*$' | sort -u)
}

# For X4. This line of EpochProofs.java shows the missing epoch check, but it is no sign of the table. True when every
# red line of the report is this one, and when it has found nothing but late commands.
shows_only_late_commands() {
    local lines late='^RED  partition [0-9]+: [^.]*\. [1-9][0-9]* commands were settled after a newer epoch had begun, '
    late+='0 are in no log, and 0 claims gave an epoch that was there already$'
    lines=$(sed 1d "$1" | grep '^RED  ') && ! grep -qvE "$late" <<<"$lines"
}

join_lines() {
    sed '/^$/d' | sort -u | paste -s -d , - | sed 's/,/, /g'
}

# From the test report of Maven.
count_tests() {
    sed -n "s:.*<$1>\([0-9]*\)</$1>.*:\1:p" "$copy/exchange-proof/target/failsafe-reports/failsafe-summary.xml"
}

find_errors() {
    grep '^\[ERROR\]' "$log" | sed -n '1,5p' || tail -n 5 "$log"
}

# A problem is whatever is neither a green round nor a red one with an expected sign.
add_problem() {
    problems+=$*$'\n'
}

# A red round of X4 with only late commands does not count, and another one must be red with a sign of the table.
judge_red_round() {
    local round=$1 name=$2 expected=$3 found=$4 lost missing
    if [ "$name" = X3 ]; then
        lost=$(find_lost_orders "$round")
        [ -n "$lost" ] || found=${found//C5/C5 only for orders that wait}
        if [ "$(grep -c . <<<"$lost")" -gt $CLIENTS ]; then
            add_problem "More orders are lost in ${round##*/} than a crash can explain: $(grep -c . <<<"$lost")"
        else
            notes+="X3: orders of C5 that were never sent, so they are lost: $(join_lines <<<"${lost:-none}")"$'\n'
        fi
    fi
    missing=$(find_missing_work "$round/report.txt")
    [ -z "$missing" ] || add_problem "The normal work is not proven in ${round##*/}: $(join_lines <<<"$missing")"
    if [ "$name" = X4 ] && shows_only_late_commands "$round/report.txt"; then
        uncounted=$((uncounted + 1))
        notes+="X4: ${round##*/} is red, but does not count, because it shows only that commands were settled after"
        notes+=$' a newer epoch had begun\n'
        return
    fi
    red=$((red + 1))
    signs+=$found$'\n'
    grep -qxF "$(tr , '\n' <<<"$expected")" <<<"$found" \
        || add_problem "No expected sign in the red round ${round##*/}: $(join_lines <<<"$found")"
}

# After a very early kill, X1 can stop all engines before the round has enough trades. The round then waits in vain and
# never comes to step 6. That is the work of the patch, but no sign of the table. So this round does not count, and
# another one must be red. Any other early end is a problem. Without a patch, this one is a problem too. The checks that
# still ran can have found something, and nobody may miss that.
judge_early_end() {
    local round=$1 name=$2 expected=$3 also
    also=$(join_lines <<<"$4")
    also=${also:+. It also found: $also}
    local waited='ended early: .* Waited in vain for \[confirmed orders: .* it runs, see '
    if [ "$expected" != none ] && grep -q "$waited" "$round/report.txt" \
        && grep -q ' stands still at offset ' "$round"/service-*.log; then
        notes+="$name: ${round##*/} does not count, because its engines stood still before step 6$also"$'\n'
    else
        add_problem "A round has not come to its end: $(sed -n 1p "$round/report.txt")$also"
    fi
}

# Counts the round. One without a report that can be read is of no kind.
judge_round() {
    local round=$1 name=$2 expected=$3 report=$1/report.txt found
    if [ ! -s "$report" ]; then
        add_problem "The round ${round##*/} has no report"
        return
    fi
    found=$(find_signs "$report")
    if grep -q '^unreadable: ' <<<"$found"; then
        add_problem "A line in the report of ${round##*/} is unreadable: $(sed -n 's/^unreadable: //p' <<<"$found")"
    fi
    case $(sed -n 1p "$report") in
        GREEN*) green=$((green + 1)) ;;
        RED*', ended early: '* | RED*', not finished')
            early=$((early + 1))
            judge_early_end "$round" "$name" "$expected" "$found"
            ;;
        RED*)
            judge_red_round "$round" "$name" "$expected" "$found"
            ;;
        *) add_problem "The report of ${round##*/} says neither GREEN nor RED" ;;
    esac
}

# An error in the drill itself can leave a green report, or none.
compare_with_maven() {
    local played=$1 rounds=$2 skipped errors failures
    skipped=$(count_tests skipped) errors=$(count_tests errors) failures=$(count_tests failures)
    if [ -z "$skipped" ] || [ -z "$errors" ] || [ -z "$failures" ]; then
        add_problem "The test report of Maven cannot be read: $(find_errors)"
    elif [ "$skipped" != 0 ]; then
        add_problem 'Maven has skipped the drill'
    elif [ "$played" != "$rounds" ]; then
        add_problem "$played of $rounds rounds were played: $(find_errors)"
    elif [ $((errors + failures)) != $((played - green)) ]; then
        add_problem "The test report of Maven counts other red rounds than the reports of the drill: $(find_errors)"
    fi
}

# Reads what Maven and the drill have left in the copy.
judge() {
    local name=$1 drill=$2 rounds=$3 expected=$4 module=$copy/exchange-proof/target round played=0
    red=0 green=0 early=0 uncounted=0 signs= problems=
    if [ ! -f "$module/failsafe-reports/failsafe-summary.xml" ]; then
        add_problem "The build has failed, so no drill was played: $(find_errors)"
        return
    fi
    for round in "$module"/drill/*-"$drill"-seed*; do
        [ -d "$round" ] || continue
        played=$((played + 1))
        judge_round "$round" "$name" "$expected"
    done
    signs=$(join_lines <<<"$signs")
    [ $((red + green + uncounted)) != 0 ] || [ $early = 0 ] || add_problem 'No round has come to its end'
    [ $red != 0 ] || [ $uncounted = 0 ] || add_problem 'No red round has a sign of the table'
    compare_with_maven "$played" "$rounds"
}

# The last column of the summary.
name_result() {
    local without=$1
    result=ok
    if $without && [ "$red" != 0 ]; then
        result='RED WITHOUT A PATCH'
    elif [ -n "$problems" ]; then
        result=ERROR
    elif ! $without && [ "$red" = 0 ]; then
        result='red expected, but the drill was GREEN'
    fi
}
