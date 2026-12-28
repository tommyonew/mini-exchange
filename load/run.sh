#!/usr/bin/env bash
# Plays one step of the load test, section 6.4 of the specification, and adds one line to docs/results/raw/load.csv.
#
#   ./load/run.sh spread 100     100 new orders per second for 60 seconds, spread evenly over 8 symbols
#   ./load/run.sh hot 100        the same, but 80% of the orders are for one symbol
#   ./load/run.sh burst 100      100 is the break rate: half of it for 60 seconds, and three times of it for 5 seconds
#
# Every step starts from nothing: new containers from compose.yaml, a new service, and 2,000 accounts with cash and
# shares. It plays the last commit. It needs Docker, k6, jq and Java 17, and the ports 8080, 15432 and 19092.
#
# The exit code is 0 when the step has passed, and 1 when it has failed.
#
# Two settings are for tests. SEED=5 plays the orders of an earlier step with this seed again. REPLY_LIMIT_MS=1 changes
# the limit for the replies. Then the step writes no line, because it does not belong to the results.
set -euo pipefail

readonly HEADER='time,commit,scenario,rate,reply_p50_ms,reply_p95_ms,reply_p99_ms,failed_share,dropped_requests,'\
'wait_p50_ms,wait_p95_ms,wait_p99_ms,backlog_at_end,audit,result'

# Section 4.7 of the specification. The system is drained when this is 0.
readonly PENDING="
SELECT count(*) FROM outbox x JOIN orders o ON o.id = x.order_id
WHERE o.status IN ('ACCEPTED', 'OPEN', 'PARTIALLY_FILLED')
  AND NOT EXISTS (SELECT 1 FROM processed_event p WHERE p.event_id = x.event_id);"

# With it, cd can also print the folder.
unset CDPATH
folder=$(cd "$(dirname "$0")" && pwd)
repository=$(cd "$folder/.." && pwd)
csv=$repository/docs/results/raw/load.csv
java=${JAVA_HOME:+$JAVA_HOME/bin/}java
k6=$(command -v k6)
work=
containers=
service=
player=
reply_limit=${REPLY_LIMIT_MS:-200}

compose() {
    docker compose --file "$copy/compose.yaml" "$@"
}

sql() {
    compose exec --no-TTY postgres psql --username=exchange --dbname=exchange --no-psqlrc --quiet --no-align \
        --tuples-only --set=ON_ERROR_STOP=1 "$@"
}

clean_up() {
    local code=$1
    trap '' INT TERM HUP PIPE
    set +e
    [ -z "$player" ] || kill -KILL "$player"
    [ -z "$service" ] || kill -KILL "$service"
    wait 2>/dev/null
    [ -z "$containers" ] || compose down --volumes --timeout 0 >/dev/null 2>&1
    [ -z "$work" ] || rm -rf "$work"
    exit "$code"
}

# Builds each commit once. The copy leaves out target and everything else that is not committed.
prepare_commit() {
    commit=$(git -C "$repository" rev-parse HEAD)
    copy=$work/copy
    mkdir "$copy"
    git -C "$repository" archive "$commit" | tar -xf - -C "$copy"
    jar=$folder/target/$commit.jar
    [ ! -f "$jar" ] || return 0
    echo "Builds the service of commit $commit without tests"
    (cd "$copy" && ./mvnw --batch-mode --quiet -pl exchange-service -am package -Dmaven.test.skip=true \
        -Dcheckstyle.skip=true -Djacoco.skip=true) </dev/null
    rm -rf "$folder/target"
    mkdir "$folder/target"
    cp "$copy"/exchange-service/target/*-exec.jar "$jar.part"
    mv "$jar.part" "$jar"
}

start_containers() {
    containers=true
    compose up --detach --wait >"$work/compose.log" 2>&1 </dev/null
}

# The settings of section 5.4, and as much memory as in the drills. No variable of this shell can change a setting.
start_service() {
    (cd "$work" && exec env -i "$java" -Xmx512m -Djava.io.tmpdir="$work" -jar "$jar") \
        >"$work/service.log" 2>&1 </dev/null &
    service=$!
    until curl --silent --fail --noproxy '*' http://127.0.0.1:8080/actuator/health | grep -q '"status":"UP"'; do
        sleep 0.5
    done
}

# Runs a script of the commit. No variable of this shell can change what k6 does.
play() {
    local script=$1
    shift
    (cd "$work" && exec env -i HOME="$work" "$@" "$k6" run --quiet --no-usage-report "$copy/load/$script") \
        >"$work/k6.log" 2>&1 </dev/null &
    player=$!
    wait "$player" || true
    player=
}

await_drained() {
    until [ "$(sql --command="$PENDING" </dev/null)" = 0 ]; do
        sleep 1
    done
}

# Adds what the database knows to the numbers of k6.
measure() {
    read -r first last end <<<"$(jq -r '"\(.first_ms) \(.last_ms) \(.end_ms)"' "$work/k6.json")"
    # The clock of k6 has whole milliseconds, and the one of the service is finer.
    sql --set=stepStart="to_timestamp($first / 1000.0)" --set=lastSent="to_timestamp($last / 1000.0)" \
        --set=stepEnd="to_timestamp(($end + 1) / 1000.0)" <"$copy/load/measure.sql" >"$work/database.json"
    jq --slurp '.[0] * .[1]' "$work/k6.json" "$work/database.json" >"$work/step.json"
}

# The ten queries of section 6.1 in one snapshot. Sets the names of those that find something, or "clean".
audit() {
    {
        echo 'ANALYZE;'
        echo 'BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;'
        sed -E 's/^-- (I[0-9]+) .*/\\echo \1/' "$copy/exchange-proof/src/main/resources/audit.sql"
        echo 'COMMIT;'
    } | sql >"$work/audit.txt" || true
    findings=$(awk '/^I[0-9]+$/ { id = $0; next } { print id }' "$work/audit.txt" | uniq | paste -sd ' ' -)
    findings=${findings:-clean}
}

# The five conditions of section 6.4. Prints those that are broken.
judge() {
    jq --raw-output --argjson limit "$reply_limit" --arg audit "$findings" '
        def unless(ok; text): if ok then empty else text end;
        unless(.reply_p99 <= $limit; "99% of the replies need up to \(.reply_p99) ms, and the limit is \($limit) ms"),
        unless(.failed / .sent < 0.001; "\(.failed) of \(.sent) requests have failed"),
        unless(.dropped == 0; "k6 has dropped \(.dropped) requests, because every user was still waiting for a reply"),
        unless(.wait_ms[2] <= 1000; "99% of the orders wait up to \(.wait_ms[2]) ms for the engine, the limit is 1000 ms"),
        unless($audit == "clean"; "the audit finds \($audit)")' "$work/step.json"
}

write_line() {
    local line
    line=$(jq --raw-output --arg commit "$commit" --arg scenario "$scenario" --arg rate "$rate" \
        --arg audit "$findings" --arg result "$result" '
        def round2: . * 100 | round / 100;
        [(.first_ms / 1000 | todate), $commit, $scenario, $rate, (.reply_p50, .reply_p95, .reply_p99 | round2),
         (.failed / .sent * 1e6 | round / 1e6), .dropped, (.wait_ms[] | round2), .backlog, $audit, $result]
        | map(tostring) | join(",")' "$work/step.json")
    echo "$line"
    if [ "$reply_limit" != 200 ]; then
        echo "No line is written, because the limit for the replies is $reply_limit ms and not 200 ms"
        return 0
    fi
    [ -f "$csv" ] || line=$HEADER$'\n'$line
    echo "$line" >>"$csv"
}

play_step() {
    scenario=$1 rate=$2 seed=${SEED:-$(date +%s)}
    echo "Plays $scenario $rate with seed $seed"
    prepare_commit
    start_containers
    start_service
    play setup.js
    play orders.js SCENARIO="$scenario" RATE="$rate" SEED="$seed"
    await_drained
    measure
    audit
    jq --compact-output . "$work/step.json"
    broken=$(judge)
    result=${broken:+fail}
    result=${result:-pass}
    write_line
    echo "$result${broken:+:$'\n'$broken}"
    [ "$result" = pass ]
}

trap 'clean_up $?' EXIT
trap 'exit 129' HUP
trap 'exit 130' INT
trap 'exit 143' TERM
work=$(mktemp -d "${TMPDIR:-/tmp}/mini-exchange-load.XXXXXX")
# Bash reads the script while it runs. After the last line it needs nothing more, so nobody can change a run that goes.
play_step "$@"; exit
