#!/usr/bin/env bash
# Plays one step of the load test, section 6.4 of the specification, and adds one line to docs/results/raw/load.csv.
#
#   ./load/run.sh spread 100     100 new orders per second for 60 seconds, spread evenly over 8 symbols
#   ./load/run.sh hot 100        the same, but 80% of the orders are for one symbol
#   ./load/run.sh burst 100      100 is the break rate: half of it for 60 seconds, and three times of it for 5 seconds
#
# Every step plays the last commit and starts from nothing: new containers from compose.yaml, a new service, and 2,000
# accounts with cash and shares. It needs Docker, k6, jq and Java 17, and the ports 8080, 15432 and 19092.
#
# Exit code 0: the step has passed. 1: it has failed. 2: an error, so the step says nothing about the speed and writes
# no line. When the audit finds something, and after an error under load, the logs and all tables stay in load/target.
# After kill -9, the service and the containers stay.
# SEED=5 plays the orders of the step with this seed again. REPLY_LIMIT_MS=1 changes the limit for the replies, to see
# a step fail. Then it writes no line, because it does not belong to the results.
set -euo pipefail

readonly HEADER='time,commit,scenario,rate,reply_p50_ms,reply_p95_ms,reply_p99_ms,failed_share,dropped_requests,'\
'wait_p50_ms,wait_p95_ms,wait_p99_ms,backlog_at_end,audit,result'

# Section 4.7 of the specification. The system is drained when this is 0.
readonly PENDING="
SELECT count(*) FROM outbox x JOIN orders o ON o.id = x.order_id
WHERE o.status IN ('ACCEPTED', 'OPEN', 'PARTIALLY_FILLED')
  AND NOT EXISTS (SELECT 1 FROM processed_event p WHERE p.event_id = x.event_id);"

# In seconds. After 5 minutes the sweeper sends a lost command again, and nobody would see that it was lost. So this
# ends earlier, also for the first order of the step. It is enough for 20,000 waiting orders at 100 per second.
readonly DRAIN_LIMIT=200

# After the setup: the balances that are right, all balances, and the orders. The service knows cash and 8 symbols, so
# 2,000 accounts can have 18,000 balances.
readonly SETUP="
SELECT count(*) FILTER (WHERE account_id <= 2000 AND held = 0 AND available = CASE asset WHEN 'IDR' THEN 1e12
    ELSE 1e6 END) || ' ' || count(*) || ' ' || (SELECT count(*) FROM orders) FROM balance WHERE account_id > 0;"

# When one of these is broken, the numbers are not those of the step that was asked for. That is no break point. A
# request that failed can have stored its order.
readonly TRUST='
    .problems[],
    rule([.sent, .failed, .dropped, .reply_p50, .reply_p95, .reply_p99, .orders, .measured, .unprocessed, .negative,
        .backlog, .busiest, .wait_ms[0, 1, 2]] | all(type == "number"); "a number is missing"),
    rule(.orders >= .replies.order_201 and .orders <= .replies.order_201 + .failed;
        "\(.orders) orders are stored, and \(.replies.order_201) were confirmed"),
    rule(.measured + .failed >= .orders; "only \(.measured) of \(.orders) orders are in the time of the step"),
    rule(.unprocessed + .negative == 0;
        "\(.unprocessed) orders have no time of processing, and \(.negative) have one before they were accepted"),
    rule((.busiest > 0.5) == ($scenario == "hot"); "\(.busiest * 100)% of the orders are for one symbol")'

# The five conditions of section 6.4.
readonly CONDITIONS='
    rule(.reply_p99 <= $limit; "99% of the replies need up to \(.reply_p99) ms, the limit is \($limit) ms"),
    rule(.failed / .sent < 0.001; "\(.failed) of \(.sent) requests have failed"),
    rule(.dropped == 0; "k6 has dropped \(.dropped) requests, because every user was still waiting for a reply"),
    rule(.wait_ms[2] <= 1000; "99% of the orders wait up to \(.wait_ms[2]) ms for the engine, the limit is 1000 ms"),
    rule($audit == "clean"; "the audit finds \($audit). Stop all work, see section 9 of the working rules")'

folder=$(cd "$(dirname "$0")" >/dev/null && pwd)
repository=${folder%/*}
csv=$repository/docs/results/raw/load.csv
reply_limit=${REPLY_LIMIT_MS:-200}
seed=${SEED:-$(date +%s)}
# The containers are starting or running. The child is the command that this script waits for. The evidence has a value
# when the logs and the tables must stay, and explained when the reason for the end is on the screen.
work='' containers='' service='' child='' evidence='' explained=''

error() {
    explained=true
    echo "ERROR: $*" >&2
    exit 2
}

compose() {
    docker compose --file "$work/copy/compose.yaml" "$@"
}

sql() {
    compose exec --no-TTY postgres psql --username=exchange --dbname=exchange --no-psqlrc --quiet --no-align \
        --tuples-only --set=ON_ERROR_STOP=1 "$@"
}

# Runs a command with a log and waits for it. In the background, because then a stop does not wait for its end.
follow() {
    local code=0
    "${@:2}" >"$1" 2>&1 &
    child=$!
    wait "$child" || code=$?
    child=
    return "$code"
}

keep_evidence() {
    local target=$folder/target/$scenario-$rate-seed$seed-$commit
    mkdir -p "$target"
    cp "$work"/*.log "$work"/*.json "$work"/audit.txt "$target" 2>/dev/null
    compose exec --no-TTY postgres pg_dump --username=exchange exchange | gzip >"$target/tables.sql.gz"
    echo "The logs and the tables are in $target" >&2
}

# Every way out ends here. The screen can be gone by then, so nothing that cannot be written ends this.
clean_up() {
    local code=$1 command=$2
    trap '' INT TERM HUP PIPE
    set +e
    # Compose has a second process, which goes on when the first one is killed. So this waits for its end.
    [ -z "$child" ] || [ "$containers" = starting ] || kill -KILL "$child"
    [ -z "$service" ] || kill -KILL "$service" 2>/dev/null
    wait 2>/dev/null
    case $code in
        129 | 130 | 141 | 143) evidence= ;;
        *) [ -n "$explained" ] || { code=2; echo "ERROR: run.sh has stopped, because this failed: $command" >&2; } ;;
    esac
    [ -z "$evidence" ] || keep_evidence
    [ "$containers" != starting ] || { echo 'Docker can still create a container. Waits 15 seconds' >&2; sleep 15; }
    # As a job of its own, because Docker would stop at a second Ctrl-C.
    [ -z "$containers" ] || { set -m; compose down --volumes --timeout 0 >"$work/down.log" 2>&1 & wait $!; } \
        || echo "The containers of mini-exchange stay: $(tail -n 2 "$work/down.log")" >&2
    [ -z "$work" ] || rm -rf "$work"
    exit "$code"
}

check_call() {
    [ $# = 2 ] && [[ "$1 $2" =~ ^(spread|hot|burst)\ [1-9][0-9]{0,3}$ ]] \
        || error "Use: ./load/run.sh <spread | hot | burst> <orders per second, 1 to 9999>. This was: '$*'"
    [[ $seed =~ ^[0-9]{1,15}$ ]] || error "SEED '$seed' is no whole number"
    [[ $reply_limit =~ ^[1-9][0-9]{0,4}$ ]] || error "REPLY_LIMIT_MS '$reply_limit' is no whole number above 0"
}

check_place() {
    local changes
    [ "$(type -P docker k6 jq curl | wc -l)" -eq 4 ] || error 'docker, k6, jq or curl is not installed'
    java=$(type -P "${JAVA_HOME:+$JAVA_HOME/bin/}java") && "$java" -version 2>&1 | grep -q '"17\.' \
        || error 'Java 17 is missing. JAVA_HOME must name its folder'
    changes=$(git -C "$repository" status --porcelain --untracked-files=all -- . ':(exclude)docs/results')
    [ -z "$changes" ] || error "A step plays the last commit, and these changes are not in it:"$'\n'"$changes"
    [ ! -s "$csv" ] || [ "$(head -n 1 "$csv")" = "$HEADER" ] || error "The first line of $csv is not the header"
    ! (exec 3<>/dev/tcp/127.0.0.1/8080) 2>/dev/null || error 'Port 8080 is taken. Stop that service before a step'
}

# Everything that is played comes from this copy, also when somebody commits in the meantime.
copy_commit() {
    local old
    commit=$(git -C "$repository" rev-parse HEAD)
    mkdir "$work/copy"
    git -C "$repository" archive "$commit" | tar -xf - -C "$work/copy"
    old=$(compose ps --all --quiet)
    [ -z "$old" ] || error 'Containers of mini-exchange exist already. Remove them: docker compose down --volumes'
}

build_service() {
    jar=$folder/target/$commit.jar
    [ ! -f "$jar" ] || return 0
    follow "$work/build.log" "$work/copy/mvnw" --batch-mode -f "$work/copy/pom.xml" -pl exchange-service -am package \
        -Dmaven.test.skip=true -Dcheckstyle.skip=true -Djacoco.skip=true \
        || error "The build has failed: $(grep -m 3 ERROR "$work/build.log")"
    mkdir -p "$folder/target"
    rm -f "$folder"/target/*.jar
    cp "$work"/copy/exchange-service/target/*-exec.jar "$jar.part"
    mv "$jar.part" "$jar"
}

start_containers() {
    local settings
    containers=starting
    follow "$work/compose.log" docker compose --file "$work/copy/compose.yaml" up --detach --wait --wait-timeout 120 \
        || error "PostgreSQL and Kafka do not start: $(tail -n 3 "$work/compose.log")"
    containers=running
    settings=$(sql --command="SELECT current_setting('fsync') || ' ' || current_setting('synchronous_commit')")
    [ "$settings" = 'on on' ] || error "fsync and synchronous_commit must be 'on on', and they are '$settings'"
}

require_service() {
    kill -0 "$service" 2>/dev/null || error "The service has ended by itself: $(tail -n 3 "$work/service.log")"
}

# The settings of section 5.4, and the memory of the drills. No variable of this shell can change a setting.
start_service() {
    local start=$SECONDS
    (cd "$work" && exec env -i "$java" -Xmx512m -Djava.io.tmpdir="$work" -jar "$jar") \
        >"$work/service.log" 2>&1 &
    service=$!
    until curl --silent --fail --noproxy '*' http://127.0.0.1:8080/actuator/health | grep -q '"status":"UP"'; do
        require_service
        [ $((SECONDS - start)) -lt 60 ] || error 'The service is not ready after 60 seconds'
        sleep 0.5
    done
}

# Runs a script of the commit. No variable of this shell can change what k6 does.
play() {
    local script=$1 code=0
    shift
    follow "$work/$script.log" env -i HOME="$work" RESULT="$work/k6.json" "$@" \
        "$(type -P k6)" run --quiet --no-usage-report "$work/copy/load/$script" || code=$?
    require_service
    [ "$code" = 0 ] || error "k6 has ended $script with exit code $code: $(tail -n 3 "$work/$script.log")"
}

set_up_accounts() {
    local found
    play setup.js
    found=$(sql --command="$SETUP")
    [ "$found" = '18000 18000 0' ] || error "The setup is incomplete: '$found' instead of '18000 18000 0'"
}

await_drained() {
    local end=$((SECONDS + DRAIN_LIMIT)) pending=unknown
    while [ $SECONDS -lt $end ]; do
        require_service
        pending=$(sql --command="$PENDING")
        [ "$pending" != 0 ] || return 0
        sleep 1
    done
    audit
    error "Not drained: $pending commands still wait after $DRAIN_LIMIT seconds. The audit says: $findings"
}

# Adds what the database knows to the numbers of k6.
measure() {
    local first last end
    read -r first last end <<<"$(jq --raw-output '"\(.first_ms) \(.last_ms) \(.end_ms)"' "$work/k6.json")"
    # The clock of k6 has whole milliseconds, and the one of the service is finer.
    sql --set=stepStart="to_timestamp($first / 1000.0)" --set=lastSent="to_timestamp($last / 1000.0)" \
        --set=stepEnd="to_timestamp(($end + 1) / 1000.0)" <"$work/copy/load/measure.sql" >"$work/database.json"
    jq --slurp --compact-output '.[0] * .[1]' "$work/k6.json" "$work/database.json" | tee "$work/step.json"
}

# The ten queries of section 6.1 in one snapshot, each after its name. Sets the names of those that find something.
audit() {
    local ran
    {
        printf '%s\n' '\pset tuples_only off' 'ANALYZE; BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;'
        sed -E 's/^-- (I[0-9]+) .*/\\echo \1/' "$work/copy/exchange-proof/src/main/resources/audit.sql"
        echo 'COMMIT;'
    } | sql >"$work/audit.txt" || error 'The audit has not reached its end'
    # A query that finds nothing prints "(0 rows)". One that is lost or empty prints nothing, so it is not clean.
    ran=$(sed -nE 's/^(I[0-9]+)$/\1/p; s/^\([0-9]+ rows?\)$/ran/p' "$work/audit.txt" | tr '\n' ' ')
    [ "$ran" = "$(printf 'I%s ran ' {1..10})" ] || error "The audit has not run the queries I1 to I10, but: $ran"
    findings=$(awk '/^I[0-9]+$/ { id = $0 } /^\([1-9][0-9]* rows?\)$/ { print id }' "$work/audit.txt" | paste -sd ' ' -)
    findings=${findings:-clean}
    [ "$findings" = clean ] || head -n 40 "$work/audit.txt"
}

# Prints the text of each rule that is not true.
find_broken() {
    jq --raw-output --arg scenario "$scenario" --arg audit "$findings" --argjson limit "$reply_limit" \
        "def rule(ok; text): if ok then empty else text end; $1" "$work/step.json"
}

write_line() {
    local line
    line=$(jq --raw-output --arg commit "$commit" --arg scenario "$scenario" --arg rate "$rate" \
        --arg audit "$findings" --arg result "$result" '
        def round2: . * 100 | round / 100;
        [(.first_ms / 1000 | todate), $commit, $scenario, $rate, (.reply_p50, .reply_p95, .reply_p99 | round2),
         (.failed / .sent * 1e6 | round / 1e6), .dropped, (.wait_ms[] | round2), .backlog, $audit, $result]
        | map(tostring) | join(",")' "$work/step.json")
    if [ "$reply_limit" != 200 ]; then
        echo "This line is not stored, because the limit for the replies was changed: $line"
        return
    fi
    echo "$line"
    [ -s "$csv" ] || line=$HEADER$'\n'$line
    echo "$line" >>"$csv"
}

play_step() {
    local errors broken result=pass
    check_call "$@"
    scenario=$1 rate=$2
    check_place
    work=$(mktemp -d "${TMPDIR:-/tmp}/mini-exchange-load.XXXXXX")
    copy_commit
    echo "Plays $scenario $rate with seed $seed on commit $commit"
    build_service
    start_containers
    start_service
    set_up_accounts
    evidence=true
    play orders.js SCENARIO="$scenario" RATE="$rate" SEED="$seed"
    sed -nE 's/.*level=error msg="?([^"]*[^" ])"? .*/\1/p' "$work/orders.js.log" | sort | uniq -c | sort -rn | head -n 5
    await_drained
    measure
    audit
    errors=$(find_broken "$TRUST")
    [ -z "$errors" ] || error "This is not the step that was asked for. The audit says: $findings"$'\n'"$errors"
    broken=$(find_broken "$CONDITIONS")
    [ -z "$broken" ] || result=fail
    write_line
    [ "$findings" != clean ] || evidence=
    explained=true
    echo "$result${broken:+: $broken}"
    [ $result = pass ]
}

exec </dev/null # Docker would read from the terminal.
trap 'clean_up $? "$BASH_COMMAND"' EXIT
trap 'exit 129' HUP; trap 'exit 130' INT; trap 'exit 141' PIPE; trap 'exit 143' TERM
# Bash reads the script while it runs. After the last line it needs nothing more, so nobody can change a run that goes.
play_step "$@"; exit
