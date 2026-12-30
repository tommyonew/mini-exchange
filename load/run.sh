#!/usr/bin/env bash
# Plays one step of the load test, and adds one line to docs/results/raw/load.csv.
#
#   ./load/run.sh spread 100     100 new orders per second for 60 seconds, spread evenly over 8 symbols
#   ./load/run.sh hot 100        the same, but 80% of the orders are for one symbol
#   ./load/run.sh burst 100      100 is the break rate: half of it for 60 seconds, and three times of it for 5 seconds
#
# Every step plays the last commit and starts from nothing: new containers from compose.yaml, a new service, 2,000
# accounts with cash and shares, and a warm-up of 30 seconds. It needs Docker, k6, jq and Java 17, and the ports 8080,
# 15432 and 19092.
#
# Exit code 0: the step has passed. 1: it has failed. 2: an error, so the step says nothing about the speed and writes
# no line. The logs and all tables stay in load/target when the audit finds something, and after an error under load.
# After a stop by hand they stay when nobody knows yet whether all is well: from the end of the warm-up load until the
# warm-up is drained and in order, and from the end of the load until a clean audit. A stop while a load runs keeps
# nothing. When they cannot be saved, the containers stay. After kill -9, the service and the containers stay.
# SEED=5 plays similar orders as the step with this seed, not exactly the same: a few orders and the cancels depend on
# timing. REPLY_LIMIT_MS=1 changes the limit for the replies, to see a step fail. Then it writes no line, because it
# does not belong to the results.
set -euo pipefail

readonly HEADER='time,commit,scenario,rate,reply_p50_ms,reply_p95_ms,reply_p99_ms,failed_share,dropped_requests,'\
'wait_p50_ms,wait_p95_ms,wait_p99_ms,warm_up_wait_p50_ms,warm_up_wait_p95_ms,warm_up_wait_p99_ms,backlog_at_end,'\
'audit,result'

# The commands of live orders that the engine has not processed. The system is drained when this is 0.
readonly PENDING="
SELECT count(*) FROM outbox x JOIN orders o ON o.id = x.order_id
WHERE o.status IN ('ACCEPTED', 'OPEN', 'PARTIALLY_FILLED')
  AND NOT EXISTS (SELECT 1 FROM processed_event p WHERE p.event_id = x.event_id);"

# In seconds. After 5 minutes the sweeper sends a lost command again, and nobody would see that it was lost. So this
# ends earlier, also for the first order of the step. It is enough for 20,000 waiting orders at 100 per second.
readonly DRAIN_LIMIT=200

# In seconds, for each call of the database. PostgreSQL can hang, and this script must still come to its end.
readonly SQL_LIMIT=60

# After the setup: the balances that are right, all balances, and the orders. The service knows cash and 8 symbols, so
# 2,000 accounts can have 18,000 balances.
readonly SETUP="
SELECT count(*) FILTER (WHERE account_id <= 2000 AND held = 0 AND available = CASE asset WHEN 'IDR' THEN 1e12
    ELSE 1e6 END) || ' ' || count(*) || ' ' || (SELECT count(*) FROM orders) FROM balance WHERE account_id > 0;"

folder=$(cd "$(dirname "$0")" >/dev/null && pwd)
. "$folder/jobs.sh"
repository=${folder%/*}
csv=$repository/docs/results/raw/load.csv
reply_limit=${REPLY_LIMIT_MS:-200}
seed=${SEED:-$(date +%s)}
# The containers are starting or running. Explained has a value when the reason for the end is on the screen. The
# evidence is the logs and the tables. It stays "unless-stopped" by hand while a load runs. After an error it stays
# "always", and also from the end of a load until the warm-up is in order or the audit of the step is clean, because
# until then nobody knows whether the service was healthy.
work='' containers='' evidence='' explained='' findings=''

# Also in the logs, because the screen can be gone.
complain() {
    [ -z "$work" ] || echo "$*" >>"$work/error.log" || :
    echo "ERROR: $*" >&2 || :
}

error() {
    explained=true
    [ -z "$evidence" ] || evidence=always
    complain "$*"
    exit 2
}

compose() {
    docker compose --file "$work/copy/compose.yaml" "$@"
}

sql() {
    compose exec --no-TTY postgres timeout "$SQL_LIMIT" psql --username=exchange --dbname=exchange --no-psqlrc \
        --quiet --no-align --tuples-only --set=ON_ERROR_STOP=1 "$@"
}

# Fails when something is not saved. A dump that was cut short looks like a good one, but its last lines are missing.
# Not "grep -q": it would end before "tail" has written everything, and sometimes "tail" then fails.
keep_evidence() {
    local target=$folder/target/$scenario-$rate-seed$seed-$commit
    compose logs --no-color --timestamps postgres >"$work/postgres.log" 2>&1
    compose logs --no-color --timestamps kafka >"$work/kafka.log" 2>&1
    shopt -s nullglob # Not every step has come to its audit.
    mkdir -p "$target" \
        && cp "$work"/*.log "$work"/*.json "$work"/*.txt "$target" \
        && compose exec --no-TTY postgres timeout "$SQL_LIMIT" pg_dump --username=exchange exchange \
            | gzip >"$target/tables.part" \
        && gzip -dc "$target/tables.part" | tail -n 9 | grep '^-- PostgreSQL database dump complete' >/dev/null \
        && mv "$target/tables.part" "$target/tables.sql.gz" || return 1
    echo "The logs and the tables are in $target" >&2 || :
}

# The next step does not start while the containers exist, so nobody can forget them.
leave_evidence() {
    complain "The tables are not saved. Only the containers of mini-exchange have them, so these stay. The logs are
in $work. Go to $repository, and then use:
    docker compose start postgres                                     when it does not run
    docker compose exec postgres psql --username=exchange exchange    to look at the tables
    docker compose down --volumes; rm -r '$work'    to remove everything, also the logs"
    containers='' work=''
}

# Every way out ends here. The screen can be gone by then, so nothing that cannot be written ends this.
clean_up() {
    local code=$1 command=${2:-}
    trap '' INT TERM HUP TTOU # TTOU: after "stty tostop", the terminal stops each job that writes on it.
    trap - EXIT
    set +em
    # The service has ended by itself. That is an error under load, also when a stop comes before "play" has seen it.
    [ -z "$evidence" ] || kill -0 "$service" 2>/dev/null || evidence=always
    kill_jobs
    case $code in
        129 | 130 | 143) [ "$evidence" = always ] || evidence= ;;
        *) [ -n "$explained" ] || { code=2; complain "run.sh has stopped, because this failed: $command"; } ;;
    esac
    [ -z "$evidence" ] || protect keep_evidence || leave_evidence
    [ "$containers" != starting ] || { echo 'Docker can still create a container. Waits 15 seconds' >&2; sleep 15; }
    [ -z "$containers" ] || protect compose down --volumes --timeout 0 >"$work/down.log" 2>&1 \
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
    java=$(type -P "${JAVA_HOME:+$JAVA_HOME/bin/}java") && [[ $("$java" -version 2>&1) = *'"17.'* ]] \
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
    # Not through a pipe: "tar" ends at the end mark, and then "git" sometimes fails, because it still writes zeros.
    git -C "$repository" archive --output="$work/copy.tar" "$commit"
    tar -xf "$work/copy.tar" -C "$work/copy"
    . "$work/copy/load/judge.sh"
    old=$(compose ps --all --quiet)
    [ -z "$old" ] || error 'Containers of mini-exchange exist already. After an error they can have the only copy of' \
        'the tables. Remove them: docker compose down --volumes'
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

# The settings of application.yaml, and the memory of the drills. No variable of this shell can change a setting.
serve() {
    cd "$work" && exec env -i "$java" -Xmx512m -Djava.io.tmpdir="$work" -jar "$jar"
}

start_service() {
    local start=$SECONDS health=http://127.0.0.1:8080/actuator/health
    start_job serve >"$work/service.log" 2>&1
    service=$!
    until [[ $(curl --silent --fail --max-time 5 --noproxy '*' $health) = *'"status":"UP"'* ]]; do
        require_service
        [ $((SECONDS - start)) -lt 60 ] || error 'The service is not ready after 60 seconds'
        sleep 0.5
    done
}

# Runs a script of the commit. The first word is the load, and also the name of its files. No variable of this shell can
# change what k6 does.
play() {
    local name=$1 code=0
    follow "$work/$name.log" env -i HOME="$work" RESULT="$work/$name.json" LOAD="$name" "${@:3}" \
        "$(type -P k6)" run --quiet --no-usage-report "$work/copy/load/$2" || code=$?
    require_service
    [ "$code" = 0 ] || error "k6 has ended $name with exit code $code: $(tail -n 3 "$work/$name.log")"
}

# The most frequent errors that k6 has met. Not "head": it would end before "sort" has written everything.
show_errors() (
    sed -nE 's/.*level=error msg="?([^"]*[^" ])"? .*/\1/p' "$work/$1.log" \
        | sort | uniq -c | sort -rn | sed -n 1,5p
)

set_up_accounts() {
    local found
    play setup setup.js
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

# Plays the orders of the warm-up or of the step, and waits until they are processed.
play_load() {
    evidence=unless-stopped
    play "$1" orders.js SCENARIO="$scenario" RATE="$rate" SEED="$seed"
    evidence=always
    show_errors "$1"
    await_drained
}

# A new Java process is slow. When its first load goes wrong, that says nothing about the rate, so it is an error.
warm_up() {
    local broken
    play_load warm_up
    broken=$(find_broken "$WARM_UP" warm_up)
    [ -z "$broken" ] || { audit; error "The warm-up has gone wrong. The audit says: $findings"$'\n'"$broken"; }
}

# Adds what the database knows to the numbers of k6.
measure() {
    local first last end
    read -r first last end <<<"$(jq --raw-output '"\(.first_ms) \(.last_ms) \(.end_ms)"' "$work/$scenario.json")"
    # The clock of k6 has whole milliseconds, and the one of the service is finer.
    sql --set=stepStart="to_timestamp($first / 1000.0)" --set=lastSent="to_timestamp($last / 1000.0)" \
        --set=stepEnd="to_timestamp(($end + 1) / 1000.0)" <"$work/copy/load/measure.sql" >"$work/database.json"
    jq --slurp --compact-output '{warm_up: .[0]} * .[1] * .[2]' "$work/warm_up.json" "$work/$scenario.json" \
        "$work/database.json" >"$work/step.json"
    cat "$work/step.json"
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
    warm_up
    play_load "$scenario"
    measure
    audit
    errors=$(find_broken "$TRUST" step)
    [ -z "$errors" ] || error "This is not the step that was asked for. The audit says: $findings"$'\n'"$errors"
    broken=$(find_broken "$CONDITIONS" step)
    [ -z "$broken" ] || result=fail
    write_line
    [ "$findings" != clean ] || evidence=
    explained=true
    echo "$result${broken:+: $broken}" || :
    [ $result = pass ]
}

exec </dev/null # Docker would read from the terminal.
trap 'clean_up $? "$BASH_COMMAND"' EXIT
# Not "exit 129": Bash runs these also at the start of the trap for EXIT, and then an "exit" would leave clean_up out.
trap 'clean_up 129' HUP; trap 'clean_up 130' INT; trap 'clean_up 143' TERM
# When nobody reads the screen any more, the next line on it is an error like any other. The signal is worse: Bash can
# get it in the middle of its own message about a killed service, and then hangs at its next message.
trap '' PIPE
# Bash reads the script while it runs. After the last line it needs nothing more, so nobody can change a run that goes.
play_step "$@"; exit
