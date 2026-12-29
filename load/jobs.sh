# How run.sh starts its processes, waits for them and kills them. It reads this file once, at its start.
#
# The number of a process comes only from "$!". Bash sets it before a stop can come in between, so the clean-up knows
# each process from its first moment. The number never comes from a text, also not from "$(jobs -p)". A wrong word in
# there could be the number of any process of the user, and "-1" would be all of them.

# In seconds, for each command of the clean-up. Docker can hang, and nobody can stop the clean-up.
readonly CLEAN_UP_LIMIT=180

# Busy has a value while the last job can still run.
service='' busy=''

# Starts a command as a job with its own process group. So it can be killed with all that it has started, and a second
# Ctrl-C does not reach Docker. Only this command: every other one would then take the terminal away from the shell of
# the user, when run.sh runs in the background.
start_job() {
    busy=true
    set -m
    "$@" &
    set +m
}

# Runs a command with a log. As a job, because then a stop does not wait for its end.
follow() {
    local code=0
    start_job "${@:2}" >"$1" 2>&1
    wait $! || code=$?
    busy=''
    return "$code"
}

kill_job() {
    [ "${1:-0}" -gt 1 ] && kill -KILL -- "-$1" 2>/dev/null
}

kill_jobs() {
    [ -z "$busy" ] || kill_job "${!:-}"
    kill_job "$service"
    wait 2>/dev/null
}

# Runs a command of the clean-up, and kills it at the limit.
protect() {
    local end=$((SECONDS + CLEAN_UP_LIMIT))
    start_job "$@"
    while kill -0 $! 2>/dev/null; do
        [ $SECONDS -lt $end ] || kill_job $!
        sleep 0.2
    done
    wait $!
}
