# How run.sh starts its processes, waits for them and kills them. It reads this file once, at its start.
#
# The number of a process comes only from "$!". Bash sets it before a stop can come in between, so the clean-up knows
# each process from its first moment. The number never comes from a text, also not from "$(jobs -p)". A wrong word in
# there could be the number of any process of the user, and "-1" would be all of them.
#
# The main shell builds no pipe. A stop can come when only the first command of a pipe runs. Bash then takes the next
# command of the clean-up for the rest of that pipe, and waits for the first one for ever. In "(a | b)" and "$(a | b)",
# a stop waits until the whole pipe has ended.

# In seconds, for each command of the clean-up. Docker can hang, and nobody can stop the clean-up.
readonly CLEAN_UP_LIMIT=180

# Busy has a value while the last job can still run.
service='' busy=''

# When nobody can read the text of Bash's own echo any more, Bash keeps it. Then it lands in front of the next text, or
# in the result of the next "$(...)", or in the saved tables. A process of its own takes the text along when it ends.
echo() {
    /bin/echo "$@"
}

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

# Without a number it does nothing. Waits only for the job that it kills, so this always ends.
kill_job() {
    [ "${1:-0}" -gt 1 ] || return
    kill -KILL -- "-$1" 2>/dev/null
    wait "$1" 2>/dev/null
}

# Before the first job there is no "$!". Under "set -u", Bash 3.2 would end here then, also at "${!:-}".
kill_jobs() {
    set +u
    [ -z "$busy" ] || kill_job "$!"
    kill_job "$service"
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
