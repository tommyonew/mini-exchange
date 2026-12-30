# How run.sh judges a step: when its numbers can be trusted, the five conditions, the audit, and the line in load.csv.
# run.sh reads this file from the copy of the commit that it plays. So these are the rules of the commit in the line.

# The warm-up may be slow, and it may drop requests because of that. But when requests fail, something else is wrong.
readonly WARM_UP='
    .problems[],
    rule(.failed == 0; "\(.failed) of \(.sent) requests have failed")'

# When one of these is broken, the numbers are not those of the step that was asked for. That is no break point. A
# request that failed can have stored its order.
readonly TRUST='
    .problems[],
    rule([.sent, .failed, .dropped, .reply_p50, .reply_p95, .reply_p99, .orders, .measured, .unprocessed, .negative,
        .backlog, .busiest, (.wait_ms, .warm_up.wait_ms)[0, 1, 2]] | all(type == "number"); "a number is missing"),
    rule(.orders >= .replies.order_201 and .orders <= .replies.order_201 + .failed;
        "\(.orders) orders are stored, and \(.replies.order_201) were confirmed"),
    rule(.measured + .failed >= .orders; "only \(.measured) of \(.orders) orders are in the time of the step"),
    rule(.warm_up.orders == .warm_up.replies.order_201 and .warm_up.in_step == 0;
        "\(.warm_up.orders) orders of the warm-up are stored, \(.warm_up.replies.order_201) were confirmed, and \(
        .warm_up.in_step) came after the start of the step"),
    rule(.unprocessed + .negative == 0;
        "\(.unprocessed) orders have no time of processing, and \(.negative) have one before they were accepted"),
    rule((.busiest > 0.5) == ($scenario == "hot"); "\(.busiest * 100)% of the orders are for one symbol")'

# The five conditions of a step that passes.
readonly CONDITIONS='
    rule(.reply_p99 <= $limit; "99% of the replies need up to \(.reply_p99) ms, the limit is \($limit) ms"),
    rule(.failed / .sent < 0.001; "\(.failed) of \(.sent) requests have failed"),
    rule(.dropped == 0; "k6 has dropped \(.dropped) requests, because every user was still waiting for a reply"),
    rule(.wait_ms[2] <= 1000; "99% of the orders wait up to \(.wait_ms[2]) ms for the engine, the limit is 1000 ms"),
    rule($audit == "clean"; "the audit finds \($audit). The exchange itself is broken, so find out why first")'

# The ten queries of the audit in one snapshot, each after its name. Sets the names of those that find something.
audit() {
    local ran
    {
        printf '%s\n' '\pset tuples_only off' 'ANALYZE; BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;'
        sed -E 's/^-- (I[0-9]+) .*/\\echo \1/' "$work/copy/exchange-proof/src/main/resources/audit.sql"
        echo 'COMMIT;'
    } >"$work/audit.sql"
    sql <"$work/audit.sql" >"$work/audit.txt" || error 'The audit has not reached its end'
    # A query that finds nothing prints "(0 rows)". One that is lost or empty prints nothing, so it is not clean.
    ran=$(sed -nE 's/^(I[0-9]+)$/\1/p; s/^\([0-9]+ rows?\)$/ran/p' "$work/audit.txt" | tr '\n' ' ')
    [ "$ran" = "$(printf 'I%s ran ' {1..10})" ] || error "The audit has not run the queries I1 to I10, but: $ran"
    findings=$(awk '/^I[0-9]+$/ { id = $0 } /^\([1-9][0-9]* rows?\)$/ { print id }' "$work/audit.txt" | paste -sd ' ' -)
    findings=${findings:-clean}
    [ "$findings" = clean ] || head -n 40 "$work/audit.txt"
}

# Prints the text of each rule that is not true for this report.
find_broken() {
    jq --raw-output --arg scenario "$scenario" --arg audit "$findings" --argjson limit "$reply_limit" \
        "def rule(ok; text): if ok then empty else text end; $1" "$work/$2.json"
}

write_line() {
    local line
    line=$(jq --raw-output --arg commit "$commit" --arg scenario "$scenario" --arg rate "$rate" \
        --arg audit "$findings" --arg result "$result" '
        def round2: . * 100 | round / 100;
        [(.first_ms / 1000 | todate), $commit, $scenario, $rate, (.reply_p50, .reply_p95, .reply_p99 | round2),
         (.failed / .sent * 1e6 | round / 1e6), .dropped, ((.wait_ms, .warm_up.wait_ms)[] | round2), .backlog,
         $audit, $result]
        | map(tostring) | join(",")' "$work/step.json")
    if [ "$reply_limit" != 200 ]; then
        echo "This line is not stored, because the limit for the replies was changed: $line"
        return
    fi
    echo "$line"
    [ -s "$csv" ] || line=$HEADER$'\n'$line
    echo "$line" >>"$csv"
}
