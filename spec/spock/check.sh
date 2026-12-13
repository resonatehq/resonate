#!/bin/sh
set -eu
cd "$(dirname "$0")"
spock check Abstract.spock --no-por
for suffix in '' _view; do
    spock trace Abstract.spock lease.jsonl --model "workers$suffix"
    spock trace Abstract.spock callback.jsonl --model "awaits$suffix"
    spock trace Abstract.spock schedule.jsonl --model "schedules$suffix"
    # Reporting success for the old holder must diverge, not merely fail to parse.
    result=0
    sed 's/"status":409/"status":200/' lease.jsonl |
        spock trace Abstract.spock - --model "workers$suffix" >/dev/null 2>&1 || result=$?
    if [ "$result" -ne 14 ]; then
        echo "Expected stale fulfillment to diverge (14), got $result" >&2
        exit 1
    fi
done

spock check Concurrent.spock --no-por
expect_divergence() {
    result=0
    spock trace Concurrent.spock - --model "$model" >/dev/null 2>&1 || result=$?
    if [ "$result" -ne 14 ]; then
        echo "$model: expected $1 to diverge (14), got $result" >&2
        exit 1
    fi
}
for model in concurrent concurrent_view; do
    for case in overlap pending delayed deadline; do
        spock trace Concurrent.spock "histories/$case.jsonl" --model "$model"
    done
    expect_divergence nonoverlap < histories/nonoverlap.jsonl
    sed 's/"Conflict"/{"Granted":1}/' histories/overlap.jsonl | expect_divergence double-grant
    sed 's/\[1,1,{"Granted"/[1,0,{"Granted"/' histories/overlap.jsonl | expect_divergence wrong-participant
    sed 's/"TimedOut"/"Pending"/' histories/deadline.jsonl | expect_divergence expired-read
    sed 's/"Granted":1/"Granted":2/' histories/delayed.jsonl | expect_divergence rewritten-reply
done
