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
