#!/bin/bash
# EXPERIMENT: Restart the simulated email sender after rejection and a lost reply.
# EXPECTED: One message per changed report, in commit order, with the original
# changes and a link to the latest verified status. No sends on a settled tick.
set -eo pipefail
source check.sh
source monitor-ingest.sh

echo "=== Experiment: grouped alert email and retry ==="
setup_alerts

notify() {
    RUST_LOG=error pre-commit-fixture notify "${1}000000" /tmp/mail "$2"
}

unavailable() {
    local rc=0
    notify "$1" "$2" > /tmp/attempt 2>&1 || rc=$?
    cat /tmp/attempt
    check "[ $rc -ne 0 ]" "delivery failure reported: $3"
    check_contains /tmp/attempt "diagnostic identifies the pending operation" "$3"
}

pond copy host:///tmp/low.parquet /chlorine.parquet
reading 1699999880 0.25
notify 1700000000 ok > /tmp/initial
first=$(jq -er .transaction_sequence /tmp/initial)
check_contains "/tmp/mail/inbox/$first.json" "first email includes chlorine" "chlorine alarm opened"
check_contains "/tmp/mail/inbox/$first.json" "same email includes pressure" "pressure alarm opened"
cp /tmp/mail/progress.json /tmp/ack

pond copy host:///tmp/invalid.parquet /chlorine.parquet
reading 1699999940 1.75
unavailable 1700000000 offline "simulated email unavailable"
mixed=$(jq -er .transaction_sequence /tmp/mail/public/status.json)
check 'jq -e ".checks[0].monitor_failed and .checks[0].condition_active and .checks[1].reading.latest_value == 1.75" /tmp/mail/public/status.json' \
    "latest status distinguishes failed monitoring from the open alarm"
check 'cmp /tmp/ack /tmp/mail/progress.json' "rejection left the previous acknowledgment intact"
pond cat /ingest/water.json > /tmp/ingested
check 'cmp /tmp/station/water.json /tmp/ingested' "sender outage did not undo the ingest"

pond copy host:///tmp/low.parquet /chlorine.parquet
unavailable 1700000010 offline "unavailable for group $mixed"
repaired=$(jq -er .transaction_sequence /tmp/mail/public/status.json)
check 'cmp /tmp/ack /tmp/mail/progress.json' "the newer change did not skip the first pending group"
check 'jq -se "length == 1" /tmp/mail/inbox/*.json' "no new mail was accepted during the outage"

pond tlog show > /tmp/before-retry
unavailable 1700000020 lost-reply "lost reply after accepting group $mixed"
check 'cmp /tmp/ack /tmp/mail/progress.json' "an uncertain send does not advance progress"
check_contains "/tmp/mail/inbox/$mixed.json" "one group reports monitor failure" "chlorine monitor failed"
check_contains "/tmp/mail/inbox/$mixed.json" "the same group reports recovery" "pressure recovered"
check_contains "/tmp/mail/inbox/$mixed.json" "delayed email retains the original time" "Evaluated: 2023-11-14T22:13:20Z"
check_contains "/tmp/mail/inbox/$mixed.json" "email links to the replaceable status" "file:///tmp/mail/public/status.json"
check_not_contains "/tmp/mail/inbox/$mixed.json" "local diagnostics stay private" "non-finite"
check 'jq -e "(.checks[0].monitor_failed | not) and .checks[0].condition_active" /tmp/mail/public/status.json' \
    "sending an old change did not republish an old failure"

unavailable 1700000030 offline "unavailable for group $repaired"
confirmed=$(jq -er .last_sent /tmp/mail/progress.json)
check "[ $confirmed -eq $mixed ]" "receipt reconciled without resending before the next failure"
notify 1700000040 ok > /tmp/retry
check 'jq -e ".committed == false" /tmp/retry' "a quiet tick delivered the backlog"
check_contains "/tmp/mail/inbox/$repaired.json" "second group reports a working monitor" "chlorine monitor recovered"
check_not_contains "/tmp/mail/inbox/$repaired.json" "physical alarm is still open" "chlorine recovered"
pond tlog show > /tmp/after-retry
check 'cmp /tmp/before-retry /tmp/after-retry' "delivery progress caused no pond commits"

pond copy host:///tmp/normal.parquet /chlorine.parquet
unavailable 1700000300 stale-status "published status did not match"
check 'jq -se "length == 3" /tmp/mail/inbox/*.json' "a stale status prevented the new email"
notify 1700000300 ok > /tmp/normal
normal=$(jq -er .last_sent /tmp/mail/progress.json)
check_contains "/tmp/mail/inbox/$normal.json" "physical recovery gets its own email" "chlorine recovered"
check 'jq -e "(.checks[0].condition_active | not) and .checks[0].reading.latest_value == 1.25" /tmp/mail/public/status.json' \
    "the same link serves the recovered condition"
cp /tmp/mail/public/status.json /tmp/current
notify 1700000310 offline > /tmp/settled
check 'cmp /tmp/current /tmp/mail/public/status.json' "settled tick did not republish"
check 'jq -se "length == 4" /tmp/mail/inbox/*.json' "four changed reports produced four emails"
check_finish
