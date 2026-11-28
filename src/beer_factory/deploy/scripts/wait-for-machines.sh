#!/bin/sh
# A controller is ready once its Kafka consumer has a partition assignment.
set -eu

groups="mashing-0 lautering-0 boiling-0 whirlpooling-0 filtering-0"
tank=0
while [ "$tank" -lt 24 ]; do
  groups="$groups fermentation_maturation-$tank"
  tank=$((tank + 1))
done

set -- --bootstrap-server kafka:9093 --describe --members
for group in $groups; do
  set -- "$@" --group "$group"
done

while :; do
  if /opt/kafka/bin/kafka-consumer-groups.sh "$@" > /tmp/machine-members.txt 2>&1; then
    ready=true
    for group in $groups; do
      if ! awk -v group="$group" '
        $1 == group && $NF + 0 > 0 { assigned = 1 }
        END { exit !assigned }
      ' /tmp/machine-members.txt; then
        echo "Waiting for machine consumer $group..."
        ready=false
      fi
    done
    if [ "$ready" = true ]; then
      echo "All 29 machine consumers have Kafka partition assignments."
      exit 0
    fi
  else
    echo "Waiting for machine consumer groups..."
  fi
  sleep 2
done
