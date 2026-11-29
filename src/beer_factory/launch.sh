#!/bin/sh
cd /Users/vera_k/Documents/GitHub/Advanced-Software-Architecture-Group4/src/beer_factory
set -a; . ./deploy/config/simulation.env; set +a
mkdir -p bg

# port-forwards that restart themselves if they drop
for spec in "rabbitmq 15672:15672 1883:1883 5672:5672" "kafka 9092:9092" "redis 6379:6379"; do
  set -- $spec; svc=$1; shift
  nohup sh -c "while true; do kubectl -n beer-factory port-forward service/$svc $*; sleep 1; done" \
    > bg/pf-$svc.log 2>&1 &
done
sleep 5

# runner: up to 3 passes, restarting the machines between passes so failed runs are retried cleanly
nohup caffeinate -ims sh -c '
for pass in 1 2 3; do
  python run_experiments.py
  kubectl -n beer-factory rollout restart deployment -l app.kubernetes.io/component=machine
  kubectl -n beer-factory rollout restart statefulset/fermentation-maturation
  kubectl -n beer-factory wait --for=condition=Available deployment -l app.kubernetes.io/component=machine --timeout=600s
  kubectl -n beer-factory rollout status statefulset/fermentation-maturation --timeout=600s
done
' > bg/runner.log 2>&1 &
echo "started"