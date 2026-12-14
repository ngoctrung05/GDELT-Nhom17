#!/usr/bin/env bash
# Stream a Job's logs until it finishes; exit 0 on success, 1 on failure.
#   k8s/bin/wait-job.sh <job name> [--quiet]
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
NAME=${1:?job name}; QUIET=${2:-}
kc wait --for=condition=Ready pod -l "job-name=$NAME" --timeout=15m >/dev/null 2>&1 \
  || kc wait --for=jsonpath='{.status.phase}'=Succeeded pod -l "job-name=$NAME" --timeout=1s >/dev/null 2>&1 \
  || true
if [[ "$QUIET" != "--quiet" ]]; then
  # Spark's own INFO lines are noisy; keep the job's output and warnings.
  kc logs -f "job/$NAME" 2>&1 | grep -v -E '^[0-9]{2}/[0-9]{2}/[0-9]{2} [0-9:]+ INFO ' || true
fi
while true; do
  s=$(kc get job "$NAME" -o jsonpath='{.status.succeeded}{"/"}{.status.failed}{"/"}{.status.active}')
  succ=${s%%/*}; rest=${s#*/}; fail=${rest%%/*}; active=${rest#*/}
  if [[ "${succ:-0}" -ge 1 ]]; then log "Job $NAME succeeded"; exit 0; fi
  limit=$(kc get job "$NAME" -o jsonpath='{.spec.backoffLimit}')
  if [[ -z "$active" && "${fail:-0}" -gt "${limit:-0}" ]]; then
    log "Job $NAME FAILED — kubectl -n $NAMESPACE logs job/$NAME"; exit 1
  fi
  sleep 5
done
