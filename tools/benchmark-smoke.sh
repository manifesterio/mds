#!/usr/bin/env bash
# Runs the OpenMessaging Benchmark for four minutes against the running system of deploy/compose.yaml,
# with the workload of deploy/benchmark/smoke.yaml. Start the system first:
#   podman compose -f deploy/compose.yaml up -d --build
#   tools/benchmark-smoke.sh
# The records stay in the system until it is stopped with `down -v`.
# For a system started with deploy/compose.tls.yaml, run `TLS=1 tools/benchmark-smoke.sh`.
# Results: $OUT (default target/benchmark/<time>), with the benchmark's result (smoke.json) and its
# log (benchmark-worker.log).
# Exits with code 1 when there is no result, a write failed, or less than 90% of the workload's rate
# was written or read.
# Uses podman, or docker with ENGINE=docker. Needs python3.
set -euo pipefail

cd "$(dirname "$0")/.."
engine="${ENGINE:-podman}"
if ! "$engine" container inspect mds-broker >/dev/null 2>&1; then
    echo "benchmark-smoke: no broker; start the system first, as the top of this file says" >&2
    exit 1
fi
driver=driver.yaml
trust=()
if [[ "${TLS:-}" == 1 ]]; then
    if [[ ! -s target/tls/cert.pem ]]; then
        echo "benchmark-smoke: no certificate; start the system with TLS, as deploy/compose.tls.yaml says" >&2
        exit 1
    fi
    driver=driver-tls.yaml
    trust=(-v "$PWD/target/tls/cert.pem:/tls/cert.pem:ro,z")
fi
out="${OUT:-target/benchmark/$(date +%Y%m%d-%H%M%S)}"
mkdir -p "$out"
out="$(cd "$out" && pwd)"
: >"$out/smoke.json" # so that the result of an earlier run is never taken for this one's

"$engine" build -t localhost/mds-benchmark:local -f deploy/benchmark/Containerfile deploy/benchmark

for _ in $(seq 120); do
    if grep -q 'registered; serving' <("$engine" logs mds-broker 2>&1); then serving=yes; break; fi
    sleep 1
done
if [[ -z "${serving:-}" ]]; then
    echo "benchmark-smoke: the broker does not serve; its last lines:" >&2
    "$engine" logs --tail 20 mds-broker >&2 || true
    exit 1
fi

# The benchmark shares the broker's network, so that localhost:9092 is the broker for it too. It
# exits with code 0 when it fails, so its result file is what counts. It tries for ever to create its
# topic, hence the time limit.
"$engine" run --rm --network container:mds-broker --memory 1g \
    -v "$PWD/deploy/benchmark:/config:ro,z" -v "$out:/results:z" ${trust[@]+"${trust[@]}"} \
    localhost/mds-benchmark:local \
    timeout 600 java -Xmx512m io.openmessaging.benchmark.Benchmark \
    --drivers "/config/$driver" --output smoke.json /config/smoke.yaml || true
echo "results: $out"
if [[ ! -s "$out/smoke.json" ]]; then
    echo "benchmark-smoke: the benchmark wrote no result; see $out/benchmark-worker.log" >&2
    exit 1
fi

python3 -I - "$out/smoke.json" deploy/benchmark/smoke.yaml <<'PY'
import json, re, sys
r = json.load(open(sys.argv[1]))
wanted = int(re.search(r"^producerRate: (\d+)", open(sys.argv[2]).read(), re.M)[1])
mean = lambda rates: sum(rates) / len(rates)
written, read, failed = (mean(r[k]) for k in ("publishRate", "consumeRate", "publishErrorRate"))
print(f"written {written:.0f}/s of {wanted}, read {read:.0f}/s, failed writes {failed:.1f}/s")
for what, key in ("write", "aggregatedPublishLatency"), ("write to read", "aggregatedEndToEndLatency"):
    avg, p50, p99, p999, top = (r[key + k] for k in ("Avg", "50pct", "99pct", "999pct", "Max"))
    print(f"{what}: average {avg:.0f} ms, p50 {p50:.0f}, p99 {p99:.0f}, p99.9 {p999:.0f}, max {top:.0f}")
sys.exit(1 if failed > 0 or min(written, read) < 0.9 * wanted else 0)
PY
