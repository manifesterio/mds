#!/usr/bin/env bash
# Runs Apache Kafka 3.9.1's own integration tests (core/src/test/scala/integration) against a broker.
#   BOOTSTRAP_SERVERS  the broker (default localhost:19092); the tests get it as EXTERNAL_BOOTSTRAP
#   MODE=allow         (default) run only the classes of the names in tests.allow; any failure, or an
#                      allowed test that reports no result (missing, skipped, crashed), fails the run
#   MODE=ceiling       run only the classes that contain a name of reference.pass; any name in
#                      reference.pass that does not pass fails the run, and passing names outside it are
#                      printed, not failed
#   MODE=reference     run every candidate class and write the passing names, sorted, to reference.pass
#   CLASS_TIMEOUT      seconds allowed for one class (default 900); a class that runs out leaves no result
#   JAVA_HOME          a JDK 17 (default /opt/homebrew/opt/openjdk@17 when that exists)
#   GRADLE_HEAP        heap of the Gradle daemon (default 1g)
# The candidate set is every non-abstract class under core/src/test/scala/integration, minus the classes
# in excluded.txt. A "Class.method" line in excluded.txt keeps the class but never counts that method as
# a pass. Names are "Class.method"; a method passes when every variant that ran passed
# (skipped variants are ignored).
# harness.patch makes the tests use the running broker instead of embedded ones. The source, the
# Gradle caches and the results all live under target/compat/kafka-java. Classes run one at a time,
# each in its own Gradle invocation, so a hang costs one class and not the rest.
set -uo pipefail

KAFKA_VERSION=3.9.1
KAFKA_COMMIT=f745dfdcee2b9851204ddbbcd423626ab87294bc   # the commit the tag points at
BOOTSTRAP_SERVERS="${BOOTSTRAP_SERVERS:-localhost:19092}"
MODE="${MODE:-allow}"
# 900 s: a class of the full run (the slowest takes about 10 minutes) never ran out at this limit; at 360 s one did
CLASS_TIMEOUT="${CLASS_TIMEOUT:-900}"
GRADLE_HEAP="${GRADLE_HEAP:-1g}"
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
WORK="$HERE/../../../target/compat/kafka-java"
mkdir -p "$WORK"
WORK="$(cd "$WORK" && pwd)"
SRC="$WORK/src"

if [[ -z "${JAVA_HOME:-}" && -d /opt/homebrew/opt/openjdk@17 ]]; then
    export JAVA_HOME=/opt/homebrew/opt/openjdk@17
fi
export GRADLE_USER_HOME="$WORK/gradle-home"

if [[ "$MODE" != allow && "$MODE" != ceiling && "$MODE" != reference ]]; then
    echo "MODE must be allow, ceiling or reference" >&2; exit 2
fi

if [[ ! -d "$SRC" ]]; then
    git clone -q --depth 1 --branch "$KAFKA_VERSION" https://github.com/apache/kafka.git "$SRC" || exit 1
fi
if [[ "$(git -C "$SRC" rev-parse HEAD)" != "$KAFKA_COMMIT" ]]; then
    echo "kafka-java: $SRC is not at $KAFKA_VERSION ($KAFKA_COMMIT); remove it" >&2
    exit 1
fi
# apply the harness patch once; refuse a tree where it half applies
if ! git -C "$SRC" apply --check -R "$HERE/harness.patch" 2>/dev/null; then
    git -C "$SRC" apply "$HERE/harness.patch" || { echo "kafka-java: harness.patch does not apply" >&2; exit 1; }
fi

excluded() { grep -Ev '^[[:space:]]*(#|$)' "$HERE/excluded.txt" | awk '{print $1}' | LC_ALL=C sort -u; }
excluded_classes() { excluded | grep -v '\.'; }
excluded_methods() { excluded | grep '\.'; }
allowed() { grep -Ev '^[[:space:]]*(#|$)' "$HERE/tests.allow" | awk '{print $1}' | LC_ALL=C sort -u; }

if [[ "$MODE" == allow ]]; then
    both="$(LC_ALL=C comm -12 <(allowed) <(excluded))"
    if [[ -n "$both" ]]; then echo "tests.allow names that are excluded:" >&2; echo "$both" >&2; exit 1; fi
    missing="$(LC_ALL=C comm -23 <(allowed) <(sed '/^$/d' "$HERE/reference.pass" | LC_ALL=C sort -u))"
    if [[ -n "$missing" ]]; then
        echo "tests.allow names not in reference.pass:" >&2; echo "$missing" >&2; exit 1
    fi
fi

# every non-abstract class in the integration directory
all_classes() {
    local f name
    find "$SRC/core/src/test/scala/integration" -name '*.scala' | sort | while read -r f; do
        name="$(basename "$f" .scala)"
        grep -qE "^(abstract|sealed abstract) class $name\b|^trait $name\b" "$f" && continue
        grep -qE "^(class|object) $name\b" "$f" && echo "$name"
    done
}
every="$(all_classes | LC_ALL=C sort -u)"
bad="$(LC_ALL=C comm -13 <(echo "$every") <(excluded_classes))"
for m in $(excluded_methods); do
    f="$(find "$SRC/core/src/test/scala/integration" -name "${m%%.*}.scala" | head -1)"
    if [[ -z "$f" ]] || ! grep -qE "def ${m#*.}\b" "$f"; then bad="$bad"$'\n'"$m"; fi
done
if [[ -n "${bad//$'\n'/}" ]]; then echo "excluded.txt names no test class or method:" >&2; echo "$bad" >&2; exit 1; fi
all="$(LC_ALL=C comm -23 <(echo "$every") <(excluded_classes))"
ceiling() { sed '/^$/d' "$HERE/reference.pass" | LC_ALL=C sort -u; }
case "$MODE" in
    allow) classes="$(allowed | cut -d. -f1 | LC_ALL=C sort -u)" ;;
    ceiling) classes="$(ceiling | cut -d. -f1 | LC_ALL=C sort -u)" ;;
    *) classes="$all" ;;
esac
echo "kafka-java: $(grep -c . <<<"$classes") candidate classes"

if [[ -z "$classes" ]]; then
    echo "kafka-java $KAFKA_VERSION ($MODE) against $BOOTSTRAP_SERVERS: nothing to run"
    exit 0
fi

GRADLE=("$SRC/gradlew" --max-workers=2 "-Dorg.gradle.jvmargs=-Xmx$GRADLE_HEAP -Xss4m" -PmaxParallelForks=1)
cd "$SRC" || exit 1

start=$SECONDS
"${GRADLE[@]}" -q :core:testClasses >"$WORK/build.log" 2>&1 || {
    echo "kafka-java: build failed, see $WORK/build.log" >&2; "$SRC/gradlew" --stop >/dev/null 2>&1; exit 1; }
echo "kafka-java: build took $((SECONDS - start)) s"

# Prints "Class.method PASS|FAIL|SKIP" for one JUnit XML file.
read_xml() {
    python3 -I - "$1" "$2" <<'PY'
import re, sys
import xml.etree.ElementTree as ET
cls = sys.argv[2]
out = {}
for case in ET.parse(sys.argv[1]).getroot().iter('testcase'):
    method = cls + '.' + re.match(r'"?(\w+)', case.get('name')).group(1)
    if case.find('skipped') is not None:
        state = 'SKIP'
    elif case.find('failure') is not None or case.find('error') is not None:
        state = 'FAIL'
    else:
        state = 'PASS'
    out.setdefault(method, []).append(state)
for method in sorted(out):
    states = out[method]
    print(method, 'FAIL' if 'FAIL' in states else 'PASS' if 'PASS' in states else 'SKIP')
PY
}

export EXTERNAL_BOOTSTRAP="$BOOTSTRAP_SERVERS"
results="$WORK/results.txt"; : >"$results"
mkdir -p "$WORK/logs"
resdir="$SRC/core/build/test-results/test"
start=$SECONDS
for cls in $classes; do
    if ! grep -qxF "$cls" <<<"$all"; then echo "$cls NORESULT" >>"$results"; continue; fi
    rm -rf "$resdir"
    log="$WORK/logs/$cls.log"
    t0=$SECONDS
    "${GRADLE[@]}" -q :core:cleanTest :core:test --tests "*.$cls" >"$log" 2>&1 &
    pid=$!
    while kill -0 "$pid" 2>/dev/null; do
        if (( SECONDS - t0 > CLASS_TIMEOUT )); then kill "$pid" 2>/dev/null; echo "class timeout" >>"$log"; break; fi
        sleep 1
    done
    wait "$pid" 2>/dev/null
    xml="$(find "$resdir" -name "TEST-*.$cls.xml" 2>/dev/null | head -1)"
    if [[ -n "$xml" ]]; then
        cp "$xml" "$WORK/logs/$cls.xml"
        read_xml "$xml" "$cls" >>"$results"
    else
        echo "$cls NORESULT" >>"$results"
    fi
    echo "$cls: $(grep -c "^$cls\." "$results") methods, $((SECONDS - t0)) s (total $((SECONDS - start)) s)"
done
"$SRC/gradlew" --stop >/dev/null 2>&1

# an excluded method is never a pass, and not a failure either
for m in $(excluded_methods); do sed -i.bak -E "s/^$m (PASS|FAIL)\$/$m EXCLUDED/" "$results"; done; rm -f "$results.bak"
passed=$(grep -c ' PASS$' "$results"); failed=$(grep -c ' FAIL$' "$results")
skipped=$(grep -c ' SKIP$' "$results"); noresult=$(grep -c ' NORESULT$' "$results")
if [[ "$MODE" == reference ]]; then
    grep ' PASS$' "$results" | awk '{print $1}' | LC_ALL=C sort >"$HERE/reference.pass"
    echo "skipped: $skipped"
    echo "kafka-java $KAFKA_VERSION ($MODE) against $BOOTSTRAP_SERVERS: passed $passed, failed $failed, no result $noresult (classes)"
    exit 0
fi

# allow and ceiling modes: every allowed (ceiling) name must have passed
wanted() { if [[ "$MODE" == ceiling ]]; then ceiling; else allowed; fi; }
if [[ "$MODE" == ceiling ]]; then
    extra="$(grep ' PASS$' "$results" | awk '{print $1}' | LC_ALL=C sort -u | LC_ALL=C comm -23 - <(wanted))"
    [[ -n "$extra" ]] && echo "passing outside the ceiling: $(tr '\n' ' ' <<<"$extra")"
fi
bad=0
for name in $(wanted); do
    grep -qxF "$name PASS" "$results" || { echo "not passing: $name" >&2; bad=1; }
done
echo "kafka-java $KAFKA_VERSION ($MODE) against $BOOTSTRAP_SERVERS: passed $passed, failed $failed, no result $noresult (classes)"
exit "$bad"
