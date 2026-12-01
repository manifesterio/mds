#!/usr/bin/env bash
# Lists the placeholders not built yet in pulicat/*/src, kafka/**/src and bin/*/src, with the place and the message. Two kinds:
#   `unimplemented!(` panics; it marks a call nothing makes yet.
#   `not_built(` logs and the caller answers unavailable; it marks a path a running server can
#   reach. The helper's own definition (`fn not_built`) is not listed.
# Informational only, so it always exits 0.
cd "$(dirname "$0")/.." || exit 0
list="$(find pulicat kafka bin -path '*/src/*' -name '*.rs' -print0 2>/dev/null \
    | xargs -0 grep -nE 'unimplemented!\(|not_built\(' 2>/dev/null \
    | grep -v 'fn not_built' | sort -t: -k1,1 -k2,2n)"
count=0
[[ -n "$list" ]] && count="$(printf '%s\n' "$list" | wc -l | tr -d ' ')"
echo "not built yet ($count):"
[[ -n "$list" ]] || exit 0
printf '%s\n' "$list" | while IFS= read -r line; do
    loc="${line%%:*}"; rest="${line#*:}"; num="${rest%%:*}"; text="${rest#*:}"
    # The message may be on the next line when rustfmt wrapped the call.
    if [[ "$text" =~ (unimplemented!|not_built)\(\"([^\"]*)\" ]]; then msg="${BASH_REMATCH[2]}"
    else msg="$(sed -n "$((num + 1))p" "$loc" | sed -E 's/^[[:space:]]*"([^"]*)".*/\1/')"; fi
    echo "$loc:$num  $msg"
done
exit 0
