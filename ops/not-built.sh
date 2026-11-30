#!/usr/bin/env bash
# Lists the placeholders not built yet: every `unimplemented!(` in crates/*/src, with the place
# and the message. Informational only, so it always exits 0.
cd "$(dirname "$0")/.." || exit 0
list="$(grep -rn --include='*.rs' 'unimplemented!(' crates/*/src 2>/dev/null | sort -t: -k1,1 -k2,2n)"
count=0
[[ -n "$list" ]] && count="$(printf '%s\n' "$list" | wc -l | tr -d ' ')"
echo "not built yet ($count):"
[[ -n "$list" ]] || exit 0
printf '%s\n' "$list" | while IFS= read -r line; do
    loc="${line%%:*}"; rest="${line#*:}"; num="${rest%%:*}"; text="${rest#*:}"
    # The message may be on the next line when rustfmt wrapped the macro call.
    if [[ "$text" =~ unimplemented!\(\"([^\"]*)\" ]]; then msg="${BASH_REMATCH[1]}"
    else msg="$(sed -n "$((num + 1))p" "$loc" | sed -E 's/^[[:space:]]*"([^"]*)".*/\1/')"; fi
    echo "$loc:$num  $msg"
done
exit 0
