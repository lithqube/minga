#!/bin/sh
# check-apply-rules-gate.sh — CI gate for ADR 0009 §2, filed as #243.
#
# Fails when a change alters an apply refusal in minga-state without changing
# the value of `APPLY_RULES_VERSION` in codec.rs. A refusal change is:
#   - an added or removed `StateResponse::Conflict`/`Error`/`NotFound` arm or
#     `rule_in_force` gate outside the test modules, or
#   - any non-comment code change inside `published_port_conflict`, whose
#     whole body is one refusal rule (this is how #210 loosened it ungated).
# A loosening (a removed refusal) is caught the same way: that is the rc.1 bug.
#
# Usage: check-apply-rules-gate.sh [base-ref] [head-ref]
#   base-ref  defaults to origin/main; compared as a three-dot merge-base diff
#   head-ref  defaults to HEAD
#
# Escape hatch: a commit in base..head whose message contains
# "apply-rules: exempt" (with the reason in the message) skips the gate.

set -eu

base="${1:-origin/main}"
head_ref="${2:-HEAD}"

state_files="crates/minga-state/src/state_machine.rs crates/minga-state/src/types.rs crates/minga-state/src/apply_rules.rs"

if git log --format=%B "$base..$head_ref" | grep -qi "apply-rules: exempt"; then
    echo "apply-rules gate: skipped, explicit exemption in a commit message"
    exit 0
fi

# Refusal changes in non-test apply code, from the three-dot diff. The hunk
# header's function context ("@@ ... @@ fn name") says where each hunk sits;
# hunks inside `mod tests` are ignored.
# shellcheck disable=SC2086  # $state_files is a word-split list of paths on purpose
refusals=$(git diff --unified=0 "$base...$head_ref" -- $state_files | awk '
    /^\+\+\+ b\// { file = substr($0, 7); next }
    /^@@/ {
        hdr = $0
        rest = hdr
        sub(/^@@ [^@]*@@/, "", rest)
        gsub(/^[ \t]+/, "", rest)
        fnname = rest
        match(hdr, /\-[0-9]+(,[0-9]+)?/)
        opart = substr(hdr, RSTART + 1, RLENGTH - 1); split(opart, b, ",")
        ostart = b[1] + 0
        match(hdr, /\+[0-9]+(,[0-9]+)?/)
        npart = substr(hdr, RSTART + 1, RLENGTH - 1); split(npart, a, ",")
        nstart = a[1] + 0
        ai = 0; ri = 0
        intest = (fnname ~ /mod tests|cfg\(test\)/)
        next
    }
    /^\+/ && !/^\+\+\+/ {
        ai++
        content = substr($0, 2)
        if (!intest && (content ~ /StateResponse::(Conflict|Error|NotFound)|rule_in_force/ ||
            (fnname ~ /published_port_conflict/ && content !~ /^[ \t]*\/\//))) {
            print file ":" (nstart + ai - 1) " (added, in " fnname "): " content
        }
        next
    }
    /^-/ && !/^---/ {
        ri++
        content = substr($0, 2)
        if (!intest && (content ~ /StateResponse::(Conflict|Error|NotFound)|rule_in_force/ ||
            (fnname ~ /published_port_conflict/ && content !~ /^[ \t]*\/\//))) {
            print file ":" (ostart + ri - 1) " (removed, in " fnname "): " content
        }
        next
    }
')

# Did APPLY_RULES_VERSION change value?
level_lines=$(git diff "$base...$head_ref" -- crates/minga-state/src/codec.rs |
    grep -E '^[+-]pub const APPLY_RULES_VERSION' | grep -vE '^[+-][+-]' || true)
old_level=$(printf '%s\n' "$level_lines" | sed -n 's/^-pub const APPLY_RULES_VERSION: u32 = \([0-9][0-9]*\).*/\1/p')
new_level=$(printf '%s\n' "$level_lines" | sed -n 's/^+pub const APPLY_RULES_VERSION: u32 = \([0-9][0-9]*\).*/\1/p')

if [ -n "$refusals" ] && [ "$old_level" = "$new_level" ]; then
    echo "::error::apply refusal changed without bumping APPLY_RULES_VERSION in crates/minga-state/src/codec.rs (ADR 0009 §2, #243)"
    echo "Changed refusal lines:"
    printf '%s\n' "$refusals"
    echo "Gate the change on the next level (rule_in_force + APPLY_RULES_VERSION bump + a replay test),"
    echo "or, if no supported build's replay result can change, say so in a commit message containing"
    echo "\"apply-rules: exempt\" with the reason."
    exit 1
fi

echo "apply-rules gate: ok (APPLY_RULES_VERSION ${old_level:-?} -> ${new_level:-?})"
