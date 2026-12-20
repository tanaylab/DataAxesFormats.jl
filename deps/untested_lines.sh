#!/bin/bash
set -e -o pipefail
if ! compgen -G "*/*.cov" > /dev/null; then
    echo "ERROR: no coverage files; run the tests first"
    exit 1
fi
if [ ! -f deps/code_lines_table.log ]; then
    echo "ERROR: no code lines table; run deps/code_lines.sh first"
    exit 1
fi
# The count of a line is a number if the tests compiled it, `N` if it is code which they never compiled (from the code
# lines table), and `-` if it isn't code. A number beats `N`, which beats `-`.
#
# The files in `vendored` are copied from another project, which tests them. A copy can't hold annotations.
shopt -s extglob
# shellcheck disable=SC2016
{
    grep -H -n -e '.' -- !(vendored)/*.cov
    cat deps/code_lines_table.log
    # A source file without any coverage file had none of its code compiled. The code lines table gives its code lines.
    for source in src/*.jl; do
        if ! compgen -G "$source.*.cov" > /dev/null; then
            awk -v source="$source" '{ printf "%s.0.cov:%d:        - %s\n", source, NR, $0 }' "$source"
        fi
    done
} \
| sed 's/\.[0-9][0-9]*\.cov:\([0-9][0-9]*\): [ ]*\([^ ]*\) /`\1`\2`/' \
| sort -t '`' -k '1,1' -k '2n,2' \
| awk -F '`' '
    BEGIN {
        OFS = "`"
        prev_file = ""
        prev_line = -1
        prev_count = "-"
        prev_text = ""
        prev_is_code = 0
    }
    {
        next_file = $1
        next_line = $2
        next_count = $3
        next_text = $4
        # Only the code lines table gives the count `N`.
        next_is_code = next_count == "N"
        if (next_file == prev_file && next_line == prev_line) {
            prev_is_code = prev_is_code || next_is_code
            if (next_count != "-") {
                if (prev_count == "-" || prev_count == "N") {
                    prev_count = next_count
                } else if (next_count != "N") {
                    prev_count += next_count
                }
            }
        } else {
            if (prev_file != "") {
                print prev_file, prev_line, prev_count, prev_text, prev_is_code
            }
            prev_file = next_file
            prev_line = next_line
            prev_count = next_count
            prev_text = next_text
            prev_is_code = next_is_code
        }
    }
    END {
        if (prev_file != "") {
            print prev_file, prev_line, prev_count, prev_text, prev_is_code
        }
    }
' \
| awk -F '`' '
    BEGIN {
        state = 0
        # state 0: Outside a function
        # state 1: Function declaration
        # state 2: Function body
        # state 3: Comment
        # `func_directive` carries the function-level marker (if any) from the signature line to body
        # lines: "" = no directive, "untested" (`# UNTESTED` or `# NOT COMPILED`) = body lines whose $3 is
        # "0" or "N" are suppressed, "flaky" = body lines get `# FLAKY TESTED` appended, "seems" = body
        # lines get `# ONLY SEEMS UNTESTED` appended.
        func_directive = ""
        OFS = "`"
        # Buffer of lines from the `function` keyword through the first body line with a determinate count.
        # `buf_count > 0` means we are pending a body-coverage verdict; the buffered signature line is
        # `buf[1]` and its `$3` will be patched to `-` (covered, no-directive) or kept at "0" (uncovered)
        # when the first executable body line arrives.
        buf_count = 0
    }
    function detect_directive(text) {
        if (tolower(text) ~ /# flaky tested/) return "flaky"
        if (tolower(text) ~ /# only seems untested/) return "seems"
        if (tolower(text) ~ /# untested|# not compiled/) return "untested"
        return ""
    }
    function flush_buf(   i) {
        for (i = 1; i <= buf_count; i++) {
            print buf[i]
        }
        buf_count = 0
    }
    function set_buf_signature_count(count,   parts) {
        split(buf[1], parts, "`")
        buf[1] = parts[1] OFS parts[2] OFS count OFS parts[4] OFS parts[5]
    }
    function buf_has_assert_false(   i, parts) {
        for (i = 2; i <= buf_count; i++) {
            split(buf[i], parts, "`")
            if (tolower(parts[4]) ~ /@assert false/) {
                return 1
            }
        }
        return 0
    }
    # The `"""` on a line pair up with each other, so a string which opens and closes on the same line
    # (a JSON literal, say) leaves the state as it was. Only an odd count crosses a docstring boundary.
    (state == 0 || state == 3) && $4 ~ /"""/ {
        if ((split($4, docstring_parts, /"""/) - 1) % 2 == 1) {
            state = 3 - state
        }
    }
    state == 0 && $4 ~ /^[@A-Z][A-Za-z0-9:{}, ()]* =/ && $3 == "-" { $3 = "0" }
    # A function still buffered at its `end` had no executable body line, so it was never called. It is
    # reported at its signature, unless it is a deliberate `@assert false` stub.
    state == 2 && $4 ~ /^end/ {
        state = 0
        if (buf_count > 0) {
            if (detect_directive(buf[1]) == "" && buf_has_assert_false()) {
                set_buf_signature_count("-")
            }
            flush_buf()
        }
        func_directive = ""
    }
    # A signature starts with `function`, possibly after macros (`@logged ...`, `Base.@nospecializeinfer ...`), or after
    # the `)` which closes a multi-line macro argument (the contract of a `@computation`). A one-line `function ... end`
    # is not a signature. Its line ends with the `end`, and the line of a name such as `end_data_write_lock` does not.
    state != 3 && ($3 != "-" && $3 != "0" && $3 != "N") && $4 ~ /^([A-Za-z0-9_.]*@.* |\).* )?[ ]*function / &&
    $4 !~ /^([A-Za-z0-9_.]*@.* )?function.* end([ ]*#.*)?$/ {
        if (buf_count > 0) { flush_buf() }
        state = 1; func_directive = detect_directive($0)
    }
    state != 3 && ($3 == "-" || $3 == "0" || $3 == "N") && $4 ~ /^([A-Za-z0-9_.]*@.* |\).* )?[ ]*function / &&
    $4 !~ /^([A-Za-z0-9_.]*@.* )?function.* end([ ]*#.*)?$/ {
        if (buf_count > 0) { flush_buf() }
        # Tentatively treat as uncovered (forces `$3="0"` so an unmarked uncov function gets reported
        # at the signature line). The buffer decision below revises this if the body turns out to be
        # covered or the signature carries a FLAKY/SEEMS marker.
        state = 1; func_directive = "untested"; $3 = "0"
        # Buffer the signature. The first executable body line will decide whether the signature line
        # is reclassified to `-` (covered, no directive) or kept at "0" (uncovered). If the body has no
        # executable line at all (as in a `@computation` which never ran), the signature stays "0".
        buf_count = 1
        buf[1] = $0
        if ($4 ~ /)::|)$/) {
            # Single-line signature. The body starts on the next line.
            state = 2
        }
        next
    }
    state == 1 && $4 ~ /)::|)$/ {
        state = 2
        # Single-line `function foo(args)::T`: the signature itself is non-executable in Julia
        # coverage (the count goes to body lines). Mark the signature `-` to avoid a
        # false-positive untested report; the body lines determine actual coverage status.
        #
        # Unless it carries a marker of its own, which is how a whole function is marked instead of
        # each of its lines. Blanking it would make that marker look like it had nothing to mark.
        if ($4 ~ /^([A-Za-z0-9_.]*@.* |\).* )?[ ]*function / && detect_directive($0) == "") {
            $3 = "-"
        }
    }
    # While pending a body-coverage verdict, buffer signature continuation + non-executable body lines.
    # On the first executable body line, patch the buffered signature accordingly and flush. This runs
    # BEFORE the `func_directive == "untested"` suppression rule so the buffer decision sees the
    # original `$3` of the line.
    buf_count > 0 {
        if (state == 1 || $3 == "-") {
            buf_count += 1
            buf[buf_count] = $0
            next
        }
        # First executable body line. Resolve the function-level directive: a signature marker
        # (`# FLAKY TESTED` / `# ONLY SEEMS UNTESTED` / `# UNTESTED`) wins; otherwise body coverage
        # decides.
        sig_directive = detect_directive(buf[1])
        if ($3 == "N") {
            # The tests never compiled the function, so its signature needs `# NOT COMPILED`.
            set_buf_signature_count("N")
        }
        if (sig_directive != "") {
            func_directive = sig_directive
        } else if (state == 2 && $3 != "0" && $3 != "N") {
            # Body line has a positive count, so the function is covered; signature was a multi-line form
            # that Julia coverage attributed counts to the body. Reclassify the signature as
            # non-executable so the script does not mis-report it as untested.
            set_buf_signature_count("-")
            func_directive = ""
        } else if (state == 2 && (tolower($4) ~ /@assert false/ || detect_directive($0) != "")) {
            # Body line is uncovered but accounts for itself (an `@assert false`, or a marker of its own).
            # The signature has nothing left to report.
            set_buf_signature_count("-")
            func_directive = ""
        }
        # else: state == 2 && $3 is "0" or "N" and no marker - keep `func_directive = "untested"`.
        flush_buf()
    }
    # Suppress executable-but-uncovered body lines inside an uncovered function. Lines with a
    # positive count (covered) are NOT suppressed - this matters for single-line `function ... )::T`
    # declarations, where Julia coverage attributes the count to body lines, not the signature.
    #
    # A line carrying a marker of its own is left alone, so that the signature which marked the whole
    # function - the reason the rest of it is being suppressed - is not suppressed by its own doing
    # and then reported as a marker with nothing to mark.
    state > 0 && func_directive == "untested" && ($3 == "0" || $3 == "N") && detect_directive($0) == "" {
        $3 = "-"
    }
    # Function-level FLAKY / ONLY SEEMS UNTESTED propagate to code lines of the body that lack their own
    # marker so the final pass classifies them the same way as the signature.
    state == 2 && func_directive == "flaky" && $3 != "-" && detect_directive($0) == "" {
        $4 = $4 "  # FLAKY TESTED"
    }
    state == 2 && func_directive == "seems" && $3 != "-" && detect_directive($0) == "" {
        $4 = $4 "  # ONLY SEEMS UNTESTED"
    }
    # Outside a `function ... end` block, a line without a count is code only if it is a line of a method, as in a
    # one-line method `f(x) = ...`. The other lines there, such as top-level statements which ran when the package was
    # compiled, are not counted by the tests.
    state != 2 && state != 1 && ($3 == "0" || $3 == "N") && $5 != 1 { $3 = "-" }
    { print }
' \
| awk -F '`' '
BEGIN {
    OFS = ":"
    untested = 0
    not_compiled = 0
    tested = 0
    wrong_untested = 0
    wrong_not_compiled = 0
    ok_untested = 0
    ok_not_compiled = 0
    ok_tested = 0
    useless_untested = 0
    useless_seems_untested = 0
    flaky_tested = 0
}
{
    text = tolower($4)
    is_untested = text ~ /# untested/
    is_not_compiled = text ~ /# not compiled/
    is_seems_untested = text ~ /# only seems untested/
    # A stub is an `@assert false`, a lone `end`, or a one-line method with an empty body, which gives a generic
    # function its documentation (`function f(::T)::T end`).
    is_empty_method = text ~ /^([a-z0-9_.]*@.* )?[ ]*function [^#]*\)(::[^#]*)? end([ ]*#.*)?$/
    is_stub = is_empty_method || text ~ /@assert false([ ]*#.*)?$|^[ ]*end([ ]*#.*)?$/
}
text ~ /# flaky tested/ { flaky_tested += 1; next }
$3 == "-" {
    if (is_untested || is_not_compiled || is_seems_untested) {
        print $1, $2, " ! " $4
        useless_untested += 1
    }
    next
}
$3 == "N" {
    if (is_stub || is_not_compiled || is_seems_untested) {
        ok_not_compiled += 1
    } else if (is_untested) {
        print $1, $2, " N " $4
        wrong_untested += 1
    } else {
        print $1, $2, " n " $4
        not_compiled += 1
    }
    next
}
$3 == 0 {
    if (is_stub || is_untested || is_seems_untested) {
        ok_untested += 1
    } else if (is_not_compiled) {
        print $1, $2, " C " $4
        wrong_not_compiled += 1
    } else {
        print $1, $2, " - " $4
        untested += 1
    }
    next
}
{
    ok_tested += 1
    if (is_untested || is_not_compiled) {
        print $1, $2, " + " $4
        tested += 1
    } else if (is_seems_untested) {
        print $1, $2, " ! " $4
        useless_seems_untested += 1
    }
}
END {
    ok_total = ok_untested + ok_not_compiled + ok_tested + flaky_tested
    printf("%s (%.1f%%) tested, %s (%.1f%%) untested, %s (%.1f%%) not compiled, %s (%.1f%%) flaky\n",
           ok_tested, ok_tested * 100.0 / ok_total,
           ok_untested, ok_untested * 100.0 / ok_total,
           ok_not_compiled, ok_not_compiled * 100.0 / ok_total,
           flaky_tested, flaky_tested * 100.0 / ok_total)

    if (useless_untested > 0) {
        printf("ERROR: %s non-code lines with an \"untested\" or \"not compiled\" annotation\n", useless_untested)
    }
    if (useless_seems_untested > 0) {
        printf("ERROR: %s tested lines with a \"seems untested\" annotation\n", useless_seems_untested)
    }
    if (untested > 0) {
        printf("ERROR: %s untested lines without an \"untested\" annotation\n", untested)
    }
    if (not_compiled > 0) {
        printf("ERROR: %s not compiled lines without a \"not compiled\" annotation\n", not_compiled)
    }
    if (wrong_untested > 0) {
        printf("ERROR: %s not compiled lines with an \"untested\" annotation\n", wrong_untested)
    }
    if (wrong_not_compiled > 0) {
        printf("ERROR: %s compiled untested lines with a \"not compiled\" annotation\n", wrong_not_compiled)
    }
    if (tested > 0) {
        printf("ERROR: %s tested lines with an \"untested\" or \"not compiled\" annotation\n", tested)
    }

    errors = useless_untested + useless_seems_untested + untested + not_compiled
    errors += wrong_untested + wrong_not_compiled + tested
    if (errors > 0) {
        exit(1)
    }
}
'
