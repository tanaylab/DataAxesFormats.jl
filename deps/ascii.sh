#!/bin/bash
set -e -o pipefail
# Check the tracked text files of `src`, `test` and `docs/src`, and the top-level `.md` files. A file which the
# package's `.gitattributes` marks `linguist-generated` isn't checked.
git grep -I --name-only -e '' -- src test docs/src ':(glob)*.md' \
    | git check-attr --stdin linguist-generated \
    | sed -n 's/: linguist-generated: \(unspecified\|unset\|false\)$//p' \
    | python3 deps/ascii.py
