#!/bin/bash
set -e -o pipefail
# List the tracked text files of `src`, `test` and `docs/src`, and the top-level `.md` files, one per line. A file which
# the package's `.gitattributes` marks `linguist-generated` isn't listed.
git grep -I --name-only -e '' -- src test docs/src ':(glob)*.md' \
    | git check-attr --stdin linguist-generated \
    | sed -n 's/: linguist-generated: \(unspecified\|unset\|false\)$//p'
