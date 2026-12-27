#!/bin/bash
set -e -o pipefail
# Create a worktree of the package, named after the package and the tag given as the first argument (e.g.
# `DataAxesFormats.jl.gate`). The optional second argument is the commit to check out (by default `HEAD`). The worktree
# lives in a gate directory (`<package>.gates/<tag>/<package>`), and its name beside the package is a link to it. It
# uses its sibling packages through `[sources]` and the gate directory's links to them: to a sibling's worktree of the
# same tag if there is one, or else to its live tree. It gets a copy of the manifest of the workspace which holds the
# package.
julia --color=no deps/worktree.jl "$@"
