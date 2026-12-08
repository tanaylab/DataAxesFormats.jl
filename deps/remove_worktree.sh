#!/bin/bash
set -e -o pipefail
# Remove the worktree of the package named after it and the tag given as the first argument (as created by
# `worktree.sh`), and delete the cache files the running Julia compiled for its projects. It refuses if the worktree
# has uncommitted changes, or if its `HEAD` is on no branch, local or remote, unless the second argument is `--force`.
julia --color=no deps/remove_worktree.jl "$@"
