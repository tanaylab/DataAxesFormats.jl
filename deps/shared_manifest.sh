#!/bin/bash
set -e -o pipefail
# Verify the manifest of the workspace which holds the package is current. A change to the dependencies of any project
# of the workspace makes it stale, until a `Pkg.resolve()` in the workspace. A worktree resolves its own copy of the
# manifest, so this checks the manifest of the live package, which git's common directory gives.
#
# Julia's default environment (`@v#.#`) may develop the live packages too, for scripts which run with no project. It is
# also verified, if it exists.
julia --startup-file=no --color=no deps/shared_manifest.jl \
    "$(dirname "$(git rev-parse --path-format=absolute --git-common-dir)")" '@v#.#'
