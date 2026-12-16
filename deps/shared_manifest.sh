#!/bin/bash
set -e -o pipefail
# Verify the manifest of the workspace which holds the package is current. A change to the dependencies of any project
# of the workspace makes it stale, until a `Pkg.resolve()` in the workspace. A worktree resolves its own copy of the
# manifest, so this checks the manifest of the live package, which git's common directory gives.
#
# The Python sessions load the manifest of the Julia environment of the conda environment `metacells-notebook`, which
# develops the live packages too. It is also verified, if conda and this environment exist.
DIRECTORIES=("$(dirname "$(git rev-parse --path-format=absolute --git-common-dir)")")
if command -v conda > /dev/null
then
    NOTEBOOK_DIRECTORY="$(conda info --base)/envs/metacells-notebook/share/julia/environments/metacells-notebook"
    if [ -d "$NOTEBOOK_DIRECTORY" ]
    then
        DIRECTORIES+=("$NOTEBOOK_DIRECTORY")
    fi
fi
julia --startup-file=no --color=no deps/shared_manifest.jl "${DIRECTORIES[@]}"
