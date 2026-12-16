#!/bin/bash
set -e -o pipefail
# A package's `deps/` holds the shared tools, which JuliaPackageTools formats itself.
mapfile -t FILES < <(git ls-files '*.jl' ':!deps')
julia --project=deps/format_env -e 'using Pkg; Pkg.resolve(); Pkg.instantiate()'
python3 deps/reflow.py "${FILES[@]}"
julia --project=deps/format_env --color=no deps/format.jl
sed -i 's/do  [ ]*#/do  #/' src/*jl
sed -i 's/^ [ ]*$//' README.md
python3 deps/reflow.py --check "${FILES[@]}"
