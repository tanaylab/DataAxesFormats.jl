#!/bin/bash
set -e -o pipefail
# Resolve and instantiate the workspace, then precompile each of the package's projects: the package, its tests and its
# tools. The tests run with `--check-bounds=yes`, which needs its own compiled files, so the package and its tests are
# compiled both ways. A precompile of the whole workspace isn't enough: it skips the projects nested in the package's
# workspace (`Base.Precompilation` collects the members of the root workspace only). Pkg's automatic precompile is off,
# so it doesn't compile the package one way before the call that compiles it both ways at once.
#
# Pkg writes a `[sources]` path of a project relative to the real paths. In a gate directory the sibling packages are
# links, so Pkg would rewrite these paths. The project files are put back as they were after the Pkg calls.
# shellcheck disable=SC2016
JULIA_PKG_PRECOMPILE_AUTO=0 julia --project=. -e '
using Pkg
using TOML
projects = vcat(["."], TOML.parsefile("Project.toml")["workspace"]["projects"])
project_files = [joinpath(project, "Project.toml") for project in projects]
project_texts = [read(project_file) for project_file in project_files]
plain = `` => Base.CacheFlags()
tests = `--check-bounds=yes` => Base.CacheFlags(; check_bounds = 1)
try
    Pkg.resolve()
    Pkg.instantiate()
    for project in projects
        Pkg.activate(project)
        Pkg.precompile(; configs = project in (".", "test") ? [plain, tests] : [plain])
    end
finally
    for (project_file, project_text) in zip(project_files, project_texts)
        read(project_file) == project_text || write(project_file, project_text)
    end
end
'

# The package is loaded with each tool environment which loads it, without strict, so the extensions which only these
# loads trigger compile (`deps/stage_loads.jl`).
#
# So is the tests' environment, with the tests' flags, as the tests load it: the package first, then the rest. Once
# the package's image was compiled against new images of its dependencies, a dependency which only the tests load may
# have only images compiled against other images of them. `Pkg.precompile` accepts any consistent set of images, but
# the tests' strict load of the package's own set refuses these. This load compiles one which matches.
PIDS=()
for ENVIRONMENT in aqua_env document_env jet_env
do
    julia --project=deps/$ENVIRONMENT deps/stage_loads.jl &
    PIDS+=($!)
done
julia --check-bounds=yes --project=test deps/stage_loads.jl &
PIDS+=($!)
STATUS=0
for PID in "${PIDS[@]}"
do
    wait "$PID" || STATUS=1
done
if [ $STATUS != 0 ]
then
    exit $STATUS
fi

# The package is loaded as the stages load it: by floss and the code lines, by the tests, and by JET. Each load fails
# if its cache was compiled in a foreign copy of the repository (`deps/foreign_caches.jl`).
PIDS=()
julia --compiled-modules=strict --project=. deps/foreign_caches.jl &
PIDS+=($!)
julia --compiled-modules=strict --check-bounds=yes --project=test deps/foreign_caches.jl &
PIDS+=($!)
julia --compiled-modules=strict --project=deps/jet_env deps/foreign_caches.jl &
PIDS+=($!)
STATUS=0
for PID in "${PIDS[@]}"
do
    wait "$PID" || STATUS=1
done
exit $STATUS
