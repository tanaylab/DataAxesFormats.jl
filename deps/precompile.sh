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
