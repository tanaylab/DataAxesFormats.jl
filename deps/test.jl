import Pkg
Pkg.activate(".")

using Logging
using LoggingExtras
using TOML

include("package_paths.jl")

# The first `using` or `import` of the tests loads the package alone, before any other package, a standard library too.
# Julia tries the compiled images of a package newest first, and each copy of a repository (and each environment)
# compiles its own images of the dependencies. A test which loads a dependency first takes whichever image was loaded
# last anywhere, and the package's own image may not match it, which `--compiled-modules=strict` refuses. The package's
# image loads the dependency images it was compiled against.

# The name each argument of a `using` or `import` loads first (as `A` of `A.B`, `A: x` or `A as B`), or "." for a
# relative module.
function loaded_names(expression::Expr)::Vector{String}
    names = String[]
    for argument in expression.args
        while argument isa Expr && argument.head in (:(:), :as)
            argument = argument.args[1]
        end
        @assert argument isa Expr && argument.head == :.
        push!(names, String(argument.args[1]))
    end
    return names
end

package_name = TOML.parsefile("Project.toml")["name"]
runtests_path = joinpath("test", "runtests.jl")
first_names = nothing
for expression in Meta.parseall(read(runtests_path, String); filename = runtests_path).args
    if expression isa Expr && expression.head in (:using, :import)
        global first_names = loaded_names(expression)
        break
    end
end
if first_names != [package_name]
    println(
        stderr,
        "The first `using` or `import` of $(runtests_path) must load $(package_name) alone, " *
        "before any other package, but it loads $(first_names === nothing ? "nothing" : join(first_names, ", ")) " *
        "(a dependency loaded first may take a compiled image which $(package_name)'s image doesn't match)",
    )
    exit(1)
end

# Tests which use NestedTests need its version 0.5 or later. A worktree made by a plain `git worktree add` has no copy
# of the workspace manifest, so `make precompile` resolves an older NestedTests from the registry.
manifest_path = Base.project_file_manifest_path(Base.active_project())
if manifest_path !== nothing
    nested_tests_entries = get(TOML.parsefile(manifest_path)["deps"], "NestedTests", nothing)
    if nested_tests_entries !== nothing
        nested_tests_version = VersionNumber(nested_tests_entries[1]["version"])
        if nested_tests_version < v"0.5.0-dev"
            println(
                stderr,
                "The tests need NestedTests 0.5 or later, but the manifest has $(nested_tests_version) " *
                "(create a worktree with `make worktree TAG=<tag>`)",
            )
            exit(1)
        end
    end
end

module CountWarnings
seen_problems = 0
end

detect_problems = EarlyFilteredLogger(global_logger()) do log_args
    if log_args.level >= Logging.Warn
        CountWarnings.seen_problems += 1
    end
    return true
end
global_logger(detect_problems)

# If `METACELLS_TRACE_COMPILE` is set to a base name `P` (`1` means `metacells_compiles` in the working directory), the
# test process writes its compile trace to `P.<pid>.jl`, with the time of each compile on Julia 1.12 and later. The
# parent directories of `P` are made as needed.
julia_args = ["--compiled-modules=strict"]
trace_prefix = get(ENV, "METACELLS_TRACE_COMPILE", "")
if !isempty(trace_prefix)
    trace_prefix = abspath(trace_prefix == "1" ? "metacells_compiles" : trace_prefix)
    mkpath(dirname(trace_prefix))
    push!(julia_args, "--trace-compile=$(trace_prefix).$(getpid()).jl")
    if VERSION >= v"1.12"
        push!(julia_args, "--trace-compile-timing")
    end
end

# The coverage counts the methods of every copy of the package (see `package_paths.jl`), by a prefix of their files'
# paths. The path of the live tree is a prefix of the paths of the worktrees in its gate directories. A copy elsewhere
# (a clone, or a plain worktree) loads only caches it compiled itself, whose methods name its own files, so its own path
# is the prefix. The test process writes the coverage to the tracefile `coverage-<pid>.info`, in the directory
# `TEST_COVERAGE_DIRECTORY`, from which `coverage_files.jl` writes the package's own coverage files.
coverage_prefix = live_repository_directory()
if !startswith(current_repository_directory(), coverage_prefix)
    coverage_prefix = current_repository_directory()
end
push!(julia_args, "--code-coverage=$(joinpath(ENV["TEST_COVERAGE_DIRECTORY"], "coverage-%p.info"))")
Pkg.test(; coverage = "@$(coverage_prefix)", julia_args = julia_args, test_args = Base.ARGS)

if CountWarnings.seen_problems > 1
    exit(1)
end
