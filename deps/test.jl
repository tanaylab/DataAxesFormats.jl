import Pkg
Pkg.activate(".")

using Logging
using LoggingExtras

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

# If `METACELLS_TRACE_COMPILE` is set to a directory (`1` means `metacells_compiles` in the working directory), the test
# process writes its compile trace there, as `trace.<pid>.jl`, with the time of each compile on Julia 1.12 and later.
julia_args = ["--compiled-modules=strict"]
trace_directory = get(ENV, "METACELLS_TRACE_COMPILE", "")
if !isempty(trace_directory)
    trace_directory = abspath(trace_directory == "1" ? "metacells_compiles" : trace_directory)
    push!(julia_args, "--trace-compile=$(joinpath(mkpath(trace_directory), "trace.$(getpid()).jl"))")
    if VERSION >= v"1.12"
        push!(julia_args, "--trace-compile-timing")
    end
end

Pkg.test(; coverage = true, julia_args = julia_args, test_args = Base.ARGS)

if CountWarnings.seen_problems > 1
    exit(1)
end
