# The compile cases which still compile, until the workload covers them; it shrinks to empty. A compile shows under the
# first case which needs it, so covering one may move a gap to a later case. The test fails if a case here stops
# compiling, so it must then be removed.
const KNOWN_COMPILE_GAPS = Set{String}([
    "get_frame.files_chain",
    "get_frame.memory",
    "get_vector.uint32.files_chain",
    "get_vector.uint32.memory",
    "query.memory",
    "viewer.files_chain",
    "viewer.memory",
])

nested_test("workloads") do
    nested_test("run_workload") do
        @test DataAxesFormats.Workloads.run_workload() === nothing
    end

    # Only the canary compiles in a fresh process, which loads the package as a user does (and the known gaps, until
    # the workload covers them).
    nested_test("compiles") do
        mktempdir() do directory
            trace = joinpath(directory, "trace.jl")
            data = joinpath(directory, "data")
            mkdir(data)
            julia = Base.julia_cmd().exec[1]
            package = dirname(@__DIR__)
            executor = joinpath(@__DIR__, "compile_executor.jl")
            # Debug logging compiles code (e.g. progress bars) a user's session doesn't, so it is off, as for a user.
            flags = `--project=$(package) --startup-file=no --threads=4 --trace-compile=$(trace)`
            output = read(addenv(`$(julia) $(flags) $(executor) $(data) $(trace)`, "JULIA_DEBUG" => ""), String)
            raised = Set{String}(split(line)[2] for line in split(output, "\n") if startswith(line, "RAISED "))
            new_gaps = sort!(collect(setdiff(raised, KNOWN_COMPILE_GAPS, ["canary"])))
            covered_gaps = sort!(collect(setdiff(KNOWN_COMPILE_GAPS, raised)))
            if !("canary" in raised) || !isempty(new_gaps)
                print(output)
            end
            @test "canary" in raised
            @test new_gaps == String[]
            @test covered_gaps == String[]
            return nothing
        end
    end
end
