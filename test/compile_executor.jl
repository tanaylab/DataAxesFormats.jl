# Run the compile test's cases (the workload's `COMPILE_CASES`, then the canary) in a fresh process, as
# `julia --project=<package> --trace-compile=<trace> test/compile_executor.jl <directory> <trace>`. Each case opens its
# storage variant of the data (written in the `directory`), then makes its call. When anything compiles during a step
# (the `trace` grows), this prints `RAISED <case> <step>` (the step is `open` or `call`), then the new lines of the
# trace. It first prints `CACHE <path>`, the compiled cache of the package it loaded.

using DataAxesFormats

import DataAxesFormats.Workloads.COMPILE_CASES
import DataAxesFormats.Workloads.CompileCase
import DataAxesFormats.Workloads.STORAGES

# A vector type which only this test defines, so no workload can cover it.
struct CanaryVector <: AbstractVector{Float32}
    vector::Vector{Float32}
end

function Base.size(canary::CanaryVector)::Tuple{Int}
    return size(canary.vector)
end

function Base.getindex(canary::CanaryVector, index::Int)::Float32
    return canary.vector[index]
end

# The case which must always compile: a public function given a `CanaryVector`.
const CANARY =
    CompileCase("canary", "memory", daf -> set_vector!(daf, "cell", "canary", CanaryVector(Float32[1, 2, 3, 4])))

# Apply the `call` to the `arguments`, and print what it compiled, if anything, as the `step` of the case named
# `case_name`. This isn't specialized on the `call` and the `arguments`. Otherwise, everything the call reaches without
# a dynamic dispatch would compile with this function, before the trace is measured.
function report_compiles(
    @nospecialize(call::Function),
    @nospecialize(arguments::Tuple),
    trace::AbstractString,
    case_name::AbstractString,
    step::AbstractString,
)::Any
    size_before = filesize(trace)
    result = call(arguments...)
    size_after = filesize(trace)
    if size_after > size_before
        println("RAISED $(case_name) $(step)")
        open(trace) do file
            seek(file, size_before)
            print(read(file, String))
            return nothing
        end
    end
    return result
end

function main(directory::AbstractString, trace::AbstractString)::Nothing
    # The compiled cache of the package which this process loaded, since what compiles depends on it.
    println("CACHE $(Base.pkgorigins[Base.PkgId(DataAxesFormats)].cachepath)")

    # Compile `report_compiles` itself before the first case.
    report_compiles(identity, (nothing,), trace, "warmup", "call")

    daf_per_storage = Dict{String, DafReader}()
    for compile_case in [COMPILE_CASES; CANARY]
        println("CASE $(compile_case.name)")
        daf = get(daf_per_storage, compile_case.storage, nothing)
        if daf === nothing
            storage_directory = joinpath(directory, compile_case.storage)
            mkdir(storage_directory)
            # Writing the data isn't what a user does here, so what it compiles is ignored. Opening it is.
            open_daf = STORAGES[compile_case.storage](storage_directory)
            daf = report_compiles(open_daf, (), trace, compile_case.name, "open")
            daf_per_storage[compile_case.storage] = daf
        end
        report_compiles(compile_case.call, (daf,), trace, compile_case.name, "call")
    end
    return nothing
end

main(ARGS[1], ARGS[2])
