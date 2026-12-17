# Compile the common uses of `Daf` data sets when the package is precompiled, so that their first use in a session is
# fast. The uses are compile cases, which the compile test also runs, to check that a session compiles none of them.
module Workloads

using PrecompileTools
using SparseArrays

using ..Chains
using ..CompleteDaf
using ..Copies
using ..FilesFormat
using ..Formats
using ..MemoryFormat
using ..Queries
using ..Readers
using ..Views
using ..Writers

# A case of the compile test: its `name`, the `storage` variant of the data (a key of `STORAGES`), and the `call` to
# make on the opened data.
struct CompileCase
    name::String
    storage::String
    call::Function
end

# The entries of each axis.
const GENES = ["A", "B", "C", "D", "E", "F"]
const CELLS = ["C1", "C2", "C3", "C4"]

# Write the genes and cells into the `daf`, with their properties. Their sizes don't matter, but their types do: each is
# stored with the element type, dense or sparse layout, and sparse index type of a real metacells repository, since
# Julia compiles separately for each of these.
function write_base_data(daf::DafWriter)::Nothing
    Core.invokelatest(add_axis!, daf, "gene", GENES)
    Core.invokelatest(add_axis!, daf, "cell", CELLS)

    Core.invokelatest(set_vector!, daf, "gene", "is_lateral", SparseVector(length(GENES), UInt16[2, 5], [true, true]))
    Core.invokelatest(set_vector!, daf, "gene", "is_marker", [true, true, true, true, false, false])
    Core.invokelatest(set_vector!, daf, "gene", "marker_rank", UInt32[1, 2, 3, 4, typemax(UInt32), typemax(UInt32)])

    Core.invokelatest(set_vector!, daf, "cell", "type", ["T1", "T1", "T2", "T2"])
    Core.invokelatest(set_vector!, daf, "cell", "n_UMIs", UInt32[10, 20, 30, 40])
    Core.invokelatest(set_vector!, daf, "cell", "age", Float32[1, 2, 3, 4])

    fractions = Float32[
        0.1 0.2 0.3 0.4
        0.4 0.3 0.2 0.1
        0.0 0.1 0.0 0.1
        0.2 0.2 0.2 0.2
        0.1 0.1 0.1 0.1
        0.3 0.0 0.3 0.0
    ]
    Core.invokelatest(set_matrix!, daf, "gene", "cell", "fraction", fractions)
    Core.invokelatest(
        set_matrix!,
        daf,
        "gene",
        "cell",
        "is_high",
        SparseMatrixCSC{Bool, UInt32}(sparse(fractions .> 0.25)),
    )

    correlations = zeros(Float64, length(GENES), length(GENES))
    correlations[1, 2] = correlations[2, 1] = 0.8
    correlations[1, 3] = correlations[3, 1] = -0.5
    Core.invokelatest(
        set_matrix!,
        daf,
        "gene",
        "gene",
        "correlation",
        SparseMatrixCSC{Float64, UInt32}(sparse(correlations)),
    )
    return nothing
end

# Write the data into a memory repository, and return how to open it (which may be written to).
function memory_storage(::AbstractString)::Function
    daf = Core.invokelatest(MemoryDaf; name = "memory")
    write_base_data(daf)
    return () -> daf
end

# Write the data into a files repository in the `directory`, and return how to open it to be written to.
function files_storage(directory::AbstractString)::Function
    path = joinpath(directory, "files")
    write_base_data(Core.invokelatest(FilesDaf, path, "w"; name = "files"))
    return () -> Core.invokelatest(FilesDaf, path, "r+"; name = "files")
end

# Write the data into a chain of two files repositories in the `directory` (the data, then a repository above it, as
# metacells repositories are chained), and return how to open it read-only, as a user opens a repository.
function files_chain_storage(directory::AbstractString)::Function
    base = Core.invokelatest(FilesDaf, joinpath(directory, "base"), "w"; name = "base")
    write_base_data(base)
    top = Core.invokelatest(FilesDaf, joinpath(directory, "top"), "w"; name = "top")
    Core.invokelatest(add_axis!, top, "gene", GENES)
    Core.invokelatest(add_axis!, top, "cell", CELLS)
    Core.invokelatest(set_base_daf_links!, top, base)
    return () -> Core.invokelatest(complete_daf, joinpath(directory, "top"))
end

# Write the data into the same chain as `files_chain_storage`, and return how to open it to be written to (a
# `WriteChain`), as each step of a metacells pipeline writes through such a chain.
function write_chain_storage(directory::AbstractString)::Function
    files_chain_storage(directory)
    return () -> Core.invokelatest(complete_daf, joinpath(directory, "top"), "r+")::Chains.WriteChain
end

# The storage variants, by name. Each writes the data in a directory of its own, and returns how to open it.
const STORAGES = Dict{String, Function}(
    "memory" => memory_storage,
    "files" => files_storage,
    "files_chain" => files_chain_storage,
    "write_chain" => write_chain_storage,
)

# Each case, and each storage's opening, calls the API through `Core.invokelatest`, as a user's call is a dynamic call.
# A small API function called directly is inlined into its caller. Then its own compiled code isn't cached, so a user's
# first call compiles it.

# The writes, by name, each with the kind of value users pass.
const WRITES = Pair{String, Function}[
    "set_vector.float32" => daf -> Core.invokelatest(set_vector!, daf, "cell", "float32", Float32[1, 2, 3, 4]),
    "set_vector.uint32" => daf -> Core.invokelatest(set_vector!, daf, "cell", "uint32", UInt32[1, 2, 3, 4]),
    "set_vector.int64" => daf -> Core.invokelatest(set_vector!, daf, "cell", "int64", Int64[1, 2, 3, 4]),
    "set_vector.bool" => daf -> Core.invokelatest(set_vector!, daf, "cell", "bool", [true, false, true, false]),
    "set_vector.string" => daf -> Core.invokelatest(set_vector!, daf, "cell", "string", ["a", "b", "c", "d"]),
    "set_matrix.float32" => daf -> Core.invokelatest(set_matrix!, daf, "gene", "cell", "float32", ones(Float32, 6, 4)),
    "set_matrix.uint32" => daf -> Core.invokelatest(set_matrix!, daf, "gene", "cell", "uint32", ones(UInt32, 6, 4)),
    "set_matrix.bool" => daf -> Core.invokelatest(set_matrix!, daf, "gene", "cell", "bool", ones(Bool, 6, 4)),
    "set_matrix.sparse_float32" => daf -> Core.invokelatest(
        set_matrix!,
        daf,
        "gene",
        "cell",
        "sparse_float32",
        sparse(Float32[1 0 0 0; 0 1 0 0; 0 0 1 0; 0 0 0 1; 0 0 0 0; 0 0 0 0]),
    ),
    "set_matrix.sparse_bool" => daf -> Core.invokelatest(
        set_matrix!,
        daf,
        "gene",
        "cell",
        "sparse_bool",
        sparse(Bool[1 0 0 0; 0 1 0 0; 0 0 1 0; 0 0 0 1; 0 0 0 0; 0 0 0 0]),
    ),
    "set_scalar" => daf -> Core.invokelatest(set_scalar!, daf, "scalar", 1.0),
]

# A view of the whole `daf`. A read of it runs a query on the repository it views, as a user's view does.
function whole_view(daf::DafReader)::DafReader
    return Core.invokelatest(viewer, daf; name = "view", axes = [VIEW_ALL_AXES], data = VIEW_ALL_DATA)
end

# The reads, by name, of each stored kind of data.
const READS = Pair{String, Function}[
    "get_vector.uint32" => daf -> Core.invokelatest(get_vector, daf, "cell", "n_UMIs"),
    "get_vector.float32" => daf -> Core.invokelatest(get_vector, daf, "cell", "age"),
    "get_vector.string" => daf -> Core.invokelatest(get_vector, daf, "cell", "type"),
    "get_vector.bool" => daf -> Core.invokelatest(get_vector, daf, "gene", "is_marker"),
    "get_vector.sparse_bool" => daf -> Core.invokelatest(get_vector, daf, "gene", "is_lateral"),
    "get_matrix.float32" => daf -> Core.invokelatest(get_matrix, daf, "gene", "cell", "fraction"),
    "get_matrix.sparse_bool" => daf -> Core.invokelatest(get_matrix, daf, "gene", "cell", "is_high"),
    "get_matrix.sparse_float64" => daf -> Core.invokelatest(get_matrix, daf, "gene", "gene", "correlation"),
    "query" => daf -> Core.invokelatest(getindex, daf, "@ cell : age"),
    "query.mask" => daf -> Core.invokelatest(getindex, daf, "@ gene [ is_marker ] : is_lateral"),
    "query.lookup_matrix" => daf -> Core.invokelatest(getindex, daf, "@ cell :: fraction @ gene = A"),
    "query.reduction" => daf -> Core.invokelatest(getindex, daf, "@ gene @ cell :: fraction >- Median"),
    "query.mask.reduction" => daf -> Core.invokelatest(
        getindex,
        daf,
        "@ cell @ gene [ is_marker ] :: fraction >- Median",
    ),
    "get_query.cache" => daf -> Core.invokelatest(get_query, daf, "@ cell : age"; cache = false),
    "has_axis" => daf -> Core.invokelatest(has_axis, daf, "cell"),
    "has_vector" => daf -> Core.invokelatest(has_vector, daf, "cell", "age"),
    "vectors_set" => daf -> Core.invokelatest(vectors_set, daf, "cell"),
    "get_frame" => daf -> Core.invokelatest(get_frame, daf, "cell"),
    "axis_vector" => daf -> Core.invokelatest(axis_vector, daf, "cell"),
    "viewer" => daf -> Core.invokelatest(description, Core.invokelatest(viewer, daf; name = "view")),
    "viewer.vector" => daf -> Core.invokelatest(get_vector, whole_view(daf), "cell", "age"),
    "viewer.matrix" => daf -> Core.invokelatest(get_matrix, whole_view(daf), "gene", "cell", "fraction"),
    "copy_all" => daf -> Core.invokelatest(
        copy_all!;
        destination = Core.invokelatest(MemoryDaf; name = "copy"),
        source = daf,
    ),
]

# The cases the workload covers. Each write is made on each writable storage, and each read on a memory repository, on
# a chain of files repositories, and on that chain opened to be written to. To cover a new case (e.g. one a user's
# compile report shows), add a line to `WRITES` or `READS`.
const COMPILE_CASES = vcat(
    CompileCase[
        CompileCase("$(name).$(storage)", storage, call) for storage in ("memory", "files", "write_chain") for
        (name, call) in WRITES
    ],
    CompileCase[
        CompileCase("$(name).$(storage)", storage, call) for storage in ("memory", "files_chain", "write_chain") for
        (name, call) in READS
    ],
)

# Run every compile case, each on its storage variant of the data, in a temporary directory. This runs when the package
# is precompiled.
function run_workload()::Nothing
    mktempdir() do directory
        daf_per_storage = Dict{String, DafReader}()
        for compile_case in COMPILE_CASES
            daf = get(daf_per_storage, compile_case.storage, nothing)
            if daf === nothing
                storage_directory = joinpath(directory, compile_case.storage)
                mkdir(storage_directory)
                daf = STORAGES[compile_case.storage](storage_directory)()
                daf_per_storage[compile_case.storage] = daf
            end
            compile_case.call(daf)
        end

        # A files repository maps its files through the global weak cache. A cache lookup compares two keys only if
        # their hashes collide. This depends on the random temporary paths, so two such keys are compared here.
        key = (joinpath(directory, "A"), (:daf, :mmap_data, "r"))
        other_key = (joinpath(directory, "B"), (:daf, :mmap_data, "r"))
        Core.invokelatest(isequal, key, other_key)
        return nothing
    end
    return nothing
end

# Debug logging makes progress meters, so the loops compile for them, and a user's session (without debug logging)
# compiles them again. So the workload always runs without it, whoever installs the package.
@compile_workload begin
    withenv(run_workload, "JULIA_DEBUG" => nothing)
end

end  # module
