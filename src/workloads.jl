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
using ..PackedFormat
using ..Queries
using ..ReadOnly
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
const TYPES = ["T1", "T2"]

# The pattern of the `fraction` per gene per cell, repeated over larger axes.
const FRACTIONS = Float32[
    0.1 0.2 0.3 0.4
    0.4 0.3 0.2 0.1
    0.0 0.1 0.0 0.1
    0.2 0.2 0.2 0.2
    0.1 0.1 0.1 0.1
    0.3 0.0 0.3 0.0
]

# Write the `genes` and `cells` into the `daf`, with their properties. Their sizes don't matter, but their types do:
# each is stored with the element type, dense or sparse layout, and sparse index type of a real metacells repository,
# since Julia compiles separately for each of these. Larger axes start with the entries of `GENES` and `CELLS`, and
# repeat their values, so every case reads the same names.
Base.@nospecializeinfer function write_base_data(
    @nospecialize(daf::DafWriter);
    genes::AbstractVector{<:AbstractString} = GENES,
    cells::AbstractVector{<:AbstractString} = CELLS,
)::Nothing
    n_genes = length(genes)
    n_cells = length(cells)
    Core.invokelatest(add_axis!, daf, "gene", genes)
    Core.invokelatest(add_axis!, daf, "cell", cells)
    Core.invokelatest(add_axis!, daf, "type", TYPES)

    Core.invokelatest(set_scalar!, daf, "organism", "human")

    Core.invokelatest(set_vector!, daf, "gene", "is_lateral", SparseVector(n_genes, UInt16[2, 5], [true, true]))
    is_marker_per_gene = Bool[mod1(gene_index, 6) <= 4 for gene_index in 1:n_genes]
    Core.invokelatest(set_vector!, daf, "gene", "is_marker", is_marker_per_gene)
    marker_rank_per_gene =
        UInt32[is_marker_per_gene[gene_index] ? gene_index : typemax(UInt32) for gene_index in 1:n_genes]
    Core.invokelatest(set_vector!, daf, "gene", "marker_rank", marker_rank_per_gene)

    type_per_cell = String[mod1(cell_index, 4) <= 2 ? "T1" : "T2" for cell_index in 1:n_cells]
    Core.invokelatest(set_vector!, daf, "cell", "type", type_per_cell)
    Core.invokelatest(set_vector!, daf, "cell", "n_UMIs", UInt32[10 * cell_index for cell_index in 1:n_cells])
    Core.invokelatest(set_vector!, daf, "cell", "age", Float32[cell_index for cell_index in 1:n_cells])
    neighbor_per_cell = String[cells[isodd(cell_index) ? cell_index + 1 : cell_index - 1] for cell_index in 1:n_cells]
    Core.invokelatest(set_vector!, daf, "cell", "neighbor", neighbor_per_cell)

    fractions = Float32[
        FRACTIONS[mod1(gene_index, size(FRACTIONS, 1)), mod1(cell_index, size(FRACTIONS, 2))] for
        gene_index in 1:n_genes, cell_index in 1:n_cells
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
    Core.invokelatest(
        set_matrix!,
        daf,
        "gene",
        "cell",
        "sparse_fraction",
        SparseMatrixCSC{Float32, UInt32}(sparse(fractions .* (fractions .> 0.25))),
    )
    Core.invokelatest(set_matrix!, daf, "gene", "cell", "is_expressed", Bool[fraction > 0 for fraction in fractions])
    Core.invokelatest(
        set_matrix!,
        daf,
        "gene",
        "cell",
        "UMIs",
        SparseMatrixCSC{UInt32, UInt32}(sparse(round.(UInt32, fractions .* 10))),
    )
    Core.invokelatest(
        set_matrix!,
        daf,
        "gene",
        "cell",
        "raw_UMIs",
        SparseMatrixCSC{UInt32, Int64}(sparse(round.(UInt32, fractions .* 20))),
    )

    correlations = zeros(Float64, n_genes, n_genes)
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

# Write the data into a files repository in the `directory`, and return how to open it to be written to. Its files are
# all memory-mapped, as the larger files of real data are, while the chains below read their files (which are smaller
# than `DAF_FILES_MIN_MAPPED_KB`) into memory, so the workload covers both.
function files_storage(directory::AbstractString)::Function
    path = joinpath(directory, "files")
    write_base_data(Core.invokelatest(FilesDaf, path, "w"; name = "files", min_mapped_kb = 0))
    return () -> Core.invokelatest(FilesDaf, path, "r+"; name = "files", min_mapped_kb = 0)
end

# The number of rows of the packed matrix. Its column is then 8 KB of `Float32`. This is `DAF_PACKED_TARGET_CHUNK_KB`,
# the least size which is stored chunked. So the matrix is read as a lazy array.
const N_PACKED_ROWS = 2048

# The number of genes and of cells of the packed storage's base data.
const N_PACKED_ENTRIES = 1024

# The `DAF_PACKED_TARGET_CHUNK_KB` the packed storage is written with. Then a column of each property of its base data
# (`N_PACKED_ENTRIES` entries) is at least one chunk, so each is stored chunked, as in a large repository, and is read
# as a lazy array, without writing much data.
const PACKED_CHUNK_KB = 1

# Write the data into a files repository in the `directory`, with packed (chunked and compressed) properties, and return
# how to open it to be written to. Its base data has larger axes than the other storages, so that each property is
# chunked. It also has a `values` matrix per `row` per `column`, which is chunked at the default chunk size.
function packed_storage(directory::AbstractString)::Function
    path = joinpath(directory, "packed")
    memory = Core.invokelatest(MemoryDaf; name = "memory")
    genes = vcat(GENES, String["G$(index)" for index in (length(GENES) + 1):N_PACKED_ENTRIES])
    cells = vcat(CELLS, String["C$(index)" for index in (length(CELLS) + 1):N_PACKED_ENTRIES])
    write_base_data(memory; genes, cells)
    Core.invokelatest(add_axis!, memory, "row", String["R$(index)" for index in 1:N_PACKED_ROWS])
    Core.invokelatest(add_axis!, memory, "column", ["C"])
    Core.invokelatest(set_matrix!, memory, "row", "column", "values", ones(Float32, N_PACKED_ROWS, 1))
    files = Core.invokelatest(FilesDaf, path, "w"; name = "packed")
    target_chunk_kb = PackedFormat.DAF_PACKED_TARGET_CHUNK_KB
    PackedFormat.DAF_PACKED_TARGET_CHUNK_KB = PACKED_CHUNK_KB
    try
        Core.invokelatest(copy_all!; destination = files, source = memory, relayout = false, packed = true)
    finally
        PackedFormat.DAF_PACKED_TARGET_CHUNK_KB = target_chunk_kb
    end
    return () -> Core.invokelatest(FilesDaf, path, "r+"; name = "packed")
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
    "packed" => packed_storage,
    "files_chain" => files_chain_storage,
    "write_chain" => write_chain_storage,
)

# Each case, and each storage's opening, calls the API through `Core.invokelatest`, as a user's call is a dynamic call.
# A small API function called directly is inlined into its caller. Then its own compiled code isn't cached, so a user's
# first call compiles it.

# Add an axis to the `daf`, then delete it.
Base.@nospecializeinfer function add_and_delete_axis(@nospecialize(daf::DafWriter))::Nothing
    Core.invokelatest(add_axis!, daf, "extra", ["X", "Y"])
    Core.invokelatest(delete_axis!, daf, "extra")
    return nothing
end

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
    "set_matrix.sparse_uint32" => daf -> Core.invokelatest(
        set_matrix!,
        daf,
        "gene",
        "cell",
        "sparse_uint32",
        SparseMatrixCSC{UInt32, UInt32}(sparse(UInt32[1 0 0 0; 0 2 0 0; 0 0 3 0; 0 0 0 4; 0 0 0 0; 0 0 0 0])),
    ),
    "set_scalar" => daf -> Core.invokelatest(set_scalar!, daf, "scalar", 1.0),
    "empty_dense_vector" => daf -> Core.invokelatest(
        empty_dense_vector!,
        empty_vector -> (empty_vector .= 1),
        daf,
        "cell",
        "empty_dense",
        Float32;
        overwrite = true,
    ),
    "empty_sparse_vector" => daf -> Core.invokelatest(
        empty_sparse_vector!,
        (nzind, nzval) -> (nzind .= [1, 3]; nzval .= 1),
        daf,
        "cell",
        "empty_sparse",
        Float32,
        2,
        UInt32;
        overwrite = true,
    ),
    "empty_dense_matrix" => daf -> Core.invokelatest(
        empty_dense_matrix!,
        empty_matrix -> (empty_matrix .= 1),
        daf,
        "gene",
        "cell",
        "empty_dense",
        Float32;
        overwrite = true,
    ),
    "empty_sparse_matrix" => daf -> Core.invokelatest(
        empty_sparse_matrix!,
        (colptr, rowval, nzval) -> (colptr .= [1, 2, 3, 3, 3]; rowval .= [1, 2]; nzval .= 1),
        daf,
        "gene",
        "cell",
        "empty_sparse",
        Float32,
        2,
        UInt32;
        overwrite = true,
    ),
    "relayout_matrix" => daf -> Core.invokelatest(relayout_matrix!, daf, "gene", "cell", "float32"; overwrite = true),
    "delete_scalar" => daf -> Core.invokelatest(delete_scalar!, daf, "scalar"),
    "delete_vector" => daf -> Core.invokelatest(delete_vector!, daf, "cell", "int64"),
    "delete_matrix" => daf -> Core.invokelatest(delete_matrix!, daf, "gene", "cell", "uint32"),
    "delete_axis" => add_and_delete_axis,
]

# A view of the whole `daf`. A read of it runs a query on the repository it views, as a user's view does.
Base.@nospecializeinfer function whole_view(@nospecialize(daf::DafReader))::DafReader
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
    "query.sum" => daf -> Core.invokelatest(getindex, daf, "@ gene @ cell :: is_high >- Sum type UInt32"),
    "query.max" => daf -> Core.invokelatest(getindex, daf, "@ gene @ cell :: sparse_fraction >- Max"),
    "query.grouped_mean" => daf -> Core.invokelatest(getindex, daf, "@ cell : age / type >> Mean"),
    "query.grouped_sum" => daf -> Core.invokelatest(getindex, daf, "@ cell : n_UMIs / type =@ >> Sum type UInt32 || 0"),
    "query.grouped_matrix_sum" => daf -> Core.invokelatest(
        getindex,
        daf,
        "@ gene @ cell :: UMIs |/ type =@ >| Sum type UInt64 || 0",
    ),
    "query.grouped_matrix_mean" => daf -> Core.invokelatest(getindex, daf, "@ cell @ gene :: fraction -/ type >- Mean"),
    "query.compare_uint32.index" => daf -> Core.invokelatest(get_query, daf, "@ gene [ marker_rank <= 3 ] : index"),
    "query.mask.index" => daf -> Core.invokelatest(get_query, daf, "@ gene [ is_marker ] : index"),
    "query.index" => daf -> Core.invokelatest(get_query, daf, "@ gene : index"),
    "get_vector.index" => daf -> Core.invokelatest(get_vector, daf, "gene", "index"),
    "get_query.cache" => daf -> Core.invokelatest(get_query, daf, "@ cell : age"; cache = false),
    "get_scalar" => daf -> Core.invokelatest(get_scalar, daf, "organism"),
    "get_scalar.default" => daf -> Core.invokelatest(get_scalar, daf, "missing"; default = nothing),
    "get_vector.default" => daf -> Core.invokelatest(get_vector, daf, "cell", "missing"; default = false),
    "get_matrix.default" => daf -> Core.invokelatest(get_matrix, daf, "gene", "cell", "missing"; default = nothing),
    "get_matrix.sparse_uint32" => daf -> Core.invokelatest(get_matrix, daf, "gene", "cell", "UMIs"),
    "has_scalar" => daf -> Core.invokelatest(has_scalar, daf, "organism"),
    "scalars_set" => daf -> Core.invokelatest(scalars_set, daf),
    "axes_set" => daf -> Core.invokelatest(axes_set, daf),
    "axis_dict" => daf -> Core.invokelatest(axis_dict, daf, "cell"),
    "axis_entries" => daf -> Core.invokelatest(axis_entries, daf, "cell"),
    "axis_entries.indices" => daf -> Core.invokelatest(axis_entries, daf, "cell", [1, 2]),
    "axis_indices" => daf -> Core.invokelatest(axis_indices, daf, "cell", ["C1", "C2"]),
    "axis_indices.vector" => daf -> Core.invokelatest(
        axis_indices,
        daf,
        "cell",
        Core.invokelatest(get_vector, daf, "cell", "neighbor");
        allow_empty = true,
        allow_missing = true,
    ),
    "axis_length" => daf -> Core.invokelatest(axis_length, daf, "cell"),
    "axis_version_counter" => daf -> Core.invokelatest(axis_version_counter, daf, "cell"),
    "vector_version_counter" => daf -> Core.invokelatest(vector_version_counter, daf, "cell", "age"),
    "matrix_version_counter" => daf -> Core.invokelatest(matrix_version_counter, daf, "gene", "cell", "fraction"),
    "vector_metadata" => daf -> Core.invokelatest(vector_metadata, daf, "cell", "age"),
    "matrix_metadata" => daf -> Core.invokelatest(matrix_metadata, daf, "gene", "cell", "fraction"),
    "has_matrix" => daf -> Core.invokelatest(has_matrix, daf, "gene", "cell", "fraction"),
    "has_matrix.relayout" => daf -> Core.invokelatest(has_matrix, daf, "gene", "cell", "fraction"; relayout = false),
    "matrices_set" => daf -> Core.invokelatest(matrices_set, daf, "gene", "cell"),
    "matrices_set.relayout" => daf -> Core.invokelatest(matrices_set, daf, "gene", "cell"; relayout = false),
    "is_leaf" => daf -> Core.invokelatest(is_leaf, daf),
    "complete_path" => daf -> Core.invokelatest(complete_path, daf),
    "is_same_axis" => daf -> Core.invokelatest(is_same_axis; first_daf = daf, second_daf = daf, first_axis = "cell"),
    "description" => daf -> Core.invokelatest(description, daf),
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

# Read a lazy matrix of the `daf`, then clear its cached queries, as a pipeline step does between rounds. This checks
# the lazy arrays that the cache registered.
Base.@nospecializeinfer function get_matrix_then_empty_cache(@nospecialize(daf::DafReader))::Nothing
    Core.invokelatest(get_matrix, daf, "row", "column", "values")
    Core.invokelatest(empty_cache!, daf; clear = QueryData)
    return nothing
end

# The chain that a pipeline step reads from, of the same repositories as the `daf` (a `WriteChain`).
Base.@nospecializeinfer function read_chain(@nospecialize(daf::DafWriter))::DafReader
    return Core.invokelatest(complete_daf, Core.invokelatest(complete_path, daf); name = "read")
end

# A new files repository next to the repositories of the `daf` (a `WriteChain`), as a pipeline step creates its output.
Base.@nospecializeinfer function new_files(@nospecialize(daf::DafWriter), name::AbstractString)::DafWriter
    path = joinpath(dirname(Core.invokelatest(complete_path, daf)), name)
    return Core.invokelatest(FilesDaf, path, "w"; name)
end

# Copy all of the `daf`, through a view, into a new packed files repository of only some of its cells, as the focus step
# of a metacells pipeline copies its data. This reads each property of a packed `daf` through its lazy arrays.
Base.@nospecializeinfer function copy_all_into_cells_subset(@nospecialize(daf::DafWriter))::Nothing
    destination = new_files(daf, "cells_subset")
    Core.invokelatest(add_axis!, destination, "gene", Core.invokelatest(axis_vector, daf, "gene"))
    n_cells = Core.invokelatest(axis_length, daf, "cell")
    Core.invokelatest(add_axis!, destination, "cell", Core.invokelatest(axis_entries, daf, "cell", 1:2:n_cells))
    Core.invokelatest(
        copy_all!;
        source = Core.invokelatest(viewer, daf; name = "view"),
        destination,
        insist = false,
        relayout = false,
        packed = true,
    )
    return nothing
end

# The calls of a pipeline step, by name, between the chain it reads from and the chain it writes to.
const STEPS = Pair{String, Function}[
    "complete_chain" => daf -> Core.invokelatest(
        complete_chain!;
        base_daf = read_chain(daf),
        new_daf = new_files(daf, "chained"),
        name = "chained",
    ),
    "complete_chain.read_only" => daf -> Core.invokelatest(
        complete_chain!;
        base_daf = Core.invokelatest(read_only, read_chain(daf); name = "base"),
        new_daf = new_files(daf, "chained_read_only"),
        name = "chained_read_only",
    ),
    "read_only" => daf -> Core.invokelatest(
        read_only,
        Core.invokelatest(read_only, read_chain(daf); name = "first");
        name = "second",
    ),
    "copy_axis" => daf -> Core.invokelatest(
        copy_axis!;
        source = read_chain(daf),
        destination = daf,
        axis = "cell",
        rename = "copied_cell",
        overwrite = true,
    ),
    "copy_axis.write_chain" => daf -> Core.invokelatest(
        copy_axis!;
        source = daf,
        destination = daf,
        axis = "gene",
        rename = "copied_gene",
        overwrite = true,
    ),
    "copy_vector" => daf -> Core.invokelatest(
        copy_vector!;
        source = read_chain(daf),
        destination = daf,
        axis = "cell",
        reaxis = "copied_cell",
        name = "age",
        overwrite = true,
    ),
    "is_same_axis.read_write" => daf -> Core.invokelatest(
        is_same_axis;
        first_daf = read_chain(daf),
        second_daf = daf,
        first_axis = "cell",
    ),
    "is_same_axis.write_read" => daf -> Core.invokelatest(
        is_same_axis;
        first_daf = daf,
        second_daf = read_chain(daf),
        first_axis = "cell",
        second_axis = "cell",
    ),
]

# The cases the workload covers. Each write is made on each writable storage, and each read on each storage. Each step
# call is made on the chain of files repositories opened to be written to. To cover a new case (e.g. one a user's
# compile report shows), add a line to `WRITES`, `READS` or `STEPS`.
const COMPILE_CASES = vcat(
    CompileCase[
        CompileCase("$(name).$(storage)", storage, call) for storage in ("memory", "files", "write_chain") for
        (name, call) in WRITES
    ],
    CompileCase[
        CompileCase("$(name).$(storage)", storage, call) for
        storage in ("memory", "files", "files_chain", "write_chain", "packed") for (name, call) in READS
    ],
    CompileCase[CompileCase("$(name).write_chain", "write_chain", call) for (name, call) in STEPS],
    CompileCase[CompileCase("get_matrix_then_empty_cache.packed", "packed", get_matrix_then_empty_cache)],
    CompileCase[CompileCase("copy_all_into_cells_subset.packed", "packed", copy_all_into_cells_subset)],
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
