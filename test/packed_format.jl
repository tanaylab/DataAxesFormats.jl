# Round-trip helpers shared by per-backend packed-write tests (`test/zarr_packed.jl`, future `test/files_packed.jl`,
# `test/h5df_packed.jl`, etc.). Each helper opens a writable daf via `create_daf(path; packed)`, writes a representative
# property at a fixed test shape, asserts the round-trip equality, then yields `(daf, path)` to the caller's `action`
# block for backend-specific introspection (chunk shape on disk, compressor type, dataset-level marker file, etc.).

# A weak reference to the materialization of a lazy `array`. This is a separate function so that no local variable of
# the caller keeps the materialization alive.
@noinline function weak_materialization(array::AbstractArray)::WeakRef
    return WeakRef(plain_array(array))
end

# Wait until all the other `n_columns - 1` columns were written, as counted by `n_written_columns`, or for 2 seconds.
# A writer that waits for the turn of the column that calls this stops at its window, so this then waits the 2 seconds.
function wait_for_other_columns(n_written_columns::Threads.Atomic{Int}, n_columns::Integer)::Nothing
    start_time = time()
    while n_written_columns[] < n_columns - 1 && time() - start_time < 2
        sleep(0.01)
    end
    return nothing
end

# The name and constructor of a new daf of each format, flat and packed, in the directory `path`.
function new_destinations(path::AbstractString)::Vector{Tuple{String, Function}}
    return [
        ("memory", () -> MemoryDaf(; name = "memory!")),
        ("files_flat", () -> FilesDaf(joinpath(path, "flat.daf"), "w+"; name = "files_flat!", packed = false)),
        ("files_packed", () -> FilesDaf(joinpath(path, "packed.daf"), "w+"; name = "files_packed!", packed = true)),
        ("zip_flat", () -> ZipDaf(joinpath(path, "flat.daf.zip"), "w+"; name = "zip_flat!", packed = false)),
        ("zip_packed", () -> ZipDaf(joinpath(path, "packed.daf.zip"), "w+"; name = "zip_packed!", packed = true)),
        ("zarr_flat", () -> ZarrDaf(joinpath(path, "flat.daf.zarr"), "w+"; name = "zarr_flat!", packed = false)),
        ("zarr_packed", () -> ZarrDaf(joinpath(path, "packed.daf.zarr"), "w+"; name = "zarr_packed!", packed = true)),
        ("h5df_flat", () -> H5df(joinpath(path, "flat.h5df"), "w+"; name = "h5df_flat!", packed = false)),
        ("h5df_packed", () -> H5df(joinpath(path, "packed.h5df"), "w+"; name = "h5df_packed!", packed = true)),
    ]
end

function with_packed_dense_matrix_round_trip(action::Function, create_daf::Function)::Nothing
    # 4096 x 3 Float32: per-column 16 KB >= threshold; `chunks_for` returns `(2048, 1)`, so 6 chunks.
    mktempdir() do path
        n_rows = 4096
        n_cols = 3
        original = Matrix{Float32}(reshape(Float32.(1:(n_rows * n_cols)), n_rows, n_cols))
        daf = create_daf(path; packed = true)
        add_axis!(daf, "row", ["r$(index)" for index in 1:n_rows])
        add_axis!(daf, "col", ["c$(index)" for index in 1:n_cols])
        set_matrix!(daf, "row", "col", "data", original; relayout = false)
        @test get_matrix(daf, "row", "col", "data") == original
        action(daf, path)
        return nothing
    end
    return nothing
end

# Verify that the matrix of `with_packed_dense_matrix_round_trip` is read lazily from a local packed format. The lazy
# array is returned as-is, since it is read-only by itself; `densify` of it is read-only too. A whole read pools no
# chunks. A row read pools the chunk it used in each column.
function verify_lazy_dense_matrix_pooling(daf::DafReader)::Nothing
    empty_cache!(daf)
    named = get_matrix(daf, "row", "col", "data")
    lazy = named.array
    @test lazy isa DataAxesFormats.PackedFormat.ChunkedArray
    @test is_read_only_array(named)
    pool = DataAxesFormats.PackedFormat.LOCAL_CHUNK_POOL
    n_pooled_chunks() = count(key -> key[1] == lazy.source_id, keys(pool.chunks))
    @test collect(lazy) == Matrix{Float32}(reshape(Float32.(1:(4096 * 3)), 4096, 3))
    @test n_pooled_chunks() == 0
    @test lazy[5, :] == Float32[5, 4096 + 5, 2 * 4096 + 5]
    @test n_pooled_chunks() == 3
    @test is_read_only_array(densify(named))
    return nothing
end

# Verify that `empty_cache!` releases the pooled chunks and the materialization of the lazy matrix of
# `with_packed_dense_matrix_round_trip`, and that the lazy matrix refuses to be read after its property is overwritten.
# A `densify` snapshot stays valid.
function verify_lazy_dense_matrix_invalidation(daf::DafWriter)::Nothing
    empty_cache!(daf)
    lazy = get_matrix(daf, "row", "col", "data").array
    pool = DataAxesFormats.PackedFormat.LOCAL_CHUNK_POOL
    n_pooled_chunks() = count(key -> key[1] == lazy.source_id, keys(pool.chunks))
    @test lazy[5, :] == Float32[5, 4096 + 5, 2 * 4096 + 5]
    @test n_pooled_chunks() == 3
    dense = densify(lazy)

    empty_cache!(daf)
    @test n_pooled_chunks() == 0
    @test DataAxesFormats.PackedFormat.existing_materialization(lazy.materialization_cell) === nothing
    @test lazy[5, :] == Float32[5, 4096 + 5, 2 * 4096 + 5]

    set_matrix!(daf, "row", "col", "data", zeros(Float32, 4096, 3); overwrite = true, relayout = false)
    @test n_pooled_chunks() == 0
    @test_throws "modified after" lazy[5, :]
    @test_throws "modified after" densify(lazy)
    @test_throws "modified after" plain_array(lazy)
    @test dense[5, :] == Float32[5, 4096 + 5, 2 * 4096 + 5]
    return nothing
end

# Verify that `read_chunks_in_parallel!` reads each of the `ranges_list` of a lazy `ChunkedArray` as the `expected`
# values, in pieces of one chunk and of two chunks along the last dimension, and that it declines a read of a single
# piece. Each of the ranges spans at least three chunks along the last dimension. Inside a parallel loop it declines
# every read.
function verify_parallel_chunk_reads(
    lazy::DataAxesFormats.PackedFormat.ChunkedArray{T, N},
    expected::AbstractArray{T, N},
    ranges_list::AbstractVector,
)::Nothing where {T, N}
    read_chunks_in_parallel! = DataAxesFormats.PackedFormat.read_chunks_in_parallel!
    is_parallel_expected = max_concurrent_workers() > 1
    chunk_length = lazy.chunk_shape[N]
    for ranges in ranges_list
        n_chunks = cld(last(ranges[N]), chunk_length) - div(first(ranges[N]) - 1, chunk_length)
        @assert n_chunks >= 3
        chunk_slab_bytes = chunk_length * sizeof(T) * prod(length, ranges[1:(N - 1)]; init = 1)
        for n_chunks_per_piece in (1, 2)
            destination = Array{T, N}(undef, length.(ranges))
            piece_bytes = n_chunks_per_piece * chunk_slab_bytes
            @test read_chunks_in_parallel!(lazy, destination, ranges; piece_bytes) == is_parallel_expected
            if is_parallel_expected
                @test destination == expected[ranges...]
            end
        end
        destination = Array{T, N}(undef, length.(ranges))
        @test !read_chunks_in_parallel!(lazy, destination, ranges; piece_bytes = n_chunks * chunk_slab_bytes)
    end
    return nothing
end

function with_packed_dense_vector_round_trip(action::Function, create_daf::Function)::Nothing
    # 10,000-element Float32: 40 KB >= threshold; `chunks_for` returns `(2048,)`, so 5 chunks.
    mktempdir() do path
        n_elements = 10_000
        original = Float32.(1:n_elements)
        daf = create_daf(path; packed = true)
        add_axis!(daf, "elem", ["e$(index)" for index in 1:n_elements])
        set_vector!(daf, "elem", "data", original)
        @test get_vector(daf, "elem", "data") == original
        action(daf, path)
        return nothing
    end
    return nothing
end

function with_packed_sparse_matrix_round_trip(action::Function, create_daf::Function)::Nothing
    # 8192 x 4 Float32 sparse matrix with one nonzero per row, so `nnz = 32,768`. `nzval` (32,768 x 4 bytes = 128 KB)
    # and `rowval` (same byte size at Int32) both clear the threshold and pack with `chunk_shape = (2048,)`; `colptr`
    # (5 entries x 4 bytes = 20 bytes) stays flat.
    mktempdir() do path
        n_rows = 8192
        n_cols = 4
        # Diagonal-like nonzero placement: each column gets the rows `[1, 2, ..., n_rows]` with values `column * row`.
        column_pointers = Int32[1 + (column_index - 1) * n_rows for column_index in 1:(n_cols + 1)]
        row_indices = Int32[((position - 1) % n_rows) + 1 for position in 1:(n_cols * n_rows)]
        nz_values = Float32[
            (div(position - 1, n_rows) + 1) * (((position - 1) % n_rows) + 1) for position in 1:(n_cols * n_rows)
        ]
        original = SparseMatrixCSC{Float32, Int32}(n_rows, n_cols, column_pointers, row_indices, nz_values)
        daf = create_daf(path; packed = true)
        add_axis!(daf, "row", ["r$(index)" for index in 1:n_rows])
        add_axis!(daf, "col", ["c$(index)" for index in 1:n_cols])
        set_matrix!(daf, "row", "col", "data", original; relayout = false)
        @test get_matrix(daf, "row", "col", "data") == original
        action(daf, path)
        return nothing
    end
    return nothing
end

# Verify that the lazy matrix of `with_packed_sparse_matrix_round_trip` is returned as-is, since it is read-only by
# itself, and that `plain_array` of it is its shared materialization. Verify that it refuses to be read after its
# property is overwritten, while a column subset read from it earlier stays valid.
function verify_lazy_sparse_matrix_invalidation(daf::DafWriter)::Nothing
    empty_cache!(daf)
    named = get_matrix(daf, "row", "col", "data")
    lazy = named.array
    @test lazy isa LazySparseMatrix
    @test is_read_only_array(named)
    columns = lazy[:, 2:3]
    @test nnz(columns) == 2 * 8192
    @test plain_array(lazy) === convert(SparseMatrixCSC, lazy)

    set_matrix!(daf, "row", "col", "data", spzeros(Float32, Int32, 8192, 4); overwrite = true, relayout = false)
    @test_throws "modified after" nonzeros(lazy)
    @test_throws "modified after" lazy[1, 1]
    @test_throws "modified after" lazy[:, 2]
    @test nonzeros(columns)[1] == 2
    return nothing
end

function with_packed_string_vector_round_trip(action::Function, create_daf::Function)::Nothing
    # 30,000 strings x 16-byte estimate, about 480 KB >= threshold; `chunks_for` returns `(512,)` as the inner-chunk
    # shape of the single sharded array.
    mktempdir() do path
        n_elements = 30_000
        gene_names = ["gene_$(index)" for index in 1:n_elements]
        daf = create_daf(path; packed = true)
        add_axis!(daf, "gene", gene_names)
        set_vector!(daf, "gene", "label", gene_names)
        @test get_vector(daf, "gene", "label") == gene_names
        action(daf, path)
        return nothing
    end
    return nothing
end

function populate_packed_round_trip!(
    daf::DafWriter,
    n_rows::Int,
    n_cols::Int,
)::Tuple{Dict{String, AbstractVector}, Dict{String, AbstractMatrix}}
    # Shared property set used by the unzip and zip equivalence tests. Writes every combination of number or string
    # elements, dense or sparse storage, and packed or flat encoding, both as a vector on `row` and as a matrix on
    # (`row`, `col`). The name of each property is `<element>_<storage>_<encoding>`. Also writes a `Bool` sparse vector,
    # which stores no values. With `n_rows = 4096`, each packed property clears the packed threshold. The sparse strings
    # have one non-empty value in 8: that is sparse enough to be stored sparse, and still has enough values to pack.
    # Returns the originals, keyed by property name, for the read-side verifier.
    vector_per_kind = Dict{String, AbstractVector}(
        "number_dense" => Float32.(1:n_rows),
        "number_sparse" => sparse(Float32[isodd(row) ? row : 0 for row in 1:n_rows]),
        "string_dense" => ["row_$(row)" for row in 1:n_rows],
        "string_sparse" => [row % 8 == 0 ? "row_$(row)" : "" for row in 1:n_rows],
    )

    add_axis!(daf, "row", ["r$(index)" for index in 1:n_rows])
    add_axis!(daf, "col", ["c$(index)" for index in 1:n_cols])

    expected_vectors = Dict{String, AbstractVector}()
    expected_matrices = Dict{String, AbstractMatrix}()
    for (kind, vector) in vector_per_kind
        matrix = hcat([isodd(column) ? vector : reverse(vector) for column in 1:n_cols]...)
        for (encoding, packed) in (("packed", true), ("flat", false))
            name = "$(kind)_$(encoding)"
            set_vector!(daf, "row", name, vector; packed)
            set_matrix!(daf, "row", "col", name, matrix; relayout = false, packed)
            expected_vectors[name] = vector
            expected_matrices[name] = matrix
        end
    end

    bool_vector = sparse(Bool[isodd(row) for row in 1:n_rows])
    set_vector!(daf, "row", "bool_sparse", bool_vector; packed = false)
    expected_vectors["bool_sparse"] = bool_vector

    return (expected_vectors, expected_matrices)
end

function verify_packed_round_trip(
    daf::DafReader,
    expected::Tuple{Dict{String, AbstractVector}, Dict{String, AbstractMatrix}};
    is_packing_supported::Bool = true,
)::Nothing
    expected_vectors, expected_matrices = expected
    for (name, vector) in expected_vectors
        values = get_vector(daf, "row", name)
        @test values == vector
        if !startswith(name, "string_")
            @test issparse(canonical_array(values)) == contains(name, "_sparse")
        end
    end
    for (name, matrix) in expected_matrices
        values = get_matrix(daf, "row", "col", name; relayout = false)
        @test values == matrix
        if !startswith(name, "string_")
            @test issparse(canonical_array(values)) == contains(name, "_sparse")
        end
    end
    for name in keys(expected_vectors)
        verify_vector_metadata(daf, "row", name; is_packed = is_packing_supported && endswith(name, "_packed"))
    end
    for name in keys(expected_matrices)
        verify_matrix_metadata(daf, "row", "col", name; is_packed = is_packing_supported && endswith(name, "_packed"))
    end
    return nothing
end

function test_metadata_leaf(create_daf::Function)::Nothing
    # 10 000 rows: each Float32 vector (40 KB) and each Float32 matrix column clears the packed threshold.
    mktempdir() do path
        n_rows = 10_000
        dense_vector = Float32.(1:n_rows)
        dense_matrix = ones(Float32, n_rows, 2)
        daf = create_daf(path; packed = true)
        add_axis!(daf, "row", ["r$(index)" for index in 1:n_rows])
        add_axis!(daf, "col", ["c1", "c2"])
        set_vector!(daf, "row", "dense_packed", dense_vector)
        set_vector!(daf, "row", "dense_flat", dense_vector; packed = false)
        set_vector!(daf, "row", "sparse_packed", sparse(dense_vector))
        set_vector!(daf, "row", "sparse_flat", sparse(dense_vector); packed = false)
        set_matrix!(daf, "row", "col", "dense_packed", dense_matrix; relayout = false)
        set_matrix!(daf, "row", "col", "dense_flat", dense_matrix; relayout = false, packed = false)
        set_matrix!(daf, "row", "col", "sparse_packed", sparse_matrix_csc(dense_matrix); relayout = false)
        set_matrix!(daf, "row", "col", "sparse_flat", sparse_matrix_csc(dense_matrix); relayout = false, packed = false)
        for name in ("dense_packed", "dense_flat", "sparse_packed", "sparse_flat")
            verify_vector_metadata(daf, "row", name; is_packed = endswith(name, "_packed"))
            verify_matrix_metadata(daf, "row", "col", name; is_packed = endswith(name, "_packed"))
        end
        return nothing
    end
    return nothing
end

function test_packed_strings(create_daf::Function)::Nothing
    # 4096 rows: each dense string column (4096 x 16-byte estimate) and the 512 non-empty values of each mostly-empty
    # string column clear the packed threshold. One non-empty value in 8 is sparse enough to be stored sparse.
    mktempdir() do path
        n_rows = 4096
        dense_vector = ["cell_$(index)" for index in 1:n_rows]
        sparse_vector = [index % 8 == 0 ? "cell_$(index)" : "" for index in 1:n_rows]
        dense_matrix = hcat(dense_vector, reverse(dense_vector))
        sparse_matrix = hcat(sparse_vector, reverse(sparse_vector))
        daf = create_daf(path; packed = true)
        add_axis!(daf, "row", ["r$(index)" for index in 1:n_rows])
        add_axis!(daf, "col", ["c1", "c2"])
        for (prefix, packed) in (("packed", true), ("flat", false))
            set_vector!(daf, "row", "$(prefix)_dense", dense_vector; packed)
            set_vector!(daf, "row", "$(prefix)_sparse", sparse_vector; packed)
            set_matrix!(daf, "row", "col", "$(prefix)_dense", dense_matrix; relayout = false, packed)
            set_matrix!(daf, "row", "col", "$(prefix)_sparse", sparse_matrix; relayout = false, packed)
        end

        daf = create_daf(path, "r")
        for (prefix, is_packed) in (("packed", true), ("flat", false))
            for kind in ("dense", "sparse")
                verify_vector_metadata(daf, "row", "$(prefix)_$(kind)"; is_packed)
                verify_matrix_metadata(daf, "row", "col", "$(prefix)_$(kind)"; is_packed)
            end
        end
        for prefix in ("packed", "flat")
            @test get_vector(daf, "row", "$(prefix)_dense") == dense_vector
            @test get_vector(daf, "row", "$(prefix)_sparse") == sparse_vector
            @test get_matrix(daf, "row", "col", "$(prefix)_dense"; relayout = false) == dense_matrix
            @test get_matrix(daf, "row", "col", "$(prefix)_sparse"; relayout = false) == sparse_matrix
        end
        return nothing
    end
    return nothing
end

function test_packed_empty_sparse(create_daf::Function)::Nothing
    # With a 1 KB threshold, the Float32 `nzval` of each property (512 or 1024 entries) clears it.
    saved_target = DAF_PACKED_TARGET_CHUNK_KB
    try
        DataAxesFormats.PackedFormat.DAF_PACKED_TARGET_CHUNK_KB = 1
        mktempdir() do path
            n_rows = 1024
            expected_vector = SparseVector(n_rows, collect(Int32, 1:2:n_rows), Float32.(1:2:n_rows))
            expected_matrix = sparse_matrix_csc(hcat(expected_vector, expected_vector))
            daf = create_daf(path)
            add_axis!(daf, "row", ["r$(index)" for index in 1:n_rows])
            add_axis!(daf, "col", ["c1", "c2"])
            for (name, packed) in (("packed", true), ("flat", false))
                empty_sparse_vector!(daf, "row", name, Float32, nnz(expected_vector), Int32; packed) do nzind, nzval
                    nzind .= expected_vector.nzind
                    nzval .= expected_vector.nzval
                    return nothing
                end
                empty_sparse_matrix!(
                    daf,
                    "row",
                    "col",
                    name,
                    Float32,
                    nnz(expected_matrix),
                    Int32;
                    relayout = false,
                    packed,
                ) do colptr, rowval, nzval
                    copy_columns!(colptr, rowval, nzval, expected_matrix)
                    return nothing
                end
            end

            daf = create_daf(path, "r")
            for name in ("packed", "flat")
                verify_vector_metadata(daf, "row", name; is_packed = name == "packed")
                verify_matrix_metadata(daf, "row", "col", name; is_packed = name == "packed")
            end
            for name in ("packed", "flat")
                @test get_vector(daf, "row", name) == expected_vector
                @test get_matrix(daf, "row", "col", name; relayout = false) == expected_matrix
            end
            return nothing
        end
    finally
        DataAxesFormats.PackedFormat.DAF_PACKED_TARGET_CHUNK_KB = saved_target
    end
    return nothing
end

function test_packed_relayout(create_daf::Function)::Nothing
    # With a 1 KB threshold, each Float32 column of the 512 x 300 dense matrix (2 KB) and of its 300 x 512 relayout
    # (1.2 KB) clears it. So do the `nzval`s of the half-zero sparse matrix and of its relayout.
    saved_target = DAF_PACKED_TARGET_CHUNK_KB
    try
        DataAxesFormats.PackedFormat.DAF_PACKED_TARGET_CHUNK_KB = 1
        mktempdir() do path
            n_rows = 512
            n_columns = 300
            dense_matrix = Float32.(reshape(1:(n_rows * n_columns), n_rows, n_columns))
            sparse_matrix = sparse_matrix_csc(Float32[isodd(row) ? row : 0 for row in 1:n_rows, _ in 1:n_columns])
            daf = create_daf(path; packed = true)
            add_axis!(daf, "row", ["r$(index)" for index in 1:n_rows])
            add_axis!(daf, "col", ["c$(index)" for index in 1:n_columns])
            set_matrix!(daf, "row", "col", "dense", dense_matrix)
            set_matrix!(daf, "row", "col", "sparse", sparse_matrix)

            daf = create_daf(path, "r")
            verify_matrix_metadata(daf, "col", "row", "dense"; is_packed = true)
            verify_matrix_metadata(daf, "col", "row", "sparse"; is_packed = true)
            @test get_matrix(daf, "col", "row", "dense"; relayout = false) == transpose(dense_matrix)
            @test get_matrix(daf, "col", "row", "sparse"; relayout = false) == transpose(sparse_matrix)
            return nothing
        end
    finally
        DataAxesFormats.PackedFormat.DAF_PACKED_TARGET_CHUNK_KB = saved_target
    end
    return nothing
end

function test_packed_lazy_relayout(create_daf::Function)::Nothing
    # The relayout of a stored packed matrix reads it lazily, in bands of its rows. A 1,000 KB budget makes bands of
    # 426 rows of the 2,000 x 600 matrix, the last of them partial. The default budget holds the whole matrix in one
    # band, so the relayout allocates about the size of its result. A matrix whose values a caller holds in memory is
    # read from them instead.
    saved_target = DAF_PACKED_TARGET_CHUNK_KB
    saved_budget = TanayLabUtilities.MatrixLayouts.RELAYOUT_BUDGET_KB
    try
        DataAxesFormats.PackedFormat.DAF_PACKED_TARGET_CHUNK_KB = 1
        mktempdir() do path
            n_rows = 2000
            n_columns = 600
            dense_matrix = Float32.(reshape(1:(n_rows * n_columns), n_rows, n_columns))
            daf = create_daf(path; packed = true)
            add_axis!(daf, "row", ["r$(index)" for index in 1:n_rows])
            add_axis!(daf, "col", ["c$(index)" for index in 1:n_columns])
            set_matrix!(daf, "row", "col", "banded", dense_matrix; relayout = false)
            set_matrix!(daf, "row", "col", "whole", dense_matrix; relayout = false)
            set_matrix!(daf, "row", "col", "held", dense_matrix; relayout = false)

            held_values = plain_array(get_matrix(daf, "row", "col", "held"; relayout = false))
            relayout_matrix!(daf, "row", "col", "held")
            @test get_matrix(daf, "col", "row", "held"; relayout = false) == transpose(held_values)

            TanayLabUtilities.MatrixLayouts.RELAYOUT_BUDGET_KB = 1000
            relayout_matrix!(daf, "row", "col", "banded")
            verify_matrix_metadata(daf, "col", "row", "banded"; is_packed = true)
            @test get_matrix(daf, "col", "row", "banded"; relayout = false) == transpose(dense_matrix)

            TanayLabUtilities.MatrixLayouts.RELAYOUT_BUDGET_KB = saved_budget
            n_allocated_bytes = @allocated relayout_matrix!(daf, "row", "col", "whole")
            @test get_matrix(daf, "col", "row", "whole"; relayout = false) == transpose(dense_matrix)
            @test n_allocated_bytes < 3 * sizeof(dense_matrix)
            return nothing
        end
    finally
        DataAxesFormats.PackedFormat.DAF_PACKED_TARGET_CHUNK_KB = saved_target
        TanayLabUtilities.MatrixLayouts.RELAYOUT_BUDGET_KB = saved_budget
    end
    return nothing
end

function with_packed_streaming_dense_matrix_fill(
    action::Function,
    create_daf::Function;
    n_rows::Int = 4096,
    n_cols::Int = 3,
)::Nothing
    # Streaming-fill round-trip: `empty_dense_matrix!(...; packed = true)` returns a `PackedDenseMatrix` wrapper that
    # streams chunks to the per-property `.zip` file as columns finalize. Default 4096 x 3 Float32 hits the standard
    # `chunk_shape = (2048, 1)`; pass `n_rows = 5000` to exercise the partial-tail tile (`n_rows % 2048 != 0`) where the
    # encoder pads the last tile to `n_chunk_rows` with `zero(T)` before submitting.
    mktempdir() do path
        original = Matrix{Float32}(reshape(Float32.(1:(n_rows * n_cols)), n_rows, n_cols))
        daf = create_daf(path; packed = true)
        add_axis!(daf, "row", ["r$(index)" for index in 1:n_rows])
        add_axis!(daf, "col", ["c$(index)" for index in 1:n_cols])
        empty_dense_matrix!(daf, "row", "col", "data", Float32; packed = true) do filled
            parallel_loop_wo_rng(1:n_cols; name = "streaming_fill_columns", policy = :static) do column_index
                @views filled[:, column_index] .= original[:, column_index]
            end
        end
        @test get_matrix(daf, "row", "col", "data") == original
        action(daf, path)
        return nothing
    end
    return nothing
end

function with_packed_streaming_sparse_matrix_fill(
    action::Function,
    create_daf::Function;
    nzval_of::Function = row -> Float32(row),
    is_reversed::Bool = false,
)::Nothing
    # Streaming-fill round-trip: `empty_sparse_matrix!(...; packed = true)` returns a `rowval` and an `nzval` that
    # encode each chunk as soon as all its elements were written. Each of the 16 columns of 4096 rows stores every
    # fourth row, so the 16,384 stored values span several chunks of each component. If `is_reversed`, the columns are
    # written last to first, so the chunks complete out of order.
    mktempdir() do path
        n_rows = 4096
        n_cols = 16
        n_stored_per_column = length(1:4:n_rows)
        original_colptr = collect(1:n_stored_per_column:(n_cols * n_stored_per_column + 1))
        original_rowval = repeat(collect(1:4:n_rows), n_cols)
        original = SparseMatrixCSC(n_rows, n_cols, original_colptr, original_rowval, map(nzval_of, original_rowval))
        daf = create_daf(path; packed = true)
        add_axis!(daf, "row", ["r$(index)" for index in 1:n_rows])
        add_axis!(daf, "col", ["c$(index)" for index in 1:n_cols])
        empty_sparse_matrix!(
            daf,
            "row",
            "col",
            "data",
            eltype(original),
            nnz(original);
            packed = true,
        ) do colptr, rowval, nzval
            if is_reversed
                colptr .= original.colptr
                for column in n_cols:-1:1
                    first_stored = original.colptr[column]
                    n_stored = original.colptr[column + 1] - first_stored
                    copyto!(rowval, first_stored, original.rowval, first_stored, n_stored)
                    copyto!(nzval, first_stored, original.nzval, first_stored, n_stored)
                end
            else
                copy_columns!(colptr, rowval, nzval, original)
            end
            return nothing
        end
        @test get_matrix(daf, "row", "col", "data") == original
        action(daf, path)
        return nothing
    end
    return nothing
end

function with_packed_empty_dense_vector_round_trip(action::Function, create_daf::Function)::Nothing
    # `empty_dense_vector!(...; packed = true)` allocates the full `Vector{T}` in RAM, the user fills it via the public
    # API, and `format_filled_*!` encodes the buffer to a `.zip` at finalize.
    mktempdir() do path
        n_elements = 10_000
        original = Float32.(1:n_elements)
        daf = create_daf(path; packed = true)
        add_axis!(daf, "elem", ["e$(index)" for index in 1:n_elements])
        empty_dense_vector!(daf, "elem", "data", Float32; packed = true) do filled
            return filled .= original
        end
        @test get_vector(daf, "elem", "data") == original
        action(daf, path)
        return nothing
    end
    return nothing
end

function with_below_threshold_matrix_round_trip(action::Function, create_daf::Function)::Nothing
    # 100 x 100 Float32: per-column 400 bytes < threshold; `chunks_for` returns `nothing`. The writer falls back to the
    # flat single-chunk encoding even though `packed = true` was requested.
    mktempdir() do path
        n_rows = 100
        n_cols = 100
        original = Matrix{Float32}(reshape(Float32.(1:(n_rows * n_cols)), n_rows, n_cols))
        daf = create_daf(path; packed = true)
        add_axis!(daf, "row", ["r$(index)" for index in 1:n_rows])
        add_axis!(daf, "col", ["c$(index)" for index in 1:n_cols])
        set_matrix!(daf, "row", "col", "data", original; relayout = false)
        @test get_matrix(daf, "row", "col", "data") == original
        action(daf, path)
        return nothing
    end
    return nothing
end

function with_unpacked_dense_matrix_round_trip(action::Function, create_daf::Function)::Nothing
    # Same shape as `with_packed_dense_matrix_round_trip` but `packed = false`: the dataset-level packing default is
    # off, so the property writes through the flat single-chunk encoding inside a v1.1-marked dataset.
    mktempdir() do path
        n_rows = 4096
        n_cols = 3
        original = Matrix{Float32}(reshape(Float32.(1:(n_rows * n_cols)), n_rows, n_cols))
        daf = create_daf(path; packed = false)
        add_axis!(daf, "row", ["r$(index)" for index in 1:n_rows])
        add_axis!(daf, "col", ["c$(index)" for index in 1:n_cols])
        set_matrix!(daf, "row", "col", "data", original; relayout = false)
        @test get_matrix(daf, "row", "col", "data") == original
        action(daf, path)
        return nothing
    end
    return nothing
end

function with_zarr_legacy_v1_0_round_trip(action::Function, create_daf::Function)::Nothing
    # Build a v1.0-marked ZarrDaf by temporarily setting `ZarrFormat.MINOR_VERSION = 0` during creation, restore the
    # global, drop the writable handle so the process-wide `MmapZipStore` weak cache (no-op for `DirectoryStore`)
    # releases it, then reopen read-only to exercise the new code's v1.0 read-compat path. The dataset's flat
    # below-threshold layout is byte-equivalent between v1.0 and v1.1. Only the marker differs.
    mktempdir() do path
        n_rows = 100
        n_cols = 5
        original_matrix = Matrix{Float32}(reshape(Float32.(1:(n_rows * n_cols)), n_rows, n_cols))
        original_vector = Float32.(1:n_rows)

        saved_minor = DataAxesFormats.ZarrFormat.MINOR_VERSION
        try
            DataAxesFormats.ZarrFormat.MINOR_VERSION = UInt8(0)
            daf = create_daf(path; packed = false)
            add_axis!(daf, "row", ["r$(index)" for index in 1:n_rows])
            add_axis!(daf, "col", ["c$(index)" for index in 1:n_cols])
            set_matrix!(daf, "row", "col", "data", original_matrix; relayout = false)
            set_vector!(daf, "row", "score", original_vector)
        finally
            DataAxesFormats.ZarrFormat.MINOR_VERSION = saved_minor
        end
        GC.gc()

        legacy_daf = create_daf(path, "r")
        @test get_matrix(legacy_daf, "row", "col", "data") == original_matrix
        @test get_vector(legacy_daf, "row", "score") == original_vector
        action(legacy_daf, path)
        return nothing
    end
    return nothing
end

nested_test("packed_format") do
    nested_test("globals") do
        @test DAF_PACKED_TARGET_CHUNK_KB == 8
        @test DAF_PACKED_COMPRESSION == :blosc_zstd_bitshuffle
        @test DAF_PACKED_COMPRESSION_LEVEL == 5
        @test DAF_PACKED_LOCAL_CACHE_KB == 524288
        @test DAF_PACKED_HTTP_CACHE_KB == 1048576
    end

    nested_test("packed_target_chunk_bytes") do
        @test DataAxesFormats.PackedFormat.packed_target_chunk_bytes() == 8 * 1024
    end

    nested_test("compressor_for") do
        nested_test("default") do
            codec = DataAxesFormats.PackedFormat.compressor_for()
            @test codec.compression == DAF_PACKED_COMPRESSION
            @test codec.compression_level == DAF_PACKED_COMPRESSION_LEVEL
        end

        nested_test("explicit_codec") do
            codec = DataAxesFormats.PackedFormat.compressor_for(:gzip)
            @test codec.compression == :gzip
            @test codec.compression_level == DAF_PACKED_COMPRESSION_LEVEL
        end

        nested_test("explicit_level") do
            codec = DataAxesFormats.PackedFormat.compressor_for(:zstd, 7)
            @test codec.compression == :zstd
            @test codec.compression_level == 7
        end

        nested_test("supported_codecs") do
            for codec_symbol in (:blosc_zstd_bitshuffle, :blosc_lz4_bitshuffle, :zstd, :gzip, :gzip_shuffle)
                result = DataAxesFormats.PackedFormat.compressor_for(codec_symbol)
                @test result.compression == codec_symbol
            end
        end

        nested_test("unsupported_codec") do
            @test_throws "unsupported packed compression codec: :snappy" DataAxesFormats.PackedFormat.compressor_for(
                :snappy,
            )
            compressor_for = DataAxesFormats.PackedFormat.compressor_for
            @test_throws "unsupported packed compression codec: :zstd_bitshuffle" compressor_for(:zstd_bitshuffle)
        end

        nested_test("error_lists_supported") do
            try
                DataAxesFormats.PackedFormat.compressor_for(:bogus)
                @test false  # should have thrown
            catch exception
                message = sprint(showerror, exception)
                @test occursin(":blosc_zstd_bitshuffle", message)
                @test occursin(":gzip", message)
                @test occursin(":zstd", message)
            end
        end

        nested_test("level_in_range_blosc") do
            @test DataAxesFormats.PackedFormat.compressor_for(:blosc_zstd_bitshuffle, 1).compression_level == 1
            @test DataAxesFormats.PackedFormat.compressor_for(:blosc_zstd_bitshuffle, 9).compression_level == 9
            @test_throws "out-of-range packed compression level: 0" DataAxesFormats.PackedFormat.compressor_for(
                :blosc_zstd_bitshuffle,
                0,
            )
            @test_throws "out-of-range packed compression level: 10" DataAxesFormats.PackedFormat.compressor_for(
                :blosc_zstd_bitshuffle,
                10,
            )
        end

        nested_test("level_in_range_zstd") do
            @test DataAxesFormats.PackedFormat.compressor_for(:zstd, 1).compression_level == 1
            @test DataAxesFormats.PackedFormat.compressor_for(:zstd, 22).compression_level == 22
            @test_throws "out-of-range packed compression level: 0" DataAxesFormats.PackedFormat.compressor_for(
                :zstd,
                0,
            )
            @test_throws "out-of-range packed compression level: 23" DataAxesFormats.PackedFormat.compressor_for(
                :zstd,
                23,
            )
        end

        nested_test("level_in_range_gzip") do
            @test DataAxesFormats.PackedFormat.compressor_for(:gzip, 1).compression_level == 1
            @test DataAxesFormats.PackedFormat.compressor_for(:gzip, 9).compression_level == 9
            @test_throws "out-of-range packed compression level: 0" DataAxesFormats.PackedFormat.compressor_for(
                :gzip,
                0,
            )
            @test_throws "out-of-range packed compression level: 10" DataAxesFormats.PackedFormat.compressor_for(
                :gzip,
                10,
            )
        end

        nested_test("level_error_lists_range") do
            try
                DataAxesFormats.PackedFormat.compressor_for(:zstd, 100)
                @test false  # should have thrown
            catch exception
                message = sprint(showerror, exception)
                @test occursin(":zstd", message)
                @test occursin("1:22", message)
            end
        end
    end

    nested_test("effective_sizeof") do
        @test DataAxesFormats.PackedFormat.effective_sizeof(Float32) == 4
        @test DataAxesFormats.PackedFormat.effective_sizeof(Bool) == 1
        @test DataAxesFormats.PackedFormat.effective_sizeof(Int64) == 8
        @test DataAxesFormats.PackedFormat.effective_sizeof(String) ==
              DataAxesFormats.PackedFormat.STRING_SIZEOF_ESTIMATE
        @test DataAxesFormats.PackedFormat.STRING_SIZEOF_ESTIMATE == 16
    end

    nested_test("chunks_for") do
        nested_test("not_packed_returns_nothing") do
            @test DataAxesFormats.PackedFormat.chunks_for((10,), Float32; is_packed = false) === nothing
            @test DataAxesFormats.PackedFormat.chunks_for((1_000_000,), Float32; is_packed = false) === nothing
            @test DataAxesFormats.PackedFormat.chunks_for((10, 20), Float32; is_packed = false) === nothing
            @test DataAxesFormats.PackedFormat.chunks_for((1_000_000, 30), Float32; is_packed = false) === nothing
        end

        # Default threshold = 8 KB = 8192 bytes; Float32 gives 2048 elements per chunk at threshold.
        # Sanity table (also serves as the design's worked examples):
        nested_test("vector_at_5x_target") do
            # 10000 x 4 = 40000 >= 8192, so pack; 5 chunks of 2048 elements.
            @test DataAxesFormats.PackedFormat.chunks_for((10_000,), Float32; is_packed = true) == (2048,)
        end

        nested_test("vector_packed_as_single_chunk") do
            # 2048 x 4 = 8192 = threshold, so pack as one chunk that equals the shape.
            @test DataAxesFormats.PackedFormat.chunks_for((2048,), Float32; is_packed = true) == (2048,)
        end

        nested_test("vector_below_threshold") do
            # 2047 x 4 = 8188 < 8192, so flat.
            @test DataAxesFormats.PackedFormat.chunks_for((2047,), Float32; is_packed = true) === nothing
        end

        nested_test("typical_bio_matrix_shape") do
            # 10000 x 30 Float32: per-column 40000 >= threshold, so row-chunked.
            @test DataAxesFormats.PackedFormat.chunks_for((10_000, 30), Float32; is_packed = true) == (2048, 1)
        end

        nested_test("short_column_matrix_stays_flat") do
            # 100 x 30000 Float32 (block x gene): per-column 400 < threshold; chunks of 400 bytes are not worth packing.
            @test DataAxesFormats.PackedFormat.chunks_for((100, 30_000), Float32; is_packed = true) === nothing
        end

        nested_test("single_row_matrix_stays_flat") do
            # 1 x 2049 Float32: per-column 4 < threshold, so flat. Avoids 2049 single-element chunks.
            @test DataAxesFormats.PackedFormat.chunks_for((1, 2049), Float32; is_packed = true) === nothing
        end

        nested_test("single_column_matrix_above_threshold") do
            # 2049 x 1 Float32: per-column 8196 >= threshold, so 2 chunks of (2048, 1) and (1, 1).
            @test DataAxesFormats.PackedFormat.chunks_for((2049, 1), Float32; is_packed = true) == (2048, 1)
        end

        nested_test("string_vector_above_threshold") do
            # 30000 strings x 16 (estimate) = 480000 >= threshold, so 60 chunks of 512 strings each.
            @test DataAxesFormats.PackedFormat.chunks_for((30_000,), String; is_packed = true) == (512,)
        end

        nested_test("string_vector_below_threshold") do
            # 100 x 16 = 1600 < 8192, so flat.
            @test DataAxesFormats.PackedFormat.chunks_for((100,), String; is_packed = true) === nothing
        end

        nested_test("uint8_one_byte_boundary") do
            # `UInt8` = 1 byte/element gives exact one-byte resolution at the threshold.
            @test DataAxesFormats.PackedFormat.chunks_for((8191,), UInt8; is_packed = true) === nothing
            @test DataAxesFormats.PackedFormat.chunks_for((8192,), UInt8; is_packed = true) == (8192,)
            @test DataAxesFormats.PackedFormat.chunks_for((8193,), UInt8; is_packed = true) == (8192,)
        end

        nested_test("respects_global_override") do
            saved_target = DAF_PACKED_TARGET_CHUNK_KB
            try
                DataAxesFormats.PackedFormat.DAF_PACKED_TARGET_CHUNK_KB = 16
                # 16 KB = 16384 bytes; Float32 gives 4096 elements at threshold.
                @test DataAxesFormats.PackedFormat.chunks_for((4095,), Float32; is_packed = true) === nothing
                @test DataAxesFormats.PackedFormat.chunks_for((4096,), Float32; is_packed = true) == (4096,)
                @test DataAxesFormats.PackedFormat.chunks_for((4097,), Float32; is_packed = true) == (4096,)
            finally
                DataAxesFormats.PackedFormat.DAF_PACKED_TARGET_CHUNK_KB = saved_target
            end
        end
    end

    nested_test("memory_packed_kwarg") do
        memory_packed = MemoryDaf(; name = "packed!", packed = true)
        @test memory_packed isa MemoryDaf
    end

    nested_test("relayout_explicit_packed") do
        daf = MemoryDaf(; name = "memory!")
        add_axis!(daf, "cell", ["A", "B", "C"])
        add_axis!(daf, "gene", ["X", "Y"])
        set_matrix!(daf, "cell", "gene", "UMIs", [1 2; 3 4; 5 6]; relayout = false)
        @test relayout_matrix!(daf, "cell", "gene", "UMIs"; packed = false) === nothing
    end

    nested_test("metadata") do
        mktempdir() do path
            # 10 000 cells: the Float32 vector (40 KB) and each Float32 matrix column clear the packed threshold.
            n_cells = 10_000
            daf = FilesDaf(joinpath(path, "test.daf"), "w+"; name = "files!", packed = true)
            add_axis!(daf, "cell", ["c$(index)" for index in 1:n_cells])
            add_axis!(daf, "gene", ["X", "Y"])
            set_vector!(daf, "cell", "age", Float32.(1:n_cells))
            set_matrix!(daf, "cell", "gene", "UMIs", ones(Float32, n_cells, 2); relayout = false)

            nested_test("read_only") do
                ro = read_only(daf)
                verify_vector_metadata(ro, "cell", "age"; is_packed = true)
                verify_matrix_metadata(ro, "cell", "gene", "UMIs"; is_packed = true)
                return nothing
            end

            nested_test("chain") do
                chain = chain_writer([daf]; name = "chain!")
                verify_vector_metadata(chain, "cell", "age"; is_packed = true)
                verify_matrix_metadata(chain, "cell", "gene", "UMIs"; is_packed = true)
                return nothing
            end

            nested_test("contract") do
                contract = Contract(;
                    axes = ["cell" => (RequiredInput, "description"), "gene" => (RequiredInput, "description")],
                    data = [
                        ("cell", "age") => (RequiredInput, Float32, "description"),
                        ("cell", "gene", "UMIs") => (RequiredInput, Float32, "description"),
                    ],
                )
                contract_daf = contractor("computation", contract, daf)
                verify_vector_metadata(contract_daf, "cell", "age"; is_packed = true)
                verify_matrix_metadata(contract_daf, "cell", "gene", "UMIs"; is_packed = true)
                return nothing
            end

            nested_test("view_identity") do
                view = viewer(daf; axes = [VIEW_ALL_AXES], data = [VIEW_ALL_VECTORS, VIEW_ALL_MATRICES])
                verify_vector_metadata(view, "cell", "age"; is_packed = true)
                verify_matrix_metadata(view, "cell", "gene", "UMIs"; is_packed = true)
                return nothing
            end

            nested_test("view_non_identity") do
                view = viewer(
                    daf;
                    data = [("cell", "age") => "@ cell : age", ("cell", "gene", "UMIs") => "@ cell @ gene :: UMIs"],
                )
                verify_vector_metadata(view, "cell", "age")
                verify_matrix_metadata(view, "cell", "gene", "UMIs")
                return nothing
            end

            return nothing
        end
    end

    nested_test("chain_writes") do
        mktempdir() do path
            # 10 000 cells: the Float32 vector (40 KB) and each Float32 matrix column clear the packed threshold.
            n_cells = 10_000
            daf = FilesDaf(joinpath(path, "test.daf"), "w+"; name = "files!", packed = true)
            add_axis!(daf, "cell", ["c$(index)" for index in 1:n_cells])
            add_axis!(daf, "gene", ["X", "Y"])
            chain = chain_writer([daf]; name = "chain!")
            set_vector!(chain, "cell", "age", Float32.(1:n_cells))
            set_matrix!(chain, "cell", "gene", "UMIs", ones(Float32, n_cells, 2); relayout = false)
            verify_vector_metadata(daf, "cell", "age"; is_packed = true)
            verify_matrix_metadata(daf, "cell", "gene", "UMIs"; is_packed = true)
            return nothing
        end
    end

    nested_test("view_tensor_identity_branch") do
        daf = MemoryDaf(; name = "memory!")
        add_axis!(daf, "cell", ["X", "Y"])
        add_axis!(daf, "gene", ["A", "B", "C"])
        add_axis!(daf, "batch", ["U", "V"])
        set_matrix!(daf, "gene", "cell", "U_is_high", [true false; false true; true false]; relayout = false)
        set_matrix!(daf, "gene", "cell", "V_is_high", [true true; false false; true false]; relayout = false)
        set_matrix!(daf, "gene", "cell", "score", [0.1 0.2; 0.3 0.4; 0.5 0.6]; relayout = false)
        view = viewer(
            daf;
            axes = [VIEW_ALL_AXES],
            data = [("batch", "gene", "cell", "is_high") => "=", ("gene", "cell", "score") => "@ gene @ cell : score"],
        )
        return verify_matrix_metadata(view, "gene", "cell", "U_is_high")
    end

    # Every write to a packed dense matrix is a whole column (or several), encoded as soon as it is written.
    nested_test("packed_dense_matrix") do
        encoded = Dict{Int, Vector{Float32}}()
        encoded_lock = ReentrantLock()
        function encoder(column::Int, values::Vector{Float32})::Nothing
            lock(encoded_lock) do
                encoded[column] = copy(values)
                return nothing
            end
            return nothing
        end
        matrix = DataAxesFormats.PackedFormat.PackedDenseMatrix{Float32}(4, 3, encoder)
        @test size(matrix) == (4, 3)
        @test eltype(matrix) === Float32

        nested_test("columns") do
            matrix[:, 1] .= Float32[1, 2, 3, 4]
            matrix[:, 2] = Float32[5, 6, 7, 8]
            view(matrix, :, 3) .= 9
            @test encoded == Dict(1 => Float32[1, 2, 3, 4], 2 => Float32[5, 6, 7, 8], 3 => Float32[9, 9, 9, 9])
            return nothing
        end

        nested_test("fill_column!") do
            fill_column!(matrix, 2) do buffer
                buffer .= 1:4
                return nothing
            end
            @test encoded == Dict(2 => Float32[1, 2, 3, 4])
            return nothing
        end

        nested_test("column_ranges") do
            matrix[:, 2:3] .= 7
            matrix[:, 1:2] = Float32[1 5; 2 6; 3 7; 4 8]
            @test encoded == Dict(1 => Float32[1, 2, 3, 4], 2 => Float32[5, 6, 7, 8], 3 => Float32[7, 7, 7, 7])
            return nothing
        end

        nested_test("whole") do
            matrix .= Float32[1 2 3]
            @test encoded == Dict(1 => Float32[1, 1, 1, 1], 2 => Float32[2, 2, 2, 2], 3 => Float32[3, 3, 3, 3])
            return nothing
        end

        nested_test("element_writes") do
            @test_throws "setindex! not defined" matrix[1, 2] = 5
            @test_throws "no method matching setindex!" view(matrix, :, 2)[1] = 5
            @test isempty(encoded)
            return nothing
        end
    end

    # Filling a packed matrix from more tasks than threads, each yielding between its column writes.
    nested_test("packed_dense_matrix_tasks") do
        mktempdir() do path
            n_rows = 4096
            n_columns = 64
            expected = Float32[column * 10_000 + row for row in 1:n_rows, column in 1:n_columns]
            daf = FilesDaf(joinpath(path, "test.daf"), "w+"; name = "files!", packed = true)
            add_axis!(daf, "row", ["r$(index)" for index in 1:n_rows])
            add_axis!(daf, "column", ["c$(index)" for index in 1:n_columns])
            empty_dense_matrix!(daf, "row", "column", "data", Float32; relayout = false) do filled
                @sync for first_column in 1:4:n_columns
                    Threads.@spawn for column in first_column:(first_column + 3)
                        filled[:, column] .= view(expected, :, column)
                        yield()
                    end
                end
                return nothing
            end
            @test get_matrix(daf, "row", "column", "data"; relayout = false) == expected
            return nothing
        end
    end

    # A column read fetches the byte range of its chunks at once, so the chunks of each column are kept next to each
    # other in the shard, even when the columns are filled in parallel.
    nested_test("packed_dense_matrix_contiguous_columns") do
        mktempdir() do path
            n_rows = 8192
            n_columns = 64
            expected = Float32[column * 10_000 + row for row in 1:n_rows, column in 1:n_columns]
            daf = FilesDaf(joinpath(path, "test.daf"), "w+"; name = "files!", packed = true)
            add_axis!(daf, "row", ["r$(index)" for index in 1:n_rows])
            add_axis!(daf, "column", ["c$(index)" for index in 1:n_columns])
            empty_dense_matrix!(daf, "row", "column", "data", Float32; relayout = false) do filled
                Threads.@threads for column in 1:n_columns
                    filled[:, column] .= view(expected, :, column)
                end
                return nothing
            end
            @test get_matrix(daf, "row", "column", "data"; relayout = false) == expected

            zip_reader = ZipArchives.ZipReader(read(joinpath(path, "test.daf/matrices/row/column/data.zip")))
            chunk_names = filter(name -> startswith(name, "c/"), ZipArchives.zip_names(zip_reader))
            offset_per_chunk_name = Dict(
                name => ZipArchives.zip_entry_data_offset(zip_reader, index) for
                (index, name) in enumerate(ZipArchives.zip_names(zip_reader)) if startswith(name, "c/")
            )
            sorted_chunk_names = sort(chunk_names; by = name -> offset_per_chunk_name[name])
            column_per_sorted_chunk = [split(name, "/")[2] for name in sorted_chunk_names]
            n_runs = 1 + count(1:(length(column_per_sorted_chunk) - 1)) do index
                return column_per_sorted_chunk[index] != column_per_sorted_chunk[index + 1]
            end
            @test length(chunk_names) > n_columns
            @test n_runs == n_columns
            return nothing
        end
    end

    # An in-memory `ZarrDaf` keeps its chunks in a `Dict`, so concurrent column writes must not corrupt it. A race shows
    # only sometimes, so the fill is repeated.
    nested_test("packed_dense_matrix_memory_zarr_tasks") do
        n_rows = 2048
        n_columns = 2048
        expected = Float32[column * 10_000 + row for row in 1:n_rows, column in 1:n_columns]
        n_correct = 0
        for _ in 1:10
            daf = ZarrDaf(; name = "memory!", packed = true)
            add_axis!(daf, "row", ["r$(index)" for index in 1:n_rows])
            add_axis!(daf, "column", ["c$(index)" for index in 1:n_columns])
            empty_dense_matrix!(daf, "row", "column", "data", Float32; relayout = false) do filled
                Threads.@threads for column in 1:n_columns
                    filled[:, column] = expected[:, column]
                end
                return nothing
            end
            empty_cache!(daf)
            if get_matrix(daf, "row", "column", "data"; relayout = false) == expected
                n_correct += 1
            end
        end
        @test n_correct == 10
    end

    # A packed matrix written in turn holds a bounded number of columns, even when its first column is late.
    nested_test("write_in_turn") do
        mktempdir() do path
            n_rows = 4096
            n_columns = 200
            n_stored_per_column = 1024
            for (name, create_daf) in new_destinations(path)
                if endswith(name, "_packed")
                    nested_test(name) do
                        nested_test("dense") do
                            expected = Float32[column * 10_000 + row for row in 1:n_rows, column in 1:n_columns]
                            daf = create_daf()
                            add_axis!(daf, "row", ["r$(index)" for index in 1:n_rows])
                            add_axis!(daf, "column", ["c$(index)" for index in 1:n_columns])
                            DataAxesFormats.PackedFormat.MAX_HELD_SHARD_BLOCKS[] = 0
                            n_written_columns = Threads.Atomic{Int}(0)
                            empty_dense_matrix!(daf, "row", "column", "data", Float32; relayout = false) do filled
                                parallel_loop_wo_rng(1:n_columns; name = "late_first_column") do column_index
                                    write_in_turn(filled, column_index) do
                                        if column_index == 1
                                            wait_for_other_columns(n_written_columns, n_columns)
                                        end
                                        fill_column!(filled, column_index) do column
                                            column .= view(expected, :, column_index)
                                            return nothing
                                        end
                                        Threads.atomic_add!(n_written_columns, 1)
                                        return nothing
                                    end
                                    return nothing
                                end
                                return nothing
                            end
                            @test DataAxesFormats.PackedFormat.MAX_HELD_SHARD_BLOCKS[] <= 2 * Threads.nthreads()
                            @test get_matrix(daf, "row", "column", "data"; relayout = false) == expected
                            return nothing
                        end

                        nested_test("sparse") do
                            colptr = collect(1:n_stored_per_column:(n_columns * n_stored_per_column + 1))
                            rowval = repeat(collect(1:4:n_rows), n_columns)
                            expected = SparseMatrixCSC(n_rows, n_columns, colptr, rowval, Float32.(rowval))
                            daf = create_daf()
                            add_axis!(daf, "row", ["r$(index)" for index in 1:n_rows])
                            add_axis!(daf, "column", ["c$(index)" for index in 1:n_columns])
                            DataAxesFormats.PackedFormat.MAX_HELD_SHARD_BLOCKS[] = 0
                            n_written_columns = Threads.Atomic{Int}(0)
                            empty_sparse_matrix!(
                                daf,
                                "row",
                                "column",
                                "data",
                                Float32,
                                nnz(expected);
                                relayout = false,
                            ) do filled_colptr, filled_rowval, filled_nzval
                                filled_colptr .= colptr
                                parallel_loop_wo_rng(1:n_columns; name = "late_first_column") do column_index
                                    first_stored = colptr[column_index]
                                    write_in_turn(filled_rowval, first_stored) do
                                        write_in_turn(filled_nzval, first_stored) do
                                            if column_index == 1
                                                wait_for_other_columns(n_written_columns, n_columns)
                                            end
                                            copyto!(
                                                filled_rowval,
                                                first_stored,
                                                rowval,
                                                first_stored,
                                                n_stored_per_column,
                                            )
                                            copyto!(
                                                filled_nzval,
                                                first_stored,
                                                expected.nzval,
                                                first_stored,
                                                n_stored_per_column,
                                            )
                                            Threads.atomic_add!(n_written_columns, 1)
                                            return nothing
                                        end
                                        return nothing
                                    end
                                    return nothing
                                end
                                return nothing
                            end
                            @test DataAxesFormats.PackedFormat.MAX_HELD_SHARD_BLOCKS[] <= 2 * Threads.nthreads()
                            @test get_matrix(daf, "row", "column", "data"; relayout = false) == expected
                            return nothing
                        end
                    end
                end
            end
        end
    end

    # The streaming parts of a packed sparse matrix, for each packed format.
    nested_test("streaming_sparse_components") do
        mktempdir() do path
            for (name, create_daf) in new_destinations(path)
                if endswith(name, "_packed")
                    nested_test(name) do
                        # 2,100 `UInt16` row indices (4,200 bytes) are too few to pack, so the `rowval` is a plain
                        # vector. The 2,100 `Float32` values (8,400 bytes) are packed, and their second chunk is padded.
                        nested_test("small_rowval") do
                            n_stored_per_column = 1050
                            colptr = UInt16[1, n_stored_per_column + 1, 2 * n_stored_per_column + 1]
                            rowval = repeat(UInt16.(1:n_stored_per_column), 2)
                            expected = SparseMatrixCSC(2000, 2, colptr, rowval, Float32.(1:(2 * n_stored_per_column)))
                            daf = create_daf()
                            add_axis!(daf, "row", ["r$(index)" for index in 1:2000])
                            add_axis!(daf, "column", ["c1", "c2"])
                            empty_sparse_matrix!(
                                daf,
                                "row",
                                "column",
                                "data",
                                Float32,
                                nnz(expected),
                                UInt16;
                                relayout = false,
                            ) do filled_colptr, filled_rowval, filled_nzval
                                @test filled_rowval isa Vector{UInt16}
                                @test !(filled_nzval isa Vector)
                                copy_columns!(filled_colptr, filled_rowval, filled_nzval, expected)
                                return nothing
                            end
                            @test get_matrix(daf, "row", "column", "data"; relayout = false) == expected
                            return nothing
                        end

                        # `copy_columns!` writes the packed components at `UInt64` positions.
                        nested_test("uint64_indices") do
                            n_stored_per_column = 1050
                            colptr = UInt64[1, n_stored_per_column + 1, 2 * n_stored_per_column + 1]
                            rowval = repeat(UInt64.(1:n_stored_per_column), 2)
                            expected = SparseMatrixCSC(2000, 2, colptr, rowval, Float32.(1:(2 * n_stored_per_column)))
                            daf = create_daf()
                            add_axis!(daf, "row", ["r$(index)" for index in 1:2000])
                            add_axis!(daf, "column", ["c1", "c2"])
                            empty_sparse_matrix!(
                                daf,
                                "row",
                                "column",
                                "data",
                                Float32,
                                nnz(expected),
                                UInt64;
                                relayout = false,
                            ) do filled_colptr, filled_rowval, filled_nzval
                                copy_columns!(filled_colptr, filled_rowval, filled_nzval, expected)
                                return nothing
                            end
                            @test get_matrix(daf, "row", "column", "data"; relayout = false) == expected
                            return nothing
                        end

                        # The first two chunks of 8,192 `Bool` values are all true, so they are only listed. The first
                        # `false` starts the writer, which then encodes the listed chunks.
                        nested_test("optimistic_bool") do
                            n_rows = 8192
                            colptr = collect(1:n_rows:(3 * n_rows + 1))
                            rowval = repeat(collect(1:n_rows), 3)
                            nzval = fill(true, 3 * n_rows)
                            nzval[end] = false
                            expected = SparseMatrixCSC(n_rows, 3, colptr, rowval, nzval)
                            daf = create_daf()
                            add_axis!(daf, "row", ["r$(index)" for index in 1:n_rows])
                            add_axis!(daf, "column", ["c1", "c2", "c3"])
                            empty_sparse_matrix!(
                                daf,
                                "row",
                                "column",
                                "data",
                                Bool,
                                nnz(expected);
                                relayout = false,
                            ) do filled_colptr, filled_rowval, filled_nzval
                                filled_colptr .= colptr
                                for column_index in 1:3
                                    first_stored = colptr[column_index]
                                    copyto!(filled_rowval, first_stored, rowval, first_stored, n_rows)
                                    copyto!(filled_nzval, first_stored, nzval, first_stored, n_rows)
                                end
                                return nothing
                            end
                            @test get_matrix(daf, "row", "column", "data"; relayout = false) == expected
                            return nothing
                        end
                    end
                end
            end
        end
    end

    # The parts of an empty sparse matrix, for code that can't pass a callback. The caller releases the write lock.
    nested_test("get_empty_sparse_matrix") do
        daf = MemoryDaf(; name = "memory!")
        add_axis!(daf, "row", ["r1", "r2"])
        add_axis!(daf, "column", ["c1", "c2"])
        colptr, rowval, nzval, cache_group =
            get_empty_sparse_matrix!(daf, "row", "column", "data", Float32, 2, Int32; relayout = false)
        try
            colptr .= [1, 2, 3]
            rowval .= [2, 1]
            nzval .= [1.5, 2.5]
            filled_empty_sparse_matrix!(
                daf,
                "row",
                "column",
                "data",
                colptr,
                rowval,
                nzval,
                cache_group;
                relayout = false,
            )
        finally
            DataAxesFormats.Formats.end_data_write_lock(daf)
        end
        @test get_matrix(daf, "row", "column", "data"; relayout = false) == Float32[0 2.5; 1.5 0]
    end

    # A ZarrDaf array whose chunk file is missing holds only its fill value, so it is read through Zarr.
    nested_test("zarr_missing_chunks") do
        mktempdir() do path
            daf_path = joinpath(path, "test.daf.zarr")
            daf = ZarrDaf(daf_path, "w+"; name = "zarr!", packed = false)
            add_axis!(daf, "row", ["r1", "r2"])
            add_axis!(daf, "column", ["c1", "c2", "c3"])
            set_vector!(daf, "row", "data", Int32[1, 2])
            set_matrix!(daf, "row", "column", "data", Int32[1 2 3; 4 5 6]; relayout = false)
            rm(joinpath(daf_path, "vectors/row/data/c/0"))
            rm(joinpath(daf_path, "matrices/row/column/data/c/0/0"))
            reopened = ZarrDaf(daf_path, "r"; name = "zarr!")
            @test get_vector(reopened, "row", "data") == Int32[0, 0]
            @test get_matrix(reopened, "row", "column", "data"; relayout = false) == zeros(Int32, 2, 3)
            return nothing
        end
    end

    # Blosc shuffles the bytes of each element together, so it must be told the element size. Byte 4 of a Blosc chunk's
    # header is the element size it was given. The first entry of a shard is its first chunk.
    nested_test("blosc_typesize") do
        function first_chunk_typesize(shard_bytes::Vector{UInt8})::Int
            return ZipArchives.zip_readentry(ZipArchives.ZipReader(shard_bytes), 1)[4]
        end

        nested_test("files") do
            mktempdir() do path
                daf = FilesDaf(joinpath(path, "test.daf"), "w+"; name = "files!", packed = true)
                add_axis!(daf, "row", ["r$(index)" for index in 1:4096])
                add_axis!(daf, "col", ["c1", "c2", "c3"])
                set_vector!(daf, "row", "data", Int64.(1:4096))
                set_matrix!(
                    daf,
                    "row",
                    "col",
                    "UMIs",
                    sparse(1:4096, fill(1, 4096), UInt32.(1:4096), 4096, 3);
                    relayout = false,
                )
                daf_path = joinpath(path, "test.daf")
                @test first_chunk_typesize(read(joinpath(daf_path, "vectors/row/data.zip"))) == 8
                @test first_chunk_typesize(read(joinpath(daf_path, "matrices/row/col/UMIs.rowval.zip"))) == 8
                @test first_chunk_typesize(read(joinpath(daf_path, "matrices/row/col/UMIs.nzval.zip"))) == 4
                return nothing
            end
        end

        nested_test("memory_zarr") do
            daf = ZarrDaf(; name = "memory!", packed = true)
            add_axis!(daf, "row", ["r$(index)" for index in 1:4096])
            add_axis!(daf, "col", ["c1", "c2", "c3"])
            empty_dense_matrix!(daf, "row", "col", "data", Float32; relayout = false) do filled
                filled .= 1
                return nothing
            end
            shard_key = only(filter(key -> occursin("/data/c/", key), collect(keys(daf.root.storage.a))))
            @test first_chunk_typesize(daf.root.storage.a[shard_key]) == 4
            return nothing
        end
    end

    # A `MemoryDaf` owns what it stores. A lazy array read from another daf is copied, so modifying either daf doesn't
    # affect the other.
    nested_test("memory_daf_copies_lazy_arrays") do
        mktempdir() do path
            source = FilesDaf(joinpath(path, "source.daf"), "w+"; name = "source!", packed = true)
            add_axis!(source, "row", ["r$(index)" for index in 1:4096])
            add_axis!(source, "col", ["c1", "c2", "c3"])
            dense = Float32[row + 10_000 * column for row in 1:4096, column in 1:3]
            sparse_values =
                SparseMatrixCSC{Float32, Int32}(sparse(Int32.(1:4096), fill(Int32(2), 4096), Float32.(1:4096), 4096, 3))
            vector = Float32.(1:4096)
            set_matrix!(source, "row", "col", "dense", dense; relayout = false)
            set_matrix!(source, "row", "col", "sparse", sparse_values; relayout = false)
            set_vector!(source, "row", "vector", vector)

            memory = MemoryDaf(; name = "memory!")
            copy_all!(; source, destination = memory, relayout = false)
            is_lazy_array = DataAxesFormats.Formats.is_lazy_array
            @test !is_lazy_array(get_matrix(memory, "row", "col", "dense").array)
            @test !is_lazy_array(get_matrix(memory, "row", "col", "sparse").array)
            @test !is_lazy_array(get_vector(memory, "row", "vector").array)

            set_matrix!(memory, "row", "col", "dense", zeros(Float32, 4096, 3); overwrite = true, relayout = false)
            set_matrix!(
                memory,
                "row",
                "col",
                "sparse",
                spzeros(Float32, Int32, 4096, 3);
                overwrite = true,
                relayout = false,
            )
            set_vector!(memory, "row", "vector", zeros(Float32, 4096); overwrite = true)
            @test get_matrix(source, "row", "col", "dense") == dense
            @test get_matrix(source, "row", "col", "sparse") == sparse_values
            @test get_vector(source, "row", "vector") == vector
            return nothing
        end
    end

    nested_test("relayout_lazy_matrices") do
        mktempdir() do path
            daf = FilesDaf(joinpath(path, "test.daf"), "w+"; name = "packed!", packed = true)
            add_axis!(daf, "row", ["r$(index)" for index in 1:4096])
            add_axis!(daf, "col", ["c1", "c2", "c3"])
            dense = Float32[row + 10_000 * column for row in 1:4096, column in 1:3]
            sparse_values =
                SparseMatrixCSC{Float32, Int32}(sparse(Int32.(1:4096), fill(Int32(2), 4096), Float32.(1:4096), 4096, 3))
            set_matrix!(daf, "row", "col", "dense", dense; relayout = false)
            set_matrix!(daf, "row", "col", "sparse", sparse_values; relayout = false)
            existing_materialization = DataAxesFormats.PackedFormat.existing_materialization
            is_lazy_array = DataAxesFormats.Formats.is_lazy_array
            for (name, values) in (("dense", dense), ("sparse", sparse_values))
                nested_test(name) do
                    for is_materialized in (false, true)
                        nested_test(is_materialized ? "materialized" : "lazy") do
                            empty_cache!(daf)
                            lazy = get_matrix(daf, "row", "col", name; relayout = false).array
                            @test is_lazy_array(lazy)
                            materialization = is_materialized ? plain_array(lazy) : nothing
                            @test get_matrix(daf, "col", "row", name) == transpose(values)
                            # The relayout holds no materialization of its own. A held one was reused.
                            GC.gc()
                            GC.gc()
                            @test existing_materialization(lazy.materialization_cell) === materialization
                            return nothing
                        end
                    end
                    return nothing
                end
            end
            return nothing
        end
    end

    # The true values of a lazy `Bool` matrix are counted one column at a time, without a materialization.
    nested_test("describe_lazy_matrices") do
        mktempdir() do path
            daf = FilesDaf(joinpath(path, "test.daf"), "w+"; name = "packed!", packed = true)
            add_axis!(daf, "row", ["r$(index)" for index in 1:16384])
            add_axis!(daf, "col", ["c1", "c2", "c3"])
            dense = [column == 1 && row % 7 == 0 for row in 1:16384, column in 1:3]
            sparse_values =
                SparseMatrixCSC(16384, 3, [1, 8193, 8193, 8193], collect(1:2:16384), Vector{Bool}(isodd.(1:8192)))
            set_matrix!(daf, "row", "col", "dense", dense; relayout = false)
            set_matrix!(daf, "row", "col", "sparse", sparse_values; relayout = false)
            existing_materialization = DataAxesFormats.PackedFormat.existing_materialization
            is_lazy_array = DataAxesFormats.Formats.is_lazy_array
            dense_lazy = get_matrix(daf, "row", "col", "dense"; relayout = false).array
            sparse_lazy = get_matrix(daf, "row", "col", "sparse"; relayout = false).array
            @test is_lazy_array(dense_lazy)
            @test is_lazy_array(sparse_lazy)
            text = description(daf)
            @test occursin("; 2,340 (", text)
            @test occursin("; 4,096 (", text)
            @test existing_materialization(dense_lazy.materialization_cell) === nothing
            @test existing_materialization(sparse_lazy.materialization_cell) === nothing
            return nothing
        end
    end

    nested_test("copy_lazy_arrays") do
        mktempdir() do path
            source = FilesDaf(joinpath(path, "source.daf"), "w+"; name = "source!", packed = true)
            add_axis!(source, "row", ["r$(index)" for index in 1:4096])
            add_axis!(source, "col", ["c1", "c2", "c3"])
            dense = Float32[row + 10_000 * column for row in 1:4096, column in 1:3]
            sparse_values =
                SparseMatrixCSC{Float32, Int32}(sparse(Int32.(1:4096), fill(Int32(2), 4096), Float32.(1:4096), 4096, 3))
            vector = Float32.(1:4096)
            set_matrix!(source, "row", "col", "dense", dense; relayout = false)
            set_matrix!(source, "row", "col", "sparse", sparse_values; relayout = false)
            set_vector!(source, "row", "vector", vector)

            for (destination_name, destination) in (
                ("flat_zip", () -> ZipDaf(joinpath(path, "flat.daf.zip"), "w+"; name = "flat_zip!", packed = false)),
                (
                    "packed_zarr",
                    () -> ZarrDaf(joinpath(path, "packed.daf.zarr"), "w+"; name = "packed_zarr!", packed = true),
                ),
            )
                nested_test(destination_name) do
                    daf = destination()
                    copy_all!(; source, destination = daf, relayout = false)
                    @test get_matrix(daf, "row", "col", "dense") == dense
                    @test get_matrix(daf, "row", "col", "sparse") == sparse_values
                    @test get_vector(daf, "row", "vector") == vector
                    return nothing
                end
            end
            return nothing
        end
    end

    # Copies of lazy matrices stream their columns, so the source is never read as a whole.
    nested_test("copy_lazy_matrices") do
        mktempdir() do path
            n_rows = 16384
            source = FilesDaf(joinpath(path, "source.daf"), "w+"; name = "source!", packed = true)
            add_axis!(source, "row", ["r$(index)" for index in 1:n_rows])
            add_axis!(source, "col", ["c$(index)" for index in 1:4])
            dense = Float32[row + 100_000 * column for row in 1:n_rows, column in 1:4]
            sparse_rows = [row for column in 1:4 for row in column:4:n_rows]
            sparse_columns = [column for column in 1:4 for _ in column:4:n_rows]
            sparse_values = sparse(sparse_rows, sparse_columns, UInt32.(sparse_rows), n_rows, 4)
            set_matrix!(source, "row", "col", "dense", dense; relayout = false)
            set_matrix!(source, "row", "col", "sparse", sparse_values; relayout = false)
            dense_lazy = get_matrix(source, "row", "col", "dense"; relayout = false).array
            sparse_lazy = get_matrix(source, "row", "col", "sparse"; relayout = false).array
            @test DataAxesFormats.Formats.is_lazy_array(dense_lazy)
            @test DataAxesFormats.Formats.is_lazy_array(sparse_lazy)
            existing_materialization = DataAxesFormats.PackedFormat.existing_materialization

            expected_subset = fill(Float32(-1), n_rows + 2, 5)
            expected_subset[1:n_rows, 1:4] .= dense

            for (destination_name, new_destination) in new_destinations(path)
                nested_test(destination_name) do
                    destination = new_destination()
                    copy_axis!(; destination, source, axis = "row")
                    copy_axis!(; destination, source, axis = "col")
                    add_axis!(destination, "big_row", [axis_vector(source, "row"); ["x1", "x2"]])
                    add_axis!(destination, "big_col", [axis_vector(source, "col"); ["c5"]])
                    for name in ("dense", "sparse")
                        copy_matrix!(;
                            destination,
                            source,
                            rows_axis = "row",
                            columns_axis = "col",
                            name,
                            relayout = false,
                        )
                        copy_matrix!(;
                            destination,
                            source,
                            rows_axis = "row",
                            columns_axis = "col",
                            name,
                            rename = "$(name)_64",
                            eltype = Float64,
                            relayout = false,
                        )
                    end
                    copy_matrix!(;
                        destination,
                        source,
                        rows_axis = "row",
                        columns_axis = "col",
                        name = "dense",
                        rows_reaxis = "big_row",
                        columns_reaxis = "big_col",
                        empty = -1,
                        relayout = false,
                    )

                    @test get_matrix(destination, "row", "col", "dense"; relayout = false) == dense
                    @test get_matrix(destination, "row", "col", "sparse"; relayout = false) == sparse_values
                    dense_64 = get_matrix(destination, "row", "col", "dense_64"; relayout = false)
                    @test eltype(dense_64) == Float64
                    @test dense_64 == dense
                    sparse_64 = get_matrix(destination, "row", "col", "sparse_64"; relayout = false)
                    @test eltype(sparse_64) == Float64
                    @test sparse_64 == sparse_values
                    @test get_matrix(destination, "big_row", "big_col", "dense"; relayout = false) == expected_subset
                    @test existing_materialization(dense_lazy.materialization_cell) === nothing
                    @test existing_materialization(sparse_lazy.materialization_cell) === nothing
                    return nothing
                end
            end
            return nothing
        end
    end

    nested_test("concatenate_lazy_matrices") do
        mktempdir() do path
            n_genes = 16384
            sources = [
                FilesDaf(joinpath(path, "source.$(index).daf"), "w+"; name = "source.$(index)!", packed = true) for
                index in 1:3
            ]
            expected_dense = fill(Float32(-1), n_genes, 12)
            expected_sparse = spzeros(UInt32, n_genes, 12)
            lazy_matrices = AbstractMatrix[]
            for (index, source) in enumerate(sources)
                add_axis!(source, "gene", ["g$(gene)" for gene in 1:n_genes])
                add_axis!(source, "cell", ["s$(index).c$(cell)" for cell in 1:4])
                columns_range = (4 * index - 3):(4 * index)
                sparse_genes = [gene for cell in 1:4 for gene in cell:4:n_genes]
                sparse_cells = [cell for cell in 1:4 for _ in cell:4:n_genes]
                sparse_values = sparse(sparse_genes, sparse_cells, UInt32.(sparse_genes .+ index), n_genes, 4)
                set_matrix!(source, "gene", "cell", "sparse", sparse_values; relayout = false)
                push!(lazy_matrices, get_matrix(source, "gene", "cell", "sparse"; relayout = false).array)
                expected_sparse[:, columns_range] .= sparse_values
                if index < 3
                    dense = Float32[gene + 100_000 * cell + 1_000_000 * index for gene in 1:n_genes, cell in 1:4]
                    set_matrix!(source, "gene", "cell", "dense", dense; relayout = false)
                    push!(lazy_matrices, get_matrix(source, "gene", "cell", "dense"; relayout = false).array)
                    expected_dense[:, columns_range] .= dense
                end
            end
            @test all(DataAxesFormats.Formats.is_lazy_array, lazy_matrices)
            existing_materialization = DataAxesFormats.PackedFormat.existing_materialization

            for (destination_name, new_destination) in new_destinations(path)
                nested_test(destination_name) do
                    destination = new_destination()
                    concatenate!(;
                        destination,
                        axis = "cell",
                        sources,
                        empty = Dict(("gene", "cell", "dense") => Float32(-1)),
                    )
                    concatenated_dense = get_matrix(destination, "gene", "cell", "dense"; relayout = false)
                    @test !issparse(concatenated_dense)
                    @test concatenated_dense == expected_dense
                    concatenated_sparse = get_matrix(destination, "gene", "cell", "sparse"; relayout = false)
                    @test issparse(concatenated_sparse)
                    @test concatenated_sparse == expected_sparse
                    for lazy_matrix in lazy_matrices
                        @test existing_materialization(lazy_matrix.materialization_cell) === nothing
                    end
                    return nothing
                end
            end
            return nothing
        end
    end

    nested_test("chunked_array") do
        saved_cache_kb = DAF_PACKED_HTTP_CACHE_KB
        try
            DataAxesFormats.PackedFormat.DAF_PACKED_HTTP_CACHE_KB = 1  # A pool of 12 chunks of 80 bytes.
            values = Float64[row + column / 10 for row in 1:100, column in 1:4]
            bytes = Vector{UInt8}(reinterpret(UInt8, vec(values)))
            n_fetches = Threads.Atomic{Int}(0)
            fetcher = (offset::Int, n_bytes::Int) -> begin
                Threads.atomic_add!(n_fetches, 1)
                return bytes[(offset + 1):(offset + n_bytes)]
            end
            chunked() = DataAxesFormats.PackedFormat.StripedMatrix(Float64, 100, 4, 10, fetcher)
            pool = DataAxesFormats.PackedFormat.HTTP_CHUNK_POOL
            n_pooled_chunks(array) = count(key -> key[1] == array.source_id, keys(pool.chunks))

            # Reads spanning more chunks than the pool holds must not depend on the chunks staying in the pool.
            nested_test("column") do
                @test chunked()[:, 2] == values[:, 2]
            end

            nested_test("row") do
                @test chunked()[5, :] == values[5, :]
            end

            nested_test("whole") do
                @test collect(chunked()) == values
            end

            nested_test("parallel") do
                array = chunked()
                columns = Vector{Vector{Float64}}(undef, 4)
                Threads.@threads for column in 1:4
                    columns[column] = array[:, column]
                end
                @test all(columns[column] == values[:, column] for column in 1:4)
            end

            nested_test("trailing_edge") do
                trailing_values = Float64[row + column / 10 for row in 1:105, column in 1:2]
                trailing_bytes = Vector{UInt8}(reinterpret(UInt8, vec(trailing_values)))
                trailing_fetcher = (offset::Int, n_bytes::Int) -> trailing_bytes[(offset + 1):(offset + n_bytes)]
                array = DataAxesFormats.PackedFormat.StripedMatrix(Float64, 105, 2, 10, trailing_fetcher)
                @test array[:, 2] == trailing_values[:, 2]
                @test array[103, :] == trailing_values[103, :]
                @test collect(array) == trailing_values
            end

            nested_test("whole_chunks_bypass") do
                array = chunked()
                @test collect(array) == values
                @test n_pooled_chunks(array) == 0
            end

            nested_test("partial_chunks_hit") do
                array = chunked()
                @test array[5, :] == values[5, :]
                @test n_pooled_chunks(array) == 4
                n_fetches[] = 0
                @test array[6, :] == values[6, :]
                @test array[7, 2] == values[7, 2]
                @test n_fetches[] == 0
            end

            nested_test("budget") do
                arrays = [chunked() for _ in 1:4]
                for array in arrays
                    @test array[5, :] == values[5, :]
                end
                @test 0 < pool.chunks.currentsize <= 1024
                @test n_pooled_chunks(arrays[end]) == 4
                # Purging the first array forgets the chunks the pool already evicted.
                @test n_pooled_chunks(arrays[1]) < 4
                DataAxesFormats.Formats.purge_lazy_array!(arrays[1])
                @test n_pooled_chunks(arrays[1]) == 0
            end

            nested_test("densify") do
                array = chunked()
                n_fetches[] = 0
                dense = densify(read_only_array(array))
                @test is_read_only_array(dense)
                @test parent(dense) isa Matrix{Float64}
                @test dense == values
                @test n_fetches[] > 0
                n_fetches[] = 0
                @test parent(densify(read_only_array(array))) === parent(dense)
                @test array[5, :] == values[5, :]
                @test n_fetches[] == 0
                @test plain_array(read_only_array(array)) === parent(dense)
                copied = densify(read_only_array(array); copy = true)
                @test copied isa Matrix{Float64}
                @test copied == values
                @test copied !== parent(dense)
            end

            nested_test("densify_copy") do
                array = chunked()
                copied = densify(read_only_array(array); copy = true)
                @test copied isa Matrix{Float64}
                @test copied == values
                @test DataAxesFormats.PackedFormat.existing_materialization(array.materialization_cell) === nothing
            end

            nested_test("freed_when_dropped") do
                array = chunked()
                weak_reference = weak_materialization(array)
                GC.gc()
                GC.gc()
                @test weak_reference.value === nothing
                @test DataAxesFormats.PackedFormat.existing_materialization(array.materialization_cell) === nothing
            end

            nested_test("string_bytes") do
                @test DataAxesFormats.PackedFormat.chunk_n_bytes(["ab", "cde"]) == 2 * sizeof(Int) + 5
                @test DataAxesFormats.PackedFormat.chunk_n_bytes(Float32[1, 2, 3]) == 12
            end
        finally
            DataAxesFormats.PackedFormat.DAF_PACKED_HTTP_CACHE_KB = saved_cache_kb
        end
    end

    # Indices of other integer types than `Int` read a lazy packed array, as they read an in-memory one.
    nested_test("non_int_indices") do
        mktempdir() do path
            daf = FilesDaf("$(path)/packed", "w+"; name = "packed!")
            add_axis!(daf, "cell", ["C$(index)" for index in 1:4096])
            add_axis!(daf, "gene", ["A", "B", "C"])
            values = Float32.(reshape(1:(4096 * 3), 4096, 3))
            set_matrix!(daf, "cell", "gene", "values", values; relayout = false, packed = true)
            set_vector!(daf, "cell", "score", Float32.(1:4096); packed = true)
            set_vector!(daf, "gene", "is_kept", [true, false, true])
            named_matrix = get_matrix(daf, "cell", "gene", "values"; relayout = false)
            matrix = named_matrix.array
            @test matrix isa DataAxesFormats.PackedFormat.ChunkedArray

            nested_test("index_vectors") do
                @test matrix[UInt32[1, 2, 4095], :] == values[[1, 2, 4095], :]
                @test matrix[:, UInt32[1, 3]] == values[:, [1, 3]]
                @test collect(view(matrix, :, UInt32[1, 3])) == values[:, [1, 3]]
                return nothing
            end

            nested_test("ranges") do
                @test matrix[UInt8(1):UInt8(3), :] == values[1:3, :]
                @test matrix[1:3, UInt8(1):UInt8(2)] == values[1:3, 1:2]
                @test matrix[:, UInt32(2)] == values[:, 2]
                return nothing
            end

            nested_test("masks") do
                is_odd = BitVector(isodd.(1:4096))
                @test matrix[is_odd, :] == values[is_odd, :]
                return nothing
            end

            nested_test("names") do
                @test named_matrix[:, "B"] == values[:, 2]
                @test named_matrix[["C1", "C7"], :] == values[[1, 7], :]
                return nothing
            end

            nested_test("queries") do
                @test daf["@ cell @ gene [ is_kept ] :: values"] == values[:, [1, 3]]
                flipped_values = Matrix(transpose(values))
                set_matrix!(daf, "gene", "cell", "flipped", flipped_values; relayout = false, packed = true)
                @test daf["@ cell [ score < 10 ] @ gene :: flipped"] == values[1:9, :]
                @test daf["@ cell [ score < 3 | score > 4094 ] @ gene :: flipped"] == values[[1, 2, 4095, 4096], :]
                return nothing
            end

            # Some rows of a matrix stored in both layouts are read from the columns of the other layout.
            nested_test("both_layouts") do
                both_path = "$(path)/both"
                both = FilesDaf(both_path, "w"; packed = true)
                add_axis!(both, "row", ["R$(index)" for index in 1:300])
                add_axis!(both, "column", ["C$(index)" for index in 1:400])
                set_vector!(both, "row", "is_few", [index % 7 == 0 for index in 1:300])
                dense = Float32.(reshape(1:(300 * 400), 300, 400))
                # Small chunks, so the columns of both layouts are packed.
                target_chunk_kb = DataAxesFormats.PackedFormat.DAF_PACKED_TARGET_CHUNK_KB
                DataAxesFormats.PackedFormat.DAF_PACKED_TARGET_CHUNK_KB = 1
                try
                    set_matrix!(both, "row", "column", "dense", dense; relayout = true)
                finally
                    DataAxesFormats.PackedFormat.DAF_PACKED_TARGET_CHUNK_KB = target_chunk_kb
                end
                reader = FilesDaf(both_path, "r")
                @test get_matrix(reader, "column", "row", "dense"; relayout = false).array isa
                      DataAxesFormats.PackedFormat.ChunkedArray
                @test reader["@ row [ is_few ] @ column :: dense"] == dense[7:7:300, :]
                return nothing
            end

            nested_test("reorder") do
                reorder_axes!(daf, Dict("gene" => UInt32[3, 1, 2]))
                @test get_matrix(daf, "cell", "gene", "values"; relayout = false) == values[:, [3, 1, 2]]
                return nothing
            end
        end
    end

    nested_test("format_zip_entry_name") do
        @test DataAxesFormats.PackedFormat.format_zip_entry_name(UInt8[0x61, 0x5c, 0x1f, 0x7e]) == "a\\x5c\\x1f~"
    end

    nested_test("valid_compression_level_range") do
        @test DataAxesFormats.PackedFormat.valid_compression_level_range(:blosc_zstd_bitshuffle) == 1:9
        @test DataAxesFormats.PackedFormat.valid_compression_level_range(:blosc_lz4_bitshuffle) == 1:9
        @test DataAxesFormats.PackedFormat.valid_compression_level_range(:zstd) == 1:22
        @test DataAxesFormats.PackedFormat.valid_compression_level_range(:gzip) == 1:9
        @test DataAxesFormats.PackedFormat.valid_compression_level_range(:gzip_shuffle) == 1:9
        valid_compression_level_range = DataAxesFormats.PackedFormat.valid_compression_level_range
        @test_throws "unsupported packed compression codec: :bogus" valid_compression_level_range(:bogus)
    end

    nested_test("v3_codecs") do
        compressor_for = DataAxesFormats.PackedFormat.compressor_for
        v3_bytes_codecs_for = DataAxesFormats.PackedFormat.v3_bytes_codecs_for
        packed_codec_from_v3_codec = DataAxesFormats.PackedFormat.packed_codec_from_v3_codec

        nested_test("round_trip") do
            for compression in (:blosc_zstd_bitshuffle, :blosc_lz4_bitshuffle, :zstd, :gzip, :gzip_shuffle)
                codec = packed_codec_from_v3_codec(only(v3_bytes_codecs_for(compressor_for(compression, 3), Float32)))
                @test codec.compression == compression
                @test codec.compression_level == 3
            end
        end

        nested_test("unsupported_from_v3") do
            @test_throws "unsupported v3 codec for packed conversion" packed_codec_from_v3_codec("bogus")
        end

        # A corrupt `vlen-utf8` chunk is an error naming the problem, rather than wrong or undefined strings.
        nested_test("corrupt_vlen_utf8") do
            codec = DataAxesFormats.PackedFormat.VLenUTF8V3Codec()
            encoded = Zarr.Codecs.V3Codecs.codec_encode(codec, ["ab", "cde"])
            decode(bytes, shape) = Zarr.Codecs.V3Codecs.codec_decode(codec, bytes, String, shape)
            @test decode(encoded, (2,)) == ["ab", "cde"]
            @test_throws "wrong number of vlen-utf8 items: 2\nfor the chunk length: 3" decode(encoded, (3,))
            @test_throws "wrong number of vlen-utf8 items: 2\nfor the chunk length: 1" decode(encoded, (1,))
            @test_throws "truncated vlen-utf8 item: 2\nof the items: 2" decode(encoded[1:(end - 1)], (2,))
            @test_throws "extra bytes after the vlen-utf8 items: 1" decode([encoded; UInt8(0)], (2,))
        end
    end

    # Packed strings stream into their file or reserved entry. The reserved entry is sized from the strings themselves,
    # so one very long string still fits. There are several chunks, the last one padded.
    nested_test("streamed_strings") do
        strings = ["a", "\u00e4", "\u65e5\u672c\u8a9e", "x"^50]
        values = [isodd(index) ? "" : strings[mod1(div(index, 2), 4)] for index in 1:3001]
        values[1500] = Random.randstring(Random.MersenneTwister(1), 200_000)
        matrix_values = reshape(values[1:3000], 300, 10)
        mktempdir() do path
            for (open_daf, daf_path) in (
                ((daf_path, mode) -> FilesDaf(daf_path, mode; name = "files!", packed = true), "$(path)/files"),
                ((daf_path, mode) -> ZipDaf(daf_path, mode; name = "zip!", packed = true), "$(path)/zip.daf.zip"),
                ((daf_path, mode) -> ZarrDaf(daf_path, mode; name = "zarr!", packed = true), "$(path)/zarr.daf.zarr"),
                (
                    (daf_path, mode) -> ZarrDaf(daf_path, mode; name = "zarr_zip!", packed = true),
                    "$(path)/zarr.daf.zarr.zip",
                ),
            )
                daf = open_daf(daf_path, "w+")
                add_axis!(daf, "entry", ["e$(index)" for index in 1:3001])
                add_axis!(daf, "row", ["r$(index)" for index in 1:300])
                add_axis!(daf, "column", ["c$(index)" for index in 1:10])
                set_vector!(daf, "entry", "value", values)
                set_matrix!(daf, "row", "column", "value", matrix_values; relayout = false)
                reader = open_daf(daf_path, "r")
                @test get_vector(reader, "entry", "value") == values
                @test get_matrix(reader, "row", "column", "value"; relayout = false) == matrix_values
            end
        end
    end

    # A gzip chunk in a ZIP entry is compressed at the requested level.
    nested_test("gzip_level") do
        saved_compression = DataAxesFormats.PackedFormat.DAF_PACKED_COMPRESSION
        saved_compression_level = DataAxesFormats.PackedFormat.DAF_PACKED_COMPRESSION_LEVEL
        try
            DataAxesFormats.PackedFormat.DAF_PACKED_COMPRESSION = :gzip
            stored_sizes = Dict{Int, Int}()
            for compression_level in (1, 9)
                DataAxesFormats.PackedFormat.DAF_PACKED_COMPRESSION_LEVEL = compression_level
                mktempdir() do path
                    daf = FilesDaf(path, "w+"; name = "gzip!", packed = true)
                    add_axis!(daf, "elem", ["e$(index)" for index in 1:100_000])
                    set_vector!(daf, "elem", "v", Float32.(((1:100_000) .* 7919) .% 1013))
                    vectors_directory = "$(path)/vectors/elem"
                    stored_sizes[compression_level] = sum(filesize, readdir(vectors_directory; join = true))
                    return nothing
                end
            end
            @test stored_sizes[9] != stored_sizes[1]
        finally
            DataAxesFormats.PackedFormat.DAF_PACKED_COMPRESSION = saved_compression
            DataAxesFormats.PackedFormat.DAF_PACKED_COMPRESSION_LEVEL = saved_compression_level
        end
    end

    # A shard encoded in parallel holds the same bytes as one written a chunk at a time, in order or in reverse order,
    # and through a file from contiguous or strided data. The last chunk is padded. Without chunk 1, every chunk is held
    # until the shard is finalized, and the index slot of chunk 1 stays empty.
    nested_test("parallel_shard_write") do
        PackedFormat = DataAxesFormats.PackedFormat
        data = Float32.(((1:20_001) .* 7919) .% 1013)
        strided_data = view(repeat(data; inner = 2), 1:2:(2 * length(data)))
        inner_chunk_shape = (16,)
        chunks_per_shard = Zarr.Codecs.V3Codecs.calculate_chunks_per_shard(size(data), inner_chunk_shape)
        n_chunks = prod(chunks_per_shard)
        fill_value = PackedFormat.shard_fill_value(Float32)
        scratch = PackedFormat.ShardChunkScratch()

        function submit_chunks(sink, chunk_indices, bytes_bytes_codecs)::Nothing
            writer = PackedFormat.make_streaming_shard_writer(sink, Float32, chunks_per_shard, bytes_bytes_codecs)
            for chunk_index in chunk_indices
                chunk =
                    PackedFormat.extract_inner_chunk(data, chunk_index, chunks_per_shard, inner_chunk_shape, fill_value)
                PackedFormat.submit_shard_chunk!(writer, scratch, chunk_index, chunk)
            end
            PackedFormat.finalize_shard!(writer)
            return nothing
        end

        function memory_chunks_bytes(chunk_indices, bytes_bytes_codecs)::Vector{UInt8}
            sink = PackedFormat.InMemorySink()
            submit_chunks(sink, chunk_indices, bytes_bytes_codecs)
            return PackedFormat.take_bytes!(sink)
        end

        mktempdir() do path
            all_bytes_bytes_codecs = (
                (),
                (
                    PackedFormat.v3_bytes_codecs_for(PackedFormat.compressor_for(compression), Float32) for
                    compression in PackedFormat.SUPPORTED_COMPRESSION_CODECS
                )...,
            )
            for bytes_bytes_codecs in all_bytes_bytes_codecs
                parallel_bytes = PackedFormat.encode_packed_dense_array(data, inner_chunk_shape, bytes_bytes_codecs)
                for chunk_indices in (1:n_chunks, n_chunks:-1:1)
                    @test memory_chunks_bytes(chunk_indices, bytes_bytes_codecs) == parallel_bytes
                end
                for source_data in (data, strided_data)
                    open("$(path)/shard", "w") do io
                        writer =
                            PackedFormat.make_streaming_shard_writer(io, Float32, chunks_per_shard, bytes_bytes_codecs)
                        PackedFormat.write_shard_data!(writer, source_data, inner_chunk_shape)
                        PackedFormat.finalize_shard!(writer)
                        return nothing
                    end
                    @test read("$(path)/shard") == parallel_bytes
                end

                held_bytes = memory_chunks_bytes(2:n_chunks, bytes_bytes_codecs)
                @test reinterpret(UInt64, held_bytes[1:16]) == [typemax(UInt64), typemax(UInt64)]
                @test memory_chunks_bytes(n_chunks:-1:2, bytes_bytes_codecs) == held_bytes
                open("$(path)/shard", "w") do io
                    submit_chunks(io, 2:n_chunks, bytes_bytes_codecs)
                    return nothing
                end
                @test read("$(path)/shard") == held_bytes
            end
        end
    end

    # The empty arrays of an in-memory `ZarrDaf` aren't memory-mapped. A 2-D `ZArray` is column-major.
    nested_test("zarr_empty_arrays") do
        daf = ZarrDaf(; name = "memory!")
        add_axis!(daf, "cell", String[])
        add_axis!(daf, "gene", ["X"])
        set_vector!(daf, "cell", "score", Float32[])
        set_matrix!(daf, "cell", "gene", "UMIs", zeros(Float32, 0, 1); relayout = false)
        empty_cache!(daf)
        @test isempty(get_vector(daf, "cell", "score"))
        @test size(get_matrix(daf, "cell", "gene", "UMIs"; relayout = false)) == (0, 1)
        @test major_axis(Zarr.zzeros(Float32, 3, 4)) == Columns
    end

    # A legacy v1.0 sparse descriptor doesn't record its nnz. It is computed from the size of its indices.
    nested_test("legacy_sparse_descriptor") do
        mktempdir() do path
            expected_vector = SparseVector(8, Int32[2, 5, 7], Float32[1, 2, 3])
            daf = FilesDaf(path, "w+"; name = "legacy!")
            add_axis!(daf, "row", ["r$(index)" for index in 1:8])
            set_vector!(daf, "row", "v", expected_vector)
            json = JSON.parsefile("$(path)/vectors/row/v.json")
            indtype = json["nzind"]["eltype"]
            write("$(path)/vectors/row/v.json", """{"format":"sparse","eltype":"Float32","indtype":"$(indtype)"}""")
            daf = FilesDaf(path, "r")
            metadata = vector_metadata(daf, "row", "v")
            @test metadata.eltype === Float32
            @test metadata.is_sparse
            @test metadata.nnz == 3
            @test nnz(canonical_array(get_vector(daf, "row", "v"))) == 3
            @test get_vector(daf, "row", "v") == expected_vector
        end
    end

    # Each byte of an inner-chunk name is checked: the prefix, each separator, and each digit.
    nested_test("inner_chunk_names") do
        stored_method = DataAxesFormats.PackedFormat.STORED_COMPRESSION_METHOD
        is_inner_chunk_name = DataAxesFormats.PackedFormat.is_inner_chunk_name
        name = DataAxesFormats.PackedFormat.inner_chunk_name_bytes((2, 12), 14, stored_method)
        @test String(copy(name)) == "c/06/1"
        @test is_inner_chunk_name(name, 1, (2, 12), 14, stored_method)
        for offset in (1, 2, 4)
            wrong_name = copy(name)
            wrong_name[offset] = UInt8('x')
            @test !is_inner_chunk_name(wrong_name, 1, (2, 12), 14, stored_method)
        end
    end

    # Stock `Zarr.zopen` (no DataAxesFormats layer) on a `ZarrDaf` packed property's array path. This confirms
    # the `:start`-index sharded shards we write are wire-compatible with foreign Zarr v3 readers.
    nested_test("foreign_zarr_zopen") do
        mktempdir() do path
            n_elements = 10_000
            original = Float32.(1:n_elements)
            zarr_path = joinpath(path, "test.daf.zarr")
            daf = ZarrDaf(zarr_path, "w+"; name = "src!", packed = true)
            add_axis!(daf, "elem", ["e$(index)" for index in 1:n_elements])
            set_vector!(daf, "elem", "data", original)
            array_path = joinpath(zarr_path, "vectors", "elem", "data")
            zarr_array = Zarr.zopen(array_path)
            @test zarr_array[:] == original
            return nothing
        end
    end

    nested_test("zarr") do
        # In-memory `ZArray` lookup. It works the same regardless of whether the daf is `DirectoryStore`-backed or
        # `MmapZipStore`-backed.
        function zarr_array_at(daf::ZarrDaf, group_name::AbstractString, axes_and_name::AbstractString...)::Zarr.ZArray
            group = daf.root.groups[group_name]
            for axis in axes_and_name[1:(end - 1)]
                group = group.groups[axis]
            end
            return group.arrays[axes_and_name[end]]
        end

        # Per-backend test bodies. `create_daf(path; packed)` returns a writable `ZarrDaf` rooted in `path`.
        # `daf_marker_for(path)`, when supplied, returns the dataset's on-disk `daf` group attribute
        # (`[major, minor]`) and is used by the few tests that assert the version marker; backends
        # without a cheap byte-level reader pass `nothing`. An append-only backend can't overwrite a property, so it
        # skips the tests of overwriting one.
        function run_zarr_packed_tests(
            create_daf::Function;
            daf_marker_for::Maybe{Function} = nothing,
            is_append_only::Bool = false,
        )::Nothing
            nested_test("metadata") do
                return test_metadata_leaf(create_daf)
            end

            nested_test("relayout") do
                return test_packed_relayout(create_daf)
            end

            nested_test("lazy_relayout") do
                return test_packed_lazy_relayout(create_daf)
            end

            nested_test("empty_sparse") do
                return test_packed_empty_sparse(create_daf)
            end

            nested_test("strings") do
                return test_packed_strings(create_daf)
            end

            nested_test("dense_matrix_round_trip") do
                with_packed_dense_matrix_round_trip(create_daf) do daf, path
                    zarr_array = zarr_array_at(daf, "matrices", "row", "col", "data")
                    sharding = zarr_array.metadata.pipeline.array_bytes
                    @test zarr_array.metadata.chunks == size(zarr_array)
                    @test sharding isa Zarr.Codecs.V3Codecs.ShardingCodec
                    @test sharding.chunk_shape == (2048, 1)
                    @test !isempty(sharding.codecs.bytes_bytes)
                    if daf_marker_for !== nothing
                        @test daf_marker_for(path) == [1, 1]
                    end
                    verify_lazy_dense_matrix_pooling(daf)
                    if !is_append_only
                        verify_lazy_dense_matrix_invalidation(daf)
                    end
                    return nothing
                end
            end

            nested_test("streaming_dense_matrix_fill") do
                with_packed_streaming_dense_matrix_fill(create_daf) do daf, path
                    zarr_array = zarr_array_at(daf, "matrices", "row", "col", "data")
                    sharding = zarr_array.metadata.pipeline.array_bytes
                    @test zarr_array.metadata.chunks == size(zarr_array)
                    @test sharding isa Zarr.Codecs.V3Codecs.ShardingCodec
                    @test sharding.chunk_shape == (4096, 1)
                    @test !isempty(sharding.codecs.bytes_bytes)
                    return nothing
                end
            end

            nested_test("streaming_sparse_matrix_fill") do
                function is_sharded_component(daf::ZarrDaf, component::AbstractString)::Bool
                    zarr_array = zarr_array_at(daf, "matrices", "row", "col", "data", component)
                    return zarr_array.metadata.pipeline.array_bytes isa Zarr.Codecs.V3Codecs.ShardingCodec
                end

                nested_test("in_order") do
                    with_packed_streaming_sparse_matrix_fill(create_daf) do daf, _path
                        @test is_sharded_component(daf, "rowval")
                        @test is_sharded_component(daf, "nzval")
                        return nothing
                    end
                end

                nested_test("reversed") do
                    with_packed_streaming_sparse_matrix_fill(create_daf; is_reversed = true) do _daf, _path
                        return nothing
                    end
                end

                nested_test("bool") do
                    with_packed_streaming_sparse_matrix_fill(create_daf; nzval_of = row -> row % 3 != 1) do daf, _path
                        @test is_sharded_component(daf, "nzval")
                        return nothing
                    end
                end

                nested_test("all_true") do
                    with_packed_streaming_sparse_matrix_fill(create_daf; nzval_of = _ -> true) do daf, _path
                        matrix_group = daf.root.groups["matrices"].groups["row"].groups["col"].groups["data"]
                        @test !haskey(matrix_group.arrays, "nzval")
                        return nothing
                    end
                end
            end

            nested_test("packed_read_cache_lifecycle") do
                mktempdir() do path
                    n_rows = 4096
                    n_cols = 3
                    original = Matrix{Float32}(reshape(Float32.(1:(n_rows * n_cols)), n_rows, n_cols))
                    daf = create_daf(path; packed = true)
                    add_axis!(daf, "row", ["r$(index)" for index in 1:n_rows])
                    add_axis!(daf, "col", ["c$(index)" for index in 1:n_cols])
                    set_matrix!(daf, "row", "col", "data", original; relayout = false)

                    first_named = get_matrix(daf, "row", "col", "data")
                    first_wrapper = parent(parent(first_named))
                    @test first_wrapper isa DataAxesFormats.PackedFormat.ChunkedArray

                    empty_cache!(daf)
                    second_named = get_matrix(daf, "row", "col", "data")
                    second_wrapper = parent(parent(second_named))
                    @test second_wrapper isa DataAxesFormats.PackedFormat.ChunkedArray
                    @test second_wrapper !== first_wrapper  # Cache rebuild produces a fresh wrapper.
                    @test second_named == first_named
                    return nothing
                end
            end

            nested_test("sparse_matrix_round_trip") do
                with_packed_sparse_matrix_round_trip(create_daf) do daf, path
                    nzval_array = zarr_array_at(daf, "matrices", "row", "col", "data", "nzval")
                    nzval_sharding = nzval_array.metadata.pipeline.array_bytes
                    @test nzval_array.metadata.chunks == size(nzval_array)
                    @test nzval_sharding isa Zarr.Codecs.V3Codecs.ShardingCodec
                    @test nzval_sharding.chunk_shape == (2048,)
                    @test !isempty(nzval_sharding.codecs.bytes_bytes)
                    colptr_array = zarr_array_at(daf, "matrices", "row", "col", "data", "colptr")
                    @test colptr_array.metadata.chunks == size(colptr_array)
                    @test isempty(colptr_array.metadata.pipeline.bytes_bytes)
                    rowval_array = zarr_array_at(daf, "matrices", "row", "col", "data", "rowval")
                    @test isempty(rowval_array.metadata.pipeline.bytes_bytes)
                    if !is_append_only
                        verify_lazy_sparse_matrix_invalidation(daf)
                    end
                    return nothing
                end
            end

            nested_test("zero_nnz_sparse_matrix") do
                for packed in (false, true)
                    mktempdir() do path
                        daf = create_daf(path; packed)
                        add_axis!(daf, "row", ["r1", "r2", "r3"])
                        add_axis!(daf, "col", ["c1", "c2"])
                        set_matrix!(daf, "row", "col", "data", spzeros(Float32, Int32, 3, 2); relayout = false)
                        @test get_matrix(daf, "row", "col", "data") == zeros(Float32, 3, 2)
                        @test nnz(get_matrix(daf, "row", "col", "data").array) == 0
                        set_matrix!(daf, "row", "col", "text", fill("", 3, 2); relayout = false)
                        @test get_matrix(daf, "row", "col", "text") == fill("", 3, 2)
                        return nothing
                    end
                end
            end

            nested_test("dense_vector_round_trip") do
                with_packed_dense_vector_round_trip(create_daf) do daf, path
                    zarr_array = zarr_array_at(daf, "vectors", "elem", "data")
                    sharding = zarr_array.metadata.pipeline.array_bytes
                    @test zarr_array.metadata.chunks == size(zarr_array)
                    @test sharding isa Zarr.Codecs.V3Codecs.ShardingCodec
                    @test sharding.chunk_shape == (2048,)
                    @test !isempty(sharding.codecs.bytes_bytes)
                    return nothing
                end
            end

            nested_test("empty_dense_vector_packed_round_trip") do
                with_packed_empty_dense_vector_round_trip(create_daf) do daf, path
                    zarr_array = zarr_array_at(daf, "vectors", "elem", "data")
                    sharding = zarr_array.metadata.pipeline.array_bytes
                    @test zarr_array.metadata.chunks == size(zarr_array)
                    @test sharding isa Zarr.Codecs.V3Codecs.ShardingCodec
                    @test sharding.chunk_shape == (2048,)
                    @test !isempty(sharding.codecs.bytes_bytes)
                    return nothing
                end
            end

            nested_test("string_vector_round_trip") do
                with_packed_string_vector_round_trip(create_daf) do daf, path
                    zarr_array = zarr_array_at(daf, "vectors", "gene", "label")
                    sharding = zarr_array.metadata.pipeline.array_bytes
                    @test zarr_array.metadata.chunks == size(zarr_array)
                    @test sharding isa Zarr.Codecs.V3Codecs.ShardingCodec
                    @test sharding.chunk_shape == (512,)
                    @test !isempty(sharding.codecs.bytes_bytes)
                    return nothing
                end
            end

            nested_test("below_threshold_stays_flat") do
                with_below_threshold_matrix_round_trip(create_daf) do daf, path
                    zarr_array = zarr_array_at(daf, "matrices", "row", "col", "data")
                    @test zarr_array.metadata.chunks == size(zarr_array)
                    @test isempty(zarr_array.metadata.pipeline.bytes_bytes)
                    return nothing
                end
            end

            nested_test("unpacked_dense_matrix_in_v1_1_dataset") do
                with_unpacked_dense_matrix_round_trip(create_daf) do daf, path
                    zarr_array = zarr_array_at(daf, "matrices", "row", "col", "data")
                    @test zarr_array.metadata.chunks == size(zarr_array)
                    @test isempty(zarr_array.metadata.pipeline.bytes_bytes)
                    if daf_marker_for !== nothing
                        @test daf_marker_for(path) == [1, 1]
                    end
                    return nothing
                end
            end

            nested_test("legacy_v1_0_read_compat") do
                with_zarr_legacy_v1_0_round_trip(create_daf) do _, _
                    return nothing
                end
            end

            return nothing
        end

        nested_test("directory") do
            function directory_factory(
                path::AbstractString,
                mode::AbstractString = "w+";
                packed::Bool = false,
            )::Union{ZarrDaf, DafReadOnly}
                return ZarrDaf(joinpath(path, "test.daf.zarr"), mode; name = "zarr_dir!", packed = packed)
            end

            function directory_marker_for(path::AbstractString)::Vector{Int}
                root_metadata = JSON.parse(read(joinpath(path, "test.daf.zarr", "zarr.json"), String))
                version = root_metadata["attributes"]["daf"]
                return Int[Int(version[1]), Int(version[2])]
            end

            return run_zarr_packed_tests(directory_factory; daf_marker_for = directory_marker_for)
        end

        nested_test("zip") do
            function zip_factory(
                path::AbstractString,
                mode::AbstractString = "w+";
                packed::Bool = false,
            )::Union{ZarrDaf, DafReadOnly}
                return ZarrDaf(joinpath(path, "test.daf.zarr.zip"), mode; name = "zarr_zip!", packed = packed)
            end

            # The `MmapZipStore`-backed daf marker lives as a zip entry rather than a filesystem path; reading it
            # would mean going through the store's API, which the rest of the round-trip already exercises. Skipping
            # the marker check here keeps this block focused on the storage-backend coverage.
            return run_zarr_packed_tests(zip_factory; is_append_only = true)
        end

        # In-memory `ZarrDaf` (`DictStore`-backed) streams a packed dense matrix into a shard held in memory, which is
        # stored when the matrix is filled (the `DictStoreSink` variant of `open_dual_shard_sink`).
        nested_test("memory_streaming_dense_matrix_fill") do
            n_rows = 4096
            n_cols = 3
            original = Matrix{Float32}(reshape(Float32.(1:(n_rows * n_cols)), n_rows, n_cols))
            daf = ZarrDaf(; name = "memory!", packed = true)
            add_axis!(daf, "row", ["r$(index)" for index in 1:n_rows])
            add_axis!(daf, "col", ["c$(index)" for index in 1:n_cols])
            empty_dense_matrix!(daf, "row", "col", "data", Float32; packed = true) do filled
                @test filled isa DataAxesFormats.PackedFormat.PackedDenseMatrix{Float32}
                parallel_loop_wo_rng(1:n_cols; name = "memory_streaming_fill_columns", policy = :static) do column_index
                    @views filled[:, column_index] .= original[:, column_index]
                end
            end
            @test get_matrix(daf, "row", "col", "data") == original
            return nothing
        end

        nested_test("memory_streaming_sparse_matrix_fill") do
            memory_factory(_path; packed) = ZarrDaf(; name = "memory!", packed)
            with_packed_streaming_sparse_matrix_fill(memory_factory; is_reversed = true) do _daf, _path
                return nothing
            end
        end

        # Columns filled out of order are stored out of order, so reading a row sorts its chunks by their offsets.
        nested_test("streaming_dense_matrix_fill_out_of_order") do
            mktempdir() do path
                n_rows = 4096
                n_cols = 4
                original = Matrix{Float32}(reshape(Float32.(1:(n_rows * n_cols)), n_rows, n_cols))
                daf = FilesDaf(path, "w+"; name = "files!", packed = true)
                add_axis!(daf, "row", ["r$(index)" for index in 1:n_rows])
                add_axis!(daf, "col", ["c$(index)" for index in 1:n_cols])
                empty_dense_matrix!(daf, "row", "col", "data", Float32; packed = true) do filled
                    @test brief(filled) == "4,096 x 4 x Float32 in Columns (Packed)"
                    filled[:, 3:4] .= original[:, 3:4]
                    filled[:, 1:2] .= original[:, 1:2]
                    return nothing
                end
                stored = parent(get_matrix(FilesDaf(path, "r"; name = "files!"), "row", "col", "data"))
                @test stored isa DataAxesFormats.PackedFormat.ChunkedArray
                @test stored[5, :] == original[5, :]
                return nothing
            end
        end

        # Packed dense vector round-trip on `DictStore`-backed `ZarrDaf`: exercises `write_packed_shard!`'s
        # in-memory sink path (the `DictStoreSink` variant of `open_dual_shard_sink`).
        nested_test("memory_dense_vector_round_trip") do
            n_elements = 10_000
            original = Float32.(1:n_elements)
            daf = ZarrDaf(; name = "memory!", packed = true)
            add_axis!(daf, "elem", ["e$(index)" for index in 1:n_elements])
            set_vector!(daf, "elem", "data", original)
            @test get_vector(daf, "elem", "data") == original
            return nothing
        end
    end

    nested_test("files") do
        function files_factory(
            path::AbstractString,
            mode::AbstractString = "w+";
            packed::Bool = false,
        )::Union{FilesDaf, DafReadOnly}
            return FilesDaf(joinpath(path, "test.daf"), mode; name = "files!", packed = packed)
        end

        nested_test("metadata") do
            return test_metadata_leaf(files_factory)
        end

        nested_test("relayout") do
            return test_packed_relayout(files_factory)
        end

        nested_test("lazy_relayout") do
            return test_packed_lazy_relayout(files_factory)
        end

        nested_test("empty_sparse") do
            return test_packed_empty_sparse(files_factory)
        end

        nested_test("strings") do
            return test_packed_strings(files_factory)
        end

        nested_test("dense_matrix_round_trip") do
            with_packed_dense_matrix_round_trip(files_factory) do daf, path
                shard_path = joinpath(path, "test.daf", "matrices", "row", "col", "data.zip")
                @test isfile(shard_path)
                json = JSON.parsefile(joinpath(path, "test.daf", "matrices", "row", "col", "data.json"))
                @test json["packed_format"] === "indexed+zipped"
                @test json["chunk_shape"] == [2048, 1]
                verify_lazy_dense_matrix_pooling(daf)
                verify_parallel_chunk_reads(
                    get_matrix(daf, "row", "col", "data").array,
                    Matrix{Float32}(reshape(Float32.(1:(4096 * 3)), 4096, 3)),
                    [(1:4096, 1:3), (3:4000, 1:3)],
                )
                verify_lazy_dense_matrix_invalidation(daf)
                return nothing
            end
        end

        nested_test("dense_vector_round_trip") do
            with_packed_dense_vector_round_trip(files_factory) do daf, path
                shard_path = joinpath(path, "test.daf", "vectors", "elem", "data.zip")
                @test isfile(shard_path)
                json = JSON.parsefile(joinpath(path, "test.daf", "vectors", "elem", "data.json"))
                @test json["packed_format"] === "indexed+zipped"
                @test json["chunk_shape"] == [2048]
                verify_parallel_chunk_reads(
                    get_vector(daf, "elem", "data").array,
                    Float32.(1:10_000),
                    [(1:10_000,), (2:9_999,), (2_051:6_149,)],
                )
                return nothing
            end
        end

        nested_test("streaming_dense_matrix_fill") do
            with_packed_streaming_dense_matrix_fill(files_factory) do daf, path
                @test isfile(joinpath(path, "test.daf", "matrices", "row", "col", "data.zip"))
                return nothing
            end
        end

        nested_test("streaming_dense_matrix_fill_uneven_rows") do
            with_packed_streaming_dense_matrix_fill(files_factory; n_rows = 5000) do _daf, _path
                return nothing
            end
        end

        nested_test("streaming_sparse_matrix_fill") do
            data_path(path, suffix) = joinpath(path, "test.daf", "matrices", "row", "col", "data$(suffix)")

            nested_test("in_order") do
                with_packed_streaming_sparse_matrix_fill(files_factory) do _daf, path
                    @test isfile(data_path(path, ".rowval.zip"))
                    @test isfile(data_path(path, ".nzval.zip"))
                    return nothing
                end
            end

            nested_test("reversed") do
                with_packed_streaming_sparse_matrix_fill(files_factory; is_reversed = true) do _daf, _path
                    return nothing
                end
            end

            nested_test("bool") do
                with_packed_streaming_sparse_matrix_fill(files_factory; nzval_of = row -> row % 3 != 1) do _daf, path
                    @test isfile(data_path(path, ".nzval.zip"))
                    return nothing
                end
            end

            nested_test("all_true") do
                with_packed_streaming_sparse_matrix_fill(files_factory; nzval_of = _ -> true) do _daf, path
                    @test !isfile(data_path(path, ".nzval.zip"))
                    @test !isfile(data_path(path, ".nzval"))
                    return nothing
                end
            end

            nested_test("twice") do
                mktempdir() do path
                    daf = files_factory(path; packed = true)
                    add_axis!(daf, "row", ["r$(index)" for index in 1:4096])
                    add_axis!(daf, "col", ["c$(index)" for index in 1:16])
                    @test_throws "wrote elements of a streaming packed sparse component twice" empty_sparse_matrix!(
                        daf,
                        "row",
                        "col",
                        "data",
                        Float32,
                        16384;
                        packed = true,
                    ) do _colptr, _rowval, nzval
                        # The first chunk of 2048 `Float32` values is encoded, then written into again.
                        copyto!(nzval, 1, ones(Float32, 2048), 1, 2048)
                        copyto!(nzval, 1, ones(Float32, 10), 1, 10)
                        return nothing  # UNTESTED
                    end
                    return nothing
                end
            end

            nested_test("chained") do
                mktempdir() do path
                    daf = files_factory(path; packed = true)
                    add_axis!(daf, "row", ["r$(index)" for index in 1:4096])
                    add_axis!(daf, "col", ["c$(index)" for index in 1:16])
                    original = SparseMatrixCSC(
                        4096,
                        16,
                        collect(1:1024:16385),
                        repeat(collect(1:4:4096), 16),
                        Float32.(1:16384),
                    )
                    ChainedVector = DataAxesFormats.PackedFormat.SentinelArrays.ChainedVector
                    chained_rowval = ChainedVector([original.rowval[1:8192], original.rowval[8193:end]])
                    chained_nzval = ChainedVector([original.nzval[1:8192], original.nzval[8193:end]])
                    empty_sparse_matrix!(
                        daf,
                        "row",
                        "col",
                        "data",
                        Float32,
                        16384;
                        packed = true,
                    ) do colptr, rowval, nzval
                        colptr .= original.colptr
                        copyto!(rowval, 1, chained_rowval, 1, 16384)
                        copyto!(nzval, 1, chained_nzval, 1, 16384)
                        return nothing
                    end
                    @test get_matrix(daf, "row", "col", "data") == original
                    return nothing
                end
            end

            nested_test("partly") do
                mktempdir() do path
                    daf = files_factory(path; packed = true)
                    add_axis!(daf, "row", ["r$(index)" for index in 1:4096])
                    add_axis!(daf, "col", ["c$(index)" for index in 1:16])
                    @test_throws "a streaming packed sparse component was left partly written" empty_sparse_matrix!(
                        daf,
                        "row",
                        "col",
                        "data",
                        Float32,
                        16384;
                        packed = true,
                    ) do _colptr, _rowval, _nzval
                        return nothing
                    end
                    return nothing
                end
            end
        end

        nested_test("empty_dense_vector_packed_round_trip") do
            with_packed_empty_dense_vector_round_trip(files_factory) do _daf, path
                @test isfile(joinpath(path, "test.daf", "vectors", "elem", "data.zip"))
                return nothing
            end
        end

        nested_test("below_threshold_stays_flat") do
            with_below_threshold_matrix_round_trip(files_factory) do daf, path
                @test isfile(joinpath(path, "test.daf", "matrices", "row", "col", "data.data"))
                @test !isfile(joinpath(path, "test.daf", "matrices", "row", "col", "data.zip"))
                return nothing
            end
        end

        nested_test("byte_identical_to_zarr_dir") do
            # The on-disk `.zip` bytes must match what `ZarrDaf` writes for the same content
            # (same codec, same chunk shape) so `zarr_convert.jl` can hard-link across backends.
            mktempdir() do path
                n_rows = 4096
                n_cols = 3
                original = Matrix{Float32}(reshape(Float32.(1:(n_rows * n_cols)), n_rows, n_cols))

                files_daf = FilesDaf(joinpath(path, "files.daf"), "w+"; name = "files!", packed = true)
                add_axis!(files_daf, "row", ["r$(index)" for index in 1:n_rows])
                add_axis!(files_daf, "col", ["c$(index)" for index in 1:n_cols])
                set_matrix!(files_daf, "row", "col", "data", original; relayout = false)

                zarr_daf = ZarrDaf(joinpath(path, "zarr.daf.zarr"), "w+"; name = "zarr!", packed = true)
                add_axis!(zarr_daf, "row", ["r$(index)" for index in 1:n_rows])
                add_axis!(zarr_daf, "col", ["c$(index)" for index in 1:n_cols])
                set_matrix!(zarr_daf, "row", "col", "data", original; relayout = false)

                files_shard = read(joinpath(path, "files.daf", "matrices", "row", "col", "data.zip"))
                zarr_shard = read(joinpath(path, "zarr.daf.zarr", "matrices", "row", "col", "data", "c", "0", "0"))
                @test files_shard == zarr_shard
            end
        end

        nested_test("packed_sparse_matrix_round_trip") do
            with_packed_sparse_matrix_round_trip(files_factory) do daf, path
                base = joinpath(path, "test.daf", "matrices", "row", "col", "data")
                @test isfile("$(base).colptr")  # 5 * 4 bytes = 20 bytes < threshold, so flat
                @test isfile("$(base).rowval.zip")  # 32,768 * 4 bytes = 128 KB >= threshold, so packed
                @test isfile("$(base).nzval.zip")
                json = JSON.parsefile("$(base).json")
                @test get(json["colptr"], "packed_format", nothing) === nothing
                @test json["rowval"]["packed_format"] === "indexed+zipped"
                @test json["nzval"]["packed_format"] === "indexed+zipped"
                lazy = get_matrix(daf, "row", "col", "data").array
                verify_parallel_chunk_reads(
                    lazy.rowval_source,
                    Int32[((position - 1) % 8192) + 1 for position in 1:32_768],
                    [(1:32_768,), (5:30_000,)],
                )
                verify_parallel_chunk_reads(
                    lazy.nzval_source,
                    Float32[(div(position - 1, 8192) + 1) * (((position - 1) % 8192) + 1) for position in 1:32_768],
                    [(1:32_768,), (5:30_000,)],
                )
                verify_lazy_sparse_matrix_invalidation(daf)
                return nothing
            end
        end

        nested_test("packed_sparse_string_vector_round_trip") do
            mktempdir() do path
                # 3 K nonempty strings out of 100 K elements (sparse enough that the sparse on-disk
                # encoding wins); both components above threshold: nzind = 3 K x 4 bytes = 12 KB,
                # nzval = 3 K x 16-byte estimate = 48 KB.
                n_elements = 100_000
                original = Vector{String}(undef, n_elements)
                fill!(original, "")
                for index in 1:33:n_elements
                    original[index] = "value_$(index)"
                end

                daf = files_factory(path; packed = true)
                add_axis!(daf, "elem", ["e$(index)" for index in 1:n_elements])
                set_vector!(daf, "elem", "label", original)

                @test get_vector(daf, "elem", "label") == original
                base = joinpath(path, "test.daf", "vectors", "elem", "label")
                @test isfile("$(base).nzind.zip")
                @test isfile("$(base).nzval.zip")
                @test !isfile("$(base).nztxt")
                json = JSON.parsefile("$(base).json")
                @test json["format"] == "sparse"
                @test json["nzind"]["packed_format"] === "indexed+zipped"
                @test json["nzval"]["packed_format"] === "indexed+zipped"
                @test json["nzval"]["eltype"] == "String"
                return nothing
            end
        end
    end

    # `ZipDaf` packed write / read paths mirror `FilesDaf`: the JSON sidecar lives at the same per-property entry name,
    # and the per-property `.zip` (or per-component `<comp>.zip`) bytes are byte-identical to FilesDaf's. The tests
    # exercise each variant end-to-end (write, then read), then validate byte-equivalence with FilesDaf for one
    # canonical property to lock the cross-format invariant.
    nested_test("zip") do
        function zip_factory(
            path::AbstractString,
            mode::AbstractString = "w+";
            packed::Bool = false,
        )::Union{ZipDaf, DafReadOnly}
            return ZipDaf(joinpath(path, "test.daf.zip"), mode; name = "zip!", packed)
        end

        function entry_keys(zip_path::AbstractString)::Set{String}
            return Set(ZipArchives.zip_names(ZipArchives.ZipReader(read(zip_path))))
        end

        function read_entry_json(zip_path::AbstractString, key::AbstractString)::AbstractDict
            zip_reader = ZipArchives.ZipReader(read(zip_path))
            entry_index = findfirst(name -> name == key, ZipArchives.zip_names(zip_reader))
            @assert entry_index !== nothing "missing entry: $(key)"
            return JSON.parse(String(ZipArchives.zip_readentry(zip_reader, entry_index)))
        end

        nested_test("metadata") do
            return test_metadata_leaf(zip_factory)
        end

        nested_test("relayout") do
            return test_packed_relayout(zip_factory)
        end

        nested_test("lazy_relayout") do
            return test_packed_lazy_relayout(zip_factory)
        end

        nested_test("empty_sparse") do
            return test_packed_empty_sparse(zip_factory)
        end

        nested_test("strings") do
            return test_packed_strings(zip_factory)
        end

        nested_test("dense_matrix_round_trip") do
            with_packed_dense_matrix_round_trip(zip_factory) do daf, path
                zip_path = joinpath(path, "test.daf.zip")
                keys = entry_keys(zip_path)
                @test "matrices/row/col/data.zip" in keys
                @test !("matrices/row/col/data.data" in keys)
                json = read_entry_json(zip_path, "matrices/row/col/data.json")
                @test json["packed_format"] === "indexed+zipped"
                @test json["chunk_shape"] == [2048, 1]
                verify_lazy_dense_matrix_pooling(daf)
                verify_parallel_chunk_reads(
                    get_matrix(daf, "row", "col", "data").array,
                    Matrix{Float32}(reshape(Float32.(1:(4096 * 3)), 4096, 3)),
                    [(1:4096, 1:3), (3:4000, 1:3)],
                )
                return nothing
            end
        end

        nested_test("dense_vector_round_trip") do
            with_packed_dense_vector_round_trip(zip_factory) do daf, path
                zip_path = joinpath(path, "test.daf.zip")
                @test "vectors/elem/data.zip" in entry_keys(zip_path)
                json = read_entry_json(zip_path, "vectors/elem/data.json")
                @test json["packed_format"] === "indexed+zipped"
                @test json["chunk_shape"] == [2048]
                verify_parallel_chunk_reads(
                    get_vector(daf, "elem", "data").array,
                    Float32.(1:10_000),
                    [(1:10_000,), (2:9_999,), (2_051:6_149,)],
                )
                return nothing
            end
        end

        nested_test("streaming_dense_matrix_fill") do
            with_packed_streaming_dense_matrix_fill(zip_factory) do _daf, path
                @test "matrices/row/col/data.zip" in entry_keys(joinpath(path, "test.daf.zip"))
                return nothing
            end
        end

        nested_test("streaming_dense_matrix_fill_uneven_rows") do
            with_packed_streaming_dense_matrix_fill(zip_factory; n_rows = 5000) do _daf, _path
                return nothing
            end
        end

        nested_test("streaming_sparse_matrix_fill") do
            data_keys(path) = entry_keys(joinpath(path, "test.daf.zip"))

            nested_test("in_order") do
                with_packed_streaming_sparse_matrix_fill(zip_factory) do _daf, path
                    @test "matrices/row/col/data.rowval.zip" in data_keys(path)
                    @test "matrices/row/col/data.nzval.zip" in data_keys(path)
                    return nothing
                end
            end

            nested_test("reversed") do
                with_packed_streaming_sparse_matrix_fill(zip_factory; is_reversed = true) do _daf, _path
                    return nothing
                end
            end

            nested_test("bool") do
                with_packed_streaming_sparse_matrix_fill(zip_factory; nzval_of = row -> row % 3 != 1) do _daf, path
                    @test "matrices/row/col/data.nzval.zip" in data_keys(path)
                    return nothing
                end
            end

            nested_test("all_true") do
                with_packed_streaming_sparse_matrix_fill(zip_factory; nzval_of = _ -> true) do _daf, path
                    @test !("matrices/row/col/data.nzval.zip" in data_keys(path))
                    return nothing
                end
            end
        end

        nested_test("empty_dense_vector_packed_round_trip") do
            with_packed_empty_dense_vector_round_trip(zip_factory) do _daf, path
                @test "vectors/elem/data.zip" in entry_keys(joinpath(path, "test.daf.zip"))
                return nothing
            end
        end

        nested_test("below_threshold_stays_flat") do
            with_below_threshold_matrix_round_trip(zip_factory) do daf, path
                keys = entry_keys(joinpath(path, "test.daf.zip"))
                @test "matrices/row/col/data.data" in keys
                @test !("matrices/row/col/data.zip" in keys)
                return nothing
            end
        end

        nested_test("packed_sparse_matrix_round_trip") do
            with_packed_sparse_matrix_round_trip(zip_factory) do _daf, path
                zip_path = joinpath(path, "test.daf.zip")
                keys = entry_keys(zip_path)
                @test "matrices/row/col/data.colptr" in keys
                @test "matrices/row/col/data.rowval.zip" in keys
                @test "matrices/row/col/data.nzval.zip" in keys
                json = read_entry_json(zip_path, "matrices/row/col/data.json")
                @test get(json["colptr"], "packed_format", nothing) === nothing
                @test json["rowval"]["packed_format"] === "indexed+zipped"
                @test json["nzval"]["packed_format"] === "indexed+zipped"
                return nothing
            end
        end

        # Packed sparse Bool vector with all-`true` non-zeros on ZipDaf. Exercises the eager read of a packed `nzind`
        # and the `fill(true, nnz)` branch that skips reading `nzval` on disk.
        nested_test("packed_sparse_bool_all_true_vector_round_trip") do
            mktempdir() do path
                n_elements = 8192
                nnz_total = 2048
                nzind = Int32.(1:nnz_total)
                nzval = fill(true, nnz_total)
                original = SparseVector{Bool, Int32}(n_elements, nzind, nzval)
                daf = zip_factory(path; packed = true)
                add_axis!(daf, "elem", ["e$(index)" for index in 1:n_elements])
                set_vector!(daf, "elem", "data", original)
                zip_path = joinpath(path, "test.daf.zip")
                keys = entry_keys(zip_path)
                @test "vectors/elem/data.nzind.zip" in keys
                @test !("vectors/elem/data.nzval" in keys)
                @test !("vectors/elem/data.nzval.zip" in keys)
                roundtripped = get_vector(daf, "elem", "data")
                @test SparseVector(parent(roundtripped)) == original
                return nothing
            end
        end

        # Packed sparse numeric vector on ZipDaf. Exercises the lazy read arm that opens both `nzind` AND
        # `nzval` sources (the `nzval_present` branch of the lazy ZipDaf sparse vector reader).
        nested_test("packed_sparse_numeric_vector_round_trip") do
            mktempdir() do path
                n_elements = 8192
                nnz_total = 2048
                nzind = Int32.(1:nnz_total)
                nzval = Float32.(1:nnz_total)
                original = SparseVector{Float32, Int32}(n_elements, nzind, nzval)
                daf = zip_factory(path; packed = true)
                add_axis!(daf, "elem", ["e$(index)" for index in 1:n_elements])
                set_vector!(daf, "elem", "data", original)
                zip_path = joinpath(path, "test.daf.zip")
                keys = entry_keys(zip_path)
                @test "vectors/elem/data.nzind.zip" in keys
                @test "vectors/elem/data.nzval.zip" in keys
                roundtripped = get_vector(daf, "elem", "data")
                @test SparseVector(parent(roundtripped)) == original
                return nothing
            end
        end

        nested_test("byte_identical_to_files") do
            # The on-disk `.zip` bytes for a packed property are byte-identical to FilesDaf's, so unzip(ZipDaf)
            # produces a FilesDaf directory.
            mktempdir() do path
                n_rows = 4096
                n_cols = 3
                original = Matrix{Float32}(reshape(Float32.(1:(n_rows * n_cols)), n_rows, n_cols))

                files_daf = FilesDaf(joinpath(path, "files.daf"), "w+"; name = "files!", packed = true)
                add_axis!(files_daf, "row", ["r$(index)" for index in 1:n_rows])
                add_axis!(files_daf, "col", ["c$(index)" for index in 1:n_cols])
                set_matrix!(files_daf, "row", "col", "data", original; relayout = false)

                zip_daf = ZipDaf(joinpath(path, "zip.daf.zip"), "w+"; name = "zip!", packed = true)
                add_axis!(zip_daf, "row", ["r$(index)" for index in 1:n_rows])
                add_axis!(zip_daf, "col", ["c$(index)" for index in 1:n_cols])
                set_matrix!(zip_daf, "row", "col", "data", original; relayout = false)

                files_shard = read(joinpath(path, "files.daf", "matrices", "row", "col", "data.zip"))
                zip_reader = ZipArchives.ZipReader(read(joinpath(path, "zip.daf.zip")))
                entry_index = findfirst(name -> name == "matrices/row/col/data.zip", ZipArchives.zip_names(zip_reader))
                zip_shard = ZipArchives.zip_readentry(zip_reader, entry_index)
                @test files_shard == zip_shard
                return nothing
            end
        end

        # `empty_sparse_vector!` / `empty_sparse_matrix!` round-trip on `ZipDaf`. The reserve-and-fill lifecycle is
        # the only path that exercises `format_filled_empty_sparse_*!` (and its supporting `packed_reserve_typed_*!`
        # entry points), as `set_*!` writes the components in one shot.
        nested_test("empty_sparse_vector_lifecycle") do
            mktempdir() do path
                daf = zip_factory(path)
                add_axis!(daf, "elem", ["e1", "e2", "e3", "e4"])
                empty_sparse_vector!(daf, "elem", "data", Float32, 2, Int32) do nzind, nzval
                    nzind .= Int32[2, 4]
                    nzval .= Float32[10.5, 20.5]
                    return nothing
                end
                @test get_vector(daf, "elem", "data") == sparse_vector(Float32[0, 10.5, 0, 20.5])
                return nothing
            end
        end

        nested_test("empty_sparse_matrix_lifecycle") do
            mktempdir() do path
                daf = zip_factory(path)
                add_axis!(daf, "row", ["r1", "r2", "r3"])
                add_axis!(daf, "col", ["c1", "c2"])
                empty_sparse_matrix!(daf, "row", "col", "data", Float32, 2, Int32) do colptr, rowval, nzval
                    colptr .= Int32[1, 2, 3]
                    rowval .= Int32[1, 3]
                    nzval .= Float32[7.5, 9.5]
                    return nothing
                end
                expected = SparseMatrixCSC{Float32, Int32}(3, 2, Int32[1, 2, 3], Int32[1, 3], Float32[7.5, 9.5])
                @test SparseMatrixCSC{Float32, Int32}(parent(get_matrix(daf, "row", "col", "data"))) == expected
                return nothing
            end
        end
    end

    # `H5df` packed write / read paths use the same `chunks_for` decisions as `FilesDaf` / `ZipDaf` / `ZarrDaf` but
    # encode through HDF5's chunked-dataset layout with a registered filter pipeline (no `.zip` files; the bytes
    # live inside the HDF5 file). The tests exercise each variant end-to-end (write, then read), validate the on-disk
    # chunk shape via `HDF5.get_chunk`, and assert that packed datasets surface as `ChunkedArray` (dense) or
    # `LazySparseMatrix` over `ChunkedArray` sources (sparse) on read while flat datasets keep the mmap fast path.
    nested_test("h5df") do
        function h5df_factory(
            path::AbstractString,
            mode::AbstractString = "w";
            packed::Bool = false,
        )::Union{H5df, DafReadOnly}
            return H5df(joinpath(path, "test.h5df"), mode; name = "h5df!", packed)
        end

        function h5df_dataset_at(daf::H5df, group_name::AbstractString, axes_and_name::AbstractString...)::HDF5.Dataset
            object = daf.root[group_name]
            for component in axes_and_name
                object = object[component]
            end
            @assert object isa HDF5.Dataset
            return object
        end

        nested_test("metadata") do
            return test_metadata_leaf(h5df_factory)
        end

        nested_test("relayout") do
            return test_packed_relayout(h5df_factory)
        end

        nested_test("lazy_relayout") do
            return test_packed_lazy_relayout(h5df_factory)
        end

        nested_test("empty_sparse") do
            return test_packed_empty_sparse(h5df_factory)
        end

        nested_test("strings") do
            return test_packed_strings(h5df_factory)
        end

        nested_test("dense_matrix_round_trip") do
            with_packed_dense_matrix_round_trip(h5df_factory) do daf, _path
                dataset = h5df_dataset_at(daf, "matrices", "row", "col", "data")
                @test HDF5.ischunked(dataset)
                @test HDF5.get_chunk(dataset) == (2048, 1)
                verify_lazy_dense_matrix_pooling(daf)
                verify_lazy_dense_matrix_invalidation(daf)
                return nothing
            end
        end

        nested_test("dense_vector_round_trip") do
            with_packed_dense_vector_round_trip(h5df_factory) do daf, _path
                dataset = h5df_dataset_at(daf, "vectors", "elem", "data")
                @test HDF5.ischunked(dataset)
                @test HDF5.get_chunk(dataset) == (2048,)
                return nothing
            end
        end

        nested_test("streaming_dense_matrix_fill") do
            with_packed_streaming_dense_matrix_fill(h5df_factory) do daf, _path
                dataset = h5df_dataset_at(daf, "matrices", "row", "col", "data")
                @test HDF5.ischunked(dataset)
                @test HDF5.get_chunk(dataset) == (2048, 1)
                return nothing
            end
        end

        nested_test("streaming_dense_matrix_fill_uneven_rows") do
            # 5000 rows is not a multiple of 2048: the last row tile of every column is a partial chunk that HDF5
            # transparently zero-pads to the chunk shape. Validate that the round-trip recovers the original
            # matrix bytes (no corruption from the partial-tile path).
            with_packed_streaming_dense_matrix_fill(h5df_factory; n_rows = 5000) do daf, _path
                dataset = h5df_dataset_at(daf, "matrices", "row", "col", "data")
                @test HDF5.ischunked(dataset)
                @test HDF5.get_chunk(dataset) == (2048, 1)
                return nothing
            end
        end

        nested_test("streaming_sparse_matrix_fill") do
            nested_test("in_order") do
                with_packed_streaming_sparse_matrix_fill(h5df_factory) do daf, _path
                    @test HDF5.ischunked(h5df_dataset_at(daf, "matrices", "row", "col", "data", "rowval"))
                    @test HDF5.ischunked(h5df_dataset_at(daf, "matrices", "row", "col", "data", "nzval"))
                    return nothing
                end
            end

            nested_test("reversed") do
                with_packed_streaming_sparse_matrix_fill(h5df_factory; is_reversed = true) do _daf, _path
                    return nothing
                end
            end

            nested_test("bool") do
                with_packed_streaming_sparse_matrix_fill(h5df_factory; nzval_of = row -> row % 3 != 1) do daf, _path
                    @test HDF5.ischunked(h5df_dataset_at(daf, "matrices", "row", "col", "data", "nzval"))
                    return nothing
                end
            end

            nested_test("all_true") do
                with_packed_streaming_sparse_matrix_fill(h5df_factory; nzval_of = _ -> true) do daf, _path
                    @test !haskey(daf.root["matrices"]["row"]["col"]["data"], "nzval")
                    return nothing
                end
            end
        end

        nested_test("empty_dense_vector_packed_round_trip") do
            with_packed_empty_dense_vector_round_trip(h5df_factory) do daf, _path
                dataset = h5df_dataset_at(daf, "vectors", "elem", "data")
                @test HDF5.ischunked(dataset)
                @test HDF5.get_chunk(dataset) == (2048,)
                return nothing
            end
        end

        nested_test("below_threshold_stays_flat") do
            with_below_threshold_matrix_round_trip(h5df_factory) do daf, _path
                dataset = h5df_dataset_at(daf, "matrices", "row", "col", "data")
                @test !HDF5.ischunked(dataset)
                @test HDF5.iscontiguous(dataset)
                return nothing
            end
        end

        nested_test("packed_sparse_matrix_round_trip") do
            with_packed_sparse_matrix_round_trip(h5df_factory) do daf, _path
                colptr_dataset = h5df_dataset_at(daf, "matrices", "row", "col", "data", "colptr")
                rowval_dataset = h5df_dataset_at(daf, "matrices", "row", "col", "data", "rowval")
                nzval_dataset = h5df_dataset_at(daf, "matrices", "row", "col", "data", "nzval")
                # 5 x Int32 = 20 bytes < threshold, so flat. 32,768 x 4 bytes = 128 KB >= threshold, so packed.
                @test !HDF5.ischunked(colptr_dataset)
                @test HDF5.iscontiguous(colptr_dataset)
                @test HDF5.ischunked(rowval_dataset)
                @test HDF5.get_chunk(rowval_dataset) == (2048,)
                @test HDF5.ischunked(nzval_dataset)
                @test HDF5.get_chunk(nzval_dataset) == (2048,)
                lazy_matrix = parent(parent(get_matrix(daf, "row", "col", "data")))
                @test lazy_matrix isa LazySparseMatrix{Float32, Int32}
                @test lazy_matrix.rowval_source isa DataAxesFormats.PackedFormat.ChunkedArray{Int32, 1}
                @test lazy_matrix.nzval_source isa DataAxesFormats.PackedFormat.ChunkedArray{Float32, 1}
                verify_lazy_sparse_matrix_invalidation(daf)
                return nothing
            end
        end

        # Each component is chunked on its own. 2048 `Int64` row indices (16 KB) are chunked, while 2048 `UInt8` values
        # (2 KB) are contiguous.
        nested_test("mixed_packed_flat_sparse_matrix") do
            mktempdir() do path
                daf = h5df_factory(path; packed = true)
                add_axis!(daf, "row", ["r$(index)" for index in 1:4096])
                add_axis!(daf, "col", ["c1", "c2"])
                original =
                    SparseMatrixCSC{UInt8, Int64}(sparse(Int64.(1:2048), fill(1, 2048), fill(UInt8(7), 2048), 4096, 2))
                set_matrix!(daf, "row", "col", "data", original; relayout = false)
                @test HDF5.ischunked(h5df_dataset_at(daf, "matrices", "row", "col", "data", "rowval"))
                @test !HDF5.ischunked(h5df_dataset_at(daf, "matrices", "row", "col", "data", "nzval"))
                empty_cache!(daf)
                @test get_matrix(daf, "row", "col", "data") == original
                return nothing
            end
        end

        nested_test("empty_sparse_vector_lifecycle") do
            # `empty_sparse_vector!` lifecycle: `format_get_empty_sparse_vector!` returns in-RAM `Vector{I}` /
            # `Vector{T}`, the user fills them via the public API, and `format_filled_empty_sparse_vector!` writes
            # both components to disk via `write_packed_dense_dataset!`.
            mktempdir() do path
                n_elements = 16_384
                nnz_count = 4_096
                daf = h5df_factory(path; packed = true)
                add_axis!(daf, "elem", ["e$(index)" for index in 1:n_elements])
                empty_sparse_vector!(daf, "elem", "data", Float32, nnz_count, Int32) do nzind, nzval
                    nzind .= Int32.(1:nnz_count)
                    nzval .= Float32.(1:nnz_count)
                    return nothing
                end

                expected = sparse_vector([index <= nnz_count ? Float32(index) : 0.0f0 for index in 1:n_elements])
                @test get_vector(daf, "elem", "data") == expected
                # Both components are above the byte threshold, so they are packed datasets.
                nzind_dataset = h5df_dataset_at(daf, "vectors", "elem", "data", "nzind")
                nzval_dataset = h5df_dataset_at(daf, "vectors", "elem", "data", "nzval")
                @test HDF5.ischunked(nzind_dataset)
                @test HDF5.ischunked(nzval_dataset)
                return nothing
            end
        end

        nested_test("empty_sparse_matrix_lifecycle") do
            mktempdir() do path
                n_rows = 8192
                n_cols = 4
                nnz_per_col = 1024
                nnz_total = nnz_per_col * n_cols
                daf = h5df_factory(path; packed = true)
                add_axis!(daf, "row", ["r$(index)" for index in 1:n_rows])
                add_axis!(daf, "col", ["c$(index)" for index in 1:n_cols])
                empty_sparse_matrix!(daf, "row", "col", "data", Float32, nnz_total, Int32) do colptr, rowval, nzval
                    for column in 1:n_cols
                        colptr[column] = Int32((column - 1) * nnz_per_col + 1)
                        nz_range = ((column - 1) * nnz_per_col + 1):(column * nnz_per_col)
                        copyto!(rowval, first(nz_range), Int32.(1:nnz_per_col), 1, nnz_per_col)
                        column_values = Float32.((1:nnz_per_col) .+ (column - 1) * nnz_per_col)
                        copyto!(nzval, first(nz_range), column_values, 1, nnz_per_col)
                    end
                    colptr[n_cols + 1] = Int32(nnz_total + 1)
                    return nothing
                end

                lazy_matrix = parent(parent(get_matrix(daf, "row", "col", "data")))
                @test lazy_matrix isa LazySparseMatrix{Float32, Int32}
                # `colptr` (5 x Int32 = 20 B) stays flat; `rowval` and `nzval` (4096 x 4 B = 16 KB >= threshold) pack.
                colptr_dataset = h5df_dataset_at(daf, "matrices", "row", "col", "data", "colptr")
                rowval_dataset = h5df_dataset_at(daf, "matrices", "row", "col", "data", "rowval")
                nzval_dataset = h5df_dataset_at(daf, "matrices", "row", "col", "data", "nzval")
                @test !HDF5.ischunked(colptr_dataset)
                @test HDF5.ischunked(rowval_dataset)
                @test HDF5.ischunked(nzval_dataset)
                return nothing
            end
        end

        nested_test("packed_relayout_dense_matrix") do
            # `relayout = true` calls `format_relayout_matrix!` which (when the original direction packs) routes
            # through the streaming `PackedDenseMatrix` and must `flush_packed_dense_matrix!` to commit the bytes.
            # The 4096 x 3 shape packs in the original direction (column byte-size 16 KB >= threshold) but the
            # relayouted (3 x 4096) shape stays flat (`chunks_for` returns `nothing` because `shape[1] * sizeof(T)
            # < target_bytes`, as the 3-row direction has only 12 bytes per "column"). Dual-packed relayout would
            # require `relayout!` to support a `PackedDenseMatrix` destination, which it currently doesn't (latent
            # gap shared with `FilesDaf` / `ZarrDaf` / `ZipDaf`).
            mktempdir() do path
                n_rows = 4096
                n_cols = 3
                original = Matrix{Float32}(reshape(Float32.(1:(n_rows * n_cols)), n_rows, n_cols))
                daf = h5df_factory(path; packed = true)
                add_axis!(daf, "row", ["r$(index)" for index in 1:n_rows])
                add_axis!(daf, "col", ["c$(index)" for index in 1:n_cols])
                set_matrix!(daf, "row", "col", "data", original; relayout = true)
                @test get_matrix(daf, "row", "col", "data") == original
                @test get_matrix(daf, "col", "row", "data") == original'
                row_dataset = h5df_dataset_at(daf, "matrices", "row", "col", "data")
                col_dataset = h5df_dataset_at(daf, "matrices", "col", "row", "data")
                @test HDF5.ischunked(row_dataset)
                @test !HDF5.ischunked(col_dataset)
                @test HDF5.iscontiguous(col_dataset)
                return nothing
            end
        end

        nested_test("packed_relayout_dense_matrix_dual_packed") do
            # Both directions cross the byte threshold: original (2048 x 2048) Float32 and relayouted
            # (2048 x 2048) Float32, with column byte-size 8 KB >= DAF_PACKED_TARGET_CHUNK_KB. The relayouted
            # destination is allocated as a `PackedDenseMatrix` streaming wrapper, and `relayout!` must walk
            # `MatrixLayouts.unnamed_relayout(::PackedDenseMatrix, ::AbstractMatrix)` to populate it column-
            # by-column. Validates the dual-packed-relayout fix.
            mktempdir() do path
                n_rows = 2048
                n_cols = 2048
                original = Matrix{Float32}(reshape(Float32.(1:(n_rows * n_cols)), n_rows, n_cols))
                daf = h5df_factory(path; packed = true)
                add_axis!(daf, "row", ["r$(index)" for index in 1:n_rows])
                add_axis!(daf, "col", ["c$(index)" for index in 1:n_cols])
                set_matrix!(daf, "row", "col", "data", original; relayout = true)
                @test get_matrix(daf, "row", "col", "data") == original
                @test get_matrix(daf, "col", "row", "data") == original'
                row_dataset = h5df_dataset_at(daf, "matrices", "row", "col", "data")
                col_dataset = h5df_dataset_at(daf, "matrices", "col", "row", "data")
                @test HDF5.ischunked(row_dataset)
                @test HDF5.ischunked(col_dataset)
                return nothing
            end
        end

        nested_test("packed_relayout_sparse_matrix") do
            mktempdir() do path
                n_rows = 8192
                n_cols = 4
                column_pointers = Int32[1 + (index - 1) * n_rows for index in 1:(n_cols + 1)]
                row_indices = Int32[((position - 1) % n_rows) + 1 for position in 1:(n_cols * n_rows)]
                nz_values = Float32[
                    (div(position - 1, n_rows) + 1) * (((position - 1) % n_rows) + 1) for
                    position in 1:(n_cols * n_rows)
                ]
                original = SparseMatrixCSC{Float32, Int32}(n_rows, n_cols, column_pointers, row_indices, nz_values)
                daf = h5df_factory(path; packed = true)
                add_axis!(daf, "row", ["r$(index)" for index in 1:n_rows])
                add_axis!(daf, "col", ["c$(index)" for index in 1:n_cols])
                set_matrix!(daf, "row", "col", "data", original; relayout = true)
                @test get_matrix(daf, "row", "col", "data") == original
                @test get_matrix(daf, "col", "row", "data") == original'
                # The relayouted property's `rowval` / `nzval` should both pack.
                rowval_dataset = h5df_dataset_at(daf, "matrices", "col", "row", "data", "rowval")
                nzval_dataset = h5df_dataset_at(daf, "matrices", "col", "row", "data", "nzval")
                @test HDF5.ischunked(rowval_dataset)
                @test HDF5.ischunked(nzval_dataset)
                return nothing
            end
        end

        nested_test("hdf5_filters_for") do
            # `hdf5_filters_for` translates each user-facing `DAF_PACKED_COMPRESSION` symbol into the matching
            # `HDF5.Filters.Filter` chain. Cover all five codecs at the function level. Full end-to-end packed
            # writes-per-codec are exercised indirectly by the default-codec tests above.
            for_codec = ComposedFunction(
                DataAxesFormats.H5dfFormat.hdf5_filters_for,
                DataAxesFormats.PackedFormat.compressor_for,
            )

            blosc_zstd = for_codec(:blosc_zstd_bitshuffle)
            @test length(blosc_zstd) == 1
            @test blosc_zstd[1] isa BloscFilter
            @test blosc_zstd[1].shuffle == H5Zblosc.BITSHUFFLE

            blosc_lz4 = for_codec(:blosc_lz4_bitshuffle)
            @test length(blosc_lz4) == 1
            @test blosc_lz4[1] isa BloscFilter
            @test blosc_lz4[1].shuffle == H5Zblosc.BITSHUFFLE

            zstd = for_codec(:zstd)
            @test length(zstd) == 1
            @test zstd[1] isa ZstdFilter

            gzip = for_codec(:gzip)
            @test length(gzip) == 1
            @test gzip[1] isa HDF5.Filters.Deflate

            gzip_shuffle = for_codec(:gzip_shuffle)
            @test length(gzip_shuffle) == 2
            @test gzip_shuffle[1] isa HDF5.Filters.Shuffle
            @test gzip_shuffle[2] isa HDF5.Filters.Deflate
            return nothing
        end

        nested_test("packed_sparse_bool_all_true_round_trip") do
            # Bool sparse properties whose non-zero values are all `true` skip writing `nzval` on disk; the read
            # path then materialises `nzval_source = fill(true, length(rowval_dataset))` inside the
            # `LazySparseMatrix` arm. Need `rowval` packed to hit that arm: 2048 nonzeros x 4 B = 8 KB >= threshold.
            mktempdir() do path
                n_rows = 8192
                n_cols = 1
                nnz_total = 2048
                column_pointers = Int32[1, nnz_total + 1]
                row_indices = Int32.(1:nnz_total)
                nz_values = fill(true, nnz_total)
                original = SparseMatrixCSC{Bool, Int32}(n_rows, n_cols, column_pointers, row_indices, nz_values)
                daf = h5df_factory(path; packed = true)
                add_axis!(daf, "row", ["r$(index)" for index in 1:n_rows])
                add_axis!(daf, "col", ["c$(index)" for index in 1:n_cols])
                set_matrix!(daf, "row", "col", "data", original; relayout = false)

                matrix_object = daf.root["matrices"]["row"]["col"]["data"]
                @test matrix_object isa HDF5.Group
                @test !haskey(matrix_object, "nzval")  # all-true, so nzval is skipped on disk

                roundtripped = parent(parent(get_matrix(daf, "row", "col", "data")))
                @test roundtripped isa LazySparseMatrix{Bool, Int32}
                @test SparseMatrixCSC(roundtripped) == original
                return nothing
            end
        end
    end

    # For each writer-supported codec (one STORED variant + one ZIP-method-mapped variant of each), write
    # packed vector and matrix properties through `FilesDaf` and verify: daf reads them back unchanged;
    # `unzip -t` validates every entry's CRC (i.e. generic ZIP tools see well-formed entries with
    # auto-decompressible payloads for the method-mapped codecs); STORED shards carry a `codec.json`
    # manifest that parses to a Zarr v3 codec list.
    nested_test("per_codec_round_trip") do
        # `system_unzip_supported` flags codecs whose ZIP method is widely supported by `unzip` (STORED
        # and DEFLATE). Method 93 (zstd) is newer than the InfoZip versions shipped on most platforms
        # (e.g. macOS), so the daf round-trip alone exercises that codec, and `unzip -tq` is skipped.
        for (codec_symbol, expected_codec_name, has_codec_json, system_unzip_supported) in (
            (:blosc_lz4_bitshuffle, "blosc", true, true),
            (:gzip_shuffle, "blosc", true, true),
            (:zstd, "zstd", false, false),
            (:gzip, "gzip", false, true),
        )
            nested_test(string(codec_symbol)) do
                saved_compression = DataAxesFormats.PackedFormat.DAF_PACKED_COMPRESSION
                try
                    DataAxesFormats.PackedFormat.DAF_PACKED_COMPRESSION = codec_symbol
                    mktempdir() do path
                        n_elements = 10_000
                        n_rows = 4096
                        n_cols = 3
                        original_vec = Float32.(1:n_elements)
                        original_mat = Matrix{Float32}(reshape(Float32.(1:(n_rows * n_cols)), n_rows, n_cols))
                        daf = FilesDaf(joinpath(path, "test.daf"), "w+"; name = "src!", packed = true)
                        add_axis!(daf, "elem", ["e$(index)" for index in 1:n_elements])
                        add_axis!(daf, "row", ["r$(index)" for index in 1:n_rows])
                        add_axis!(daf, "col", ["c$(index)" for index in 1:n_cols])
                        set_vector!(daf, "elem", "v", original_vec)
                        set_vector!(daf, "elem", "s", string.(original_vec))
                        set_matrix!(daf, "row", "col", "m", original_mat; relayout = false)

                        reader = FilesDaf(joinpath(path, "test.daf"), "r")
                        @test get_vector(reader, "elem", "v") == original_vec
                        @test get_vector(reader, "elem", "s") == string.(original_vec)
                        @test get_matrix(reader, "row", "col", "m") == original_mat

                        vec_shard = joinpath(path, "test.daf", "vectors", "elem", "v.zip")
                        mat_shard = joinpath(path, "test.daf", "matrices", "row", "col", "m.zip")
                        for shard_path in (vec_shard, mat_shard)
                            @test isfile(shard_path)
                            if system_unzip_supported
                                # `unzip -tq` decompresses each entry (auto for method 8, identity for
                                # STORED) and validates CRCs against the LFH/CD fields. Any malformed
                                # entry produces a non-zero exit.
                                @test success(`unzip -tq $(shard_path)`)
                            end
                            if has_codec_json
                                json_bytes = read(`unzip -p $(shard_path) codec.json`)
                                codec_list = JSON.parse(String(json_bytes))
                                @test codec_list isa AbstractVector
                                @test length(codec_list) == 2
                                @test codec_list[1]["name"] == "bytes"
                                @test codec_list[2]["name"] == expected_codec_name
                            end
                        end
                        return nothing
                    end
                finally
                    DataAxesFormats.PackedFormat.DAF_PACKED_COMPRESSION = saved_compression
                end
            end
        end
    end

    # A lazy read decodes each chunk it uses whole straight into the destination. Each column ends in a partial chunk at
    # the trailing edge, and partially used chunks are pooled, so reads also mix pooled and missing chunks.
    nested_test("direct_decoding") do
        n_rows = 2 * 2048 + 100
        n_columns = 3
        values = Float32[row + column / 10 for row in 1:n_rows, column in 1:n_columns]
        pool = DataAxesFormats.PackedFormat.LOCAL_CHUNK_POOL
        for compression in DataAxesFormats.PackedFormat.SUPPORTED_COMPRESSION_CODECS
            nested_test("$(compression)") do
                for (format_name, create_daf) in (
                    ("files", path -> FilesDaf(joinpath(path, "test.daf"), "w+"; name = "files!", packed = true)),
                    ("zip", path -> ZipDaf(joinpath(path, "test.daf.zip"), "w+"; name = "zip!", packed = true)),
                    ("zarr", path -> ZarrDaf(joinpath(path, "test.daf.zarr"), "w+"; name = "zarr!", packed = true)),
                    (
                        "zarr_zip",
                        path -> ZarrDaf(joinpath(path, "test.daf.zarr.zip"), "w+"; name = "zarr_zip!", packed = true),
                    ),
                    ("h5df", path -> H5df(joinpath(path, "test.h5df"), "w+"; name = "h5df!", packed = true)),
                )
                    nested_test(format_name) do
                        saved_compression = DataAxesFormats.PackedFormat.DAF_PACKED_COMPRESSION
                        try
                            DataAxesFormats.PackedFormat.DAF_PACKED_COMPRESSION = compression
                            mktempdir() do path
                                daf = create_daf(path)
                                add_axis!(daf, "row", ["r$(index)" for index in 1:n_rows])
                                add_axis!(daf, "column", ["c$(index)" for index in 1:n_columns])
                                set_matrix!(daf, "row", "column", "m", values; relayout = false)
                                empty_cache!(daf)
                                lazy = get_matrix(daf, "row", "column", "m"; relayout = false).array
                                @test lazy isa DataAxesFormats.PackedFormat.ChunkedArray
                                n_pooled_chunks() = count(key -> key[1] == lazy.source_id, keys(pool.chunks))

                                @test lazy[:, 1] == values[:, 1]
                                @test n_pooled_chunks() == 0
                                @test lazy[5, :] == values[5, :]
                                @test n_pooled_chunks() == n_columns
                                @test lazy[:, 2] == values[:, 2]
                                @test collect(lazy) == values

                                chunk_rows = lazy.chunk_shape[1]
                                @test n_rows % chunk_rows != 0
                                second_chunk_rows = (chunk_rows + 1):(2 * chunk_rows)
                                buffer = Matrix{Float32}(undef, chunk_rows, 1)
                                DiskArrays.readblock!(lazy, buffer, second_chunk_rows, 1:1)
                                @test vec(buffer) == values[second_chunk_rows, 1]
                                n_allocated_bytes =
                                    @allocated DiskArrays.readblock!(lazy, buffer, second_chunk_rows, 3:3)
                                @test vec(buffer) == values[second_chunk_rows, 3]
                                # zlib allocates its own decoder state (about 40 KB) for every gzip chunk.
                                if compression != :gzip
                                    @test n_allocated_bytes < div(sizeof(buffer), 2)
                                end
                                return nothing
                            end
                        finally
                            DataAxesFormats.PackedFormat.DAF_PACKED_COMPRESSION = saved_compression
                        end
                    end
                end
                return nothing
            end
        end
    end

    # `parallel_foreach_column_wo_rng` reads a lazy matrix one column at a time, allocating much less than a chunk
    # (8 KB) per column. It reads a view of it the same way. While a caller holds the materialization, it reads that
    # instead.
    nested_test("foreach_column") do
        n_rows = 2 * 2048 + 100
        n_columns = 40
        dense_values = Float32[row + column / 10 for row in 1:n_rows, column in 1:n_columns]
        sparse_values =
            sparse(Float32[(row + column) % 3 == 0 ? row + column / 10 : 0 for row in 1:n_rows, column in 1:n_columns])

        function column_sums(matrix::AbstractMatrix, columns::AbstractVector{<:Integer})::Vector{Float32}
            sums = zeros(Float32, length(columns))
            parallel_foreach_column_wo_rng(matrix; columns, policy = :serial) do position, _, column
                sums[position] = sum(column)
                return nothing
            end
            return sums
        end

        for (format_name, create_daf) in (
            ("files", path -> FilesDaf(joinpath(path, "test.daf"), "w+"; name = "files!", packed = true)),
            ("zip", path -> ZipDaf(joinpath(path, "test.daf.zip"), "w+"; name = "zip!", packed = true)),
            ("zarr", path -> ZarrDaf(joinpath(path, "test.daf.zarr"), "w+"; name = "zarr!", packed = true)),
            ("zarr_zip", path -> ZarrDaf(joinpath(path, "test.daf.zarr.zip"), "w+"; name = "zarr_zip!", packed = true)),
            ("h5df", path -> H5df(joinpath(path, "test.h5df"), "w+"; name = "h5df!", packed = true)),
        )
            nested_test(format_name) do
                mktempdir() do path
                    daf = create_daf(path)
                    add_axis!(daf, "row", ["r$(index)" for index in 1:n_rows])
                    add_axis!(daf, "column", ["c$(index)" for index in 1:n_columns])
                    set_matrix!(daf, "row", "column", "dense", dense_values; relayout = false)
                    set_matrix!(daf, "row", "column", "sparse", sparse_values; relayout = false)
                    for (name, values) in (("dense", dense_values), ("sparse", sparse_values))
                        empty_cache!(daf)
                        lazy = get_matrix(daf, "row", "column", name; relayout = false).array
                        expected_sums = vec(sum(values; dims = 1))
                        @test column_scratch(lazy) !== nothing
                        @test isapprox(column_sums(lazy, 1:n_columns), expected_sums)
                        n_few_bytes = @allocated column_sums(lazy, 1:4)
                        n_many_bytes = @allocated column_sums(lazy, 1:n_columns)
                        @test (n_many_bytes - n_few_bytes) / (n_columns - 4) < 4096
                        for rows in (:, 1:2:n_rows)
                            @test isapprox(
                                column_sums(view(lazy, rows, 1:n_columns), 1:n_columns),
                                vec(sum(values[rows, :]; dims = 1)),
                            )
                            n_few_bytes = @allocated column_sums(view(lazy, rows, 1:4), 1:4)
                            n_many_bytes = @allocated column_sums(view(lazy, rows, 1:n_columns), 1:n_columns)
                            @test (n_many_bytes - n_few_bytes) / (n_columns - 4) < 4096
                        end
                        materialization = plain_array(lazy)
                        @test column_scratch(lazy) === nothing
                        @test isapprox(column_sums(lazy, 1:n_columns), expected_sums)
                        @test materialization == values
                    end
                    return nothing
                end
            end
        end
    end

    # `read_stored_entries!` reads ranges of the stored entries of a lazy sparse matrix, aligned or not, and allocates
    # nothing once its scratch has read them. HDF5 allocates about half a KB per chunk it reads. A matrix of all-true
    # `Bool`s stores no values, so its values source is a plain vector. While a caller holds the materialization, the
    # matrix has no scratch.
    nested_test("stored_entries") do
        n_rows = 2 * 2048 + 100
        n_columns = 40
        sparse_values =
            sparse(Float32[(row + column) % 3 == 0 ? row + column / 10 : 0 for row in 1:n_rows, column in 1:n_columns])
        true_values = sparse([(row + column) % 3 == 0 for row in 1:n_rows, column in 1:n_columns])

        function read_entries!(
            rowval_buffer::AbstractVector{<:Integer},
            nzval_buffer::AbstractVector,
            scratch::Any,
            lazy::AbstractMatrix,
            entry_range::UnitRange{Int},
        )::Int
            n_entries = length(entry_range)
            return @allocated read_stored_entries!(
                view(rowval_buffer, 1:n_entries),
                view(nzval_buffer, 1:n_entries),
                scratch,
                lazy,
                entry_range,
            )
        end

        # The number of chunks of a component source that a range of entries touches.
        function n_chunks_touched(source::AbstractVector, entry_range::UnitRange{Int})::Int
            if isempty(entry_range) || !(source isa DataAxesFormats.PackedFormat.ChunkedArray)
                return 0
            end
            chunk_length = source.chunk_shape[1]
            return div(last(entry_range) - 1, chunk_length) - div(first(entry_range) - 1, chunk_length) + 1
        end

        for (format_name, create_daf) in (
            ("files", path -> FilesDaf(joinpath(path, "test.daf"), "w+"; name = "files!", packed = true)),
            ("zip", path -> ZipDaf(joinpath(path, "test.daf.zip"), "w+"; name = "zip!", packed = true)),
            ("zarr", path -> ZarrDaf(joinpath(path, "test.daf.zarr"), "w+"; name = "zarr!", packed = true)),
            ("zarr_zip", path -> ZarrDaf(joinpath(path, "test.daf.zarr.zip"), "w+"; name = "zarr_zip!", packed = true)),
            ("h5df", path -> H5df(joinpath(path, "test.h5df"), "w+"; name = "h5df!", packed = true)),
        )
            nested_test(format_name) do
                mktempdir() do path
                    daf = create_daf(path)
                    add_axis!(daf, "row", ["r$(index)" for index in 1:n_rows])
                    add_axis!(daf, "column", ["c$(index)" for index in 1:n_columns])
                    set_matrix!(daf, "row", "column", "sparse", sparse_values; relayout = false)
                    set_matrix!(daf, "row", "column", "true", true_values; relayout = false)
                    for (name, values) in (("sparse", sparse_values), ("true", true_values))
                        empty_cache!(daf)
                        lazy = get_matrix(daf, "row", "column", name; relayout = false).array
                        scratch = stored_entries_scratch(lazy)
                        @test scratch !== nothing
                        alignment = stored_entries_alignment(lazy)
                        @test alignment > 1
                        n_stored = nnz(values)
                        @test n_stored > 3 * alignment
                        rowval_buffer = Vector{SparseArrays.indtype(lazy)}(undef, n_stored)
                        nzval_buffer = Vector{eltype(lazy)}(undef, n_stored)
                        for entry_range in (
                            1:n_stored,
                            1:alignment,
                            (alignment + 1):(3 * alignment),
                            5:(alignment + 7),
                            (alignment - 3):(alignment + 2),
                            (n_stored - 10):n_stored,
                            1:0,
                        )
                            read_entries!(rowval_buffer, nzval_buffer, scratch, lazy, entry_range)
                            n_entries = length(entry_range)
                            @test view(rowval_buffer, 1:n_entries) == rowvals(values)[entry_range]
                            @test view(nzval_buffer, 1:n_entries) == nonzeros(values)[entry_range]
                            n_bytes = read_entries!(rowval_buffer, nzval_buffer, scratch, lazy, entry_range)
                            if format_name == "h5df"
                                n_chunks =
                                    n_chunks_touched(lazy.rowval_source, entry_range) +
                                    n_chunks_touched(lazy.nzval_source, entry_range)
                                @test n_bytes <= 1024 * n_chunks
                            else
                                @test n_bytes == 0
                            end
                        end
                        materialization = plain_array(lazy)
                        @test stored_entries_scratch(lazy) === nothing
                        @test materialization == values
                    end
                    return nothing
                end
            end
        end
    end

    # All three ZIP-family backends (FilesDaf, ZipDaf, HttpDaf) read packed shards through the ZIP CD; a
    # shard labeled `packed_format == "zipped"` (foreign FilesDaf-style producer) is structurally
    # indistinguishable on read from the daf-written `"indexed+zipped"` shape. Verify each backend can open
    # a relabeled source. The fixture writes a packed FilesDaf, relabels the sidecar + `metadata.json`, then
    # routes the same on-disk bytes to each backend.
    nested_test("zipped_only_reads") do
        function with_zipped_only_source(action::Function)::Nothing
            mktempdir() do path
                n_elements = 10_000
                original = Float32.(1:n_elements)
                files_src = joinpath(path, "src.daf")
                source = FilesDaf(files_src, "w+"; name = "src!", packed = true)
                add_axis!(source, "elem", ["e$(index)" for index in 1:n_elements])
                set_vector!(source, "elem", "v", original)
                for (relative, key) in [("vectors/elem/v.json", nothing), ("metadata.json", "vectors/elem/v")]
                    full_path = joinpath(files_src, relative)
                    descriptor = JSON.parse(read(full_path, String))
                    if key === nothing
                        descriptor["packed_format"] = "zipped"
                    else
                        descriptor[key]["packed_format"] = "zipped"
                    end
                    write(full_path, JSON.json(descriptor))
                end
                action(path, files_src, original)
                return nothing
            end
        end

        nested_test("zipdaf") do
            with_zipped_only_source() do path, files_src, original
                zip_path = joinpath(path, "src.daf.zip")
                store = MmapZipStore(zip_path; writable = true, create = true)
                try
                    for (root, _, filenames) in walkdir(files_src)
                        for filename in filenames
                            absolute = joinpath(root, filename)
                            relative = relpath(absolute, files_src)
                            store[relative] = read(absolute)
                        end
                    end
                finally
                    close(store)
                end
                GC.gc()
                @test get_vector(ZipDaf(zip_path, "r"; name = "z!"), "elem", "v") == original
                return nothing
            end
        end

        nested_test("httpdaf") do
            with_zipped_only_source() do _path, files_src, original
                with_served_directory(files_src) do url
                    @test get_vector(HttpDaf(url; name = "h!"), "elem", "v") == original
                    return nothing
                end
                return nothing
            end
        end
    end

    # All three Zarr-family backends (ZarrDaf direct, ZarrDaf-Zip, ZarrDaf-Http) read packed shards through
    # the Zarr shard index, so a sharded array with no `daf_packed_format` attribute (foreign Zarr-style
    # producer) is structurally readable just like a daf-written one. The fixture writes a packed
    # ZarrDaf-Dir, strips the attribute from the array's `zarr.json`, then routes the same on-disk bytes to
    # each Zarr-family backend.
    nested_test("indexed_only_reads") do
        function with_indexed_only_source(action::Function)::Nothing
            mktempdir() do path
                n_elements = 10_000
                original = Float32.(1:n_elements)
                zarr_src = joinpath(path, "src.daf.zarr")
                source = ZarrDaf(zarr_src, "w"; name = "src!", packed = true)
                add_axis!(source, "elem", ["e$(index)" for index in 1:n_elements])
                set_vector!(source, "elem", "v", original)
                array_json_path = joinpath(zarr_src, "vectors", "elem", "v", "zarr.json")
                array_json = JSON.parse(read(array_json_path, String))
                delete!(array_json["attributes"], "daf_packed_format")
                write(array_json_path, JSON.json(array_json))
                action(path, zarr_src, original)
                return nothing
            end
        end

        nested_test("zarrdaf_zip") do
            with_indexed_only_source() do path, zarr_src, original
                zip_path = joinpath(path, "src.daf.zarr.zip")
                store = MmapZipStore(zip_path; writable = true, create = true)
                try
                    for (root, _, filenames) in walkdir(zarr_src)
                        for filename in filenames
                            absolute = joinpath(root, filename)
                            relative = relpath(absolute, zarr_src)
                            store[relative] = read(absolute)
                        end
                    end
                finally
                    close(store)
                end
                GC.gc()
                @test get_vector(ZarrDaf(zip_path, "r"; name = "z!"), "elem", "v") == original
                return nothing
            end
        end

        nested_test("zarrdaf_http") do
            with_indexed_only_source() do _path, zarr_src, original
                with_served_directory(zarr_src) do url
                    @test get_vector(ZarrDaf(url; name = "h!"), "elem", "v") == original
                    return nothing
                end
                return nothing
            end
        end
    end

    # Goal: `zip -r foo.daf.zip foo.daf/` over a packed FilesDaf produces a valid ZipDaf, and conversely
    # `unzip foo.daf.zip` of a packed ZipDaf produces a valid FilesDaf. Each direction is verified by handing the
    # bundled / unbundled tree to the other backend's reader and round-tripping the same dataset.
    nested_test("unzip_zip_equivalence") do
        nested_test("zip_filesdaf_then_open_as_zipdaf") do
            mktempdir() do path
                n_rows = 4096
                n_cols = 3
                files_path = joinpath(path, "source.daf")
                files_daf = FilesDaf(files_path, "w+"; name = "src!", packed = true)
                expected = populate_packed_round_trip!(files_daf, n_rows, n_cols)
                verify_packed_round_trip(files_daf, expected)
                for encoding in ("packed", "flat")
                    json = JSON.parsefile(joinpath(files_path, "vectors", "row", "string_sparse_$(encoding).json"))
                    @test json["format"] == "sparse"
                end

                # Mimic `zip -r bundled.daf.zip source.daf/`. Every file in the FilesDaf tree becomes a zip entry
                # whose name is the path relative to the daf root. ZipDaf strips the FilesDaf-only `metadata.json`
                # sidecar on first writable open.
                zip_path = joinpath(path, "bundled.daf.zip")
                store = MmapZipStore(zip_path; writable = true, create = true)
                try
                    for (root, _, filenames) in walkdir(files_path)
                        for filename in filenames
                            absolute = joinpath(root, filename)
                            relative = relpath(absolute, files_path)
                            store[relative] = read(absolute)
                        end
                    end
                finally
                    close(store)
                end
                GC.gc()

                zip_daf = ZipDaf(zip_path, "r"; name = "bundled!")
                verify_packed_round_trip(zip_daf, expected)
                return nothing
            end
        end

        nested_test("unzip_zipdaf_then_open_as_filesdaf") do
            mktempdir() do path
                n_rows = 4096
                n_cols = 3
                zip_path = joinpath(path, "source.daf.zip")
                zip_daf = ZipDaf(zip_path, "w+"; name = "src!", packed = true)
                expected = populate_packed_round_trip!(zip_daf, n_rows, n_cols)
                verify_packed_round_trip(zip_daf, expected)
                GC.gc()

                # Mimic `unzip source.daf.zip -d unbundled.daf/`. Every zip entry becomes a file at the matching
                # relative path. The unbundled directory has no `metadata.json` sidecar; FilesDaf rebuilds it on
                # first writable open.
                files_path = joinpath(path, "unbundled.daf")
                mkdir(files_path)
                source_reader = ZipArchives.ZipReader(read(zip_path))
                for entry_index in 1:length(ZipArchives.zip_names(source_reader))
                    name = ZipArchives.zip_names(source_reader)[entry_index]
                    absolute = joinpath(files_path, name)
                    mkpath(dirname(absolute))
                    open(absolute, "w") do io
                        return write(io, ZipArchives.zip_readentry(source_reader, entry_index))
                    end
                end

                files_daf = FilesDaf(files_path, "r"; name = "unbundled!")
                verify_packed_round_trip(files_daf, expected)
                return nothing
            end
        end

        nested_test("serve_filesdaf_then_open_as_httpdaf") do
            mktempdir() do path
                n_rows = 4096
                n_cols = 3
                files_path = joinpath(path, "source.daf")
                files_daf = FilesDaf(files_path, "w+"; name = "src!", packed = true)
                expected = populate_packed_round_trip!(files_daf, n_rows, n_cols)
                with_served_directory(files_path) do url
                    verify_packed_round_trip(HttpDaf(url; name = "served!"), expected)
                    return nothing
                end
                return nothing
            end
        end
    end

    # Goal: `zip -r foo.daf.zarr.zip foo.daf.zarr/` over a packed ZarrDaf-Directory produces a valid ZarrDaf-Zip,
    # and conversely `unzip foo.daf.zarr.zip` of a packed ZarrDaf-Zip produces a valid ZarrDaf-Directory. The two
    # backends share Zarr.jl so the per-property `zarr.json` and chunk files are byte-identical between formats; the
    # only divergence is the inline `consolidated_metadata` field that the `DirectoryStore` backend embeds in the
    # root `zarr.json` and the ZIP backend does not. `ensure_consolidated_metadata!` rebuilds it on first writable
    # open of the unbundled tree.
    nested_test("zarr_unzip_zip_equivalence") do
        nested_test("zip_zarrdir_then_open_as_zarrzip") do
            mktempdir() do path
                n_rows = 4096
                n_cols = 3
                zarr_dir_path = joinpath(path, "source.daf.zarr")
                zarr_dir_daf = ZarrDaf(zarr_dir_path, "w+"; name = "src!", packed = true)
                expected = populate_packed_round_trip!(zarr_dir_daf, n_rows, n_cols)
                verify_packed_round_trip(zarr_dir_daf, expected)

                zip_path = joinpath(path, "bundled.daf.zarr.zip")
                store = MmapZipStore(zip_path; writable = true, create = true)
                try
                    for (root, _, filenames) in walkdir(zarr_dir_path)
                        for filename in filenames
                            absolute = joinpath(root, filename)
                            relative = relpath(absolute, zarr_dir_path)
                            store[relative] = read(absolute)
                        end
                    end
                finally
                    close(store)
                end
                GC.gc()

                zarr_zip_daf = ZarrDaf(zip_path, "r"; name = "bundled!")
                verify_packed_round_trip(zarr_zip_daf, expected)
                return nothing
            end
        end

        nested_test("unzip_zarrzip_then_open_as_zarrdir") do
            mktempdir() do path
                n_rows = 4096
                n_cols = 3
                zip_path = joinpath(path, "source.daf.zarr.zip")
                zarr_zip_daf = ZarrDaf(zip_path, "w+"; name = "src!", packed = true)
                expected = populate_packed_round_trip!(zarr_zip_daf, n_rows, n_cols)
                verify_packed_round_trip(zarr_zip_daf, expected)
                GC.gc()

                zarr_dir_path = joinpath(path, "unbundled.daf.zarr")
                mkdir(zarr_dir_path)
                source_reader = ZipArchives.ZipReader(read(zip_path))
                names_list = ZipArchives.zip_names(source_reader)
                for entry_index in 1:length(names_list)
                    relative = names_list[entry_index]
                    absolute = joinpath(zarr_dir_path, relative)
                    mkpath(dirname(absolute))
                    open(absolute, "w") do io
                        return write(io, ZipArchives.zip_readentry(source_reader, entry_index))
                    end
                end

                root_zarr_path = joinpath(zarr_dir_path, "zarr.json")
                @test !haskey(JSON.parse(read(root_zarr_path, String)), "consolidated_metadata")
                zarr_dir_daf = ZarrDaf(zarr_dir_path, "r+"; name = "unbundled!")
                @test haskey(JSON.parse(read(root_zarr_path, String)), "consolidated_metadata")
                verify_packed_round_trip(zarr_dir_daf, expected)
                return nothing
            end
        end

        nested_test("serve_zarrdir_then_open_as_zarrhttp") do
            mktempdir() do path
                n_rows = 4096
                n_cols = 3
                zarr_dir_path = joinpath(path, "source.daf.zarr")
                zarr_dir_daf = ZarrDaf(zarr_dir_path, "w+"; name = "src!", packed = true)
                expected = populate_packed_round_trip!(zarr_dir_daf, n_rows, n_cols)
                with_served_directory(zarr_dir_path) do url
                    verify_packed_round_trip(ZarrDaf(url; name = "served!"), expected)
                    return nothing
                end
                return nothing
            end
        end
    end
end
