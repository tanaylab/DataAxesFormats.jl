import DataAxesFormats.Formats

function cache_group_of_scalar(daf::DafReader, name::AbstractString)::Maybe{CacheGroup}
    entry = get(daf.internal.cache, Formats.scalar_cache_key(name), nothing)
    return entry === nothing ? nothing : entry.cache_group
end

function cache_group_of_vector(daf::DafReader, axis::AbstractString, name::AbstractString)::Maybe{CacheGroup}
    entry = get(daf.internal.cache, Formats.vector_cache_key(axis, name), nothing)
    return entry === nothing ? nothing : entry.cache_group
end

function cache_group_of_matrix(
    daf::DafReader,
    rows_axis::AbstractString,
    columns_axis::AbstractString,
    name::AbstractString,
)::Maybe{CacheGroup}
    entry = get(daf.internal.cache, Formats.matrix_cache_key(rows_axis, columns_axis, name), nothing)
    return entry === nothing ? nothing : entry.cache_group
end

function populate_data!(daf::DafWriter)::Nothing
    set_scalar!(daf, "version", "1.0")
    add_axis!(daf, "cell", ["A", "B", "C"])
    add_axis!(daf, "gene", ["X", "Y"])
    set_vector!(daf, "cell", "age", [1, 2, 3])
    set_matrix!(daf, "cell", "gene", "UMIs", [1 2; 3 4; 5 6])
    return nothing
end

nested_test("cache_groups") do
    nested_test("version_counters") do
        daf = MemoryDaf(; name = "memory!")
        populate_data!(daf)
        version_counter(cache_key) = Formats.format_get_version_counter(daf, cache_key)

        previous_scalar_version = version_counter(Formats.scalar_cache_key("version"))
        previous_scalars_set_version = version_counter(Formats.scalars_set_cache_key())
        previous_axis_version = axis_version_counter(daf, "cell")
        set_scalar!(daf, "version", "2.0"; overwrite = true)
        set_scalar!(daf, "cell", "same name as an axis")
        @test version_counter(Formats.scalar_cache_key("version")) > previous_scalar_version
        @test version_counter(Formats.scalars_set_cache_key()) > previous_scalars_set_version
        @test axis_version_counter(daf, "cell") == previous_axis_version

        previous_vectors_set_version = version_counter(Formats.vectors_set_cache_key("cell"))
        set_vector!(daf, "cell", "batch", [1, 1, 2])
        @test version_counter(Formats.vectors_set_cache_key("cell")) > previous_vectors_set_version

        previous_matrix_version = matrix_version_counter(daf, "gene", "cell", "UMIs")
        set_matrix!(daf, "cell", "gene", "UMIs", [0 2; 3 4; 5 6]; overwrite = true)
        @test matrix_version_counter(daf, "gene", "cell", "UMIs") > previous_matrix_version

        empty_cache!(daf)
        @test version_counter(Formats.scalars_set_cache_key()) > previous_scalars_set_version
        return nothing
    end

    nested_test("memory") do
        daf = MemoryDaf(; name = "memory!")
        populate_data!(daf)
        empty_cache!(daf)

        nested_test("reads_skip_cache") do
            @test get_scalar(daf, "version") == "1.0"
            @test cache_group_of_scalar(daf, "version") === nothing

            @test get_vector(daf, "cell", "age") == [1, 2, 3]
            @test cache_group_of_vector(daf, "cell", "age") === nothing

            @test get_matrix(daf, "cell", "gene", "UMIs") == [1 2; 3 4; 5 6]
            @test cache_group_of_matrix(daf, "cell", "gene", "UMIs") === nothing
        end

        nested_test("empty_fills") do
            empty_dense_vector!(daf, "cell", "weight", Float32) do vector
                vector .= [0.5, 1.5, 2.5]
                return nothing
            end
            @test cache_group_of_vector(daf, "cell", "weight") === nothing

            empty_dense_matrix!(daf, "cell", "gene", "score", Float32) do matrix
                matrix .= Float32[0.1 0.2; 0.3 0.4; 0.5 0.6]
                return nothing
            end
            @test cache_group_of_matrix(daf, "cell", "gene", "score") === nothing
        end
    end

    nested_test("files") do
        mktempdir() do path
            daf = FilesDaf(path * "/files", "w+"; name = "files!", min_mapped_kb = 0)
            populate_data!(daf)
            empty_cache!(daf)

            nested_test("reads_cache_as_mapped") do
                @test get_scalar(daf, "version") == "1.0"
                @test cache_group_of_scalar(daf, "version") == MemoryData

                @test get_vector(daf, "cell", "age") == [1, 2, 3]
                @test cache_group_of_vector(daf, "cell", "age") == MappedData

                @test get_matrix(daf, "cell", "gene", "UMIs") == [1 2; 3 4; 5 6]
                @test cache_group_of_matrix(daf, "cell", "gene", "UMIs") == MappedData
            end

            # A failed getter leaves no entry in the cache, so the next getter computes the value.
            nested_test("failed_getter_is_not_cached") do
                cache_key = DataAxesFormats.Formats.scalar_cache_key("failed")
                DataAxesFormats.Formats.with_data_read_lock(daf, "failed getter") do
                    @test_throws "failed getter" DataAxesFormats.Formats.get_through_cache(
                        daf,
                        cache_key,
                        StorageScalar,
                    ) do
                        return error("failed getter")
                    end
                    @test DataAxesFormats.Formats.get_through_cache(daf, cache_key, StorageScalar) do
                        return ("value", MemoryData)
                    end == "value"
                    return nothing
                end
            end

            nested_test("empty_fills_cache_as_mapped") do
                empty_dense_vector!(daf, "cell", "weight", Float32) do vector
                    vector .= [0.5, 1.5, 2.5]
                    return nothing
                end
                @test cache_group_of_vector(daf, "cell", "weight") == MappedData

                empty_dense_matrix!(daf, "cell", "gene", "score", Float32) do matrix
                    matrix .= Float32[0.1 0.2; 0.3 0.4; 0.5 0.6]
                    return nothing
                end
                @test cache_group_of_matrix(daf, "cell", "gene", "score") == MappedData
            end

            nested_test("sparse_fill_caches_as_mapped") do
                empty_sparse_vector!(daf, "cell", "sparse_v", Float32, 2, Int32) do nzind, nzval
                    nzind .= Int32[1, 3]
                    nzval .= Float32[1.5, 2.5]
                    return nothing
                end
                @test cache_group_of_vector(daf, "cell", "sparse_v") == MappedData

                empty_sparse_matrix!(daf, "cell", "gene", "sparse_m", Float32, 2, Int32) do colptr, rowval, nzval
                    colptr .= Int32[1, 2, 3]
                    rowval .= Int32[1, 2]
                    nzval .= Float32[1.5, 2.5]
                    return nothing
                end
                @test cache_group_of_matrix(daf, "cell", "gene", "sparse_m") == MappedData
            end

            nested_test("clear_mapped_only") do
                get_vector(daf, "cell", "age")
                get_scalar(daf, "version")
                @test cache_group_of_vector(daf, "cell", "age") == MappedData
                @test cache_group_of_scalar(daf, "version") == MemoryData

                empty_cache!(daf; clear = MappedData)
                @test cache_group_of_vector(daf, "cell", "age") === nothing
                @test cache_group_of_scalar(daf, "version") == MemoryData
            end
        end
    end

    nested_test("small_files") do
        mktempdir() do path
            daf = FilesDaf(path * "/files", "w+"; name = "files!")
            populate_data!(daf)
            empty_cache!(daf)

            nested_test("reads_cache_as_memory") do
                @test get_vector(daf, "cell", "age") == [1, 2, 3]
                @test cache_group_of_vector(daf, "cell", "age") == MemoryData
                @test get_matrix(daf, "cell", "gene", "UMIs") == [1 2; 3 4; 5 6]
                @test cache_group_of_matrix(daf, "cell", "gene", "UMIs") == MemoryData
            end

            nested_test("empty_fills_skip_cache") do
                empty_dense_vector!(daf, "cell", "weight", Float32) do vector
                    vector .= [0.5, 1.5, 2.5]
                    return nothing
                end
                @test cache_group_of_vector(daf, "cell", "weight") === nothing
                @test get_vector(daf, "cell", "weight") == Float32[0.5, 1.5, 2.5]

                empty_sparse_vector!(daf, "cell", "sparse_v", Float32, 2, Int32) do nzind, nzval
                    nzind .= Int32[1, 3]
                    nzval .= Float32[1, 3]
                    return nothing
                end
                @test cache_group_of_vector(daf, "cell", "sparse_v") === nothing
                @test get_vector(daf, "cell", "sparse_v") == Float32[1, 0, 3]
            end
        end
    end

    nested_test("h5df") do
        mktempdir() do path
            daf = H5df(path * "/test.h5df", "w+"; name = "h5df!")
            populate_data!(daf)
            empty_cache!(daf)

            nested_test("reads_cache_as_mapped") do
                @test get_scalar(daf, "version") == "1.0"
                @test cache_group_of_scalar(daf, "version") == MemoryData

                @test get_vector(daf, "cell", "age") == [1, 2, 3]
                @test cache_group_of_vector(daf, "cell", "age") == MappedData

                @test get_matrix(daf, "cell", "gene", "UMIs") == [1 2; 3 4; 5 6]
                @test cache_group_of_matrix(daf, "cell", "gene", "UMIs") == MappedData
            end

            nested_test("empty_fills_cache_as_mapped") do
                empty_dense_vector!(daf, "cell", "weight", Float32) do vector
                    vector .= [0.5, 1.5, 2.5]
                    return nothing
                end
                @test cache_group_of_vector(daf, "cell", "weight") == MappedData

                empty_dense_matrix!(daf, "cell", "gene", "score", Float32) do matrix
                    matrix .= Float32[0.1 0.2; 0.3 0.4; 0.5 0.6]
                    return nothing
                end
                @test cache_group_of_matrix(daf, "cell", "gene", "score") == MappedData
            end
        end
    end

    nested_test("view") do
        daf = MemoryDaf(; name = "memory!")
        populate_data!(daf)
        empty_cache!(daf)

        view = viewer(
            daf;
            name = "view!",
            axes = [VIEW_ALL_AXES],
            data = [VIEW_ALL_SCALARS, VIEW_ALL_VECTORS, VIEW_ALL_MATRICES],
        )
        empty_cache!(view)

        @test get_scalar(view, "version") == "1.0"
        @test get_vector(view, "cell", "age") == [1, 2, 3]
        @test get_matrix(view, "cell", "gene", "UMIs") == [1 2; 3 4; 5 6]
        @test isempty(view.internal.cache)
    end

    # A cached result is never served after a write changes what it would be.
    nested_test("stale") do
        daf = MemoryDaf(; name = "memory!")
        add_axis!(daf, "cell", ["A", "B"])
        add_axis!(daf, "gene", ["X", "Y", "Z"])

        nested_test("new_scalar") do
            @test get_query(daf, ". version || 1") == 1
            set_scalar!(daf, "version", 2)
            @test get_query(daf, ". version || 1") == 2
        end

        nested_test("matrix_in_other_layout") do
            @test get_query(daf, "@ cell @ gene :: m || 0").array == [0 0 0; 0 0 0]
            set_matrix!(daf, "gene", "cell", "m", [1 2; 3 4; 5 6]; relayout = false)
            @test get_query(daf, "@ cell @ gene :: m || 0").array == [1 3 5; 2 4 6]
        end

        nested_test("relayout_after_empty_cache") do
            set_matrix!(daf, "gene", "cell", "m", [1 2; 3 4; 5 6]; relayout = false)
            @test get_query(daf, "@ cell @ gene :: m").array == [1 3 5; 2 4 6]
            empty_cache!(daf; clear = MemoryData)
            set_matrix!(daf, "gene", "cell", "m", [7 8; 9 10; 11 12]; relayout = false, overwrite = true)
            @test get_query(daf, "@ cell @ gene :: m").array == [7 9 11; 8 10 12]
        end

        nested_test("cached_relayout_after_overwrite") do
            set_matrix!(daf, "cell", "gene", "m", [1 2 3; 4 5 6]; relayout = false)
            @test get_matrix(daf, "gene", "cell", "m").array == [1 4; 2 5; 3 6]
            set_matrix!(daf, "cell", "gene", "m", [7 8 9; 10 11 12]; relayout = false, overwrite = true)
            @test get_matrix(daf, "gene", "cell", "m").array == [7 10; 8 11; 9 12]
        end

        nested_test("other_axis_order") do
            daf = MemoryDaf(; name = "memory!")
            add_axis!(daf, "cell", ["A", "B", "C", "D"])
            add_axis!(daf, "metacell", ["M1", "M2", "M3"])
            set_vector!(daf, "cell", "metacell", ["M1", "M3", "M2", "M1"])
            @test get_query(daf, "@ cell : metacell : index").array == [1, 3, 2, 1]
            @test get_query(daf, "@ cell : metacell : index > 1").array == [false, true, true, false]
            @test get_query(daf, "@ cell : metacell / metacell =@ >> Count").array == [2, 1, 1]

            nested_test("reordered") do
                reorder_axes!(daf, Dict("metacell" => [3, 1, 2]))
                @test get_query(daf, "@ cell : metacell : index").array == [2, 1, 3, 2]
                @test get_query(daf, "@ cell : metacell : index > 1").array == [true, false, true, true]
                @test get_query(daf, "@ cell : metacell / metacell =@ >> Count").array == [1, 2, 1]
            end

            nested_test("replaced") do
                delete_axis!(daf, "metacell")
                add_axis!(daf, "metacell", ["M2", "M3", "M1"])
                @test get_query(daf, "@ cell : metacell : index").array == [3, 2, 1, 3]
                @test get_query(daf, "@ cell : metacell : index > 1").array == [true, true, false, true]
                @test get_query(daf, "@ cell : metacell / metacell =@ >> Count").array == [1, 1, 2]
            end
        end

        nested_test("contract_over_chain") do
            base = MemoryDaf(; name = "base!")
            add_axis!(base, "cell", ["A", "B"])
            add_axis!(base, "gene", ["X", "Y", "Z"])
            set_matrix!(base, "gene", "cell", "m", [1 2; 3 4; 5 6]; relayout = false)
            contract = Contract(;
                is_relaxed = true,
                axes = ["gene" => (OptionalInput, "genes"), "cell" => (OptionalInput, "cells")],
            )
            wrapped = contractor("computation", contract, chain_writer([base, MemoryDaf(; name = "top!")]))

            nested_test("names_set") do
                @test matrices_set(wrapped, "gene", "cell") == Set(["m"])
                set_matrix!(base, "gene", "cell", "n", [1 2; 3 4; 5 6]; relayout = false)
                @test matrices_set(wrapped, "gene", "cell") == Set(["m", "n"])
            end

            nested_test("relayout") do
                @test get_matrix(wrapped, "cell", "gene", "m").array == [1 3 5; 2 4 6]
                set_matrix!(base, "gene", "cell", "m", [7 8; 9 10; 11 12]; relayout = false, overwrite = true)
                @test get_matrix(wrapped, "cell", "gene", "m").array == [7 9 11; 8 10 12]
            end

            nested_test("axis_dict") do
                @test axis_dict(wrapped, "gene") === axis_dict(base, "gene")
            end
        end

        nested_test("default_type") do
            @test eltype(get_query(daf, "@ cell : x || 1 UInt8").array) == UInt8
            @test eltype(get_query(daf, "@ cell : x || 1").array) == Int64
        end

        nested_test("view_under_empty_cache") do
            set_vector!(daf, "cell", "v", Float32[0, 0])
            view = viewer(daf; axes = [VIEW_ALL_AXES], data = VIEW_ALL_DATA)
            is_done = Threads.Atomic{Bool}(false)
            emptier = Threads.@spawn begin
                while !is_done[]
                    empty_cache!(daf)
                end
            end
            n_stale = 0
            for round in 1:2_000
                values = Float32[round, round + 1]
                set_vector!(daf, "cell", "v", values; overwrite = true)
                n_stale += get_query(view, "@ cell : v").array == values ? 0 : 1
            end
            is_done[] = true
            wait(emptier)
            @test n_stale == 0
        end
    end
end
