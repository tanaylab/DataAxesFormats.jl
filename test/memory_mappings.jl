# Whether the memory of the `array` is mapped from a file with small pages: its mapping in `/proc/self/smaps` names a
# file and has the `nh` (no huge pages) flag.
function is_mapped_with_small_pages(array::AbstractArray)::Bool
    address = UInt(pointer(canonical_array(array)))
    is_in_file_mapping = false
    for line in eachline("/proc/self/smaps")
        range_match = match(r"^([0-9a-f]+)-([0-9a-f]+) \S+ \S+ \S+ \S+\s*(\S*)", line)
        if range_match !== nothing
            is_in_file_mapping =
                parse(UInt, range_match[1]; base = 16) <= address < parse(UInt, range_match[2]; base = 16) &&
                !isempty(range_match[3])
        elseif is_in_file_mapping && startswith(line, "VmFlags:")
            return occursin(" nh", line)
        end
    end
    return false
end

# The cache group of the vector `name` of the `cell` axis of the `daf`, which must have been read.
function vector_cache_group(daf::DafReader, name::AbstractString)::CacheGroup
    return daf.internal.cache[DataAxesFormats.Formats.vector_cache_key("cell", name)].cache_group
end

# Whether all the pages of the `bytes` are resident.
function is_resident(bytes::AbstractVector{UInt8})::Bool
    return GC.@preserve bytes TanayLabUtilities.MemoryMappings.is_memory_resident(
        StoredMemory(Ptr{UInt8}(pointer(bytes)), length(bytes)),
    )
end

# Whether none of the pages of the `bytes` are resident.
function is_not_resident(bytes::AbstractVector{UInt8})::Bool
    page_bytes = Int(ccall(:getpagesize, Cint, ()))
    return all(1:page_bytes:length(bytes)) do offset
        return !is_resident(view(bytes, offset:offset))
    end
end

# A new file at the `path` with the `bytes`, written to the disk and dropped from the page cache, mapped to memory.
function mapped_cold_file(path::AbstractString, bytes::Vector{UInt8})::Vector{UInt8}
    open(path, "w") do io
        write(io, bytes)
        flush(io)
        @assert ccall(:fsync, Cint, (Cint,), fd(io)) == 0
        @assert ccall(:posix_fadvise, Cint, (Cint, Int64, Int64, Cint), fd(io), 0, 0, 4) == 0  # POSIX_FADV_DONTNEED
        return nothing
    end
    return mmap_with_small_pages(path, Vector{UInt8})
end

# Run the `action` with prefetch pieces of 16 KB.
function with_small_prefetch_pieces(action::Function)::Nothing
    TanayLabUtilities.MemoryMappings.PREFETCH_SIZES_OVERRIDE[] = (16 * 1024, 4)
    try
        action()
    finally
        TanayLabUtilities.MemoryMappings.PREFETCH_SIZES_OVERRIDE[] = nothing
    end
    return nothing
end

# Every flat format maps its vectors and matrices through `mmap_with_small_pages`.
nested_test("memory_mappings") do
    mktempdir() do path
        for (name, new_daf) in new_destinations(path)
            if endswith(name, "_flat")
                nested_test(name) do
                    daf = new_daf()
                    add_axis!(daf, "cell", ["c$(index)" for index in 1:4000])
                    add_axis!(daf, "gene", ["g$(index)" for index in 1:20])
                    set_vector!(daf, "cell", "score", Float64.(1:4000))
                    set_matrix!(daf, "cell", "gene", "UMIs", Float32.(reshape(1:80_000, 4000, 20)); relayout = false)
                    empty_cache!(daf)
                    @test is_mapped_with_small_pages(get_vector(daf, "cell", "score"))
                    @test is_mapped_with_small_pages(get_matrix(daf, "cell", "gene", "UMIs"; relayout = false))
                    return nothing
                end
            end
        end

        for (name, new_daf) in new_destinations(path)
            if endswith(name, "_packed")
                nested_test("$(name)_stored_entries_memory") do
                    daf = new_daf()
                    add_axis!(daf, "cell", ["c$(index)" for index in 1:1000])
                    add_axis!(daf, "gene", ["g$(index)" for index in 1:200])
                    sparse_umis = sprand(Random.MersenneTwister(123), Float32, 1000, 200, 0.3)
                    dense_umis = Float32.(reshape(1:200_000, 1000, 200))
                    set_matrix!(daf, "cell", "gene", "sparse", sparse_umis; relayout = false)
                    set_matrix!(daf, "cell", "gene", "dense", dense_umis; relayout = false)
                    empty_cache!(daf)
                    for (matrix, expected, n_entries) in (
                        (get_matrix(daf, "cell", "gene", "sparse"; relayout = false), sparse_umis, nnz(sparse_umis)),
                        (get_matrix(daf, "cell", "gene", "dense"; relayout = false), dense_umis, length(dense_umis)),
                    )
                        memory = stored_entries_memory(matrix, 1:n_entries)
                        if name == "h5df_packed" && issparse(expected)
                            @test isempty(memory)
                        else
                            @test !isempty(memory)
                            @test sum(piece -> piece.n_bytes, stored_entries_memory(matrix, 1:10)) <
                                  sum(piece -> piece.n_bytes, memory)
                        end
                        with_stored_entries_prefetch(matrix) do prefetch
                            wait_for_stored_entries(prefetch, n_entries)
                            return nothing
                        end
                        @test matrix == expected
                    end
                    return nothing
                end
            end
        end

        # Reading many small properties maps none of their files, so a daf of many small properties stays under the
        # process's limit on memory maps. H5df maps each dataset; A18 (H5df maps each file once) covers it.
        for (name, _) in new_destinations(path)
            if name != "memory" && !startswith(name, "h5df")
                nested_test("$(name)_small_properties") do
                    mktempdir() do small_path
                        new_daf = Dict(new_destinations(small_path))[name]
                        daf = new_daf()
                        add_axis!(daf, "cell", ["c$(index)" for index in 1:100])
                        for index in 1:1000
                            set_vector!(daf, "cell", "score_$(index)", Float32.(1:100) .+ index)
                        end
                        empty_cache!(daf)
                        @test get_vector(daf, "cell", "score_1") == Float32.(1:100) .+ 1
                        n_maps_before = countlines("/proc/self/maps")
                        vectors = [get_vector(daf, "cell", "score_$(index)") for index in 1:1000]
                        n_maps_after = countlines("/proc/self/maps")
                        @test vectors[1000] == Float32.(1:100) .+ 1000
                        @test n_maps_after - n_maps_before < 100
                        return nothing
                    end
                end
            end
        end

        # Filling many small properties in place maps none of their files either, and their data is written.
        for (name, _) in new_destinations(path)
            if name != "memory" && !startswith(name, "h5df")
                nested_test("$(name)_small_empty_properties") do
                    mktempdir() do small_path
                        new_daf = Dict(new_destinations(small_path))[name]
                        daf = new_daf()
                        add_axis!(daf, "cell", ["c$(index)" for index in 1:100])
                        add_axis!(daf, "gene", ["g$(index)" for index in 1:10])
                        empty_dense_vector!(daf, "cell", "warm_up", Float32) do vector
                            vector .= 1
                            return nothing
                        end
                        n_maps_before = countlines("/proc/self/maps")
                        for index in 1:300
                            empty_dense_vector!(daf, "cell", "dense_$(index)", Float32) do vector
                                vector .= Float32.(1:100) .+ index
                                return nothing
                            end
                            empty_sparse_vector!(daf, "cell", "sparse_$(index)", Float32, 2, Int32) do nzind, nzval
                                nzind .= Int32[3, 7]
                                nzval .= Float32[index, -index]
                                return nothing
                            end
                            empty_dense_matrix!(daf, "cell", "gene", "dense_$(index)", Float32) do matrix
                                matrix .= index
                                return nothing
                            end
                            empty_sparse_matrix!(
                                daf,
                                "cell",
                                "gene",
                                "sparse_$(index)",
                                Float32,
                                1,
                                Int32,
                            ) do colptr, rowval, nzval
                                colptr .= Int32[1, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2]
                                rowval .= Int32[5]
                                nzval .= Float32[index]
                                return nothing
                            end
                        end
                        n_maps_after = countlines("/proc/self/maps")
                        @test n_maps_after - n_maps_before < 100
                        empty_cache!(daf)
                        @test get_vector(daf, "cell", "dense_300") == Float32.(1:100) .+ 300
                        @test get_vector(daf, "cell", "sparse_300") == SparseVector(100, [3, 7], Float32[300, -300])
                        @test get_matrix(daf, "cell", "gene", "dense_300"; relayout = false) ==
                              fill(Float32(300), 100, 10)
                        sparse_matrix = get_matrix(daf, "cell", "gene", "sparse_300"; relayout = false)
                        @test sparse_matrix[5, 1] == 300
                        @test sum(sparse_matrix) == 300
                        return nothing
                    end
                end
            end
        end

        # A file of exactly `min_mapped_kb` KB is mapped, and a smaller one is read into memory.
        nested_test("min_mapped_kb") do
            nested_test("files") do
                mktempdir() do small_path
                    daf = FilesDaf(joinpath(small_path, "edge.daf"), "w+"; min_mapped_kb = 1)
                    add_axis!(daf, "cell", ["c$(index)" for index in 1:256])
                    set_vector!(daf, "cell", "exact", Float32.(1:256))
                    set_vector!(daf, "cell", "smaller", Int16.(1:256))
                    set_vector!(daf, "cell", "filled", Float32(1))
                    empty_cache!(daf)
                    @test is_mapped_with_small_pages(get_vector(daf, "cell", "exact"))
                    @test !is_mapped_with_small_pages(get_vector(daf, "cell", "smaller"))
                    @test get_vector(daf, "cell", "smaller") == Int16.(1:256)
                    @test is_mapped_with_small_pages(get_vector(daf, "cell", "filled"))
                    @test vector_cache_group(daf, "exact") == MappedData
                    @test vector_cache_group(daf, "smaller") == MemoryData
                    held = get_vector(daf, "cell", "smaller")
                    delete_vector!(daf, "cell", "smaller")
                    set_vector!(daf, "cell", "smaller", Int16(7))
                    @test get_vector(daf, "cell", "smaller") == fill(Int16(7), 256)
                    @test held == Int16.(1:256)
                    reopened = open_daf(joinpath(small_path, "edge.daf"), "r"; min_mapped_kb = 0)
                    @test is_mapped_with_small_pages(get_vector(reopened, "cell", "smaller"))
                    return nothing
                end
            end

            nested_test("zarr") do
                mktempdir() do small_path
                    daf = ZarrDaf(joinpath(small_path, "edge.daf.zarr"), "w+"; min_mapped_kb = 1)
                    add_axis!(daf, "cell", ["c$(index)" for index in 1:256])
                    set_vector!(daf, "cell", "exact", Float32.(1:256))
                    set_vector!(daf, "cell", "smaller", Int16.(1:256))
                    empty_cache!(daf)
                    @test is_mapped_with_small_pages(get_vector(daf, "cell", "exact"))
                    @test !is_mapped_with_small_pages(get_vector(daf, "cell", "smaller"))
                    @test get_vector(daf, "cell", "smaller") == Int16.(1:256)
                    @test vector_cache_group(daf, "exact") == MappedData
                    @test vector_cache_group(daf, "smaller") == MemoryData
                    return nothing
                end
            end

            nested_test("small default") do
                mktempdir() do small_path
                    daf = FilesDaf(joinpath(small_path, "default.daf"), "w+")
                    add_axis!(daf, "cell", ["c$(index)" for index in 1:100])
                    set_vector!(daf, "cell", "filled", Float32(1))
                    empty_cache!(daf)
                    @test !is_mapped_with_small_pages(get_vector(daf, "cell", "filled"))
                    @test get_vector(daf, "cell", "filled") == fill(Float32(1), 100)
                    return nothing
                end
            end

            nested_test("not mapped per property") do
                mktempdir() do small_path
                    zarr_zip_path = joinpath(small_path, "edge.daf.zarr.zip")
                    @test_throws "can't give min_mapped_kb for a zip-backed ZarrDaf" ZarrDaf(
                        zarr_zip_path,
                        "w+";
                        min_mapped_kb = 1,
                    )
                    @test_throws "can't give min_mapped_kb for an http(s)://... ZarrDaf" ZarrDaf(
                        "http://localhost/edge.daf.zarr";
                        min_mapped_kb = 1,
                    )
                    h5df_path = joinpath(small_path, "edge.h5df")
                    @test_throws "doesn't map a file per property" open_daf(h5df_path, "w+"; min_mapped_kb = 1)
                    return nothing
                end
            end
        end

        nested_test("separate_chunks_memory") do
            buffer = zeros(UInt8, 40_000)
            chunk_byte_range =
                chunk_coords -> (10_000 * (chunk_coords[1] - 1), 10_000 * (chunk_coords[1] - 1) + 100, UInt16(0))
            chunk_reader = DataAxesFormats.PackedFormat.EncodedChunkReader(
                (_, _, _) -> nothing,
                true,
                () -> nothing,
                chunk_byte_range,
                DataAxesFormats.PackedFormat.buffer_byte_fetcher(buffer),
            )
            array = DataAxesFormats.PackedFormat.ChunkedArray{Float64, 1}(
                (40,),
                (10,),
                chunk_reader,
                DataAxesFormats.PackedFormat.LOCAL_CHUNK_POOL,
            )
            memory = stored_entries_memory(array, 5:35)
            @test length(memory) == 4
            @test all(chunk_memory.n_bytes == 100 for chunk_memory in memory)
            @test memory[2].address == pointer(buffer, 10_001)
            return nothing
        end

        nested_test("files_filled_vector") do
            filled_path = joinpath(path, "filled")
            daf = FilesDaf(filled_path, "w"; name = "filled!")
            add_axis!(daf, "cell", ["c$(index)" for index in 1:1500])
            set_vector!(daf, "cell", "score", 1.5)
            @test filesize(joinpath(filled_path, "vectors", "cell", "score.data")) == 1500 * 8
            @test get_vector(daf, "cell", "score") == fill(1.5, 1500)
            return nothing
        end

        nested_test("zip_read_only") do
            zip_path = joinpath(path, "read_only.daf.zip")
            daf = ZipDaf(zip_path, "w+"; name = "zip_written!", packed = false)
            add_axis!(daf, "cell", ["c$(index)" for index in 1:1000])
            set_vector!(daf, "cell", "score", Float64.(1:1000))
            daf = ZipDaf(zip_path, "r"; name = "zip_read_only!")
            @test is_mapped_with_small_pages(get_vector(daf, "cell", "score"))
            return nothing
        end

        # An index read serially is made resident first, and only its own bytes.
        nested_test("resident_index_bytes") do
            mapped = mapped_cold_file(joinpath(path, "index.bin"), rand(Random.MersenneTwister(123), UInt8, 1 << 20))
            index_bytes = view(mapped, (256 * 1024 + 1):(768 * 1024))
            @test is_not_resident(mapped)
            with_small_prefetch_pieces() do
                index_vector = DataAxesFormats.PackedFormat.resident_bytes_as_vector(index_bytes)
                @test index_vector == index_bytes
                @test pointer(index_vector) == pointer(index_bytes)
                @test is_resident(index_bytes)
                return nothing
            end
            @test is_not_resident(view(mapped, (896 * 1024 + 1):(1024 * 1024)))
            return nothing
        end

        # Text is split into the same lines in any pieces, with empty lines, lines across pieces and a newline at the
        # end of a piece.
        nested_test("text_lines") do
            names = ["name_$(index)" for index in 1:50_000]
            names[7] = ""
            names[8] = ""
            names[100] = repeat("x", 50)
            names[200] = "\u00e4"
            names[201] = "na\u00efve_\u00e4"
            text = Vector{UInt8}(join(names, "\n") * "\n")
            for piece_bytes in (1, 3, 11, 12, 1000, length(text), length(text) + 1)
                @test DataAxesFormats.PackedFormat.text_lines(text; piece_bytes) == names
            end
            @test DataAxesFormats.PackedFormat.text_lines(text) == names
            @test isempty(DataAxesFormats.PackedFormat.text_lines(UInt8[]; piece_bytes = 3))
            @test DataAxesFormats.PackedFormat.text_lines(Vector{UInt8}("\n\n"); piece_bytes = 1) == ["", ""]
            return nothing
        end
    end
end
