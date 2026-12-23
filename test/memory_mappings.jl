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
    return false  # UNTESTED
end

# Every flat format maps its vectors and matrices through `mmap_with_small_pages`.
nested_test("memory_mappings") do
    mktempdir() do path
        for (name, new_daf) in new_destinations(path)
            if endswith(name, "_flat")
                nested_test(name) do
                    daf = new_daf()
                    add_axis!(daf, "cell", ["c$(index)" for index in 1:1000])
                    add_axis!(daf, "gene", ["g$(index)" for index in 1:20])
                    set_vector!(daf, "cell", "score", Float64.(1:1000))
                    set_matrix!(daf, "cell", "gene", "UMIs", Float32.(reshape(1:20_000, 1000, 20)); relayout = false)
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
                            @test sum(length, stored_entries_memory(matrix, 1:10)) < sum(length, memory)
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
            @test all(length(chunk_memory) == 100 for chunk_memory in memory)
            @test pointer(memory[2]) == pointer(buffer, 10_001)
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
    end
end
