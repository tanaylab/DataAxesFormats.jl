nested_test("concat") do
    destination = MemoryDaf(; name = "destination!")
    sources = [MemoryDaf(; name = "source.1!"), MemoryDaf(; name = "source.2!")]
    add_axis!(sources[1], "cell", ["A", "B"])
    add_axis!(sources[2], "cell", ["C", "D", "E"])

    nested_test("sparse_concatenation_shares_sparse_sources") do
        matrix = SparseMatrixCSC{Float32, Int32}(sparse(Int32[1, 4, 2], Int32[1, 2, 3], Float32[1, 2, 3], 4, 3))
        named = NamedArray(read_only_array(matrix))
        sparse_concatenation_matrices = DataAxesFormats.Concat.sparse_concatenation_matrices
        sparse_matrices = sparse_concatenation_matrices([named, nothing], Float32, 4, [3, 2])
        @test sparse_matrices[1] === matrix
        @test sparse_matrices[2] == spzeros(Float32, 4, 2)
        return nothing
    end

    nested_test("sparse_concatenation_keeps_dense_sources") do
        matrix = Float32[1 0 0; 0 0 3; 0 2 0; 0 0 0]
        named = NamedArray(read_only_array(matrix))
        sparse_concatenation_matrices = DataAxesFormats.Concat.sparse_concatenation_matrices
        sparse_matrices = sparse_concatenation_matrices([named, nothing], Float32, 4, [3, 2])
        @test sparse_matrices[1] === matrix
        @test sparse_matrices[2] == spzeros(Float32, 4, 2)
        return nothing
    end

    nested_test("string_matrices") do
        for source in sources
            add_axis!(source, "gene", ["X", "Y"])
        end
        set_matrix!(sources[1], "gene", "cell", "tag", ["a" "b"; "c" "d"])

        nested_test("all") do
            set_matrix!(sources[2], "gene", "cell", "tag", ["e" "f" "g"; "h" "i" "j"])
            concatenate!(; destination, axis = "cell", sources)
            @test get_matrix(destination, "gene", "cell", "tag") == ["a" "b" "e" "f" "g"; "c" "d" "h" "i" "j"]
        end

        nested_test("empty") do
            concatenate!(; destination, axis = "cell", sources, empty = [("gene", "cell", "tag") => ""])
            @test get_matrix(destination, "gene", "cell", "tag") == ["a" "b" "" "" ""; "c" "d" "" "" ""]
        end
    end

    nested_test("!square") do
        set_matrix!(sources[1], "cell", "cell", "outgoing_edges", [1.0 0.0; 0.0 1.0])
        @test_throws chomp("""
                     can't concatenate the matrix: outgoing_edges
                     for the concatenated rows axis: cell
                     and the concatenated columns axis: cell
                     in the daf data: source.1!
                     concatenated into the daf data: destination!
                     """) concatenate!(; destination, axis = "cell", sources)
    end

    nested_test("!entries") do
        add_axis!(sources[1], "gene", ["X", "Y"])
        add_axis!(sources[2], "gene", ["X", "Y", "Z"])
        @test_throws chomp("""
                     different entries for the axis: gene
                     between the daf data: source.1!
                     and the daf data: source.2!
                     concatenated into the daf data: destination!
                     """) concatenate!(; destination, axis = "cell", sources)
    end

    nested_test("no_values") do
        sources_without_cells = [MemoryDaf(; name = "no_cells.1!"), MemoryDaf(; name = "no_cells.2!")]
        for source in sources_without_cells
            add_axis!(source, "cell", String[])
            add_axis!(source, "gene", ["X", "Y"])
            set_vector!(source, "cell", "age", Int32[])
            set_matrix!(source, "gene", "cell", "UMIs", zeros(Int32, 2, 0))
        end
        concatenate!(; destination, axis = "cell", sources = sources_without_cells)
        @test axis_length(destination, "cell") == 0
        @test get_vector(destination, "cell", "age") == Int32[]
        @test !issparse(get_vector(destination, "cell", "age").array)
        @test size(get_matrix(destination, "gene", "cell", "UMIs")) == (2, 0)
        @test !issparse(get_matrix(destination, "gene", "cell", "UMIs").array)
        return nothing
    end

    nested_test("concatenate") do
        nested_test("empty") do
            concatenate!(; destination, axis = "cell", sources)
            @test axis_vector(destination, "cell") == ["A", "B", "C", "D", "E"]
            @test axis_vector(destination, "dataset") == ["source.1!", "source.2!"]
            @test get_vector(destination, "cell", "dataset") ==
                  ["source.1!", "source.1!", "source.2!", "source.2!", "source.2!"]
        end

        nested_test("!dataset_axis") do
            concatenate!(; destination, axis = "cell", sources, dataset_axis = nothing)
            @test axis_vector(destination, "cell") == ["A", "B", "C", "D", "E"]
            @test !has_axis(destination, "dataset")
            @test !has_vector(destination, "cell", "dataset")
        end

        nested_test("!dataset_property") do
            concatenate!(; destination, axis = "cell", sources, dataset_property = false)
            @test axis_vector(destination, "cell") == ["A", "B", "C", "D", "E"]
            @test axis_vector(destination, "dataset") == ["source.1!", "source.2!"]
            @test !has_vector(destination, "cell", "dataset")
        end

        nested_test("vector") do
            nested_test("!string") do
                set_vector!(sources[1], "cell", "age", [1, 2])
                set_vector!(sources[2], "cell", "age", [3, 4, 5])
                concatenate!(; destination, axis = "cell", sources)
                @test get_vector(destination, "cell", "age") == [1, 2, 3, 4, 5]
            end

            nested_test("bool") do
                nested_test("dense") do
                    set_vector!(sources[1], "cell", "is_marked", [true, false])
                    set_vector!(sources[2], "cell", "is_marked", [false, true, true])
                    concatenate!(; destination, axis = "cell", sources)
                    @test get_vector(destination, "cell", "is_marked") == [true, false, false, true, true]
                    @test eltype(get_vector(destination, "cell", "is_marked")) == Bool
                end

                nested_test("sparse") do
                    set_vector!(sources[1], "cell", "is_marked", sparse_vector([false, false]))
                    set_vector!(sources[2], "cell", "is_marked", sparse_vector([false, true, false]))
                    concatenate!(; destination, axis = "cell", sources)
                    @test get_vector(destination, "cell", "is_marked") == [false, false, false, true, false]
                    @test eltype(get_vector(destination, "cell", "is_marked")) == Bool
                end

                nested_test("int") do
                    set_vector!(sources[1], "cell", "count", [true, false])
                    set_vector!(sources[2], "cell", "count", Int8[3, -4, 5])
                    concatenate!(; destination, axis = "cell", sources)
                    @test get_vector(destination, "cell", "count") == [1, 0, 3, -4, 5]
                    @test eltype(get_vector(destination, "cell", "count")) == Int8
                end
            end

            nested_test("types") do
                nested_test("float_int16") do
                    set_vector!(sources[1], "cell", "level", Float32[0.5, 1.5])
                    set_vector!(sources[2], "cell", "level", Int16[32_767, -32_768, 3])
                    concatenate!(; destination, axis = "cell", sources)
                    @test get_vector(destination, "cell", "level") == [0.5, 1.5, 32_767, -32_768, 3]
                    @test eltype(get_vector(destination, "cell", "level")) == Float32
                end

                nested_test("int16_float") do
                    set_vector!(sources[1], "cell", "level", Int16[32_767, -32_768])
                    set_vector!(sources[2], "cell", "level", Float32[0.5, 1.5, 3])
                    concatenate!(; destination, axis = "cell", sources)
                    @test get_vector(destination, "cell", "level") == [32_767, -32_768, 0.5, 1.5, 3]
                    @test eltype(get_vector(destination, "cell", "level")) == Float32
                end

                nested_test("float_int32") do
                    set_vector!(sources[1], "cell", "level", Float32[0.5, 1.5])
                    set_vector!(sources[2], "cell", "level", Int32[16_777_217, -16_777_217, 3])
                    concatenate!(; destination, axis = "cell", sources)
                    @test get_vector(destination, "cell", "level") == [0.5, 1.5, 16_777_217, -16_777_217, 3]
                    @test eltype(get_vector(destination, "cell", "level")) == Float64
                end

                nested_test("float_uint32") do
                    set_vector!(sources[1], "cell", "level", Float32[0.5, 1.5])
                    set_vector!(sources[2], "cell", "level", UInt32[4_000_000_001, 1, 2])
                    concatenate!(; destination, axis = "cell", sources)
                    @test get_vector(destination, "cell", "level") == [0.5, 1.5, 4_000_000_001, 1, 2]
                    @test eltype(get_vector(destination, "cell", "level")) == Float64
                end

                nested_test("unsigned_signed") do
                    set_vector!(sources[1], "cell", "count", Int8[1, -1])
                    set_vector!(sources[2], "cell", "count", UInt32[4_000_000_001, 1, 2])
                    concatenate!(; destination, axis = "cell", sources)
                    @test get_vector(destination, "cell", "count") == [1, -1, 4_000_000_001, 1, 2]
                    @test eltype(get_vector(destination, "cell", "count")) == Int64
                end

                nested_test("!uint64_signed") do
                    set_vector!(sources[1], "cell", "count", Int8[1, -1])
                    set_vector!(sources[2], "cell", "count", UInt64[typemax(UInt64), 1, 2])
                    @test_throws chomp("""
                                 no exact common type for the vector: count
                                 of the axis: cell
                                 between the type: Int8
                                 and the type: UInt64
                                 in the daf data: source.2!
                                 concatenated into the daf data: destination!
                                 convert one of them to a common type
                                 """) with_unwrapping_exceptions() do
                        return concatenate!(; destination, axis = "cell", sources)
                    end
                end
            end

            nested_test("string") do
                set_vector!(sources[1], "cell", "color", ["red", "green"])
                set_vector!(sources[2], "cell", "color", ["blue", "red", "yellow"])
                concatenate!(; destination, axis = "cell", sources)
                @test get_vector(destination, "cell", "color") == ["red", "green", "blue", "red", "yellow"]
            end

            nested_test("string!") do
                set_vector!(sources[1], "cell", "color", [1, 2])
                set_vector!(sources[2], "cell", "color", ["blue", "red", "yellow"])
                concatenate!(; destination, axis = "cell", sources)
                @test get_vector(destination, "cell", "color") == ["1", "2", "blue", "red", "yellow"]
            end

            nested_test("!empty") do
                set_vector!(sources[1], "cell", "color", ["red", "green"])
                @test_throws chomp("""
                             no empty value for the vector: color
                             of the axis: cell
                             which is missing from the daf data: source.2!
                             concatenated into the daf data: destination!
                             """) with_unwrapping_exceptions() do
                    return concatenate!(; destination, axis = "cell", sources)
                end
            end

            nested_test("empty") do
                set_vector!(sources[1], "cell", "color", ["red", "green"])
                concatenate!(; destination, axis = "cell", sources, empty = Dict(("cell", "color") => "black"))
                @test get_vector(destination, "cell", "color") == ["red", "green", "black", "black", "black"]
            end
        end

        nested_test("matrix") do
            add_axis!(sources[1], "gene", ["X", "Y"])
            add_axis!(sources[2], "gene", ["X", "Y"])
            set_matrix!(sources[1], "cell", "gene", "UMIs", [1 2; 3 4])
            set_matrix!(sources[2], "cell", "gene", "UMIs", [5 6; 7 8; 9 10])
            concatenate!(; destination, axis = "cell", sources)
            @test get_matrix(destination, "cell", "gene", "UMIs") == [1 2; 3 4; 5 6; 7 8; 9 10]
        end

        nested_test("mixed_matrix") do
            add_axis!(sources[1], "gene", ["X", "Y"])
            add_axis!(sources[2], "gene", ["X", "Y"])
            set_matrix!(sources[1], "cell", "gene", "level", [true false; false true])
            set_matrix!(sources[2], "cell", "gene", "level", Int8[5 -6; 7 8; 9 10])
            concatenate!(; destination, axis = "cell", sources)
            @test get_matrix(destination, "cell", "gene", "level") == [1 0; 0 1; 5 -6; 7 8; 9 10]
            @test eltype(get_matrix(destination, "cell", "gene", "level")) == Int8
        end

        nested_test("!mixed_matrix") do
            add_axis!(sources[1], "gene", ["X", "Y"])
            add_axis!(sources[2], "gene", ["X", "Y"])
            set_matrix!(sources[1], "cell", "gene", "level", Int8[1 -2; 3 4])
            set_matrix!(sources[2], "cell", "gene", "level", UInt64[5 6; 7 8; 9 typemax(UInt64)])
            @test_throws chomp("""
                         no exact common type for the matrix: level
                         for the rows axis: gene
                         and the columns axis: cell
                         between the type: Int8
                         and the type: UInt64
                         in the daf data: source.2!
                         concatenated into the daf data: destination!
                         convert one of them to a common type
                         """) with_unwrapping_exceptions() do
                return concatenate!(; destination, axis = "cell", sources)
            end
        end
    end

    nested_test("prefix") do
        add_axis!(sources[1], "metacell", ["M1"])
        add_axis!(sources[2], "metacell", ["M1", "M2"])
        set_vector!(sources[1], "cell", "metacell", ["M1", "M1"])
        set_vector!(sources[2], "cell", "metacell", ["M1", "M2", "M1"])
        set_vector!(sources[1], "cell", "!metacell", ["M1", "M1"])
        set_vector!(sources[2], "cell", "!metacell", ["M1", "M2", "M1"])

        nested_test("false") do
            @test_throws chomp("""
                         non-unique entries for new axis: metacell
                         in the daf data: destination!
                         """) concatenate!(; destination, axis = ["cell", "metacell"], sources)
        end

        nested_test("true") do
            concatenate!(; destination, axis = ["cell", "metacell"], sources, prefix = [false, true])
            @test axis_vector(destination, "cell") == ["A", "B", "C", "D", "E"]
            @test axis_vector(destination, "metacell") == ["source.1!.M1", "source.2!.M1", "source.2!.M2"]
            @test axis_vector(destination, "dataset") == ["source.1!", "source.2!"]
            @test get_vector(destination, "cell", "dataset") ==
                  ["source.1!", "source.1!", "source.2!", "source.2!", "source.2!"]
            @test get_vector(destination, "metacell", "dataset") == ["source.1!", "source.2!", "source.2!"]
            @test get_vector(destination, "cell", "metacell") ==
                  ["source.1!.M1", "source.1!.M1", "source.2!.M1", "source.2!.M2", "source.2!.M1"]
            @test get_vector(destination, "cell", "!metacell") == ["M1", "M1", "M1", "M2", "M1"]
        end

        nested_test("names") do
            concatenate!(;
                destination,
                axis = ["cell", "metacell"],
                sources,
                prefix = [false, true],
                names = ["D1", "D2"],
            )
            @test axis_vector(destination, "cell") == ["A", "B", "C", "D", "E"]
            @test axis_vector(destination, "metacell") == ["D1.M1", "D2.M1", "D2.M2"]
            @test axis_vector(destination, "dataset") == ["D1", "D2"]
            @test get_vector(destination, "cell", "dataset") == ["D1", "D1", "D2", "D2", "D2"]
            @test get_vector(destination, "metacell", "dataset") == ["D1", "D2", "D2"]
            @test get_vector(destination, "cell", "metacell") == ["D1.M1", "D1.M1", "D2.M1", "D2.M2", "D2.M1"]
            @test get_vector(destination, "cell", "!metacell") == ["M1", "M1", "M1", "M2", "M1"]
        end

        nested_test("prefixes") do
            concatenate!(;
                destination,
                axis = ["cell", "metacell"],
                sources,
                prefix = [false, true],
                prefixed = [Set(["metacell", "!metacell"]), Set{String}()],
            )
            @test axis_vector(destination, "cell") == ["A", "B", "C", "D", "E"]
            @test axis_vector(destination, "metacell") == ["source.1!.M1", "source.2!.M1", "source.2!.M2"]
            @test axis_vector(destination, "dataset") == ["source.1!", "source.2!"]
            @test get_vector(destination, "cell", "dataset") ==
                  ["source.1!", "source.1!", "source.2!", "source.2!", "source.2!"]
            @test get_vector(destination, "metacell", "dataset") == ["source.1!", "source.2!", "source.2!"]
            @test get_vector(destination, "cell", "metacell") ==
                  ["source.1!.M1", "source.1!.M1", "source.2!.M1", "source.2!.M2", "source.2!.M1"]
            @test get_vector(destination, "cell", "!metacell") ==
                  ["source.1!.M1", "source.1!.M1", "source.2!.M1", "source.2!.M2", "source.2!.M1"]
        end

        nested_test("empty") do
            set_vector!(sources[2], "cell", "metacell", ["M1", "", "M1"]; overwrite = true)
            concatenate!(; destination, axis = ["cell", "metacell"], sources, prefix = [false, true])
            @test get_vector(destination, "cell", "metacell") ==
                  ["source.1!.M1", "source.1!.M1", "source.2!.M1", "", "source.2!.M1"]
        end
    end

    nested_test("sparse") do
        nested_test("vector") do
            nested_test("dense") do
                set_vector!(sources[1], "cell", "age", sparse_vector([1, 2]))
                set_vector!(sources[2], "cell", "age", sparse_vector([3, 4, 5]))
                concatenate!(; destination, axis = "cell", sources)
                @test get_vector(destination, "cell", "age") == [1, 2, 3, 4, 5]
                @test !(canonical_array(get_vector(destination, "cell", "age")) isa SparseVector)
            end

            nested_test("sparse") do
                set_vector!(sources[1], "cell", "age", sparse_vector([1, 0]))
                set_vector!(sources[2], "cell", "age", sparse_vector([0, 0, 2]))
                concatenate!(; destination, axis = "cell", sources)
                @test get_vector(destination, "cell", "age") == [1, 0, 0, 0, 2]
                @test canonical_array(get_vector(destination, "cell", "age")) isa SparseVector
            end

            nested_test("!empty") do
                set_vector!(sources[1], "cell", "age", [1, 2])
                @test_throws chomp("""
                             empty value for the vector: age
                             of the axis: cell
                             which is missing from the daf data: source.2!
                             concatenated into the daf data: destination!
                             """) with_unwrapping_exceptions() do
                    return concatenate!(; destination, axis = "cell", sources)
                end
            end

            nested_test("~empty") do
                set_vector!(sources[1], "cell", "age", [1, 2])
                @test_throws chomp("""
                             no empty value for the vector: age
                             of the axis: cell
                             which is missing from the daf data: source.2!
                             concatenated into the daf data: destination!
                             """) with_unwrapping_exceptions() do
                    return concatenate!(; destination, axis = "cell", sources, empty = Dict("version" => 0))
                end
            end

            nested_test("empty") do
                nested_test("zero") do
                    set_vector!(sources[1], "cell", "age", [1, 2])
                    concatenate!(; destination, axis = "cell", sources, empty = Dict(("cell", "age") => 0))
                    @test get_vector(destination, "cell", "age") == [1, 2, 0, 0, 0]
                    @test canonical_array(get_vector(destination, "cell", "age")) isa SparseVector
                end

                nested_test("!zero") do
                    set_vector!(sources[1], "cell", "age", [1, 0])
                    concatenate!(; destination, axis = "cell", sources, empty = Dict(("cell", "age") => 2))
                    @test get_vector(destination, "cell", "age") == [1, 0, 2, 2, 2]
                    @test !(canonical_array(get_vector(destination, "cell", "age")) isa SparseVector)
                end
            end
        end

        nested_test("matrix") do
            add_axis!(sources[1], "gene", ["X", "Y"])
            add_axis!(sources[2], "gene", ["X", "Y"])

            nested_test("dense") do
                set_matrix!(sources[1], "cell", "gene", "UMIs", sparse_matrix_csc([1 2; 3 4]))
                set_matrix!(sources[2], "cell", "gene", "UMIs", sparse_matrix_csc([5 6; 7 8; 9 10]))
                concatenate!(; destination, axis = "cell", sources)
                @test get_matrix(destination, "cell", "gene", "UMIs") == [1 2; 3 4; 5 6; 7 8; 9 10]
                @test !(canonical_array(get_matrix(destination, "cell", "gene", "UMIs")) isa SparseMatrixCSC)
            end

            nested_test("sparse") do
                set_matrix!(sources[1], "cell", "gene", "UMIs", sparse_matrix_csc([1 0; 0 0]))
                set_matrix!(sources[2], "cell", "gene", "UMIs", sparse_matrix_csc([0 2; 3 0; 0 0]))
                concatenate!(; destination, axis = "cell", sources)
                @test get_matrix(destination, "cell", "gene", "UMIs") == [1 0; 0 0; 0 2; 3 0; 0 0]
                @test issparse(get_matrix(destination, "cell", "gene", "UMIs").array)
            end

            nested_test("mixed") do
                set_matrix!(sources[1], "cell", "gene", "UMIs", [0 2; 3 0])
                set_matrix!(sources[2], "cell", "gene", "UMIs", sparse_matrix_csc([1 0; 0 0; 0 0]))
                @test !issparse(get_matrix(sources[1], "cell", "gene", "UMIs").array)
                concatenate!(; destination, axis = "cell", sources, sparse_if_saves_storage_fraction = 0.2)
                @test get_matrix(destination, "cell", "gene", "UMIs") == [0 2; 3 0; 1 0; 0 0; 0 0]
                @test issparse(get_matrix(destination, "cell", "gene", "UMIs").array)
            end

            nested_test("dense_rows") do
                set_matrix!(sources[1], "cell", "gene", "UMIs", [1 2; 3 4]; relayout = false)
                set_matrix!(sources[2], "cell", "gene", "UMIs", [5 6; 7 8; 9 10]; relayout = false)
                concatenate!(; destination, axis = "cell", sources)
                @test get_matrix(destination, "gene", "cell", "UMIs"; relayout = false) == [1 3 5 7 9; 2 4 6 8 10]
                @test !has_matrix(destination, "cell", "gene", "UMIs"; relayout = false)
            end

            nested_test("sparse_rows") do
                set_matrix!(sources[1], "cell", "gene", "UMIs", sparse_matrix_csc([1 0; 0 0]); relayout = false)
                set_matrix!(sources[2], "cell", "gene", "UMIs", sparse_matrix_csc([0 2; 3 0; 0 0]); relayout = false)
                concatenate!(; destination, axis = "cell", sources)
                @test get_matrix(destination, "gene", "cell", "UMIs"; relayout = false) == [1 0 0 3 0; 0 0 2 0 0]
                @test issparse(get_matrix(destination, "gene", "cell", "UMIs"; relayout = false).array)
                @test !has_matrix(destination, "cell", "gene", "UMIs"; relayout = false)
            end

            nested_test("!empty") do
                set_matrix!(sources[1], "cell", "gene", "UMIs", sparse_matrix_csc([1 2; 3 4]))
                @test_throws chomp("""
                             no empty value for the matrix: UMIs
                             of the rows axis: gene
                             and the columns axis: cell
                             which is missing from the daf data: source.2!
                             concatenated into the daf data: destination!
                             """) with_unwrapping_exceptions() do
                    return concatenate!(; destination, axis = "cell", sources)
                end
            end

            nested_test("~empty") do
                set_matrix!(sources[1], "cell", "gene", "UMIs", sparse_matrix_csc([1 2; 3 4]))
                @test_throws chomp("""
                             no empty value for the matrix: UMIs
                             of the rows axis: gene
                             and the columns axis: cell
                             which is missing from the daf data: source.2!
                             concatenated into the daf data: destination!
                             """) with_unwrapping_exceptions() do
                    return concatenate!(; destination, axis = "cell", sources, empty = Dict("version" => 0))
                end
            end

            nested_test("empty") do
                nested_test("zero") do
                    set_matrix!(sources[1], "cell", "gene", "UMIs", sparse_matrix_csc([1 2; 0 0]))
                    concatenate!(; destination, axis = "cell", sources, empty = Dict(("cell", "gene", "UMIs") => 0))
                    @test get_matrix(destination, "cell", "gene", "UMIs") == [1 2; 0 0; 0 0; 0 0; 0 0]
                    @test issparse(get_matrix(destination, "cell", "gene", "UMIs").array)
                end

                nested_test("!zero") do
                    set_matrix!(sources[1], "cell", "gene", "UMIs", sparse_matrix_csc([1 2; 3 4]))
                    concatenate!(; destination, axis = "cell", sources, empty = Dict(("gene", "cell", "UMIs") => 5))
                    @test get_matrix(destination, "cell", "gene", "UMIs") == [1 2; 3 4; 5 5; 5 5; 5 5]
                    @test !(canonical_array(get_matrix(destination, "cell", "gene", "UMIs")) isa SparseMatrixCSC)
                end
            end
        end
    end

    nested_test("merge") do
        nested_test("scalar") do
            set_scalar!(sources[1], "version", 1)
            set_scalar!(sources[2], "version", 2)

            nested_test("skip") do
                concatenate!(; destination, axis = "cell", sources, merge = [ALL_VECTORS => LastValue])
                @test !has_scalar(destination, "version")
                @test !has_vector(destination, "dataset", "version")
            end

            nested_test("last") do
                concatenate!(; destination, axis = "cell", sources, merge = (; version = LastValue))
                @test get_scalar(destination, "version") == 2
                @test !has_vector(destination, "dataset", "version")
            end

            nested_test("collect") do
                concatenate!(; destination, axis = "cell", sources, merge = [ALL_SCALARS => CollectAxis])
                @test !has_scalar(destination, "version")
                @test get_vector(destination, "dataset", "version") == [1, 2]
            end

            nested_test("!types") do
                set_scalar!(sources[2], "version", typemax(UInt64); overwrite = true)
                @test_throws chomp("""
                             no exact common type for the scalar: version
                             between the type: Int64
                             and the type: UInt64
                             in the daf data: source.2!
                             concatenated into the daf data: destination!
                             convert one of them to a common type
                             """) with_unwrapping_exceptions() do
                    return concatenate!(; destination, axis = "cell", sources, merge = [ALL_SCALARS => CollectAxis])
                end
            end

            nested_test("!collect") do
                @test_throws chomp("""
                             can't collect axis for the scalar: version
                             of the daf data sets concatenated into the daf data: destination!
                             because no data set axis was created
                             """) concatenate!(;
                    destination,
                    axis = "cell",
                    sources,
                    dataset_axis = nothing,
                    merge = [ALL_SCALARS => CollectAxis],
                    prefixed = Set{String}(),
                )
            end
        end

        nested_test("vector") do
            add_axis!(sources[1], "gene", ["X", "Y"])
            add_axis!(sources[2], "gene", ["X", "Y"])
            set_vector!(sources[1], "gene", "weight", [UInt8(1), UInt8(2)])
            set_vector!(sources[2], "gene", "weight", [UInt16(3), UInt16(4)])

            nested_test("skip") do
                concatenate!(; destination, axis = "cell", sources, merge = [ALL_SCALARS => LastValue])
                @test !has_vector(destination, "gene", "weight")
                @test !has_matrix(destination, "dataset", "gene", "weight")
            end

            nested_test("last") do
                concatenate!(; destination, axis = "cell", sources, merge = [("gene", "weight") => LastValue])
                @test get_vector(destination, "gene", "weight") == [3, 4]
                @test !has_matrix(destination, "dataset", "gene", "weight")
            end

            nested_test("collect") do
                nested_test("dense") do
                    nested_test("full") do
                        concatenate!(; destination, axis = "cell", sources, merge = [ALL_VECTORS => CollectAxis])
                        @test !has_vector(destination, "gene", "weight")
                        @test get_matrix(destination, "dataset", "gene", "weight") == [1 2; 3 4]
                        @test eltype(get_matrix(destination, "dataset", "gene", "weight")) == UInt16
                    end

                    nested_test("!types") do
                        set_vector!(sources[1], "gene", "weight", Int8[1, -2]; overwrite = true)
                        set_vector!(sources[2], "gene", "weight", UInt64[3, typemax(UInt64)]; overwrite = true)
                        @test_throws chomp("""
                                     no exact common type for the vector: weight
                                     of the axis: gene
                                     between the type: Int8
                                     and the type: UInt64
                                     in the daf data: source.2!
                                     concatenated into the daf data: destination!
                                     convert one of them to a common type
                                     """) with_unwrapping_exceptions() do
                            return concatenate!(;
                                destination,
                                axis = "cell",
                                sources,
                                merge = [ALL_VECTORS => CollectAxis],
                            )
                        end
                    end

                    nested_test("empty") do
                        delete_vector!(sources[2], "gene", "weight")

                        nested_test("zero") do
                            concatenate!(;
                                destination,
                                axis = "cell",
                                sources,
                                merge = [ALL_VECTORS => CollectAxis],
                                empty = Dict(("gene", "weight") => 0.0),
                            )
                            @test !has_vector(destination, "gene", "weight")
                            @test get_matrix(destination, "dataset", "gene", "weight") == [1.0 2.0; 0.0 0.0]
                            @test eltype(get_matrix(destination, "dataset", "gene", "weight")) == Float64
                            @test canonical_array(get_matrix(destination, "dataset", "gene", "weight")) isa
                                  SparseMatrixCSC
                        end

                        nested_test("!zero") do
                            concatenate!(;
                                destination,
                                axis = "cell",
                                sources,
                                merge = [ALL_VECTORS => CollectAxis],
                                empty = Dict(("gene", "weight") => Int32(3)),
                            )
                            @test !has_vector(destination, "gene", "weight")
                            @test get_matrix(destination, "dataset", "gene", "weight") == [1 2; 3 3]
                            @test eltype(get_matrix(destination, "dataset", "gene", "weight")) == Int32
                            @test !(
                                canonical_array(get_matrix(destination, "dataset", "gene", "weight")) isa
                                SparseMatrixCSC
                            )
                        end
                    end
                end

                nested_test("sparse") do
                    set_vector!(sources[1], "gene", "weight", sparse_vector([1, 0]); overwrite = true)
                    set_vector!(sources[2], "gene", "weight", sparse_vector([0, 2]); overwrite = true)
                    concatenate!(; destination, axis = "cell", sources, merge = [ALL_VECTORS => CollectAxis])
                    @test !has_vector(destination, "gene", "weight")
                    @test get_matrix(destination, "dataset", "gene", "weight") == [1 0; 0 2]
                    @test canonical_array(get_matrix(destination, "dataset", "gene", "weight")) isa SparseMatrixCSC
                end

                nested_test("sparse_files") do
                    set_vector!(sources[1], "gene", "weight", sparse_vector([1, 0]); overwrite = true)
                    set_vector!(sources[2], "gene", "weight", sparse_vector([0, 2]); overwrite = true)
                    mktempdir() do path
                        files_destination = FilesDaf("$(path)/destination", "w"; name = "destination!")
                        concatenate!(;
                            destination = files_destination,
                            axis = "cell",
                            sources,
                            merge = [ALL_VECTORS => CollectAxis],
                        )
                        @test get_matrix(files_destination, "dataset", "gene", "weight") == [1 0; 0 2]
                        return nothing
                    end
                end
            end

            nested_test("!collect") do
                @test_throws chomp("""
                             can't collect axis for the vector: weight
                             of the axis: gene
                             of the daf data sets concatenated into the daf data: destination!
                             because no data set axis was created
                             """) concatenate!(;
                    destination,
                    axis = "cell",
                    sources,
                    dataset_axis = nothing,
                    merge = [ALL_VECTORS => CollectAxis],
                )
            end
        end

        nested_test("matrix") do
            add_axis!(sources[1], "gene", ["X", "Y"])
            add_axis!(sources[2], "gene", ["X", "Y"])

            nested_test("square") do
                set_matrix!(sources[1], "gene", "gene", "outgoing_edges", [1 2; 3 4])
                set_matrix!(sources[2], "gene", "gene", "outgoing_edges", [5 6; 7 8])

                nested_test("skip") do
                    concatenate!(; destination, axis = "cell", sources, merge = [ALL_VECTORS => LastValue])
                    @test !has_matrix(destination, "gene", "gene", "outgoing_edges")
                end

                nested_test("last") do
                    concatenate!(;
                        destination,
                        axis = "cell",
                        sources,
                        merge = [("gene", "gene", "outgoing_edges") => LastValue],
                    )
                    @test get_matrix(destination, "gene", "gene", "outgoing_edges") == [5 6; 7 8]
                end

                nested_test("!collect") do
                    @test_throws chomp("""
                                 can't collect axis for the matrix: outgoing_edges
                                 of the rows axis: gene
                                 and the columns axis: gene
                                 of the daf data sets concatenated into the daf data: destination!
                                 because that would create a 3D tensor, which is not supported
                                 """) concatenate!(;
                        destination,
                        axis = "cell",
                        sources,
                        merge = [ALL_MATRICES => CollectAxis],
                    )
                end
            end

            nested_test("rectangle") do
                add_axis!(sources[1], "batch", ["B1", "B2"])
                add_axis!(sources[2], "batch", ["B1", "B2"])

                set_matrix!(sources[1], "gene", "batch", "scale", [1 2; 3 4])
                set_matrix!(sources[2], "gene", "batch", "scale", [5 6; 7 8])

                nested_test("skip") do
                    concatenate!(; destination, axis = "cell", sources, merge = [ALL_VECTORS => LastValue])
                    @test !has_matrix(destination, "gene", "batch", "scale")
                end

                nested_test("last") do
                    concatenate!(;
                        destination,
                        axis = "cell",
                        sources,
                        merge = [("gene", "batch", "scale") => LastValue],
                    )
                    @test get_matrix(destination, "gene", "batch", "scale") == [5 6; 7 8]
                end

                nested_test("!collect") do
                    @test_throws chomp("""
                                 can't collect axis for the matrix: scale
                                 of the rows axis: batch
                                 and the columns axis: gene
                                 of the daf data sets concatenated into the daf data: destination!
                                 because that would create a 3D tensor, which is not supported
                                 """) concatenate!(;
                        destination,
                        axis = "cell",
                        sources,
                        merge = [ALL_MATRICES => CollectAxis],
                    )
                end
            end
        end
    end
end
