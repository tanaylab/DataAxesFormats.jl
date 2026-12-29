nested_test("copies") do
    source = MemoryDaf(; name = "source!")
    destination = MemoryDaf(; name = "destination!")

    nested_test("bestify") do
        for daf in (source, destination)
            @test add_axis!(daf, "cell", ["A", "B", "C", "D"]) === nothing
            @test add_axis!(daf, "gene", ["X", "Y", "Z"]) === nothing
        end
        @test set_vector!(source, "cell", "age", [0, 0, 0, 7]) === nothing
        @test set_matrix!(source, "gene", "cell", "UMIs", [0 0 0 7; 0 0 0 0; 0 0 0 0]) === nothing

        nested_test("small") do
            @test copy_vector!(; source, destination, axis = "cell", name = "age", bestify = true) === nothing
            @test copy_matrix!(;
                source,
                destination,
                rows_axis = "gene",
                columns_axis = "cell",
                name = "UMIs",
                bestify = true,
            ) === nothing
            @test !issparse(get_vector(destination, "cell", "age").array)
            @test !issparse(get_matrix(destination, "gene", "cell", "UMIs").array)
        end

        nested_test("any") do
            @test copy_vector!(;
                source,
                destination,
                axis = "cell",
                name = "age",
                bestify = true,
                min_sparse_saving_kb = 0,
            ) === nothing
            @test copy_matrix!(;
                source,
                destination,
                rows_axis = "gene",
                columns_axis = "cell",
                name = "UMIs",
                bestify = true,
                min_sparse_saving_kb = 0,
            ) === nothing
            @test issparse(get_vector(destination, "cell", "age").array)
            @test get_vector(destination, "cell", "age") == [0, 0, 0, 7]
            @test issparse(get_matrix(destination, "gene", "cell", "UMIs").array)
            @test get_matrix(destination, "gene", "cell", "UMIs") == [0 0 0 7; 0 0 0 0; 0 0 0 0]
        end
    end

    nested_test("scalar") do
        nested_test("missing") do
            nested_test("()") do
                @test_throws chomp("""
                             missing scalar: version
                             in the daf data: source!
                             """) copy_scalar!(source = source, destination = destination, name = "version")
            end

            nested_test("default") do
                nested_test("undef") do
                    @test_throws chomp("""
                                 missing scalar: version
                                 in the daf data: source!
                                 """) copy_scalar!(
                        source = source,
                        destination = destination,
                        name = "version";
                        default = undef,
                    )
                end

                nested_test("nothing") do
                    @test copy_scalar!(;
                        source = source,
                        destination = destination,
                        name = "version",
                        default = nothing,
                    ) === nothing
                    @test !has_scalar(destination, "version")
                end

                nested_test("value") do
                    @test copy_scalar!(;
                        source = source,
                        destination = destination,
                        name = "version",
                        default = "2.0",
                    ) === nothing
                    @test get_scalar(destination, "version") == "2.0"
                end
            end
        end

        nested_test("existing") do
            @test set_scalar!(source, "version", "1.0") === nothing

            nested_test("()") do
                @test copy_scalar!(; source = source, destination = destination, name = "version") === nothing
                @test get_scalar(destination, "version") == "1.0"
            end

            nested_test("default") do
                @test copy_scalar!(; source = source, destination = destination, name = "version", default = "2.0") ==
                      nothing
                @test get_scalar(destination, "version") == "1.0"
            end

            nested_test("type") do
                nested_test("same") do
                    @test copy_scalar!(; source = source, destination = destination, name = "version", type = String) ==
                          nothing
                    @test get_scalar(destination, "version") == "1.0"
                end

                nested_test("parse") do
                    @test copy_scalar!(;
                        source = source,
                        destination = destination,
                        name = "version",
                        type = Float32,
                    ) == nothing
                    @test get_scalar(destination, "version") isa Float32
                    @test get_scalar(destination, "version") == 1.0
                end

                nested_test("string") do
                    @test set_scalar!(source, "version", 1.0; overwrite = true) === nothing
                    @test copy_scalar!(; source = source, destination = destination, name = "version", type = String) ==
                          nothing
                    @test get_scalar(destination, "version") == "1.0"
                end

                nested_test("convert") do
                    @test set_scalar!(source, "version", 1.0; overwrite = true) === nothing
                    @test copy_scalar!(; source = source, destination = destination, name = "version", type = Int32) ==
                          nothing
                    @test get_scalar(destination, "version") isa Int32
                    @test get_scalar(destination, "version") == 1
                end
            end
        end
    end

    nested_test("axis") do
        nested_test("missing") do
            @test_throws chomp("""
                         missing axis: cell
                         for: axis_vector
                         of the daf data: source!
                         """) copy_axis!(source = source, destination = destination, axis = "cell")
        end

        nested_test("existing") do
            @test add_axis!(source, "cell", ["A", "B"]) === nothing
            @test copy_axis!(; source = source, destination = destination, axis = "cell") === nothing
            @test axis_vector(destination, "cell") == ["A", "B"]
        end
    end

    nested_test("vector") do
        @test add_axis!(source, "cell", ["A", "B"]) === nothing

        nested_test("!axis") do
            nested_test("()") do
                @test_throws chomp("""
                             missing axis: cell
                             for: axis_vector
                             of the daf data: destination!
                             """) copy_vector!(source = source, destination = destination, axis = "cell", name = "age")
            end

            nested_test("default") do
                nested_test("undef") do
                    @test_throws chomp("""
                                 missing axis: cell
                                 for: axis_vector
                                 of the daf data: destination!
                                 """) copy_vector!(
                        source = source,
                        destination = destination,
                        axis = "cell",
                        name = "age";
                        default = undef,
                    )
                end

                nested_test("nothing") do
                    @test_throws chomp("""
                                 missing axis: cell
                                 for: axis_vector
                                 of the daf data: destination!
                                 """) copy_vector!(;
                        source = source,
                        destination = destination,
                        axis = "cell",
                        name = "age",
                        default = nothing,
                    ) === nothing
                end

                nested_test("value") do
                    @test_throws chomp("""
                                 missing axis: cell
                                 for: axis_vector
                                 of the daf data: destination!
                                 """) copy_vector!(;
                        source = source,
                        destination = destination,
                        axis = "cell",
                        name = "age",
                        default = [1, 2],
                    ) === nothing
                end
            end
        end

        nested_test("missing") do
            @test add_axis!(destination, "cell", ["A", "B"]) === nothing

            nested_test("()") do
                @test_throws chomp("""
                             missing vector: age
                             for the axis: cell
                             in the daf data: source!
                             """) copy_vector!(source = source, destination = destination, axis = "cell", name = "age")
            end

            nested_test("default") do
                nested_test("undef") do
                    @test_throws chomp("""
                                 missing vector: age
                                 for the axis: cell
                                 in the daf data: source!
                                 """) copy_vector!(
                        source = source,
                        destination = destination,
                        axis = "cell",
                        name = "age";
                        default = undef,
                    )
                end

                nested_test("nothing") do
                    @test copy_vector!(;
                        source = source,
                        destination = destination,
                        axis = "cell",
                        name = "age",
                        default = nothing,
                    ) === nothing
                    @test !has_vector(destination, "cell", "age")
                end

                nested_test("value") do
                    @test copy_vector!(;
                        source = source,
                        destination = destination,
                        axis = "cell",
                        name = "age",
                        default = [1, 2],
                    ) === nothing
                    @test get_vector(destination, "cell", "age") == [1, 2]
                end
            end
        end

        nested_test("dense") do
            @test set_vector!(source, "cell", "age", [1, 2]) === nothing

            nested_test("existing") do
                @test add_axis!(destination, "cell", ["A", "B"]) === nothing

                nested_test("()") do
                    @test copy_vector!(; source = source, destination = destination, axis = "cell", name = "age") ==
                          nothing
                    @test get_vector(destination, "cell", "age") == [1, 2]
                end

                nested_test("default") do
                    @test copy_vector!(;
                        source = source,
                        destination = destination,
                        axis = "cell",
                        name = "age",
                        default = [2, 3],
                    ) === nothing
                    @test get_vector(destination, "cell", "age") == [1, 2]
                end

                nested_test("convert") do
                    @test copy_vector!(;
                        source = source,
                        destination = destination,
                        axis = "cell",
                        name = "age",
                        eltype = Float32,
                    ) == nothing
                    @test get_vector(destination, "cell", "age") == [1.0, 2.0]
                    @test eltype(get_vector(destination, "cell", "age")) == Float32
                end
            end

            nested_test("subset") do
                @test add_axis!(destination, "cell", ["A"]) === nothing

                @test copy_vector!(; source = source, destination = destination, axis = "cell", name = "age") ===
                      nothing
                @test get_vector(destination, "cell", "age") == [1]
            end

            nested_test("superset") do
                @test add_axis!(destination, "cell", ["A", "B", "C"]) === nothing

                nested_test("()") do
                    @test_throws chomp("""
                                 missing entries in the axis: cell
                                 of the source daf data: source!
                                 which are needed for copying the vector: age
                                 to the vector: age
                                 of the axis: cell
                                 of the target daf data: destination!
                                 """) copy_vector!(
                        source = source,
                        destination = destination,
                        axis = "cell",
                        name = "age",
                    )
                end

                nested_test("empty") do
                    nested_test("nothing") do
                        @test_throws chomp("""
                                     missing entries in the axis: cell
                                     of the source daf data: source!
                                     which are needed for copying the vector: age
                                     to the vector: age
                                     of the axis: cell
                                     of the target daf data: destination!
                                     """) copy_vector!(
                            source = source,
                            destination = destination,
                            axis = "cell",
                            name = "age",
                            empty = nothing,
                        )
                    end

                    nested_test("value") do
                        @test copy_vector!(;
                            source = source,
                            destination = destination,
                            axis = "cell",
                            name = "age",
                            empty = -1,
                        ) === nothing
                        @test get_vector(destination, "cell", "age") == [1, 2, -1]
                    end

                    nested_test("reaxis") do
                        @test add_axis!(destination, "obs", ["C", "B", "A"]) === nothing
                        @test copy_vector!(;
                            source = source,
                            destination = destination,
                            axis = "cell",
                            name = "age",
                            reaxis = "obs",
                            empty = -1,
                        ) === nothing
                        @test get_vector(destination, "obs", "age") == [-1, 2, 1]
                    end
                end
            end

            nested_test("disjoint") do
                @test add_axis!(destination, "cell", ["B", "C"]) === nothing

                nested_test("()") do
                    @test_throws chomp("""
                                 disjoint entries in the axis: cell
                                 of the source daf data: source!
                                 and the axis: cell
                                 of the target daf data: destination!
                                 """) copy_vector!(
                        source = source,
                        destination = destination,
                        axis = "cell",
                        name = "age",
                    )
                end

                nested_test("empty") do
                    nested_test("nothing") do
                        @test_throws chomp("""
                                     disjoint entries in the axis: cell
                                     of the source daf data: source!
                                     and the axis: cell
                                     of the target daf data: destination!
                                     """) copy_vector!(
                            source = source,
                            destination = destination,
                            axis = "cell",
                            name = "age",
                            empty = nothing,
                        )
                    end

                    nested_test("value") do
                        @test_throws chomp("""
                                     disjoint entries in the axis: cell
                                     of the source daf data: source!
                                     and the axis: cell
                                     of the target daf data: destination!
                                     """) copy_vector!(
                            source = source,
                            destination = destination,
                            axis = "cell",
                            name = "age",
                            empty = nothing,
                        )
                    end
                end
            end
        end

        nested_test("sparse") do
            @test set_vector!(source, "cell", "age", sparse_vector([1, 0])) === nothing

            nested_test("existing") do
                @test add_axis!(destination, "cell", ["A", "B"]) === nothing

                nested_test("()") do
                    @test copy_vector!(; source = source, destination = destination, axis = "cell", name = "age") ==
                          nothing
                    @test get_vector(destination, "cell", "age") == [1, 0]
                    @test nnz(get_vector(destination, "cell", "age").array) == 1
                end

                nested_test("default") do
                    @test copy_vector!(;
                        source = source,
                        destination = destination,
                        axis = "cell",
                        name = "age",
                        default = [2, 3],
                    ) === nothing
                    @test get_vector(destination, "cell", "age") == [1, 0]
                    @test nnz(get_vector(destination, "cell", "age").array) == 1
                end

                nested_test("type") do
                    nested_test("string") do
                        @test copy_vector!(;
                            source = source,
                            destination = destination,
                            axis = "cell",
                            name = "age",
                            eltype = String,
                        ) == nothing
                        @test get_vector(destination, "cell", "age") == ["1", "0"]
                    end

                    nested_test("convert") do
                        @test copy_vector!(;
                            source = source,
                            destination = destination,
                            axis = "cell",
                            name = "age",
                            eltype = Float32,
                        ) == nothing
                        @test get_vector(destination, "cell", "age") == [1.0, 0.0]
                        @test eltype(get_vector(destination, "cell", "age")) == Float32
                    end
                end
            end

            nested_test("subset") do
                @test add_axis!(destination, "cell", ["A"]) === nothing

                @test copy_vector!(; source = source, destination = destination, axis = "cell", name = "age") ===
                      nothing
                @test get_vector(destination, "cell", "age") == [1]
                @test nnz(get_vector(destination, "cell", "age").array) == 1
            end

            nested_test("superset") do
                @test add_axis!(destination, "cell", ["A", "B", "C"]) === nothing

                nested_test("()") do
                    @test_throws chomp("""
                                 missing entries in the axis: cell
                                 of the source daf data: source!
                                 which are needed for copying the vector: age
                                 to the vector: age
                                 of the axis: cell
                                 of the target daf data: destination!
                                 """) copy_vector!(
                        source = source,
                        destination = destination,
                        axis = "cell",
                        name = "age",
                    )
                end

                nested_test("empty") do
                    nested_test("nothing") do
                        @test_throws chomp("""
                                     missing entries in the axis: cell
                                     of the source daf data: source!
                                     which are needed for copying the vector: age
                                     to the vector: age
                                     of the axis: cell
                                     of the target daf data: destination!
                                     """) copy_vector!(
                            source = source,
                            destination = destination,
                            axis = "cell",
                            name = "age",
                            empty = nothing,
                        )
                    end

                    nested_test("!zero") do
                        @test copy_vector!(;
                            source = source,
                            destination = destination,
                            axis = "cell",
                            name = "age",
                            empty = -1,
                        ) === nothing
                        @test get_vector(destination, "cell", "age") == [1, 0, -1]
                        @test nnz(get_vector(destination, "cell", "age").array) == 2
                    end

                    nested_test("zero") do
                        @test copy_vector!(;
                            source = source,
                            destination = destination,
                            axis = "cell",
                            name = "age",
                            empty = 0,
                        ) === nothing
                        @test get_vector(destination, "cell", "age") == [1, 0, 0]
                        @test nnz(get_vector(destination, "cell", "age").array) == 1
                    end
                end
            end

            nested_test("disjoint") do
                @test add_axis!(destination, "cell", ["B", "C"]) === nothing

                nested_test("()") do
                    @test_throws chomp("""
                                 disjoint entries in the axis: cell
                                 of the source daf data: source!
                                 and the axis: cell
                                 of the target daf data: destination!
                                 """) copy_vector!(
                        source = source,
                        destination = destination,
                        axis = "cell",
                        name = "age",
                    )
                end

                nested_test("empty") do
                    nested_test("nothing") do
                        @test_throws chomp("""
                                     disjoint entries in the axis: cell
                                     of the source daf data: source!
                                     and the axis: cell
                                     of the target daf data: destination!
                                     """) copy_vector!(
                            source = source,
                            destination = destination,
                            axis = "cell",
                            name = "age",
                            empty = nothing,
                        )
                    end

                    nested_test("value") do
                        @test_throws chomp("""
                                     disjoint entries in the axis: cell
                                     of the source daf data: source!
                                     and the axis: cell
                                     of the target daf data: destination!
                                     """) copy_vector!(
                            source = source,
                            destination = destination,
                            axis = "cell",
                            name = "age",
                            empty = 1,
                        )
                    end
                end
            end
        end
    end

    nested_test("matrix") do
        @test add_axis!(source, "cell", ["A", "B"]) === nothing
        @test add_axis!(source, "gene", ["X", "Y", "Z"]) === nothing

        nested_test("!axis") do
            nested_test("()") do
                @test_throws chomp("""
                             missing axis: cell
                             for: axis_vector
                             of the daf data: destination!
                             """) copy_matrix!(
                    source = source,
                    destination = destination,
                    rows_axis = "cell",
                    columns_axis = "gene",
                    name = "age",
                )

                @test add_axis!(destination, "cell", ["A", "B"]) === nothing

                @test_throws chomp("""
                             missing axis: gene
                             for: axis_vector
                             of the daf data: destination!
                             """) copy_matrix!(
                    source = source,
                    destination = destination,
                    rows_axis = "cell",
                    columns_axis = "gene",
                    name = "UMIs",
                )
            end

            nested_test("default") do
                nested_test("undef") do
                    @test_throws chomp("""
                                 missing axis: cell
                                 for: axis_vector
                                 of the daf data: destination!
                                 """) copy_matrix!(
                        source = source,
                        destination = destination,
                        rows_axis = "cell",
                        columns_axis = "gene",
                        name = "UMIs";
                        default = undef,
                    )

                    @test add_axis!(destination, "cell", ["A", "B"]) === nothing

                    @test_throws chomp("""
                                 missing axis: gene
                                 for: axis_vector
                                 of the daf data: destination!
                                 """) copy_matrix!(
                        source = source,
                        destination = destination,
                        rows_axis = "cell",
                        columns_axis = "gene",
                        name = "UMIs";
                        default = undef,
                    )
                end

                nested_test("nothing") do
                    @test_throws chomp("""
                                 missing axis: cell
                                 for: axis_vector
                                 of the daf data: destination!
                                 """) copy_matrix!(
                        source = source,
                        destination = destination,
                        rows_axis = "cell",
                        columns_axis = "gene",
                        name = "UMIs";
                        default = nothing,
                    )

                    @test add_axis!(destination, "cell", ["A", "B"]) === nothing

                    @test_throws chomp("""
                                 missing axis: gene
                                 for: axis_vector
                                 of the daf data: destination!
                                 """) copy_matrix!(
                        source = source,
                        destination = destination,
                        rows_axis = "cell",
                        columns_axis = "gene",
                        name = "UMIs";
                        default = nothing,
                    )
                end
            end
        end

        nested_test("missing") do
            @test add_axis!(destination, "cell", ["A", "B"]) === nothing
            @test add_axis!(destination, "gene", ["X", "Y", "Z"]) === nothing

            nested_test("()") do
                @test_throws chomp("""
                             missing matrix: UMIs
                             for the rows axis: cell
                             and the columns axis: gene
                             (and the other way around)
                             in the daf data: source!
                             """) copy_matrix!(
                    source = source,
                    destination = destination,
                    rows_axis = "cell",
                    columns_axis = "gene",
                    name = "UMIs",
                )
            end

            nested_test("default") do
                nested_test("undef") do
                    @test_throws chomp("""
                                 missing matrix: UMIs
                                 for the rows axis: cell
                                 and the columns axis: gene
                                 (and the other way around)
                                 in the daf data: source!
                                 """) copy_matrix!(
                        source = source,
                        destination = destination,
                        rows_axis = "cell",
                        columns_axis = "gene",
                        name = "UMIs";
                        default = undef,
                    )
                end

                nested_test("nothing") do
                    @test copy_matrix!(;
                        source = source,
                        destination = destination,
                        rows_axis = "cell",
                        columns_axis = "gene",
                        name = "UMIs",
                        default = nothing,
                    ) === nothing
                    @test !has_matrix(destination, "cell", "gene", "UMIs")
                end

                nested_test("value") do
                    @test copy_matrix!(;
                        source = source,
                        destination = destination,
                        rows_axis = "cell",
                        columns_axis = "gene",
                        name = "UMIs",
                        default = [1 2 3; 4 5 6],
                    ) === nothing
                    @test get_matrix(destination, "cell", "gene", "UMIs") == [1 2 3; 4 5 6]
                end
            end
        end

        nested_test("dense") do
            @test set_matrix!(source, "cell", "gene", "UMIs", [1 2 3; 4 5 6]) === nothing

            nested_test("existing") do
                @test add_axis!(destination, "cell", ["A", "B"]) === nothing
                @test add_axis!(destination, "gene", ["X", "Y", "Z"]) === nothing

                nested_test("()") do
                    @test copy_matrix!(;
                        source = source,
                        destination = destination,
                        rows_axis = "cell",
                        columns_axis = "gene",
                        name = "UMIs",
                    ) === nothing
                    @test get_matrix(destination, "cell", "gene", "UMIs") == [1 2 3; 4 5 6]
                end

                nested_test("default") do
                    @test copy_matrix!(;
                        source = source,
                        destination = destination,
                        rows_axis = "cell",
                        columns_axis = "gene",
                        name = "UMIs",
                        default = [2 3 4; 5 6 7],
                    ) === nothing
                    @test get_matrix(destination, "cell", "gene", "UMIs") == [1 2 3; 4 5 6]
                end

                nested_test("convert") do
                    @test copy_matrix!(;
                        source = source,
                        destination = destination,
                        rows_axis = "cell",
                        columns_axis = "gene",
                        name = "UMIs",
                        eltype = Float32,
                    ) === nothing
                    @test get_matrix(destination, "cell", "gene", "UMIs") == [1.0 2.0 3.0; 4.0 5.0 6.0]
                    @test eltype(get_matrix(destination, "cell", "gene", "UMIs")) == Float32
                    @test eltype(get_matrix(destination, "gene", "cell", "UMIs"; relayout = false)) == Float32
                end
            end

            nested_test("subset") do
                nested_test("rows") do
                    @test add_axis!(destination, "cell", ["A"]) === nothing
                    @test add_axis!(destination, "gene", ["X", "Y", "Z"]) === nothing

                    @test copy_matrix!(;
                        source = source,
                        destination = destination,
                        rows_axis = "cell",
                        columns_axis = "gene",
                        name = "UMIs",
                    ) === nothing
                    @test get_matrix(destination, "cell", "gene", "UMIs") == [1 2 3]
                end

                nested_test("columns") do
                    @test add_axis!(destination, "cell", ["A", "B"]) === nothing
                    @test add_axis!(destination, "gene", ["X", "Y"]) === nothing

                    @test copy_matrix!(;
                        source = source,
                        destination = destination,
                        rows_axis = "cell",
                        columns_axis = "gene",
                        name = "UMIs",
                    ) === nothing
                    @test get_matrix(destination, "cell", "gene", "UMIs") == [1 2; 4 5]
                end
            end

            nested_test("superset") do
                nested_test("rows") do
                    @test add_axis!(destination, "cell", ["A", "B", "C"]) === nothing
                    @test add_axis!(destination, "gene", ["X", "Y", "Z"]) === nothing

                    nested_test("()") do
                        @test_throws chomp("""
                                     missing entries in the axis: cell
                                     of the source daf data: source!
                                     which are needed for copying the matrix: UMIs
                                     to the matrix: UMIs
                                     of the axis: cell
                                     of the target daf data: destination!
                                     """) copy_matrix!(
                            source = source,
                            destination = destination,
                            rows_axis = "cell",
                            columns_axis = "gene",
                            name = "UMIs",
                        )
                    end

                    nested_test("empty") do
                        nested_test("nothing") do
                            @test_throws chomp("""
                                         missing entries in the axis: cell
                                         of the source daf data: source!
                                         which are needed for copying the matrix: UMIs
                                         to the matrix: UMIs
                                         of the axis: cell
                                         of the target daf data: destination!
                                         """) copy_matrix!(
                                source = source,
                                destination = destination,
                                rows_axis = "cell",
                                columns_axis = "gene",
                                name = "UMIs",
                                empty = nothing,
                            )
                        end

                        nested_test("value") do
                            @test copy_matrix!(;
                                source = source,
                                destination = destination,
                                rows_axis = "cell",
                                columns_axis = "gene",
                                name = "UMIs",
                                empty = -1,
                            ) === nothing
                            @test get_matrix(destination, "cell", "gene", "UMIs") == [1 2 3; 4 5 6; -1 -1 -1]
                        end

                        nested_test("zero_convert") do
                            @test copy_matrix!(;
                                source = source,
                                destination = destination,
                                rows_axis = "cell",
                                columns_axis = "gene",
                                name = "UMIs",
                                eltype = Float32,
                                empty = 0,
                            ) === nothing
                            @test get_matrix(destination, "cell", "gene", "UMIs") == [1 2 3; 4 5 6; 0 0 0]
                            @test eltype(get_matrix(destination, "cell", "gene", "UMIs")) == Float32
                        end

                        nested_test("reaxis") do
                            @test add_axis!(destination, "obs", ["C", "B", "A"]) === nothing
                            @test copy_matrix!(;
                                source = source,
                                destination = destination,
                                rows_axis = "cell",
                                columns_axis = "gene",
                                name = "UMIs",
                                rows_reaxis = "obs",
                                empty = -1,
                            ) === nothing
                            @test get_matrix(destination, "obs", "gene", "UMIs") == [-1 -1 -1; 4 5 6; 1 2 3]
                        end
                    end
                end

                nested_test("columns") do
                    @test add_axis!(destination, "cell", ["A", "B"]) === nothing
                    @test add_axis!(destination, "gene", ["W", "X", "Y", "Z"]) === nothing

                    nested_test("()") do
                        @test_throws chomp("""
                                     missing entries in the axis: gene
                                     of the source daf data: source!
                                     which are needed for copying the matrix: UMIs
                                     to the matrix: UMIs
                                     of the axis: gene
                                     of the target daf data: destination!
                                     """) copy_matrix!(
                            source = source,
                            destination = destination,
                            rows_axis = "cell",
                            columns_axis = "gene",
                            name = "UMIs",
                        )
                    end

                    nested_test("empty") do
                        nested_test("nothing") do
                            @test_throws chomp("""
                                         missing entries in the axis: gene
                                         of the source daf data: source!
                                         which are needed for copying the matrix: UMIs
                                         to the matrix: UMIs
                                         of the axis: gene
                                         of the target daf data: destination!
                                         """) copy_matrix!(
                                source = source,
                                destination = destination,
                                rows_axis = "cell",
                                columns_axis = "gene",
                                name = "UMIs",
                                empty = nothing,
                            )
                        end

                        nested_test("value") do
                            @test copy_matrix!(;
                                source = source,
                                destination = destination,
                                rows_axis = "cell",
                                columns_axis = "gene",
                                name = "UMIs",
                                empty = -1,
                            ) === nothing
                            @test get_matrix(destination, "cell", "gene", "UMIs") == [-1 1 2 3; -1 4 5 6]
                        end
                    end
                end
            end

            nested_test("disjoint") do
                nested_test("rows") do
                    @test add_axis!(destination, "cell", ["B", "C"]) === nothing
                    @test add_axis!(destination, "gene", ["X", "Y", "Z"]) === nothing

                    nested_test("()") do
                        @test_throws chomp("""
                                     disjoint entries in the axis: cell
                                     of the source daf data: source!
                                     and the axis: cell
                                     of the target daf data: destination!
                                     """) copy_matrix!(
                            source = source,
                            destination = destination,
                            rows_axis = "cell",
                            columns_axis = "gene",
                            name = "UMIs",
                        )
                    end

                    nested_test("empty") do
                        nested_test("nothing") do
                            @test_throws chomp("""
                                         disjoint entries in the axis: cell
                                         of the source daf data: source!
                                         and the axis: cell
                                         of the target daf data: destination!
                                         """) copy_matrix!(
                                source = source,
                                destination = destination,
                                rows_axis = "cell",
                                columns_axis = "gene",
                                name = "UMIs",
                                empty = nothing,
                            )
                        end

                        nested_test("value") do
                            @test_throws chomp("""
                                         disjoint entries in the axis: cell
                                         of the source daf data: source!
                                         and the axis: cell
                                         of the target daf data: destination!
                                         """) copy_matrix!(
                                source = source,
                                destination = destination,
                                rows_axis = "cell",
                                columns_axis = "gene",
                                name = "UMIs",
                                empty = nothing,
                            )
                        end
                    end
                end

                nested_test("columns") do
                    @test add_axis!(destination, "cell", ["A", "B"]) === nothing
                    @test add_axis!(destination, "gene", ["W", "X", "Y"]) === nothing

                    nested_test("()") do
                        @test_throws chomp("""
                                     disjoint entries in the axis: gene
                                     of the source daf data: source!
                                     and the axis: gene
                                     of the target daf data: destination!
                                     """) copy_matrix!(
                            source = source,
                            destination = destination,
                            rows_axis = "cell",
                            columns_axis = "gene",
                            name = "UMIs",
                        )
                    end

                    nested_test("empty") do
                        nested_test("nothing") do
                            @test_throws chomp("""
                                         disjoint entries in the axis: gene
                                         of the source daf data: source!
                                         and the axis: gene
                                         of the target daf data: destination!
                                         """) copy_matrix!(
                                source = source,
                                destination = destination,
                                rows_axis = "cell",
                                columns_axis = "gene",
                                name = "UMIs",
                                empty = nothing,
                            )
                        end

                        nested_test("value") do
                            @test_throws chomp("""
                                         disjoint entries in the axis: gene
                                         of the source daf data: source!
                                         and the axis: gene
                                         of the target daf data: destination!
                                         """) copy_matrix!(
                                source = source,
                                destination = destination,
                                rows_axis = "cell",
                                columns_axis = "gene",
                                name = "UMIs",
                                empty = nothing,
                            )
                        end
                    end
                end
            end
        end

        nested_test("sparse") do
            @test set_matrix!(source, "cell", "gene", "UMIs", sparse_matrix_csc([0 1 2; 3 4 0])) === nothing

            nested_test("existing") do
                @test add_axis!(destination, "cell", ["A", "B"]) === nothing
                @test add_axis!(destination, "gene", ["X", "Y", "Z"]) === nothing

                nested_test("()") do
                    @test copy_matrix!(;
                        source = source,
                        destination = destination,
                        rows_axis = "cell",
                        columns_axis = "gene",
                        name = "UMIs",
                    ) === nothing
                    @test get_matrix(destination, "cell", "gene", "UMIs") == [0 1 2; 3 4 0]
                    @test nnz(get_matrix(destination, "cell", "gene", "UMIs").array) == 4
                end

                nested_test("type") do
                    @test copy_matrix!(;
                        source = source,
                        destination = destination,
                        rows_axis = "cell",
                        columns_axis = "gene",
                        eltype = Float32,
                        name = "UMIs",
                    ) === nothing
                    @test get_matrix(destination, "cell", "gene", "UMIs") == [0 1 2; 3 4 0]
                    @test nnz(get_matrix(destination, "cell", "gene", "UMIs").array) == 4
                end

                nested_test("default") do
                    @test copy_matrix!(;
                        source = source,
                        destination = destination,
                        rows_axis = "cell",
                        columns_axis = "gene",
                        name = "UMIs",
                        default = [2 3 4; 5 6 7],
                    ) === nothing
                    @test get_matrix(destination, "cell", "gene", "UMIs") == [0 1 2; 3 4 0]
                    @test nnz(get_matrix(destination, "cell", "gene", "UMIs").array) == 4
                end
            end

            nested_test("subset") do
                nested_test("rows") do
                    @test add_axis!(destination, "cell", ["A"]) === nothing
                    @test add_axis!(destination, "gene", ["X", "Y", "Z"]) === nothing

                    @test copy_matrix!(;
                        source = source,
                        destination = destination,
                        rows_axis = "cell",
                        columns_axis = "gene",
                        name = "UMIs",
                    ) === nothing
                    @test get_matrix(destination, "cell", "gene", "UMIs") == [0 1 2]
                    @test nnz(get_matrix(destination, "cell", "gene", "UMIs").array) == 2
                end

                nested_test("columns") do
                    @test add_axis!(destination, "cell", ["A", "B"]) === nothing
                    @test add_axis!(destination, "gene", ["X", "Y"]) === nothing

                    @test copy_matrix!(;
                        source = source,
                        destination = destination,
                        rows_axis = "cell",
                        columns_axis = "gene",
                        name = "UMIs",
                    ) === nothing
                    @test get_matrix(destination, "cell", "gene", "UMIs") == [0 1; 3 4]
                    @test nnz(get_matrix(destination, "cell", "gene", "UMIs").array) == 3
                end
            end

            nested_test("superset") do
                nested_test("rows") do
                    @test add_axis!(destination, "cell", ["A", "B", "C"]) === nothing
                    @test add_axis!(destination, "gene", ["X", "Y", "Z"]) === nothing

                    nested_test("()") do
                        @test_throws chomp("""
                                     missing entries in the axis: cell
                                     of the source daf data: source!
                                     which are needed for copying the matrix: UMIs
                                     to the matrix: UMIs
                                     of the axis: cell
                                     of the target daf data: destination!
                                     """) copy_matrix!(
                            source = source,
                            destination = destination,
                            rows_axis = "cell",
                            columns_axis = "gene",
                            name = "UMIs",
                        )
                    end

                    nested_test("empty") do
                        nested_test("nothing") do
                            @test_throws chomp("""
                                         missing entries in the axis: cell
                                         of the source daf data: source!
                                         which are needed for copying the matrix: UMIs
                                         to the matrix: UMIs
                                         of the axis: cell
                                         of the target daf data: destination!
                                         """) copy_matrix!(
                                source = source,
                                destination = destination,
                                rows_axis = "cell",
                                columns_axis = "gene",
                                name = "UMIs",
                                empty = nothing,
                            )
                        end

                        nested_test("!zero") do
                            @test copy_matrix!(;
                                source = source,
                                destination = destination,
                                rows_axis = "cell",
                                columns_axis = "gene",
                                name = "UMIs",
                                empty = -1,
                            ) === nothing
                            @test get_matrix(destination, "cell", "gene", "UMIs") == [0 1 2; 3 4 0; -1 -1 -1]
                            @test nnz(get_matrix(destination, "cell", "gene", "UMIs").array) == 7
                        end

                        nested_test("zero") do
                            @test copy_matrix!(;
                                source = source,
                                destination = destination,
                                rows_axis = "cell",
                                columns_axis = "gene",
                                name = "UMIs",
                                empty = 0,
                            ) === nothing
                            @test get_matrix(destination, "cell", "gene", "UMIs") == [0 1 2; 3 4 0; 0 0 0]
                            @test nnz(get_matrix(destination, "cell", "gene", "UMIs").array) == 4
                        end

                        nested_test("convert") do
                            @test copy_matrix!(;
                                source = source,
                                destination = destination,
                                rows_axis = "cell",
                                columns_axis = "gene",
                                name = "UMIs",
                                eltype = Float32,
                                empty = 0,
                            ) === nothing
                            @test get_matrix(destination, "cell", "gene", "UMIs") == [0 1 2; 3 4 0; 0 0 0]
                            @test eltype(get_matrix(destination, "cell", "gene", "UMIs")) == Float32
                        end
                    end
                end

                nested_test("columns") do
                    @test add_axis!(destination, "cell", ["A", "B"]) === nothing
                    @test add_axis!(destination, "gene", ["W", "X", "Y", "Z"]) === nothing

                    nested_test("()") do
                        @test_throws chomp("""
                                     missing entries in the axis: gene
                                     of the source daf data: source!
                                     which are needed for copying the matrix: UMIs
                                     to the matrix: UMIs
                                     of the axis: gene
                                     of the target daf data: destination!
                                     """) copy_matrix!(
                            source = source,
                            destination = destination,
                            rows_axis = "cell",
                            columns_axis = "gene",
                            name = "UMIs",
                        )
                    end

                    nested_test("empty") do
                        nested_test("nothing") do
                            @test_throws chomp("""
                                         missing entries in the axis: gene
                                         of the source daf data: source!
                                         which are needed for copying the matrix: UMIs
                                         to the matrix: UMIs
                                         of the axis: gene
                                         of the target daf data: destination!
                                         """) copy_matrix!(
                                source = source,
                                destination = destination,
                                rows_axis = "cell",
                                columns_axis = "gene",
                                name = "UMIs",
                                empty = nothing,
                            )
                        end

                        nested_test("!zero") do
                            @test copy_matrix!(;
                                source = source,
                                destination = destination,
                                rows_axis = "cell",
                                columns_axis = "gene",
                                name = "UMIs",
                                empty = -1,
                            ) === nothing
                            @test get_matrix(destination, "cell", "gene", "UMIs") == [-1 0 1 2; -1 3 4 0]
                            @test nnz(get_matrix(destination, "cell", "gene", "UMIs").array) == 6
                        end

                        nested_test("zero") do
                            @test copy_matrix!(;
                                source = source,
                                destination = destination,
                                rows_axis = "cell",
                                columns_axis = "gene",
                                name = "UMIs",
                                empty = 0,
                            ) === nothing
                            @test get_matrix(destination, "cell", "gene", "UMIs") == [0 0 1 2; 0 3 4 0]
                            @test nnz(get_matrix(destination, "cell", "gene", "UMIs").array) == 4
                        end
                    end
                end
            end

            nested_test("disjoint") do
                nested_test("rows") do
                    @test add_axis!(destination, "cell", ["B", "C"]) === nothing
                    @test add_axis!(destination, "gene", ["X", "Y", "Z"]) === nothing

                    nested_test("()") do
                        @test_throws chomp("""
                                     disjoint entries in the axis: cell
                                     of the source daf data: source!
                                     and the axis: cell
                                     of the target daf data: destination!
                                     """) copy_matrix!(
                            source = source,
                            destination = destination,
                            rows_axis = "cell",
                            columns_axis = "gene",
                            name = "UMIs",
                        )
                    end

                    nested_test("empty") do
                        nested_test("nothing") do
                            @test_throws chomp("""
                                         disjoint entries in the axis: cell
                                         of the source daf data: source!
                                         and the axis: cell
                                         of the target daf data: destination!
                                         """) copy_matrix!(
                                source = source,
                                destination = destination,
                                rows_axis = "cell",
                                columns_axis = "gene",
                                name = "UMIs",
                                empty = nothing,
                            )
                        end

                        nested_test("value") do
                            @test_throws chomp("""
                                         disjoint entries in the axis: cell
                                         of the source daf data: source!
                                         and the axis: cell
                                         of the target daf data: destination!
                                         """) copy_matrix!(
                                source = source,
                                destination = destination,
                                rows_axis = "cell",
                                columns_axis = "gene",
                                name = "UMIs",
                                empty = nothing,
                            )
                        end
                    end
                end

                nested_test("columns") do
                    @test add_axis!(destination, "cell", ["A", "B"]) === nothing
                    @test add_axis!(destination, "gene", ["W", "X", "Y"]) === nothing

                    nested_test("()") do
                        @test_throws chomp("""
                                     disjoint entries in the axis: gene
                                     of the source daf data: source!
                                     and the axis: gene
                                     of the target daf data: destination!
                                     """) copy_matrix!(
                            source = source,
                            destination = destination,
                            rows_axis = "cell",
                            columns_axis = "gene",
                            name = "UMIs",
                        )
                    end

                    nested_test("empty") do
                        nested_test("nothing") do
                            @test_throws chomp("""
                                         disjoint entries in the axis: gene
                                         of the source daf data: source!
                                         and the axis: gene
                                         of the target daf data: destination!
                                         """) copy_matrix!(
                                source = source,
                                destination = destination,
                                rows_axis = "cell",
                                columns_axis = "gene",
                                name = "UMIs",
                                empty = nothing,
                            )
                        end

                        nested_test("value") do
                            @test_throws chomp("""
                                         disjoint entries in the axis: gene
                                         of the source daf data: source!
                                         and the axis: gene
                                         of the target daf data: destination!
                                         """) copy_matrix!(
                                source = source,
                                destination = destination,
                                rows_axis = "cell",
                                columns_axis = "gene",
                                name = "UMIs",
                                empty = nothing,
                            )
                        end
                    end
                end
            end
        end
    end

    # Identical axes are verified by comparing their entries in order, without building a set of each.
    nested_test("verify_identical_axes") do
        cell_names = ["c$(index)" for index in 1:100_000]
        @test add_axis!(source, "cell", cell_names) === nothing
        @test add_axis!(destination, "cell", copy(cell_names)) === nothing
        function verify(; allow_missing)
            return DataAxesFormats.Copies.verify_axis(;
                destination,
                destination_axis = "cell",
                source,
                source_axis = "cell",
                allow_missing,
                what_for = nothing,
            )
        end
        @test verify(; allow_missing = false).kind == :same
        @test @allocated(verify(; allow_missing = false)) < 100_000
    end

    # A tensor copy verifies the axes once for all its matrices.
    nested_test("subset_tensor_copies") do
        cell_names = ["c$(index)" for index in 1:100_000]
        add_axis!(source, "cell", cell_names)
        add_axis!(destination, "cell", cell_names[1:2:end])
        for daf in (source, destination)
            add_axis!(daf, "gene", ["g1", "g2"])
            add_axis!(daf, "batch", ["b$(index)" for index in 1:10])
        end
        for index in 1:10
            umis = Float32.(hcat(1:100_000, 1:100_000)) .* index
            set_matrix!(source, "cell", "gene", "b$(index)_UMIs", umis; relayout = false)
        end
        function copy_umis()::Nothing
            return copy_tensor!(;
                destination,
                source,
                main_axis = "batch",
                rows_axis = "cell",
                columns_axis = "gene",
                name = "UMIs",
                relayout = false,
                overwrite = true,
            )
        end
        copy_umis()
        @test get_matrix(destination, "cell", "gene", "b3_UMIs") == Float32.(hcat(1:2:100_000, 1:2:100_000)) .* 3
        @test @allocated(copy_umis()) < 7_000_000
    end

    # Given the relations of the axes, a copy between an axis and its subset doesn't look up the entry names.
    nested_test("subset_copies") do
        cell_names = ["c$(index)" for index in 1:100_000]
        add_axis!(source, "gene", ["g1", "g2"])
        add_axis!(destination, "gene", ["g1", "g2"])

        function verify(axis::AbstractString)
            return DataAxesFormats.Copies.verify_axis(;
                destination,
                destination_axis = axis,
                source,
                source_axis = axis,
                allow_missing = false,
                what_for = nothing,
            )
        end

        function measure_copies()::Tuple{Int, Int}
            n_cells = axis_length(source, "cell")
            set_vector!(source, "cell", "value", Float32.(1:n_cells))
            set_matrix!(source, "cell", "gene", "UMIs", Float32.(hcat(1:n_cells, 1:n_cells)); relayout = false)
            cells_relation = verify("cell")
            genes_relation = verify("gene")
            function copy_value()::Nothing
                return copy_vector!(;
                    destination,
                    source,
                    axis = "cell",
                    name = "value",
                    empty = 0,
                    overwrite = true,
                    relation = cells_relation,
                )
            end
            function copy_umis()::Nothing
                return copy_matrix!(;
                    destination,
                    source,
                    rows_axis = "cell",
                    columns_axis = "gene",
                    name = "UMIs",
                    empty = 0,
                    relayout = false,
                    overwrite = true,
                    rows_relation = cells_relation,
                    columns_relation = genes_relation,
                )
            end
            copy_value()
            copy_umis()
            return (@allocated(copy_value()), @allocated(copy_umis()))
        end

        nested_test("destination_is_subset") do
            add_axis!(source, "cell", cell_names)
            add_axis!(destination, "cell", cell_names[1:2:end])
            n_vector_bytes, n_matrix_bytes = measure_copies()
            @test get_vector(destination, "cell", "value") == Float32.(1:2:100_000)
            @test get_matrix(destination, "cell", "gene", "UMIs") == Float32.(hcat(1:2:100_000, 1:2:100_000))
            @test n_vector_bytes < 1_000_000
            @test n_matrix_bytes < 600_000
        end

        nested_test("source_is_subset") do
            add_axis!(source, "cell", cell_names[1:2:end])
            add_axis!(destination, "cell", cell_names)
            n_vector_bytes, n_matrix_bytes = measure_copies()
            expected = zeros(Float32, 100_000)
            expected[1:2:end] .= 1:50_000
            @test get_vector(destination, "cell", "value") == expected
            @test get_matrix(destination, "cell", "gene", "UMIs") == hcat(expected, expected)
            @test n_vector_bytes < 1_000_000
            @test n_matrix_bytes < 1_500_000
        end
    end

    # A packed destination is written in turn, so it holds at most its window of columns, even when its first column has
    # no source column.
    nested_test("packed_superset") do
        mktempdir() do path
            n_genes = 4096
            n_cells = 200
            gene_names = ["g$(index)" for index in 1:n_genes]
            @test add_axis!(source, "gene", gene_names) === nothing
            @test add_axis!(source, "cell", ["c$(index)" for index in 2:n_cells]) === nothing
            umis = Float32.(reshape(1:(n_genes * (n_cells - 1)), n_genes, n_cells - 1))
            @test set_matrix!(source, "gene", "cell", "UMIs", umis; relayout = false) === nothing
            packed = FilesDaf(path, "w+"; name = "packed!", packed = true)
            @test add_axis!(packed, "gene", gene_names) === nothing
            @test add_axis!(packed, "cell", ["c$(index)" for index in 1:n_cells]) === nothing
            DataAxesFormats.PackedFormat.MAX_HELD_SHARD_BLOCKS[] = 0
            @test copy_matrix!(;
                source,
                destination = packed,
                rows_axis = "gene",
                columns_axis = "cell",
                name = "UMIs",
                empty = -1,
                relayout = false,
            ) === nothing
            @test DataAxesFormats.PackedFormat.MAX_HELD_SHARD_BLOCKS[] <= 2 * Threads.nthreads()
            @test get_matrix(packed, "gene", "cell", "UMIs"; relayout = false) == hcat(fill(Float32(-1), n_genes), umis)
            return nothing
        end
    end

    # Copying a packed source to a subset of its axis reads the source at entries in different chunks.
    nested_test("packed_subset") do
        mktempdir() do path
            n_cells = 3 * 2048
            cell_names = ["c$(index)" for index in 1:n_cells]
            packed = FilesDaf(path, "w+"; name = "packed!", packed = true)
            @test add_axis!(packed, "cell", cell_names) === nothing
            @test add_axis!(packed, "gene", ["g1", "g2"]) === nothing
            @test set_vector!(packed, "cell", "value", Float32.(1:n_cells)) === nothing
            umis = Float32.(hcat(1:n_cells, 1:n_cells))
            @test set_matrix!(packed, "cell", "gene", "UMIs", umis; relayout = false) === nothing
            @test add_axis!(destination, "cell", cell_names[[1, n_cells]]) === nothing

            nested_test("vector") do
                @test copy_vector!(; source = packed, destination, axis = "cell", name = "value") === nothing
                @test get_vector(destination, "cell", "value") == Float32[1, n_cells]
            end

            nested_test("matrix") do
                function copy_umis()::Nothing
                    return copy_matrix!(;
                        source = packed,
                        destination,
                        rows_axis = "cell",
                        columns_axis = "gene",
                        name = "UMIs",
                        relayout = false,
                    )
                end

                nested_test("rows") do
                    @test add_axis!(destination, "gene", ["g1", "g2"]) === nothing
                    @test copy_umis() === nothing
                    @test get_matrix(destination, "cell", "gene", "UMIs"; relayout = false) ==
                          Float32[1 1; n_cells n_cells]
                end

                nested_test("rows_and_columns") do
                    @test add_axis!(destination, "gene", ["g2"]) === nothing
                    @test copy_umis() === nothing
                    @test get_matrix(destination, "cell", "gene", "UMIs"; relayout = false) ==
                          reshape(Float32[1, n_cells], 2, 1)
                end
            end

            return nothing
        end
    end

    # A sparse matrix copied to a subset of its columns is streamed: its columns are read by the column readers and
    # written one at a time, instead of first gathering all of them in memory.
    nested_test("sparse_columns_subset") do
        n_genes = 1000
        n_cells = 2000
        gene_names = ["g$(index)" for index in 1:n_genes]
        cell_names = ["c$(index)" for index in 1:n_cells]
        gene_index_per_stored = Int[]
        cell_index_per_stored = Int[]
        for cell_index in 1:n_cells
            for gene_index in 1:n_genes
                if (gene_index + cell_index) % 10 == 0
                    push!(gene_index_per_stored, gene_index)
                    push!(cell_index_per_stored, cell_index)
                end
            end
        end
        umis = sparse(
            gene_index_per_stored,
            cell_index_per_stored,
            Float32.(gene_index_per_stored .+ cell_index_per_stored),
            n_genes,
            n_cells,
        )
        subset_cell_indices = collect(2:2:n_cells)
        expected = umis[:, subset_cell_indices]

        mktempdir() do path
            function new_daf(
                kind::AbstractString,
                name::AbstractString,
                cells::AbstractVector{<:AbstractString},
            )::DafWriter
                daf = if kind == "memory"
                    MemoryDaf(; name)
                else
                    FilesDaf(joinpath(path, name), "w+"; name, packed = kind == "packed")
                end
                add_axis!(daf, "gene", gene_names)
                add_axis!(daf, "cell", cells)
                return daf
            end

            function copy_umis(from::DafReader, into::DafWriter)::Nothing
                return copy_matrix!(;
                    source = from,
                    destination = into,
                    rows_axis = "gene",
                    columns_axis = "cell",
                    name = "UMIs",
                    relayout = false,
                    overwrite = true,
                )
            end

            for source_kind in ("memory", "flat", "packed")
                nested_test(source_kind) do
                    from = new_daf(source_kind, "source.$(source_kind)", cell_names)
                    set_matrix!(from, "gene", "cell", "UMIs", umis; relayout = false)
                    for destination_kind in ("memory", "flat", "packed")
                        nested_test(destination_kind) do
                            into = new_daf(
                                destination_kind,
                                "destination.$(source_kind).$(destination_kind)",
                                cell_names[subset_cell_indices],
                            )
                            @test copy_umis(from, into) === nothing
                            copied = get_matrix(into, "gene", "cell", "UMIs"; relayout = false).array
                            @test issparse(copied)
                            @test SparseArrays.indtype(copied) == Int
                            @test copied == expected
                            if source_kind == "flat" && destination_kind == "flat"
                                # The second copy overwrites the first, so it is the third that compiles nothing. The
                                # stored values of the subset take 1.2 MB, which gathering them would allocate.
                                copy_umis(from, into)
                                n_bytes = @allocated copy_umis(from, into)
                                @test n_bytes < 1_000_000
                            end
                        end
                    end
                end
            end
            return nothing
        end
    end

    # A copy keeps the packing of each source property, unless `packed` overrides it. A value filled from the `default`
    # gets the packing default of the destination. With a 1 KB threshold, the 512 cells (2 KB) and the 300 genes
    # (1.2 KB) of a column of either layout clear it.
    nested_test("packed_of_source") do
        saved_target = DAF_PACKED_TARGET_CHUNK_KB
        try
            DataAxesFormats.PackedFormat.DAF_PACKED_TARGET_CHUNK_KB = 1
            mktempdir() do path
                n_cells = 512
                n_genes = 300
                cell_names = ["c$(index)" for index in 1:n_cells]
                gene_names = ["g$(index)" for index in 1:n_genes]
                mixed = FilesDaf("$(path)/mixed", "w+"; name = "mixed!", packed = true)
                @test add_axis!(mixed, "cell", cell_names) === nothing
                @test add_axis!(mixed, "gene", gene_names) === nothing
                @test set_vector!(mixed, "cell", "packed_value", Float32.(1:n_cells)) === nothing
                @test set_vector!(mixed, "cell", "flat_value", Float32.(1:n_cells); packed = false) === nothing
                umis = Float32.(reshape(1:(n_cells * n_genes), n_cells, n_genes))
                @test set_matrix!(mixed, "cell", "gene", "packed_UMIs", umis; relayout = false) === nothing
                @test set_matrix!(mixed, "cell", "gene", "flat_UMIs", umis; relayout = false, packed = false) ===
                      nothing
                flat = FilesDaf("$(path)/flat", "w+"; name = "flat!")
                @test add_axis!(flat, "cell", cell_names) === nothing
                @test add_axis!(flat, "gene", gene_names) === nothing

                function copy_value(name::AbstractString; packed::Maybe{Bool} = nothing)::Nothing
                    return copy_vector!(; source = mixed, destination = flat, axis = "cell", name, packed)
                end

                function copy_umis(name::AbstractString; packed::Maybe{Bool} = nothing)::Nothing
                    return copy_matrix!(;
                        source = mixed,
                        destination = flat,
                        rows_axis = "cell",
                        columns_axis = "gene",
                        name,
                        relayout = false,
                        packed,
                    )
                end

                nested_test("kept") do
                    @test copy_value("packed_value") === nothing
                    @test copy_value("flat_value") === nothing
                    @test copy_umis("packed_UMIs") === nothing
                    @test copy_umis("flat_UMIs") === nothing
                    @test vector_metadata(flat, "cell", "packed_value").is_packed
                    @test !vector_metadata(flat, "cell", "flat_value").is_packed
                    @test matrix_metadata(flat, "cell", "gene", "packed_UMIs").is_packed
                    @test !matrix_metadata(flat, "cell", "gene", "flat_UMIs").is_packed
                    @test get_vector(flat, "cell", "packed_value") == Float32.(1:n_cells)
                    @test get_matrix(flat, "cell", "gene", "packed_UMIs"; relayout = false) == umis
                end

                nested_test("overridden") do
                    @test copy_value("packed_value"; packed = false) === nothing
                    @test copy_umis("flat_UMIs"; packed = true) === nothing
                    @test !vector_metadata(flat, "cell", "packed_value").is_packed
                    @test matrix_metadata(flat, "cell", "gene", "flat_UMIs").is_packed
                end

                nested_test("default") do
                    @test copy_vector!(;
                        source = mixed,
                        destination = flat,
                        axis = "cell",
                        name = "missing",
                        default = Float32(1),
                    ) === nothing
                    @test !vector_metadata(flat, "cell", "missing").is_packed
                end

                nested_test("all") do
                    @test copy_all!(; source = mixed, destination = flat) === nothing
                    @test vector_metadata(flat, "cell", "packed_value").is_packed
                    @test !vector_metadata(flat, "cell", "flat_value").is_packed
                    @test matrix_metadata(flat, "cell", "gene", "packed_UMIs").is_packed
                    @test matrix_metadata(flat, "gene", "cell", "packed_UMIs").is_packed
                    @test !matrix_metadata(flat, "cell", "gene", "flat_UMIs").is_packed
                    @test !matrix_metadata(flat, "gene", "cell", "flat_UMIs").is_packed
                end

                return nothing
            end
        finally
            DataAxesFormats.PackedFormat.DAF_PACKED_TARGET_CHUNK_KB = saved_target
        end
    end

    # An axis with the same entries in another order is a permutation, so each value is copied to its entry.
    nested_test("permuted_axis") do
        @test add_axis!(source, "cell", ["A", "B", "C"]) === nothing
        @test add_axis!(source, "gene", ["X", "Y"]) === nothing
        @test set_vector!(source, "cell", "age", [1, 2, 3]) === nothing
        @test set_matrix!(source, "cell", "gene", "UMIs", [1 10; 2 20; 3 30]) === nothing
        @test add_axis!(destination, "cell", ["C", "A", "B"]) === nothing
        @test add_axis!(destination, "gene", ["X", "Y"]) === nothing

        nested_test("vector") do
            @test copy_vector!(; source, destination, axis = "cell", name = "age") === nothing
            @test get_vector(destination, "cell", "age") == [3, 1, 2]
        end

        nested_test("matrix") do
            @test copy_matrix!(; source, destination, rows_axis = "cell", columns_axis = "gene", name = "UMIs") ===
                  nothing
            @test get_matrix(destination, "cell", "gene", "UMIs") == [3 30; 1 10; 2 20]
        end
    end

    # The source's entries are in another order than in the destination, which also has entries the source lacks.
    nested_test("shuffled_superset") do
        @test add_axis!(source, "cell", ["A", "B"]) === nothing
        @test add_axis!(source, "gene", ["X", "Y", "Z"]) === nothing
        @test add_axis!(destination, "cell", ["C", "B", "A"]) === nothing
        @test add_axis!(destination, "gene", ["Z", "X", "Y", "W"]) === nothing

        nested_test("dense") do
            @test set_matrix!(source, "cell", "gene", "UMIs", [1 2 3; 4 5 6]) === nothing
            @test copy_matrix!(;
                source,
                destination,
                rows_axis = "cell",
                columns_axis = "gene",
                name = "UMIs",
                empty = 0,
            ) === nothing
            @test get_matrix(destination, "cell", "gene", "UMIs") == [0 0 0 0; 6 4 5 0; 3 1 2 0]
        end

        nested_test("sparse") do
            @test set_matrix!(source, "cell", "gene", "UMIs", sparse([1 0 3; 0 5 6])) === nothing
            @test copy_matrix!(;
                source,
                destination,
                rows_axis = "cell",
                columns_axis = "gene",
                name = "UMIs",
                empty = 0,
            ) === nothing
            @test get_matrix(destination, "cell", "gene", "UMIs") == [0 0 0 0; 6 0 5 0; 3 1 0 0]
        end
    end

    # Numbers become text through `string`, and text becomes numbers through `parse`.
    nested_test("text_conversion") do
        @test add_axis!(source, "cell", ["A", "B"]) === nothing
        @test add_axis!(source, "gene", ["X", "Y"]) === nothing
        @test add_axis!(destination, "cell", ["A", "B"]) === nothing
        @test add_axis!(destination, "gene", ["X", "Y"]) === nothing

        nested_test("matrix_to_text") do
            @test set_matrix!(source, "cell", "gene", "UMIs", [1 2; 3 4]) === nothing
            @test copy_matrix!(;
                source,
                destination,
                rows_axis = "cell",
                columns_axis = "gene",
                name = "UMIs",
                eltype = String,
            ) === nothing
            @test get_matrix(destination, "cell", "gene", "UMIs") == ["1" "2"; "3" "4"]
        end

        nested_test("vector_from_text") do
            @test set_vector!(source, "cell", "age", ["1", "2"]) === nothing
            @test copy_vector!(; source, destination, axis = "cell", name = "age", eltype = Int64) === nothing
            @test get_vector(destination, "cell", "age") == [1, 2]
            @test eltype(get_vector(destination, "cell", "age")) == Int64
        end

        nested_test("matrix_from_text") do
            @test set_matrix!(source, "cell", "gene", "level", ["0.5" "1"; "1.5" "2"]) === nothing
            @test copy_matrix!(;
                source,
                destination,
                rows_axis = "cell",
                columns_axis = "gene",
                name = "level",
                eltype = Float32,
            ) === nothing
            @test get_matrix(destination, "cell", "gene", "level") == Float32[0.5 1; 1.5 2]
            @test eltype(get_matrix(destination, "cell", "gene", "level")) == Float32
        end
    end

    nested_test("tensor") do
        @test add_axis!(source, "cell", ["A", "B"]) === nothing
        @test add_axis!(source, "gene", ["X", "Y", "Z"]) === nothing
        @test set_matrix!(source, "gene", "cell", "U_is_high", [true false; false true; true false]) == nothing

        nested_test("()") do
            @test add_axis!(destination, "cell", ["A", "B"]) === nothing
            @test add_axis!(destination, "gene", ["X", "Y", "Z"]) === nothing
            @test add_axis!(destination, "batch", ["U", "V"]) === nothing
            copy_tensor!(;
                source = source,
                destination = destination,
                main_axis = "batch",
                rows_axis = "gene",
                columns_axis = "cell",
                name = "is_high",
                empty = false,
            )

            @test all(.!(get_matrix(destination, "cell", "gene", "V_is_high")))
        end

        nested_test("all") do
            @test add_axis!(source, "batch", ["U", "V"]) === nothing
            copy_all!(;
                source = source,
                destination = destination,
                empty = Dict(("batch", "cell", "gene", "is_high") => false),
            )

            @test all(.!(get_matrix(destination, "cell", "gene", "V_is_high")))
        end

        nested_test("all_stored") do
            @test add_axis!(source, "batch", ["U", "V"]) === nothing
            @test set_matrix!(source, "gene", "cell", "V_is_high", [false true; true false; false true]) == nothing

            nested_test("relayout") do
                copy_all!(; source, destination)
                @test get_matrix(destination, "gene", "cell", "U_is_high") == [true false; false true; true false]
                @test get_matrix(destination, "gene", "cell", "V_is_high") == [false true; true false; false true]
            end

            nested_test("!relayout") do
                copy_all!(; source, destination, relayout = false)
                @test get_matrix(destination, "gene", "cell", "U_is_high"; relayout = false) ==
                      [true false; false true; true false]
                @test get_matrix(destination, "gene", "cell", "V_is_high"; relayout = false) ==
                      [false true; true false; false true]
            end
        end
    end

    nested_test("all") do
        nested_test("empty") do
            @test set_scalar!(source, "version", "1.0") === nothing
            @test add_axis!(source, "cell", ["A"]) === nothing
            @test add_axis!(source, "gene", ["W", "X"]) === nothing
            @test set_vector!(source, "cell", "age", [1.0]) === nothing
            @test set_matrix!(source, "cell", "gene", "UMIs", [1 2]) === nothing

            copy_all!(; source = source, destination = destination)

            @test get_scalar(destination, "version") == "1.0"
            @test axis_vector(destination, "cell") == ["A"]
            @test get_vector(destination, "cell", "age") == [1.0]
            @test get_matrix(destination, "cell", "gene", "UMIs") == [1 2]
        end

        nested_test("subset") do
            @test add_axis!(destination, "cell", ["A", "B"]) === nothing
            @test add_axis!(destination, "gene", ["W", "X", "Z"]) === nothing

            @test set_scalar!(source, "version", "1.5") === nothing
            @test add_axis!(source, "cell", ["A"]) === nothing
            @test add_axis!(source, "gene", ["W", "X"]) === nothing
            @test set_vector!(source, "cell", "age", [1.0]) === nothing
            @test set_matrix!(source, "cell", "gene", "UMIs", [1 2]) === nothing

            copy_all!(;
                source = source,
                destination = destination,
                empty = [("cell", "age") => 0.0, ("gene", "cell", "UMIs") => 0],
                types = (; version = Float32),
            )

            @test get_scalar(destination, "version") == 1.5
            @test get_vector(destination, "cell", "age") == [1.0, 0.0]
            @test get_matrix(destination, "cell", "gene", "UMIs") == [1 2 0; 0 0 0]
        end
    end

    # One axis of the source is a subset of the destination's, and the other a superset of it.
    nested_test("mixed_relations") do
        values = [1 2 3; 4 5 6]
        for (source_cells, source_genes, destination_cells, destination_genes, expected) in (
            (["A", "B"], ["X", "Y", "Z"], ["A", "B", "C"], ["Y", "Z"], [2 3; 5 6; 0 0]),
            (["A", "B"], ["X", "Y", "Z"], ["B"], ["W", "X", "Y", "Z"], [0 4 5 6]),
        )
            mixed_source = MemoryDaf(; name = "mixed_source!")
            add_axis!(mixed_source, "cell", source_cells)
            add_axis!(mixed_source, "gene", source_genes)
            set_matrix!(mixed_source, "cell", "gene", "UMIs", values; relayout = false)
            mixed_destination = MemoryDaf(; name = "mixed_destination!")
            add_axis!(mixed_destination, "cell", destination_cells)
            add_axis!(mixed_destination, "gene", destination_genes)
            copy_matrix!(;
                destination = mixed_destination,
                source = mixed_source,
                rows_axis = "cell",
                columns_axis = "gene",
                name = "UMIs",
                empty = 0,
                relayout = false,
            )
            @test get_matrix(mixed_destination, "cell", "gene", "UMIs") == expected
        end
    end

    nested_test("string_superset") do
        string_source = MemoryDaf(; name = "string_source!")
        add_axis!(string_source, "cell", ["A", "B"])
        add_axis!(string_source, "gene", ["X", "Y"])
        set_matrix!(string_source, "cell", "gene", "tag", ["a" "b"; "c" "d"]; relayout = false)
        for is_copy_all in (false, true)
            string_destination = MemoryDaf(; name = "string_destination!")
            add_axis!(string_destination, "cell", ["A", "B", "C"])
            add_axis!(string_destination, "gene", ["X", "Y"])
            if is_copy_all
                copy_all!(;
                    destination = string_destination,
                    source = string_source,
                    empty = [("cell", "gene", "tag") => ""],
                    relayout = false,
                )
            else
                copy_matrix!(;
                    destination = string_destination,
                    source = string_source,
                    rows_axis = "cell",
                    columns_axis = "gene",
                    name = "tag",
                    empty = "",
                    relayout = false,
                )
            end
            @test get_matrix(string_destination, "cell", "gene", "tag") == ["a" "b"; "c" "d"; "" ""]
        end
    end
end
