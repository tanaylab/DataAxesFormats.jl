nested_test("chains") do
    first = MemoryDaf(; name = "first!")
    second = MemoryDaf(; name = "second!")

    nested_test("direct_base_writes") do
        chain = chain_reader([first, second]; name = "chain!")
        add_axis!(first, "cell", ["A", "B"])
        add_axis!(first, "gene", ["X", "Y", "Z"])
        set_scalar!(second, "version", 1)
        set_vector!(first, "cell", "age", [1, 2])
        set_matrix!(first, "cell", "gene", "UMIs", [1 2 3; 4 5 6])

        @test get_scalar(chain, "version") == 1
        @test get_vector(chain, "cell", "age") == [1, 2]
        @test get_matrix(chain, "cell", "gene", "UMIs") == [1 2 3; 4 5 6]
        @test get_matrix(chain, "gene", "cell", "UMIs") == [1 4; 2 5; 3 6]
        @test vectors_set(chain, "cell") == Set(["age"])
        @test matrices_set(chain, "gene", "cell"; relayout = true) == Set(["UMIs"])
        @test get_query(chain, "@ cell : age >> Sum") == 3
        ages = get_query(chain, "@ cell : age")
        @test get_query(chain, "@ cell : age") === ages

        set_scalar!(second, "version", 2; overwrite = true)
        set_vector!(first, "cell", "age", [3, 4]; overwrite = true)
        set_vector!(first, "cell", "batch", [1, 1])
        set_matrix!(first, "cell", "gene", "UMIs", [0 2 3; 4 5 6]; overwrite = true)
        set_matrix!(first, "gene", "cell", "fraction", [0.5 0.5; 0.5 0.5; 0.0 0.0])

        @test get_scalar(chain, "version") == 2
        @test get_vector(chain, "cell", "age") == [3, 4]
        @test get_matrix(chain, "cell", "gene", "UMIs") == [0 2 3; 4 5 6]
        @test get_matrix(chain, "gene", "cell", "UMIs") == [0 4; 2 5; 3 6]
        @test vectors_set(chain, "cell") == Set(["age", "batch"])
        @test matrices_set(chain, "gene", "cell"; relayout = true) == Set(["UMIs", "fraction"])
        @test get_query(chain, "@ cell : age >> Sum"; cache = false) == 7
        @test get_query(chain, "@ cell : age >> Sum") == 7
        return nothing
    end

    nested_test("string_fill") do
        add_axis!(first, "cell", ["A", "B"])
        add_axis!(first, "gene", ["X", "Y"])
        chain = chain_writer([first, second]; name = "chain!")
        set_matrix!(chain, "cell", "gene", "tag", "x"; relayout = false)
        @test get_matrix(chain, "cell", "gene", "tag") == ["x" "x"; "x" "x"]
    end

    nested_test("empty") do
        nested_test("name") do
            nested_test("reader") do
                @test_throws "empty chain: chain!" chain_reader(Vector{DafReader}(); name = "chain!")
            end

            nested_test("writer") do
                @test_throws "empty chain: chain!" chain_writer(Vector{DafWriter}(); name = "chain!")
            end
        end

        nested_test("!name") do
            nested_test("reader") do
                @test_throws "empty chain" chain_reader(Vector{DafReader}())
            end

            nested_test("writer") do
                @test_throws "empty chain" chain_writer(Vector{DafWriter}())
            end
        end
    end

    nested_test("one") do
        nested_test("reader") do
            read_first = read_only(first)
            read_chain = chain_reader([read_first])
            @test read_chain === read_first
            @test complete_path(read_first) === nothing
            @test complete_path(read_chain) === nothing
        end

        nested_test("writer") do
            write_chain = chain_writer([first])
            @test write_chain === first
        end
    end

    nested_test("two") do
        @test_throws chomp("""
                     read-only final data: second!.read_only
                     in write chain: chain!
                     """) chain_writer([first, read_only(second)]; name = "chain!")
        read_chain = chain_reader([first, second])
        @test read_only(read_chain) === read_chain
        @test read_only(read_chain; name = "read-only first!;second!") !== read_chain
        write_chain = chain_writer([first, second])
        @test read_only(write_chain) !== write_chain
        @test complete_path(read_chain) === nothing
        @test complete_path(write_chain) === nothing
    end

    nested_test("access") do
        for (name, type_name, chain) in [
            ("read", "ReadOnly", chain_reader([first, read_only(second)]; name = "chain!")),
            ("write", "Write", chain_writer([first, second]; name = "chain!")),
        ]
            nested_test(name) do
                @test brief(chain) == "$(type_name) Chain chain!"

                nested_test("scalar") do
                    nested_test("first") do
                        set_scalar!(first, "version", 1.0)
                        @test has_scalar(chain, "version")
                        @test get_scalar(chain, "version") == 1.0
                        @test scalars_set(chain) == Set(["version"])
                        @test !has_scalar(chain, "author")
                    end

                    nested_test("second") do
                        set_scalar!(second, "version", 2.0)
                        @test has_scalar(chain, "version")
                        @test get_scalar(chain, "version") == 2.0
                        @test scalars_set(chain) == Set(["version"])
                        @test !has_scalar(chain, "author")
                    end

                    nested_test("both") do
                        set_scalar!(first, "version", 1.0)
                        set_scalar!(second, "version", 2.0)
                        @test has_scalar(chain, "version")
                        @test get_scalar(chain, "version") == 2.0
                        @test scalars_set(chain) == Set(["version"])
                        @test !has_scalar(chain, "author")
                        nested_test("description") do
                            nested_test("()") do
                                @test description(chain) == """
                                    name: chain!
                                    type: $(type_name) Chain
                                    chain:
                                    - MemoryDaf first!
                                    - MemoryDaf second!
                                    scalars:
                                      version: 2.0
                                    """
                            end

                            nested_test("!deep") do
                                @test description(chain; deep = false) == """
                                    name: chain!
                                    type: $(type_name) Chain
                                    chain:
                                    - MemoryDaf first!
                                    - MemoryDaf second!
                                    scalars:
                                      version: 2.0
                                    """
                            end

                            nested_test("deep") do
                                @test description(chain; deep = true) == """
                                    name: chain!
                                    type: $(type_name) Chain
                                    scalars:
                                      version: 2.0
                                    chain:
                                    - name: first!
                                      type: MemoryDaf
                                      scalars:
                                        version: 1.0
                                    - name: second!
                                      type: MemoryDaf
                                      scalars:
                                        version: 2.0
                                    """
                            end
                        end
                    end
                end

                nested_test("axis") do
                    nested_test("first") do
                        add_axis!(first, "cell", ["A", "B"])
                        @test has_axis(chain, "cell")
                        @test axis_vector(chain, "cell") == ["A", "B"]
                        @test axes_set(chain) == Set(["cell"])
                        @test !has_axis(chain, "gene")
                    end

                    nested_test("second") do
                        add_axis!(second, "cell", ["A", "B"])
                        @test has_axis(chain, "cell")
                        @test axis_vector(chain, "cell") == ["A", "B"]
                        @test axes_set(chain) == Set(["cell"])
                        @test !has_axis(chain, "gene")
                    end

                    nested_test("both") do
                        add_axis!(first, "cell", ["A", "B"])
                        add_axis!(second, "cell", ["A", "B"])
                        @test has_axis(chain, "cell")
                        @test axis_vector(chain, "cell") == ["A", "B"]
                        @test axes_set(chain) == Set(["cell"])
                        @test !has_axis(chain, "gene")
                    end

                    nested_test("!both") do
                        add_axis!(first, "cell", ["A", "B"])
                        add_axis!(second, "cell", ["A", "C"])
                        @test_throws chomp("""
                                     different entry#2: C
                                     for the axis: cell
                                     in the daf data: second!
                                     from the entry#2: B
                                     for the axis: cell
                                     in the daf data: first!
                                     in the chain: chain!
                                     """) chain_reader([first, second]; name = "chain!")
                        @test !has_axis(chain, "gene")
                    end

                    nested_test("!same") do
                        add_axis!(first, "cell", ["A", "B"])
                        add_axis!(second, "cell", ["A"])
                        @test_throws chomp("""
                                     different number of entries: 1
                                     for the axis: cell
                                     in the daf data: second!
                                     from the number of entries: 2
                                     for the axis: cell
                                     in the daf data: first!
                                     in the chain: chain!
                                     """) chain_reader([first, second]; name = "chain!")
                        @test !has_axis(chain, "gene")
                    end
                end

                nested_test("vector") do
                    nested_test("first") do
                        add_axis!(first, "cell", ["A", "B"])
                        previous_version_counter = vector_version_counter(chain, "cell", "age")
                        set_vector!(first, "cell", "age", [1, 2])
                        @test vector_version_counter(chain, "cell", "age") > previous_version_counter
                        @test has_vector(chain, "cell", "age")
                        @test get_vector(chain, "cell", "age") == [1, 2]
                        @test vectors_set(chain, "cell") == Set(["age"])
                        @test !has_vector(chain, "cell", "batch")
                    end

                    nested_test("second") do
                        add_axis!(second, "cell", ["A", "B"])
                        previous_version_counter = vector_version_counter(chain, "cell", "age")
                        set_vector!(second, "cell", "age", [2, 3])
                        @test vector_version_counter(chain, "cell", "age") > previous_version_counter
                        @test has_vector(chain, "cell", "age")
                        @test get_vector(chain, "cell", "age") == [2, 3]
                        @test vectors_set(chain, "cell") == Set(["age"])
                        @test !has_vector(chain, "cell", "batch")
                    end

                    nested_test("both") do
                        add_axis!(first, "cell", ["A", "B"])
                        set_vector!(first, "cell", "age", [1, 2])
                        add_axis!(second, "cell", ["A", "B"])
                        set_vector!(second, "cell", "age", [2, 3])
                        @test has_vector(chain, "cell", "age")
                        @test get_vector(chain, "cell", "age") == [2, 3]
                        @test vectors_set(chain, "cell") == Set(["age"])
                        @test !has_vector(chain, "cell", "batch")
                    end
                end

                nested_test("matrix") do
                    nested_test("first") do
                        add_axis!(first, "cell", ["A", "B"])
                        add_axis!(first, "gene", ["X", "Y", "Z"])
                        set_matrix!(first, "cell", "gene", "UMIs", [0 1 2; 3 4 5])
                        @test has_matrix(chain, "cell", "gene", "UMIs")
                        @test get_matrix(chain, "cell", "gene", "UMIs") == [0 1 2; 3 4 5]
                        @test matrices_set(chain, "cell", "gene") == Set(["UMIs"])
                        @test !has_matrix(chain, "cell", "gene", "fraction")
                    end

                    nested_test("second") do
                        add_axis!(second, "cell", ["A", "B"])
                        add_axis!(second, "gene", ["X", "Y", "Z"])
                        set_matrix!(second, "cell", "gene", "UMIs", [5 4 3; 2 1 0])
                        @test has_matrix(chain, "cell", "gene", "UMIs")
                        @test get_matrix(chain, "cell", "gene", "UMIs") == [5 4 3; 2 1 0]
                        @test matrices_set(chain, "cell", "gene") == Set(["UMIs"])
                        @test !has_matrix(chain, "cell", "gene", "fraction")
                    end

                    nested_test("both") do
                        add_axis!(first, "cell", ["A", "B"])
                        add_axis!(first, "gene", ["X", "Y", "Z"])
                        set_matrix!(first, "cell", "gene", "UMIs", [0 1 2; 3 4 5])
                        add_axis!(second, "cell", ["A", "B"])
                        add_axis!(second, "gene", ["X", "Y", "Z"])
                        set_matrix!(second, "cell", "gene", "UMIs", [5 4 3; 2 1 0])
                        @test has_matrix(chain, "cell", "gene", "UMIs")
                        @test get_matrix(chain, "cell", "gene", "UMIs") == [5 4 3; 2 1 0]
                        @test matrices_set(chain, "cell", "gene") == Set(["UMIs"])
                        @test !has_matrix(chain, "cell", "gene", "fraction")
                    end

                    nested_test("other layout") do
                        # The second holds the matrix only in the other layout, so the chain reads it from there in
                        # both layouts, whether or not the second already holds its relayout.
                        add_axis!(first, "cell", ["A", "B"])
                        add_axis!(first, "gene", ["X", "Y", "Z"])
                        set_matrix!(first, "cell", "gene", "UMIs", [0 1 2; 3 4 5])
                        add_axis!(second, "cell", ["A", "B"])
                        add_axis!(second, "gene", ["X", "Y", "Z"])
                        set_matrix!(second, "gene", "cell", "UMIs", sparse([5 2; 4 1; 3 0]); relayout = false)
                        @test has_matrix(chain, "cell", "gene", "UMIs")
                        @test !has_matrix(chain, "cell", "gene", "UMIs"; relayout = false)
                        @test has_matrix(chain, "gene", "cell", "UMIs"; relayout = false)
                        @test matrices_set(chain, "cell", "gene"; relayout = false) == Set{String}()
                        @test matrices_set(chain, "gene", "cell"; relayout = false) == Set(["UMIs"])
                        @test get_matrix(chain, "cell", "gene", "UMIs") == [5 4 3; 2 1 0]
                        @test get_matrix(chain, "cell", "gene", "UMIs"; relayout = false, default = nothing) === nothing
                        @test matrix_metadata(chain, "gene", "cell", "UMIs") ==
                              matrix_metadata(second, "gene", "cell", "UMIs")
                        @test get_matrix(second, "cell", "gene", "UMIs") == [5 4 3; 2 1 0]
                        @test get_matrix(chain, "cell", "gene", "UMIs") == [5 4 3; 2 1 0]
                        @test get_matrix(chain, "gene", "cell", "UMIs") == [5 2; 4 1; 3 0]
                    end
                end
            end
        end
    end

    nested_test("write") do
        chain = chain_writer([read_only(first), second]; name = "chain!")

        nested_test("scalar") do
            @test !has_scalar(first, "version")
            @test !has_scalar(second, "version")
            @test !has_scalar(chain, "version")

            nested_test("add") do
                set_scalar!(chain, "version", 1.0)
                @test !has_scalar(first, "version")
                @test get_scalar(second, "version") == 1.0
                @test get_scalar(chain, "version") == 1.0
                @test delete_scalar!(chain, "version") === nothing
                @test !has_scalar(second, "version")
                @test !has_scalar(chain, "version")
            end

            nested_test("override") do
                set_scalar!(first, "version", 1.0)
                @test get_scalar(first, "version") == 1.0
                @test get_scalar(chain, "version") == 1.0
                @test_throws chomp("""
                             failed to delete the scalar: version
                             from the daf data: second!
                             of the chain: chain!
                             because it exists in the earlier: first!
                             """) delete_scalar!(chain, "version")
                set_scalar!(chain, "version", 2.0; overwrite = true)
                @test get_scalar(first, "version") == 1.0
                @test get_scalar(second, "version") == 2.0
                @test get_scalar(chain, "version") == 2.0
                @test_throws chomp("""
                             failed to delete the scalar: version
                             from the daf data: second!
                             of the chain: chain!
                             because it exists in the earlier: first!
                             """) delete_scalar!(chain, "version")
            end

            nested_test("change") do
                set_scalar!(first, "version", 1.0)
                set_scalar!(second, "version", 2.0)
                @test get_scalar(first, "version") == 1.0
                @test get_scalar(second, "version") == 2.0
                @test get_scalar(chain, "version") == 2.0
                @test_throws chomp("""
                             failed to delete the scalar: version
                             from the daf data: second!
                             of the chain: chain!
                             because it exists in the earlier: first!
                             """) delete_scalar!(chain, "version")
                set_scalar!(chain, "version", 3.0; overwrite = true)
                @test get_scalar(first, "version") == 1.0
                @test get_scalar(second, "version") == 3.0
                @test get_scalar(chain, "version") == 3.0
                @test_throws chomp("""
                             failed to delete the scalar: version
                             from the daf data: second!
                             of the chain: chain!
                             because it exists in the earlier: first!
                             """) delete_scalar!(chain, "version")
            end
        end

        nested_test("axis") do
            @test !has_axis(first, "cell")
            @test !has_axis(second, "cell")
            @test !has_axis(chain, "cell")

            nested_test("late") do
                add_axis!(chain, "cell", ["A", "B"])
                @test !has_axis(first, "cell")
                @test axis_vector(second, "cell") == ["A", "B"]
                @test axis_vector(chain, "cell") == ["A", "B"]
                @test delete_axis!(chain, "cell") === nothing
                @test !has_axis(second, "cell")
                @test !has_axis(chain, "cell")
            end

            nested_test("early") do
                add_axis!(first, "cell", ["A", "B"])
                @test axis_vector(first, "cell") == ["A", "B"]
                @test !has_axis(second, "cell")
                @test axis_vector(chain, "cell") == ["A", "B"]
                @test_throws chomp("""
                             failed to delete the axis: cell
                             from the daf data: second!
                             of the chain: chain!
                             because it exists in the earlier: first!
                             """) delete_axis!(chain, "cell")
            end

            nested_test("both") do
                add_axis!(first, "cell", ["A", "B"])
                add_axis!(second, "cell", ["A", "B"])
                @test axis_vector(first, "cell") == ["A", "B"]
                @test axis_vector(second, "cell") == ["A", "B"]
                @test axis_vector(chain, "cell") == ["A", "B"]
                @test_throws chomp("""
                             failed to delete the axis: cell
                             from the daf data: second!
                             of the chain: chain!
                             because it exists in the earlier: first!
                             """) delete_axis!(chain, "cell")
            end
        end

        nested_test("vector") do
            add_axis!(first, "cell", ["A", "B"])
            nested_test("add") do
                @test set_vector!(chain, "cell", "age", [1, 2]) === nothing
                @test !has_vector(first, "cell", "age")
                @test axis_vector(second, "cell") == ["A", "B"]
                @test get_vector(second, "cell", "age") == [1, 2]
                @test get_vector(chain, "cell", "age") == [1, 2]
                @test delete_vector!(chain, "cell", "age") === nothing
                @test has_axis(second, "cell")
                @test !has_vector(chain, "cell", "age")
            end

            nested_test("empty_dense") do
                @test empty_dense_vector!(chain, "cell", "age", Int16) do empty
                    empty .= [1, 2]
                    return 7
                end == 7
                @test !has_vector(first, "cell", "age")
                @test axis_vector(second, "cell") == ["A", "B"]
                @test get_vector(second, "cell", "age") == [1, 2]
                @test get_vector(chain, "cell", "age") == [1, 2]
                @test delete_vector!(chain, "cell", "age") === nothing
                @test has_axis(second, "cell")
                @test !has_vector(chain, "cell", "age")
            end

            nested_test("empty_sparse") do
                @test empty_sparse_vector!(chain, "cell", "age", Int16, 2, Int16) do nzind, nzval
                    sparse = sparse_vector([1, 2])
                    nzind .= sparse.nzind
                    nzval .= sparse.nzval
                    return 7
                end == 7
                @test !has_vector(first, "cell", "age")
                @test axis_vector(second, "cell") == ["A", "B"]
                @test get_vector(second, "cell", "age") == [1, 2]
                @test get_vector(chain, "cell", "age") == [1, 2]
                @test delete_vector!(chain, "cell", "age") === nothing
                @test has_axis(second, "cell")
                @test !has_vector(chain, "cell", "age")
            end

            nested_test("override") do
                @test set_vector!(first, "cell", "age", [1, 2]) === nothing
                @test get_vector(chain, "cell", "age") == [1, 2]
                @test set_vector!(chain, "cell", "age", [2, 3]; overwrite = true) === nothing
                @test get_vector(second, "cell", "age") == [2, 3]
                @test get_vector(chain, "cell", "age") == [2, 3]
                @test_throws chomp("""
                             failed to delete the vector: age
                             of the axis: cell
                             from the daf data: second!
                             of the chain: chain!
                             because it exists in the earlier: first!
                             """) delete_vector!(chain, "cell", "age")
            end

            nested_test("change") do
                add_axis!(second, "cell", ["A", "B"])
                @test set_vector!(first, "cell", "age", [1, 2]) === nothing
                @test set_vector!(second, "cell", "age", [2, 3]) === nothing
                @test get_vector(chain, "cell", "age") == [2, 3]
                @test set_vector!(chain, "cell", "age", [3, 4]; overwrite = true) === nothing
                @test get_vector(first, "cell", "age") == [1, 2]
                @test get_vector(second, "cell", "age") == [3, 4]
                @test get_vector(chain, "cell", "age") == [3, 4]
                @test_throws chomp("""
                             failed to delete the vector: age
                             of the axis: cell
                             from the daf data: second!
                             of the chain: chain!
                             because it exists in the earlier: first!
                             """) delete_vector!(chain, "cell", "age")
            end
        end

        nested_test("matrix") do
            add_axis!(first, "cell", ["A", "B"])
            add_axis!(first, "gene", ["X", "Y", "Z"])
            nested_test("add") do
                @test set_matrix!(chain, "cell", "gene", "UMIs", [0 1 2; 3 4 5]) === nothing
                @test !has_matrix(first, "cell", "gene", "UMIs")
                @test axis_vector(second, "cell") == ["A", "B"]
                @test axis_vector(second, "gene") == ["X", "Y", "Z"]
                @test get_matrix(second, "cell", "gene", "UMIs") == [0 1 2; 3 4 5]
                @test get_matrix(chain, "cell", "gene", "UMIs") == [0 1 2; 3 4 5]
                @test delete_matrix!(chain, "cell", "gene", "UMIs") === nothing
                @test has_axis(second, "cell")
                @test has_axis(second, "gene")
                @test !has_matrix(chain, "cell", "gene", "UMIs")
            end

            nested_test("empty_dense") do
                @test empty_dense_matrix!(chain, "cell", "gene", "UMIs", Int16) do empty
                    empty .= [0 1 2; 3 4 5]
                    return 17
                end == 17
                @test !has_matrix(first, "cell", "gene", "UMIs")
                @test axis_vector(second, "cell") == ["A", "B"]
                @test axis_vector(second, "gene") == ["X", "Y", "Z"]
                @test get_matrix(second, "cell", "gene", "UMIs") == [0 1 2; 3 4 5]
                @test get_matrix(chain, "cell", "gene", "UMIs") == [0 1 2; 3 4 5]
                @test delete_matrix!(chain, "cell", "gene", "UMIs") === nothing
                @test has_axis(second, "cell")
                @test has_axis(second, "gene")
                @test !has_matrix(chain, "cell", "gene", "UMIs")
            end

            nested_test("empty_sparse") do
                @test empty_sparse_matrix!(chain, "cell", "gene", "UMIs", Int16, 5, Int16) do colptr, rowval, nzval
                    sparse = sparse_matrix_csc([0 1 2; 3 4 5])
                    colptr .= sparse.colptr
                    rowval .= sparse.rowval
                    nzval .= sparse.nzval
                    return 17
                end == 17
                @test !has_matrix(first, "cell", "gene", "UMIs")
                @test axis_vector(second, "cell") == ["A", "B"]
                @test axis_vector(second, "gene") == ["X", "Y", "Z"]
                @test get_matrix(second, "cell", "gene", "UMIs") == [0 1 2; 3 4 5]
                @test get_matrix(chain, "cell", "gene", "UMIs") == [0 1 2; 3 4 5]
                @test delete_matrix!(chain, "cell", "gene", "UMIs") === nothing
                @test has_axis(second, "cell")
                @test has_axis(second, "gene")
                @test !has_matrix(chain, "cell", "gene", "UMIs")
            end

            nested_test("override") do
                @test set_matrix!(first, "cell", "gene", "UMIs", [0 1 2; 3 4 5]) === nothing
                @test get_matrix(chain, "cell", "gene", "UMIs") == [0 1 2; 3 4 5]
                @test set_matrix!(chain, "cell", "gene", "UMIs", [1 2 3; 4 5 6]; overwrite = true) === nothing
                @test get_matrix(second, "cell", "gene", "UMIs") == [1 2 3; 4 5 6]
                @test get_matrix(chain, "cell", "gene", "UMIs") == [1 2 3; 4 5 6]
                @test_throws chomp("""
                             failed to delete the matrix: UMIs
                             for the rows axis: cell
                             and the columns axis: gene
                             from the daf data: second!
                             of the chain: chain!
                             because it exists in the earlier: first!
                             """) delete_matrix!(chain, "cell", "gene", "UMIs")
            end

            nested_test("change") do
                add_axis!(second, "cell", ["A", "B"])
                add_axis!(second, "gene", ["X", "Y", "Z"])
                @test set_matrix!(first, "cell", "gene", "UMIs", [0 1 2; 3 4 5]) === nothing
                @test set_matrix!(second, "cell", "gene", "UMIs", [1 2 3; 4 5 6]) === nothing
                @test get_matrix(chain, "cell", "gene", "UMIs") == [1 2 3; 4 5 6]
                @test set_matrix!(chain, "cell", "gene", "UMIs", [2 3 4; 5 6 7]; overwrite = true) === nothing
                @test get_matrix(first, "cell", "gene", "UMIs") == [0 1 2; 3 4 5]
                @test get_matrix(second, "cell", "gene", "UMIs") == [2 3 4; 5 6 7]
                @test get_matrix(chain, "cell", "gene", "UMIs") == [2 3 4; 5 6 7]
                @test_throws chomp("""
                             failed to delete the matrix: UMIs
                             for the rows axis: cell
                             and the columns axis: gene
                             from the daf data: second!
                             of the chain: chain!
                             because it exists in the earlier: first!
                             """) delete_matrix!(chain, "cell", "gene", "UMIs")
            end
        end
    end

    nested_test("relayout") do
        add_axis!(first, "cell", ["A", "B"])
        add_axis!(first, "gene", ["X", "Y", "Z"])
        set_matrix!(first, "cell", "gene", "UMIs", [0 1 2; 3 4 5]; relayout = false)
        chain = chain_reader([first, second]; name = "chain!")

        transposed_cache_key = "matrix[rows_axis: gene columns_axis: cell name: UMIs]"
        described = description(chain)

        # Reading the layout which is not stored transposes it. The copy is cached where the matrix it is of lives
        # rather than in the chain it was read through, so that another chain of the same data finds the one copy
        # instead of transposing it again.
        @test !contains(description(first; cache = true), transposed_cache_key)
        @test get_matrix(chain, "gene", "cell", "UMIs") == [0 3; 1 4; 2 5]
        @test contains(description(first; cache = true), transposed_cache_key)

        # A transposed copy is not stored data, so it is neither listed as such nor given as such, and describing the
        # data does not depend on what was read from it earlier.
        @test !("UMIs" in matrices_set(chain, "gene", "cell"; relayout = false))
        @test_throws chomp("""
                     missing matrix: UMIs
                     for the rows axis: gene
                     and the columns axis: cell
                     in the daf data: chain!
                     """) get_matrix(chain, "gene", "cell", "UMIs"; relayout = false)
        @test description(chain) == described
    end

    # A relayout through a chain writes the other layout into the chain's last data, like any other write through it,
    # whether the base which holds the matrix is writable or not.
    nested_test("relayout_into_leaf") do
        add_axis!(first, "cell", ["A", "B"])
        add_axis!(first, "gene", ["X", "Y", "Z"])
        set_matrix!(first, "cell", "gene", "UMIs", [0 1 2; 3 4 5]; relayout = false)

        nested_test("writable") do
            chain = chain_writer([first, second]; name = "chain!")
            @test relayout_matrix!(chain, "cell", "gene", "UMIs") === nothing
            @test !has_matrix(first, "gene", "cell", "UMIs"; relayout = false)
            @test get_matrix(second, "gene", "cell", "UMIs"; relayout = false) == [0 3; 1 4; 2 5]
            @test get_matrix(chain, "gene", "cell", "UMIs"; relayout = false) == [0 3; 1 4; 2 5]
            return nothing
        end

        nested_test("read_only") do
            chain = chain_writer([read_only(first), second]; name = "chain!")
            @test relayout_matrix!(chain, "cell", "gene", "UMIs") === nothing
            @test get_matrix(second, "gene", "cell", "UMIs"; relayout = false) == [0 3; 1 4; 2 5]
            @test get_matrix(chain, "gene", "cell", "UMIs"; relayout = false) == [0 3; 1 4; 2 5]
            return nothing
        end
    end

    # A fill that throws through a chain leaves no property in the chain's last data.
    nested_test("failed_fill") do
        add_axis!(first, "cell", ["A", "B"])
        add_axis!(first, "gene", ["X", "Y", "Z"])
        chain = chain_writer([first, second]; name = "chain!")
        @test_throws "fill failed" empty_dense_vector!(chain, "cell", "score", Float32) do empty_vector
            return error("fill failed")
        end
        @test !has_vector(chain, "cell", "score")
        @test_throws "fill failed" empty_dense_matrix!(chain, "cell", "gene", "UMIs", Int16) do empty_matrix
            return error("fill failed")
        end
        @test !has_matrix(chain, "cell", "gene", "UMIs")
        return nothing
    end

    # An override through a chain changes only its last data, so a lazy array held from a base stays valid.
    nested_test("held_lazy_base") do
        mktempdir() do path
            base = FilesDaf(joinpath(path, "base.daf"), "w+"; name = "base!", packed = true)
            add_axis!(base, "row", ["r$(index)" for index in 1:4096])
            add_axis!(base, "col", ["c1", "c2", "c3"])
            values = Float32[row * column for row in 1:4096, column in 1:3]
            set_matrix!(base, "row", "col", "values", values; relayout = false)
            held = get_matrix(base, "row", "col", "values"; relayout = false).array
            @test DataAxesFormats.Formats.is_lazy_array(held)
            chain = chain_writer([base, second]; name = "chain!")
            set_matrix!(chain, "row", "col", "values", values .+ 1; relayout = false, overwrite = true)
            @test held[:, 1] == values[:, 1]
            @test get_matrix(chain, "row", "col", "values"; relayout = false) == values .+ 1
            return nothing
        end
    end

    # Chain reads and chain writes lock the dafs in the same order, so a direct writer waiting for a base doesn't
    # deadlock them.
    nested_test("lock_order") do
        chain = chain_writer([first, second]; name = "chain!")
        is_base_locked = Base.Event()
        is_chain_writing = Base.Event()
        reader = Threads.@spawn begin
            # A chain read locks the bases, then the last data.
            DataAxesFormats.Formats.begin_data_read_lock(first, "reader")
            notify(is_base_locked)
            wait(is_chain_writing)
            sleep(0.5)
            DataAxesFormats.Formats.begin_data_read_lock(second, "reader")
            DataAxesFormats.Formats.end_data_read_lock(second, "reader")
            DataAxesFormats.Formats.end_data_read_lock(first, "reader")
        end
        wait(is_base_locked)
        direct_writer = Threads.@spawn set_scalar!(first, "direct", 1)
        sleep(0.5)
        chain_writer_task = Threads.@spawn begin
            notify(is_chain_writing)
            set_scalar!(chain, "chained", 1)
        end
        tasks = (reader, direct_writer, chain_writer_task)
        deadline = time() + 10
        while time() < deadline && !all(istaskdone, tasks)
            sleep(0.1)
        end
        @test all(task -> istaskdone(task) && !istaskfailed(task), tasks)
        return nothing
    end
end
