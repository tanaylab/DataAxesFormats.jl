import DataAxesFormats.AnnDataFormat.CategoricalArrays.categorical

function test_adata(adata::AnnData)::Nothing
    @test adata.obs_names == ["A", "B"]
    @test adata.var_names == ["X", "Y", "Z"]
    @test adata.uns["obs_is"] == "cell"
    @test adata.uns["var_is"] == "gene"
    @test adata.uns["X_is"] == "UMIs"
    @test adata.X == [0 1 2; 3 4 5]
    @test adata.obs[!, "age"] == [0, 1]
    @test adata.obs[!, "type"] == ["T", "B"]
    @test adata.var[!, "kind"] == ["p", "q", "r"]
    @test adata.layers["LogUMIs"] == log2.([0 1 2; 3 4 5] .+ 1)
    @test adata.layers["SparseUMIs"] == [0 1 2; 3 4 0]
    @test adata.obsp["edges"] == transpose([0 1; 2 3])
    return nothing
end

function test_daf(daf::DafReader)::Nothing
    @test axis_vector(daf, "cell") == ["A", "B"]
    @test axis_vector(daf, "gene") == ["X", "Y", "Z"]
    @test get_scalar(daf, "obs_is") == "cell"
    @test get_scalar(daf, "var_is") == "gene"
    @test get_scalar(daf, "X_is") == "UMIs"
    @test get_vector(daf, "cell", "age") == [0, 1]
    @test get_vector(daf, "cell", "type") == ["T", "B"]
    @test get_vector(daf, "gene", "kind") == ["p", "q", "r"]
    @test get_matrix(daf, "cell", "gene", "UMIs") == [0 1 2; 3 4 5]
    @test get_matrix(daf, "cell", "gene", "LogUMIs") == log2.([0 1 2; 3 4 5] .+ 1)
    @test get_matrix(daf, "cell", "gene", "SparseUMIs") == [0 1 2; 3 4 0]
    @test get_matrix(daf, "cell", "cell", "edges") == [0 1; 2 3]
    return nothing
end

nested_test("anndata") do
    memory = MemoryDaf(; name = "memory!")

    add_axis!(memory, "cell", ["A", "B"])
    add_axis!(memory, "gene", ["X", "Y", "Z"])

    set_matrix!(memory, "cell", "gene", "UMIs", [0 1 2; 3 4 5]; relayout = true)
    set_matrix!(memory, "gene", "cell", "LogUMIs", log2.(transpose([0 1 2; 3 4 5] .+ 1)))
    set_scalar!(memory, "X_is", "UMIs")

    set_vector!(memory, "cell", "age", [0, 1])
    set_matrix!(memory, "gene", "cell", "SparseUMIs", sparse([0 3; 1 4; 2 0]))
    set_vector!(memory, "cell", "type", ["T", "B"])
    set_vector!(memory, "gene", "kind", ["p", "q", "r"])

    set_matrix!(memory, "cell", "cell", "edges", [0 1; 2 3])

    nested_test("daf_as_anndata") do
        adata = daf_as_anndata(memory; obs_is = "cell", var_is = "gene")
        test_adata(adata)
        return nothing
    end

    nested_test("non_string_scalar") do
        numbers = MemoryDaf(; name = "numbers!")
        add_axis!(numbers, "cell", ["A", "B"])
        add_axis!(numbers, "gene", ["X", "Y", "Z"])
        set_matrix!(numbers, "cell", "gene", "UMIs", [0 1 2; 3 4 5]; relayout = true)
        set_scalar!(numbers, "X_is", 1)
        @test_throws "non-string scalar: X_is" daf_as_anndata(numbers; obs_is = "cell", var_is = "gene")
        return nothing
    end

    nested_test("anndata_as_daf") do
        nested_test("name") do
            adata = daf_as_anndata(memory; obs_is = "cell", var_is = "gene")
            test_adata(adata)
            back = anndata_as_daf(adata; name = "back!")
            @test back.name == "back!"
            test_daf(back)
            return nothing
        end

        nested_test("!name") do
            adata = daf_as_anndata(memory; obs_is = "cell", var_is = "gene")
            test_adata(adata)
            back = anndata_as_daf(adata)
            @test back.name == "anndata"
            test_daf(back)
            return nothing
        end

        nested_test("categorical") do
            adata = daf_as_anndata(memory; obs_is = "cell", var_is = "gene")
            adata.obs[!, "batch"] = categorical(["u", missing])
            adata.var[!, "level"] = categorical([3, 1, 3])
            back = anndata_as_daf(adata; unsupported_handler = ErrorHandler)
            @test get_vector(back, "cell", "batch") == ["u", ""]
            @test get_vector(back, "gene", "level") == ["3", "1", "3"]
            return nothing
        end

        nested_test("+name") do
            set_scalar!(memory, "name", "anndata!")
            adata = daf_as_anndata(memory; obs_is = "cell", var_is = "gene")
            test_adata(adata)
            back = anndata_as_daf(adata)
            @test back.name == "anndata!"
            test_daf(back)
            return nothing
        end

        nested_test("unsupported") do
            adata = daf_as_anndata(memory; obs_is = "cell", var_is = "gene")
            test_adata(adata)

            nested_test("mapping") do
                adata.uns["mapping"] = Dict("a" => 1)

                nested_test("ignore") do
                    back = anndata_as_daf(adata; unsupported_handler = IgnoreHandler)
                    test_daf(back)
                    return nothing
                end

                nested_test("warn") do
                    back = @test_logs min_level = Logging.Warn (
                        :warn,
                        chomp("""
                        unsupported type: Dict{String, Int64}
                        of the property: uns[mapping]
                        supported type is: Union{Bool, Float32, Float64, Int16, Int32, Int64, Int8, \
                        UInt16, UInt32, UInt64, UInt8, S} where S<:AbstractString
                        in AnnData for the daf data: anndata
                        """),
                    ) anndata_as_daf(adata; unsupported_handler = WarnHandler)
                    test_daf(back)
                    return nothing
                end

                nested_test("error") do
                    @test_throws chomp("""
                                 unsupported type: Dict{String, Int64}
                                 of the property: uns[mapping]
                                 supported type is: Union{Bool, Float32, Float64, Int16, Int32, Int64, Int8, \
                                 UInt16, UInt32, UInt64, UInt8, S} where S<:AbstractString
                                 in AnnData for the daf data: anndata
                                 """) anndata_as_daf(adata; unsupported_handler = ErrorHandler)
                end
            end

            nested_test("unknown_axis") do
                adata.obsm["unknown_axis"] = [0 1 3; 4 5 6]

                nested_test("ignore") do
                    back = anndata_as_daf(adata; unsupported_handler = IgnoreHandler)
                    test_daf(back)
                    return nothing
                end

                nested_test("warn") do
                    back = @test_logs min_level = Logging.Warn (:warn, chomp("""
                                                                       unsupported annotation: obsm[unknown_axis]
                                                                       in AnnData for the daf data: anndata
                                                                       """)) anndata_as_daf(
                        adata;
                        unsupported_handler = WarnHandler,
                    )
                    test_daf(back)
                    return nothing
                end

                nested_test("error") do
                    @test_throws chomp("""
                                 unsupported annotation: obsm[unknown_axis]
                                 in AnnData for the daf data: anndata
                                 """) anndata_as_daf(adata; unsupported_handler = ErrorHandler)
                end
            end
        end
    end

    nested_test("file") do
        mktempdir() do path
            adata = daf_as_anndata(memory; obs_is = "cell", var_is = "gene", h5ad = "$(path)/test.h5ad")
            test_adata(adata)
            h5open("$(path)/test.h5ad", "r") do h5file
                @test read_attribute(h5file["layers/SparseUMIs"], "encoding-type") == "csr_matrix"
                return nothing
            end
            back = anndata_as_daf("$(path)/test.h5ad"; unsupported_handler = ErrorHandler)
            test_daf(back)
            return nothing
        end
    end

    nested_test("file_bool") do
        flags = MemoryDaf(; name = "flags!")
        add_axis!(flags, "cell", ["A", "B"])
        add_axis!(flags, "gene", ["X", "Y", "Z"])
        set_matrix!(flags, "cell", "gene", "UMIs", [0 1 2; 3 4 5]; relayout = true)
        set_vector!(flags, "cell", "is_good", [true, false])
        set_matrix!(flags, "cell", "gene", "is_dense", [true false true; false true false]; relayout = true)
        set_matrix!(flags, "cell", "gene", "is_sparse", sparse([true false false; false false true]); relayout = true)
        set_matrix!(flags, "cell", "gene", "is_rare", sparse([false true false; false false false]); relayout = true)
        mktempdir() do path
            daf_as_anndata(flags; obs_is = "cell", var_is = "gene", X_is = "is_rare", h5ad = "$(path)/test.h5ad")
            back = anndata_as_daf("$(path)/test.h5ad"; unsupported_handler = ErrorHandler)
            @test get_matrix(back, "cell", "gene", "is_rare") == [false true false; false false false]
            @test eltype(get_matrix(back, "cell", "gene", "is_rare")) == Bool
            @test get_vector(back, "cell", "is_good") == [true, false]
            @test eltype(get_vector(back, "cell", "is_good")) == Bool
            @test get_matrix(back, "cell", "gene", "is_dense") == [true false true; false true false]
            @test eltype(get_matrix(back, "cell", "gene", "is_dense")) == Bool
            @test get_matrix(back, "cell", "gene", "is_sparse") == [true false false; false false true]
            @test eltype(get_matrix(back, "cell", "gene", "is_sparse")) == Bool
            return nothing
        end
    end

    nested_test("backed") do
        mktempdir() do path
            daf_as_anndata(memory; obs_is = "cell", var_is = "gene", h5ad = "$(path)/test.h5ad")
            adata = readh5ad("$(path)/test.h5ad"; backed = true)
            back = anndata_as_daf(adata; unsupported_handler = ErrorHandler)
            test_daf(back)
            return nothing
        end
    end

    nested_test("backed_empty") do
        empty = MemoryDaf(; name = "empty!")
        add_axis!(empty, "cell", String[])
        add_axis!(empty, "gene", ["X", "Y", "Z"])
        set_matrix!(empty, "gene", "cell", "UMIs", zeros(Float32, 3, 0))
        mktempdir() do path
            daf_as_anndata(empty; obs_is = "cell", var_is = "gene", X_is = "UMIs", h5ad = "$(path)/test.h5ad")
            adata = readh5ad("$(path)/test.h5ad"; backed = true)
            back = anndata_as_daf(adata; unsupported_handler = ErrorHandler)
            @test size(get_matrix(back, "cell", "gene", "UMIs")) == (0, 3)
            return nothing
        end
    end

    nested_test("square") do
        adata = daf_as_anndata(memory; obs_is = "cell", var_is = "gene")

        nested_test("dense") do
            adata.obsp["distances"] = [0.0 1.0; 2.0 3.0]
            back = anndata_as_daf(adata; unsupported_handler = ErrorHandler)
            @test get_matrix(back, "cell", "cell", "distances") == [0.0 2.0; 1.0 3.0]
            return nothing
        end

        nested_test("sparse") do
            adata.obsp["connectivities"] = sparse([0.0 1.0; 2.0 0.0])
            back = anndata_as_daf(adata; unsupported_handler = ErrorHandler)
            @test get_matrix(back, "cell", "cell", "connectivities") == [0.0 2.0; 1.0 0.0]
            return nothing
        end
    end

    nested_test("missing") do
        nested_test("values") do
            adata = daf_as_anndata(memory; obs_is = "cell", var_is = "gene")
            adata.obs[!, "unknown"] = Vector{Union{Missing, Float64}}(missing, 2)
            back = anndata_as_daf(adata; unsupported_handler = ErrorHandler)
            @test get_vector(back, "cell", "unknown") == [0.0, 0.0]
            @test eltype(get_vector(back, "cell", "unknown")) == Float64
            return nothing
        end

        nested_test("entries") do
            empty = MemoryDaf(; name = "empty!")
            add_axis!(empty, "cell", String[])
            add_axis!(empty, "gene", ["X", "Y", "Z"])
            set_matrix!(empty, "gene", "cell", "UMIs", zeros(Float32, 3, 0))
            adata = daf_as_anndata(empty; obs_is = "cell", var_is = "gene", X_is = "UMIs")
            adata.obs[!, "unknown"] = Vector{Union{Missing, Float64}}(missing, 0)
            back = anndata_as_daf(adata; unsupported_handler = ErrorHandler)
            @test length(get_vector(back, "cell", "unknown")) == 0
            @test eltype(get_vector(back, "cell", "unknown")) == Float64
            return nothing
        end

        nested_test("type") do
            adata = daf_as_anndata(memory; obs_is = "cell", var_is = "gene")
            adata.obs[!, "unknown"] = Vector{Missing}(missing, 2)

            nested_test("ignore") do
                back = anndata_as_daf(adata; unsupported_handler = IgnoreHandler)
                @test !has_vector(back, "cell", "unknown")
                test_daf(back)
                return nothing
            end

            nested_test("error") do
                @test_throws chomp("""
                             unsupported type: Vector{Missing}
                             of the property: obs[unknown]
                             """) anndata_as_daf(adata; unsupported_handler = ErrorHandler)
            end
        end
    end
end
