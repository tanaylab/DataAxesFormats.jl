nested_test("views") do
    daf = MemoryDaf(; name = "memory!")

    nested_test("direct_base_writes") do
        add_axis!(daf, "cell", ["A", "B", "C"])
        set_scalar!(daf, "version", 1)
        set_vector!(daf, "cell", "age", [1, 2, 3])
        set_vector!(daf, "cell", "is_old", [false, true, true])

        nested_test("identity") do
            view = viewer(daf; name = "view!", axes = [VIEW_ALL_AXES], data = [VIEW_ALL_SCALARS, VIEW_ALL_VECTORS])
            @test get_scalar(view, "version") == 1
            @test get_vector(view, "cell", "age") == [1, 2, 3]
            @test vectors_set(view, "cell") == Set(["age", "is_old"])
            @test get_query(view, "@ cell : age >> Sum") == 6
            ages = get_query(view, "@ cell : age")
            @test get_query(view, "@ cell : age") === ages
            previous_age_version = vector_version_counter(view, "cell", "age")
            previous_batch_version = vector_version_counter(view, "cell", "batch")
            previous_is_old_version = vector_version_counter(view, "cell", "is_old")

            set_scalar!(daf, "version", 2; overwrite = true)
            set_vector!(daf, "cell", "age", [4, 5, 6]; overwrite = true)
            set_vector!(daf, "cell", "batch", [1, 1, 2])
            set_vector!(daf, "cell", "is_old", [true, true, true]; overwrite = true)
            @test get_scalar(view, "version") == 2
            @test get_vector(view, "cell", "age") == [4, 5, 6]
            @test vectors_set(view, "cell") == Set(["age", "is_old", "batch"])
            @test get_query(view, "@ cell : age >> Sum"; cache = false) == 15
            @test get_query(view, "@ cell : age >> Sum") == 15
            @test vector_version_counter(view, "cell", "age") > previous_age_version
            @test vector_version_counter(view, "cell", "batch") > previous_batch_version
            @test vector_version_counter(view, "cell", "is_old") > previous_is_old_version
            return nothing
        end

        nested_test("query") do
            view = viewer(
                daf;
                name = "view!",
                axes = ["cell" => "@ cell [ is_old ]"],
                data = [("cell", "age") => "=", "total_age" => "@ cell : age >> Sum"],
            )
            @test axis_vector(view, "cell") == ["B", "C"]
            @test get_vector(view, "cell", "age") == [2, 3]
            @test names(get_vector(view, "cell", "age"), 1) == ["B", "C"]
            @test collect(keys(axis_dict(view, "cell"))) == ["B", "C"]
            @test haskey(view.internal.cache, DataAxesFormats.Formats.axis_dict_cache_key("cell"))
            @test get_scalar(view, "total_age") == 6
            previous_cell_version = axis_version_counter(view, "cell")

            set_vector!(daf, "cell", "age", [10, 20, 30]; overwrite = true)
            set_vector!(daf, "cell", "is_old", [true, false, true]; overwrite = true)
            @test axis_vector(view, "cell") == ["A", "C"]
            @test get_vector(view, "cell", "age") == [10, 30]
            @test names(get_vector(view, "cell", "age"), 1) == ["A", "C"]
            @test collect(keys(axis_dict(view, "cell"))) == ["A", "C"]
            @test get_scalar(view, "total_age") == 60
            @test axis_version_counter(view, "cell") > previous_cell_version
            return nothing
        end

        nested_test("names") do
            add_axis!(daf, "gene", ["X", "Y"])
            set_matrix!(daf, "cell", "gene", "UMIs", [1 2; 3 4; 5 6]; relayout = false)
            view = viewer(
                daf;
                name = "view!",
                axes = [VIEW_ALL_AXES],
                data = [VIEW_ALL_SCALARS, VIEW_ALL_VECTORS, VIEW_ALL_MATRICES],
            )
            @test get_query(view, ". ?") == Set(["version"])
            @test get_query(view, "@ ?") == Set(["cell", "gene"])
            @test get_query(view, "@ cell : ?") == Set(["age", "is_old"])
            @test get_query(view, "@ cell @ gene :: ?") == Set(["UMIs"])

            set_scalar!(daf, "species", "mouse")
            add_axis!(daf, "batch", ["B1"])
            set_vector!(daf, "cell", "batch", [1, 1, 2])
            set_matrix!(daf, "gene", "cell", "fraction", [0.1 0.2 0.3; 0.4 0.5 0.6]; relayout = false)
            @test get_query(view, ". ?") == Set(["version", "species"])
            @test get_query(view, "@ ?") == Set(["batch", "cell", "gene"])
            @test get_query(view, "@ cell : ?") == Set(["age", "batch", "is_old"])
            @test get_query(view, "@ cell @ gene :: ?") == Set(["UMIs", "fraction"])

            # The version counters of the properties and names of a hidden axis don't change.
            cells_view = viewer(daf; name = "cells!", axes = ["cell" => "="], data = [VIEW_ALL_VECTORS])
            @test vector_version_counter(cells_view, "gene", "is_marker") == 0
            @test matrix_version_counter(cells_view, "cell", "gene", "UMIs") == 0
            Formats = DataAxesFormats.Formats
            @test Formats.format_get_version_counter(cells_view, Formats.vectors_set_cache_key("gene")) == 0
            @test Formats.format_get_version_counter(
                cells_view,
                Formats.matrices_set_cache_key("cell", "gene"; relayout = true),
            ) == 0
            @test Formats.format_get_version_counter(cells_view, (Formats.CachedQuery, ". ?", :value)) == 0

            # An identity matrix of a view is cached by its base, in both layouts.
            Formats.with_data_read_lock(view, "test") do
                @test Formats.format_has_cached_matrix(view, "gene", "cell", "UMIs") ==
                      Formats.format_has_cached_matrix(daf, "gene", "cell", "UMIs")
                @test Formats.format_matrix_cache_format(view, "cell", "gene", "UMIs") ===
                      Formats.format_matrix_cache_format(daf, "cell", "gene", "UMIs")
                return nothing
            end
            return nothing
        end

        nested_test("relayout") do
            add_axis!(daf, "gene", ["X", "Y"])
            set_matrix!(daf, "cell", "gene", "UMIs", [1 2; 3 4; 5 6]; relayout = false)
            view = viewer(daf; name = "view!", axes = ["cell" => "@ cell", "gene" => "="], data = [VIEW_ALL_MATRICES])
            @test get_matrix(view, "gene", "cell", "UMIs") == [1 3 5; 2 4 6]

            set_matrix!(daf, "cell", "gene", "UMIs", [1 2; 3 0; 5 6]; overwrite = true, relayout = false)
            @test get_matrix(view, "gene", "cell", "UMIs") == [1 3 5; 2 0 6]
            return nothing
        end
    end

    nested_test("none") do
        view = viewer(daf; name = "read_only")
        @test view isa DafReadOnly
        @test view.daf === daf
        @test viewer(view) === view
        renamed = viewer(view; name = "renamed")
        @test renamed isa DafReadOnly
        @test renamed.daf === daf
    end

    nested_test("scalar") do
        set_scalar!(daf, "version", "1.0")
        add_axis!(daf, "cell", ["X", "Y"])
        set_vector!(daf, "cell", "age", [1, 2])

        nested_test("copy") do
            view = viewer(read_only(daf); name = "view!", data = [VIEW_ALL_SCALARS])
            @test read_only(view) === view
            @test brief(view) == "View MemoryDaf view!"
            @test scalars_set(view) == Set(["version"])
            @test get_scalar(view, "version") == "1.0"
            renamed = read_only(view; name = "renamed")
            @test renamed !== view
        end

        nested_test("reduction") do
            view = viewer(daf; data = (; sum_ages = "@ cell : age >> Sum"))
            @test scalars_set(view) == Set(["sum_ages"])
            @test get_scalar(view, "sum_ages") == 3
        end

        nested_test("vector") do
            view = viewer(daf; name = "view!", data = ["sum_ages" => "@ cell : age"])
            @test_throws chomp("""
                               vector query: @ cell : age
                               for the scalar: sum_ages
                               for the view: view!
                               of the daf data: memory!
                               """) get_scalar(view, "sum_ages")
        end

        nested_test("hidden") do
            view = viewer(daf; data = [VIEW_ALL_SCALARS, "version" => nothing])
            @test isempty(scalars_set(view))
            @test !has_scalar(view, "version")
        end

        nested_test("!*") do
            @test_throws chomp("""
                               invalid wildcard scalar query: version
                               query for wildcard must be one of: "=", nothing
                               for the view: view!
                               of the daf data: memory!
                               """) viewer(daf; name = "view!", axes = [VIEW_ALL_AXES], data = ["*" => "version"])
        end
    end

    nested_test("axis") do
        add_axis!(daf, "cell", ["X", "Y"])
        add_axis!(daf, "gene", ["A", "B", "C"])
        set_vector!(daf, "gene", "is_marker", [true, false, true])

        nested_test("copy") do
            view = viewer(daf; axes = (cell = "=", gene = "="))
            @test axes_set(view) == Set(["cell", "gene"])
        end

        nested_test("hidden") do
            view = viewer(daf; axes = [VIEW_ALL_AXES, "cell" => nothing])
            @test axes_set(view) == Set(["gene"])
            @test !has_axis(view, "cell")
            view = viewer(daf; axes = (; cell = "="))
            @test !has_axis(view, "gene")
        end

        nested_test("masked") do
            view = viewer(daf; axes = ["gene" => "@ gene [ is_marker ]"])
            @test axis_vector(view, "gene") == ["A", "C"]
        end

        nested_test("scalar") do
            view = viewer(daf; name = "view!", axes = ["gene" => "@ gene : is_marker >> Sum"])
            @test_throws chomp("""
                               not an axis query: @ gene : is_marker >> Sum
                               for the axis: gene
                               for the view: view!
                               of the daf data: memory!
                               """) axis_vector(view, "gene")
        end

        nested_test("vector") do
            set_vector!(daf, "cell", "age", [1, 2])
            view = viewer(daf; name = "view!", axes = ["cell" => "@ cell : age"])
            @test_throws chomp("""
                               not an axis query: @ cell : age
                               for the axis: cell
                               for the view: view!
                               of the daf data: memory!
                               """) axis_vector(view, "cell")
        end

        nested_test("invalid") do
            @test_throws "invalid ViewAxis: \"gene\" => 1" viewer(daf; axes = ["gene" => 1])
        end
    end

    nested_test("vector") do
        add_axis!(daf, "cell", ["X", "Y", "Z"])
        set_vector!(daf, "cell", "age", [1, 2, 3])
        set_vector!(daf, "cell", "batch", [1, 2, 2])

        nested_test("copy") do
            view = viewer(daf; name = "view!", axes = [VIEW_ALL_AXES], data = [VIEW_ALL_VECTORS])
            @test vectors_set(view, "cell") == Set(["age", "batch"])
            @test get_vector(view, "cell", "age") == [1, 2, 3]
            @test get_vector(view, "cell", "batch") == [1, 2, 2]
        end

        nested_test("!*") do
            nested_test("axis") do
                @test_throws chomp("""
                                   invalid wildcard vector query: age
                                   query for wildcard must be one of: "=", nothing
                                   for the vector property: *
                                   for the vector axis: cell
                                   for the view: view!
                                   of the daf data: memory!
                                   """) viewer(
                    daf;
                    name = "view!",
                    axes = [VIEW_ALL_AXES],
                    data = [("cell", "*") => "age"],
                )
            end

            nested_test("property") do
                @test_throws chomp("""
                                   invalid wildcard vector query: age
                                   query for wildcard must be one of: "=", nothing
                                   for the vector property: age
                                   for the vector axis: *
                                   for the view: view!
                                   of the daf data: memory!
                                   """) viewer(
                    daf;
                    name = "view!",
                    axes = [VIEW_ALL_AXES],
                    data = [("*", "age") => "age"],
                )
            end
        end

        nested_test("missing") do
            view = viewer(daf; name = "view!", axes = ["cell" => nothing], data = [("cell", "age") => "="])
            @test_throws chomp("""
                               missing axis: cell
                               for the vector: age
                               of the daf data: view!
                               """) get_vector(view, "cell", "age")
        end

        nested_test("hidden") do
            view = viewer(daf; axes = [VIEW_ALL_AXES], data = [VIEW_ALL_VECTORS, ("cell", "age") => nothing])
            @test vectors_set(view, "cell") == Set(["batch"])
            @test get_vector(view, "cell", "batch") == [1, 2, 2]
            @test !has_vector(view, "cell", "age")
            view = viewer(daf; axes = [VIEW_ALL_AXES], data = [("cell", "age") => "="])
            @test !has_vector(view, "cell", "batch")
        end

        nested_test("renamed") do
            view = viewer(daf; axes = [VIEW_ALL_AXES], data = [("cell", "day") => ": age"])
            @test vectors_set(view, "cell") == Set(["day"])
            @test get_vector(view, "cell", "day") == [1, 2, 3]
        end

        nested_test("masked") do
            set_vector!(daf, "cell", "batch", ["U", "V", "V"]; overwrite = true)
            nested_test("()") do
                view = viewer(daf; axes = ["cell" => "@ cell [ batch = V ]"], data = [("cell", "age") => "="])
                @test vectors_set(view, "cell") == Set(["age"])
                @test get_vector(view, "cell", "age") == [2, 3]
            end

            nested_test("query") do
                add_axis!(daf, "batch", ["U", "V"])
                set_vector!(daf, "batch", "sex", ["M", "F"])

                add_axis!(daf, "gene", ["A", "B"])
                set_matrix!(daf, "cell", "gene", "UMIs", [0 1; 2 3; 4 5])
                view = viewer(
                    daf;
                    axes = ["cell" => "@ cell [ batch = V ]"],
                    data = [("cell", "total_UMIs") => "@ gene @ __axis__ :: UMIs >- Sum"],
                )
                @test get_vector(view, "cell", "total_UMIs") == [5, 9]
            end

            nested_test("reused_query") do
                add_axis!(daf, "batch", ["U", "V"])
                set_vector!(daf, "batch", "sex", ["M", "F"])

                add_axis!(daf, "gene", ["A", "B"])
                set_matrix!(daf, "cell", "gene", "UMIs", [0 1; 2 3; 4 5])
                query = q"@ gene @ __axis__ :: UMIs >- Sum"
                first_view =
                    viewer(daf; axes = ["cell" => "@ cell [ batch = V ]"], data = [("cell", "total_UMIs") => query])
                @test get_vector(first_view, "cell", "total_UMIs") == [5, 9]
                second_view = viewer(daf; axes = [VIEW_ALL_AXES], data = [("cell", "total_UMIs") => query])
                @test get_vector(second_view, "cell", "total_UMIs") == [1, 5, 9]
            end
        end

        nested_test("reduced") do
            add_axis!(daf, "gene", ["A", "B"])
            set_matrix!(daf, "cell", "gene", "UMIs", [0 1; 2 3; 4 5])
            view =
                viewer(daf; axes = [VIEW_ALL_AXES], data = [("cell", "total_umis") => "@ cell @ gene :: UMIs >| Sum"])
            @test get_vector(view, "cell", "total_umis") == [1, 5, 9]
        end

        nested_test("matrix") do
            add_axis!(daf, "gene", ["A", "B"])
            set_matrix!(daf, "cell", "gene", "UMIs", [0 1; 2 3; 4 5])
            view = viewer(
                daf;
                name = "view!",
                axes = [VIEW_ALL_AXES],
                data = [("cell", "total_umis") => "@ __axis__ @ gene :: UMIs"],
            )
            @test_throws chomp("""
                               matrix query: @ cell @ gene :: UMIs
                               for the vector: total_umis
                               for the axis: cell
                               for the view: view!
                               of the daf data: memory!
                               """) get_vector(view, "cell", "total_umis")
        end
    end

    nested_test("matrix") do
        add_axis!(daf, "cell", ["X", "Y"])
        add_axis!(daf, "gene", ["A", "B", "C"])
        set_vector!(daf, "gene", "is_marker", [true, false, true])
        set_matrix!(daf, "cell", "gene", "UMIs", [0 1 2; 3 4 5])

        nested_test("copy") do
            view = viewer(daf; axes = [VIEW_ALL_AXES], data = [VIEW_ALL_MATRICES])
            @test matrices_set(view, "gene", "cell"; relayout = false) == Set(["UMIs"])
            @test matrices_set(view, "cell", "gene"; relayout = false) == Set(["UMIs"])
            @test get_matrix(view, "cell", "gene", "UMIs") == [0 1 2; 3 4 5]
            @test get_matrix(view, "gene", "cell", "UMIs") == [0 3; 1 4; 2 5]
        end

        nested_test("!*") do
            nested_test("rows_axis") do
                @test_throws chomp("""
                                   invalid wildcard matrix query: UMIs
                                   query for wildcard must be one of: "=", nothing
                                   for the matrix property: UMIs
                                   for the rows axis: *
                                   for the columns axis: gene
                                   for the view: view!
                                   of the daf data: memory!
                                   """) viewer(
                    daf;
                    name = "view!",
                    axes = [VIEW_ALL_AXES],
                    data = [("*", "gene", "UMIs") => "UMIs"],
                )
            end

            nested_test("columns_axis") do
                @test_throws chomp("""
                                   invalid wildcard matrix query: UMIs
                                   query for wildcard must be one of: "=", nothing
                                   for the matrix property: UMIs
                                   for the rows axis: cell
                                   for the columns axis: *
                                   for the view: view!
                                   of the daf data: memory!
                                   """) viewer(
                    daf;
                    name = "view!",
                    axes = [VIEW_ALL_AXES],
                    data = [("cell", "*", "UMIs") => "UMIs"],
                )
            end

            nested_test("property") do
                @test_throws chomp("""
                                   invalid wildcard matrix query: UMIs
                                   query for wildcard must be one of: "=", nothing
                                   for the matrix property: *
                                   for the rows axis: cell
                                   for the columns axis: gene
                                   for the view: view!
                                   of the daf data: memory!
                                   """) viewer(
                    daf;
                    name = "view!",
                    axes = [VIEW_ALL_AXES],
                    data = [("cell", "gene", "*") => "UMIs"],
                )
            end
        end

        nested_test("query") do
            view = viewer(daf; axes = [VIEW_ALL_AXES], data = [("cell", "gene", "UMIs") => ":: UMIs % Abs"])
            @test matrices_set(view, "gene", "cell"; relayout = true) == Set(["UMIs"])
            @test matrices_set(view, "cell", "gene"; relayout = false) == Set(["UMIs"])
            @test get_matrix(view, "cell", "gene", "UMIs") == [0 1 2; 3 4 5]
            @test get_matrix(view, "gene", "cell", "UMIs") == [0 3; 1 4; 2 5]
        end

        nested_test("hidden") do
            view = viewer(daf; axes = [VIEW_ALL_AXES], data = [VIEW_ALL_MATRICES, ("cell", "gene", "UMIs") => nothing])
            @test isempty(matrices_set(view, "gene", "cell"))
            @test !has_matrix(view, "gene", "cell", "UMIs")
            view = viewer(daf; axes = [VIEW_ALL_AXES], data = [("cell", "gene", "fraction") => "="])
            @test !has_matrix(view, "gene", "cell", "UMIs")
        end

        nested_test("masked") do
            view = viewer(daf; axes = ["cell" => "=", "gene" => "@ gene [ is_marker ]"], data = [VIEW_ALL_MATRICES])
            @test matrices_set(view, "gene", "cell"; relayout = false) == Set(["UMIs"])
            @test matrices_set(view, "cell", "gene"; relayout = false) == Set(["UMIs"])
            @test get_matrix(view, "cell", "gene", "UMIs") == [0 2; 3 5]
            @test get_matrix(view, "gene", "cell", "UMIs") == [0 3; 2 5]
        end

        nested_test("vector") do
            view = viewer(
                daf;
                name = "view!",
                axes = [VIEW_ALL_AXES],
                data = [("cell", "gene", "UMIs") => ":: UMIS >| Sum"],
            )
            @test_throws chomp("""
                               matrix query: @ cell @ gene :: UMIS >| Sum
                               for the matrix: UMIs
                               for the rows axis: cell
                               and the columns axis: gene
                               for the view: view!
                               of the daf data: memory!
                               """) get_matrix(view, "cell", "gene", "UMIs")
        end
    end

    nested_test("requires_relayout") do
        add_axis!(daf, "cell", ["A", "B"])
        add_axis!(daf, "gene", ["X", "Y", "Z"])
        set_vector!(daf, "cell", "batch", ["U", "V"])
        set_vector!(daf, "cell", "age", [-1.0, 2.0])
        set_matrix!(daf, "gene", "cell", "UMIs", [1 2; 3 4; 5 6]; relayout = false)
        add_axis!(daf, "batch", ["U", "V", "W"])
        set_vector!(daf, "batch", "sex", ["Male", "Female", "Male"])

        view = viewer(
            daf;
            name = "view!",
            axes = ["obs" => "@ cell", "var" => "@ gene"],
            data = [ALL_SCALARS => nothing, VIEW_ALL_VECTORS, ("obs", "var", "X") => ":: UMIs"],
        )

        nested_test("()") do
            @test description(view) == """
                name: view!
                type: View
                base: MemoryDaf memory!
                axes:
                  obs: 2 entries
                  var: 3 entries
                vectors:
                  obs:
                    age: 2 x Float64 (Dense)
                    batch: 2 x Str (Dense)
                matrices:
                  var,obs:
                    X: 3 x 2 x Int64 (Dense)
                """
        end

        nested_test("deep") do
            @test description(view; deep = true) == """
                name: view!
                type: View
                axes:
                  obs: 2 entries
                  var: 3 entries
                vectors:
                  obs:
                    age: 2 x Float64 (Dense)
                    batch: 2 x Str (Dense)
                matrices:
                  var,obs:
                    X: 3 x 2 x Int64 (Dense)
                base:
                  name: memory!
                  type: MemoryDaf
                  axes:
                    batch: 3 entries
                    cell: 2 entries
                    gene: 3 entries
                  vectors:
                    batch:
                      sex: 3 x Str (Dense)
                    cell:
                      age: 2 x Float64 (Dense)
                      batch: 2 x Str (Dense)
                  matrices:
                    gene,cell:
                      UMIs: 3 x 2 x Int64 (Dense)
                """
        end

        nested_test("realized") do
            obs_var = get_matrix(view, "obs", "var", "X")
            var_obs = get_matrix(view, "var", "obs", "X")
            @test get_matrix(view, "obs", "var", "X").array === obs_var.array
            @test get_matrix(view, "var", "obs", "X").array == var_obs.array

            # The view holds `X` in one layout; reading the other transposes it into the cache, which is not data of the
            # view, so what the view says it has does not depend on what was read from it.
            @test description(view) == """
                name: view!
                type: View
                base: MemoryDaf memory!
                axes:
                  obs: 2 entries
                  var: 3 entries
                vectors:
                  obs:
                    age: 2 x Float64 (Dense)
                    batch: 2 x Str (Dense)
                matrices:
                  var,obs:
                    X: 3 x 2 x Int64 (Dense)
                """
        end
    end

    nested_test("tensor") do
        add_axis!(daf, "cell", ["X", "Y"])
        add_axis!(daf, "gene", ["A", "B", "C"])
        add_axis!(daf, "batch", ["U", "V"])
        set_matrix!(daf, "gene", "cell", "U_is_high", [true false; false true; true false]; relayout = false)
        set_matrix!(daf, "gene", "cell", "V_is_high", [true true; false false; true false]; relayout = false)

        nested_test("set") do
            @test matrices_set(daf, "gene", "cell") == Set(["/batch/_is_high"])
            @test matrices_set(daf, "gene", "cell"; tensors = false) == Set(["U_is_high", "V_is_high"])
        end

        nested_test("all_data") do
            view = viewer(daf; name = "view!", data = VIEW_ALL_DATA)
            @test matrices_set(view, "gene", "cell"; tensors = false) == Set(["U_is_high", "V_is_high"])
            @test matrices_set(view, "gene", "cell") == Set(["/batch/_is_high"])
            copied = MemoryDaf(; name = "copied!")
            copy_all!(; source = view, destination = copied)
            @test get_matrix(copied, "gene", "cell", "V_is_high") == [true true; false false; true false]
        end

        nested_test("hidden") do
            view = viewer(
                daf;
                name = "view!",
                axes = [VIEW_ALL_AXES, "batch" => nothing],
                data = [("batch", "cell", "gene", "is_high") => "="],
            )
            @test_throws chomp("""
                               hidden tensor main axis: batch
                               for the matrix: is_high
                               for the rows axis: cell
                               for the columns axis: gene
                               for the view: view!
                               of the daf data: memory!
                               """) matrices_set(view, "cell", "gene")

            view = viewer(
                daf;
                name = "view!",
                axes = [VIEW_ALL_AXES],
                data = [VIEW_ALL_DATA..., ("batch", "cell", "gene", "is_high") => nothing],
            )
            @assert !has_matrix(view, "cell", "gene", "U_is_high")
        end

        nested_test("separator") do
            set_matrix!(daf, "gene", "cell", "Uxis_high", [true false; false true; true false]; relayout = false)
            set_matrix!(daf, "gene", "cell", "is_high", [true false; false true; true false]; relayout = false)
            set_matrix!(daf, "gene", "cell", "U_is_low", [true false; false true; true false]; relayout = false)
            view = viewer(
                daf;
                name = "view!",
                axes = [VIEW_ALL_AXES],
                data = [VIEW_ALL_DATA..., ("batch", "cell", "gene", "is_high") => nothing],
            )
            @test !has_matrix(view, "cell", "gene", "U_is_high")
            @test has_matrix(view, "cell", "gene", "Uxis_high")
            @test has_matrix(view, "cell", "gene", "U_is_low")
            view = viewer(
                daf;
                name = "view!",
                axes = [VIEW_ALL_AXES],
                data = [("batch", "cell", "gene", "is_high") => "="],
            )
            @test matrices_set(view, "cell", "gene"; tensors = false) == Set(["U_is_high", "V_is_high"])
        end

        nested_test("dense") do
            view = viewer(
                daf;
                name = "view!",
                axes = [VIEW_ALL_AXES],
                data = [("batch", "cell", "gene", "is_high") => "="],
            )
            @test description(view) == """
                name: view!
                type: View
                base: MemoryDaf memory!
                axes:
                  batch: 2 entries
                  cell: 2 entries
                  gene: 3 entries
                tensors:
                  batch:
                    gene,cell:
                      is_high: 2 X 3 x 2 x Bool (Dense); 6 (50%) true
                """

            @test description(view; tensors = false) == """
                name: view!
                type: View
                base: MemoryDaf memory!
                axes:
                  batch: 2 entries
                  cell: 2 entries
                  gene: 3 entries
                matrices:
                  gene,cell:
                    U_is_high: 3 x 2 x Bool (Dense); 3 (50%) true
                    V_is_high: 3 x 2 x Bool (Dense); 3 (50%) true
                """
        end

        nested_test("sparse") do
            set_matrix!(
                daf,
                "gene",
                "cell",
                "U_is_high",
                SparseMatrixCSC([true false; false true; true false]);
                overwrite = true,
                relayout = false,
            )
            set_matrix!(
                daf,
                "gene",
                "cell",
                "V_is_high",
                SparseMatrixCSC([false true; false false; true false]);
                overwrite = true,
                relayout = false,
            )
            view = viewer(
                daf;
                name = "view!",
                axes = [VIEW_ALL_AXES],
                data = [("batch", "cell", "gene", "is_high") => "="],
            )
            @test description(view) == """
                name: view!
                type: View
                base: MemoryDaf memory!
                axes:
                  batch: 2 entries
                  cell: 2 entries
                  gene: 3 entries
                tensors:
                  batch:
                    gene,cell:
                      is_high: 2 X 3 x 2 x Bool (Sparse 5 [Int64]); 42% non-zero
                """

            @test description(view; tensors = false) == """
                name: view!
                type: View
                base: MemoryDaf memory!
                axes:
                  batch: 2 entries
                  cell: 2 entries
                  gene: 3 entries
                matrices:
                  gene,cell:
                    U_is_high: 3 x 2 x Bool (Sparse 3 [Int64]); 50% non-zero
                    V_is_high: 3 x 2 x Bool (Sparse 2 [Int64]); 33% non-zero
                """
        end

        nested_test("both") do
            set_matrix!(
                daf,
                "gene",
                "cell",
                "U_is_high",
                SparseMatrixCSC([true false; false true; true false]);
                overwrite = true,
                relayout = false,
            )
            view = viewer(
                daf;
                name = "view!",
                axes = [VIEW_ALL_AXES],
                data = [("batch", "cell", "gene", "is_high") => "="],
            )
            @test description(view) == """
                name: view!
                type: View
                base: MemoryDaf memory!
                axes:
                  batch: 2 entries
                  cell: 2 entries
                  gene: 3 entries
                tensors:
                  batch:
                    gene,cell:
                      is_high:
                      - 1 X 3 x 2 x Bool (Dense); 3 (50%) true
                      - 1 X 3 x 2 x Bool (Sparse 3 [Int64]); 50% non-zero
                """

            @test description(view; tensors = false) == """
                name: view!
                type: View
                base: MemoryDaf memory!
                axes:
                  batch: 2 entries
                  cell: 2 entries
                  gene: 3 entries
                matrices:
                  gene,cell:
                    U_is_high: 3 x 2 x Bool (Sparse 3 [Int64]); 50% non-zero
                    V_is_high: 3 x 2 x Bool (Dense); 3 (50%) true
                """
        end

        nested_test("!") do
            view = viewer(
                daf;
                name = "view!",
                axes = [VIEW_ALL_AXES],
                data = [("batch", "cell", "gene", "is_high") => nothing],
            )
            @test description(view) == """
                name: view!
                type: View
                base: MemoryDaf memory!
                axes:
                  batch: 2 entries
                  cell: 2 entries
                  gene: 3 entries
                """
        end

        nested_test("!*") do
            @test_throws chomp("""
                               unsupported tensor wildcard
                               for the matrix: is_high
                               for the main axis: batch
                               and the rows axis: *
                               and the columns axis: gene
                               for the view: view!
                               of the daf data: memory!
                               """) viewer(
                daf;
                name = "view!",
                axes = [VIEW_ALL_AXES],
                data = [("batch", "*", "gene", "is_high") => "="],
            )
        end

        nested_test("!query") do
            @test_throws chomp("""
                               unsupported tensor query: foo
                               query for tensor must be one of: "=", nothing
                               for the matrix: is_high
                               for the main axis: batch
                               and the rows axis: cell
                               and the columns axis: gene
                               for the view: view!
                               of the daf data: memory
                               """) viewer(
                daf;
                name = "view!",
                axes = [VIEW_ALL_AXES],
                data = [("batch", "cell", "gene", "is_high") => "foo"],
            )
        end
    end
end
