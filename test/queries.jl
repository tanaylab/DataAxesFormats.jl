import DataAxesFormats.Registry.@query_operation
import DataAxesFormats.Registry.ReductionOperation
import DataAxesFormats.Registry.compute_reduction
import DataAxesFormats.Registry.reduction_result_type
import DataAxesFormats.Tokens.Token

# A reduction operation that implements neither the streaming nor the buffer protocol, so a grouped reduction computes
# it on the values of each group.
struct TestMaximum <: ReductionOperation end
@query_operation TestMaximum

function TestMaximum(::Token, ::Dict{String, Token})::TestMaximum
    return TestMaximum()
end

function compute_reduction(::TestMaximum, input::StorageMatrix, axis::Integer)::StorageVector
    return vec(maximum(input; dims = axis))
end

function compute_reduction(::TestMaximum, input::Union{StorageVector, StorageMatrix})::StorageReal
    return maximum(input)
end

function reduction_result_type(::TestMaximum, eltype::Type)::Type
    return eltype
end

function get_result(
    daf::DafReader,
    query::Union{String, Query};
    cache::Bool = true,
    axis_name::Maybe{AbstractString} = nothing,
    requires_relayout::Bool = false,
)::Any
    if axis_name === nothing
        @test !is_axis_query(query)
    else
        @test is_axis_query(query)
        @test query_axis_name(query) == axis_name
    end

    @test has_query(daf, query)
    @test query_requires_relayout(daf, query) == requires_relayout

    value = query |> get_query(daf; cache)

    if value isa AbstractSet{<:AbstractString}
        @test query_result_dimensions(query) == -1
        names = collect(value)
        sort!(names)
        return names

    elseif value isa NamedVector
        @test query_result_dimensions(query) == 1
        return (value.dimnames[1], [(name => value[name]) for name in keys(value.dicts[1])])

    elseif value isa AbstractVector{<:AbstractString}
        @test query_result_dimensions(query) == 1  # UNTESTED
        return value  # UNTESTED

    elseif value isa NamedMatrix
        @test query_result_dimensions(query) == 2
        return (
            value.dimnames,
            [(row, column) => value[row, column] for row in keys(value.dicts[1]) for column in keys(value.dicts[2])],
        )
    else
        @test query_result_dimensions(query) == 0
        return value
    end
end

function test_is_not_relayouted(
    daf::DafReader,
    rows_axis::AbstractString,
    columns_axis::AbstractString,
    name::AbstractString,
)::Nothing
    DataAxesFormats.Formats.with_data_read_lock(daf, "test") do
        @test !DataAxesFormats.Formats.format_has_cached_matrix(daf, rows_axis, columns_axis, name)
        return nothing
    end
    return nothing
end

function test_invalid(daf::DafReader, query::Union{AbstractString, Query}, message::AbstractString)::Nothing
    message = chomp(message)
    @test_throws message query_result_dimensions(query)
    @test_throws (message * "\nfor the daf data: memory!") with_unwrapping_exceptions() do
        return daf[query]
    end
    has_no_query = true
    try
        has_no_query = !has_query(daf, query)
    catch
        @test_throws (message * "\nfor the daf data: memory!") with_unwrapping_exceptions() do
            return has_query(daf, query)
        end
    end
    @test has_no_query
    return nothing
end

function test_invalid(  # UNTESTED
    daf::DafReader,
    query::Union{AbstractString, Query},
    dimensions::Int,
    message::AbstractString,
)::Nothing
    @test query_result_dimensions(query) == dimensions
    @test_throws message with_unwrapping_exceptions() do
        return daf[query]
    end
    return nothing
end

# While the query's computation is pending, run `wait_for_query` in another task. Then fail the computation, as the
# cache does: delete its entry, then mark it done. The waiting task must compute the query itself.
function test_failed_pending_query(daf::DafReader, wait_for_query::Function)::Nothing
    query_sequence = DataAxesFormats.Queries.as_query_sequence(q"@ cell [ is_doublet ] : age")
    cache_key = (DataAxesFormats.Formats.CachedQuery, "$(query_sequence)", :value)
    pending_result = DataAxesFormats.Formats.PendingResult()
    daf.internal.cache[cache_key] =
        DataAxesFormats.Formats.CacheEntry(DataAxesFormats.Formats.QueryData, pending_result)
    @test occursin("(QueryData) pending", description(daf; cache = true))
    waiting_task = Threads.@spawn wait_for_query()
    sleep(1)
    delete!(daf.internal.cache, cache_key)
    pending_result.is_done[] = true
    notify(pending_result.done_event)
    @test fetch(waiting_task) == [0]
    return nothing
end

nested_test("queries") do
    daf = MemoryDaf(; name = "memory!")

    nested_test("invalid") do
        add_axis!(daf, "cell", ["A", "B"])

        nested_test("!operator") do
            @test_throws chomp("""
                               expected: operator
                               in: cell
                               at: \u25b2\u25b2\u25b2\u25b2
                               """) parse_query("cell")
            return nothing
        end

        nested_test("!value") do
            @test_throws chomp("""
                               expected: value
                               in: >>
                               at:   \u25b2
                               """) parse_query(">>")
            return nothing
        end

        nested_test("~value") do
            @test_throws chomp("""
                               expected: value
                               in: >> .
                               at:    \u25b2
                               """) parse_query(">> .")
            return nothing
        end

        nested_test("partial") do
            add_axis!(daf, "gene", ["X", "Y", "Z"])
            test_invalid(daf, q"@ cell @ gene", "invalid query: @ cell @ gene")
            return nothing
        end

        nested_test("unexpected") do
            nested_test("mask") do
                set_scalar!(daf, "score", 1.0)
                test_invalid(daf, q". score [ is_first ]", chomp("""
                                                                 invalid operation(s)
                                                                 in the query: . score [ is_first ]
                                                                 at location:         \u25b2
                                                                 """))
                return nothing
            end
        end

        nested_test("operation") do
            @test_throws chomp("""
                         unknown eltwise operation: Frobulate
                         in: . score % Frobulate
                         at:           \u25b2\u25b2\u25b2\u25b2\u25b2\u25b2\u25b2\u25b2\u25b2
                         """) parse_query(". score % Frobulate")
        end

        nested_test("parameter") do
            @test_throws chomp("""
                         the parameter: phase
                         does not exist for the operation: Log
                         in: . score % Log phase 2
                         at:               \u25b2\u25b2\u25b2\u25b2\u25b2
                         """) parse_query(". score % Log phase 2")
        end

        nested_test("parameters") do
            @test_throws chomp("""
                         repeated parameter: base
                         for the operation: Log
                         in: . score % Log base pi base e
                         at:                       \u25b2\u25b2\u25b2\u25b2
                         """) parse_query(". score % Log base pi base e")
        end
    end

    nested_test("empty") do
        @test string(parse_query("@ metacell != ''")) == "@ metacell != ''"
    end

    nested_test("combine") do
        nested_test("one") do
            @test string(LookupScalar("score")) == ". score"
        end

        nested_test("two") do
            nested_test("()") do
                @test string(QuerySequence(Axis("cell"), LookupVector("age"))) == "@ cell : age"
            end

            nested_test("str") do
                @test string(Axis("cell") |> ": age") == "@ cell : age"
                @test string("@ cell" |> LookupVector("age")) == "@ cell : age"
            end
        end

        nested_test("three") do
            @test string(Axis("cell") |> Axis("gene") |> LookupMatrix("UMIs")) == "@ cell @ gene :: UMIs"
            @test string(Axis("cell") |> (Axis("gene") |> LookupMatrix("UMIs"))) == "@ cell @ gene :: UMIs"
        end

        nested_test("four") do
            @test string(Axis("cell") |> Axis("gene") |> LookupMatrix("UMIs") |> Sum()) ==
                  "@ cell @ gene :: UMIs >> Sum"
            @test string((Axis("cell") |> Axis("gene")) |> (LookupMatrix("UMIs") |> Sum())) ==
                  "@ cell @ gene :: UMIs >> Sum"
        end
    end

    nested_test("cache") do
        add_axis!(daf, "cell", ["A", "B"])
        set_vector!(daf, "cell", "is_doublet", [true, false])
        set_vector!(daf, "cell", "age", [0, 1])

        nested_test("()") do
            @test get_result(daf, q"@ cell [ is_doublet ] : age") == ("cell", ["A" => 0])
            masked = daf[q"@ cell [ is_doublet ] : age"]
            remasked = daf[q"@ cell [ is_doublet ] : age"]
            @test remasked === masked
        end

        nested_test("!") do
            @test get_result(daf, q"@ cell [ is_doublet ] : age"; cache = false) == ("cell", ["A" => 0])
            masked = get_query(daf, q"@ cell [ is_doublet ] : age"; cache = false)
            remasked = daf[q"@ cell [ is_doublet ] : age"]
            @test remasked == masked
            @test remasked !== masked
        end

        nested_test("dependency") do
            @test get_query(daf, q"@ cell [ is_doublet ] : age") == [0]
            set_vector!(daf, "cell", "age", [2, 3]; overwrite = true)
            @test get_query(daf, q"@ cell [ is_doublet ] : age") == [2]
            set_vector!(daf, "cell", "is_doublet", [false, true]; overwrite = true)
            @test get_query(daf, q"@ cell [ is_doublet ] : age") == [3]
        end

        nested_test("pending") do
            test_failed_pending_query(daf, () -> get_query(daf, q"@ cell [ is_doublet ] : age"; cache = false))
            return nothing
        end

        nested_test("failed_pending") do
            test_failed_pending_query(daf, () -> get_query(daf, q"@ cell [ is_doublet ] : age"))
            return nothing
        end

        nested_test("failed") do
            @test_throws "missing vector: weight" get_query(daf, q"@ cell : weight")
            @test !occursin("pending", description(daf; cache = true))
            set_vector!(daf, "cell", "weight", [1.5, 2.5])
            @test get_query(daf, q"@ cell : weight") == [1.5, 2.5]
        end

        nested_test("empty") do
            nested_test("all") do
                @test get_result(daf, q"@ cell [ is_doublet ] : age") == ("cell", ["A" => 0])
                masked = daf[q"@ cell [ is_doublet ] : age"]
                empty_cache!(daf)
                remasked = daf[q"@ cell [ is_doublet ] : age"]
                @test remasked == masked
                @test remasked !== masked
            end

            nested_test("query") do
                @test get_result(daf, q"@ cell [ is_doublet ] : age") == ("cell", ["A" => 0])
                masked = daf[q"@ cell [ is_doublet ] : age"]
                empty_cache!(daf; clear = QueryData)
                remasked = daf[q"@ cell [ is_doublet ] : age"]
                @test remasked == masked
                @test remasked !== masked
            end

            nested_test("!query") do
                @test get_result(daf, q"@ cell [ is_doublet ] : age") == ("cell", ["A" => 0])
                masked = daf[q"@ cell [ is_doublet ] : age"]
                empty_cache!(daf; keep = QueryData)
                remasked = daf[q"@ cell [ is_doublet ] : age"]
                @test remasked === masked
            end
        end
    end

    nested_test("names") do
        nested_test("unexpected") do
            test_invalid(daf, q"? ?", chomp("""
                                            invalid operation(s)
                                            in the query: ? ?
                                            at location:  \u25b2
                                            """))
            return nothing
        end

        nested_test("scalars") do
            set_scalar!(daf, "version", "0.1.2")
            set_scalar!(daf, "species", "mouse")
            @test get_result(daf, q". ?") == ["species", "version"]
        end

        nested_test("axes") do
            add_axis!(daf, "cell", ["X", "Y"])
            add_axis!(daf, "gene", ["A", "B"])
            @test get_result(daf, "@ ?") == ["cell", "gene"]
        end

        nested_test("vectors") do
            add_axis!(daf, "gene", ["A", "B"])
            set_vector!(daf, "gene", "is_lateral", [true, false])
            set_vector!(daf, "gene", "is_marker", [true, true])
            @test get_result(daf, "@ gene : ?") == ["is_lateral", "is_marker"]
        end

        nested_test("matrices") do
            add_axis!(daf, "cell", ["X", "Y"])
            add_axis!(daf, "gene", ["A", "B"])
            set_matrix!(daf, "cell", "gene", "UMIs", [1 2; 3 4])
            @test get_result(daf, "@ cell @ gene :: ?") == ["UMIs"]
        end
    end

    nested_test("scalar") do
        nested_test("lookup") do
            nested_test("()") do
                set_scalar!(daf, "version", "0.1.2")
                @test get_result(daf, ". version") == "0.1.2"
                @test get_result(daf, parse_query("version", LookupScalar)) == "0.1.2"
            end

            nested_test("with_default") do
                nested_test("()") do
                    @test get_result(daf, ". version || 1.0") == 1.0
                end

                nested_test("string") do
                    @test get_result(daf, ". version || 1.0 String") == "1.0"
                    @test get_result(daf, ". version || foo") == "foo"
                end

                nested_test("float") do
                    @test get_result(daf, ". version || 1.0 Float32") == 1.0
                end

                nested_test("integer") do
                    @test get_result(daf, ". version || -5") === Int64(-5)
                    @test get_result(daf, ". version || 18446744073709551615") === typemax(UInt64)
                end

                nested_test("const") do
                    nested_test("pi") do
                        @test get_result(daf, ". version || pi") == Float64(pi)
                    end

                    nested_test("e") do
                        @test get_result(daf, ". version || e") == Float64(e)
                    end

                    nested_test("true") do
                        @test get_result(daf, ". version || true") == true
                    end

                    nested_test("false") do
                        @test get_result(daf, ". version || false") == false
                    end
                end

                nested_test("!int") do
                    @test_throws chomp("""
                                       invalid value: "1.0"
                                       value must be: a valid Int32
                                       for the parameter: value
                                       for the operation: ||
                                       in: . version || 1.0 Int32
                                       at:              \u25b2\u25b2\u25b2
                                       """) daf[". version || 1.0 Int32"]
                end
            end
        end

        nested_test("vector") do
            add_axis!(daf, "cell", ["X", "Y"])

            nested_test("()") do
                set_vector!(daf, "cell", "type", ["U", "V"])
                @test get_result(daf, ": type @ cell = X") == "U"
            end

            nested_test("missing") do
                @test get_result(daf, ": age || 1 @ cell = X") == 1
            end

            nested_test("reduction") do
                nested_test("()") do
                    set_vector!(daf, "cell", "age", [1, 2])
                    @test get_result(daf, "@ cell : age >> Sum") == 3
                end

                nested_test("empty") do
                    set_vector!(daf, "cell", "age", [1, 2])
                    @test get_result(daf, "@ cell [ age < 0 ] : age >> Sum || 0") == 0
                    set_vector!(daf, "cell", "count", UInt32[1, 2])
                    @test daf["@ cell [ age < 0 ] : count >> Sum || 0"] === UInt64(0)
                    set_vector!(daf, "cell", "score", [1.0, 2.0])
                    @test_throws "non-finite missing value: NaN" daf["@ cell [ age < 0 ] : score >> Sum || NaN"]
                end

                nested_test("!empty") do
                    set_vector!(daf, "cell", "age", [1, 2])
                    @test_throws chomp("""
                                       no IfMissing value specified for reducing an empty vector
                                       in the query: @ cell [ age < 0 ] : age >> Sum
                                       at location:                           \u25b2\u25b2\u25b2\u25b2\u25b2\u25b2
                                       for the daf data: memory!
                                       """) daf["@ cell [ age < 0 ] : age >> Sum"]
                end

                nested_test("!string") do
                    set_vector!(daf, "cell", "donor", ["A", "B"])
                    @test_throws chomp("""
                                       unsupported input type: String
                                       for the reduction operation: Sum
                                       in the query: @ cell : donor >> Sum
                                       at location:                 \u25b2\u25b2\u25b2\u25b2\u25b2\u25b2
                                       for the daf data: memory!
                                       """) daf["@ cell : donor >> Sum"]
                end
            end
        end

        nested_test("matrix") do
            add_axis!(daf, "cell", ["X", "Y"])
            add_axis!(daf, "gene", ["A", "B"])

            nested_test("()") do
                set_matrix!(daf, "cell", "gene", "UMIs", [0 1; 2 3])
                @test get_result(daf, ":: UMIs @ cell = Y @ gene = B") == 3
            end

            nested_test("flipped") do
                set_matrix!(daf, "gene", "cell", "UMIs", [0 2; 1 3]; relayout = false)
                @test get_result(daf, ":: UMIs @ cell = Y @ gene = B") == 3
                return test_is_not_relayouted(daf, "cell", "gene", "UMIs")
            end

            nested_test("missing") do
                @test get_result(daf, ":: UMIs || 0 @ cell = Y @ gene = B") == 0
            end

            nested_test("reduction") do
                nested_test("()") do
                    set_matrix!(daf, "cell", "gene", "UMIs", [0 1; 2 3])
                    @test get_result(daf, "@ cell @ gene :: UMIs >> Sum") == 6
                end

                nested_test("empty") do
                    set_matrix!(daf, "cell", "gene", "UMIs", [0 1; 2 3])
                    set_vector!(daf, "cell", "age", [1, 2])
                    @test get_result(daf, "@ cell [ age < 0 ] @ gene :: UMIs >> Sum || 0") == 0
                    set_matrix!(daf, "cell", "gene", "counts", UInt32[0 1; 2 3])
                    @test daf["@ cell [ age < 0 ] @ gene :: counts >> Sum || 0"] === UInt64(0)
                end

                nested_test("!empty") do
                    set_matrix!(daf, "cell", "gene", "UMIs", [0 1; 2 3])
                    set_vector!(daf, "cell", "age", [1, 2])
                    @test_throws chomp(
                        """
                        no IfMissing value specified for reducing an empty matrix
                        in the query: @ cell [ age < 0 ] @ gene :: UMIs >> Sum
                        at location:                                    \u25b2\u25b2\u25b2\u25b2\u25b2\u25b2
                        for the daf data: memory!
                        """,
                    ) daf["@ cell [ age < 0 ] @ gene :: UMIs >> Sum"]
                end

                nested_test("!string") do
                    set_matrix!(daf, "cell", "gene", "kind", ["A" "B"; "C" "D"])
                    @test_throws chomp("""
                                       unsupported input type: String
                                       for the reduction operation: Sum
                                       in the query: @ cell @ gene :: kind >> Sum
                                       at location:                        \u25b2\u25b2\u25b2\u25b2\u25b2\u25b2
                                       for the daf data: memory!
                                       """) daf["@ cell @gene :: kind >> Sum"]
                end
            end
        end

        nested_test("eltwise") do
            nested_test("()") do
                set_scalar!(daf, "score", -0.5)
                @test get_result(daf, ". score % Abs") == 0.5
            end

            nested_test("!string") do
                set_scalar!(daf, "version", "0.1.2")
                @test_throws chomp("""
                                   unsupported input type: String
                                   for the eltwise operation: Abs
                                   in the query: . version % Abs
                                   at location:            \u25b2\u25b2\u25b2\u25b2\u25b2
                                   """) daf[". version % Abs"]
            end
        end
    end

    nested_test("vector") do
        nested_test("axis") do
            add_axis!(daf, "gene", ["A", "B"])
            @test get_result(daf, "@ gene"; axis_name = "gene") == ("gene", ["A" => "A", "B" => "B"])
        end

        nested_test("mask") do
            nested_test("()") do
                add_axis!(daf, "gene", ["A", "B"])
                set_vector!(daf, "gene", "is_lateral", [true, false])
                @test get_result(daf, "@ gene [ is_lateral ]"; axis_name = "gene") == ("gene", ["A" => "A"])
            end

            nested_test("negated") do
                add_axis!(daf, "gene", ["A", "B"])
                set_vector!(daf, "gene", "is_lateral", [true, false])
                @test get_result(daf, "@ gene [ ! is_lateral ]"; axis_name = "gene") == ("gene", ["B" => "B"])
            end

            # A sparse vector with `UInt64` indices and fewer than 64 entries.
            nested_test("sparse_uint64") do
                add_axis!(daf, "gene", ["A", "B", "C"])
                set_vector!(daf, "gene", "is_lateral", SparseVector{Int8, UInt64}(3, UInt64[2], Int8[1]))
                @test get_result(daf, "@ gene [ is_lateral ]"; axis_name = "gene") == ("gene", ["B" => "B"])
            end

            nested_test("matrix") do
                add_axis!(daf, "cell", ["X", "Y"])
                add_axis!(daf, "gene", ["A", "B"])
                set_matrix!(daf, "gene", "cell", "UMIs", [1 0; 0 1])
                @test get_result(daf, "@ cell [ UMIs @ gene = A > 0 ]"; axis_name = "cell") == ("cell", ["X" => "X"])
                @test get_result(daf, "@ cell [ ! UMIs @ gene = A > 0 ]"; axis_name = "cell") == ("cell", ["Y" => "Y"])
            end

            nested_test("square") do
                add_axis!(daf, "cell", ["X", "Y"])
                set_matrix!(daf, "cell", "cell", "distance", [0 1; 1 0])

                nested_test("column") do
                    daf["@ cell [ distance @| X ]"]
                    @test get_result(daf, "@ cell [ distance @| X ]"; axis_name = "cell") == ("cell", ["Y" => "Y"])
                    @test get_result(daf, "@ cell [ ! distance @| X ]"; axis_name = "cell") == ("cell", ["X" => "X"])
                    @test get_result(daf, "@ cell [ distance @| Y ]"; axis_name = "cell") == ("cell", ["X" => "X"])
                    @test get_result(daf, "@ cell [ ! distance @| Y ]"; axis_name = "cell") == ("cell", ["Y" => "Y"])
                end

                nested_test("row") do
                    @test get_result(daf, "@ cell [ distance @- X ]"; axis_name = "cell") == ("cell", ["Y" => "Y"])
                    @test get_result(daf, "@ cell [ ! distance @- X ]"; axis_name = "cell") == ("cell", ["X" => "X"])
                    @test get_result(daf, "@ cell [ distance @- Y ]"; axis_name = "cell") == ("cell", ["X" => "X"])
                    @test get_result(daf, "@ cell [ ! distance @- Y ]"; axis_name = "cell") == ("cell", ["Y" => "Y"])
                end
            end

            nested_test("operation") do
                add_axis!(daf, "cell", ["LE", "LO", "HE", "HO"])
                add_axis!(daf, "gene", ["A", "B"])
                set_vector!(daf, "cell", "is_low", [true, true, false, false])
                set_vector!(daf, "cell", "is_even", [true, false, true, false])

                nested_test("and") do
                    nested_test("()") do
                        @test get_result(daf, "@ cell [ is_low & is_even ]"; axis_name = "cell") ==
                              ("cell", ["LE" => "LE"])
                        @test get_result(daf, "@ cell [ ! is_low & is_even ]"; axis_name = "cell") ==
                              ("cell", ["HE" => "HE"])
                        @test get_result(daf, "@ cell [ is_low & ! is_even ]"; axis_name = "cell") ==
                              ("cell", ["LO" => "LO"])
                        @test get_result(daf, "@ cell [ ! is_low & ! is_even ]"; axis_name = "cell") ==
                              ("cell", ["HO" => "HO"])
                    end
                end

                nested_test("or") do
                    nested_test("()") do
                        @test get_result(daf, "@ cell [ is_low | is_even ]"; axis_name = "cell") ==
                              ("cell", ["LE" => "LE", "LO" => "LO", "HE" => "HE"])
                        @test get_result(daf, "@ cell [ ! is_low | is_even ]"; axis_name = "cell") ==
                              ("cell", ["LE" => "LE", "HE" => "HE", "HO" => "HO"])
                        @test get_result(daf, "@ cell [ is_low | ! is_even ]"; axis_name = "cell") ==
                              ("cell", ["LE" => "LE", "LO" => "LO", "HO" => "HO"])
                        @test get_result(daf, "@ cell [ ! is_low | ! is_even ]"; axis_name = "cell") ==
                              ("cell", ["LO" => "LO", "HE" => "HE", "HO" => "HO"])
                    end
                end

                nested_test("xor") do
                    nested_test("()") do
                        @test get_result(daf, "@ cell [ is_low ^ is_even ]"; axis_name = "cell") ==
                              ("cell", ["LO" => "LO", "HE" => "HE"])
                        @test get_result(daf, "@ cell [ ! is_low ^ is_even ]"; axis_name = "cell") ==
                              ("cell", ["LE" => "LE", "HO" => "HO"])
                        @test get_result(daf, "@ cell [ is_low ^ ! is_even ]"; axis_name = "cell") ==
                              ("cell", ["LE" => "LE", "HO" => "HO"])
                        @test get_result(daf, "@ cell [ ! is_low ^ ! is_even ]"; axis_name = "cell") ==
                              ("cell", ["LO" => "LO", "HE" => "HE"])
                    end
                end

                nested_test("column") do
                    set_matrix!(daf, "gene", "cell", "UMIs", [1 1 0 0; 1 0 1 0])
                    @test get_result(daf, "@ cell [ is_low & UMIs @ gene = B ]"; axis_name = "cell") ==
                          ("cell", ["LE" => "LE"])
                end

                nested_test("square") do
                    set_matrix!(daf, "cell", "cell", "distance", [0 1 1 1; 0 0 1 1; 0 0 0 1; 0 0 0 0])

                    nested_test("column") do
                        @test get_result(daf, "@ cell [ is_low & distance @| LO ]"; axis_name = "cell") ==
                              ("cell", ["LE" => "LE"])
                    end

                    nested_test("row") do
                        @test get_result(daf, "@ cell [ ! is_low & distance @- LO ]"; axis_name = "cell") ==
                              ("cell", ["HE" => "HE", "HO" => "HO"])
                    end
                end
            end
        end

        nested_test("lookup") do
            add_axis!(daf, "type", ["U", "V"])
            set_vector!(daf, "type", "color", ["red", "green"])

            nested_test("()") do
                @test get_result(daf, "@ type : color") == ("type", ["U" => "red", "V" => "green"])
            end

            # A result of all the entries of an axis uses the cached dict of the axis.
            nested_test("dict") do
                @test daf["@ type : color"].dicts[1] === axis_dict(daf, "type")
                @test daf["@ type [ color = red ] : color"].dicts[1] !== axis_dict(daf, "type")
            end

            nested_test("as_axis") do
                add_axis!(daf, "cell", ["X", "Y"])

                nested_test("implicit") do
                    set_vector!(daf, "cell", "type", ["U", "V"])
                    set_vector!(daf, "cell", "type.manual", ["V", "U"])
                    @test get_result(daf, "@ cell : type : color") == ("cell", ["X" => "red", "Y" => "green"])
                    @test get_result(daf, "@ cell : type.manual : color") == ("cell", ["X" => "green", "Y" => "red"])
                end

                nested_test("explicit") do
                    set_vector!(daf, "cell", "type", ["U", "V"])
                    set_vector!(daf, "cell", "type.manual", ["V", "U"])
                    @test get_result(daf, "@ cell : type =@ : color") == ("cell", ["X" => "red", "Y" => "green"])
                    @test get_result(daf, "@ cell : type.manual =@ : color") == ("cell", ["X" => "green", "Y" => "red"])
                end

                nested_test("named") do
                    set_vector!(daf, "cell", "manual", ["V", "U"])
                    @test get_result(daf, "@ cell : manual =@ type : color") == ("cell", ["X" => "green", "Y" => "red"])
                end
            end

            nested_test("missing") do
                @test get_result(daf, "@ type : phase || 1") == ("type", ["U" => 1, "V" => 1])
            end

            nested_test("if_not") do
                add_axis!(daf, "cell", ["A", "B", "C"])
                set_vector!(daf, "cell", "metacell", ["X", "Y", ""])
                add_axis!(daf, "metacell", ["X", "Y"])
                set_vector!(daf, "metacell", "type", ["U", ""])

                nested_test("mask") do
                    @test get_result(daf, "@ metacell : type ?? : color") == ("metacell", ["X" => "red"])
                end

                nested_test("value") do
                    @test get_result(daf, "@ metacell : type ?? blue : color") ==
                          ("metacell", ["X" => "red", "Y" => "blue"])
                    @test eltype(daf["@ metacell : type ?? blue : color"]) == String
                end

                nested_test("chained") do
                    @test get_result(daf, "@ cell : metacell ?? : type ?? : color") == ("cell", ["A" => "red"])
                    @test get_result(daf, "@ cell : metacell ?? : type ?? blue : color") ==
                          ("cell", ["A" => "red", "B" => "blue"])
                    @test get_result(daf, "@ cell : metacell ?? blue : type ?? : color") ==
                          ("cell", ["A" => "red", "C" => "blue"])
                    @test get_result(daf, "@ cell : metacell ?? blue : type ?? magenta : color") ==
                          ("cell", ["A" => "red", "B" => "magenta", "C" => "blue"])
                end

                nested_test("missing") do
                    @test get_result(daf, "@ metacell : type ?? 0 : phase || 1") == ("metacell", ["X" => 1, "Y" => 0])
                end

                nested_test("matrix") do
                    add_axis!(daf, "gene", ["A", "B"])
                    set_matrix!(daf, "type", "gene", "score", [1 2; 3 4])
                    set_matrix!(daf, "type", "type", "distance", [5 6; 7 8])

                    nested_test("column") do
                        @test get_result(daf, "@ metacell : type ?? 0 :: score @ gene = B") ==
                              ("metacell", ["X" => 2, "Y" => 0])
                    end

                    nested_test("square_column") do
                        @test get_result(daf, "@ metacell : type ?? 0 :: distance @| V") ==
                              ("metacell", ["X" => 6, "Y" => 0])
                    end

                    nested_test("square_row") do
                        @test get_result(daf, "@ metacell : type ?? 0 :: distance @- V") ==
                              ("metacell", ["X" => 7, "Y" => 0])
                    end
                end

                nested_test("!missing") do
                    set_vector!(daf, "type", "phase", [0, 1])
                    @test_throws chomp(
                        """
                        error parsing final value: foo
                        as type: Int64
                        ArgumentError("invalid base 10 digit 'f' in \\"foo\\"")
                        in the query: @ metacell : type ?? foo : phase
                        at location:                    \u25b2\u25b2\u25b2\u25b2\u25b2\u25b2\u25b2\u25b2\u25b2\u25b2\u25b2\u25b2\u25b2\u25b2
                        for the daf data: memory!
                        """,
                    ) daf["@ metacell : type ?? foo : phase"]
                end
            end
        end

        nested_test("matrix") do
            add_axis!(daf, "cell", ["X", "Y"])
            add_axis!(daf, "gene", ["A", "B", "C"])
            set_matrix!(daf, "cell", "gene", "UMIs", [0 1 2; 3 4 5])

            nested_test("column") do
                @test get_result(daf, "@ cell :: UMIs @ gene = A") == ("cell", ["X" => 0, "Y" => 3])
                @test get_result(daf, "@ gene :: UMIs @ cell = X") == ("gene", ["A" => 0, "B" => 1, "C" => 2])
            end

            nested_test("flipped_column") do
                set_matrix!(daf, "gene", "cell", "flipped_UMIs", [0 3; 1 4; 2 5]; relayout = false)
                @test get_result(daf, "@ cell :: flipped_UMIs @ gene = A") == ("cell", ["X" => 0, "Y" => 3])
                return test_is_not_relayouted(daf, "cell", "gene", "flipped_UMIs")
            end

            nested_test("reduction") do
                nested_test("column") do
                    nested_test("()") do
                        @test get_result(daf, "@ cell @ gene :: UMIs >| Sum") == ("cell", ["X" => 3, "Y" => 12])
                    end

                    # A few columns get a state per row for each of them, not for each thread.
                    nested_test("few") do
                        large_daf = MemoryDaf(; name = "large!")
                        add_axis!(large_daf, "cell", ["C$(index)" for index in 1:100_000])
                        add_axis!(large_daf, "gene", ["A", "B"])
                        values = rand(100_000, 2)
                        set_matrix!(large_daf, "cell", "gene", "value", values; relayout = false)
                        query = "@ cell @ gene :: value >| Sum"
                        @test isapprox(large_daf[query].array, vec(sum(values; dims = 2)))
                        @test @allocated(large_daf[query]) < 5_000_000
                    end

                    nested_test("empty") do
                        @test get_result(daf, "@ cell [ name = Q ] @ gene :: UMIs >| Sum || 0") ==
                              ("cell", Pair{String, Int64}[])
                        # The output has no entries, so it needs no `IfMissing`.
                        @test get_result(daf, "@ cell [ name = Q ] @ gene :: UMIs >| Sum") ==
                              ("cell", Pair{String, Int64}[])
                        @test get_result(daf, "@ cell @ gene [ name = Q ] :: UMIs >| Sum || 0") ==
                              ("cell", ["X" => 0, "Y" => 0])
                        set_matrix!(daf, "cell", "gene", "counts", UInt32[0 1 2; 3 4 5])
                        @test eltype(daf["@ cell @ gene [ name = Q ] :: counts >| Sum || 0"]) === UInt64
                    end

                    nested_test("!empty") do
                        @test_throws chomp(
                            """
                            no IfMissing value specified for reducing an empty matrix
                            in the query: @ cell @ gene [ name = Q ] :: UMIs >| Sum
                            at location:                                     \u25b2\u25b2\u25b2\u25b2\u25b2\u25b2
                            """,
                        ) daf["@ cell @ gene [ name = Q ] :: UMIs >| Sum"]
                    end

                    nested_test("!string") do
                        set_matrix!(daf, "cell", "gene", "kind", ["A" "B" "A"; "B" "A" "B"])
                        @test_throws chomp("""
                                           unsupported input type: String
                                           for the reduction operation: Sum
                                           in the query: @ cell @ gene :: kind >| Sum
                                           at location:                        \u25b2\u25b2\u25b2\u25b2\u25b2\u25b2
                                           """) daf["@ cell @ gene :: kind >| Sum"]
                    end
                end

                nested_test("row") do
                    nested_test("()") do
                        @test get_result(daf, "@ cell @ gene :: UMIs >- Sum") ==
                              ("gene", ["A" => 3, "B" => 5, "C" => 7])
                    end

                    nested_test("empty") do
                        @test get_result(daf, "@ cell [ name = Q ] @ gene :: UMIs >- Sum || 0") ==
                              ("gene", ["A" => 0, "B" => 0, "C" => 0])
                        set_matrix!(daf, "cell", "gene", "counts", UInt32[0 1 2; 3 4 5])
                        @test eltype(daf["@ cell [ name = Q ] @ gene :: counts >- Sum || 0"]) === UInt64
                        @test get_result(daf, "@ cell @ gene [ name = Q ] :: UMIs >- Sum || 0") ==
                              ("gene", Pair{String, Int64}[])
                        # The output has no entries, so it needs no `IfMissing`.
                        @test get_result(daf, "@ cell @ gene [ name = Q ] :: UMIs >- Sum") ==
                              ("gene", Pair{String, Int64}[])
                    end

                    nested_test("!empty") do
                        @test_throws chomp(
                            """
                            no IfMissing value specified for reducing an empty matrix
                            in the query: @ cell [ name = Q ] @ gene :: UMIs >- Sum
                            at location:                                     \u25b2\u25b2\u25b2\u25b2\u25b2\u25b2
                            """,
                        ) daf["@ cell [ name = Q ] @ gene :: UMIs >- Sum"]
                    end

                    nested_test("!string") do
                        set_matrix!(daf, "cell", "gene", "kind", ["A" "B" "A"; "B" "A" "B"])
                        @test_throws chomp("""
                                           unsupported input type: String
                                           for the reduction operation: Sum
                                           in the query: @ cell @ gene :: kind >- Sum
                                           at location:                        \u25b2\u25b2\u25b2\u25b2\u25b2\u25b2
                                           """) daf["@ cell @ gene :: kind >- Sum"]
                    end
                end
            end
        end

        nested_test("square") do
            add_axis!(daf, "cell", ["X", "Y"])
            set_matrix!(daf, "cell", "cell", "distance", [0 1; -1 0])

            nested_test("column") do
                @test get_result(daf, "@ cell :: distance @| X") == ("cell", ["X" => 0, "Y" => -1])
            end

            nested_test("row") do
                @test get_result(daf, "@ cell :: distance @- X") == ("cell", ["X" => 0, "Y" => 1])
            end
        end

        nested_test("eltwise") do
            add_axis!(daf, "cell", ["X", "Y"])

            nested_test("()") do
                set_vector!(daf, "cell", "score", [-0.25, 0.5])
                @test get_result(daf, "@cell : score % Abs") == ("cell", ["X" => 0.25, "Y" => 0.5])
            end

            nested_test("!string") do
                set_vector!(daf, "cell", "type", ["U", "V"])
                @test_throws chomp("""
                                   unsupported input type: String
                                   for the eltwise operation: Abs
                                   in the query: @ cell : type % Abs
                                   at location:                \u25b2\u25b2\u25b2\u25b2\u25b2
                                   """) daf["@ cell : type % Abs"]
            end
        end

        nested_test("compare") do
            add_axis!(daf, "cell", ["X", "Y"])
            set_vector!(daf, "cell", "type", ["U", "V"])
            set_vector!(daf, "cell", "score", [0.5, 1.5])

            nested_test("!string") do
                @test_throws chomp("""
                                   unsupported vector element type: Float64
                                   for the comparison operation: IsMatch
                                   in the query: @ cell : score ~ \\[UV\\]
                                   at location:                 \u25b2\u25b2\u25b2\u25b2\u25b2\u25b2\u25b2\u25b2
                                   for the daf data: memory!
                                   """) daf[q"@ cell : score ~ \[UV\]"]
            end

            nested_test("!regex") do
                @test_throws chomp(
                    """
                    invalid regular expression: [UV
                    for the comparison operation: IsMatch
                    ErrorException("PCRE compilation error: missing terminating ] for character class at offset 3")
                    in the query: @ cell : type ~ \\[UV
                    at location:                \u25b2\u25b2\u25b2\u25b2\u25b2\u25b2
                    for the daf data: memory!
                    """,
                ) daf[q"@ cell : type ~ \[UV"]
            end

            nested_test("!number") do
                @test_throws chomp("""
                                   error parsing number comparison value: U
                                   for comparison with a vector of type: Float64
                                   ArgumentError("cannot parse \\"U\\" as Float64")
                                   in the query: @ cell : score = U
                                   at location:                 \u25b2\u25b2\u25b2
                                   for the daf data: memory!
                                   """) daf["@ cell : score = U"]
            end

            nested_test("<") do
                @test get_result(daf, "@ cell [ type < V ] : type") == ("cell", ["X" => "U"])
                @test get_result(daf, "@ cell [ score < 1.0 ] : score") == ("cell", ["X" => 0.5])
            end

            nested_test("<=") do
                @test get_result(daf, "@ cell [ type <= U ] : type") == ("cell", ["X" => "U"])
                @test get_result(daf, "@ cell [ score <= 0.5 ] : score") == ("cell", ["X" => 0.5])
            end

            nested_test("=") do
                @test get_result(daf, "@ cell [ type = U ] : type") == ("cell", ["X" => "U"])
                @test get_result(daf, "@ cell [ score = 0.5 ] : score") == ("cell", ["X" => 0.5])
            end

            nested_test("!=") do
                @test get_result(daf, "@ cell [ type != V ] : type") == ("cell", ["X" => "U"])
                @test get_result(daf, "@ cell [ score != 1.5 ] : score") == ("cell", ["X" => 0.5])
            end

            nested_test(">=") do
                @test get_result(daf, "@ cell [ type >= V ] : type") == ("cell", ["Y" => "V"])
                @test get_result(daf, "@ cell [ score >= 1.5 ] : score") == ("cell", ["Y" => 1.5])
            end

            nested_test(">") do
                @test get_result(daf, "@ cell [ type > U ] : type") == ("cell", ["Y" => "V"])
                @test get_result(daf, "@ cell [ score > 1.0 ] : score") == ("cell", ["Y" => 1.5])
            end

            nested_test("~") do
                @test get_result(daf, q"@ cell [ type ~ \^\[A-U\] ] : type") == ("cell", ["X" => "U"])

                nested_test("complete") do
                    set_vector!(daf, "cell", "label", ["AB", "B"])
                    @test get_result(daf, "@ cell [ label ~ B ] : label") == ("cell", ["Y" => "B"])
                    @test get_result(daf, Axis("cell") |> LookupVector("label") |> IsMatch(r"B")) ==
                          ("cell", ["X" => false, "Y" => true])
                end
            end

            nested_test("!~") do
                @test get_result(daf, q"@ cell [ type !~ \^\[A-U\] ] : type") == ("cell", ["Y" => "V"])

                nested_test("complete") do
                    set_vector!(daf, "cell", "label", ["AB", "B"])
                    @test get_result(daf, "@ cell [ label !~ B ] : label") == ("cell", ["X" => "AB"])
                end
            end

            nested_test("integer") do
                set_vector!(daf, "cell", "count", Int64[9_007_199_254_740_992, 9_007_199_254_740_993])
                @test get_result(daf, "@ cell [ count = 9007199254740993 ] : count") ==
                      ("cell", ["Y" => 9_007_199_254_740_993])
                @test get_result(daf, "@ cell [ count < 9007199254740993 ] : count") ==
                      ("cell", ["X" => 9_007_199_254_740_992])
            end

            nested_test("unsigned") do
                set_vector!(daf, "cell", "count", UInt64[typemax(UInt64) - 1, typemax(UInt64)])
                @test get_result(daf, "@ cell [ count = 18446744073709551615 ] : count") ==
                      ("cell", ["Y" => typemax(UInt64)])
            end

            nested_test("fraction") do
                set_vector!(daf, "cell", "count", Int64[2, 3])
                @test get_result(daf, "@ cell [ count < 2.5 ] : count") == ("cell", ["X" => 2])
            end

            nested_test("float32") do
                set_vector!(daf, "cell", "level", Float32[0.1, 0.2])
                @test get_result(daf, "@ cell [ level = 0.1 ] : level") == ("cell", ["X" => Float32(0.1)])
                @test get_result(daf, "@ cell [ level > 0.1 ] : level") == ("cell", ["Y" => Float32(0.2)])
                @test get_result(daf, "@ cell [ level < 1e40 ] : level") ==
                      ("cell", ["X" => Float32(0.1), "Y" => Float32(0.2)])
            end
        end

        nested_test("group") do
            nested_test("vector") do
                add_axis!(daf, "cell", ["A", "B", "C", "D"])
                add_axis!(daf, "gene", ["X", "Y"])
                set_vector!(daf, "cell", "type", ["U", "U", "V", "V"])
                set_vector!(daf, "cell", "score", [0.0, 1.0, 2.0, 3.0])
                add_axis!(daf, "type", ["U", "V", "W"])

                nested_test("()") do
                    @test get_result(daf, "@ cell : score / type >> Sum") == (:A, ["U" => 1.0, "V" => 5.0])
                end

                nested_test("other") do
                    @test get_result(daf, "@ cell : score / type >> TestMaximum") == (:A, ["U" => 1.0, "V" => 3.0])
                end

                nested_test("!string") do
                    @test_throws chomp("""
                                       unsupported input type: String
                                       for the reduction operation: Sum
                                       in the query: @ cell : type / score >> Sum
                                       at location:                        \u25b2\u25b2\u25b2\u25b2\u25b2\u25b2
                                       for the daf data: memory
                                       """) daf["@ cell : type / score >> Sum"]
                end

                nested_test("matrix") do
                    set_matrix!(
                        daf,
                        "gene",
                        "cell",
                        "level",
                        ["low" "middle" "middle" "high"; "middle" "high" "low" "high"],
                    )
                    @test get_result(daf, "@ cell : score / level @ gene = X >> Sum") ==
                          (:A, ["high" => 3.0, "low" => 0.0, "middle" => 3.0])
                end

                nested_test("square") do
                    set_matrix!(daf, "cell", "cell", "distance", [0 1 1 1; 0 0 1 1; 0 0 0 1; 0 0 0 0])

                    nested_test("column") do
                        @test get_result(daf, "@ cell : score / distance @| C >> Sum") == (:A, ["0" => 5.0, "1" => 1.0])
                    end

                    nested_test("row") do
                        @test get_result(daf, "@ cell : score / distance @- A >> Sum") == (:A, ["0" => 0.0, "1" => 6.0])
                    end
                end

                nested_test("as_axis") do
                    @test get_result(daf, "@ cell : score / type =@ >> Sum || 0.0") ==
                          ("type", ["U" => 1.0, "V" => 5.0, "W" => 0.0])
                    @test daf["@ cell : score / type =@ >> Sum || 0.0"].dicts[1] === axis_dict(daf, "type")
                end

                nested_test("missing") do
                    @test_throws chomp("""
                                       no IfMissing value specified for the unused entry: W
                                       of the axis: type
                                       in the query: @ cell : score / type =@ >> Sum
                                       at location:                           \u25b2\u25b2\u25b2\u25b2\u25b2\u25b2
                                       for the daf data: memory!
                                       """) daf["@ cell : score / type =@ >> Sum"]
                end

                nested_test("!entry") do
                    set_vector!(daf, "cell", "type", ["U", "Q", "V", "V"]; overwrite = true)
                    @test_throws chomp("""
                                       missing entry: Q
                                       for the axis: type
                                       in the query: @ cell : score / type =@ >> Sum || 0.0
                                       """) daf["@ cell : score / type =@ >> Sum || 0.0"]
                end

                nested_test("empty") do
                    set_vector!(daf, "cell", "type", ["U", "", "V", "V"]; overwrite = true)
                    @test get_result(daf, "@ cell : score / type =@ >> Sum || 0.0") ==
                          ("type", ["U" => 0.0, "V" => 5.0, "W" => 0.0])
                end
            end
        end
    end

    nested_test("matrix") do
        nested_test("lookup") do
            add_axis!(daf, "cell", ["X", "Y"])
            add_axis!(daf, "gene", ["A", "B", "C"])

            nested_test("()") do
                set_matrix!(daf, "cell", "gene", "UMIs", [0 1 2; 3 4 5])
                @test get_result(daf, "@ cell @ gene :: UMIs") == (
                    ("cell", "gene"),
                    [
                        ("X", "A") => 0,
                        ("X", "B") => 1,
                        ("X", "C") => 2,
                        ("Y", "A") => 3,
                        ("Y", "B") => 4,
                        ("Y", "C") => 5,
                    ],
                )
            end

            # Some of the rows of all the columns are read from the other layout if it is stored, and otherwise
            # gathered from the columns.
            nested_test("rows") do
                expected = (("cell", "gene"), [("Y", "A") => 3, ("Y", "B") => 4, ("Y", "C") => 5])

                nested_test("both") do
                    set_matrix!(daf, "cell", "gene", "UMIs", [0 1 2; 3 4 5])
                    @test get_result(daf, "@ cell [ name = Y ] @ gene :: UMIs") == expected
                end

                nested_test("flipped") do
                    set_matrix!(daf, "gene", "cell", "UMIs", [0 3; 1 4; 2 5]; relayout = false)
                    @test get_result(daf, "@ cell [ name = Y ] @ gene :: UMIs") == expected
                    return test_is_not_relayouted(daf, "cell", "gene", "UMIs")
                end

                nested_test("dense") do
                    set_matrix!(daf, "cell", "gene", "UMIs", [0 1 2; 3 4 5]; relayout = false)
                    @test get_result(daf, "@ cell [ name = Y ] @ gene :: UMIs") == expected
                end

                nested_test("sparse") do
                    set_matrix!(daf, "cell", "gene", "UMIs", sparse([0 1 2; 3 4 5]); relayout = false)
                    @test get_result(daf, "@ cell [ name = Y ] @ gene :: UMIs") == expected
                    @test issparse(daf["@ cell [ name = Y ] @ gene :: UMIs"].array)
                end

                # Read from the other layout, the rows are relayouted from its columns in one pass.
                nested_test("large") do
                    large_daf = MemoryDaf(; name = "large!")
                    add_axis!(large_daf, "metacell", ["M$(index)" for index in 1:2000])
                    add_axis!(large_daf, "gene", ["G$(index)" for index in 1:1000])
                    set_vector!(large_daf, "gene", "is_skeleton", [index % 10 == 0 for index in 1:1000])
                    fraction = rand(Float32, 2000, 1000)
                    is_skeleton = [index % 10 == 0 for index in 1:1000]

                    nested_test("dense") do
                        set_matrix!(large_daf, "metacell", "gene", "fraction", fraction; relayout = false)
                        query = "@ gene [ is_skeleton ] @ metacell :: fraction"
                        result = large_daf[query].array
                        @test result == transpose(fraction[:, is_skeleton])
                        @test major_axis(result) == Columns
                        @test @allocated(large_daf[query]) < 1_200_000
                    end

                    nested_test("sparse") do
                        sparse_fraction = sprand(Float32, 2000, 1000, 0.1)
                        set_matrix!(large_daf, "metacell", "gene", "fraction", sparse_fraction; relayout = false)
                        result = large_daf["@ gene [ is_skeleton ] @ metacell :: fraction"].array
                        @test result == transpose(sparse_fraction[:, is_skeleton])
                        @test issparse(result)
                        @test major_axis(result) == Columns
                    end
                end
            end

            nested_test("vector") do
                add_axis!(daf, "tag", ["U", "V", "W"])
                set_vector!(daf, "tag", "color", ["red", "green", "blue"])

                nested_test("!exists") do
                    set_matrix!(daf, "cell", "gene", "tag", ["U" "V" "W"; "W" "V" "U"])
                    @test !has_query(daf, "@ cell @ gene :: tag : shape")
                end

                nested_test("()") do
                    set_matrix!(daf, "cell", "gene", "tag", ["U" "V" "W"; "W" "V" "U"])
                    @test get_result(daf, "@ cell @ gene :: tag : color") == (
                        ("cell", "gene"),
                        [
                            ("X", "A") => "red",
                            ("X", "B") => "green",
                            ("X", "C") => "blue",
                            ("Y", "A") => "blue",
                            ("Y", "B") => "green",
                            ("Y", "C") => "red",
                        ],
                    )
                end

                nested_test("as_axis") do
                    set_matrix!(daf, "cell", "gene", "tig", ["U" "V" "W"; "W" "V" "U"])
                    @test get_result(daf, "@ cell @ gene :: tig =@ tag : color") == (
                        ("cell", "gene"),
                        [
                            ("X", "A") => "red",
                            ("X", "B") => "green",
                            ("X", "C") => "blue",
                            ("Y", "A") => "blue",
                            ("Y", "B") => "green",
                            ("Y", "C") => "red",
                        ],
                    )
                end

                nested_test("if_not") do
                    set_matrix!(daf, "cell", "gene", "tag", ["" "V" "W"; "" "V" "U"])

                    nested_test("()") do
                        @test get_result(daf, "@ cell @ gene :: tag ?? purple : color") == (
                            ("cell", "gene"),
                            [
                                ("X", "A") => "purple",
                                ("X", "B") => "green",
                                ("X", "C") => "blue",
                                ("Y", "A") => "purple",
                                ("Y", "B") => "green",
                                ("Y", "C") => "red",
                            ],
                        )
                    end

                    nested_test("chained") do
                        add_axis!(daf, "kind", ["K", "L"])
                        set_vector!(daf, "kind", "color", ["cyan", "magenta"])
                        set_vector!(daf, "tag", "kind", ["K", "", "L"])
                        @test get_result(daf, "@ cell @ gene :: tag ?? purple : kind ?? orange : color") == (
                            ("cell", "gene"),
                            [
                                ("X", "A") => "purple",
                                ("X", "B") => "orange",
                                ("X", "C") => "magenta",
                                ("Y", "A") => "purple",
                                ("Y", "B") => "orange",
                                ("Y", "C") => "cyan",
                            ],
                        )
                    end

                    nested_test("eltwise") do
                        # The eltwise operation applies to the final value like to any other value.
                        set_vector!(daf, "tag", "age", [5, 7, 9])
                        @test get_result(daf, "@ cell @ gene :: tag ?? 0 : age % Clamp min 6") == (
                            ("cell", "gene"),
                            [
                                ("X", "A") => 6,
                                ("X", "B") => 7,
                                ("X", "C") => 9,
                                ("Y", "A") => 6,
                                ("Y", "B") => 7,
                                ("Y", "C") => 6,
                            ],
                        )
                        set_vector!(daf, "tag", "age", [2, 4, 8]; overwrite = true)
                        @test get_result(daf, "@ cell @ gene :: tag ?? 1 : age % Log base 2") == (
                            ("cell", "gene"),
                            [
                                ("X", "A") => 0,
                                ("X", "B") => 2,
                                ("X", "C") => 3,
                                ("Y", "A") => 0,
                                ("Y", "B") => 2,
                                ("Y", "C") => 1,
                            ],
                        )
                        set_vector!(daf, "cell", "tag", ["", "U"])
                        @test get_result(daf, "@ cell : tag ?? 0 : age % Clamp min 6") == ("cell", ["X" => 6, "Y" => 6])
                        @test get_result(daf, "@ cell : tag ?? 1 : age % Log base 2") == ("cell", ["X" => 0, "Y" => 1])
                        @test get_result(daf, "@ cell : tag ?? 6 : age % Centered") == ("cell", ["X" => 2, "Y" => -2])
                    end

                    nested_test("!value") do
                        @test_throws chomp(
                            """
                      no IfNot value specified for a matrix lookup
                      in the query: @ cell @ gene :: tag ?? : color
                      at location:                       \u25b2\u25b2\u25b2\u25b2\u25b2\u25b2\u25b2\u25b2\u25b2\u25b2
                      for the daf data: memory!
                      """,
                        ) daf["@ cell @ gene :: tag ?? : color"]
                    end
                end
            end

            nested_test("matrix") do
                add_axis!(daf, "tag", ["U", "V", "W"])
                add_axis!(daf, "kind", ["K", "L"])
                set_matrix!(daf, "kind", "tag", "color", ["red" "green" "blue"; "cyan" "magenta" "yellow"])

                nested_test("flipped") do
                    set_matrix!(daf, "cell", "gene", "tag", ["U" "V" "W"; "W" "V" "U"])
                    set_matrix!(
                        daf,
                        "kind",
                        "tag",
                        "shade",
                        ["red" "green" "blue"; "cyan" "magenta" "yellow"];
                        relayout = false,
                    )
                    @test get_result(daf, "@ cell @ gene :: tag :: shade @ kind = K") == (
                        ("cell", "gene"),
                        [
                            ("X", "A") => "red",
                            ("X", "B") => "green",
                            ("X", "C") => "blue",
                            ("Y", "A") => "blue",
                            ("Y", "B") => "green",
                            ("Y", "C") => "red",
                        ],
                    )
                    return test_is_not_relayouted(daf, "tag", "kind", "shade")
                end

                nested_test("!exists") do
                    set_matrix!(daf, "cell", "gene", "tag", ["U" "V" "W"; "W" "V" "U"])
                    @test !has_query(daf, "@ cell @ gene :: tag :: shade @ kind = K")
                    @test !has_query(daf, "@ cell @ gene :: tag :: color @ kind = Z")
                    @test !has_query(daf, "@ cell @ gene :: tag :: distance @| U")
                    @test !has_query(daf, "@ cell @ gene :: tag :: distance @- U")
                end

                nested_test("()") do
                    set_matrix!(daf, "cell", "gene", "tag", ["U" "V" "W"; "W" "V" "U"])
                    @test get_result(daf, "@ cell @ gene :: tag :: color @ kind = K") == (
                        ("cell", "gene"),
                        [
                            ("X", "A") => "red",
                            ("X", "B") => "green",
                            ("X", "C") => "blue",
                            ("Y", "A") => "blue",
                            ("Y", "B") => "green",
                            ("Y", "C") => "red",
                        ],
                    )
                end

                nested_test("as_axis") do
                    set_matrix!(daf, "cell", "gene", "tig", ["U" "V" "W"; "W" "V" "U"])
                    @test get_result(daf, "@ cell @ gene :: tig =@ tag :: color @ kind = K") == (
                        ("cell", "gene"),
                        [
                            ("X", "A") => "red",
                            ("X", "B") => "green",
                            ("X", "C") => "blue",
                            ("Y", "A") => "blue",
                            ("Y", "B") => "green",
                            ("Y", "C") => "red",
                        ],
                    )
                end
            end

            nested_test("square") do
                add_axis!(daf, "tag", ["U", "V", "W"])
                set_matrix!(
                    daf,
                    "tag",
                    "tag",
                    "color",
                    ["red" "green" "blue"; "cyan" "magenta" "yellow"; "black" "white" "gray"],
                )
                set_matrix!(daf, "cell", "gene", "tag", ["U" "V" "W"; "W" "V" "U"])

                nested_test("column") do
                    @test get_result(daf, "@ cell @ gene :: tag :: color @| U") == (
                        ("cell", "gene"),
                        [
                            ("X", "A") => "red",
                            ("X", "B") => "cyan",
                            ("X", "C") => "black",
                            ("Y", "A") => "black",
                            ("Y", "B") => "cyan",
                            ("Y", "C") => "red",
                        ],
                    )
                end

                nested_test("row") do
                    @test get_result(daf, "@ cell @ gene :: tag :: color @- U") == (
                        ("cell", "gene"),
                        [
                            ("X", "A") => "red",
                            ("X", "B") => "green",
                            ("X", "C") => "blue",
                            ("Y", "A") => "blue",
                            ("Y", "B") => "green",
                            ("Y", "C") => "red",
                        ],
                    )
                end
            end
        end

        nested_test("eltwise") do
            add_axis!(daf, "cell", ["X", "Y"])
            add_axis!(daf, "gene", ["A", "B", "C"])

            nested_test("()") do
                set_matrix!(daf, "cell", "gene", "score", [0 -1 2; 3 -4 5])
                @test get_result(daf, "@ cell @ gene :: score % Abs") == (
                    ("cell", "gene"),
                    [
                        ("X", "A") => 0,
                        ("X", "B") => 1,
                        ("X", "C") => 2,
                        ("Y", "A") => 3,
                        ("Y", "B") => 4,
                        ("Y", "C") => 5,
                    ],
                )
            end

            nested_test("!string") do
                set_matrix!(daf, "cell", "gene", "level", ["low" "middle" "high"; "high" "middle" "low"])
                @test_throws chomp("""
                                   unsupported input type: String
                                   for the eltwise operation: Abs
                                   in the query: @ cell @ gene :: level % Abs
                                   at location:                         \u25b2\u25b2\u25b2\u25b2\u25b2
                                   """) daf["@ cell @gene :: level % Abs"]
            end
        end

        nested_test("compare") do
            add_axis!(daf, "cell", ["X", "Y"])
            add_axis!(daf, "gene", ["A", "B", "C"])
            set_matrix!(daf, "cell", "gene", "UMIs", [0 1 2; 3 4 5])
            set_matrix!(daf, "cell", "gene", "text", string.([0 1 2; 3 4 5]))

            nested_test("!string") do
                @test_throws chomp("""
                                   unsupported matrix element type: Int64
                                   for the comparison operation: IsMatch
                                   in the query: @ cell @ gene :: UMIs ~ \\[UV\\]
                                   at location:                        \u25b2\u25b2\u25b2\u25b2\u25b2\u25b2\u25b2\u25b2
                                   for the daf data: memory!
                                   """) daf[q"@ cell @ gene :: UMIs ~ \[UV\]"]
            end

            nested_test("!regex") do
                @test_throws chomp(
                    """
                    invalid regular expression: [UV
                    for the comparison operation: IsMatch
                    ErrorException("PCRE compilation error: missing terminating ] for character class at offset 3")
                    in the query: @ cell @ gene :: text ~ \\[UV
                    at location:                        \u25b2\u25b2\u25b2\u25b2\u25b2\u25b2
                    for the daf data: memory!
                    """,
                ) daf[q"@ cell @ gene :: text ~ \[UV"]
            end

            nested_test("!number") do
                @test_throws chomp("""
                                   error parsing number comparison value: U
                                   for comparison with a matrix of type: Int64
                                   ArgumentError("cannot parse \\"U\\" as Float64")
                                   in the query: @ cell @ gene :: UMIs = U
                                   at location:                        \u25b2\u25b2\u25b2
                                   for the daf data: memory!
                                   """) daf["@ cell @ gene :: UMIs = U"]
            end

            nested_test(">") do
                @test get_result(daf, "@ cell @ gene :: UMIs > 0") == (
                    ("cell", "gene"),
                    [
                        ("X", "A") => 0,
                        ("X", "B") => 1,
                        ("X", "C") => 1,
                        ("Y", "A") => 1,
                        ("Y", "B") => 1,
                        ("Y", "C") => 1,
                    ],
                )
            end
        end

        nested_test("count") do
            add_axis!(daf, "cell", ["X", "Y"])
            add_axis!(daf, "gene", ["A", "B", "C"])
            set_vector!(daf, "gene", "width", [1, 2, 1])

            nested_test("vector") do
                add_axis!(daf, "type", ["U", "V", "W"])
                set_vector!(daf, "gene", "type", ["U", "U", "V"])
                @test get_result(daf, "@ gene : width * type =@") == (
                    (:A, "type"),
                    [
                        ("1", "U") => 1,
                        ("1", "V") => 1,
                        ("1", "W") => 0,
                        ("2", "U") => 1,
                        ("2", "V") => 0,
                        ("2", "W") => 0,
                    ],
                )
            end

            nested_test("column") do
                set_matrix!(daf, "cell", "gene", "level", ["low" "middle" "high"; "high" "middle" "low"])
                @test get_result(daf, "@ gene : width * level @ cell = X") == (
                    (:A, :B),
                    [
                        ("1", "high") => 1,
                        ("1", "low") => 1,
                        ("1", "middle") => 0,
                        ("2", "high") => 0,
                        ("2", "low") => 0,
                        ("2", "middle") => 1,
                    ],
                )
            end

            nested_test("square") do
                set_matrix!(daf, "gene", "gene", "distance", [0 1 1; 1 1 0; 1 0 1])

                nested_test("column") do
                    @test get_result(daf, "@ gene : width * distance @| C") ==
                          ((:A, :B), [("1", "0") => 0, ("1", "1") => 2, ("2", "0") => 1, ("2", "1") => 0])
                end

                nested_test("row") do
                    @test get_result(daf, "@ gene : width * distance @- A") ==
                          ((:A, :B), [("1", "0") => 1, ("1", "1") => 1, ("2", "0") => 0, ("2", "1") => 1])
                end
            end
        end

        nested_test("group") do
            add_axis!(daf, "cell", ["A", "B", "C", "D"])
            add_axis!(daf, "gene", ["X", "Y"])
            add_axis!(daf, "type", ["U", "V", "W"])
            set_vector!(daf, "cell", "type", ["U", "U", "V", "V"])
            set_matrix!(daf, "gene", "cell", "UMIs", [0 1 2 3; 4 5 6 7])
            set_matrix!(daf, "gene", "cell", "kind", ["A" "B" "C" "A"; "C" "A" "B" "C"])
            set_matrix!(daf, "cell", "cell", "distance", [0 1 1 1; 0 0 1 1; 0 0 0 1; 0 0 0 0])

            nested_test("column") do
                nested_test("()") do
                    @test get_result(daf, "@ gene @ cell :: UMIs |/ type >| Sum") ==
                          (("gene", :B), [("X", "U") => 1, ("X", "V") => 5, ("Y", "U") => 9, ("Y", "V") => 13])
                end

                nested_test("other") do
                    @test get_result(daf, "@ gene @ cell :: UMIs |/ type >| TestMaximum") ==
                          (("gene", :B), [("X", "U") => 1, ("X", "V") => 3, ("Y", "U") => 5, ("Y", "V") => 7])
                end

                nested_test("slice") do
                    @test get_result(daf, "@ gene @ cell :: UMIs |/ kind @ gene = X >| Sum") == (
                        ("gene", :B),
                        [
                            ("X", "A") => 3,
                            ("X", "B") => 1,
                            ("X", "C") => 2,
                            ("Y", "A") => 11,
                            ("Y", "B") => 5,
                            ("Y", "C") => 6,
                        ],
                    )
                end

                nested_test("square") do
                    nested_test("column") do
                        @test get_result(daf, "@ gene @ cell :: UMIs |/ distance @| B >| Sum") ==
                              (("gene", :B), [("X", "0") => 6, ("X", "1") => 0, ("Y", "0") => 18, ("Y", "1") => 4])
                    end

                    nested_test("row") do
                        @test get_result(daf, "@ gene @ cell :: UMIs |/ distance @- B >| Sum") ==
                              (("gene", :B), [("X", "0") => 1, ("X", "1") => 5, ("Y", "0") => 9, ("Y", "1") => 13])
                    end
                end

                nested_test("!string") do
                    @test_throws chomp("""
                                       unsupported input type: String
                                       for the reduction operation: Sum
                                       in the query: @ gene @ cell :: kind |/ type >| Sum
                                       at location:                                \u25b2\u25b2\u25b2\u25b2\u25b2\u25b2
                                       for the daf data: memory!
                                       """) daf["@ gene @ cell :: kind |/ type >| Sum"]
                end

                nested_test("as_axis") do
                    nested_test("()") do
                        @test get_result(daf, "@ gene @ cell :: UMIs |/ type =@ >| Sum || 0") == (
                            ("gene", "type"),
                            [
                                ("X", "U") => 1,
                                ("X", "V") => 5,
                                ("X", "W") => 0,
                                ("Y", "U") => 9,
                                ("Y", "V") => 13,
                                ("Y", "W") => 0,
                            ],
                        )
                    end

                    nested_test("~missing") do
                        @test_throws Regex(chomp("""
                                                 TaskFailedException

                                                     nested task error: error converting: Float64
                                                     missing value: 0.5
                                                     to type: Int64
                                                     InexactError(:Int64, (Int64, 0.5))
                                                     in the query: @ gene @ cell :: UMIs |/ type =@ >| Sum || 0.5
                                                     at location:                                   $("\u25b2" ^ 13)
                                                     for the daf data: memory!
                                                 """)) daf["@ gene @ cell :: UMIs |/ type =@ >| Sum || 0.5"]
                    end
                end

                nested_test("missing") do
                    @test_throws Regex(
                        chomp("""
                              TaskFailedException

                                  nested task error: no IfMissing value specified for the unused entry: W
                                  of the axis: type
                                  in the query: @ gene @ cell :: UMIs |/ type =@ >| Sum
                                  at location:                                   \u25b2\u25b2\u25b2\u25b2\u25b2\u25b2
                              """),
                    ) daf["@ gene @ cell :: UMIs |/ type =@ >| Sum"]
                end

                nested_test("!entry") do
                    set_vector!(daf, "cell", "type", ["U", "Q", "V", "V"]; overwrite = true)
                    query = "@ gene @ cell :: UMIs |/ type =@ >| Sum || 0"
                    @test_throws r"missing entry: Q\n\s*for the axis: type\n" daf[query]
                end
            end

            nested_test("row") do
                nested_test("()") do
                    @test get_result(daf, "@ cell @ gene :: UMIs -/ type >- Sum") ==
                          ((:A, "gene"), [("U", "X") => 1, ("U", "Y") => 9, ("V", "X") => 5, ("V", "Y") => 13])
                end

                nested_test("other") do
                    @test get_result(daf, "@ cell @ gene :: UMIs -/ type >- TestMaximum") ==
                          ((:A, "gene"), [("U", "X") => 1, ("U", "Y") => 5, ("V", "X") => 3, ("V", "Y") => 7])
                end

                # `Sum` reduces the groups in one pass over each column, and `Median` reduces each group on its own.
                nested_test("sparse") do
                    set_matrix!(daf, "gene", "cell", "UMIs", sparse([0 1 2 3; 4 5 6 7]); overwrite = true)
                    @test get_result(daf, "@ cell @ gene :: UMIs -/ type >- Sum") ==
                          ((:A, "gene"), [("U", "X") => 1, ("U", "Y") => 9, ("V", "X") => 5, ("V", "Y") => 13])
                    @test get_result(daf, "@ cell @ gene :: UMIs -/ type >- Median") ==
                          ((:A, "gene"), [("U", "X") => 0.5, ("U", "Y") => 4.5, ("V", "X") => 2.5, ("V", "Y") => 6.5])
                end

                nested_test("slice") do
                    @test get_result(daf, "@ cell @ gene :: UMIs -/ kind @ gene = X >- Sum") == (
                        (:A, "gene"),
                        [
                            ("A", "X") => 3,
                            ("A", "Y") => 11,
                            ("B", "X") => 1,
                            ("B", "Y") => 5,
                            ("C", "X") => 2,
                            ("C", "Y") => 6,
                        ],
                    )
                end

                nested_test("square") do
                    nested_test("column") do
                        @test get_result(daf, "@ cell @ gene :: UMIs -/ distance @| B >- Sum") ==
                              ((:A, "gene"), [("0", "X") => 6, ("0", "Y") => 18, ("1", "X") => 0, ("1", "Y") => 4])
                    end

                    nested_test("row") do
                        @test get_result(daf, "@ cell @ gene :: UMIs -/ distance @- B >- Sum") ==
                              ((:A, "gene"), [("0", "X") => 1, ("0", "Y") => 9, ("1", "X") => 5, ("1", "Y") => 13])
                    end
                end

                nested_test("as_axis") do
                    nested_test("()") do
                        @test get_result(daf, "@ cell @ gene :: UMIs -/ type =@ >- Sum || 0") == (
                            ("type", "gene"),
                            [
                                ("U", "X") => 1,
                                ("U", "Y") => 9,
                                ("V", "X") => 5,
                                ("V", "Y") => 13,
                                ("W", "X") => 0,
                                ("W", "Y") => 0,
                            ],
                        )
                    end

                    nested_test("~missing") do
                        @test_throws chomp("""
                                     error converting: Float64
                                     missing value: 0.5
                                     to type: Int64
                                     InexactError(:Int64, (Int64, 0.5))
                                     in the query: @ cell @ gene :: UMIs -/ type =@ >- Sum || 0.5
                                     at location:                                   $("\u25b2" ^ 13)
                                     for the daf data: memory!
                                     """) daf["@ cell @ gene :: UMIs -/ type =@ >- Sum || 0.5"]
                    end
                end

                nested_test("!string") do
                    @test_throws chomp("""
                                       unsupported input type: String
                                       for the reduction operation: Sum
                                       in the query: @ cell @ gene :: kind -/ type >- Sum
                                       at location:                                \u25b2\u25b2\u25b2\u25b2\u25b2\u25b2
                                       for the daf data: memory!
                                       """) daf["@ cell @ gene :: kind -/ type >- Sum"]
                end

                nested_test("missing") do
                    @test_throws chomp(
                        """
                        no IfMissing value specified for the unused entry: W
                        of the axis: type
                        in the query: @ cell @ gene :: UMIs -/ type =@ >- Sum
                        at location:                                   \u25b2\u25b2\u25b2\u25b2\u25b2\u25b2
                        for the daf data: memory!
                        """,
                    ) daf["@ cell @ gene :: UMIs -/ type =@ >- Sum"]
                end

                nested_test("!entry") do
                    set_vector!(daf, "cell", "type", ["U", "Q", "V", "V"]; overwrite = true)
                    @test_throws chomp("""
                                       missing entry: Q
                                       for the axis: type
                                       in the query: @ cell @ gene :: UMIs -/ type =@ >- Sum || 0
                                       """) daf["@ cell @ gene :: UMIs -/ type =@ >- Sum || 0"]
                end
            end
        end
    end

    # Lookups read the vector, or the column or row of the matrix, once. Reading a lazy sparse matrix element by element
    # is reported as inefficient.
    nested_test("packed") do
        mktempdir() do path
            packed = FilesDaf(path * "/packed.daf", "w+"; name = "packed!", packed = true)
            add_axis!(packed, "type", ["T$(index)" for index in 1:4096])
            add_axis!(packed, "gene", ["A", "B"])
            add_axis!(packed, "cell", ["X", "Y", "Z"])
            set_vector!(packed, "type", "weight", Float32[index / 2 for index in 1:4096])
            score = sparse(Int32[row % 7 == 0 ? row * column : 0 for row in 1:4096, column in 1:2])
            set_matrix!(packed, "type", "gene", "score", score; relayout = false)
            distance = spzeros(Int32, 4096, 4096)
            for index in 7:7:4096
                distance[index, 7] = 1000 + index
                distance[7, index] = index
            end
            set_matrix!(packed, "type", "type", "distance", distance; relayout = false)
            set_vector!(packed, "cell", "type", ["T7", "T14", "T7"])
            set_vector!(packed, "cell", "maybe", ["T7", "", "T14"])
            set_matrix!(packed, "cell", "gene", "tag", ["T7" "T14"; "T14" "T7"; "T7" "T21"])
            @test get_matrix(packed, "type", "gene", "score"; relayout = false).array isa LazySparseMatrix
            @test get_matrix(packed, "type", "type", "distance"; relayout = false).array isa LazySparseMatrix

            @test packed["@ cell : type : weight"] == [3.5, 7, 3.5]
            @test packed["@ cell : maybe =@ type ?? 0 : weight"] == [3.5, 0, 7]
            @test packed["@ cell : type :: score @ gene = B"] == [14, 28, 14]
            @test packed["@ cell : maybe =@ type ?? 0 :: score @ gene = B"] == [14, 0, 28]
            @test packed["@ cell : type =@ @ gene :: score"] == [7 14; 14 28; 7 14]
            @test packed["@ cell : type :: distance @| T7"] == [7, 1014, 7]
            @test packed["@ cell : type :: distance @- T7"] == [7, 14, 7]
            @test packed["@ cell @ gene :: tag =@ type : weight"] == [3.5 7; 7 3.5; 3.5 10.5]
            @test packed["@ cell @ gene :: tag =@ type :: score @ gene = B"] == [14 28; 28 14; 14 42]
            @test packed["@ cell @ gene :: tag =@ type :: distance @- T7"] == [7 14; 14 7; 7 21]
            return nothing
        end
    end

    # A chain that repeats columns gives a column per entry, named by the entry.
    nested_test("chained_columns") do
        chained = MemoryDaf(; name = "chained!")
        add_axis!(chained, "metacell", ["M1", "M2"])
        add_axis!(chained, "gene", ["G1", "G2", "G3"])
        add_axis!(chained, "cell", ["C1", "C2", "C3"])
        set_vector!(chained, "cell", "metacell", ["M2", "M1", "M2"])
        set_vector!(chained, "gene", "is_shown", [true, false, true])
        values = [1 0; 0 4; 5 6]
        set_matrix!(chained, "gene", "metacell", "dense", values; relayout = false)
        set_matrix!(chained, "gene", "metacell", "sparse", sparse(values); relayout = false)
        for name in ("dense", "sparse")
            result = chained["@ gene @ cell : metacell =@ :: $(name)"]
            @test result == values[:, [2, 1, 2]]
            @test names(result, 2) == ["C1", "C2", "C3"]
            masked_result = chained["@ gene [ is_shown ] @ cell : metacell =@ :: $(name)"]
            @test masked_result == values[[1, 3], [2, 1, 2]]
            @test names(masked_result, 2) == ["C1", "C2", "C3"]
        end
    end

    nested_test("bool_comparison") do
        flags = MemoryDaf(; name = "flags!")
        add_axis!(flags, "cell", ["C1", "C2", "C3"])
        set_vector!(flags, "cell", "is_x", [true, false, true])
        @test flags["@ cell : is_x = true"] == [true, false, true]
        @test flags["@ cell : is_x != true"] == [false, true, false]
        @test names(flags["@ cell [ is_x = false ] : is_x"], 1) == ["C2"]
    end

    # A reduction whose output is empty needs no `IfMissing`, even when its input is empty too.
    nested_test("empty_output_reduction") do
        empty = MemoryDaf(; name = "empty!")
        add_axis!(empty, "cell", ["C1", "C2"])
        add_axis!(empty, "gene", ["G1", "G2"])
        add_axis!(empty, "module", ["U1", "U2"])
        set_vector!(empty, "cell", "is_none", [false, false])
        set_vector!(empty, "gene", "is_none", [false, false])
        set_vector!(empty, "cell", "module", ["U1", "U1"])
        set_matrix!(empty, "cell", "gene", "M", [1 2; 3 4])
        @test isempty(empty["@ cell [ is_none ] @ gene :: M >| Sum"])
        @test isempty(empty["@ cell @ gene [ is_none ] :: M >- Sum"])
        @test size(empty["@ cell @ gene [ is_none ] :: M -/ module =@ >- Sum"]) == (2, 0)
    end

    # A chain through a vector that isn't named for an axis has no result.
    nested_test("has_query_of_a_chain_without_an_axis") do
        chained = MemoryDaf(; name = "chained!")
        add_axis!(chained, "cell", ["C1", "C2"])
        add_axis!(chained, "gene", ["G1", "G2"])
        set_vector!(chained, "cell", "kind", ["A", "B"])
        set_matrix!(chained, "cell", "gene", "M", [1 2; 3 4])
        set_matrix!(chained, "cell", "gene", "tag", ["A" "B"; "B" "A"])
        @test !has_query(chained, "@ cell : kind =@ : weight")
        @test !has_query(chained, "@ cell : kind =@ @ gene :: M")
        @test !has_query(chained, "@ cell : kind =@ :: M @ gene = G1")
        @test !has_query(chained, "@ cell @ gene :: tag =@ :: M @ gene = G1")
    end

    # A chain that repeats rows can store more values, and have more rows, than the index type of the matrix can count.
    nested_test("narrow_indices") do
        n_cells = 40_000
        values = Float32[row + column / 100 for row in 1:4, column in 1:60]
        one_value = sparse([1], [1], Float32[1], 4, 60)
        metacell_indices = [[2, 1, 3, 1][(index - 1) % 4 + 1] for index in 1:n_cells]
        is_shown = [isodd(index) for index in 1:60]
        mktempdir() do path
            for index_type in (UInt16, Int16), is_packed in (false, true)
                narrow = if is_packed
                    FilesDaf("$(path)/$(index_type).daf", "w+"; name = "packed!", packed = true)
                else
                    MemoryDaf(; name = "memory!")
                end
                add_axis!(narrow, "metacell", ["M1", "M2", "M3", "M4"])
                add_axis!(narrow, "gene", ["G$(index)" for index in 1:60])
                add_axis!(narrow, "cell", ["C$(index)" for index in 1:n_cells])
                set_vector!(narrow, "cell", "metacell", ["M$(index)" for index in metacell_indices])
                set_vector!(narrow, "gene", "is_shown", is_shown)
                narrow_values = SparseMatrixCSC{Float32, index_type}(values)
                narrow_one_value = SparseMatrixCSC{Float32, index_type}(one_value)
                set_matrix!(narrow, "metacell", "gene", "full", narrow_values; relayout = false)
                set_matrix!(narrow, "metacell", "gene", "one", narrow_one_value; relayout = false)
                set_matrix!(
                    narrow,
                    "gene",
                    "metacell",
                    "by_gene",
                    SparseMatrixCSC{Float32, index_type}(permutedims(values));
                    relayout = false,
                )
                for (query, expected) in (
                    ("@ cell : metacell =@ @ gene :: full", values[metacell_indices, :]),
                    ("@ cell : metacell =@ @ gene :: one", one_value[metacell_indices, :]),
                    ("@ cell : metacell =@ @ gene :: by_gene", values[metacell_indices, :]),
                    ("@ cell : metacell =@ @ gene [ is_shown ] :: full", values[metacell_indices, is_shown]),
                    ("@ gene @ cell : metacell =@ :: by_gene", permutedims(values)[:, metacell_indices]),
                )
                    @test narrow[query].array == expected
                end
                # Selecting repeated columns of a lazy matrix, as a query of chained columns does. Packed storage keeps
                # a matrix of this size lazy, and its query would be too large for a test.
                add_axis!(narrow, "row", ["R$(index)" for index in 1:5000])
                wide_values = Float32[row + column / 10 for row in 1:5000, column in 1:4]
                narrow_wide_values = SparseMatrixCSC{Float32, index_type}(wide_values)
                set_matrix!(narrow, "row", "metacell", "wide", narrow_wide_values; relayout = false)
                wide = get_matrix(narrow, "row", "metacell", "wide"; relayout = false).array
                @test (wide isa LazySparseMatrix) == is_packed
                repeated_columns = repeat(1:4, 4)
                @test DataAxesFormats.Queries.selected_columns(wide, repeated_columns) ==
                      wide_values[:, repeated_columns]
            end
        end
    end

    nested_test("dataframes") do
        # Checking the entry names of each column doesn't copy them.
        nested_test("large") do
            add_axis!(daf, "cell", ["c$(index)" for index in 1:100_000])
            set_vector!(daf, "cell", "value", zeros(Float32, 100_000))
            set_vector!(daf, "cell", "other", zeros(Float32, 100_000))
            get_frame(daf, "cell", ["value", "other"])
            @test @allocated(get_frame(daf, "cell", ["value", "other"])) < 1_500_000
        end

        # The columns are the data's own read-only arrays, and a collected column can be edited.
        nested_test("read_only") do
            add_axis!(daf, "cell", ["A", "B"])
            set_vector!(daf, "cell", "age", [0, 1])
            frame = get_frame(daf, "cell", ["age"])
            @test_throws "Can't change" (frame[1, :age] = 2)
            ages = collect(frame[!, :age])
            ages[1] = 2
            @test ages == [2, 1]
            @test get_vector(daf, "cell", "age") == [0, 1]
        end

        nested_test("simple") do
            add_axis!(daf, "cell", ["A", "B"])
            set_vector!(daf, "cell", "is_doublet", [true, false])
            set_vector!(daf, "cell", "age", [0, 1])

            nested_test("axis") do
                nested_test("name") do
                    @test "$(get_frame(daf, "cell"))" == chomp(
                        """
2\u00d73 DataFrame
 Row \u2502 name    age    is_doublet
     \u2502 String  Int64  Bool
\u2500\u2500\u2500\u2500\u2500\u253c\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500
   1 \u2502 A           0        true
   2 \u2502 B           1       false
""",
                    )
                end

                nested_test("query") do
                    @test "$(get_frame(daf, Axis("cell")))" == chomp(
                        """
2\u00d73 DataFrame
 Row \u2502 name    age    is_doublet
     \u2502 String  Int64  Bool
\u2500\u2500\u2500\u2500\u2500\u253c\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500
   1 \u2502 A           0        true
   2 \u2502 B           1       false
""",
                    )
                end

                nested_test("!query") do
                    @test_throws "invalid axis query: @ cell : age" get_frame(daf, "@ cell : age")
                end

                nested_test("mask") do
                    @test "$(get_frame(daf, q"@ cell [ is_doublet ]"))" == chomp(
                        """
1\u00d73 DataFrame
 Row \u2502 name    age    is_doublet
     \u2502 String  Int64  Bool
\u2500\u2500\u2500\u2500\u2500\u253c\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500
   1 \u2502 A           0        true
""",
                    )
                end
            end

            nested_test("columns") do
                nested_test("names") do
                    @test "$(get_frame(daf, "cell", ["age", "is_doublet"]))" == chomp(
                        """
2\u00d72 DataFrame
 Row \u2502 age    is_doublet
     \u2502 Int64  Bool
\u2500\u2500\u2500\u2500\u2500\u253c\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500
   1 \u2502     0        true
   2 \u2502     1       false
""",
                    )
                end

                nested_test("queries") do
                    @test "$(get_frame(daf, "cell", ["age" => ": age", "doublet" => ": is_doublet"]))" == chomp("""
                        2\u00d72 DataFrame
                         Row \u2502 age    doublet
                             \u2502 Int64  Bool
                        \u2500\u2500\u2500\u2500\u2500\u253c\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500
                           1 \u2502     0     true
                           2 \u2502     1    false
                        """)
                end

                nested_test("shorthands") do
                    @test "$(get_frame(daf, "cell", FrameColumn["age", "doublet" => "is_doublet"]))" == chomp("""
                        2\u00d72 DataFrame
                         Row \u2502 age    doublet
                             \u2502 Int64  Bool
                        \u2500\u2500\u2500\u2500\u2500\u253c\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500
                           1 \u2502     0     true
                           2 \u2502     1    false
                        """)
                end

                nested_test("!queries") do
                    @test_throws chomp("""
                                       invalid column query: @ cell : age >> Sum
                                       for the axis query: @ cell
                                       of the daf data: memory!
                                       """) get_frame(
                        daf,
                        "cell",
                        ["age" => ": age >> Sum", "doublet" => ": is_doublet"],
                    )
                end
            end
        end

        nested_test("complex") do
            add_axis!(daf, "cell", ["A", "B", "D", "E"])
            add_axis!(daf, "metacell", ["X", "Y"])
            set_vector!(daf, "cell", "metacell", ["X", "X", "Y", "Y"])
            set_vector!(daf, "metacell", "type", ["U", "V"])
            set_vector!(daf, "cell", "age", [0, 1, 2, 3])

            nested_test("axis") do
                @test "$(get_frame(daf, "metacell", ["mean_age" => "@ cell : age / metacell >> Mean"]))" == chomp("""
                    2\u00d71 DataFrame
                     Row \u2502 mean_age
                         \u2502 Float64
                    \u2500\u2500\u2500\u2500\u2500\u253c\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500
                       1 \u2502      0.5
                       2 \u2502      2.5
                    """)
            end

            nested_test("masked") do
                frame = get_frame(
                    daf,
                    "@ metacell [ type = U ]",
                    ["mean_age" => "@ cell [ metacell : type = U ] : age / metacell >> Mean"],
                )
                @test "$(frame)" == chomp(
                    """
                    1\u00d71 DataFrame
                     Row \u2502 mean_age
                         \u2502 Float64
                    \u2500\u2500\u2500\u2500\u2500\u253c\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500
                       1 \u2502      0.5
                    """,
                )
            end

            nested_test("!masked") do
                @test_throws chomp("""
                                   invalid column query: @ cell [ metacell ] : age / metacell >> Mean
                                   for the axis query: @ metacell [ type = U ]
                                   of the daf data: memory!
                                   """) get_frame(
                    daf,
                    q"@ metacell [ type = U ]",
                    ["mean_age" => "@ cell [ metacell ] : age / metacell >> Mean"],
                )
            end
        end
    end
end
