function with_type(value::StorageScalar)::Tuple{StorageScalar, Type}
    return (value, typeof(value))
end

function with_type(array::AbstractArray)::Tuple{AbstractArray, Type}
    return (array, eltype(array))
end

# A reduction operation which implements neither `compute_reduction` nor a protocol.
struct TestUnimplemented <: DataAxesFormats.Registry.ReductionOperation end

# Straightforward computations of the reductions, from all the values.
function reference_mean(values::AbstractVector)::Float64
    return sum(Float64.(values)) / length(values)
end

function reference_var(values::AbstractVector)::Float64
    mean = reference_mean(values)
    return sum((Float64.(values) .- mean) .^ 2) / length(values)
end

function reference_quantile(values::AbstractVector, p::Real)::Float64
    sorted_values = sort(Float64.(values))
    position = p * (length(sorted_values) - 1) + 1
    low_position = floor(Int, position)
    high_position = min(low_position + 1, length(sorted_values))
    low_value = sorted_values[low_position]
    return low_value + (position - low_position) * (sorted_values[high_position] - low_value)
end

function reference_centered(values::AbstractMatrix)::Matrix{Float64}
    return reduce(hcat, [Float64.(column) .- reference_quantile(column, 0.5) for column in eachcol(values)])
end

function reference_mode(values::AbstractVector)::StorageScalar
    count_per_value = Dict{eltype(values), Int}()
    for value in values
        count_per_value[value] = get(count_per_value, value, 0) + 1
    end
    most_count = maximum(Base.values(count_per_value))
    return minimum(value for (value, count) in count_per_value if count == most_count)
end

nested_test("operations") do
    daf = MemoryDaf(; name = "memory!")
    add_axis!(daf, "cell", ["A", "B"])
    add_axis!(daf, "gene", ["X", "Y", "Z"])

    nested_test("eltwise") do
        nested_test("layouts") do
            compute_eltwise = DataAxesFormats.Registry.compute_eltwise
            values = Matrix(sprand(Random.MersenneTwister(123), 40, 9, 0.4)) .* 2
            spaced_values = zeros(80, 9)
            spaced_values[1:2:80, :] .= values
            for (operation, value_of) in (
                (Abs(), abs),
                (Round(), value -> round(Int64, value)),
                (Clamp(; min = 0.2, max = 0.7), value -> clamp(value, 0.2, 0.7)),
                (Convert(; type = Float32), Float32),
                (Log(; eps = 1), value -> log(value + 1)),
            )
                expected = value_of.(values)
                for (input, expected_axis) in (
                    (values, Columns),
                    (transpose(Matrix(transpose(values))), Rows),
                    (view(spaced_values, 1:2:80, :), Columns),
                    (sparse(values), Columns),
                    (transpose(sparse(Matrix(transpose(values)))), Rows),
                )
                    result = compute_eltwise(operation, input)
                    @test isapprox(result, expected)
                    @test major_axis(result) == expected_axis
                end
            end
            return nothing
        end

        # Operations on whole columns stream column-major input, and report other layouts as inefficient.
        nested_test("columns_layouts") do
            compute_eltwise = DataAxesFormats.Registry.compute_eltwise
            values = Matrix(sprand(Random.MersenneTwister(123), 40, 9, 0.4)) .* 2
            values[:, 1] .= 0
            spaced_values = zeros(80, 9)
            spaced_values[1:2:80, :] .= values
            significant_values = hcat(
                [
                    any(column .>= 1.5) ? map(value -> value < 0.5 ? 0.0 : value, column) : zeros(40) for
                    column in eachcol(values)
                ]...,
            )
            for (operation, expected) in (
                (Fraction(), values ./ max.(sum(values; dims = 1), 1)),
                (Significant(; high = 1.5, low = 0.5), significant_values),
                (Centered(), reference_centered(values)),
            )
                for input in (values, view(spaced_values, 1:2:80, :), sparse(values))
                    result = compute_eltwise(operation, input)
                    @test isapprox(result, expected)
                    @test major_axis(result) == Columns
                end
                for input in (transpose(Matrix(transpose(values))), transpose(sparse(Matrix(transpose(values)))))
                    @test_throws "inefficient major axis: Rows" compute_eltwise(operation, input)
                    try
                        TanayLabUtilities.MatrixLayouts.GLOBAL_INEFFICIENT_ACTION_HANDLER = IgnoreHandler
                        result = compute_eltwise(operation, input)
                        @test isapprox(result, expected)
                        @test major_axis(result) == Rows
                    finally
                        TanayLabUtilities.MatrixLayouts.GLOBAL_INEFFICIENT_ACTION_HANDLER = ErrorHandler
                    end
                end
            end
            return nothing
        end

        nested_test("abs") do
            nested_test("string") do
                @test_throws chomp("""
                             invalid value: "String"
                             value must be: a number type
                             for the parameter: type
                             for the operation: Abs
                             in: @ cell : value % Abs type String
                             at:                           \u25b2\u25b2\u25b2\u25b2\u25b2\u25b2
                             """) daf["@ cell : value % Abs type String"]
            end

            nested_test("scalar") do
                set_scalar!(daf, "value", -1)
                @test with_type(daf[LookupScalar("value") |> Abs()]) == (1, UInt64)
                @test with_type(daf[LookupScalar("value") |> Abs(; type = Int8)]) == (1, Int8)
            end

            nested_test("vector") do
                set_vector!(daf, "cell", "value", [-1.0, 2.0])
                @test with_type(daf["@ cell : value % Abs"]) == ([1.0, 2.0], Float64)
                @test with_type(daf["@ cell : value % Abs type Int8"]) == ([1, 2], Int8)
            end

            nested_test("matrix") do
                set_matrix!(daf, "cell", "gene", "value", [0 -1 2; -3 4 5])
                @test with_type(daf["@ cell @ gene :: value % Abs"]) == ([0 1 2; 3 4 5], UInt64)
                @test with_type(daf["@ cell @ gene :: value % Abs type Int8"]) == ([0 1 2; 3 4 5], Int8)
            end

            nested_test("signed_minimum") do
                set_scalar!(daf, "value", Int8(-128))
                @test with_type(daf[LookupScalar("value") |> Abs()]) == (128, UInt8)
                @test with_type(daf[LookupScalar("value") |> Abs(; type = Int64)]) == (128, Int64)
                set_vector!(daf, "cell", "value", Int8[-128, 127])
                @test with_type(daf["@ cell : value % Abs"]) == ([128, 127], UInt8)
                @test with_type(daf["@ cell : value % Abs type Int64"]) == ([128, 127], Int64)
                set_matrix!(daf, "cell", "gene", "value", Int8[-128 1 2; 3 4 -5])
                @test with_type(daf["@ cell @ gene :: value % Abs"]) == ([128 1 2; 3 4 5], UInt8)
                @test with_type(daf["@ cell @ gene :: value % Abs type Int64"]) == ([128 1 2; 3 4 5], Int64)
            end
        end

        nested_test("round") do
            nested_test("!type") do
            end

            nested_test("scalar") do
                set_scalar!(daf, "value", 1.3)
                @test with_type(daf[LookupScalar("value") |> Round()]) == (1, Int64)
                @test with_type(daf[LookupScalar("value") |> Round(; type = Int8)]) == (1, Int8)
            end

            nested_test("vector") do
                set_vector!(daf, "cell", "value", [-1.7, 2.3])
                @test with_type(daf["@ cell : value % Round"]) == ([-2.0, 2.0], Int64)
                @test with_type(daf["@ cell : value % Round type Int8"]) == ([-2, 2], Int8)
            end

            nested_test("matrix") do
                set_matrix!(daf, "cell", "gene", "value", [0 -1.7 2.3; -3.3 4.7 5.2])
                @test with_type(daf["@ cell @ gene :: value % Round"]) == ([0 -2 2; -3 5 5], Int64)
                @test with_type(daf["@ cell @ gene :: value % Round type Int8"]) == ([0 -2 2; -3 5 5], Int8)
            end

            nested_test("sparse") do
                values = sparse([0.0 0.3; 2.6 0.0; 0.0 -0.4])
                result = DataAxesFormats.Registry.compute_eltwise(Round(), values)
                @test result == [0 0; 3 0; 0 0]
                @test nnz(result) == 1
                vector_result = DataAxesFormats.Registry.compute_eltwise(Round(), sparse([0.0, 0.3, 2.6, -0.4]))
                @test vector_result == [0, 0, 3, 0]
                @test nnz(vector_result) == 1
                with_stored_zero = SparseVector(4, [1, 2, 4], [0.0, 1.0, 3.0])
                log_result = DataAxesFormats.Registry.compute_eltwise(Log(; eps = 1), with_stored_zero)
                @test isapprox(log_result, log.([0.0, 1.0, 0.0, 3.0] .+ 1))
                @test nnz(log_result) == 2
                dense_log_result = DataAxesFormats.Registry.compute_eltwise(Log(; eps = 0.5), with_stored_zero)
                @test dense_log_result isa Vector{Float64}
                @test isapprox(dense_log_result, log.([0.0, 1.0, 0.0, 3.0] .+ 0.5))
            end

            # Fewer than 64 entries, with `UInt64` axes.
            nested_test("read_only_uint64") do
                values = SparseArrays.ReadOnly(SparseVector{Bool, UInt64}(60, UInt64[3, 10, 60], [true, true, true]))
                @test DataAxesFormats.Registry.compute_eltwise(Round(), values) == values
            end

            nested_test("float_type") do
                set_scalar!(daf, "value", 1.6)
                @test with_type(daf[". value % Round type Float32"]) == (2, Float32)
                set_vector!(daf, "cell", "value", [-1.7, 2.3])
                @test with_type(daf["@ cell : value % Round type Float32"]) == (Float32[-2, 2], Float32)
                set_matrix!(daf, "cell", "gene", "value", [0 -1.7 2.3; -3.3 4.7 5.2])
                @test with_type(daf["@ cell @ gene :: value % Round type Float32"]) ==
                      (Float32[0 -2 2; -3 5 5], Float32)
            end

            nested_test("digits") do
                set_scalar!(daf, "value", 2.345)
                @test with_type(daf[". value % Round digits 2"]) == (2.35, Float64)
                set_vector!(daf, "cell", "value", [-1.76, 2.34])
                @test with_type(daf["@ cell : value % Round digits 1"]) == ([-1.8, 2.3], Float64)
                @test with_type(daf["@ cell : value % Round digits 1 type Float32"]) == (Float32[-1.8, 2.3], Float32)
                set_matrix!(daf, "cell", "gene", "value", [-17.6 23.4 5.0; 125.0 135.0 0.0])
                @test with_type(daf["@ cell @ gene :: value % Round digits -1"]) == ([-20 20 0; 120 140 0], Int64)
                # Rounding these through `Float64` gives `1.0e17`.
                set_vector!(daf, "cell", "value", [10^17 + 7, -10^17 - 7]; overwrite = true)
                @test with_type(daf["@ cell : value % Round digits -1"]) == ([10^17 + 10, -10^17 - 10], Int64)
                @test with_type(daf["@ cell : value % Round digits -40"]) == ([0, 0], Int64)
                result = DataAxesFormats.Registry.compute_eltwise(Round(; digits = 1), sparse([0.0, 0.34, 0.0]))
                @test result == [0.0, 0.3, 0.0]
                @test nnz(result) == 1
                @test_throws chomp("""
                             positive digits: 1
                             for the integer type: Int8
                             for the eltwise operation: Round
                             in: . value % Round digits 1 type Int8
                             at:           \u25b2\u25b2\u25b2\u25b2\u25b2
                             """) daf[". value % Round digits 1 type Int8"]
            end
        end

        nested_test("clamp") do
            nested_test("!number") do
                @test_throws chomp("""
                             invalid value: "q"
                             value must be: a valid Float64
                             for the parameter: max
                             for the operation: Clamp
                             in: . value % Clamp max q
                             at:                     \u25b2
                             """) daf[". value % Clamp max q"]
            end

            nested_test("!bounds") do
                @test_throws chomp("""
                             missing required parameter: min or max
                             for the eltwise operation: Clamp
                             in: . value % Clamp
                             at:           \u25b2\u25b2\u25b2\u25b2\u25b2
                             """) daf[". value % Clamp"]
            end

            nested_test("!finite") do
                @test_throws chomp("""
                             invalid value: "Inf"
                             value must be: a finite Float64
                             for the parameter: max
                             for the operation: Clamp
                             in: . value % Clamp max Inf
                             at:                     \u25b2\u25b2\u25b2
                             """) daf[". value % Clamp max Inf"]
            end

            nested_test("!max") do
                @test_throws chomp("""
                             invalid value: "0"
                             value must be: larger than min (1)
                             for the parameter: max
                             for the operation: Clamp
                             in: . value % Clamp min 1 max 0
                             at:                           \u25b2
                             """) daf[". value % Clamp min 1 max 0"]
            end

            nested_test("scalar") do
                set_scalar!(daf, "value", 1.3)
                @test with_type(daf[LookupScalar("value") |> Clamp(; min = 0.5, max = 1.5)]) == (1.3, Float64)
                @test with_type(daf[LookupScalar("value") |> Clamp(; max = 0.5)]) == (0.5, Float64)
                @test with_type(daf[LookupScalar("value") |> Clamp(; min = 1.5)]) == (1.5, Float64)
            end

            nested_test("vector") do
                nested_test("float") do
                    set_vector!(daf, "cell", "value", [-1.7, 2.3])
                    @test with_type(daf["@ cell : value % Clamp max 0"]) == ([-1.7, 0.0], Float64)
                    @test with_type(daf["@ cell : value % Clamp min 0"]) == ([0.0, 2.3], Float64)
                end

                nested_test("int") do
                    set_vector!(daf, "cell", "value", [-1, 2])
                    @test with_type(daf["@ cell : value % Clamp max 0"]) == ([-1, 0], Int64)
                    @test with_type(daf["@ cell : value % Clamp min 0"]) == ([0, 2], Int64)
                end

                nested_test("mix") do
                    set_vector!(daf, "cell", "value", [-1, 2])
                    @test_throws chomp("""
                                 the Clamp max: 0.5
                                 is not an integer, for the integer input type: Int64
                                 specify a type for the Clamp
                                 """) daf["@ cell : value % Clamp max 0.5"]
                    @test_throws chomp("""
                                 the Clamp min: 0.5
                                 is not an integer, for the integer input type: Int64
                                 specify a type for the Clamp
                                 """) daf["@ cell : value % Clamp min 0.5"]
                    @test with_type(daf["@ cell : value % Clamp type Float64 max 0.5"]) == ([-1.0, 0.5], Float64)
                    @test with_type(daf["@ cell : value % Clamp type Float64 min 0.5"]) == ([0.5, 2.0], Float64)
                end

                nested_test("int64") do
                    set_vector!(daf, "cell", "value", [2^53 + 1, typemax(Int64)])
                    @test with_type(daf["@ cell : value % Clamp min 0"]) == ([2^53 + 1, typemax(Int64)], Int64)
                    @test with_type(daf["@ cell : value % Clamp max 0"]) == ([0, 0], Int64)
                    @test with_type(daf["@ cell : value % Clamp min 9007199254740993"]) ==
                          ([2^53 + 1, typemax(Int64)], Int64)
                    @test with_type(daf["@ cell : value % Clamp max 9007199254740993"]) == ([2^53 + 1, 2^53 + 1], Int64)
                    set_scalar!(daf, "value", 2^53 + 1)
                    @test with_type(daf[LookupScalar("value") |> Clamp(; min = 0)]) == (2^53 + 1, Int64)
                    @test with_type(daf[LookupScalar("value") |> Clamp(; max = 2 ^ 53 + 1)]) == (2^53 + 1, Int64)
                    @test with_type(daf[LookupScalar("value") |> Clamp(; max = 2 ^ 53)]) == (2^53, Int64)
                end

                nested_test("uint64") do
                    set_vector!(daf, "cell", "value", UInt64[1, typemax(UInt64) - 1])
                    @test with_type(daf["@ cell : value % Clamp min 18446744073709551615"]) ==
                          ([typemax(UInt64), typemax(UInt64)], UInt64)
                end

                nested_test("outside_type") do
                    set_vector!(daf, "cell", "value", UInt8[1, 2])
                    @test with_type(daf["@ cell : value % Clamp max 300"]) == ([1, 2], UInt8)
                    @test with_type(daf["@ cell : value % Clamp min -5"]) == ([1, 2], UInt8)
                    @test_throws chomp("""
                                 the Clamp min: 300
                                 is above the input type: UInt8
                                 specify a type for the Clamp
                                 """) daf["@ cell : value % Clamp min 300"]
                    @test_throws chomp("""
                                 the Clamp max: -5
                                 is below the input type: UInt8
                                 specify a type for the Clamp
                                 """) daf["@ cell : value % Clamp max -5"]
                    @test with_type(daf["@ cell : value % Clamp type UInt16 min 300"]) == ([300, 300], UInt16)
                    @test with_type(daf["@ cell : value % Clamp type Int16 max -5"]) == ([-5, -5], Int16)
                end

                nested_test("type") do
                    set_vector!(daf, "cell", "value", [-1, 2])
                    @test with_type(daf["@ cell : value % Clamp type Float32 max 0"]) == ([-1, 0], Float32)
                    @test with_type(daf["@ cell : value % Clamp type Float32 min 0"]) == ([0, 2], Float32)
                end
            end

            nested_test("matrix") do
                set_matrix!(daf, "cell", "gene", "value", [0 -1.7 2.3; -3.3 4.7 5.2])
                @test with_type(daf["@ cell @ gene :: value % Clamp min 0 max 4"]) == ([0 0 2.3; 0 4 4], Float64)
            end

            nested_test("sparse") do
                values = sprand(Random.MersenneTwister(123), 2000, 200, 0.05)
                result = DataAxesFormats.Registry.compute_eltwise(Clamp(; min = 0.5, max = 0.8), values)
                @test result == clamp.(Matrix(values), 0.5, 0.8)
            end

            nested_test("sparse_zeros") do
                values = sparse([0.0 0.3; 2.6 0.0; 0.0 -0.4])
                result = DataAxesFormats.Registry.compute_eltwise(Clamp(; min = 0.0, max = 1.0), values)
                @test result == [0.0 0.3; 1.0 0.0; 0.0 0.0]
                @test nnz(result) == 2
            end
        end

        nested_test("convert") do
            nested_test("invalid") do
                @test_throws chomp("""
                             missing required parameter: type
                             for the eltwise operation: Convert
                             in: @ cell : value % Convert
                             at:                  \u25b2\u25b2\u25b2\u25b2\u25b2\u25b2\u25b2
                             """) daf["@ cell : value % Convert"]
            end

            nested_test("scalar") do
                set_scalar!(daf, "value", 1)
                @test with_type(daf[LookupScalar("value") |> Convert(; type = Int8)]) == (1, Int8)
            end

            nested_test("vector") do
                set_vector!(daf, "cell", "value", [-1, 2])
                @test with_type(daf["@ cell : value % Convert type Int8"]) == ([-1, 2], Int8)
            end

            # Fewer than 64 entries, with `UInt64` axes.
            nested_test("read_only_uint64") do
                values = SparseArrays.ReadOnly(SparseVector{Float32, UInt64}(60, UInt64[3, 10, 60], Float32[1, 1, 1]))
                @test DataAxesFormats.Registry.compute_eltwise(Convert(; type = Bool), values) == values
            end

            nested_test("matrix") do
                set_matrix!(daf, "cell", "gene", "value", [0 -1.7 2.3; -3.3 4.7 5.2])
                @test with_type(daf["@ cell @ gene :: value % Convert type Float32"]) ==
                      (Float32[0 -1.7 2.3; -3.3 4.7 5.2], Float32)
            end

            nested_test("string") do
                compute_eltwise = DataAxesFormats.Registry.compute_eltwise

                nested_test("invalid") do
                    @test_throws chomp("""
                                 invalid value: "Text"
                                 value must be: a number type or String
                                 for the parameter: type
                                 for the operation: Convert
                                 in: @ cell : value % Convert type Text
                                 at:                               \u25b2\u25b2\u25b2\u25b2
                                 """) daf["@ cell : value % Convert type Text"]
                end

                nested_test("scalar") do
                    set_scalar!(daf, "value", true)
                    @test with_type(daf[LookupScalar("value") |> Convert(; type = String)]) == ("true", String)
                end

                nested_test("vector") do
                    nested_test("bool") do
                        set_vector!(daf, "cell", "value", [true, false])
                        @test with_type(daf["@ cell : value % Convert type String"]) == (["true", "false"], String)
                    end

                    nested_test("number") do
                        set_vector!(daf, "cell", "value", [-1, 2])
                        @test with_type(daf["@ cell : value % Convert type string"]) == (["-1", "2"], String)
                    end

                    nested_test("sparse") do
                        @test compute_eltwise(Convert(; type = String), sparse([0, 3])) == ["0", "3"]
                    end
                end

                nested_test("matrix") do
                    nested_test("dense") do
                        set_matrix!(daf, "cell", "gene", "value", [0 -1 2; -3 4 5])
                        @test with_type(daf["@ cell @ gene :: value % Convert type String"]) ==
                              (["0" "-1" "2"; "-3" "4" "5"], String)
                    end

                    nested_test("sparse") do
                        result = compute_eltwise(Convert(; type = String), sparse(Bool[true false; false true]))
                        @test !issparse(result)
                        @test result == ["true" "false"; "false" "true"]
                    end

                    nested_test("rows") do
                        result = compute_eltwise(Convert(; type = String), transpose([1 2; 3 4]))
                        @test major_axis(result) == Rows
                        @test result == ["1" "3"; "2" "4"]
                    end
                end
            end
        end

        nested_test("fraction") do
            nested_test("integer") do
                @test_throws chomp("""
                             invalid value: "Int32"
                             value must be: a float type
                             for the parameter: type
                             for the operation: Fraction
                             in: @ cell : value % Fraction type Int32
                             at:                                \u25b2\u25b2\u25b2\u25b2\u25b2
                             """) with_type(daf["@ cell : value % Fraction type Int32"])
            end

            nested_test("scalar") do
                set_scalar!(daf, "value", 1)
                @test_throws "applying Fraction eltwise operation to a scalar" daf[LookupScalar("value") |> Fraction()]
            end

            nested_test("vector") do
                nested_test("()") do
                    set_vector!(daf, "cell", "value", [1, 3])
                    @test with_type(daf["@ cell : value % Fraction"]) == ([0.25, 0.75], Float64)
                    @test with_type(daf["@ cell : value % Fraction type Float32"]) == ([0.25, 0.75], Float32)
                end

                nested_test("zero") do
                    set_vector!(daf, "cell", "value", [0, 0])
                    @test with_type(daf["@ cell : value % Fraction"]) == ([0, 0], Float64)
                end
            end

            nested_test("matrix") do
                nested_test("()") do
                    set_matrix!(daf, "cell", "gene", "value", [0 0 2; 1 0 6])
                    @test with_type(daf["@ cell @ gene :: value % Fraction"]) == ([0 0 0.25; 1 0 0.75], Float64)
                    @test with_type(daf["@ cell @ gene :: value % Fraction type Float32"]) ==
                          ([0 0 0.25; 1 0 0.75], Float32)
                end

                nested_test("zero") do
                    nested_test("dense") do
                        set_matrix!(daf, "cell", "gene", "value", [1 0 2; -1 0 6])
                        @test with_type(daf["@ cell @ gene :: value % Fraction"]) == ([0 0 0.25; 0 0 0.75], Float64)
                    end

                    nested_test("sparse") do
                        values = sparse([1.0 0.0 2.0; -1.0 0.0 6.0])
                        result = DataAxesFormats.Registry.compute_eltwise(Fraction(), values)
                        @test issparse(result)
                        @test result == [0 0 0.25; 0 0 0.75]
                        @test nnz(result) == 2
                    end
                end
            end
        end

        nested_test("centered") do
            compute_eltwise = DataAxesFormats.Registry.compute_eltwise

            nested_test("integer") do
                @test_throws chomp("""
                             invalid value: "Int32"
                             value must be: a float type
                             for the parameter: type
                             for the operation: Centered
                             in: @ cell : value % Centered type Int32
                             at:                                \u25b2\u25b2\u25b2\u25b2\u25b2
                             """) with_type(daf["@ cell : value % Centered type Int32"])
            end

            nested_test("scalar") do
                set_scalar!(daf, "value", 1)
                @test_throws "applying Centered eltwise operation to a scalar" daf[LookupScalar("value") |> Centered()]
            end

            nested_test("vector") do
                nested_test("dense") do
                    set_vector!(daf, "cell", "value", [1, 4])
                    @test with_type(daf["@ cell : value % Centered"]) == ([-1.5, 1.5], Float64)
                    @test with_type(daf["@ cell : value % Centered type Float32"]) == ([-1.5, 1.5], Float32)
                end

                nested_test("sparse") do
                    nested_test("zero") do
                        result = compute_eltwise(Centered(), sparse([0.0, 0.0, 0.0, 5.0]))
                        @test issparse(result)
                        @test result == [0, 0, 0, 5]
                    end

                    # Half the values are zeros, so the median is the mean of a zero and the smallest stored value.
                    nested_test("half") do
                        result = compute_eltwise(Centered(), sparse([0.0, 0.0, 1.0, 3.0]))
                        @test !issparse(result)
                        @test result == [-0.5, -0.5, 0.5, 2.5]
                    end
                end

                nested_test("empty") do
                    @test compute_eltwise(Centered(), Float64[]) == Float64[]
                end
            end

            nested_test("matrix") do
                nested_test("dense") do
                    set_matrix!(daf, "cell", "gene", "value", [0 0 2; 1 0 6])
                    @test with_type(daf["@ cell @ gene :: value % Centered"]) == ([-0.5 0 -2; 0.5 0 2], Float64)
                    @test with_type(daf["@ cell @ gene :: value % Centered type Float32"]) ==
                          ([-0.5 0 -2; 0.5 0 2], Float32)
                end

                nested_test("sparse") do
                    nested_test("zero") do
                        values = sparse([0.0 0.0 2.0; 0.0 0.0 0.0; 1.0 0.0 0.0])
                        result = compute_eltwise(Centered(), values)
                        @test issparse(result)
                        @test result == values
                        @test nnz(result) == 2
                    end

                    nested_test("!zero") do
                        result = compute_eltwise(Centered(), sparse([1.0 0.0 2.0; 2.0 0.0 0.0; 3.0 0.0 0.0]))
                        @test !issparse(result)
                        @test result == [-1 0 2; 0 0 0; 1 0 0]
                    end
                end

                nested_test("empty") do
                    @test size(compute_eltwise(Centered(), zeros(0, 3))) == (0, 3)
                    @test size(compute_eltwise(Centered(), zeros(3, 0))) == (3, 0)
                    @test size(compute_eltwise(Centered(), sparse(zeros(0, 3)))) == (0, 3)
                    @test size(compute_eltwise(Centered(), sparse(zeros(3, 0)))) == (3, 0)
                end
            end
        end

        nested_test("log") do
            nested_test("!positive") do
                @test_throws chomp("""
                             invalid value: "0"
                             value must be: positive and not 1
                             for the parameter: base
                             for the operation: Log
                             in: . value % Log base 0
                             at:                    \u25b2
                             """) daf[". value % Log base 0"]
                @test_throws chomp("""
                             invalid value: "1"
                             value must be: positive and not 1
                             for the parameter: base
                             for the operation: Log
                             in: . value % Log base 1
                             at:                    \u25b2
                             """) daf[". value % Log base 1"]
            end

            nested_test("zero") do
                message = "non-positive value for the Log operation"
                set_scalar!(daf, "value", 0)
                @test_throws message daf[". value % Log"]
                set_vector!(daf, "cell", "value", [0.0, 2.0])
                @test_throws message daf["@ cell : value % Log base 2"]
                set_matrix!(daf, "cell", "gene", "value", [0 1 2; 3 4 5])
                @test_throws message daf["@ cell @ gene :: value % Log"]
            end

            nested_test("negative") do
                @test_throws chomp("""
                             invalid value: "-1"
                             value must be: not negative
                             for the parameter: eps
                             for the operation: Log
                             in: . value % Log eps -1
                             at:                   \u25b2\u25b2
                             """) daf[". value % Log eps -1"]
            end

            nested_test("special") do
                set_scalar!(daf, "value", 0)
                @test isapprox(daf[". value % Log base e eps pi"], log(pi))
            end

            nested_test("scalar") do
                set_scalar!(daf, "value", 1)
                @test with_type(daf[LookupScalar("value") |> Log()]) == (0, Float64)
                @test with_type(daf[LookupScalar("value") |> Log(; type = Float32)]) == (0, Float32)
            end

            nested_test("vector") do
                set_vector!(daf, "cell", "value", [1.0, 2.0])
                @test with_type(daf["@ cell : value % Log base 2"]) == ([0.0, 1.0], Float64)
                @test with_type(daf["@ cell : value % Log base 2 eps 1 type Float32"]) ==
                      (Float32[1.0, log2(3)], Float32)
            end

            # A `Float32` result of 64-bit integers past 32 bits isn't vectorized, since `@turbo` would truncate them.
            nested_test("64 bit integers") do
                for element_type in (Int64, UInt64)
                    set_vector!(daf, "cell", "value", element_type[2 ^ 33, 2 ^ 34]; overwrite = true)
                    @test_throws "@turbo would truncate 64-bit integers" daf["@ cell : value % Log base 2 type Float32"]
                    try
                        TanayLabUtilities.MatrixLayouts.GLOBAL_INEFFICIENT_ACTION_HANDLER = IgnoreHandler
                        @test with_type(daf["@ cell : value % Log base 2 type Float32"]) ==
                              (Float32[33.0, 34.0], Float32)
                    finally
                        TanayLabUtilities.MatrixLayouts.GLOBAL_INEFFICIENT_ACTION_HANDLER = ErrorHandler
                    end
                end
            end

            nested_test("matrix") do
                set_matrix!(daf, "cell", "gene", "value", [0 1 2; 3 4 5])
                @test with_type(daf["@ cell @ gene :: value % Log eps 1"]) ==
                      ([log(1) log(2) log(3); log(4) log(5) log(6)], Float64)
            end

            nested_test("sparse") do
                set_vector!(daf, "cell", "value", sparse([0.0, 3.0]))
                set_matrix!(daf, "cell", "gene", "value", sparse([0.0 1.0 0.0; 3.0 0.0 5.0]); relayout = false)
                @test daf["@ cell : value % Log eps 1"] == [log(1), log(4)]
                @test daf["@ cell @ gene :: value % Log eps 1"] == [log(1) log(2) log(1); log(4) log(1) log(6)]
                vector_result = daf["@ cell : value % Log eps 1"].array
                @test issparse(vector_result) && nnz(vector_result) == 1
                matrix_result = daf["@ cell @ gene :: value % Log eps 1"].array
                @test issparse(matrix_result) && nnz(matrix_result) == 3
                @test daf["@ cell @ gene :: value % Log eps 2"] == [log(2) log(3) log(2); log(5) log(2) log(7)]
            end

            # A fully stored or empty sparse input has no implicit zeros, so a zero is never mapped, and `eps 0` works
            # as it does for dense data.
            nested_test("no_implicit_zeros") do
                set_vector!(daf, "cell", "value", sparse([1.0, 3.0]))
                set_matrix!(daf, "cell", "gene", "value", sparse([1.0 2.0 4.0; 3.0 5.0 6.0]); relayout = false)
                @test daf["@ cell : value % Log eps 0"] == log.([1.0, 3.0])
                @test daf["@ cell @ gene :: value % Log eps 0"] == log.([1.0 2.0 4.0; 3.0 5.0 6.0])
                compute_eltwise = DataAxesFormats.Registry.compute_eltwise
                @test compute_eltwise(Log(; eps = 0), spzeros(0)) == compute_eltwise(Log(; eps = 0), Float64[])
                @test compute_eltwise(Log(; eps = 0), spzeros(0, 3)) == compute_eltwise(Log(; eps = 0), zeros(0, 3))
            end

            nested_test("rows") do
                values = Float64[0 1 2; 3 4 5]
                result = DataAxesFormats.Registry.compute_eltwise(Log(; eps = 1), transpose(values))
                @test major_axis(result) == Rows
                @test isapprox(result, transpose(log.(values .+ 1)))
            end

            nested_test("packed") do
                mktempdir() do path
                    packed = FilesDaf(path * "/packed.daf", "w+"; name = "packed!", packed = true)
                    add_axis!(packed, "cell", ["c$(index)" for index in 1:4096])
                    add_axis!(packed, "gene", ["X", "Y"])
                    values = Float32[row + column for row in 1:4096, column in 1:2]
                    set_vector!(packed, "cell", "value", values[:, 1])
                    set_matrix!(packed, "cell", "gene", "value", values; relayout = false)
                    sparse_values = sparse(Float32[row % 7 == 0 ? row + column : 0 for row in 1:4096, column in 1:2])
                    set_matrix!(packed, "cell", "gene", "sparse", sparse_values; relayout = false)
                    @test isapprox(packed["@ cell @ gene :: sparse % Log eps 2"], log.(sparse_values .+ 2))
                    @test packed["@ cell @ gene :: sparse % Clamp min 1 max 100"] == clamp.(sparse_values, 1, 100)
                    @test isapprox(packed["@ cell : value % Log eps 1"], log.(values[:, 1] .+ 1))
                    @test isapprox(packed["@ cell @ gene :: value % Log eps 1"], log.(values .+ 1))
                    @test packed["@ cell @ gene :: value % Abs"] == abs.(values)
                    @test packed["@ cell @ gene :: value % Round"] == round.(Int64, values)
                    @test packed["@ cell @ gene :: value % Clamp min 10 max 20"] == clamp.(values, 10, 20)
                    @test packed["@ cell @ gene :: value % Convert type Float64"] == Float64.(values)
                    @test isapprox(packed["@ cell @ gene :: value % Fraction"], values ./ sum(values; dims = 1))
                    @test isapprox(
                        packed["@ cell @ gene :: sparse % Fraction"],
                        sparse_values ./ sum(sparse_values; dims = 1),
                    )
                    @test isapprox(
                        packed["@ cell : value % Centered"],
                        values[:, 1] .- reference_quantile(values[:, 1], 0.5),
                    )
                    @test isapprox(packed["@ cell @ gene :: value % Centered"], reference_centered(values))
                    @test packed["@ cell @ gene :: sparse % Centered"] == sparse_values
                    @test packed["@ cell @ gene :: value % Significant high 4000 low 3000"] ==
                          map(value -> value < 3000 ? 0 : value, values)
                    @test packed["@ cell @ gene :: sparse % Significant high 4000 low 3000"] ==
                          map(value -> value < 3000 ? 0 : value, sparse_values)
                    # The cached query results hold no materialization of the lazy inputs. The tasks of the last
                    # parallel loop stay reachable (with the input they captured) until other tasks run.
                    parallel_loop_wo_rng(1:1000; name = "release") do _
                        return nothing
                    end
                    GC.gc()
                    GC.gc()
                    for lazy in (
                        get_vector(packed, "cell", "value").array,
                        get_matrix(packed, "cell", "gene", "value"; relayout = false).array,
                        get_matrix(packed, "cell", "gene", "sparse"; relayout = false).array,
                    )
                        @test DataAxesFormats.PackedFormat.existing_materialization(lazy.materialization_cell) ===
                              nothing
                    end
                    return nothing
                end
            end
        end

        nested_test("significant") do
            nested_test("!positive") do
                @test_throws chomp("""
                             invalid value: "0"
                             value must be: positive
                             for the parameter: high
                             for the operation: Significant
                             in: @ cell : value % Significant high 0
                             at:                                   \u25b2
                             """) daf["@ cell : value % Significant high 0"]
            end

            nested_test("negative") do
                @test_throws chomp("""
                             invalid value: "-1"
                             value must be: not negative
                             for the parameter: low
                             for the operation: Significant
                             in: @ cell : value % Significant high 1 low -1
                             at:                                         \u25b2\u25b2
                             """) daf["@ cell : value % Significant high 1 low -1"]
            end

            nested_test("!low") do
                @test_throws chomp("""
                             invalid value: "2"
                             value must be: at most high (1.0)
                             for the parameter: low
                             for the operation: Significant
                             in: @ cell : value % Significant high 1 low 2
                             at:                                         \u25b2
                             """) daf["@ cell : value % Significant high 1 low 2"]
            end

            nested_test("scalar") do
                set_scalar!(daf, "value", 1)
                @test_throws "applying Significant eltwise operation to a scalar" daf[LookupScalar(
                    "value",
                ) |> Significant(; high = 3.0)]
            end

            nested_test("vector") do
                nested_test("dense") do
                    set_vector!(daf, "cell", "value", [1, 3])
                    @test with_type(daf["@ cell : value"]) == ([1, 3], Int64)
                    @test with_type(daf["@ cell : value % Significant high 3"]) == ([0, 3], Int64)
                    @test with_type(daf["@ cell : value % Significant high 3 low 1"]) == ([1, 3], Int64)
                end

                nested_test("sparse") do
                    set_vector!(daf, "cell", "value", SparseVector([1, 3]))
                    @test with_type(daf["@ cell : value"]) == ([1, 3], Int64)
                    @test with_type(daf["@ cell : value % Significant high 3"]) == ([0, 3], Int64)
                    @test with_type(daf["@ cell : value % Significant high 3 low 1"]) == ([1, 3], Int64)
                end

                nested_test("unsigned") do
                    set_vector!(daf, "cell", "value", UInt8[1, 3])
                    @test with_type(daf["@ cell : value % Significant high 3"]) == ([0, 3], UInt8)
                end

                nested_test("fractional") do
                    set_vector!(daf, "cell", "value", [1, 3])
                    @test with_type(daf["@ cell : value % Significant high 2.5"]) == ([0, 3], Int64)
                end
            end

            nested_test("matrix") do
                nested_test("dense") do
                    set_matrix!(daf, "cell", "gene", "value", [1.0 2.0 2.0; -3.0 1.0 6.0])
                    @test with_type(daf["@ cell @ gene :: value % Significant high 3 low 2"]) ==
                          ([0.0 0.0 2.0; -3.0 0.0 6.0], Float64)
                end

                nested_test("unsigned") do
                    set_matrix!(daf, "cell", "gene", "value", UInt8[1 2 2; 3 1 6])
                    @test with_type(daf["@ cell @ gene :: value % Significant high 3 low 2"]) ==
                          (UInt8[0 0 2; 3 0 6], UInt8)
                end

                nested_test("sparse") do
                    set_matrix!(daf, "cell", "gene", "value", sparse_matrix_csc([0.0 2.0 2.0; -3.0 0.0 6.0]))
                    @test with_type(daf["@ cell @ gene :: value % Significant high 3 low 2"]) ==
                          ([0.0 0.0 2.0; -3.0 0.0 6.0], Float64)
                end
            end
        end
    end

    nested_test("reduction") do
        # Reducing the rows of each group in one pass over each column gives the same results as reducing each group's
        # rows on their own.
        nested_test("grouped") do
            compute_reduction = DataAxesFormats.Registry.compute_reduction
            reduction_result_type = DataAxesFormats.Registry.reduction_result_type
            supports_grouped_reduction = DataAxesFormats.Registry.supports_grouped_reduction
            group_index_per_row = [1, 2, 0, 1, 3, 2, 1, 0, 3, 3, 2, 1]
            integers = Int64[
                0 3 0 1 0
                2 0 0 0 5
                0 0 7 0 0
                4 1 0 0 0
                0 0 0 2 1
                1 0 3 0 0
                0 6 0 0 2
                9 0 0 4 0
                0 0 1 0 0
                3 0 0 0 0
                0 2 0 5 0
                0 0 0 0 3
            ]
            floats = integers .* 0.5
            operations = (
                Count(),
                Sum(),
                Max(),
                Min(),
                Mean(),
                GeoMean(; eps = 1.0),
                Var(),
                VarN(; eps = 1.0),
                Std(),
                StdN(; eps = 1.0),
            )
            for operation in operations
                @test supports_grouped_reduction(operation)
                for values in (integers, floats, sparse(integers), sparse(floats))
                    result = compute_grouped_reduction(operation, values, group_index_per_row, 3)
                    @test size(result) == (3, 5)
                    @test eltype(result) == reduction_result_type(operation, eltype(values))
                    for group_index in 1:3
                        expected = compute_reduction(operation, values[group_index_per_row .== group_index, :], 1)
                        @test isapprox(result[group_index, :], expected)
                    end
                end
            end
            @test !supports_grouped_reduction(Median())
            return nothing
        end

        nested_test("buffered") do
            compute_reduction = DataAxesFormats.Registry.compute_reduction
            reduction_result_type = DataAxesFormats.Registry.reduction_result_type
            supports_buffer_reduction = DataAxesFormats.Registry.supports_buffer_reduction
            supports_grouped_reduction = DataAxesFormats.Registry.supports_grouped_reduction
            group_index_per_row = [1, 2, 3, 1, 2, 3, 1, 0]
            integers = [
                0 0 0 2 1
                1 0 3 0 0
                0 6 0 0 2
                9 0 0 4 0
                0 0 1 0 0
                3 0 0 0 0
                0 2 0 5 0
                0 0 0 0 3
            ]
            floats = integers .* 0.5
            for operation in (Median(), Quantile(; p = 0.3), Mode())
                @test !supports_grouped_reduction(operation)
                @test supports_buffer_reduction(operation)
                for values in (integers, floats, sparse(integers), sparse(floats))
                    result = compute_grouped_reduction(operation, values, group_index_per_row, 3)
                    @test size(result) == (3, 5)
                    @test eltype(result) == reduction_result_type(operation, eltype(values))
                    for group_index in 1:3
                        expected = compute_reduction(operation, values[group_index_per_row .== group_index, :], 1)
                        @test isapprox(result[group_index, :], expected)
                    end
                end
            end
            strings = ["a" "b"; "b" "b"; "a" "c"; "c" "c"]
            @test compute_grouped_reduction(Mode(), strings, [1, 1, 2, 2], 2) == ["a" "b"; "a" "c"]
            return nothing
        end

        nested_test("grouped_row_major") do
            values = transpose([1 3 5 7; 2 4 6 8])
            @test_throws "inefficient major axis: Rows" compute_grouped_reduction(Sum(), values, [1, 2, 1, 2], 2)
            try
                TanayLabUtilities.MatrixLayouts.GLOBAL_INEFFICIENT_ACTION_HANDLER = IgnoreHandler
                result = compute_grouped_reduction(Sum(), values, [1, 2, 1, 2], 2)
                @test result == [6 8; 10 12]
                @test major_axis(result) == Rows
            finally
                TanayLabUtilities.MatrixLayouts.GLOBAL_INEFFICIENT_ACTION_HANDLER = ErrorHandler
            end
            return nothing
        end

        nested_test("grouped_in_place") do
            group_index_per_row = [1, 2, 3, 1, 2, 3, 1, 0]
            integers = [
                0 0 0 2 1
                1 0 3 0 0
                0 6 0 0 2
                9 0 0 4 0
                0 0 1 0 0
                3 0 0 0 0
                0 2 0 5 0
                0 0 0 0 3
            ]
            column_indices = [5, 1, 4]
            for values in (integers, sparse(integers), view(sparse(integers), :, column_indices))
                for operation in (Sum(; type = UInt32), Median())
                    expected = compute_grouped_reduction(operation, values, group_index_per_row, 3)
                    buffer = fill(convert(eltype(expected), 77), 4, 6)
                    output = view(buffer, 1:3, 1:size(values, 2))
                    @test compute_grouped_reduction!(output, operation, values, group_index_per_row, 3) === nothing
                    @test output == expected
                    @test all(buffer[4, :] .== 77)
                    @test all(buffer[:, (size(values, 2) + 1):end] .== 77)
                end
            end
            @test_throws AssertionError compute_grouped_reduction!(
                zeros(Int, 2, 2),
                Sum(),
                transpose([1 3 5 7; 2 4 6 8]),
                [1, 2, 1, 2],
                2,
            )
            return nothing
        end

        nested_test("grouped_columns") do
            compute_reduction = DataAxesFormats.Registry.compute_reduction
            reduction_result_type = DataAxesFormats.Registry.reduction_result_type
            compute_grouped_columns_reduction! = DataAxesFormats.Operations.compute_grouped_columns_reduction!
            column_indices_per_group = [[5, 1], [2, 4, 7], [6]]
            columns_read_by_groups = DataAxesFormats.Operations.columns_read_by_groups
            @test columns_read_by_groups(7, column_indices_per_group) == [1, 2, 4, 5, 6, 7]
            @test columns_read_by_groups(7, [[3, 1, 2], [4, 5, 6, 7]]) === nothing
            integers = [
                0 0 0 2 1 0 4
                1 0 3 0 0 0 0
                0 6 0 0 2 0 1
                9 0 0 4 0 0 0
            ]
            floats = integers .* 0.5
            for operation in (Sum(), Count(), Mean(), Max(), Min(), Var(), Std(), GeoMean(), Median(), Mode())
                for values in (integers, floats, sparse(integers), sparse(floats))
                    result = Matrix{reduction_result_type(operation, eltype(values))}(undef, 4, 3)
                    compute_grouped_columns_reduction!(result, operation, values, column_indices_per_group)
                    for (group_index, column_indices) in enumerate(column_indices_per_group)
                        expected = compute_reduction(operation, permutedims(values[:, column_indices]), 1)
                        @test isapprox(result[:, group_index], expected)
                    end
                end
            end
            strings = ["a" "b" "b" "c"; "c" "c" "a" "a"]
            result = Matrix{String}(undef, 2, 2)
            compute_grouped_columns_reduction!(result, Mode(), strings, [[1, 2, 3], [4, 3]])
            @test result == ["b" "b"; "c" "a"]
            return nothing
        end

        nested_test("columns") do
            compute_reduction = DataAxesFormats.Registry.compute_reduction
            compute_columns_reduction = DataAxesFormats.Operations.compute_columns_reduction
            compute_streamed_matrix_reduction = DataAxesFormats.Operations.compute_streamed_matrix_reduction
            integers = [
                0 0 0 2 1 0 4
                1 0 3 0 0 0 0
                0 6 0 0 2 0 1
                9 0 0 4 0 0 0
            ]
            floats = integers .* 0.5
            for operation in (Sum(), Count(), Mean(), Max(), Min(), Var(), StdN(), GeoMean(), Median(), Mode())
                for values in (integers, floats, sparse(integers), sparse(floats))
                    @test isapprox(
                        compute_columns_reduction(operation, values),
                        compute_reduction(operation, permutedims(values), 1),
                    )
                    if DataAxesFormats.Registry.supports_grouped_reduction(operation)
                        @test isapprox(
                            compute_streamed_matrix_reduction(operation, values),
                            compute_reduction(operation, values),
                        )
                    end
                end
            end
            @test compute_columns_reduction(Mode(), ["a" "b" "b"; "c" "a" "a"]) == ["b", "a"]
            @test_throws AssertionError compute_reduction(Max(), Float64[])
            @test_throws AssertionError compute_reduction(Max(), zeros(0, 2), 1)
            return nothing
        end

        nested_test("thread_independent") do
            compute_columns_reduction = DataAxesFormats.Operations.compute_columns_reduction
            compute_streamed_matrix_reduction = DataAxesFormats.Operations.compute_streamed_matrix_reduction
            rng = Random.Xoshiro(1)
            for element_type in (Float32, Float64, UInt32)
                random_values =
                    (values_rng, n_values) -> if element_type <: Integer
                        rand(values_rng, element_type(1):element_type(100), n_values)
                    else
                        rand(values_rng, element_type, n_values)
                    end
                dense_values = reshape(random_values(rng, 200 * 3_000), 200, 3_000)
                sparse_values = sprand(rng, 200, 30_000, 0.05, random_values, element_type)
                for (values, operations) in (
                    (dense_values, (Sum(), Max(), Min(), Mean(), Var(), StdN(), GeoMean())),
                    (sparse_values, (Sum(), Max(), Min(), Mean(), Var())),
                )
                    for operation in operations
                        parallel_results = (
                            compute_columns_reduction(operation, values),
                            compute_streamed_matrix_reduction(operation, values),
                        )
                        @test all(
                            (
                                compute_columns_reduction(operation, values),
                                compute_streamed_matrix_reduction(operation, values),
                            ) == parallel_results for _ in 1:5
                        )
                        serial_results = Vector{typeof(parallel_results)}(undef, 2)
                        parallel_loop_wo_rng(1:2) do index
                            serial_results[index] = (
                                compute_columns_reduction(operation, values),
                                compute_streamed_matrix_reduction(operation, values),
                            )
                            return nothing
                        end
                        @test all(serial_result == parallel_results for serial_result in serial_results)
                    end
                end
            end
            return nothing
        end

        nested_test("merge") do
            empty_reduction_state = DataAxesFormats.Registry.empty_reduction_state
            update_reduction_state = DataAxesFormats.Registry.update_reduction_state
            merge_reduction_states = DataAxesFormats.Registry.merge_reduction_states
            final_reduction_value = DataAxesFormats.Registry.final_reduction_value
            values = [3.0, 1.5, 4.0, 1.0, 5.5, 9.0, 2.0]
            for operation in (Sum(), Count(), Mean(), Max(), Min(), Var(), VarN(), Std(), StdN(), GeoMean())
                states = [empty_reduction_state(operation, Float64) for _ in 1:3]
                for (index, value) in enumerate(values)
                    part_index = index <= 2 ? 1 : 2
                    states[part_index] = update_reduction_state(operation, states[part_index], value)
                    states[3] = update_reduction_state(operation, states[3], value)
                end
                merged_state = merge_reduction_states(operation, states[1], states[2])
                @test isapprox(
                    final_reduction_value(operation, merged_state, 7, 9),
                    final_reduction_value(operation, states[3], 7, 9),
                )
                @test isapprox(
                    final_reduction_value(
                        operation,
                        merge_reduction_states(operation, empty_reduction_state(operation, Float64), states[3]),
                        7,
                        9,
                    ),
                    final_reduction_value(operation, states[3], 7, 9),
                )
            end
            return nothing
        end

        nested_test("mode_ties") do
            compute_reduction = DataAxesFormats.Registry.compute_reduction
            @test compute_reduction(Mode(), [3, 1, 3, 1]) == 1
            @test compute_reduction(Mode(), sparse([0, 2, 0, 2])) == 0
            @test compute_reduction(Mode(), sparse([0, 0, -1, -1])) == -1
            # A stored zero counts together with the implicit zeros.
            @test compute_reduction(Mode(), SparseVector(5, [1, 2, 3], [0, 2, 2])) == 0
            @test compute_reduction(Mode(), ["b", "a", "b", "a"]) == "a"
            @test compute_reduction(Mode(), sparse([0 2; 0 2; 2 0; 0 2]), 1) == [0, 2]
            return nothing
        end

        # An operation which implements a protocol reduces any input in any direction, reading a lazy input one column
        # at a time. Floating point results may differ in the last bits from a straightforward computation, since the
        # order of the additions differs.
        nested_test("protocols") do
            compute_reduction = DataAxesFormats.Registry.compute_reduction
            existing_materialization = DataAxesFormats.PackedFormat.existing_materialization
            reference_per_operation = (
                (Count(), length),
                (Sum(), values -> sum(Float64.(values))),
                (Max(), maximum),
                (Min(), minimum),
                (Mean(), reference_mean),
                (GeoMean(; eps = 1.0), values -> exp(reference_mean(log.(Float64.(values) .+ 1))) - 1),
                (Var(), reference_var),
                (VarN(; eps = 1.0), values -> reference_var(values) / (reference_mean(values) + 1)),
                (Std(), values -> sqrt(reference_var(values))),
                (StdN(; eps = 1.0), values -> sqrt(reference_var(values)) / (reference_mean(values) + 1)),
                (Median(), values -> reference_quantile(values, 0.5)),
                (Quantile(; p = 0.3), values -> reference_quantile(values, 0.3)),
                (Mode(), reference_mode),
            )
            mktempdir() do path
                packed = FilesDaf(path * "/packed.daf", "w+"; name = "packed!", packed = true)
                add_axis!(packed, "cell", ["c$(index)" for index in 1:4096])
                add_axis!(packed, "gene", ["X", "Y", "Z"])
                values = Float32[(row * column) % 5 == 0 ? 0 : (row + column) % 7 for row in 1:4096, column in 1:3]
                set_matrix!(packed, "cell", "gene", "dense", values; relayout = false)
                set_matrix!(packed, "cell", "gene", "sparse", sparse(values); relayout = false)
                lazy_dense = get_matrix(packed, "cell", "gene", "dense"; relayout = false).array
                lazy_sparse = get_matrix(packed, "cell", "gene", "sparse"; relayout = false).array
                @test DataAxesFormats.Formats.is_lazy_array(lazy_dense)
                @test DataAxesFormats.Formats.is_lazy_array(lazy_sparse)
                inputs = (values, sparse(values), flip(Matrix(transpose(values))), lazy_dense, lazy_sparse)
                for (operation, reference) in reference_per_operation
                    for input in inputs
                        @test isapprox(
                            compute_reduction(operation, input, Rows),
                            [reference(values[:, column]) for column in 1:3],
                        )
                        @test isapprox(
                            compute_reduction(operation, input, Columns),
                            [reference(values[row, :]) for row in 1:4096],
                        )
                        @test isapprox(compute_reduction(operation, input), reference(vec(values)))
                    end
                    @test isapprox(compute_reduction(operation, values[:, 2]), reference(values[:, 2]))
                    @test isapprox(compute_reduction(operation, sparse(values[:, 2])), reference(values[:, 2]))
                end
                @test existing_materialization(lazy_dense.materialization_cell) === nothing
                @test existing_materialization(lazy_sparse.materialization_cell) === nothing
                return nothing
            end
        end

        nested_test("unimplemented") do
            compute_reduction = DataAxesFormats.Registry.compute_reduction
            @test_throws "implements neither compute_reduction" compute_reduction(TestUnimplemented(), [1, 2])
            return nothing
        end

        nested_test("packed") do
            mktempdir() do path
                packed = FilesDaf(path * "/packed.daf", "w+"; name = "packed!", packed = true)
                memory = MemoryDaf(; name = "memory!")
                values = Float32[row + column for row in 1:4096, column in 1:3]
                for target in (packed, memory)
                    add_axis!(target, "cell", ["c$(index)" for index in 1:4096])
                    add_axis!(target, "gene", ["X", "Y", "Z"])
                    set_vector!(target, "cell", "type", ["T$(index % 3)" for index in 1:4096])
                    set_vector!(target, "gene", "kind", ["A", "B", "A"])
                    set_matrix!(target, "cell", "gene", "value", values; relayout = false)
                end
                for operation in ("Median", "Quantile p 0.3", "Mode", "Sum", "Var", "VarN", "Std", "StdN")
                    for query in (
                        "@ cell @ gene :: value >> $(operation)",
                        "@ cell @ gene :: value >| $(operation)",
                        "@ cell @ gene :: value -/ type >- $(operation)",
                        "@ cell @ gene :: value |/ kind >| $(operation)",
                    )
                        @test isapprox(packed[query], memory[query])
                    end
                end
                return nothing
            end
        end

        nested_test("most_frequent") do
            nested_test("vector") do
                nested_test("numeric") do
                    set_vector!(daf, "gene", "value", [1, 1, 3])
                    @test with_type(daf[Axis("gene") |> LookupVector("value") |> Mode()]) == (1, Int64)
                end

                nested_test("string") do
                    set_vector!(daf, "gene", "value", ["Foo", "Foo", "Bar"])
                    @test with_type(daf[Axis("gene") |> LookupVector("value") |> Mode()]) == ("Foo", String)
                end
            end

            nested_test("matrix") do
                set_matrix!(daf, "cell", "gene", "value", [1.0 2.0 2.0; 1.0 1.0 6.0])
                @test with_type(daf["@ cell @ gene :: value >| Mode"]) == ([2.0, 1.0], Float64)
                @test with_type(daf["@ gene @ cell :: value >- Mode"]) == ([2.0, 1.0], Float64)
            end

            nested_test("string_matrix") do
                set_matrix!(daf, "cell", "gene", "value", ["a" "b" "b"; "a" "a" "c"])
                @test daf["@ cell @ gene :: value >| Mode"].array == ["b", "a"]
            end
        end

        nested_test("count") do
            nested_test("vector") do
                nested_test("numeric") do
                    set_vector!(daf, "cell", "value", [1, 3])
                    @test with_type(daf[Axis("cell") |> LookupVector("value") |> Count()]) == (2, UInt32)
                    @test with_type(daf["@ cell : value >> Count type Int8"]) == (2, Int8)
                end

                nested_test("string") do
                    set_vector!(daf, "cell", "value", ["Foo", "Bar"])
                    @test with_type(daf[Axis("cell") |> LookupVector("value") |> Count()]) == (2, UInt32)
                    @test with_type(daf["@ cell >> Count type Int8"]) == (2, Int8)
                end
            end

            nested_test("matrix") do
                set_matrix!(daf, "cell", "gene", "value", [1.0 2.0 2.0; -3.0 1.0 6.0])
                @test with_type(daf["@ cell @ gene :: value >- Count"]) == ([2, 2, 2], UInt32)
            end
        end

        nested_test("sum") do
            nested_test("vector") do
                set_vector!(daf, "cell", "value", [1, 3])
                @test with_type(daf[Axis("cell") |> LookupVector("value") |> Sum()]) == (4, Int64)
                @test with_type(daf["@ cell : value >> Sum type Int8"]) == (4, Int8)
            end

            nested_test("uint32") do
                set_vector!(daf, "cell", "value", UInt32[1, 3])
                @test with_type(daf["@ cell : value >> Sum"]) == (4, UInt64)
                @test with_type(daf["@ cell : value >> Sum type UInt32"]) == (4, UInt32)
            end

            nested_test("matrix") do
                set_matrix!(daf, "cell", "gene", "value", [1.0 2.0 2.0; -3.0 1.0 6.0])
                @test with_type(daf["@ cell @ gene :: value >- Sum"]) == ([-2.0, 3.0, 8.0], Float64)
            end

            nested_test("narrow_overflow") do
                nested_test("vector") do
                    set_vector!(daf, "cell", "value", UInt32[4_000_000_000, 4_000_000_001])
                    @test with_type(daf["@ cell : value >> Sum"]) == (8_000_000_001, UInt64)
                    @test_throws chomp("""
                                 the reduction operation: Sum
                                 gives the value: 8000000001
                                 which is not a value of the type: UInt32
                                 """) daf["@ cell : value >> Sum type UInt32"]
                end

                nested_test("matrix") do
                    set_matrix!(daf, "cell", "gene", "value", UInt32[4_000_000_000 4_000_000_000 1; 4_000_000_000 1 2])
                    @test with_type(daf["@ cell @ gene :: value >> Sum"]) == (12_000_000_004, UInt64)
                    @test with_type(daf["@ cell @ gene :: value >- Sum"]) == ([8_000_000_000, 4_000_000_001, 3], UInt64)
                    @test with_type(daf["@ cell @ gene :: value >| Sum"]) == ([8_000_000_001, 4_000_000_003], UInt64)
                    @test_throws chomp("""
                                 the reduction operation: Sum
                                 gives the value: 12000000004
                                 which is not a value of the type: UInt32
                                 """) daf["@ cell @ gene :: value >> Sum type UInt32"]
                    @test_throws chomp("""
                                 the reduction operation: Sum
                                 overflows the state type: UInt32
                                 """) daf["@ cell @ gene :: value >- Sum type UInt32"]
                    @test_throws chomp("""
                                 the reduction operation: Sum
                                 overflows the state type: UInt32
                                 """) daf["@ cell @ gene :: value >| Sum type UInt32"]
                end

                nested_test("grouped") do
                    matrix = UInt32[4_000_000_000 4_000_000_000; 4_000_000_000 1; 1 2]
                    @test compute_grouped_reduction(Sum(), matrix, [1, 1, 2], 2) ==
                          UInt64[8_000_000_000 4_000_000_001; 1 2]
                    @test_throws chomp("""
                                 the reduction operation: Sum
                                 overflows the state type: UInt32
                                 """) compute_grouped_reduction(Sum(; type = UInt32), matrix, [1, 1, 2], 2)
                    @test_throws chomp("""
                                 the reduction operation: Sum
                                 gives the value: 8000000000
                                 which is not a value of the type: UInt32
                                 """) compute_grouped_reduction(Sum(; type = UInt32), UInt64.(matrix), [1, 1, 2], 2)
                end

                nested_test("grouped_columns") do
                    matrix = UInt32[4_000_000_000 4_000_000_000 1; 4_000_000_000 1 2]
                    output = Matrix{UInt64}(undef, 2, 2)
                    DataAxesFormats.Operations.compute_grouped_columns_reduction!(output, Sum(), matrix, [[1, 2], [3]])
                    @test output == UInt64[8_000_000_000 1; 4_000_000_001 2]
                    @test_throws chomp("""
                                 the reduction operation: Sum
                                 overflows the state type: UInt32
                                 """) DataAxesFormats.Operations.compute_grouped_columns_reduction!(
                        Matrix{UInt32}(undef, 2, 2),
                        Sum(; type = UInt32),
                        matrix,
                        [[1, 2], [3]],
                    )
                end
            end

            nested_test("narrow_signed") do
                set_vector!(daf, "gene", "value", Int8[100, 100, -100])
                @test with_type(daf["@ gene : value >> Sum type Int8"]) == (100, Int8)
                set_matrix!(daf, "cell", "gene", "value", Int8[100 100 -100; -100 100 100])
                @test with_type(daf["@ cell @ gene :: value >| Sum type Int8"]) == ([100, 100], Int8)
                set_matrix!(daf, "cell", "gene", "value", Int8[100 100 0; 0 0 0]; overwrite = true)
                @test_throws chomp("""
                             the reduction operation: Sum
                             gives the value: 200
                             which is not a value of the type: Int8
                             """) daf["@ cell @ gene :: value >| Sum type Int8"]
            end

            nested_test("bool") do
                set_vector!(daf, "cell", "value", [true, false])
                @test with_type(daf["@ cell : value >> Sum type Bool"]) == (true, Bool)
                set_vector!(daf, "cell", "value", [true, true]; overwrite = true)
                @test_throws chomp("""
                             the reduction operation: Sum
                             gives the value: 2
                             which is not a value of the type: Bool
                             """) daf["@ cell : value >> Sum type Bool"]
            end

            nested_test("float_to_integer") do
                set_vector!(daf, "cell", "value", [0.5, 0.5])
                @test with_type(daf["@ cell : value >> Sum type Int64"]) == (1, Int64)
                set_vector!(daf, "cell", "value", [0.5, 1.0]; overwrite = true)
                @test_throws chomp("""
                             the reduction operation: Sum
                             gives the value: 1.5
                             which is not a value of the type: Int64
                             """) daf["@ cell : value >> Sum type Int64"]
            end

            nested_test("float32") do
                set_vector!(daf, "gene", "value", Float32[16_777_216, 1, 1])
                @test with_type(daf["@ gene : value >> Sum"]) == (16_777_218, Float32)
                set_matrix!(daf, "cell", "gene", "value", Float32[16_777_216 1 1; 16_777_216 1 1])
                @test with_type(daf["@ cell @ gene :: value >> Sum"]) == (33_554_436, Float32)
                @test with_type(daf["@ cell @ gene :: value >| Sum"]) == ([16_777_218, 16_777_218], Float32)
            end
        end

        nested_test("max") do
            nested_test("vector") do
                set_vector!(daf, "cell", "value", [1, 3])
                @test with_type(daf[Axis("cell") |> LookupVector("value") |> Max()]) == (3, Int64)
            end

            nested_test("matrix") do
                set_matrix!(daf, "cell", "gene", "value", [1.0 2.0 2.0; -3.0 1.0 6.0])
                @test with_type(daf["@ cell @ gene :: value >- Max"]) == ([1.0, 2.0, 6.0], Float64)
            end

            nested_test("result_type") do
                @test DataAxesFormats.Registry.reduction_result_type(Max(), Int8) === Int8
            end
        end

        nested_test("min") do
            nested_test("vector") do
                set_vector!(daf, "cell", "value", [1, 3])
                @test with_type(daf[Axis("cell") |> LookupVector("value") |> Min()]) == (1, Int64)
            end

            nested_test("matrix") do
                set_matrix!(daf, "cell", "gene", "value", [1.0 2.0 2.0; -3.0 1.0 6.0])
                @test with_type(daf["@ cell @ gene :: value >- Min"]) == ([-3.0, 1.0, 2.0], Float64)
            end

            nested_test("result_type") do
                @test DataAxesFormats.Registry.reduction_result_type(Min(), Int8) === Int8
            end
        end

        nested_test("median") do
            nested_test("vector") do
                set_vector!(daf, "gene", "value", [1, 3, 7])
                @test with_type(daf[Axis("gene") |> LookupVector("value") |> Median()]) == (3.0, Float64)
            end

            nested_test("matrix") do
                set_matrix!(daf, "cell", "gene", "value", [1.0 2.0 2.0; 1.0 -3.0 6.0])
                @test with_type(daf["@ gene @ cell :: value >- Median type Float32"]) == ([2.0, 1.0], Float32)
                try
                    TanayLabUtilities.MatrixLayouts.GLOBAL_INEFFICIENT_ACTION_HANDLER = IgnoreHandler
                    @test with_type(daf["@ cell @ gene :: value >| Median type Float32"]) == ([2.0, 1.0], Float32)
                finally
                    TanayLabUtilities.MatrixLayouts.GLOBAL_INEFFICIENT_ACTION_HANDLER = ErrorHandler
                end
            end

            nested_test("buffer_type") do
                @test DataAxesFormats.Registry.buffer_reduction_eltype(Median(), UInt32) === UInt32
                @test DataAxesFormats.Registry.buffer_reduction_eltype(Quantile(; p = 0.5), Float32) === Float32
            end
        end

        nested_test("quantile") do
            nested_test("negative") do
                @test_throws chomp("""
                             invalid value: "-0.5"
                             value must be: at least 0
                             for the parameter: p
                             for the operation: Quantile
                             in: @ gene @ cell :: value >| Quantile p -0.5
                             at:                                      \u25b2\u25b2\u25b2\u25b2
                             """) daf["@ gene @ cell :: value >| Quantile p -0.5"]
            end

            nested_test("high") do
                @test_throws chomp("""
                             invalid value: "1.5"
                             value must be: at most 1
                             for the parameter: p
                             for the operation: Quantile
                             in: @ gene @ cell :: value >- Quantile p 1.5
                             at:                                      \u25b2\u25b2\u25b2
                             """) daf["@ gene @ cell :: value >- Quantile p 1.5"]
            end

            nested_test("missing") do
                @test_throws chomp("""
                             missing required parameter: p
                             for the reduction operation: Quantile
                             in: @ gene @ cell :: value >- Quantile
                             at:                           \u25b2\u25b2\u25b2\u25b2\u25b2\u25b2\u25b2\u25b2
                             """) daf["@ gene @ cell :: value >- Quantile"]
            end

            nested_test("vector") do
                set_vector!(daf, "gene", "value", [1, 3, 7])
                @test with_type(daf[Axis("gene") |> LookupVector("value") |> Quantile(; p = 0.0)]) == (1.0, Float64)
                @test with_type(daf[Axis("gene") |> LookupVector("value") |> Quantile(; p = 0.25)]) == (2.0, Float64)
                @test with_type(daf[Axis("gene") |> LookupVector("value") |> Quantile(; p = 0.5)]) == (3.0, Float64)
            end

            nested_test("matrix") do
                set_matrix!(daf, "cell", "gene", "value", [1.0 2.0 2.0; 1.0 -3.0 6.0])
                @test with_type(daf["@ gene @ cell :: value >- Quantile p 0.5"]) == ([2.0, 1.0], Float64)
                try
                    TanayLabUtilities.MatrixLayouts.GLOBAL_INEFFICIENT_ACTION_HANDLER = IgnoreHandler
                    @test with_type(daf["@ cell @ gene :: value >| Quantile p 1.0 type Float32"]) ==
                          ([2.0, 6.0], Float32)
                finally
                    TanayLabUtilities.MatrixLayouts.GLOBAL_INEFFICIENT_ACTION_HANDLER = ErrorHandler
                end
            end
        end

        nested_test("mean") do
            nested_test("vector") do
                set_vector!(daf, "cell", "value", [1, 3])
                @test with_type(daf[Axis("cell") |> LookupVector("value") |> Mean()]) == (2, Float64)
            end

            nested_test("matrix") do
                set_matrix!(daf, "cell", "gene", "value", [1.0 2.0 2.0; -3.0 1.0 6.0])
                @test with_type(daf["@ cell @ gene :: value >- Mean type Float32"]) == ([-1.0, 1.5, 4.0], Float32)
                @test with_type(daf["@ gene @ cell :: value >| Mean type Float32"]) == ([-1.0, 1.5, 4.0], Float32)
            end
        end

        nested_test("geomean") do
            nested_test("negative") do
                @test_throws chomp("""
                             invalid value: "-1"
                             value must be: not negative
                             for the parameter: eps
                             for the operation: GeoMean
                             in: @ cell @ gene :: value >| GeoMean eps -1
                             at:                                       \u25b2\u25b2
                             """) daf["@ cell @ gene :: value >| GeoMean eps -1"]
            end

            nested_test("vector") do
                nested_test("!eps") do
                    set_vector!(daf, "cell", "value", [1, 4])
                    @test with_type(daf[Axis("cell") |> LookupVector("value") |> GeoMean()]) == (2, Float64)
                end

                nested_test("eps") do
                    set_vector!(daf, "cell", "value", [0, 3])
                    @test with_type(daf[Axis("cell") |> LookupVector("value") |> GeoMean(; eps = 1)]) == (1, Float64)
                end

                nested_test("zero") do
                    set_vector!(daf, "cell", "value", [0, 3])
                    @test with_type(daf[Axis("cell") |> LookupVector("value") |> GeoMean()]) == (0, Float64)
                    set_vector!(daf, "cell", "value", sparse([0, 3]); overwrite = true)
                    @test with_type(daf[Axis("cell") |> LookupVector("value") |> GeoMean()]) == (0, Float64)
                end
            end

            nested_test("matrix") do
                nested_test("!eps") do
                    set_matrix!(daf, "cell", "gene", "value", [1.0 2.0 2.0; 4.0 8.0 2.0])
                    @test with_type(daf["@ cell @ gene :: value >- GeoMean type Float32"]) == ([2.0, 4.0, 2.0], Float32)
                    @test with_type(daf["@ gene @ cell :: value >| GeoMean type Float32"]) == ([2.0, 4.0, 2.0], Float32)
                end

                nested_test("eps") do
                    set_matrix!(daf, "cell", "gene", "value", [0.0 1.0 1.0; 3.0 7.0 1.0])
                    @test with_type(daf["@ cell @ gene :: value >- GeoMean type Float32 eps 1"]) ==
                          ([1.0, 3.0, 1.0], Float32)
                    @test with_type(daf["@ gene @ cell :: value >| GeoMean type Float32 eps 1"]) ==
                          ([1.0, 3.0, 1.0], Float32)
                end
            end
        end

        nested_test("var") do
            nested_test("vector") do
                set_vector!(daf, "cell", "value", [1, 3])
                @test with_type(daf[Axis("cell") |> LookupVector("value") |> Var()]) == (1, Float64)
            end

            nested_test("matrix") do
                set_matrix!(daf, "cell", "gene", "value", [1.0 2.0 2.0; -3.0 1.0 6.0])
                @test with_type(daf["@ cell @ gene :: value >- Var type Float32"]) == ([4.0, 0.25, 4.0], Float32)
                try
                    TanayLabUtilities.MatrixLayouts.GLOBAL_INEFFICIENT_ACTION_HANDLER = IgnoreHandler
                    @test with_type(daf["@ gene @ cell :: value >| Var type Float32"]) == ([4.0, 0.25, 4.0], Float32)
                finally
                    TanayLabUtilities.MatrixLayouts.GLOBAL_INEFFICIENT_ACTION_HANDLER = ErrorHandler
                end
            end
        end

        nested_test("var_n") do
            nested_test("negative") do
                @test_throws chomp("""
                             invalid value: "-1"
                             value must be: not negative
                             for the parameter: eps
                             for the operation: VarN
                             in: @ cell @ gene :: value >| VarN eps -1
                             at:                                    \u25b2\u25b2
                             """) daf["@ cell @ gene :: value >| VarN eps -1"]
            end

            nested_test("vector") do
                set_vector!(daf, "cell", "value", [1, 3])
                @test with_type(daf[Axis("cell") |> LookupVector("value") |> VarN()]) == (0.5, Float64)
            end

            nested_test("zero") do
                set_vector!(daf, "cell", "value", [0, 0])
                @test_throws "zero mean plus eps for the VarN operation" daf[Axis("cell") |> LookupVector(
                    "value",
                ) |> VarN()]
                @test_throws "zero mean plus eps for the StdN operation" daf[Axis("cell") |> LookupVector(
                    "value",
                ) |> StdN()]
            end

            nested_test("matrix") do
                set_matrix!(daf, "cell", "gene", "value", [1.0 3.0 2.0; -3.0 9.0 6.0])
                @test with_type(daf["@ cell @ gene :: value >- VarN type Float32 eps 0"]) == ([-4.0, 1.5, 1.0], Float32)
                try
                    TanayLabUtilities.MatrixLayouts.GLOBAL_INEFFICIENT_ACTION_HANDLER = IgnoreHandler
                    @test with_type(daf["@ gene @ cell :: value >| VarN type Float32 eps 0"]) ==
                          ([-4.0, 1.5, 1.0], Float32)
                finally
                    TanayLabUtilities.MatrixLayouts.GLOBAL_INEFFICIENT_ACTION_HANDLER = ErrorHandler
                end
            end
        end

        nested_test("std") do
            nested_test("vector") do
                set_vector!(daf, "cell", "value", [1, 3])
                @test with_type(daf[Axis("cell") |> LookupVector("value") |> Std()]) == (1, Float64)
            end

            nested_test("matrix") do
                set_matrix!(daf, "cell", "gene", "value", [-1.0 2.0 4.0; -3.0 6.0 12.0])
                @test with_type(daf["@ cell @ gene :: value >- Std type Float32"]) == (Float32[1.0, 2.0, 4.0], Float32)
                try
                    TanayLabUtilities.MatrixLayouts.GLOBAL_INEFFICIENT_ACTION_HANDLER = IgnoreHandler
                    @test with_type(daf["@ gene @ cell :: value >| Std type Float32"]) ==
                          (Float32[1.0, 2.0, 4.0], Float32)
                finally
                    TanayLabUtilities.MatrixLayouts.GLOBAL_INEFFICIENT_ACTION_HANDLER = ErrorHandler
                end
            end
        end

        nested_test("std_n") do
            nested_test("negative") do
                @test_throws chomp("""
                             invalid value: "-1"
                             value must be: not negative
                             for the parameter: eps
                             for the operation: StdN
                             in: @ cell @ gene :: value >| StdN eps -1
                             at:                                    \u25b2\u25b2
                             """) daf["@ cell @ gene :: value >| StdN eps -1"]
            end

            nested_test("vector") do
                set_vector!(daf, "cell", "value", [1, 3])
                @test with_type(daf[Axis("cell") |> LookupVector("value") |> StdN()]) == (0.5, Float64)
            end

            nested_test("matrix") do
                set_matrix!(daf, "cell", "gene", "value", [-1.0 2.0 4.0; -3.0 6.0 12.0])
                @test with_type(daf["@ cell @ gene :: value >- StdN type Float32 eps 0"]) ==
                      (Float32[-0.5, 0.5, 0.5], Float32)
                try
                    TanayLabUtilities.MatrixLayouts.GLOBAL_INEFFICIENT_ACTION_HANDLER = IgnoreHandler
                    @test with_type(daf["@ gene @ cell :: value >| StdN type Float32 eps 0"]) ==
                          (Float32[-0.5, 0.5, 0.5], Float32)
                finally
                    TanayLabUtilities.MatrixLayouts.GLOBAL_INEFFICIENT_ACTION_HANDLER = ErrorHandler
                end
            end
        end
    end
end
