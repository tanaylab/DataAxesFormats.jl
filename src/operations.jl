"""
A `Daf` query can use operations to process the data: [`EltwiseOperation`](@ref)s that preserve the shape of the data,
and [`ReductionOperation`](@ref)s that reduce a matrix to a vector, or a vector to a scalar.
"""
module Operations

export Abs
export Centered
export Clamp
export Convert
export Count
export Fraction
export Log
export Max
export Median
export Mean
export GeoMean
export Min
export Mode
export Quantile
export Round
export Significant
export Std
export StdN
export Sum
export Var
export VarN
export compute_grouped_reduction
export compute_grouped_reduction!
export error_invalid_parameter_value
export float_type_for
export int_type_for
export parse_float_type_value
export parse_int_type_value
export parse_number_type_value
export parse_number_value
export parse_parameter_value
export sum_type_for
export unsigned_type_for

using ..Registry
using ..StorageTypes
using ..Tokens
using Base.MathConstants
using Base.Threads
using SparseArrays
using StatsBase
using TanayLabUtilities

import ..Registry.buffer_reduction_eltype
import ..Registry.compute_eltwise
import ..Registry.compute_reduction
import ..Registry.empty_entry_reduction_state
import ..Registry.empty_reduction_state
import ..Registry.final_reduction_value
import ..Registry.is_reduction_state_overflow
import ..Registry.merge_reduction_states
import ..Registry.reduce_buffer!
import ..Registry.reduction_result_type
import ..Registry.supports_any_merge_order
import ..Registry.supports_buffer_reduction
import ..Registry.supports_grouped_reduction
import ..Registry.supports_strings
import ..Registry.update_reduction_state
import ..Tokens.error_at_token
import ..Tokens.Token
import Base.MathConstants.e
import Base.MathConstants.pi
import Base.uabs

const FLOAT_DTYPE_FOR = Dict{Type, Type{<:AbstractFloat}}(
    Bool => Float32,
    Int8 => Float32,
    Int16 => Float32,
    Int32 => Float32,
    Int64 => Float64,
    UInt8 => Float32,
    UInt16 => Float32,
    UInt32 => Float32,
    UInt64 => Float64,
    Float32 => Float32,
    Float64 => Float64,
)

"""
    float_type_for(
        element_type::Type{<:StorageReal},
        type::Maybe{Type{<:StorageReal}}
    )::Type{<:AbstractFloat}

Given an input `element_type`, return the data type to use for the result of an operation that always produces floating
point values (e.g., [`Log`](@ref)). If `type` isn't  `nothing`, it is returned instead.
"""
function float_type_for(element_type::Type{<:StorageReal}, type::Maybe{Type{<:StorageReal}})::Type{<:AbstractFloat}
    if type === nothing
        return FLOAT_DTYPE_FOR[element_type]
    else
        return type
    end
end

const INT_DTYPE_FOR = Dict{Type, Type{<:Integer}}(
    Bool => Bool,
    Int8 => Int8,
    Int16 => Int16,
    Int32 => Int32,
    Int64 => Int64,
    UInt8 => UInt8,
    UInt16 => UInt16,
    UInt32 => UInt32,
    UInt64 => UInt64,
    Float32 => Int32,
    Float64 => Int64,
)

"""
    int_type_for(
        element_type::Type{<:StorageReal},
        type::Maybe{Type{<:StorageReal}}
    )::Type{<:StorageReal}

Given an input `element_type`, return the data type to use for the result of an operation that produces integer values
(e.g., [`Round`](@ref)). If `type` isn't `nothing`, it is returned instead.
"""
function int_type_for(element_type::Type{<:StorageReal}, type::Maybe{Type{<:StorageReal}})::Type{<:StorageReal}
    if type === nothing
        return INT_DTYPE_FOR[element_type]
    else
        return type
    end
end

const SUM_DTYPE_FOR = Dict{Type, Type{<:StorageReal}}(
    Bool => UInt64,
    Int8 => Int64,
    Int16 => Int64,
    Int32 => Int64,
    Int64 => Int64,
    UInt8 => UInt64,
    UInt16 => UInt64,
    UInt32 => UInt64,
    UInt64 => UInt64,
    Float32 => Float32,
    Float64 => Float64,
)

"""
    sum_type_for(
        element_type::Type{<:StorageReal},
        type::Maybe{Type{<:StorageReal}}
    )::Type{<:StorageReal}

Given an input `element_type`, return the data type to use for the result of an operation that sums many such values
values (e.g., [`Sum`](@ref)). If `type` isn't `nothing`, it is returned instead.

This keeps floating point types as-is, but increases any integer type to the matching 64 bit type (e.g., an input type
of `UInt32` will have a sum type of `UInt64`), since a sum of many 32 bit values can overflow 32 bits.
"""
function sum_type_for(element_type::Type{<:StorageReal}, type::Maybe{Type{<:StorageReal}})::Type{<:StorageReal}
    if type === nothing
        return SUM_DTYPE_FOR[element_type]
    else
        return type
    end
end

const UNSIGNED_DTYPE_FOR = Dict{Type, Type}(
    Bool => Bool,
    Int8 => UInt8,
    Int16 => UInt16,
    Int32 => UInt32,
    Int64 => UInt64,
    UInt8 => UInt8,
    UInt16 => UInt16,
    UInt32 => UInt32,
    UInt64 => UInt64,
    Float32 => Float32,
    Float64 => Float64,
)

"""
    unsigned_type_for(
        element_type::Type{<:StorageReal},
        type::Maybe{Type{<:StorageReal}}
    )::Type

Given an input `element_type`, return the data type to use for the result of an operation that discards the sign of the
value (e.g., [`Abs`](@ref)). If `type` isn't `nothing`, it is returned instead.
"""
function unsigned_type_for(element_type::Type{<:StorageReal}, type::Maybe{Type{<:StorageReal}})::Type
    if type === nothing
        return UNSIGNED_DTYPE_FOR[element_type]
    else
        return type
    end
end

"""
    error_invalid_parameter_value(
        operation_name::Token,
        parameter_name::AbstractString,
        parameter_value::Token,
        must_be::AbstractString,
    )::Nothing

Complain that an operation parameter value is not valid.
"""
function error_invalid_parameter_value(
    operation_name::Token,
    parameter_name::AbstractString,
    parameter_value::Token,
    must_be::AbstractString,
)::Union{}
    return error_at_token(
        parameter_value,
        """
        invalid value: "$(escape_string(parameter_value.value))"
        value must be: $(must_be)
        for the parameter: $(parameter_name)
        for the operation: $(operation_name.value)
        """,
    )
end

const DTYPE_BY_NAME = Dict{String, Maybe{Type}}(
    "bool" => Bool,
    "Bool" => Bool,
    "int" => Int,
    "Int" => Int,
    "int8" => Int8,
    "Int8" => Int8,
    "int16" => Int16,
    "Int16" => Int16,
    "int32" => Int32,
    "Int32" => Int32,
    "int64" => Int64,
    "Int64" => Int64,
    "uint8" => UInt8,
    "UInt8" => UInt8,
    "uint16" => UInt16,
    "UInt16" => UInt16,
    "uint32" => UInt32,
    "UInt32" => UInt32,
    "uint64" => UInt64,
    "UInt64" => UInt64,
    "float32" => Float32,
    "Float32" => Float32,
    "float64" => Float64,
    "Float64" => Float64,
    "auto" => nothing,
)

"""
    parse_number_type_value(
        operation_name::AbstractString,
        parameter_name::AbstractString,
        parameter_value::Token,
    )::Maybe{Type}

Parse the `type` operation parameter.

Valid names are `{B,b}ool`, `{UI,ui,I,i}nt{8,16,32,64}` and `{F,f}loat{32,64}`.
"""
function parse_number_type_value(
    operation_name::Token,
    parameter_name::AbstractString,
    parameter_value::Token,
)::Maybe{Type}
    type_name = parameter_value.value
    type = get(DTYPE_BY_NAME, type_name, missing)
    if type === missing
        error_invalid_parameter_value(operation_name, parameter_name, parameter_value, "a number type")
    end
    return type
end

"""
    parse_int_type_value(
        operation_name::AbstractString,
        parameter_name::AbstractString,
        parameter_value::Token,
    )::Maybe{Type}

Similar to [`parse_number_type_value`](@ref), but only accept integer (signed or unsigned) types.
"""
function parse_int_type_value(  # NOT COMPILED
    operation_name::Token,
    parameter_name::AbstractString,
    parameter_value::Token,
)::Maybe{Type}
    type = parse_number_type_value(operation_name, parameter_name, parameter_value)
    if type <: Integer
        return type
    else
        error_invalid_parameter_value(operation_name, parameter_name, parameter_value, "an integer type")
    end
end

"""
    parse_float_type_value(
        operation_name::AbstractString,
        parameter_name::AbstractString,
        parameter_value::Token,
    )::Maybe{Type}

Similar to [`parse_number_type_value`](@ref), but only accept floating point types.
"""
function parse_float_type_value(
    operation_name::Token,
    parameter_name::AbstractString,
    parameter_value::Token,
)::Maybe{Type}
    type = parse_number_type_value(operation_name, parameter_name, parameter_value)
    if type <: AbstractFloat
        return type
    else
        error_invalid_parameter_value(operation_name, parameter_name, parameter_value, "a float type")
    end
end

"""
    parse_number_value(
        operation_name::AbstractString,
        parameter_name::AbstractString,
        parameter_value::Token,
        type::Type{T},
    )::T where {T <: StorageReal}

Parse a numeric operation parameter. If the `type` is `StorageReal`, an integer is parsed exactly (as an `Int64`, or as
a `UInt64` if it is too large for it), and anything else is parsed as a `Float64`.
"""
function parse_number_value(
    operation_name::Token,
    parameter_name::AbstractString,
    parameter_value::Token,
    type::Type{T},
)::T where {T <: StorageReal}
    if parameter_value.value == "e"
        return Float64(e)
    elseif parameter_value.value == "pi"
        return Float64(pi)
    end

    if type === StorageReal
        integer_value = tryparse_integer(parameter_value.value)
        if integer_value !== nothing
            return integer_value
        end
        return parse_number_value(operation_name, parameter_name, parameter_value, Float64)
    end

    value = try
        parse(type, parameter_value.value)
    catch
        error_invalid_parameter_value(operation_name, parameter_name, parameter_value, "a valid $(type)")
    end
    if !isfinite(value)
        error_invalid_parameter_value(operation_name, parameter_name, parameter_value, "a finite $(type)")
    end
    return value
end

# The integer the `text` spells, as an `Int64`, or as a `UInt64` if it is too large for an `Int64`, or `nothing`.
function tryparse_integer(text::AbstractString)::Maybe{Union{Int64, UInt64}}
    integer_value = tryparse(Int64, text)
    if integer_value === nothing
        integer_value = tryparse(UInt64, text)
    end
    return integer_value
end

"""
    parse_parameter_value(
        parse_value::Function,
        operation_name::Token,
        operation_kind::AbstractString,
        parameters_values::Dict{String, Token},
        parameter_name::AbstractString,
        default::Any,
    )::Any

Parse an operation parameter.
"""
function parse_parameter_value(
    parse_value::Function,
    operation_name::Token,
    operation_kind::AbstractString,
    parameters_values::Dict{String, Token},
    parameter_name::AbstractString,
    default::Any,
)::Any
    parameter_value = get(parameters_values, parameter_name, nothing)
    if parameter_value !== nothing
        parameter_value = parse_value(parameter_value)
    end

    if parameter_value !== nothing
        return parameter_value
    elseif default !== missing
        return default
    else
        error_at_token(
            operation_name,
            """
            missing required parameter: $(parameter_name)
            for the $(operation_kind) operation: $(operation_name.value)
            """,
        )
    end
end

# An element-wise operation on a matrix, which `map_values!(output_values, input_values)` computes for some of its
# values, each on its own. The result has the same layout as the input. Since each value is computed on its own, a
# row-major input is computed as its column-major flip. Sparse input is computed on its stored values (see
# `compute_sparse_eltwise`), dense input on all of them (see `compute_dense_eltwise`).
function compute_blind_eltwise(
    map_values!::Function,
    input::StorageMatrix{<:StorageReal},
    ::Type{T},
    name::AbstractString,
)::StorageMatrix where {T <: StorageReal}
    if major_axis(input) == Rows
        flipped_input = flip(input)
        @assert flipped_input isa StorageMatrix{<:StorageReal}
        return flip(compute_blind_eltwise(map_values!, flipped_input, T, name))
    elseif issparse(input)
        return compute_sparse_eltwise(map_values!, input, T, name)
    else
        return compute_dense_eltwise(map_values!, input, T, name)
    end
end

# A matrix of the same layout as the `matrix`, computed by `compute(column_major_matrix)`. A row-major `matrix` is
# reported as inefficient, and is computed through copies to and from column-major.
function with_column_major(compute::Function, matrix::StorageMatrix)::StorageMatrix
    if major_axis(matrix) != Rows
        return compute(matrix)
    end
    @assert_matrix(matrix, Columns)
    column_major_matrix = relayout(matrix)
    @assert column_major_matrix isa StorageMatrix
    return relayout(compute(column_major_matrix))
end

# An element-wise operation on a column-major dense matrix, computed by `map_values!`. Plain storage is computed in
# parallel slices of its values, ignoring the columns. Any other matrix (a lazy one, or a view with gaps) is computed
# one column at a time.
function compute_dense_eltwise(
    map_values!::Function,
    input::StorageMatrix{<:StorageReal},
    ::Type{T},
    name::AbstractString,
)::StorageMatrix where {T <: StorageReal}
    output = Matrix{T}(undef, size(input))
    if column_scratch(canonical_array(input)) === nothing
        storage = plain_array(input)
        if storage isa DenseArray
            output_values = vec(output)
            input_values = vec(storage)
            parallel_foreach_block(length(input_values), name) do indices
                @views map_values!(output_values[indices], input_values[indices])
                return nothing
            end
            return output
        end
    end

    parallel_foreach_column_wo_rng(input; contiguous = true, name) do _, column_index, column
        @views map_values!(output[:, column_index], column)
        return nothing
    end
    return output
end

# Whether a sparse `array` has implicit zeros. An array whose stored values can't be counted is taken to have some.
function has_implicit_zeros(array::AbstractArray)::Bool
    return length(array) > 0 && (!applicable(nnz, array) || nnz(array) < length(array))
end

# The value `map_values!` computes for a zero of the `input_type`.
function mapped_zero(map_values!::Function, input_type::Type{<:StorageReal}, ::Type{T})::T where {T <: StorageReal}
    output_values = Vector{T}(undef, 1)
    map_values!(output_values, zeros(input_type, 1))
    return output_values[1]
end

# The values `map_values!` computes for the `input_values`, in parallel slices.
function mapped_values(
    map_values!::Function,
    input_values::AbstractVector,
    ::Type{T},
    name::AbstractString,
)::Vector{T} where {T <: StorageReal}
    output_values = Vector{T}(undef, length(input_values))
    parallel_foreach_block(length(input_values), name) do indices
        @views map_values!(output_values[indices], input_values[indices])
        return nothing
    end
    return output_values
end

# An element-wise operation on a column-major sparse matrix, computed by `map_values!` on its stored values. If the
# mapped zero is zero, or there are no implicit zeros to map, the result is sparse (see `sparse_with_values`). Otherwise
# it is dense, filled with the mapped zero (see `compute_sparse_to_dense_eltwise`).
function compute_sparse_eltwise(
    map_values!::Function,
    input::StorageMatrix{<:StorageReal},
    ::Type{T},
    name::AbstractString,
)::StorageMatrix where {T <: StorageReal}
    zero_value = has_implicit_zeros(input) ? mapped_zero(map_values!, eltype(input), T) : zero(T)
    if zero_value != 0
        return compute_sparse_to_dense_eltwise(map_values!, input, zero_value, name)
    end

    sparse_input = plain_sparse_matrix(input)
    output_value_per_stored = mapped_values(map_values!, nonzeros(sparse_input), T, name)
    return sparse_with_values(sparse_input, output_value_per_stored)
end

# The plain storage of a column-major sparse matrix.
function plain_sparse_matrix(input::StorageMatrix)::SparseMatrixCSC
    plain_input = plain_array(input)
    return plain_input isa SparseMatrixCSC ? plain_input : sparse_matrix_csc(plain_input)
end

# A sparse matrix with the structure of the `sparse_input`, holding the `value_per_stored`. It shares the indices of the
# input, unless some of the values are zero, which are then dropped.
function sparse_with_values(
    sparse_input::SparseMatrixCSC,
    value_per_stored::Vector{T},
)::SparseMatrixCSC{T} where {T <: StorageReal}
    if any(iszero, value_per_stored)
        return dropzeros!(
            SparseMatrixCSC(
                size(sparse_input, 1),
                size(sparse_input, 2),
                copy(SparseArrays.getcolptr(sparse_input)),
                copy(rowvals(sparse_input)),
                value_per_stored,
            ),
        )
    end
    return SparseMatrixCSC(
        size(sparse_input, 1),
        size(sparse_input, 2),
        SparseArrays.getcolptr(sparse_input),
        rowvals(sparse_input),
        value_per_stored,
    )
end

# An operation on each column of a matrix, which `map_column!(output_values, input_values)` computes from the values of
# the column. The result has the same layout as the input (see `with_column_major`). The `map_column!` must map a zero
# to a zero. Zeros must also not change how it maps the other values of the column. So sparse input is computed on the
# stored values of each column only, and gives a sparse result (see `sparse_with_values`). Dense input is computed one
# column at a time.
function compute_columns_eltwise(
    map_column!::Function,
    input::StorageMatrix{<:StorageReal},
    ::Type{T},
    name::AbstractString,
)::StorageMatrix{T} where {T <: StorageReal}
    return with_column_major(input) do column_major_input
        if issparse(column_major_input)
            sparse_input = plain_sparse_matrix(column_major_input)
            colptr = SparseArrays.getcolptr(sparse_input)
            output_value_per_stored = Vector{T}(undef, nnz(sparse_input))
            parallel_foreach_column_wo_rng(sparse_input; name) do _, column_index, column
                @views map_column!(
                    output_value_per_stored[colptr[column_index]:(colptr[column_index + 1] - 1)],
                    nonzeros(column),
                )
                return nothing
            end
            return sparse_with_values(sparse_input, output_value_per_stored)
        else
            output = Matrix{T}(undef, size(column_major_input))
            parallel_foreach_column_wo_rng(column_major_input; contiguous = true, name) do _, column_index, column
                @views map_column!(output[:, column_index], column)
                return nothing
            end
            return output
        end
    end
end

# An element-wise operation on a column-major sparse matrix whose `zero_value` isn't zero. The result is dense, filled
# with the `zero_value`, with the stored values mapped into it one column at a time.
function compute_sparse_to_dense_eltwise(
    map_values!::Function,
    input::StorageMatrix{<:StorageReal},
    zero_value::T,
    name::AbstractString,
)::Matrix{T} where {T <: StorageReal}
    output = fill(zero_value, size(input))
    n_columns = size(input, 2)
    mapped_values_per_worker = Vector{T}[Vector{T}() for _ in 1:max_worker_id(n_columns)]
    parallel_foreach_column_wo_rng(input; name) do position, column_index, column  # NOJET
        mapped_column_values = mapped_values_per_worker[current_worker_id(position, n_columns)]
        resize!(mapped_column_values, length(nonzeros(column)))
        map_values!(mapped_column_values, nonzeros(column))
        for (position, row_index) in enumerate(SparseArrays.nonzeroinds(column))
            output[row_index, column_index] = mapped_column_values[position]
        end
        return nothing
    end
    return output
end

# An element-wise operation on a sparse vector, computed by `map_values!` on its stored values, as for a sparse matrix.
function compute_sparse_eltwise(
    map_values!::Function,
    input::AbstractVector,
    ::Type{T},
    name::AbstractString,
)::StorageVector where {T <: StorageReal}
    sparse_input = plain_array(input)
    @assert sparse_input isa SparseVector
    index_per_stored = SparseArrays.nonzeroinds(sparse_input)

    zero_value = has_implicit_zeros(sparse_input) ? mapped_zero(map_values!, eltype(sparse_input), T) : zero(T)
    output_value_per_stored = mapped_values(map_values!, nonzeros(sparse_input), T, name)
    if zero_value == 0
        if any(iszero, output_value_per_stored)
            return dropzeros!(SparseVector(length(sparse_input), copy(index_per_stored), output_value_per_stored))
        end
        return SparseVector(length(sparse_input), index_per_stored, output_value_per_stored)
    end

    output = fill(zero_value, length(sparse_input))
    for (stored_position, index) in enumerate(index_per_stored)
        output[index] = output_value_per_stored[stored_position]
    end
    return output
end

"""
    Abs([; type::Maybe{Type} = nothing])

Element-wise operation that converts every element to its absolute value.

**Parameters**

`type` - The default output data type is the [`unsigned_type_for`](@ref) the input data type.
"""
struct Abs <: EltwiseOperation
    type::Maybe{Type}
end
@query_operation Abs

function Abs(; type::Maybe{Type} = nothing)::Abs
    return Abs(type)
end

function Abs(operation_name::Token, parameters_values::Dict{String, Token})::Abs
    type = parse_parameter_value(operation_name, "eltwise", parameters_values, "type", nothing) do parameter_value
        return parse_number_type_value(operation_name, "type", parameter_value)
    end
    return Abs(type)
end

function compute_eltwise(operation::Abs, input::StorageMatrix{<:StorageReal})::StorageMatrix{<:StorageReal}
    type = unsigned_type_for(eltype(input), operation.type)
    return compute_blind_eltwise(input, type, "Abs") do output_values, input_values  # NOJET
        output_values .= absolute_value.(input_values)
        return nothing
    end
end

function compute_eltwise(operation::Abs, input::StorageVector{<:StorageReal})::StorageVector{<:StorageReal}
    type = unsigned_type_for(eltype(input), operation.type)
    output = similar(input, type)
    @. output = absolute_value(input)
    return output
end

function compute_eltwise(operation::Abs, input::StorageReal)::StorageReal
    type = unsigned_type_for(eltype(input), operation.type)
    return type(absolute_value(input))
end

# The absolute value of the `value`. For a signed integer, it is of the unsigned type of the same width, so the most
# negative value doesn't overflow.
function absolute_value(value::Integer)::Integer
    return uabs(value)
end

function absolute_value(value::AbstractFloat)::AbstractFloat
    return abs(value)
end

"""
    Round([; type::Maybe{Type} = nothing, digits::Integer = 0])

Element-wise operation that rounds every element to `digits` digits after the decimal point, as Julia's `round` does.
By default (`digits = 0`), this is the nearest integer value. A negative `digits` rounds to tens, hundreds, etc.

**Parameters**

`type` - By default, uses the [`int_type_for`](@ref) the input data type, or its [`float_type_for`](@ref) if `digits`
is positive. A float `type` holds the rounded values as floats. An integer `type` can't be used with a positive
`digits`.

`digits` - The number of digits after the decimal point to round to (default: 0).
"""
struct Round <: EltwiseOperation
    type::Maybe{Type}
    digits::Int
end
@query_operation Round

function Round(; type::Maybe{Type} = nothing, digits::Integer = 0)::Round
    @assert digits <= 0 || type === nothing || !(type <: Integer)
    return Round(type, Int(digits))
end

function Round(operation_name::Token, parameters_values::Dict{String, Token})::Round
    type = parse_parameter_value(operation_name, "eltwise", parameters_values, "type", nothing) do parameter_value
        return parse_number_type_value(operation_name, "type", parameter_value)
    end
    digits = parse_parameter_value(operation_name, "eltwise", parameters_values, "digits", 0) do parameter_value
        return parse_number_value(operation_name, "digits", parameter_value, Int64)
    end
    if digits > 0 && type !== nothing && type <: Integer
        error_at_token(
            operation_name,
            """
            positive digits: $(digits)
            for the integer type: $(type)
            for the eltwise operation: $(operation_name.value)
            """,
        )
    end
    return Round(type, digits)
end

# The type of the result of the `operation` on elements of the `element_type`.
function round_type(operation::Round, element_type::Type{<:StorageReal})::Type{<:StorageReal}
    if operation.digits > 0
        return float_type_for(element_type, operation.type)
    else
        return int_type_for(element_type, operation.type)
    end
end

# The `value` rounded to `digits` digits after the decimal point, as a `T`. An integer is rounded exactly, while
# `round(value; digits)` would round it through a `Float64`.
function rounded_value(::Type{T}, value::Real, digits::Int)::T where {T}
    if digits == 0 || (digits > 0 && value isa Integer)
        return round(T, value)
    elseif value isa Integer
        return T(rounded_integer(value, -digits))
    else
        return T(round(value; digits))
    end
end

# The integer `value` rounded to a multiple of `10^n_zeros`, with ties to the even multiple, as `round` does.
function rounded_integer(value::Integer, n_zeros::Int)::Int128
    if n_zeros > 38
        return 0
    end
    scale = Int128(10)^n_zeros
    quotient, remainder = fldmod(Int128(value), scale)
    if remainder > scale - remainder || (remainder == scale - remainder && isodd(quotient))
        quotient += 1
    end
    return quotient * scale
end

function compute_eltwise(operation::Round, input::StorageMatrix{<:StorageReal})::StorageMatrix{<:StorageReal}
    type = round_type(operation, eltype(input))
    digits = operation.digits
    return compute_blind_eltwise(input, type, "Round") do output_values, input_values
        output_values .= rounded_value.(eltype(output_values), input_values, digits)
        return nothing
    end
end

function compute_eltwise(operation::Round, input::StorageVector{<:StorageReal})::StorageVector{<:StorageReal}
    type = round_type(operation, eltype(input))
    digits = operation.digits
    # Not `rounded_value.(type, input, digits)`: in Julia 1.12, broadcasting into a `BitVector` over `OneTo{UInt64}`
    # axes with fewer than 64 entries indexes out of bounds (e.g. a read-only sparse vector with `UInt64` indices).
    return map(value -> rounded_value(type, value, digits), input)
end

function compute_eltwise(operation::Round, input::StorageReal)::StorageReal
    return rounded_value(round_type(operation, typeof(input)), input, operation.digits)
end

"""
    Clamp([; type::Maybe{Type} = nothing, min::Maybe{StorageReal} = nothing, max::Maybe{StorageReal} = nothing])

Element-wise operation that converts every element to a value inside a range.

**Parameters**

`type` - By default, the output data type is the input data type. For an integer input, the bounds must then be integers
which don't move any value outside the input data type.

`min` - If specified, values lower than this will be increased to this value.

`max` - If specified, values higher than this will be decreased to this value.

!!! note

    At least one of `min` and `max` must be specified.
"""
struct Clamp <: EltwiseOperation
    type::Maybe{Type}
    min::Maybe{StorageReal}
    max::Maybe{StorageReal}
end
@query_operation Clamp

function Clamp(;
    type::Maybe{Type} = nothing,
    min::Maybe{StorageReal} = nothing,
    max::Maybe{StorageReal} = nothing,
)::Clamp
    @assert min !== nothing || max !== nothing
    @assert min === nothing || max === nothing || min < max
    return Clamp(type, min, max)
end

function Clamp(operation_name::Token, parameters_values::Dict{String, Token})::Clamp
    type = parse_parameter_value(operation_name, "eltwise", parameters_values, "type", nothing) do parameter_value
        return parse_number_type_value(operation_name, "type", parameter_value)
    end
    min = parse_parameter_value(operation_name, "eltwise", parameters_values, "min", nothing) do parameter_value
        return parse_number_value(operation_name, "min", parameter_value, StorageReal)
    end
    max = parse_parameter_value(operation_name, "eltwise", parameters_values, "max", nothing) do parameter_value
        value = parse_number_value(operation_name, "max", parameter_value, StorageReal)
        if min !== nothing && value <= min
            error_invalid_parameter_value(operation_name, "max", parameter_value, "larger than min ($(min))")
        end
        return value
    end
    if min === nothing && max === nothing
        error_at_token(
            operation_name,
            """
            missing required parameter: min or max
            for the eltwise operation: $(operation_name.value)
            """,
        )
    end
    return Clamp(type, min, max)
end

# Whether the `value` is missing or an integer.
function is_int(value::Maybe{StorageReal})::Bool
    return value === nothing || isinteger(value)
end

# Clamp each of the `input_values` into the `output_values`, to whichever of the bounds are given. Integer values with
# integer bounds are clamped as integers, so they keep their precision.
function clamp_values!(
    output_values::AbstractArray,
    input_values::AbstractArray,
    clamp_min::Maybe{StorageReal},
    clamp_max::Maybe{StorageReal},
)::Nothing
    if eltype(input_values) <: Integer && is_int(clamp_min) && is_int(clamp_max)
        clamp_integer_values!(output_values, input_values, clamp_min, clamp_max)
    elseif clamp_min !== nothing && clamp_max !== nothing
        output_values .= clamp.(input_values, clamp_min, clamp_max)
    elseif clamp_min !== nothing
        output_values .= max.(input_values, clamp_min)
    elseif clamp_max !== nothing
        output_values .= min.(input_values, clamp_max)
    else
        @assert false
    end
    return nothing
end

# Clamp each of the integer `input_values` into the `output_values`, to whichever of the integer bounds are given. A
# bound outside the input type either binds none of the values, or all of them.
function clamp_integer_values!(
    output_values::AbstractArray,
    input_values::AbstractArray{<:Integer},
    clamp_min::Maybe{StorageReal},
    clamp_max::Maybe{StorageReal},
)::Nothing
    input_type = eltype(input_values)
    if clamp_min !== nothing && clamp_min > typemax(input_type)
        fill!(output_values, clamp_min)
    elseif clamp_max !== nothing && clamp_max < typemin(input_type)
        fill!(output_values, clamp_max)
    else
        low = typemin(input_type)
        if clamp_min !== nothing && clamp_min > low
            low = input_type(clamp_min)
        end
        high = typemax(input_type)
        if clamp_max !== nothing && clamp_max < high
            high = input_type(clamp_max)
        end
        output_values .= clamp.(input_values, low, high)
    end
    return nothing
end

# The output type of a `Clamp` of values of the `input_type`. Without an explicit type, this is the input type, so the
# bounds of an integer input must be integers which don't move any value outside it.
function type_for_clamp(operation::Clamp, input_type::Type)::Type
    if operation.type !== nothing
        return operation.type
    end
    if input_type <: Integer
        for (bound_name, bound) in (("min", operation.min), ("max", operation.max))
            if bound !== nothing && !isinteger(bound)
                error(
                    "the Clamp $(bound_name): $(bound)\n" *
                    "is not an integer, for the integer input type: $(input_type)\n" *
                    "specify a type for the Clamp",
                )
            end
        end
        if operation.min !== nothing && operation.min > typemax(input_type)
            error(
                "the Clamp min: $(operation.min)\n" *
                "is above the input type: $(input_type)\n" *
                "specify a type for the Clamp",
            )
        end
        if operation.max !== nothing && operation.max < typemin(input_type)
            error(
                "the Clamp max: $(operation.max)\n" *
                "is below the input type: $(input_type)\n" *
                "specify a type for the Clamp",
            )
        end
    end
    return input_type
end

function compute_eltwise(operation::Clamp, input::StorageMatrix{<:StorageReal})::StorageMatrix
    type = type_for_clamp(operation, eltype(input))
    clamp_min = operation.min
    clamp_max = operation.max
    return compute_blind_eltwise(input, type, "Clamp") do output_values, input_values
        clamp_values!(output_values, input_values, clamp_min, clamp_max)
        return nothing
    end
end

function compute_eltwise(operation::Clamp, input::StorageVector)::StorageVector
    type = type_for_clamp(operation, eltype(input))
    output = similar(input, type)
    clamp_values!(output, input, operation.min, operation.max)
    return output
end

function compute_eltwise(operation::Clamp, input::StorageReal)::StorageReal
    type = type_for_clamp(operation, typeof(input))
    output_values = Vector{type}(undef, 1)
    clamp_values!(output_values, [input], operation.min, operation.max)
    return output_values[1]
end

"""
    Convert([; type::Type])

Element-wise operation that converts every element to a given data type.

**Parameters**

`type` - The data type to convert to: a number type (see [`parse_number_type_value`](@ref)), or `{S,s}tring`.
Converting to `String` gives the `string` of each element (e.g., `"true"` and `"false"` for `Bool` elements). A sparse
matrix converted to strings gives a dense matrix. There's no default.
"""
struct Convert <: EltwiseOperation
    type::Type
end
@query_operation Convert

function Convert(; type::Union{Type{<:StorageReal}, Type{String}})::Convert
    return Convert(type)
end

function Convert(operation_name::Token, parameters_values::Dict{String, Token})::Convert
    type = parse_parameter_value(operation_name, "eltwise", parameters_values, "type", missing) do parameter_value
        type_name = parameter_value.value
        if type_name == "String" || type_name == "string"
            return String
        end
        number_type = get(DTYPE_BY_NAME, type_name, nothing)
        if number_type === nothing
            error_invalid_parameter_value(operation_name, "type", parameter_value, "a number type or String")
        end
        return number_type
    end
    return Convert(type)
end

function compute_eltwise(operation::Convert, input::StorageMatrix{<:StorageReal})::StorageMatrix
    if operation.type === String
        return strings_of_matrix(input)
    end
    return compute_blind_eltwise(input, operation.type, "Convert") do output_values, input_values
        output_values .= input_values
        return nothing
    end
end

# The `string` of every element of a matrix, in the same layout. A sparse matrix gives a dense result, since its zeros
# become non-empty strings.
function strings_of_matrix(input::StorageMatrix{<:StorageReal})::StorageMatrix{String}
    if major_axis(input) == Rows
        flipped_input = flip(input)
        @assert flipped_input isa StorageMatrix{<:StorageReal}
        return flip(strings_of_matrix(flipped_input))
    end
    output = Matrix{String}(undef, size(input))
    zero_string = string(zero(eltype(input)))
    parallel_foreach_column_wo_rng(input; name = "Convert") do _, column_index, column
        if issparse(column)
            @views output[:, column_index] .= zero_string
            for (row_index, value) in zip(SparseArrays.nonzeroinds(column), nonzeros(column))
                output[row_index, column_index] = string(value)
            end
        else
            @views output[:, column_index] .= string.(column)
        end
        return nothing
    end
    return output
end

function compute_eltwise(operation::Convert, input::StorageVector{<:StorageReal})::StorageVector
    if operation.type === String
        return String[string(value) for value in plain_array(densify(input))]
    end
    # Not `operation.type.(input)`, for the same reason as in `Round`.
    return map(operation.type, input)
end

function compute_eltwise(operation::Convert, input::StorageReal)::StorageScalar
    if operation.type === String
        return string(input)
    end
    return operation.type(input)
end

"""
    Fraction([; type::Type])

Element-wise operation that converts every element to its fraction out of the total. If the total is zero, all the
fractions are also set to zero. This implicitly assumes (but does not enforce) that all the entry value(s) are positive.

For matrices, each entry becomes its fraction out of the total of the column it belongs to. For vectors, each entry
becomes its fraction out of the total of the vector. For scalars, this operation makes no sense so fails with an error.

**Parameters**

`type` - The default output data type is the [`float_type_for`](@ref) of the input data type.
"""
struct Fraction <: EltwiseOperation
    type::Maybe{Type}
end
@query_operation Fraction

function Fraction(; type::Maybe{Type{<:AbstractFloat}} = nothing)::Fraction
    return Fraction(type)
end

function Fraction(operation_name::Token, parameters_values::Dict{String, Token})::Fraction
    type = parse_parameter_value(operation_name, "eltwise", parameters_values, "type", nothing) do parameter_value
        return parse_float_type_value(operation_name, "type", parameter_value)
    end
    return Fraction(type)
end

function compute_eltwise(operation::Fraction, input::StorageMatrix{<:StorageReal})::StorageMatrix{<:StorageReal}
    type = float_type_for(eltype(input), operation.type)
    return compute_columns_eltwise(input, type, "Fraction") do output_values, input_values
        column_sum = sum(input_values)
        if column_sum == 0
            output_values .= 0
        else
            output_values .= input_values ./ column_sum
        end
        return nothing
    end
end

function compute_eltwise(operation::Fraction, input::StorageVector{<:StorageReal})::StorageVector{<:StorageReal}
    type = float_type_for(eltype(input), operation.type)
    vector_sum = sum(input)
    if vector_sum == 0
        output = zeros(type, length(input))
    else
        output = similar(input, type)
        output .= input
        output ./= vector_sum
    end
    return output
end

function compute_eltwise(::Fraction, ::StorageReal)::StorageReal
    return error("applying Fraction eltwise operation to a scalar")
end

"""
    Centered([; type::Type])

Element-wise operation that subtracts the median from every element. The median is the one [`Median`](@ref) computes.

For matrices, each entry has the median of its column subtracted from it. For vectors, each entry has the median of the
vector subtracted from it. For scalars, this operation makes no sense so fails with an error.

A sparse input whose medians are all zero (e.g., each column is more than half zeros) gives a sparse result, with the
same stored entries. Otherwise, the result is dense.

**Parameters**

`type` - The default output data type is the [`float_type_for`](@ref) of the input data type.
"""
struct Centered <: EltwiseOperation
    type::Maybe{Type}
end
@query_operation Centered

function Centered(; type::Maybe{Type{<:AbstractFloat}} = nothing)::Centered
    return Centered(type)
end

function Centered(operation_name::Token, parameters_values::Dict{String, Token})::Centered
    type = parse_parameter_value(operation_name, "eltwise", parameters_values, "type", nothing) do parameter_value
        return parse_float_type_value(operation_name, "type", parameter_value)
    end
    return Centered(type)
end

function compute_eltwise(operation::Centered, input::StorageMatrix{<:StorageReal})::StorageMatrix{<:StorageReal}
    type = float_type_for(eltype(input), operation.type)
    return with_column_major(input) do column_major_input
        if issparse(column_major_input)
            return centered_sparse_matrix(plain_sparse_matrix(column_major_input), type)  # NOJET
        else
            return centered_dense_matrix(column_major_input, type)
        end
    end
end

# Each column of a column-major dense matrix minus its median, one column at a time.
function centered_dense_matrix(input::StorageMatrix, ::Type{T})::Matrix{T} where {T <: AbstractFloat}
    n_rows, n_columns = size(input)
    output = Matrix{T}(undef, n_rows, n_columns)
    buffer_per_worker = undef_vectors_per_worker(eltype(input), n_rows, max_worker_id(n_columns))
    parallel_foreach_column_wo_rng(input; name = "Centered") do position, column_index, column
        median = median_of_stored_values(column, n_rows, buffer_per_worker[current_worker_id(position, n_columns)])
        @views output[:, column_index] .= column .- median
        return nothing
    end
    return output
end

# Each column of a column-major sparse matrix minus its median. If all the medians are zero, the result is sparse, with
# the stored entries of the input. Otherwise, it is dense.
function centered_sparse_matrix(input::SparseMatrixCSC, ::Type{T})::StorageMatrix{T} where {T <: AbstractFloat}
    n_rows, n_columns = size(input)
    colptr = SparseArrays.getcolptr(input)
    max_n_stored = maximum(column_index -> colptr[column_index + 1] - colptr[column_index], 1:n_columns; init = 0)

    median_per_column = Vector{Float64}(undef, n_columns)
    buffer_per_worker = undef_vectors_per_worker(eltype(input), max_n_stored, max_worker_id(n_columns))
    parallel_foreach_column_wo_rng(input; name = "Centered.medians") do position, column_index, column
        median_per_column[column_index] =
            median_of_stored_values(nonzeros(column), n_rows, buffer_per_worker[current_worker_id(position, n_columns)])
        return nothing
    end
    if all(iszero, median_per_column)
        return sparse_with_values(input, Vector{T}(nonzeros(input)))
    end

    output = Matrix{T}(undef, n_rows, n_columns)
    parallel_foreach_column_wo_rng(input; name = "Centered") do _, column_index, column
        median = median_per_column[column_index]
        @views output[:, column_index] .= -median
        for (row_index, value) in zip(SparseArrays.nonzeroinds(column), nonzeros(column))
            output[row_index, column_index] = value - median
        end
        return nothing
    end
    return output
end

# The median of `n_values` values, of which the `stored_values` are given and the others are zeros, as `Median` computes
# it. The `buffer` holds at least as many values as the `stored_values`. The median of no values, or of more than half
# zeros, is zero.
function median_of_stored_values(
    stored_values::AbstractVector{<:StorageReal},
    n_values::Integer,
    buffer::AbstractVector{<:StorageReal},
)::Float64
    n_implicit_zero = n_values - length(stored_values)
    if n_values == 0 || 2 * n_implicit_zero > n_values
        return 0.0
    end
    @views stored_buffer = buffer[1:length(stored_values)]
    stored_buffer .= stored_values
    return sparse_quantile!(stored_buffer, 0.5; n_implicit_zero)
end

function compute_eltwise(operation::Centered, input::StorageVector{<:StorageReal})::StorageVector{<:StorageReal}
    type = float_type_for(eltype(input), operation.type)
    n_values = length(input)
    if issparse(input)
        sparse_input = plain_array(input)
        @assert sparse_input isa SparseVector
        stored_values = nonzeros(sparse_input)
        median = median_of_stored_values(stored_values, n_values, similar(stored_values))
        if median == 0
            return SparseVector(n_values, SparseArrays.nonzeroinds(sparse_input), Vector{type}(stored_values))
        end
        output = fill(type(-median), n_values)
        for (index, value) in zip(SparseArrays.nonzeroinds(sparse_input), stored_values)
            output[index] = value - median
        end
        return output
    end

    dense_input = plain_array(densify(input))
    median = median_of_stored_values(dense_input, n_values, Vector{eltype(dense_input)}(undef, n_values))
    output = similar(dense_input, type)
    output .= dense_input .- median
    return output
end

function compute_eltwise(::Centered, ::StorageReal)::StorageReal
    return error("applying Centered eltwise operation to a scalar")
end

"""
    Log(; type::Maybe{Type} = nothing, base::StorageReal = e, eps::StorageReal = 0)

Element-wise operation that converts every element to its logarithm.

**Parameters**:

`type` - The default output data type is the [`float_type_for`](@ref) of the input data type.

`base` - The base of the logarithm. By default uses `e` (that is, computes the natural logarithm), which isn't
convenient, but is the standard. It must be positive and not 1.

`eps` - Added to the input before computing the logarithm, to handle zero input data. By default is zero. It is an
error for any input plus the `eps` to be zero or negative.
"""
struct Log <: EltwiseOperation
    type::Maybe{Type}
    base::Float64
    eps::Float64
end
@query_operation Log

function Log(;
    type::Maybe{Type{<:AbstractFloat}} = nothing,
    base::StorageReal = Float64(e),
    eps::StorageReal = 0.0,
)::Log
    @assert base > 0 && base != 1
    @assert eps >= 0
    return Log(type, Float64(base), Float64(eps))
end

function Log(operation_name::Token, parameters_values::Dict{String, Token})::Log
    type = parse_parameter_value(operation_name, "eltwise", parameters_values, "type", nothing) do parameter_value
        return parse_float_type_value(operation_name, "type", parameter_value)
    end

    base = parse_parameter_value(operation_name, "eltwise", parameters_values, "base", Float64(e)) do parameter_value
        value = parse_number_value(operation_name, "base", parameter_value, Float64)
        if value <= 0 || value == 1
            error_invalid_parameter_value(operation_name, "base", parameter_value, "positive and not 1")
        end
        return value
    end

    eps = parse_parameter_value(operation_name, "eltwise", parameters_values, "eps", 0.0) do parameter_value
        value = parse_number_value(operation_name, "eps", parameter_value, Float64)
        if value < 0
            error_invalid_parameter_value(operation_name, "eps", parameter_value, "not negative")
        end
        return value
    end

    return Log(type, base, eps)
end

function log_vector!(
    output::AbstractVector{T},
    input::AbstractVector,
    eps::T,
    base::Float64,
)::Nothing where {T <: AbstractFloat}
    n_elements = length(output)
    output = canonical_array(output)
    input = canonical_array(input)
    # Counted in the same pass, since a non-positive value would give a `-Inf` or `NaN` result.
    n_non_positive = zero(T)
    if base == 2.0
        @checked_turbo for element_index in 1:n_elements
            value = T(input[element_index]) + eps
            output[element_index] = log2(value)
            n_non_positive += ifelse(value <= 0, one(T), zero(T))
        end
    elseif base == 10.0
        @checked_turbo for element_index in 1:n_elements  # UNTESTED
            value = T(input[element_index]) + eps  # UNTESTED
            output[element_index] = log10(value)  # UNTESTED
            n_non_positive += ifelse(value <= 0, one(T), zero(T))  # UNTESTED
        end
    elseif base == Float64(e)
        @checked_turbo for element_index in 1:n_elements
            value = T(input[element_index]) + eps
            output[element_index] = log(value)
            n_non_positive += ifelse(value <= 0, one(T), zero(T))
        end
    else
        inverse_log_base = T(1.0 / log(base))  # UNTESTED
        @checked_turbo for element_index in 1:n_elements  # UNTESTED
            value = T(input[element_index]) + eps  # UNTESTED
            output[element_index] = log(value) * inverse_log_base  # UNTESTED
            n_non_positive += ifelse(value <= 0, one(T), zero(T))  # UNTESTED
        end
    end
    if n_non_positive > 0
        error_non_positive_log_value(eps)
    end
    return nothing
end

function error_non_positive_log_value(eps::Real)::Union{}
    return error(chomp("""
                       non-positive value for the Log operation
                       (the value plus the eps: $(eps))
                       """))
end

# The `map_values!` of a `Log` into values of the type `T`.
function log_values_mapper(operation::Log, ::Type{T})::Function where {T <: AbstractFloat}
    eps = T(operation.eps)
    base = operation.base
    return (output_values, input_values) -> log_vector!(output_values, input_values, eps, base)
end

function compute_eltwise(operation::Log, input::StorageMatrix{<:StorageReal})::StorageMatrix{<:StorageReal}
    type = float_type_for(eltype(input), operation.type)
    return compute_blind_eltwise(log_values_mapper(operation, type), input, type, "Log")  # NOJET
end

function compute_eltwise(operation::Log, input::StorageVector{<:StorageReal})::StorageVector{<:StorageReal}
    if issparse(input)
        type = float_type_for(eltype(input), operation.type)
        return compute_sparse_eltwise(log_values_mapper(operation, type), input, type, "Log")
    end
    input = plain_array(densify(input))
    type = float_type_for(eltype(input), operation.type)
    output = similar(input, type)
    log_vector!(output, input, type(operation.eps), operation.base)
    return output
end

function compute_eltwise(operation::Log, input::StorageReal)::StorageReal
    type = float_type_for(typeof(input), operation.type)
    value = Float64(input) + operation.eps
    if value <= 0
        error_non_positive_log_value(operation.eps)
    end
    return type(log(value) / log(operation.base))
end

"""
    Significant(; high::StorageReal, low::Maybe{StorageReal} = nothing)

Element-wise operation that zeros all "insignificant" values. Significant values have a high absolute value. This is
typically used to prune matrices of effect sizes (log of ratio between a baseline and some result) for heatmap display.
For example, log base 2 of gene expression ratio is typically considered significant if it is at least 3 (that is, a
ratio at least 8x or at most 1/8x); for genes that have a significant effect, we typically display all entries with a
log of at least 2 (that is, a ratio of at least 4x or at most 1/4x).

For scalars, this operation makes no sense so fails with an error.

**Parameters**:

`high` - A value is considered significant if its absolute value is higher than this. If all values in a vector (or a
matrix column) are less than this, then all the vector (or matrix column) entries are zeroed. There's no default.

`low` - If there is at least one significant value in a vector (or a matrix column), then zero all entries that are
lower than this. By default, this is the same as the `high` value. Setting it to a lower value will preserve more
entries, but only for vectors (or matrix columns) which contain at least some significant data.
"""
struct Significant <: EltwiseOperation
    high::Float64
    low::Float64
end
@query_operation Significant

function Significant(; high::StorageReal, low::Maybe{StorageReal} = nothing)::Significant
    if low === nothing
        low = high
    end
    @assert high > 0
    @assert low > 0
    @assert low <= high
    return Significant(Float64(high), Float64(low))
end

function Significant(operation_name::Token, parameters_values::Dict{String, Token})::Significant
    high = parse_parameter_value(operation_name, "eltwise", parameters_values, "high", missing) do parameter_value
        value = parse_number_value(operation_name, "high", parameter_value, Float64)
        if value <= 0
            error_invalid_parameter_value(operation_name, "high", parameter_value, "positive")
        end
        return value
    end

    low = parse_parameter_value(operation_name, "eltwise", parameters_values, "low", high) do parameter_value
        value = parse_number_value(operation_name, "low", parameter_value, Float64)
        if value < 0
            error_invalid_parameter_value(operation_name, "low", parameter_value, "not negative")
        end
        if value > high
            error_invalid_parameter_value(operation_name, "low", parameter_value, "at most high ($(high))")
        end
        return value
    end

    return Significant(high, low)
end

function compute_eltwise(operation::Significant, input::StorageMatrix{T})::StorageMatrix{T} where {T <: StorageReal}
    high = operation.high
    low = operation.low
    return with_column_major(input) do column_major_input
        output = compute_columns_eltwise(
            column_major_input,
            eltype(column_major_input),
            "Significant",
        ) do output_values, input_values
            significant!(output_values, input_values, high, low)
            return nothing
        end
        if issparse(output) || all(!iszero, output)
            return output
        else
            return sparse_matrix_csc(output)
        end
    end
end

function compute_eltwise(operation::Significant, input::StorageVector{T})::StorageVector{T} where {T <: StorageReal}
    output = copy_array(input)

    if issparse(output)
        significant!(nzval(output), nzval(output), operation.high, operation.low)
        dropzeros!(output)
        return output
    else
        significant!(output, output, operation.high, operation.low)
        if any(output .== 0)
            return sparse_vector(output)
        else
            return output
        end
    end
end

# Write the significant values of the `input_values` into the `output_values`, and zeros instead of the others (see
# `Significant`). Both may be the same vector.
function significant!(
    output_values::AbstractVector{<:StorageReal},
    input_values::AbstractVector{<:StorageReal},
    high::StorageReal,
    low::StorageReal,
)::Nothing
    is_significant = false
    for value in input_values
        if !(-high < value < high)
            is_significant = true
            break
        end
    end
    if is_significant
        for index in eachindex(output_values, input_values)
            value = input_values[index]
            output_values[index] = -low < value < low ? zero(value) : value
        end
    else
        output_values .= 0
    end
    return nothing
end

function compute_eltwise(::Significant, ::T)::T where {T <: StorageReal}
    return error("applying Significant eltwise operation to a scalar")
end

"""
    Count(; type::Maybe{Type} = nothing)

Reduction operation that counts elements. This is useful when using `GroupBy` queries to count the number of elements in
each group.

!!! note

    This operation supports strings; most operations do not.

**Parameters**

`type` - By default, uses `UInt32`.
"""
struct Count <: ReductionOperation
    type::Maybe{Type}
end
@query_operation Count

function Count(; type::Maybe{Type{<:StorageReal}} = nothing)::Count
    return Count(type)
end

function Count(operation_name::Token, parameters_values::Dict{String, Token})::Count
    type = parse_parameter_value(operation_name, "reduction", parameters_values, "type", nothing) do parameter_value
        return parse_number_type_value(operation_name, "type", parameter_value)
    end
    return Count(type)
end

function compute_reduction(operation::Count, input::StorageMatrix, axis::Integer)::StorageVector
    @assert 1 <= axis <= 2
    type = reduction_result_type(operation, eltype(input))
    result = Vector{type}(undef, size(input, other_axis(axis)))
    result .= size(input, axis)
    return result
end

function compute_reduction(operation::Count, input::Union{StorageVector, StorageMatrix})::StorageReal
    type = reduction_result_type(operation, eltype(input))
    return type(length(input))
end

function reduction_result_type(operation::Count, ::Type)::Type
    return operation.type === nothing ? UInt32 : operation.type
end

function supports_strings(::Count)::Bool
    return true
end

function supports_grouped_reduction(::Count)::Bool
    return true
end

function empty_reduction_state(::Count, ::Type)::Nothing
    return nothing
end

function update_reduction_state(::Count, ::Nothing, ::StorageReal)::Nothing
    return nothing
end

function merge_reduction_states(::Count, ::Nothing, ::Nothing)::Nothing
    return nothing
end

function final_reduction_value(::Count, ::Nothing, ::Integer, n_values::Integer)::Integer
    return n_values
end

"""
    Mode()

Reduction operation that returns the most frequent value in the input (the "mode"). If several values are the most
frequent, this returns the smallest of them, so the result doesn't depend on the order of the values.

!!! note

    This operation supports strings; most operations do not.
"""
struct Mode <: ReductionOperation end
@query_operation Mode

function Mode(::Token, ::Dict{String, Token})::Mode
    return Mode()
end

function supports_buffer_reduction(::Mode)::Bool
    return true
end

function buffer_reduction_eltype(::Mode, eltype::Type)::Type
    return eltype
end

function reduce_buffer!(::Mode, buffer::AbstractVector, n_implicit_zero::Integer)::StorageScalar
    return mode_of_buffer!(buffer, n_implicit_zero)
end

# The most frequent value of the values in the `buffer` and `n_implicit_zero` more zeros, the smallest of them if
# several are the most frequent. This sorts the `buffer`.
function mode_of_buffer!(buffer::AbstractVector, n_implicit_zero::Integer)::StorageScalar
    @assert !isempty(buffer) || n_implicit_zero > 0 "empty input"
    sort!(buffer)
    mode_value = nothing
    mode_count = 0
    has_explicit_zero = false
    run_start = 1
    while run_start <= length(buffer)
        run_value = buffer[run_start]
        run_end = run_start
        while run_end < length(buffer) && buffer[run_end + 1] == run_value
            run_end += 1
        end
        run_count = run_end - run_start + 1
        if n_implicit_zero > 0 && iszero(run_value)
            has_explicit_zero = true
            run_count += n_implicit_zero
        end
        if run_count > mode_count
            mode_value = run_value
            mode_count = run_count
        end
        run_start = run_end + 1
    end
    if n_implicit_zero > 0 && !has_explicit_zero
        if mode_value === nothing || n_implicit_zero > mode_count || (n_implicit_zero == mode_count && mode_value > 0)
            mode_value = zero(eltype(buffer))
        end
    end
    @assert mode_value !== nothing
    return mode_value
end

function reduction_result_type(::Mode, eltype::Type)::Type
    if eltype <: AbstractString
        return AbstractString
    else
        return eltype
    end
end

function supports_strings(::Mode)::Bool
    return true
end

"""
    Sum(; type::Maybe{Type} = nothing)

Reduction operation that sums elements.

**Parameters**

`type` - By default, uses the [`sum_type_for`](@ref) the input data type. An integer sum is exact up to 64 bits, and a
float sum is computed in `Float64`. It is an error if the sum is not a value of the `type`.
"""
struct Sum <: ReductionOperation
    type::Maybe{Type}
end
@query_operation Sum

function Sum(; type::Maybe{Type{<:StorageReal}} = nothing)::Sum
    return Sum(type)
end

function Sum(operation_name::Token, parameters_values::Dict{String, Token})::Sum
    type = parse_parameter_value(operation_name, "reduction", parameters_values, "type", nothing) do parameter_value
        return parse_number_type_value(operation_name, "type", parameter_value)
    end
    return Sum(type)
end

function reduction_result_type(operation::Sum, eltype::Type)::Type
    return sum_type_for(eltype, operation.type)
end

function supports_grouped_reduction(::Sum)::Bool
    return true
end

function empty_reduction_state(operation::Sum, eltype::Type)::StorageReal
    result_type = reduction_result_type(operation, eltype)
    if eltype <: AbstractFloat || result_type <: AbstractFloat
        return Float64(0)
    elseif result_type <: Signed
        return Int64(0)
    else
        return UInt64(0)
    end
end

# An unsigned sum of unsigned values only grows, so it overflows exactly when the total doesn't fit, in any order.
function empty_entry_reduction_state(operation::Sum, eltype::Type)::StorageReal
    result_type = reduction_result_type(operation, eltype)
    if result_type <: Unsigned && eltype <: Unsigned && sizeof(eltype) <= sizeof(result_type)
        return zero(result_type)
    else
        return empty_reduction_state(operation, eltype)
    end
end

function update_reduction_state(::Sum, sum::StorageReal, value::StorageReal)::StorageReal
    return oftype(sum, sum + value)
end

function merge_reduction_states(::Sum, sum::StorageReal, other_sum::StorageReal)::StorageReal
    return oftype(sum, sum + other_sum)
end

function is_reduction_state_overflow(::Sum, sum::T, new_sum::T)::Bool where {T <: Union{UInt8, UInt16, UInt32}}
    return new_sum < sum
end

function supports_any_merge_order(operation::Sum, eltype::Type)::Bool
    return empty_reduction_state(operation, eltype) isa Integer
end

function final_reduction_value(::Sum, sum::StorageReal, ::Integer, ::Integer)::StorageReal
    return sum
end

"""
    Max()

Reduction operation that returns the maximal element.
"""
struct Max <: ReductionOperation end
@query_operation Max

function Max(::Token, ::Dict{String, Token})::Max
    return Max()
end

function reduction_result_type(::Max, eltype::Type)::Type
    return eltype
end

function supports_grouped_reduction(::Max)::Bool
    return true
end

# For a float `eltype`, the `typemin` is `-Inf`, which only seeds the maximum (approved); a reduction is never of an
# empty input (asserted by `compute_reduction`, and an empty group gets its `IfMissing` value instead).
function empty_reduction_state(::Max, eltype::Type)::StorageReal
    return typemin(eltype)
end

function update_reduction_state(::Max, maximal::StorageReal, value::StorageReal)::StorageReal
    return max(maximal, value)
end

function merge_reduction_states(::Max, maximal::StorageReal, other_maximal::StorageReal)::StorageReal
    return max(maximal, other_maximal)
end

function supports_any_merge_order(::Max, ::Type)::Bool
    return true
end

function final_reduction_value(::Max, maximal::StorageReal, n_seen::Integer, n_values::Integer)::StorageReal
    return n_seen < n_values ? max(maximal, zero(maximal)) : maximal
end

"""
    Min()

Reduction operation that returns the minimal element.
"""
struct Min <: ReductionOperation end
@query_operation Min

function Min(::Token, ::Dict{String, Token})::Min
    return Min()
end

function reduction_result_type(::Min, eltype::Type)::Type
    return eltype
end

function supports_grouped_reduction(::Min)::Bool
    return true
end

# For a float `eltype`, the `typemax` is `Inf`, which only seeds the minimum (approved); see `Max` above.
function empty_reduction_state(::Min, eltype::Type)::StorageReal
    return typemax(eltype)
end

function update_reduction_state(::Min, minimal::StorageReal, value::StorageReal)::StorageReal
    return min(minimal, value)
end

function merge_reduction_states(::Min, minimal::StorageReal, other_minimal::StorageReal)::StorageReal
    return min(minimal, other_minimal)
end

function supports_any_merge_order(::Min, ::Type)::Bool
    return true
end

function final_reduction_value(::Min, minimal::StorageReal, n_seen::Integer, n_values::Integer)::StorageReal
    return n_seen < n_values ? min(minimal, zero(minimal)) : minimal
end

"""
    Median(; type::Maybe{Type} = nothing)

Reduction operation that returns the median value.

**Parameters**

`type` - The default output data type is the [`float_type_for`](@ref) of the input data type.
"""
struct Median <: ReductionOperation
    type::Maybe{Type}
end
@query_operation Median

function Median(; type::Maybe{Type{<:AbstractFloat}} = nothing)::Median
    return Median(type)
end

function Median(operation_name::Token, parameters_values::Dict{String, Token})::Median
    type = parse_parameter_value(operation_name, "reduction", parameters_values, "type", nothing) do parameter_value
        return parse_float_type_value(operation_name, "type", parameter_value)
    end
    return Median(type)
end

function reduction_result_type(operation::Median, eltype::Type)::Type
    return float_type_for(eltype, operation.type)
end

function supports_buffer_reduction(::Median)::Bool
    return true
end

function buffer_reduction_eltype(::Median, eltype::Type)::Type
    return eltype
end

function reduce_buffer!(::Median, buffer::AbstractVector{<:Real}, n_implicit_zero::Integer)::Float64
    return sparse_quantile!(buffer, 0.5; n_implicit_zero)
end

"""
    Quantile(; type::Maybe{Type} = nothing, p::StorageReal)

Reduction operation that returns the quantile value, that is, a value such that a certain fraction of the values is
lower.

**Parameters**

`type` - The default output data type is the [`float_type_for`](@ref) of the input data type.

`p` - The fraction of values below the result (e.g., the 0 computes the minimum, the 0.5 computes the median, and 1.0
computes the maximum). There's no default.
"""
struct Quantile <: ReductionOperation
    type::Maybe{Type}
    p::Float64
end
@query_operation Quantile

function Quantile(; type::Maybe{Type{<:AbstractFloat}} = nothing, p::StorageReal)::Quantile
    @assert 0 <= p && p <= 1
    return Quantile(type, p)
end

function Quantile(operation_name::Token, parameters_values::Dict{String, Token})::Quantile
    type = parse_parameter_value(operation_name, "reduction", parameters_values, "type", nothing) do parameter_value
        return parse_float_type_value(operation_name, "type", parameter_value)
    end
    p = parse_parameter_value(operation_name, "reduction", parameters_values, "p", missing) do parameter_value
        value = parse_number_value(operation_name, "p", parameter_value, Float64)
        if value < 0
            error_invalid_parameter_value(operation_name, "p", parameter_value, "at least 0")
        end
        if value > 1
            error_invalid_parameter_value(operation_name, "p", parameter_value, "at most 1")
        end
        return value
    end
    return Quantile(type, p)
end

function reduction_result_type(operation::Quantile, eltype::Type)::Type
    return float_type_for(eltype, operation.type)
end

function supports_buffer_reduction(::Quantile)::Bool
    return true
end

function buffer_reduction_eltype(::Quantile, eltype::Type)::Type
    return eltype
end

function reduce_buffer!(operation::Quantile, buffer::AbstractVector{<:Real}, n_implicit_zero::Integer)::Float64
    return sparse_quantile!(buffer, operation.p; n_implicit_zero)
end

"""
    Mean(; type::Maybe{Type} = nothing)

Reduction operation that returns the mean value.

**Parameters**

`type` - The default output data type is the [`float_type_for`](@ref) of the input data type.
"""
struct Mean <: ReductionOperation
    type::Maybe{Type}
end
@query_operation Mean

function Mean(; type::Maybe{Type{<:AbstractFloat}} = nothing)::Mean
    return Mean(type)
end

function Mean(operation_name::Token, parameters_values::Dict{String, Token})::Mean
    type = parse_parameter_value(operation_name, "reduction", parameters_values, "type", nothing) do parameter_value
        return parse_float_type_value(operation_name, "type", parameter_value)
    end
    return Mean(type)
end

function reduction_result_type(operation::Mean, eltype::Type)::Type
    return float_type_for(eltype, operation.type)
end

function supports_grouped_reduction(::Mean)::Bool
    return true
end

function empty_reduction_state(::Mean, ::Type)::Float64
    return 0.0
end

function update_reduction_state(::Mean, sum::Float64, value::StorageReal)::Float64
    return sum + value
end

function merge_reduction_states(::Mean, sum::Float64, other_sum::Float64)::Float64
    return sum + other_sum
end

function final_reduction_value(::Mean, sum::Float64, ::Integer, n_values::Integer)::Float64
    return sum / n_values
end

"""
    GeoMean(; type::Maybe{Type} = nothing, eps::StorageReal = 0.0)

Reduction operation that returns the geometric mean value.

**Parameters**

`type` - The default output data type is the [`float_type_for`](@ref) of the input data type.

`eps` - The regularization factor added to each value and subtracted from the raw geo-mean, to deal with zero values.
"""
struct GeoMean <: ReductionOperation
    type::Maybe{Type}
    eps::Float64
end
@query_operation GeoMean

function GeoMean(; type::Maybe{Type{<:AbstractFloat}} = nothing, eps::StorageReal = 0)::GeoMean
    @assert eps >= 0
    return GeoMean(type, eps)
end

function GeoMean(operation_name::Token, parameters_values::Dict{String, Token})::GeoMean
    type = parse_parameter_value(operation_name, "reduction", parameters_values, "type", nothing) do parameter_value
        return parse_float_type_value(operation_name, "type", parameter_value)
    end
    eps = parse_parameter_value(operation_name, "reduction", parameters_values, "eps", 0.0) do parameter_value
        value = parse_number_value(operation_name, "eps", parameter_value, Float64)
        if value < 0
            error_invalid_parameter_value(operation_name, "eps", parameter_value, "not negative")
        end
        return value
    end
    return GeoMean(type, eps)
end

function reduction_result_type(operation::GeoMean, eltype::Type)::Type
    return float_type_for(eltype, operation.type)
end

function supports_grouped_reduction(::GeoMean)::Bool
    return true
end

# The state of the geometric mean: the sum of the logs of the values plus the eps, and whether any value plus the eps
# was zero (which makes the geometric mean zero, without adding the `-Inf` log of zero to the sum).
const GeoMeanState = Tuple{Float64, Bool}

function empty_reduction_state(::GeoMean, ::Type)::GeoMeanState
    return (0.0, false)
end

function update_reduction_state(operation::GeoMean, state::GeoMeanState, value::StorageReal)::GeoMeanState
    sum_of_logs, is_any_zero = state
    regularized_value = value + operation.eps
    if regularized_value == 0
        return (sum_of_logs, true)
    else
        return (sum_of_logs + log(regularized_value), is_any_zero)
    end
end

function merge_reduction_states(::GeoMean, state::GeoMeanState, other_state::GeoMeanState)::GeoMeanState
    return (state[1] + other_state[1], state[2] || other_state[2])
end

function final_reduction_value(operation::GeoMean, state::GeoMeanState, n_seen::Integer, n_values::Integer)::Float64
    sum_of_logs, is_any_zero = state
    if is_any_zero || (n_seen < n_values && operation.eps == 0)
        return 0.0 - operation.eps
    end
    if n_seen < n_values
        sum_of_logs += (n_values - n_seen) * log(operation.eps)
    end
    return exp(sum_of_logs / n_values) - operation.eps
end

# The state of Welford's online algorithm, shared by the variance reductions: the number of values seen, their mean, and
# the sum of the squared differences from that mean.
const MomentsState = Tuple{Int, Float64, Float64}

function empty_moments_state()::MomentsState
    return (0, 0.0, 0.0)
end

function update_moments_state(state::MomentsState, value::StorageReal)::MomentsState
    n_seen, mean_of_seen, squared_differences = state
    n_seen += 1
    difference = value - mean_of_seen
    mean_of_seen += difference / n_seen
    squared_differences += difference * (value - mean_of_seen)
    return (n_seen, mean_of_seen, squared_differences)
end

# The moments of the values of both states (Chan's parallel algorithm).
function merge_moments_states(state::MomentsState, other_state::MomentsState)::MomentsState
    n_seen, mean_of_seen, squared_differences = state
    other_n_seen, other_mean_of_seen, other_squared_differences = other_state
    if other_n_seen == 0
        return state
    elseif n_seen == 0
        return other_state
    end
    merged_n_seen = n_seen + other_n_seen
    difference = other_mean_of_seen - mean_of_seen
    merged_mean_of_seen = mean_of_seen + difference * other_n_seen / merged_n_seen
    merged_squared_differences =
        squared_differences + other_squared_differences + difference^2 * n_seen * other_n_seen / merged_n_seen
    return (merged_n_seen, merged_mean_of_seen, merged_squared_differences)
end

# The mean and the (uncorrected) variance of `n_values` values: the ones seen by the `state`, and zeros for the rest.
function moments_with_zeros(state::MomentsState, n_values::Integer)::Tuple{Float64, Float64}
    n_seen, mean_of_seen, squared_differences = state
    n_zeros = n_values - n_seen
    mean = mean_of_seen * n_seen / n_values
    squared_differences += mean_of_seen^2 * n_seen * n_zeros / n_values
    return (mean, squared_differences / n_values)
end

"""
    Var(; type::Maybe{Type} = nothing)

Reduction operation that returns the (uncorrected) variance of the values.

**Parameters**

`type` - The default output data type is the [`float_type_for`](@ref) of the input data type.
"""
struct Var <: ReductionOperation
    type::Maybe{Type}
end
@query_operation Var

function Var(; type::Maybe{Type{<:AbstractFloat}} = nothing)::Var
    return Var(type)
end

function Var(operation_name::Token, parameters_values::Dict{String, Token})::Var
    type = parse_parameter_value(operation_name, "reduction", parameters_values, "type", nothing) do parameter_value
        return parse_float_type_value(operation_name, "type", parameter_value)
    end
    return Var(type)
end

function reduction_result_type(operation::Var, eltype::Type)::Type
    return float_type_for(eltype, operation.type)
end

function supports_grouped_reduction(::Var)::Bool
    return true
end

function empty_reduction_state(::Var, ::Type)::MomentsState
    return empty_moments_state()
end

function update_reduction_state(::Var, state::MomentsState, value::StorageReal)::MomentsState
    return update_moments_state(state, value)
end

function merge_reduction_states(::Var, state::MomentsState, other_state::MomentsState)::MomentsState
    return merge_moments_states(state, other_state)
end

function final_reduction_value(::Var, state::MomentsState, ::Integer, n_values::Integer)::Float64
    _, variance = moments_with_zeros(state, n_values)
    return variance
end

"""
    VarN(; type::Maybe{Type} = nothing, eps::StorageReal = 0.0)

Reduction operation that returns the (uncorrected) variance of the values, normalized (divided) by the mean of the
values.

**Parameters**

`type` - The default output data type is the [`float_type_for`](@ref) of the input data type.

`eps` - Added to the mean before computing the division, to handle zero input data. By default is zero. It is an
error for the mean plus the `eps` to be zero.
"""
struct VarN <: ReductionOperation
    type::Maybe{Type}
    eps::Float64
end
@query_operation VarN

function VarN(; type::Maybe{Type{<:AbstractFloat}} = nothing, eps::StorageReal = 0)::VarN
    @assert eps >= 0
    return VarN(type, eps)
end

function VarN(operation_name::Token, parameters_values::Dict{String, Token})::VarN
    type = parse_parameter_value(operation_name, "reduction", parameters_values, "type", nothing) do parameter_value
        return parse_float_type_value(operation_name, "type", parameter_value)
    end
    eps = parse_parameter_value(operation_name, "reduction", parameters_values, "eps", 0.0) do parameter_value
        value = parse_number_value(operation_name, "eps", parameter_value, Float64)
        if value < 0
            error_invalid_parameter_value(operation_name, "eps", parameter_value, "not negative")
        end
        return value
    end
    return VarN(type, eps)
end

function reduction_result_type(operation::VarN, eltype::Type)::Type
    return float_type_for(eltype, operation.type)
end

function supports_grouped_reduction(::VarN)::Bool
    return true
end

function empty_reduction_state(::VarN, ::Type)::MomentsState
    return empty_moments_state()
end

function update_reduction_state(::VarN, state::MomentsState, value::StorageReal)::MomentsState
    return update_moments_state(state, value)
end

function merge_reduction_states(::VarN, state::MomentsState, other_state::MomentsState)::MomentsState
    return merge_moments_states(state, other_state)
end

function final_reduction_value(operation::VarN, state::MomentsState, ::Integer, n_values::Integer)::Float64
    mean, variance = moments_with_zeros(state, n_values)
    @assert mean + operation.eps != 0 "zero mean plus eps for the VarN operation"
    return variance / (mean + operation.eps)
end

"""
    Std(; type::Maybe{Type} = nothing)

Reduction operation that returns the (uncorrected) standard deviation of the values.

**Parameters**

`type` - The default output data type is the [`float_type_for`](@ref) of the input data type.
"""
struct Std <: ReductionOperation
    type::Maybe{Type}
end
@query_operation Std

function Std(; type::Maybe{Type{<:AbstractFloat}} = nothing)::Std
    return Std(type)
end

function Std(operation_name::Token, parameters_values::Dict{String, Token})::Std
    type = parse_parameter_value(operation_name, "reduction", parameters_values, "type", nothing) do parameter_value
        return parse_float_type_value(operation_name, "type", parameter_value)
    end
    return Std(type)
end

function reduction_result_type(operation::Std, eltype::Type)::Type
    return float_type_for(eltype, operation.type)
end

function supports_grouped_reduction(::Std)::Bool
    return true
end

function empty_reduction_state(::Std, ::Type)::MomentsState
    return empty_moments_state()
end

function update_reduction_state(::Std, state::MomentsState, value::StorageReal)::MomentsState
    return update_moments_state(state, value)
end

function merge_reduction_states(::Std, state::MomentsState, other_state::MomentsState)::MomentsState
    return merge_moments_states(state, other_state)
end

function final_reduction_value(::Std, state::MomentsState, ::Integer, n_values::Integer)::Float64
    _, variance = moments_with_zeros(state, n_values)
    return sqrt(variance)
end

"""
    StdN(; type::Maybe{Type} = nothing, eps::StorageReal = 0)

Reduction operation that returns the (uncorrected) standard deviation of the values, normalized (divided) by the mean
value.

**Parameters**

`type` - The default output data type is the [`float_type_for`](@ref) of the input data type.

`eps` - Added to the mean before computing the division, to handle zero input data. By default is zero. It is an
error for the mean plus the `eps` to be zero.
"""
struct StdN <: ReductionOperation
    type::Maybe{Type}
    eps::Float64
end
@query_operation StdN

function StdN(; type::Maybe{Type{<:AbstractFloat}} = nothing, eps::StorageReal = 0)::StdN
    @assert eps >= 0
    return StdN(type, eps)
end

function StdN(operation_name::Token, parameters_values::Dict{String, Token})::StdN
    type = parse_parameter_value(operation_name, "reduction", parameters_values, "type", nothing) do parameter_value
        return parse_float_type_value(operation_name, "type", parameter_value)
    end
    eps = parse_parameter_value(operation_name, "reduction", parameters_values, "eps", 0.0) do parameter_value
        value = parse_number_value(operation_name, "eps", parameter_value, Float64)
        if value < 0
            error_invalid_parameter_value(operation_name, "eps", parameter_value, "not negative")
        end
        return value
    end
    return StdN(type, eps)
end

function reduction_result_type(operation::StdN, eltype::Type)::Type
    return float_type_for(eltype, operation.type)
end

function supports_grouped_reduction(::StdN)::Bool
    return true
end

function empty_reduction_state(::StdN, ::Type)::MomentsState
    return empty_moments_state()
end

function update_reduction_state(::StdN, state::MomentsState, value::StorageReal)::MomentsState
    return update_moments_state(state, value)
end

function merge_reduction_states(::StdN, state::MomentsState, other_state::MomentsState)::MomentsState
    return merge_moments_states(state, other_state)
end

function final_reduction_value(operation::StdN, state::MomentsState, ::Integer, n_values::Integer)::Float64
    mean, variance = moments_with_zeros(state, n_values)
    @assert mean + operation.eps != 0 "zero mean plus eps for the StdN operation"
    return sqrt(variance) / (mean + operation.eps)
end

# A reduction `operation` that implements the streaming or the buffer protocol is computed by the two methods below,
# unless it implements `compute_reduction` itself. A matrix is read one column at a time, so a lazy matrix is never
# materialized. A row-major matrix is reduced as its column-major `flip`, along the other axis.
function compute_reduction(operation::ReductionOperation, input::StorageMatrix, axis::Integer)::StorageVector
    @assert 1 <= axis <= 2
    @assert size(input, axis) > 0
    require_reduction_protocol(operation)
    if major_axis(input) == Rows
        return compute_reduction(operation, flip(input), other_axis(axis))
    elseif axis == 1
        # All the rows are in one group.
        output = compute_grouped_reduction(operation, input, StepRangeLen(1, 0, size(input, 1)), 1)
        return @barrier begin
            vec(output)
        end
    else
        return compute_columns_reduction(operation, input)
    end
end

function compute_reduction(operation::ReductionOperation, input::Union{StorageVector, StorageMatrix})::StorageScalar
    @assert length(input) > 0
    require_reduction_protocol(operation)
    if input isa StorageMatrix && major_axis(input) == Rows
        return compute_reduction(operation, flip(input))
    end
    result_type = reduction_result_type(operation, eltype(input))
    return with_result_type_check(operation, result_type) do
        if input isa StorageVector
            value = compute_vector_reduction(operation, plain_array(input))
        elseif supports_grouped_reduction(operation)
            value = compute_streamed_matrix_reduction(operation, input)
        else
            value = compute_buffered_matrix_reduction(operation, input)
        end
        return convert(result_type, value)
    end
end

function require_reduction_protocol(operation::ReductionOperation)::Nothing
    if !supports_grouped_reduction(operation) && !supports_buffer_reduction(operation)
        error(
            "the reduction operation: $(typeof(operation))\n" *
            "implements neither compute_reduction nor the streaming or buffer protocol",
        )
    end
    return nothing
end

# Run `reduce`, which computes the reduction `operation` into values of the `result_type`. If a value isn't one of the
# `result_type`, raise an error that names the operation and the value.
function with_result_type_check(reduce::Function, operation::ReductionOperation, result_type::Type)::Any
    try
        return reduce()
    catch exception
        cause = root_exception(exception)
        if cause isa InexactError && length(cause.args) == 2 && cause.args[1] === result_type
            error(
                "the reduction operation: $(typeof(operation))\n" *
                "gives the value: $(cause.args[2])\n" *
                "which is not a value of the type: $(result_type)",
            )
        end
        rethrow()
    end
end

# The exception that caused the `exception`, under the wrappers of failed parallel tasks.
function root_exception(exception::Any)::Any
    while true
        if exception isa CompositeException && !isempty(exception.exceptions)
            exception = exception.exceptions[1]
        elseif exception isa TaskFailedException
            exception = exception.task.exception
        elseif exception isa CapturedException
            exception = exception.ex  # UNTESTED
        else
            return exception
        end
    end
end

# Reduce the values of a plain vector: the stored values of a sparse vector, or all of them. The implicit zeros of a
# sparse vector are accounted for by the protocol.
function compute_vector_reduction(operation::ReductionOperation, vector::AbstractVector)::StorageScalar
    value_per_stored = issparse(vector) ? nonzeros(vector) : vector
    if supports_grouped_reduction(operation)
        state = updated_reduction_state(operation, empty_reduction_state(operation, eltype(vector)), value_per_stored)
        return final_reduction_value(operation, state, length(value_per_stored), length(vector))
    else
        buffer = Vector{buffer_reduction_eltype(operation, eltype(vector))}(value_per_stored)
        return reduce_buffer!(operation, buffer, length(vector) - length(value_per_stored))
    end
end

# The `state` of the reduction `operation` after also seeing each of the `values`.
function updated_reduction_state(operation::ReductionOperation, state::S, values::AbstractVector)::S where {S}
    for value in values
        state = update_reduction_state(operation, state, value)
    end
    return state
end

"""
    compute_grouped_reduction(
        operation::ReductionOperation,
        matrix::StorageMatrix,
        group_index_per_row::AbstractVector{<:Integer},
        n_groups::Integer,
    )::StorageMatrix

Reduce the rows of a `matrix` per group. The result has one row per group, and one column per column of the `matrix`. It
has the same layout as the `matrix`. The group of each row is given by `group_index_per_row`, where 0 means the row is
in no group. Each group must have at least one row. The `operation` must [`supports_grouped_reduction`](@ref) or
[`supports_buffer_reduction`](@ref).

Each column is visited once, so the time is proportional to the number of values, plus the number of groups for each
column. For a sparse matrix only the stored values are visited. The columns are read using the TanayLabUtilities
`parallel_foreach_column_wo_rng`, so a lazy `matrix` is read one column at a time. A row-major `matrix` is reported to
the TanayLabUtilities `GLOBAL_INEFFICIENT_ACTION_HANDLER`, and is reduced through copies to and from column-major.
"""
function compute_grouped_reduction(
    operation::ReductionOperation,
    matrix::StorageMatrix,
    group_index_per_row::AbstractVector{<:Integer},
    n_groups::Integer,
)::StorageMatrix
    return with_column_major(matrix) do column_major_matrix
        output = Core.invokelatest(
            uninitialized_matrix,
            reduction_result_type(operation, eltype(column_major_matrix)),
            n_groups,
            size(column_major_matrix, 2),
        )
        compute_grouped_reduction!(output, operation, column_major_matrix, group_index_per_row, n_groups)
        return output
    end
end

# An uninitialized matrix of `T`, an element type which callers only know at run time. A function barrier for the type.
function uninitialized_matrix(::Type{T}, n_rows::Integer, n_columns::Integer)::Matrix{T} where {T}
    return Matrix{T}(undef, n_rows, n_columns)
end

# An uninitialized vector of `T`, an element type which callers only know at run time. A function barrier for the type.
function uninitialized_vector(::Type{T}, n_entries::Integer)::Vector{T} where {T}
    return Vector{T}(undef, n_entries)
end

"""
    compute_grouped_reduction!(
        output::AbstractMatrix,
        operation::ReductionOperation,
        matrix::StorageMatrix,
        group_index_per_row::AbstractVector{<:Integer},
        n_groups::Integer,
    )::Nothing

Reduce the rows of a column-major `matrix` per group into the `output`, which has one row per group and one column per
column of the `matrix`. This is [`compute_grouped_reduction`](@ref) into a given `output`, for callers that reuse it
(e.g. a buffer per worker of a parallel loop). The `output` must be able to hold the values of `reduction_result_type`
of the `operation`. A row-major `matrix` isn't supported.
"""
function compute_grouped_reduction!(
    output::AbstractMatrix,
    operation::ReductionOperation,
    matrix::StorageMatrix,
    group_index_per_row::AbstractVector{<:Integer},
    n_groups::Integer,
)::Nothing
    @assert supports_grouped_reduction(operation) || supports_buffer_reduction(operation)
    @assert major_axis(matrix) != Rows
    @assert length(group_index_per_row) == size(matrix, 1)
    @assert size(output) == (n_groups, size(matrix, 2))

    n_rows_per_group = zeros(Int, n_groups)
    for group_index in group_index_per_row
        if group_index > 0
            n_rows_per_group[group_index] += 1
        end
    end
    @assert all(n_rows_per_group .> 0)

    with_result_type_check(operation, eltype(output)) do
        if supports_grouped_reduction(operation)
            compute_streamed_grouped_reduction!(output, operation, matrix, group_index_per_row, n_rows_per_group)
        else
            compute_buffered_grouped_reduction!(output, operation, matrix, group_index_per_row, n_rows_per_group)
        end
        return nothing
    end
    return nothing
end

# Reduce the rows of the `matrix` per group into the `output` by updating a state per group with each value of each
# column.
function compute_streamed_grouped_reduction!(
    output::AbstractMatrix,
    operation::ReductionOperation,
    matrix::StorageMatrix,
    group_index_per_row::AbstractVector{<:Integer},
    n_rows_per_group::AbstractVector{<:Integer},
)::Nothing
    n_groups = length(n_rows_per_group)
    n_columns = size(matrix, 2)
    n_workers = max_worker_id(n_columns)
    empty_state = empty_entry_reduction_state(operation, eltype(matrix))
    state_per_group_per_worker = undef_vectors_per_worker(typeof(empty_state), n_groups, n_workers)
    n_seen_per_group_per_worker = Vector{Int}[Vector{Int}(undef, n_groups) for _ in 1:n_workers]
    did_overflow = Atomic{Bool}(false)

    parallel_foreach_column_wo_rng(
        matrix;
        name = "compute_grouped_reduction",
        progress = DebugProgress(n_columns; group = :daf_loops, desc = "compute_grouped_reduction"),
    ) do position, column_index, column
        worker_id = current_worker_id(position, n_columns)
        state_per_group = state_per_group_per_worker[worker_id]
        n_seen_per_group = n_seen_per_group_per_worker[worker_id]
        state_per_group .= Ref(empty_state)
        n_seen_per_group .= 0
        row_index_per_stored, value_per_stored = stored_entries_of_column(column)
        reduce_column_per_group!(
            operation,
            state_per_group,
            n_seen_per_group,
            row_index_per_stored,
            value_per_stored,
            group_index_per_row,
            did_overflow,
        )
        for group_index in 1:n_groups
            output[group_index, column_index] = final_reduction_value(
                operation,
                state_per_group[group_index],
                n_seen_per_group[group_index],
                n_rows_per_group[group_index],
            )
        end
        return nothing
    end

    require_no_overflow(operation, did_overflow, typeof(empty_state))
    return nothing
end

# The row index and the value of each stored entry of a column of `parallel_foreach_column_wo_rng`: the stored entries
# of a sparse column, or all the entries of a dense one.
function stored_entries_of_column(
    column::SparseArrays.SparseVectorUnion,
)::Tuple{AbstractVector{<:Integer}, AbstractVector}
    return (SparseArrays.nonzeroinds(column), nonzeros(column))
end

function stored_entries_of_column(column::AbstractVector)::Tuple{AbstractVector{<:Integer}, AbstractVector}
    return (eachindex(column), column)
end

# Reduce the rows of the `matrix` per group into the `output` by placing the values of each group of each column in a
# buffer, then reducing each group's slice of it, together with its implicit zeros.
function compute_buffered_grouped_reduction!(
    output::AbstractMatrix,
    operation::ReductionOperation,
    matrix::StorageMatrix,
    group_index_per_row::AbstractVector{<:Integer},
    n_rows_per_group::AbstractVector{<:Integer},
)::Nothing
    n_groups = length(n_rows_per_group)
    buffer_eltype = buffer_reduction_eltype(operation, eltype(matrix))
    n_grouped_rows = sum(n_rows_per_group)
    n_columns = size(matrix, 2)
    n_workers = max_worker_id(n_columns)
    buffer_per_worker = undef_vectors_per_worker(buffer_eltype, n_grouped_rows, n_workers)
    n_stored_per_group_per_worker = Vector{Int}[Vector{Int}(undef, n_groups) for _ in 1:n_workers]
    next_position_per_group_per_worker = Vector{Int}[Vector{Int}(undef, n_groups) for _ in 1:n_workers]

    parallel_foreach_column_wo_rng(
        matrix;
        name = "compute_grouped_reduction",
        progress = DebugProgress(n_columns; group = :daf_loops, desc = "compute_grouped_reduction"),
    ) do position, column_index, column
        worker_id = current_worker_id(position, n_columns)
        buffer = buffer_per_worker[worker_id]
        n_stored_per_group = n_stored_per_group_per_worker[worker_id]
        next_position_per_group = next_position_per_group_per_worker[worker_id]
        row_index_per_stored, value_per_stored = stored_entries_of_column(column)
        place_values_per_group!(
            buffer,
            n_stored_per_group,
            next_position_per_group,
            (row_index_per_stored,),
            (value_per_stored,),
            group_index_per_row,
        )
        for group_index in 1:n_groups
            n_stored = n_stored_per_group[group_index]
            last_position = next_position_per_group[group_index] - 1
            output[group_index, column_index] = reduce_buffer!(
                operation,
                view(buffer, (last_position - n_stored + 1):last_position),
                n_rows_per_group[group_index] - n_stored,
            )
        end
        return nothing
    end

    return nothing
end

# Place the stored values of one or more parts (e.g. a column) in the `buffer`, the values of each group together, in
# order. Afterwards, the values of a group end just before its `next_position_per_group`.
function place_values_per_group!(
    buffer::AbstractVector,
    n_stored_per_group::AbstractVector{<:Integer},
    next_position_per_group::AbstractVector{<:Integer},
    row_index_per_stored_per_part::Union{Tuple, AbstractVector{<:AbstractVector{<:Integer}}},
    value_per_stored_per_part::Union{Tuple, AbstractVector{<:AbstractVector}},
    group_index_per_row::AbstractVector{<:Integer},
)::Nothing
    n_stored_per_group .= 0
    for row_index_per_stored in row_index_per_stored_per_part
        count_stored_per_group!(n_stored_per_group, row_index_per_stored, group_index_per_row)
    end

    position = 1
    @inbounds for group_index in eachindex(n_stored_per_group)
        next_position_per_group[group_index] = position
        position += n_stored_per_group[group_index]
    end

    for (row_index_per_stored, value_per_stored) in zip(row_index_per_stored_per_part, value_per_stored_per_part)
        place_stored_per_group!(
            buffer,
            next_position_per_group,
            row_index_per_stored,
            value_per_stored,
            group_index_per_row,
        )
    end

    return nothing
end

# Count the stored values of one part per group.
function count_stored_per_group!(
    n_stored_per_group::AbstractVector{<:Integer},
    row_index_per_stored::AbstractVector{<:Integer},
    group_index_per_row::AbstractVector{<:Integer},
)::Nothing
    @inbounds for row_index in row_index_per_stored
        group_index = group_index_per_row[row_index]
        if group_index > 0
            n_stored_per_group[group_index] += 1
        end
    end
    return nothing
end

# Place the stored values of one part at the next position of their group.
function place_stored_per_group!(
    buffer::AbstractVector,
    next_position_per_group::AbstractVector{<:Integer},
    row_index_per_stored::AbstractVector{<:Integer},
    value_per_stored::AbstractVector,
    group_index_per_row::AbstractVector{<:Integer},
)::Nothing
    @inbounds for (row_index, value) in zip(row_index_per_stored, value_per_stored)
        group_index = group_index_per_row[row_index]
        if group_index > 0
            buffer[next_position_per_group[group_index]] = value
            next_position_per_group[group_index] += 1
        end
    end
    return nothing
end

# Update the state of each group with the stored values of one column. If any state overflows, set `did_overflow`.
function reduce_column_per_group!(
    operation::ReductionOperation,
    state_per_group::AbstractVector,
    n_seen_per_group::AbstractVector{<:Integer},
    row_index_per_stored::AbstractVector{<:Integer},
    value_per_stored::AbstractVector,
    group_index_per_row::AbstractVector{<:Integer},
    did_overflow::Atomic{Bool},
)::Nothing
    did_column_overflow = false
    @inbounds for (row_index, value) in zip(row_index_per_stored, value_per_stored)
        group_index = group_index_per_row[row_index]
        if group_index > 0
            state = state_per_group[group_index]
            new_state = update_reduction_state(operation, state, value)
            did_column_overflow |= is_reduction_state_overflow(operation, state, new_state)
            state_per_group[group_index] = new_state
            n_seen_per_group[group_index] += 1
        end
    end
    if did_column_overflow
        did_overflow[] = true
    end
    return nothing
end

# Raise an error if `did_overflow` says a state of the reduction `operation` overflowed its `state_type`.
function require_no_overflow(operation::ReductionOperation, did_overflow::Atomic{Bool}, state_type::Type)::Nothing
    if did_overflow[]
        error("the reduction operation: $(typeof(operation))\noverflows the state type: $(state_type)")
    end
    return nothing
end

# Whether the reduction `operation` can reduce the column-major `matrix` per group one column at a time (see
# `compute_grouped_reduction` and `compute_grouped_columns_reduction!`).
function is_column_streamable(operation::ReductionOperation, matrix::AbstractMatrix)::Bool
    return major_axis(matrix) == Columns && (
        (eltype(matrix) <: StorageReal && supports_grouped_reduction(operation)) ||
        supports_buffer_reduction(operation)
    )
end

# Reduce the columns of each group of a column-major `matrix` into the `output`, which has one row per row of the
# `matrix` and one column per group. Each group is a non-empty vector of column indices. The groups are reduced in
# parallel, and each one reads its columns once, keeping a state (or a buffer of values) per row.
function compute_grouped_columns_reduction!(
    output::AbstractMatrix,
    operation::ReductionOperation,
    matrix::StorageMatrix,
    column_indices_per_group::AbstractVector{<:AbstractVector{<:Integer}},
)::Nothing
    @assert supports_grouped_reduction(operation) || supports_buffer_reduction(operation)
    @assert require_major_axis(matrix) == Columns
    @assert size(output) == (size(matrix, 1), length(column_indices_per_group))
    @assert all(!isempty(column_indices) for column_indices in column_indices_per_group)

    # The groups read their columns out of order. The readers prefetch the columns of the groups in storage order, and a
    # read waits for the prefetch to reach its column.
    weight_per_group = n_values_per_group_of_columns(matrix, column_indices_per_group)
    with_column_reader_per_worker(
        matrix;
        n_positions = length(column_indices_per_group),
        columns = columns_read_by_groups(size(matrix, 2), column_indices_per_group),
    ) do column_reader_per_worker
        with_result_type_check(operation, eltype(output)) do
            if supports_grouped_reduction(operation)
                compute_streamed_grouped_columns_reduction!(
                    output,
                    operation,
                    eltype(matrix),
                    column_reader_per_worker,
                    column_indices_per_group,
                    weight_per_group,
                )
            else
                compute_buffered_grouped_columns_reduction!(
                    output,
                    operation,
                    buffer_reduction_eltype(operation, eltype(matrix)),
                    column_reader_per_worker,
                    column_indices_per_group,
                    weight_per_group,
                )
            end
            return nothing
        end
        return nothing
    end
    return nothing
end

# The sorted indices of the columns some group reads, or `nothing` if the groups read all of the `n_columns`.
function columns_read_by_groups(
    n_columns::Integer,
    column_indices_per_group::AbstractVector{<:AbstractVector{<:Integer}},
)::Maybe{Vector{Int}}
    is_read_per_column = falses(n_columns)
    for column_indices in column_indices_per_group
        is_read_per_column[column_indices] .= true
    end
    if all(is_read_per_column)
        return nothing
    else
        return findall(is_read_per_column)
    end
end

# The number of values the columns of each group hold: the stored ones for a sparse `matrix`, all of them otherwise.
function n_values_per_group_of_columns(
    matrix::StorageMatrix,
    column_indices_per_group::AbstractVector{<:AbstractVector{<:Integer}},
)::Vector{Int}
    canonical_matrix = canonical_array(matrix)
    if canonical_matrix isa SparseArrays.AbstractSparseMatrixCSC
        column_pointers = SparseArrays.getcolptr(canonical_matrix)
        return Int[
            sum(
                Int(column_pointers[column_index + 1] - column_pointers[column_index]) for
                column_index in column_indices
            ) for column_indices in column_indices_per_group
        ]
    else
        return Int[length(column_indices) * size(matrix, 1) for column_indices in column_indices_per_group]
    end
end

# Reduce the columns of each group into the `output` by updating a state per row with each value of each column.
function compute_streamed_grouped_columns_reduction!(
    output::AbstractMatrix,
    operation::ReductionOperation,
    input_eltype::Type{T},
    column_reader_per_worker::AbstractVector{<:ColumnReader},
    column_indices_per_group::AbstractVector{<:AbstractVector{<:Integer}},
    weight_per_group::AbstractVector{<:Integer},
)::Nothing where {T}
    n_rows = size(output, 1)
    n_groups = length(column_indices_per_group)
    empty_state = empty_entry_reduction_state(operation, input_eltype)
    n_workers = max_worker_id(n_groups)
    state_per_row_per_worker = undef_vectors_per_worker(typeof(empty_state), n_rows, n_workers)
    n_seen_per_row_per_worker = Vector{Int}[Vector{Int}(undef, n_rows) for _ in 1:n_workers]
    did_overflow = Atomic{Bool}(false)

    parallel_loop_wo_rng(
        1:n_groups;
        name = "compute_grouped_columns_reduction",
        weights = weight_per_group,
        progress = DebugProgress(sum(weight_per_group); group = :daf_loops, desc = "compute_grouped_columns_reduction"),
    ) do group_index
        worker_id = current_worker_id(group_index, n_groups)
        column_reader = column_reader_per_worker[worker_id]
        state_per_row = state_per_row_per_worker[worker_id]
        n_seen_per_row = n_seen_per_row_per_worker[worker_id]
        state_per_row .= Ref(empty_state)
        n_seen_per_row .= 0
        column_indices = column_indices_per_group[group_index]
        for column_index in column_indices
            row_index_per_stored, value_per_stored = stored_entries_of_column(read_column(column_reader, column_index))
            reduce_column_per_group!(
                operation,
                state_per_row,
                n_seen_per_row,
                row_index_per_stored,
                value_per_stored,
                1:n_rows,
                did_overflow,
            )
        end
        for row_index in 1:n_rows
            output[row_index, group_index] = final_reduction_value(
                operation,
                state_per_row[row_index],
                n_seen_per_row[row_index],
                length(column_indices),
            )
        end
        return nothing
    end

    require_no_overflow(operation, did_overflow, typeof(empty_state))
    return nothing
end

# Reduce the columns of each group into the `output` by collecting the stored values of its columns, placing the values
# of each row together in a buffer, then reducing each row's slice of it, together with its implicit zeros.
function compute_buffered_grouped_columns_reduction!(
    output::AbstractMatrix,
    operation::ReductionOperation,
    buffer_eltype::Type{T},
    column_reader_per_worker::AbstractVector{<:ColumnReader},
    column_indices_per_group::AbstractVector{<:AbstractVector{<:Integer}},
    weight_per_group::AbstractVector{<:Integer},
)::Nothing where {T}
    n_rows = size(output, 1)
    n_groups = length(column_indices_per_group)
    n_workers = max_worker_id(n_groups)
    row_index_per_collected_per_worker = Vector{Int}[Int[] for _ in 1:n_workers]
    value_per_collected_per_worker = undef_vectors_per_worker(buffer_eltype, 0, n_workers)
    buffer_per_worker = undef_vectors_per_worker(buffer_eltype, 0, n_workers)
    n_stored_per_row_per_worker = Vector{Int}[Vector{Int}(undef, n_rows) for _ in 1:n_workers]
    next_position_per_row_per_worker = Vector{Int}[Vector{Int}(undef, n_rows) for _ in 1:n_workers]

    parallel_loop_wo_rng(
        1:n_groups;
        name = "compute_grouped_columns_reduction",
        weights = weight_per_group,
        progress = DebugProgress(sum(weight_per_group); group = :daf_loops, desc = "compute_grouped_columns_reduction"),
    ) do group_index
        worker_id = current_worker_id(group_index, n_groups)
        column_reader = column_reader_per_worker[worker_id]
        row_index_per_collected = row_index_per_collected_per_worker[worker_id]
        value_per_collected = value_per_collected_per_worker[worker_id]
        buffer = buffer_per_worker[worker_id]
        n_stored_per_row = n_stored_per_row_per_worker[worker_id]
        next_position_per_row = next_position_per_row_per_worker[worker_id]

        empty!(row_index_per_collected)
        empty!(value_per_collected)
        column_indices = column_indices_per_group[group_index]
        for column_index in column_indices
            row_index_per_stored, value_per_stored = stored_entries_of_column(read_column(column_reader, column_index))
            append!(row_index_per_collected, row_index_per_stored)
            append!(value_per_collected, value_per_stored)
        end

        resize!(buffer, length(value_per_collected))
        place_values_per_group!(
            buffer,
            n_stored_per_row,
            next_position_per_row,
            (row_index_per_collected,),
            (value_per_collected,),
            1:n_rows,
        )
        for row_index in 1:n_rows
            n_stored = n_stored_per_row[row_index]
            last_position = next_position_per_row[row_index] - 1
            output[row_index, group_index] = reduce_buffer!(
                operation,
                view(buffer, (last_position - n_stored + 1):last_position),
                length(column_indices) - n_stored,
            )
        end
        return nothing
    end

    return nothing
end

# Reduce all the columns of a column-major `matrix` into one value per row. Each column is read once. Its values update
# a state per row, or are collected in a list per row.
function compute_columns_reduction(operation::ReductionOperation, matrix::StorageMatrix)::Vector
    @assert supports_grouped_reduction(operation) || supports_buffer_reduction(operation)
    @assert require_major_axis(matrix) == Columns
    @assert size(matrix, 2) > 0

    output = Vector{reduction_result_type(operation, eltype(matrix))}(undef, size(matrix, 1))
    with_result_type_check(operation, eltype(output)) do
        if supports_grouped_reduction(operation) && supports_any_merge_order(operation, eltype(matrix))
            compute_unordered_columns_reduction!(output, operation, matrix, eltype(matrix))
        elseif supports_grouped_reduction(operation)
            compute_streamed_columns_reduction!(output, operation, matrix, eltype(matrix))
        else
            compute_buffered_columns_reduction!(
                output,
                operation,
                matrix,
                buffer_reduction_eltype(operation, eltype(matrix)),
            )
        end
        return nothing
    end
    return output
end

# Reduce all the columns of the `matrix` into the `output` by updating a state per row with each value of each column.
# This uses `parallel_reduce_columns`, so the result doesn't depend on the number of threads.
function compute_streamed_columns_reduction!(
    output::AbstractVector,
    operation::ReductionOperation,
    matrix::StorageMatrix,
    input_eltype::Type{T},
)::Nothing where {T}
    n_rows, n_columns = size(matrix)
    empty_state = empty_entry_reduction_state(operation, input_eltype)
    did_overflow = Atomic{Bool}(false)

    state_per_row, n_seen_per_row = parallel_reduce_columns(
        (row_states, other_row_states, row_indices) ->
            merged_row_states!(operation, row_states, other_row_states, row_indices, did_overflow),
        matrix;
        new_state = () -> (fill(empty_state, n_rows), zeros(Int, n_rows)),
        reset_state = row_states -> (fill!(row_states[1], empty_state), fill!(row_states[2], 0)),
        state_length = n_rows,
        name = "compute_columns_reduction",
        progress = DebugProgress(n_columns; group = :daf_loops, desc = "compute_columns_reduction"),
    ) do row_states, _, column
        row_index_per_stored, value_per_stored = stored_entries_of_column(column)
        leaf_state_per_row, leaf_n_seen_per_row = row_states
        reduce_column_per_group!(
            operation,
            leaf_state_per_row,
            leaf_n_seen_per_row,
            row_index_per_stored,
            value_per_stored,
            1:n_rows,
            did_overflow,
        )
        return row_states
    end
    require_no_overflow(operation, did_overflow, typeof(empty_state))

    parallel_foreach_block(n_rows, "compute_columns_reduction") do row_indices
        for row_index in row_indices
            output[row_index] =
                final_reduction_value(operation, state_per_row[row_index], n_seen_per_row[row_index], n_columns)
        end
        return nothing
    end

    return nothing
end

# Merge the `row_indices` of the `other_row_states` into the `row_states` (the state and the number of seen values of
# each row), and return them. If any state overflows, set `did_overflow`.
function merged_row_states!(
    operation::ReductionOperation,
    row_states::Tuple{AbstractVector, AbstractVector{Int}},
    other_row_states::Tuple{AbstractVector, AbstractVector{Int}},
    row_indices::AbstractRange{<:Integer},
    did_overflow::Atomic{Bool},
)::Tuple{AbstractVector, AbstractVector{Int}}
    state_per_row, n_seen_per_row = row_states
    other_state_per_row, other_n_seen_per_row = other_row_states
    did_rows_overflow = false
    for row_index in row_indices
        state = state_per_row[row_index]
        new_state = merge_reduction_states(operation, state, other_state_per_row[row_index])
        did_rows_overflow |= is_reduction_state_overflow(operation, state, new_state)
        state_per_row[row_index] = new_state
        n_seen_per_row[row_index] += other_n_seen_per_row[row_index]
    end
    if did_rows_overflow
        did_overflow[] = true  # UNTESTED
    end
    return row_states
end

# The number of bytes in a cache line, for padding the states of each worker.
const CACHE_LINE_BYTES = 64

# Reduce all the columns of the `matrix` into the `output`, for an `operation` whose states may be merged in any order.
# Each worker updates a state per row with the values of the columns it reads. The states of each row are then merged
# across the workers, in parallel over blocks of rows. The states of each worker fill whole cache lines, and so does
# each block.
function compute_unordered_columns_reduction!(
    output::AbstractVector,
    operation::ReductionOperation,
    matrix::StorageMatrix,
    input_eltype::Type{T},
)::Nothing where {T}
    n_rows, n_columns = size(matrix)
    empty_state = empty_entry_reduction_state(operation, input_eltype)
    n_workers = max(1, max_worker_id(n_columns))
    n_line_rows = n_rows_per_cache_line(typeof(empty_state))
    n_padded_rows = cld(n_rows, n_line_rows) * n_line_rows
    state_per_row_per_worker = filled_vectors_per_worker(empty_state, n_padded_rows, n_workers)
    n_seen_per_row_per_worker = filled_vectors_per_worker(0, n_padded_rows, n_workers)
    did_overflow = Atomic{Bool}(false)

    parallel_foreach_column_wo_rng(
        matrix;
        name = "compute_columns_reduction",
        progress = DebugProgress(n_columns; group = :daf_loops, desc = "compute_columns_reduction"),
    ) do position, _, column
        worker_id = current_worker_id(position, n_columns)
        row_index_per_stored, value_per_stored = stored_entries_of_column(column)
        reduce_column_per_group!(
            operation,
            state_per_row_per_worker[worker_id],
            n_seen_per_row_per_worker[worker_id],
            row_index_per_stored,
            value_per_stored,
            1:n_rows,
            did_overflow,
        )
        return nothing
    end

    parallel_foreach_block(n_rows, "compute_columns_reduction"; block_multiple = n_line_rows) do row_indices
        did_rows_overflow = false
        for row_index in row_indices
            state = state_per_row_per_worker[1][row_index]
            n_seen = n_seen_per_row_per_worker[1][row_index]
            for worker_id in 2:n_workers
                new_state = merge_reduction_states(operation, state, state_per_row_per_worker[worker_id][row_index])
                did_rows_overflow |= is_reduction_state_overflow(operation, state, new_state)
                state = new_state
                n_seen += n_seen_per_row_per_worker[worker_id][row_index]
            end
            output[row_index] = final_reduction_value(operation, state, n_seen, n_columns)
        end
        if did_rows_overflow
            did_overflow[] = true
        end
        return nothing
    end

    require_no_overflow(operation, did_overflow, typeof(empty_state))
    return nothing
end

# The number of rows of a cache line, both of `S` states and of `Int` counts.
function n_rows_per_cache_line(::Type{S})::Int where {S}
    return lcm(div(CACHE_LINE_BYTES, gcd(CACHE_LINE_BYTES, sizeof(S))), div(CACHE_LINE_BYTES, sizeof(Int)))
end

# Reduce all the columns of the `matrix` into the `output` by collecting the stored values of the columns each worker
# read, placing the values of each row together in a buffer, then reducing each row's slice of it, together with its
# implicit zeros.
function compute_buffered_columns_reduction!(
    output::AbstractVector,
    operation::ReductionOperation,
    matrix::StorageMatrix,
    ::Type{T},
)::Nothing where {T}
    n_rows, n_columns = size(matrix)
    n_workers = max(1, max_worker_id(n_columns))
    row_index_per_collected_per_worker = Vector{Int}[Int[] for _ in 1:n_workers]
    value_per_collected_per_worker = Vector{T}[Vector{T}() for _ in 1:n_workers]

    parallel_foreach_column_wo_rng(
        matrix;
        name = "compute_columns_reduction",
        progress = DebugProgress(n_columns; group = :daf_loops, desc = "compute_columns_reduction"),
    ) do position, _, column
        worker_id = current_worker_id(position, n_columns)
        row_index_per_stored, value_per_stored = stored_entries_of_column(column)
        append!(row_index_per_collected_per_worker[worker_id], row_index_per_stored)
        append!(value_per_collected_per_worker[worker_id], value_per_stored)
        return nothing
    end

    buffer = Vector{T}(undef, sum(length, value_per_collected_per_worker))
    n_stored_per_row = Vector{Int}(undef, n_rows)
    next_position_per_row = Vector{Int}(undef, n_rows)
    place_values_per_group!(
        buffer,
        n_stored_per_row,
        next_position_per_row,
        row_index_per_collected_per_worker,
        value_per_collected_per_worker,
        1:n_rows,
    )
    empty!(row_index_per_collected_per_worker)
    empty!(value_per_collected_per_worker)

    parallel_foreach_block(n_rows, "compute_columns_reduction") do row_indices
        for row_index in row_indices
            n_stored = n_stored_per_row[row_index]
            last_position = next_position_per_row[row_index] - 1
            output[row_index] = reduce_buffer!(
                operation,
                view(buffer, (last_position - n_stored + 1):last_position),
                n_columns - n_stored,
            )
        end
        return nothing
    end

    return nothing
end

# Run `visit(indices)` in parallel for blocks of `1:n`, a few per thread. The size of a block is a multiple of the
# `block_multiple`.
function parallel_foreach_block(visit::Function, n::Integer, name::AbstractString; block_multiple::Integer = 1)::Nothing
    block_size = cld(max(1, cld(n, 4 * nthreads())), block_multiple) * block_multiple
    indices_per_block = collect(Iterators.partition(1:n, block_size))
    parallel_loop_wo_rng(1:length(indices_per_block); name) do block_index
        visit(indices_per_block[block_index])
        return nothing
    end
    return nothing
end

# Reduce all the values of a column-major `matrix` into one value. Each column is read once, and its values are added to
# a state. An `operation` whose states may be merged in any order keeps a state per worker. Otherwise, this uses
# `parallel_reduce_columns`, so the result doesn't depend on the number of threads.
function compute_streamed_matrix_reduction(operation::ReductionOperation, matrix::StorageMatrix)::StorageReal
    @assert supports_grouped_reduction(operation)
    @assert require_major_axis(matrix) == Columns
    if supports_any_merge_order(operation, eltype(matrix))
        return compute_unordered_matrix_reduction(operation, matrix, eltype(matrix))
    else
        return compute_streamed_matrix_reduction(operation, matrix, eltype(matrix))
    end
end

# Reduce all the values of the `matrix` into one value, for an `operation` whose states may be merged in any order.
# Each worker updates its own state with the values of the columns it reads, and these are merged at the end. The state
# of each worker is in the first row of its own cache line.
function compute_unordered_matrix_reduction(
    operation::ReductionOperation,
    matrix::StorageMatrix,
    input_eltype::Type{T},
)::StorageReal where {T}
    n_columns = size(matrix, 2)
    empty_state = empty_reduction_state(operation, input_eltype)
    n_workers = max(1, max_worker_id(n_columns))
    n_line_rows = n_rows_per_cache_line(typeof(empty_state))
    state_per_line_per_worker = fill(empty_state, n_line_rows, n_workers)
    n_seen_per_line_per_worker = zeros(Int, n_line_rows, n_workers)

    parallel_foreach_column_wo_rng(
        matrix;
        name = "compute_matrix_reduction",
        progress = DebugProgress(n_columns; group = :daf_loops, desc = "compute_matrix_reduction"),
    ) do position, _, column
        worker_id = current_worker_id(position, n_columns)
        _, value_per_stored = stored_entries_of_column(column)
        state_per_line_per_worker[1, worker_id] =
            updated_reduction_state(operation, state_per_line_per_worker[1, worker_id], value_per_stored)
        n_seen_per_line_per_worker[1, worker_id] += length(value_per_stored)
        return nothing
    end

    state = state_per_line_per_worker[1, 1]
    n_seen = n_seen_per_line_per_worker[1, 1]
    for worker_id in 2:n_workers
        state = merge_reduction_states(operation, state, state_per_line_per_worker[1, worker_id])
        n_seen += n_seen_per_line_per_worker[1, worker_id]
    end
    return final_reduction_value(operation, state, n_seen, length(matrix))
end

function compute_streamed_matrix_reduction(
    operation::ReductionOperation,
    matrix::StorageMatrix,
    input_eltype::Type{T},
)::StorageReal where {T}
    state, n_seen = reduced_matrix_state(operation, matrix, empty_reduction_state(operation, input_eltype))
    return final_reduction_value(operation, state, n_seen, length(matrix))
end

# The state of the reduction `operation` of all the values of the `matrix`, starting from the `empty_state`, and the
# number of stored values it saw. Taking the `empty_state` as an argument gives the states of the parallel reduction its
# concrete type.
function reduced_matrix_state(
    operation::ReductionOperation,
    matrix::StorageMatrix,
    empty_state::S,
)::Tuple{Any, Int} where {S}
    n_columns = size(matrix, 2)
    return parallel_reduce_columns(  # NOJET
        ((leaf_state, leaf_n_seen), (other_state, other_n_seen), _) ->
            (merge_reduction_states(operation, leaf_state, other_state), leaf_n_seen + other_n_seen),
        matrix;
        new_state = () -> (empty_state, 0),
        name = "compute_matrix_reduction",
        progress = DebugProgress(n_columns; group = :daf_loops, desc = "compute_matrix_reduction"),
    ) do (leaf_state, leaf_n_seen), _, column
        _, value_per_stored = stored_entries_of_column(column)
        return (
            updated_reduction_state(operation, leaf_state, value_per_stored),
            leaf_n_seen + length(value_per_stored),
        )
    end
end

# Reduce all the values of a column-major `matrix` into one value. Each column is read once, and its stored values are
# collected by the worker that read it. All the values are then reduced together, with the implicit zeros.
function compute_buffered_matrix_reduction(operation::ReductionOperation, matrix::StorageMatrix)::StorageScalar
    @assert supports_buffer_reduction(operation)
    @assert require_major_axis(matrix) == Columns
    return compute_buffered_matrix_reduction(operation, matrix, buffer_reduction_eltype(operation, eltype(matrix)))
end

function compute_buffered_matrix_reduction(
    operation::ReductionOperation,
    matrix::StorageMatrix,
    ::Type{T},
)::StorageScalar where {T}
    n_columns = size(matrix, 2)
    value_per_collected_per_worker = Vector{T}[Vector{T}() for _ in 1:max(1, max_worker_id(n_columns))]

    parallel_foreach_column_wo_rng(
        matrix;
        name = "compute_matrix_reduction",
        progress = DebugProgress(n_columns; group = :daf_loops, desc = "compute_matrix_reduction"),
    ) do position, _, column
        _, value_per_stored = stored_entries_of_column(column)
        append!(value_per_collected_per_worker[current_worker_id(position, n_columns)], value_per_stored)
        return nothing
    end

    buffer = reduce(vcat, value_per_collected_per_worker)
    return reduce_buffer!(operation, buffer, length(matrix) - length(buffer))
end

end # module
