"""
Enforce input and output contracts of computations using `Daf` data.
"""
module Contracts

export AxisSpecification
export Contract
export ContractAxes
export ContractAxis
export ContractData
export ContractExpectation
export contractor
export CreatedOutput
export DAF_ENFORCE_CONTRACTS
export DataSpecification
export GuaranteedOutput
export optional_contract
export OptionalInput
export OptionalOutput
export renamed_contract
export RequiredInput
export verify_input
export verify_output

using ..Formats
using ..Keys
using ..Queries
using ..Readers
using ..StorageTypes
using ..Views
using DocStringExtensions
using ExprTools
using NamedArrays
using SparseArrays
using TanayLabUtilities

import ..Formats.CacheKey
import ..Formats.CachedAxis
import ..Formats.CachedData
import ..Formats.CachedNames
import ..Formats.CachedQuery
import ..Formats.FormatReader

import Base.get_bool_env

"""
Whether to enforce contracts. By defaults, contracts are *not* enforced, as this imposes a run-time overhead on
computational pipelines. You can set this manually to `true`, or set the environment variable `DAF_ENFORCE_CONTRACTS` to
a "truthy" value.
"""
DAF_ENFORCE_CONTRACTS::Bool = false

function __init__()::Nothing
    global DAF_ENFORCE_CONTRACTS
    DAF_ENFORCE_CONTRACTS = get_bool_env("DAF_ENFORCE_CONTRACTS", false; throw = true)
    if DAF_ENFORCE_CONTRACTS
        @info "Will enforce Daf contracts" _group = :daf_env
    end
    return nothing
end

"""
The expectation from a specific property for a computation on `Daf` data.

Input data:

`RequiredInput` - data that must exist in the data when invoking the computation, will be used as input.

`OptionalInput` - data that, if existing in the data when invoking the computation, will be used as an input.

Output data:

`CreatedOutput` - data that is always created by the computation.

`GuaranteedOutput` - data that will be created by the computation unless it already exists.

`OptionalOutput` - data that may be created when the computation is done, depending on some condition, which may include
the existence of optional input and/or the value of parameters to the computation, and/or the content of the data.
"""
@enum ContractExpectation RequiredInput OptionalInput CreatedOutput GuaranteedOutput OptionalOutput

"""
The specification of an axis in a [`Contract`](@ref), which is the [`ContractExpectation`](@ref) for enforcement and a
string description for the generated documentation.
"""
const AxisSpecification = Tuple{ContractExpectation, AbstractString}

"""
A pair where the key is the axis name and the value is a tuple of the [`ContractExpectation`](@ref) and a description of
the axis (for documentation). We also allow specifying a tuple instead of a pairs to make it easy to invoke the API from
other languages such as Python which do not have the concept of a `Pair`.
"""
const ContractAxis = Union{Pair{<:AxisKey, <:AxisSpecification}, Tuple{AxisKey, AxisSpecification}}

"""
Specify all the axes for a contract. This can be specified as a vector or a named tuple. We would have liked to specify
this as `AbstractVector{<:ContractAxis}` but Julia in its infinite wisdom considers `["a" => "b", ("c", "d")]` to be a
`Vector{Any}`, which would require literals to be annotated with the type.
"""
const ContractAxes = Union{AbstractVector, NamedTuple}

"""
The specification of some property in a [`Contract`](@ref), which is the [`ContractExpectation`](@ref) and the type for
enforcement, and a string description for the generated documentation.
"""
const DataSpecification = Tuple{ContractExpectation, Type, AbstractString}

"""
A vector of pairs where the key is a [`DataKey`](@ref) identifying some data property, and the value is a tuple of the
[`ContractExpectation`](@ref), the expected data type, and a description (for documentation). We also allow specifying a
tuple instead of a pairs to make it easy to invoke the API from other languages such as Python which do not have the
concept of a `Pair`.
"""
const ContractDatum = Union{Pair{<:DataKey, <:DataSpecification}, Tuple{DataKey, DataSpecification}}

"""
Specify all the data for a contract. This can be specified as a vector or a named tuple. We would have liked to specify
this as `AbstractVector{<:ContractDatum}` but Julia in its infinite wisdom considers `["a" => "b", ("c", "d") => "e"]`
to be a `Vector{Any}`, which would require literals to be annotated with the type.
"""
const ContractData = Union{AbstractVector, NamedTuple}

"""
    @kwdef struct Contract
        name::Maybe{AbstractString} = nothing
        link::Union{Nothing, Symbol, Module} = :local
        is_relaxed::Bool = false
        axes::Maybe{ContractAxes} = nothing
        data::Maybe{ContractData} = nothing
    end

The contract of a computational tool, specifing the `axes` and and `data`. If `is_relaxed`, this allows for additional
inputs and/or outputs; this is typically used when the computation has query parameters, which may need to access such
additional data, or when the computation generates a variable set of data.

If `name` is specified, then the parameter for the daf repository should be so named. Otherwise, the parameter should
be the first unnamed parameter (there can be only one such unnamed parameter per function).

The `link` says which package the `@ref` links in the descriptions of the entries point into, since a description is
shown by every package which uses the entry, and a `@ref` only resolves in the package documenting what it refers to.
By default (`:local`) the links are left as they are, which is what a package using its own entries wants. Specify the
`Module` of another package to convert them to `@extref` links into its documentation, which requires that package's
inventory to be given to `DocumenterInterLinks` when building the documentation. Specify `nothing` to drop the links
and leave just the name of what they referred to.

!!! note

    A package can't specify itself as the `link`, since its name is not bound inside the sub-modules its computations
    are typically defined in. It doesn't need to: `:local` is exactly that.

!!! note

    When a function calls several functions in a row, you can compute its contract by using [`function_contract`](@ref
    DataAxesFormats.Computations.function_contract) on them and then combining the results in their invocation order
    using `|>`. The combined contract lists the entries in the order they first appear. An output of a function may be
    a `GuaranteedOutput` of a later one, which then finds it already exists. If a function is only called under some
    condition, pass its contract through [`optional_contract`](@ref) before combining it. The combined contract joins
    the names of the combined contracts. If the function names its `Daf` parameter differently, pass the result through
    [`renamed_contract`](@ref).
"""
@kwdef struct Contract
    name::Maybe{AbstractString} = nothing
    link::Union{Nothing, Symbol, Module} = :local
    is_relaxed::Bool = false
    axes::Maybe{ContractAxes} = nothing
    data::Maybe{ContractData} = nothing

    function Contract(name, link, is_relaxed, axes, data)
        @assert link isa Module || link === nothing || link === :local "invalid Contract link: $(link)"
        return new(name, link, is_relaxed, named_tuple_as_pairs(axes), named_tuple_as_pairs(data))
    end
end

# Render the links of a contract entry's description according to the package the documentation is being built for. A
# description is data, so the same text is shown by every package using the entry; a `@ref` in it only resolves in the
# package documenting the target, which is what `link` says.
function linked(description::AbstractString, link::Union{Nothing, Symbol, Module}, in_module::Module)::AbstractString
    if link === :local || (link isa Module && Base.moduleroot(in_module) === link)
        return description
    elseif link === nothing
        return replace(description, LINK_PATTERN => s"`\1`")
    else
        return replace(description, LINK_PATTERN => matched -> external_link(link, matched))
    end
end

# A `@ref` link in a description, whose text is the name of whatever it refers to.
const LINK_PATTERN = r"\[`([^`]*)`\]\(@ref[^)]*\)"

# The same link, into the documentation of another package. A `@ref` names what it refers to the way the package
# writing it sees it, which is the bare name; the inventory an `@extref` is resolved against holds the full path, so
# the name is looked up in that package to qualify it.
function external_link(link::Module, matched::AbstractString)::AbstractString
    name = match(LINK_PATTERN, matched)[1]
    symbol = Symbol(name)
    if isdefined(link, symbol)
        full_name = "$(join(fullname(parentmodule(getfield(link, symbol))), ".")).$(name)"
    else
        full_name = name  # UNTESTED
    end
    return "[`$(name)`](@extref $(nameof(link)) $(full_name))"
end

function contract_documentation(contract::Contract, buffer::IOBuffer, in_module::Module)::Nothing
    if contract.axes !== nothing
        for (axis_key, axis_specification) in contract.axes
            @assert axis_key isa AxisKey "invalid AxisKey: $(axis_key)"
            @assert axis_specification isa AxisSpecification "invalid AxisSpecification: $(axis_specification)"
        end
    end

    if contract.data !== nothing
        for (data_key, data_specification) in contract.data
            @assert data_key isa DataKey "invalid DataKey: $(data_key)"
            @assert data_specification isa DataSpecification "invalid DataSpecification: $(data_specification)"
        end
    end

    has_inputs = false
    has_inputs = scalar_documentation(contract, buffer, in_module; is_for_output = false, has_any = has_inputs)
    has_inputs = axes_documentation(contract, buffer, in_module; is_for_output = false, has_any = has_inputs)
    has_inputs = vectors_documentation(contract, buffer, in_module; is_for_output = false, has_any = has_inputs)
    has_inputs = matrices_documentation(contract, buffer, in_module; is_for_output = false, has_any = has_inputs)
    has_inputs = tensors_documentation(contract, buffer, in_module; is_for_output = false, has_any = has_inputs)

    if contract.is_relaxed
        direction_header(buffer; is_for_output = false, has_any = has_inputs)
        println(buffer)
        println(buffer, "Additional inputs may be used depending on the parameter(s).")
    end

    has_outputs = false
    has_outputs = scalar_documentation(contract, buffer, in_module; is_for_output = true, has_any = has_outputs)
    has_outputs = axes_documentation(contract, buffer, in_module; is_for_output = true, has_any = has_outputs)
    has_outputs = vectors_documentation(contract, buffer, in_module; is_for_output = true, has_any = has_outputs)
    has_outputs = matrices_documentation(contract, buffer, in_module; is_for_output = true, has_any = has_outputs)
    has_outputs = tensors_documentation(contract, buffer, in_module; is_for_output = true, has_any = has_outputs)

    if contract.is_relaxed
        direction_header(buffer; is_for_output = true, has_any = has_inputs)
        println(buffer)
        println(buffer, "Additional outputs may be created depending on the parameter(s).")
    end

    return nothing
end

function scalar_documentation(
    contract::Contract,
    buffer::IOBuffer,
    in_module::Module;
    is_for_output::Bool,
    has_any::Bool,
)::Bool
    if contract.data !== nothing
        is_first = true
        for (name, (expectation, data_type, description)) in contract.data
            if name isa ScalarKey && (
                (is_for_output && expectation in (CreatedOutput, OptionalOutput)) ||
                (!is_for_output && expectation in (RequiredInput, OptionalInput))
            )
                has_any = direction_header(buffer; is_for_output, has_any = has_any)
                if is_first
                    is_first = false
                    println(buffer)
                    println(buffer, "### Scalars")
                end
                println(buffer)
                println(
                    buffer,
                    "**$(name)**::$(data_type) ($(short(expectation))): " *
                    "$(dedent(linked(description, contract.link, in_module)))",
                )
            end
        end
    end

    return has_any
end

function axes_documentation(
    contract::Contract,
    buffer::IOBuffer,
    in_module::Module;
    is_for_output::Bool,
    has_any::Bool,
)::Bool
    if contract.axes !== nothing
        is_first = true
        for (name, (expectation, description)) in contract.axes
            if (is_for_output && expectation in (CreatedOutput, OptionalOutput)) ||
               (!is_for_output && expectation in (RequiredInput, OptionalInput))
                has_any = direction_header(buffer; is_for_output, has_any = has_any)
                if is_first
                    is_first = false
                    println(buffer)
                    println(buffer, "### Axes")
                end
                println(buffer)
                println(
                    buffer,
                    "**$(name)** ($(short(expectation))): $(dedent(linked(description, contract.link, in_module)))",
                )
            end
        end
    end

    return has_any
end

function vectors_documentation(
    contract::Contract,
    buffer::IOBuffer,
    in_module::Module;
    is_for_output::Bool,
    has_any::Bool,
)::Bool
    if contract.data !== nothing
        is_first = true
        for (key, (expectation, data_type, description)) in contract.data
            if key isa VectorKey
                axis_name, name = key
                if (is_for_output && expectation in (CreatedOutput, OptionalOutput)) ||
                   (!is_for_output && expectation in (RequiredInput, OptionalInput))
                    has_any = direction_header(buffer; is_for_output, has_any = has_any)
                    if is_first
                        is_first = false
                        println(buffer)
                        println(buffer, "### Vectors")
                    end
                    println(buffer)
                    println(
                        buffer,
                        "**$(axis_name) @ $(name)**::$(data_type) ($(short(expectation))): " *
                        "$(dedent(linked(description, contract.link, in_module)))",
                    )
                end
            end
        end
    end

    return has_any
end

function matrices_documentation(
    contract::Contract,
    buffer::IOBuffer,
    in_module::Module;
    is_for_output::Bool,
    has_any::Bool,
)::Bool
    if contract.data !== nothing
        is_first = true
        for (key, (expectation, data_type, description)) in contract.data
            if key isa MatrixKey
                rows_axis_name, columns_axis_name, name = key
                if (is_for_output && expectation in (CreatedOutput, OptionalOutput)) ||
                   (!is_for_output && expectation in (RequiredInput, OptionalInput))
                    has_any = direction_header(buffer; is_for_output, has_any = has_any)
                    if is_first
                        is_first = false
                        println(buffer)
                        println(buffer, "### Matrices")
                    end
                    println(buffer)
                    println(
                        buffer,
                        "**$(rows_axis_name), $(columns_axis_name) @ $(name)**::$(data_type) " *
                        "($(short(expectation))): $(dedent(linked(description, contract.link, in_module)))",
                    )
                end
            end
        end
    end

    return has_any
end

function tensors_documentation(
    contract::Contract,
    buffer::IOBuffer,
    in_module::Module;
    is_for_output::Bool,
    has_any::Bool,
)::Bool
    if contract.data !== nothing
        is_first = true
        for (key, (expectation, data_type, description)) in contract.data
            if key isa TensorKey
                main_axis_name, rows_axis_name, columns_axis_name, name = key
                if (is_for_output && expectation in (CreatedOutput, OptionalOutput)) ||
                   (!is_for_output && expectation in (RequiredInput, OptionalInput))
                    has_any = direction_header(buffer; is_for_output, has_any = has_any)
                    if is_first
                        is_first = false
                        println(buffer)
                        println(buffer, "### Tensors")
                    end
                    println(buffer)
                    println(
                        buffer,
                        "**$(main_axis_name); $(rows_axis_name), $(columns_axis_name) @ $(name)**::$(data_type) " *
                        "($(short(expectation))): $(dedent(linked(description, contract.link, in_module)))",
                    )
                end
            end
        end
    end

    return has_any
end

function direction_header(buffer::IOBuffer; is_for_output::Bool, has_any::Bool)::Bool
    if !has_any
        if is_for_output
            println(buffer)
            println(buffer, "## Outputs")
        else
            println(buffer, "## Inputs")
        end
    end
    return true
end

function short(expectation::ContractExpectation)::String
    if expectation == RequiredInput
        return "required"
    elseif expectation == CreatedOutput
        return "created"
    elseif expectation == GuaranteedOutput
        return "guaranteed"
    elseif expectation in (OptionalInput, OptionalOutput)
        return "optional"
    else
        @assert false
    end
end

mutable struct Tracker
    expectation::ContractExpectation
    type::Maybe{Type{<:StorageScalarBase}}
    accessed::Bool
    main_axis::Maybe{String}
end

"""
    struct ContractDaf <: DafWriter ... end

A [`DafWriter`](@ref) wrapper which restricts access only to the properties listed in some [`Contract`](@ref). This also
tracks which properties are accessed, so when a computation is done, we can verify that all required inputs were
actually accessed. If they weren't, then they weren't really required (should have been marked as optional instead).

This isn't exported and isn't created manually; instead call [`contractor`](@ref), or, better yet, use the
`@computation` macro.

!!! note

    If the [`Contract`](@ref) specifies no outputs, then this becomes effectively a read-only `Daf` data set; however,
    to avoid code duplication, it is still a [`DafWriter`](@ref) rather than a [`DafReader`](@ref).
"""
struct ContractDaf <: DafWriter
    name::AbstractString
    internal::Formats.Internal
    computation::AbstractString
    is_relaxed::Bool
    axes::Dict{String, Tracker}
    data::Dict{DataKey, Tracker}
    daf::DafReader
    overwrite::Bool
end

"""
    contractor(
        computation::AbstractString,
        contract::Contract,
        daf::DafReader;
        name::Maybe{AbstractString} = nothing,
        overwrite::Bool = false,
    )::DafReader

Wrap a `daf` data set to enforce a `contract` for some `computation`, possibly allowing for `overwrite` of existing
outputs. If [`DAF_ENFORCE_CONTRACTS`](@ref) is not set, this just returns the original `daf`. If the `daf` is `nothing`
(an optional parameter which was not given), this returns `nothing`.

!!! note

    If the `contract` specifies any outputs, the `daf` needs to be a `DafWriter`.
"""
Base.@nospecializeinfer function contractor(
    computation::AbstractString,
    contract::Contract,
    @nospecialize(daf::DafReader);
    name::Maybe{AbstractString} = nothing,
    overwrite::Bool = false,
)::DafReader
    if DAF_ENFORCE_CONTRACTS
        return flame_timed("contractor") do
            base_name = name === nothing ? daf.name : split(name, '.')[end]
            contract_name = unique_name("$(base_name).for.$(split(computation, '.')[end])")
            axes = collect_axes(contract, contract_name)
            data = collect_data(computation, contract, contract_name, axes)
            expand_input_tensors(data, daf)
            return ContractDaf(
                contract_name,
                Formats.get_internal(daf),
                computation,
                contract.is_relaxed,
                axes,
                data,
                daf,
                overwrite,
            )
        end
    else
        return daf  # UNTESTED
    end
end

function contractor(
    ::AbstractString,
    ::Contract,
    ::Nothing;
    name::Maybe{AbstractString} = nothing,  # NOLINT
    overwrite::Bool = false,  # NOLINT
)::Nothing
    return nothing
end

function collect_axes(contract::Contract, name::AbstractString)::Dict{String, Tracker}
    axes = Dict{String, Tracker}()
    if contract.axes !== nothing
        for (axis_name, axis_specification) in contract.axes
            @assert axis_name isa AxisKey "invalid AxisKey: $(axis_name)\nfor the daf data: $(name)"
            @assert axis_specification isa AxisSpecification (
                "invalid AxisSpecification: $(axis_specification)\n" * "for the daf data: $(name)"
            )
            axes[axis_name] = Tracker(axis_specification[1], nothing, false, nothing)
        end
    end
    return axes
end

function collect_data(
    computation::AbstractString,
    contract::Contract,
    name::AbstractString,
    axes::Dict{String, Tracker},
)::Dict{DataKey, Tracker}
    data = Dict{DataKey, Tracker}()
    if contract.data !== nothing
        for (data_key, data_specification) in contract.data
            @assert data_key isa DataKey "invalid DataKey: $(data_key)\nfor the daf data: $(name)"
            @assert data_specification isa DataSpecification (
                "invalid DataSpecification: $(data_specification)\n" * "for the daf data: $(name)"
            )
            expectation = data_specification[1]
            type = data_specification[2]
            data[data_key] = Tracker(expectation, type, false, nothing)
            if data_key isa VectorKey
                ensure_axis(
                    computation,
                    name,
                    axes,
                    data_key[1],
                    expectation,
                    "for the $(expectation) vector: $(data_key[2])",
                )
            elseif data_key isa MatrixKey
                ensure_axis(
                    computation,
                    name,
                    axes,
                    data_key[1],
                    expectation,
                    """
                    for the rows of the $(expectation) matrix: $(data_key[3])
                    with the columns axis: $(data_key[2])
                    """,
                )
                ensure_axis(
                    computation,
                    name,
                    axes,
                    data_key[2],
                    expectation,
                    """
                    for the columns of the $(expectation) matrix: $(data_key[3])
                    with the rows axis: $(data_key[1])
                    """,
                )
            elseif data_key isa TensorKey
                ensure_axis(
                    computation,
                    name,
                    axes,
                    data_key[1],
                    expectation,
                    """
                    for the main of the $(expectation) tensor: $(data_key[4])
                    with the rows axis: $(data_key[2])
                    and the columns axis: $(data_key[3])
                    """,
                )
                ensure_axis(
                    computation,
                    name,
                    axes,
                    data_key[2],
                    expectation,
                    """
                    for the rows of the $(expectation) tensor: $(data_key[4])
                    with the main axis: $(data_key[1])
                    and the columns axis: $(data_key[3])
                    """,
                )
                ensure_axis(
                    computation,
                    name,
                    axes,
                    data_key[3],
                    expectation,
                    """
                    for the columns of the $(expectation) tensor: $(data_key[4])
                    with the main axis: $(data_key[1])
                    and the rows axis: $(data_key[2])
                    """,
                )
            else
                @assert data_key isa ScalarKey
            end
        end
    end
    return data
end

function ensure_axis(
    computation::AbstractString,
    name::AbstractString,
    axes::Dict{String, Tracker},
    axis::AbstractString,
    expectation::ContractExpectation,
    what_for::AbstractString,
)::Nothing
    tracker = get(axes, axis, nothing)
    if tracker === nothing
        error(
            "non-contract axis: $(axis)\n" *
            chomp(what_for) *
            "\nfor the computation: $(computation)\n" *
            "on the daf data: $(name)",
        )
    end

    if !is_compatible_axis_expectation(expectation, tracker.expectation)
        error(
            "incompatible $(tracker.expectation) axis: $(axis)\n" *
            chomp(what_for) *
            "\nfor the computation: $(computation)\n" *
            "on the daf data: $(name)",
        )
    end

    return nothing
end

function is_compatible_axis_expectation(
    data_expectation::ContractExpectation,
    axis_expectation::ContractExpectation,
)::Bool
    if data_expectation in (OptionalInput, OptionalOutput)
        return true
    elseif data_expectation == RequiredInput
        return axis_expectation == RequiredInput
    elseif data_expectation == CreatedOutput
        return axis_expectation in (RequiredInput, CreatedOutput, GuaranteedOutput)
    else
        @assert false
    end
end

Base.@nospecializeinfer function expand_input_tensors(
    data::Dict{DataKey, Tracker},
    @nospecialize(daf::DafReader),
)::Nothing
    tensors = Vector{Tuple{TensorKey, Tracker}}()
    for (data_key, tracker) in data
        if data_key isa TensorKey && has_axis(daf, data_key[1])
            push!(tensors, (data_key, tracker))
        end
    end
    for (tensor_key, tracker) in tensors
        (main_axis, rows_axis, columns_axis, matrix_name) = tensor_key
        tracker.main_axis = main_axis
        entries = axis_vector(daf, main_axis)
        for entry in entries
            data[(rows_axis, columns_axis, "$(entry)_$(matrix_name)")] = tracker
        end
        delete!(data, tensor_key)
    end
end

"""
    verify_input(contract_daf::ContractDaf)::Nothing
    verify_input(contract_daf::Maybe{DafReader})::Nothing

Verify the `contract_daf` data before a computation is invoked. This verifies that all the required data exists and is
of the appropriate type, and that if any of the optional data exists, it has the appropriate type. This is a no-op if
the `contract_daf` is just a `DafReader` (that is, if [`DAF_ENFORCE_CONTRACTS`](@ref) was not set), or if it is
`nothing` (an optional parameter which was not given).
"""
function verify_input(contract_daf::ContractDaf)::Nothing
    return flame_timed("verify_input") do
        return verify_contract(contract_daf; is_for_output = false)
    end
end
Base.@nospecializeinfer function verify_input(::Maybe{DafReader})::Nothing
    @nospecialize
    return nothing
end

"""
    verify_output(contract_daf::ContractDaf)::Nothing
    verify_output(contract_daf::Maybe{DafReader})::Nothing

Verify the `contract_daf` data when a computation is complete. This verifies that all the guaranteed output data exists
and is of the appropriate type, and that if any of the optional output data exists, it has the appropriate type. It also
verifies that all the required inputs were accessed by the computation. This is a no-op if the `contract_daf` is just a
`DafReader` (that is, if [`DAF_ENFORCE_CONTRACTS`](@ref) was not set), or if it is `nothing` (an optional parameter
which was not given).
"""
function verify_output(contract_daf::ContractDaf)::Nothing
    return flame_timed("verify_output") do
        return verify_contract(contract_daf; is_for_output = true)
    end
end
Base.@nospecializeinfer function verify_output(::Maybe{DafReader})::Nothing
    @nospecialize
    return nothing
end

function verify_contract(contract_daf::ContractDaf; is_for_output::Bool)::Nothing
    for (axis, tracker) in contract_daf.axes
        verify_axis_data(contract_daf, axis, tracker; is_for_output)
    end

    for (data_key, tracker) in contract_daf.data
        if data_key isa ScalarKey
            verify_scalar_data(contract_daf, data_key, tracker; is_for_output)
        elseif data_key isa VectorKey
            verify_vector_data(contract_daf, data_key..., tracker; is_for_output)
        elseif data_key isa MatrixKey
            verify_matrix_data(contract_daf, data_key..., tracker; is_for_output)
        else
            @assert data_key isa TensorKey
        end
    end

    if is_for_output
        for (data_key, tracker) in contract_daf.data
            if data_key isa ScalarKey
                verify_scalar_access(contract_daf, data_key, tracker)
            elseif data_key isa VectorKey
                verify_vector_access(contract_daf, data_key..., tracker)
            elseif data_key isa MatrixKey
                verify_matrix_access(contract_daf, data_key..., tracker)
            else
                @assert data_key isa TensorKey
            end
        end

        for (axis, tracker) in contract_daf.axes
            verify_axis_access(contract_daf, axis, tracker)
        end
    end
end

function verify_axis_data(
    contract_daf::ContractDaf,
    axis::AbstractString,
    tracker::Tracker;
    is_for_output::Bool,
)::Nothing
    if has_axis(contract_daf.daf, axis)
        if is_forbidden(tracker.expectation; is_for_output, overwrite = contract_daf.overwrite)
            error(chomp("""
                  pre-existing $(tracker.expectation) axis: $(axis)
                  for the computation: $(contract_daf.computation)
                  on the daf data: $(contract_daf.daf.name)
                  """))
        end
    else
        if is_mandatory(tracker.expectation; is_for_output)
            error(chomp("""
                  missing $(direction_name(; is_for_output)) axis: $(axis)
                  for the computation: $(contract_daf.computation)
                  on the daf data: $(contract_daf.daf.name)
                  """))
        end
    end
end

function verify_axis_access(contract_daf::ContractDaf, axis::AbstractString, tracker::Tracker)::Nothing
    if has_axis(contract_daf.daf, axis) && !tracker.accessed && tracker.expectation == RequiredInput
        error(chomp("""
              unused RequiredInput axis: $(axis)
              of the computation: $(contract_daf.computation)
              on the daf data: $(contract_daf.daf.name)
              """))
    end
end

function verify_scalar_data(
    contract_daf::ContractDaf,
    name::AbstractString,
    tracker::Tracker;
    is_for_output::Bool,
)::Nothing
    value = get_scalar(contract_daf.daf, name; default = nothing)
    if value === nothing
        if is_mandatory(tracker.expectation; is_for_output) && value === nothing
            error(chomp("""
                  missing $(direction_name(; is_for_output)) scalar: $(name)
                  with type: $(tracker.type)
                  for the computation: $(contract_daf.computation)
                  on the daf data: $(contract_daf.daf.name)
                  """))
        end
    else
        if is_forbidden(tracker.expectation; is_for_output, overwrite = contract_daf.overwrite)
            error(chomp("""
                  pre-existing $(tracker.expectation) scalar: $(name)
                  for the computation: $(contract_daf.computation)
                  on the daf data: $(contract_daf.daf.name)
                  """))
        end
        type = tracker.type
        @assert type !== nothing
        if !(value isa type)
            error(chomp("""
                  unexpected type: $(typeof(value))
                  instead of type: $(type)
                  for the $(direction_name(; is_for_output)) scalar: $(name)
                  for the computation: $(contract_daf.computation)
                  on the daf data: $(contract_daf.daf.name)
                  """))
        end
    end
end

function verify_scalar_access(contract_daf::ContractDaf, name::AbstractString, tracker::Tracker)::Nothing
    if has_scalar(contract_daf.daf, name) && !tracker.accessed && tracker.expectation == RequiredInput
        error(chomp("""
              unused RequiredInput scalar: $(name)
              of the computation: $(contract_daf.computation)
              on the daf data: $(contract_daf.daf.name)
              """))
    end
end

function verify_vector_data(
    contract_daf::ContractDaf,
    axis::AbstractString,
    name::AbstractString,
    tracker::Tracker;
    is_for_output::Bool,
)::Nothing
    if has_axis(contract_daf.daf, axis) && has_vector(contract_daf.daf, axis, name)
        value_type = vector_metadata(contract_daf.daf, axis, name).eltype
    else
        value_type = nothing
    end
    if value_type === nothing
        if is_mandatory(tracker.expectation; is_for_output)
            error(chomp("""
                  missing $(direction_name(; is_for_output)) vector: $(name)
                  of the axis: $(axis)
                  with element type: $(tracker.type)
                  for the computation: $(contract_daf.computation)
                  on the daf data: $(contract_daf.daf.name)
                  """))
        end
    else
        if is_forbidden(tracker.expectation; is_for_output, overwrite = contract_daf.overwrite)
            error(chomp("""
                  pre-existing $(tracker.expectation) vector: $(name)
                  of the axis: $(axis)
                  for the computation: $(contract_daf.computation)
                  on the daf data: $(contract_daf.daf.name)
                  """))
        end
        type = tracker.type
        @assert type !== nothing
        if !(value_type <: type)
            error(chomp("""
                  unexpected type: $(value_type)
                  instead of type: $(type)
                  for the $(direction_name(; is_for_output)) vector: $(name)
                  of the axis: $(axis)
                  for the computation: $(contract_daf.computation)
                  on the daf data: $(contract_daf.daf.name)
                  """))
        end
    end
end

function verify_vector_access(
    contract_daf::ContractDaf,
    axis::AbstractString,
    name::AbstractString,
    tracker::Tracker,
)::Nothing
    if has_axis(contract_daf.daf, axis) &&
       has_vector(contract_daf.daf, axis, name) &&
       !tracker.accessed &&
       tracker.expectation == RequiredInput
        error(chomp("""
              unused RequiredInput vector: $(name)
              of the axis: $(axis)
              of the computation: $(contract_daf.computation)
              on the daf data: $(contract_daf.daf.name)
              """))
    end
end

function verify_matrix_data(
    contract_daf::ContractDaf,
    rows_axis::AbstractString,
    columns_axis::AbstractString,
    name::AbstractString,
    tracker::Tracker;
    is_for_output::Bool,
)::Nothing
    value_type = nothing
    if has_axis(contract_daf.daf, rows_axis) && has_axis(contract_daf.daf, columns_axis)
        if has_matrix(contract_daf.daf, rows_axis, columns_axis, name; relayout = false)
            value_type = matrix_metadata(contract_daf.daf, rows_axis, columns_axis, name).eltype
        elseif has_matrix(contract_daf.daf, columns_axis, rows_axis, name; relayout = false)
            value_type = matrix_metadata(contract_daf.daf, columns_axis, rows_axis, name).eltype
        end
    end
    if value_type === nothing
        if is_mandatory(tracker.expectation; is_for_output)
            error(chomp("""
                  missing $(direction_name(; is_for_output)) matrix: $(name)
                  of the rows axis: $(rows_axis)
                  and the columns axis: $(columns_axis)
                  with element type: $(tracker.type)
                  for the computation: $(contract_daf.computation)
                  on the daf data: $(contract_daf.daf.name)
                  """))
        end
    else
        if is_forbidden(tracker.expectation; is_for_output, overwrite = contract_daf.overwrite)
            error(chomp("""
                  pre-existing $(tracker.expectation) matrix: $(name)
                  of the rows axis: $(rows_axis)
                  and the columns axis: $(columns_axis)
                  for the computation: $(contract_daf.computation)
                  on the daf data: $(contract_daf.daf.name)
                  """))
        end
        type = tracker.type
        @assert type !== nothing
        if !(value_type <: type)
            error(chomp("""
                  unexpected type: $(value_type)
                  instead of type: $(type)
                  for the $(direction_name(; is_for_output)) matrix: $(name)
                  of the rows axis: $(rows_axis)
                  and the columns axis: $(columns_axis)
                  for the computation: $(contract_daf.computation)
                  on the daf data: $(contract_daf.daf.name)
                  """))
        end
    end
end

function verify_matrix_access(
    contract_daf::ContractDaf,
    rows_axis::AbstractString,
    columns_axis::AbstractString,
    name::AbstractString,
    tracker::Tracker,
)::Nothing
    if has_axis(contract_daf.daf, rows_axis) &&
       has_axis(contract_daf.daf, columns_axis) &&
       has_matrix(contract_daf.daf, rows_axis, columns_axis, name) &&
       !tracker.accessed &&
       tracker.expectation == RequiredInput
        error(chomp("""
              unused RequiredInput matrix: $(name)
              of the rows axis: $(rows_axis)
              and the columns axis: $(columns_axis)
              of the computation: $(contract_daf.computation)
              on the daf data: $(contract_daf.daf.name)
              """))
    end
end

function TanayLabUtilities.Brief.brief(contract_daf::ContractDaf; name::Maybe{AbstractString} = nothing)::AbstractString
    if name === nothing
        name = contract_daf.name
    end

    if contract_daf.daf isa ContractDaf
        return brief(contract_daf.daf; name)  # UNTESTED
    else
        return "Contract $(brief(contract_daf.daf; name))"
    end
end

function Base.:(|>)(left::Contract, right::Contract)::Contract
    @assert left.link === right.link "combining contracts with different links: $(left.link) and $(right.link)"
    return Contract(
        left.name === nothing ? right.name : (right.name === nothing ? left.name : left.name * "_" * right.name),
        left.link,
        left.is_relaxed || right.is_relaxed,
        add_pairs(left.axes, right.axes),
        add_pairs(left.data, right.data),
    )
end

function add_pairs(::Nothing, ::Nothing)::Nothing
    return nothing
end

function add_pairs(::Nothing, right::T)::T where {T <: AbstractVector{<:Pair}}
    return right
end

function add_pairs(left::T, ::Nothing)::T where {T <: AbstractVector{<:Pair}}
    return left
end

function add_pairs(
    left::L,
    right::R,
)::AbstractVector{<:Pair} where {L <: AbstractVector{<:Pair}, R <: AbstractVector{<:Pair}}
    merged = Pair[key => specification for (key, specification) in left]
    index_per_key = Dict{Any, Int}(key => index for (index, (key, _)) in enumerate(merged))
    for (right_key, right_specification) in right
        index = get(index_per_key, right_key, nothing)
        if index === nothing
            push!(merged, right_key => right_specification)
            index_per_key[right_key] = length(merged)
        else
            left_specification = merged[index][2]
            merged[index] = right_key => merge_specifications(right_key, left_specification, right_specification)
        end
    end
    return merged
end

function merge_specifications(
    axis_key::AxisKey,
    left_specification::AxisSpecification,
    right_specification::AxisSpecification,
)::AxisSpecification
    left_expectation, left_description = left_specification
    right_expectation, right_description = right_specification
    @assert left_description == right_description "different description for the axis: $(axis_key)"
    return (merge_expectations("axis", axis_key, left_expectation, right_expectation), left_description)
end

function merge_specifications(
    data_key::DataKey,
    left_specification::DataSpecification,
    right_specification::DataSpecification,
)::DataSpecification
    left_expectation, left_type, left_description = left_specification
    right_expectation, right_type, right_description = right_specification
    @assert left_description == right_description "different description for the data: $(data_key)"
    return (
        merge_expectations("data", data_key, left_expectation, right_expectation),
        merge_types(data_key, left_type, right_type),
        left_description,
    )
end

function merge_types(data_key::DataKey, left_type::Type, right_type::Type)::Type
    if left_type == right_type || left_type <: right_type
        return left_type
    elseif right_type <: left_type
        return right_type
    else
        error(chomp("""
              incompatible type: $(left_type)
              and type: $(right_type)
              for the contracts data: $(data_key)
              """))
    end
end

function merge_expectations(
    what::AbstractString,
    key::K,
    left_expectation::ContractExpectation,
    right_expectation::ContractExpectation,
)::ContractExpectation where {K <: Union{AxisKey, DataKey}}
    if left_expectation == RequiredInput && right_expectation in (RequiredInput, OptionalInput)
        return RequiredInput
    elseif left_expectation == OptionalInput && right_expectation in (RequiredInput, OptionalInput)
        return right_expectation
    elseif left_expectation == CreatedOutput && right_expectation in (RequiredInput, OptionalInput)
        return CreatedOutput
    elseif left_expectation == GuaranteedOutput && right_expectation in (RequiredInput, OptionalInput)
        return GuaranteedOutput
    elseif left_expectation in (CreatedOutput, GuaranteedOutput) && right_expectation == GuaranteedOutput
        return left_expectation
    elseif left_expectation == OptionalOutput && right_expectation == OptionalInput
        return OptionalOutput
    else
        error(chomp("""
              incompatible expectation: $(left_expectation)
              and expectation: $(right_expectation)
              for the contracts $(what): $(key)
              """))
    end
end

"""
    optional_contract(contract::Contract)::Contract

Make everything in a `contract` optional. A `RequiredInput` becomes an `OptionalInput`, and a `CreatedOutput` or a
`GuaranteedOutput` becomes an `OptionalOutput`. This is for combining contracts using `|>` when a function only calls
another function under some condition:

```julia
function_contract(always_called) |> optional_contract(function_contract(sometimes_called))
```

An input the condition made optional is still required if some other combined contract requires it.
"""
function optional_contract(contract::Contract)::Contract
    return Contract(
        contract.name,
        contract.link,
        contract.is_relaxed,
        optional_pairs(contract.axes),
        optional_pairs(contract.data),
    )
end

"""
    renamed_contract(contract::Contract, name::Maybe{AbstractString})::Contract

Return the same `contract` for a differently named `Daf` parameter. A `name` of `nothing` is for the first unnamed
parameter. This is for combining contracts using `|>`, when the combining function names its parameter differently
from the functions it calls:

```julia
renamed_contract(function_contract(first_called, 2) |> function_contract(second_called, 2), "base_daf")
```
"""
function renamed_contract(contract::Contract, name::Maybe{AbstractString})::Contract
    return Contract(name, contract.link, contract.is_relaxed, contract.axes, contract.data)
end

function optional_pairs(::Nothing)::Nothing
    return nothing
end

function optional_pairs(pairs::Union{ContractAxes, ContractData})::AbstractVector{<:Pair}
    return Pair[key => optional_specification(specification) for (key, specification) in named_tuple_as_pairs(pairs)]
end

function optional_specification(specification::AxisSpecification)::AxisSpecification
    expectation, description = specification
    return (optional_expectation(expectation), description)
end

function optional_specification(specification::DataSpecification)::DataSpecification
    expectation, type, description = specification
    return (optional_expectation(expectation), type, description)
end

function optional_expectation(expectation::ContractExpectation)::ContractExpectation
    if expectation == RequiredInput
        return OptionalInput
    elseif expectation in (CreatedOutput, GuaranteedOutput)
        return OptionalOutput
    else
        return expectation
    end
end

function Formats.format_has_scalar(contract_daf::ContractDaf, name::AbstractString)::Bool
    return Formats.format_has_scalar(contract_daf.daf, name)
end

function Formats.format_set_scalar!(
    contract_daf::ContractDaf,
    name::AbstractString,
    value::StorageScalar,
)::Maybe{Formats.CacheGroup}
    access_scalar(contract_daf, name; is_for_modify = true)
    return Formats.format_set_scalar!(contract_daf.daf, name, value)
end

function Formats.format_delete_scalar!(contract_daf::ContractDaf, name::AbstractString; for_set::Bool)::Nothing
    access_scalar(contract_daf, name; is_for_modify = true)
    Formats.format_delete_scalar!(contract_daf.daf, name; for_set)
    return nothing
end

function Readers.get_scalar(
    contract_daf::ContractDaf,
    name::AbstractString;
    default::Union{StorageScalar, Nothing, UndefInitializer} = undef,
)::Maybe{StorageScalar}
    access_scalar(contract_daf, name; is_for_modify = false)
    return invoke(Readers.get_scalar, Tuple{DafReader, AbstractString}, contract_daf, name; default = default)
end

# The bases of a stored repository aren't data, so they are outside the contract.
function Readers.stored_base_daf_links(contract_daf::ContractDaf)::Maybe{AbstractString}
    return Readers.stored_base_daf_links(contract_daf.daf)
end

function Formats.invalidate_cached!(contract_daf::ContractDaf, cache_key::CacheKey)::Nothing
    invoke(Formats.invalidate_cached!, Tuple{FormatReader, CacheKey}, contract_daf, cache_key)
    Formats.invalidate_cached!(contract_daf.daf, cache_key)
    return nothing
end

function Formats.format_get_version_counter(contract_daf::ContractDaf, cache_key::CacheKey)::UInt32
    return Formats.format_get_version_counter(contract_daf.daf, cache_key)
end

function Formats.format_get_scalar(
    contract_daf::ContractDaf,
    name::AbstractString,
)::Tuple{StorageScalar, Maybe{Formats.CacheGroup}}
    return Formats.format_get_scalar(contract_daf.daf, name)::Tuple{StorageScalar, Maybe{Formats.CacheGroup}}
end

function Formats.format_scalars_set(contract_daf::ContractDaf)::Set{String}
    return Formats.format_scalars_set(contract_daf.daf)::Set{String}
end

function Formats.format_has_axis(contract_daf::ContractDaf, axis::AbstractString; for_change::Bool)::Bool
    if for_change
        access_axis(contract_daf, axis; is_for_modify = true)
    end
    return Formats.format_has_axis(contract_daf.daf, axis; for_change)
end

function Formats.format_add_axis!(
    contract_daf::ContractDaf,
    axis::AbstractString,
    entries::AbstractVector{<:AbstractString},
)::Nothing
    access_axis(contract_daf, axis; is_for_modify = true)
    Formats.format_add_axis!(contract_daf.daf, axis, entries)
    expand_axis_tensors(contract_daf, axis, entries)
    return nothing
end

function expand_axis_tensors(
    contract_daf::ContractDaf,
    axis::AbstractString,
    entries::AbstractVector{<:AbstractString},
)::Nothing
    tensors = Vector{Tuple{TensorKey, Tracker}}()
    for (data_key, tracker) in contract_daf.data
        if data_key isa TensorKey &&
           axis in data_key[1:3] &&
           all(Bool[has_axis(contract_daf.daf, data_axis) for data_axis in data_key[1:3]])
            @assert tracker.expectation in (CreatedOutput, OptionalOutput)
            push!(tensors, (data_key, tracker))
        end
    end
    for (tensor_key, tracker) in tensors
        (tensor_axis, rows_axis, columns_axis, matrix_name) = tensor_key
        if tensor_axis == axis
            tensor_entries = entries
        else
            tensor_entries, _ = Formats.format_axis_vector(contract_daf.daf, tensor_axis)  # UNTESTED
        end
        for entry in tensor_entries
            contract_daf.data[(rows_axis, columns_axis, "$(entry)_$(matrix_name)")] = tracker
        end
        delete!(contract_daf.data, tensor_key)
    end
end

function Formats.format_delete_axis!(contract_daf::ContractDaf, axis::AbstractString)::Nothing
    access_axis(contract_daf, axis; is_for_modify = true)
    Formats.format_delete_axis!(contract_daf.daf, axis)
    return nothing
end

function Formats.format_axes_set(contract_daf::ContractDaf)::Set{String}
    return Formats.format_axes_set(contract_daf.daf)::Set{String}
end

function Readers.axis_vector(
    contract_daf::ContractDaf,
    axis::AbstractString;
    default::Union{Nothing, UndefInitializer} = undef,
)::Maybe{AbstractVector{<:AbstractString}}
    access_axis(contract_daf, axis; is_for_modify = false)
    return invoke(Readers.axis_vector, Tuple{DafReader, AbstractString}, contract_daf, axis; default)
end

function Readers.axis_dict(contract_daf::ContractDaf, axis::AbstractString)::AbstractDict{<:AbstractString, <:Integer}
    # access_axis(contract_daf, axis; is_for_modify = false)
    return invoke(Readers.axis_dict, Tuple{DafReader, AbstractString}, contract_daf, axis)
end

function Readers.axis_indices(
    contract_daf::ContractDaf,
    axis::AbstractString,
    entries::AbstractVector{<:AbstractString},
)::AbstractVector{<:Integer}
    access_axis(contract_daf, axis; is_for_modify = false)
    return invoke(
        Readers.axis_indices,
        Tuple{DafReader, AbstractString, AbstractVector{<:AbstractString}},
        contract_daf,
        axis,
        entries,
    )
end

function Formats.format_axis_vector(
    contract_daf::ContractDaf,
    axis::AbstractString,
)::Tuple{AbstractVector{<:AbstractString}, Maybe{Formats.CacheGroup}}
    axis_vector, cache_group = Formats.format_axis_vector(contract_daf.daf, axis)
    return (axis_vector, cache_group)
end

function Readers.axis_length(contract_daf::ContractDaf, axis::AbstractString)::Int64
    access_axis(contract_daf, axis; is_for_modify = false)
    return invoke(Readers.axis_length, Tuple{DafReader, AbstractString}, contract_daf, axis)
end

function Formats.format_axis_length(contract_daf::ContractDaf, axis::AbstractString)::Int64
    return Formats.format_axis_length(contract_daf.daf, axis)
end

function Formats.format_has_vector(contract_daf::ContractDaf, axis::AbstractString, name::AbstractString)::Bool
    return Formats.format_has_vector(contract_daf.daf, axis, name)
end

function Formats.format_set_vector!(
    contract_daf::ContractDaf,
    axis::AbstractString,
    name::AbstractString,
    vector::Union{StorageScalar, StorageVector};
    is_packed::Bool,
)::Nothing
    access_vector(contract_daf, axis, name; is_for_modify = true)
    Formats.format_set_vector!(contract_daf.daf, axis, name, vector; is_packed)
    return nothing
end

function Formats.format_get_empty_dense_vector!(
    contract_daf::ContractDaf,
    axis::AbstractString,
    name::AbstractString,
    ::Type{T};
    is_packed::Bool,
)::Tuple{AbstractVector{T}, Maybe{Formats.CacheGroup}} where {T <: StorageReal}
    access_vector(contract_daf, axis, name; is_for_modify = true)
    return Formats.format_get_empty_dense_vector!(contract_daf.daf, axis, name, T; is_packed)
end

function Formats.format_get_empty_sparse_vector!(
    contract_daf::ContractDaf,
    axis::AbstractString,
    name::AbstractString,
    ::Type{T},
    nnz::StorageInteger,
    ::Type{I};
    is_packed::Bool,
)::Tuple{AbstractVector{I}, AbstractVector{T}, Maybe{Formats.CacheGroup}} where {T <: StorageReal, I <: StorageInteger}
    access_vector(contract_daf, axis, name; is_for_modify = true)
    return Formats.format_get_empty_sparse_vector!(contract_daf.daf, axis, name, T, nnz, I; is_packed)
end

function Formats.format_filled_empty_dense_vector!(
    contract_daf::ContractDaf,
    axis::AbstractString,
    name::AbstractString,
    filled::AbstractVector{<:StorageReal},
)::Nothing
    Formats.format_filled_empty_dense_vector!(contract_daf.daf, axis, name, filled)
    return nothing
end

function Formats.format_filled_empty_sparse_vector!(
    contract_daf::ContractDaf,
    axis::AbstractString,
    name::AbstractString,
    filled::SparseVector{<:StorageReal, <:StorageInteger},
)::Nothing
    Formats.format_filled_empty_sparse_vector!(contract_daf.daf, axis, name, filled)
    return nothing
end

function Formats.format_delete_vector!(
    contract_daf::ContractDaf,
    axis::AbstractString,
    name::AbstractString;
    for_set::Bool,
)::Nothing
    access_vector(contract_daf, axis, name; is_for_modify = true)
    return Formats.format_delete_vector!(contract_daf.daf, axis, name; for_set)
end

function Formats.format_delete_failed_vector!(
    contract_daf::ContractDaf,
    axis::AbstractString,
    name::AbstractString,
)::Nothing
    return Formats.format_delete_failed_vector!(contract_daf.daf, axis, name)
end

function Formats.format_vectors_set(contract_daf::ContractDaf, axis::AbstractString)::Set{String}
    return Formats.format_vectors_set(contract_daf.daf, axis)::Set{String}
end

function Readers.get_vector(
    contract_daf::ContractDaf,
    axis::AbstractString,
    name::AbstractString;
    default::Union{StorageScalar, StorageVector, Nothing, UndefInitializer} = undef,
)::Maybe{NamedArray}
    access_vector(contract_daf, axis, name; is_for_modify = false)
    return invoke(
        Readers.get_vector,
        Tuple{DafReader, AbstractString, AbstractString},
        contract_daf,
        axis,
        name;
        default,
    )
end

function Formats.format_get_vector(
    contract_daf::ContractDaf,
    axis::AbstractString,
    name::AbstractString,
)::Tuple{StorageVector, Maybe{Formats.CacheGroup}}
    vector, cache_group = Formats.format_get_vector(contract_daf.daf, axis, name)
    return (vector, cache_group)
end

function Formats.format_vector_metadata(
    contract_daf::ContractDaf,
    axis::AbstractString,
    name::AbstractString,
)::PropertyMetadata
    return Formats.format_vector_metadata(contract_daf.daf, axis, name)
end

function Formats.format_has_matrix(
    contract_daf::ContractDaf,
    rows_axis::AbstractString,
    columns_axis::AbstractString,
    name::AbstractString,
)::Bool
    return Formats.format_has_matrix(contract_daf.daf, rows_axis, columns_axis, name)
end

function Formats.format_set_matrix!(
    contract_daf::ContractDaf,
    rows_axis::AbstractString,
    columns_axis::AbstractString,
    name::AbstractString,
    matrix::Union{StorageScalarBase, StorageMatrix};
    is_packed::Bool,
)::Nothing
    access_matrix(contract_daf, rows_axis, columns_axis, name; is_for_modify = true)
    return Formats.format_set_matrix!(contract_daf.daf, rows_axis, columns_axis, name, matrix; is_packed)
end

function Formats.format_get_empty_dense_matrix!(
    contract_daf::ContractDaf,
    rows_axis::AbstractString,
    columns_axis::AbstractString,
    name::AbstractString,
    ::Type{T};
    is_packed::Bool,
)::Tuple{AbstractMatrix{T}, Maybe{Formats.CacheGroup}} where {T <: StorageScalarBase}
    access_matrix(contract_daf, rows_axis, columns_axis, name; is_for_modify = true)
    return Formats.format_get_empty_dense_matrix!(contract_daf.daf, rows_axis, columns_axis, name, T; is_packed)
end

function Formats.format_get_empty_sparse_matrix!(
    contract_daf::ContractDaf,
    rows_axis::AbstractString,
    columns_axis::AbstractString,
    name::AbstractString,
    ::Type{T},
    nnz::StorageInteger,
    ::Type{I};
    is_packed::Bool,
    is_streaming::Bool,
)::Tuple{
    AbstractVector{I},
    AbstractVector{I},
    AbstractVector{T},
    Maybe{Formats.CacheGroup},
} where {T <: StorageReal, I <: StorageInteger}
    access_matrix(contract_daf, rows_axis, columns_axis, name; is_for_modify = true)
    return Formats.format_get_empty_sparse_matrix!(
        contract_daf.daf,
        rows_axis,
        columns_axis,
        name,
        T,
        nnz,
        I;
        is_packed,
        is_streaming,
    )
end

function Formats.format_filled_empty_dense_matrix!(
    contract_daf::ContractDaf,
    rows_axis::AbstractString,
    columns_axis::AbstractString,
    name::AbstractString,
    filled::AbstractMatrix{<:StorageReal},
)::Nothing
    Formats.format_filled_empty_dense_matrix!(contract_daf.daf, rows_axis, columns_axis, name, filled)
    return nothing
end

function Formats.format_filled_empty_sparse_matrix!(
    contract_daf::ContractDaf,
    rows_axis::AbstractString,
    columns_axis::AbstractString,
    name::AbstractString,
    colptr::AbstractVector{<:StorageInteger},
    rowval::AbstractVector{<:StorageInteger},
    nzval::AbstractVector{<:StorageReal},
)::Nothing
    Formats.format_filled_empty_sparse_matrix!(contract_daf.daf, rows_axis, columns_axis, name, colptr, rowval, nzval)
    return nothing
end

function Formats.format_relayout_matrix!(
    contract_daf::ContractDaf,
    rows_axis::AbstractString,
    columns_axis::AbstractString,
    name::AbstractString,
    matrix::StorageMatrix;
    is_packed::Bool,
)::StorageMatrix
    access_matrix(contract_daf, rows_axis, columns_axis, name; is_for_modify = false)
    return Formats.format_relayout_matrix!(contract_daf.daf, rows_axis, columns_axis, name, matrix; is_packed)
end

function Formats.format_delete_matrix!(
    contract_daf::ContractDaf,
    rows_axis::AbstractString,
    columns_axis::AbstractString,
    name::AbstractString;
    for_set::Bool,
)::Nothing
    access_matrix(contract_daf, rows_axis, columns_axis, name; is_for_modify = true)
    Formats.format_delete_matrix!(contract_daf.daf, rows_axis, columns_axis, name; for_set)
    return nothing
end

function Formats.format_delete_failed_matrix!(
    contract_daf::ContractDaf,
    rows_axis::AbstractString,
    columns_axis::AbstractString,
    name::AbstractString,
)::Nothing
    return Formats.format_delete_failed_matrix!(contract_daf.daf, rows_axis, columns_axis, name)
end

function Formats.format_matrices_set(
    contract_daf::ContractDaf,
    rows_axis::AbstractString,
    columns_axis::AbstractString,
)::Set{String}
    return Formats.format_matrices_set(contract_daf.daf, rows_axis, columns_axis)::Set{String}
end

function Readers.get_matrix(
    contract_daf::ContractDaf,
    rows_axis::AbstractString,
    columns_axis::AbstractString,
    name::AbstractString;
    default::Union{StorageScalarBase, StorageMatrix, Nothing, UndefInitializer} = undef,
    relayout::Bool = true,
)::Maybe{NamedArray}
    access_matrix(contract_daf, rows_axis, columns_axis, name; is_for_modify = false)
    return invoke(
        Readers.get_matrix,
        Tuple{DafReader, AbstractString, AbstractString, AbstractString},
        contract_daf,
        rows_axis,
        columns_axis,
        name;
        default,
        relayout,
    )
end

function Formats.format_get_matrix(
    contract_daf::ContractDaf,
    rows_axis::AbstractString,
    columns_axis::AbstractString,
    name::AbstractString,
)::Tuple{StorageMatrix, Maybe{Formats.CacheGroup}}
    matrix, cache_group = Formats.format_get_matrix(contract_daf.daf, rows_axis, columns_axis, name)
    return (matrix, cache_group)
end

function Formats.format_matrix_metadata(
    contract_daf::ContractDaf,
    rows_axis::AbstractString,
    columns_axis::AbstractString,
    name::AbstractString,
)::PropertyMetadata
    return Formats.format_matrix_metadata(contract_daf.daf, rows_axis, columns_axis, name)
end

function Formats.get_scalar_through_cache(contract_daf::ContractDaf, name::AbstractString)::StorageScalar
    access_scalar(contract_daf, name; is_for_modify = false)
    return invoke(Formats.get_scalar_through_cache, Tuple{FormatReader, AbstractString}, contract_daf, name)
end

function Formats.get_axis_vector_through_cache(
    contract_daf::ContractDaf,
    axis::AbstractString,
)::AbstractVector{<:AbstractString}
    access_axis(contract_daf, axis; is_for_modify = false)
    return invoke(Formats.get_axis_vector_through_cache, Tuple{FormatReader, AbstractString}, contract_daf, axis)
end

# A contract shares the `internal` of the daf it wraps. Whatever that daf derives in a way of its own (names sets, axis
# dictionaries, relayouts) is derived the same way here. Otherwise it would be cached in the shared `internal`, where
# that daf never invalidates it.

function Formats.get_axis_dict_through_cache(
    contract_daf::ContractDaf,
    axis::AbstractString,
)::AbstractDict{<:AbstractString, <:Integer}
    return Formats.get_axis_dict_through_cache(contract_daf.daf, axis)
end

function Formats.get_scalars_set_through_cache(contract_daf::ContractDaf)::Set{String}
    return Formats.get_scalars_set_through_cache(contract_daf.daf)::Set{String}
end

function Formats.get_axes_set_through_cache(contract_daf::ContractDaf)::Set{String}
    return Formats.get_axes_set_through_cache(contract_daf.daf)::Set{String}
end

function Formats.get_vectors_set_through_cache(contract_daf::ContractDaf, axis::AbstractString)::Set{String}
    return Formats.get_vectors_set_through_cache(contract_daf.daf, axis)::Set{String}
end

function Formats.get_matrices_set_through_cache(
    contract_daf::ContractDaf,
    rows_axis::AbstractString,
    columns_axis::AbstractString,
)::Set{String}
    return Formats.get_matrices_set_through_cache(contract_daf.daf, rows_axis, columns_axis)::Set{String}
end

function Formats.get_relayout_matrices_set_through_cache(
    contract_daf::ContractDaf,
    rows_axis::AbstractString,
    columns_axis::AbstractString,
)::Set{String}
    return Formats.get_relayout_matrices_set_through_cache(contract_daf.daf, rows_axis, columns_axis)::Set{String}
end

function Formats.format_has_cached_matrix(
    contract_daf::ContractDaf,
    rows_axis::AbstractString,
    columns_axis::AbstractString,
    name::AbstractString,
)::Bool
    return Formats.format_has_cached_matrix(contract_daf.daf, rows_axis, columns_axis, name)
end

function Formats.format_matrix_cache_format(
    contract_daf::ContractDaf,
    rows_axis::AbstractString,
    columns_axis::AbstractString,
    name::AbstractString,
)::Formats.FormatReader
    return Formats.format_matrix_cache_format(contract_daf.daf, rows_axis, columns_axis, name)
end

function Formats.get_vector_through_cache(
    contract_daf::ContractDaf,
    axis::AbstractString,
    name::AbstractString,
)::NamedArray
    access_vector(contract_daf, axis, name; is_for_modify = false)
    return invoke(
        Formats.get_vector_through_cache,
        Tuple{FormatReader, AbstractString, AbstractString},
        contract_daf,
        axis,
        name,
    )
end

function Formats.get_matrix_through_cache(
    contract_daf::ContractDaf,
    rows_axis::AbstractString,
    columns_axis::AbstractString,
    name::AbstractString,
)::NamedArray
    access_matrix(contract_daf, rows_axis, columns_axis, name; is_for_modify = false)
    return invoke(
        Formats.get_matrix_through_cache,
        Tuple{FormatReader, AbstractString, AbstractString, AbstractString},
        contract_daf,
        rows_axis,
        columns_axis,
        name,
    )
end

function access_scalar(contract_daf::ContractDaf, name::AbstractString; is_for_modify::Bool)::Nothing
    if contract_daf.daf isa ContractDaf
        access_scalar(contract_daf.daf, name; is_for_modify)  # UNTESTED
    end
    tracker = get(contract_daf.data, name, nothing)
    if tracker === nothing
        if contract_daf.is_relaxed
            return nothing
        end
        error(chomp("""
              accessing non-contract scalar: $(name)
              for the computation: $(contract_daf.computation)
              on the daf data: $(contract_daf.daf.name)
              """))
    end

    if is_immutable(tracker.expectation; is_for_modify)
        error(chomp("""
              modifying $(tracker.expectation) scalar: $(name)
              for the computation: $(contract_daf.computation)
              on the daf data: $(contract_daf.daf.name)
              """))
    end

    tracker.accessed = true
    return nothing
end

function access_axis(contract_daf::ContractDaf, axis::AbstractString; is_for_modify::Bool)::Nothing
    if contract_daf.daf isa ContractDaf
        access_axis(contract_daf.daf, axis; is_for_modify)  # UNTESTED
    end
    tracker = get(contract_daf.axes, axis, nothing)
    if tracker === nothing
        if contract_daf.is_relaxed
            return nothing
        end
        error(chomp("""
              accessing non-contract axis: $(axis)
              for the computation: $(contract_daf.computation)
              on the daf data: $(contract_daf.daf.name)
              """))
    end

    if is_immutable(tracker.expectation; is_for_modify)
        error(chomp("""
              modifying $(tracker.expectation) axis: $(axis)
              for the computation: $(contract_daf.computation)
              on the daf data: $(contract_daf.daf.name)
              """))
    end

    tracker.accessed = true
    return nothing
end

function access_vector(
    contract_daf::ContractDaf,
    axis::AbstractString,
    name::AbstractString;
    is_for_modify::Bool,
)::Nothing
    if contract_daf.daf isa ContractDaf
        access_vector(contract_daf.daf, axis, name; is_for_modify)  # UNTESTED
    end

    access_axis(contract_daf, axis; is_for_modify = false)

    tracker = get(contract_daf.data, (axis, name), nothing)
    if tracker === nothing
        if contract_daf.is_relaxed || name == "name" || name == "index"
            return nothing
        end
        error(chomp("""
              accessing non-contract vector: $(name)
              of the axis: $(axis)
              for the computation: $(contract_daf.computation)
              on the daf data: $(contract_daf.daf.name)
              """))
    end

    if is_immutable(tracker.expectation; is_for_modify)
        error(chomp("""
              modifying $(tracker.expectation) vector: $(name)
              of the axis: $(axis)
              for the computation: $(contract_daf.computation)
              on the daf data: $(contract_daf.daf.name)
              """))
    end

    tracker.accessed = true
    return nothing
end

function access_matrix(
    contract_daf::ContractDaf,
    rows_axis::AbstractString,
    columns_axis::AbstractString,
    name::AbstractString;
    is_for_modify::Bool,
)::Nothing
    if contract_daf.daf isa ContractDaf
        access_matrix(contract_daf.daf, rows_axis, columns_axis, name; is_for_modify)  # UNTESTED
    end

    access_axis(contract_daf, rows_axis; is_for_modify = false)
    access_axis(contract_daf, columns_axis; is_for_modify = false)

    tracker = get(contract_daf.data, (rows_axis, columns_axis, name), nothing)
    if tracker === nothing
        tracker = get(contract_daf.data, (columns_axis, rows_axis, name), nothing)
        if tracker === nothing
            if contract_daf.is_relaxed
                return nothing
            end
            error(chomp("""
                  accessing non-contract matrix: $(name)
                  of the rows axis: $(rows_axis)
                  and the columns axis: $(columns_axis)
                  for the computation: $(contract_daf.computation)
                  on the daf data: $(contract_daf.daf.name)
                  """))
        end
    end

    if is_immutable(tracker.expectation; is_for_modify)
        error(chomp("""
              modifying $(tracker.expectation) matrix: $(name)
              of the rows axis: $(rows_axis)
              and the columns axis: $(columns_axis)
              for the computation: $(contract_daf.computation)
              on the daf data: $(contract_daf.daf.name)
              """))
    end

    tracker.accessed = true

    main_axis = tracker.main_axis
    if main_axis !== nothing
        access_axis(contract_daf, main_axis; is_for_modify = false)
    end

    return nothing
end

function is_mandatory(expectation::ContractExpectation; is_for_output::Bool)::Bool
    return (is_for_output && expectation == CreatedOutput) || (!is_for_output && expectation == RequiredInput)
end

function is_forbidden(expectation::ContractExpectation; is_for_output::Bool, overwrite::Bool)::Bool
    return !is_for_output && expectation == CreatedOutput && !overwrite
end

function is_immutable(expectation::ContractExpectation; is_for_modify::Bool)::Bool
    return is_for_modify && expectation in (RequiredInput, OptionalInput)
end

function direction_name(; is_for_output::Bool)::String
    if is_for_output
        return "output"
    else
        return "input"
    end
end

function Formats.begin_data_read_lock(contract_daf::ContractDaf, what::Any...)::Nothing
    Formats.begin_data_read_lock(contract_daf.daf, what...)
    return nothing
end

function Formats.end_data_read_lock(contract_daf::ContractDaf, what::Any...)::Nothing
    Formats.end_data_read_lock(contract_daf.daf, what...)
    return nothing
end

function Formats.begin_data_write_lock(contract_daf::ContractDaf, what::Any...)::Nothing
    return Formats.begin_data_write_lock(contract_daf.daf, what...)
end

function Formats.end_data_write_lock(contract_daf::ContractDaf, what::Any...)::Nothing
    return Formats.end_data_write_lock(contract_daf.daf, what...)
end

function Readers.description(contract_daf::ContractDaf; cache::Bool = false, deep::Bool = false)::String
    return description(contract_daf.daf; cache, deep)
end

function Queries.verify_contract_query(contract_daf::ContractDaf, cache_key::CacheKey)::Nothing
    flame_timed("verify_contract_query") do
        Formats.begin_cache_read_lock(contract_daf, "for verify_contract_query:", cache_key)
        dependency_versions = try
            get(contract_daf.internal.dependency_versions_of_cache_keys, cache_key, nothing)
        finally
            Formats.end_cache_read_lock(contract_daf, "for verify_contract_query:", cache_key)
        end
        if dependency_versions === nothing
            return nothing
        end

        for dependency_key in keys(dependency_versions)
            type, key = dependency_key
            if type == CachedAxis
                access_axis(contract_daf, key[1]; is_for_modify = false)
            elseif type == CachedQuery
                @assert false
            elseif type == CachedData
                if key isa AbstractString
                    access_scalar(contract_daf, key; is_for_modify = false)
                elseif key isa Tuple{AbstractString, AbstractString}
                    access_vector(contract_daf, key...; is_for_modify = false)
                elseif key isa Tuple{AbstractString, AbstractString, AbstractString}
                    access_matrix(contract_daf, key...; is_for_modify = false)
                else
                    @assert false
                end
            elseif type == CachedNames
                if key isa AbstractString

                elseif key isa Tuple{AbstractString}
                    access_axis(contract_daf, key[1]; is_for_modify = false)
                elseif key isa Tuple{AbstractString, AbstractString, Bool}
                    access_axis(contract_daf, key[1]; is_for_modify = false)
                    access_axis(contract_daf, key[2]; is_for_modify = false)
                end
            else
                @assert false
            end
        end
    end

    return nothing
end

function dedent(string::AbstractString; indent::AbstractString = "")::String
    lines = split(string, "\n")
    while !isempty(lines) && isempty(lines[1])
        @views lines = lines[2:end]  # UNTESTED
    end
    while !isempty(lines) && isempty(lines[end])
        @views lines = lines[1:(end - 1)]  # UNTESTED
    end

    first_non_space = nothing
    for line in lines
        line_non_space = findfirst(character -> character != ' ', line)
        if first_non_space === nothing || (line_non_space !== nothing && line_non_space < first_non_space)
            first_non_space = line_non_space
        end
    end

    if first_non_space === nothing
        return indent * string  # UNTESTED
    else
        first_kept_index = first_non_space
        return join(AbstractString[indent * line[first_kept_index:end] for line in lines], "\n")  # NOJET
    end
end

end # module
