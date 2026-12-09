"""
Support writing "well-behaved" computations. Such computations declare a [`Contract`](@ref) describing their inputs and
outputs. This is enforced, so that the implementation need not worry about missing inputs, and the caller can rely on
the results. It is also self-documenting, so the generated documentation is always contains a clear up-to-date
description of the contract.
"""
module Computations

export @computation
export CONTRACT
export CONTRACT1
export CONTRACT2
export CONTRACT3
export function_contract

using ..Contracts
using ..Formats
using ..StorageTypes
using DocStringExtensions
using ExprTools
using TanayLabUtilities

import ..Contracts.contract_documentation
import TanayLabUtilities.Documentation.DefaultValue
import TanayLabUtilities.Documentation.FunctionMetadata
import TanayLabUtilities.Documentation.argument_name
import TanayLabUtilities.Documentation.collect_defaults
import TanayLabUtilities.Documentation.function_metadata
import TanayLabUtilities.Documentation.get_metadata
import Base.Docs
import TanayLabUtilities.Documentation.set_metadata_of_function
import TanayLabUtilities.Logger.pass_args

function kwargs_overwrite(kwargs)::Bool
    for (name, value) in kwargs
        if name == :overwrite
            @assert value isa Bool "non-Bool overwrite keyword parameter type: $(typeof(value)) = $(value)"
            return value
        end
    end
    return false
end

function args_daf(computation::AbstractString, contract::Contract, args, kwargs)::Tuple{Maybe{AbstractString}, Any}
    if contract.name === nothing
        return (computation * ".daf", args[1])
    else
        for (argument_name, argument_value) in kwargs
            if string(argument_name) == contract.name
                return (computation * "." * contract.name, argument_value)
            end
        end
        # An optional daf keyword parameter which was not given. A required one is reported by Julia when calling.
        return (computation * "." * contract.name, nothing)  # ONLY SEEMS UNTESTED
    end
end

function patch_args(contract::Contract, daf::Maybe{DafReader}, args, kwargs)::Tuple{Any, Any}
    if daf === nothing
        return args, kwargs
    elseif contract.name === nothing
        args = Base.setindex(args, daf, 1)
    else
        kwargs = Pair{Symbol, Any}[name => (string(name) == contract.name ? daf : value) for (name, value) in kwargs]
    end
    return args, kwargs
end

# Call the computation. Unless it was given the global random generator, it must leave it as it found it. Otherwise its
# results would depend on what ran before it, and it would change the results of what runs after it.
function call_computation(name::AbstractString, inner_function, args, kwargs)::Any
    rng_state = global_rng_state()
    result = inner_function(args...; kwargs...)
    @assert global_rng_state() == rng_state || is_given_global_rng(args, kwargs) (
        "the computation: $(name) changed the global random generator"
    )
    return result
end

function is_given_global_rng(args, kwargs)::Bool
    return any(is_global_rng, args) || any(is_global_rng(value) for (_, value) in kwargs)
end

function computation_wrapper(single_contract::Contract, name::AbstractString, inner_function) # UNTESTED
    return (args...; kwargs...) -> (
        #! format: off
        (single_name, single_daf) = args_daf(name, single_contract, args, kwargs);
        single_contract_daf = contractor(
            name, single_contract, single_daf; name = single_name, overwrite = kwargs_overwrite(kwargs)
        );
        (args, kwargs) = patch_args(single_contract, single_contract_daf, args, kwargs);
        verify_input(single_contract_daf);
        result = call_computation(name, inner_function, args, kwargs);
        verify_output(single_contract_daf);
        result
        #! format: on
    )
end

function computation_wrapper(first_contract::Contract, second_contract::Contract, name::AbstractString, inner_function) # UNTESTED
    return (args...; kwargs...) -> (
        #! format: off
        @assert (first_contract.name === nothing) + (second_contract.name === nothing) <= 1 (
            "at most one of two contracts can be an unnamed parameter"
        );
        overwrite = kwargs_overwrite(kwargs);
        (first_name, first_daf) = args_daf(name, first_contract, args, kwargs);
        (second_name, second_daf) = args_daf(name, second_contract, args, kwargs);
        first_contract_daf = contractor(name, first_contract, first_daf; name = first_name, overwrite);
        second_contract_daf = contractor(name, second_contract, second_daf; name = second_name, overwrite);
        (args, kwargs) = patch_args(first_contract, first_contract_daf, args, kwargs);
        (args, kwargs) = patch_args(second_contract, second_contract_daf, args, kwargs);
        verify_input(first_contract_daf);
        verify_input(second_contract_daf);
        result = call_computation(name, inner_function, args, kwargs);
        verify_output(first_contract_daf);
        verify_output(second_contract_daf);
        result
        #! format: on
    )
end

function computation_wrapper(
    first_contract::Contract,
    second_contract::Contract,
    third_contract::Contract,
    name::AbstractString,
    inner_function,
)
    return (args...; kwargs...) -> (
        #! format: off
        @assert (
            (first_contract.name === nothing) +
            (second_contract.name === nothing) +
            (third_contract.name === nothing) <= 1
        ) "at most one of three contracts can be an unnamed parameter";
        overwrite = kwargs_overwrite(kwargs);
        (first_name, first_daf) = args_daf(name, first_contract, args, kwargs);
        (second_name, second_daf) = args_daf(name, second_contract, args, kwargs);
        (third_name, third_daf) = args_daf(name, third_contract, args, kwargs);
        first_contract_daf = contractor(name, first_contract, first_daf; name = first_name, overwrite);
        second_contract_daf = contractor(name, second_contract, second_daf; name = second_name, overwrite);
        third_contract_daf = contractor(name, third_contract, third_daf; name = third_name, overwrite);
        (args, kwargs) = patch_args(first_contract, first_contract_daf, args, kwargs);
        (args, kwargs) = patch_args(second_contract, second_contract_daf, args, kwargs);
        (args, kwargs) = patch_args(third_contract, third_contract_daf, args, kwargs);
        verify_input(first_contract_daf);
        verify_input(second_contract_daf);
        verify_input(third_contract_daf);
        result = call_computation(name, inner_function, args, kwargs);
        verify_output(first_contract_daf);
        verify_output(second_contract_daf);
        verify_output(third_contract_daf);
        result
        #! format: on
    )
end

"""
    @computation Contract(...) function something(daf::DafWriter, ...)
        return ...
    end

    @computation Contract(...) Contract(name = "second" ...) function something(
        first::DafReader/DafWriter; second::DafReader/DafWriter, ...
    )
        return ...
    end

    @computation Contract(...) Contract(name = "second", ...) Contract(name = "third", ...) function something(
        first::DafReader/DafWriter; second::DafReader/DafWriter, third::DafReader/DafWriter, ...
    )
        return ...
    end

Mark a function as a `Daf` computation. This has the following effects:

  - It has the same effect as `@documented`, that is, allows using `DEFAULT` in the documentation string,
    and using `function_default` to access the default value of named parameters.
  - It verifies that the `Daf` data satisfies the [`Contract`](@ref), when the computation is invoked and when it is
    complete (using [`verify_input`](@ref) and [`verify_output`](@ref)).
  - It stashes the contract(s) (if any) in a global variable. This allows expanding [`CONTRACT`](@ref) in the
    documentation string (for a single contract case), or [`CONTRACT1`](@ref) and [`CONTRACT2`](@ref) (for the dual
    contract case), or [`CONTRACT1`](@ref) and [`CONTRACT2`](@ref) and [`CONTRACT3`](@ref) (for the triple contract
    case).
  - Its body is compiled once, for the declared types of its `Daf` parameters. It isn't compiled again for each type of
    `Daf` data it is given (memory, files, chains, ...).

!!! note

    For each [`Contract`](@ref) parameter (if any), there needs to be a [`DafReader`](@ref) or [`DafWriter`](@ref),
    which the contract(s) will be applied to. These parameters should be the initial positional parameters of the
    function.

!!! note

    A named `Daf` parameter may be optional, that is, `Maybe{DafReader}` (or `Maybe{DafWriter}`) with a default of
    `nothing`. Its contract is only enforced when it is given. Say so in the documentation string, in a short line just
    before the `\$(CONTRACT2)` (or `\$(CONTRACT3)`) of that parameter.
"""
macro computation(contract, definition)
    while definition.head === :macrocall
        definition = macroexpand(__module__, definition)
    end

    inner_definition = ExprTools.splitdef(definition)
    outer_definition = copy(inner_definition)

    function_name = get(inner_definition, :name, nothing)
    if function_name === nothing
        error("@computation requires a named function")
    end
    @assert function_name isa Symbol
    function_module = __module__
    full_name = "$(function_module).$(function_name)"

    contracts = [function_module.eval(contract)]
    set_metadata_of_function(
        function_module,
        function_name,
        FunctionMetadata(contracts, collect_defaults(function_module, inner_definition)),
    )

    inner_definition[:name] = Symbol(function_name, :_compute)
    outer_definition[:body] = Expr(
        :call,
        :(DataAxesFormats.Computations.computation_wrapper(
            $function_module.__TLU_FUNCTION_METADATA__[Symbol($function_name)].contracts[1],
            $full_name,
            $(unspecialized_compute_definition(inner_definition, contracts)),
        )),
        pass_args(get(outer_definition, :args, []); is_named = false)...,
        pass_args(get(outer_definition, :kwargs, []); is_named = true)...,
    )

    return esc(ExprTools.combinedef(outer_definition))
end

macro computation(first_contract, second_contract, definition)
    while definition.head === :macrocall
        definition = macroexpand(__module__, definition)
    end

    inner_definition = ExprTools.splitdef(definition)
    outer_definition = copy(inner_definition)

    function_name = get(inner_definition, :name, nothing)
    if function_name === nothing
        error("@computation requires a named function")
    end
    @assert function_name isa Symbol
    function_module = __module__
    full_name = "$(function_module).$(function_name)"

    contracts = [function_module.eval(first_contract), function_module.eval(second_contract)]
    set_metadata_of_function(
        function_module,
        function_name,
        FunctionMetadata(contracts, collect_defaults(function_module, inner_definition)),
    )

    inner_definition[:name] = Symbol(function_name, :_compute)
    outer_definition[:body] = Expr(
        :call,
        :(DataAxesFormats.Computations.computation_wrapper(
            $function_module.__TLU_FUNCTION_METADATA__[Symbol($function_name)].contracts[1],
            $function_module.__TLU_FUNCTION_METADATA__[Symbol($function_name)].contracts[2],
            $full_name,
            $(unspecialized_compute_definition(inner_definition, contracts)),
        )),
        pass_args(get(outer_definition, :args, []); is_named = false)...,
        pass_args(get(outer_definition, :kwargs, []); is_named = true)...,
    )

    return esc(ExprTools.combinedef(outer_definition))
end

macro computation(first_contract, second_contract, third_contract, definition)
    while definition.head === :macrocall
        definition = macroexpand(__module__, definition)
    end

    inner_definition = ExprTools.splitdef(definition)
    outer_definition = copy(inner_definition)

    function_name = get(inner_definition, :name, nothing)
    if function_name === nothing
        error("@computation requires a named function")
    end
    @assert function_name isa Symbol
    function_module = __module__
    full_name = "$(function_module).$(function_name)"

    contracts = [
        function_module.eval(first_contract),
        function_module.eval(second_contract),
        function_module.eval(third_contract),
    ]
    set_metadata_of_function(
        function_module,
        function_name,
        FunctionMetadata(contracts, collect_defaults(function_module, inner_definition)),
    )

    inner_definition[:name] = Symbol(function_name, :_compute)
    outer_definition[:body] = Expr(
        :call,
        :(DataAxesFormats.Computations.computation_wrapper(
            $function_module.__TLU_FUNCTION_METADATA__[Symbol($function_name)].contracts[1],
            $function_module.__TLU_FUNCTION_METADATA__[Symbol($function_name)].contracts[2],
            $function_module.__TLU_FUNCTION_METADATA__[Symbol($function_name)].contracts[3],
            $full_name,
            $(unspecialized_compute_definition(inner_definition, contracts)),
        )),
        pass_args(get(outer_definition, :args, []); is_named = false)...,
        pass_args(get(outer_definition, :kwargs, []); is_named = true)...,
    )

    return esc(ExprTools.combinedef(outer_definition))
end

# The definition of the function that does the work of a computation. It is compiled once, for the declared types of its
# `Daf` parameters, and not again for each type of `Daf` data it is given. It reaches that data only through calls of
# the `Daf` API, so its code gains nothing from the concrete type.
function unspecialized_compute_definition(inner_definition::Dict{Symbol, Any}, contracts::AbstractVector)::Expr
    compute_definition = copy(inner_definition)
    args = copy(get(inner_definition, :args, Any[]))
    kwargs = copy(get(inner_definition, :kwargs, Any[]))
    if any(contract.name === nothing for contract in contracts)
        args[1] = nospecialize_parameter(args[1])
    end
    contract_names = Set{String}(contract.name for contract in contracts if contract.name !== nothing)
    for (index, kwarg) in enumerate(kwargs)
        if string(argument_name(kwarg)) in contract_names
            kwargs[index] = nospecialize_parameter(kwarg)
        end
    end
    if !isempty(args)
        compute_definition[:args] = args
    end
    if !isempty(kwargs)
        compute_definition[:kwargs] = kwargs
    end
    body = compute_definition[:body]
    if !(body isa Expr && body.head == :block)
        compute_definition[:body] = Expr(:block, body)  # E.g., the call which `@logged` makes the body.
    end
    return Expr(
        :macrocall,
        GlobalRef(Base, Symbol("@nospecializeinfer")),
        nothing,
        ExprTools.combinedef(compute_definition),
    )
end

# A parameter of a function definition, which the function isn't specialized on.
function nospecialize_parameter(parameter::Any)::Expr
    return Expr(:macrocall, GlobalRef(Base, Symbol("@nospecialize")), nothing, parameter)
end

struct ContractDocumentation <: DocStringExtensions.Abbreviation
    index::Int
end

function DocStringExtensions.format(which::ContractDocumentation, buffer::IOBuffer, doc_str::Base.Docs.DocStr)::Nothing
    full_name, metadata = get_metadata(doc_str)
    if which.index > length(metadata.contracts)
        if which.index == 2
            error(chomp("""
                  no second contract associated with: $(full_name)
                  use: @computation Contract(...) Contract(...) function $(full_name)(...)
                  """))
        else
            error(chomp("""  # UNTESTED
                  no third contract associated with: $(full_name)
                  use: @computation Contract(...) Contract(...) Contract(...) function $(full_name)(...)
                  """))
        end
    end
    # Which package the documentation is being built for, which is what says whether the links of the contract's
    # descriptions are local to it or point into another package.
    in_module = parentmodule(Docs.resolve(doc_str.data[:binding]))
    contract_documentation(metadata.contracts[which.index], buffer, in_module)
    return nothing
end

"""
When using [`@computation`](@ref):

    '''
    ...
    # Contract
    ...
    \$(CONTRACT)
    ...
    '''
    @computation Contract(...) function something(daf::DafWriter, ...)
        return ...
    end

Then `\$(CONTRACT)` will be expanded with a description of the [`Contract`](@ref). This is based on
`DocStringExtensions`.

!!! note

    The first argument of the function must be a [`DafWriter`](@ref), which the contract will be applied to.
"""
const CONTRACT = ContractDocumentation(1)

"""
Same as [`CONTRACT`](@ref), but reference the contract for the 1st `Daf` argument for a [`@computation`](@ref) with two
such arguments.
"""
const CONTRACT1 = ContractDocumentation(1)

"""
Same as [`CONTRACT`](@ref), but reference the contract for the 2nd `Daf` argument for a [`@computation`](@ref) with two
such arguments.
"""
const CONTRACT2 = ContractDocumentation(2)

"""
Same as [`CONTRACT2`](@ref), but reference the contract for the 3rd `Daf` argument for a [`@computation`](@ref) with
three such arguments.
"""
const CONTRACT3 = ContractDocumentation(3)

"""
    function_contract(func::Function[, index::Integer = 1])::Contract

Access the contract of a function annotated by [`@computation`](@ref). By default the first contract is returned. If the
[`@computation`](@ref) has two contracts, you can specify the `index` of the contract to return.
"""
function function_contract(func::Function, index::Integer = 1)::Contract
    _, _, metadata = function_metadata(func)
    return metadata.contracts[index]
end

end # module
