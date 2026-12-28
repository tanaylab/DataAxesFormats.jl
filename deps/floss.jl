using Random
using TOML

using Base.JuliaSyntax: @K_str, children, is_prefix_call, kind, parseall, source_line, sourcetext, SyntaxNode

include("package_methods.jl")

PACKAGE_NAME = TOML.parsefile("Project.toml")["name"]

# The module-level assignments of a file which are neither `const` nor typed (`name::Type = value`), as `(line_number,
# name)`. A function which uses such a variable looks it up at run time, and can't infer its type. So a type alias must
# be `const`, and a setting must be typed.
function untyped_module_variables(path::AbstractString)::Vector{Tuple{Int, String}}
    untyped = Tuple{Int, String}[]
    collect_untyped_module_variables!(untyped, parseall(SyntaxNode, read(path, String); filename = path))
    return untyped
end

function collect_untyped_module_variables!(untyped::Vector{Tuple{Int, String}}, node::SyntaxNode)::Nothing
    node_kind = kind(node)
    if node_kind in (K"toplevel", K"module", K"block")
        for child in children(node)
            collect_untyped_module_variables!(untyped, child)
        end
    elseif node_kind == K"doc"
        collect_untyped_module_variables!(untyped, children(node)[end])
    elseif node_kind == K"=" && kind(children(node)[1]) in (K"Identifier", K"curly")
        push!(untyped, (source_line(node), sourcetext(children(node)[1])))
    end
    return nothing
end

# The comprehensions of a file whose element type isn't static, as `(line_number, problem)`. An untyped comprehension
# (`[f(x) for x in xs]`) takes the join of its elements' types, so elements of two types give an abstract element type
# (e.g., `Integer` from `UInt16` and `Int`), and every access to it is untyped. An element type computed at run time
# (`eltype(xs)[f(x) for x in xs]`) makes every element be stored through dynamic dispatch, which boxes it. A static
# element type is a literal type or a type parameter: it has no calls, and its names are capitalized and aren't
# assigned in the file (except as `const`). A run-time element type is made static by a function barrier, a function
# whose parameter's type gives it as a type parameter.
function unstatic_comprehensions(path::AbstractString)::Vector{Tuple{Int, String}}
    unstatic = Tuple{Int, String}[]
    root = parseall(SyntaxNode, read(path, String); filename = path)
    assigned_names = Set{String}()
    collect_assigned_names!(assigned_names, root)
    collect_unstatic_comprehensions!(unstatic, assigned_names, root)
    return unstatic
end

function collect_assigned_names!(assigned_names::Set{String}, node::SyntaxNode)::Nothing
    node_children = children(node)
    if node_children === nothing || kind(node) == K"const"
        return nothing
    end
    if kind(node) == K"=" && kind(node_children[1]) == K"Identifier"
        push!(assigned_names, sourcetext(node_children[1]))
    end
    for child in node_children
        collect_assigned_names!(assigned_names, child)
    end
    return nothing
end

function collect_unstatic_comprehensions!(
    unstatic::Vector{Tuple{Int, String}},
    assigned_names::Set{String},
    node::SyntaxNode,
)::Nothing
    node_children = children(node)
    if node_children === nothing
        return nothing
    end
    text = first(replace(sourcetext(node), r"\s+" => " "), 80)
    if kind(node) == K"comprehension"
        push!(unstatic, (source_line(node), "Comprehension without an element type: $(text)"))
    elseif kind(node) == K"typed_comprehension" && !is_static_type(node_children[1], assigned_names)
        push!(unstatic, (source_line(node), "Comprehension element type is computed at run time: $(text)"))
    end
    for child in node_children
        collect_unstatic_comprehensions!(unstatic, assigned_names, child)
    end
    return nothing
end

# The comparisons of a file with the empty string (`value == ""`, `values .!= ""`, etc.), as `(line_number, problem)`.
# Broadcasting `==` over a NamedArray of abstract strings fails in NamedArrays, and `===` is false for an empty string
# which isn't a `String`. So emptiness is tested with `isempty` (or `isempty.` for an array).
function empty_string_comparisons(path::AbstractString)::Vector{Tuple{Int, String}}
    comparisons = Tuple{Int, String}[]
    collect_empty_string_comparisons!(comparisons, parseall(SyntaxNode, read(path, String); filename = path))
    return comparisons
end

function collect_empty_string_comparisons!(comparisons::Vector{Tuple{Int, String}}, node::SyntaxNode)::Nothing
    node_children = children(node)
    if node_children === nothing
        return nothing
    end
    if kind(node) in (K"call", K"dotcall") &&
       length(node_children) == 3 &&
       sourcetext(node_children[2]) in ("==", "!=", "===", "!==") &&
       (is_empty_string(node_children[1]) || is_empty_string(node_children[3]))
        text = first(strip(replace(sourcetext(node), r"\s+" => " ")), 80)
        push!(comparisons, (source_line(node), "Comparison with the empty string instead of isempty: $(text)"))
    end
    for child in node_children
        collect_empty_string_comparisons!(comparisons, child)
    end
    return nothing
end

function is_empty_string(node::SyntaxNode)::Bool
    return kind(node) == K"string" && sourcetext(node) == "\"\""
end

# The plain `@turbo` and `@tturbo` loops of a file, as `(line_number, problem)` (`JULIA_RULES.md` item 16). Such a loop
# silently truncates `Int64` and `UInt64` values to 32 bits when its arrays and reductions promote to a 4-byte type. So
# every loop uses TanayLabUtilities' `@checked_turbo`, which runs a plain loop instead.
function plain_turbo_loops(path::AbstractString)::Vector{Tuple{Int, String}}
    loops = Tuple{Int, String}[]
    collect_plain_turbo_loops!(loops, parseall(SyntaxNode, read(path, String); filename = path))
    return loops
end

function collect_plain_turbo_loops!(loops::Vector{Tuple{Int, String}}, node::SyntaxNode)::Nothing
    node_children = children(node)
    if node_children === nothing
        return nothing
    end
    if kind(node) == K"macrocall"
        name = node_children[1]
        if kind(name) == K"."
            name = children(name)[end]
        end
        if kind(name) == K"MacroName" && sourcetext(name) in ("turbo", "tturbo")
            push!(loops, (source_line(node), "Plain @$(sourcetext(name)) instead of @checked_turbo"))
        end
    end
    for child in node_children
        collect_plain_turbo_loops!(loops, child)
    end
    return nothing
end

# The `@nospecialize` of unnamed arguments in a file (`@nospecialize(::T)` or `@nospecialize(_::T)`), as `(line_number,
# problem)`. Julia ignores them, so the argument is still specialized (`JULIA_RULES.md` item 20).
function unnamed_nospecialize_arguments(path::AbstractString)::Vector{Tuple{Int, String}}
    unnamed = Tuple{Int, String}[]
    collect_unnamed_nospecialize_arguments!(unnamed, parseall(SyntaxNode, read(path, String); filename = path))
    return unnamed
end

function collect_unnamed_nospecialize_arguments!(unnamed::Vector{Tuple{Int, String}}, node::SyntaxNode)::Nothing
    node_children = children(node)
    if node_children === nothing
        return nothing
    end
    if kind(node) == K"macrocall"
        name = node_children[1]
        if kind(name) == K"."
            name = children(name)[end]
        end
        if kind(name) == K"MacroName" &&
           sourcetext(name) == "nospecialize" &&
           any(is_unnamed_argument, node_children[2:end])
            text = first(strip(replace(sourcetext(node), r"\s+" => " ")), 80)
            push!(unnamed, (source_line(node), "@nospecialize of an unnamed argument does nothing: $(text)"))
        end
    end
    for child in node_children
        collect_unnamed_nospecialize_arguments!(unnamed, child)
    end
    return nothing
end

# Whether a node is an unnamed argument (`::T` or `_::T`), with or without a default value.
function is_unnamed_argument(node::SyntaxNode)::Bool
    if kind(node) == K"=" && children(node) !== nothing
        node = children(node)[1]
    end
    if kind(node) != K"::" || children(node) === nothing
        return false
    end
    argument_children = children(node)
    return length(argument_children) == 1 || sourcetext(argument_children[1]) == "_"
end

# The conversions of a file to a sparse array, as `(line_number, problem)`. A conversion is a call of `SparseVector` or
# `SparseMatrixCSC` with one positional argument, unless it gives both type parameters (`{Tv, Ti}`). TanayLabUtilities'
# `sparse_vector` and `sparse_matrix_csc` choose the smallest index type and infer their result type, so code converts
# through them. Construction from parts (`SparseVector(n, nzind, nzval)`) isn't reported.
function raw_sparse_conversions(path::AbstractString)::Vector{Tuple{Int, String}}
    conversions = Tuple{Int, String}[]
    collect_raw_sparse_conversions!(conversions, parseall(SyntaxNode, read(path, String); filename = path))
    return conversions
end

function collect_raw_sparse_conversions!(conversions::Vector{Tuple{Int, String}}, node::SyntaxNode)::Nothing
    node_children = children(node)
    if node_children === nothing
        return nothing
    end
    # The signature of a method definition isn't a call. Calls in it (e.g. in default values) aren't checked.
    if kind(node) == K"function" || (kind(node) == K"=" && is_signature(node_children[1]))
        node_children = node_children[2:end]
    elseif kind(node) == K"call"
        callee = node_children[1]
        n_type_parameters = 0
        if kind(callee) == K"curly"
            n_type_parameters = length(children(callee)) - 1
            callee = children(callee)[1]
        end
        if kind(callee) == K"."
            callee = children(callee)[end]
        end
        positional_arguments = filter(child -> !(kind(child) in (K"parameters", K"=")), node_children[2:end])
        if kind(callee) == K"Identifier" &&
           sourcetext(callee) in ("SparseVector", "SparseMatrixCSC") &&
           n_type_parameters != 2 &&
           length(positional_arguments) == 1 &&
           kind(positional_arguments[1]) != K"..."
            text = first(strip(replace(sourcetext(node), r"\s+" => " ")), 80)
            push!(
                conversions,
                (source_line(node), "Raw sparse conversion instead of sparse_vector or sparse_matrix_csc: $(text)"),
            )
        end
    end
    for child in node_children
        collect_raw_sparse_conversions!(conversions, child)
    end
    return nothing
end

function is_static_type(node::SyntaxNode, assigned_names::Set{String})::Bool
    node_kind = kind(node)
    if node_kind == K"Identifier"
        name = sourcetext(node)
        return isuppercase(first(name)) && !(name in assigned_names)
    elseif node_kind == K"Integer"
        return true
    elseif node_kind in (K"curly", K".", K"<:", K">:")
        return all(child -> is_static_type(child, assigned_names), children(node))
    else
        return false
    end
end

# The dependencies in the `[deps]` of a project file which no `using` or `import` in the files under the directories
# loads, as `(line_number, problem)`. This includes the statements in quoted code, such as `@eval using Name`. The
# `exempt` packages are never reported. Each problem gives the command which removes the dependency.
function unused_dependencies(
    project_path::AbstractString,
    directories::AbstractVector{<:AbstractString},
    exempt::Set{String},
)::Vector{Tuple{Int, String}}
    loaded = Set{String}()
    for directory in directories, (root, _, file_names) in walkdir(directory)
        for file_name in file_names
            if endswith(file_name, ".jl")
                path = joinpath(root, file_name)
                collect_loaded_packages!(loaded, parseall(SyntaxNode, read(path, String); filename = path))
            end
        end
    end

    unused = Tuple{Int, String}[]
    is_in_deps = false
    for (line_number, line_text) in enumerate(readlines(project_path))
        section_match = match(r"^\s*\[(.*)\]\s*$", line_text)
        if section_match !== nothing
            is_in_deps = section_match.captures[1] == "deps"
        elseif is_in_deps
            name_match = match(r"^\s*([A-Za-z_][A-Za-z0-9_]*)\s*=", line_text)
            if name_match !== nothing && !(name_match.captures[1] in loaded) && !(name_match.captures[1] in exempt)
                name = name_match.captures[1]
                push!(unused, (line_number, "Dependency is never loaded: $(name); remove it with Pkg.rm(\"$(name)\")"))
            end
        end
    end
    return unused
end

# A `using` or `import` names a package by the first identifier of its module path. A relative path (`using .Inner`)
# and an interpolated one (`@eval using $(name)`) name no package. After a `:`, only the first path is a module.
function collect_loaded_packages!(loaded::Set{String}, node::SyntaxNode)::Nothing
    node_children = children(node)
    if node_children === nothing
        return nothing
    end
    if kind(node) in (K"using", K"import")
        for child in node_children
            module_path = kind(child) in (K":", K"as") ? children(child)[1] : child
            path_children = children(module_path)
            if kind(module_path) == K"importpath" && kind(path_children[1]) == K"Identifier"
                push!(loaded, sourcetext(path_children[1]))
            end
        end
    else
        for child in node_children
            collect_loaded_packages!(loaded, child)
        end
    end
    return nothing
end

# The direct calls in the file of a package's precompile workload to functions (or types) of the `lab_modules`, as
# `(line_number, problem)`. A user's call is a dynamic call, so the workload calls each of them through
# `Core.invokelatest`. A small function called directly is inlined into the workload, and then its own compiled code
# isn't cached. Each callee is resolved by its name in the `workloads_module`. The workload's own functions (those of
# the `workloads_module`) are called directly. A callee which isn't a name (e.g. a variable holding a function) isn't
# checked.
function direct_workload_calls(
    path::AbstractString,
    workloads_module::Module,
    lab_modules::Set{Module},
)::Vector{Tuple{Int, String}}
    calls = Tuple{Int, String}[]
    collect_direct_workload_calls!(
        calls,
        workloads_module,
        lab_modules,
        parseall(SyntaxNode, read(path, String); filename = path),
    )
    return calls
end

function collect_direct_workload_calls!(
    calls::Vector{Tuple{Int, String}},
    workloads_module::Module,
    lab_modules::Set{Module},
    node::SyntaxNode,
)::Nothing
    node_children = children(node)
    if node_children === nothing
        return nothing
    end
    # The signature of a method definition isn't a call. Calls in it (e.g. in default values) aren't checked.
    if kind(node) == K"function" || (kind(node) == K"=" && is_signature(node_children[1]))
        node_children = node_children[2:end]
    elseif kind(node) in (K"call", K"dotcall") && is_prefix_call(node)
        callee = resolved_name(workloads_module, node_children[1])
        if callee isa Union{Function, Type}
            callee_module = parentmodule(callee)
            if callee_module !== workloads_module && is_in_modules(callee_module, lab_modules)
                callee_name = sourcetext(node_children[1])
                problem = "Workload calls directly instead of through Core.invokelatest: $(callee_name)"
                push!(calls, (source_line(node), problem))
            end
        end
    end
    for child in node_children
        collect_direct_workload_calls!(calls, workloads_module, lab_modules, child)
    end
    return nothing
end

# Whether the left side of an assignment is the signature of a method definition, such as `f(x)`, `f(x)::T` or
# `f(x::T) where {T}`.
function is_signature(node::SyntaxNode)::Bool
    node_kind = kind(node)
    if node_kind == K"call"
        return true
    elseif node_kind in (K"::", K"where")
        return is_signature(children(node)[1])
    else
        return false
    end
end

# The value that a name (`f`, `A.B.f`, or the `T` of `T{Int}`) has in a module, or `nothing` if it has none.
function resolved_name(name_module::Module, node::SyntaxNode)::Any
    node_kind = kind(node)
    if node_kind == K"Identifier"
        name = Symbol(sourcetext(node))
        return isdefined(name_module, name) ? getfield(name_module, name) : nothing
    elseif node_kind == K"curly"
        return resolved_name(name_module, children(node)[1])
    elseif node_kind == K"." && length(children(node)) == 2 && kind(children(node)[2]) == K"Identifier"
        parent_value = resolved_name(name_module, children(node)[1])
        name = Symbol(sourcetext(children(node)[2]))
        return parent_value isa Module && isdefined(parent_value, name) ? getfield(parent_value, name) : nothing
    else
        return nothing
    end
end

# Whether a module is one of the `modules` or nested in one of them.
function is_in_modules(inner_module::Module, modules::Set{Module})::Bool
    while true
        if inner_module in modules
            return true
        end
        outer_module = parentmodule(inner_module)
        if outer_module === inner_module
            return false
        end
        inner_module = outer_module
    end
end

# The local variables which closures capture in a `Core.Box`, in the methods of the `modules` defined in the `paths`, as
# `(path, line_number, name)`. A variable is boxed when a closure captures it and it is assigned more than once. Each
# access of a boxed variable is untyped. The line is that of its first assignment in the method's body. A variable which
# is only assigned in closures is reported at the start of its scope.
function boxed_variables(modules::Set{Module}, paths::Set{String})::Vector{Tuple{String, Int, String}}
    boxed = Set{Tuple{String, Int, String}}()
    foreach_package_method(modules, paths) do method, path
        collect_boxed_variables!(boxed, method, path)
        return nothing
    end
    return sort!(collect(boxed))
end

# A boxed variable is created by `slot = Core.Box()` (or `Core.Box(argument)`) at the start of its scope. Each
# assignment to it is a `Core.setfield!(box, :contents, value)`, where the `box` is the slot or an SSA value loading it.
function collect_boxed_variables!(boxed::Set{Tuple{String, Int, String}}, method::Method, path::String)::Nothing
    code = Base.uncompressed_ir(method)
    line_per_slot = Dict{Int, Int}()
    for (position, statement) in enumerate(code.code)
        if statement isa Expr && statement.head == :(=) && is_call_of(statement.args[2], :Box)
            line_per_slot[statement.args[1].id] = statement_line(code, method, position, method.line)
        end
    end
    first_assignment_line_per_slot = Dict{Int, Int}()
    for (position, statement) in enumerate(code.code)
        if is_call_of(statement, :setfield!) && statement.args[3] == QuoteNode(:contents)
            slot = statement.args[2]
            if slot isa Core.SSAValue
                slot = code.code[slot.id]
            end
            if slot isa Core.SlotNumber && haskey(line_per_slot, slot.id)
                line_number = statement_line(code, method, position, line_per_slot[slot.id])
                first_assignment_line_per_slot[slot.id] =
                    min(line_number, get(first_assignment_line_per_slot, slot.id, line_number))
            end
        end
    end
    for (slot, line_number) in line_per_slot
        push!(boxed, (path, get(first_assignment_line_per_slot, slot, line_number), String(code.slotnames[slot])))
    end
    return nothing
end

function is_call_of(statement::Any, name::Symbol)::Bool
    return statement isa Expr && statement.head == :call && statement.args[1] == GlobalRef(Core, name)
end

function statement_line(code::Core.CodeInfo, method::Method, position::Integer, default_line::Integer)::Int
    for line_info in Base.IRShow.buildLineInfoNode(code.debuginfo, method, position)
        if line_info.file == method.file
            return Int(line_info.line)
        end
    end
    return Int(default_line)
end

# The uses of the global random generator in the methods of the `modules` defined in the `paths`, as `(path,
# line_number, problem)`. The global generator's state depends on everything that ran before it, so a result which
# depends on it isn't reproducible. Reported are:
#
#   - A call which doesn't pass a generator to a function which accepts one. A function accepts a generator if some
#     method of it takes an `rng` keyword, or a first positional argument of type `AbstractRNG`. This includes
#     broadcasts (`rand.(...)`) and splatted calls (`rand(arguments...)`, checked when the first argument is given
#     explicitly).
#   - Passing such a function as a value (`map(rand, ...)`), since its calls can't be checked.
#   - Calling `default_rng()`.
#
# A generator is a variable or a field named `rng` or `..._rng`. A call passes one as its `rng` keyword, or in any
# positional argument. Not seen: a function which uses the global generator internally without accepting one, a
# generator under another name, a callee held in a variable, a constructor passed as a value, the files under
# subdirectories of `src`, and `@generated` functions.
function global_random_generator_uses(modules::Set{Module}, paths::Set{String})::Vector{Tuple{String, Int, String}}
    uses = Set{Tuple{String, Int, String}}()
    accepts_per_callee = IdDict{Any, Tuple{Bool, Bool}}()
    foreach_package_method(modules, paths) do method, path
        # The methods which apply the keyword arguments' defaults are generated, and call `default_rng()` for them.
        signature = Base.unwrap_unionall(method.sig)
        is_keyword_call_method = signature isa DataType && signature.parameters[1] === typeof(Core.kwcall)
        if !is_keyword_call_method && isempty(Base.kwarg_decl(method))
            collect_global_random_generator_uses!(uses, accepts_per_callee, method, path)
        end
        return nothing
    end
    return sort!(collect(uses))
end

# Keywords forwarded by `kwargs...` are merged into a named tuple whose names aren't known, so such a call isn't
# checked. Nor is the plain call of the same callee which the lowering adds for when the forwarded keywords are empty.
# A keyword function's generated methods pass the defaults to its body (named `#name#...`), so a method which calls
# such a body isn't checked either.
function collect_global_random_generator_uses!(
    uses::Set{Tuple{String, Int, String}},
    accepts_per_callee::IdDict{Any, Tuple{Bool, Bool}},
    method::Method,
    path::String,
)::Nothing
    code = Base.uncompressed_ir(method)
    forwarded_callees = Set{Any}()
    for statement in code.code
        expression = unassigned_expression(statement)
        if !(expression isa Expr && expression.head == :call)
            continue
        end
        callee = resolved_callee(code, expression.args[1])
        if callee isa Function && startswith(String(nameof(callee)), "#")
            return nothing
        end
        if is_call_of(expression, :kwcall) && keyword_names_and_values(code, expression.args[2]) === nothing
            push!(forwarded_callees, resolved_callee(code, expression.args[3]))
        end
    end

    for (position, statement) in enumerate(code.code)
        statement = unassigned_expression(statement)
        if !(statement isa Expr && statement.head == :call)
            continue
        end
        callee_position, keywords, first_argument = call_parts(code, statement)
        callee = resolved_callee(code, statement.args[callee_position])
        line_number = statement_line(code, method, position, method.line)

        if callee === Random.default_rng
            push!(uses, (path, line_number, "Global random generator is used: default_rng"))
        elseif is_checked_callee(callee) && !(callee_position == 1 && callee in forwarded_callees)
            does_accept_keyword, does_accept_positional = cached_accepts_random_generator(accepts_per_callee, callee)
            arguments = statement.args[(callee_position + 1):end]
            if (does_accept_keyword || does_accept_positional) &&
               !passes_random_generator(code, keywords, arguments, first_argument, does_accept_positional)
                push!(uses, (path, line_number, "Call doesn't pass a random generator: $(nameof(callee))"))
            end
        end

        # A type passed as an argument is data (`convert(T, x)`, `Tuple{T, Int}`), not a constructor passed as a value.
        for argument in statement.args[(callee_position + 1):end]
            passed = resolved_callee(code, argument)
            if passed isa Function &&
               is_checked_callee(passed) &&
               any(cached_accepts_random_generator(accepts_per_callee, passed))
                problem = "Function which accepts a random generator is passed as a value: $(nameof(passed))"
                push!(uses, (path, line_number, problem))
            end
        end
    end
    return nothing
end

# The parts of a call: the position of its callee in the call's arguments, its keywords' named tuple (`nothing` if it
# has none), and its first positional argument (`nothing` if it has none, `missing` if it isn't known). A keyword call
# is `Core.kwcall(NamedTuple{names}(Core.tuple(values...)), callee, arguments...)`. A splatted call is
# `Core._apply_iterate(iterate, callee, arguments...)`, whose arguments are collections. A broadcast is
# `Base.broadcasted(callee, arguments...)`. A call through `invokelatest(callee, arguments...)` is a call of its callee.
function call_parts(code::Core.CodeInfo, statement::Expr)::Tuple{Int, Any, Any}
    if is_call_of(statement, :kwcall)
        callee_position = 3
        keywords = statement.args[2]
    elseif is_call_of(statement, :_apply_iterate)
        first_collection = get(statement.args, 4, nothing)
        first_collection = first_collection isa Core.SSAValue ? code.code[first_collection.id] : first_collection
        if first_collection isa Tuple && !isempty(first_collection)
            return (3, nothing, first_collection[1])
        elseif is_call_of(first_collection, :tuple) && length(first_collection.args) >= 2
            return (3, nothing, first_collection.args[2])
        else
            return (3, nothing, missing)
        end
    elseif resolved_callee(code, statement.args[1]) === Base.broadcasted
        return (2, nothing, get(statement.args, 3, nothing))
    else
        callee_position = 1
        keywords = nothing
    end
    if resolved_callee(code, statement.args[callee_position]) in (Core.invokelatest, Base.invokelatest)
        callee_position += 1
    end
    return (callee_position, keywords, get(statement.args, callee_position + 1, nothing))
end

# Whether a callee is a function or a data type (a constructor), and isn't the body of a keyword function.
function is_checked_callee(callee::Any)::Bool
    return (callee isa Function || (callee isa Type && Base.unwrap_unionall(callee) isa DataType)) &&
           !startswith(String(nameof(callee)), "#")
end

# Whether a call passes a random generator: as its `rng` keyword, or as one of its positional `arguments`. The
# `first_argument` (from `call_parts`) also covers a splatted call, whose `arguments` are collections. It counts only if
# the callee accepts a generator there. A call whose keywords' names or first argument aren't known counts as passing
# one.
function passes_random_generator(
    code::Core.CodeInfo,
    keywords::Any,
    arguments::AbstractVector,
    first_argument::Any,
    does_accept_positional::Bool,
)::Bool
    if keywords !== nothing
        names_and_values = keyword_names_and_values(code, keywords)
        if names_and_values === nothing
            return true
        end
        names, values = names_and_values
        rng_position = findfirst(==(:rng), names)
        if rng_position !== nothing
            return is_random_generator(code, values[rng_position])
        end
    end
    if any(argument -> is_random_generator(code, argument), arguments)
        return true
    end
    if !does_accept_positional
        return false
    end
    return first_argument === missing || (first_argument !== nothing && is_random_generator(code, first_argument))
end

# A statement's expression, without the assignment of its value to a variable if it has one.
function unassigned_expression(statement::Any)::Any
    return statement isa Expr && statement.head == :(=) ? statement.args[2] : statement
end

function cached_accepts_random_generator(
    accepts_per_callee::IdDict{Any, Tuple{Bool, Bool}},
    callee::Union{Function, Type},
)::Tuple{Bool, Bool}
    return get!(accepts_per_callee, callee) do
        return accepts_random_generator(callee)
    end
end

# Whether some method of the `callee` takes an `rng` keyword, and whether some method takes a first positional argument
# of type `AbstractRNG`.
function accepts_random_generator(callee::Union{Function, Type})::Tuple{Bool, Bool}
    does_accept_keyword = false
    does_accept_positional = false
    for callee_method in methods(callee)
        does_accept_keyword |= :rng in Base.kwarg_decl(callee_method)
        signature = Base.unwrap_unionall(callee_method.sig)
        if signature isa DataType && length(signature.parameters) >= 2
            first_parameter = signature.parameters[2]
            if first_parameter isa TypeVar
                first_parameter = first_parameter.ub
            end
            does_accept_positional |= first_parameter === Random.AbstractRNG
        end
    end
    return (does_accept_keyword, does_accept_positional)
end

# The global a value of the lowered code refers to, such as a call's callee or a type: a global (`f`) or a module's
# global (`M.f`, `M.N.T`). Anything else is `nothing`.
function resolved_callee(code::Core.CodeInfo, value::Any)::Any
    if value isa Core.SSAValue
        value = code.code[value.id]
    end
    if value isa GlobalRef
        return isdefined(value.mod, value.name) ? getglobal(value.mod, value.name) : nothing
    end
    if is_property_call(value)
        parent = resolved_callee(code, value.args[2])
        name = value.args[3]
        if parent isa Module && name isa QuoteNode && isdefined(parent, name.value)
            return getglobal(parent, name.value)
        end
    end
    return nothing
end

# Whether a value of the lowered code is a property access (`x.name`), which is how `M.f` is lowered.
function is_property_call(value::Any)::Bool
    return value isa Expr && value.head == :call && value.args[1] == GlobalRef(Base, :getproperty)
end

# The names and values of a keyword call's named tuple, or `nothing` if the names aren't a literal tuple.
function keyword_names_and_values(code::Core.CodeInfo, value::Any)::Union{Tuple{Tuple, Vector{Any}}, Nothing}
    construction = value isa Core.SSAValue ? code.code[value.id] : value
    if !(construction isa Expr && construction.head == :call && length(construction.args) == 2)
        return nothing
    end
    named_tuple_type = construction.args[1]
    named_tuple_type = named_tuple_type isa Core.SSAValue ? code.code[named_tuple_type.id] : named_tuple_type
    if !(is_call_of(named_tuple_type, :apply_type) && named_tuple_type.args[2] == GlobalRef(Core, :NamedTuple))
        return nothing
    end
    names = named_tuple_type.args[3]
    names = names isa Core.SSAValue ? code.code[names.id] : names
    names = names isa QuoteNode ? names.value : names
    values = construction.args[2]
    values = values isa Core.SSAValue ? code.code[values.id] : values
    if !(names isa Tuple && is_call_of(values, :tuple))
        return nothing
    end
    return (names, values.args[2:end])
end

# Whether a value is a variable named `rng` or `..._rng`: an argument or a local, a captured variable of a closure, or
# a field of that name (`x.rng`).
function is_random_generator(code::Core.CodeInfo, value::Any)::Bool
    if value isa Core.SSAValue
        value = code.code[value.id]
    end
    if value isa Expr && value.head == :(=)
        value = value.args[1]
    end
    if value isa Core.SlotNumber
        return is_random_generator_name(code.slotnames[value.id])
    end
    if is_call_of(value, :getfield) ||
       (value isa Expr && value.head == :call && value.args[1] == GlobalRef(Base, :getproperty))
        field = value.args[3]
        field = field isa QuoteNode ? field.value : field
        return field isa Symbol && is_random_generator_name(field)
    end
    return false
end

function is_random_generator_name(name::Symbol)::Bool
    return name == :rng || endswith(String(name), "_rng")
end

# The calls on values of unknown type in the methods of the `modules` defined in the `paths`, as `(path, line_number,
# problem)` (`JULIA_RULES.md` item 21). Such a value is the result of a call of a function of the `source_module` whose
# declared return type is neither concrete nor a `reader_type` (a `Daf` object), or of indexing an argument declared as
# a `reader_type` (a query). It may only be passed on: to a function of the `source_module`, to `Core.invokelatest` (a
# barrier), to a builtin (e.g. into a tuple), or returned. Any other call on it is reported. So is a call on a value
# computed from it by an allowed call, or held in a variable, and a closure capturing it. A typeassert to a concrete
# type, or to a `reader_type`, gives a value of known type.
#
# A function of the `modules` which returns a value of unknown type is also a source of such values, and so is a call
# given such a function.
#
# Passing such a value to a `@nospecialize` parameter of a method of the package (for a keyword argument, of the body of
# the method with keyword arguments) isn't a call on it: the method is compiled once, for every type of the parameter.
# Instead, that method is checked with the parameter as a value of unknown type, unless its declared type is of known
# type. The call is reported if any method it may call, by its number of arguments, isn't such a method. A method of
# the package is defined in the `paths`, or is one of the `modules`' methods without a file, which a macro generates
# (e.g. the outer function of `@documented`). The problems of the latter are reported at the call which gives it the
# value, as it has no lines of its own.
#
# So the methods are checked again until no more such functions or parameters are found.
#
# Not seen: a value of unknown type from any other source (e.g. an abstract field), and the other arguments of a method.
function unknown_type_calls(
    modules::Set{Module},
    paths::Set{String},
    source_module::Module,
    reader_type::Type,
)::Vector{Tuple{String, Int, String}}
    context = UnknownTypeContext(
        modules,
        paths,
        source_module,
        reader_type,
        IdDict{Any, Bool}(),
        Base.IdSet{Any}(),
        IdDict{Method, Set{Int}}(),
        IdDict{Method, Tuple{String, Int}}(),
    )
    while true
        calls = Set{Tuple{String, Int, String}}()
        did_find_function = false
        unknown_slots_count = sum(length, values(context.unknown_slots_per_method); init = 0)
        function check_method(method::Method, path::String, call_site::Union{Tuple{String, Int}, Nothing})::Nothing
            is_unknown_return = collect_unknown_type_calls!(calls, context, method, path, call_site)
            returning_function = method_function(method)
            if is_unknown_return &&
               returning_function !== nothing &&
               !(returning_function in context.unknown_return_functions)
                push!(context.unknown_return_functions, returning_function)
                did_find_function = true
            end
            return nothing
        end
        foreach_package_method(modules, paths) do method, path
            return check_method(method, path, nothing)
        end
        for (method, call_site) in collect(context.call_site_per_method)
            check_method(method, call_site[1], call_site)
        end
        if !did_find_function && sum(length, values(context.unknown_slots_per_method); init = 0) == unknown_slots_count
            return sort!(collect(calls))
        end
    end
end

# What the check of the calls on values of unknown type knows (see `unknown_type_calls`), as it checks the methods
# again and again. The call site of a method without a file is the first call which gives it a value of unknown type.
struct UnknownTypeContext
    modules::Set{Module}
    paths::Set{String}
    source_module::Module
    reader_type::Type
    is_known_return_per_callee::IdDict{Any, Bool}
    unknown_return_functions::Base.IdSet{Any}
    unknown_slots_per_method::IdDict{Method, Set{Int}}
    call_site_per_method::IdDict{Method, Tuple{String, Int}}
end

# Whether a method of a function of the `modules` (or the body of one) belongs to the package: it is defined in the
# `paths`, or has no file, as a macro generated it (e.g. the outer function of `@documented`).
function is_package_method(method::Method, modules::Set{Module}, paths::Set{String})::Bool
    if method.file === :none
        return method.module in modules
    end
    return own_file_of(String(method.file)) in paths
end

# The function a method belongs to, or `nothing` for a closure which captures variables. The method which passes the
# keyword arguments of a call belongs to `Core.kwcall`, so it gives the function which is called.
function method_function(method::Method)::Any
    signature = Base.unwrap_unionall(method.sig)
    if !(signature isa DataType)
        return nothing
    end
    function_type = signature.parameters[1]
    if function_type === typeof(Core.kwcall) && length(signature.parameters) >= 3
        function_type = signature.parameters[3]
    end
    if function_type isa DataType && isdefined(function_type, :instance)
        return function_type.instance
    else
        return nothing
    end
end

# Collect the calls on values of unknown type in a method, and return whether it returns such a value. A method without
# a file reports its problems at the `call_site` which gives it such a value.
function collect_unknown_type_calls!(
    calls::Set{Tuple{String, Int, String}},
    context::UnknownTypeContext,
    method::Method,
    path::String,
    call_site::Union{Tuple{String, Int}, Nothing},
)::Bool
    reader_type = context.reader_type
    code = Base.uncompressed_ir(method)

    # The slots of the arguments declared as the `reader_type` (the first slot is the function itself).
    reader_slots = Set{Int}()
    signature = Base.unwrap_unionall(method.sig)
    if signature isa DataType
        for (slot, parameter) in enumerate(signature.parameters)
            parameter = parameter isa TypeVar ? parameter.ub : parameter
            if slot > 1 && parameter isa Type && parameter !== Union{} && parameter <: reader_type
                push!(reader_slots, slot)
            end
        end
    end

    # The conversions to a declared type, which the lowering adds for a declared return type or a typed variable:
    # `typeassert(convert(T, value), T)`.
    declared_conversion_positions = Set{Int}()
    for statement in code.code
        asserted = unassigned_expression(statement)
        if is_call_of(asserted, :typeassert) && asserted.args[2] isa Core.SSAValue
            converted_position = asserted.args[2].id
            converted = code.code[converted_position]
            if converted isa Expr &&
               converted.head == :call &&
               converted.args[1] == GlobalRef(Base, :convert) &&
               converted.args[2] == asserted.args[3]
                push!(declared_conversion_positions, converted_position)
            end
        end
    end

    tainted_values = Set{Int}()
    # The `@nospecialize` parameters given a value of unknown type by a call (see `unknown_type_calls`).
    entry_slots = get(context.unknown_slots_per_method, method, Set{Int}())
    # A slot holds a value of unknown type at a statement if it may on some path which reaches it. The lowering reuses
    # one unnamed slot for the value of each keyword argument in turn, so a slot which held such a value may later hold
    # a known one. The slots holding such values before each statement, and after it.
    predecessors_per_position, catch_positions = statement_predecessors(code)
    slots_before = [Set{Int}() for _ in code.code]
    slots_after = [Set{Int}() for _ in code.code]
    tainted_slots = Set{Int}()
    problem_per_position = Dict{Int, String}()
    is_tainted(value::Any)::Bool =
        (value isa Core.SSAValue && value.id in tainted_values) ||
        (value isa Core.SlotNumber && value.id in tainted_slots)

    # A loop may use a variable before the statement which taints it, so this repeats until nothing changes.
    did_change = true
    while did_change
        did_change = false
        for (position, statement) in enumerate(code.code)
            empty!(tainted_slots)
            if position == 1
                union!(tainted_slots, entry_slots)
            end
            for predecessor in predecessors_per_position[position]
                union!(tainted_slots, slots_after[predecessor])
            end
            if position in catch_positions
                # A `catch` block may be reached from any statement of its `try` block.
                foreach(slots -> union!(tainted_slots, slots), slots_after)
            end
            if tainted_slots != slots_before[position]
                slots_before[position] = copy(tainted_slots)
                did_change = true
            end

            expression = unassigned_expression(statement)
            is_result_tainted = false
            if expression isa Core.SSAValue || expression isa Core.SlotNumber
                is_result_tainted = is_tainted(expression)
            elseif position in declared_conversion_positions
                # Returning the value, or declaring its type, is allowed.
                is_result_tainted = any(is_tainted, expression.args[2:end])
            elseif expression isa Expr && expression.head == :call
                statement_site =
                    call_site === nothing ? (path, statement_line(code, method, position, method.line)) : call_site
                is_result_tainted, problem =
                    unknown_type_call_effect(code, expression, is_tainted, reader_slots, context, statement_site)
                if problem !== nothing && !haskey(problem_per_position, position)
                    problem_per_position[position] = problem
                    did_change = true
                end
            elseif expression isa Expr && expression.head == :new && any(is_tainted, expression.args[2:end])
                # A closure (or a struct) holding the value would use it with its type unknown.
                if !haskey(problem_per_position, position)
                    problem_per_position[position] = "Value of unknown type is captured by a closure"
                    did_change = true
                end
            end

            if statement isa Expr && statement.head == :(=) && statement.args[1] isa Core.SlotNumber
                if is_result_tainted
                    push!(tainted_slots, statement.args[1].id)
                else
                    delete!(tainted_slots, statement.args[1].id)
                end
            elseif is_result_tainted
                did_change |= !(position in tainted_values)
                push!(tainted_values, position)
            end
            if tainted_slots != slots_after[position]
                slots_after[position] = copy(tainted_slots)
                did_change = true
            end
        end
    end

    for (position, problem) in problem_per_position
        if call_site === nothing
            push!(calls, (path, statement_line(code, method, position, method.line), problem))
        else
            push!(calls, (call_site[1], call_site[2], problem))
        end
    end
    # A declared return type of known type makes the returned value known, though its slot holds the value of unknown
    # type before it is converted.
    return any(enumerate(code.code)) do (position, statement)
        if !(statement isa Core.ReturnNode && isdefined(statement, :val))
            return false
        end
        returned = statement.val
        if !(
            (returned isa Core.SSAValue && returned.id in tainted_values) ||
            (returned isa Core.SlotNumber && returned.id in slots_before[position])
        )
            return false
        end
        declared_type = returned_asserted_type(code, position)
        return declared_type === nothing || !is_known_type_value(code, declared_type, reader_type)
    end
end

# The positions of the statements of the lowered `code` which may run right before each one, and the positions where a
# `catch` block starts.
function statement_predecessors(code::Core.CodeInfo)::Tuple{Vector{Vector{Int}}, Set{Int}}
    predecessors_per_position = [Int[] for _ in code.code]
    catch_positions = Set{Int}()
    for (position, statement) in enumerate(code.code)
        if statement isa Core.GotoNode
            push!(predecessors_per_position[statement.label], position)
            continue
        elseif statement isa Core.ReturnNode
            continue
        elseif statement isa Core.GotoIfNot
            push!(predecessors_per_position[statement.dest], position)
        elseif statement isa Core.EnterNode && statement.catch_dest != 0
            push!(catch_positions, statement.catch_dest)
        end
        if position < length(code.code)
            push!(predecessors_per_position[position + 1], position)
        end
    end
    return (predecessors_per_position, catch_positions)
end

# Whether the result of a call is a value of unknown type, and the problem it is (or `nothing`). Only the first call on
# such a value is reported, so its result doesn't count as of unknown type. The `call_site` is where the call is
# reported, and where a method without a file it gives such a value reports its problems.
function unknown_type_call_effect(
    code::Core.CodeInfo,
    expression::Expr,
    is_tainted::Function,
    reader_slots::Set{Int},
    context::UnknownTypeContext,
    call_site::Tuple{String, Int},
)::Tuple{Bool, Union{String, Nothing}}
    source_module = context.source_module
    reader_type = context.reader_type
    unknown_return_functions = context.unknown_return_functions
    # The named tuple of a keyword call's arguments only packs them, so the keyword call itself is checked.
    constructed = expression.args[1]
    constructed = constructed isa Core.SSAValue ? code.code[constructed.id] : constructed
    if is_call_of(constructed, :apply_type) && constructed.args[2] == GlobalRef(Core, :NamedTuple)
        return (any(is_tainted, expression.args[2:end]), nothing)
    end

    callee_position = 1
    if is_call_of(expression, :kwcall)
        callee_position = 3
    elseif is_call_of(expression, :_apply_iterate)
        callee_position = 3
    end
    callee = resolved_callee(code, expression.args[callee_position])
    arguments = expression.args[(callee_position + 1):end]
    if callee_position == 3 && is_call_of(expression, :kwcall)
        push!(arguments, expression.args[2])
    end

    is_source_callee = callee isa Function && is_source_function(callee, source_module)
    if is_source_callee && !cached_has_known_return(context.is_known_return_per_callee, callee, reader_type)
        return (true, nothing)
    end
    if callee === Base.getindex &&
       !isempty(arguments) &&
       arguments[1] isa Core.SlotNumber &&
       arguments[1].id in reader_slots
        return (true, nothing)
    end

    # A call given such a function (e.g. `map(f, ...)`, or the call of a wrapping macro's inner function) may return
    # what it returns.
    if !any(is_tainted, arguments)
        is_unknown_result =
            callee in unknown_return_functions ||
            any(argument -> resolved_callee(code, argument) in unknown_return_functions, arguments)
        return (is_unknown_result, nothing)
    end

    if callee === Core.typeassert
        return (!is_known_type_value(code, expression.args[3], reader_type), nothing)
    elseif callee === Core._typeof_captured_variable
        # The lowering of a closure computes the types of its captured variables. The capture itself is reported.
        return (false, nothing)
    elseif is_source_callee
        return (false, nothing)
    elseif callee === Core.invokelatest || callee isa Core.Builtin
        return (true, nothing)
    end

    unspecialized_slots =
        unspecialized_passed_slots(code, expression, is_tainted, callee, context.modules, context.paths)
    if unspecialized_slots === nothing
        name = callee === nothing ? "?" : String(nameof(callee))
        return (false, "Call on a value of unknown type: $(name)")
    end
    for (callee_method, slot) in unspecialized_slots
        signature = Base.unwrap_unionall(callee_method.sig)
        if !is_known_type(parameter_type(callee_method.sig, signature.parameters[slot]), reader_type)
            push!(get!(Set{Int}, context.unknown_slots_per_method, callee_method), slot)
            if callee_method.file === :none
                get!(context.call_site_per_method, callee_method, call_site)
            end
        end
    end
    # The method is inferred for its declared parameter types, so it may return a value of unknown type.
    return (callee in unknown_return_functions, nothing)
end

# The `@nospecialize` parameters which a call passes its values of unknown type to, as `(method, slot)`, or `nothing` if
# it passes any to another parameter (see `unknown_type_calls`). A slot is a position in the method's signature, where
# the function is at 1. Each method of the `callee` which takes as many arguments as the call passes counts, and none
# takes them as varargs. For a keyword call, each one's body (`Base.bodyfunction`) does, in which the parameters of the
# keyword arguments come first, then the function, then the positional ones. A splatted call isn't seen.
function unspecialized_passed_slots(
    code::Core.CodeInfo,
    expression::Expr,
    is_tainted::Function,
    callee::Any,
    modules::Set{Module},
    paths::Set{String},
)::Union{Vector{Tuple{Method, Int}}, Nothing}
    if !(callee isa Function) || is_call_of(expression, :_apply_iterate)
        return nothing
    end
    is_keyword_call = is_call_of(expression, :kwcall)
    arguments = expression.args[(is_keyword_call ? 4 : 2):end]
    tainted_names = Symbol[]
    if is_keyword_call
        names_and_values = keyword_names_and_values(code, expression.args[2])
        if names_and_values === nothing
            return nothing
        end
        names, values = names_and_values
        tainted_names = Symbol[name for (name, value) in zip(names, values) if is_tainted(value)]
    end
    tainted_indices = [index for (index, argument) in enumerate(arguments) if is_tainted(argument)]
    parameters_count = length(arguments) + 1

    slots = Tuple{Method, Int}[]
    for callee_method in methods(callee)
        signature = Base.unwrap_unionall(callee_method.sig)
        if !(signature isa DataType) || (callee_method.isva && parameters_count >= length(signature.parameters) - 1)
            return nothing
        end
        if length(signature.parameters) != parameters_count ||
           (is_keyword_call && isempty(Base.kwarg_decl(callee_method)))
            continue
        end
        if !is_package_method(callee_method, modules, paths)
            return nothing
        end
        if is_keyword_call
            body_function = Base.bodyfunction(callee_method)
            body_methods = body_function === nothing ? Method[] : collect(methods(body_function))
            if length(body_methods) != 1 || body_methods[1].isva
                return nothing
            end
            passed_method = body_methods[1]
            argument_names = Base.method_argnames(passed_method)
            passed_slots = Int[passed_method.nargs - length(arguments) + index for index in tainted_indices]
            for name in tainted_names
                slot = findfirst(==(name), argument_names)
                if slot === nothing
                    return nothing
                end
                push!(passed_slots, slot)
            end
        else
            passed_method = callee_method
            passed_slots = Int[index + 1 for index in tainted_indices]
        end
        for slot in passed_slots
            if passed_method.nospecialize & (1 << (slot - 2)) == 0
                return nothing
            end
            push!(slots, (passed_method, slot))
        end
    end
    return isempty(slots) ? nothing : slots
end

# Whether a function belongs to the `source_module` (or one of its submodules).
function is_source_function(callee::Function, source_module::Module)::Bool
    callee_module = parentmodule(callee)
    while callee_module !== source_module
        parent_module = parentmodule(callee_module)
        if parent_module === callee_module
            return false
        end
        callee_module = parent_module
    end
    return true
end

function cached_has_known_return(
    is_known_return_per_callee::IdDict{Any, Bool},
    callee::Function,
    reader_type::Type,
)::Bool
    return get!(is_known_return_per_callee, callee) do
        return has_known_return(callee, reader_type)
    end
end

# Whether every method of the `callee` returns a known type (see `has_known_method_return`), given its declared argument
# types.
function has_known_return(callee::Function, reader_type::Type)::Bool
    for callee_method in methods(callee)
        # The body of a method with keyword arguments is a separate function. The method itself only passes it the
        # default values of the keyword arguments, and always throws if one of them is required.
        body_function = Base.bodyfunction(callee_method)
        if body_function === nothing
            is_known = has_known_method_return(callee, callee_method, reader_type)
        else
            is_known = all(methods(body_function)) do body_method
                return has_known_method_return(body_function, body_method, reader_type)
            end
        end
        if !is_known
            return false
        end
    end
    return true
end

# Whether a method of a function returns a known type (see `is_known_type` and `is_fixed_by_static_parameters`), given
# its declared argument types.
function has_known_method_return(callee::Function, callee_method::Method, reader_type::Type)::Bool
    signature = Base.unwrap_unionall(callee_method.sig)
    if !(signature isa DataType)
        return false
    end
    argument_types = Tuple{signature.parameters[2:end]...}
    return all(return_type -> is_known_type(return_type, reader_type), Base.return_types(callee, argument_types)) ||
           is_fixed_by_static_parameters(callee_method)
end

# Whether a method declares a return type which is concrete once the method's static parameters are fixed, e.g.
# `Vector{T}` for a method `where {T <: Integer}`. Arguments of known types fix them. Inference doesn't give such a
# type, so this reads it from the lowered code, where each `return` asserts it.
function is_fixed_by_static_parameters(method::Method)::Bool
    if method.source === nothing
        return false
    end
    code = Base.uncompressed_ir(method)
    declared_type = nothing
    for (position, statement) in enumerate(code.code)
        if statement isa Core.ReturnNode && isdefined(statement, :val)
            asserted_type = returned_asserted_type(code, position)
            if asserted_type === nothing || (declared_type !== nothing && asserted_type != declared_type)
                return false
            end
            declared_type = asserted_type
        end
    end
    declared_statement = lowered_statement(code, declared_type)
    if !is_call_of(declared_statement, :apply_type)
        return false
    end
    type_constructor = lowered_type(code, declared_statement.args[2])
    type_body = Base.unwrap_unionall(type_constructor)
    return type_constructor !== Union &&
           type_body isa DataType &&
           !isabstracttype(type_body) &&
           !(type_body.name in (Base.typename(Tuple), Base.typename(NamedTuple), Base.typename(Type))) &&
           all(parameter -> is_type_parameter(code, parameter), declared_statement.args[3:end])
end

# The type that the `return` at a `position` of the lowered code asserts, or `nothing`. A declared return type is
# lowered to `slot = Core.typeassert(value, type)`, then a read of the slot, then the `return` of that read.
function returned_asserted_type(code::Core.CodeInfo, position::Integer)::Any
    returned_value = code.code[position].val
    if position < 3 || returned_value != Core.SSAValue(position - 1)
        return nothing
    end
    slot = code.code[position - 1]
    assignment = code.code[position - 2]
    if slot isa Core.SlotNumber &&
       assignment isa Expr &&
       assignment.head == :(=) &&
       assignment.args[1] == slot &&
       is_call_of(assignment.args[2], :typeassert)
        return assignment.args[2].args[3]
    else
        return nothing
    end
end

# Whether a parameter of a type in the lowered code is a static parameter, a type, a plain value, or a type built from
# these by `Core.apply_type`. A `Core.TypeVar` (e.g. for `Vector{<:Unsigned}`) is a variable of its own, which the
# arguments don't fix.
function is_type_parameter(code::Core.CodeInfo, parameter::Any)::Bool
    statement = lowered_statement(code, parameter)
    if statement isa Expr && statement.head == :static_parameter
        return true
    elseif is_call_of(statement, :apply_type)
        return all(argument -> is_type_parameter(code, argument), statement.args[2:end])
    elseif (statement isa Expr && !is_property_call(statement)) ||
           statement isa Core.SlotNumber ||
           statement isa Core.Argument
        return false
    else
        return lowered_type(code, statement) !== nothing
    end
end

# The statement that a value of the lowered code refers to, or the value itself if it isn't an `SSAValue`.
function lowered_statement(code::Core.CodeInfo, value::Any)::Any
    return value isa Core.SSAValue ? code.code[value.id] : value
end

# Whether a value of the lowered code is a known type (see `is_known_type`), e.g. the type of a typeassert.
function is_known_type_value(code::Core.CodeInfo, value::Any, reader_type::Type)::Bool
    return is_known_type(lowered_type(code, value), reader_type)
end

# Whether the values of a type are of known type: a concrete type, or a `reader_type`. A `Daf` object is abstract by
# design, and a barrier would only compile its code again for each concrete type of `Daf`.
function is_known_type(type::Any, reader_type::Type)::Bool
    return type isa Type && (isconcretetype(type) || (type !== Union{} && type <: reader_type))
end

# The type a value of the lowered code refers to, or `nothing` if it isn't known.
function lowered_type(code::Core.CodeInfo, value::Any)::Any
    if value isa Core.SSAValue
        value = code.code[value.id]
    end
    if value isa Type
        return value
    elseif value isa GlobalRef || is_property_call(value)
        return resolved_callee(code, value)
    elseif is_call_of(value, :apply_type)
        parameters = Any[lowered_type(code, argument) for argument in value.args[2:end]]
        if any(parameter -> parameter === nothing, parameters)
            return nothing
        end
        try
            return Core.apply_type(parameters...)
        catch
            return nothing
        end
    else
        return value
    end
end

# The functions which index, slice or view an array, or give its names.
const NAMED_ARRAY_CALLEES = (getindex, setindex!, view, Base.maybeview, Base.dotview, names)

# The calls through a `NamedArray` in the methods of the `modules` defined in the `paths`, as `(path, line_number,
# problem)` (`JULIA_RULES.md` item 25). A call indexes, slices or views a `NamedArray`, or gives its names. Each method
# is inferred for the argument types it declares. A call is reported when its first argument may be a `NamedArray`, as
# the results of `get_vector`, `get_matrix` and queries may be. Not seen: a `NamedArray` given to an argument of another
# type, such as an `AbstractVector`, and one which a closure captures.
function named_array_calls(
    modules::Set{Module},
    paths::Set{String},
    named_array_type::Type,
)::Vector{Tuple{String, Int, String}}
    calls = Set{Tuple{String, Int, String}}()
    foreach_package_method(modules, paths) do method, path
        # Inference is slow, so a method which calls none of these functions isn't inferred.
        lowered_code = Base.uncompressed_ir(method)
        if any(statement -> named_array_callee(lowered_code, statement) !== nothing, lowered_code.code)
            collect_named_array_calls!(calls, method, lowered_code, path, named_array_type)
        end
        return nothing
    end
    return sort!(collect(calls))
end

# Inference of a method's signature also gives the code of the function's more specific methods. Each is checked as a
# method of its own. The typed code has no lines, but its statements are those of the lowered code.
function collect_named_array_calls!(
    calls::Set{Tuple{String, Int, String}},
    method::Method,
    lowered_code::Core.CodeInfo,
    path::String,
    named_array_type::Type,
)::Nothing
    for (code, _) in Base.code_typed_by_type(method.sig; optimize = false)
        if code isa Core.CodeInfo && code.parent.def === method
            @assert length(code.code) == length(lowered_code.code)
            for (position, statement) in enumerate(code.code)
                callee = named_array_callee(code, statement)
                if callee !== nothing
                    argument_type = typed_value_type(code, unassigned_expression(statement).args[2])
                    if any(member -> member <: named_array_type, Base.uniontypes(argument_type))
                        line_number = statement_line(lowered_code, method, position, method.line)
                        push!(calls, (path, line_number, "Call through a NamedArray: $(nameof(callee))"))
                    end
                end
            end
        end
    end
    return nothing
end

# The function of `NAMED_ARRAY_CALLEES` which a statement calls with at least one argument, or `nothing`. A macro may
# call a function itself rather than its name (`@views` calls `Base.maybeview`).
function named_array_callee(code::Core.CodeInfo, statement::Any)::Union{Function, Nothing}
    expression = unassigned_expression(statement)
    if expression isa Expr && expression.head == :call && length(expression.args) >= 2
        callee = expression.args[1]
        if !(callee isa Function)
            callee = resolved_callee(code, callee)
        end
        if callee in NAMED_ARRAY_CALLEES
            return callee
        end
    end
    return nothing
end

# The inferred type of a value of the typed code. A constant is its own type.
function typed_value_type(code::Core.CodeInfo, value::Any)::Any
    if value isa Core.SlotNumber
        return Core.Compiler.widenconst(code.slottypes[value.id])
    elseif value isa Core.SSAValue
        return Core.Compiler.widenconst(code.ssavaluetypes[value.id])
    else
        return Core.Typeof(value)
    end
end

# The arguments of the methods of the `modules` defined in the `paths` which break the `@nospecialize` rules of
# `JULIA_RULES.md` item 20, as `(path, line_number, problem)`. An argument whose declared type has a type that
# `is_unspecialized_type` marks (a member of a `Union` or a type parameter too) is `@nospecialize`. Exempt are a
# concrete declared type, a `Type{...}` argument which `is_exempt_type_argument` accepts, and the arguments of a plain
# constructor (see `is_plain_constructor`). Julia specializes on a type variable of the method, so a `@nospecialize`
# argument whose declared type uses one is reported. A method with a `@nospecialize` argument is `@nospecializeinfer`.
# The method which passes the keyword arguments of a call isn't checked, since it never has `@nospecializeinfer`.
# Neither are the methods of `is_unspecialized_type`, which mark the types. Not seen: an untyped argument, one declared
# `Any`, and a keyword argument declared `Type{...}`.
function specialized_arguments(
    modules::Set{Module},
    paths::Set{String},
    is_unspecialized_type::Function,
)::Vector{Tuple{String, Int, String}}
    found = Set{Tuple{String, Int, String}}()
    foreach_package_method(modules, paths) do method, path
        signature = Base.unwrap_unionall(method.sig)
        if signature isa DataType && !(signature.parameters[1] in (typeof(Core.kwcall), typeof(is_unspecialized_type)))
            argument_names = Base.method_argnames(method)
            is_checked = !is_plain_constructor(method)
            # Bit `position - 2` of `nospecialize` is the argument at `position`, where the function is at 1.
            for position in 2:length(signature.parameters)
                parameter = signature.parameters[position]
                is_specialized = method.nospecialize & (1 << (position - 2)) == 0
                # Julia names an unnamed argument `#unused#`, or (in generated methods) an empty name.
                argument_name = argument_names[position]
                name = argument_name in (Symbol("#unused#"), Symbol("")) ? "(unnamed)" : String(argument_name)
                if is_checked &&
                   is_specialized &&
                   !isconcretetype(parameter) &&
                   !is_exempt_type_argument(method, parameter) &&
                   has_matching_type(is_unspecialized_type, parameter)
                    problem = "Specialized argument of an unspecialized type: $(name)"
                    push!(found, (path, Int(method.line), problem))
                elseif !is_specialized && Base.has_free_typevars(parameter)
                    problem = "@nospecialize of an argument typed by a method's type variable does nothing: $(name)"
                    push!(found, (path, Int(method.line), problem))
                end
            end
            # Julia makes every argument of a macro `@nospecialize` itself.
            if method.nospecialize != 0 && !Base.is_nospecializeinfer(method) && !startswith(String(method.name), "@")
                push!(found, (path, Int(method.line), "Argument is @nospecialize without @nospecializeinfer"))
            end
        end
        return nothing
    end
    return sort!(collect(found))
end

# Whether an argument declared `Type{...}` needn't be `@nospecialize`. `Type{X}` for a given `X` has a single value,
# `X` itself. A keyword body (whose name starts with `#`) gets the type its keyword constructor builds as an argument,
# as the body of `Graph{D, C}(; ...)` of a parametric `@kwdef` struct does. That constructor can't make it
# `@nospecialize`.
function is_exempt_type_argument(method::Method, parameter::Any)::Bool
    if !(parameter isa DataType && Base.typename(parameter) === Base.typename(Type))
        return false
    end
    return !Base.has_free_typevars(parameter) || startswith(String(method.name), "#")
end

# The functions which a plain constructor calls.
const PLAIN_CONSTRUCTOR_CALLEES = (Core.fieldtype, Core.apply_type, isa, convert)

# Whether a method is a constructor which only converts its arguments to the field types and builds the object with
# `new`, as a default constructor does. Such a method does no work for which an argument's type matters.
function is_plain_constructor(method::Method)::Bool
    if !(Base.unwrap_unionall(method.sig).parameters[1] <: Type)
        return false
    end
    code = Base.uncompressed_ir(method)
    return all(code.code) do statement
        expression = unassigned_expression(statement)
        return !(expression isa Expr && expression.head == :call) ||
               resolved_callee(code, expression.args[1]) in PLAIN_CONSTRUCTOR_CALLEES
    end
end

# The calls in the methods of the `modules` defined in the `paths` which pass a `@nospecialize` argument on as is, to a
# method defined in the `paths` which specializes on it (`JULIA_RULES.md` item 20). That method is compiled again for
# each type of the argument. A function barrier does this on purpose, and its call gets a `NOFLOSS` with its reason. A
# callee's method counts if it takes as many arguments as the call passes, and its parameter there takes every type of
# the argument, and isn't `@nospecialize`. Plain constructors (see `is_plain_constructor`) don't count. Not seen: an
# argument passed as a keyword, splatted, broadcast, captured by a closure, or copied to a local variable.
#
# The second list is the barriers among these calls which are called once per call of the method, but not through
# `Core.invokelatest`. A `NOFLOSS` doesn't skip them. A call counts as once per call unless it is in a loop, in a
# closure, or in a method which calls itself, directly or through one other function of the package. Reading a field
# (`getproperty`) isn't a barrier.
function specialized_passed_arguments(
    modules::Set{Module},
    paths::Set{String},
)::Tuple{Vector{Tuple{String, Int, String}}, Vector{Tuple{String, Int, String}}}
    found = Set{Tuple{String, Int, String}}()
    plain_barriers = Set{Tuple{String, Int, String}}()
    package_methods_per_callee = IdDict{Any, Vector{Method}}()
    # The body of a method with keyword arguments is named `#...`, as a closure is, but it runs once per call.
    keyword_body_types = Base.IdSet{Any}()
    foreach_package_method(modules, paths) do method, _
        signature = Base.unwrap_unionall(method.sig)
        if signature isa DataType &&
           signature.parameters[1] <: Function &&
           signature.parameters[1] !== typeof(Core.kwcall) &&
           !isempty(Base.kwarg_decl(method))
            body_function = Base.bodyfunction(method)
            if body_function !== nothing
                push!(keyword_body_types, typeof(body_function))
            end
        end
        return nothing
    end
    foreach_package_method(modules, paths) do method, path
        if method.nospecialize != 0 && !startswith(String(method.name), "@")
            collect_specialized_passed_arguments!(
                found,
                plain_barriers,
                package_methods_per_callee,
                keyword_body_types,
                method,
                path,
                paths,
            )
        end
        return nothing
    end
    return (sort!(collect(found)), sort!(collect(plain_barriers)))
end

function collect_specialized_passed_arguments!(
    found::Set{Tuple{String, Int, String}},
    plain_barriers::Set{Tuple{String, Int, String}},
    package_methods_per_callee::IdDict{Any, Vector{Method}},
    keyword_body_types::Base.IdSet{Any},
    method::Method,
    path::String,
    paths::Set{String},
)::Nothing
    signature = Base.unwrap_unionall(method.sig)
    if !(signature isa DataType)
        return nothing
    end
    argument_names = Base.method_argnames(method)
    code = Base.uncompressed_ir(method)
    for (position, statement) in enumerate(code.code)
        statement = unassigned_expression(statement)
        if !(statement isa Expr && statement.head == :call) ||
           is_call_of(statement, :_apply_iterate) ||
           resolved_callee(code, statement.args[1]) === Base.broadcasted
            continue
        end
        callee_position, _, _ = call_parts(code, statement)
        callee = resolved_callee(code, statement.args[callee_position])
        if !is_checked_callee(callee)
            continue
        end
        arguments = statement.args[(callee_position + 1):end]
        parameters_count = length(arguments) + 1
        for (argument_index, argument) in enumerate(arguments)
            # An argument's slot is its position in the signature, where the function is at 1.
            if !(argument isa Core.SlotNumber) ||
               !(2 <= argument.id <= method.nargs) ||
               (method.isva && argument.id == method.nargs) ||
               method.nospecialize & (1 << (argument.id - 2)) == 0
                continue
            end
            argument_type = parameter_type(method.sig, signature.parameters[argument.id])
            if isconcretetype(argument_type)
                continue
            end
            package_methods = get!(package_methods_per_callee, callee) do
                return package_methods_of(callee, paths)
            end
            is_specialized = any(package_methods) do callee_method
                return is_specializing_parameter(callee_method, argument_index + 1, parameters_count, argument_type)
            end
            if is_specialized
                line_number = statement_line(code, method, position, method.line)
                problem = "@nospecialize argument is specialized by $(nameof(callee)): $(argument_names[argument.id])"
                push!(found, (path, line_number, problem))
                if callee !== getproperty &&
                   !is_through_invokelatest(code, statement, callee_position) &&
                   is_once_per_call(method, code, position, paths, package_methods_per_callee, keyword_body_types)
                    problem = "Barrier is a plain call, not through Core.invokelatest: $(nameof(callee))"
                    push!(plain_barriers, (path, line_number, problem))
                end
            end
        end
    end
    return nothing
end

# Whether a call `statement` calls the callee at the `callee_position` (from `call_parts`) through `invokelatest`.
function is_through_invokelatest(code::Core.CodeInfo, statement::Expr, callee_position::Integer)::Bool
    return any(1:(callee_position - 1)) do position
        return resolved_callee(code, statement.args[position]) in (Core.invokelatest, Base.invokelatest)
    end
end

# Whether the statement at a `position` of a `method`'s `code` runs once per call of the method: it isn't in a loop or
# in a closure, and the method doesn't call itself, directly or through one other function of the package. A method
# whose function type is one of the `keyword_body_types` is the body of a method with keyword arguments, not a closure.
function is_once_per_call(
    method::Method,
    code::Core.CodeInfo,
    position::Integer,
    paths::Set{String},
    package_methods_per_callee::IdDict{Any, Vector{Method}},
    keyword_body_types::Base.IdSet{Any},
)::Bool
    is_closure =
        startswith(String(method.name), "#") && !(Base.unwrap_unionall(method.sig).parameters[1] in keyword_body_types)
    if is_closure || is_in_loop(code, position)
        return false
    end
    for callee in called_functions(code)
        if is_function_of(callee, method)
            return false
        end
        package_methods = get!(package_methods_per_callee, callee) do
            return package_methods_of(callee, paths)
        end
        for callee_method in package_methods
            if any(called_function -> is_function_of(called_function, method), called_functions(callee_method))
                return false
            end
        end
    end
    return true
end

# Whether the statement at a `position` of the `code` is in a loop: a later statement jumps back to it, or before it.
function is_in_loop(code::Core.CodeInfo, position::Integer)::Bool
    for later_position in (position + 1):length(code.code)
        later_statement = code.code[later_position]
        target = if later_statement isa Core.GotoNode
            later_statement.label
        elseif later_statement isa Core.GotoIfNot
            later_statement.dest
        else
            nothing
        end
        if target !== nothing && target <= position
            return true
        end
    end
    return false
end

# The functions and data types (constructors) which the `code` (or a `method`'s code) calls.
function called_functions(code::Core.CodeInfo)::Vector{Any}
    callees = Any[]
    for statement in code.code
        statement = unassigned_expression(statement)
        if statement isa Expr && statement.head == :call && !is_call_of(statement, :_apply_iterate)
            callee_position, _, _ = call_parts(code, statement)
            callee = resolved_callee(code, statement.args[callee_position])
            if is_checked_callee(callee)
                push!(callees, callee)
            end
        end
    end
    return callees
end

function called_functions(method::Method)::Vector{Any}
    return called_functions(Base.uncompressed_ir(method))
end

# Whether a `callee` is the function of a `method`. A method defined in another module than its function's still is.
function is_function_of(callee::Any, method::Method)::Bool
    return callee isa Function && Base.unwrap_unionall(method.sig).parameters[1] === typeof(callee)
end

# The type of a parameter of a method's `signature`: the upper bound of a type variable, or the parameter with the
# signature's type variables bound.
function parameter_type(signature::Type, parameter::Any)::Any
    if parameter isa TypeVar
        return parameter.ub
    elseif Base.has_free_typevars(parameter)
        return Base.rewrap_unionall(parameter, signature)
    else
        return parameter
    end
end

# The methods of a callee which are defined in the `paths`, except for plain constructors. A method defined in another
# copy of the repository counts as defined in the current copy's file (see `package_paths.jl`).
function package_methods_of(callee::Union{Function, Type}, paths::Set{String})::Vector{Method}
    return Method[
        callee_method for callee_method in methods(callee) if
        own_file_of(String(callee_method.file)) in paths && !is_plain_constructor(callee_method)
    ]
end

# Whether a method takes `parameters_count` parameters (the function included), and the one at `position` takes every
# type of the `argument_type`, and specializes on it. A parameter which takes only some of these types is the method
# for them, as each format's method of an interface function is.
function is_specializing_parameter(
    callee_method::Method,
    position::Integer,
    parameters_count::Integer,
    argument_type::Any,
)::Bool
    signature = Base.unwrap_unionall(callee_method.sig)
    if !(signature isa DataType) || length(signature.parameters) != parameters_count
        return false
    end
    parameter = signature.parameters[position]
    if Base.isvarargtype(parameter) || callee_method.nospecialize & (1 << (position - 2)) != 0
        return false
    end
    return argument_type <: parameter_type(callee_method.sig, parameter)
end

# The type piracy of the methods of the `modules` defined in the `paths`, as `(path, line_number, problem)`
# (`JULIA_RULES.md` item 24). A method is piracy when no type in its signature, the function's included, belongs to the
# `modules`. Such a method is defined inside a top-level `if`, after a comment which names a package that the condition
# mentions, and a version. The condition is false while the methods of the `if` exist, and true once they are deleted.
# This deletes them, so it runs after the other rules.
function piracies(modules::Set{Module}, paths::Set{String})::Vector{Tuple{String, Int, String}}
    found = Set{Tuple{String, Int, String}}()
    root_per_path = Dict{String, SyntaxNode}()
    if_node_per_key = Dict{Tuple{String, Int}, SyntaxNode}()
    methods_per_key = Dict{Tuple{String, Int}, Vector{Method}}()
    foreach_package_method(modules, paths) do method, path
        if is_piracy(method, modules)
            root = get!(root_per_path, path) do
                return parseall(SyntaxNode, read(path, String); filename = path)
            end
            if_node = top_level_if(root, Int(method.line))
            if if_node === nothing
                push!(found, (path, Int(method.line), "Type piracy outside a top-level if: $(piracy_name(method))"))
            else
                key = (path, source_line(if_node))
                if_node_per_key[key] = if_node
                push!(get!(methods_per_key, key, Method[]), method)
            end
        end
        return nothing
    end

    for ((path, if_line), piracy_methods) in methods_per_key
        condition = children(if_node_per_key[(path, if_line)])[1]
        condition_module = piracy_methods[1].module
        comment_problem = piracy_comment_problem(path, if_line, condition, condition_module, modules)
        flip_problem = piracy_flip_problem(Expr(condition), condition_module, piracy_methods)
        for problem in (comment_problem, flip_problem)
            if problem !== nothing
                for method in piracy_methods
                    push!(found, (path, Int(method.line), "$(problem): $(piracy_name(method))"))
                end
            end
        end
    end
    return sort!(collect(found))
end

# Whether a method is type piracy: no type in its signature, the function's included, belongs to the `modules`. The
# method which passes the keyword arguments of a call is checked by the function it calls and the call's arguments.
function is_piracy(method::Method, modules::Set{Module})::Bool
    signature = Base.unwrap_unionall(method.sig)
    if !(signature isa DataType)
        return false
    end
    parameters = collect(signature.parameters)
    if parameters[1] === typeof(Core.kwcall) && length(parameters) >= 3
        parameters = parameters[3:end]
    end
    is_owned = data_type -> is_in_modules(parentmodule(data_type), modules)
    return !any(parameter -> has_matching_type(is_owned, parameter), parameters)
end

# Whether a type is a `DataType` for which `predicate` is true, or has a parameter, a member or an upper bound which is.
function has_matching_type(predicate::Function, type::Any)::Bool
    if type isa DataType
        return predicate(type) || any(parameter -> has_matching_type(predicate, parameter), type.parameters)
    elseif type isa UnionAll
        return has_matching_type(predicate, type.var) || has_matching_type(predicate, type.body)
    elseif type isa Union
        return any(member -> has_matching_type(predicate, member), Base.uniontypes(type))
    elseif type isa TypeVar
        return has_matching_type(predicate, type.ub)
    elseif type isa Core.TypeofVararg
        return isdefined(type, :T) && has_matching_type(predicate, type.T)
    else
        return false
    end
end

# The name of the function a piracy method belongs to, or of the method if it belongs to no function (a constructor).
function piracy_name(method::Method)::Symbol
    piracy_function = method_function(method)
    return piracy_function === nothing ? method.name : nameof(piracy_function)
end

# The top-level `if` or `@static if` (in the file, or in a module in it) which holds a line, or `nothing`.
function top_level_if(node::SyntaxNode, line_number::Int)::Union{SyntaxNode, Nothing}
    for child in something(children(node), SyntaxNode[])
        statement = child
        if kind(child) == K"macrocall" &&
           length(children(child)) == 2 &&
           kind(children(child)[1]) == K"MacroName" &&
           sourcetext(children(child)[1]) == "static"
            statement = children(child)[2]
        end
        if kind(statement) == K"if"
            first_line = source_line(statement)
            if first_line <= line_number <= first_line + count(==('\n'), sourcetext(statement))
                return statement
            end
        elseif kind(statement) in (K"doc", K"module", K"block", K"toplevel")
            if_node = top_level_if(statement, line_number)
            if if_node !== nothing
                return if_node
            end
        end
    end
    return nothing
end

# The problem with the comment right before the `if` of piracy methods, or `nothing`. The comment names a package which
# the condition mentions, other than the `modules`, and a version, e.g. "PythonCall 0.9.31".
function piracy_comment_problem(
    path::AbstractString,
    if_line::Int,
    condition::SyntaxNode,
    condition_module::Module,
    modules::Set{Module},
)::Union{String, Nothing}
    lines = readlines(path)
    comment_lines = String[]
    line_number = if_line - 1
    while line_number >= 1 && startswith(lstrip(lines[line_number]), "#")
        push!(comment_lines, lines[line_number])
        line_number -= 1
    end
    comment = join(comment_lines, " ")
    own_names = Set{String}()
    for own_module in modules
        union!(own_names, module_names(own_module))
    end
    mentioned_names = Set{String}()
    collect_mentioned_names!(mentioned_names, condition_module, condition)
    setdiff!(mentioned_names, own_names)
    if !any(name -> occursin(Regex("\\b$(name)\\b"), comment), mentioned_names) || !occursin(r"\b\d+\.\d+", comment)
        return "Type piracy without a comment naming a package of its condition and a version"
    end
    return nothing
end

# Collect the names of the modules which a condition mentions: those of the modules, functions and types it names, and
# of the modules they are nested in.
function collect_mentioned_names!(mentioned_names::Set{String}, condition_module::Module, node::SyntaxNode)::Nothing
    if kind(node) in (K"Identifier", K".")
        value = resolved_name(condition_module, node)
        if value isa Module
            union!(mentioned_names, module_names(value))
        elseif value isa Function || value isa Type
            union!(mentioned_names, module_names(parentmodule(value)))
        end
    end
    for child in something(children(node), SyntaxNode[])
        collect_mentioned_names!(mentioned_names, condition_module, child)
    end
    return nothing
end

# The names of a module and of the modules it is nested in.
function module_names(inner_module::Module)::Set{String}
    names = Set{String}([String(nameof(inner_module))])
    while parentmodule(inner_module) !== inner_module
        inner_module = parentmodule(inner_module)
        push!(names, String(nameof(inner_module)))
    end
    return names
end

# The problem with the condition of the `if` of piracy methods, or `nothing`. The condition is false while the methods
# exist, and true once they are deleted, so it tests what they change. This deletes the methods.
function piracy_flip_problem(
    condition::Any,
    condition_module::Module,
    piracy_methods::Vector{Method},
)::Union{String, Nothing}
    try
        with_methods = Core.eval(condition_module, condition)
        foreach(Base.delete_method, piracy_methods)
        without_methods = Core.eval(condition_module, condition)
        if with_methods === false && without_methods === true
            return nothing
        end
        return "Type piracy whose condition doesn't flip ($(with_methods) with the methods, $(without_methods) without)"
    catch exception
        return "Type piracy whose condition fails ($(sprint(showerror, exception)))"
    end
end

# Known cases for the self-test. Each boxed variable is marked on the line of its first assignment, which is never the
# first statement of its scope (where the box is created), except for a variable which is only assigned in a closure.
module FlossFixtures

using Random

struct Shown end

function boxed_in_function(values::Vector{Int})::Vector{Int}
    n_values = length(values)
    if n_values > 1
        order = sortperm(values)  # BOXED order
        order = order[2:end]
    else
        order = [1]
    end
    return map(index -> values[order[index]], 1:length(order))
end

function boxed_argument(values::Vector{Int})::Vector{Int}
    n_values = length(values)
    if n_values > 1
        values = sort(values)  # BOXED values
    end
    return map(index -> values[index], 1:n_values)
end

function boxed_in_closure(values::Vector{Int})::Vector{Int}
    return map(1:2) do offset
        n_values = length(values)
        if offset > 1
            shifted = values .+ offset  # BOXED shifted
        else
            shifted = values
        end
        return sum(map(index -> shifted[index], 1:n_values))
    end
end

function assigned_only_in_closure(values::Vector{Int})::Int
    n_values = length(values)  # BOXED total
    local total
    foreach(values) do value
        total = value
        return nothing
    end
    return total + n_values
end

function Base.show(io::IO, ::Shown)::Nothing
    n_marks = 1
    if n_marks > 0
        text = "shown"  # BOXED text
    else
        text = ""
    end
    foreach(_ -> print(io, text), 1:n_marks)
    return nothing
end

function not_boxed(values::Vector{Int})::Vector{Int}
    sorted = sortperm(values)
    order = sorted[2:end]
    return map(index -> values[order[index]], 1:length(order))
end

function random_scale(value::Int; rng::AbstractRNG = Random.default_rng())::Float64
    return rand(rng) * value
end

function passes_rng(values::Vector{Int}; rng::AbstractRNG = Random.default_rng())::Vector{Float64}
    shuffled = shuffle(rng, values)
    return map(shuffled) do value
        return random_scale(value; rng)
    end
end

function drops_keyword_rng(value::Int; rng::AbstractRNG = Random.default_rng())::Float64
    return random_scale(value) + rand(rng)  # RANDOM random_scale
end

function drops_positional_rng(values::Vector{Int})::Vector{Int}
    return shuffle(values)  # RANDOM shuffle
end

function drops_rng_in_closure(values::Vector{Int}; rng::AbstractRNG = Random.default_rng())::Vector{Float64}
    return map(values) do value
        return rand() * random_scale(value; rng)  # RANDOM rand
    end
end

function passes_local_rng(value::Int)::Float64
    local_rng = Xoshiro(value)
    return random_scale(value; rng = local_rng)
end

function forwards_keywords(value::Int; keywords...)::Float64
    return random_scale(value; keywords...)
end

function drops_rng_in_splat(counts::Vector{Int})::Array{Float64}
    return rand(Float64, counts...)  # RANDOM rand
end

function passes_rng_in_splat(counts::Vector{Int}; rng::AbstractRNG = Random.default_rng())::Array{Float64}
    return rand(rng, Float64, counts...)
end

function drops_rng_in_broadcast(values::Vector{Int})::Vector{Int}
    return rand.(values)  # RANDOM rand
end

function passes_random_function(values::Vector{Vector{Int}})::Vector{Vector{Int}}
    return map(shuffle, values)  # RANDOM shuffle
end

function passes_rng_through_invokelatest(value::Int; rng::AbstractRNG = Random.default_rng())::Float64
    return Core.invokelatest(random_scale, value; rng)
end

function drops_rng_through_invokelatest(value::Int)::Float64
    return Core.invokelatest(random_scale, value)  # RANDOM random_scale
end

function uses_global_rng(value::Int)::Float64
    global_rng = Random.default_rng()  # RANDOM default_rng
    return random_scale(value; rng = global_rng)
end

@kwdef struct RandomSettings
    scale::Int
    rng::AbstractRNG
end

function random_settings(scale::Int; rng::AbstractRNG = Random.default_rng())::RandomSettings
    return RandomSettings(; scale, rng)
end

function random_settings_and_scale(scale::Int; rng::AbstractRNG = Random.default_rng())::Tuple{RandomSettings, Int}
    return (RandomSettings(; scale, rng), scale)
end

function scale_by_settings(settings::RandomSettings)::Float64
    return random_scale(settings.scale; rng = settings.rng)
end

# A stand-in for DataAxesFormats: a getter whose declared return type isn't concrete, one whose is, the same two with a
# required keyword argument, one which returns a reader, a writer, and a query (indexing a reader). Six more functions
# declare a return type with a free variable: a static parameter of the method (with and without a keyword argument, in
# an abstract type, and in a type written with its module), `<:`, and the return type's own `where`.
module FakeDaf

abstract type Reader end

struct Chain <: Reader end

function chain(::Reader)::Reader
    return Chain()
end

function get_data(::Reader, name::AbstractString)::Union{Nothing, AbstractVector}
    return name == "x" ? [1, 2] : nothing
end

function data_length(::Reader)::Int
    return 2
end

function get_named_data(::Reader; name::AbstractString)::Union{Nothing, AbstractVector}
    return name == "x" ? [1, 2] : nothing
end

function named_data_length(::Reader; name::AbstractString)::Int
    return length(name)
end

function store!(::Reader, ::Any; overwrite::Bool = false)::Nothing
    return nothing
end

function Base.getindex(::Reader, ::AbstractString)::Union{Nothing, AbstractVector}
    return [1, 2]
end

function typed_data(values::AbstractVector{T})::Vector{T} where {T <: Integer}
    return collect(values)
end

function typed_named_data(values::AbstractVector{T}; name::AbstractString)::Vector{T} where {T <: Integer}
    return name == "x" ? collect(values) : T[]
end

function abstract_typed_data(values::AbstractVector{T})::AbstractVector{T} where {T <: Integer}
    return Base.inferencebarrier(values)
end

function unsigned_data(::Reader)::Vector{<:Unsigned}
    return Base.inferencebarrier(UInt8[1, 2])
end

function shadowed_data(::AbstractVector{T})::(Vector{T} where {T <: Integer}) where {T <: Integer}
    return Base.inferencebarrier(UInt8[1, 2])
end

function qualified_pair_data(values::AbstractVector{T})::Base.Pair{T, Base.Int} where {T <: Integer}
    return Base.inferencebarrier(values[1] => 1)
end

end  # module

function calls_on_data(data::FakeDaf.Reader)::Int
    values = FakeDaf.get_data(data, "x")
    return length(values)  # UNKNOWN length
end

function calls_on_query(data::FakeDaf.Reader)::Int
    return sum(data["x"])  # UNKNOWN sum
end

function calls_through_variable(data::FakeDaf.Reader)::Int
    values = FakeDaf.get_data(data, "x")
    copied_values = values
    return length(copied_values)  # UNKNOWN length
end

function captures_data(data::FakeDaf.Reader)::Vector{Int}
    values = FakeDaf.get_data(data, "x")
    return map(index -> values[index], 1:2)  # UNKNOWN closure
end

function passes_data_on(data::FakeDaf.Reader)::Nothing
    values = FakeDaf.get_data(data, "x")
    FakeDaf.store!(data, values; overwrite = true)
    return nothing
end

function passes_data_to_barrier(data::FakeDaf.Reader)::Any
    values = FakeDaf.get_data(data, "x")
    return Core.invokelatest(length, values)
end

function asserts_data_type(data::FakeDaf.Reader)::Int
    values = FakeDaf.get_data(data, "x")::Vector{Int}
    return length(values)
end

function asserts_qualified_data_type(data::FakeDaf.Reader)::Int
    values = FakeDaf.get_data(data, "x")::Base.Vector{Base.Int}
    return length(values)
end

function asserts_nested_qualified_data_type(data::FakeDaf.Reader)::Int
    values = FakeDaf.get_data(data, "x")::Base.Iterators.Reverse{Base.Vector{Base.Int}}
    return length(values)
end

function calls_on_concrete_result(data::FakeDaf.Reader)::Int
    n_values = FakeDaf.data_length(data)
    return n_values + 1
end

function calls_on_keyword_data(data::FakeDaf.Reader)::Int
    values = FakeDaf.get_named_data(data; name = "x")
    return length(values)  # UNKNOWN length
end

function calls_on_concrete_keyword_result(data::FakeDaf.Reader)::Int
    n_values = FakeDaf.named_data_length(data; name = "x")
    return n_values + 1
end

function reader_count(::FakeDaf.Reader)::Int
    return 1
end

function calls_on_reader_result(data::FakeDaf.Reader)::Int
    chained_data = FakeDaf.chain(data)
    return reader_count(chained_data)
end

function calls_on_typed_result()::Int
    values = FakeDaf.typed_data([1, 2])
    return length(values)
end

function calls_on_typed_keyword_result()::Int
    values = FakeDaf.typed_named_data([1, 2]; name = "x")
    return length(values)
end

function calls_on_abstract_typed_data()::Int
    values = FakeDaf.abstract_typed_data([1, 2])
    return length(values)  # UNKNOWN length
end

function calls_on_unsigned_data(data::FakeDaf.Reader)::Int
    values = FakeDaf.unsigned_data(data)
    return length(values)  # UNKNOWN length
end

function calls_on_shadowed_data()::Int
    values = FakeDaf.shadowed_data([1, 2])
    return length(values)  # UNKNOWN length
end

function calls_on_qualified_pair_data()::Int
    pair = FakeDaf.qualified_pair_data([1, 2])
    return first(pair)
end

# Functions of the package which return a value of unknown type: directly, and through another one (with a keyword
# argument). One more declares a concrete return type, which makes its result known.
function package_data(data::FakeDaf.Reader)::AbstractVector
    return FakeDaf.get_data(data, "x")
end

function named_package_data(data::FakeDaf.Reader; name::AbstractString)::AbstractVector
    return name == "x" ? package_data(data) : FakeDaf.get_named_data(data; name)
end

function typed_package_data(data::FakeDaf.Reader)::Vector{Int}
    return FakeDaf.get_data(data, "x")
end

function calls_on_package_data(data::FakeDaf.Reader)::Int
    values = package_data(data)
    return length(values)  # UNKNOWN length
end

function calls_on_named_package_data(data::FakeDaf.Reader)::Int
    values = named_package_data(data; name = "x")
    return length(values)  # UNKNOWN length
end

function calls_on_typed_package_data(data::FakeDaf.Reader)::Int
    values = typed_package_data(data)
    return length(values)
end

function calls_on_mapped_package_data(data::FakeDaf.Reader)::Int
    values_per_data = map(package_data, [data])
    return length(values_per_data)  # UNKNOWN length
end

# Functions of the package which take a value of unknown type in a `@nospecialize` parameter: positionally, as a
# keyword argument, and as the computed default of one. A body which only passes the value on is fine, and one which
# computes with it is reported. A specialized parameter isn't checked, so the call which gives it the value is.
Base.@nospecializeinfer function checks_unspecialized(@nospecialize(values::Any))::Bool
    return values === nothing
end

Base.@nospecializeinfer function computes_with_unspecialized(@nospecialize(values::Any))::Int
    return length(values)  # UNKNOWN length
end

Base.@nospecializeinfer function computes_with_unspecialized_keyword(; @nospecialize(values::Any = nothing))::Int
    return values === nothing ? 0 : length(values)  # UNKNOWN length
end

# The lowering passes each keyword argument through the same unnamed slot, so `is_empty` follows `values` there.
Base.@nospecializeinfer function computes_with_unspecialized_default(
    data::FakeDaf.Reader;
    @nospecialize(values::Any = FakeDaf.get_data(data, "x")),
    is_empty::Bool = false,
)::Int
    return is_empty ? 0 : length(values)  # UNKNOWN length
end

function specialized_length(values::AbstractVector)::Int
    return length(values)
end

function passes_data_to_unspecialized(data::FakeDaf.Reader)::Int
    values = FakeDaf.get_data(data, "x")
    if checks_unspecialized(values)
        return computes_with_unspecialized_keyword(; values)
    end
    return computes_with_unspecialized(values) + computes_with_unspecialized_default(data)
end

# Functions without a file, as a wrapping macro (e.g. `@documented`) generates them: their bodies have no line numbers.
# One passes its keyword argument on to an inner function of the package, and one computes with its argument, which is
# reported where it is given the value.
Base.@nospecializeinfer function computes_with_wrapped_inner(; @nospecialize(values::Any = nothing))::Int
    return values === nothing ? 0 : length(values)  # UNKNOWN length
end

@eval $(Base.remove_linenums!(
    quote
        Base.@nospecializeinfer function computes_with_wrapper(; @nospecialize(values::Any = nothing))::Int
            return computes_with_wrapped_inner(; values)
        end
        Base.@nospecializeinfer function computes_in_wrapper(@nospecialize(values::Any))::Int
            return length(values)
        end
    end,
))

function passes_data_to_wrappers(data::FakeDaf.Reader)::Int
    values = FakeDaf.get_data(data, "x")
    count = computes_with_wrapper(; values)
    return count + computes_in_wrapper(values)  # UNKNOWN length
end

function reassigns_data(data::FakeDaf.Reader)::Int
    values = FakeDaf.get_data(data, "x")
    FakeDaf.store!(data, values)
    values = [1, 2]
    return length(values)
end

function passes_data_to_specialized(data::FakeDaf.Reader)::Int
    values = FakeDaf.get_data(data, "x")
    return specialized_length(values)  # UNKNOWN specialized_length
end

# A stand-in for NamedArrays, with getters which return a `NamedArray` or `nothing`, and a union, as `get_vector` and
# queries do.
module FakeNamedArrays

struct NamedArray{T, N} <: AbstractArray{T, N}
    array::Array{T, N}
end

Base.size(named_array::NamedArray)::Tuple = size(named_array.array)

Base.getindex(named_array::NamedArray, indices...)::Any = named_array.array[indices...]

Base.setindex!(named_array::NamedArray, value::Any, indices...)::Any = (named_array.array[indices...] = value)

function Base.names(named_array::NamedArray, dimension::Integer)::Vector{String}
    return String[string(index) for index in axes(named_array.array, dimension)]
end

function maybe_named(values::Vector{Int})::Union{NamedArray, Nothing}
    return isempty(values) ? nothing : NamedArray(values)
end

function any_named(values::Vector{Int})::Union{NamedArray, Set{String}, Int}
    return NamedArray(values)
end

end  # module

function named_entry(named_vector::FakeNamedArrays.NamedArray{Int, 1})::Int
    return named_vector[1]  # NAMED getindex
end

function named_view(named_matrix::FakeNamedArrays.NamedArray)::AbstractVector
    return view(named_matrix, 1, :)  # NAMED view
end

function named_views(named_matrix::FakeNamedArrays.NamedArray)::AbstractVector
    return @views named_matrix[1, :]  # NAMED maybeview
end

function named_store!(named_vector::FakeNamedArrays.NamedArray)::Nothing
    named_vector[1] = 0  # NAMED setindex!
    return nothing
end

function named_fill!(named_matrix::FakeNamedArrays.NamedArray)::Nothing
    named_matrix[1, :] .= 0  # NAMED dotview
    return nothing
end

function named_axis(named_matrix::FakeNamedArrays.NamedArray)::Vector{String}
    return names(named_matrix, 1)  # NAMED names
end

function maybe_named_entry(values::Vector{Int})::Int
    return FakeNamedArrays.maybe_named(values)[1]  # NAMED getindex
end

function any_named_entry(values::Vector{Int})::Any
    return FakeNamedArrays.any_named(values)[1]  # NAMED getindex
end

function plain_entry(named_vector::FakeNamedArrays.NamedArray{Int, 1})::Int
    return named_vector.array[1]
end

function abstract_entry(vector::AbstractVector{Int})::Int
    return vector[1]
end

function untyped_entry(vector::Any)::Any
    return vector[1]
end

function captured_entries(named_vector::FakeNamedArrays.NamedArray{Int, 1})::Vector{Int}
    return map(index -> named_vector[index], 1:2)
end

# A stand-in for TanayLabUtilities, whose `is_unspecialized_type` marks the types which are never specialized.
module FakeTanayLabUtilities

is_unspecialized_type(::Type)::Bool = false

end  # module

# A type which is never specialized, marked where it's defined.
abstract type Handle end

FakeTanayLabUtilities.is_unspecialized_type(::Type{<:Handle})::Bool = true

function specialized_handle(handle::Handle)::Int  # UNSPECIALIZED handle
    return 1
end

Base.@nospecializeinfer function unspecialized_handle(@nospecialize(handle::Handle))::Int
    return 1
end

function uninferred_handle(@nospecialize(handle::Handle))::Int  # UNSPECIALIZED @nospecializeinfer
    return 1
end

function maybe_handle(handle::Union{Handle, Nothing})::Int  # UNSPECIALIZED handle
    return 1
end

function handles_count(handles::AbstractVector{<:Handle})::Int  # UNSPECIALIZED handles
    return length(handles)
end

function keyword_handle(handle::Handle; scale::Int = 1)::Int  # UNSPECIALIZED handle
    return scale
end

Base.@nospecializeinfer function unspecialized_keyword_handle(@nospecialize(handle::Handle); scale::Int = 1)::Int
    return scale
end

function optional_handle(handle::Handle, scale::Int = 1)::Int  # UNSPECIALIZED handle
    return scale
end

# An argument which is only passed on, whose type isn't marked. A method which takes only some of its types, as
# `handles_count` does, is the method for these types, and isn't reported.
Base.@nospecializeinfer function passed_on(@nospecialize(values::AbstractVector))::Int
    handles_count(values)
    first_value(values)  # PASSED values PLAIN first_value
    return values_count(values)  # PASSED values PLAIN values_count
end

function first_value(values::AbstractVector{T})::T where {T}
    return values[1]
end

function values_count(values::AbstractVector)::Int
    return length(values)
end

# A `@nospecialize` argument passed on as is to a method which specializes on it. A method which doesn't specialize on
# it, a plain constructor, a function of another package, and a value computed from the argument aren't reported.
Base.@nospecializeinfer function passes_handle(@nospecialize(handle::Handle), count::Int)::Int
    specialized_handle(handle)  # PASSED handle PLAIN specialized_handle
    keyword_handle(handle; scale = count)  # PASSED handle PLAIN keyword_handle
    unspecialized_handle(handle)
    HandleHolder(handle)
    identity(handle)
    specialized_handle(identity(handle))
    return count
end

# A barrier called once per call goes through `Core.invokelatest`. A barrier called in a loop, or by a method which
# calls itself, directly or through one other function, is a plain call.
Base.@nospecializeinfer function passes_through_invokelatest(@nospecialize(handle::Handle))::Int
    return Core.invokelatest(specialized_handle, handle)::Int  # PASSED handle
end

Base.@nospecializeinfer function passes_in_loop(@nospecialize(handle::Handle), count::Int)::Int
    total = 0
    for _ in 1:count
        total += specialized_handle(handle)  # PASSED handle
    end
    return total
end

Base.@nospecializeinfer function passes_recursively(@nospecialize(handle::Handle), depth::Int)::Int
    specialized_handle(handle)  # PASSED handle
    return depth > 0 ? passes_recursively(handle, depth - 1) : depth
end

Base.@nospecializeinfer function visits_handle(@nospecialize(handle::Handle), depth::Int)::Int
    specialized_handle(handle)  # PASSED handle
    return visits_deeper(handle, depth)
end

Base.@nospecializeinfer function visits_deeper(@nospecialize(handle::Handle), depth::Int)::Int
    return depth > 0 ? visits_handle(handle, depth - 1) : depth
end

# A method of a function of another module, which calls itself.
module Visits
function visit_handle end
end

Base.@nospecializeinfer function Visits.visit_handle(@nospecialize(handle::Handle), depth::Int)::Int
    specialized_handle(handle)  # PASSED handle
    return depth > 0 ? Visits.visit_handle(handle, depth - 1) : depth
end

# Reading a field through the package's own `getproperty` specializes on purpose, and isn't a barrier.
abstract type Fielded end

struct FieldedValue <: Fielded
    value::Int
end

function Base.getproperty(fielded::Fielded, name::Symbol)::Any
    return getfield(fielded, name)
end

Base.@nospecializeinfer function reads_field(@nospecialize(fielded::Fielded))::Int
    return fielded.value  # PASSED fielded
end

# The body of a method with keyword arguments runs once per call. A closure may run any number of times.
Base.@nospecializeinfer function passes_with_keyword(@nospecialize(handle::Handle); count::Int = 1)::Int
    specialized_handle(handle)  # PASSED handle PLAIN specialized_handle
    return count
end

function passes_in_closure(handles::Vector{Handle})::Vector{Int}
    visit = Base.@nospecializeinfer function (@nospecialize(handle::Handle),)
        return specialized_handle(handle)::Int  # PASSED handle
    end
    return map(visit, handles)
end

# A concrete type with a marked parameter has a single type to compile for.
function concrete_handles_count(handles::Vector{Handle})::Int
    return length(handles)
end

# `@nospecialize` of an unnamed argument does nothing. A bare `@nospecialize` in the body applies to every argument.
function unnamed_handle(@nospecialize(::Handle))::Int  # UNSPECIALIZED (unnamed)
    return 1
end

Base.@nospecializeinfer function bare_handle(::Handle)::Int
    @nospecialize
    return 1
end

# The keyword constructor of `@kwdef` takes the marked type itself as an unnamed `::Type{HandleSettings}`, which has a
# single value. `Type{<:Handle}` has many.
Base.@kwdef struct HandleSettings <: Handle
    scale::Int = 1
end

# The keyword constructor `HandleBox{H}(; handle)` of a parametric `@kwdef` passes its own type to its body.
Base.@kwdef struct HandleBox{H <: Handle} <: Handle
    handle::H
end

function handle_type_name(type::Type{<:Handle})::String  # UNSPECIALIZED type
    return string(type)
end

# Julia specializes on a type variable of the method, even for a `@nospecialize` argument. A bound inside the declared
# type isn't such a variable.
Base.@nospecializeinfer function first_entry(@nospecialize(row::Vector{T}))::T where {T}  # UNSPECIALIZED row
    return row[1]
end

Base.@nospecializeinfer function first_integer_entry(@nospecialize(row::Vector{<:Integer}))::Integer
    return row[1]
end

# The default constructors aren't reported. A constructor which does more than `new` is.
struct HandleHolder
    handle::Handle
end

function HandleHolder(handle::Handle, ::Int)::HandleHolder  # UNSPECIALIZED handle
    return HandleHolder(handle)
end

# The package which the piracy cases patch.
module Shapes

abstract type Shape end

struct Square <: Shape end

struct Circle <: Shape end

struct Line <: Shape end

struct Dot <: Shape end

is_round(::Shape)::Bool = false

corners(::Shape)::Int = 0

end  # module

"""
The package whose piracy is checked. Each problem is marked on the line of its method. The docstring tests that the
rule finds the `if`s of a documented module.
"""
module Patches

using ..Shapes

struct Own end

# Shapes 1.0: `is_round(Circle())` is false.
if !Shapes.is_round(Shapes.Circle())
    Shapes.is_round(::Shapes.Circle)::Bool = true
end

# Shapes 1.0: `is_round(Dot())` is false.
@static if !Shapes.is_round(Shapes.Dot())
    Shapes.is_round(::Shapes.Dot)::Bool = true
end

Shapes.corners(::Own)::Int = 0

Shapes.corners(::Shapes.Square)::Int = 4  # PIRACY outside

if Shapes.corners(Shapes.Line()) == 0
    Shapes.corners(::Shapes.Line)::Int = 2  # PIRACY comment
end

# Shapes 1.0: `corners(Dot())` is 0. The condition tests another method.
if Shapes.corners(Shapes.Square()) == 4
    Shapes.corners(::Shapes.Dot)::Int = 1  # PIRACY flip
end

end  # module

end  # module

# Verify the rules find exactly the known cases. The boxed variables are found through Julia internals, which a new
# Julia version may change. Without this, such a change would make the rule silently find nothing.
function self_test()::Nothing
    path = realpath(@__FILE__)
    expected_boxed = Tuple{Int, String}[]
    for (line_number, line_text) in enumerate(readlines(path))
        boxed_match = match(r"# BOXED (\w+)$", line_text)
        if boxed_match !== nothing
            push!(expected_boxed, (line_number, boxed_match.captures[1]))
        end
    end
    found_boxed = [
        (line_number, name) for
        (_, line_number, name) in boxed_variables(Set{Module}([FlossFixtures]), Set{String}([path]))
    ]
    if found_boxed != expected_boxed || length(expected_boxed) != 5
        error("floss self-test failed: boxed variables: $(found_boxed) expected: $(expected_boxed)")
    end

    expected_random = Tuple{Int, String}[]
    for (line_number, line_text) in enumerate(readlines(path))
        random_match = match(r"# RANDOM (\w+)$", line_text)
        if random_match !== nothing
            push!(expected_random, (line_number, random_match.captures[1]))
        end
    end
    found_random = Tuple{Int, String}[
        (line_number, String(last(split(problem)))) for
        (_, line_number, problem) in global_random_generator_uses(Set{Module}([FlossFixtures]), Set{String}([path]))
    ]
    if found_random != expected_random || length(expected_random) != 8
        error("floss self-test failed: global random generator uses: $(found_random) expected: $(expected_random)")
    end

    expected_unknown = Tuple{Int, String}[]
    for (line_number, line_text) in enumerate(readlines(path))
        unknown_match = match(r"# UNKNOWN (\w+)$", line_text)
        if unknown_match !== nothing
            push!(expected_unknown, (line_number, unknown_match.captures[1]))
        end
    end
    found_unknown = Tuple{Int, String}[
        (line_number, String(last(split(problem)))) for (_, line_number, problem) in unknown_type_calls(
            Set{Module}([FlossFixtures]),
            Set{String}([path]),
            FlossFixtures.FakeDaf,
            FlossFixtures.FakeDaf.Reader,
        )
    ]
    if found_unknown != expected_unknown || length(expected_unknown) != 17
        error("floss self-test failed: calls on values of unknown type: $(found_unknown) expected: $(expected_unknown)")
    end

    expected_named = Tuple{Int, String}[]
    for (line_number, line_text) in enumerate(readlines(path))
        named_match = match(r"# NAMED (\S+)$", line_text)
        if named_match !== nothing
            push!(expected_named, (line_number, named_match.captures[1]))
        end
    end
    found_named = Tuple{Int, String}[
        (line_number, String(last(split(problem)))) for (_, line_number, problem) in named_array_calls(
            Set{Module}([FlossFixtures]),
            Set{String}([path]),
            FlossFixtures.FakeNamedArrays.NamedArray,
        )
    ]
    if found_named != expected_named || length(expected_named) != 8
        error("floss self-test failed: calls through a NamedArray: $(found_named) expected: $(expected_named)")
    end

    expected_specialized = Tuple{Int, String}[]
    for (line_number, line_text) in enumerate(readlines(path))
        specialized_match = match(r"# UNSPECIALIZED (\S+)$", line_text)
        if specialized_match !== nothing
            push!(expected_specialized, (line_number, specialized_match.captures[1]))
        end
    end
    found_specialized = Tuple{Int, String}[
        (line_number, String(last(split(problem)))) for (_, line_number, problem) in specialized_arguments(
            Set{Module}([FlossFixtures]),
            Set{String}([path]),
            FlossFixtures.FakeTanayLabUtilities.is_unspecialized_type,
        )
    ]
    if found_specialized != expected_specialized || length(expected_specialized) != 10
        error("floss self-test failed: specialized arguments: $(found_specialized) expected: $(expected_specialized)")
    end

    expected_passed = Tuple{Int, String}[]
    expected_plain = Tuple{Int, String}[]
    for (line_number, line_text) in enumerate(readlines(path))
        passed_match = match(r"# PASSED (\S+)(?: PLAIN (\S+))?$", line_text)
        if passed_match !== nothing
            push!(expected_passed, (line_number, passed_match.captures[1]))
            if passed_match.captures[2] !== nothing
                push!(expected_plain, (line_number, passed_match.captures[2]))
            end
        end
    end
    passed_arguments, plain_barriers = specialized_passed_arguments(Set{Module}([FlossFixtures]), Set{String}([path]))
    found_passed = Tuple{Int, String}[
        (line_number, String(last(split(problem)))) for (_, line_number, problem) in passed_arguments
    ]
    if found_passed != expected_passed || length(expected_passed) != 12
        error("floss self-test failed: passed-on arguments: $(found_passed) expected: $(expected_passed)")
    end
    found_plain =
        Tuple{Int, String}[(line_number, String(last(split(problem)))) for (_, line_number, problem) in plain_barriers]
    if found_plain != expected_plain || length(expected_plain) != 5
        error("floss self-test failed: plain barriers: $(found_plain) expected: $(expected_plain)")
    end

    found_untyped = mktemp() do module_path, io
        write(io, "module M\nUNTYPED = 1\nconst ALIAS = Int\nTYPED::Int = 1\nend\n")
        close(io)
        return untyped_module_variables(module_path)
    end
    if found_untyped != [(2, "UNTYPED")]
        error("floss self-test failed: module-level variables: $(found_untyped) expected: [(2, \"UNTYPED\")]")
    end

    found_comprehensions = mktemp() do module_path, io
        write(
            io,
            """
            module M
            indices(dict, names) = [get(dict, name, 0) for name in names]
            typed_indices(dict, names) = UInt32[get(dict, name, 0) for name in names]
            total(values) = sum(value for value in values)
            pairs(values) = [(left, right) for left in values for right in values]
            copied(values) = eltype(values)[value for value in values]
            nested(values) = Vector{eltype(values)}[[value] for value in values]
            parametric(values::Vector{T}) where {T} = T[value for value in values]
            named(values) = (value_type = eltype(values); value_type[value for value in values])
            function assigned(values)
                Element = eltype(values)
                return Element[value for value in values]
            end
            bounded(sets) = AbstractSet{<:AbstractString}[set for set in sets]
            dotted(values) = Base.RefValue{Int}[Ref(value) for value in values]
            end
            """,
        )
        close(io)
        return Int[line_number for (line_number, _) in unstatic_comprehensions(module_path)]
    end
    if found_comprehensions != [2, 5, 6, 7, 9, 12]
        error("floss self-test failed: unstatic comprehensions: $(found_comprehensions) expected: [2, 5, 6, 7, 9, 12]")
    end

    found_comparisons = mktemp() do module_path, io
        write(
            io,
            """
            module M
            is_unnamed(name) = name == ""
            named_mask(names) = names .!= ""
            is_blank(text) = "" === text
            is_set(value) = !isempty(value)
            is_x(text) = text == "x"
            end
            """,
        )
        close(io)
        return Int[line_number for (line_number, _) in empty_string_comparisons(module_path)]
    end
    if found_comparisons != [2, 3, 4]
        error("floss self-test failed: empty string comparisons: $(found_comparisons) expected: [2, 3, 4]")
    end

    found_turbo_loops = mktemp() do module_path, io
        write(
            io,
            """
            module M
            fill_one!(x) = @turbo for i in eachindex(x); x[i] = 1; end
            fill_two!(x) = LoopVectorization.@turbo for i in eachindex(x); x[i] = 2; end
            fill_three!(x) = @tturbo for i in eachindex(x); x[i] = 3; end
            fill_four!(x) = @checked_turbo for i in eachindex(x); x[i] = 4; end
            describe() = "a @turbo loop"
            end
            """,
        )
        close(io)
        return Int[line_number for (line_number, _) in plain_turbo_loops(module_path)]
    end
    if found_turbo_loops != [2, 3, 4]
        error("floss self-test failed: plain turbo loops: $(found_turbo_loops) expected: [2, 3, 4]")
    end

    found_unnamed = mktemp() do module_path, io
        write(
            io,
            """
            module M
            unnamed(@nospecialize(::Int)) = 1
            underscore(@nospecialize(_::Int)) = 2
            qualified(Base.@nospecialize(::Int)) = 3
            defaulted(@nospecialize(::Int = 1)) = 4
            named(@nospecialize(value::Int)) = 5
            underscore_named(@nospecialize(_value::Int)) = 6
            function bare(::Int)
                @nospecialize
                return 7
            end
            end
            """,
        )
        close(io)
        return Int[line_number for (line_number, _) in unnamed_nospecialize_arguments(module_path)]
    end
    if found_unnamed != [2, 3, 4, 5]
        error("floss self-test failed: unnamed @nospecialize arguments: $(found_unnamed) expected: [2, 3, 4, 5]")
    end

    found_sparse_conversions = mktemp() do module_path, io
        write(
            io,
            """
            module M
            as_matrix(matrix) = SparseMatrixCSC(matrix)
            as_vector(vector) = SparseArrays.SparseVector(vector)
            as_mask(vector) = SparseVector{Bool}(vector)
            as_typed(matrix) = SparseMatrixCSC{Float32, UInt32}(matrix)
            from_parts(n, nzind, nzval) = SparseVector(n, nzind, nzval)
            from_splat(parts) = SparseMatrixCSC(parts...)
            SparseArrays.SparseMatrixCSC(matrix::Wrapper) = matrix.sparse
            function SparseArrays.SparseVector(vector::Wrapper)
                return vector.sparse
            end
            \"\"\"
                SparseMatrixCSC(matrix)
            \"\"\"
            documented(matrix) = sparse_matrix_csc(matrix)
            end
            """,
        )
        close(io)
        return Int[line_number for (line_number, _) in raw_sparse_conversions(module_path)]
    end
    if found_sparse_conversions != [2, 3, 4]
        error("floss self-test failed: raw sparse conversions: $(found_sparse_conversions) expected: [2, 3, 4]")
    end

    found_workload_calls = mktemp() do module_path, io
        write(
            io,
            """
            module Lab
            api(value) = value
            struct Data end
            end
            module Workloads
            using ..Lab: api, Data
            import ..Lab
            own(value) = value
            function run_cases()
                api(1)
                Lab.api(2)
                Core.invokelatest(api, 3)
                own(4)
                Data()
                api.([5])
                return sum([6])
            end
            end
            """,
        )
        close(io)
        fixtures_module = Module()
        Base.include(fixtures_module, module_path)
        # The fixtures' bindings exist only in the worlds after the `include`.
        return Base.invokelatest() do
            return Int[
                line_number for (line_number, _) in
                direct_workload_calls(module_path, fixtures_module.Workloads, Set{Module}([fixtures_module.Lab]))
            ]
        end
    end
    if found_workload_calls != [10, 11, 14, 15]
        error("floss self-test failed: direct workload calls: $(found_workload_calls) expected: [10, 11, 14, 15]")
    end

    found_dependencies = mktempdir() do directory
        mkpath(joinpath(directory, "src", "inner"))
        write(
            joinpath(directory, "src", "M.jl"),
            """
            module M
            using Used
            import Imported: name
            @eval using Evaluated
            using .Relative
            include("inner/N.jl")
            end
            """,
        )
        write(joinpath(directory, "src", "inner", "N.jl"), "import Nested as Alias\n")
        mkpath(joinpath(directory, "vendored"))
        write(joinpath(directory, "vendored", "V.jl"), "using Vendored\n")
        write(
            joinpath(directory, "Project.toml"),
            """
            name = "M"

            [deps]
            Evaluated = "00000000-0000-0000-0000-000000000001"
            Exempt = "00000000-0000-0000-0000-000000000002"
            Imported = "00000000-0000-0000-0000-000000000003"
            Nested = "00000000-0000-0000-0000-000000000004"
            Unused = "00000000-0000-0000-0000-000000000005"
            Used = "00000000-0000-0000-0000-000000000006"
            Vendored = "00000000-0000-0000-0000-000000000007"

            [compat]
            Unused = "1"
            """,
        )
        return Int[
            line_number for (line_number, _) in unused_dependencies(
                joinpath(directory, "Project.toml"),
                [joinpath(directory, "src"), joinpath(directory, "vendored")],
                Set{String}(["Exempt"]),
            )
        ]
    end
    if found_dependencies != [8]
        error("floss self-test failed: unused dependencies: $(found_dependencies) expected: [8]")
    end

    # This deletes methods of the fixtures, so it comes last.
    expected_piracies = Tuple{Int, String}[]
    for (line_number, line_text) in enumerate(readlines(path))
        piracy_match = match(r"# PIRACY (\w+)$", line_text)
        if piracy_match !== nothing
            push!(expected_piracies, (line_number, piracy_match.captures[1]))
        end
    end
    found_piracies = Tuple{Int, String}[
        (line_number, String(something(match(r"outside|comment|flip|fails", problem)).match)) for
        (_, line_number, problem) in piracies(Set{Module}([FlossFixtures.Patches]), Set{String}([path]))
    ]
    if found_piracies != expected_piracies || length(expected_piracies) != 3
        error("floss self-test failed: type piracy: $(found_piracies) expected: $(expected_piracies)")
    end

    return nothing
end

# The module of a loaded package, or `nothing` if it isn't loaded.
function loaded_package_module(name::AbstractString)::Union{Module, Nothing}
    for (package_id, loaded_module) in Base.loaded_modules
        if package_id.name == name
            return loaded_module
        end
    end
    return nothing
end

# The modules of the lab packages: the package itself, and the loaded packages which the manifest gives by `path` (from
# the source trees beside it, rather than from a registry).
function lab_package_modules(root_module::Module)::Set{Module}
    lab_modules = Set{Module}([root_module])
    manifest_path = Base.project_file_manifest_path(Base.active_project())
    if manifest_path !== nothing
        for (name, entries) in TOML.parsefile(manifest_path)["deps"]
            if any(entry -> haskey(entry, "path"), entries)
                package_module = loaded_package_module(name)
                if package_module !== nothing
                    push!(lab_modules, package_module)
                end
            end
        end
    end
    return lab_modules
end

function floss(root_module::Module)::Nothing
    relative_path_per_path = Dict{String, String}()
    problems_per_path = Dict{String, Vector{Tuple{Int, String}}}()
    for directory in filter(isdir, ["src", "test"])
        for file_name in readdir(directory)
            if endswith(file_name, ".jl")
                path = realpath("$(directory)/$(file_name)")
                relative_path_per_path[path] = "$(directory)/$(file_name)"
                problems = problems_per_path[path] = Tuple{Int, String}[]
                for (line_number, name) in untyped_module_variables(path)
                    push!(problems, (line_number, "Module-level variable is neither const nor typed: $(name)"))
                end
                for (line_number, problem) in empty_string_comparisons(path)
                    push!(problems, (line_number, problem))
                end
                for (line_number, problem) in plain_turbo_loops(path)
                    push!(problems, (line_number, problem))
                end
                for (line_number, problem) in unnamed_nospecialize_arguments(path)
                    push!(problems, (line_number, problem))
                end
                # The element types of comprehensions and the types of sparse arrays matter only for the speed of the
                # package's own code.
                if directory == "src"
                    for (line_number, problem) in unstatic_comprehensions(path)
                        push!(problems, (line_number, problem))
                    end
                    for (line_number, problem) in raw_sparse_conversions(path)
                        push!(problems, (line_number, problem))
                    end
                end
            end
        end
    end

    # The tests needn't load the package itself, since `Pkg.test` does. The files in `vendored` are copied from another
    # project. The package loads them, so their dependencies are the package's. A package without tests, such as the
    # Julia package inside a Python package, has no test project.
    projects =
        Tuple{String, Vector{String}, Set{String}}[("Project.toml", filter(isdir, ["src", "vendored"]), Set{String}())]
    if isfile("test/Project.toml")
        push!(projects, ("test/Project.toml", ["test"], Set{String}([PACKAGE_NAME])))
    end
    for (project_path, directories, exempt) in projects
        path = realpath(project_path)
        relative_path_per_path[path] = project_path
        problems_per_path[path] = unused_dependencies(project_path, directories, exempt)
    end

    # These rules check the package's loaded methods, so they check only its own files.
    modules = package_modules(root_module)
    source_paths =
        Set{String}(path for (path, relative_path) in relative_path_per_path if startswith(relative_path, "src/"))
    for (path, line_number, name) in boxed_variables(modules, source_paths)
        push!(problems_per_path[path], (line_number, "Captured variable is boxed: $(name)"))
    end
    for (path, line_number, problem) in global_random_generator_uses(modules, source_paths)
        push!(problems_per_path[path], (line_number, problem))
    end
    # The values a package gets from DataAxesFormats, whose types aren't known, go to barriers (`JULIA_RULES.md` item
    # 21). DataAxesFormats' own code isn't checked for them, since it is the source of these values.
    data_axes_formats = loaded_package_module("DataAxesFormats")
    if data_axes_formats !== nothing && PACKAGE_NAME != "DataAxesFormats"
        for (path, line_number, problem) in
            unknown_type_calls(modules, source_paths, data_axes_formats, data_axes_formats.DafReader)
            push!(problems_per_path[path], (line_number, problem))
        end
    end
    # A `NamedArray` is only a wrapper at the package's API (`JULIA_RULES.md` item 25).
    named_arrays = loaded_package_module("NamedArrays")
    if named_arrays !== nothing
        for (path, line_number, problem) in named_array_calls(modules, source_paths, named_arrays.NamedArray)
            push!(problems_per_path[path], (line_number, problem))
        end
    end
    # An argument of a type which TanayLabUtilities marks is never specialized (`JULIA_RULES.md` item 20).
    tanay_lab_utilities = loaded_package_module("TanayLabUtilities")
    is_unspecialized_type = if tanay_lab_utilities !== nothing && isdefined(tanay_lab_utilities, :is_unspecialized_type)
        tanay_lab_utilities.is_unspecialized_type
    else
        Returns(false)
    end
    for (path, line_number, problem) in specialized_arguments(modules, source_paths, is_unspecialized_type)
        push!(problems_per_path[path], (line_number, problem))
    end
    # A `@nospecialize` argument stays unspecialized in the package's methods it's passed to (`JULIA_RULES.md` item 20).
    # A barrier called once per call goes through `Core.invokelatest`, even when its call has a `NOFLOSS`.
    passed_arguments, plain_barriers = specialized_passed_arguments(modules, source_paths)
    for (path, line_number, problem) in passed_arguments
        push!(problems_per_path[path], (line_number, problem))
    end
    unskipped_problems = Set{Tuple{String, Int, String}}(plain_barriers)
    for (path, line_number, problem) in plain_barriers
        push!(problems_per_path[path], (line_number, problem))
    end
    # The precompile workload calls the lab packages' functions through `Core.invokelatest` (`WORKLOAD_RULES.md`).
    if isfile("src/workloads.jl") && isdefined(root_module, :Workloads)
        path = realpath("src/workloads.jl")
        for (line_number, problem) in
            direct_workload_calls(path, getfield(root_module, :Workloads), lab_package_modules(root_module))
            push!(problems_per_path[path], (line_number, problem))
        end
    end
    # This deletes methods of the package, so it comes last.
    for (path, line_number, problem) in piracies(modules, source_paths)
        push!(problems_per_path[path], (line_number, problem))
    end

    errors = 0
    skipped = 0
    unused = 0
    for path in sort!(collect(keys(problems_per_path)); by = path -> relative_path_per_path[path])
        relative_path = relative_path_per_path[path]
        no_floss_lines = Set{Int}()
        for (line_number, line_text) in enumerate(readlines(path))
            if contains(line_text, "NOFLOSS")
                push!(no_floss_lines, line_number)
            end
        end
        unused_no_floss_lines = copy(no_floss_lines)
        for (line_number, problem) in sort!(problems_per_path[path])
            if line_number in no_floss_lines && !((path, line_number, problem) in unskipped_problems)
                delete!(unused_no_floss_lines, line_number)
                skipped += 1
            else
                println("$(relative_path):$(line_number): $(problem)")
                errors += 1
            end
        end
        for line_number in sort!(collect(unused_no_floss_lines))
            println("$(relative_path):$(line_number): unused NOFLOSS directive")
            unused += 1
        end
    end

    counts = String[]
    if errors > 0
        push!(counts, "$(errors) errors")
    end
    if skipped > 0
        push!(counts, "$(skipped) skipped")
    end
    if unused > 0
        push!(counts, "$(unused) unused")
    end
    if isempty(counts)
        println("Floss: clean!")
    else
        println("Floss: $(join(counts, ", "))")
    end

    if errors + unused > 0
        exit(1)
    end
    return nothing
end

self_test()
@eval using $(Symbol(PACKAGE_NAME))
floss(getfield(Main, Symbol(PACKAGE_NAME)))
