# The methods of a loaded package, which the tools that check its code (`floss.jl`, `code_lines.jl`) walk.

include("package_paths.jl")

# The modules of the package: its own and all its submodules.
function package_modules(root_module::Module)::Set{Module}
    modules = Set{Module}([root_module])
    pending = [root_module]
    while !isempty(pending)
        parent_module = pop!(pending)
        for name in names(parent_module; all = true)
            if isdefined(parent_module, name)
                value = getfield(parent_module, name)
                if value isa Module && value !== parent_module && parentmodule(value) === parent_module
                    push!(modules, value)
                    push!(pending, value)
                end
            end
        end
    end
    return modules
end

# Call `visit(method, path)` for each method of the `modules` which has a body and is defined in the `paths`. A
# `@generated` method has no body. A method defined in another copy of the repository counts as defined in the current
# copy's file with the same path within the repository (see `package_paths.jl`).
function foreach_package_method(visit::Function, modules::Set{Module}, paths::Set{String})::Nothing
    path_per_file = Dict{Symbol, String}()
    Base.visit(Core.methodtable) do method
        if method.module in modules && isdefined(method, :source) && method.source !== nothing
            path = get!(path_per_file, method.file) do
                return own_file_of(String(method.file))
            end
            if path in paths
                visit(method, path)
            end
        end
        return nothing
    end
    return nothing
end
