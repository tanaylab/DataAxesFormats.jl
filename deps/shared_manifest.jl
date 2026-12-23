# Verify the manifest of the environment which holds the project in each directory given as an argument is current. An
# argument which starts with `@` names an environment of the load path, e.g. `@v#.#` for Julia's default environment.

using Pkg
using TOML

# The names a `deps` or `weakdeps` field lists, as a vector in a manifest or as a table in a manifest or a project.
function dependency_names(dependencies::Any)::Set{String}
    return Set{String}(dependencies isa AbstractDict ? keys(dependencies) : dependencies)
end

# The packages which the manifest develops by path, and whose dependencies differ from those the manifest lists for
# them. The project hash of the manifest covers only the environment's own projects, so it misses these.
function stale_developed_packages(manifest_path::AbstractString)::Vector{String}
    manifest = TOML.parsefile(manifest_path)
    stale_names = String[]
    for (package_name, entries) in get(manifest, "deps", Dict{String, Any}())
        for entry in entries
            package_path = get(entry, "path", nothing)
            if package_path !== nothing
                project_path = joinpath(dirname(manifest_path), package_path, "Project.toml")
                if isfile(project_path)
                    project = TOML.parsefile(project_path)
                    if any(
                        field ->
                            dependency_names(get(project, field, String[])) !=
                            dependency_names(get(entry, field, String[])),
                        ("deps", "weakdeps"),
                    )
                        push!(stale_names, package_name)
                    end
                end
            end
        end
    end
    return sort!(stale_names)
end

is_any_stale = false
for argument in ARGS
    directory = startswith(argument, "@") ? dirname(Base.load_path_expand(argument)) : argument
    manifest_path = Base.project_file_manifest_path(joinpath(directory, "Project.toml"))
    if manifest_path !== nothing && isfile(manifest_path)
        stale_names = stale_developed_packages(manifest_path)
        if Pkg.is_manifest_current(dirname(manifest_path)) === false || !isempty(stale_names)
            println(
                "The manifest of the environment in $(dirname(manifest_path)) is stale" *
                (isempty(stale_names) ? "" : " (the dependencies of $(join(stale_names, ", ")) changed)") *
                ".",
            )
            global is_any_stale = true
        end
    end
end
if is_any_stale
    exit(1)
end
