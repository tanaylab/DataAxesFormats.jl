# Prints the state of what the package is checked against: the workspace's manifest, and each lab package which the
# package or its tests depend on, directly or not. A lab package is one the manifest gives by `path`. Its state is what
# git has for its project file and its sources, and their uncommitted changes. A new file git doesn't track isn't seen.
# The output changes exactly when one of these does, so the stages which depend on it run again then.

using SHA
using TOML

# The names of the packages which a manifest entry depends on. The manifest lists them as names, or as a table from
# names to UUIDs when two of them have the same name.
function dependency_names(entry::AbstractDict)::Vector{String}
    dependencies = get(entry, "deps", String[])
    return dependencies isa AbstractDict ? collect(String, keys(dependencies)) : Vector{String}(dependencies)
end

function print_upstream_state()::Nothing
    manifest_path = Base.project_file_manifest_path(Base.active_project())::String
    manifest_entry_per_name = Dict(name => only(entries) for (name, entries) in TOML.parsefile(manifest_path)["deps"])
    println("manifest $(bytes2hex(open(sha256, manifest_path)))")

    project = TOML.parsefile("Project.toml")
    package_name = project["name"]
    pending_names = collect(String, keys(get(project, "deps", Dict())))
    if isfile("test/Project.toml")
        append!(pending_names, keys(get(TOML.parsefile("test/Project.toml"), "deps", Dict())))
    end
    seen_names = Set{String}([package_name])
    while !isempty(pending_names)
        name = pop!(pending_names)
        if !(name in seen_names) && haskey(manifest_entry_per_name, name)
            push!(seen_names, name)
            append!(pending_names, dependency_names(manifest_entry_per_name[name]))
        end
    end

    delete!(seen_names, package_name)
    for name in sort!(collect(seen_names))
        entry = manifest_entry_per_name[name]
        if haskey(entry, "path")
            directory = joinpath(dirname(manifest_path), entry["path"])
            println("package $(name)")
            print(read(`git -C $(directory) ls-files --stage -- Project.toml src ext`, String))
            print(read(`git -C $(directory) diff -- Project.toml src ext`, String))
        end
    end
    return nothing
end

print_upstream_state()
