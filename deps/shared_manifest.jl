# Verify the manifest of the environment which holds the project in each directory given as an argument is current.

using Pkg

is_any_stale = false
for directory in ARGS
    manifest_path = Base.project_file_manifest_path(joinpath(directory, "Project.toml"))
    if manifest_path !== nothing && isfile(manifest_path) && Pkg.is_manifest_current(dirname(manifest_path)) === false
        println("The manifest of the environment in $(dirname(manifest_path)) is stale (run `Pkg.resolve()` there).")
        global is_any_stale = true
    end
end
if is_any_stale
    exit(1)
end
