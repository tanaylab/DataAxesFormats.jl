# Verify the manifest of the workspace which holds the package in the directory given as the argument is current.

using Pkg

manifest_path = Base.project_file_manifest_path(joinpath(ARGS[1], "Project.toml"))
if manifest_path !== nothing && isfile(manifest_path) && Pkg.is_manifest_current(dirname(manifest_path)) === false
    println("The manifest of the workspace in $(dirname(manifest_path)) is stale (run `Pkg.resolve()` there).")
    exit(1)
end
