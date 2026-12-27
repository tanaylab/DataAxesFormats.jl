# Fail if the package was loaded from a cache compiled in a copy of its repository other than its live tree, the
# worktrees of its gate directories and the current copy (e.g. a copy made by a spike). Such a cache serves the package
# when the files are the same, but its methods name the files of that copy. The tests' coverage, floss, JET and the code
# lines then skip these methods. The message names the cache file to delete.

using TOML

include("package_methods.jl")

# A tool environment doesn't depend on the package. The package's own project comes first, as in `jet.jl`, so the
# package is found in the current directory, and not another copy in the default environment.
pushfirst!(LOAD_PATH, ".")

package_name = TOML.parsefile("Project.toml")["name"]
root_module = Base.require(Main, Symbol(package_name))
modules = package_modules(root_module)
live_directory = live_repository_directory()
current_directory = current_repository_directory()

# A method's file is in a foreign copy if it is in no copy of the repository, but has the path within the repository of
# a file of the current copy.
own_paths = readlines(`git -C $(current_directory) ls-files -- '*.jl'`)
foreign_files = Set{String}()
Base.visit(Core.methodtable) do method
    if method.module in modules
        file = String(method.file)
        physical_file = isfile(file) ? realpath(file) : file
        if startswith(physical_file, "/") &&
           path_in_repository(physical_file, live_directory, current_directory) === nothing &&
           any(own_path -> endswith(physical_file, "/$(own_path)"), own_paths)
            push!(foreign_files, physical_file)
        end
    end
    return nothing
end

if !isempty(foreign_files)
    cache_file = Base.pkgorigins[Base.PkgId(root_module)].cachepath
    println(
        stderr,
        "$(package_name) was loaded from a cache compiled in another copy of its repository: " *
        "$(cache_file) names $(first(sort!(collect(foreign_files)))). " *
        "Delete it and $(Base.ocachefile_from_cachefile(cache_file)), then run `make precompile` again.",
    )
    exit(1)
end
