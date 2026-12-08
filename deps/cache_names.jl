# How Julia names a compiled cache file. Julia names a package's cache file `<package slug>_<slug>.ji`, where the second
# slug hashes the active project file (as it was spelled), the Julia binary, the flags, the CPU target and the
# preferences (`compilecache_path` in `base/loading.jl`). So only the Julia which wrote a cache file can tell which
# project it was compiled for. Included by `remove_worktree.jl`, and by scripts outside the packages.

"""
    cache_name_slug(project_file::AbstractString, flags::UInt8, preferences_hash::UInt64)::String

The slug the running Julia puts at the end of the name of a cache file it compiles while `project_file` is the active
project, with these `flags` and `preferences_hash` (both are in the cache file's header).
"""
function cache_name_slug(project_file::AbstractString, flags::UInt8, preferences_hash::UInt64)::String
    crc = Base._crc32c(project_file)
    crc = Base._crc32c(unsafe_string(Base.JLOptions().image_file), crc)
    crc = Base._crc32c(unsafe_string(Base.JLOptions().julia_bin), crc)
    crc = Base._crc32c(flags, crc)
    crc = Base._crc32c(get(ENV, "JULIA_CPU_TARGET", unsafe_string(Base.JLOptions().cpu_target)), crc)
    crc = Base._crc32c(preferences_hash, crc)
    return Base.slug(crc, 5)
end

"""
    cache_files_of_projects(project_files::AbstractVector{<:AbstractString})::Vector{String}

The cache files, in the depots of the running Julia, which it compiled while one of the `project_files` was the active
project. The project files needn't exist any more. A cache file this Julia can't read (another Julia build wrote it)
is never listed, and neither is one another process deleted during the scan.
"""
function cache_files_of_projects(project_files::AbstractVector{<:AbstractString})::Vector{String}
    compiled_name = "v$(VERSION.major).$(VERSION.minor)"
    cache_files = String[]
    for depot in unique(realpath.(filter(isdir, DEPOT_PATH)))
        compiled = joinpath(depot, "compiled", compiled_name)
        isdir(compiled) || continue
        for package in readdir(compiled)
            package_directory = joinpath(compiled, package)
            isdir(package_directory) || continue
            for file in readdir(package_directory)
                endswith(file, ".ji") || continue
                cache_file = joinpath(package_directory, file)
                # Another process may delete a cache file while this scans its directory.
                header = try
                    Base.parse_cache_header(cache_file)
                catch error
                    error isa ArgumentError || (error isa SystemError && !isfile(cache_file)) || rethrow()
                    continue
                end
                preferences_hash = header[6]
                header_flags = header[8]
                flags = header_flags isa UInt8 ? header_flags : Base._cacheflag_to_uint8(header_flags)
                slug = split(file[1:(end - length(".ji"))], "_")[end]
                if any(project_file -> cache_name_slug(project_file, flags, preferences_hash) == slug, project_files)
                    push!(cache_files, cache_file)
                end
            end
        end
    end
    return cache_files
end
