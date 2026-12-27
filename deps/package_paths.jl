# The paths of the copies of a package's repository: its live tree, the worktrees in its gate directories
# (`<live tree>.gates/<tag>/<repository>`), and the current copy, which may be any clone or worktree of the repository.
# A compiled file serves every copy with the same files, but its methods name their files by the path of the copy that
# compiled it. A file of the current copy is always in the repository, whatever the copy's path, so a package can be
# developed by itself in a clone or a plain worktree.

const LIVE_REPOSITORY_DIRECTORY = Ref{Union{String, Nothing}}(nothing)
const CURRENT_REPOSITORY_DIRECTORY = Ref{Union{String, Nothing}}(nothing)

# The physical path of the live tree of the repository in the current directory: its main checkout.
function live_repository_directory()::String
    if LIVE_REPOSITORY_DIRECTORY[] === nothing
        LIVE_REPOSITORY_DIRECTORY[] =
            realpath(dirname(readchomp(`git rev-parse --path-format=absolute --git-common-dir`)))
    end
    return LIVE_REPOSITORY_DIRECTORY[]
end

# The physical path of the copy of the repository in the current directory: the top of its worktree.
function current_repository_directory()::String
    if CURRENT_REPOSITORY_DIRECTORY[] === nothing
        CURRENT_REPOSITORY_DIRECTORY[] = realpath(readchomp(`git rev-parse --show-toplevel`))
    end
    return CURRENT_REPOSITORY_DIRECTORY[]
end

# The path within the repository of the `file` of one of its copies (e.g. `src/Foo.jl`), or `nothing` if the `file` is
# in no copy of the repository whose live tree is the `live_directory`, and whose current copy is the
# `current_directory`.
function path_in_repository(
    file::AbstractString,
    live_directory::AbstractString,
    current_directory::AbstractString,
)::Union{String, Nothing}
    if startswith(file, current_directory * "/")
        return String(file[(ncodeunits(current_directory) + 2):end])
    end
    repository_name = basename(live_directory)
    copy_match = match(Regex("^\\Q$(live_directory)\\E(?:\\.gates/[^/]+/\\Q$(repository_name)\\E)?/(.+)\$"), file)
    return copy_match === nothing ? nothing : String(copy_match[1])
end

# The physical path of the `file`. For a `file` in a copy of the repository, this is the file of the current copy with
# the same path within the repository. A removed gate directory is a link to the directory of the packages, so the
# physical path of a `file` there is in the live tree. Gives `""` if there's no such file.
function own_file_of(file::AbstractString)::String
    physical_file = isfile(file) ? realpath(file) : file
    path = path_in_repository(physical_file, live_repository_directory(), current_repository_directory())
    if path === nothing
        return isfile(physical_file) ? physical_file : ""
    end
    own_file = joinpath(current_repository_directory(), path)
    return isfile(own_file) ? realpath(own_file) : ""
end
