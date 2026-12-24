using TOML

include("cache_names.jl")

@assert length(ARGS) in (1, 2) "usage: deps/remove_worktree.sh <tag> [--force]"
TAG = ARGS[1]
IS_FORCED = length(ARGS) == 2
@assert !IS_FORCED || ARGS[2] == "--force" "usage: deps/remove_worktree.sh <tag> [--force]"
PACKAGE_DIRECTORY = pwd()
WORKTREE_DIRECTORY = "$(PACKAGE_DIRECTORY).$(TAG)"

@assert isdir(WORKTREE_DIRECTORY) "no such worktree: $(WORKTREE_DIRECTORY)"

# A worktree is removed only once its work is safe: nothing is left uncommitted, and its commits are on a branch (in the
# live tree, or pushed). `FORCE=1` removes it anyway, for abandoned work.
changes = read(`git -C $(WORKTREE_DIRECTORY) status --short`, String)
branches = read(`git -C $(WORKTREE_DIRECTORY) for-each-ref --contains HEAD refs/heads refs/remotes`, String)
if !IS_FORCED && (!isempty(changes) || isempty(branches))
    if !isempty(changes)
        println(stderr, "The worktree has uncommitted changes:\n$(changes)")
    end
    if isempty(branches)
        println(stderr, "The worktree's HEAD is on no branch, local or remote.")
    end
    println(stderr, "Not removed: $(WORKTREE_DIRECTORY) (add `FORCE=1` to remove it anyway)")
    exit(1)
end

# A worktree in a gate directory is reached through a link of the worktree's name. Its caches stay, since they serve the
# live tree once it has the same files. The gate directory holds only links to the live trees beside the worktree, so
# each is unlinked, never followed. The gate directory then becomes a link to the directory of the packages. The
# methods in the caches name their files by paths in the gate directory, so these paths lead to the live files.
if islink(WORKTREE_DIRECTORY)
    worktree_directory = realpath(WORKTREE_DIRECTORY)
    gate_directory = dirname(worktree_directory)
    @assert basename(dirname(gate_directory)) == "$(basename(PACKAGE_DIRECTORY)).gates" (
        "not in a gate directory: $(worktree_directory)"
    )
    run(`git worktree remove --force $(worktree_directory)`)
    rm(WORKTREE_DIRECTORY)
    for name in readdir(gate_directory)
        link_path = joinpath(gate_directory, name)
        @assert islink(link_path) "not a link in the gate directory: $(link_path)"
        rm(link_path)
    end
    rm(gate_directory)
    symlink("..", gate_directory)
    println("Removed: $(WORKTREE_DIRECTORY) (and $(gate_directory), now a link to ..)")
    exit(0)
end

# The project files the worktree's caches were compiled for: the package's own, those of its workspace (its tests and
# tools), and its documentation's. Each is spelled by the worktree's physical path, and also by the logical one when the
# shell reached it through a link.
project_paths = ["."]
workspace = get(TOML.parsefile(joinpath(WORKTREE_DIRECTORY, "Project.toml")), "workspace", Dict())
append!(project_paths, get(workspace, "projects", String[]))
push!(project_paths, "docs")
worktree_spellings = unique([WORKTREE_DIRECTORY, "$(get(ENV, "PWD", PACKAGE_DIRECTORY)).$(TAG)"])
project_files = unique([
    normpath(joinpath(worktree_spelling, project_path, "Project.toml")) for worktree_spelling in worktree_spellings
    for project_path in project_paths
])

run(`git worktree remove --force $(WORKTREE_DIRECTORY)`)
println("Removed: $(WORKTREE_DIRECTORY)")

for cache_file in cache_files_of_projects(project_files)
    for path in (cache_file, Base.ocachefile_from_cachefile(cache_file))
        if isfile(path)
            rm(path)
            println("Deleted: $(path)")
        end
    end
end
