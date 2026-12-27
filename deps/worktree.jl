using TOML

@assert 1 <= length(ARGS) <= 2 "usage: deps/worktree.sh <tag> [<commit>]"
TAG = ARGS[1]
COMMIT = length(ARGS) > 1 ? ARGS[2] : "HEAD"
PACKAGE_DIRECTORY = realpath(pwd())
PACKAGE_NAME = basename(PACKAGE_DIRECTORY)
SOURCES_DIRECTORY = dirname(PACKAGE_DIRECTORY)
WORKTREE_NAME = "$(PACKAGE_NAME).$(TAG)"
WORKTREE_LINK = joinpath(SOURCES_DIRECTORY, WORKTREE_NAME)
GATE_DIRECTORY = joinpath(SOURCES_DIRECTORY, "$(PACKAGE_NAME).gates", TAG)
WORKTREE_DIRECTORY = joinpath(GATE_DIRECTORY, PACKAGE_NAME)

# A worktree holds the whole repository. So a package in a subdirectory of its repository would get a worktree inside
# the repository's own tree.
repository_directory = readchomp(`git rev-parse --show-toplevel`)
@assert realpath(repository_directory) == PACKAGE_DIRECTORY "not a repository's root: $(PACKAGE_DIRECTORY)"
@assert !ispath(WORKTREE_LINK) && !islink(WORKTREE_LINK) "the worktree already exists: $(WORKTREE_LINK)"
@assert islink(GATE_DIRECTORY) || !ispath(GATE_DIRECTORY) "the gate directory already exists: $(GATE_DIRECTORY)"

# The gate directory, `<package>.gates/<tag>` in the directory of the packages, holds the worktree under the package's
# own name, beside a link to each other repository of the directory of the packages: to its worktree of the same tag if
# there is one, or else to its live tree. So the worktree and its siblings have the same paths relative to the gate
# directory as the live trees have relative to the directory of the packages, and the caches compiled in either serve
# the other. The path of every copy of the package starts with the path of the live package, so the tests' coverage
# counts the methods of any copy.
# A removed worktree left a link in place of its gate directory, which the new gate directory replaces.
if islink(GATE_DIRECTORY)
    rm(GATE_DIRECTORY)
end
mkpath(GATE_DIRECTORY)
# A sibling with a gate directory of the same tag is linked to it, so a change that spans packages is gated with the
# worktree of each. Once that worktree is removed, its gate directory is a link to `..`, so the same link leads to the
# sibling's live tree. So a change across packages makes the worktree of the lowest package first.
for name in readdir(SOURCES_DIRECTORY)
    if name != PACKAGE_NAME && isdir(joinpath(SOURCES_DIRECTORY, name, ".git"))
        sibling_gate_directory = joinpath(SOURCES_DIRECTORY, "$(name).gates", TAG)
        if isdir(joinpath(sibling_gate_directory, name))
            symlink(joinpath("..", "..", "$(name).gates", TAG, name), joinpath(GATE_DIRECTORY, name))
            if !islink(sibling_gate_directory)
                println("Uses the worktree: $(joinpath(SOURCES_DIRECTORY, "$(name).$(TAG)"))")
            end
        else
            symlink(joinpath("..", "..", name), joinpath(GATE_DIRECTORY, name))
        end
    end
end
run(`git worktree add --quiet --detach $(WORKTREE_DIRECTORY) $(COMMIT)`)
symlink(relpath(WORKTREE_DIRECTORY, SOURCES_DIRECTORY), WORKTREE_LINK)

# The manifest of the workspace which holds the package, so the worktree resolves to the same versions and reuses their
# compiled files. The package itself is taken from the worktree, and each other package of the directory of the
# packages through its link in the gate directory.
manifest_path = Base.project_file_manifest_path(joinpath(PACKAGE_DIRECTORY, "Project.toml"))
if manifest_path !== nothing && isfile(manifest_path)
    manifest = TOML.parsefile(manifest_path)
    for entries in values(manifest["deps"]), entry in entries
        if haskey(entry, "path")
            entry_directory = realpath(joinpath(dirname(manifest_path), entry["path"]))
            relative_directory = relpath(entry_directory, SOURCES_DIRECTORY)
            if entry_directory == PACKAGE_DIRECTORY
                entry["path"] = "."
            elseif !startswith(relative_directory, "..")
                entry["path"] = joinpath("..", relative_directory)
            else
                entry["path"] = entry_directory
            end
        end
    end
    open(joinpath(WORKTREE_DIRECTORY, "Manifest.toml"), "w") do file
        return TOML.print(file, manifest)
    end
end

println("Created: $(WORKTREE_LINK) (in $(GATE_DIRECTORY))")
println("Remove it with: make remove_worktree TAG=$(TAG)")
