# Write the package's coverage files from the LCOV tracefiles of the test processes, in the directory given as the only
# argument. The tracefile `coverage-<pid>.info` gives a `<file>.<pid>.cov` beside each file of the repository it
# counts, as Julia writes them without a tracefile. A file of another copy of the repository counts for the current
# copy's file with the same path within the repository.

include("package_paths.jl")

# The counts per line of each file of the repository which the tracefile at `tracefile_path` counts, by the file's path
# within the repository. A line of code which never ran has a count of 0. Other lines have no count.
function counts_of_tracefile(
    tracefile_path::AbstractString,
    live_directory::AbstractString,
    current_directory::AbstractString,
)::Dict{String, Dict{Int, Int}}
    counts_per_path = Dict{String, Dict{Int, Int}}()
    counts = nothing
    for line in eachline(tracefile_path)
        if startswith(line, "SF:")
            path = path_in_repository(line[4:end], live_directory, current_directory)
            counts = path === nothing ? nothing : get!(Dict{Int, Int}, counts_per_path, path)
        elseif startswith(line, "DA:") && counts !== nothing
            fields = split(line[4:end], ",")
            line_number = parse(Int, fields[1])
            counts[line_number] = get(counts, line_number, 0) + parse(Int, fields[2])
        end
    end
    return counts_per_path
end

# Write the coverage file of the `path` with the `counts` of its lines, as Julia writes it: each line of the file,
# after its count in 9 columns, or a `-` for a line with no count.
function write_coverage_file(coverage_path::AbstractString, path::AbstractString, counts::Dict{Int, Int})::Nothing
    open(coverage_path, "w") do coverage_file
        for (line_number, source_line) in enumerate(readlines(path))
            count = get(counts, line_number, nothing)
            println(coverage_file, lpad(count === nothing ? "-" : count, 9), " ", source_line)
        end
    end
    return nothing
end

@assert length(ARGS) == 1 "usage: julia deps/coverage_files.jl <tracefiles directory>"
live_directory = live_repository_directory()
current_directory = current_repository_directory()
for tracefile_name in readdir(ARGS[1])
    pid_match = match(r"^coverage-([0-9]+)\.info$", tracefile_name)
    @assert pid_match !== nothing "not a tracefile: $(joinpath(ARGS[1], tracefile_name))"
    for (path, counts) in counts_of_tracefile(joinpath(ARGS[1], tracefile_name), live_directory, current_directory)
        file = joinpath(current_directory, path)
        write_coverage_file("$(file).$(pid_match[1]).cov", file, counts)
    end
end
