# Write the code lines of the package's sources to `deps/code_lines_table.log`. A code line is a line of the lowered
# code of one of the package's methods. Each line is written as `grep -H -n` gives a line of a coverage file, with the
# count `N`. So `untested_lines.sh` reads it with the coverage files, and tells a code line without a count (which the
# tests never compiled) from a line which isn't code at all.

using TOML

include("package_methods.jl")

PACKAGE_NAME = TOML.parsefile("Project.toml")["name"]

# Julia generates the constructors of a struct, at the line of its first field (or of the `struct` line, if it has no
# fields). Coverage never counts these lines, so they aren't code lines. A macro such as `@kwdef` may come before the
# `struct`. A constructor written in the struct also takes the struct as its first argument, but it is at the line of
# its own definition.
function is_generated_constructor(code::Core.CodeInfo, method::Method, source_lines::AbstractVector{String})::Bool
    return code.slotnames[1] == Symbol("#ctor-self#") &&
           1 <= method.line <= length(source_lines) &&
           occursin(
               r"^\s*((@[A-Za-z_.]+\s+)*(mutable\s+)?struct\b|[A-Za-z_][A-Za-z0-9_!]*\s*(::|$|#))",
               source_lines[method.line],
           )
end

# A macro runs when the code which uses it is compiled, mostly before the tests run, so a line of it without a count
# isn't untested.
function is_macro(method::Method)::Bool
    return startswith(String(method.name), "@")
end

function write_code_lines(root_module::Module, table_path::AbstractString)::Nothing
    relative_path_per_path = Dict{String, String}()
    for file_name in readdir("src")
        if endswith(file_name, ".jl")
            relative_path_per_path[realpath("src/$(file_name)")] = "src/$(file_name)"
        end
    end

    source_lines_per_path = Dict{String, Vector{String}}()
    code_lines = Set{Tuple{String, Int}}()
    foreach_package_method(package_modules(root_module), Set{String}(keys(relative_path_per_path))) do method, path
        source_lines = get!(() -> readlines(path), source_lines_per_path, path)
        code = Base.uncompressed_ir(method)
        if !is_macro(method) && !is_generated_constructor(code, method, source_lines)
            for position in eachindex(code.code)
                for line_info in Base.IRShow.buildLineInfoNode(code.debuginfo, method, position)
                    if line_info.file == method.file && 1 <= line_info.line <= length(source_lines)
                        push!(code_lines, (path, Int(line_info.line)))
                    end
                end
            end
        end
        return nothing
    end

    open(table_path, "w") do table
        for (path, line_number) in sort!(collect(code_lines))
            source_line = source_lines_per_path[path][line_number]
            println(table, "$(relative_path_per_path[path]).0.cov:$(line_number):$(lpad("N", 9)) $(source_line)")
        end
    end
    return nothing
end

@eval using $(Symbol(PACKAGE_NAME))
write_code_lines(getfield(Main, Symbol(PACKAGE_NAME)), "deps/code_lines_table.log")
