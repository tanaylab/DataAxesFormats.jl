"""
View a chain of `Daf` data as a single data set. This allows creating a small `Daf` data set that contains extra (or
overriding) data on top of a larger read-only data set. In particular this allows creating several such incompatible
extra data sets (e.g., different groupings of cells to metacells), without having to duplicate the common (read only)
data.
"""
module Chains

export BaseDaf
export RecordedBase
export chain_reader
export chain_writer
export complete_chain!
export get_base_daf_links
export set_base_daf_links!

using JSON
using NamedArrays
using SparseArrays
using TanayLabUtilities

using ..Formats
using ..Keys
using ..ReadOnly
using ..Readers
using ..StorageTypes
using ..Views
using ..Writers

import ..Formats.CacheKey
import ..Formats.FormatReader
import ..Formats.Internal
import ..Queries.Query
import ..ReadOnly.DafReadOnlyWrapper
import ..Readers.stored_base_daf_links
import ..Writers.write_base_daf_links!

"""
    struct ReadOnlyChain <: DafReadOnly ... end

A wrapper for a chain of [`DafReader`](@ref) data, presenting them as a single `DafReadOnly`. When accessing the
content, the exposed value is that provided by the last data set that contains the data, that is, later data sets can
override earlier data sets. However, if an axis exists in more than one data set in the chain, then its entries must be
identical. This isn't typically created manually; instead call [`chain_reader`](@ref).
"""
struct ReadOnlyChain <: DafReadOnly
    name::AbstractString
    internal::Internal
    dafs::Vector{DafReader}
end

"""
    @kwdef struct WriteChain <: DafWriter ... end

A wrapper for a chain of [`DafReader`](@ref) data, with a final [`DafWriter`](@ref), presenting them as a single
[`DafWriter`](@ref). When accessing the content, the exposed value is that provided by the last data set that contains
the data, that is, later data sets can override earlier data sets (where the writer has the final word). However, if an
axis exists in more than one data set in the chain, then its entries must be identical. This isn't typically created
manually; instead call [`chain_reader`](@ref).

Any modifications or additions to the chain are directed at the final writer. Deletions are only allowed for data that
exists only in this writer. That is, it is impossible to delete from a chain something that exists in any of the
readers; it is only possible to override it.
"""
@kwdef struct WriteChain <: DafWriter
    name::AbstractString
    internal::Internal
    dafs::Vector{DafReader}
    daf::DafWriter
end

const AnyChain = Union{ReadOnlyChain, WriteChain}

"""
    chain_reader(dafs::AbstractVector{<:DafReader}; name::Maybe{AbstractString} = nothing)::DafReader

Create a read-only chain wrapper of [`DafReader`](@ref)s, presenting them as a single [`DafReader`](@ref). When
accessing the content, the exposed value is that provided by the last data set that contains the data, that is, later
data sets can override earlier data sets. However, if an axis exists in more than one data set in the chain, then its
entries must be identical. This isn't typically created manually; instead call [`chain_reader`](@ref).

!!! note

    While this verifies the axes are consistent at the time of creating the chain, it's no defense against modifying the
    chained data after the fact, creating inconsistent axes. *Don't do that*.
"""
Base.@nospecializeinfer function chain_reader(
    @nospecialize(dafs::AbstractVector{<:DafReader});
    name::Maybe{AbstractString} = nothing,
)::DafReadOnly
    if isempty(dafs)
        error("empty chain$(name_suffix(name))")
    end

    if length(dafs) == 1
        return read_only(dafs[1]; name)
    end

    if name === nothing
        name = join(AbstractString[daf.name for daf in dafs], ";")
        @assert name !== nothing
    end
    name = unique_name(name, ";#")

    internal_dafs = reader_internal_dafs(dafs, name)
    chain = ReadOnlyChain(name, Internal(; is_frozen = true), internal_dafs)
    @debug "Daf: $(brief(chain)) chain: $(join(AbstractString[daf.name for daf in dafs], ";"))" _group = :daf_repos
    return chain
end

"""
    chain_writer(dafs::AbstractVector{<:DafReader}; name::Maybe{AbstractString} = nothing)::DafWriter

Create a chain wrapper for a chain of [`DafReader`](@ref) data, presenting them as a single [`DafWriter`](@ref). This
acts similarly to [`chain_reader`](@ref), but requires the final entry in the chain to be a [`DafWriter`](@ref). Any
modifications or additions to the chain are directed only at this final writer. Writes to the chain use the final
writer's `packed` default.

!!! note

    Deletions are only allowed for data that exists only in the final writer. That is, it is impossible to delete from a
    chain something that exists in any of the readers; it is only possible to override it.
"""
Base.@nospecializeinfer function chain_writer(
    @nospecialize(dafs::AbstractVector{<:DafReader});
    name::Maybe{AbstractString} = nothing,
)::DafWriter
    if isempty(dafs)
        error("empty chain$(name_suffix(name))")
    end

    if length(dafs) == 1 && name === nothing
        return dafs[1]
    end

    if !(dafs[end] isa DafWriter) || dafs[end].internal.is_frozen
        error(chomp("""
              read-only final data: $(dafs[end].name)
              in write chain$(name_suffix(name))
              """))
    end

    if name === nothing
        if length(dafs) == 1
            return dafs[1]  # UNTESTED
        end
        name = join(AbstractString[daf.name for daf in dafs], ";")
        @assert name !== nothing
    else
        name = unique_name(name)
    end

    internal_dafs = reader_internal_dafs(dafs, name)
    reader = ReadOnlyChain(
        name,
        Internal(; is_frozen = false, packed_default = dafs[end].internal.packed_default),
        internal_dafs,
    )
    chain = WriteChain(; name, internal = Formats.get_internal(reader), dafs = reader.dafs, daf = dafs[end])
    @debug "Daf: $(brief(chain)) chain: $(join(AbstractString[daf.name for daf in dafs], ";"))"
    return chain
end

"""
    @kwdef struct BaseDaf
        daf::DafReader
        axes::Maybe{ViewAxes} = nothing
        data::Maybe{ViewData} = nothing
    end

One base repository of a [`complete_chain!`](@ref), and the [`viewer`](@ref) parameters to apply to it, which restrict
it to a subset of its data and/or rename that data. Pass a plain `DafReader` instead wherever the whole of it is used,
which is the common case.
"""
@kwdef struct BaseDaf
    daf::DafReader
    axes::Maybe{ViewAxes} = nothing
    data::Maybe{ViewData} = nothing
end

"""
    struct RecordedBase
        path::String
        axes::Maybe{ViewAxes}
        data::Maybe{ViewData}
    end

One immediate base of a stored repository, as returned by [`get_base_daf_links`](@ref). The `path` is as recorded,
that is, relative to the directory of the repository naming it, unless it was recorded as an absolute path. The `axes`
and `data` are the [`viewer`](@ref) parameters applied to the base, or `nothing` if the whole of it is used.
"""
struct RecordedBase
    path::String
    axes::Maybe{ViewAxes}
    data::Maybe{ViewData}
end

# Two views of one repository are two different bases, so which repository it is of is not enough to tell them apart.
function Base.:(==)(left::RecordedBase, right::RecordedBase)::Bool
    return left.path == right.path && left.axes == right.axes && left.data == right.data
end

"""
    complete_chain!(;
        base_daf::Union{DafReader, BaseDaf, AbstractVector{<:Union{BaseDaf, DafReader}}},
        new_daf::DafWriter,
        name::Maybe{AbstractString} = nothing,
        absolute::Bool = false
    )::DafWriter

Immediately after creating an empty disk based `new_daf`, chain it on top of one or more disk based base repositories,
and return the new chain. Each base is a `DafReader`, or a [`BaseDaf`](@ref) when only a view of it is used. Give
several of them when the `new_daf` rests on more than one repository - say, a repository of shared computed results and
a repository of the parameters this variant of the analysis uses, both resting in turn on the same raw data. Later bases
override earlier ones, as in any chain, and a repository reached more than once is used once, at its earliest position.

This records the bases in the `new_daf` (see [`set_base_daf_links!`](@ref)), so that the chain can be recreated by
calling [`complete_daf`](@ref DataAxesFormats.CompleteDaf.complete_daf) in the future. The `absolute` flag is passed
to it.
"""
Base.@nospecializeinfer function complete_chain!(;
    @nospecialize(base_daf::Union{DafReader, BaseDaf, AbstractVector{<:Union{BaseDaf, DafReader}}}),
    @nospecialize(new_daf::DafWriter),
    name::Maybe{AbstractString} = nothing,
    absolute::Bool = false,
)::DafWriter
    bases = recorded_immediate_bases!(new_daf, base_daf; absolute)
    base_dafs = DafReader[base.second for base in bases]
    push!(base_dafs, new_daf)
    return chain_writer(base_dafs; name)
end

"""
    get_base_daf_links(daf::DafReader)::Maybe{Vector{RecordedBase}}

The immediate bases recorded in a stored `daf` repository, which [`complete_daf`](@ref
DataAxesFormats.CompleteDaf.complete_daf) chains it on top of, or `nothing` if it has none. The bases are not opened.
Only a stored repository has bases: a chain or a view has none of its own.
"""
Base.@nospecializeinfer function get_base_daf_links(@nospecialize(daf::DafReader))::Maybe{Vector{RecordedBase}}
    record = stored_base_daf_links(daf)
    if record === nothing
        return nothing
    else
        return recorded_bases(record)
    end
end

"""
    set_base_daf_links!(
        daf::DafWriter,
        base_daf::Union{Nothing, DafReader, BaseDaf, AbstractVector{<:Union{BaseDaf, DafReader}}};
        absolute::Bool = false,
    )::Nothing

Record the immediate bases of a stored `daf` repository, replacing any it had (rebase), or record that it has none, if
`base_daf` is `nothing` (detach). Each base is a disk based `DafReader`, or a [`BaseDaf`](@ref) when only a view of it
is used. Later bases override earlier ones, as in any chain, and a base given more than once is recorded once.

This verifies that the `daf` and its bases form a valid chain (their axes agree, and the `daf` is not a base of itself),
so that [`complete_daf`](@ref DataAxesFormats.CompleteDaf.complete_daf) will be able to open it.

By default, the recorded paths are relative to the directory of the `daf`, for the common case where a group of
repositories is stored under a common root. This allows this root to be renamed or moved somewhere else and still allow
`complete_daf` to work. If `absolute` is set, then the recorded paths are absolute.
"""
Base.@nospecializeinfer function set_base_daf_links!(
    @nospecialize(daf::DafWriter),
    @nospecialize(base_daf::Union{Nothing, DafReader, BaseDaf, AbstractVector{<:Union{BaseDaf, DafReader}}});
    absolute::Bool = false,
)::Nothing
    if base_daf === nothing
        stored_repository_path(daf)
        write_base_daf_links!(daf, nothing)
    else
        recorded_immediate_bases!(daf, base_daf; absolute)
    end
    return nothing
end

# Record the immediate bases of a stored `daf` repository, after verifying they form a valid chain with it, and return
# them, each with the reader it is reached through.
Base.@nospecializeinfer function recorded_immediate_bases!(
    @nospecialize(daf::DafWriter),
    @nospecialize(base_daf::Union{DafReader, BaseDaf, AbstractVector{<:Union{BaseDaf, DafReader}}});
    absolute::Bool,
)::Vector{Pair{RecordedBase, DafReader}}
    path = stored_repository_path(daf)
    bases = immediate_bases(base_daf, dirname(path); absolute)
    base_dafs = DafReader[base.second for base in bases]
    push!(base_dafs, daf)
    chain_reader(base_dafs; name = "$(daf.name).bases")
    write_base_daf_links!(daf, base_specification(bases))
    return bases
end

# The path of a stored repository, which is the only kind that has bases of its own.
Base.@nospecializeinfer function stored_repository_path(@nospecialize(daf::DafReader))::AbstractString
    path = daf isa Union{AnyChain, DafView} ? nothing : complete_path(daf)
    if path === nothing
        error(chomp("""
              not a stored repository: $(daf.name)
              """))
    end
    return path
end

# The immediate bases of a repository: how each is recorded, and the reader it is reached through. Only the immediate
# ones - what each of them in turn rests on is recorded in it, and is found by following the records.
function immediate_bases(
    base_daf::AbstractVector,
    new_directory::AbstractString;
    absolute::Bool,
)::Vector{Pair{RecordedBase, DafReader}}
    return unique_bases(
        Pair{RecordedBase, DafReader}[immediate_base(base, new_directory; absolute) for base in base_daf],
    )
end

Base.@nospecializeinfer function immediate_bases(
    @nospecialize(base_daf::Union{DafReader, BaseDaf}),
    new_directory::AbstractString;
    absolute::Bool,
)::Vector{Pair{RecordedBase, DafReader}}
    return [immediate_base(base_daf, new_directory; absolute)]
end

Base.@nospecializeinfer function immediate_base(
    @nospecialize(base_daf::DafReader),
    new_directory::AbstractString;
    absolute::Bool,
)::Pair{RecordedBase, DafReader}
    return RecordedBase(String(base_path(base_daf, new_directory; absolute))::String, nothing, nothing) => base_daf
end

function immediate_base(base_daf::BaseDaf, new_directory::AbstractString; absolute::Bool)::Pair{RecordedBase, DafReader}
    recorded =
        RecordedBase(String(base_path(base_daf.daf, new_directory; absolute))::String, base_daf.axes, base_daf.data)
    return recorded => viewer(base_daf.daf; base_daf.axes, base_daf.data)
end

# The same base twice is the same data twice, so it is kept once, at its earliest position: a chain resolves later-wins,
# and a base must not override what rests on it.
Base.@nospecializeinfer function unique_bases(
    @nospecialize(bases::AbstractVector{<:Pair{RecordedBase, <:DafReader}}),
)::Vector{Pair{RecordedBase, DafReader}}
    kept = Pair{RecordedBase, DafReader}[]
    for base in bases
        if !any(kept_base.first == base.first for kept_base in kept)
            push!(kept, base)
        end
    end
    return kept
end

# How the immediate bases are described in the stored record. A lone unviewed base is stored as its path rather than as
# JSON, both because that is what almost every repository has, and because it is what someone looking at the record
# expects to see. The JSON is written piece by piece, so that each piece has a concrete type.
Base.@nospecializeinfer function base_specification(
    @nospecialize(bases::AbstractVector{Pair{RecordedBase, DafReader}}),
)::AbstractString
    if length(bases) == 1 && bases[1].first.axes === nothing && bases[1].first.data === nothing
        return bases[1].first.path
    end
    io = IOBuffer()
    write(io, '[')
    for (index, base) in enumerate(bases)
        if index > 1
            write(io, ',')
        end
        write_base_json(io, base.first)
    end
    write(io, ']')
    return String(take!(io))
end

function write_base_json(io::IO, base::RecordedBase)::Nothing
    if base.axes === nothing && base.data === nothing
        JSON.print(io, base.path)
        return nothing
    end
    write(io, "{\"path\":")
    JSON.print(io, base.path)
    if base.axes !== nothing
        write(io, ",\"axes\":")
        write_view_json(io, base.axes)
    end
    if base.data !== nothing
        write(io, ",\"data\":")
        write_view_json(io, base.data)
    end
    write(io, '}')
    return nothing
end

# A view's axes and data are pairs, and the order of them matters - a pattern is overridden by a later one. JSON has
# neither pairs nor ordered objects, so they are written as an array of single-entry objects rather than as one object.
function write_view_json(io::IO, parameters::Union{AbstractVector, NamedTuple})::Nothing
    write(io, '[')
    for (index, (key, value)) in enumerate(named_tuple_as_pairs(parameters))
        if index > 1
            write(io, ',')
        end
        write(io, '{')
        JSON.print(io, String(view_json_key(key))::String)
        write(io, ':')
        JSON.print(io, view_json_value(value))
        write(io, '}')
    end
    write(io, ']')
    return nothing
end

function view_json_value(::Nothing)::Nothing
    return nothing
end

function view_json_value(value::AbstractString)::String
    return String(value)::String
end

# A query is stored as its string, which is how a view reads it back.
function view_json_value(query::Query)::String
    return string(query)
end

function view_json_key(key::AbstractString)::AbstractString
    return key
end

# A matrix names both of its axes, which is written as it is spelled in Julia and read back by `view_parameters`.
function view_json_key(key::Tuple)::AbstractString
    return string(key)
end

# A chain or a view has no record of its own: what it rests on is recorded in the repository that names it.
function Readers.stored_base_daf_links(::Union{AnyChain, DafView})::Nothing
    return nothing
end

function Readers.stored_base_daf_links(wrapper::DafReadOnlyWrapper)::Maybe{AbstractString}
    return stored_base_daf_links(wrapper.daf)
end

# The immediate bases a repository records - only its own, never theirs. A repository which rests on several is a
# JSON array, one which rests on a view of a single one is a JSON object, and the common case of resting on the whole
# of a single one is the path itself.
function recorded_bases(specification::AbstractString)::Vector{RecordedBase}
    specification = lstrip(specification)
    if !startswith(specification, "[") && !startswith(specification, "{")
        return [RecordedBase(String(specification)::String, nothing, nothing)]
    end

    json = JSON.parse(specification)
    if json isa AbstractVector
        return RecordedBase[recorded_base(base) for base in json]
    else
        return [recorded_base(json)]
    end
end

function recorded_base(json::AbstractString)::RecordedBase
    return RecordedBase(String(json)::String, nothing, nothing)
end

function recorded_base(json::AbstractDict)::RecordedBase
    return RecordedBase(
        String(json["path"])::String,
        view_parameters(get(json, "axes", nothing)),
        view_parameters(get(json, "data", nothing)),
    )
end

function view_parameters(::Nothing)::Nothing
    return nothing
end

# A view's axes and data are pairs, and JSON has no pairs, so they are stored as a list of single-entry objects. A
# matrix key is a pair of axes, which is spelled with parentheses in Julia and stored as a JSON array.
function view_parameters(json::AbstractVector)::Vector{Pair}
    pairs = Pair[]
    for entry in json
        for (pattern, value) in entry
            if contains(pattern, "(")
                pattern = Tuple(JSON.parse(replace(pattern, "(" => "[", ")" => "]")))
            end
            push!(pairs, pattern => value)
        end
    end
    return pairs
end

Base.@nospecializeinfer function base_path(
    @nospecialize(base_daf::DafReader),
    new_directory::AbstractString;
    absolute::Bool,
)::AbstractString
    path = complete_path(base_daf)
    @assert path !== nothing
    if absolute
        return path
    else
        return relpath(path, new_directory)
    end
end

# The repositories of a chain: whatever the caller gave us, flattened, and with each repository appearing once.
#
# A chain of chains is the same data as one long chain, and repositories form a tree rather than a list - two bases of
# the same repository typically rest on a common ancestor, which is therefore reached through both of them. It is the
# same data either way, so it is kept at its earliest position: a chain resolves later-wins, and an ancestor must not
# override what is based on it.
Base.@nospecializeinfer function flatten_dafs(
    @nospecialize(dafs::AbstractVector),
    name::AbstractString,
)::Vector{DafReader}
    expanded_dafs = Vector{DafReader}()
    for daf in dafs
        if daf isa DafReadOnlyWrapper
            daf = daf.daf
        end
        if daf isa AnyChain
            append!(expanded_dafs, flatten_dafs(daf.dafs, name))
        else
            push!(expanded_dafs, daf)
        end
    end

    # The last repository is the one a `chain_writer` writes to. Reaching it again is a repository based on itself
    # rather than a diamond, and there is no order which makes sense of that. This is asked before dropping repeats,
    # since dropping one would remove the very repository that is written to. A view of it counts as reaching it:
    # writing through the chain would change what an earlier link of the same chain reads.
    last_path = complete_path(expanded_dafs[end])
    if last_path !== nothing && any(complete_path(daf) == last_path for daf in expanded_dafs[1:(end - 1)])
        error(chomp("""
              cyclic repository: $(last_path)
              is also a base of itself
              in the chain: $(name)
              """))
    end

    # Only a whole repository is the same data as another copy of itself. A view is a subset of one, and two views of
    # the same repository - or a view of it and the repository itself - report the same path while exposing different
    # data, so a view is never dropped. Neither is a repository which is not persistent, having no path to be
    # recognized by.
    flat_dafs = Vector{DafReader}()
    whole_paths = Set{String}()
    for daf in expanded_dafs
        path = daf isa DafView ? nothing : complete_path(daf)
        if path === nothing
            push!(flat_dafs, daf)
        elseif !(path in whole_paths)
            push!(whole_paths, String(path)::String)
            push!(flat_dafs, daf)
        end
    end

    return flat_dafs
end

Base.@nospecializeinfer function reader_internal_dafs(
    @nospecialize(dafs::AbstractVector),
    name::AbstractString,
)::Vector{DafReader}
    axes_entries = Dict{String, Tuple{String, AbstractVector{<:AbstractString}}}()
    internal_dafs = Vector{DafReader}()
    for daf in flatten_dafs(dafs, name)
        push!(internal_dafs, daf)
        for axis in axes_set(daf)
            new_axis_entries = axis_vector(daf, axis)
            old_axis_entries = get(axes_entries, axis, nothing)
            if old_axis_entries === nothing
                axes_entries[axis] = (String(daf.name)::String, new_axis_entries)
            elseif length(new_axis_entries) != length(old_axis_entries[2])
                error(chomp("""
                      different number of entries: $(length(new_axis_entries))
                      for the axis: $(axis)
                      in the daf data: $(daf.name)
                      from the number of entries: $(length(old_axis_entries[2]))
                      for the axis: $(axis)
                      in the daf data: $(old_axis_entries[1])
                      in the chain: $(name)
                      """))
            else
                for (index, (new_entry, old_entry)) in enumerate(zip(new_axis_entries, old_axis_entries[2]))
                    if new_entry != old_entry
                        error(chomp("""
                              different entry#$(index): $(new_entry)
                              for the axis: $(axis)
                              in the daf data: $(daf.name)
                              from the entry#$(index): $(old_entry)
                              for the axis: $(axis)
                              in the daf data: $(old_axis_entries[1])
                              in the chain: $(name)
                              """))
                    end
                end
            end
        end
    end
    return internal_dafs
end

function name_suffix(name::Maybe{AbstractString})::String
    if name === nothing
        return ""
    else
        return ": $(name)"
    end
end

function Formats.begin_data_read_lock(chain::AnyChain, what::Any...)::Nothing
    invoke(Formats.begin_data_read_lock, Tuple{DafReader, Vararg{Any}}, chain, what...)
    for daf in chain.dafs
        Formats.begin_data_read_lock(daf, what...)
    end
    return nothing
end

function Formats.end_data_read_lock(chain::AnyChain, what::Any...)::Nothing
    for daf in reverse(chain.dafs)
        Formats.end_data_read_lock(daf, what...)
    end
    invoke(Formats.end_data_read_lock, Tuple{DafReader, Vararg{Any}}, chain, what...)
    return nothing
end

function Formats.begin_data_write_lock(::ReadOnlyChain, ::Any...)::Nothing
    @assert false
end

function Formats.end_data_write_lock(::ReadOnlyChain, ::Any...)::Nothing
    @assert false
end

# The dafs are locked in the same order as for a read (the bases, then the last daf), so a chain read and a chain write
# can't each hold a lock the other waits for.
function Formats.begin_data_write_lock(chain::WriteChain, what::Any...)::Nothing
    invoke(Formats.begin_data_write_lock, Tuple{DafReader, Vararg{Any}}, chain, what...)
    for daf in chain.dafs[1:(end - 1)]
        Formats.begin_data_read_lock(daf, what...)
    end
    @assert chain.daf === chain.dafs[end]
    Formats.begin_data_write_lock(chain.daf, what...)
    return nothing
end

function Formats.end_data_write_lock(chain::WriteChain, what::Any...)::Nothing
    @assert chain.daf === chain.dafs[end]
    Formats.end_data_write_lock(chain.daf, what...)
    for daf in reverse(chain.dafs[1:(end - 1)])
        Formats.end_data_read_lock(daf, what...)
    end
    invoke(Formats.end_data_write_lock, Tuple{DafReader, Vararg{Any}}, chain, what...)
    return nothing
end

function Formats.format_has_scalar(chain::AnyChain, name::AbstractString)::Bool
    @assert Formats.has_data_read_lock(chain)
    for daf in reverse(chain.dafs)
        if Formats.format_has_scalar(daf, name)
            return true
        end
    end
    return false
end

function Formats.format_set_scalar!(
    chain::WriteChain,
    name::AbstractString,
    value::StorageScalar,
)::Maybe{Formats.CacheGroup}
    @assert Formats.has_data_write_lock(chain)
    return Formats.format_set_scalar!(chain.daf, name, value)
end

function Formats.format_delete_scalar!(chain::WriteChain, name::AbstractString; for_set::Bool)::Nothing
    @assert Formats.has_data_write_lock(chain)
    if !for_set
        for daf in reverse(chain.dafs[1:(end - 1)])
            if Formats.format_has_scalar(daf, name)
                error(chomp("""
                      failed to delete the scalar: $(name)
                      from the daf data: $(chain.daf.name)
                      of the chain: $(chain.name)
                      because it exists in the earlier: $(daf.name)
                      """))
            end
        end
    end
    Formats.format_delete_scalar!(chain.daf, name; for_set)
    return nothing
end

function Formats.format_get_scalar(
    chain::AnyChain,
    name::AbstractString,
)::Tuple{StorageScalar, Maybe{Formats.CacheGroup}}
    @assert Formats.has_data_read_lock(chain)
    for daf in reverse(chain.dafs)
        if Formats.format_has_scalar(daf, name)
            return (Formats.get_scalar_through_cache(daf, name), nothing)
        end
    end
    @assert false
end

function Formats.format_scalars_set(chain::AnyChain)::Set{String}
    @assert Formats.has_data_read_lock(chain)
    return reduce(
        union,
        Set{String}[Formats.get_scalars_set_through_cache(daf)::Set{String} for daf in chain.dafs];
        init = Set{String}(),
    )::Set{String}
end

function Formats.format_has_axis(chain::AnyChain, axis::AbstractString; for_change::Bool)::Bool
    @assert Formats.has_data_read_lock(chain)
    for daf in reverse(chain.dafs)
        if Formats.format_has_axis(daf, axis; for_change)
            return true
        end
        for_change = false
    end
    return false
end

function Formats.format_add_axis!(
    chain::WriteChain,
    axis::AbstractString,
    entries::AbstractVector{<:AbstractString},
)::Nothing
    @assert Formats.has_data_write_lock(chain)
    Formats.format_add_axis!(chain.daf, axis, entries)
    return nothing
end

function Formats.format_delete_axis!(chain::WriteChain, axis::AbstractString)::Nothing
    @assert Formats.has_data_write_lock(chain)
    for daf in reverse(chain.dafs[1:(end - 1)])
        if Formats.format_has_axis(daf, axis; for_change = false)
            error(chomp("""
                  failed to delete the axis: $(axis)
                  from the daf data: $(chain.daf.name)
                  of the chain: $(chain.name)
                  because it exists in the earlier: $(daf.name)
                  """))
        end
    end
    Formats.format_delete_axis!(chain.daf, axis)
    return nothing
end

function Formats.format_axes_set(chain::AnyChain)::Set{String}
    @assert Formats.has_data_read_lock(chain)
    return reduce(
        union,
        Set{String}[Formats.get_axes_set_through_cache(daf)::Set{String} for daf in chain.dafs];
        init = Set{String}(),
    )::Set{String}
end

function Formats.format_axis_vector(
    chain::AnyChain,
    axis::AbstractString,
)::Tuple{AbstractVector{<:AbstractString}, Maybe{Formats.CacheGroup}}
    @assert Formats.has_data_read_lock(chain)
    for daf in reverse(chain.dafs)
        if Formats.format_has_axis(daf, axis; for_change = false)
            return (Formats.get_axis_vector_through_cache(daf, axis), nothing)
        end
    end
    @assert false
end

function Formats.format_axis_length(chain::AnyChain, axis::AbstractString)::Int64
    @assert Formats.has_data_read_lock(chain)
    for daf in reverse(chain.dafs)
        if Formats.format_has_axis(daf, axis; for_change = false)
            return Formats.format_axis_length(daf, axis)
        end
    end
    @assert false
end

function Formats.format_has_vector(chain::AnyChain, axis::AbstractString, name::AbstractString)::Bool
    @assert Formats.has_data_read_lock(chain)
    for daf in reverse(chain.dafs)
        if Formats.format_has_axis(daf, axis; for_change = false) && Formats.format_has_vector(daf, axis, name)
            return true
        end
    end
    return false
end

# Add to the last data of the `chain` each of the `axes` it doesn't have yet, so a write through the chain can store a
# property of them there.
function ensure_axes_in_leaf!(chain::WriteChain, axes::AbstractString...)::Nothing
    for axis in axes
        if !Formats.format_has_axis(chain.daf, axis; for_change = false)
            add_axis!(chain.daf, axis, Formats.get_axis_vector_through_cache(chain, axis))
        end
    end
    return nothing
end

Base.@nospecializeinfer function Formats.format_set_vector!(
    chain::WriteChain,
    axis::AbstractString,
    name::AbstractString,
    @nospecialize(vector::Union{StorageScalar, StorageVector});
    is_packed::Bool,
)::Nothing
    @assert Formats.has_data_write_lock(chain)
    ensure_axes_in_leaf!(chain, axis)
    # The leaf's method writes the vector, so it specializes on its type.
    Core.invokelatest(Formats.format_set_vector!, chain.daf, axis, name, vector; is_packed)::Nothing  # NOFLOSS
    return nothing
end

function Formats.format_get_empty_dense_vector!(
    chain::WriteChain,
    axis::AbstractString,
    name::AbstractString,
    eltype::Type{T};
    is_packed::Bool,
)::Tuple{AbstractVector{T}, Maybe{Formats.CacheGroup}} where {T <: StorageReal}
    @assert Formats.has_data_write_lock(chain)
    ensure_axes_in_leaf!(chain, axis)
    return Formats.format_get_empty_dense_vector!(chain.daf, axis, name, eltype; is_packed)
end

function Formats.format_get_empty_sparse_vector!(
    chain::WriteChain,
    axis::AbstractString,
    name::AbstractString,
    eltype::Type{T},
    nnz::StorageInteger,
    indtype::Type{I};
    is_packed::Bool,
)::Tuple{AbstractVector{I}, AbstractVector{T}, Maybe{Formats.CacheGroup}} where {T <: StorageReal, I <: StorageInteger}
    @assert Formats.has_data_write_lock(chain)
    ensure_axes_in_leaf!(chain, axis)
    return Formats.format_get_empty_sparse_vector!(chain.daf, axis, name, eltype, nnz, indtype; is_packed)
end

function Formats.format_filled_empty_dense_vector!(
    chain::WriteChain,
    axis::AbstractString,
    name::AbstractString,
    filled::AbstractVector{<:StorageReal},
)::Nothing
    @assert Formats.has_data_write_lock(chain)
    Formats.format_filled_empty_dense_vector!(chain.daf, axis, name, filled)
    return nothing
end

function Formats.format_filled_empty_sparse_vector!(
    chain::WriteChain,
    axis::AbstractString,
    name::AbstractString,
    filled::SparseVector{T, I},
)::Nothing where {T <: StorageReal, I <: StorageInteger}
    @assert Formats.has_data_write_lock(chain)
    Formats.format_filled_empty_sparse_vector!(chain.daf, axis, name, filled)
    return nothing
end

function Formats.format_delete_vector!(
    chain::WriteChain,
    axis::AbstractString,
    name::AbstractString;
    for_set::Bool,
)::Nothing
    @assert Formats.has_data_write_lock(chain)
    if !for_set
        for daf in reverse(chain.dafs[1:(end - 1)])
            if Formats.format_has_axis(daf, axis; for_change = false) && Formats.format_has_vector(daf, axis, name)
                error(chomp("""
                      failed to delete the vector: $(name)
                      of the axis: $(axis)
                      from the daf data: $(chain.daf.name)
                      of the chain: $(chain.name)
                      because it exists in the earlier: $(daf.name)
                      """))
            end
        end
    end
    if Formats.format_has_axis(chain.daf, axis; for_change = false) && Formats.format_has_vector(chain.daf, axis, name)
        Formats.format_delete_vector!(chain.daf, axis, name; for_set)
    end
    return nothing
end

function Formats.format_delete_failed_vector!(chain::WriteChain, axis::AbstractString, name::AbstractString)::Nothing
    @assert Formats.has_data_write_lock(chain)
    if Formats.format_has_axis(chain.daf, axis; for_change = false)
        Formats.format_delete_failed_vector!(chain.daf, axis, name)
    end
    return nothing
end

function Formats.format_vectors_set(chain::AnyChain, axis::AbstractString)::Set{String}
    @assert Formats.has_data_read_lock(chain)
    return reduce(
        union,
        Set{String}[
            Formats.get_vectors_set_through_cache(daf, axis)::Set{String} for
            daf in chain.dafs if Formats.format_has_axis(daf, axis; for_change = false)
        ];
        init = Set{String}(),
    )::Set{String}
end

function Formats.format_get_vector(
    chain::AnyChain,
    axis::AbstractString,
    name::AbstractString,
)::Tuple{StorageVector, Maybe{Formats.CacheGroup}}
    @assert Formats.has_data_read_lock(chain)
    for daf in reverse(chain.dafs)
        if Formats.format_has_axis(daf, axis; for_change = false) && Formats.format_has_vector(daf, axis, name)
            return (Formats.read_only_array(Formats.get_vector_through_cache(daf, axis, name)), nothing)
        end
    end
    @assert false
end

function Formats.format_vector_metadata(chain::AnyChain, axis::AbstractString, name::AbstractString)::PropertyMetadata
    @assert Formats.has_data_read_lock(chain)
    for daf in reverse(chain.dafs)
        if Formats.format_has_axis(daf, axis; for_change = false) && Formats.format_has_vector(daf, axis, name)
            return Formats.format_vector_metadata(daf, axis, name)
        end
    end
    @assert false
end

# The last daf of the `chain` that holds the matrix, in either layout (or `nothing`). It overrides the earlier dafs even
# if they hold the matrix in the other layout, so the chain reads both layouts of the matrix from it.
function holder_of_matrix(
    chain::AnyChain,
    rows_axis::AbstractString,
    columns_axis::AbstractString,
    name::AbstractString,
)::Maybe{DafReader}
    for daf in reverse(chain.dafs)
        if Formats.format_has_axis(daf, rows_axis; for_change = false) &&
           Formats.format_has_axis(daf, columns_axis; for_change = false) &&
           (
               Formats.format_has_matrix(daf, rows_axis, columns_axis, name) ||
               Formats.format_has_matrix(daf, columns_axis, rows_axis, name)
           )
            return daf
        end
    end
    return nothing
end

function Formats.format_has_matrix(
    chain::AnyChain,
    rows_axis::AbstractString,
    columns_axis::AbstractString,
    name::AbstractString,
)::Bool
    @assert Formats.has_data_read_lock(chain)
    holder = holder_of_matrix(chain, rows_axis, columns_axis, name)
    return holder !== nothing && Formats.format_has_matrix(holder, rows_axis, columns_axis, name)
end

function Formats.format_has_cached_matrix(
    chain::AnyChain,
    rows_axis::AbstractString,
    columns_axis::AbstractString,
    name::AbstractString,
)::Bool
    @assert Formats.has_data_read_lock(chain)
    holder = holder_of_matrix(chain, rows_axis, columns_axis, name)
    return holder !== nothing && Formats.format_has_cached_matrix(holder, rows_axis, columns_axis, name)
end

# A chain holds no data of its own, so whatever is derived from a matrix is cached in the repository the matrix comes
# from - the last one holding it, which is the one the chain reads it from. Every chain over that repository then finds
# the one copy, rather than each deriving its own and then failing to recognize it.
function Formats.format_matrix_cache_format(
    chain::AnyChain,
    rows_axis::AbstractString,
    columns_axis::AbstractString,
    name::AbstractString,
)::Formats.FormatReader
    @assert Formats.has_data_read_lock(chain)
    holder = holder_of_matrix(chain, rows_axis, columns_axis, name)
    if holder === nothing
        return chain  # UNTESTED
    end
    return Formats.format_matrix_cache_format(holder, rows_axis, columns_axis, name)
end

Base.@nospecializeinfer function Formats.format_set_matrix!(
    chain::WriteChain,
    rows_axis::AbstractString,
    columns_axis::AbstractString,
    name::AbstractString,
    @nospecialize(matrix::Union{StorageScalarBase, StorageMatrix});
    is_packed::Bool,
)::Nothing
    @assert Formats.has_data_write_lock(chain)
    ensure_axes_in_leaf!(chain, rows_axis, columns_axis)
    # The leaf's method writes the matrix, so it specializes on its type.
    Core.invokelatest(  # NOFLOSS
        Formats.format_set_matrix!,
        chain.daf,
        rows_axis,
        columns_axis,
        name,
        matrix;
        is_packed,
    )::Nothing
    return nothing
end

function Formats.format_get_empty_dense_matrix!(
    chain::WriteChain,
    rows_axis::AbstractString,
    columns_axis::AbstractString,
    name::AbstractString,
    eltype::Type{T};
    is_packed::Bool,
)::Tuple{AbstractMatrix{T}, Maybe{Formats.CacheGroup}} where {T <: StorageReal}
    @assert Formats.has_data_write_lock(chain)
    ensure_axes_in_leaf!(chain, rows_axis, columns_axis)
    return Formats.format_get_empty_dense_matrix!(chain.daf, rows_axis, columns_axis, name, eltype; is_packed)
end

function Formats.format_get_empty_sparse_matrix!(
    chain::WriteChain,
    rows_axis::AbstractString,
    columns_axis::AbstractString,
    name::AbstractString,
    eltype::Type{T},
    nnz::StorageInteger,
    indtype::Type{I};
    is_packed::Bool,
    is_streaming::Bool,
)::Tuple{
    AbstractVector{I},
    AbstractVector{I},
    AbstractVector{T},
    Maybe{Formats.CacheGroup},
} where {T <: StorageReal, I <: StorageInteger}
    @assert Formats.has_data_write_lock(chain)
    ensure_axes_in_leaf!(chain, rows_axis, columns_axis)
    return Formats.format_get_empty_sparse_matrix!(
        chain.daf,
        rows_axis,
        columns_axis,
        name,
        eltype,
        nnz,
        indtype;
        is_packed,
        is_streaming,
    )
end

function Formats.format_filled_empty_dense_matrix!(
    chain::WriteChain,
    rows_axis::AbstractString,
    columns_axis::AbstractString,
    name::AbstractString,
    filled::AbstractMatrix{<:StorageReal},
)::Nothing
    @assert Formats.has_data_write_lock(chain)
    Formats.format_filled_empty_dense_matrix!(chain.daf, rows_axis, columns_axis, name, filled)
    return nothing
end

function Formats.format_filled_empty_sparse_matrix!(
    chain::WriteChain,
    rows_axis::AbstractString,
    columns_axis::AbstractString,
    name::AbstractString,
    colptr::AbstractVector{I},
    rowval::AbstractVector{I},
    nzval::AbstractVector{T},
)::Nothing where {T <: StorageReal, I <: StorageInteger}
    @assert Formats.has_data_write_lock(chain)
    Formats.format_filled_empty_sparse_matrix!(chain.daf, rows_axis, columns_axis, name, colptr, rowval, nzval)
    return nothing
end

Base.@nospecializeinfer function Formats.format_relayout_matrix!(
    chain::WriteChain,
    rows_axis::AbstractString,
    columns_axis::AbstractString,
    name::AbstractString,
    @nospecialize(matrix::StorageMatrix);
    is_packed::Bool,
)::StorageMatrix
    @assert Formats.has_data_write_lock(chain)
    ensure_axes_in_leaf!(chain, rows_axis, columns_axis)
    # The leaf's method writes the relayout of the matrix, so it specializes on its type.
    return Core.invokelatest(  # NOFLOSS
        Formats.format_relayout_matrix!,
        chain.daf,
        rows_axis,
        columns_axis,
        name,
        matrix;
        is_packed,
    )::StorageMatrix
end

function Formats.format_delete_matrix!(
    chain::WriteChain,
    rows_axis::AbstractString,
    columns_axis::AbstractString,
    name::AbstractString;
    for_set::Bool,
)::Nothing
    @assert Formats.has_data_write_lock(chain)

    if !for_set
        for daf in reverse(chain.dafs[1:(end - 1)])
            if Formats.format_has_axis(daf, rows_axis; for_change = false) &&
               Formats.format_has_axis(daf, columns_axis; for_change = false) &&
               (
                   Formats.format_has_matrix(daf, rows_axis, columns_axis, name) ||
                   Formats.format_has_matrix(daf, columns_axis, rows_axis, name)
               )
                error(chomp("""
                      failed to delete the matrix: $(name)
                      for the rows axis: $(rows_axis)
                      and the columns axis: $(columns_axis)
                      from the daf data: $(chain.daf.name)
                      of the chain: $(chain.name)
                      because it exists in the earlier: $(daf.name)
                      """))
            end
        end
    end

    if Formats.format_has_axis(chain.daf, rows_axis; for_change = false) &&
       Formats.format_has_axis(chain.daf, columns_axis; for_change = false) &&
       Formats.format_has_matrix(chain.daf, rows_axis, columns_axis, name)
        Formats.format_delete_matrix!(chain.daf, rows_axis, columns_axis, name; for_set = for_set)
    end

    return nothing
end

function Formats.format_delete_failed_matrix!(
    chain::WriteChain,
    rows_axis::AbstractString,
    columns_axis::AbstractString,
    name::AbstractString,
)::Nothing
    @assert Formats.has_data_write_lock(chain)
    if Formats.format_has_axis(chain.daf, rows_axis; for_change = false) &&
       Formats.format_has_axis(chain.daf, columns_axis; for_change = false)
        Formats.format_delete_failed_matrix!(chain.daf, rows_axis, columns_axis, name)
    end
    return nothing
end

function Formats.format_matrices_set(
    chain::AnyChain,
    rows_axis::AbstractString,
    columns_axis::AbstractString,
)::Set{String}
    @assert Formats.has_data_read_lock(chain)
    names = reduce(
        union,
        Set{String}[
            Formats.get_matrices_set_through_cache(daf, rows_axis, columns_axis)::Set{String} for
            daf in chain.dafs if Formats.format_has_axis(daf, rows_axis; for_change = false) &&
                Formats.format_has_axis(daf, columns_axis; for_change = false)
        ];
        init = Set{String}(),
    )::Set{String}
    return filter!(name -> Formats.format_has_matrix(chain, rows_axis, columns_axis, name), names)
end

function Formats.format_get_matrix(
    chain::AnyChain,
    rows_axis::AbstractString,
    columns_axis::AbstractString,
    name::AbstractString,
)::Tuple{StorageMatrix, Maybe{Formats.CacheGroup}}
    @assert Formats.has_data_read_lock(chain)
    holder = holder_of_matrix(chain, rows_axis, columns_axis, name)
    @assert holder !== nothing && Formats.format_has_cached_matrix(holder, rows_axis, columns_axis, name)
    return (Formats.read_only_array(Formats.get_matrix_through_cache(holder, rows_axis, columns_axis, name)), nothing)
end

function Formats.format_matrix_metadata(
    chain::AnyChain,
    rows_axis::AbstractString,
    columns_axis::AbstractString,
    name::AbstractString,
)::PropertyMetadata
    @assert Formats.has_data_read_lock(chain)
    holder = holder_of_matrix(chain, rows_axis, columns_axis, name)
    @assert holder !== nothing && Formats.format_has_matrix(holder, rows_axis, columns_axis, name)
    return Formats.format_matrix_metadata(holder, rows_axis, columns_axis, name)
end

function Formats.format_description_header(
    chain::AnyChain,
    indent::AbstractString,
    lines::Vector{String};
    deep::Bool,
)::Nothing
    @assert Formats.has_data_read_lock(chain)

    if chain isa ReadOnlyChain
        push!(lines, "$(indent)type: ReadOnly Chain")
    elseif chain isa WriteChain
        push!(lines, "$(indent)type: Write Chain")
    else
        @assert false
    end

    if !deep
        push!(lines, "$(indent)chain:")
        for daf in chain.dafs
            push!(lines, "$(indent)- $(brief(daf))")
        end
    end

    return nothing
end

function Formats.format_description_footer(
    chain::AnyChain,
    indent::AbstractString,
    lines::Vector{String};
    cache::Bool,
    deep::Bool,
    tensors::Bool,
)::Nothing
    @assert Formats.has_data_read_lock(chain)
    if deep
        push!(lines, "$(indent)chain:")
        for daf in chain.dafs
            description(daf, indent * "- ", lines; cache, deep, tensors)
        end
    end
    return nothing
end

# A write through a chain changes only its last daf. The data of the bases is unchanged, so their cache (including the
# lazy arrays read from them) stays valid.
function Formats.invalidate_cached!(chain::WriteChain, cache_key::CacheKey)::Nothing
    invoke(Formats.invalidate_cached!, Tuple{FormatReader, CacheKey}, chain, cache_key)
    Formats.invalidate_cached!(chain.daf, cache_key)
    return nothing
end

# Any change to a key in any of the dafs increases the sum.
function Formats.format_get_version_counter(chain::AnyChain, cache_key::CacheKey)::UInt32
    version_counter = UInt32(0)
    for daf in chain.dafs
        version_counter += Formats.format_get_version_counter(daf, cache_key)
    end
    return version_counter
end

# A chain caches no data of its own. Its dafs cache their data, and invalidate it when it changes, even when it is
# changed directly rather than through the chain. So the names are collected from the dafs on each access, and data
# written through the chain is cached in the daf it is written to.

function Formats.get_scalars_set_through_cache(chain::AnyChain)::Set{String}
    return Formats.format_scalars_set(chain)
end

function Formats.get_axes_set_through_cache(chain::AnyChain)::Set{String}
    return Formats.format_axes_set(chain)
end

function Formats.get_vectors_set_through_cache(chain::AnyChain, axis::AbstractString)::Set{String}
    return Formats.format_vectors_set(chain, axis)
end

function Formats.get_matrices_set_through_cache(
    chain::AnyChain,
    rows_axis::AbstractString,
    columns_axis::AbstractString,
)::Set{String}
    return Formats.format_matrices_set(chain, rows_axis, columns_axis)
end

function Formats.get_relayout_matrices_set_through_cache(
    chain::AnyChain,
    rows_axis::AbstractString,
    columns_axis::AbstractString,
)::Set{String}
    return union(
        Formats.format_matrices_set(chain, rows_axis, columns_axis),
        Formats.format_matrices_set(chain, columns_axis, rows_axis),
    )
end

function Formats.get_axis_dict_through_cache(
    chain::AnyChain,
    axis::AbstractString,
)::AbstractDict{<:AbstractString, <:Integer}
    for daf in reverse(chain.dafs)
        if Formats.format_has_axis(daf, axis; for_change = false)
            return Formats.get_axis_dict_through_cache(daf, axis)
        end
    end
    @assert false
end

function Formats.cached_axis_dict(
    chain::AnyChain,
    axis::AbstractString,
)::Maybe{AbstractDict{<:AbstractString, <:Integer}}
    for daf in reverse(chain.dafs)
        if Formats.format_has_axis(daf, axis; for_change = false)
            return Formats.cached_axis_dict(daf, axis)
        end
    end
    @assert false
end

Base.@nospecializeinfer function Formats.cache_scalar!(
    chain::WriteChain,
    name::AbstractString,
    @nospecialize(value::StorageScalar),
    cache_group::Maybe{Formats.CacheGroup},
)::Nothing
    Formats.cache_scalar!(chain.daf, name, value, cache_group)
    return nothing
end

Base.@nospecializeinfer function Formats.cache_vector!(
    chain::WriteChain,
    axis::AbstractString,
    name::AbstractString,
    @nospecialize(vector::NamedVector),
    cache_group::Maybe{Formats.CacheGroup},
)::Nothing
    Formats.cache_vector!(chain.daf, axis, name, vector, cache_group)
    return nothing
end

function Formats.cache_axis!(
    chain::WriteChain,
    axis::AbstractString,
    entries::AbstractVector{String},
    dict::AbstractDict{<:AbstractString, <:Integer},
)::Nothing
    Formats.cache_axis!(chain.daf, axis, entries, dict)
    return nothing
end

Base.@nospecializeinfer function Formats.cache_matrix!(
    chain::WriteChain,
    rows_axis::AbstractString,
    columns_axis::AbstractString,
    name::AbstractString,
    @nospecialize(matrix::NamedMatrix),
    cache_group::Maybe{Formats.CacheGroup},
)::Nothing
    Formats.cache_matrix!(chain.daf, rows_axis, columns_axis, name, matrix, cache_group)
    return nothing
end

function TanayLabUtilities.Brief.brief(value::ReadOnlyChain; name::Maybe{AbstractString} = nothing)::String
    if name === nothing
        name = value.name
    end
    return "ReadOnly Chain $(name)"
end

function TanayLabUtilities.Brief.brief(value::WriteChain; name::Maybe{AbstractString} = nothing)::String
    if name === nothing
        name = value.name
    end
    return "Write Chain $(name)"
end

function ReadOnly.read_only(daf::ReadOnlyChain; name::Maybe{AbstractString} = nothing)::ReadOnlyChain
    if name === nothing
        return daf
    else
        return ReadOnlyChain(name, Formats.get_internal(daf), daf.dafs)
    end
end

# A chain has the path of its last repository only when it holds exactly what reopening that path would give: every
# repository the records lead to, and nothing besides. Since a repository records only its own immediate bases, this
# follows them outwards from the last repository rather than comparing the chain link by link, which a repository
# resting on several bases would not survive. A view has no record of its own (what it rests on is part of the record
# naming it), so it ends the walk.
function Readers.complete_path(chain::AnyChain)::Maybe{AbstractString}
    path = complete_path(chain.dafs[end])
    if path === nothing
        return nothing
    end

    daf_of_path = Dict{String, DafReader}()
    for daf in chain.dafs
        daf_path = complete_path(daf)
        if daf_path === nothing
            return nothing
        end
        daf_of_path[daf_path] = daf
    end

    reached = Set{String}()
    unvisited = String[path]
    while !isempty(unvisited)
        daf_path = pop!(unvisited)
        push!(reached, daf_path)
        bases = get_base_daf_links(daf_of_path[daf_path])
        if bases !== nothing
            for base in bases
                base_path = abspath(joinpath(dirname(daf_path), base.path))
                if !haskey(daf_of_path, base_path)
                    return nothing
                end
                if !(base_path in reached)
                    push!(unvisited, base_path)
                end
            end
        end
    end

    # A repository the records never lead to is one the caller chained in by hand, so reopening would not give this.
    if length(reached) != length(daf_of_path)
        return nothing
    end
    return path
end

end  # module
