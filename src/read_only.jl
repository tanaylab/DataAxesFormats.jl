"""
Read-only `Daf` storage format.
"""
module ReadOnly

export DafReadOnly
export read_only

using ..Formats
using ..Readers
using ..StorageTypes
using NamedArrays
using LinearAlgebra
using SparseArrays
using TanayLabUtilities

import ..Formats.Internal

"""
A common base type for a read-only [`DafReader`](@ref), which doesn't allow any modification of the data.
"""
abstract type DafReadOnly <: DafReader end

"""
    struct DafReadOnlyWrapper <: DafReader ... end

A wrapper for any [`DafWriter`](@ref) data, protecting it against accidental modification. This isn't exported and isn't
created manually; instead call [`read_only`](@ref).
"""
struct DafReadOnlyWrapper <: DafReadOnly
    name::AbstractString
    internal::Internal
    daf::DafReader
end

"""
    read_only(daf::DafReader[; name::Maybe{AbstractString]} = nothing)::DafReadOnlyWrapper

Wrap `daf` with a [`DafReadOnlyWrapper`](@ref) to protect it against accidental modification. If not specified, the
`name` of the `daf` is reused. If `name` is not specified and `daf` isa [`DafReadOnly`](@ref), return it as-is.
"""
Base.@nospecializeinfer function read_only(
    @nospecialize(daf::DafReader);
    name::Maybe{AbstractString} = nothing,
)::DafReadOnly
    if name === nothing
        name = daf.name * ".read_only"
    end
    name = unique_name(name)
    wrapper = DafReadOnlyWrapper(name, Formats.get_internal(daf), daf)
    @debug "Daf: $(brief(wrapper)) base: $(daf)" _group = :daf_repos
    return wrapper
end

Base.@nospecializeinfer function read_only(
    @nospecialize(daf::DafReadOnly);
    name::Maybe{AbstractString} = nothing,
)::DafReadOnly
    if name === nothing
        return daf
    else
        wrapper = DafReadOnlyWrapper(name, Formats.get_internal(daf), daf.daf)
        @debug "Daf: $(brief(wrapper)) base: $(daf.daf)" _group = :daf_repos
        return wrapper
    end
end

function Formats.begin_data_read_lock(read_only_view::DafReadOnlyWrapper, what::Any...)::Nothing
    Formats.begin_data_read_lock(read_only_view.daf, what...)
    return nothing
end

function Formats.end_data_read_lock(read_only_view::DafReadOnlyWrapper, what::Any...)::Nothing
    Formats.end_data_read_lock(read_only_view.daf, what...)
    return nothing
end

function Formats.has_data_read_lock(read_only_view::DafReadOnlyWrapper)::Bool
    return Formats.has_data_read_lock(read_only_view.daf)
end

function Formats.begin_data_write_lock(::DafReadOnlyWrapper, ::Any...)::Nothing
    @assert false
end

function Formats.end_data_write_lock(::DafReadOnlyWrapper, ::Any...)::Nothing
    @assert false
end

function Formats.has_data_write_lock(::DafReadOnlyWrapper)::Bool  # NOT COMPILED
    return false
end

function Formats.format_has_scalar(read_only_view::DafReadOnlyWrapper, name::AbstractString)::Bool
    @assert Formats.has_data_read_lock(read_only_view)
    return Formats.format_has_scalar(read_only_view.daf, name)
end

function Formats.format_get_scalar(
    read_only_view::DafReadOnlyWrapper,
    name::AbstractString,
)::Tuple{StorageScalar, Maybe{Formats.CacheGroup}}
    @assert Formats.has_data_read_lock(read_only_view)
    return Formats.format_get_scalar(read_only_view.daf, name)::Tuple{StorageScalar, Maybe{Formats.CacheGroup}}
end

function Formats.format_scalars_set(read_only_view::DafReadOnlyWrapper)::Set{String}
    @assert Formats.has_data_read_lock(read_only_view)
    return Formats.format_scalars_set(read_only_view.daf)::Set{String}
end

function Formats.format_has_axis(read_only_view::DafReadOnlyWrapper, axis::AbstractString; for_change::Bool)::Bool
    @assert Formats.has_data_read_lock(read_only_view)
    return Formats.format_has_axis(read_only_view.daf, axis; for_change)
end

function Formats.format_axes_set(read_only_view::DafReadOnlyWrapper)::Set{String}
    @assert Formats.has_data_read_lock(read_only_view)
    return Formats.format_axes_set(read_only_view.daf)::Set{String}
end

function Formats.format_axis_vector(
    read_only_view::DafReadOnlyWrapper,
    axis::AbstractString,
)::Tuple{AbstractVector{<:AbstractString}, Maybe{Formats.CacheGroup}}
    @assert Formats.has_data_read_lock(read_only_view)
    axis_vector, cache_group = Formats.format_axis_vector(read_only_view.daf, axis)
    return (axis_vector, cache_group)
end

function Formats.format_axis_length(read_only_view::DafReadOnlyWrapper, axis::AbstractString)::Int64
    @assert Formats.has_data_read_lock(read_only_view)
    return Formats.format_axis_length(read_only_view.daf, axis)
end

function Formats.format_has_vector(read_only_view::DafReadOnlyWrapper, axis::AbstractString, name::AbstractString)::Bool
    @assert Formats.has_data_read_lock(read_only_view)
    return Formats.format_has_vector(read_only_view.daf, axis, name)
end

function Formats.format_vectors_set(read_only_view::DafReadOnlyWrapper, axis::AbstractString)::Set{String}
    @assert Formats.has_data_read_lock(read_only_view)
    return Formats.format_vectors_set(read_only_view.daf, axis)::Set{String}
end

function Formats.format_get_vector(
    read_only_view::DafReadOnlyWrapper,
    axis::AbstractString,
    name::AbstractString,
)::Tuple{StorageVector, Maybe{Formats.CacheGroup}}
    @assert Formats.has_data_read_lock(read_only_view)
    vector, cache_group = Formats.format_get_vector(read_only_view.daf, axis, name)
    return (read_only_array(vector), cache_group)
end

function Formats.format_vector_metadata(
    read_only_view::DafReadOnlyWrapper,
    axis::AbstractString,
    name::AbstractString,
)::PropertyMetadata
    @assert Formats.has_data_read_lock(read_only_view)
    return Formats.format_vector_metadata(read_only_view.daf, axis, name)
end

function Formats.format_has_matrix(
    read_only_view::DafReadOnlyWrapper,
    rows_axis::AbstractString,
    columns_axis::AbstractString,
    name::AbstractString,
)::Bool
    @assert Formats.has_data_read_lock(read_only_view)
    return Formats.format_has_matrix(read_only_view.daf, rows_axis, columns_axis, name)
end

function Formats.format_matrices_set(
    read_only_view::DafReadOnlyWrapper,
    rows_axis::AbstractString,
    columns_axis::AbstractString,
)::Set{String}
    @assert Formats.has_data_read_lock(read_only_view)
    return Formats.format_matrices_set(read_only_view.daf, rows_axis, columns_axis)::Set{String}
end

function Formats.format_get_matrix(
    read_only_view::DafReadOnlyWrapper,
    rows_axis::AbstractString,
    columns_axis::AbstractString,
    name::AbstractString,
)::Tuple{StorageMatrix, Maybe{Formats.CacheGroup}}
    @assert Formats.has_data_read_lock(read_only_view)
    matrix, cache_group = Formats.format_get_matrix(read_only_view.daf, rows_axis, columns_axis, name)
    return (read_only_array(matrix), cache_group)
end

function Formats.format_matrix_metadata(
    read_only_view::DafReadOnlyWrapper,
    rows_axis::AbstractString,
    columns_axis::AbstractString,
    name::AbstractString,
)::PropertyMetadata
    @assert Formats.has_data_read_lock(read_only_view)
    return Formats.format_matrix_metadata(read_only_view.daf, rows_axis, columns_axis, name)
end

function Formats.format_description_header(
    read_only_view::DafReadOnlyWrapper,
    indent::AbstractString,
    lines::Vector{String};
    deep::Bool,
)::Nothing
    @assert Formats.has_data_read_lock(read_only_view)
    push!(lines, "$(indent)type: ReadOnly")
    if !deep
        push!(lines, "$(indent)base: $(brief(read_only_view.daf))")
    end
    return nothing
end

function Formats.format_description_footer(
    read_only_view::DafReadOnlyWrapper,
    indent::AbstractString,
    lines::Vector{String};
    cache::Bool,
    deep::Bool,
    tensors::Bool,
)::Nothing
    @assert Formats.has_data_read_lock(read_only_view)
    if deep
        push!(lines, "$(indent)base:")
        description(read_only_view.daf, indent * "  ", lines; cache, deep, tensors)
    end
    return nothing
end

function TanayLabUtilities.Brief.brief(value::DafReadOnlyWrapper; name::Maybe{AbstractString} = nothing)::String
    if name === nothing
        name = value.name
    end
    return "ReadOnly $(brief(value.daf; name))"
end

function Readers.complete_path(read_only_view::DafReadOnlyWrapper)::Maybe{AbstractString}
    return complete_path(read_only_view.daf)
end

end  # module
