"""
In-memory `Daf` storage format.
"""
module MemoryFormat

export MemoryDaf

using ..Formats
using ..Keys
using ..Readers
using ..Reorder
using ..StorageTypes
using ..Writers
using NamedArrays
using ProgressMeter

import ProgressMeter.AbstractProgress  # NOLINT
using SparseArrays
using TanayLabUtilities

import ..Formats
import ..Formats.Internal
import ..Reorder

# Per-operation backup for `reorder_axes!` on a `MemoryDaf`. Saves old data before replacement;
# `nothing` outside a pending reorder.
mutable struct MemoryReorderBackup
    old_axes::Dict{AxisKey, AbstractVector{<:AbstractString}}  # NOJET
    old_vectors::Dict{VectorKey, StorageVector}
    old_matrices::Dict{MatrixKey, StorageMatrix}
end

"""
    struct MemoryDaf <: DafWriter ... end

    MemoryDaf(; name = "memory", packed::Bool = false)

Simple in-memory storage.

This just keeps everything in-memory, similarly to the way an `AnnData` object works; that is, this is a lightweight
object that just keeps references to the data it is given.

This is the "default" storage type you should use, unless you need to persist the data on the disk.

The `packed` kwarg is accepted for API uniformity with the disk-based formats but has no effect — `MemoryDaf` stores
typed Julia arrays directly, with no on-disk encoding. If `packed = true` is requested, a `@debug` line is emitted
once to flag the request, and the value is otherwise ignored.
"""
mutable struct MemoryDaf <: DafWriter
    name::AbstractString
    internal::Internal
    scalars::Dict{AbstractString, StorageScalar}
    axes::Dict{AbstractString, AbstractVector{<:AbstractString}}
    vectors::Dict{AbstractString, Dict{AbstractString, StorageVector}}
    matrices::Dict{AbstractString, Dict{AbstractString, Dict{AbstractString, StorageMatrix}}}
    reorder_backup::Maybe{MemoryReorderBackup}
end

function MemoryDaf(; name::AbstractString = "memory", packed::Bool = false)::MemoryDaf
    scalars = Dict{AbstractString, StorageScalar}()
    axes = Dict{AbstractString, AbstractVector{<:AbstractString}}()
    vectors = Dict{AbstractString, Dict{AbstractString, StorageVector}}()
    matrices = Dict{AbstractString, Dict{AbstractString, Dict{AbstractString, StorageMatrix}}}()
    name = unique_name(name)
    if packed
        @debug "Daf: MemoryDaf $(name) ignores packed=true (in-memory storage has no on-disk encoding)" _group =
            :daf_repos
    end
    memory = MemoryDaf(name, Internal(; is_frozen = false), scalars, axes, vectors, matrices, nothing)
    @debug "Daf: $(brief(memory))" _group = :daf_repos
    return memory
end

function Readers.is_leaf(::MemoryDaf)::Bool
    return true
end

function Readers.is_leaf(::Type{MemoryDaf})::Bool
    return true
end

function Formats.format_has_scalar(memory::MemoryDaf, name::AbstractString)::Bool
    @assert Formats.has_data_read_lock(memory)
    return haskey(memory.scalars, name)
end

function Formats.format_set_scalar!(
    memory::MemoryDaf,
    name::AbstractString,
    value::StorageScalar,
)::Maybe{Formats.CacheGroup}
    @assert Formats.has_data_write_lock(memory)
    memory.scalars[name] = value
    return nothing
end

function Formats.format_delete_scalar!(memory::MemoryDaf, name::AbstractString; for_set::Bool)::Nothing  # NOLINT
    @assert Formats.has_data_write_lock(memory)
    delete!(memory.scalars, name)
    return nothing
end

function Formats.format_get_scalar(
    memory::MemoryDaf,
    name::AbstractString,
)::Tuple{StorageScalar, Maybe{Formats.CacheGroup}}
    @assert Formats.has_data_read_lock(memory)
    return (memory.scalars[name], nothing)
end

function Formats.format_scalars_set(memory::MemoryDaf)::AbstractSet{<:AbstractString}
    @assert Formats.has_data_read_lock(memory)
    return keys(memory.scalars)
end

function Formats.format_has_axis(memory::MemoryDaf, axis::AbstractString; for_change::Bool)::Bool  # NOLINT
    @assert Formats.has_data_read_lock(memory)
    return haskey(memory.axes, axis)
end

function Formats.format_add_axis!(
    memory::MemoryDaf,
    axis::AbstractString,
    entries::AbstractVector{<:AbstractString},
)::Nothing
    @assert Formats.has_data_write_lock(memory)
    memory.axes[axis] = entries
    memory.vectors[axis] = Dict{AbstractString, StorageVector}()
    memory.matrices[axis] = Dict{AbstractString, Dict{AbstractString, StorageMatrix}}()

    for other_axis in keys(memory.axes)
        memory.matrices[axis][other_axis] = Dict{AbstractString, StorageMatrix}()
        memory.matrices[other_axis][axis] = Dict{AbstractString, StorageMatrix}()
    end

    return nothing
end

function Formats.format_delete_axis!(memory::MemoryDaf, axis::AbstractString)::Nothing
    @assert Formats.has_data_write_lock(memory)
    delete!(memory.axes, axis)
    delete!(memory.vectors, axis)
    delete!(memory.matrices, axis)

    for other_axis in keys(memory.matrices)
        delete!(memory.matrices[other_axis], axis)
    end

    return nothing
end

function Formats.format_axes_set(memory::MemoryDaf)::AbstractSet{<:AbstractString}
    @assert Formats.has_data_read_lock(memory)
    return keys(memory.axes)
end

function Formats.format_axis_vector(
    memory::MemoryDaf,
    axis::AbstractString,
)::Tuple{AbstractVector{<:AbstractString}, Maybe{Formats.CacheGroup}}
    @assert Formats.has_data_read_lock(memory)
    return (memory.axes[axis], nothing)
end

function Formats.format_axis_length(memory::MemoryDaf, axis::AbstractString)::Int64
    @assert Formats.has_data_read_lock(memory)
    return length(memory.axes[axis])
end

function Formats.format_has_vector(memory::MemoryDaf, axis::AbstractString, name::AbstractString)::Bool
    @assert Formats.has_data_read_lock(memory)
    return haskey(memory.vectors[axis], name)
end

# The array to store for a given one. Most arrays are stored as they are. A lazy array reads the storage of the daf it
# came from. That daf invalidates it when it modifies the property. So we store a copy of a lazy array instead.
function owned_array(array::AbstractArray)::AbstractArray
    if Formats.is_lazy_array(array)
        return copy(array)
    else
        return array
    end
end

function Formats.format_set_vector!(
    memory::MemoryDaf,
    axis::AbstractString,
    name::AbstractString,
    vector::Union{StorageScalar, StorageVector};
    is_packed::Bool,  # NOLINT
)::Nothing
    @assert Formats.has_data_write_lock(memory)
    if vector isa StorageVector
        memory.vectors[axis][name] = owned_array(vector)
    elseif vector == 0
        memory.vectors[axis][name] = spzeros(typeof(vector), Formats.format_axis_length(memory, axis))
    else
        memory.vectors[axis][name] = fill(vector, Formats.format_axis_length(memory, axis))
    end

    return nothing
end

function Formats.format_get_empty_dense_vector!(
    memory::MemoryDaf,
    axis::AbstractString,
    name::AbstractString,
    ::Type{T};
    is_packed::Bool,  # NOLINT
)::Tuple{AbstractVector{T}, Maybe{Formats.CacheGroup}} where {T <: StorageReal}
    @assert Formats.has_data_write_lock(memory)
    nelements = Formats.format_axis_length(memory, axis)
    vector = Vector{T}(undef, nelements)
    memory.vectors[axis][name] = vector
    return (vector, nothing)
end

function Formats.format_get_empty_sparse_vector!(
    memory::MemoryDaf,
    ::AbstractString,
    ::AbstractString,
    ::Type{T},
    nnz::StorageInteger,
    ::Type{I};
    is_packed::Bool,  # NOLINT
)::Tuple{AbstractVector{I}, AbstractVector{T}, Maybe{Formats.CacheGroup}} where {T <: StorageReal, I <: StorageInteger}
    @assert Formats.has_data_write_lock(memory)
    nzind = Vector{I}(undef, nnz)
    nzval = Vector{T}(undef, nnz)
    return (nzind, nzval, nothing)
end

function Formats.format_filled_empty_sparse_vector!(
    memory::MemoryDaf,
    axis::AbstractString,
    name::AbstractString,
    filled::SparseVector{<:StorageReal, <:StorageInteger},
)::Nothing
    @assert Formats.has_data_write_lock(memory)
    memory.vectors[axis][name] = filled
    return nothing
end

function Formats.format_delete_vector!(
    memory::MemoryDaf,
    axis::AbstractString,
    name::AbstractString;
    for_set::Bool,  # NOLINT
)::Nothing
    @assert Formats.has_data_write_lock(memory)
    delete!(memory.vectors[axis], name)
    return nothing
end

function Formats.format_vectors_set(memory::MemoryDaf, axis::AbstractString)::AbstractSet{<:AbstractString}
    @assert Formats.has_data_read_lock(memory)
    return keys(memory.vectors[axis])
end

function Formats.format_get_vector(
    memory::MemoryDaf,
    axis::AbstractString,
    name::AbstractString,
)::Tuple{StorageVector, Maybe{Formats.CacheGroup}}
    @assert Formats.has_data_read_lock(memory)
    return (memory.vectors[axis][name], nothing)
end

function Formats.format_vector_metadata(memory::MemoryDaf, axis::AbstractString, name::AbstractString)::PropertyMetadata
    @assert Formats.has_data_read_lock(memory)
    return Formats.array_metadata(memory.vectors[axis][name])
end

function Formats.format_has_matrix(
    memory::MemoryDaf,
    rows_axis::AbstractString,
    columns_axis::AbstractString,
    name::AbstractString,
)::Bool
    @assert Formats.has_data_read_lock(memory)
    return haskey(memory.matrices[rows_axis][columns_axis], name)
end

function Formats.format_set_matrix!(
    memory::MemoryDaf,
    rows_axis::AbstractString,
    columns_axis::AbstractString,
    name::AbstractString,
    matrix::Union{StorageScalarBase, StorageMatrix};
    is_packed::Bool,  # NOLINT
)::Nothing
    @assert Formats.has_data_write_lock(memory)
    if matrix isa StorageMatrix
        memory.matrices[rows_axis][columns_axis][name] = owned_array(matrix)
    elseif matrix == 0
        memory.matrices[rows_axis][columns_axis][name] = spzeros(
            typeof(matrix),
            Formats.format_axis_length(memory, rows_axis),
            Formats.format_axis_length(memory, columns_axis),
        )
    else
        memory.matrices[rows_axis][columns_axis][name] = fill(
            matrix,
            Formats.format_axis_length(memory, rows_axis),
            Formats.format_axis_length(memory, columns_axis),
        )
    end

    return nothing
end

function Formats.format_get_empty_dense_matrix!(
    memory::MemoryDaf,
    rows_axis::AbstractString,
    columns_axis::AbstractString,
    name::AbstractString,
    ::Type{T};
    is_packed::Bool,  # NOLINT
)::Tuple{AbstractMatrix{T}, Maybe{Formats.CacheGroup}} where {T <: StorageReal}
    @assert Formats.has_data_write_lock(memory)
    nrows = Formats.format_axis_length(memory, rows_axis)
    ncols = Formats.format_axis_length(memory, columns_axis)
    matrix = Matrix{T}(undef, nrows, ncols)
    memory.matrices[rows_axis][columns_axis][name] = matrix
    return (matrix, nothing)
end

function Formats.format_get_empty_sparse_matrix!(
    memory::MemoryDaf,
    ::AbstractString,
    columns_axis::AbstractString,
    ::AbstractString,
    ::Type{T},
    nnz::StorageInteger,
    ::Type{I};
    is_packed::Bool,  # NOLINT
    is_streaming::Bool,  # NOLINT
)::Tuple{
    AbstractVector{I},
    AbstractVector{I},
    AbstractVector{T},
    Maybe{Formats.CacheGroup},
} where {T <: StorageReal, I <: StorageInteger}
    @assert Formats.has_data_write_lock(memory)
    ncols = Formats.format_axis_length(memory, columns_axis)
    colptr = fill(I(nnz + 1), ncols + 1)
    colptr[1] = 1
    rowval = fill(I(1), nnz)
    nzval = Vector{T}(undef, nnz)
    return (colptr, rowval, nzval, nothing)
end

function Formats.format_filled_empty_sparse_matrix!(
    memory::MemoryDaf,
    rows_axis::AbstractString,
    columns_axis::AbstractString,
    name::AbstractString,
    colptr::AbstractVector{<:StorageInteger},
    rowval::AbstractVector{<:StorageInteger},
    nzval::AbstractVector{<:StorageReal},
)::Nothing
    @assert Formats.has_data_write_lock(memory)
    memory.matrices[rows_axis][columns_axis][name] =
        Formats.filled_sparse_matrix(memory, rows_axis, colptr, rowval, nzval)
    return nothing
end

function Formats.format_relayout_matrix!(
    memory::MemoryDaf,
    rows_axis::AbstractString,
    columns_axis::AbstractString,
    name::AbstractString,
    matrix::StorageMatrix;
    is_packed::Bool,
)::StorageMatrix
    @assert Formats.has_data_write_lock(memory)
    matrix = flipped(matrix)
    Formats.format_set_matrix!(memory, columns_axis, rows_axis, name, matrix; is_packed)
    return matrix
end

function Formats.format_delete_matrix!(
    memory::MemoryDaf,
    rows_axis::AbstractString,
    columns_axis::AbstractString,
    name::AbstractString;
    for_set::Bool,  # NOLINT
)::Nothing
    @assert Formats.has_data_write_lock(memory)
    delete!(memory.matrices[rows_axis][columns_axis], name)
    return nothing
end

function Formats.format_matrices_set(
    memory::MemoryDaf,
    rows_axis::AbstractString,
    columns_axis::AbstractString,
)::AbstractSet{<:AbstractString}
    @assert Formats.has_data_read_lock(memory)
    return keys(memory.matrices[rows_axis][columns_axis])
end

function Formats.format_get_matrix(
    memory::MemoryDaf,
    rows_axis::AbstractString,
    columns_axis::AbstractString,
    name::AbstractString,
)::Tuple{StorageMatrix, Maybe{Formats.CacheGroup}}
    @assert Formats.has_data_read_lock(memory)
    return (memory.matrices[rows_axis][columns_axis][name], nothing)
end

function Formats.format_matrix_metadata(
    memory::MemoryDaf,
    rows_axis::AbstractString,
    columns_axis::AbstractString,
    name::AbstractString,
)::PropertyMetadata
    @assert Formats.has_data_read_lock(memory)
    return Formats.array_metadata(memory.matrices[rows_axis][columns_axis][name])
end

function Reorder.format_lock_reorder!(memory::MemoryDaf, ::AbstractString)::Nothing
    @assert Formats.has_data_write_lock(memory)
    @assert memory.reorder_backup === nothing
    memory.reorder_backup = MemoryReorderBackup(
        Dict{AxisKey, AbstractVector{<:AbstractString}}(),
        Dict{VectorKey, StorageVector}(),
        Dict{MatrixKey, StorageMatrix}(),
    )
    return nothing
end

function Reorder.format_backup_reorder!(memory::MemoryDaf, plan::Reorder.FormatReorderPlan)::Nothing
    @assert Formats.has_data_write_lock(memory)
    backup = memory.reorder_backup
    @assert backup !== nothing

    for (axis, _) in plan.planned_axes
        if haskey(memory.axes, axis)
            backup.old_axes[axis] = memory.axes[axis]
        end
    end
    for planned in plan.planned_vectors
        backup.old_vectors[(planned.axis, planned.name)] = memory.vectors[planned.axis][planned.name]
    end
    for planned in plan.planned_matrices
        backup.old_matrices[(planned.rows_axis, planned.columns_axis, planned.name)] =
            memory.matrices[planned.rows_axis][planned.columns_axis][planned.name]
    end
    return nothing
end

function Reorder.format_replace_reorder!(
    memory::MemoryDaf,
    plan::Reorder.FormatReorderPlan,
    replacement_progress::Maybe{AbstractProgress},
    crash_counter::Maybe{Ref{Int}},
)::Nothing
    @assert Formats.has_data_write_lock(memory)
    @assert memory.reorder_backup !== nothing

    for (axis, planned_axis) in plan.planned_axes
        if haskey(memory.axes, axis)
            memory.axes[axis] = planned_axis.new_entries
        end
    end

    for planned in plan.planned_vectors
        source_vector = memory.reorder_backup.old_vectors[(planned.axis, planned.name)]
        memory.vectors[planned.axis][planned.name] =
            Reorder.stage_permuted_vector(source_vector, plan.planned_axes[planned.axis], replacement_progress)
        Reorder.tick_crash_counter!(crash_counter)
    end

    for planned in plan.planned_matrices
        source_matrix = memory.reorder_backup.old_matrices[(planned.rows_axis, planned.columns_axis, planned.name)]
        memory.matrices[planned.rows_axis][planned.columns_axis][planned.name] = Reorder.stage_permuted_matrix(
            source_matrix,
            get(plan.planned_axes, planned.rows_axis, nothing),
            get(plan.planned_axes, planned.columns_axis, nothing),
            replacement_progress,
        )
        Reorder.tick_crash_counter!(crash_counter)
    end

    return nothing
end

function Reorder.format_cleanup_reorder!(memory::MemoryDaf)::Nothing
    @assert Formats.has_data_write_lock(memory)
    @assert memory.reorder_backup !== nothing
    memory.reorder_backup = nothing
    return nothing
end

function Reorder.format_has_reorder_lock(memory::MemoryDaf)::Bool
    @assert Formats.has_data_write_lock(memory)
    return memory.reorder_backup !== nothing
end

function Reorder.format_reset_reorder!(memory::MemoryDaf)::Bool
    @assert Formats.has_data_write_lock(memory)
    backup = memory.reorder_backup
    if backup === nothing
        return false
    end
    for (axis, old_entries) in backup.old_axes
        memory.axes[axis] = old_entries
    end
    for ((axis, name), old_vector) in backup.old_vectors
        memory.vectors[axis][name] = old_vector
    end
    for ((rows_axis, columns_axis, name), old_matrix) in backup.old_matrices
        memory.matrices[rows_axis][columns_axis][name] = old_matrix
    end
    memory.reorder_backup = nothing
    return true
end

end  # module
