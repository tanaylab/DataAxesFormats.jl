"""
The [`FormatReader`](@ref) and [`FormatWriter`](@ref) interfaces specify a low-level API for storing `Daf` data. To
extend `Daf` to support an additional format, create a new implementation of this API.

A storage format object contains some named scalar data, a set of axes (each with a unique name for each entry), and
named vector and matrix data based on these axes.

Data properties are identified by a unique name given the axes they are based on. That is, there is a separate namespace
for scalar properties, vector properties for each specific axis, and matrix properties for each (ordered) pair of axes.

For matrices, we keep careful track of their layout(@ref). Specifically, a storage format only deals with column-major
matrices, listed under the rows axis first and the columns axis second. A storage format object may hold two copies of
the same matrix, in both possible memory layouts, in which case it will be listed twice, under both axes orders.

In general, storage format objects are as "dumb" as possible, to make it easier to support new storage formats. The
required functions implement a glorified key-value repository, with the absolutely minimal necessary logic to deal with
the separate property namespaces listed above.

For clarity of documentation, we split the type hierarchy to [`DafWriter`](@ref) `<:` [`FormatWriter`](@ref) `<:`
[`DafReader`](@ref) `<:` [`FormatReader`](@ref).

The functions listed here use the [`FormatReader`](@ref) for read-only operations and [`FormatWriter`](@ref) for write
operations into a `Daf` storage. This is a low-level API, not meant to be used from outside the package, and therefore
is not re-exported from the top-level `DataAxesFormats` namespace.

In contrast, the functions using [`DafReader`](@ref) and [`DafWriter`](@ref) describe the high-level API meant to be
used from outside the package, and are re-exported. These functions are listed in the `DataAxesFormats.Readers` and
`DataAxesFormats.Writers` modules. They provide all the logic common to any storage format, allowing us to keep the
format-specific functions as simple as possible.

That is, when implementing a new `Daf` storage format, you should write `struct MyFormat <: DafWriter`, and implement
the functions listed here for both [`FormatReader`](@ref) and [`FormatWriter`](@ref).
"""
module Formats

export CacheGroup
export DafReader
export DafWriter
export empty_cache!
export end_data_write_lock
export MappedData
export MemoryData
export PropertyMetadata
export QueryData

using ..Keys
using ..StorageTypes
using ..Tokens
using Base.Threads
using ConcurrentUtils
using LinearAlgebra
using NamedArrays
using OrderedCollections
using SparseArrays
using TanayLabUtilities

import ..Registry.QueryOperation

"""
Types of cached data inside `Daf`.

  - `MappedData` - memory-mapped disk data. This is the cheapest data, as it doesn't put pressure on the garbage
    collector. It requires some OS resources to maintain the mapping, and physical memory for the subset of the data
    that is actually being accessed. That is, one can memory map larger data than the physical memory, and performance
    will be good, as long as the subset of the data that is actually accessed is small enough to fit in memory. If it
    isn't, the performance will drop (a lot!) because the OS will be continuously reading data pages from disk - but it
    will not crash due to an out of memory error. It is very important not to re-map the same data twice because that
    causes all sort of inefficiencies and edge cases in the hardware and low-level software.
  - `MemoryData` - a copy of data (from disk, or computed). This does pressure the garbage collector and can cause out
    of memory errors. However, recomputing or re-fetching the data from disk is slow, so caching this data is crucial
    for performance.
  - `QueryData` - data that is computed by queries based on stored data (e.g., masked data, or results of a reduction
    or an element-wise operation). This again takes up application memory and may cause out of memory errors, but it is
    very useful to cache the results when the same query is executed multiple times (e.g., when using views). Manually
    executing queries therefore allows to explicitly disable the caching of the query results, since some queries will
    not be repeated.

If too much data has been cached, call [`empty_cache!`](@ref) to release it.
"""
@enum CacheGroup MappedData MemoryData QueryData

"""
    struct PropertyMetadata
        eltype::Type
        is_sparse::Bool
        nnz::Maybe{Int}
        indtype::Maybe{Type}
        is_packed::Bool
    end

How a vector or matrix property is stored. This is obtained without reading the data, using
[`vector_metadata`](@ref DataAxesFormats.Readers.vector_metadata) or
[`matrix_metadata`](@ref DataAxesFormats.Readers.matrix_metadata).

  - `eltype` - the type of the elements. This is `String` for any string property.
  - `is_sparse` - whether the property is stored as a sparse array.
  - `nnz` - the number of stored (non-zero) elements of a sparse property, or `nothing` for a dense one.
  - `indtype` - the type of the indices of a sparse property, or `nothing` for a dense one.
  - `is_packed` - whether the property is stored using the packed (chunked and compressed) encoding.

!!! note

    A sparse string property stores only its non-empty values. Reading it still returns a dense array.
"""
struct PropertyMetadata
    eltype::Type
    is_sparse::Bool
    nnz::Maybe{Int}
    indtype::Maybe{Type}
    is_packed::Bool
end

function TanayLabUtilities.Brief.brief(metadata::PropertyMetadata)::String
    eltype_name = metadata.eltype <: AbstractString ? "Str" : string(metadata.eltype)
    if metadata.is_sparse
        nnz = metadata.nnz
        @assert nnz !== nothing
        storage = "Sparse $(delimited_number(nnz)) [$(metadata.indtype)]"
    else
        storage = "Dense"
    end
    if metadata.is_packed
        storage *= ", Packed"
    end
    return "$(eltype_name) ($(storage))"
end

# The [`PropertyMetadata`](@ref) of an in-memory (not packed) `array`.
function array_metadata(array::AbstractArray)::PropertyMetadata
    array = canonical_array(array)
    element_type = eltype(array) <: AbstractString ? String : eltype(array)
    if issparse(array)
        return PropertyMetadata(element_type, true, nnz(array), SparseArrays.indtype(array), false)
    else
        return PropertyMetadata(element_type, false, nothing, nothing, false)
    end
end

const CacheData = Union{
    Set{String},  # Names
    AbstractVector{<:AbstractString},  # Axis entries
    StorageScalar,  # Scalar
    NamedArray,  # Vector / Matrix
    AbstractDict{<:AbstractString, <:Integer}, # Axis dictionary
    QueryOperation,  # View query
    Missing,  # View hidden
    AbstractDict{String, Any},  # Parsed JSON object (format metadata)
}

# The data of a cache entry is a `PendingValue` while it is computed.
mutable struct CacheEntry
    cache_group::CacheGroup
    data::Union{PendingValue, CacheData}
end

@enum CacheType CachedAxis CachedData CachedQuery CachedNames

const AxisCacheKey = Tuple{AxisKey, Bool}

const NamesKey = Union{AbstractString, Tuple{AbstractString}, Tuple{AbstractString, AbstractString, Bool}}

const CacheKey = Tuple{CacheType, Union{AxisCacheKey, PropertyKey, AbstractString, NamesKey}, Symbol}

function Base.show(io::IO, cache_key::CacheKey)::Nothing
    type, key, qualifier = cache_key
    if type == CachedAxis
        @assert key isa AxisCacheKey
        if key[2]
            print(io, "axis_dict[axis: $(key[1])]:$(qualifier)")
        else
            print(io, "axis_vector[axis: $(key[1])]:$(qualifier)")
        end
    elseif type == CachedQuery
        @assert key isa AbstractString
        print(io, "query[$(key)]:$(qualifier)")
    elseif type == CachedData
        if key isa AbstractString
            print(io, "scalar[$(key)]:$(qualifier)")
        elseif key isa Tuple{AbstractString, AbstractString}
            print(io, "vector[axis: $(key[1]) name: $(key[2])]:$(qualifier)")
        elseif key isa Tuple{AbstractString, AbstractString, AbstractString}
            print(io, "matrix[rows_axis: $(key[1]) columns_axis: $(key[2]) name: $(key[3])]:$(qualifier)")
        else
            @assert false
        end
    elseif type == CachedNames
        if key isa AbstractString
            print(io, "names[$(key)]:$(qualifier)")
        elseif key isa Tuple{AbstractString}
            print(io, "vectors[axis: $(key[1])]:$(qualifier)")
        elseif key isa Tuple{AbstractString, AbstractString, Bool}
            if key[3]
                print(io, "matrices[relayout rows_axis: $(key[1]) columns_axis: $(key[2])]:$(qualifier)")  # UNTESTED
            else
                print(io, "matrices[rows_axis: $(key[1]) columns_axis: $(key[2])]:$(qualifier)")
            end
        end
    else
        @assert false
    end

    return nothing
end

function scalars_set_cache_key(qualifier::Symbol = :value)::CacheKey
    return (CachedNames, "scalars", qualifier)
end

function axes_set_cache_key(qualifier::Symbol = :value)::CacheKey
    return (CachedNames, "axes", qualifier)
end

function vectors_set_cache_key(axis::AbstractString, qualifier::Symbol = :value)::CacheKey
    return (CachedNames, (axis,), qualifier)
end

function matrices_set_cache_key(
    rows_axis::AbstractString,
    columns_axis::AbstractString,
    qualifier::Symbol = :value;
    relayout::Bool,
)::CacheKey
    if relayout && columns_axis < rows_axis
        rows_axis, columns_axis = columns_axis, rows_axis
    end
    return (CachedNames, (rows_axis, columns_axis, relayout), qualifier)
end

function scalar_cache_key(name::AbstractString, qualifier::Symbol = :value)::CacheKey
    return (CachedData, name, qualifier)
end

function axis_vector_cache_key(axis::AxisKey, qualifier::Symbol = :value)::CacheKey
    return (CachedAxis, (axis, false), qualifier)
end

function axis_dict_cache_key(axis::AbstractString, qualifier::Symbol = :value)::CacheKey
    return (CachedAxis, (axis, true), qualifier)
end

function vector_cache_key(axis::AbstractString, name::AbstractString, qualifier::Symbol = :value)::CacheKey
    return (CachedData, (axis, name), qualifier)
end

function matrix_cache_key(
    rows_axis::AbstractString,
    columns_axis::AbstractString,
    name::AbstractString,
    qualifier::Symbol = :value,
)::CacheKey
    return (CachedData, (rows_axis, columns_axis, name), qualifier)
end

"""
    struct Internal ... end

Internal data we need to keep in any concrete [`FormatReader`](@ref). This has to be available as a `.internal` data
member of the concrete format. This enables all the high-level [`DafReader`](@ref) and [`DafWriter`](@ref) functions.
"""
struct Internal
    cache::Dict{CacheKey, CacheEntry}
    dependents_of_cache_keys::Dict{CacheKey, Set{CacheKey}}
    dependency_versions_of_cache_keys::Dict{CacheKey, Dict{CacheKey, UInt32}}
    lazy_arrays_of_cache_keys::Dict{CacheKey, Vector{WeakRef}}
    version_counters::Dict{CacheKey, UInt32}
    cache_lock::ExtendedReadWriteLock
    data_lock::ExtendedReadWriteLock
    is_frozen::Bool
    pending_condition::Threads.Condition
    pending_count::Vector{UInt32}
    packed_default::Bool
    shared_resource::Any
    # Whether the storage was asked for a marker of an unfinished reorder (see `require_finished_reorder`).
    is_reorder_checked::Vector{Bool}
    # Whether the data holds an unfinished reorder, so it refuses access until `reset_reorder_axes!`.
    is_reorder_unfinished::Vector{Bool}
end

function Internal(;
    is_frozen::Bool,
    data_lock::Maybe{ExtendedReadWriteLock} = nothing,
    packed_default::Bool = false,
    shared_resource::Any = nothing,
)::Internal
    return Internal(
        Dict{CacheKey, CacheEntry}(),
        Dict{CacheKey, Set{CacheKey}}(),
        Dict{CacheKey, Dict{CacheKey, UInt32}}(),
        Dict{CacheKey, Vector{WeakRef}}(),
        Dict{CacheKey, UInt32}(),
        ExtendedReadWriteLock(),
        data_lock === nothing ? ExtendedReadWriteLock() : data_lock,
        is_frozen,
        Threads.Condition(),
        UInt32[0],
        packed_default,
        shared_resource,
        Bool[false],
        Bool[false],
    )
end

"""
An low-level abstract interface for reading from `Daf` storage formats.

We require each storage format to have a `.name` and an `.internal::`[`Internal`](@ref) property. This enables all the
high-level [`DafReader`](@ref) functions.

Each storage format must implement the functions listed below for reading from the storage.
"""
abstract type FormatReader end

"""
A high-level abstract interface for read-only access to `Daf` data.

All the functions for this type are provided based on the functions required for [`FormatReader`](@ref). See the
[`Readers`](@ref DataAxesFormats.Readers) module for their description.
"""
abstract type DafReader <: FormatReader end

"""
An abstract interface for writing into `Daf` storage formats.

Each storage format must implement the functions listed below for writing into the storage.
"""
abstract type FormatWriter <: DafReader end

"""
A high-level abstract interface for write access to `Daf` data.

All the functions for this type are provided based on the functions required for [`FormatWriter`](@ref). See the
[`Writers`](@ref DataAxesFormats.Writers) module for their description.
"""
abstract type DafWriter <: FormatWriter end

# A function is compiled once for all the storage formats of an abstract `Daf` type. A concrete storage format has only
# itself to compile for.
function TanayLabUtilities.Types.is_unspecialized_type(type::Type{<:FormatReader})::Bool
    return isabstracttype(type)
end

# The `Internal` of a `format`. Code which isn't specialized on the type of the `format` would infer its `.internal` as
# `Any`, and dispatch every use of it at run time.
Base.@nospecializeinfer function get_internal(@nospecialize(format::FormatReader))::Internal
    return format.internal
end

Base.@nospecializeinfer function Base.show(io::IO, @nospecialize(format_reader::FormatReader))::Nothing
    print(io, brief(format_reader))
    return nothing
end

"""
    format_has_scalar(format::FormatReader, name::AbstractString)::Bool

Check whether a scalar property with some `name` exists in `format`.

This trusts that we have a read lock on the data set.
"""
function format_has_scalar end

"""
    format_set_scalar!(
        format::FormatWriter,
        name::AbstractString,
        value::StorageScalar,
    )::Maybe{CacheGroup}

Implement setting the `value` of a scalar property with some `name` in `format`. Return the [`CacheGroup`](@ref) to use
when caching the just-written value (as would be returned by [`format_get_scalar`](@ref)), or `nothing` to skip caching.

This trusts that we have a write lock on the data set, and that the `name` scalar property does not exist in `format`.
"""
function format_set_scalar! end

"""
    format_delete_scalar!(
        format::FormatWriter,
        name::AbstractString;
        for_set::Bool
    )::Nothing

Implement deleting a scalar property with some `name` from `format`. If `for_set`, this is done just prior to setting
the scalar with a different value.

This trusts that we have a write lock on the data set, and that the `name` scalar property exists in `format`.
"""
function format_delete_scalar! end

"""
    format_scalars_set(format::FormatReader)::Set{String}

The names of the scalar properties in `format`.

This trusts that we have a read lock on the data set.
"""
function format_scalars_set end

"""
    format_get_scalar(
        format::FormatReader,
        name::AbstractString,
    )::Tuple{StorageScalar, CacheGroup}

Implement fetching the value of a scalar property with some `name` in `format`, together with a per-item
[`CacheGroup`](@ref) describing how the returned value should be cached. Formats that can classify a returned value's
mmappability (e.g. [`H5df`](@ref DataAxesFormats.H5dfFormat.H5df)) should return `MappedData` when handing back an
mmapped view and `MemoryData` when handing back an eagerly-read copy.

This trusts that we have a read lock on the data set, and that the `name` scalar property exists in `format`.
"""
function format_get_scalar end

# The scalar holding the bases a stored repository rests on (see `get_base_daf_links`). It is storage metadata, not
# data, so the scalar functions don't expose it.
const BASE_DAF_LINKS_SCALAR = "_base_daf_links"

# The scalar which held the bases in repositories of earlier format versions.
const LEGACY_BASE_DAF_LINKS_SCALAR = "base_daf_repository"

# Whether a scalar `name` is reserved for the bases record.
function is_reserved_scalar(name::AbstractString)::Bool
    return name == BASE_DAF_LINKS_SCALAR || name == LEGACY_BASE_DAF_LINKS_SCALAR
end

"""
    format_raise_version!(format::FormatWriter)::Bool

Raise the version marker of the stored `format` to the version this code writes, if it is lower and the format can
change it, and return whether the marker is now at this version. An append-only format (e.g. a ZIP archive) keeps its
marker, so it returns `false` if the marker is lower; data is then written as that version expects. A format with no
marker (e.g. in memory) returns `true`.

This trusts that we have a write lock on the data set.
"""
Base.@nospecializeinfer function format_raise_version!(::FormatWriter)::Bool
    @nospecialize
    return true
end

"""
    format_has_axis(format::FormatReader, axis::AbstractString; for_change::Bool)::Bool

Check whether some `axis` exists in `format`. If `for_change`, this is done just prior to adding or deleting the axis.

This trusts that we have a read lock on the data set.
"""
function format_has_axis end

"""
    format_add_axis!(
        format::FormatWriter,
        axis::AbstractString,
        entries::AbstractVector{<:AbstractString}
    )::Nothing

Implement adding a new `axis` to `format`.

This trusts we have a write lock on the data set, that the `axis` does not already exist in `format`, and that the names
of the `entries` are unique.
"""
function format_add_axis! end

"""
    format_delete_axis!(format::FormatWriter, axis::AbstractString)::Nothing

Implement deleting some `axis` from `format`.

This trusts This trusts we have a write lock on the data set, that the `axis` exists in `format`, and that all
properties that are based on this axis have already been deleted.
"""
function format_delete_axis! end

"""
    format_axes_set(format::FormatReader)::Set{String}

The names of the axes of `format`.

This trusts that we have a read lock on the data set.
"""
function format_axes_set end

"""
    format_axis_vector(
        format::FormatReader,
        axis::AbstractString,
    )::Tuple{AbstractVector{<:AbstractString}, CacheGroup}

Implement fetching the unique names of the entries of some `axis` of `format`, together with a per-item
[`CacheGroup`](@ref) describing how the returned vector should be cached.

This trusts that we have a read lock on the data set, and that the `axis` exists in `format`.
"""
function format_axis_vector end

"""
    format_axis_length(format::FormatReader, axis::AbstractString)::Int64

Implement fetching the number of entries along the `axis`.

This trusts that we have a read lock on the data set, and that the `axis` exists in `format`.
"""
function format_axis_length end

"""
    format_has_vector(format::FormatReader, axis::AbstractString, name::AbstractString)::Bool

Implement checking whether a vector property with some `name` exists for the `axis` in `format`.

This trusts that we have a read lock on the data set, that the `axis` exists in `format` and that the property name
isn't `name`.
"""
function format_has_vector end

"""
    format_set_vector!(
        format::FormatWriter,
        axis::AbstractString,
        name::AbstractString,
        vector::Union{StorageScalar, StorageVector};
        is_packed::Bool
    )::Nothing

Implement setting a vector property with some `name` for some `axis` in `format`.

If the `vector` specified is actually a [`StorageScalar`](@ref), the stored vector is filled with this value.

The resolved `is_packed` flag indicates the requested encoding for this write (`true` means the packed / chunked +
compressed on-disk encoding, `false` means today's flat encoding). Backends that do not support packed encoding ignore
the flag.

This trusts we have a write lock on the data set, that the `axis` exists in `format`, that the vector property `name`
isn't `"name"`, that it does not exist for the `axis`, and that the `vector` has the appropriate length for it.
"""
function format_set_vector! end

"""
    format_get_empty_dense_vector!(
        format::FormatWriter,
        axis::AbstractString,
        name::AbstractString,
        eltype::Type{T};
        is_packed::Bool
    )::Tuple{AbstractVector{T}, Maybe{CacheGroup}} where {T <: StorageReal}

Implement creating an empty dense vector property with some `name` for some `axis` in `format`. Return the buffer to be
filled by the caller, together with the [`CacheGroup`](@ref) to use when caching the filled buffer (as would be returned
by [`format_get_vector`](@ref)), or `nothing` to skip caching.

The resolved `is_packed` flag indicates the requested encoding for this write. Backends that do not support packed
encoding ignore the flag.

This trusts we have a write lock on the data set, that the `axis` exists in `format` and that the vector property `name`
isn't `"name"`, and that it does not exist for the `axis`.

!!! note

    The return type of this function is always a **functionally** dense vector, that is, it will have `strides` of
    `(1,)`, so that elements are consecutive in memory. However it need not be an actual `DenseVector` because of
    Julia's type system's limitations.
"""
function format_get_empty_dense_vector! end

"""
    format_filled_empty_dense_vector!(
        format::FormatWriter,
        axis::AbstractString,
        name::AbstractString,
        filled::AbstractVector{<:StorageReal},
    )::Nothing

Allow the `format` to perform finalization once the empty dense vector has been `filled` (e.g. flushing metadata,
patching chunk checksums). The default does nothing.

This trusts we have a write lock on the data set, that the `axis` exists in `format`, that the `name` vector property
exists for the `axis`, and that `filled` is the same buffer that was returned by
[`format_get_empty_dense_vector!`](@ref).
"""
Base.@nospecializeinfer function format_filled_empty_dense_vector!(
    ::FormatWriter,
    ::AbstractString,
    ::AbstractString,
    ::AbstractVector{<:StorageReal},
)::Nothing
    @nospecialize
    return nothing
end

"""
    format_get_empty_sparse_vector!(
        format::FormatWriter,
        axis::AbstractString,
        name::AbstractString,
        eltype::Type{T},
        nnz::StorageInteger,
        indtype::Type{I};
        is_packed::Bool
    )::Tuple{AbstractVector{I}, AbstractVector{T}, Maybe{CacheGroup}}
    where {T <: StorageReal, I <: StorageInteger}

Implement creating an empty sparse vector property with some `name` for some `axis` in `format`. Return the `nzind`
and `nzval` buffers to be filled by the caller, together with the [`CacheGroup`](@ref) to use when caching the
assembled sparse vector (as would be returned by [`format_get_vector`](@ref)), or `nothing` to skip caching.

The resolved `is_packed` flag indicates the requested encoding for this write. Backends that do not support packed
encoding ignore the flag.

This trusts we have a write lock on the data set, that the `axis` exists in `format` and that the vector property `name`
isn't `"name"`, and that it does not exist for the `axis`.
"""
function format_get_empty_sparse_vector! end

"""
    format_filled_empty_sparse_vector!(
        format::FormatWriter,
        axis::AbstractString,
        name::AbstractString,
        filled::SparseVector{<:StorageReal, <:StorageInteger},
    )::Nothing

Allow the `format` to perform finalization once the empty sparse vector has been `filled` (e.g. flushing metadata,
patching chunk checksums). The default does nothing.
"""
Base.@nospecializeinfer function format_filled_empty_sparse_vector!(  # NOT COMPILED
    ::FormatWriter,
    ::AbstractString,
    ::AbstractString,
    ::SparseVector{<:StorageReal, <:StorageInteger},
)::Nothing
    @nospecialize
    return nothing
end

"""
    format_delete_vector!(
        format::FormatWriter,
        axis::AbstractString,
        name::AbstractString;
        for_set::Bool
    )::Nothing

Implement deleting a vector property with some `name` for some `axis` from `format`. If `for_set`, this is done just
prior to setting the vector with a different value.

This trusts we have a write lock on the data set, that the `axis` exists in `format`, that the vector property name
isn't `name`, and that the `name` vector exists for the `axis`.
"""
function format_delete_vector! end

"""
    format_delete_failed_vector!(
        format::FormatWriter,
        axis::AbstractString,
        name::AbstractString,
    )::Nothing

Remove the vector property with some `name` for some `axis` whose `fill` threw (see
[`empty_dense_vector!`](@ref DataAxesFormats.Writers.empty_dense_vector!)). The default deletes it if it is stored. An
append-only format undoes the writes of the property instead.

This trusts we have a write lock on the data set, and that the `axis` exists in `format`.
"""
Base.@nospecializeinfer function format_delete_failed_vector!(
    @nospecialize(format::FormatWriter),
    axis::AbstractString,
    name::AbstractString,
)::Nothing
    if format_has_vector(format, axis, name)
        format_delete_vector!(format, axis, name; for_set = false)
    end
    return nothing
end

"""
    format_vectors_set(format::FormatReader, axis::AbstractString)::Set{String}

Implement fetching the names of the vectors for the `axis` in `format`, **not** including the special `name` property.

This trusts that we have a read lock on the data set, and that the `axis` exists in `format`.
"""
function format_vectors_set end

"""
    format_get_vector(
        format::FormatReader,
        axis::AbstractString,
        name::AbstractString,
    )::Tuple{StorageVector, CacheGroup}

Implement fetching the vector property with some `name` for some `axis` in `format`, together with a per-item
[`CacheGroup`](@ref) describing how the returned vector should be cached. The returned vector must keep alive any memory
it reads from, since the caller may keep it after it was removed from the cache.

This trusts that we have a read lock on the data set, that the `axis` exists in `format`, and the `name` vector property
exists for the `axis`.
"""
function format_get_vector end

"""
    format_vector_metadata(format::FormatReader, axis::AbstractString, name::AbstractString)::PropertyMetadata

Implement fetching the [`PropertyMetadata`](@ref) of the vector property with some `name` for some `axis` in `format`,
without reading its data.

This trusts that we have a read lock on the data set, that the `axis` exists in `format`, and the `name` vector property
exists for the `axis`.
"""
function format_vector_metadata end

"""
    format_has_matrix(
        format::FormatReader,
        rows_axis::AbstractString,
        columns_axis::AbstractString,
        name::AbstractString
    )::Bool

Implement checking whether a matrix property with some `name` exists for the `rows_axis` and the `columns_axis` in
`format`.

This trusts that we have a read lock on the data set, and that the `rows_axis` and the `columns_axis` exist in `format`.
"""
function format_has_matrix end

"""
    format_set_matrix!(
        format::FormatWriter,
        rows_axis::AbstractString,
        columns_axis::AbstractString,
        name::AbstractString,
        matrix::StorageMatrix;
        is_packed::Bool
    )::Nothing

Implement setting the matrix property with some `name` for some `rows_axis` and `columns_axis` in `format`.

If the `matrix` specified is actually a [`StorageScalar`](@ref), the stored matrix is filled with this value.

The resolved `is_packed` flag indicates the requested encoding for this write. Backends that do not support packed
encoding ignore the flag.

This trusts we have a write lock on the data set, that the `rows_axis` and `columns_axis` exist in `format`, that the
`name` matrix property does not exist for them, and that the `matrix` is column-major of the appropriate size for it.
"""
function format_set_matrix! end

"""
    format_get_empty_dense_matrix!(
        format::FormatWriter,
        rows_axis::AbstractString,
        columns_axis::AbstractString,
        name::AbstractString,
        eltype::Type{T};
        is_packed::Bool
    )::Tuple{AbstractMatrix{T}, Maybe{CacheGroup}} where {T <: StorageReal}

Implement creating an empty dense matrix property with some `name` for some `rows_axis` and `columns_axis` in `format`.
Return the buffer to be filled by the caller, together with the [`CacheGroup`](@ref) to use when caching the filled
buffer (as would be returned by [`format_get_matrix`](@ref)), or `nothing` to skip caching.

The resolved `is_packed` flag indicates the requested encoding for this write. Backends that do not support packed
encoding ignore the flag.

This trusts we have a write lock on the data set, that the `rows_axis` and `columns_axis` exist in `format` and that the
`name` matrix property does not exist for them.

!!! note

    Unless packed, the return type of this function is a **functionally** dense matrix, that is, it will have
    `strides` of `(1,nrows)`, so that elements are consecutive in memory. However it need not be an actual
    `DenseMatrix` because of Julia's type system's limitations. A packed buffer may instead be a write-only matrix that
    accepts only whole-column writes (e.g., `PackedDenseMatrix`).
"""
function format_get_empty_dense_matrix! end

"""
    format_filled_empty_dense_matrix!(
        format::FormatWriter,
        rows_axis::AbstractString,
        columns_axis::AbstractString,
        name::AbstractString,
        filled::AbstractMatrix{<:StorageReal},
    )::Nothing

Allow the `format` to perform finalization once the empty dense matrix has been `filled` (e.g. flushing metadata,
patching chunk checksums). The default does nothing.

This trusts we have a write lock on the data set, that the `rows_axis` and `columns_axis` exist in `format`, that the
`name` matrix property exists for them, and that `filled` is the same buffer that was returned by
[`format_get_empty_dense_matrix!`](@ref).
"""
Base.@nospecializeinfer function format_filled_empty_dense_matrix!(
    ::FormatWriter,
    ::AbstractString,
    ::AbstractString,
    ::AbstractString,
    ::AbstractMatrix{<:StorageReal},
)::Nothing
    @nospecialize
    return nothing
end

"""
    format_get_empty_sparse_matrix!(
        format::FormatWriter,
        rows_axis::AbstractString,
        columns_axis::AbstractString,
        name::AbstractString,
        eltype::Type{T},
        nnz::StorageInteger,
        indtype::Type{I};
        is_packed::Bool,
        is_streaming::Bool
    )::Tuple{AbstractVector{I}, AbstractVector{I}, AbstractVector{T}, Maybe{CacheGroup}}
    where {T <: StorageReal, I <: StorageInteger}

Implement creating an empty sparse matrix property with some `name` for some `rows_axis` and `columns_axis` in `format`.
Return the `colptr`, `rowval` and `nzval` buffers to be filled by the caller, together with the [`CacheGroup`](@ref) to
use when caching the assembled sparse matrix (as would be returned by [`format_get_matrix`](@ref)), or `nothing` to skip
caching.

The resolved `is_packed` flag indicates the requested encoding for this write. Backends that do not support packed
encoding ignore the flag.

If `is_streaming`, the caller writes the `colptr` first, then each element of the `rowval` and the `nzval` once, by
`copyto!` of ranges (as `copy_columns!` does). A packed backend may then return `rowval` and `nzval` that encode their
writes as they arrive, instead of holding them until the matrix is filled. Other backends ignore the flag.

This trusts we have a write lock on the data set, that the `rows_axis` and `columns_axis` exist in `format` and that the
`name` matrix property does not exist for them.
"""
function format_get_empty_sparse_matrix! end

"""
    format_filled_empty_sparse_matrix!(
        format::FormatWriter,
        rows_axis::AbstractString,
        columns_axis::AbstractString,
        name::AbstractString,
        colptr::AbstractVector{<:StorageInteger},
        rowval::AbstractVector{<:StorageInteger},
        nzval::AbstractVector{<:StorageReal},
    )::Nothing

Allow the `format` to perform finalization once the `colptr`, `rowval` and `nzval` of the empty sparse matrix have been
filled (e.g. flushing metadata, patching chunk checksums). The default does nothing.
"""
Base.@nospecializeinfer function format_filled_empty_sparse_matrix!(  # NOT COMPILED
    ::FormatWriter,
    ::AbstractString,
    ::AbstractString,
    ::AbstractString,
    ::AbstractVector{<:StorageInteger},
    ::AbstractVector{<:StorageInteger},
    ::AbstractVector{<:StorageReal},
)::Nothing
    @nospecialize
    return nothing
end

# The sparse matrix of the filled `colptr`, `rowval` and `nzval` of an empty sparse matrix property, whose rows are the
# entries of the `rows_axis`.
Base.@nospecializeinfer function filled_sparse_matrix(
    @nospecialize(format::FormatReader),
    rows_axis::AbstractString,
    colptr::AbstractVector{<:StorageInteger},
    rowval::AbstractVector{<:StorageInteger},
    nzval::AbstractVector{<:StorageReal},
)::SparseMatrixCSC
    return SparseMatrixCSC(format_axis_length(format, rows_axis), length(colptr) - 1, colptr, rowval, nzval)
end

"""
    format_relayout_matrix!(
        format::FormatWriter,
        rows_axis::AbstractString,
        columns_axis::AbstractString,
        name::AbstractString,
        matrix::StorageMatrix;
        is_packed::Bool
    )::StorageMatrix

`relayout!` the existing `name` column-major `matrix` property for the `rows_axis` and the `columns_axis` and
store the results as a row-major matrix property (that is, with flipped axes).

The resolved `is_packed` flag indicates the requested encoding for the flipped matrix. This is the same flag the caller
would have passed to a write of a fresh matrix, so the flipped representation produced by `relayout!` matches the
encoding the caller intended.

This trusts we have a write lock on the data set, that the `rows_axis` and `columns_axis` are different from each other,
exist in `format`, that the `name` matrix property exists for them, and that it does not exist for the flipped axes.
"""
function format_relayout_matrix! end

"""
    format_delete_matrix!(
        format::FormatWriter,
        rows_axis::AbstractString,
        columns_axis::AbstractString,
        name::AbstractString;
        for_set::Bool
    )::StorageMatrix

Implement deleting a matrix property with some `name` for some `rows_axis` and `columns_axis` from `format`. If
`for_set`, this is done just prior to setting the matrix with a different value.

This trusts we have a write lock on the data set, that the `rows_axis` and `columns_axis` exist in `format`, and that
the `name` matrix property exists for them.
"""
function format_delete_matrix! end

"""
    format_delete_failed_matrix!(
        format::FormatWriter,
        rows_axis::AbstractString,
        columns_axis::AbstractString,
        name::AbstractString,
    )::Nothing

Remove the matrix property with some `name` for some `rows_axis` and `columns_axis` whose `fill` threw (see
[`empty_dense_matrix!`](@ref DataAxesFormats.Writers.empty_dense_matrix!)). The default deletes it if it is stored. An
append-only format undoes the writes of the property instead.

This trusts we have a write lock on the data set, and that the `rows_axis` and `columns_axis` exist in `format`.
"""
Base.@nospecializeinfer function format_delete_failed_matrix!(
    @nospecialize(format::FormatWriter),
    rows_axis::AbstractString,
    columns_axis::AbstractString,
    name::AbstractString,
)::Nothing
    if format_has_matrix(format, rows_axis, columns_axis, name)
        format_delete_matrix!(format, rows_axis, columns_axis, name; for_set = false)
    end
    return nothing
end

"""
    format_matrices_set(
        format::FormatReader,
        rows_axis::AbstractString,
        columns_axis::AbstractString,
    )::Set{String}

Implement fetching the names of the matrix properties for the `rows_axis` and `columns_axis` in `format`.

This trusts that we have a read lock on the data set, and that the `rows_axis` and `columns_axis` exist in `format`.
"""
function format_matrices_set end

"""
    format_get_matrix(
        format::FormatReader,
        rows_axis::AbstractString,
        columns_axis::AbstractString,
        name::AbstractString
    )::Tuple{StorageMatrix, CacheGroup}

Implement fetching the matrix property with some `name` for some `rows_axis` and `columns_axis` in `format`, together
with a per-item [`CacheGroup`](@ref) describing how the returned matrix should be cached. As in
[`format_get_vector`](@ref), the returned matrix must keep alive any memory it reads from.

This trusts that we have a read lock on the data set, and that the `rows_axis` and `columns_axis` exist in `format`, and
the `name` matrix property exists for them.
"""
function format_get_matrix end

"""
    format_matrix_metadata(
        format::FormatReader,
        rows_axis::AbstractString,
        columns_axis::AbstractString,
        name::AbstractString,
    )::PropertyMetadata

Implement fetching the [`PropertyMetadata`](@ref) of the matrix property with some `name` for some `rows_axis` and
`columns_axis` in `format`, without reading its data.

This trusts that we have a read lock on the data set, that the `rows_axis` and `columns_axis` exist in `format`, and the
`name` matrix property exists for them.
"""
function format_matrix_metadata end

"""
    format_description_header(format::FormatReader, lines::Vector{String}; deep::Bool)::Nothing

Allow a `format` to amit additional description header lines.

This trusts that we have a read lock on the data set.
"""
Base.@nospecializeinfer function format_description_header(
    @nospecialize(format::FormatReader),
    indent::AbstractString,
    lines::Vector{String};
    deep::Bool,  # NOLINT
)::Nothing
    push!(lines, "$(indent)type: $(nameof(typeof(format)))")
    return nothing
end

"""
    format_description_footer(
        format::FormatReader,
        lines::Vector{String};
        cache::Bool,
        deep::Bool,
        tensors::Bool,
    )::Nothing

Allow a `format` to amit additional description footer lines. If `deep`, this also emit the description of any data sets
nested in this one, if any.

This trusts that we have a read lock on the data set.
"""
Base.@nospecializeinfer function format_description_footer(
    ::FormatReader,
    ::AbstractString,
    ::AbstractVector{<:AbstractString};
    cache::Bool,  # NOLINT
    deep::Bool,  # NOLINT
    tensors::Bool,  # NOLINT
)::Nothing
    @nospecialize
    return nothing
end

Base.@nospecializeinfer function put_in_cache!(
    @nospecialize(format::FormatReader),
    cache_key::CacheKey,
    @nospecialize(data::CacheData),
    cache_group::CacheGroup,
)::Nothing
    @assert has_data_read_lock(format)
    @assert has_write_lock(get_internal(format).cache_lock)
    get_internal(format).cache[cache_key] = CacheEntry(cache_group, cached_data(format, cache_key, data, cache_group))
    return nothing
end

# The `data` as it is kept in the cache.
Base.@nospecializeinfer function cached_data(
    @nospecialize(format::FormatReader),
    cache_key::CacheKey,
    @nospecialize(data::CacheData),
    cache_group::CacheGroup,
)::CacheData
    if data isa AbstractArray
        data = read_only_array(data)
    end
    @debug (
        "put_in_cache! daf: $(brief(format)) cache_key: $(cache_key) data: $(brief(data)) " *
        "cache_group: $(cache_group)"
    )
    return data
end

Base.@nospecializeinfer function set_in_cache!(
    @nospecialize(format::FormatReader),
    cache_key::CacheKey,
    @nospecialize(data::CacheData),
    cache_group::CacheGroup,
)::Nothing
    begin_cache_write_lock(format, "for set_in_cache!:", cache_key)
    try
        return put_in_cache!(format, cache_key, data, cache_group)
    finally
        end_cache_write_lock(format, "for set_in_cache!:", cache_key)
    end
end

Base.@nospecializeinfer function format_has_cached_matrix(
    @nospecialize(format::FormatReader),
    rows_axis::AbstractString,
    columns_axis::AbstractString,
    name::AbstractString,
)::Bool
    if format_has_matrix(format, rows_axis, columns_axis, name)
        return true
    end
    begin_cache_read_lock(format, "for has_cached_matrix:", rows_axis, columns_axis, name)
    try
        return haskey(get_internal(format).cache, matrix_cache_key(rows_axis, columns_axis, name))
    finally
        end_cache_read_lock(format, "for has_cached_matrix:", rows_axis, columns_axis, name)
    end
end

"""
    format_matrix_cache_format(
        format::FormatReader,
        rows_axis::AbstractString,
        columns_axis::AbstractString,
        name::AbstractString,
    )::FormatReader

The format whose cache should hold whatever is derived from a matrix. By default this is the format itself, which is
the one holding the matrix.

A wrapper holding no data of its own answers with the format the matrix comes from, so that what is derived from it is
cached beside it. Otherwise the wrapper caches something and then, asking what it wraps whether it has it, answers no -
and each wrapper of the same data derives it again rather than sharing the one copy.
"""
Base.@nospecializeinfer function format_matrix_cache_format(
    @nospecialize(format::FormatReader),
    ::AbstractString,
    ::AbstractString,
    ::AbstractString,
)::FormatReader
    return format
end

Base.@nospecializeinfer function get_through_cache(
    @nospecialize(getter::Function),
    @nospecialize(format::FormatReader),
    cache_key::CacheKey,
    ::Type{T},
)::T where {T}
    @assert has_data_read_lock(format)
    cached = nothing
    while cached === nothing
        begin_cache_read_lock(format, "for get_from_cache:", cache_key)
        cache_entry = try
            get(get_internal(format).cache, cache_key, nothing)
        finally
            end_cache_read_lock(format, "for get_from_cache:", cache_key)
        end
        cached = result_from_cache(cache_entry)
        # If another computation became pending meanwhile, this returns `nothing`, and the loop waits for it.
        if cached === nothing
            cached = write_through_cache(getter, format, cache_key, T)
        end
    end
    return cached::T
end

Base.@nospecializeinfer function get_slow_through_cache(
    getter::Function,
    @nospecialize(format::FormatReader),
    cache_key::CacheKey,
    ::Type{T},
    cache_group::CacheGroup,
)::T where {T}
    @assert has_data_read_lock(format)
    cached = nothing
    while cached === nothing
        cached = valid_result_from_cache(format, cache_key)
        # If another computation became pending meanwhile, this returns `nothing`, and the loop waits for it.
        if cached === nothing
            cached = write_slow_through_cache(getter, format, cache_key, T, cache_group)
        end
    end
    return cached::T
end

# The cached result, or `nothing` if it needs to be computed. A query result is valid only while the versions of its
# dependencies are the same as when it was computed. The versions are checked without the cache lock, since they may
# come from other dafs (e.g., the bases of a chain). A stale entry is deleted unless another task replaced it meanwhile.
Base.@nospecializeinfer function valid_result_from_cache(@nospecialize(format::FormatReader), cache_key::CacheKey)::Any
    begin_cache_read_lock(format, "for get_from_cache:", cache_key)
    cache_entry, dependency_versions = try
        (
            get(get_internal(format).cache, cache_key, nothing),
            get(get_internal(format).dependency_versions_of_cache_keys, cache_key, nothing),
        )
    finally
        end_cache_read_lock(format, "for get_from_cache:", cache_key)
    end
    result = result_from_cache(cache_entry)
    if result !== nothing && dependency_versions !== nothing && !are_current_versions(format, dependency_versions)
        begin_cache_write_lock(format, "for stale:", cache_key)
        try
            if get(get_internal(format).cache, cache_key, nothing) === cache_entry
                increment_version_counter!(format, cache_key)
                delete!(get_internal(format).cache, cache_key)
                delete!(get_internal(format).dependency_versions_of_cache_keys, cache_key)
            end
        finally
            end_cache_write_lock(format, "for stale:", cache_key)
        end
        result = nothing
    end
    return result
end

Base.@nospecializeinfer function are_current_versions(
    @nospecialize(format::FormatReader),
    dependency_versions::AbstractDict{CacheKey, UInt32},
)::Bool
    for (dependency_key, dependency_version) in dependency_versions
        if format_get_version_counter(format, dependency_key)::UInt32 != dependency_version
            return false
        end
    end
    return true
end

function result_from_cache(::Nothing)::Nothing
    return nothing
end

# The cached result, or `nothing` if it needs to be computed. A pending entry is waited for. If its computation failed,
# the entry was deleted without a result, and the caller computes it again.
function result_from_cache(cache_entry::CacheEntry)::Any
    data = cache_entry.data
    if data isa PendingValue
        wait_for_pending_value(data)
        result = cache_entry.data
        return result isa PendingValue ? nothing : result
    end
    return data
end

# Compute the result of the `getter`, which returns it with its cache group. A cache group of `nothing` means the result
# isn't cached. Returns `nothing` if another task is computing the result.
Base.@nospecializeinfer function write_through_cache(
    @nospecialize(getter::Function),
    @nospecialize(format::FormatReader),
    cache_key::CacheKey,
    ::Type{T},
)::Maybe{T} where {T}
    # The getter returns the cache group, so until then the pending entry has a temporary one.
    cached = begin_pending_cache_entry!(format, cache_key, MemoryData)
    if cached isa CacheEntry
        computed = compute_pending_value!(
            getter,
            cached.data::PendingValue;
            store = computed -> store_pending_cache_entry!(format, cache_key, cached, computed),
            discard = () -> discard_pending_cache_entry!(format, cache_key),
        )::Tuple{T, Maybe{CacheGroup}}
        return computed[1]
    end
    return cached::Maybe{T}  # UNTESTED
end

# Compute the result of the `getter`, which returns it with the keys it depends on. Returns `nothing` if another task is
# computing the result.
Base.@nospecializeinfer function write_slow_through_cache(
    @nospecialize(getter::Function),
    @nospecialize(format::FormatReader),
    cache_key::CacheKey,
    ::Type{T},
    cache_group::CacheGroup,
)::Maybe{T} where {T}
    cached = begin_pending_cache_entry!(format, cache_key, cache_group)
    if cached isa CacheEntry
        computed = compute_pending_value!(
            getter,
            cached.data::PendingValue;
            store = computed -> store_slow_cache_entry!(format, cache_key, cached, computed),
            discard = () -> discard_pending_cache_entry!(format, cache_key),
        )::Tuple{T, Set{CacheKey}}
        return computed[1]
    end
    return cached::Maybe{T}  # UNTESTED
end

# The data cached for the `cache_key`, or `nothing` if another task is computing it. If there is no entry, this puts a
# pending entry in the cache and returns it, for the caller to compute.
Base.@nospecializeinfer function begin_pending_cache_entry!(
    @nospecialize(format::FormatReader),
    cache_key::CacheKey,
    cache_group::CacheGroup,
)::Any
    begin_cache_write_lock(format, "for get_through_cache:", cache_key)
    try
        existing_entry = get(get_internal(format).cache, cache_key, nothing)
        if existing_entry !== nothing
            if existing_entry.data isa PendingValue  # UNTESTED
                return nothing  # UNTESTED
            else
                return existing_entry.data  # UNTESTED
            end
        end
        pending_entry = CacheEntry(cache_group, PendingValue())
        get_internal(format).cache[cache_key] = pending_entry
        lock(get_internal(format).pending_condition)
        try
            get_internal(format).pending_count[1] += 1
        finally
            unlock(get_internal(format).pending_condition)
        end
        return pending_entry
    finally
        end_cache_write_lock(format, "for get_through_cache:", cache_key)
    end
end

# Store the result computed for the pending `cache_entry`, in the cache group the getter returned. If that is `nothing`,
# the entry is deleted.
Base.@nospecializeinfer function store_pending_cache_entry!(
    @nospecialize(format::FormatReader),
    cache_key::CacheKey,
    cache_entry::CacheEntry,
    @nospecialize(computed::Tuple{Any, Maybe{CacheGroup}}),
)::Nothing
    cache_group = computed[2]
    begin_cache_write_lock(format, "for store:", cache_key)
    try
        if cache_group === nothing
            delete!(get_internal(format).cache, cache_key)
        else
            cache_entry.cache_group = cache_group
            cache_entry.data = cached_data(format, cache_key, computed[1], cache_group)
        end
        end_pending_cache_entry!(format)
    finally
        end_cache_write_lock(format, "for store:", cache_key)
    end
    return nothing
end

# Store the result computed for the pending `cache_entry`, with the versions of the keys it depends on.
Base.@nospecializeinfer function store_slow_cache_entry!(
    @nospecialize(format::FormatReader),
    cache_key::CacheKey,
    cache_entry::CacheEntry,
    @nospecialize(computed::Tuple{Any, Set{CacheKey}}),
)::Nothing
    # The versions may come from other dafs (e.g., the bases of a chain), so they are collected before taking the cache
    # lock.
    dependency_versions = Dict{CacheKey, UInt32}()
    for dependency_key in computed[2]
        dependency_versions[dependency_key] = format_get_version_counter(format, dependency_key)
    end
    begin_cache_write_lock(format, "for slow:", cache_key)
    try
        for dependency_key in keys(dependency_versions)
            put_cached_dependency_key!(format, cache_key, dependency_key)
        end
        get_internal(format).dependency_versions_of_cache_keys[cache_key] = dependency_versions
        cache_entry.data = computed[1]
        end_pending_cache_entry!(format)
    finally
        end_cache_write_lock(format, "for slow:", cache_key)
    end
    return nothing
end

# Delete the pending entry of the `cache_key`, whose computation failed.
Base.@nospecializeinfer function discard_pending_cache_entry!(
    @nospecialize(format::FormatReader),
    cache_key::CacheKey,
)::Nothing
    begin_cache_write_lock(format, "for pending error:", cache_key)
    try
        delete!(get_internal(format).cache, cache_key)
        end_pending_cache_entry!(format)
    finally
        end_cache_write_lock(format, "for pending error:", cache_key)
    end
    return nothing
end

# Count one less pending entry, and notify `empty_cache!` when none are left. Called under the cache write lock.
Base.@nospecializeinfer function end_pending_cache_entry!(@nospecialize(format::FormatReader))::Nothing
    lock(get_internal(format).pending_condition)
    try
        get_internal(format).pending_count[1] -= 1
        if get_internal(format).pending_count[1] == 0
            notify(get_internal(format).pending_condition)
        end
    finally
        unlock(get_internal(format).pending_condition)
    end
    return nothing
end

Base.@nospecializeinfer function get_scalars_set_through_cache(@nospecialize(format::FormatReader))::Set{String}
    return get_through_cache(format, scalars_set_cache_key(), Set{String}) do
        return (format_scalars_set(format)::Set{String}, MemoryData)
    end
end

Base.@nospecializeinfer function get_axes_set_through_cache(@nospecialize(format::FormatReader))::Set{String}
    return get_through_cache(format, axes_set_cache_key(), Set{String}) do
        return (format_axes_set(format)::Set{String}, MemoryData)
    end
end

Base.@nospecializeinfer function get_vectors_set_through_cache(
    @nospecialize(format::FormatReader),
    axis::AbstractString,
)::Set{String}
    return get_through_cache(format, vectors_set_cache_key(axis), Set{String}) do
        return (format_vectors_set(format, axis)::Set{String}, MemoryData)
    end
end

Base.@nospecializeinfer function get_matrices_set_through_cache(
    @nospecialize(format::FormatReader),
    rows_axis::AbstractString,
    columns_axis::AbstractString,
)::Set{String}
    return get_through_cache(format, matrices_set_cache_key(rows_axis, columns_axis; relayout = false), Set{String}) do
        return (format_matrices_set(format, rows_axis, columns_axis)::Set{String}, MemoryData)
    end
end

# The names of the matrices stored in either layout.
Base.@nospecializeinfer function get_relayout_matrices_set_through_cache(
    @nospecialize(format::FormatReader),
    rows_axis::AbstractString,
    columns_axis::AbstractString,
)::Set{String}
    return get_through_cache(format, matrices_set_cache_key(rows_axis, columns_axis; relayout = true), Set{String}) do
        first_names = get_matrices_set_through_cache(format, rows_axis, columns_axis)
        second_names = get_matrices_set_through_cache(format, columns_axis, rows_axis)
        return (union(first_names, second_names), MemoryData)
    end
end

Base.@nospecializeinfer function get_scalar_through_cache(
    @nospecialize(format::FormatReader),
    name::AbstractString,
)::StorageScalar
    return get_through_cache(format, scalar_cache_key(name), StorageScalar) do
        return format_get_scalar(format, name)
    end
end

Base.@nospecializeinfer function get_axis_vector_through_cache(
    @nospecialize(format::FormatReader),
    axis::AbstractString,
)::AbstractVector{<:AbstractString}
    return get_through_cache(format, axis_vector_cache_key(axis), AbstractVector{<:AbstractString}) do
        vector, cache_group = format_axis_vector(format, axis)
        strings = strings_vector(vector)
        if strings !== vector && cache_group === MappedData
            cache_group = MemoryData
        end
        return (read_only_array(strings), cache_group)
    end
end

# The `names` as `String`s, which are the same objects on every access. A `Vector{String}`, or a read-only wrapper of
# one, is returned as is. Other names are copied into a new `Vector{String}`.
function strings_vector(names::AbstractVector{<:AbstractString})::AbstractVector{String}
    if names isa Vector{String} || (names isa SparseArrays.ReadOnly && parent(names) isa Vector{String})
        return names
    end
    n_names = length(names)
    strings = Vector{String}(undef, n_names)
    if names isa Vector
        @barrier begin
            parallel_loop_wo_rng(1:n_names; name = "strings_vector", policy = :static) do index
                strings[index] = String(names[index])
                return nothing
            end
        end
    else
        for (index, name) in enumerate(names)
            strings[index] = String(name)
        end
    end
    return strings
end

# Build the name-to-index lookup dictionary that a `NamedArray` uses for an axis. The keys are `String`s. A `String`
# name is shared with `names`, and other names are copied. The indices are always `UInt32`, so code taking a
# `NamedArray` compiles once for every axis.
function names_dict(names::AbstractVector{<:AbstractString})::OrderedDict{String, UInt32}
    dict = names_dict_if_unique(names)
    dict === nothing && error("Cannot have duplicated names for indices")
    return dict
end

# Like `names_dict`, but returns `nothing` if some of the `names` repeat.
function names_dict_if_unique(names::AbstractVector{<:AbstractString})::Maybe{OrderedDict{String, UInt32}}
    @assert length(names) <= typemax(UInt32)
    dict = OrderedDict{String, UInt32}()
    sizehint!(dict, length(names))
    for (index, name) in enumerate(names)
        dict[String(name)] = index
    end
    if length(dict) != length(names)
        return nothing
    end
    return dict
end

# NamedArrays 0.10.5 looks up a `SubString` name only in a dict with `Int64` values (its `indices` of a `SubString`).
# The dicts of our axes have `String` keys and `UInt32` values, so `named[name]` with a `SubString` name raises a
# `MethodError`. This defines the lookup, unless NamedArrays already does it.
if !applicable(NamedArrays.indices, OrderedDict{String, UInt32}(), SubString("name"))
    function NamedArrays.indices(dict::AbstractDict{String, UInt32}, name::SubString)::UInt32
        return dict[String(name)]
    end
end

# The smallest unsigned integer type that holds all the values up to `max_value`.
function smallest_unsigned_type(max_value::Integer)::Type{<:Unsigned}
    for type in (UInt8, UInt16, UInt32)
        if max_value <= typemax(type)
            return type
        end
    end
    return UInt64
end

Base.@nospecializeinfer function get_axis_dict_through_cache(
    @nospecialize(format::FormatReader),
    axis::AbstractString,
)::AbstractDict{<:AbstractString, <:Integer}
    return get_through_cache(format, axis_dict_cache_key(axis), AbstractDict{<:AbstractString, <:Integer}) do
        names = get_axis_vector_through_cache(format, axis)
        return (names_dict(names), MemoryData)
    end
end

# Cache the `entries` of an `axis` and their `dict`, which `names_dict` built from them.
Base.@nospecializeinfer function cache_axis!(
    @nospecialize(format::FormatReader),
    axis::AbstractString,
    entries::AbstractVector{String},
    dict::AbstractDict{<:AbstractString, <:Integer},
)::Nothing
    set_in_cache!(format, axis_vector_cache_key(axis), read_only_array(entries), MemoryData)
    set_in_cache!(format, axis_dict_cache_key(axis), dict, MemoryData)
    return nothing
end

# The cached dictionary of the `axis`, or `nothing` if it isn't cached. This never builds it.
Base.@nospecializeinfer function cached_axis_dict(
    @nospecialize(format::FormatReader),
    axis::AbstractString,
)::Maybe{AbstractDict{<:AbstractString, <:Integer}}
    begin_cache_read_lock(format, "for cached_axis_dict:", axis)
    cache_entry = try
        get(get_internal(format).cache, axis_dict_cache_key(axis), nothing)
    finally
        end_cache_read_lock(format, "for cached_axis_dict:", axis)
    end
    return result_from_cache(cache_entry)::Maybe{AbstractDict{<:AbstractString, <:Integer}}
end

Base.@nospecializeinfer function get_vector_through_cache(
    @nospecialize(format::FormatReader),
    axis::AbstractString,
    name::AbstractString,
)::NamedArray
    cache_key = vector_cache_key(axis, name)
    return get_through_cache(format, cache_key, NamedArray) do
        vector, cache_group = format_get_vector(format, axis, name)
        register_lazy_array!(format, cache_key, vector)
        return (as_named_vector(format, axis, read_only_array(vector)), cache_group)
    end
end

Base.@nospecializeinfer function get_matrix_through_cache(
    @nospecialize(format::FormatReader),
    rows_axis::AbstractString,
    columns_axis::AbstractString,
    name::AbstractString,
)::NamedArray
    cache_key = matrix_cache_key(rows_axis, columns_axis, name)
    return get_through_cache(format, cache_key, NamedArray) do
        matrix, cache_group = format_get_matrix(format, rows_axis, columns_axis, name)
        register_lazy_array!(format, cache_key, matrix)
        return (as_named_matrix(format, rows_axis, columns_axis, read_only_array(matrix)), cache_group)
    end
end

Base.@nospecializeinfer function get_relayout_matrix_through_cache(
    @nospecialize(format::FormatReader),
    rows_axis::AbstractString,
    columns_axis::AbstractString,
    name::AbstractString,
)::NamedArray
    # The transposed copy is cached beside the matrix it is of, rather than in whatever was read through to reach it.
    # The stored layout says which format that is, since that is the one holding the data being transposed.
    format = format_matrix_cache_format(format, columns_axis, rows_axis, name)
    @assert !format_has_matrix(format, rows_axis, columns_axis, name)
    stored_matrix = get_matrix_through_cache(format, columns_axis, rows_axis, name).array
    return get_slow_through_cache(format, matrix_cache_key(rows_axis, columns_axis, name), NamedArray, MemoryData) do
        relayout_matrix = as_named_matrix(format, rows_axis, columns_axis, read_only_array(flipped(stored_matrix)))
        return (relayout_matrix, Set{CacheKey}([matrix_cache_key(columns_axis, rows_axis, name)]))
    end
end

Base.@nospecializeinfer function cache_scalar!(
    @nospecialize(format::FormatReader),
    name::AbstractString,
    @nospecialize(value::StorageScalar),
    cache_group::Maybe{CacheGroup},
)::Nothing
    if cache_group !== nothing
        set_in_cache!(format, scalar_cache_key(name), value, cache_group)
    end
    return nothing
end

Base.@nospecializeinfer function cache_vector!(
    @nospecialize(format::FormatReader),
    axis::AbstractString,
    name::AbstractString,
    @nospecialize(vector::NamedVector),
    cache_group::Maybe{CacheGroup},
)::Nothing
    if cache_group !== nothing
        set_in_cache!(format, vector_cache_key(axis, name), vector, cache_group)
    end
    return nothing
end

Base.@nospecializeinfer function cache_matrix!(
    @nospecialize(format::FormatReader),
    rows_axis::AbstractString,
    columns_axis::AbstractString,
    name::AbstractString,
    @nospecialize(matrix::NamedMatrix),
    cache_group::Maybe{CacheGroup},
)::Nothing
    if cache_group !== nothing
        set_in_cache!(format, matrix_cache_key(rows_axis, columns_axis, name), matrix, cache_group)
    end
    return nothing
end

Base.@nospecializeinfer function as_named_vector(
    @nospecialize(format::FormatReader),
    axis::AbstractString,
    vector::NamedVector,
)::NamedArray
    @assert Int(length(vector)) == format_axis_length(format, axis)
    if dimnames(vector) != axis
        vector = NamedArray(vector.array, vector.dicts, (axis,))
    end
    return vector
end

Base.@nospecializeinfer function as_named_vector(
    @nospecialize(format::FormatReader),
    axis::AbstractString,
    vector::AbstractVector,
)::NamedArray
    return named_vector(vector, get_axis_dict_through_cache(format, axis), axis)
end

# The `vector` named by the `axis_dict` of the `axis`. A barrier: callers hold the dictionary under an abstract type,
# and the length and the `NamedArray` constructor are compiled for its real type here.
function named_vector(
    vector::AbstractVector,
    axis_dict::AbstractDict{<:AbstractString, <:Integer},
    axis::Union{AbstractString, Symbol},
)::NamedArray
    @assert Int(length(vector)) == length(axis_dict)
    return NamedArray(vector, (axis_dict,), (axis,))
end

Base.@nospecializeinfer function as_named_matrix(
    @nospecialize(format::FormatReader),  # NOLINT
    rows_axis::AbstractString,
    columns_axis::AbstractString,
    matrix::NamedMatrix,
)::NamedArray
    if dimnames(matrix) != (rows_axis, columns_axis)
        matrix = NamedArray(matrix.array, matrix.dicts, (rows_axis, columns_axis))
    end
    return matrix
end

Base.@nospecializeinfer function as_named_matrix(
    @nospecialize(format::FormatReader),
    rows_axis::AbstractString,
    columns_axis::AbstractString,
    matrix::AbstractMatrix,
)::NamedArray
    return named_matrix(
        matrix,
        get_axis_dict_through_cache(format, rows_axis),
        get_axis_dict_through_cache(format, columns_axis),
        rows_axis,
        columns_axis,
    )
end

# The `matrix` named by the `rows_axis_dict` of the `rows_axis` and the `columns_axis_dict` of the `columns_axis`. A
# barrier, as `named_vector` is.
function named_matrix(
    matrix::AbstractMatrix,
    rows_axis_dict::AbstractDict{<:AbstractString, <:Integer},
    columns_axis_dict::AbstractDict{<:AbstractString, <:Integer},
    rows_axis::Union{AbstractString, Symbol},
    columns_axis::Union{AbstractString, Symbol},
)::NamedArray
    @assert size(matrix) == (length(rows_axis_dict), length(columns_axis_dict))
    return NamedArray(matrix, (rows_axis_dict, columns_axis_dict), (rows_axis, columns_axis))
end

# The sparse vector of the `size` assembled from its `nzind` and `nzval`, as a format reads them. A barrier, as
# `named_vector` is: the format reads its parts under abstract types.
function assembled_sparse_vector(size::Integer, nzind::AbstractVector, nzval::AbstractVector)::SparseVector
    return SparseVector(size, nzind, nzval)
end

Base.@nospecializeinfer function put_cached_dependency_key!(
    @nospecialize(format::FormatReader),
    cache_key::CacheKey,
    dependency_key::CacheKey,
)::Nothing
    @assert has_data_read_lock(format)
    @assert has_write_lock(get_internal(format).cache_lock)
    @assert dependency_key != cache_key
    keys_set = get!(get_internal(format).dependents_of_cache_keys, dependency_key) do
        return Set{CacheKey}()
    end
    size_before = length(keys_set)
    push!(keys_set, cache_key)
    size_after = length(keys_set)
    if size_after > size_before
        @debug (
            "put_cached_dependency_key! daf: $(brief(format)) cache_key: $(cache_key) " *
            "dependency_key: $(dependency_key)"
        )
    end
    return nothing
end

# Whether a storage array read from a format is lazy: it reads its data from storage on demand. A lazy array must be
# told when its property is modified, so it won't mix old cached data with the new storage. Each lazy array type adds
# methods to this, to `invalidate_lazy_array!` and to `purge_lazy_array!`.
Base.@nospecializeinfer function is_lazy_array(@nospecialize(array::AbstractArray))::Bool  # NOLINT
    return false
end

# Mark a lazy array as reading a property that was modified, so any later read of it throws, and release its memory.
function invalidate_lazy_array! end

# Release the memory a lazy array holds (decoded chunks and its materialization). It stays readable.
function purge_lazy_array! end

# Remember a lazy storage array read for a cache key, so `invalidate_cached!` of that key invalidates it, even after
# `empty_cache!` dropped it from the cache.
Base.@nospecializeinfer function register_lazy_array!(
    @nospecialize(format::FormatReader),
    cache_key::CacheKey,
    @nospecialize(array::AbstractArray),
)::Nothing
    if is_lazy_array(array)
        begin_cache_write_lock(format, "for register_lazy_array!:", cache_key)
        try
            weak_references = get!(Vector{WeakRef}, get_internal(format).lazy_arrays_of_cache_keys, cache_key)
            filter!(weak_reference -> weak_reference.value !== nothing, weak_references)
            push!(weak_references, WeakRef(array))
        finally
            end_cache_write_lock(format, "for register_lazy_array!:", cache_key)
        end
    end
    return nothing
end

Base.@nospecializeinfer function invalidate_cached!(@nospecialize(format::FormatReader), cache_key::CacheKey)::Nothing
    @debug "invalidate_cached! daf: $(brief(format)) cache_key: $(cache_key)"
    @debug "- delete cache_key: $(cache_key)"
    begin_cache_write_lock(format, "for invalidate key:", cache_key)
    try
        increment_version_counter!(format, cache_key)
        delete!(get_internal(format).cache, cache_key)

        weak_references = pop!(get_internal(format).lazy_arrays_of_cache_keys, cache_key, nothing)
        if weak_references !== nothing
            for weak_reference in weak_references
                lazy_array = weak_reference.value
                if lazy_array !== nothing
                    invalidate_lazy_array!(lazy_array)
                end
            end
        end

        dependents_keys = pop!(get_internal(format).dependents_of_cache_keys, cache_key, nothing)
        if dependents_keys !== nothing
            for dependent_key in dependents_keys
                @debug "- delete dependent_key: $(dependent_key)"
                increment_version_counter!(format, dependent_key)
                delete!(get_internal(format).cache, dependent_key)
                delete!(get_internal(format).dependency_versions_of_cache_keys, dependent_key)
            end
        end
        delete!(get_internal(format).dependency_versions_of_cache_keys, cache_key)
    finally
        end_cache_write_lock(format, "for invalidate key:", cache_key)
    end

    return nothing
end

function parse_mode(mode::AbstractString)::Tuple{Bool, Bool, Bool}
    if mode == "r"
        (true, false, false)
    elseif mode == "r+"
        (false, false, false)
    elseif mode == "w+"
        (false, true, false)
    elseif mode == "w"
        (false, true, true)
    else
        error("invalid mode: $(mode)")
    end
end

# The description of locking the `part` ("data" or "cache") of the `format` for `what`, computed only when it is needed.
# The closure captures the name rather than the `format`, so it has the same type for all storage formats.
Base.@nospecializeinfer function lazy_lock_what(
    @nospecialize(format::FormatReader),
    part::AbstractString,
    what::Tuple,
)::Function
    name = format.name
    if isempty(what)
        return () -> "$(name) $(part)"
    else
        return () -> join([name, "$(part) for", what...], " ")
    end
end

Base.@nospecializeinfer function begin_data_read_lock(@nospecialize(format::FormatReader), what::Any...)::Nothing
    is_outermost = !has_data_read_lock(format)
    lock_read(get_internal(format).data_lock; what = lazy_lock_what(format, "data", what))
    if is_outermost
        try
            require_finished_reorder(format)
        catch
            unlock_read(get_internal(format).data_lock; what = lazy_lock_what(format, "data", what))
            rethrow()
        end
    end
    return nothing
end

Base.@nospecializeinfer function end_data_read_lock(@nospecialize(format::FormatReader), what::Any...)::Nothing
    unlock_read(get_internal(format).data_lock; what = lazy_lock_what(format, "data", what))
    return nothing
end

Base.@nospecializeinfer function begin_cache_read_lock(@nospecialize(format::FormatReader), what::Any...)::Nothing
    lock_read(get_internal(format).cache_lock; what = lazy_lock_what(format, "cache", what))
    return nothing
end

Base.@nospecializeinfer function end_cache_read_lock(@nospecialize(format::FormatReader), what::Any...)::Nothing
    unlock_read(get_internal(format).cache_lock; what = lazy_lock_what(format, "cache", what))
    return nothing
end

Base.@nospecializeinfer function with_cache_write_lock(
    action::Function,
    @nospecialize(format::FormatReader),
    what::Any...,
)::Any
    return lock_write(action, get_internal(format).cache_lock; what = lazy_lock_what(format, "cache", what))
end

Base.@nospecializeinfer function begin_cache_write_lock(@nospecialize(format::FormatReader), what::Any...)::Nothing
    lock_write(get_internal(format).cache_lock; what = lazy_lock_what(format, "cache", what))
    return nothing
end

Base.@nospecializeinfer function end_cache_write_lock(@nospecialize(format::FormatReader), what::Any...)::Nothing
    unlock_write(get_internal(format).cache_lock; what = lazy_lock_what(format, "cache", what))
    return nothing
end

Base.@nospecializeinfer function with_data_read_lock(
    action::Function,
    @nospecialize(format::FormatReader),
    what::Any...,
)::Any
    begin_data_read_lock(format, what...)
    try
        return action()
    finally
        end_data_read_lock(format, what...)
    end
end

Base.@nospecializeinfer function has_data_read_lock(@nospecialize(format::FormatReader); read_only::Bool = false)::Bool
    return has_read_lock(get_internal(format).data_lock; read_only)
end

Base.@nospecializeinfer function begin_data_write_lock(
    @nospecialize(format::FormatReader),
    what::Any...;
    for_reset::Bool = false,
)::Nothing
    is_outermost = !has_data_read_lock(format)
    lock_write(get_internal(format).data_lock; what = lazy_lock_what(format, "data", what))
    if is_outermost && !for_reset
        try
            require_finished_reorder(format)
        catch
            unlock_write(get_internal(format).data_lock; what = lazy_lock_what(format, "data", what))
            rethrow()
        end
    end
    return nothing
end

# Raise an error if the `format` holds the data of a reorder that didn't finish. The first lock of each data set asks
# the storage for the marker of such a reorder. Later locks only test the flag, unless it is set, so a reset is noticed.
Base.@nospecializeinfer function require_finished_reorder(@nospecialize(format::FormatReader))::Nothing
    internal = get_internal(format)
    if !internal.is_reorder_checked[1] || internal.is_reorder_unfinished[1]
        internal.is_reorder_unfinished[1] = format_has_reorder_lock(format)
        internal.is_reorder_checked[1] = true
    end
    if internal.is_reorder_unfinished[1]
        error(chomp("""
                    unfinished reorder_axes!
                    of the daf data: $(format.name)
                    call reset_reorder_axes! to restore the data
                    """))
    end
    return nothing
end

"""
    format_has_reorder_lock(format::FormatReader)::Bool

Return `true` if and only if a recovery marker from a reorder that didn't finish exists on `format`. The default
returns `false`, for formats that can't be reordered. Wrappers lock the data they wrap, so they don't need it.

This trusts we have a read lock on the data set.
"""
Base.@nospecializeinfer function format_has_reorder_lock(::FormatReader)::Bool
    @nospecialize
    return false
end

"""
    end_data_write_lock(format::FormatReader, what::Any...)::Nothing

Release the write lock of the data of `format`. The optional `what` describes the lock in debug messages. This is
needed when calling one of the `get_empty_...!` functions (e.g.,
[`get_empty_dense_vector!`](@ref DataAxesFormats.Writers.get_empty_dense_vector!)) directly, as these return holding the
lock.
"""
Base.@nospecializeinfer function end_data_write_lock(@nospecialize(format::FormatReader), what::Any...)::Nothing
    unlock_write(get_internal(format).data_lock; what = lazy_lock_what(format, "data", what))
    return nothing
end

Base.@nospecializeinfer function with_data_write_lock(
    action::Function,
    @nospecialize(format::FormatReader),
    what::Any...,
)::Any
    begin_data_write_lock(format, what...)
    try
        return action()
    finally
        end_data_write_lock(format, what...)
    end
end

Base.@nospecializeinfer function has_data_write_lock(@nospecialize(format::FormatReader))::Bool
    return has_write_lock(get_internal(format).data_lock)
end

# The version counter of a cache key: how many times it was invalidated. Every write invalidates every key it affects,
# whether it is cached or not. The counter only ever increases, and `empty_cache!` never resets it. So a value computed
# from the data of some keys is valid as long as their counters are unchanged.
Base.@nospecializeinfer function format_get_version_counter(
    @nospecialize(format::FormatReader),
    cache_key::CacheKey,
)::UInt32
    begin_cache_read_lock(format, "for version counter of:", cache_key)
    try
        return get(get_internal(format).version_counters, cache_key, UInt32(0))
    finally
        end_cache_read_lock(format, "for version counter of:", cache_key)
    end
end

# Increment the version counter of a cache key. Must be called under the cache write lock.
Base.@nospecializeinfer function increment_version_counter!(
    @nospecialize(format::FormatReader),
    cache_key::CacheKey,
)::Nothing
    @assert has_write_lock(get_internal(format).cache_lock)
    get_internal(format).version_counters[cache_key] =
        get(get_internal(format).version_counters, cache_key, UInt32(0)) + 1
    return nothing
end

"""
    invalidate_axis_data!(writer::FormatWriter, axis::AbstractString)::Nothing

Invalidate all cached data that depends on the content of `axis`: the axis entries, the axis-to-index dict, every vector
on the axis, and every matrix where `axis` is one of the two axes. This increments the version counter of each of
these. Must be called inside a write lock.
"""
Base.@nospecializeinfer function invalidate_axis_data!(
    @nospecialize(writer::FormatWriter),
    axis::AbstractString,
)::Nothing
    @assert has_data_write_lock(writer)

    invalidate_cached!(writer, axis_vector_cache_key(axis))
    invalidate_cached!(writer, axis_dict_cache_key(axis))

    for name in get_vectors_set_through_cache(writer, axis)
        invalidate_cached!(writer, vector_cache_key(axis, name))
    end

    for other_axis in get_axes_set_through_cache(writer)
        for name in get_matrices_set_through_cache(writer, axis, other_axis)
            invalidate_cached!(writer, matrix_cache_key(axis, other_axis, name))
            if axis != other_axis
                invalidate_cached!(writer, matrix_cache_key(other_axis, axis, name))
            end
        end
        if axis != other_axis
            for name in get_matrices_set_through_cache(writer, other_axis, axis)
                invalidate_cached!(writer, matrix_cache_key(other_axis, axis, name))
                invalidate_cached!(writer, matrix_cache_key(axis, other_axis, name))
            end
        end
    end

    return nothing
end

"""
    empty_cache!(
        daf::DafReader;
        [clear::Maybe{CacheGroup} = nothing,
        keep::Maybe{CacheGroup} = nothing]
    )::Nothing

Clear some cached data. By default, completely empties the caches. You can specify either `clear`, to only forget a
specific [`CacheGroup`](@ref) (e.g., for clearing only `QueryData`), or `keep`, to forget everything except a specific
[`CacheGroup`](@ref) (e.g., for keeping only `MappedData`). You can't specify both `clear` and `keep`.

!!! note

    If there are any slow cache update operations in flight (matrix relayout, queries) then this will wait until they
    are done to ensure that the cache is in a consistent state.

!!! note

    Packed properties may be returned as lazy arrays, which read their data on demand. Emptying the cache also releases
    the decoded chunks and the materialized data these arrays keep. They remain readable, and read their data again
    when needed.

!!! warning

    Some backends return vectors and matrices that alias buffers held alive by the cache entry (for zero-copy access).
    Emptying the cache releases those buffers, so any array reference previously returned by such a backend becomes
    dangling. Currently this affects [`HttpDaf`](@ref DataAxesFormats.HttpFormat.HttpDaf); drop all such references
    before calling `empty_cache!` on one of these backends.
"""
Base.@nospecializeinfer function empty_cache!(
    @nospecialize(daf::DafReader);
    clear::Maybe{CacheGroup} = nothing,
    keep::Maybe{CacheGroup} = nothing,
)::Nothing
    @assert clear === nothing || keep === nothing
    lock(get_internal(daf).pending_condition)
    try
        while get_internal(daf).pending_count[1] > 0
            wait(get_internal(daf).pending_condition)  # FLAKY TESTED
        end
    finally
        unlock(get_internal(daf).pending_condition)
    end
    begin_cache_write_lock(daf, "empty_cache!")
    try
        @debug "empty_cache! daf: $(brief(daf)) clear: $(clear) keep: $(keep)"
        if clear === nothing && keep === nothing
            empty!(get_internal(daf).cache)
            empty!(get_internal(daf).dependents_of_cache_keys)
            empty!(get_internal(daf).dependency_versions_of_cache_keys)
        else
            filter!(get_internal(daf).cache) do key_value
                cache_group = key_value[2].cache_group
                return cache_group == keep || (cache_group != clear && clear !== nothing)
            end

            if isempty(get_internal(daf).cache)
                empty!(get_internal(daf).dependents_of_cache_keys)  # UNTESTED
                empty!(get_internal(daf).dependency_versions_of_cache_keys)  # UNTESTED
            else
                for (_, dependents_keys) in get_internal(daf).dependents_of_cache_keys
                    filter!(dependents_keys) do dependent_key
                        return haskey(get_internal(daf).cache, dependent_key)
                    end
                end
                filter!(get_internal(daf).dependents_of_cache_keys) do entry
                    dependents_keys = entry[2]
                    return !isempty(dependents_keys)
                end
                filter!(get_internal(daf).dependency_versions_of_cache_keys) do entry
                    return haskey(get_internal(daf).cache, entry[1])
                end
            end
        end

        # The lazy arrays stay registered, so a later modification still invalidates them.
        for (cache_key, weak_references) in get_internal(daf).lazy_arrays_of_cache_keys
            filter!(weak_reference -> weak_reference.value !== nothing, weak_references)
            if !haskey(get_internal(daf).cache, cache_key)
                for weak_reference in weak_references
                    lazy_array = weak_reference.value
                    if lazy_array !== nothing
                        purge_lazy_array!(lazy_array)
                    end
                end
            end
        end
        filter!(get_internal(daf).lazy_arrays_of_cache_keys) do entry
            weak_references = entry[2]
            return !isempty(weak_references)
        end
    finally
        end_cache_write_lock(daf, "empty_cache!")
    end
    return nothing
end

Base.@nospecializeinfer function assert_valid_cache(@nospecialize(format::FormatReader))::Nothing  # NOT COMPILED
    for cache_key in keys(get_internal(format).cache)
        type, key, _ = cache_key
        if type == CachedAxis
            println("$(cache_key) => has_axis?")
            @assert format_has_axis(format, key[1]; for_change = false)
        elseif type == CachedQuery
            println("$(cache_key) => query")
        elseif type == CachedData
            if key isa AbstractString
                println("$(cache_key) => has_scalar?")
                @assert format_has_scalar(format, key)
            elseif key isa Tuple{AbstractString, AbstractString}
                println("$(cache_key) => has_vector?")
                @assert format_has_axis(format, key[1]; for_change = false)
                @assert format_has_vector(format, key...)
            elseif key isa Tuple{AbstractString, AbstractString, AbstractString}
                println("$(cache_key) => has_axes?")
                @assert format_has_axis(format, key[1]; for_change = false)
                @assert format_has_axis(format, key[2]; for_change = false)
            else
                @assert false
            end
        elseif type == CachedNames
            if key isa AbstractString
                println("$(cache_key) => names")
            elseif key isa Tuple{AbstractString}
                println("$(cache_key) => has_axis?")
                @assert format_has_axis(format, key[1]; for_change = false)
            elseif key isa Tuple{AbstractString, AbstractString, Bool}
                println("$(cache_key) => has_axes?")
                @assert format_has_axis(format, key[1]; for_change = false)
                @assert format_has_axis(format, key[2]; for_change = false)
            end
        else
            @assert false
        end
    end
end

end # module
