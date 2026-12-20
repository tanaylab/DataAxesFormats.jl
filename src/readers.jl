"""
The [`DafReader`](@ref) interface specifies a high-level API for reading `Daf` data. This API is implemented here, on
top of the low-level [`FormatReader`](@ref) API. The high-level API provides thread safety so the low-level API can
(mostly) ignore this issue.

Each data set is given a name to use in error messages etc. You can explicitly set this name when creating a `Daf`
object. Otherwise, when opening an existing data set, if it contains a scalar "name" property, it is used. Otherwise
some reasonable default is used. In all cases, object names are passed through `unique_name` to avoid ambiguity.

Data properties are identified by a unique name given the axes they are based on. That is, there is a separate namespace
for scalar properties, vector properties for each specific axis, and matrix properties for each **unordered** pair of
axes.

For matrices, we keep careful track of their layout. Returned matrices are always in column-major layout, using
`relayout!` if necessary. As this is an expensive operation, we'll cache the result in memory. Similarly, we
cache the results of applying a query to the data. We allow clearing the cache to reduce memory usage, if necessary.

The data API is the high-level API intended to be used from outside the package, and is therefore re-exported from the
top-level `Daf` namespace. It provides additional functionality on top of the low-level [`FormatReader`](@ref)
implementation, accepting more general data types, automatically dealing with `relayout!` when needed. In
particular, it enforces single-writer multiple-readers for each data set, so the format code can ignore multi-threading
and still be thread-safe.

!!! note

    In the APIs below, when getting a value, specifying a `default` of `undef` means that it is an `error` for the value
    not to exist. In contrast, specifying a `default` of `nothing` means it is OK for the value not to exist, returning
    `nothing`. Specifying an actual value for `default` means it is OK for the value not to exist, returning the
    `default` instead. This is in spirit with, but not identical to, `undef` being used as a flag for array construction
    saying "there is no initializer". If you feel this is an abuse of the `undef` value, take some comfort in that it is
    the default value for the `default`, so you almost never have to write it explicitly in your code.
"""
module Readers

export axes_set
export axis_dict
export axis_entries
export axis_indices
export axis_length
export axis_vector
export axis_version_counter
export complete_path
export description
export empty_cache!
export get_matrix
export get_scalar
export get_vector
export has_axis
export has_matrix
export has_scalar
export has_vector
export is_leaf
export is_same_axis
export matrices_set
export matrix_metadata
export matrix_version_counter
export scalars_set
export vector_metadata
export vector_version_counter
export vectors_set

using ..Formats
using ..StorageTypes
using ConcurrentUtils
using NamedArrays
using SparseArrays
using TanayLabUtilities

import ..Formats
import ..Formats.CacheEntry
import ..Formats.CacheKey
import ..Formats.FormatReader  # For documentation.
import ..Operations
import ..Registry.compute_reduction

"""
    is_leaf(daf::DafReader)::Bool
    is_leaf(daf_type::Type{<:DafReader})::Bool

Return `true` if `daf` (or the `Daf` storage type `daf_type`) is a leaf `Daf` storage format that owns its
on-disk or in-memory state directly, rather than a wrapper (`ReadOnlyChain`, `WriteChain`, `ContractDaf`,
`DafView`, `DafReadOnlyWrapper`). Only leaf formats support `reorder_axes!`.
"""
Base.@nospecializeinfer function is_leaf(::DafReader)::Bool
    @nospecialize
    return false
end

Base.@nospecializeinfer function is_leaf(::Type{<:DafReader})::Bool
    @nospecialize
    return false
end

"""
    has_scalar(daf::DafReader, name::AbstractString)::Bool

Check whether a scalar property with some `name` exists in `daf`.

```jldoctest
has_scalar(example_cells_daf(), "organism")

# output

true
```

```jldoctest
has_scalar(example_metacells_daf(), "organism")

# output

false
```
"""
Base.@nospecializeinfer function has_scalar(@nospecialize(daf::DafReader), name::AbstractString)::Bool
    if Formats.is_reserved_scalar(name)
        return false
    end
    Formats.begin_data_read_lock(daf, "has_scalar of:", name)
    try
        result = Formats.format_has_scalar(daf, name)
        @debug "has_scalar daf: $(brief(daf)) name: $(name) result: $(result)" _group = :daf_gets
        return result
    finally
        Formats.end_data_read_lock(daf, "has_scalar of:", name)
    end
end

"""
    scalars_set(daf::DafReader)::Set{String}

The names of the scalar properties in `daf`.

!!! note

    There's no immutable set type in Julia for us to return. If you do modify the result set, bad things *will* happen.

```jldoctest
String.(scalars_set(example_cells_daf()))

# output

2-element Vector{String}:
 "organism"
 "reference"
```
"""
Base.@nospecializeinfer function scalars_set(@nospecialize(daf::DafReader))::Set{String}
    Formats.begin_data_read_lock(daf, "scalars_set")
    try
        # Formats.assert_valid_cache(daf)
        cached_names = Formats.get_scalars_set_through_cache(daf)::Set{String}
        result = if any(Formats.is_reserved_scalar, cached_names)
            filter(!Formats.is_reserved_scalar, cached_names)
        else
            cached_names
        end
        @debug "scalars_set daf: $(brief(daf)) result: $(brief(result))" _group = :daf_gets
        # Formats.assert_valid_cache(daf)
        return result
    finally
        Formats.end_data_read_lock(daf, "scalars_set")
    end
end

"""
    get_scalar(
        daf::DafReader,
        name::AbstractString;
        [default::Union{StorageScalar, Nothing, UndefInitializer} = undef]
    )::Maybe{StorageScalar}

Get the value of a scalar property with some `name` in `daf`.

If `default` is `undef` (the default), this first verifies the `name` scalar property exists in `daf`. Otherwise
`default` will be returned if the property does not exist.

```jldoctest
get_scalar(example_cells_daf(), "organism")

# output

"human"
```

```jldoctest
println(get_scalar(example_metacells_daf(), "organism"; default = nothing))

# output

nothing
```
"""
Base.@nospecializeinfer function get_scalar(
    @nospecialize(daf::DafReader),
    name::AbstractString;
    default::Union{StorageScalar, Nothing, UndefInitializer} = undef,
)::Maybe{StorageScalar}
    require_unreserved_scalar(daf, name)
    Formats.begin_data_read_lock(daf, "get_scalar of:", name)
    try
        # Formats.assert_valid_cache(daf)
        if default == undef
            require_scalar(daf, name)
        elseif !has_scalar(daf, name)
            @debug "get_scalar daf: $(brief(daf)) name: $(name) default result: $(brief(default))" _group = :daf_gets
            return default
        end

        result = Formats.get_scalar_through_cache(daf, name)
        @debug (
            "get_scalar daf: $(brief(daf)) name: $(name) " * "default: $(brief(default)) " * "result: $(brief(result))"
        ) _group = :daf_gets
        # Formats.assert_valid_cache(daf)
        return result
    finally
        Formats.end_data_read_lock(daf, "get_scalar of:", name)
    end
end

Base.@nospecializeinfer function require_scalar(@nospecialize(daf::DafReader), name::AbstractString)::Nothing
    if !Formats.format_has_scalar(daf, name)
        error(chomp("""
            missing scalar: $(name)
            in the daf data: $(daf.name)
            """))
    end
    return nothing
end

# Raise an error if the scalar `name` is reserved for the bases of a stored repository, which aren't data.
Base.@nospecializeinfer function require_unreserved_scalar(@nospecialize(daf::DafReader), name::AbstractString)::Nothing
    if Formats.is_reserved_scalar(name)
        error(chomp("""
            reserved scalar: $(name)
            for the bases of a stored repository (see get_base_daf_links)
            in the daf data: $(daf.name)
            """))
    end
    return nothing
end

# The record of the bases of a stored `daf` repository, as stored (see `get_base_daf_links`), or `nothing` if it has
# none. Repositories of earlier format versions hold it in the legacy scalar.
Base.@nospecializeinfer function stored_base_daf_links(@nospecialize(daf::DafReader))::Maybe{AbstractString}
    Formats.begin_data_read_lock(daf, "stored_base_daf_links")
    try
        for name in (Formats.BASE_DAF_LINKS_SCALAR, Formats.LEGACY_BASE_DAF_LINKS_SCALAR)
            if Formats.format_has_scalar(daf, name)
                record = Formats.get_scalar_through_cache(daf, name)
                if !(record isa AbstractString)
                    error(chomp("""
                        non-string scalar: $(name)
                        with the value: $(record)
                        in the daf data: $(daf.name)
                        """))
                end
                return record
            end
        end
        return nothing
    finally
        Formats.end_data_read_lock(daf, "stored_base_daf_links")
    end
end

"""
    has_axis(daf::DafReader, axis::AbstractString)::Bool

Check whether some `axis` exists in `daf`.

```jldoctest
has_axis(example_cells_daf(), "metacell")

# output

false
```

```jldoctest
has_axis(example_metacells_daf(), "metacell")

# output

true
```
"""
Base.@nospecializeinfer function has_axis(@nospecialize(daf::DafReader), axis::AbstractString)::Bool
    Formats.begin_data_read_lock(daf, "has_axis of:", axis)
    try
        result = Formats.format_has_axis(daf, axis; for_change = false)
        @debug "has_axis daf: $(brief(daf)) axis: $(axis) result: $(result)" _group = :daf_gets
        return result
    finally
        Formats.end_data_read_lock(daf, "has_axis of:", axis)
    end
end

"""
    axis_version_counter(daf::DafReader, axis::AbstractString)::UInt32

Return the version number of the axis. This increases every time the axis entries may have changed (e.g. when
[`delete_axis!`](@ref DataAxesFormats.Writers.delete_axis!) is called). It may increase by more than one at a time. It
is used by interfaces to other programming languages to safely cache per-axis data.

!!! note

    This is purely in-memory per-instance, and **not** a global persistent version counter. That is, the version counter
    starts at zero even if opening a persistent disk `daf` data set.

```jldoctest
metacells = example_metacells_daf()
previous_version_counter = axis_version_counter(metacells, "type")
delete_axis!(metacells, "type")
add_axis!(metacells, "type", ["Foo", "Bar", "Baz"])
println(axis_version_counter(metacells, "type") > previous_version_counter)

# output

true
```
"""
Base.@nospecializeinfer function axis_version_counter(@nospecialize(daf::DafReader), axis::AbstractString)::UInt32
    return Formats.format_get_version_counter(daf, Formats.axis_vector_cache_key(axis))
end

"""
    axes_set(daf::DafReader)::Set{String}

The names of the axes of `daf`.

!!! note

    There's no immutable set type in Julia for us to return. If you do modify the result set, bad things *will* happen.

```jldoctest
sort!(String.(axes_set(example_cells_daf())))

# output

4-element Vector{String}:
 "cell"
 "donor"
 "experiment"
 "gene"
```
"""
Base.@nospecializeinfer function axes_set(@nospecialize(daf::DafReader))::Set{String}
    Formats.begin_data_read_lock(daf, "axes_set")
    try
        # Formats.assert_valid_cache(daf)
        result = Formats.get_axes_set_through_cache(daf)::Set{String}
        @debug "axes_set daf: $(brief(daf)) result: $(brief(result))" _group = :daf_gets
        # Formats.assert_valid_cache(daf)
        return result
    finally
        Formats.end_data_read_lock(daf, "axes_set")
    end
end

"""
    axis_vector(
        daf::DafReader,
        axis::AbstractString;
        [default::Union{Nothing, UndefInitializer} = undef]
    )::Maybe{AbstractVector{<:AbstractString}}

The array of unique names of the entries of some `axis` of `daf`. This is similar to doing [`get_vector`](@ref) for the
special `name` property, except that it returns a simple vector (array) of strings instead of a `NamedVector`.

If `default` is `undef` (the default), this verifies the `axis` exists in `daf`. Otherwise, the `default` is `nothing`,
which is returned if the `axis` does not exist.

```jldoctest
String.(axis_vector(example_metacells_daf(), "type"))

# output

4-element Vector{String}:
 "memory-B"
 "MEBEMP-E"
 "MEBEMP-L"
 "MPP"
```
"""
Base.@nospecializeinfer function axis_vector(
    @nospecialize(daf::DafReader),
    axis::AbstractString;
    default::Union{Nothing, UndefInitializer} = undef,
)::Maybe{AbstractVector{<:AbstractString}}
    Formats.begin_data_read_lock(daf, "axis_vector of:", axis)
    try
        # Formats.assert_valid_cache(daf)
        result_prefix = ""
        if !Formats.format_has_axis(daf, axis; for_change = false)
            if default === nothing
                @debug "axis_vector daf: $(brief(daf)) axis: $(axis) default: nothing result: nothing" _group =
                    :daf_gets
                return nothing
            else
                result_prefix = "default "
                @assert default == undef
                require_axis(daf, "for: axis_vector", axis)
            end
        end

        result = Formats.get_axis_vector_through_cache(daf, axis)
        @debug (
            "axis_vector daf: $(brief(daf)) axis: $(axis) default: $(brief(default)) " *
            "$(result_prefix)result: $(brief(result))"
        ) _group = :daf_gets
        # Formats.assert_valid_cache(daf)
        return result
    finally
        Formats.end_data_read_lock(daf, "axis_vector of:", axis)
    end
end

"""
    axis_dict(daf::DafReader, axis::AbstractString)::AbstractDict{<:AbstractString, UInt32}

Return a dictionary converting axis entry names to their integer index. The indices are `UInt32`, whatever the axis
length.

```jldoctest
axis_dict(example_metacells_daf(), "type")

# output

OrderedCollections.OrderedDict{String, UInt32} with 4 entries:
  "memory-B" => 0x00000001
  "MEBEMP-E" => 0x00000002
  "MEBEMP-L" => 0x00000003
  "MPP"      => 0x00000004
```
"""
Base.@nospecializeinfer function axis_dict(
    @nospecialize(daf::DafReader),
    axis::AbstractString,
)::AbstractDict{<:AbstractString, UInt32}
    Formats.begin_data_read_lock(daf, "axis_dict of:", axis)
    try
        # Formats.assert_valid_cache(daf)
        require_axis(daf, "for: axis_dict", axis)
        result = Formats.get_axis_dict_through_cache(daf, axis)
        @debug "axis_dict daf: $(brief(daf)) result: $(brief(result))" _group = :daf_gets
        # Formats.assert_valid_cache(daf)
        return result
    finally
        Formats.end_data_read_lock(daf, "axis_dict of:", axis)
    end
end

"""
    axis_indices(
        daf::DafReader,
        axis::AbstractString,
        entries::AbstractVector{<:AbstractString};
        allow_empty::Bool = false,
        allow_missing::Bool = false,
    )::Vector{UInt32}

Return a vector of the indices of the `entries` in the `axis`. If `allow_empty`, the empty string is converted to a zero
index. If `allow_missing`, any non-empty strings that do not exist are likewise converted to a zero index. Otherwise,
all `entries` must exist in the `axis`. The indices are `UInt32`, whatever the axis length.

```jldoctest
axis_indices(example_metacells_daf(), "type", ["MPP", ""]; allow_empty = true)

# output

2-element Vector{UInt32}:
 0x00000004
 0x00000000
```
"""
Base.@nospecializeinfer function axis_indices(
    @nospecialize(daf::DafReader),
    axis::AbstractString,
    entries::AbstractVector{<:AbstractString};
    allow_empty::Bool = false,
    allow_missing::Bool = false,
)::Vector{UInt32}
    result = indices_of_entries(daf, axis, axis_dict(daf, axis), entries; allow_empty, allow_missing)
    @debug "axis_indices daf: $(brief(daf)) allow_empty: $(allow_empty) result: $(brief(result))" _group = :daf_gets
    return result
end

# The index of each of the `entries` of the `axis` in its `dictionary`.
Base.@nospecializeinfer function indices_of_entries(
    @nospecialize(daf::DafReader),
    axis::AbstractString,
    dictionary::AbstractDict{<:AbstractString, T},
    entries::AbstractVector{<:AbstractString};
    allow_empty::Bool,
    allow_missing::Bool,
)::Vector{T} where {T <: Integer}
    return T[get_axis_entry(daf, axis, dictionary, entry; allow_empty, allow_missing) for entry in entries]
end

@inline Base.@nospecializeinfer function get_axis_entry(
    @nospecialize(daf::DafReader),
    axis::AbstractString,
    dict::AbstractDict{<:AbstractString, <:Integer},
    entry::AbstractString;
    allow_empty::Bool,
    allow_missing::Bool,
)::Integer
    value = get(dict, entry, nothing)
    if value === nothing
        if (isempty(entry) && allow_empty) || (!isempty(entry) && allow_missing)
            value = zero(valtype(dict))
        else
            error(chomp("""
                        missing entry: $(entry)
                        for the axis: $(axis)
                        in the daf data: $(daf.name)
                        """))
        end
    end
    return value
end

"""
    axis_entries(
        daf::DafReader,
        axis::AbstractString,
        indices::Maybe{AbstractVector{<:Integer}} = nothing;
        allow_empty::Bool = false,
    )::AbstractVector{<:AbstractString}

Return a vector of the names of the entries with `indices` in the `axis`. If `allow_empty`, the zero (or negative) index
is converted to the empty string. Otherwise, all `indices` must be valid. If `indices` are no specified, returns the
vector of entry names. That is, `axis_entries(daf, axis)` is the same as `axis_vector(daf, axis)`.

```jldoctest
axis_entries(example_metacells_daf(), "type", [3, 0]; allow_empty = true)

# output

2-element Vector{AbstractString}:
 "MEBEMP-L"
 ""
```
"""
Base.@nospecializeinfer function axis_entries(
    @nospecialize(daf::DafReader),
    axis::AbstractString,
    indices::Maybe{AbstractVector{<:Integer}} = nothing;
    allow_empty::Bool = false,
)::AbstractVector{<:AbstractString}
    entries = axis_vector(daf, axis)

    if indices === nothing
        result = entries

    elseif allow_empty
        result = AbstractString[index <= 0 ? "" : entries[index] for index in indices]

    else
        result = entries[indices]
    end

    @debug "axis_entries daf: $(brief(daf)) allow_empty: $(allow_empty) result: $(brief(result))" _group = :daf_gets
    return result
end

"""
    axis_length(daf::DafReader, axis::AbstractString)::Int64

The number of entries along the `axis` in `daf`.

This first verifies the `axis` exists in `daf`.

```jldoctest
axis_length(example_metacells_daf(), "type")

# output

4
```
"""
Base.@nospecializeinfer function axis_length(@nospecialize(daf::DafReader), axis::AbstractString)::Int64
    Formats.begin_data_read_lock(daf, "axis_length of:", axis)
    try
        # Formats.assert_valid_cache(daf)
        require_axis(daf, "for: axis_length", axis)
        result = Formats.format_axis_length(daf, axis)
        @debug "axis_length daf: $(brief(daf)) axis: $(axis) result: $(result)" _group = :daf_gets
        # Formats.assert_valid_cache(daf)
        return result
    finally
        Formats.end_data_read_lock(daf, "axis_length of:", axis)
    end
end

"""
    is_same_axis(;
        first_daf::DafReader,
        second_daf::DafReader,
        first_axis::AbstractString,
        [second_axis::AbstractString = first_axis],
    )::Bool

Whether the `first_axis` of the `first_daf` has the same entries, in the same order, as the `second_axis` of the
`second_daf`.

This first verifies both axes exist.

```jldoctest
is_same_axis(; first_daf = example_metacells_daf(), second_daf = example_metacells_daf(), first_axis = "type")

# output

true
```
"""
Base.@nospecializeinfer function is_same_axis(;
    @nospecialize(first_daf::DafReader),
    @nospecialize(second_daf::DafReader),
    first_axis::AbstractString,
    second_axis::AbstractString = first_axis,
)::Bool
    if axis_length(first_daf, first_axis) != axis_length(second_daf, second_axis)
        result = false
    else
        result = is_equal_array(axis_vector(first_daf, first_axis), axis_vector(second_daf, second_axis))
    end
    @debug (
        "is_same_axis first_daf: $(brief(first_daf)) second_daf: $(brief(second_daf)) " *
        "first_axis: $(first_axis) second_axis: $(second_axis) result: $(result)"
    ) _group = :daf_gets
    return result
end

Base.@nospecializeinfer function require_axis(
    @nospecialize(daf::DafReader),
    what_for::AbstractString,
    axis::AbstractString;
    for_change::Bool = false,
)::Nothing
    if !Formats.format_has_axis(daf, axis; for_change)
        error(chomp("""
            missing axis: $(axis)
            $(what_for)
            of the daf data: $(daf.name)
            """))
    end
    return nothing
end

"""
    has_vector(daf::DafReader, axis::AbstractString, name::AbstractString)::Bool

Check whether a vector property with some `name` exists for the `axis` in `daf`. This is always true for the special
`name` property.

This first verifies the `axis` exists in `daf`.

```jldoctest
has_vector(example_cells_daf(), "cell", "type")

# output

false
```

```jldoctest
has_vector(example_metacells_daf(), "metacell", "type")

# output

true
```
"""
Base.@nospecializeinfer function has_vector(
    @nospecialize(daf::DafReader),
    axis::AbstractString,
    name::AbstractString,
)::Bool
    Formats.begin_data_read_lock(daf, "has_vector of:", name, "of:", axis)
    try
        # Formats.assert_valid_cache(daf)
        require_axis(daf, "for has_vector: $(name)", axis)
        result = name == "name" || name == "index" || Formats.format_has_vector(daf, axis, name)
        @debug "has_vector daf: $(brief(daf)) axis: $(axis) name: $(name) result: $(result)" _group = :daf_gets
        # Formats.assert_valid_cache(daf)
        return result
    finally
        Formats.end_data_read_lock(daf, "has_vector of:", name, "of:", axis)
    end
end

"""
    vector_version_counter(daf::DafReader, axis::AbstractString, name::AbstractString)::UInt32

Return the version number of the vector. This increases every time the vector may have changed (e.g. when
[`set_vector!`](@ref DataAxesFormats.Writers.set_vector!),
[`empty_dense_vector!`](@ref DataAxesFormats.Writers.empty_dense_vector!) or
[`empty_sparse_vector!`](@ref DataAxesFormats.Writers.empty_sparse_vector!) are called). It may increase by more than
one at a time. It is used by interfaces to safely cache per-vector data.

!!! note

    This is purely in-memory per-instance, and **not** a global persistent version counter. That is, the version counter
    starts at zero even if opening a persistent disk `daf` data set.

```jldoctest
metacells = example_metacells_daf()
previous_version_counter = vector_version_counter(metacells, "type", "color")
set_vector!(metacells, "type", "color", string.(collect(1:4)); overwrite = true)
println(vector_version_counter(metacells, "type", "color") > previous_version_counter)

# output

true
```
"""
Base.@nospecializeinfer function vector_version_counter(
    @nospecialize(daf::DafReader),
    axis::AbstractString,
    name::AbstractString,
)::UInt32
    result = Formats.format_get_version_counter(daf, Formats.vector_cache_key(axis, name))
    @debug "vector_version_counter daf: $(brief(daf)) axis: $(axis) name: $(name) result: $(result)" _group = :daf_gets
    return result
end

"""
    vectors_set(daf::DafReader, axis::AbstractString)::Set{String}

The names of the vector properties for the `axis` in `daf`, **not** including the special `name` property.

This first verifies the `axis` exists in `daf`.

!!! note

    There's no immutable set type in Julia for us to return. If you do modify the result set, bad things *will* happen.

```jldoctest
sort!(String.(vectors_set(example_cells_daf(), "cell")))

# output

2-element Vector{String}:
 "donor"
 "experiment"
```
"""
Base.@nospecializeinfer function vectors_set(@nospecialize(daf::DafReader), axis::AbstractString)::Set{String}
    Formats.begin_data_read_lock(daf, "vectors_set of:", axis)
    try
        # Formats.assert_valid_cache(daf)
        require_axis(daf, "for: vectors_set", axis)
        result = Formats.get_vectors_set_through_cache(daf, axis)::Set{String}
        @debug "vectors_set daf: $(brief(daf)) axis: $(axis) result: $(brief(result))" _group = :daf_gets
        # Formats.assert_valid_cache(daf)
        return result
    finally
        Formats.end_data_read_lock(daf, "vectors_set of:", axis)
    end
end

"""
    get_vector(
        daf::DafReader,
        axis::AbstractString,
        name::AbstractString;
        [default::Union{StorageScalar, StorageVector, Nothing, UndefInitializer} = undef]
    )::Maybe{NamedVector}

Get the vector property with some `name` for some `axis` in `daf`. The names of the result are the names of the vector
entries (same as returned by [`axis_vector`](@ref)). The special property `name` returns an array whose values are also
the (read-only) names of the entries of the axis. The special property `index` returns the (`UInt32`) indices of the
entries of the axis, `1` to its length.

This first verifies the `axis` exists in `daf`. If `default` is `undef` (the default), this first verifies the `name`
vector exists in `daf`. Otherwise, if `default` is `nothing`, it will be returned. If it is a [`StorageVector`](@ref),
it has to be of the same size as the `axis`, and is returned. If it is a zero [`StorageScalar`](@ref), a new sparse
vector of zeros of the correct size is returned. Otherwise, a new `Vector` is created of the correct size containing the
`default`, and is returned.

```jldoctest
get_vector(example_metacells_daf(), "type", "color")

# output

4-element Named SparseArrays.ReadOnly{String, 1, Vector{String}}
type     \u2502
\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u253c\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500
memory-B \u2502 "steelblue"
MEBEMP-E \u2502   "#eebb6e"
MEBEMP-L \u2502      "plum"
MPP      \u2502      "gold"
```
"""
Base.@nospecializeinfer function get_vector(
    @nospecialize(daf::DafReader),
    axis::AbstractString,
    name::AbstractString;
    default::Union{StorageScalar, StorageVector, Nothing, UndefInitializer} = undef,
)::Maybe{NamedArray}
    Formats.begin_data_read_lock(daf, "get_vector of:", name, "of:", axis)
    try
        # Formats.assert_valid_cache(daf)
        require_axis(daf, "for the vector: $(name)", axis)

        if default isa StorageVector
            require_axis_length(daf, length(default), "default for the vector: $(name)", axis)
            if default isa NamedVector
                require_axis_names(daf, axis, "entry names of the: default", default.dicts[1])
            end
        end

        if name == "name" || name == "index"
            values = Formats.get_axis_vector_through_cache(daf, axis)
            if name == "index"
                n_entries = length(values)::Int
                @assert n_entries <= typemax(UInt32)
                values = UnitRange{UInt32}(1, n_entries)
            end
            vector = Formats.as_named_vector(daf, axis, values)
            @debug (
                "get_vector daf: $(brief(daf)) axis: $(axis) name: $(name) default: $(brief(default)) " *
                "result: $(brief(vector))"
            ) _group = :daf_gets
            # Formats.assert_valid_cache(daf)
            return vector
        end

        if Formats.format_has_vector(daf, axis, name)
            result_prefix = ""
            vector = Formats.get_vector_through_cache(daf, axis, name)
        else
            result_prefix = "default "
            if default === nothing
                vector = nothing
            elseif default == undef
                require_vector(daf, axis, name)
                @assert false
            elseif default isa StorageVector
                vector = default
            elseif default == 0
                vector = spzeros(typeof(default), Formats.format_axis_length(daf, axis))
            else
                @assert default isa StorageScalar
                vector = fill(default, Formats.format_axis_length(daf, axis))
            end
        end

        if vector !== nothing
            vector = Formats.read_only_array(vector::AbstractVector)
            vector = Formats.as_named_vector(daf, axis, vector)
        end

        @debug (
            "get_vector daf: $(brief(daf)) axis: $(axis) name: $(name) default: $(brief(default)) " *
            "$(result_prefix)result: $(brief(vector))"
        ) _group = :daf_gets
        # Formats.assert_valid_cache(daf)
        return vector
    finally
        Formats.end_data_read_lock(daf, "get_vector of:", name, "of:", axis)
    end
end

Base.@nospecializeinfer function require_vector(
    @nospecialize(daf::DafReader),
    axis::AbstractString,
    name::AbstractString,
)::Nothing
    if !Formats.format_has_vector(daf, axis, name)
        error(chomp("""
                    missing vector: $(name)
                    for the axis: $(axis)
                    in the daf data: $(daf.name)
                    """))
    end
    return nothing
end

"""
    vector_metadata(daf::DafReader, axis::AbstractString, name::AbstractString)::PropertyMetadata

Get the [`PropertyMetadata`](@ref) of the vector property with some `name` for some `axis` in `daf`, without reading its
data. The special property `name` is a dense `String` vector. The special property `index` is a dense `UInt32` vector.

This first verifies the `axis` exists in `daf`, and that the `name` vector exists for it.

```jldoctest
vector_metadata(example_cells_daf(), "gene", "is_lateral")

# output

PropertyMetadata(Bool, false, nothing, nothing, false)
```
"""
Base.@nospecializeinfer function vector_metadata(
    @nospecialize(daf::DafReader),
    axis::AbstractString,
    name::AbstractString,
)::PropertyMetadata
    Formats.begin_data_read_lock(daf, "vector_metadata of:", name, "of:", axis)
    try
        require_axis(daf, "for the vector: $(name)", axis)
        if name == "name"
            result = PropertyMetadata(String, false, nothing, nothing, false)
        elseif name == "index"
            result = PropertyMetadata(UInt32, false, nothing, nothing, false)
        else
            require_vector(daf, axis, name)
            result = Formats.format_vector_metadata(daf, axis, name)
        end
        @debug "vector_metadata daf: $(brief(daf)) axis: $(axis) name: $(name) result: $(brief(result))" _group =
            :daf_gets
        return result
    finally
        Formats.end_data_read_lock(daf, "vector_metadata of:", name, "of:", axis)
    end
end

"""
    has_matrix(
        daf::DafReader,
        rows_axis::AbstractString,
        columns_axis::AbstractString,
        name::AbstractString;
        [relayout::Bool = true]
    )::Bool

Check whether a matrix property with some `name` exists for the `rows_axis` and the `columns_axis` in `daf`. Since this
is Julia, this means a column-major matrix. A daf may contain two copies of the same data, in which case it would report
the matrix under both axis orders.

If `relayout` (the default), this will also check whether the data exists in the other layout (that is, with flipped
axes).

This first verifies the `rows_axis` and `columns_axis` exists in `daf`.

```jldoctest
has_matrix(example_cells_daf(), "gene", "cell", "UMIs")

# output

true
```
"""
Base.@nospecializeinfer function has_matrix(
    @nospecialize(daf::DafReader),
    rows_axis::AbstractString,
    columns_axis::AbstractString,
    name::AbstractString;
    relayout::Bool = true,
)::Bool
    relayout = relayout && rows_axis != columns_axis
    Formats.begin_data_read_lock(daf, "has_matrix of:", name, "of:", rows_axis, "and:", columns_axis)
    try
        require_axis(daf, "for the rows of the matrix: $(name)", rows_axis)
        require_axis(daf, "for the columns of the matrix: $(name)", columns_axis)

        result =
            Formats.format_has_matrix(daf, rows_axis, columns_axis, name) ||
            (relayout && Formats.format_has_matrix(daf, columns_axis, rows_axis, name))
        @debug (
            "has_matrix daf: $(brief(daf)) rows_axis: $(rows_axis) columns_axis: $(columns_axis) name: $(name) " *
            "relayout: $(relayout) result: $(brief(result))"
        ) _group = :daf_gets
        return result
    finally
        Formats.end_data_read_lock(daf, "has_matrix of:", name, "of:", rows_axis, "and:", columns_axis)
    end
end

"""
    matrices_set(
        daf::DafReader,
        rows_axis::AbstractString,
        columns_axis::AbstractString;
        [relayout::Bool = true]
    )::Set{String}

The names of the matrix properties for the `rows_axis` and `columns_axis` in `daf`.

If `tensors`, this will condense the list of tensor matrices (`<`_tensor_axis_entry_`>_name`) into a single entry called
`/<`_tensor_axis_name_`>/_matrix`. This makes the reasonable assumption that names do not contain the `/` character
(which wouldn't work in files and H5DF storage formats, anyway).

If `relayout` (default), then this will include the names of matrices that exist in the other layout (that is, with
flipped axes). Otherwise this lists exactly the matrices stored in this layout, which is exactly the set
[`get_matrix`](@ref) will give when asked the same way.

This first verifies the `rows_axis` and `columns_axis` exist in `daf`.

!!! note

    There's no immutable set type in Julia for us to return. If you do modify the result set, bad things *will* happen.

```jldoctest
String.(matrices_set(example_cells_daf(), "gene", "cell"))

# output

1-element Vector{String}:
 "UMIs"
```
"""
Base.@nospecializeinfer function matrices_set(
    @nospecialize(daf::DafReader),
    rows_axis::AbstractString,
    columns_axis::AbstractString;
    tensors::Bool = true,
    relayout::Bool = true,
)::Set{String}
    relayout = relayout && rows_axis != columns_axis
    Formats.begin_data_read_lock(daf, "matrices_set of:", rows_axis, "and:", columns_axis)
    try
        # Formats.assert_valid_cache(daf)

        require_axis(daf, "for the rows of: matrices_set", rows_axis)
        require_axis(daf, "for the columns of: matrices_set", columns_axis)

        if !relayout
            names = Formats.get_matrices_set_through_cache(daf, rows_axis, columns_axis)::Set{String}
        else
            names = Formats.get_relayout_matrices_set_through_cache(daf, rows_axis, columns_axis)::Set{String}
        end

        if tensors
            matrices_per_tensor_per_axes_per_axis =
                Dict{String, Dict{Tuple{String, String}, Dict{String, Set{String}}}}()
            all_tensor_matrices = Set{String}()
            collect_tensors(daf, rows_axis, columns_axis; matrices_per_tensor_per_axes_per_axis, all_tensor_matrices)
            names = Set{String}(names)
            filter!(names) do name
                return !(name in all_tensor_matrices)
            end
            for (tensor, matrices_per_tensor) in matrices_per_tensor_per_axes_per_axis
                matrices = get(matrices_per_tensor, (rows_axis, columns_axis), nothing)
                if matrices !== nothing
                    for matrix in keys(matrices)
                        push!(names, "/$(tensor)/_$(matrix)")
                    end
                end
            end
        end

        @debug (
            "matrices_set daf: $(brief(daf)) rows_axis: $(rows_axis) columns_axis: $(columns_axis) " *
            "relayout: $(relayout) result: $(brief(names))"
        ) _group = :daf_gets
        # Formats.assert_valid_cache(daf)
        return names
    finally
        Formats.end_data_read_lock(daf, "matrices_set of:", rows_axis, "and:", columns_axis)
    end
end

Base.@nospecializeinfer function require_matrix(
    @nospecialize(daf::DafReader),
    rows_axis::AbstractString,
    columns_axis::AbstractString,
    name::AbstractString;
    relayout::Bool,
)::Nothing
    @assert Formats.has_data_read_lock(daf)
    if !has_matrix(daf, rows_axis, columns_axis, name; relayout)
        if relayout
            extra = "\n(and the other way around)"
        else
            extra = ""
        end
        error(chomp("""
              missing matrix: $(name)
              for the rows axis: $(rows_axis)
              and the columns axis: $(columns_axis)$(extra)
              in the daf data: $(daf.name)
              """))
    end
    return nothing
end

"""
    matrix_metadata(
        daf::DafReader,
        rows_axis::AbstractString,
        columns_axis::AbstractString,
        name::AbstractString,
    )::PropertyMetadata

Get the [`PropertyMetadata`](@ref) of the matrix property with some `name` for some `rows_axis` and `columns_axis` in
`daf`, without reading its data. This only looks at the matrix stored in this layout. To accept either layout, first
check which one exists using [`has_matrix`](@ref) with `relayout = false`.

This first verifies the `rows_axis` and `columns_axis` exist in `daf`, and that the `name` matrix exists for them.

```jldoctest
matrix_metadata(example_cells_daf(), "cell", "gene", "UMIs")

# output

PropertyMetadata(UInt8, false, nothing, nothing, false)
```
"""
Base.@nospecializeinfer function matrix_metadata(
    @nospecialize(daf::DafReader),
    rows_axis::AbstractString,
    columns_axis::AbstractString,
    name::AbstractString,
)::PropertyMetadata
    Formats.begin_data_read_lock(daf, "matrix_metadata of:", name, "of:", rows_axis, "and:", columns_axis)
    try
        require_axis(daf, "for the rows of the matrix: $(name)", rows_axis)
        require_axis(daf, "for the columns of the matrix: $(name)", columns_axis)
        require_matrix(daf, rows_axis, columns_axis, name; relayout = false)
        result = Formats.format_matrix_metadata(daf, rows_axis, columns_axis, name)
        @debug (
            "matrix_metadata daf: $(brief(daf)) rows_axis: $(rows_axis) columns_axis: $(columns_axis) " *
            "name: $(name) result: $(brief(result))"
        ) _group = :daf_gets
        return result
    finally
        Formats.end_data_read_lock(daf, "matrix_metadata of:", name, "of:", rows_axis, "and:", columns_axis)
    end
end

"""
    get_matrix(
        daf::DafReader,
        rows_axis::AbstractString,
        columns_axis::AbstractString,
        name::AbstractString;
        [default::Union{StorageScalarBase, StorageMatrix, Nothing, UndefInitializer} = undef,
        relayout::Bool = true]
    )::Maybe{NamedMatrix}

Get the column-major matrix property with some `name` for some `rows_axis` and `columns_axis` in `daf`. The names of the
result axes are the names of the relevant axes entries (same as returned by [`axis_vector`](@ref)).

If `relayout` (the default), then if the matrix is only stored in the other memory layout (that is, with flipped axes),
then automatically call `relayout!` to compute the result, and cache it as [`MemoryData`](@ref CacheGroup). This may
lock up very large amounts of memory; you can call [`empty_cache!`](@ref) to release it. Otherwise, only the stored
layout will do, even if such a transposed copy is already in the cache, so that the result does not depend on what was
read earlier.

This first verifies the `rows_axis` and `columns_axis` exist in `daf`. If `default` is `undef` (the default), this first
verifies the `name` matrix exists in `daf`. Otherwise, if `default` is `nothing`, it is returned. If `default` is a
`StorageMatrix`, it has to be of the same size as the `rows_axis` and `columns_axis`, and is returned. If it is a zero
scalar, a new sparse matrix of zeros of the correct size is returned. Otherwise, a new `Matrix` is created of the
correct size containing the `default`, and is returned.

```jldoctest
get_matrix(example_metacells_daf(), "gene", "metacell", "fraction")

# output

683\u00d77 Named SparseArrays.ReadOnly{Float32, 2, Matrix{Float32}}
gene \u2572 metacell \u2502    M1671.28     M2357.20  \u2026      M756.63      M412.08
\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u253c\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500\u2500
RPL22           \u2502  0.00447666    0.0041286  \u2026   0.00434327   0.00373581
PARK7           \u2502  8.52301f-5  0.000154199     0.000108019   6.50531f-5
ENO1            \u2502 0.000464448  0.000482609     0.000248241   4.22228f-5
PRDM2           \u2502    2.053f-5   2.85439f-5      2.46575f-5  0.000151486
HP1BP3          \u2502 0.000107137  0.000110915       8.9043f-5   0.00012099
CDC42           \u2502 0.000153017  0.000207847     0.000152447  0.000176377
HNRNPR          \u2502 0.000122974    6.7171f-5      7.09771f-5    6.7083f-5
RPL11           \u2502    0.010306    0.0110606       0.0109086    0.0124251
\u22ee                           \u22ee            \u22ee  \u22f1            \u22ee            \u22ee
NRIP1           \u2502 0.000155974  0.000361428     0.000197766   2.79487f-5
ATP5PF          \u2502  8.62855f-5  0.000125912     0.000121949   8.22312f-5
CCT8            \u2502 0.000104152   7.55233f-5      0.00011572   4.13243f-5
SOD1            \u2502 0.000177344  0.000147838     0.000104723  0.000103708
SON             \u2502 0.000280491  0.000262015     0.000170829   0.00032361
ATP5PO          \u2502 0.000134007  0.000123143      0.00018833   9.73498f-5
TTC3            \u2502 0.000111978   0.00011131     0.000100166  0.000122469
HMGN1           \u2502 0.000345676  0.000287754  \u2026  0.000264526  0.000160654
```
"""
Base.@nospecializeinfer function get_matrix(
    @nospecialize(daf::DafReader),
    rows_axis::AbstractString,
    columns_axis::AbstractString,
    name::AbstractString;
    default::Union{StorageScalarBase, StorageMatrix, Nothing, UndefInitializer} = undef,
    relayout::Bool = true,
)::Maybe{NamedArray}
    relayout = relayout && rows_axis != columns_axis
    Formats.begin_data_read_lock(daf, "get_matrix of:", name, "of:", rows_axis, "and:", columns_axis)
    try
        # Formats.assert_valid_cache(daf)

        require_axis(daf, "for the rows of the matrix: $(name)", rows_axis)
        require_axis(daf, "for the columns of the matrix: $(name)", columns_axis)

        if default isa StorageMatrix
            require_column_major(default)
            require_axis_length(daf, size(default, Rows), "rows of the default for the matrix: $(name)", rows_axis)
            require_axis_length(
                daf,
                size(default, Columns),
                "columns of the default for the matrix: $(name)",
                columns_axis,
            )
            if default isa NamedMatrix
                require_axis_names(daf, rows_axis, "row names of the: default", default.dicts[1])
                require_axis_names(daf, columns_axis, "column names of the: default", default.dicts[2])
            end
        end

        # With `relayout`, a transposed copy already in the cache is as good as the stored layout. Without it, only the
        # stored layout will do, so that the answer does not depend on what was read through this `daf` earlier.
        if relayout
            has_matrix_in_layout = Formats.format_has_cached_matrix(daf, rows_axis, columns_axis, name)
        else
            has_matrix_in_layout = Formats.format_has_matrix(daf, rows_axis, columns_axis, name)
        end

        if has_matrix_in_layout
            result_prefix = ""
            matrix = Formats.get_matrix_through_cache(daf, rows_axis, columns_axis, name)
            assert_valid_matrix(daf, rows_axis, columns_axis, name, matrix)
        else
            if relayout && Formats.format_has_cached_matrix(daf, columns_axis, rows_axis, name)
                result_prefix = "relayout "
                matrix = Formats.get_relayout_matrix_through_cache(daf, rows_axis, columns_axis, name)
                assert_valid_matrix(daf, rows_axis, columns_axis, name, matrix)
            else
                result_prefix = "default "
                if default === nothing
                    matrix = nothing
                elseif default == undef
                    require_matrix(daf, rows_axis, columns_axis, name; relayout)
                    @assert false
                elseif default isa StorageMatrix
                    matrix = default
                elseif default == 0
                    matrix = spzeros(
                        typeof(default),
                        Formats.format_axis_length(daf, rows_axis),
                        Formats.format_axis_length(daf, columns_axis),
                    )
                else
                    @assert default isa StorageScalar
                    matrix = fill(
                        default,
                        Formats.format_axis_length(daf, rows_axis),
                        Formats.format_axis_length(daf, columns_axis),
                    )
                end
            end
        end

        if matrix !== nothing
            matrix = Formats.read_only_array(matrix)
            matrix = Formats.as_named_matrix(daf, rows_axis, columns_axis, matrix)
        end

        @debug (
            "get_matrix daf: $(brief(daf)) rows_axis: $(rows_axis) columns_axis: $(columns_axis) name: $(name) " *
            "default: $(brief(default)) $(result_prefix)result: $(brief(matrix))"
        ) _group = :daf_gets
        # # Formats.assert_valid_cache(daf)
        return matrix
    finally
        Formats.end_data_read_lock(daf, "get_matrix of:", name, "of:", rows_axis, "and:", columns_axis)
    end
end

Base.@nospecializeinfer function assert_valid_matrix(
    @nospecialize(daf::DafReader),
    rows_axis::AbstractString,
    columns_axis::AbstractString,
    name::AbstractString,
    matrix::AbstractMatrix,
)::Nothing
    @assert size(matrix, 1) == Formats.format_axis_length(daf, rows_axis) """
        format_get_matrix: $(name)
        for the daf format: $(nameof(typeof(daf)))
        returned matrix rows: $(size(matrix, 1))
        instead of axis: $(rows_axis)
        length: $(axis_length(daf, rows_axis))
        in the daf data: $(daf.name)
        """

    @assert size(matrix, 2) == Formats.format_axis_length(daf, columns_axis) """
        format_get_matrix: $(name)
        for the daf format: $(nameof(typeof(daf)))
        returned matrix columns: $(size(matrix, 2))
        instead of axis: $(columns_axis)
        length: $(axis_length(daf, columns_axis))
        in the daf data: $(daf.name)
        """

    @assert major_axis(matrix) == 2 """
                                  format_get_matrix for daf format: $(nameof(typeof(daf)))
                                  returned non column-major matrix: $(brief(matrix))
                                  """

    return nothing
end

"""
    matrix_version_counter(
        daf::DafReader,
        rows_axis::AbstractString,
        columns_axis::AbstractString,
        name::AbstractString
    )::UInt32

Return the version number of the matrix. The order of the axes does not matter. This increases every time the matrix
may have changed (e.g. when [`set_matrix!`](@ref DataAxesFormats.Writers.set_matrix!),
[`empty_dense_matrix!`](@ref DataAxesFormats.Writers.empty_dense_matrix!) or
[`empty_sparse_matrix!`](@ref DataAxesFormats.Writers.empty_sparse_matrix!) are called). It may increase by more than
one at a time. It is used by interfaces to other programming languages to safely cache per-matrix data.

!!! note

    This is purely in-memory per-instance, and **not** a global persistent version counter. That is, the version counter
    starts at zero even if opening a persistent disk `daf` data set.

```jldoctest
metacells = example_metacells_daf()
previous_version_counter = matrix_version_counter(metacells, "gene", "metacell", "fraction")
set_matrix!(metacells, "gene", "metacell", "fraction", rand(Float32, 683, 7); overwrite = true)
println(matrix_version_counter(metacells, "metacell", "gene", "fraction") > previous_version_counter)

# output

true
```
"""
Base.@nospecializeinfer function matrix_version_counter(
    @nospecialize(daf::DafReader),
    rows_axis::AbstractString,
    columns_axis::AbstractString,
    name::AbstractString,
)::UInt32
    # Each layout has its own cache key, and a change to either layout increases the sum.
    result =
        Formats.format_get_version_counter(daf, Formats.matrix_cache_key(rows_axis, columns_axis, name)) +
        Formats.format_get_version_counter(daf, Formats.matrix_cache_key(columns_axis, rows_axis, name))
    @debug (
        "matrix_version_counter daf: $(brief(daf)) rows_axis: $(rows_axis) columns_axis: $(columns_axis) " *
        "name: $(name) result: $(result)"
    ) _group = :daf_gets
    return result
end

function require_column_major(matrix::StorageMatrix)::Nothing
    if major_axis(matrix) != Columns
        error("type not in column-major layout: $(brief(matrix))")
    end
end

Base.@nospecializeinfer function require_axis_length(
    @nospecialize(daf::DafReader),
    what_length::StorageInteger,
    vector_name::AbstractString,
    axis::AbstractString,
)::Nothing
    if what_length != Formats.format_axis_length(daf, axis)
        error(chomp("""
            the length: $(what_length)
            of the $(vector_name)
            is different from the length: $(Formats.format_axis_length(daf, axis))
            of the axis: $(axis)
            in the daf data: $(daf.name)
            """))
    end
    return nothing
end

Base.@nospecializeinfer function require_axis_names(
    @nospecialize(daf::DafReader),
    axis::AbstractString,
    what::AbstractString,
    names_dict::AbstractDict{<:AbstractString},
)::Nothing
    @assert Formats.has_data_read_lock(daf)
    if names_dict !== Formats.cached_axis_dict(daf, axis) && !do_keys_match(names_dict, axis_vector(daf, axis))
        error(chomp("""
                    $(what)
                    mismatch the entry names of the axis: $(axis)
                    in the daf data: $(daf.name)
                    """))
    end
end

# Whether the keys of the `dict`, in their order, are the `names`. This doesn't copy the keys.
function do_keys_match(dict::AbstractDict{<:AbstractString}, names::AbstractVector{<:AbstractString})::Bool
    if length(dict) != length(names)
        return false
    end
    for (index, name) in enumerate(keys(dict))
        if name != names[index]
            return false
        end
    end
    return true
end

"""
    description(
        daf::DafReader[;
        deep::Bool = false,
        cache::Bool = false,
        tensors::Bool = true,
    )::AbstractString

Return a (multi-line) description of the contents of `daf`. This tries to hit a sweet spot between usefulness and
terseness. If `cache`, also describes the content of the cache. If `deep`, also describes any data set nested inside
this one (if any).

If `tensors` is set, this will include a `tensors` section which will condense the long list of tensor matrices.

```jldoctest
print(description(example_chain_daf(); deep = true))

# output

name: chain!
type: Write Chain
scalars:
  organism: "human"
  reference: "test"
axes:
  cell: 856 entries
  donor: 95 entries
  experiment: 23 entries
  gene: 683 entries
  metacell: 7 entries
  type: 4 entries
vectors:
  cell:
    donor: 856 x Str (Dense)
    experiment: 856 x Str (Dense)
    metacell: 856 x Str (Dense)
  donor:
    age: 95 x UInt32 (Dense)
    sex: 95 x Str (Dense)
  gene:
    is_lateral: 683 x Bool (Dense); 438 (64%) true
    is_marker: 683 x Bool (Dense); 650 (95%) true
  metacell:
    type: 7 x Str (Dense)
  type:
    color: 4 x Str (Dense)
matrices:
  cell,gene:
    UMIs: 856 x 683 x UInt8 (Dense)
  gene,cell:
    UMIs: 683 x 856 x UInt8 (Dense)
  gene,metacell:
    fraction: 683 x 7 x Float32 (Dense)
  metacell,metacell:
    edge_weight: 7 x 7 x Float32 (Dense)
chain:
- name: cells!
  type: MemoryDaf
  scalars:
    organism: "human"
    reference: "test"
  axes:
    cell: 856 entries
    donor: 95 entries
    experiment: 23 entries
    gene: 683 entries
  vectors:
    cell:
      donor: 856 x Str (Dense)
      experiment: 856 x Str (Dense)
    donor:
      age: 95 x UInt32 (Dense)
      sex: 95 x Str (Dense)
    gene:
      is_lateral: 683 x Bool (Dense); 438 (64%) true
  matrices:
    cell,gene:
      UMIs: 856 x 683 x UInt8 (Dense)
    gene,cell:
      UMIs: 683 x 856 x UInt8 (Dense)
- name: metacells!
  type: MemoryDaf
  axes:
    cell: 856 entries
    gene: 683 entries
    metacell: 7 entries
    type: 4 entries
  vectors:
    cell:
      metacell: 856 x Str (Dense)
    gene:
      is_marker: 683 x Bool (Dense); 650 (95%) true
    metacell:
      type: 7 x Str (Dense)
    type:
      color: 4 x Str (Dense)
  matrices:
    gene,metacell:
      fraction: 683 x 7 x Float32 (Dense)
    metacell,metacell:
      edge_weight: 7 x 7 x Float32 (Dense)
```
"""
Base.@nospecializeinfer function description(
    @nospecialize(daf::DafReader);
    cache::Bool = false,
    deep::Bool = false,
    tensors::Bool = true,
)::String
    Formats.begin_data_read_lock(daf, "description")
    try
        lines = String[]
        description(daf, "", lines; cache, deep, tensors)
        push!(lines, "")
        return join(lines, "\n")
    finally
        Formats.end_data_read_lock(daf, "description")
    end
end

Base.@nospecializeinfer function description(
    @nospecialize(daf::DafReader),
    indent::AbstractString,
    lines::Vector{String};
    cache::Bool,
    deep::Bool,
    tensors::Bool,
)::Nothing
    push!(lines, "$(indent)name: $(daf.name)")
    if contains(indent, "-")
        indent = replace(indent, "-" => " ")
    end

    Formats.format_description_header(daf, indent, lines; deep)

    base_daf_links = stored_base_daf_links(daf)
    if base_daf_links !== nothing
        push!(lines, "$(indent)base_daf_links: $(base_daf_links)")
    end

    scalars_description(daf, indent, lines)

    axes = sorted_names(axes_set(daf))

    if !isempty(axes)
        if tensors
            matrices_per_tensor_per_axes_per_axis =
                Dict{String, Dict{Tuple{String, String}, Dict{String, Set{String}}}}()

            for rows_axis in axes
                for columns_axis in axes
                    collect_tensors(daf, rows_axis, columns_axis; matrices_per_tensor_per_axes_per_axis)
                end
            end
        end

        axes_description(daf, axes, indent, lines)
        vectors_description(daf, axes, indent, lines)
        matrices_description(daf, axes, indent, lines; tensors)
        if cache
            cache_description(daf, indent, lines)
        end

        if tensors && !isempty(matrices_per_tensor_per_axes_per_axis)  # NOJET
            tensors_description(daf, indent, lines, matrices_per_tensor_per_axes_per_axis)  # NOJET
        end
    end

    Formats.format_description_footer(daf, indent, lines; cache, deep, tensors)
    return nothing
end

# The `names` in sorted order. Its own method calls `collect` and `sort!` statically, which a caller that isn't
# specialized on its `Daf` type would dispatch at run time.
function sorted_names(names::AbstractSet{<:AbstractString})::Vector{String}
    return sort!(collect(names))
end

Base.@nospecializeinfer function scalars_description(
    @nospecialize(daf::DafReader),
    indent::AbstractString,
    lines::Vector{String},
)::Nothing
    scalars = sorted_names(scalars_set(daf))
    if !isempty(scalars)
        push!(lines, "$(indent)scalars:")
        for scalar in scalars
            push!(lines, "$(indent)  $(scalar): $(brief(get_scalar(daf, scalar)))")
        end
    end
    return nothing
end

Base.@nospecializeinfer function axes_description(
    @nospecialize(daf::DafReader),
    axes::AbstractVector{<:AbstractString},
    indent::AbstractString,
    lines::Vector{String},
)::Nothing
    push!(lines, "$(indent)axes:")
    for axis in axes
        push!(lines, "$(indent)  $(axis): $(axis_length(daf, axis)) entries")
    end
    return nothing
end

Base.@nospecializeinfer function vectors_description(
    @nospecialize(daf::DafReader),
    axes::AbstractVector{<:AbstractString},
    indent::AbstractString,
    lines::Vector{String},
)::Nothing
    is_first = true
    for axis in axes
        vectors = sorted_names(Formats.get_vectors_set_through_cache(daf, axis))
        if !isempty(vectors)
            if is_first
                push!(lines, "$(indent)vectors:")
                is_first = false
            end
            push!(lines, "$(indent)  $(axis):")
            n_entries = axis_length(daf, axis)
            for vector in vectors
                metadata = vector_metadata(daf, axis, vector)
                n_true = if metadata.eltype == Bool
                    Int(compute_reduction(Operations.Sum(), get_vector(daf, axis, vector).array))
                else
                    nothing
                end
                text = property_description(delimited_number(n_entries), metadata, n_entries, n_true)
                push!(lines, "$(indent)    $(vector): $(text)")
            end
        end
    end
    return nothing
end

# Describe a vector or matrix property with some `shape`: its metadata, followed by extras that depend on its values.
# These are the percent of the stored elements of a sparse property, and the number of `true` values of a `Bool`
# property (unless it is sparse and all its stored elements are `true`).
function property_description(
    shape::AbstractString,
    metadata::PropertyMetadata,
    n_elements::Integer,
    n_true::Maybe{Integer},
)::String
    text = "$(shape) x $(brief(metadata))"
    if metadata.is_sparse
        @assert metadata.nnz !== nothing
        stored_elements = metadata.eltype == String ? "non-empty" : "non-zero"
        text *= "; $(percent(metadata.nnz, n_elements)) $(stored_elements)"
    end
    if n_true !== nothing && !(metadata.is_sparse && n_true == metadata.nnz)
        text *= "; $(delimited_number(n_true)) ($(percent(n_true, n_elements))) true"
    end
    return text
end

# The number of `true` values of a `Bool` matrix, or `nothing` for any other matrix.
Base.@nospecializeinfer function n_true_matrix_values(
    @nospecialize(daf::DafReader),
    rows_axis::AbstractString,
    columns_axis::AbstractString,
    name::AbstractString,
    metadata::PropertyMetadata,
)::Maybe{Int}
    if metadata.eltype == Bool
        return Int(
            compute_reduction(Operations.Sum(), get_matrix(daf, rows_axis, columns_axis, name; relayout = false).array),
        )
    else
        return nothing
    end
end

Base.@nospecializeinfer function matrix_shape(
    @nospecialize(daf::DafReader),
    rows_axis::AbstractString,
    columns_axis::AbstractString,
)::String
    return "$(delimited_number(axis_length(daf, rows_axis))) x $(delimited_number(axis_length(daf, columns_axis)))"
end

Base.@nospecializeinfer function matrices_description(
    @nospecialize(daf::DafReader),
    axes::AbstractVector{<:AbstractString},
    indent::AbstractString,
    lines::Vector{String};
    tensors::Bool,
)::Nothing
    is_first_matrix = true
    for rows_axis in axes
        for columns_axis in axes
            matrices = sorted_names(matrices_set(daf, rows_axis, columns_axis; relayout = false, tensors))
            if !isempty(matrices)
                is_first_axes = true
                shape = matrix_shape(daf, rows_axis, columns_axis)
                n_elements = axis_length(daf, rows_axis) * axis_length(daf, columns_axis)
                for matrix in matrices
                    if !tensors || matrix[1] != '/'
                        metadata = matrix_metadata(daf, rows_axis, columns_axis, matrix)
                        n_true = n_true_matrix_values(daf, rows_axis, columns_axis, matrix, metadata)
                        if is_first_matrix
                            push!(lines, "$(indent)matrices:")
                            is_first_matrix = false
                        end
                        if is_first_axes
                            push!(lines, "$(indent)  $(rows_axis),$(columns_axis):")
                            is_first_axes = false
                        end
                        push!(
                            lines,
                            "$(indent)    $(matrix): $(property_description(shape, metadata, n_elements, n_true))",
                        )
                    end
                end
            end
        end
    end
    return nothing
end

Base.@nospecializeinfer function tensors_description(
    @nospecialize(daf::DafReader),
    indent::AbstractString,
    lines::Vector{String},
    matrices_per_tensor_per_axes_per_axis::Dict{String, Dict{Tuple{String, String}, Dict{String, Set{String}}}},
)::Nothing
    tensor_axes = collect(keys(matrices_per_tensor_per_axes_per_axis))
    sort!(tensor_axes)
    push!(lines, "$(indent)tensors:")
    for tensor_axis in tensor_axes
        tensor_axis_entries_set = keys(axis_dict(daf, tensor_axis))
        n_tensor_axis_entries = length(tensor_axis_entries_set)

        push!(lines, "$(indent)  $(tensor_axis):")

        matrices_per_tensor_per_axes = matrices_per_tensor_per_axes_per_axis[tensor_axis]
        axes = collect(keys(matrices_per_tensor_per_axes))
        sort!(axes)

        for (rows_axis, columns_axis) in axes
            push!(lines, "$(indent)    $(rows_axis),$(columns_axis):")
            shape = matrix_shape(daf, rows_axis, columns_axis)
            n_matrix_elements = axis_length(daf, rows_axis) * axis_length(daf, columns_axis)

            matrices_per_tensor = matrices_per_tensor_per_axes[(rows_axis, columns_axis)]
            tensors = collect(keys(matrices_per_tensor))
            sort!(tensors)
            for tensor_name in tensors
                matrices = matrices_per_tensor[tensor_name]
                n_tensor_matrices = length(matrices)

                if n_tensor_matrices == n_tensor_axis_entries
                    suffix = ""
                else
                    suffix = " ($(n_tensor_matrices) out of $(n_tensor_axis_entries))"  # UNTESTED
                end

                # The number of matrices, their total nnz, and their total number of `true` values, per way of storage
                # (element type, sparse, index type, packed).
                counters_per_storage = Dict{Tuple{Type, Bool, Maybe{Type}, Bool}, Tuple{Int, Int, Int}}()
                for matrix in values(matrices)
                    metadata = matrix_metadata(daf, rows_axis, columns_axis, matrix)
                    n_true = something(n_true_matrix_values(daf, rows_axis, columns_axis, matrix, metadata), 0)
                    storage = (metadata.eltype, metadata.is_sparse, metadata.indtype, metadata.is_packed)
                    n_matrices, total_nnz, total_true = get(counters_per_storage, storage, (0, 0, 0))
                    counters_per_storage[storage] =
                        (n_matrices + 1, total_nnz + something(metadata.nnz, 0), total_true + n_true)
                end

                texts = String[]
                for (storage, (n_matrices, total_nnz, total_true)) in counters_per_storage
                    element_type, is_sparse, ind_type, is_packed = storage
                    metadata =
                        PropertyMetadata(element_type, is_sparse, is_sparse ? total_nnz : nothing, ind_type, is_packed)
                    n_elements = n_matrices * n_matrix_elements
                    n_true = element_type == Bool ? total_true : nothing
                    push!(texts, "$(n_matrices) X $(property_description(shape, metadata, n_elements, n_true))")
                end
                sort!(texts)

                if length(texts) == 1
                    push!(lines, "$(indent)      $(tensor_name)$(suffix): $(texts[1])")
                else
                    push!(lines, "$(indent)      $(tensor_name)$(suffix):")
                    for text in texts
                        push!(lines, "$(indent)      - $(text)")
                    end
                end
            end
        end
    end

    return nothing
end

Base.@nospecializeinfer function cache_description(
    @nospecialize(daf::DafReader),
    indent::AbstractString,
    lines::Vector{String},
)::Nothing
    Formats.begin_cache_read_lock(daf, "cache for: description")
    try
        is_first = true
        cache_keys = collect(keys(Formats.get_internal(daf).cache))
        sort!(cache_keys; lt = cache_key_is_less)
        for key in cache_keys
            if is_first
                push!(lines, "$(indent)cache:")
                is_first = false
            end
            cache_entry = Formats.get_internal(daf).cache[key]
            value = cache_entry.data
            if value isa Formats.PendingResult
                value_description = "pending"
            else
                if value isa AbstractArray
                    value = canonical_array(value)
                end
                value_description = brief(value)
            end
            key = replace("$(key)", "'" => "''")
            push!(lines, "$(indent)  '$(key)': ($(cache_entry.cache_group)) $(value_description)")
        end
    finally
        Formats.end_cache_read_lock(daf, "cache for: description")
    end
    return nothing
end

function cache_key_is_less(left::CacheKey, right::CacheKey)::Bool
    left_type, left_key = left
    right_type, right_key = right
    if !(left_key isa Tuple)
        left_key = (left_key,)
    end
    if !(right_key isa Tuple)
        right_key = (right_key,)
    end
    return (left_type, left_key) < (right_type, right_key)
end

Base.@nospecializeinfer function TanayLabUtilities.Brief.brief(
    @nospecialize(daf::DafReader);
    name::Maybe{AbstractString} = nothing,
)::AbstractString
    if name === nothing
        name = daf.name
    end
    return "$(nameof(typeof(daf))) $(name)"
end

Base.@nospecializeinfer function collect_tensors(
    @nospecialize(daf::DafReader),
    rows_axis::AbstractString,
    columns_axis::AbstractString;
    matrices_per_tensor_per_axes_per_axis::Dict{String, Dict{Tuple{String, String}, Dict{String, Set{String}}}},
    all_tensor_matrices::Maybe{Set{String}} = nothing,
)::Nothing
    @assert Formats.has_data_read_lock(daf)

    all_axes = axes_set(daf)
    all_matrices = matrices_set(daf, rows_axis, columns_axis; relayout = false, tensors = false)

    # Only a matrix name with a `_` can be a tensor matrix. Otherwise, there's no need for the axis dictionaries.
    if !any(matrix_name -> occursin('_', matrix_name), all_matrices)
        return nothing
    end

    for tensor_axis in all_axes
        tensor_axis_entries_set = keys(axis_dict(daf, tensor_axis))
        matrices_per_tensor = Dict{String, Set{String}}()

        for matrix_name in all_matrices
            @assert matrix_name isa AbstractString
            separators_positions = findall("_", matrix_name)
            if separators_positions !== nothing
                for position in separators_positions
                    entry_name = matrix_name[1:(position[1] - 1)]
                    if entry_name in tensor_axis_entries_set
                        tensor_name = matrix_name[(position[1] + 1):end]
                        matrices = get(matrices_per_tensor, tensor_name, nothing)
                        if matrices === nothing
                            matrices = Set{String}()
                            matrices_per_tensor[tensor_name] = matrices
                        end
                        push!(matrices, matrix_name)
                        if all_tensor_matrices !== nothing
                            push!(all_tensor_matrices, matrix_name)
                        end
                    end
                end
            end
        end

        if !isempty(matrices_per_tensor) && matrices_per_tensor_per_axes_per_axis !== nothing
            matrices_per_tensor_per_axes = get(matrices_per_tensor_per_axes_per_axis, tensor_axis, nothing)
            if matrices_per_tensor_per_axes === nothing
                matrices_per_tensor_per_axes = Dict{Tuple{String, String}, Dict{String, Set{String}}}()
                matrices_per_tensor_per_axes_per_axis[tensor_axis] = matrices_per_tensor_per_axes
            end
            matrices_per_tensor_per_axes[(rows_axis, columns_axis)] = matrices_per_tensor
        end
    end

    return nothing
end

"""
    complete_path(daf::DafReader)::Maybe{AbstractString}

If the `daf` repository is persistent (resides on disk), the absolute path leading to it. This path can be given to
`complete_daf` to access the repository after the current process is terminated. If `nothing` then the repository is (at
least partially) in-memory and will disappear when the current process is terminated.

!!! note

    The [`H5df`](@ref DataAxesFormats.H5dfFormat.H5df) format may report a path that ends with `#...` to identify a
    specific group inside an `HDF5` file. That is, the reported path isn't necessarily the path of a disk file or
    directory.
"""
Base.@nospecializeinfer function complete_path(::DafReader)::Maybe{AbstractString}
    @nospecialize
    return nothing
end

end # module
