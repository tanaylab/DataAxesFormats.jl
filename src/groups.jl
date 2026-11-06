"""
Functions for dealing with computing groups of axis entries (typically for creating a new axis).

TODO: Migrate this to `TanayLabUtilities`?
"""
module Groups

using ..Formats
using ..Readers
using SHA
using TanayLabUtilities

export collect_group_members
export compact_groups!
export group_names
export members_of_groups

"""
    group_names(
        names_of_entries::AbstractVector{<:AbstractString},
        entries_of_groups::AbstractVector{<:AbstractVector{<:Integer}};
        prefix::AbstractString,
    )::Vector{String}

Given an `entries_of_groups` vector of vectors, one for each group, containing the (sorted) indices of the entries of
the group along some `axis` of some `daf` data set, return a vector giving a unique name for each group. This name
consists of the `prefix`, followed by the index of the group, followed by a `.XX` two-digit suffix which is a hash of
the names of the axis entries of the group.

The returned names strike a balance between readability and safety. A name like `M123.89` for group #123 is easy to deal
with manually, but is also reasonably safe in the common use case that groups are re-computed, and there is per-group
metadata lying around associated with the old groups, as the probability of the new group #123 having the same suffix is
only 1% (unless it is actually identical).
"""
function group_names(
    names_of_entries::AbstractVector{<:AbstractString},
    entries_of_groups::AbstractVector{<:AbstractVector{<:Integer}};
    prefix::AbstractString,
)::Vector{String}
    names_of_groups = Vector{String}(undef, length(entries_of_groups))
    for (group_index, entries_of_group) in enumerate(entries_of_groups)
        context = SHA2_256_CTX()
        for entry_index in entries_of_group
            update!(context, transcode(UInt8, String(names_of_entries[entry_index])))
        end
        suffix = sum(digest!(context)) % 100
        names_of_groups[group_index] = "$(prefix)$(group_index).$(lpad(suffix, 2, "0"))"
    end
    return names_of_groups
end

"""
    compact_groups!(
        group_indices::AbstractVector{<:Integer},
    )::Int

Given an array `group_indices` which assigns each entry of some axis to a non-negative group index (with zero
meaning "no group"), compact it in-place so that the group indices will be `1...N`, and return `N`.
"""
function compact_groups!(group_indices::AbstractVector{<:Integer})::Int
    n_groups = 0
    compacts_of_groups = Dict{Int, Int}()
    for (entry_index, group_index) in enumerate(group_indices)
        if group_index != 0
            compact_of_group = get(compacts_of_groups, group_index, nothing)
            if compact_of_group === nothing
                n_groups += 1
                compact_of_group = n_groups
                compacts_of_groups[group_index] = compact_of_group
            end
            group_indices[entry_index] = compact_of_group
        end
    end
    return n_groups
end

"""
    collect_group_members(
        group_indices::AbstractVector{<:Integer};
        n_groups::Maybe{Integer} = nothing,
    )::Vector{<:Vector{<:Unsigned}}

Given an array `group_indices` which assigns each entry of some axis to a non-negative group index (with zero
meaning "no group"), where the group indices are compact (in the range `1...N`), return a vector of vectors,
one for each group, containing the (sorted) indices of the entries of the group. The indices are of the smallest
unsigned type that holds the number of entries.

If `n_groups` is specified, the result has this many groups, even if the last ones have no entries. The group indices
must not exceed it.
"""
function collect_group_members(
    group_indices::AbstractVector{<:Integer};
    n_groups::Maybe{Integer} = nothing,
)::Vector{<:Vector{<:Unsigned}}
    return collect_group_members_of_type(Formats.smallest_unsigned_type(length(group_indices)), group_indices, n_groups)
end

# Like `collect_group_members`, with indices of the type `T`.
function collect_group_members_of_type(
    ::Type{T},
    group_indices::AbstractVector{<:Integer},
    n_groups::Maybe{Integer},
)::Vector{Vector{T}} where {T <: Unsigned}
    if n_groups === nothing
        entries_of_groups = Vector{Vector{T}}()
    else
        entries_of_groups = Vector{T}[Vector{T}() for _ in 1:n_groups]
    end
    for (entry_index, group_index) in enumerate(group_indices)
        @assert n_groups === nothing || group_index <= n_groups
        if group_index != 0
            while length(entries_of_groups) < group_index
                push!(entries_of_groups, Vector{T}())
            end
            push!(entries_of_groups[group_index], entry_index)
        end
    end
    return entries_of_groups
end

"""
    members_of_groups(
        members_per_group::AbstractVector{<:AbstractVector{T}},
        is_selected_per_group::AbstractVector{Bool},
    )::Vector{T} where {T <: Integer}

Given the (sorted) members of each group, as returned by [`collect_group_members`](@ref), return the (sorted) members of
the selected groups.
"""
function members_of_groups(
    members_per_group::AbstractVector{<:AbstractVector{T}},
    is_selected_per_group::AbstractVector{Bool},
)::Vector{T} where {T <: Integer}
    @assert length(is_selected_per_group) == length(members_per_group)
    n_members = 0
    for (members, is_selected) in zip(members_per_group, is_selected_per_group)
        if is_selected
            n_members += length(members)
        end
    end

    selected_members = Vector{T}(undef, n_members)
    n_collected = 0
    for (members, is_selected) in zip(members_per_group, is_selected_per_group)
        if is_selected
            selected_members[(n_collected + 1):(n_collected + length(members))] .= members
            n_collected += length(members)
        end
    end

    return sort!(selected_members)
end

end # module
