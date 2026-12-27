"""
A `Daf` storage format in a [Zarr](https://zarr.readthedocs.io/) directory tree or ZIP archive. Like
[`FilesDaf`](@ref DataAxesFormats.FilesFormat.FilesDaf), the data can live in a directory of files on the filesystem
(so standard filesystem tools work, and deleting a property immediately frees its storage), and offers a different
trade-off compared to [`FilesDaf`](@ref DataAxesFormats.FilesFormat.FilesDaf) and
[`H5df`](@ref DataAxesFormats.H5dfFormat.H5df).

`FilesDaf` uses its own `Daf`-specific layout, but the individual files are in deliberately simple formats (`JSON` for
metadata, one-line-per-entry text for axis entries, raw little-endian binary for numeric data), so they are easy to
inspect or produce with standard command-line tools even without any `Daf`-aware library. `ZarrDaf` instead lays the
files out according to the Zarr v3 specification: the per-node `zarr.json` metadata and the chunk files are more opaque
than `FilesDaf`'s plain text/JSON, but in exchange the directory can be read directly by any Zarr library (e.g. the
Python `zarr` package) without that library having to know anything about `Daf`.

A Zarr directory is still a directory rather than a single file, so for convenient publication or transport we also
support storing a `Daf` data set inside a single ZIP archive; zipping a Zarr directory (or, actually, a tree containing
several such directories) would give a valid Zarr ZIP archive. An advantage of this is that a single ZIP file can hold
several Daf repositories, while `ZipDaf` is restricted to a single repository per zip file.

ZIP archives written by this package hold every flat chunk uncompressed (ZIP method `0`) so it can be memory-mapped for
direct access just like the directory backend (you should also force this if manually zipping a directory yourself);
packed chunks live inside one dual-format shard file per property (see the packed-property notes below), still in the
same archive. On the ZIP backend the archive is append-only: properties cannot be deleted and axes cannot be reordered.
For read access, any Zarr v2 ZIP archive that matches the internal structure described below is accepted (including ones
produced by foreign tools such as Python's `zarr` package, even if the chunks are chunked and/or compressed, subject to
`Zarr.jl`'s support for data types, filters, and compressors). Remote object stores (S3, GCS, ...) are not supported.

We use the following internal structure under some root Zarr group (which is **not** compatible with any specific
existing Zarr-based convention such as [`OME-NGFF`](https://ngff.openmicroscopy.org/)):

  - The directory will contain 4 sub-groups: `scalars`, `axes`, `vectors`, and `matrices`, and a `daf` group attribute.

  - The `daf` group attribute signifies that the group contains `Daf` data. It is a two-element array of integers, the
    first being the major version number and the second the minor version number, using
    [semantic versioning](https://semver.org/). This makes it easy to test whether some Zarr group does/n't contain
    `Daf` data, and which version of the internal structure it is using. Defined versions are `[1,0]` and `[1,1]`.
    New code emits `[1,1]`; the reader accepts both. Version `[1,1]` moved the bases the data rests on (see
    [`get_base_daf_links`](@ref DataAxesFormats.Chains.get_base_daf_links)) from the `base_daf_repository` scalar to
    the `_base_daf_links` scalar. Recording the bases raises an earlier version to `[1,1]`, except in a ZIP archive,
    which is append-only, so it keeps its version, and records the bases as that version expects. The underlying Zarr
    store is Zarr v3.

  - The `scalars` group contains scalar properties, each as a single-element Zarr array. The only supported scalar data
    types are these included in [`StorageScalar`](@ref). If you **really** need something else, serialize it to JSON
    and store the result as a string scalar. This should be **extremely** rare.

  - The `axes` group contains a Zarr array per axis, which contains a vector of strings (the names of the axis
    entries).

  - The `vectors` group contains a sub-group for each axis. Each such sub-group contains vector properties. If the
    vector is dense, it is stored directly as a Zarr array. Otherwise, it is stored as a sub-group containing two child
    Zarr arrays: `nzind` containing the indices of the non-zero values, and `nzval` containing the actual values. See
    Julia's `SparseVector` implementation for details. The only supported vector element types are these included in
    [`StorageScalar`](@ref), same as [`StorageVector`](@ref).

    If the data type is `Bool` then the data vector is typically all-`true` values; in this case we simply skip storing
    the `nzval` child array.

  - The `matrices` group contains a sub-group for each rows axis, which contains a sub-group for each columns axis.
    Each such sub-sub-group contains matrix properties. If the matrix is dense, it is stored directly as a Zarr array
    (in column-major layout). Otherwise, it is stored as a sub-group containing three child Zarr arrays: `colptr`
    containing the indices of the rows of each column in `rowval`, `rowval` containing the indices of the non-zero rows
    of the columns, and `nzval` containing the non-zero matrix entry values. See Julia's `SparseMatrixCSC`
    implementation for details. The only supported matrix element types are these included in [`StorageReal`](@ref) -
    this explicitly excludes matrices of strings, same as [`StorageMatrix`](@ref).

    If the data type is `Bool` then the data matrix is typically all-`true` values; in this case we simply skip storing
    the `nzval` child array.

  - Flat properties (the default) are stored as a single Zarr chunk covering the full array, without compression, so
    the chunk file on disk is a raw binary image that we can memory-map. Packed properties (`packed = true`,
    uncompressed size at or above
    [`DAF_PACKED_TARGET_CHUNK_KB`](@ref DataAxesFormats.PackedFormat.DAF_PACKED_TARGET_CHUNK_KB)) are stored as v3
    sharded arrays (ZEP-0002) with one shard file per property (in the directory backend at `<name>/c/0[/0]`, in the
    ZIP backend inside one archive entry per property), chunked and compressed by the codec resolved from
    [`DAF_PACKED_COMPRESSION`](@ref DataAxesFormats.PackedFormat.DAF_PACKED_COMPRESSION). Both encodings coexist
    within a single `Daf` data set without a version bump (`[1,0]` covers both).

    Daf-written packed shards carry a `daf_packed_format` attribute on each sharded `ZArray`. Its value drives the
    dispatch in [`zarr_convert`](@ref DataAxesFormats.ZarrConvert) (hard-link vs. re-encode) and in the read paths:

      + `"indexed+zipped"` is produced by this package's writer. The shard bytes are simultaneously a valid Zarr v3
        sharded array (with a shard index at offset 0) and a valid ZIP archive (with a central directory at the tail).
        The same shard bytes can hard-link between `ZarrDaf` and `FilesDaf` directories, and `ZipDaf` / `FilesDaf` /
        `HttpDaf` read them via the ZIP central directory while `ZarrDaf` reads them via the Zarr shard index.
      + An absent attribute (or any other value) means a foreign Zarr writer produced the shard. It has only the index,
        with no ZIP framing. `ZarrDaf` still reads via the index; conversion to `FilesDaf` falls back to
        `rewrite_index_only_as_dual_format_shard`.

  - The root group's `zarr.json` carries a `consolidated_metadata` field. This is an inline index of every per-node
    `zarr.json` under the root, so an open / HTTP-served reader does not have to issue one GET per node. Its
    content is bijective with the consolidated metadata that
    [`FilesDaf`](@ref DataAxesFormats.FilesFormat.FilesDaf) writes in its `metadata.json` (see the `FilesDaf`
    documentation for the formal mapping; [`zarr_to_files`](@ref DataAxesFormats.ZarrConvert.zarr_to_files) and
    [`files_to_zarr`](@ref DataAxesFormats.ZarrConvert.files_to_zarr) translate between them).
    The on-disk shape is the one `zarr-python` 3.x writes, which informally tracks
    [zarr-specs PR #309](https://github.com/zarr-developers/zarr-specs/pull/309) (still open as of writing).
    So the authoritative reference is `zarr-python`'s `ConsolidatedMetadata` class, **not** the spec PR. The
    field lives at the top level of the root group's `zarr.json`, sibling to `attributes`:

    ```json
    {
      "zarr_format": 3,
      "node_type": "group",
      "attributes": {"daf": [1, 0]},
      "consolidated_metadata": {
        "kind": "inline",
        "must_understand": false,
        "metadata": {
          "<relative_path>": <full v3 metadata blob>,
          ...
        }
      }
    }
    ```

    where `<relative_path>` is each node's path relative to the root group (no leading slash, no trailing
    `/zarr.json`) and the value is the verbatim parsed content of that node's `zarr.json`, that is, the same
    `MetadataV3` that the per-node file holds, including its own `attributes`. `kind` is always `"inline"`;
    `must_understand` is always `false`. Order of keys inside `metadata` is not significant for interop;
    `zarr-python`'s writer happens to sort by (depth, casefolded NFKC name) but its reader does not require it.
    On every property `set!` we append the new entries to the field in place, writing over the closing `}}}` of the
    root `zarr.json`, so a `set!` costs O(size-of-one-descriptor). On every `delete!` we rewrite the whole file. On
    every open (read or write), if the field is missing we attempt to rebuild it by walking the per-node `zarr.json`
    files; the rebuild is best-effort with the same swallow-on-read-only-frozen-filesystem semantics as `FilesDaf`'s
    `metadata.json`. If the root `zarr.json` doesn't parse, as a crash during an append leaves it, the open first
    cuts the field out of it, keeping the group's attributes, and then rebuilds it.

Example Zarr v3 directory structure (every group and every array has its own `zarr.json`; an array's chunk data lives
under its `c/` directory (`c/0` for a 1D array, `c/0/0` for a 2D array); the root group's `zarr.json` holds the `daf`
attribute and the consolidated metadata):

    example-daf-dataset-root-directory.daf.zarr/
    |-- zarr.json                     # root group (attributes.daf = [1, 0], consolidated_metadata)
    |-- scalars/
    |   |-- zarr.json
    |   `-- version/
    |       |-- zarr.json
    |       `-- c/0
    |-- axes/
    |   |-- zarr.json
    |   |-- cell/
    |   |   |-- zarr.json
    |   |   `-- c/0
    |   `-- gene/
    |       |-- zarr.json
    |       `-- c/0
    |-- vectors/
    |   |-- zarr.json
    |   |-- cell/
    |   |   |-- zarr.json
    |   |   `-- batch/
    |   |       |-- zarr.json
    |   |       `-- c/0
    |   `-- gene/
    |       |-- zarr.json
    |       `-- is_marker/
    |           |-- zarr.json
    |           `-- c/0
    `-- matrices/
        |-- zarr.json
        |-- cell/
        |   |-- zarr.json
        |   `-- gene/
        |       |-- zarr.json
        |       |-- UMIs/                # sparse, a sub-group with one array per component
        |       |   |-- zarr.json
        |       |   |-- colptr/
        |       |   |   |-- zarr.json
        |       |   |   `-- c/0
        |       |   |-- rowval/
        |       |   |   |-- zarr.json
        |       |   |   `-- c/0
        |       |   `-- nzval/
        |       |       |-- zarr.json
        |       |       `-- c/0
        |       `-- fractions/           # dense, packed, a single v3 sharded array
        |           |-- zarr.json
        |           `-- c/0/0
        `-- gene/
            |-- zarr.json
            |-- cell/
            `-- gene/

!!! note

    `Zarr.jl` maps Julia's column-major arrays onto Zarr v3's row-major model by listing the `zarr.json` `shape` in the
    reverse of the `Daf` (Julia) matrix shape, so the raw chunk bytes match Julia's native column-major layout. A `Daf`
    matrix whose `(rows_axis, columns_axis)` are `(cell, gene)` (a Julia `(n_cells, n_genes)` matrix) is therefore
    written with `zarr.json` containing `"shape": [n_genes, n_cells]`. A client using a different Zarr implementation
    (most notably Python's `zarr` package) reads this as a C-contiguous NumPy array of shape `(n_genes, n_cells)`, which
    is the **transpose** of the `Daf` (Julia) view. The bytes on disk are identical; only the shape labels are swapped.
    To obtain the `Daf`-canonical `(cell, gene)` orientation in Python, apply `.T` (a zero-copy view) to the loaded
    array. This affects only dense matrices (the `colptr`/`rowval`/`nzval` child arrays of sparse matrices are 1D
    vectors, unaffected); 1D axis-entry arrays and vector properties have the same shape in both languages.

!!! note

    The code here assumes the Zarr data obeys all the above conventions and restrictions. As long as you only create and
    access `Daf` data in Zarr directories using [`ZarrDaf`](@ref), then the code will work as expected (assuming no
    bugs). However, if you do this in some other way (e.g., a Zarr library in another language producing compressed or
    multi-chunk arrays), and the result is invalid, then the code here may fail with "less than friendly" error
    messages.
"""
module ZarrFormat

export ZarrDaf

using ..Formats
using ..LazySparse
using ..MmapZipStores
using ..ReadOnly
using ..Readers
using ..StorageTypes
using ..Writers
using Base.Filesystem
using JSON
using ProgressMeter

import ProgressMeter.AbstractProgress
using SparseArrays
using TanayLabUtilities
using Zarr

import ..Formats
import ..Formats.Internal
import ..MmapZipStores.mark_reservation!
import ..MmapZipStores.roll_back_reservation!
import ..PackedFormat.buffer_byte_fetcher
import ..PackedFormat.buffer_suffix_byte_fetcher
import ..PackedFormat.build_shard_metadata
import ..PackedFormat.ChunkedArray
import ..PackedFormat.chunks_for
import ..PackedFormat.mapped_cache_group
import ..PackedFormat.compressor_for
import ..PackedFormat.finalize_shard!
import ..PackedFormat.flush_packed_dense_matrix!
import ..PackedFormat.flush_packed_sparse_component!
import ..PackedFormat.HTTP_CHUNK_POOL
import ..PackedFormat.PackedDenseArray
import ..PackedFormat.StripedMatrix
import ..PackedFormat.StripedVector
import ..PackedFormat.IncrementalShardWriter
import ..PackedFormat.InMemorySink
import ..PackedFormat.is_zarr_array_packed
import ..PackedFormat.join_url
import ..PackedFormat.LOCAL_CHUNK_POOL
import ..PackedFormat.MmapShardRegion
import ..PackedFormat.packed_codec_from_zarray
import ..PackedFormat.PackedCodec
import ..PackedFormat.PackedDenseMatrix
import ..PackedFormat.PackedSparseComponent
import ..PackedFormat.position_in_sink
import ..PackedFormat.reserve_mmap_shard_region
import ..PackedFormat.seek_in_sink!
import ..PackedFormat.shard_fill_value
import ..PackedFormat.shard_raw_bytes_bound
import ..PackedFormat.ShardChunkScratch
import ..PackedFormat.submit_shard_chunk!
import ..PackedFormat.take_bytes!
import ..PackedFormat.url_byte_fetcher
import ..PackedFormat.url_suffix_byte_fetcher
import ..PackedFormat.v3_bytes_codecs_for
import ..PackedFormat.VLenUTF8V3Codec
import ..PackedFormat.write_shard_column_in_turn
import ..PackedFormat.write_shard_data!
import ..PackedFormat.write_shard_elements_in_turn
import ..PackedFormat.write_to_sink!
import ..Reorder
import ..ZipFormat.acquire_shared_mmap_zip_store!
import ..ZipFormat.parse_zip_archive_path
import ..ZipFormat.SharedMmapZipStoreHandle

"""
The major version of the [`ZarrDaf`](@ref) on-disk format supported by this code.
"""
MAJOR_VERSION::UInt8 = 1

"""
The highest minor version of the [`ZarrDaf`](@ref) on-disk format supported by this code.
"""
MINOR_VERSION::UInt8 = 1

const DAF_KEY = "daf"
const SCALARS = "scalars"
const AXES = "axes"
const VECTORS = "vectors"
const MATRICES = "matrices"

# Build a v3 numeric ZArray under `group` at `name` with the given shape, inner-chunk shape, and bytes-to-bytes
# codec chain (empty for the single-chunk uncompressed encoding). Bypasses `Zarr.zcreate` so the metadata is
# the only write per-array (Zarr.jl 0.10's `zcreate` always calls `writeattrs` after `writemetadata`, which
# read-modify-writes `zarr.json` and is rejected by append-only stores like `MmapZipStore`).
function numeric_zcreate(
    ::Type{T},
    group::ZGroup,
    name::AbstractString,
    shape::NTuple{N, Int},
    chunks::NTuple{N, Int} = shape,
    bytes_bytes_codecs::Tuple = (),
)::ZArray{T, N} where {T, N}
    pipeline = Zarr.V3Pipeline((), Zarr.Codecs.V3Codecs.BytesCodec(:little), bytes_bytes_codecs)
    metadata = Zarr.MetadataV3{T, N, typeof(pipeline)}(
        3,
        "array",
        shape,
        map(chunk -> max(chunk, 1), chunks),  # Zarr requires chunks of at least 1, even for an empty array.
        Zarr.typestr3(T),
        pipeline,
        zero(T),
        Zarr.ChunkKeyEncoding('/', true),
    )
    storage = group.storage
    array_path = Zarr._concatpath(group.path, String(name))
    if !Zarr.isemptysub(storage, array_path)
        error("non-empty Zarr path: $(array_path)")  # UNTESTED
    end
    Zarr.writemetadata(Zarr.ZarrFormat(3), storage, array_path, metadata)
    array = Zarr.ZArray(metadata, storage, array_path, Dict{String, Any}(), true)
    group.arrays[String(name)] = array
    return array
end

# Build a v3 uncompressed `String` ZArray under `group` at `name` with inner pipeline `VLenUTF8V3Codec`. The default
# `chunks == shape` produces the single-chunk layout used for axis-entry arrays and the `daf` version-marker. Zarr
# requires each chunk to be at least 1, so an empty array still has a chunk of 1. Packed string properties go through
# [`sharded_zcreate`](@ref) instead, which produces a single-shard layout matching the numeric packed path. The optional
# `chunks` parameter exists for the non-canonical read-tolerance test exercising the reader against a
# multi-chunk-per-file vlen-utf8 layout that we never write ourselves.
function string_zcreate(
    group::ZGroup,
    name::AbstractString,
    shape::NTuple{N, Int},
    chunks::NTuple{N, Int} = max.(shape, 1),
)::ZArray{String, N} where {N}
    pipeline = Zarr.V3Pipeline((), VLenUTF8V3Codec(), ())
    metadata = Zarr.MetadataV3{String, N, typeof(pipeline)}(
        3,
        "array",
        shape,
        chunks,
        "string",
        pipeline,
        "",
        Zarr.ChunkKeyEncoding('/', true),
    )
    storage = group.storage
    array_path = Zarr._concatpath(group.path, String(name))
    if !Zarr.isemptysub(storage, array_path)
        error("non-empty Zarr path: $(array_path)")  # UNTESTED
    end
    Zarr.writemetadata(Zarr.ZarrFormat(3), storage, array_path, metadata)
    array = ZArray(metadata, storage, array_path, Dict{String, Any}(), true)
    group.arrays[String(name)] = array
    return array
end

# Build a v3 ZArray under `group` at `name` as a single-shard sharded array per ZEP-0002: the outer chunk
# shape equals the array shape (one shard covers the whole array), the inner chunks have shape `inner_chunks`,
# and `bytes_bytes_codecs` is the bytes-to-bytes chain applied per inner chunk (compression, etc.). The shard's
# index lives at the head (`index_location = :start`) and is protected by CRC32c. For numeric `T` the inner
# pipeline's array-to-bytes step is `BytesCodec`; for `T <: AbstractString` it's `VLenUTF8V3Codec`. Dispatch is
# centralized in [`build_shard_metadata`](@ref).
function sharded_zcreate(
    ::Type{T},
    group::ZGroup,
    name::AbstractString,
    shape::NTuple{N, Int},
    inner_chunks::NTuple{N, Int},
    bytes_bytes_codecs::Tuple = (),
)::ZArray where {T, N}
    metadata = build_shard_metadata(T, shape, inner_chunks, bytes_bytes_codecs, :start)
    storage = group.storage
    array_path = Zarr._concatpath(group.path, String(name))
    if !Zarr.isemptysub(storage, array_path)
        error("non-empty Zarr path: $(array_path)")  # UNTESTED
    end
    # Mark the shard as dual-format (a Zarr sharded array that is also a valid ZIP) so `zarr_convert` can hardlink
    # it as-is. The attribute is merged into the single `zarr.json` write by hand because `lower3` drops attributes.
    attributes = Dict{String, Any}("daf_packed_format" => "indexed+zipped")
    metadata_json = JSON.lower(metadata)  # NOJET
    metadata_json["attributes"] = attributes
    buffer = IOBuffer()
    JSON.print(buffer, metadata_json)
    storage[array_path, "zarr.json"] = take!(buffer)
    array = Zarr.ZArray(metadata, storage, array_path, attributes, true)
    group.arrays[String(name)] = array
    return array
end

"""
The virtual address reservation size, in KB (1024 bytes each), used for writable [`MmapZipStore`](@ref
DataAxesFormats.MmapZipStores.MmapZipStore) opens of a [`ZarrDaf`](@ref) (modes `r+`, `w+`, `w`).
Each such open reserves this much virtual address space via a single anonymous `PROT_NONE` mapping
and overlays the real file onto its first `filesize` bytes; subsequent `ftruncate` + re-overlay
calls extend the accessible portion as the archive grows. The physical file stays at its real size.
Only VA is reserved. Defaults to 128 GiB, leaving plenty of room for concurrent live stores on
platforms with ~128 TiB of user VA (Apple Silicon). Set to a larger value before opening a
`ZarrDaf` whose ZIP archive might grow past this bound. An append that would cross the bound fails
with an explicit error pointing back here.
"""
DAF_ZARR_ZIP_MAX_FILE_KB::Int = 1 << 27

"""
The default `min_mapped_kb` of a [`ZarrDaf`](@ref) in a Zarr directory. A chunk file of a flat vector or matrix (or a
part of a sparse one), or the shard file of a packed one, smaller than this many KB is read into memory, instead of
being memory-mapped. Each mapping counts against the process's limit on memory maps (on Linux, `vm.max_map_count`,
often 65,530), so reading a data set with many small properties could otherwise exceed it. A ZIP archive is mapped
once, whatever the number of its entries, so this doesn't apply to it. Default `16` (16 KB).

Kilobytes are binary (1 KB = 1024 bytes), matching the conventions of
[`DAF_PACKED_TARGET_CHUNK_KB`](@ref DataAxesFormats.PackedFormat.DAF_PACKED_TARGET_CHUNK_KB).

To tune: `DataAxesFormats.ZarrFormat.DAF_ZARR_MIN_MAPPED_KB = 64` at the top of your script or REPL session. This also
applies to a `ZarrDaf` opened without an explicit `min_mapped_kb`, such as the base of a chain.
"""
DAF_ZARR_MIN_MAPPED_KB::Int = 16

"""
    ZarrDaf(
        path::AbstractString,
        mode::AbstractString = "r";
        [name::Maybe{AbstractString} = nothing,
        packed::Bool = false,
        min_mapped_kb::Maybe{Integer} = nothing]
    )

Storage in a Zarr directory tree, Zarr ZIP archive, or remote HTTP(S) Zarr group.

The `path` is a filesystem path that follows one of these conventions:

  - `something.daf.zarr` is a Zarr directory containing a single `Daf` data set at its root.
  - `something.daf.zarr.zip` is a Zarr ZIP archive containing a single `Daf` data set at its root.
  - `something.dafs.zarr.zip#/group` is a Zarr ZIP archive containing `Daf` data sets in sub-groups, addressed by
    `group`.
  - `http://...` or `https://...` is a URL pointing at a remote Zarr directory that contains a `Daf` data set, served
    over HTTP (e.g. via a static file server, `HTTP.serve(store, path, ...)`, or `xpublish`). Only `mode = "r"` is
    supported; the HTTP backend is strictly read-only and returns a [`DafReadOnly`](@ref). The remote root `zarr.json`
    **must** carry an inline `consolidated_metadata` field (the on-disk shape `zarr-python` 3.x writes, see the module
    docstring), and the served content **must** be stable for the lifetime of the open handle: per-chunk GETs
    happen lazily, so if the underlying data set is rewritten or relocated while the handle is open, subsequent
    reads may see inconsistent bytes.

The backend (directory, ZIP, or HTTP) is selected from the path prefix / file-name suffix. The ZIP backend is
append-only: properties cannot be deleted and axes cannot be reordered (attempts to do so raise an error).

!!! note

    If you create a directory whose name is `something.dafs.zarr.zip#` and place `Daf` ZIP archives in it, this scheme
    will fail. So don't.

When opening an existing data set, if `name` is not specified, and there exists a "name" scalar property, it is used as
the name. Otherwise, the `path` (including any `#/group` suffix) will be used as the name.

If `packed` is `true`, subsequent writes through this handle default to the packed (chunked + compressed) on-disk
encoding for properties whose uncompressed size is at or above
[`DAF_PACKED_TARGET_CHUNK_KB`](@ref DataAxesFormats.PackedFormat.DAF_PACKED_TARGET_CHUNK_KB). Per-call `packed` kwargs
on `set_*!` / `empty_*!` / `copy_*!` override this default. The default is `false` (flat single-chunk uncompressed
encoding). HTTP-mode opens are read-only and ignore the `packed` kwarg.

In a Zarr directory, a chunk file smaller than `min_mapped_kb` KB is read into memory instead of being memory-mapped,
and one written through `empty_*!` is filled in memory and written when filled. If `min_mapped_kb` is `nothing`, it is
[`DAF_ZARR_MIN_MAPPED_KB`](@ref). Giving it for a ZIP archive or over HTTP, which don't map each chunk file, is an
error.

The valid `mode` values are as follows (the default mode is `r`):

| Mode | Allow modifications? | Create if does not exist? | Truncate if exists? | Returned type         |
|:---- |:-------------------- |:------------------------- |:------------------- |:--------------------- |
| `r`  | No                   | No                        | No                  | [`DafReadOnly`](@ref) |
| `r+` | Yes                  | No                        | No                  | [`ZarrDaf`](@ref)     |
| `w+` | Yes                  | Yes                       | No                  | [`ZarrDaf`](@ref)     |
| `w`  | Yes                  | Yes                       | Yes                 | [`ZarrDaf`](@ref)     |

Truncating a sub-daf inside a ZIP archive is not supported (because the ZIP backend is append-only) and raises an
error; use `r+` or `w+` to open a sub-daf for writing without truncation.

!!! note

    When several [`ZarrDaf`](@ref) instances in the same process share a ZIP archive path (typically different
    `#/group` sub-dafs of the same `.dafs.zarr.zip` file, or repeated opens of the same single-daf `.daf.zarr.zip`),
    they share a single underlying [`MmapZipStore`](@ref DataAxesFormats.MmapZipStores.MmapZipStore) and a single
    `data_lock`, so that concurrent calls serialize correctly and the archive is never mmap-ed twice. The first such
    open determines the store's writability: a later open of the same archive that requests write access will raise
    an error if the first open was read-only. Release the read-only handle first, or open the writable instance first.
    The directory backend does not share a store. Each open creates its own independent `DirectoryStore` over the
    same filesystem tree.

!!! note

    `.daf.zarr.zip` archives written by this code do not carry the inline `consolidated_metadata` field in their
    root `zarr.json`, because the ZIP central directory plays the same enumeration role. Consequently, an
    `unzip foo.daf.zarr.zip -d foo.daf.zarr/` produces a directory whose root `zarr.json` lacks
    `consolidated_metadata`. Before exposing such a directory over HTTP, open it once locally with
    `ZarrDaf("foo.daf.zarr")` (any mode) so `ensure_consolidated_metadata!` builds it. Symmetrically, when ZarrDaf
    appends to a `.daf.zarr.zip` whose root `zarr.json` does have an inline `consolidated_metadata` (e.g. from a
    `zip -r` of a directory daf), the field is stripped from the rewritten root `zarr.json` so subsequent unzips
    can't see a stale snapshot.

!!! warning

    The in-place append to `consolidated_metadata.metadata` and the atomic stage-rename rewrite of root
    `zarr.json` assume a single writer at a time. The in-process Daf write lock serializes writers within one Julia
    process; opening the same `.daf.zarr` directory from multiple processes (or multiple machines, e.g. NFS) and
    writing concurrently can interleave rewrites and corrupt the consolidated metadata. Open writable from one
    process at a time.
"""
mutable struct ZarrDaf <: DafWriter
    name::AbstractString
    internal::Internal
    root::ZGroup
    mode::AbstractString
    path::AbstractString
    # Cached serialized form of `consolidated_metadata.metadata` (the inner `{<relative_path>: <full v3 metadata
    # blob>}` dict, see the module docstring). Mutated by `register_consolidated_node!` (byte-surgery append on
    # `set!`) and `refresh_consolidated_metadata!` (full rebuild on `delete!` / reorder). Always a valid JSON object
    # literal whose last byte is `}` so the byte-surgery insertion can locate the splice point in O(1). Empty for
    # backends that do not maintain consolidated metadata (`MmapZipStore`, `DictStore`).
    consolidated_metadata_bytes::Vector{UInt8}
    # The length of `consolidated_metadata_bytes`, and the size of the root `zarr.json`, when this `ZarrDaf` last
    # wrote that file. Both are 0 until it first writes it.
    flushed_consolidated_length::Int
    flushed_root_zarr_json_size::Int
    # Only used by a `DirectoryStore`: a chunk file smaller than this many KB is read into memory instead of mapped.
    min_mapped_kb::Int
end

function ZarrDaf(
    path::AbstractString,
    mode::AbstractString = "r";
    name::Maybe{AbstractString} = nothing,
    packed::Bool = false,
    min_mapped_kb::Maybe{Integer} = nothing,
)::Union{ZarrDaf, DafReadOnly}
    if startswith(path, "http://") || startswith(path, "https://")
        if min_mapped_kb !== nothing
            error("can't give min_mapped_kb for an http(s)://... ZarrDaf, which doesn't map its chunks: $(path)")
        end
        return open_http_zarr_daf(path, mode; name)
    end
    (is_read_only, create_if_missing, truncate_if_exists) = Formats.parse_mode(mode)
    (container_path, group_path, is_zip) = parse_zarr_path(path)
    if is_zip && min_mapped_kb !== nothing
        error("can't give min_mapped_kb for a zip-backed ZarrDaf, which maps the whole archive once: $(path)")
    end
    @assert min_mapped_kb === nothing || min_mapped_kb >= 0
    full_container_path = abspath(container_path)
    full_path = group_path === nothing ? full_container_path : full_container_path * "#/" * group_path

    shared_handle::Maybe{SharedMmapZipStoreHandle} = nothing
    if is_zip
        if truncate_if_exists && group_path !== nothing
            error(
                "can't truncate a sub-daf inside a zip-backed ZarrDaf; " *
                "the ZIP backend is append-only: $(full_path)",
            )
        end
        if !isfile(full_container_path) && !create_if_missing
            error("no such file: $(full_container_path)")
        end
        purge = truncate_if_exists && group_path === nothing

        shared_handle = acquire_shared_mmap_zip_store!(;
            container_path = full_container_path,
            is_read_only = is_read_only,
            create_if_missing = create_if_missing,
            truncate = purge,
            max_file_kb = DAF_ZARR_ZIP_MAX_FILE_KB,
        )
        store = shared_handle.store
    else
        @assert group_path === nothing
        if !isdir(full_container_path)
            if !create_if_missing
                error("no such directory: $(full_container_path)")
            end
        elseif truncate_if_exists
            remove_written_files(full_container_path; recursive = true)
        end
        store = Zarr.DirectoryStore(full_container_path)
    end

    zpath = group_path === nothing ? "" : String(group_path)
    root = try
        open_or_create_daf_group(store, zpath, full_path; is_read_only, create_if_missing)
    catch
        if !(store isa Zarr.DirectoryStore && cut_torn_root_zarr_json!(full_container_path))
            rethrow()
        end
        open_or_create_daf_group(store, zpath, full_path; is_read_only, create_if_missing)
    end

    if name === nothing && haskey(root.groups, SCALARS)
        scalars_group = root.groups[SCALARS]
        if haskey(scalars_group.arrays, "name")
            name = string(read_scalar_value(scalars_group.arrays["name"]))
        end
    end

    if name === nothing
        name = full_path
    end
    name = unique_name(name)

    internal = if shared_handle === nothing
        Internal(; is_frozen = is_read_only, packed_default = packed)
    else
        Internal(;
            is_frozen = is_read_only,
            data_lock = shared_handle.data_lock,
            packed_default = packed,
            shared_resource = shared_handle,
        )
    end
    daf = ZarrDaf(
        name,
        internal,
        root,
        mode,
        full_path,
        Vector{UInt8}("{}"),
        0,
        0,
        Int(something(min_mapped_kb, DAF_ZARR_MIN_MAPPED_KB)),
    )
    strip_zarr_zip_consolidated_metadata!(daf)
    ensure_consolidated_metadata!(daf)
    @debug "Daf: $(brief(daf)) root: $(root)" _group = :daf_repos
    if is_read_only
        return read_only(daf)
    else
        return daf
    end
end

function open_http_zarr_daf(url::AbstractString, mode::AbstractString; name::Maybe{AbstractString})::DafReadOnly
    if mode != "r"
        error("can't open an http(s)://... ZarrDaf in mode: $(mode); the HTTP backend is read-only: $(url)")
    end
    http_store = Zarr.HTTPStore(String(url))
    root_zarr_bytes = try
        http_store["", "zarr.json"]
    catch exception
        error("failed to fetch remote zarr group: $(url)/zarr.json\n" * "underlying error: $(exception)")  # UNTESTED
    end
    if root_zarr_bytes === nothing
        error("failed to fetch remote zarr group: $(url)/zarr.json")
    end
    root_metadata = JSON.parse(String(copy(root_zarr_bytes)); dicttype = Dict{String, Any})::Dict{String, Any}  # NOJET
    if !(get(root_metadata, "node_type", "") == "group")
        error("not a zarr group: $(url)")
    end
    consolidated_field = get(root_metadata, "consolidated_metadata", nothing)
    if !(consolidated_field isa AbstractDict) ||
       get(consolidated_field, "kind", "") != "inline" ||
       !(get(consolidated_field, "metadata", nothing) isa AbstractDict)
        error(
            "remote zarr group lacks an inline `consolidated_metadata` field: $(url)\n" *
            "expose the directory after any `ZarrDaf(...)` open on a writable filesystem so the field is built",
        )
    end
    inline_metadata = consolidated_field["metadata"]::AbstractDict

    # Zarr.jl's `ConsolidatedStore` finds the arrays and their metadata in `"metadata"`, under zarr-python's flat path
    # keys (`<path>`). It finds the attributes under the key shape `<path>/zarr.json`. So the metadata is given both
    # ways, and the root group's own metadata is injected under `"zarr.json"` (with the `consolidated_metadata` field
    # stripped so the consolidated dict the parent store sees doesn't recurse on itself).
    cons_dict = Dict{String, Any}("metadata" => inline_metadata)
    root_metadata_without_field = copy(root_metadata)
    delete!(root_metadata_without_field, "consolidated_metadata")
    cons_dict["zarr.json"] = root_metadata_without_field
    for (path, blob) in inline_metadata
        cons_dict["$(path)/zarr.json"] = blob
    end

    consolidated_store = Zarr.ConsolidatedStore(http_store, "", cons_dict)
    root = try
        Zarr.zopen(consolidated_store, "r"; zarr_format = 3)  # NOJET
    catch exception
        error("failed to open remote zarr group: $(url)\n" * "underlying error: $(exception)")  # UNTESTED
    end
    if !(root isa ZGroup)
        error("not a zarr group: $(url)")  # UNTESTED
    end
    if !haskey(zarr_group_attrs(root), DAF_KEY)
        error("not a daf data set: $(url)")  # UNTESTED
    end
    verify_daf(root, url)
    if name === nothing && haskey(root.groups, SCALARS)
        scalars_sub = root.groups[SCALARS]
        if haskey(scalars_sub.arrays, "name")
            name = string(read_scalar_value(scalars_sub.arrays["name"]))
        end
    end
    if name === nothing
        name = String(url)
    end
    name = unique_name(name)
    daf = ZarrDaf(
        name,
        Internal(; is_frozen = true),
        root,
        "r",
        String(url),
        Vector{UInt8}("{}"),
        0,
        0,
        DAF_ZARR_MIN_MAPPED_KB,
    )
    @debug "Daf: $(brief(daf)) root: $(root)" _group = :daf_repos
    return read_only(daf)
end

"""
    ZarrDaf(; [name::Maybe{AbstractString} = nothing, packed::Bool = false])::ZarrDaf

In-memory [`ZarrDaf`](@ref) backed by a fresh `Zarr.DictStore`. The data lives in process memory as a
dictionary of chunk byte buffers, with no filesystem path. Reads of flat properties are zero-copy.
The returned arrays share the stored chunk buffers. These arrays keep their buffers alive, so they
stay valid after the property is overwritten or deleted. Always writable; wrap in `read_only(daf)`
if read-only access is required.

Prefer [`MemoryDaf`](@ref DataAxesFormats.MemoryFormat.MemoryDaf) for the common "scratch data set in
RAM" case: it stores typed arrays directly. Reach for this in-memory `ZarrDaf` only when downstream
code specifically requires a Zarr group (e.g. handing the `root` to a non-`Daf`-aware Zarr
consumer), or for building a data set in memory before dumping it to a `.daf.zarr` directory or
`.daf.zarr.zip` archive without re-encoding.
"""
function ZarrDaf(; name::Maybe{AbstractString} = nothing, packed::Bool = false)::ZarrDaf
    store = Zarr.DictStore()
    root = create_fresh_daf_group(store, "")
    if name === nothing
        name = "memory"  # UNTESTED
    end
    name = unique_name(name)
    daf = ZarrDaf(
        name,
        Internal(; is_frozen = false, packed_default = packed),
        root,
        "w+",
        "<memory>",
        Vector{UInt8}("{}"),
        0,
        0,
        DAF_ZARR_MIN_MAPPED_KB,
    )
    @debug "Daf: $(brief(daf)) root: $(root)" _group = :daf_repos
    return daf
end

# Parse the user-facing `path` into `(container_path, group_path, is_zip)`. Three valid forms:
#   foo.daf.zarr              -> (foo.daf.zarr,      nothing, false)  # directory
#   foo.daf.zarr.zip          -> (foo.daf.zarr.zip,  nothing, true)   # singular ZIP, no group
#   foo.dafs.zarr.zip#/group  -> (foo.dafs.zarr.zip, "group", true)   # plural ZIP, group required
# The two ZIP forms are recognized by `parse_zip_archive_path`, which also rejects the
# cardinality near-misses with explicit errors: a `#/group` fragment on a `.daf.zarr.zip`
# path, and a bare `.dafs.zarr.zip` path with no `#/group`. Only the directory form
# `.daf.zarr` is local to ZarrDaf. Anything else is a hard error.
function parse_zarr_path(path::AbstractString)::Tuple{String, Maybe{String}, Bool}
    zip_match = parse_zip_archive_path(
        path;
        single_daf_suffix = ".daf.zarr.zip",
        multi_dafs_suffix = ".dafs.zarr.zip",
        multi_dafs_marker = ".dafs.zarr.zip#/",
        format_name = "ZarrDaf",
    )
    if zip_match !== nothing
        (container_path, group_path) = zip_match
        return (container_path, group_path, true)
    end
    if endswith(path, ".daf.zarr")
        return (String(path), nothing, false)
    end
    return error(
        "can't parse as ZarrDaf path: $(path)\n" *
        "expected one of: <stem>.daf.zarr, <stem>.daf.zarr.zip, <stem>.dafs.zarr.zip#/<group>",
    )
end

# Return `group`'s on-disk attributes. For most stores this is just `group.attrs`, but `Zarr.ConsolidatedStore`
# in Zarr.jl 0.10 populates `group.attrs` from the v2 `.zattrs` key (which never appears in v3 stores), so for
# that store we extract the attributes directly from the consolidated `zarr.json` entry. Drops the second
# branch when Zarr.jl ships a v3-correct `getattrs(::ConsolidatedStore)`.
function zarr_group_attrs(group::ZGroup)::AbstractDict
    storage = group.storage
    if storage isa Zarr.ConsolidatedStore
        json_key = Zarr._unconcpath(storage, group.path, "zarr.json")
        if !haskey(storage.cons, json_key)
            # `refresh_consolidated_metadata!` always writes every group's `zarr.json` into the consolidated entry,
            # so this branch fires only for a malformed or partial snapshot.
            return Dict{String, Any}()  # UNTESTED
        end
        return get(storage.cons[json_key], "attributes", Dict{String, Any}())
    end
    return group.attrs
end

function open_or_create_daf_group(
    store::Zarr.AbstractStore,
    zpath::AbstractString,
    full_path::AbstractString;
    is_read_only::Bool,
    create_if_missing::Bool,
)::ZGroup
    if Zarr.is_zgroup(Zarr.ZarrFormat(3), store, zpath)  # NOJET
        root =
            Zarr.zopen_noerr(store, is_read_only ? "r" : "w", Zarr.ZarrFormat(3); path = zpath, fill_as_missing = false)
        if !(root isa ZGroup)
            error("not a daf zarr group: $(full_path)")  # UNTESTED
        end
        if haskey(zarr_group_attrs(root), DAF_KEY)
            verify_daf(root, full_path)
        elseif create_if_missing
            create_daf(root)
        else
            error("not a daf data set: $(full_path)")
        end
        return root
    end
    if Zarr.is_zgroup(Zarr.ZarrFormat(2), store, zpath)
        error(chomp("""
                    Zarr v2 store at: $(full_path)
                    DataAxesFormats requires a Zarr v3 store.
                    Convert via `python -m zarr v2_to_v3 <path>` (zarr-python 3.1.2+),
                    then reopen.
                    """))
    end
    if !create_if_missing
        error("not a zarr group: $(full_path)")
    end
    root = create_fresh_daf_group(store, String(zpath))
    return root
end

# Build a fresh `Daf` root group: a v3 Zarr group at `path` in `store` whose `daf` attribute marks it as
# Daf-formatted, plus the four required sub-groups. The `daf` attribute is set at group-creation time so
# the entire root metadata lands in a single store write. This is required for append-only stores like
# `MmapZipStore`, which reject overwrites of the just-written `zarr.json`.
function create_fresh_daf_group(store::Zarr.AbstractStore, path::AbstractString)::ZGroup
    attrs = Dict{String, Any}(DAF_KEY => [Int(MAJOR_VERSION), Int(MINOR_VERSION)])
    root = zgroup(store, String(path), Zarr.ZarrFormat(3); attrs)
    zgroup(root, SCALARS)
    zgroup(root, AXES)
    zgroup(root, VECTORS)
    zgroup(root, MATRICES)
    return root
end

# Adopt an existing v3 group at `root` as a `Daf` root by adding the `daf` attribute and the four required
# sub-groups. Used when the path already contains a non-Daf v3 group and the caller asked for create-if-missing.
# Writes the attribute via `Zarr.writeattrs`, which read-modify-writes `zarr.json`; this path is unsupported on
# append-only stores (e.g. `MmapZipStore`) and the underlying setindex! will throw a clear error there.
function create_daf(root::ZGroup)::Nothing
    root.attrs[DAF_KEY] = [Int(MAJOR_VERSION), Int(MINOR_VERSION)]
    Zarr.writeattrs(root.zarr_format, root.storage, root.path, root.attrs)

    zgroup(root, SCALARS)
    zgroup(root, AXES)
    zgroup(root, VECTORS)
    zgroup(root, MATRICES)

    return nothing
end

function verify_daf(root::ZGroup, full_path::AbstractString)::Nothing
    version = zarr_group_attrs(root)[DAF_KEY]
    if !(version isa AbstractVector) || length(version) != 2
        error(chomp("""  # UNTESTED
                    malformed daf version marker: $(version)
                    expected: [major, minor]
                    in daf zarr group: $(full_path)
                    """))
    end
    major = Int(version[1])
    minor = Int(version[2])
    if major != MAJOR_VERSION || minor > MINOR_VERSION
        error(chomp("""
                    incompatible format version: $(major).$(minor)
                    the code supports version: $(MAJOR_VERSION).$(MINOR_VERSION)
                    in daf zarr group: $(full_path)
                    """))
    end
    return nothing
end

# A ZIP archive is append-only, so its marker can't be raised. A directory's root `zarr.json` also holds the
# consolidated metadata, so it is rewritten together with it.
function Formats.format_raise_version!(daf::ZarrDaf)::Bool
    version = zarr_group_attrs(daf.root)[DAF_KEY]
    if Int(version[2]) >= MINOR_VERSION
        return true
    end

    storage = daf.root.storage
    if storage isa MmapZipStore
        return false
    end

    daf.root.attrs[DAF_KEY] = [Int(MAJOR_VERSION), Int(MINOR_VERSION)]
    if storage isa Zarr.DirectoryStore
        write_root_zarr_json!(daf)
    else
        Zarr.writeattrs(daf.root.zarr_format, storage, daf.root.path, daf.root.attrs)  # UNTESTED
    end
    return true
end

function Readers.is_leaf(::ZarrDaf)::Bool
    return true
end

function Readers.is_leaf(::Type{ZarrDaf})::Bool
    return true
end

function Readers.complete_path(daf::ZarrDaf)::Maybe{AbstractString}
    return daf.path
end

function Formats.format_description_header(
    daf::ZarrDaf,
    indent::AbstractString,
    lines::Vector{String};
    deep::Bool,  # NOLINT
)::Nothing
    @assert Formats.has_data_read_lock(daf)
    push!(lines, "$(indent)type: ZarrDaf")
    push!(lines, "$(indent)path: $(daf.path)")
    push!(lines, "$(indent)mode: $(daf.mode)")
    return nothing
end

function scalars_group(daf::ZarrDaf)::ZGroup
    return daf.root.groups[SCALARS]
end

function axes_group(daf::ZarrDaf)::ZGroup
    return daf.root.groups[AXES]
end

function vectors_group(daf::ZarrDaf)::ZGroup
    return daf.root.groups[VECTORS]
end

function matrices_group(daf::ZarrDaf)::ZGroup
    return daf.root.groups[MATRICES]
end

function is_writable(daf::ZarrDaf)::Bool
    return daf.mode != "r"
end

function chunk_key(array::ZArray, suffix::AbstractString)::String
    array_key = lstrip(array.path, '/')
    return isempty(array_key) ? String(suffix) : array_key * '/' * String(suffix)
end

# Single-chunk-uncompressed chunk filename for a 1D array. Used by the flat (single-chunk) read fast path.
function single_chunk_vector_suffix(array::ZArray)::String
    return Zarr.citostring(array.metadata.chunk_key_encoding, CartesianIndex(1))
end

# Single-chunk-uncompressed chunk filename for a 2D array. Used by the flat (single-chunk) read fast path and the
# post-fill CRC patch on the ZIP backend.
function single_chunk_matrix_suffix(array::ZArray)::String
    return Zarr.citostring(array.metadata.chunk_key_encoding, CartesianIndex(1, 1))
end

# Create a Zarr array for a dense property, numeric or `String`. Falls back to a single-chunk uncompressed encoding when
# `chunks_for` returns `nothing`; otherwise applies the codec from `DAF_PACKED_COMPRESSION` /
# `DAF_PACKED_COMPRESSION_LEVEL`. Callers fill data into the returned `ZArray` afterward.
function dense_zcreate(
    ::Type{T},
    group::ZGroup,
    name::AbstractString,
    shape::NTuple{N, Int};
    is_packed::Bool,
)::ZArray{String, N} where {N, T <: AbstractString}
    inner_chunks = chunks_for(shape, String; is_packed)
    if inner_chunks === nothing
        return string_zcreate(group, name, shape)
    else
        return sharded_zcreate(String, group, name, shape, inner_chunks, v3_bytes_codecs_for(compressor_for(), String))
    end
end

function dense_zcreate(
    ::Type{T},
    group::ZGroup,
    name::AbstractString,
    shape::NTuple{N, Int};
    is_packed::Bool,
)::ZArray{T, N} where {T, N}
    inner_chunks = chunks_for(shape, T; is_packed)
    if inner_chunks === nothing
        return numeric_zcreate(T, group, name, shape)
    else
        return sharded_zcreate(T, group, name, shape, inner_chunks, v3_bytes_codecs_for(compressor_for(), T))
    end
end

# Predicate: does the metadata of `array` describe a sharded (packed) v3 array? Used to gate the dual-format
# write path against the plain `array[:] = data` path used for flat arrays.
function is_sharded_zarray(array::ZArray)::Bool
    return array.metadata.pipeline.array_bytes isa Zarr.Codecs.V3Codecs.ShardingCodec
end

# Write `data` into the shard file backing a sharded `ZArray` using the dual-format [`IncrementalShardWriter`](@ref),
# so the on-disk bytes are simultaneously a valid Zarr v3 sharded array AND a valid ZIP archive. Replaces
# `array[:] = data` for packed properties in `ZarrDaf` write paths.
function write_packed_shard!(array::ZArray{T, N}, data::AbstractArray{T, N})::Nothing where {T, N}
    @assert is_sharded_zarray(array)
    @assert size(data) == size(array)
    sharding_codec = array.metadata.pipeline.array_bytes
    inner_chunk_shape = sharding_codec.chunk_shape
    chunks_per_shard = Zarr.Codecs.V3Codecs.calculate_chunks_per_shard(size(array), inner_chunk_shape)
    chunk_key_str = chunk_key(array, single_chunk_suffix(array))
    raw_bytes_bound = shard_raw_bytes_bound(data, inner_chunk_shape, prod(chunks_per_shard))
    sink = open_dual_shard_sink(array.storage, chunk_key_str, chunks_per_shard, raw_bytes_bound)
    writer = IncrementalShardWriter(
        sink,
        sharding_codec.codecs,
        sharding_codec.index_codecs,
        shard_fill_value(T),
        chunks_per_shard,
    )
    write_shard_data!(writer, data, inner_chunk_shape)
    finalize_shard!(writer)
    return nothing
end

# Open a sink for [`write_packed_shard!`](@ref). The sink type depends on the underlying Zarr store: `DirectoryStore`
# gets an `IOStream` over the chunk file; `MmapZipStore` gets an [`MmapShardRegion`](@ref) over a freshly-reserved
# outer-zip entry; `DictStore` gets a [`DictStoreSink`](@ref) that writes the accumulated bytes back into the dict
# on `close`. The `raw_bytes_bound` (see [`shard_raw_bytes_bound`](@ref)) sizes the reserved entry.
function open_dual_shard_sink(storage::Zarr.DirectoryStore, chunk_key_str::AbstractString, ::Tuple, ::Integer)
    chunk_path = joinpath(storage.folder, chunk_key_str)
    mkpath(dirname(chunk_path))
    return open(chunk_path, "w")
end

function open_dual_shard_sink(
    storage::MmapZipStore,
    chunk_key_str::AbstractString,
    chunks_per_shard::Tuple,
    raw_bytes_bound::Integer,
)::MmapShardRegion
    return reserve_mmap_shard_region(storage, chunk_key_str, prod(chunks_per_shard), raw_bytes_bound)
end

function open_dual_shard_sink(storage::Zarr.DictStore, chunk_key_str::AbstractString, ::Tuple, ::Integer)::DictStoreSink
    return DictStoreSink(storage, String(chunk_key_str), InMemorySink())
end

# Sink wrapper around an [`InMemorySink`](@ref) that flushes the accumulated bytes into a `Zarr.DictStore` entry on
# close. Used by [`write_packed_shard!`](@ref) when the array lives in an in-memory `DictStore`.
struct DictStoreSink
    store::Zarr.DictStore
    key::String
    inner::InMemorySink
end

position_in_sink(sink::DictStoreSink)::UInt64 = position_in_sink(sink.inner)
seek_in_sink!(sink::DictStoreSink, offset::UInt64)::Nothing = seek_in_sink!(sink.inner, offset)
write_to_sink!(sink::DictStoreSink, bytes::AbstractVector{UInt8})::Nothing = write_to_sink!(sink.inner, bytes)

function Base.close(sink::DictStoreSink)::Nothing
    sink.store[sink.key] = take_bytes!(sink.inner)
    return nothing
end

# Convenience: write `data` into `array`, picking the dual-format shard writer for sharded (packed) arrays and
# Zarr.jl's plain `setindex!` for flat (unpacked) arrays. Used everywhere `ZarrDaf` populates an array whose
# shardedness depends on `chunks_for(...; is_packed)`. Permissive in `data`'s eltype: a string `array[T=String]`
# typically receives a `SubString` matrix, so coerce when the eltypes differ.
function write_dense_data!(array::ZArray, data::AbstractArray)::Nothing
    T = eltype(array)
    if is_sharded_zarray(array)
        write_packed_shard!(array, eltype(data) === T ? data : T.(data))
    elseif array.storage isa Zarr.DirectoryStore && can_mmap(array)
        # The chunk file holds the values as they are in memory, so it is written directly with its pages cached.
        chunk_path = joinpath(array.storage.folder, chunk_key(array, single_chunk_suffix(array)))
        mkpath(dirname(chunk_path))
        write_file_with_cached_pages(chunk_path, eltype(data) === T ? data : T.(data))
    else
        setindex!(array, data, ntuple(_ -> Colon(), ndims(array))...)  # NOJET
    end
    return nothing
end

# The chunk of the flat `array`, for filling in place, as `array_as_vector` or `array_as_matrix` returns it, and its
# cache group. For a `DirectoryStore` array that can be mapped, the chunk file is created with its pages cached, unless
# it is smaller than the `min_mapped_kb` of the `daf`, in which case the chunk is a zeroed array in memory (`nothing`,
# as for any fresh buffer), written to the file by [`finalize_chunk!`](@ref). Otherwise, the last element is set to a
# non-fill value, so Zarr writes the chunk, which is then returned as usual.
function reserved_chunk(
    daf::ZarrDaf,
    array::ZArray{T, N},
)::Tuple{AbstractArray{T, N}, Maybe{Formats.CacheGroup}} where {T, N}
    storage = array.storage
    if storage isa Zarr.DirectoryStore && can_mmap(array) && !isempty(array)
        if !is_mapped_chunk(daf, array)
            return (zeros(T, size(array)), nothing)
        end
        chunk_path = joinpath(storage.folder, chunk_key(array, single_chunk_suffix(array)))
        mkpath(dirname(chunk_path))
        return (mmap_new_file_with_small_pages(chunk_path, Array{T, N}, size(array)), Formats.MappedData)
    end
    if !isempty(array)
        array[size(array)...] = oneunit(T)
    end
    return N == 1 ? array_as_vector(daf, array) : array_as_matrix(daf, array)
end

# Finish a chunk that was filled in place with the `filled` array: send its data to the server in the background in a
# `DirectoryStore` (or write the `filled` array to its file, if [`reserved_chunk`](@ref) gave it in memory), or patch
# its CRC in a ZIP store.
function finalize_chunk!(daf::ZarrDaf, array::ZArray, chunk_suffix::AbstractString, filled::AbstractArray)::Nothing
    storage = array.storage
    key = chunk_key(array, chunk_suffix)
    if storage isa MmapZipStore
        if haskey(storage.name_to_index, key)
            patch_mmap_zip_entry_crc!(storage, key)
        end
    elseif storage isa Zarr.DirectoryStore
        if !isempty(array) && !is_mapped_chunk(daf, array)
            write_dense_data!(array, filled)
        else
            sync_in_background(joinpath(storage.folder, key))
        end
    end
    return nothing
end

# Whether the chunk file of the flat `array` in a `DirectoryStore` is memory-mapped, rather than read into memory.
function is_mapped_chunk(daf::ZarrDaf, array::ZArray)::Bool
    return length(array) * sizeof(eltype(array)) >= daf.min_mapped_kb * 1024
end

# Drop a stale `consolidated_metadata` field from the root `zarr.json` of a ZIP-backed `ZarrDaf` on writable open.
# A field surviving from `zip -r` of a previous `DirectoryStore` daf would go stale on the next append; ZarrDaf-Zip
# doesn't maintain consolidated metadata (the central directory is the index). Strip is remove + append; the old
# entry's data region remains as orphan bytes.
function strip_zarr_zip_consolidated_metadata!(daf::ZarrDaf)::Nothing
    storage = daf.root.storage
    if !(storage isa MmapZipStore) || !is_writable(daf)
        return nothing
    end
    prefix = daf.root.path
    key = isempty(prefix) ? "zarr.json" : prefix * "/zarr.json"
    raw = storage[prefix, "zarr.json"]
    if raw === nothing
        return nothing  # UNTESTED
    end
    parsed = JSON.parse(String(copy(raw)); dicttype = Dict{String, Any})::Dict{String, Any}
    if !haskey(parsed, "consolidated_metadata")
        return nothing
    end
    delete!(parsed, "consolidated_metadata")
    io = IOBuffer()
    JSON.print(io, parsed)
    remove_entries_from_central_directory!(storage, [key])
    storage[key] = take!(io)
    return nothing
end

function refresh_consolidated_metadata!(daf::ZarrDaf)::Nothing
    storage = daf.root.storage
    if !(storage isa Zarr.DirectoryStore)
        return nothing
    end
    daf.consolidated_metadata_bytes = build_consolidated_metadata_bytes(daf.root)
    write_root_zarr_json!(daf)
    return nothing
end

# Append a single entry to `daf.consolidated_metadata_bytes` in place, over its trailing `}`. `path` is the new node's
# path relative to the root group (no leading slash, no `/zarr.json` suffix); `descriptor` is the JSON bytes of that
# node's full v3 metadata blob (matching what `zarr.json` for that node holds on disk). The caller is expected to call
# [`flush_consolidated_metadata!`](@ref) once after all node registrations to commit the new state to disk. Use
# multiple `register_consolidated_node!` calls in sequence for multi-node operations (sparse property writes that
# create a sub-group + sub-arrays, `add_axis` that creates several groups) followed by a single flush. Per-call work is
# O(size of the new descriptor); rebuild of the cache is O(N) and done only on `delete!`/reorder via
# [`refresh_consolidated_metadata!`](@ref).
function register_consolidated_node!(daf::ZarrDaf, path::AbstractString, descriptor::AbstractVector{UInt8})::Nothing
    storage = daf.root.storage
    if !(storage isa Zarr.DirectoryStore)
        return nothing
    end
    cached = daf.consolidated_metadata_bytes
    @assert !isempty(cached) && cached[end] == UInt8('}')
    pop!(cached)
    if length(cached) > 1
        push!(cached, UInt8(','))
    end
    append!(cached, codeunits(JSON.json(String(path))))
    push!(cached, UInt8(':'))
    append!(cached, descriptor)
    push!(cached, UInt8('}'))
    return nothing
end

# Register every node in a freshly-written subtree rooted at `prefix` (a `ZGroup` whose ancestors already exist in the
# cache). Used by sparse property writes (sub-group + `nzind`/`nzval` sub-arrays) and `add_axis` (one new group per
# axis, recursive into the matrices cross-product). This only updates the cache. The caller invokes
# [`flush_consolidated_metadata!`](@ref) once at the end.
function register_consolidated_subtree!(daf::ZarrDaf, prefix::AbstractString, group::ZGroup)::Nothing
    storage = daf.root.storage
    if !(storage isa Zarr.DirectoryStore)
        return nothing
    end
    register_consolidated_node!(daf, prefix, zgroup_metadata_bytes(group))
    for (name, subgroup) in pairs(group.groups)
        register_consolidated_subtree!(daf, "$(prefix)/$(name)", subgroup)
    end
    for (name, array) in pairs(group.arrays)
        register_consolidated_node!(daf, "$(prefix)/$(name)", Vector{UInt8}(JSON.json(array.metadata)))
    end
    return nothing
end

# Commit the current `daf.consolidated_metadata_bytes` cache to the root `zarr.json`. Called once at the end of any
# `set!` (after one or more `register_consolidated_node!` / `register_consolidated_subtree!` calls) and at the end of
# `refresh_consolidated_metadata!`. If only entries were appended since this `ZarrDaf` last wrote the file, they are
# appended to it in place, so a series of `set!` costs O(1) each. Otherwise the whole file is rewritten.
function flush_consolidated_metadata!(daf::ZarrDaf)::Nothing
    storage = daf.root.storage
    if !(storage isa Zarr.DirectoryStore)
        return nothing
    end
    if !append_root_zarr_json!(daf)
        write_root_zarr_json!(daf)
    end
    return nothing
end

# Write the entries appended to `daf.consolidated_metadata_bytes` since this `ZarrDaf` last wrote the root `zarr.json`
# over that file's closing `}}}`, in one write. Returns `false`, writing nothing, unless the file is still the one it
# last wrote: same size, ending with `}}}`.
function append_root_zarr_json!(daf::ZarrDaf)::Bool
    flushed_size = daf.flushed_root_zarr_json_size
    flushed_length = daf.flushed_consolidated_length
    cached = daf.consolidated_metadata_bytes
    if flushed_size == 0 || length(cached) < flushed_length
        return false
    end
    target_path = root_zarr_json_path(daf)
    if filesize(target_path) != flushed_size
        return false
    end

    # The bytes before the cached `}` at `flushed_length` are unchanged, and that `}` is the file's first closing `}`.
    appended = Vector{UInt8}(undef, length(cached) - flushed_length + 3)
    copyto!(appended, 1, cached, flushed_length, length(cached) - flushed_length + 1)
    appended[end - 1] = UInt8('}')
    appended[end] = UInt8('}')
    is_appended = open(target_path, "r+") do io
        seek(io, flushed_size - 3)
        if read(io, 3) != codeunits("}}}")
            return false  # UNTESTED
        end
        seek(io, flushed_size - 3)
        write(io, appended)
        return true
    end
    if is_appended
        daf.flushed_root_zarr_json_size = flushed_size - 3 + length(appended)
        daf.flushed_consolidated_length = length(cached)
    end
    return is_appended
end

function root_zarr_json_path(daf::ZarrDaf)::String
    storage = daf.root.storage
    @assert storage isa Zarr.DirectoryStore
    return joinpath(storage.folder, lstrip(daf.root.path, '/'), "zarr.json")
end

# Walk the in-memory ZGroup tree and emit a JSON object literal mapping each child node's relative path to its full
# v3 metadata blob. This is the on-disk shape that `zarr-python`'s `ConsolidatedMetadata.from_dict` expects under
# `consolidated_metadata.metadata`. Group entries carry `{"zarr_format":3,"node_type":"group","attributes":<...>}`;
# array entries serialize the underlying `Zarr.MetadataV3` directly (which `JSON.print` already encodes as the
# canonical v3 array zarr.json shape). Sort order is not required for interop; we visit in `pairs(...)` order.
function build_consolidated_metadata_bytes(root::ZGroup)::Vector{UInt8}
    io = IOBuffer()
    write(io, UInt8('{'))
    first = Ref(true)
    walk_zgroup_subtree(io, root, ""; first)
    write(io, UInt8('}'))
    return take!(io)
end

function walk_zgroup_subtree(io::IO, group::ZGroup, prefix::AbstractString; first::Ref{Bool})::Nothing
    if !isempty(prefix)
        if !first[]
            write(io, UInt8(','))
        end
        first[] = false
        JSON.print(io, prefix)
        write(io, UInt8(':'))
        write(io, zgroup_metadata_bytes(group))
    end
    for (name, subgroup) in pairs(group.groups)
        sub_path = isempty(prefix) ? String(name) : "$(prefix)/$(name)"
        walk_zgroup_subtree(io, subgroup, sub_path; first)
    end
    for (name, array) in pairs(group.arrays)
        sub_path = isempty(prefix) ? String(name) : "$(prefix)/$(name)"
        if !first[]
            write(io, UInt8(','))
        end
        first[] = false
        JSON.print(io, sub_path)
        write(io, UInt8(':'))
        JSON.print(io, array.metadata)
    end
    return nothing
end

# Build a v3 group metadata JSON blob for a `ZGroup`. The on-disk form is `{"zarr_format":3,"node_type":"group"}`
# plus an optional `"attributes"` field; we omit `attributes` when empty for byte-identity with what `zarr-python`'s
# default group serializer emits.
function zgroup_metadata_bytes(group::ZGroup)::Vector{UInt8}
    io = IOBuffer()
    write(io, "{\"zarr_format\":3,\"node_type\":\"group\"")
    # Only the root group carries `attributes` (the `daf` marker), and `walk_zgroup_subtree` skips the root, so this
    # function is always called for a sub-group whose `attrs` are empty under daf-only writes. The branch is kept for
    # correctness against foreign tools that may have decorated a sub-group with attributes.
    if !isempty(group.attrs)
        write(io, ",\"attributes\":")  # UNTESTED
        JSON.print(io, group.attrs)  # UNTESTED
    end
    write(io, UInt8('}'))
    return take!(io)
end

# Atomically rewrite the root `zarr.json` of `daf` with the current attributes plus the cached consolidated metadata
# bytes embedded under `consolidated_metadata.metadata`. Stages to a `.new` sibling and `rename(2)`s on top so
# concurrent readers never observe a torn file. `JSON.print` and `Base.Filesystem.rename` propagate any I/O failure
# as a hard error to the caller.
function write_root_zarr_json!(daf::ZarrDaf)::Nothing
    target_path = root_zarr_json_path(daf)
    staging_path = target_path * ".new"
    open(staging_path, "w") do io
        write(io, "{\"zarr_format\":3,\"node_type\":\"group\",\"attributes\":")
        JSON.print(io, daf.root.attrs)
        write(io, CONSOLIDATED_METADATA_PREFIX)
        write(io, daf.consolidated_metadata_bytes)
        write(io, "}}")
        return nothing
    end
    Base.Filesystem.rename(staging_path, target_path)
    daf.flushed_consolidated_length = length(daf.consolidated_metadata_bytes)
    daf.flushed_root_zarr_json_size = filesize(target_path)
    return nothing
end

const CONSOLIDATED_METADATA_PREFIX =
    ",\"consolidated_metadata\":{\"kind\":\"inline\"," * "\"must_understand\":false,\"metadata\":"

# Cut the consolidated metadata out of a root `zarr.json` under `container_path` that doesn't parse, as a crash during
# an in-place append leaves it. The group's attributes come before the consolidated metadata and are never appended
# to, so they survive. The open then rebuilds the consolidated metadata from the tree. Returns whether it cut anything.
function cut_torn_root_zarr_json!(container_path::AbstractString)::Bool
    target_path = joinpath(container_path, "zarr.json")
    if !isfile(target_path)
        return false
    end
    bytes = read(target_path)
    is_parseable = false
    try
        JSON.parse(String(copy(bytes)))
        is_parseable = true
    catch
        # A torn append falls through to the cut.
    end
    if is_parseable
        return false
    end
    prefix_range = findfirst(codeunits(CONSOLIDATED_METADATA_PREFIX), bytes)
    if prefix_range === nothing
        return false  # UNTESTED
    end
    staging_path = target_path * ".new"
    open(staging_path, "w") do io
        write(io, @view bytes[1:(first(prefix_range) - 1)])
        write(io, UInt8('}'))
        return nothing
    end
    Base.Filesystem.rename(staging_path, target_path)
    return true
end

# Lazy bootstrap of inline consolidated metadata on every `ZarrDaf` open, mirroring `FilesFormat.ensure_metadata_json!`.
# Only the `DirectoryStore` backend has a root `zarr.json` that we rewrite. The ZIP backend's central directory plays
# the same enumeration role, and `DictStore` lives in memory, so this is a no-op for every other backend. Always
# populates `daf.consolidated_metadata_bytes` from the in-memory ZGroup tree so the byte-surgery `register_*` helpers
# observe the correct prior state on the first `set!`. Only writes the on-disk root `zarr.json` if the existing file
# lacks a structurally valid `consolidated_metadata.metadata` field, so read-only opens of a directory whose field is
# already present do not mutate the filesystem. If the existing field is missing or torn (e.g. a crashed write or a
# `zip -r`-bundled directory unzipped fresh), the rebuild is best-effort: it fails silently for read-only mode (so a
# frozen filesystem still opens) and rethrows for writable mode.
function ensure_consolidated_metadata!(daf::ZarrDaf)::Nothing
    storage = daf.root.storage
    if !(storage isa Zarr.DirectoryStore)
        return nothing
    end
    daf.consolidated_metadata_bytes = build_consolidated_metadata_bytes(daf.root)
    if root_zarr_has_valid_consolidated_metadata(daf)
        return nothing
    end
    try
        flush_consolidated_metadata!(daf)
    catch
        if daf.mode == "r"  # UNTESTED
            return nothing  # UNTESTED
        end
        rethrow()  # UNTESTED
    end
    return nothing
end

# Read root `zarr.json` and check that it carries a structurally valid inline consolidated metadata field. Used by
# [`ensure_consolidated_metadata!`](@ref) to skip the redundant rewrite when the on-disk file already has the field.
function root_zarr_has_valid_consolidated_metadata(daf::ZarrDaf)::Bool
    storage = daf.root.storage
    raw = storage[daf.root.path, "zarr.json"]
    if raw === nothing
        return false  # UNTESTED
    end
    parsed = try
        JSON.parse(String(copy(raw)); dicttype = Dict{String, Any})::Dict{String, Any}
    catch
        return false  # UNTESTED
    end
    consolidated = get(parsed, "consolidated_metadata", nothing)
    if !(consolidated isa AbstractDict)
        return false
    end
    metadata = get(consolidated, "metadata", nothing)
    return metadata isa AbstractDict
end

# The single chunk of the flat 1-D `array` and its cache group, or `nothing` if it can't be read in place. A chunk file
# in a `DirectoryStore` is memory-mapped, unless it is smaller than the `min_mapped_kb` of the `daf`, in which case it
# is read into memory.
function try_flat_vector_chunk(daf::ZarrDaf, array::ZArray{T})::Maybe{Tuple{Vector{T}, Formats.CacheGroup}} where {T}
    storage = array.storage
    key = chunk_key(array, single_chunk_vector_suffix(array))
    if storage isa Zarr.DirectoryStore
        chunk_path = joinpath(storage.folder, key)
        if !isfile(chunk_path)
            return nothing
        end
        if is_mapped_chunk(daf, array)
            mode = is_writable(daf) ? "r+" : "r"
            return (mmap_with_small_pages(chunk_path, Vector{T}, length(array); mode), Formats.MappedData)
        else
            return (read_file_with_cached_pages(chunk_path, Vector{T}, length(array)), Formats.MemoryData)
        end
    end
    if storage isa MmapZipStore
        return mapped_or_nothing(try_mmap_entry_as(storage, key, T, length(array)))
    end
    if storage isa Zarr.DictStore
        chunk_bytes = get(storage.a, key, nothing)
        if chunk_bytes === nothing
            return nothing
        end
        return (reinterpreted_array(T, chunk_bytes, length(array)), Formats.MappedData)
    end
    return nothing  # UNTESTED
end

# The `array` with the `MappedData` cache group, or `nothing` if it is.
function mapped_or_nothing(::Nothing)::Nothing
    return nothing
end

function mapped_or_nothing(array::A)::Tuple{A, Formats.CacheGroup} where {A <: AbstractArray}
    return (array, Formats.MappedData)
end

# Matrix counterpart of [`try_flat_vector_chunk`](@ref).
function try_flat_matrix_chunk(daf::ZarrDaf, array::ZArray{T})::Maybe{Tuple{Matrix{T}, Formats.CacheGroup}} where {T}
    storage = array.storage
    key = chunk_key(array, single_chunk_matrix_suffix(array))
    if storage isa Zarr.DirectoryStore
        chunk_path = joinpath(storage.folder, key)
        if !isfile(chunk_path)
            return nothing
        end
        if is_mapped_chunk(daf, array)
            mode = is_writable(daf) ? "r+" : "r"
            return (mmap_with_small_pages(chunk_path, Matrix{T}, size(array); mode), Formats.MappedData)
        else
            return (read_file_with_cached_pages(chunk_path, Matrix{T}, size(array)), Formats.MemoryData)
        end
    end
    if storage isa MmapZipStore
        return mapped_or_nothing(try_mmap_entry_as(storage, key, T, size(array)))
    end
    if storage isa Zarr.DictStore
        chunk_bytes = get(storage.a, key, nothing)
        if chunk_bytes === nothing
            return nothing
        end
        return (reinterpreted_array(T, chunk_bytes, size(array)), Formats.MappedData)
    end
    return nothing  # UNTESTED
end

# Whether `array.storage` (peeled of any `Zarr.ConsolidatedStore` wrapper) is a `Zarr.HTTPStore`. The consolidated
# wrapper holds metadata inline but forwards chunk reads through `parent`, so peeling once suffices.
function is_http_array(array::ZArray)::Bool
    storage = array.storage
    if storage isa Zarr.ConsolidatedStore
        storage = storage.parent
    end
    return storage isa Zarr.HTTPStore
end

# Construct the chunk's URL for an `HTTPStore`-backed array. The store URL is the daf root; the array's `path`
# field is the relative group/array path inside the daf; the chunk suffix is the per-chunk file name within the
# array (`Zarr.citostring(...)`).
function http_chunk_url(array::ZArray, chunk_suffix::AbstractString)::String
    storage = array.storage
    if storage isa Zarr.ConsolidatedStore
        storage = storage.parent
    end
    @assert storage isa Zarr.HTTPStore
    return join_url(storage.url, chunk_key(array, chunk_suffix))
end

# Single-chunk filename for a `ZArray` regardless of rank; routes to
# [`single_chunk_vector_suffix`](@ref) / [`single_chunk_matrix_suffix`](@ref) by dimensionality.
function single_chunk_suffix(array::ZArray{T, N})::String where {T, N}
    if N == 1
        return single_chunk_vector_suffix(array)
    else
        @assert N == 2
        return single_chunk_matrix_suffix(array)
    end
end

# Wrap a flat single-chunk uncompressed `Zarr.HTTPStore`-backed array in a `StripedVector`, the same machinery
# `HttpDaf` uses for its flat striped path. Returns `nothing` when the property is below the
# chunk-byte threshold (the caller falls through to [`zarr_chunked_array`](@ref)).
function try_http_striped_vector(array::ZArray{T})::Maybe{AbstractVector{T}} where {T}
    n_elements = length(array)
    chunk_shape = chunks_for((n_elements,), T; is_packed = true)
    if !isbitstype(T) || chunk_shape === nothing
        return nothing
    else
        url = http_chunk_url(array, single_chunk_vector_suffix(array))
        return StripedVector(T, n_elements, chunk_shape[1], url_byte_fetcher(url))
    end
end

# Matrix counterpart of [`try_http_striped_vector`](@ref): wraps the flat single-chunk uncompressed remote array's
# bytes in an `StripedMatrix` with column-tile stripes when the property crosses the chunk-byte threshold.
function try_http_striped_matrix(array::ZArray{T})::Maybe{AbstractMatrix{T}} where {T}
    n_rows, n_columns = size(array)
    chunk_shape = chunks_for((n_rows, n_columns), T; is_packed = true)
    if !isbitstype(T) || chunk_shape === nothing
        return nothing
    else
        url = http_chunk_url(array, single_chunk_matrix_suffix(array))
        return StripedMatrix(T, n_rows, n_columns, chunk_shape[1], url_byte_fetcher(url))
    end
end

# Wrap a v3-sharded array in a `PackedDenseArray`, which reads and decodes each inner chunk on its own. Zarr.jl would
# decode the whole shard for any partial read. The shard of an `HTTPStore`-backed array is read by Range GETs. The shard
# of a local array is read in place: an mmap of its file (or a copy, if it is smaller than the `min_mapped_kb` of the
# `daf`), or the bytes of its zip entry or of its in-memory store.
function packed_chunked_array(daf::ZarrDaf, array::ZArray{T, N})::ChunkedArray{T, N} where {T, N}
    inner_chunk_shape, codec = packed_codec_from_zarray(array)
    sharding = array.metadata.pipeline.array_bytes
    @assert sharding isa Zarr.Codecs.V3Codecs.ShardingCodec
    if is_http_array(array)
        url = http_chunk_url(array, single_chunk_suffix(array))
        byte_fetcher = url_byte_fetcher(url)
        suffix_byte_fetcher = url_suffix_byte_fetcher(url)
        pool = HTTP_CHUNK_POOL
    else
        shard_bytes = local_shard_bytes(daf, array)
        byte_fetcher = buffer_byte_fetcher(shard_bytes)
        suffix_byte_fetcher = buffer_suffix_byte_fetcher(shard_bytes)
        pool = LOCAL_CHUNK_POOL
    end
    return PackedDenseArray(
        T,
        size(array),
        inner_chunk_shape,
        codec,
        sharding.index_location,
        byte_fetcher,
        suffix_byte_fetcher;
        pool,
    )
end

# The bytes of the shard of a local packed array, without copying them, unless its file is smaller than the
# `min_mapped_kb` of the `daf`.
function local_shard_bytes(daf::ZarrDaf, array::ZArray)::AbstractVector{UInt8}
    storage = array.storage
    key = chunk_key(array, single_chunk_suffix(array))
    if storage isa Zarr.DirectoryStore
        shard_path = joinpath(storage.folder, key)
        if filesize(shard_path) >= daf.min_mapped_kb * 1024
            return mmap_with_small_pages(shard_path, Vector{UInt8})
        else
            return read_file_with_cached_pages(shard_path, Vector{UInt8})
        end
    else
        shard_bytes = storage[key]
        @assert shard_bytes !== nothing
        return shard_bytes
    end
end

# Wrap any other non-empty `ZArray` in a `ChunkedArray` that reads one chunk at a time through Zarr.jl. Such an array is
# not sharded, so Zarr.jl decodes exactly the chunk that is read.
function zarr_chunked_array(array::ZArray{T, N})::ChunkedArray{T, N} where {T, N}
    pool = is_http_array(array) ? HTTP_CHUNK_POOL : LOCAL_CHUNK_POOL
    function read_chunk!(destination::AbstractArray, chunk_ranges::Tuple)::Nothing
        copyto!(destination, array[chunk_ranges...])
        return nothing
    end
    return ChunkedArray{T, N}(size(array), Tuple(array.metadata.chunks), read_chunk!, pool)
end

# Whether `array_as_vector` / `array_as_matrix` would return a wrapper that defers reads (chunked / packed-Range /
# striped-Range) versus an eagerly readable view (mmap or whole-property GET). Used by the sparse matrix read path to
# decide between `LazySparseMatrix` and the concrete `SparseMatrixCSC` construction. The cases (is_packed, mmap, HTTP,
# on-disk-chunked-non-packed) are mutually exclusive (a v3 sharded array is never mmap-eligible, an `HTTPStore`-backed
# array is never mmap-eligible, etc.), so check order is purely cost-driven (cheapest predicate first).
function is_lazy_source(array::ZArray{T})::Bool where {T}
    if isempty(array)
        return false
    elseif is_zarr_array_packed(array)
        return true
    elseif can_mmap(array)
        return false
    elseif is_http_array(array)
        return isbitstype(T) && chunks_for(size(array), T; is_packed = true) !== nothing
    else
        return true
    end
end

# Try the in-place fast path for a 1-D Zarr array; returns `(vector, cache_group)` if the array is flat and its chunk
# is present, `nothing` otherwise (see [`try_flat_vector_chunk`](@ref)). Used by both `array_as_vector` and
# `array_as_materialized_vector` so the detection lives in one place.
function try_flat_vector(daf::ZarrDaf, array::ZArray{T})::Maybe{Tuple{Vector{T}, Formats.CacheGroup}} where {T}
    if !can_mmap(array) || isempty(array)
        return nothing
    end
    return try_flat_vector_chunk(daf, array)
end

# Matrix counterpart of [`try_flat_vector`](@ref).
function try_flat_matrix(daf::ZarrDaf, array::ZArray{T})::Maybe{Tuple{Matrix{T}, Formats.CacheGroup}} where {T}
    if !can_mmap(array) || isempty(array)
        return nothing
    end
    return try_flat_matrix_chunk(daf, array)
end

# Materialise a 1-D Zarr array as a concrete `Vector{T}`, used by the sparse-component reader where the consumer
# (`SparseMatrixCSC`) requires a concrete `Vector` rather than an `AbstractVector`. For flat (single-chunk
# uncompressed) arrays this returns the zero-copy mmap view, or a copy of a small chunk file (also a `Vector{T}`); for
# chunked compressed arrays it materialises eagerly via `array[:]`.
function array_as_materialized_vector(daf::ZarrDaf, array::ZArray{T})::Tuple{Vector{T}, Formats.CacheGroup} where {T}
    flat = try_flat_vector(daf, array)
    if flat !== nothing
        return flat
    else
        return (array[:], Formats.MemoryData)  # NOJET
    end
end

# Wrap a 1-D `ZArray` as an `AbstractVector{T}` for the dense / lazy-sparse read paths. Local arrays go through
# the mmap fast path when flat. V3-sharded arrays go through [`packed_chunked_array`](@ref). Flat
# `Zarr.HTTPStore`-backed arrays above the threshold go through `StripedVector`. Anything else goes through
# [`zarr_chunked_array`](@ref).
function array_as_vector(daf::ZarrDaf, array::ZArray{T})::Tuple{StorageVector, Formats.CacheGroup} where {T}
    flat = try_flat_vector(daf, array)
    if flat !== nothing
        return flat  # NOJET
    elseif isempty(array)
        return (Vector{T}(), Formats.MemoryData)
    elseif is_zarr_array_packed(array)
        return (packed_chunked_array(daf, array), Formats.MemoryData)
    elseif is_http_array(array)
        striped = try_http_striped_vector(array)
        if striped !== nothing
            return (striped, Formats.MemoryData)
        end
    end
    return (zarr_chunked_array(array), Formats.MemoryData)
end

# Matrix counterpart of [`array_as_vector`](@ref).
function array_as_matrix(daf::ZarrDaf, array::ZArray{T})::Tuple{StorageMatrix, Formats.CacheGroup} where {T}
    flat = try_flat_matrix(daf, array)
    if flat !== nothing
        return flat  # NOJET
    elseif isempty(array)
        return (Matrix{T}(undef, size(array)), Formats.MemoryData)
    elseif is_zarr_array_packed(array)
        return (packed_chunked_array(daf, array), Formats.MemoryData)
    elseif is_http_array(array)
        striped = try_http_striped_matrix(array)
        if striped !== nothing
            return (striped, Formats.MemoryData)
        end
    end
    return (zarr_chunked_array(array), Formats.MemoryData)
end

function can_mmap(array::ZArray{T})::Bool where {T}
    if !isbitstype(T)
        return false
    end
    if array.metadata.chunks != size(array)
        return false
    end
    if !(array.storage isa Zarr.DirectoryStore || array.storage isa MmapZipStore || array.storage isa Zarr.DictStore)
        return false
    end
    pipeline = array.metadata.pipeline
    return isempty(pipeline.array_array) &&
           pipeline.array_bytes isa Zarr.Codecs.V3Codecs.BytesCodec &&
           isempty(pipeline.bytes_bytes)
end

function Formats.format_has_scalar(daf::ZarrDaf, name::AbstractString)::Bool
    @assert Formats.has_data_read_lock(daf)
    return haskey(scalars_group(daf).arrays, name)
end

function read_scalar_value(array::ZArray{T})::StorageScalar where {T}
    return array[1]
end

function Formats.format_get_scalar(daf::ZarrDaf, name::AbstractString)::Tuple{StorageScalar, Formats.CacheGroup}
    @assert Formats.has_data_read_lock(daf)
    array = scalars_group(daf).arrays[name]
    return (read_scalar_value(array), Formats.MemoryData)
end

function Formats.format_set_scalar!(daf::ZarrDaf, name::AbstractString, value::StorageScalar)::Maybe{Formats.CacheGroup}
    @assert Formats.has_data_write_lock(daf)
    array = dense_zcreate(typeof(value), scalars_group(daf), name, (1,); is_packed = false)
    array[1] = value
    register_consolidated_node!(daf, "scalars/$(name)", Vector{UInt8}(JSON.json(array.metadata)))
    flush_consolidated_metadata!(daf)
    return Formats.MemoryData
end

function Formats.format_delete_scalar!(daf::ZarrDaf, name::AbstractString; for_set::Bool)::Nothing  # NOLINT
    @assert Formats.has_data_write_lock(daf)
    delete_child(scalars_group(daf), name)
    refresh_consolidated_metadata!(daf)
    return nothing
end

function Formats.format_scalars_set(daf::ZarrDaf)::Set{String}
    @assert Formats.has_data_read_lock(daf)
    return Set{String}(keys(scalars_group(daf).arrays))
end

function Formats.format_has_axis(daf::ZarrDaf, axis::AbstractString; for_change::Bool)::Bool  # NOLINT
    @assert Formats.has_data_read_lock(daf)
    return haskey(axes_group(daf).arrays, axis)
end

function Formats.format_add_axis!(
    daf::ZarrDaf,
    axis::AbstractString,
    entries::AbstractVector{<:AbstractString},
)::Nothing
    @assert Formats.has_data_write_lock(daf)
    axis_array = string_zcreate(axes_group(daf), axis, (length(entries),))
    axis_array[:] = entries

    vectors_axis_group = zgroup(vectors_group(daf), axis)

    axes = keys(axes_group(daf).arrays)
    @assert axis in axes

    axis_matrices = zgroup(matrices_group(daf), axis)
    for other_axis in axes
        if other_axis != axis
            zgroup(axis_matrices, other_axis)
        end
    end

    for other_axis in axes
        zgroup(matrices_group(daf).groups[other_axis], axis)
    end

    register_consolidated_node!(daf, "axes/$(axis)", Vector{UInt8}(JSON.json(axis_array.metadata)))
    register_consolidated_node!(daf, "vectors/$(axis)", zgroup_metadata_bytes(vectors_axis_group))
    register_consolidated_subtree!(daf, "matrices/$(axis)", axis_matrices)
    for other_axis in axes
        if other_axis != axis
            cross_group = matrices_group(daf).groups[other_axis].groups[axis]
            register_consolidated_node!(daf, "matrices/$(other_axis)/$(axis)", zgroup_metadata_bytes(cross_group))
        end
    end
    flush_consolidated_metadata!(daf)
    return nothing
end

function Formats.format_delete_axis!(daf::ZarrDaf, axis::AbstractString)::Nothing
    @assert Formats.has_data_write_lock(daf)
    delete_child(axes_group(daf), axis)
    delete_child(vectors_group(daf), axis)
    delete_child(matrices_group(daf), axis)

    for (_, other_group) in matrices_group(daf).groups
        if haskey(other_group.groups, axis)
            delete_child(other_group, axis)
        end
    end

    refresh_consolidated_metadata!(daf)
    return nothing
end

function Formats.format_axes_set(daf::ZarrDaf)::Set{String}
    @assert Formats.has_data_read_lock(daf)
    return Set{String}(keys(axes_group(daf).arrays))
end

function Formats.format_axis_vector(
    daf::ZarrDaf,
    axis::AbstractString,
)::Tuple{AbstractVector{<:AbstractString}, Maybe{Formats.CacheGroup}}
    @assert Formats.has_data_read_lock(daf)
    return (axes_group(daf).arrays[axis][:], Formats.MemoryData)
end

function Formats.format_axis_length(daf::ZarrDaf, axis::AbstractString)::Int64
    @assert Formats.has_data_read_lock(daf)
    return length(axes_group(daf).arrays[axis])
end

function axis_vectors_group(daf::ZarrDaf, axis::AbstractString)::ZGroup
    return vectors_group(daf).groups[axis]
end

function Formats.format_has_vector(daf::ZarrDaf, axis::AbstractString, name::AbstractString)::Bool
    @assert Formats.has_data_read_lock(daf)
    group = axis_vectors_group(daf, axis)
    return haskey(group.arrays, name) || haskey(group.groups, name)
end

function Formats.format_set_vector!(
    daf::ZarrDaf,
    axis::AbstractString,
    name::AbstractString,
    vector::Union{StorageScalar, StorageVector};
    is_packed::Bool,
)::Nothing
    @assert Formats.has_data_write_lock(daf)
    group = axis_vectors_group(daf, axis)
    nelements = Formats.format_axis_length(daf, axis)
    base_key = "vectors/$(axis)/$(name)"

    if vector isa StorageReal
        array = dense_zcreate(typeof(vector), group, name, (nelements,); is_packed)
        write_dense_data!(array, fill(vector, nelements))
        register_consolidated_node!(daf, base_key, Vector{UInt8}(JSON.json(array.metadata)))
    elseif vector isa AbstractString
        array = dense_zcreate(String, group, name, (nelements,); is_packed)
        write_dense_data!(array, fill(vector, nelements))
        register_consolidated_node!(daf, base_key, Vector{UInt8}(JSON.json(array.metadata)))
    else
        @assert vector isa AbstractVector
        vector = plain_array(vector)
        if eltype(vector) <: AbstractString
            array = dense_zcreate(String, group, name, (nelements,); is_packed)
            write_dense_data!(array, vector)
            register_consolidated_node!(daf, base_key, Vector{UInt8}(JSON.json(array.metadata)))
        elseif issparse(vector)
            write_sparse_vector(group, name, vector; is_packed)
            register_consolidated_subtree!(daf, base_key, group.groups[name])
        else
            array = dense_zcreate(eltype(vector), group, name, (nelements,); is_packed)
            write_dense_data!(array, vector)
            register_consolidated_node!(daf, base_key, Vector{UInt8}(JSON.json(array.metadata)))
        end
    end
    flush_consolidated_metadata!(daf)
    return nothing
end

# Remember the entries of a ZIP archive store, so the writes of a property whose fill fails can be rolled back.
function mark_zip_reservation!(daf::ZarrDaf)::Nothing
    storage = daf.root.storage
    if storage isa MmapZipStore
        mark_reservation!(storage)
    end
    return nothing
end

function Formats.format_get_empty_dense_vector!(
    daf::ZarrDaf,
    axis::AbstractString,
    name::AbstractString,
    ::Type{T};
    is_packed::Bool,
)::Tuple{AbstractVector{T}, Maybe{Formats.CacheGroup}} where {T <: StorageReal}
    @assert Formats.has_data_write_lock(daf)
    mark_zip_reservation!(daf)
    group = axis_vectors_group(daf, axis)
    nelements = Formats.format_axis_length(daf, axis)

    array = dense_zcreate(T, group, name, (nelements,); is_packed)
    if can_mmap(array)
        return reserved_chunk(daf, array)
    else
        # Packed (sharded), or flat but not mapped (e.g. empty): hand the user an intermediate `Vector{T}` buffer.
        # `format_filled_empty_dense_vector!` writes it through `write_dense_data!`, so a shard is dual-format.
        return (Vector{T}(undef, nelements), nothing)
    end
end

function Formats.format_filled_empty_dense_vector!(
    daf::ZarrDaf,
    axis::AbstractString,
    name::AbstractString,
    filled::AbstractVector{<:StorageReal},
)::Nothing
    @assert Formats.has_data_write_lock(daf)
    array = axis_vectors_group(daf, axis).arrays[name]
    if can_mmap(array)
        # Flat: data was filled in place via the mmap view.
        finalize_chunk!(daf, array, single_chunk_vector_suffix(array), filled)
    else
        # Packed (sharded), or flat but not mapped (e.g. empty): the user filled the intermediate `Vector{T}` buffer.
        write_dense_data!(array, filled)
    end
    register_consolidated_node!(daf, "vectors/$(axis)/$(name)", Vector{UInt8}(JSON.json(array.metadata)))
    flush_consolidated_metadata!(daf)
    return nothing
end

function write_sparse_vector(parent::ZGroup, name::AbstractString, vector::AbstractVector; is_packed::Bool)::Nothing
    vector_group = zgroup(parent, name)

    nzind_vector = nzind(vector)
    nzind_array = dense_zcreate(eltype(nzind_vector), vector_group, "nzind", (length(nzind_vector),); is_packed)
    write_dense_data!(nzind_array, nzind_vector)

    if eltype(vector) != Bool || !all(nzval(vector))
        nzval_vector = nzval(vector)
        nzval_array = dense_zcreate(eltype(nzval_vector), vector_group, "nzval", (length(nzval_vector),); is_packed)
        write_dense_data!(nzval_array, nzval_vector)
    end
    return nothing
end

function Formats.format_get_empty_sparse_vector!(
    daf::ZarrDaf,
    axis::AbstractString,
    name::AbstractString,
    ::Type{T},
    nnz::StorageInteger,
    ::Type{I};
    is_packed::Bool,
)::Tuple{AbstractVector{I}, AbstractVector{T}, Maybe{Formats.CacheGroup}} where {T <: StorageReal, I <: StorageInteger}
    @assert Formats.has_data_write_lock(daf)
    mark_zip_reservation!(daf)
    if chunks_for((Int(nnz),), T; is_packed) !== nothing
        # Packed (sharded): hand the user intermediate buffers. `format_filled_empty_sparse_vector!` writes them.
        return (Vector{I}(undef, Int(nnz)), Vector{T}(undef, Int(nnz)), nothing)
    end
    group = axis_vectors_group(daf, axis)
    vector_group = zgroup(group, name)

    nnz_int = Int(nnz)
    nzind_array = dense_zcreate(I, vector_group, "nzind", (nnz_int,); is_packed = false)
    nzval_array = dense_zcreate(T, vector_group, "nzval", (nnz_int,); is_packed = false)
    nzind_vec, nzind_cache_group = reserved_chunk(daf, nzind_array)
    nzval_vec, nzval_cache_group = reserved_chunk(daf, nzval_array)
    return (nzind_vec, nzval_vec, mapped_cache_group(nzind_cache_group, nzval_cache_group))
end

function Formats.format_filled_empty_sparse_vector!(
    daf::ZarrDaf,
    axis::AbstractString,
    name::AbstractString,
    filled::SparseVector{<:StorageReal, <:StorageInteger},
)::Nothing
    @assert Formats.has_data_write_lock(daf)
    group = axis_vectors_group(daf, axis)
    if !haskey(group.groups, name)
        # Packed (sharded): the user filled the intermediate buffers.
        Formats.format_set_vector!(daf, axis, name, filled; is_packed = true)
        return nothing
    end
    vector_group = group.groups[name]
    nzind_array = vector_group.arrays["nzind"]
    finalize_chunk!(daf, nzind_array, single_chunk_vector_suffix(nzind_array), filled.nzind)
    if haskey(vector_group.arrays, "nzval")
        nzval_array = vector_group.arrays["nzval"]
        finalize_chunk!(daf, nzval_array, single_chunk_vector_suffix(nzval_array), filled.nzval)
    end
    register_consolidated_subtree!(daf, "vectors/$(axis)/$(name)", vector_group)
    flush_consolidated_metadata!(daf)
    return nothing
end

function Formats.format_delete_vector!(
    daf::ZarrDaf,
    axis::AbstractString,
    name::AbstractString;
    for_set::Bool,  # NOLINT
)::Nothing
    @assert Formats.has_data_write_lock(daf)
    delete_child(axis_vectors_group(daf, axis), name)
    refresh_consolidated_metadata!(daf)
    return nothing
end

function Formats.format_delete_failed_vector!(daf::ZarrDaf, axis::AbstractString, name::AbstractString)::Nothing
    @assert Formats.has_data_write_lock(daf)
    storage = daf.root.storage
    if storage isa MmapZipStore
        forget_failed_child!(axis_vectors_group(daf, axis), name, storage)
    elseif Formats.format_has_vector(daf, axis, name)
        Formats.format_delete_vector!(daf, axis, name; for_set = false)
    end
    return nothing
end

# Forget the `name` child of the `parent` group whose fill failed, and drop its entries from the ZIP archive `storage`.
function forget_failed_child!(parent::ZGroup, name::AbstractString, storage::MmapZipStore)::Nothing
    delete!(parent.arrays, name)
    delete!(parent.groups, name)
    roll_back_reservation!(storage)
    return nothing
end

function Formats.format_vectors_set(daf::ZarrDaf, axis::AbstractString)::Set{String}
    @assert Formats.has_data_read_lock(daf)
    group = axis_vectors_group(daf, axis)
    return union(Set{String}(keys(group.arrays)), Set{String}(keys(group.groups)))
end

function Formats.format_get_vector(
    daf::ZarrDaf,
    axis::AbstractString,
    name::AbstractString,
)::Tuple{StorageVector, Formats.CacheGroup}
    @assert Formats.has_data_read_lock(daf)
    group = axis_vectors_group(daf, axis)
    child = haskey(group.arrays, name) ? group.arrays[name] : group.groups[name]
    return property_vector(daf, child, Formats.format_axis_length(daf, axis))
end

# Read a vector property from its `ZArray` (dense) or `ZGroup` (sparse), for an axis with `nelements` entries. The
# property is either live or in the reorder backup.
function property_vector(
    daf::ZarrDaf,
    child::Union{ZArray, ZGroup},
    nelements::Integer,
)::Tuple{StorageVector, Formats.CacheGroup}
    if child isa ZArray
        return array_as_vector(daf, child)
    end

    vector_group = child
    nzind_array = vector_group.arrays["nzind"]
    nzval_array = get(vector_group.arrays, "nzval", nothing)

    # A sparse vector is at most one axis long, so even its packed components are read eagerly.
    nzind_vector, nzind_cache_group = array_as_materialized_vector(daf, nzind_array)
    if nzval_array === nothing
        nzval_vector = fill(true, length(nzind_vector))
        nzval_cache_group = Formats.MemoryData
    else
        nzval_vector, nzval_cache_group = array_as_materialized_vector(daf, nzval_array)
    end

    vector = Formats.assembled_sparse_vector(nelements, nzind_vector, nzval_vector)
    cache_group = if nzind_cache_group == Formats.MappedData && nzval_cache_group == Formats.MappedData
        Formats.MappedData
    else
        Formats.MemoryData
    end
    return (vector, cache_group)
end

function Formats.format_vector_metadata(daf::ZarrDaf, axis::AbstractString, name::AbstractString)::PropertyMetadata
    @assert Formats.has_data_read_lock(daf)
    return child_metadata(axis_vectors_group(daf, axis), name, "nzind")
end

# The [`PropertyMetadata`](@ref) of a property's array (dense) or group (sparse). The `indices_component` of a sparse
# property is `nzind` for a vector and `rowval` for a matrix.
function child_metadata(parent::ZGroup, name::AbstractString, indices_component::AbstractString)::PropertyMetadata
    is_packed = is_packed_child(parent, name)
    if haskey(parent.arrays, name)
        return PropertyMetadata(zarray_eltype(parent.arrays[name]), false, nothing, nothing, is_packed)
    end

    arrays = parent.groups[name].arrays
    indices_array = arrays[indices_component]
    nzval_array = get(arrays, "nzval", nothing)
    element_type = nzval_array === nothing ? Bool : zarray_eltype(nzval_array)
    return PropertyMetadata(element_type, true, length(indices_array), eltype(indices_array), is_packed)
end

# The type of the elements of an array. This is `String` for any string array.
function zarray_eltype(array::ZArray)::Type
    return eltype(array) <: AbstractString ? String : eltype(array)
end

# Whether a property's array, or any array in its sparse property group, uses the packed (sharded) encoding.
function is_packed_child(parent::ZGroup, name::AbstractString)::Bool
    if haskey(parent.arrays, name)
        return is_zarr_array_packed(parent.arrays[name])
    else
        return any(is_zarr_array_packed(array) for array in values(parent.groups[name].arrays))
    end
end

function columns_axis_group(daf::ZarrDaf, rows_axis::AbstractString, columns_axis::AbstractString)::ZGroup
    return matrices_group(daf).groups[rows_axis].groups[columns_axis]
end

function Formats.format_has_matrix(
    daf::ZarrDaf,
    rows_axis::AbstractString,
    columns_axis::AbstractString,
    name::AbstractString,
)::Bool
    @assert Formats.has_data_read_lock(daf)
    group = columns_axis_group(daf, rows_axis, columns_axis)
    return haskey(group.arrays, name) || haskey(group.groups, name)
end

function Formats.format_set_matrix!(
    daf::ZarrDaf,
    rows_axis::AbstractString,
    columns_axis::AbstractString,
    name::AbstractString,
    matrix::Union{StorageScalarBase, StorageMatrix};
    is_packed::Bool,
)::Nothing
    @assert Formats.has_data_write_lock(daf)
    group = columns_axis_group(daf, rows_axis, columns_axis)
    nrows = Formats.format_axis_length(daf, rows_axis)
    ncols = Formats.format_axis_length(daf, columns_axis)
    base_key = "matrices/$(rows_axis)/$(columns_axis)/$(name)"

    if matrix isa StorageReal
        array = dense_zcreate(typeof(matrix), group, name, (nrows, ncols); is_packed)
        write_dense_data!(array, fill(matrix, nrows, ncols))
        register_consolidated_node!(daf, base_key, Vector{UInt8}(JSON.json(array.metadata)))
    elseif matrix isa AbstractString
        array = dense_zcreate(String, group, name, (nrows, ncols); is_packed)
        write_dense_data!(array, fill(matrix, nrows, ncols))
        register_consolidated_node!(daf, base_key, Vector{UInt8}(JSON.json(array.metadata)))
    elseif eltype(matrix) <: AbstractString
        array = dense_zcreate(String, group, name, (nrows, ncols); is_packed)
        write_dense_data!(array, plain_array(matrix))
        register_consolidated_node!(daf, base_key, Vector{UInt8}(JSON.json(array.metadata)))
    else
        @assert matrix isa AbstractMatrix
        @assert major_axis(matrix) != Rows
        matrix = plain_array(matrix)
        if issparse(matrix)
            write_sparse_matrix(group, name, matrix; is_packed)
            register_consolidated_subtree!(daf, base_key, group.groups[name])
        else
            array = dense_zcreate(eltype(matrix), group, name, (nrows, ncols); is_packed)
            write_dense_data!(array, matrix)
            register_consolidated_node!(daf, base_key, Vector{UInt8}(JSON.json(array.metadata)))
        end
    end
    flush_consolidated_metadata!(daf)
    return nothing
end

function Formats.format_get_empty_dense_matrix!(
    daf::ZarrDaf,
    rows_axis::AbstractString,
    columns_axis::AbstractString,
    name::AbstractString,
    ::Type{T};
    is_packed::Bool,
)::Tuple{AbstractMatrix{T}, Maybe{Formats.CacheGroup}} where {T <: StorageReal}
    @assert Formats.has_data_write_lock(daf)
    mark_zip_reservation!(daf)
    group = columns_axis_group(daf, rows_axis, columns_axis)
    nrows = Formats.format_axis_length(daf, rows_axis)
    ncols = Formats.format_axis_length(daf, columns_axis)

    if is_packed && chunks_for((nrows, ncols), T; is_packed) !== nothing
        return packed_streaming_dense_matrix(group, name, T, nrows, ncols)
    end

    array = numeric_zcreate(T, group, name, (nrows, ncols))
    return reserved_chunk(daf, array)
end

# Build the streaming wrapper for a packed dense matrix. The inner-chunk shape is `(n_rows, 1)` so each
# `view(matrix, :, column)` returns the buffer for one full inner chunk. The whole matrix lives in a single
# shard file written incrementally as columns finalize: the encoder pipes encoded chunk bytes into an
# `IncrementalShardWriter` (one shard per array), and the finalizer emits the shard's index footer.
function packed_streaming_dense_matrix(
    group::ZGroup,
    name::AbstractString,
    ::Type{T},
    nrows::Int,
    ncols::Int,
)::Tuple{PackedDenseMatrix{T}, Maybe{Formats.CacheGroup}} where {T <: StorageReal}
    array = sharded_zcreate(T, group, name, (nrows, ncols), (nrows, 1), v3_bytes_codecs_for(compressor_for(), T))
    sharding_codec = array.metadata.pipeline.array_bytes
    chunks_per_shard = (1, ncols)
    chunk_key_str = chunk_key(array, single_chunk_matrix_suffix(array))
    raw_bytes_bound = shard_raw_bytes_bound(T, (nrows, 1), ncols)
    sink = open_dual_shard_sink(group.storage, chunk_key_str, chunks_per_shard, raw_bytes_bound)
    writer = IncrementalShardWriter(sink, sharding_codec.codecs, sharding_codec.index_codecs, zero(T), chunks_per_shard)
    # Columns may be written from any task, so each column takes a scratch from a reusable storage.
    scratches = ReusableStorage(() -> ShardChunkScratch())
    encoder =
        (column::Int, chunk_buffer::Vector{T}) -> begin
            with_reusable(scratches) do scratch
                submit_shard_chunk!(writer, scratch, column, reshape(chunk_buffer, nrows, 1))
                return nothing
            end
            return nothing
        end
    finalizer = () -> finalize_shard!(writer)
    in_turn = (write::Function, column::Int) -> write_shard_column_in_turn(write, writer, column, 1)
    return (PackedDenseMatrix{T}(nrows, ncols, encoder; finalizer, in_turn), nothing)
end

# Whether the store can write more than one streaming shard at once. A ZIP store has at most one reserved entry at a
# time.
function can_stream_concurrently(::Union{Zarr.DirectoryStore, Zarr.DictStore})::Bool
    return true
end

function can_stream_concurrently(::MmapZipStore)::Bool
    return false
end

# Build the streaming `rowval` or `nzval` of a packed sparse matrix (see `PackedSparseComponent`), encoded into the
# shard of the `component` array of the `matrix_group`. If `is_deferred`, the shard is encoded in memory, and the array
# is created only when the component is flushed. If `is_optimistic`, the shard is created only when the first `false`
# is written. A component too small to be packed is a plain vector instead, written when the matrix is filled.
function packed_streaming_sparse_component(
    matrix_group::ZGroup,
    component::AbstractString,
    ::Type{T},
    n_elements::Int;
    is_deferred::Bool,
    is_optimistic::Bool,
)::AbstractVector{T} where {T <: StorageReal}
    chunk_shape = chunks_for((n_elements,), T; is_packed = true)
    if chunk_shape === nothing
        return Vector{T}(undef, n_elements)
    end
    chunk_length = chunk_shape[1]
    chunks_per_shard = (cld(n_elements, chunk_length),)
    bytes_bytes_codecs = v3_bytes_codecs_for(compressor_for(), T)
    sharding_codec =
        build_shard_metadata(T, (n_elements,), chunk_shape, bytes_bytes_codecs, :start).pipeline.array_bytes
    memory_sink = InMemorySink()
    writer = Ref{Maybe{IncrementalShardWriter}}(nothing)
    start =
        () -> begin
            if is_deferred
                sink = memory_sink
            else
                array = sharded_zcreate(T, matrix_group, component, (n_elements,), chunk_shape, bytes_bytes_codecs)
                shard_key = chunk_key(array, single_chunk_suffix(array))
                raw_bytes_bound = shard_raw_bytes_bound(T, chunk_shape, chunks_per_shard[1])
                sink = open_dual_shard_sink(matrix_group.storage, shard_key, chunks_per_shard, raw_bytes_bound)
            end
            writer[] = IncrementalShardWriter(
                sink,
                sharding_codec.codecs,
                sharding_codec.index_codecs,
                shard_fill_value(T),
                chunks_per_shard,
            )
            return nothing
        end
    if !is_optimistic
        start()
    end

    scratches = ReusableStorage(() -> ShardChunkScratch())
    encoder =
        (chunk_index::Int, values::Vector{T}) -> begin
            shard_writer = writer[]
            @assert shard_writer !== nothing
            with_reusable(scratches) do scratch
                submit_shard_chunk!(shard_writer, scratch, chunk_index, values)
                return nothing
            end
            return nothing
        end
    finalizer =
        () -> begin
            shard_writer = writer[]
            if shard_writer !== nothing
                finalize_shard!(shard_writer)
                if is_deferred
                    array = sharded_zcreate(T, matrix_group, component, (n_elements,), chunk_shape, bytes_bytes_codecs)
                    matrix_group.storage[chunk_key(array, single_chunk_suffix(array))] = take_bytes!(memory_sink)
                end
            end
            return nothing
        end
    in_turn =
        (write::Function, first_element::Int) ->
            write_shard_elements_in_turn(write, writer[], first_element, chunk_length)
    return PackedSparseComponent{T}(
        n_elements,
        chunk_length,
        encoder;
        finalizer,
        start = is_optimistic ? start : nothing,
        in_turn,
    )
end

function Formats.format_filled_empty_dense_matrix!(
    daf::ZarrDaf,
    rows_axis::AbstractString,
    columns_axis::AbstractString,
    name::AbstractString,
    filled::AbstractMatrix{<:StorageReal},
)::Nothing
    @assert Formats.has_data_write_lock(daf)
    array = columns_axis_group(daf, rows_axis, columns_axis).arrays[name]
    if filled isa PackedDenseMatrix
        flush_packed_dense_matrix!(filled)
    else
        finalize_chunk!(daf, array, single_chunk_matrix_suffix(array), filled)
    end
    register_consolidated_node!(
        daf,
        "matrices/$(rows_axis)/$(columns_axis)/$(name)",
        Vector{UInt8}(JSON.json(array.metadata)),
    )
    flush_consolidated_metadata!(daf)
    return nothing
end

function write_sparse_matrix(parent::ZGroup, name::AbstractString, matrix::AbstractMatrix; is_packed::Bool)::Nothing
    matrix_group = zgroup(parent, name)

    colptr_vector = colptr(matrix)
    colptr_array = dense_zcreate(eltype(colptr_vector), matrix_group, "colptr", (length(colptr_vector),); is_packed)
    write_dense_data!(colptr_array, colptr_vector)

    rowval_vector = rowval(matrix)
    rowval_array = dense_zcreate(eltype(rowval_vector), matrix_group, "rowval", (length(rowval_vector),); is_packed)
    write_dense_data!(rowval_array, rowval_vector)

    if eltype(matrix) != Bool || !all(nzval(matrix))
        nzval_vector = nzval(matrix)
        nzval_array = dense_zcreate(eltype(nzval_vector), matrix_group, "nzval", (length(nzval_vector),); is_packed)
        write_dense_data!(nzval_array, nzval_vector)
    end
    return nothing
end

function Formats.format_get_empty_sparse_matrix!(
    daf::ZarrDaf,
    rows_axis::AbstractString,
    columns_axis::AbstractString,
    name::AbstractString,
    ::Type{T},
    nnz::StorageInteger,
    ::Type{I};
    is_packed::Bool,
    is_streaming::Bool,
)::Tuple{
    AbstractVector{I},
    AbstractVector{I},
    AbstractVector{T},
    Maybe{Formats.CacheGroup},
} where {T <: StorageReal, I <: StorageInteger}
    @assert Formats.has_data_write_lock(daf)
    mark_zip_reservation!(daf)
    group = columns_axis_group(daf, rows_axis, columns_axis)
    ncols = Formats.format_axis_length(daf, columns_axis)
    if chunks_for((Int(nnz),), T; is_packed) !== nothing
        colptr_vector = Vector{I}(undef, ncols + 1)
        if !is_streaming
            # Packed (sharded): hand the user intermediate buffers. `format_filled_empty_sparse_matrix!` writes them.
            return (colptr_vector, Vector{I}(undef, Int(nnz)), Vector{T}(undef, Int(nnz)), nothing)
        end
        matrix_group = zgroup(group, name)
        rowval_vector = packed_streaming_sparse_component(
            matrix_group,
            "rowval",
            I,
            Int(nnz);
            is_deferred = false,
            is_optimistic = false,
        )
        nzval_vector = packed_streaming_sparse_component(
            matrix_group,
            "nzval",
            T,
            Int(nnz);
            is_deferred = !can_stream_concurrently(group.storage),
            is_optimistic = T == Bool,
        )
        return (colptr_vector, rowval_vector, nzval_vector, nothing)
    end
    matrix_group = zgroup(group, name)

    nnz_int = Int(nnz)
    colptr_array = dense_zcreate(I, matrix_group, "colptr", (ncols + 1,); is_packed = false)
    rowval_array = dense_zcreate(I, matrix_group, "rowval", (nnz_int,); is_packed = false)
    nzval_array = dense_zcreate(T, matrix_group, "nzval", (nnz_int,); is_packed = false)

    colptr_vec, colptr_cache_group = reserved_chunk(daf, colptr_array)
    fill!(colptr_vec, I(nnz_int + 1))
    colptr_vec[1] = I(1)
    rowval_vec, rowval_cache_group = reserved_chunk(daf, rowval_array)
    nzval_vec, nzval_cache_group = reserved_chunk(daf, nzval_array)
    return (
        colptr_vec,
        rowval_vec,
        nzval_vec,
        mapped_cache_group(colptr_cache_group, rowval_cache_group, nzval_cache_group),
    )
end

function Formats.format_filled_empty_sparse_matrix!(
    daf::ZarrDaf,
    rows_axis::AbstractString,
    columns_axis::AbstractString,
    name::AbstractString,
    colptr::AbstractVector{<:StorageInteger},
    rowval::AbstractVector{<:StorageInteger},
    nzval::AbstractVector{<:StorageReal},
)::Nothing
    @assert Formats.has_data_write_lock(daf)
    group = columns_axis_group(daf, rows_axis, columns_axis)
    if nzval isa PackedSparseComponent
        # The `rowval` is flushed first, so a ZIP store closes its reserved entry before the `nzval` is written.
        matrix_group = group.groups[name]
        if rowval isa PackedSparseComponent
            flush_packed_sparse_component!(rowval)
        else
            rowval_array = dense_zcreate(eltype(rowval), matrix_group, "rowval", (length(rowval),); is_packed = true)
            write_dense_data!(rowval_array, rowval)
        end
        flush_packed_sparse_component!(nzval)
        colptr_array = dense_zcreate(eltype(colptr), matrix_group, "colptr", (length(colptr),); is_packed = true)
        write_dense_data!(colptr_array, colptr)
        register_consolidated_subtree!(daf, "matrices/$(rows_axis)/$(columns_axis)/$(name)", matrix_group)
        flush_consolidated_metadata!(daf)
        return nothing
    end
    if !haskey(group.groups, name)
        # Packed (sharded): the user filled the intermediate buffers.
        filled = Formats.filled_sparse_matrix(daf, rows_axis, colptr, rowval, nzval)
        Formats.format_set_matrix!(daf, rows_axis, columns_axis, name, filled; is_packed = true)
        return nothing
    end
    matrix_group = group.groups[name]
    colptr_array = matrix_group.arrays["colptr"]
    rowval_array = matrix_group.arrays["rowval"]
    finalize_chunk!(daf, colptr_array, single_chunk_vector_suffix(colptr_array), colptr)
    finalize_chunk!(daf, rowval_array, single_chunk_vector_suffix(rowval_array), rowval)
    if haskey(matrix_group.arrays, "nzval")
        nzval_array = matrix_group.arrays["nzval"]
        finalize_chunk!(daf, nzval_array, single_chunk_vector_suffix(nzval_array), nzval)
    end
    register_consolidated_subtree!(daf, "matrices/$(rows_axis)/$(columns_axis)/$(name)", matrix_group)
    flush_consolidated_metadata!(daf)
    return nothing
end

function Formats.format_relayout_matrix!(
    daf::ZarrDaf,
    rows_axis::AbstractString,
    columns_axis::AbstractString,
    name::AbstractString,
    matrix::StorageMatrix;
    is_packed::Bool,
)::StorageMatrix
    @assert Formats.has_data_write_lock(daf)
    if eltype(matrix) <: AbstractString
        group = columns_axis_group(daf, columns_axis, rows_axis)
        nrows = axis_length(daf, columns_axis)
        ncols = axis_length(daf, rows_axis)
        relayout_matrix = flipped(matrix)
        array = dense_zcreate(String, group, name, (nrows, ncols); is_packed)
        write_dense_data!(array, relayout_matrix)
        register_consolidated_node!(
            daf,
            "matrices/$(columns_axis)/$(rows_axis)/$(name)",
            Vector{UInt8}(JSON.json(array.metadata)),
        )
        flush_consolidated_metadata!(daf)
        return relayout_matrix
    end
    if issparse(matrix)
        # The relayout writes each element twice (see `relayout!`), so it doesn't stream.
        sparse_colptr, sparse_rowval, sparse_nzval, _ = Formats.format_get_empty_sparse_matrix!(
            daf,
            columns_axis,
            rows_axis,
            name,
            eltype(matrix),
            nnz(matrix),
            SparseArrays.indtype(matrix);
            is_packed,
            is_streaming = false,
        )
        sparse_colptr .= length(sparse_nzval) + 1
        sparse_colptr[1] = 1
        relayout_matrix = SparseMatrixCSC(
            axis_length(daf, columns_axis),
            axis_length(daf, rows_axis),
            sparse_colptr,
            sparse_rowval,
            sparse_nzval,
        )
        relayout!(flip(relayout_matrix), matrix)
        Formats.format_filled_empty_sparse_matrix!(
            daf,
            columns_axis,
            rows_axis,
            name,
            sparse_colptr,
            sparse_rowval,
            sparse_nzval,
        )
        return relayout_matrix
    end
    relayout_matrix, _ =
        Formats.format_get_empty_dense_matrix!(daf, columns_axis, rows_axis, name, eltype(matrix); is_packed)
    relayout!(flip(relayout_matrix), matrix)
    Formats.format_filled_empty_dense_matrix!(daf, columns_axis, rows_axis, name, relayout_matrix)
    return relayout_matrix
end

function Formats.format_delete_matrix!(
    daf::ZarrDaf,
    rows_axis::AbstractString,
    columns_axis::AbstractString,
    name::AbstractString;
    for_set::Bool,  # NOLINT
)::Nothing
    @assert Formats.has_data_write_lock(daf)
    delete_child(columns_axis_group(daf, rows_axis, columns_axis), name)
    refresh_consolidated_metadata!(daf)
    return nothing
end

function Formats.format_delete_failed_matrix!(
    daf::ZarrDaf,
    rows_axis::AbstractString,
    columns_axis::AbstractString,
    name::AbstractString,
)::Nothing
    @assert Formats.has_data_write_lock(daf)
    storage = daf.root.storage
    if storage isa MmapZipStore
        forget_failed_child!(columns_axis_group(daf, rows_axis, columns_axis), name, storage)
    elseif Formats.format_has_matrix(daf, rows_axis, columns_axis, name)
        Formats.format_delete_matrix!(daf, rows_axis, columns_axis, name; for_set = false)
    end
    return nothing
end

function Formats.format_matrices_set(daf::ZarrDaf, rows_axis::AbstractString, columns_axis::AbstractString)::Set{String}
    @assert Formats.has_data_read_lock(daf)
    group = columns_axis_group(daf, rows_axis, columns_axis)
    return union(Set{String}(keys(group.arrays)), Set{String}(keys(group.groups)))
end

function Formats.format_get_matrix(
    daf::ZarrDaf,
    rows_axis::AbstractString,
    columns_axis::AbstractString,
    name::AbstractString,
)::Tuple{StorageMatrix, Formats.CacheGroup}
    @assert Formats.has_data_read_lock(daf)
    group = columns_axis_group(daf, rows_axis, columns_axis)
    child = haskey(group.arrays, name) ? group.arrays[name] : group.groups[name]
    return property_matrix(
        daf,
        child,
        Formats.format_axis_length(daf, rows_axis),
        Formats.format_axis_length(daf, columns_axis),
    )
end

# Read a matrix property from its `ZArray` (dense) or `ZGroup` (sparse), for axes with `nrows` and `ncols` entries. The
# property is either live or in the reorder backup.
function property_matrix(
    daf::ZarrDaf,
    child::Union{ZArray, ZGroup},
    nrows::Integer,
    ncols::Integer,
)::Tuple{StorageMatrix, Formats.CacheGroup}
    if child isa ZArray
        return array_as_matrix(daf, child)
    end

    matrix_group = child
    colptr_array = matrix_group.arrays["colptr"]
    rowval_array = matrix_group.arrays["rowval"]
    nzval_array = get(matrix_group.arrays, "nzval", nothing)

    is_rowval_packed = is_lazy_source(rowval_array)
    is_nzval_packed = nzval_array !== nothing && is_lazy_source(nzval_array)
    if is_rowval_packed || is_nzval_packed
        # `colptr` is always materialised at read time even when it lives on disk in packed form: it is small
        # (`sizeof(eltype(colptr)) * (n_columns + 1)` bytes) and slicing needs random access to it.
        colptr_vector, _ = array_as_materialized_vector(daf, colptr_array)
        rowval_source, _ = array_as_vector(daf, rowval_array)
        nzval_source = if nzval_array === nothing
            fill(true, length(rowval_array))
        else
            first(array_as_vector(daf, nzval_array))
        end
        matrix = LazySparseMatrix(nrows, colptr_vector, rowval_source, nzval_source)
        return (matrix, Formats.MemoryData)
    end

    colptr_vector, colptr_cache_group = array_as_materialized_vector(daf, colptr_array)
    rowval_vector, rowval_cache_group = array_as_materialized_vector(daf, rowval_array)
    if nzval_array === nothing
        nzval_vector = fill(true, length(rowval_vector))
        nzval_cache_group = Formats.MemoryData
    else
        nzval_vector, nzval_cache_group = array_as_materialized_vector(daf, nzval_array)
    end

    matrix = SparseMatrixCSC(nrows, ncols, colptr_vector, rowval_vector, nzval_vector)
    cache_group =
        if colptr_cache_group == Formats.MappedData &&
           rowval_cache_group == Formats.MappedData &&
           nzval_cache_group == Formats.MappedData
            Formats.MappedData
        else
            Formats.MemoryData
        end
    return (matrix, cache_group)
end

function Formats.format_matrix_metadata(
    daf::ZarrDaf,
    rows_axis::AbstractString,
    columns_axis::AbstractString,
    name::AbstractString,
)::PropertyMetadata
    @assert Formats.has_data_read_lock(daf)
    return child_metadata(columns_axis_group(daf, rows_axis, columns_axis), name, "rowval")
end

function delete_child(parent::ZGroup, name::AbstractString)::Nothing
    if parent.storage isa MmapZipStore
        error("can't delete or overwrite properties in a zip-backed ZarrDaf; the ZIP backend is append-only")
    end
    if haskey(parent.arrays, name)
        delete!(parent.arrays, name)
    elseif haskey(parent.groups, name)
        delete!(parent.groups, name)
    end
    if parent.storage isa Zarr.DirectoryStore
        child_path = joinpath(parent.storage.folder, lstrip(parent.path, '/'), name)
        if ispath(child_path)
            remove_written_files(child_path; recursive = true)
        end
    end
    if parent.storage isa Zarr.DictStore
        prefix = child_zarr_path(parent, name)
        prefix_slash = prefix * "/"
        for key in collect(keys(parent.storage.a))
            if key == prefix || startswith(key, prefix_slash)
                delete!(parent.storage.a, key)
            end
        end
    end
    return nothing
end

const REORDER_BACKUP_DIR = ".reorder.backup"

# An in-memory store can't hold an empty directory, so its reorder backup starts with this marker.
const REORDER_LOCK_KEY = ".lock"

# Reordering backs up and restores the properties by their path from the root of the data set. A directory store links
# their files, and an in-memory store shares the bytes of their entries, so neither copies the data. A zip-backed store
# can't be reordered.

# The key in the store of the data set of the `relative_path` from its root.
function reorder_store_key(daf::ZarrDaf, relative_path::AbstractString)::String
    return isempty(daf.root.path) ? String(relative_path) : rstrip(daf.root.path, '/') * '/' * relative_path
end

# Whether the `stored_key` is the `key`, or under it.
function is_under_key(stored_key::AbstractString, key::AbstractString)::Bool
    return stored_key == key || startswith(stored_key, key * "/")
end

# Whether the store holds anything at the `relative_path`.
function has_reorder_store_path(daf::ZarrDaf, relative_path::AbstractString)::Bool
    storage = daf.root.storage
    key = reorder_store_key(daf, relative_path)
    if storage isa Zarr.DirectoryStore
        return isdir(joinpath(storage.folder, key))
    elseif storage isa Zarr.DictStore
        return any(stored_key -> is_under_key(stored_key, key), keys(storage.a))
    else
        # A zip-backed or remote store is never reordered, so it has no backup.
        return false
    end
end

# Link everything at the `source_path` to the same paths under the `destination_path`.
function link_reorder_store_path!(daf::ZarrDaf, source_path::AbstractString, destination_path::AbstractString)::Nothing
    storage = daf.root.storage
    source_key = reorder_store_key(daf, source_path)
    destination_key = reorder_store_key(daf, destination_path)
    if storage isa Zarr.DirectoryStore
        recursive_hardlink(joinpath(storage.folder, source_key), joinpath(storage.folder, destination_key))
    else
        @assert storage isa Zarr.DictStore
        for stored_key in collect(keys(storage.a))
            if is_under_key(stored_key, source_key)
                storage.a[destination_key * stored_key[(ncodeunits(source_key) + 1):end]] = storage.a[stored_key]
            end
        end
    end
    return nothing
end

# The names directly under the `relative_path`.
function reorder_store_children(daf::ZarrDaf, relative_path::AbstractString)::Vector{String}
    storage = daf.root.storage
    key = reorder_store_key(daf, relative_path)
    if storage isa Zarr.DirectoryStore
        return readdir(joinpath(storage.folder, key))
    else
        @assert storage isa Zarr.DictStore
        prefix = key * "/"
        return unique(
            String(first(split(stored_key[(ncodeunits(prefix) + 1):end], '/'))) for
            stored_key in keys(storage.a) if startswith(stored_key, prefix)
        )
    end
end

# Remove everything at the `relative_path`.
function remove_reorder_store_path!(daf::ZarrDaf, relative_path::AbstractString)::Nothing
    storage = daf.root.storage
    key = reorder_store_key(daf, relative_path)
    if storage isa Zarr.DirectoryStore
        remove_written_files(joinpath(storage.folder, key); force = true, recursive = true)
    else
        @assert storage isa Zarr.DictStore
        for stored_key in collect(keys(storage.a))
            if is_under_key(stored_key, key)
                delete!(storage.a, stored_key)
            end
        end
    end
    return nothing
end

# Open the `ZArray` (dense) or `ZGroup` (sparse) of a property in the reorder backup, given its path relative to the
# data set root.
function backup_property(daf::ZarrDaf, relative_path::AbstractString)::Union{ZArray, ZGroup}
    path = reorder_store_key(daf, "$(REORDER_BACKUP_DIR)/$(relative_path)")
    return Zarr.zopen(daf.root.storage, "r"; path)
end

function recursive_hardlink(src::AbstractString, dst::AbstractString)::Nothing
    mkpath(dst)
    for (root, _, files) in walkdir(src)
        rel = relpath(root, src)
        out_dir = rel == "." ? dst : joinpath(dst, rel)
        mkpath(out_dir)
        for f in files
            hardlink(joinpath(root, f), joinpath(out_dir, f))
        end
    end
    return nothing
end

function child_zarr_path(group::ZGroup, name::AbstractString)::String
    return isempty(group.path) ? String(name) : rstrip(group.path, '/') * '/' * String(name)
end

function reopen_zgroup_child!(group::ZGroup, name::AbstractString)::Nothing
    child = Zarr.zopen_noerr(
        group.storage,
        "w",
        Zarr.ZarrFormat(3);
        path = child_zarr_path(group, name),
        fill_as_missing = false,
    )
    if child isa ZArray
        group.arrays[name] = child
    elseif child isa ZGroup
        group.groups[name] = child
    else
        error("failed to reopen zarr child: $(child_zarr_path(group, name))")  # UNTESTEd
    end
    return nothing
end

function Reorder.format_lock_reorder!(daf::ZarrDaf, ::AbstractString)::Nothing
    @assert Formats.has_data_write_lock(daf)
    storage = daf.root.storage
    if storage isa MmapZipStore
        error("can't reorder a zip-backed ZarrDaf; the ZIP backend is append-only")
    end
    @assert !has_reorder_store_path(daf, REORDER_BACKUP_DIR)
    if storage isa Zarr.DirectoryStore
        mkdir(joinpath(storage.folder, reorder_store_key(daf, REORDER_BACKUP_DIR)))
    else
        @assert storage isa Zarr.DictStore
        storage.a[reorder_store_key(daf, "$(REORDER_BACKUP_DIR)/$(REORDER_LOCK_KEY)")] = UInt8[]
    end
    return nothing
end

function Formats.format_has_reorder_lock(daf::ZarrDaf)::Bool
    @assert Formats.has_data_read_lock(daf)
    return has_reorder_store_path(daf, REORDER_BACKUP_DIR)
end

function Reorder.format_backup_reorder!(daf::ZarrDaf, plan::Reorder.FormatReorderPlan)::Nothing
    @assert Formats.has_data_write_lock(daf)
    @assert has_reorder_store_path(daf, REORDER_BACKUP_DIR)

    for (axis, _) in plan.planned_axes
        backup_reorder_property!(daf, "$(AXES)/$(axis)")
    end

    for planned in plan.planned_vectors
        backup_reorder_property!(daf, "$(VECTORS)/$(planned.axis)/$(planned.name)")
    end

    for planned in plan.planned_matrices
        backup_reorder_property!(daf, "$(MATRICES)/$(planned.rows_axis)/$(planned.columns_axis)/$(planned.name)")
    end

    return nothing
end

# Link the property at the `relative_path` (if it exists) into the reorder backup.
function backup_reorder_property!(daf::ZarrDaf, relative_path::AbstractString)::Nothing
    if has_reorder_store_path(daf, relative_path)
        link_reorder_store_path!(daf, relative_path, "$(REORDER_BACKUP_DIR)/$(relative_path)")
    end
    return nothing
end

function Reorder.format_replace_reorder!(
    daf::ZarrDaf,
    plan::Reorder.FormatReorderPlan,
    replacement_progress::Maybe{AbstractProgress},
    crash_counter::Maybe{Ref{Int}},
)::Nothing
    @assert Formats.has_data_write_lock(daf)
    @assert has_reorder_store_path(daf, REORDER_BACKUP_DIR)

    for (axis, planned_axis) in plan.planned_axes
        if Formats.format_has_axis(daf, axis; for_change = false)
            delete_child(axes_group(daf), axis)
            axis_array =
                dense_zcreate(String, axes_group(daf), axis, (length(planned_axis.new_entries),); is_packed = false)
            axis_array[:] = planned_axis.new_entries  # NOJET
        end
    end

    for planned in plan.planned_vectors
        replace_reorder_vector(daf, planned, plan, replacement_progress)
        Reorder.tick_crash_counter!(crash_counter)
    end

    for planned in plan.planned_matrices
        replace_reorder_matrix(daf, planned, plan, replacement_progress)
        Reorder.tick_crash_counter!(crash_counter)
    end

    refresh_consolidated_metadata!(daf)
    return nothing
end

function replace_reorder_vector(
    daf::ZarrDaf,
    planned::Reorder.PlannedVector,
    plan::Reorder.FormatReorderPlan,
    replacement_progress::Maybe{AbstractProgress},
)::Nothing
    planned_axis = plan.planned_axes[planned.axis]
    source_vector, _ = property_vector(
        daf,
        backup_property(daf, "$(VECTORS)/$(planned.axis)/$(planned.name)"),
        length(planned_axis.permutation),
    )
    is_packed = Formats.format_vector_metadata(daf, planned.axis, planned.name).is_packed
    delete_child(axis_vectors_group(daf, planned.axis), planned.name)
    Reorder.write_permuted_vector(daf, planned, source_vector, planned_axis, replacement_progress; is_packed)
    return nothing
end

function replace_reorder_matrix(
    daf::ZarrDaf,
    planned::Reorder.PlannedMatrix,
    plan::Reorder.FormatReorderPlan,
    replacement_progress::Maybe{AbstractProgress},
)::Nothing
    planned_rows = get(plan.planned_axes, planned.rows_axis, nothing)
    planned_columns = get(plan.planned_axes, planned.columns_axis, nothing)
    source_matrix, _ = property_matrix(
        daf,
        backup_property(daf, "$(MATRICES)/$(planned.rows_axis)/$(planned.columns_axis)/$(planned.name)"),
        Reorder.old_axis_length(daf, planned.rows_axis, planned_rows),
        Reorder.old_axis_length(daf, planned.columns_axis, planned_columns),
    )
    is_packed = Formats.format_matrix_metadata(daf, planned.rows_axis, planned.columns_axis, planned.name).is_packed
    delete_child(columns_axis_group(daf, planned.rows_axis, planned.columns_axis), planned.name)
    Reorder.write_permuted_matrix(
        daf,
        planned,
        source_matrix,
        planned_rows,
        planned_columns,
        replacement_progress;
        is_packed,
    )
    return nothing
end

function Reorder.format_cleanup_reorder!(daf::ZarrDaf)::Nothing
    @assert Formats.has_data_write_lock(daf)
    @assert has_reorder_store_path(daf, REORDER_BACKUP_DIR)
    remove_reorder_store_path!(daf, REORDER_BACKUP_DIR)
    return nothing
end

function Reorder.format_reset_reorder!(daf::ZarrDaf)::Bool
    @assert Formats.has_data_write_lock(daf)
    if !has_reorder_store_path(daf, REORDER_BACKUP_DIR)
        return false
    end

    axes_backup = "$(REORDER_BACKUP_DIR)/$(AXES)"
    if has_reorder_store_path(daf, axes_backup)
        for axis in reorder_store_children(daf, axes_backup)
            delete_child(axes_group(daf), axis)
            link_reorder_store_path!(daf, "$(axes_backup)/$(axis)", "$(AXES)/$(axis)")
            reopen_zgroup_child!(axes_group(daf), axis)
        end
    end

    vectors_backup = "$(REORDER_BACKUP_DIR)/$(VECTORS)"
    if has_reorder_store_path(daf, vectors_backup)
        for axis in reorder_store_children(daf, vectors_backup)
            parent = axis_vectors_group(daf, axis)
            axis_backup = "$(vectors_backup)/$(axis)"
            for name in reorder_store_children(daf, axis_backup)
                delete_child(parent, name)
                link_reorder_store_path!(daf, "$(axis_backup)/$(name)", "$(VECTORS)/$(axis)/$(name)")
                reopen_zgroup_child!(parent, name)
            end
        end
    end

    matrices_backup = "$(REORDER_BACKUP_DIR)/$(MATRICES)"
    if has_reorder_store_path(daf, matrices_backup)
        for rows_axis in reorder_store_children(daf, matrices_backup)
            rows_backup = "$(matrices_backup)/$(rows_axis)"
            for columns_axis in reorder_store_children(daf, rows_backup)
                parent = columns_axis_group(daf, rows_axis, columns_axis)
                columns_backup = "$(rows_backup)/$(columns_axis)"
                for name in reorder_store_children(daf, columns_backup)
                    delete_child(parent, name)
                    link_reorder_store_path!(
                        daf,
                        "$(columns_backup)/$(name)",
                        "$(MATRICES)/$(rows_axis)/$(columns_axis)/$(name)",
                    )
                    reopen_zgroup_child!(parent, name)
                end
            end
        end
    end

    remove_reorder_store_path!(daf, REORDER_BACKUP_DIR)
    refresh_consolidated_metadata!(daf)
    return true
end

function TanayLabUtilities.Brief.brief(value::ZarrDaf; name::Maybe{AbstractString} = nothing)::String
    if name === nothing
        name = value.name
    end
    return "ZarrDaf $(name)"
end

end  # module
