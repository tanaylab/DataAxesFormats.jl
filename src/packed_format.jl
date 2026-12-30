"""
Configuration globals and the shared implementation of the packed (chunked + compressed) on-disk encoding used by
`Daf` storage formats.

Packed encoding stores large dense matrices and sparse-matrix components as chunked, compressed arrays on disk and over
the wire, in exchange for paying decompression CPU at read time. It is most useful when the data lives on a slow tier
(NFS, HTTP, archival storage) where the bandwidth saving outweighs the read overhead; for compute-intensive work on a
fast local SSD, prefer staging an unpacked copy via [`copy_all!`](@ref DataAxesFormats.Copies.copy_all!).

The exported globals in this module are the only knobs tuning the packed encoding. They apply process-wide; there is
no per-daf override.

# Lazy reads

A packed property is read lazily. Reading it returns an array that decodes its chunks on demand. Chunks that a read
used only part of are kept in a process-wide pool (see [`DAF_PACKED_LOCAL_CACHE_KB`](@ref) and
[`DAF_PACKED_HTTP_CACHE_KB`](@ref)). `densify` or `plain_array` of a lazy array reads all of it, and returns an
in-memory array. Later calls return the same in-memory array, as long as some caller still holds it. Once no caller
holds it, its memory is freed, and the next call reads the data again. So the decoded data is held in memory exactly
while it is used.

Decoded data lives in ordinary memory, which the operating system can't evict. In contrast, unpacked data is
memory-mapped, so the operating system can evict it and read it again as needed. Data larger than the memory can only
be processed unpacked. Stage an unpacked copy of it once, using [`copy_all!`](@ref DataAxesFormats.Copies.copy_all!).

If the property is later modified through the same daf (overwritten, deleted, or reordered), reading the old lazy
array throws. This keeps it from mixing old decoded chunks with the new storage. An in-memory array obtained earlier
from `densify` or `plain_array` stays valid.

This does not cover a modification through another daf object or another process, data changing on an HTTP server, or
one thread reading a lazy array while another thread modifies its property without coordinating with it.

# Dual-format shard layout

A packed property is stored as a single *shard*. This is one file (`<name>.zip` in
[`FilesFormat`](@ref DataAxesFormats.FilesFormat), one archive entry per property in
[`ZipFormat`](@ref DataAxesFormats.ZipFormat)) holding all of the property's inner chunks. A shard written by this
package is *dual-format*: the same bytes are simultaneously

  - a valid **Zarr v3 sharded array** (ZEP-0002). A shard index at file offset `0` maps each inner chunk to a
    `(offset, n_bytes)` byte range, so a Zarr reader decodes chunks by index lookup; and
  - a valid **ZIP archive**. A central directory at the file tail lists one entry per inner chunk, so a ZIP reader
    (and this package's `FilesDaf` / `ZipDaf` / `HttpDaf` backends) decodes chunks through the central directory.

The two indices point into the same chunk bytes; the dead bytes each format ignores (the Zarr index for ZIP readers,
the ZIP local file headers for Zarr readers) are tolerated by both. Which indices are present is recorded by the
`"packed_format"` key in a `FilesDaf` / `ZipDaf` JSON descriptor and, in parallel, by the `daf_packed_format`
attribute on a `ZarrDaf` sharded array. This package writes `"indexed+zipped"` for the dual-format shard above in
both places. A foreign source carries one of:

  - a `FilesDaf` / `ZipDaf` descriptor with `"packed_format" => "zipped"`, for a ZIP-only archive of chunks with no
    leading Zarr index; or
  - a `ZarrDaf` array with no `daf_packed_format` attribute, for a Zarr-only sharded array with no ZIP framing
    (conceptually "indexed"; there is no literal `"indexed"` value, the absence of the attribute is the signal).

# Random-access central directory

The ZIP central-directory entries are **fixed-length and written in chunk order**, so a chunk's entry is located by
index arithmetic (`cd_offset + chunk_index * cd_entry_size`) without scanning the directory. This is a hard
requirement of the format. Readers assert it, and a 3rd-party producer must honor it. The fixed length implies a
fixed inner-chunk entry-name width: for STORED / ZSTD shards the name is `c/<i_N>/.../<i_1>` with each dimension
zero-padded to a fixed width; for DEFLATE shards the name field is repurposed (see below).

# Per-codec ZIP method and self-description

Each chunk entry is stamped, where possible, with the ZIP compression method that matches its codec, so that a
generic ZIP tool which recognises the method decompresses the chunk to its uncompressed bytes automatically:

  - **zstd** uses ZIP method `93`. The entry data is the raw zstd frame, which is exactly what the Zarr zstd codec
    consumes, so both readers share it directly.
  - **gzip** uses ZIP method `8` (DEFLATE). A ZIP method-8 entry needs a raw DEFLATE payload, but a Zarr gzip codec
    needs a full gzip stream (`[header][DEFLATE][trailer]`). Both are satisfied at once: the 10-byte gzip header is
    placed in the entry's *name* field (binary but NUL-free), the entry data is the raw DEFLATE payload, and the
    8-byte gzip trailer follows as dead bytes. A single contiguous Zarr range from the name start spans a valid gzip
    stream, while the ZIP entry points only at the DEFLATE payload.
  - **blosc, or any codec with no matching ZIP method**, uses method `0` (STORED). The entry data
    is the codec output verbatim, which a generic ZIP tool cannot decode. For these shards a final `codec.json`
    entry (after the last chunk, before the central directory) records the inner codec pipeline as a Zarr v3 codec
    list, so an external tool with a Zarr v3 codec implementation can decode the otherwise-opaque STORED bytes.
    This package's own readers ignore `codec.json`, as they recover the codec from the descriptor. The Zarr shard
    index has slots only for the inner chunks, so it is invisible to that read path too.

On read, the chunk decoder validates that a chunk's ZIP method matches what its descriptor codec implies, and errors
otherwise. For example, a STORED entry under a zstd descriptor would be contradictory metadata.
"""
module PackedFormat

export DAF_HTTP_MAX_COALESCE_GAP_KB
export DAF_PACKED_COMPRESSION
export DAF_PACKED_COMPRESSION_LEVEL
export DAF_PACKED_HTTP_CACHE_KB
export DAF_PACKED_LOCAL_CACHE_KB
export DAF_PACKED_TARGET_CHUNK_KB

using ..Formats
using ..MmapZipStores
using ..StorageTypes
using Base.Threads
using CodecZlib
using DiskArrays
using HTTP
using JSON
using LRUCache
using SentinelArrays
using SparseArrays
using StringViews
using TanayLabUtilities
using Zarr

import ..MmapZipStores.CENTRAL_DIRECTORY_ENTRY_FIXED_SIZE
import ..MmapZipStores.CENTRAL_DIRECTORY_ENTRY_SIGNATURE
import ..MmapZipStores.DEFLATE_COMPRESSION_METHOD
import ..MmapZipStores.END_OF_CENTRAL_DIRECTORY_SIGNATURE
import ..MmapZipStores.END_OF_CENTRAL_DIRECTORY_SIZE
import ..MmapZipStores.LOCAL_FILE_HEADER_FIXED_SIZE
import ..MmapZipStores.STORED_COMPRESSION_METHOD
import ..MmapZipStores.TRAILING_END_OF_CENTRAL_DIRECTORY_REGION_SIZE
import ..MmapZipStores.ZIP64_CENTRAL_DIRECTORY_EXTRA_SIZE
import ..MmapZipStores.ZIP64_END_OF_CENTRAL_DIRECTORY_SIGNATURE
import ..MmapZipStores.ZIP64_EXTRA_HEADER_ID
import ..MmapZipStores.ZIP64_LOCAL_FILE_HEADER_EXTRA_SIZE
import ..MmapZipStores.ZSTD_COMPRESSION_METHOD
import ..MmapZipStores.read_little_endian_uint16
import ..MmapZipStores.read_little_endian_uint32
import ..MmapZipStores.read_little_endian_uint64
import ..MmapZipStores.write_central_directory_entry!
import ..MmapZipStores.write_end_of_central_directory_region!
import ..MmapZipStores.write_little_endian_uint32!
import ..MmapZipStores.write_local_file_header!
import ..Operations.DTYPE_BY_NAME

import Blosc.MAX_OVERHEAD
import Blosc.blosc_compress_ctx
import Blosc.blosc_decompress_ctx
import ChunkCodecCore.encode_bound
import ChunkCodecCore.is_size
import ChunkCodecCore.try_decode!
import ChunkCodecCore.try_encode!
import ChunkCodecLibZlib.DeflateCodec
import ChunkCodecLibZlib.DeflateEncodeOptions
import ChunkCodecLibZlib.GzipCodec
import ChunkCodecLibZstd.ZstdCodec
import LinearAlgebra.Transpose
import SparseArrays.indtype
import ZipArchives.zip_crc32

# Common supertype for `DafWriter` backends that store properties as packed (chunked + compressed) shards using the
# shared write/read paths defined in this module. `FilesDaf` and `ZipDaf` both subtype it; `MemoryDaf`, `H5df`, and
# `ZarrDaf` do not (they use HDF5 / Zarr's own storage). The abstract type names the contract: every concrete
# `PackedDaf` must implement the `packed_*` primitives declared below; the shared `packed_format_*` helpers compose
# those primitives into the public Daf write/read API.
abstract type PackedDaf <: Formats.DafWriter end

"""
The target uncompressed size in kilobytes for a single chunk (page) of a packed property. Doubles as the threshold below
which a property is stored or fetched flat instead of being chunked. Properties whose uncompressed column (or whole
vector) is below this value get the flat (mmap-friendly single-chunk uncompressed) on-disk path on every backend
regardless of `packed=true`. (The HTTP backend uses the same threshold to gate stripe-synthesized fetches versus
single-`GET` fetches; see the HTTP backend documentation.)

Default `8` (8 KB). This is page-sized, enabling sub-column slice access (the common K-marker query pattern fetches
the first page of each of K columns rather than the full column). Small enough to keep network slice fetches cheap,
but large enough that compression codecs still produce reasonable ratios.

Kilobytes are binary (1 KB = 1024 bytes), matching OS page size and the conventions of
[`DAF_PACKED_LOCAL_CACHE_KB`](@ref) and [`DAF_PACKED_HTTP_CACHE_KB`](@ref).

To tune: `DataAxesFormats.PackedFormat.DAF_PACKED_TARGET_CHUNK_KB = 16` at the top of your script or REPL session.
"""
DAF_PACKED_TARGET_CHUNK_KB::Int = 8

# Convert `DAF_PACKED_TARGET_CHUNK_KB` to bytes (binary kilobytes times `1024`). Internal helper for chunk-size
# calculations.
function packed_target_chunk_bytes()::Int
    return DAF_PACKED_TARGET_CHUNK_KB * 1024
end

# Assumed average bytes-per-element for non-bits-typed properties (e.g. `String`-valued vectors), used by
# `effective_sizeof` and through it by `chunks_for` when sizing chunks for variable-length data. The value (16) reflects
# typical bio-data axis labels (cell IDs, gene names). It undersizes very long strings and oversizes short ones, but
# only nudges chunk shape, never correctness.
const STRING_SIZEOF_ESTIMATE = 16

# Effective per-element byte size for chunk-shape and threshold calculations. Returns `sizeof(T)` for bits types and
# `STRING_SIZEOF_ESTIMATE` for non-bits types. `chunks_for` uses this so the same helper sizes chunks consistently for
# numeric and string properties without the caller having to special-case.
function effective_sizeof(::Type{T})::Int where {T}
    return isbitstype(T) ? sizeof(T) : STRING_SIZEOF_ESTIMATE
end

"""
The compression codec used for packed properties. The default `:blosc_zstd_bitshuffle` combines `zstd` compression with
a bitshuffle pre-filter, giving good ratios for integer-typical scientific data (e.g. UMI counts, gene indices) where
bitshuffle isolates high-zero bytes; for floats with clustered exponents it does similarly well on the exponent bytes.

Supported codecs:

| Symbol                             | Zarr backend                                 | HDF5 backend                        | Plug-in needed for non-Julia consumers |
|:---------------------------------- |:-------------------------------------------- |:----------------------------------- |:-------------------------------------- |
| `:blosc_zstd_bitshuffle` (default) | `blosc` codec (`cname = "zstd"`, bitshuffle) | `H5Zblosc` filter                   | HDF5 readers only                      |
| `:blosc_lz4_bitshuffle`            | `blosc` codec (`cname = "lz4"`, bitshuffle)  | `H5Zblosc` filter                   | HDF5 readers only                      |
| `:zstd`                            | `zstd` codec                                 | `H5Zzstd` filter                    | HDF5 readers only                      |
| `:gzip`                            | `gzip` codec                                 | built-in deflate                    | None                                   |
| `:gzip_shuffle`                    | `blosc` codec (`cname = "zlib"`, shuffle)    | built-in deflate + built-in shuffle | None                                   |

The Zarr backend is used by [`FilesDaf`](@ref DataAxesFormats.FilesFormat.FilesDaf),
[`ZipDaf`](@ref DataAxesFormats.ZipFormat.ZipDaf) and [`ZarrDaf`](@ref DataAxesFormats.ZarrFormat.ZarrDaf), which
store packed properties as Zarr v3 shards. The HDF5 backend is used by [`H5df`](@ref DataAxesFormats.H5dfFormat.H5df).
Zarr v3 has no standard shuffle codec, so `:gzip_shuffle` uses Blosc there. The values are the same, but the bytes
differ from the HDF5 backend.

The "plug-in needed" column reflects what a consumer of the produced files needs to add beyond a stock install of their
HDF5 / Zarr library to be able to read the data. `:gzip` and `:gzip_shuffle` use only HDF5 / Zarr built-in codecs and
require no plug-ins anywhere. All other codecs require HDF5 consumers to load filter libraries; the exact recipes per
language are listed below.

**Plug-in installation by codec and language**, for tools that need to read the produced files:

| Codec                                             | Python                | R                       |
|:------------------------------------------------- |:--------------------- |:----------------------- |
| `:gzip`, `:gzip_shuffle`                          | none                  | none                    |
| `:blosc_zstd_bitshuffle`, `:blosc_lz4_bitshuffle` | `hdf5plugin` for HDF5 | `rhdf5filters` for HDF5 |
| `:zstd`                                           | `hdf5plugin` for HDF5 | `rhdf5filters` for HDF5 |

In Julia, no extra installation step is needed: `DataAxesFormats` declares `H5Zblosc` and `H5Zzstd` as direct
dependencies and loads them at module init, so `using DataAxesFormats` is enough to register all required filters with
HDF5.jl's filter registry. Zarr.jl already ships with blosc, zstd, and zlib built in.

Install commands for non-Julia consumers:

  - **Python**: `pip install hdf5plugin` (one library covers blosc / zstd / lz4 for HDF5); `pip install zarr` brings
    `numcodecs` which already includes blosc, zstd, and zlib.
  - **R**: `BiocManager::install("rhdf5filters")` covers blosc, zstd, and lz4 for `rhdf5`.

Setting `DAF_PACKED_COMPRESSION` to any value outside the table causes a runtime error listing the supported codecs at
the first write that needs to resolve the codec.

To tune: `DataAxesFormats.PackedFormat.DAF_PACKED_COMPRESSION = :gzip_shuffle` for plug-in-free interop with vanilla
HDF5 / Zarr tooling, at the cost of weaker compression ratios.
"""
DAF_PACKED_COMPRESSION::Symbol = :blosc_zstd_bitshuffle

"""
The compression level passed to the inner codec (`zstd` / `lz4` / `zlib`). Default `5`, the standard Blosc clevel
default. This is a balanced speed-vs-ratio choice for the default `:blosc_zstd_bitshuffle` codec.

Higher levels (e.g. `9`) produce smaller files at the cost of slower writes; reads are roughly unaffected by level.
Lower levels (`1`) are faster to write at the cost of larger files.

The numeric meaning of the level varies per codec. Blosc and `zlib` use a `1:9` scale, and `zstd` uses a `1:22` scale.
The codec-specific valid range is enforced when the codec is resolved. Level `0` (which means "no compression" in Blosc
and `zlib`, and "library default" in `zstd`) is excluded for all codecs because picking a packed codec implies you
actually want compression applied.
"""
DAF_PACKED_COMPRESSION_LEVEL::Int = 5

"""
The total size in kilobytes of the decoded chunks kept for packed properties read from local storage. All the packed
properties read from local storage in the process share this one pool. The least recently used chunks are dropped
first.

A read keeps only the chunks it used part of, such as for a single element, a row, or the boundary of a sparse
column. A read that uses whole chunks, such as of whole columns, decodes them again next time. So the pool serves
repeated partial reads. For example, reading the rows of a matrix one by one reuses one chunk per column for many
rows, if the pool can hold one chunk per column.

Default `524288` (512 MiB). This holds one chunk per column for about 60,000 columns, at the default
[`DAF_PACKED_TARGET_CHUNK_KB`](@ref).

Kilobytes are binary (1 KB = 1024 bytes), consistent with [`DAF_PACKED_TARGET_CHUNK_KB`](@ref).

This is independent of the HTTP pool (see [`DAF_PACKED_HTTP_CACHE_KB`](@ref)) because re-fetching over the network is
much more expensive than re-decompressing on local disk.
"""
DAF_PACKED_LOCAL_CACHE_KB::Int = 524288

"""
The total size in kilobytes of the decoded chunks kept for properties read over HTTP (packed properties, or unpacked
ones read in stripes). This works like [`DAF_PACKED_LOCAL_CACHE_KB`](@ref), with a separate pool.

Default `1048576` (1 GiB), larger than [`DAF_PACKED_LOCAL_CACHE_KB`](@ref) because re-fetches over HTTP are far more
expensive (network round-trip + bandwidth) than local re-decompressions.

Kilobytes are binary (1 KB = 1024 bytes), consistent with [`DAF_PACKED_TARGET_CHUNK_KB`](@ref).
"""
DAF_PACKED_HTTP_CACHE_KB::Int = 1048576

"""
The maximum gap (in kilobytes) between two needed byte ranges that the HTTP read path coalesces into a single
Range GET. When materialising a slice that needs chunks `c1` and `c2` with an unneeded gap of `g` bytes between
them, the path issues one Range GET covering `[c1_start, c2_end)` if `g <= DAF_HTTP_MAX_COALESCE_GAP_KB * 1024`,
otherwise two separate Range GETs.

Default matches [`DAF_PACKED_TARGET_CHUNK_KB`](@ref), that is, coalesce across at most one chunk's worth of
unneeded bytes per gap.

Kilobytes are binary (1 KB = 1024 bytes).
"""
DAF_HTTP_MAX_COALESCE_GAP_KB::Int = DAF_PACKED_TARGET_CHUNK_KB

# Convert `DAF_HTTP_MAX_COALESCE_GAP_KB` to bytes (binary kilobytes times `1024`). Internal helper for the HTTP read
# path's range-coalescing logic.
function packed_http_max_coalesce_gap_bytes()::Int
    return DAF_HTTP_MAX_COALESCE_GAP_KB * 1024
end

# Issue an HTTP `GET` against `url` and return the response body. Errors with the URL and underlying exception on
# transport / non-200 status. Shared by `HttpDaf` and the HTTP-mode `ZarrDaf` open path.
function http_get(url::AbstractString)::Vector{UInt8}
    response = try
        HTTP.get(url; retry = false, status_exception = false)  # NOJET
    catch exception
        error(chomp("""
                    HTTP GET error: $(exception)
                    for URL: $(url)
                    """))
    end
    if response.status != 200
        error(chomp("""
                    HTTP GET non-200 status: $(response.status)
                    for URL: $(url)
                    """))
    end
    return response.body
end

# Issue an HTTP `GET` with a `Range: bytes=offset-offset+nbytes-1` header, return exactly `nbytes` bytes from the
# server. Errors with the URL, range, and underlying exception on transport / non-206-or-200 status, or if the
# server returned a different number of bytes than requested. Shared by the striped + packed HTTP read paths in
# both `HttpDaf` and (future) HTTP-mode `ZarrDaf` packed reads.
function http_range_get(url::AbstractString, offset::Integer, nbytes::Integer)::Vector{UInt8}
    range_header = "bytes=$(offset)-$(offset + nbytes - 1)"
    response = try
        HTTP.get(url; headers = ["Range" => range_header], retry = false, status_exception = false)
    catch exception
        error(chomp("""  # UNTESTED
                    HTTP Range GET error: $(exception)
                    for URL: $(url)
                    range: $(range_header)
                    """))
    end
    if response.status != 206 && response.status != 200
        error(chomp("""  # UNTESTED
                    HTTP Range GET non-2xx status: $(response.status)
                    for URL: $(url)
                    range: $(range_header)
                    """))
    end
    @assert length(response.body) == nbytes (
        "expected $(nbytes) bytes, got $(length(response.body)) for: $(url) range: $(range_header)"
    )
    return response.body
end

# Issue an HTTP `GET` with a `Range: bytes=-N` suffix-range header, return exactly the last `n_bytes` of the
# resource. Used by the packed HTTP read path to fetch the shard's index footer when `index_location == :end`
# without an extra HEAD request to learn the file size.
function http_range_get_suffix(url::AbstractString, n_bytes::Integer)::Vector{UInt8}
    range_header = "bytes=-$(n_bytes)"
    response = try
        HTTP.get(url; headers = ["Range" => range_header], retry = false, status_exception = false)
    catch exception
        error(chomp("""  # UNTESTED
                    HTTP suffix Range GET error: $(exception)
                    for URL: $(url)
                    range: $(range_header)
                    """))
    end
    if response.status != 206 && response.status != 200
        error(chomp("""  # UNTESTED
                    HTTP suffix Range GET non-2xx status: $(response.status)
                    for URL: $(url)
                    range: $(range_header)
                    """))
    end
    @assert length(response.body) == n_bytes (
        "expected $(n_bytes) bytes, got $(length(response.body)) for: $(url) range: $(range_header)"
    )
    return response.body
end

# Closure that captures `url` and resolves to [`http_range_get`](@ref), in the `byte_fetcher` shape the
# `ChunkedArray` factories accept. Used by `HttpDaf` and `ZarrDaf`-over-HTTP to avoid repeating the same
# two-line closure at every call site that wraps a URL into a fetcher.
function url_byte_fetcher(url::AbstractString)::Function
    return (offset::Int, n_bytes::Int) -> http_range_get(url, offset, n_bytes)
end

# Closure that captures `url` and resolves to [`http_range_get_suffix`](@ref), in the `suffix_byte_fetcher` shape
# the `PackedDenseArray` factory accepts.
function url_suffix_byte_fetcher(url::AbstractString)::Function
    return (n_bytes::Int) -> http_range_get_suffix(url, n_bytes)
end

# Join an HTTP base URL and a path suffix with exactly one `/` separator. Both `HttpDaf` and `ZarrDaf` HTTP
# read paths use this so the slash policy (`base` without trailing `/`, `suffix` without leading `/`) is a
# single rule rather than scattered string interpolation.
function join_url(base::AbstractString, suffix::AbstractString)::String
    base_stripped = rstrip(base, '/')
    suffix_stripped = lstrip(suffix, '/')
    return "$(base_stripped)/$(suffix_stripped)"
end

# The whitelist of supported `DAF_PACKED_COMPRESSION` codec symbols. Updating this requires also updating
# `valid_compression_level_range` and the per-codec backends.
const SUPPORTED_COMPRESSION_CODECS = (:blosc_zstd_bitshuffle, :blosc_lz4_bitshuffle, :zstd, :gzip, :gzip_shuffle)

# Return the valid range of compression levels for the given supported codec symbol. Each codec family has its own
# range. Level `0` is excluded for all codecs because picking a packed codec implies you actually want compression
# applied. Errors if `compression` is not in `SUPPORTED_COMPRESSION_CODECS`.
function valid_compression_level_range(compression::Symbol)::UnitRange{Int}
    if compression == :blosc_zstd_bitshuffle || compression == :blosc_lz4_bitshuffle
        return 1:9
    elseif compression == :zstd
        return 1:22
    elseif compression == :gzip || compression == :gzip_shuffle
        return 1:9
    else
        supported_list = join((":$(name)" for name in SUPPORTED_COMPRESSION_CODECS), ", ")
        return error("unsupported packed compression codec: :$(compression)\n" * "supported codecs: $(supported_list)")
    end
end

# A resolved packed-encoding codec descriptor, returned by `compressor_for`. Holds the codec name (one of
# `SUPPORTED_COMPRESSION_CODECS`) and the compression level that should be applied. Format-specific code converts this
# descriptor into the appropriate backend-specific compressor / filter objects (Zarr's `BloscCompressor`, HDF5 filter
# kwargs, etc.).
#
# The constructor validates both fields: `compression` must be in the supported whitelist, and `compression_level` must
# be in the codec-specific valid range (see `valid_compression_level_range`).
struct PackedCodec
    compression::Symbol
    compression_level::Int

    function PackedCodec(compression::Symbol, compression_level::Int)
        valid_range = valid_compression_level_range(compression)  # also validates `compression`
        if !(compression_level in valid_range)
            return error(
                "out-of-range packed compression level: $(compression_level)\n" *
                "for codec: :$(compression)\n" *
                "valid range: $(valid_range)",
            )
        end
        return new(compression, compression_level)
    end
end

# Return a `PackedCodec` for the given codec name and level. Errors if `compression` is not in the supported whitelist
# (see `DAF_PACKED_COMPRESSION`) or if `compression_level` is outside the codec's valid range (see
# `valid_compression_level_range`). Internal helper for format-level write paths.
function compressor_for(
    compression::Symbol = DAF_PACKED_COMPRESSION,
    compression_level::Int = DAF_PACKED_COMPRESSION_LEVEL,
)::PackedCodec
    return PackedCodec(compression, compression_level)
end

# Return the chunk shape for a property of element type `T` and shape `shape`, given the per-call resolved `is_packed`
# flag. Returns `nothing` when the property should not be packed: either `is_packed = false`, or a single column's
# uncompressed bytes (`shape[1] * effective_sizeof(T)`) is below `packed_target_chunk_bytes()`. The format-level writer
# treats `nothing` as "use the flat single-chunk uncompressed encoding". Otherwise returns the packed chunk shape:
# `(n_chunk_rows,)` for vectors and `(n_chunk_rows, 1)` for matrices, where
# `n_chunk_rows = min(div(packed_target_chunk_bytes(), effective_sizeof(T)), shape[1])`. Internal helper for
# format-level write paths. Only 1-D vectors and 2-D matrices are supported. The per-column threshold (rather than total
# bytes) means matrices with short columns (e.g. `block x gene` shapes) stay flat even if they're large in total.
# Chunks of a few hundred bytes aren't worth the codec overhead.
function chunks_for(shape::NTuple{N, Int}, ::Type{T}; is_packed::Bool)::Maybe{NTuple{N, Int}} where {N, T}
    @assert N == 1 || N == 2
    if !is_packed
        return nothing
    end
    target_bytes = packed_target_chunk_bytes()
    element_bytes = effective_sizeof(T)
    if shape[1] * element_bytes < target_bytes
        return nothing
    end
    n_chunk_rows = min(div(target_bytes, element_bytes), shape[1])
    if N == 1
        return (n_chunk_rows,)
    else
        @assert N == 2
        return (n_chunk_rows, 1)
    end
end

# Resolve the effective `packed` flag for a write or copy operation. The resolution rule is:
#
#   1. If `per_call` is non-`nothing`, use it.
#   2. Otherwise, return `daf.internal.packed_default`.
#
# `daf` is `DafReader` so the helper works equally on read-only wrappers, views, and chains, which all forward
# `.internal` to the underlying daf. Internal helper for high-level write/copy entry points.
Base.@nospecializeinfer function resolve_packed(@nospecialize(daf::DafReader); packed::Maybe{Bool})::Bool
    if packed !== nothing
        return packed
    else
        return Formats.get_internal(daf).packed_default
    end
end

# Streaming write wrapper handed to user code by `format_get_empty_dense_matrix!` when packing is requested. Every write
# is a whole column (or several), and each column is encoded as soon as it is written: `matrix[:, column] = values`,
# `matrix[:, column] .= ...`, `view(matrix, :, column) .= ...`, the same for a range of columns, `matrix .= ...`, or
# [`fill_column!`](@ref). Element reads and writes are not supported. Column buffers come from a `ReusableStorage`, so
# any number of tasks may write different columns at the same time, with any scheduling.
struct PackedDenseMatrix{T} <: AbstractMatrix{T}
    n_rows::Int
    n_columns::Int
    buffers::ReusableStorage{Vector{T}}
    encoder::Function
    finalizer::Function
    in_turn::Function
end

# Allocate a `PackedDenseMatrix` over the given encoder. The encoder closure has signature
# `(column::Int, values::Vector{T}) -> Nothing` and writes the column's values to storage. It only reads `values` and
# keeps no reference to them. The optional `finalizer` closure (signature `() -> Nothing`) runs once after all the
# columns were written; it lets the format-level write path commit any per-array post-processing (e.g. emitting a shard
# index footer). The optional `in_turn` closure (signature `(write::Function, column::Int) -> Nothing`) implements
# `write_in_turn` of the matrix.
function PackedDenseMatrix{T}(
    n_rows::Int,
    n_columns::Int,
    encoder::Function;
    finalizer::Function = () -> nothing,
    in_turn::Function = (write, _) -> write(),
)::PackedDenseMatrix{T} where {T}
    buffers = ReusableStorage(() -> Vector{T}(undef, n_rows))
    return PackedDenseMatrix{T}(n_rows, n_columns, buffers, encoder, finalizer, in_turn)
end

function TanayLabUtilities.ParallelLoops.write_in_turn(
    write::Function,
    matrix::PackedDenseMatrix,
    column_index::Integer,
)::Nothing
    matrix.in_turn(write, Int(column_index))
    return nothing
end

function Base.size(matrix::PackedDenseMatrix)::Tuple{Int, Int}
    return (matrix.n_rows, matrix.n_columns)
end

function TanayLabUtilities.MatrixLayouts.major_axis(::PackedDenseMatrix)::Maybe{Int8}
    return TanayLabUtilities.MatrixLayouts.Columns
end

# The generic `brief` of a `Bool` matrix counts its `true` values, which would read elements.
function TanayLabUtilities.Brief.brief(matrix::PackedDenseMatrix{T})::String where {T}
    return "$(delimited_number(matrix.n_rows)) x $(delimited_number(matrix.n_columns)) x $(T) in Columns (Packed)"
end

# The `fill` sets a column buffer, which is then encoded, and reused for other columns.
function TanayLabUtilities.ParallelLoops.fill_column!(
    fill::Function,
    matrix::PackedDenseMatrix,
    column_index::Integer,
)::Nothing
    @assert 1 <= column_index <= matrix.n_columns
    with_reusable(matrix.buffers) do buffer
        fill(buffer)
        matrix.encoder(Int(column_index), buffer)
        return nothing
    end
    return nothing
end

# A ready `Vector{T}` is encoded directly; any other vector is first copied into a column buffer.
function Base.setindex!(
    matrix::PackedDenseMatrix{T},
    values::AbstractVector,
    ::Colon,
    column::Integer,
)::PackedDenseMatrix{T} where {T}
    @assert length(values) == matrix.n_rows
    if values isa Vector{T}
        @assert 1 <= column <= matrix.n_columns
        matrix.encoder(Int(column), values)
    else
        fill_column!(buffer -> copyto!(buffer, values), matrix, column)
    end
    return matrix
end

function Base.setindex!(
    matrix::PackedDenseMatrix{T},
    values::AbstractMatrix,
    ::Colon,
    columns::AbstractUnitRange{<:Integer},
)::PackedDenseMatrix{T} where {T}
    @assert size(values) == (matrix.n_rows, length(columns))
    for (position, column) in enumerate(columns)
        matrix[:, column] = view(values, :, position)
    end
    return matrix
end

# The target of a broadcast assignment to one column, or a range of columns, of a `PackedDenseMatrix`
# (`matrix[:, column] .= ...`, `view(matrix, :, column) .= ...`). It holds no data and can't be indexed.
struct PackedDenseColumns{T, C <: Union{Integer, AbstractUnitRange{<:Integer}}}
    matrix::PackedDenseMatrix{T}
    columns::C
end

function Base.view(
    matrix::PackedDenseMatrix{T},
    ::Colon,
    columns::Union{Integer, AbstractUnitRange{<:Integer}},
)::PackedDenseColumns{T} where {T}
    return PackedDenseColumns(matrix, columns)
end

function Base.dotview(
    matrix::PackedDenseMatrix{T},
    ::Colon,
    columns::Union{Integer, AbstractUnitRange{<:Integer}},
)::PackedDenseColumns{T} where {T}
    return PackedDenseColumns(matrix, columns)
end

function Base.materialize!(
    target::PackedDenseColumns{T, <:Integer},
    broadcasted::Base.Broadcast.Broadcasted,
)::PackedDenseColumns{T} where {T}
    fill_column!(buffer -> Base.materialize!(buffer, broadcasted), target.matrix, target.columns)
    return target
end

function Base.materialize!(
    target::PackedDenseColumns{T, <:AbstractUnitRange},
    broadcasted::Base.Broadcast.Broadcasted,
)::PackedDenseColumns{T} where {T}
    fill_columns!(target.matrix, target.columns, broadcasted)
    return target
end

function Base.materialize!(
    matrix::PackedDenseMatrix{T},
    broadcasted::Base.Broadcast.Broadcasted,
)::PackedDenseMatrix{T} where {T}
    fill_columns!(matrix, 1:(matrix.n_columns), broadcasted)
    return matrix
end

# Write the `columns` of a matrix from a broadcast of their shape, one column at a time.
function fill_columns!(
    matrix::PackedDenseMatrix,
    columns::AbstractUnitRange{<:Integer},
    broadcasted::Base.Broadcast.Broadcasted,
)::Nothing
    if broadcasted.f === identity &&
       length(broadcasted.args) == 1 &&
       broadcasted.args[1] isa AbstractMatrix &&
       size(broadcasted.args[1]) == (matrix.n_rows, length(columns))
        # Assigning a matrix of the same shape copies each of its columns as a whole.
        source = broadcasted.args[1]
        for (position, column) in enumerate(columns)
            fill_column!(buffer -> copyto!(buffer, view(source, :, position)), matrix, column)
        end
    else
        shape = (Base.OneTo(matrix.n_rows), Base.OneTo(length(columns)))
        instantiated = Base.Broadcast.instantiate(Base.Broadcast.Broadcasted(broadcasted.f, broadcasted.args, shape))
        for (position, column) in enumerate(columns)
            fill_column!(matrix, column) do buffer
                for row in 1:(matrix.n_rows)
                    buffer[row] = instantiated[CartesianIndex(row, position)]
                end
                return nothing
            end
        end
    end
    return nothing
end

# Every column was already encoded when it was written; this commits the per-array post-processing. Called by the
# format-level `format_filled_empty_dense_matrix!`.
function flush_packed_dense_matrix!(matrix::PackedDenseMatrix)::Nothing
    matrix.finalizer()
    return nothing
end

function TanayLabUtilities.MatrixLayouts.unnamed_relayout(
    destination::PackedDenseMatrix{T},
    source::AbstractMatrix,
)::AbstractMatrix where {T}
    @assert size(destination) == size(source)
    @assert !issparse(source)
    n_columns = size(destination, 2)
    parallel_loop_wo_rng(
        1:n_columns;
        name = "PackedDenseMatrix.relayout",
        progress = DebugProgress(n_columns; group = :daf_loops, desc = "PackedDenseMatrix.relayout"),
    ) do column_index
        write_in_turn(destination, column_index) do
            view(destination, :, column_index) .= view(source, :, column_index)
            return nothing
        end
        return nothing
    end
    return destination
end

# Streaming write wrapper of a component (`rowval` or `nzval`) of a packed sparse matrix, handed to the `fill` of
# `empty_sparse_matrix!`. It is written only by `copyto!` of ranges, each element once, from any number of tasks at once
# (as `copy_columns!` writes it). The elements are staged per chunk. A chunk is encoded as soon as all its elements were
# written, and its staging is then reused for another chunk. Element reads and writes are not supported.
#
# The `nzval` of a `Bool` matrix is written optimistically (when given a `start`). While no `false` was written, a
# completed chunk is only listed as all true, and nothing is encoded. The first `false` calls `start` (which creates the
# writer the `encoder` uses), and the listed chunks are encoded as all true. If no `false` is written at all, nothing is
# encoded, and the matrix needs no `nzval`.
struct PackedSparseComponent{T} <: AbstractVector{T}
    n_elements::Int
    chunk_length::Int
    staging::ReusableStorage{Vector{T}}
    staged_per_chunk::AtomicMemory{Any}
    n_unwritten_per_chunk::AtomicMemory{Int}
    encoder::Function
    finalizer::Function
    start::Function
    all_true_chunks::Maybe{Vector{Int}}
    is_only_true::AtomicMemory{Bool}
    all_true_lock::ReentrantLock
    in_turn::Function
end

# The `encoder` has the signature `(chunk_index::Int, values::Vector{T}) -> Nothing`, gets each chunk padded to the full
# `chunk_length`, and keeps no reference to its values. The `finalizer` (signature `() -> Nothing`) runs once all the
# elements were written. The optional `in_turn` (signature `(write::Function, first_element::Int) -> Nothing`)
# implements `write_in_turn` of the component.
function PackedSparseComponent{T}(
    n_elements::Integer,
    chunk_length::Integer,
    encoder::Function;
    finalizer::Function,
    start::Maybe{Function} = nothing,
    in_turn::Function = (write, _) -> write(),
)::PackedSparseComponent{T} where {T}
    @assert start === nothing || T == Bool
    n_chunks = cld(n_elements, chunk_length)
    staged_per_chunk = AtomicMemory{Any}(undef, n_chunks)
    n_unwritten_per_chunk = AtomicMemory{Int}(undef, n_chunks)
    for chunk_index in 1:n_chunks
        @atomic staged_per_chunk[chunk_index] = nothing
        @atomic n_unwritten_per_chunk[chunk_index] = n_chunk_elements(n_elements, chunk_length, chunk_index)
    end
    is_only_true = AtomicMemory{Bool}(undef, 1)
    @atomic is_only_true[1] = start !== nothing
    return PackedSparseComponent{T}(
        Int(n_elements),
        Int(chunk_length),
        ReusableStorage(() -> Vector{T}(undef, chunk_length)),
        staged_per_chunk,
        n_unwritten_per_chunk,
        encoder,
        finalizer,
        start === nothing ? () -> nothing : start,  # NOT COMPILED
        start === nothing ? nothing : Int[],
        is_only_true,
        ReentrantLock(),
        in_turn,
    )
end

function TanayLabUtilities.ParallelLoops.write_in_turn(
    write::Function,
    component::PackedSparseComponent,
    first_element::Integer,
)::Nothing
    component.in_turn(write, Int(first_element))
    return nothing
end

# The number of elements in the chunk `chunk_index` of `n_elements` split into chunks of `chunk_length`.
function n_chunk_elements(n_elements::Integer, chunk_length::Integer, chunk_index::Integer)::Int
    return min(chunk_length, n_elements - (chunk_index - 1) * chunk_length)
end

function Base.size(component::PackedSparseComponent)::Tuple{Int}
    return (component.n_elements,)
end

function Base.getindex(::PackedSparseComponent, ::Int)::Nothing  # UNTESTED
    return error("can't read the elements of a streaming packed sparse component")
end

function Base.setindex!(::PackedSparseComponent, ::Any, ::Int)::Nothing  # NOT COMPILED
    return error("a streaming packed sparse component is written only by copyto! of ranges")
end

function Base.copyto!(
    component::PackedSparseComponent{T},
    first_element::Integer,
    source::AbstractVector,
    first_source_element::Integer,
    n_copied::Integer,
)::PackedSparseComponent{T} where {T}
    last_element = Int(first_element + n_copied - 1)
    @assert 1 <= first_element && last_element <= component.n_elements
    if component.all_true_chunks !== nothing &&
       (@atomic component.is_only_true[1]) &&
       !all(view(source, first_source_element:(first_source_element + n_copied - 1)))
        stop_only_true!(component)
    end

    # The chunks are found by `Int` positions only.
    element = Int(first_element)
    source_element = Int(first_source_element)
    while element <= last_element
        chunk_index = cld(element, component.chunk_length)
        chunk_first_element = (chunk_index - 1) * component.chunk_length + 1
        n_copied_into_chunk = min(last_element, chunk_first_element + component.chunk_length - 1) - element + 1
        staged = staged_chunk!(component, chunk_index)
        copyto!(staged, element - chunk_first_element + 1, source, source_element, n_copied_into_chunk)
        n_unwritten = @atomic component.n_unwritten_per_chunk[chunk_index] -= n_copied_into_chunk
        @assert n_unwritten >= 0 "wrote elements of a streaming packed sparse component twice"
        if n_unwritten == 0
            complete_chunk!(component, chunk_index)
        end
        element += n_copied_into_chunk
        source_element += n_copied_into_chunk
    end
    return component
end

# SentinelArrays' `copyto!` from a `ChainedVector` into any vector is as specific as the method above, so a copy from a
# `ChainedVector` would be ambiguous without this.
function Base.copyto!(
    component::PackedSparseComponent{T},
    first_element::Union{Signed, Unsigned},
    source::SentinelArrays.ChainedVector,
    first_source_element::Union{Signed, Unsigned},
    n_copied::Union{Signed, Unsigned},
)::PackedSparseComponent{T} where {T}
    return invoke(
        copyto!,
        Tuple{PackedSparseComponent{T}, Integer, AbstractVector, Integer, Integer},
        component,
        first_element,
        source,
        first_source_element,
        n_copied,
    )
end

# The staging of the elements of a chunk, taken from the reusable storage by the first write into the chunk.
function staged_chunk!(component::PackedSparseComponent{T}, chunk_index::Int)::Vector{T} where {T}
    staged = @atomic component.staged_per_chunk[chunk_index]
    if staged === nothing
        new_staged = get_reusable!(component.staging)
        staged, is_replaced = @atomicreplace component.staged_per_chunk[chunk_index] nothing => new_staged
        if is_replaced
            staged = new_staged
        else
            put_reusable!(component.staging, new_staged)  # FLAKY TESTED
        end
    end
    return staged::Vector{T}
end

# Encode a chunk all of whose elements were written (or list it as all true), and reuse its staging.
function complete_chunk!(component::PackedSparseComponent{T}, chunk_index::Int)::Nothing where {T}
    staged = (@atomicswap component.staged_per_chunk[chunk_index] = nothing)::Vector{T}
    try
        all_true_chunks = component.all_true_chunks
        if all_true_chunks !== nothing
            is_listed = lock(component.all_true_lock) do
                if @atomic component.is_only_true[1]
                    push!(all_true_chunks, chunk_index)
                    return true
                else
                    return false
                end
            end
            if is_listed
                return nothing
            end
        end
        pad_chunk!(staged, n_chunk_elements(component.n_elements, component.chunk_length, chunk_index))
        component.encoder(chunk_index, staged)
    finally
        put_reusable!(component.staging, staged)
    end
    return nothing
end

# Pad the elements of a chunk after its first `n_elements` with the fill value of the shard.
function pad_chunk!(values::Vector{T}, n_elements::Integer)::Nothing where {T}
    if n_elements < length(values)
        values[(n_elements + 1):end] .= shard_fill_value(T)
    end
    return nothing
end

# The first `false` written into an optimistic `nzval`: start writing it, encode the chunks listed as all true, and let
# the next chunks be encoded as usual.
function stop_only_true!(component::PackedSparseComponent{T})::Nothing where {T}
    lock(component.all_true_lock) do
        if @atomic component.is_only_true[1]
            component.start()
            all_true_chunks = component.all_true_chunks
            @assert all_true_chunks !== nothing
            all_true_values = Vector{T}(undef, component.chunk_length)
            for chunk_index in all_true_chunks
                all_true_values .= true
                pad_chunk!(all_true_values, n_chunk_elements(component.n_elements, component.chunk_length, chunk_index))
                component.encoder(chunk_index, all_true_values)
            end
            empty!(all_true_chunks)
            @atomic component.is_only_true[1] = false
        end
        return nothing
    end
    return nothing
end

# Whether all the elements of the `component` were written.
function is_fully_written(component::PackedSparseComponent)::Bool
    return all(
        chunk_index -> (@atomic component.n_unwritten_per_chunk[chunk_index]) == 0,
        1:length(component.n_unwritten_per_chunk),
    )
end

# Whether only `true` values were written into an optimistic `nzval`, so nothing was encoded, and the matrix needs no
# `nzval`.
function is_only_true(component::PackedSparseComponent)::Bool
    return component.all_true_chunks !== nothing && (@atomic component.is_only_true[1])
end

# Finish writing the `component` once the `fill` returned. Every chunk was then encoded as soon as it was complete.
function flush_packed_sparse_component!(component::PackedSparseComponent)::Nothing
    if !is_fully_written(component)
        error("a streaming packed sparse component was left partly written")
    end
    component.finalizer()
    return nothing
end

# The materialization of a lazy array: a concrete copy, built on first use and shared while anyone uses it. The cell
# holds it through weak references (see `weakly_held`), so it is freed once no caller holds it, and the next use builds
# it again. Concurrent first callers wait for a single build instead of each building their own.
#
# The `held` is a single-entry `AtomicMemory` rather than an `@atomic` field, since an `@atomic` field declaration stops
# StaticLint from analyzing the rest of the file. It is `nothing`, the result of `weakly_held`, or the materialization
# itself when it is pinned (see `pinned_materialization!`).
struct MaterializationCell{T}
    held::AtomicMemory{Any}
    build_lock::ReentrantLock
end

function MaterializationCell{T}()::MaterializationCell{T} where {T}
    held = AtomicMemory{Any}(undef, 1)
    @atomic :release held[1] = nothing
    return MaterializationCell{T}(held, ReentrantLock())
end

# A reference to a materialization that doesn't keep it alive. An `Array` is a mutable object, so a `WeakRef` holds it.
# A `SparseMatrixCSC` is an immutable struct, so a `WeakRef` would hold a copy of it that nothing else references, and
# the GC would free it at once. So each of its vectors is held through a `WeakRef` instead.
function weakly_held(materialization::Array)::WeakRef
    return WeakRef(materialization)
end

function weakly_held(materialization::SparseMatrixCSC)::Tuple{Int, Int, WeakRef, WeakRef, WeakRef}
    return (
        size(materialization)...,
        WeakRef(SparseArrays.getcolptr(materialization)),
        WeakRef(rowvals(materialization)),
        WeakRef(nonzeros(materialization)),
    )
end

# The materialization referenced by the result of `weakly_held`, or `nothing` if no caller holds it.
function still_held(::Nothing)::Nothing
    return nothing
end

function still_held(weak_reference::WeakRef)::Any
    return weak_reference.value
end

function still_held(materialization::Union{Array, SparseMatrixCSC})::Union{Array, SparseMatrixCSC}
    return materialization
end

function still_held(weak_parts::Tuple{Int, Int, WeakRef, WeakRef, WeakRef})::Maybe{SparseMatrixCSC}
    n_rows, n_columns, colptr_reference, rowval_reference, nzval_reference = weak_parts
    colptr = colptr_reference.value
    rowval = rowval_reference.value
    nzval = nzval_reference.value
    if colptr === nothing || rowval === nothing || nzval === nothing
        return nothing
    else
        return SparseMatrixCSC(n_rows, n_columns, colptr, rowval, nzval)
    end
end

# The materialization if a caller still holds it, or `nothing`. Never builds it, and takes no lock.
function existing_materialization(cell::MaterializationCell{T})::Maybe{T} where {T}
    return still_held(@atomic :acquire cell.held[1])
end

# The materialization, built by `build()` if no caller holds it.
function materialization!(build::Function, cell::MaterializationCell{T})::T where {T}
    existing = existing_materialization(cell)
    if existing !== nothing
        return existing
    end
    return lock(cell.build_lock) do
        rechecked = existing_materialization(cell)
        if rechecked !== nothing
            return rechecked  # FLAKY TESTED
        end
        built = build()::T
        @atomic :release cell.held[1] = weakly_held(built)
        return built
    end
end

# The materialization, built by `build()` if no caller holds it, and held by the cell from now on until it is cleared.
function pinned_materialization!(build::Function, cell::MaterializationCell{T})::T where {T}
    return lock(cell.build_lock) do
        materialization = existing_materialization(cell)
        if materialization === nothing
            materialization = build()::T
        end
        @atomic :release cell.held[1] = materialization
        return materialization
    end
end

# Forget the materialization, so the next use builds it again. Callers that hold it keep a valid copy.
function clear_materialization!(cell::MaterializationCell)::Nothing
    lock(cell.build_lock) do
        @atomic :release cell.held[1] = nothing
        return nothing
    end
    return nothing
end

# The number of bytes a decoded chunk occupies. Strings count their bytes as well as their references.
function chunk_n_bytes(chunk::Array)::Int
    n_bytes = sizeof(chunk)
    if !isbitstype(eltype(chunk))
        n_bytes += sum(sizeof, chunk; init = 0)
    end
    return n_bytes
end

# A process-wide pool of decoded chunks, shared by every `ChunkedArray` that reads the same kind of storage. It is keyed
# by the source id of the array and the linear index of the chunk. It holds at most `chunk_pool_budget_kb(is_http)`
# kilobytes of chunks.
struct ChunkPool
    chunks::LRUCache.LRU{Tuple{Int, Int}, Array}
    is_http::Bool
end

function ChunkPool(is_http::Bool)::ChunkPool  # ONLY SEEMS UNTESTED
    return ChunkPool(
        LRUCache.LRU{Tuple{Int, Int}, Array}(; maxsize = chunk_pool_budget_kb(is_http) * 1024, by = chunk_n_bytes),
        is_http,
    )
end

# The most kilobytes of chunks a pool holds: [`DAF_PACKED_HTTP_CACHE_KB`](@ref) for the HTTP pool, and
# [`DAF_PACKED_LOCAL_CACHE_KB`](@ref) for the local one. They are read on each use, so a change takes effect at once.
function chunk_pool_budget_kb(is_http::Bool)::Int
    return is_http ? DAF_PACKED_HTTP_CACHE_KB : DAF_PACKED_LOCAL_CACHE_KB
end

# The chunks of packed properties read from local storage.
const LOCAL_CHUNK_POOL = ChunkPool(false)

# The chunks of properties read over HTTP.
const HTTP_CHUNK_POOL = ChunkPool(true)

const NEXT_CHUNK_SOURCE_ID = Threads.Atomic{Int}(0)

# A new id for a chunked source. Ids are never reused in the process, so a new source never sees the chunks of an old
# one.
function next_chunk_source_id()::Int
    return Threads.atomic_add!(NEXT_CHUNK_SOURCE_ID, 1) + 1
end

# How a [`ChunkedArray`](@ref) reads chunks that are stored encoded in a byte stream, which the `byte_fetcher` closure
# reads (HTTP range GETs, an mmap of a local file, the bytes of a ZIP entry, etc.). The missing chunks of a read are
# coalesced into the smallest set of byte-contiguous fetches (gap <= [`DAF_HTTP_MAX_COALESCE_GAP_KB`](@ref)), and each
# fetched chunk is decoded through the configured pipeline.
#
# - `decode_chunk!(destination::AbstractArray{T, N}, encoded_bytes::AbstractVector{UInt8}, method::UInt16) -> Nothing`
#   decodes the fetched bytes of one chunk into `destination`. The `destination` is contiguous in memory and has the
#   stored shape of the chunk (see `is_padded`). The `encoded_bytes` may be a view into a larger fetched span.
#   `method` is the ZIP compression method (relevant only to the CD-based reader); flat and shard-index decoders
#   ignore it (callers supply sentinel `UInt16(0)`).
# - `is_padded` is whether a chunk at the trailing edge of the array is stored in the full chunk shape, padded with
#   fill values. Otherwise it is stored in its shape in the array.
# - `ensure_index() -> Nothing` is called before any chunk's byte range is queried. For flat data it's a no-op;
#   for packed data it fetches and parses the metadata (Zarr shard index or ZIP central directory) on first
#   call (cached after).
# - `chunk_byte_range(chunk_coords::CartesianIndex{N}) -> Maybe{Tuple{Int, Int, UInt16}}` returns
#   `(byte_offset, byte_end_exclusive, compression_method)` of the chunk's encoded bytes, or `nothing` for an
#   empty (fill-only) chunk. The compression method is the per-entry ZIP method for CD-based readers and
#   `UInt16(0)` for flat / shard-index readers.
# - `byte_fetcher(offset::Int, n_bytes::Int) -> Vector{UInt8}` reads one byte slab from the underlying
#   resource.
#
# The function types are parameters, so a read calls them directly, without boxing their arguments for every chunk.
struct EncodedChunkReader{D <: Function, E <: Function, R <: Function, F <: Function}
    decode_chunk!::D
    is_padded::Bool
    ensure_index::E
    chunk_byte_range::R
    byte_fetcher::F
end

# `DiskArrays.AbstractDiskArray` wrapper for an N-dimensional array stored in chunks. `readblock!` enumerates the chunks
# intersecting the requested slice, and reads the missing ones through the `chunk_reader`. Chunks the read used only
# part of are kept in the array's `pool`.
#
# The `chunk_reader` is either an [`EncodedChunkReader`](@ref), or a
# `read_chunk!(destination::AbstractArray{T, N}, chunk_ranges::NTuple{N, UnitRange{Int}}) -> Nothing` closure that reads
# one chunk, already decoded, into a `destination` which is contiguous in memory.
#
# A read decodes each chunk it uses whole straight into its slice of the destination, when that slice is contiguous in
# memory. Other chunks are decoded into a new array, then copied.
#
# The same machinery serves flat dense vector ([`StripedVector`](@ref)), flat dense matrix ([`StripedMatrix`](@ref)),
# v3-sharded packed dense array ([`PackedDenseArray`](@ref)), ZIP-CD-based packed shard reads
# ([`ZipShardArray`](@ref)), and chunked HDF5 datasets.
#
# `densify` and `plain_array` read the whole array into an `Array`, which the `materialization_cell` shares while any
# caller holds it. While it is held, all reads are served from it.
#
# It is a mutable object so the daf it was read from can hold a weak reference to it. When its property is modified, the
# daf sets `is_invalidated`, and any later read throws. `pooled_chunk_indices` lists the chunks it put in its pool, so
# they can be purged.
mutable struct ChunkedArray{T, N} <: DiskArrays.AbstractDiskArray{T, N}
    const shape::NTuple{N, Int}
    const chunk_shape::NTuple{N, Int}
    const chunk_reader::Union{EncodedChunkReader, Function}
    const pool::ChunkPool
    const source_id::Int
    const materialization_cell::MaterializationCell{Array{T, N}}
    const pooled_chunk_indices::Set{Int}
    const pooled_chunk_indices_lock::ReentrantLock
    const is_invalidated::Threads.Atomic{Bool}
end

function ChunkedArray{T, N}(
    shape::NTuple{N, Int},
    chunk_shape::NTuple{N, Int},
    chunk_reader::Union{EncodedChunkReader, Function},
    pool::ChunkPool,
)::ChunkedArray{T, N} where {T, N}
    return ChunkedArray{T, N}(
        shape,
        chunk_shape,
        chunk_reader,
        pool,
        next_chunk_source_id(),
        MaterializationCell{Array{T, N}}(),
        Set{Int}(),
        ReentrantLock(),
        Threads.Atomic{Bool}(false),
    )
end

# The encoded bytes of the chunks which hold the `entry_range` (in storage order) of a `ChunkedArray` read from a buffer
# (a mapped shard file), as memory of the buffer. The bytes of chunks which follow each other in the buffer (up to a ZIP
# entry header between them) are one piece. An array read by any other means has no memory to name.
function TanayLabUtilities.MemoryMappings.stored_entries_memory(
    array::ChunkedArray,
    entry_range::AbstractUnitRange{<:Integer},
)::Vector{StoredMemory}
    chunk_reader = array.chunk_reader
    memory = StoredMemory[]
    if !isempty(entry_range) && chunk_reader isa EncodedChunkReader && chunk_reader.byte_fetcher isa BufferByteFetcher
        chunk_reader.ensure_index()
        push_chunks_memory!(memory, chunk_reader, entry_chunk_coords(array, entry_range))
    end
    return memory
end

# Push to the `memory` the encoded bytes of the chunks at the `chunk_coords` read by the `chunk_reader` from its buffer,
# merging the bytes of chunks which follow each other in the buffer.
function push_chunks_memory!(
    memory::Vector{StoredMemory},
    chunk_reader::EncodedChunkReader,
    chunk_coords::CartesianIndices,
)::Nothing
    buffer = chunk_reader.byte_fetcher.buffer
    first_offset = -1
    end_offset = -1
    for chunk_coord in chunk_coords
        byte_range = chunk_reader.chunk_byte_range(chunk_coord)
        if byte_range !== nothing
            offset, chunk_end_offset, _ = byte_range
            if first_offset >= 0 && end_offset <= offset <= end_offset + MAX_MERGED_GAP_BYTES
                end_offset = chunk_end_offset
            else
                if first_offset >= 0
                    push!(
                        memory,
                        StoredMemory(Ptr{UInt8}(pointer(buffer, first_offset + 1)), end_offset - first_offset),
                    )
                end
                first_offset = offset
                end_offset = chunk_end_offset
            end
        end
    end
    if first_offset >= 0
        push!(memory, StoredMemory(Ptr{UInt8}(pointer(buffer, first_offset + 1)), end_offset - first_offset))
    end
    return nothing
end

# The most bytes between the encoded bytes of two chunks for `stored_entries_memory` to name them as one piece. This is
# more than a ZIP entry header with its name.
const MAX_MERGED_GAP_BYTES = 4096

# The coordinates of the chunks which hold the `entry_range` (in storage order) of an `array`.
function entry_chunk_coords(
    array::ChunkedArray{T, 1},
    entry_range::AbstractUnitRange{<:Integer},
)::CartesianIndices{1, Tuple{UnitRange{Int}}} where {T}
    chunk_length = array.chunk_shape[1]
    return CartesianIndices((
        (fld(Int(first(entry_range)) - 1, chunk_length) + 1):(fld(Int(last(entry_range)) - 1, chunk_length) + 1),
    ))
end

function entry_chunk_coords(
    array::ChunkedArray{T, 2},
    entry_range::AbstractUnitRange{<:Integer},
)::CartesianIndices{2, Tuple{UnitRange{Int}, UnitRange{Int}}} where {T}
    n_rows = array.shape[1]
    n_rows_per_chunk, n_columns_per_chunk = array.chunk_shape
    first_column = fld(Int(first(entry_range)) - 1, n_rows) + 1
    last_column = fld(Int(last(entry_range)) - 1, n_rows) + 1
    return CartesianIndices((
        1:cld(n_rows, n_rows_per_chunk),
        (fld(first_column - 1, n_columns_per_chunk) + 1):(fld(last_column - 1, n_columns_per_chunk) + 1),
    ))
end

# Throw if the property the array was read from was modified since. Only lazy arrays know this.
function require_unmodified(::AbstractArray)::Nothing
    return nothing
end

function require_unmodified(array::ChunkedArray)::Nothing
    if array.is_invalidated[]
        error("the property was modified after this lazy array was read from it")
    end
    return nothing
end

function Formats.is_lazy_array(::ChunkedArray)::Bool
    return true
end

function Formats.invalidate_lazy_array!(array::ChunkedArray)::Nothing
    array.is_invalidated[] = true
    Formats.purge_lazy_array!(array)
    return nothing
end

function Formats.purge_lazy_array!(array::ChunkedArray)::Nothing
    pooled_chunk_indices = lock(array.pooled_chunk_indices_lock) do
        indices = collect(array.pooled_chunk_indices)
        empty!(array.pooled_chunk_indices)
        return indices
    end
    for chunk_index in pooled_chunk_indices
        try
            delete!(array.pool.chunks, (array.source_id, chunk_index))
        catch exception
            # The pool may have evicted the chunk already.
            if !(exception isa KeyError)
                rethrow()  # UNTESTED
            end
        end
    end
    clear_materialization!(array.materialization_cell)
    return nothing
end

# A new `Array` of element type `E` holding all of the array, which isn't shared. It is read in whole chunks, which
# bypass the pool.
function new_materialization(array::ChunkedArray{T, N}, ::Type{E} = T)::Array{E, N} where {T, N, E}
    materialization = Array{E, N}(undef, array.shape)
    DiskArrays.readblock!(array, materialization, Base.OneTo.(array.shape)...)
    return materialization
end

# The `Array` holding all of the array, shared by all its callers while any of them holds it. Reads it if no caller
# holds it.
function shared_materialization!(array::ChunkedArray{T, N})::Array{T, N} where {T, N}
    require_unmodified(array)
    return materialization!(() -> new_materialization(array), array.materialization_cell)
end

# Without `copy` or a different `eltype`, this is a read-only view of the shared materialization. Otherwise it is a new
# array owned by the caller: a copy of the materialization if a caller holds it, otherwise a new read that isn't shared.
function TanayLabUtilities.MatrixFormats.densify(
    array::ChunkedArray{T, N};
    copy::Bool = false,
    eltype::Maybe{Type} = nothing,
)::AbstractArray where {T, N}
    densified_eltype = something(eltype, T)
    if !copy && densified_eltype == T
        return read_only_array(shared_materialization!(array))
    end
    materialization = existing_materialization(array.materialization_cell)
    if materialization === nothing
        return new_materialization(array, densified_eltype)
    else
        return Array{densified_eltype, N}(materialization)
    end
end

function TanayLabUtilities.MatrixLayouts.plain_array(
    array::ChunkedArray;
    flip_as::Maybe{Type} = nothing,  # NOLINT
    contiguous::Bool = false,  # NOLINT
)::Array
    return shared_materialization!(array)
end

# Reusable buffers for reading chunks of a `ChunkedArray` with no allocation: one stored chunk, for the chunks a read
# uses only part of, and the lists of the chunks a read needs. The `held_chunk_coords` are the coordinates of the chunk
# the stored chunk holds, if any. The `chunk_reader` is the array's, with its concrete type `R`, so a read through the
# scratch calls it without boxing its arguments.
mutable struct ChunkReadScratch{T, N, R}
    const chunk_reader::R
    const chunk::Array{T, N}
    held_chunk_coords::Maybe{CartesianIndex{N}}
    const missing_chunk_coords::Vector{CartesianIndex{N}}
    const empty_chunk_coords::Vector{CartesianIndex{N}}
    const nonempty_with_offset::Vector{Tuple{CartesianIndex{N}, Int, Int, UInt16}}
end

function ChunkReadScratch(array::ChunkedArray{T, N})::ChunkReadScratch{T, N} where {T, N}
    chunk_reader = array.chunk_reader
    return ChunkReadScratch{T, N, typeof(chunk_reader)}(
        chunk_reader,
        Array{T, N}(undef, array.chunk_shape),
        nothing,
        CartesianIndex{N}[],
        CartesianIndex{N}[],
        Tuple{CartesianIndex{N}, Int, Int, UInt16}[],
    )
end

# `parallel_foreach_column_wo_rng` reads each column of a lazy matrix into a buffer, decoding whole chunks straight into
# it and the trailing-edge chunk through a scratch chunk, bypassing the pool. If a caller holds the materialization, the
# loop reads it through `plain_array` instead.
function TanayLabUtilities.ParallelLoops.column_scratch(array::ChunkedArray{T, 2})::Maybe{NamedTuple} where {T}
    if existing_materialization(array.materialization_cell) !== nothing
        return nothing
    end
    return (column = Matrix{T}(undef, array.shape[1], 1), read_scratch = ChunkReadScratch(array))
end

function TanayLabUtilities.ParallelLoops.read_column!(
    scratch::NamedTuple{(:column, :read_scratch), <:Tuple{Matrix{T}, ChunkReadScratch{T, 2}}},
    array::ChunkedArray{T, 2},
    column_index::Integer,
)::AbstractVector{T} where {T}
    require_unmodified(array)
    read_chunks!(array, scratch.column, (1:array.shape[1], column_index:column_index), scratch.read_scratch)
    return view(scratch.column, :, 1)
end

# A stored packed matrix is read in bands of its rows, which are the `destination` columns. Each band is read from all
# the stored columns at once, so a chunk is decoded once for each band it overlaps, instead of once for each element.
# The `RELAYOUT_BUDGET_KB` bounds the size of a band. A materialized matrix is read from its memory instead.
function TanayLabUtilities.MatrixLayouts.unnamed_relayout(
    destination::PackedDenseMatrix{T},
    source::Transpose{T, ChunkedArray{T, 2}},
)::AbstractMatrix where {T}
    @assert size(destination) == size(source)
    stored = parent(source)
    require_unmodified(stored)
    materialization = existing_materialization(stored.materialization_cell)
    if materialization !== nothing
        return TanayLabUtilities.MatrixLayouts.unnamed_relayout(destination, transpose(materialization))
    end

    n_destination_rows, n_destination_columns = size(destination)
    budget_bytes = TanayLabUtilities.MatrixLayouts.RELAYOUT_BUDGET_KB * 1024
    n_band_columns = clamp(div(budget_bytes, n_destination_rows * sizeof(T)), 1, n_destination_columns)
    # Each column of the band values is a slice of a stored column, and each row is a band column.
    band_values = Matrix{T}(undef, n_band_columns, n_destination_rows)
    n_workers = max_worker_id(n_destination_rows)
    read_scratch_per_worker = ChunkReadScratch{T, 2}[ChunkReadScratch(stored) for _ in 1:n_workers]
    progress = DebugProgress(n_destination_columns; group = :daf_loops, desc = "PackedDenseMatrix.relayout")

    for first_band_column in 1:n_band_columns:n_destination_columns
        band_columns = first_band_column:min(first_band_column + n_band_columns - 1, n_destination_columns)
        band_slices = view(band_values, 1:length(band_columns), :)
        parallel_loop_wo_rng(1:n_destination_rows; name = "PackedDenseMatrix.relayout.read") do destination_row::Int
            read_chunks!(
                stored,
                view(band_slices, :, destination_row:destination_row),
                (band_columns, destination_row:destination_row),
                read_scratch_per_worker[current_worker_id(destination_row, n_destination_rows)],
            )
            return nothing
        end
        parallel_loop_wo_rng(band_columns; name = "PackedDenseMatrix.relayout.write", progress) do destination_column
            write_in_turn(destination, destination_column) do
                fill_column!(destination, destination_column) do column_values
                    copyto!(column_values, view(band_slices, destination_column - first_band_column + 1, :))
                    return nothing
                end
                return nothing
            end
            return nothing
        end
    end
    return destination
end

# A `ChunkedArray` rejects writes, so it needs no read-only wrapper. Without one, broadcasting, `view` and `similar` see
# the lazy array itself.
function TanayLabUtilities.ReadOnlyArrays.read_only_array(array::ChunkedArray)::ChunkedArray
    return array
end

function TanayLabUtilities.ReadOnlyArrays.is_read_only_array(::ChunkedArray)::Bool
    return true
end

function Base.size(array::ChunkedArray{T, N})::NTuple{N, Int} where {T, N}
    return array.shape
end

function DiskArrays.haschunks(::ChunkedArray)::DiskArrays.Chunked
    return DiskArrays.Chunked()
end

function DiskArrays.eachchunk(array::ChunkedArray{T, N})::DiskArrays.GridChunks where {T, N}
    return DiskArrays.GridChunks(array, array.chunk_shape)
end

# `ChunkedArray` doesn't expose `strides` (chunked storage), so the default `MatrixLayouts.major_axis`
# fallback returns `nothing` and breaks `assert_valid_matrix`. The wire format is column-major (flat matrices
# decode column tiles directly; packed shards use chunk shape `(_, 1)` slabbed along columns), so this declares it.
function TanayLabUtilities.MatrixLayouts.major_axis(::ChunkedArray{T, 2})::Maybe{Int8} where {T}
    return TanayLabUtilities.MatrixLayouts.Columns
end

# A view of some of the rows and columns of a `ChunkedArray` (as made by DiskArrays) keeps its columns. DiskArrays has
# no public name for the type of its views.
function TanayLabUtilities.MatrixLayouts.major_axis(
    ::DiskArrays.SubDiskArray{T, 2, <:ChunkedArray{T, 2}},
)::Maybe{Int8} where {T}
    return TanayLabUtilities.MatrixLayouts.Columns
end

function DiskArrays.readblock!(
    array::ChunkedArray{T, N},
    destination::AbstractArray{<:Any, N},
    ranges::Vararg{AbstractUnitRange, N},
)::Nothing where {T, N}
    require_unmodified(array)
    materialization = existing_materialization(array.materialization_cell)
    if materialization !== nothing
        destination .= view(materialization, ranges...)
        return nothing
    end
    int_ranges = map(int_index, ranges)
    if !read_chunks_in_parallel!(array, destination, int_ranges)
        read_chunks!(array, destination, int_ranges, nothing)
    end
    return nothing
end

# Read the chunks of the requested `ranges` into the `destination` in parallel, if they hold more than one piece of
# `piece_bytes` (by default, `MEMORY_PIECE_BYTES` of decoded data) and the read isn't inside a parallel loop. Otherwise
# return `false`, without reading anything. The pieces are runs of whole chunks along the last dimension, read in their
# storage order. Each worker reads through its own scratch, so the pool is neither read nor written.
function read_chunks_in_parallel!(
    array::ChunkedArray{T, N},
    destination::AbstractArray{<:Any, N},
    ranges::NTuple{N, <:AbstractUnitRange};
    piece_bytes::Integer = MEMORY_PIECE_BYTES,
)::Bool where {T, N}
    if max_concurrent_workers() == 1
        return false
    end

    last_range = ranges[N]
    chunk_length = array.chunk_shape[N]
    first_chunk_index = div(first(last_range) - 1, chunk_length) + 1
    last_chunk_index = div(last(last_range) - 1, chunk_length) + 1
    n_chunks = last_chunk_index - first_chunk_index + 1
    chunk_slab_bytes = chunk_length * effective_sizeof(T) * prod(length, ranges[1:(N - 1)]; init = 1)
    n_chunks_per_piece = max(1, div(piece_bytes, chunk_slab_bytes))
    n_pieces = cld(n_chunks, n_chunks_per_piece)
    if n_pieces < 2
        return false
    end

    scratch_per_worker = ChunkReadScratch{T, N}[ChunkReadScratch(array) for _ in 1:max_worker_id(n_pieces)]
    parallel_loop_wo_rng(1:n_pieces; name = "ChunkedArray.read") do piece_index
        piece_first_chunk_index = first_chunk_index + (piece_index - 1) * n_chunks_per_piece
        piece_last_chunk_index = min(last_chunk_index, piece_first_chunk_index + n_chunks_per_piece - 1)
        piece_range =
            max(first(last_range), (piece_first_chunk_index - 1) * chunk_length + 1):min(
                last(last_range),
                piece_last_chunk_index * chunk_length,
            )
        piece_destination = view(
            destination,
            ntuple(dim -> axes(destination, dim), N - 1)...,
            (first(piece_range) - first(last_range) + 1):(last(piece_range) - first(last_range) + 1),
        )
        read_chunks!(
            array,
            piece_destination,
            (ranges[1:(N - 1)]..., piece_range),
            scratch_per_worker[current_worker_id(piece_index, n_pieces)],
        )
        return nothing
    end
    return true
end

# DiskArrays finds the chunks of `Int` positions only, so indices of other integer types are converted first.
function Base.getindex(array::ChunkedArray, indices...)
    return invoke(getindex, Tuple{DiskArrays.AbstractDiskArray, Vararg{Any}}, array, map(int_index, indices)...)
end

function Base.view(array::ChunkedArray, indices::Union{Integer, AbstractArray, Colon}...)
    return invoke(view, Tuple{DiskArrays.AbstractDiskArray, Vararg{Any}}, array, map(int_index, indices)...)
end

# The `index` with its integer positions as `Int`. A mask of `Bool` values stays as it is.
function int_index(index::Any)::Any
    return index
end

function int_index(index::Integer)::Integer
    return index isa Bool ? index : Int(index)
end

function int_index(index::AbstractUnitRange{<:Integer})::AbstractUnitRange{<:Integer}
    return UnitRange{Int}(index)
end

function int_index(index::AbstractVector{<:Integer})::AbstractVector{<:Integer}
    return eltype(index) == Bool ? index : convert(AbstractVector{Int}, index)
end

# Read the chunks of the requested `ranges` into the `destination`. Without a `scratch`, chunks are looked up in the
# pool, and the chunks the read uses only part of are decoded into new chunks and pooled. With a `scratch`, the pool is
# neither read nor written, and such chunks are decoded into the scratch chunk. The chunk the scratch holds is copied
# from it. So consecutive reads that share a chunk decode it once.
function read_chunks!(
    array::ChunkedArray{T, N},
    destination::AbstractArray{<:Any, N},
    ranges::NTuple{N, <:AbstractUnitRange},
    scratch::Maybe{ChunkReadScratch{T, N}},
)::Nothing where {T, N}
    first_chunk_coords = ntuple(dim -> div(first(ranges[dim]) - 1, array.chunk_shape[dim]) + 1, Val(N))
    last_chunk_coords = ntuple(dim -> div(last(ranges[dim]) - 1, array.chunk_shape[dim]) + 1, Val(N))
    chunk_range = CartesianIndices(ntuple(dim -> first_chunk_coords[dim]:last_chunk_coords[dim], Val(N)))

    if scratch === nothing
        # The pool is never read back after fetching: a read may span more chunks than it holds, and other threads
        # may evict chunks at any time. So each chunk is copied into the destination as soon as it is at hand.
        missing_chunk_coords = CartesianIndex{N}[]
        for chunk_coords in chunk_range
            chunk = get(array.pool.chunks, chunk_key(array, chunk_coords), nothing)::Maybe{Array{T, N}}  # NOJET
            if chunk === nothing
                push!(missing_chunk_coords, chunk_coords)
            else
                copy_chunk_into_destination!(destination, chunk, chunk_coords, array.chunk_shape, ranges)
            end
        end
    else
        missing_chunk_coords = empty!(scratch.missing_chunk_coords)
        for chunk_coords in chunk_range
            if chunk_coords == scratch.held_chunk_coords
                held_chunk = view(scratch.chunk, Base.OneTo.(chunk_shape_in_array(array, chunk_coords))...)
                copy_chunk_into_destination!(destination, held_chunk, chunk_coords, array.chunk_shape, ranges)
            else
                push!(missing_chunk_coords, chunk_coords)
            end
        end
    end

    chunk_reader = scratch === nothing ? array.chunk_reader : scratch.chunk_reader
    if chunk_reader isa EncodedChunkReader
        fetch_chunks_coalesced!(array, chunk_reader, missing_chunk_coords, destination, ranges, scratch)
    else
        read_decoded_chunks!(array, chunk_reader, missing_chunk_coords, destination, ranges, scratch)
    end
    return nothing
end

# Read each missing chunk with `read_chunk!`, which reads it already decoded, into the `destination` slice of the
# requested `ranges`.
function read_decoded_chunks!(
    array::ChunkedArray{T, N},
    read_chunk!::Function,
    missing_chunk_coords::Vector{CartesianIndex{N}},
    destination::AbstractArray{<:Any, N},
    ranges::NTuple{N, <:AbstractUnitRange},
    scratch::Maybe{ChunkReadScratch{T, N}},
)::Nothing where {T, N}
    for chunk_coords in missing_chunk_coords
        chunk_shape = chunk_shape_in_array(array, chunk_coords)
        chunk_ranges = ntuple(N) do dim
            first_in_array = (chunk_coords[dim] - 1) * array.chunk_shape[dim] + 1
            return first_in_array:(first_in_array + chunk_shape[dim] - 1)
        end
        read_chunk_into_destination!(
            array,
            destination,
            chunk_coords,
            ranges,
            scratch;
            is_padded = false,
        ) do chunk_destination
            read_chunk!(chunk_destination, chunk_ranges)
            return nothing
        end
    end
    return nothing
end

# Read the chunk at `chunk_coords` into the `destination` slice of the requested `ranges`. The `fill_chunk!` function
# fills an array, contiguous in memory, with the stored chunk. If `is_padded`, a chunk at the trailing edge of the array
# is stored in the full chunk shape.
#
# A chunk the read uses whole is filled straight into its slice of the `destination`, if that slice is contiguous in
# memory and has the shape of the stored chunk. Otherwise the chunk is filled into a new array, then copied into the
# `destination`, and pooled if the read used only part of it. With a `scratch`, such a chunk is filled into the scratch
# chunk instead, and isn't pooled.
function read_chunk_into_destination!(
    fill_chunk!::Function,
    array::ChunkedArray{T, N},
    destination::AbstractArray{<:Any, N},
    chunk_coords::CartesianIndex{N},
    ranges::NTuple{N, <:AbstractUnitRange},
    scratch::Maybe{ChunkReadScratch{T, N}};
    is_padded::Bool,
)::Nothing where {T, N}
    chunk_shape = chunk_shape_in_array(array, chunk_coords)
    stored_chunk_shape = is_padded ? array.chunk_shape : chunk_shape
    is_whole_chunk_used = all(1:N) do dim
        first_in_array = (chunk_coords[dim] - 1) * array.chunk_shape[dim] + 1
        last_in_array = first_in_array + chunk_shape[dim] - 1
        return first(ranges[dim]) <= first_in_array && last_in_array <= last(ranges[dim])
    end

    if is_whole_chunk_used && isbitstype(T) && eltype(destination) == T && stored_chunk_shape == chunk_shape
        destination_ranges = ntuple(Val(N)) do dim
            first_in_destination = (chunk_coords[dim] - 1) * array.chunk_shape[dim] + 2 - first(ranges[dim])
            return first_in_destination:(first_in_destination + chunk_shape[dim] - 1)
        end
        destination_slice = view(destination, destination_ranges...)
        if is_contiguous_array(destination_slice)
            fill_chunk!(destination_slice)
            return nothing
        end
    end

    if scratch !== nothing
        # The slice of the scratch chunk is contiguous for the `(n,)` and `(n, 1)` chunks of vectors and matrices.
        scratch_slice = view(scratch.chunk, Base.OneTo.(stored_chunk_shape)...)
        if is_contiguous_array(scratch_slice)
            scratch.held_chunk_coords = nothing
            fill_chunk!(scratch_slice)
            scratch.held_chunk_coords = chunk_coords
            chunk = view(scratch_slice, Base.OneTo.(chunk_shape)...)
            copy_chunk_into_destination!(destination, chunk, chunk_coords, array.chunk_shape, ranges)
            return nothing
        end
    end

    stored_chunk = Array{T, N}(undef, stored_chunk_shape)
    fill_chunk!(stored_chunk)
    if stored_chunk_shape == chunk_shape
        chunk = stored_chunk
    else
        chunk = stored_chunk[ntuple(dim -> 1:chunk_shape[dim], Val(N))...]
    end
    copy_chunk_into_destination!(destination, chunk, chunk_coords, array.chunk_shape, ranges)
    if !is_whole_chunk_used && scratch === nothing
        pool_chunk!(array, chunk, chunk_coords)
    end
    return nothing
end

# Clamped chunk extent (in elements) along each dim. For interior chunks this equals `array.chunk_shape`; for
# chunks at the trailing edge of any dim it is smaller.
function chunk_shape_in_array(array::ChunkedArray{T, N}, chunk_coords::CartesianIndex{N})::NTuple{N, Int} where {T, N}
    return ntuple(N) do dim
        first_in_array = (chunk_coords[dim] - 1) * array.chunk_shape[dim] + 1
        return min(array.chunk_shape[dim], array.shape[dim] - first_in_array + 1)
    end
end

# The key of a chunk of the array in its pool.
function chunk_key(array::ChunkedArray{T, N}, chunk_coords::CartesianIndex{N})::Tuple{Int, Int} where {T, N}
    chunk_grid_shape = ntuple(dim -> cld(array.shape[dim], array.chunk_shape[dim]), Val(N))
    return (array.source_id, LinearIndices(chunk_grid_shape)[chunk_coords])
end

# Keep a fetched chunk in the pool. Only chunks a read used part of are kept, so sweeps over whole chunks don't push out
# the chunks that partial reads revisit.
function pool_chunk!(
    array::ChunkedArray{T, N},
    chunk::Array{T, N},
    chunk_coords::CartesianIndex{N},
)::Nothing where {T, N}
    chunks = array.pool.chunks
    maxsize = chunk_pool_budget_kb(array.pool.is_http) * 1024
    if chunks.maxsize != maxsize
        resize!(chunks; maxsize)
    end
    key = chunk_key(array, chunk_coords)
    lock(array.pooled_chunk_indices_lock) do
        push!(array.pooled_chunk_indices, key[2])
        return nothing
    end
    chunks[key] = chunk
    return nothing
end

# Copy the portion of a decoded `chunk` that intersects the user-requested `ranges` into the corresponding slice of
# `destination`.
function copy_chunk_into_destination!(
    destination::AbstractArray{<:Any, N},
    chunk::AbstractArray{T, N},
    chunk_coords::CartesianIndex{N},
    chunk_shape::NTuple{N, Int},
    ranges::NTuple{N, <:AbstractUnitRange},
)::Nothing where {T, N}
    chunk_first_in_array = ntuple(dim -> (chunk_coords[dim] - 1) * chunk_shape[dim] + 1, Val(N))
    chunk_last_in_array = ntuple(dim -> chunk_first_in_array[dim] + size(chunk, dim) - 1, Val(N))
    copy_first_in_array = ntuple(dim -> max(first(ranges[dim]), chunk_first_in_array[dim]), Val(N))
    copy_last_in_array = ntuple(dim -> min(last(ranges[dim]), chunk_last_in_array[dim]), Val(N))
    destination_ranges = ntuple(N) do dim
        return (copy_first_in_array[dim] - first(ranges[dim]) + 1):(copy_last_in_array[dim] - first(ranges[dim]) + 1)
    end
    chunk_ranges = ntuple(N) do dim
        first_in_chunk = copy_first_in_array[dim] - chunk_first_in_array[dim] + 1
        last_in_chunk = copy_last_in_array[dim] - chunk_first_in_array[dim] + 1
        return first_in_chunk:last_in_chunk
    end
    @views destination[destination_ranges...] .= chunk[chunk_ranges...]
    return nothing
end

# Sort missing chunks by byte offset, group consecutive ones into byte-contiguous spans (gap <=
# `DAF_HTTP_MAX_COALESCE_GAP_KB`), fetch each span, and decode each chunk via `chunk_reader.decode_chunk!` into the
# `destination` slice of the requested `ranges`. Empty chunks (those for which `chunk_reader.chunk_byte_range` returns
# `nothing`, i.e. packed fill chunks) become tiles of the fill value without fetching anything.
function fetch_chunks_coalesced!(
    array::ChunkedArray{T, N},
    chunk_reader::EncodedChunkReader,
    missing_chunk_coords::Vector{CartesianIndex{N}},
    destination::AbstractArray{<:Any, N},
    ranges::NTuple{N, <:AbstractUnitRange},
    scratch::Maybe{ChunkReadScratch{T, N}},
)::Nothing where {T, N}
    if isempty(missing_chunk_coords)
        return nothing
    end
    chunk_reader.ensure_index()
    if scratch === nothing
        empty_chunk_coords = CartesianIndex{N}[]
        nonempty_with_offset = Tuple{CartesianIndex{N}, Int, Int, UInt16}[]
    else
        empty_chunk_coords = empty!(scratch.empty_chunk_coords)
        nonempty_with_offset = empty!(scratch.nonempty_with_offset)
    end
    for chunk_coords in missing_chunk_coords
        range = chunk_reader.chunk_byte_range(chunk_coords)
        if range === nothing
            push!(empty_chunk_coords, chunk_coords)  # UNTESTED
        else
            push!(nonempty_with_offset, (chunk_coords, range[1], range[2], range[3]))
        end
    end
    for chunk_coords in empty_chunk_coords
        read_chunk_into_destination!(  # UNTESTED
            array,
            destination,
            chunk_coords,
            ranges,
            scratch;
            is_padded = false,
        ) do chunk_destination
            fill!(chunk_destination, shard_fill_value(T))  # NOJET # UNTESTED
            return nothing  # UNTESTED
        end
    end

    if isempty(nonempty_with_offset)
        return nothing  # UNTESTED
    end
    # The chunks are usually stored in order, which is cheaper to check than to sort.
    if !issorted(nonempty_with_offset; by = entry -> entry[2])
        sort!(nonempty_with_offset; by = entry -> entry[2])  # UNTESTED
    end
    max_gap_bytes = packed_http_max_coalesce_gap_bytes()

    span_first_index = 1
    span_last_byte_end = nonempty_with_offset[1][3]
    for next_index in 2:length(nonempty_with_offset)
        next_offset = nonempty_with_offset[next_index][2]
        gap_n_bytes = next_offset - span_last_byte_end
        if gap_n_bytes <= max_gap_bytes
            span_last_byte_end = nonempty_with_offset[next_index][3]
        else
            fetch_chunk_span!(
                array,
                chunk_reader,
                destination,
                ranges,
                nonempty_with_offset,
                span_first_index,
                next_index - 1,
                scratch,
            )
            span_first_index = next_index
            span_last_byte_end = nonempty_with_offset[next_index][3]
        end
    end
    fetch_chunk_span!(
        array,
        chunk_reader,
        destination,
        ranges,
        nonempty_with_offset,
        span_first_index,
        length(nonempty_with_offset),
        scratch,
    )
    return nothing
end

# Fetch the byte-contiguous span from `span_first_index` through `span_last_index` (inclusive, indices into
# `nonempty_with_offset`) with one call of `chunk_reader.byte_fetcher` (an HTTP Range GET, or a slice of a local
# buffer), and decode each chunk in the span via `chunk_reader.decode_chunk!` into the `destination` slice of the
# requested `ranges`.
function fetch_chunk_span!(
    array::ChunkedArray{T, N},
    chunk_reader::EncodedChunkReader,
    destination::AbstractArray{<:Any, N},
    ranges::NTuple{N, <:AbstractUnitRange},
    nonempty_with_offset::Vector{Tuple{CartesianIndex{N}, Int, Int, UInt16}},
    span_first_index::Int,
    span_last_index::Int,
    scratch::Maybe{ChunkReadScratch{T, N}},
)::Nothing where {T, N}
    first_offset = nonempty_with_offset[span_first_index][2]
    last_end = nonempty_with_offset[span_last_index][3]
    span_bytes = chunk_reader.byte_fetcher(first_offset, last_end - first_offset)

    for span_index in span_first_index:span_last_index
        chunk_coords, chunk_offset, chunk_end, chunk_method = nonempty_with_offset[span_index]
        offset_in_span = chunk_offset - first_offset
        chunk_bytes = view(span_bytes, (offset_in_span + 1):(chunk_end - first_offset))
        read_chunk_into_destination!(
            array,
            destination,
            chunk_coords,
            ranges,
            scratch;
            chunk_reader.is_padded,
        ) do chunk_destination
            chunk_reader.decode_chunk!(chunk_destination, chunk_bytes, chunk_method)
            return nothing
        end
    end
    return nothing
end

# Closure factory for the chunk-byte-range function over a flat (column-major, contiguous, uncompressed) byte
# stream where every chunk has shape `chunk_shape` (with `1` in every dim past the first, so each chunk is
# byte-contiguous on disk). Used by `StripedVector` and `StripedMatrix`.
function flat_chunk_byte_range_closure(  # ONLY SEEMS UNTESTED
    shape::NTuple{N, Int},
    chunk_shape::NTuple{N, Int},
    sizeof_T::Int,
)::Function where {N}
    function compute_range(chunk_coords::CartesianIndex{N})::Tuple{Int, Int, UInt16}
        first_linear_position = 0
        stride = 1
        for dim in 1:N
            first_in_dim = (chunk_coords[dim] - 1) * chunk_shape[dim] + 1
            first_linear_position += (first_in_dim - 1) * stride
            stride *= shape[dim]
        end
        chunk_n_elements = 1
        for dim in 1:N
            first_in_dim = (chunk_coords[dim] - 1) * chunk_shape[dim] + 1
            chunk_n_elements *= min(chunk_shape[dim], shape[dim] - first_in_dim + 1)
        end
        byte_offset = first_linear_position * sizeof_T
        return (byte_offset, byte_offset + chunk_n_elements * sizeof_T, UInt16(0))
    end
    return compute_range
end

# The decoder of a flat chunk: copy the raw bytes into the `destination`. The `method` argument is part of the shared
# `ChunkedArray` decode contract and ignored here (flat reads have no ZIP framing).
function decode_flat_chunk!(destination::AbstractArray{T}, bytes::AbstractVector{UInt8}, ::UInt16)::Nothing where {T}
    @assert length(bytes) == length(destination) * sizeof(T)
    GC.@preserve destination bytes unsafe_copyto!(Ptr{UInt8}(pointer(destination)), pointer(bytes), length(bytes))
    return nothing
end

"""
    StripedVector(
        ::Type{T},
        n_elements::Integer,
        stripe_n_elements::Integer,
        byte_fetcher::Function,
    )::ChunkedArray{T, 1}

Factory for a lazy 1-D `DiskArrays.AbstractDiskArray` that fetches a flat dense numeric vector served over
HTTP in stripes (Range GETs of `stripe_n_elements` elements at a time, coalesced when adjacent).
"""
function StripedVector(
    ::Type{T},
    n_elements::Integer,
    stripe_n_elements::Integer,
    byte_fetcher::Function,
)::ChunkedArray{T, 1} where {T}
    shape = (Int(n_elements),)
    chunk_shape = (Int(stripe_n_elements),)
    chunk_reader = EncodedChunkReader(
        decode_flat_chunk!,
        false,
        () -> nothing,
        flat_chunk_byte_range_closure(shape, chunk_shape, sizeof(T)),
        byte_fetcher,
    )
    return ChunkedArray{T, 1}(shape, chunk_shape, chunk_reader, HTTP_CHUNK_POOL)
end

"""
    StripedMatrix(
        ::Type{T},
        n_rows::Integer,
        n_columns::Integer,
        stripe_n_rows::Integer,
        byte_fetcher::Function,
    )::ChunkedArray{T, 2}

Factory for a lazy 2-D `DiskArrays.AbstractDiskArray` that fetches a flat dense numeric column-major matrix
served over HTTP in column tiles of shape `(stripe_n_rows, 1)` (coalesced when adjacent).
"""
function StripedMatrix(
    ::Type{T},
    n_rows::Integer,
    n_columns::Integer,
    stripe_n_rows::Integer,
    byte_fetcher::Function,
)::ChunkedArray{T, 2} where {T}
    shape = (Int(n_rows), Int(n_columns))
    chunk_shape = (Int(stripe_n_rows), 1)
    chunk_reader = EncodedChunkReader(
        decode_flat_chunk!,
        false,
        () -> nothing,
        flat_chunk_byte_range_closure(shape, chunk_shape, sizeof(T)),
        byte_fetcher,
    )
    return ChunkedArray{T, 2}(shape, chunk_shape, chunk_reader, HTTP_CHUNK_POOL)
end

"""
    PackedDenseArray(
        ::Type{T},
        shape::NTuple{N, Int},
        chunk_shape::NTuple{N, Int},
        codec::PackedCodec,
        index_location::Symbol,
        byte_fetcher::Function,
        suffix_byte_fetcher::Function;
        pool::ChunkPool = HTTP_CHUNK_POOL,
    )::ChunkedArray{T, N}

Factory for a lazy N-dimensional `DiskArrays.AbstractDiskArray` that fetches a v3-sharded packed dense array, served
over HTTP or held locally. The shard index footer is fetched once on first read (via `suffix_byte_fetcher` when
`index_location == :end`, otherwise via `byte_fetcher(0, index_size)`); subsequent reads look up per-chunk byte ranges
in the cached index, coalesce adjacent ones, and decode each fetched chunk through the codec pipeline.
"""
function PackedDenseArray(
    ::Type{T},
    shape::NTuple{N, Int},
    chunk_shape::NTuple{N, Int},
    codec::PackedCodec,
    index_location::Symbol,
    byte_fetcher::Function,
    suffix_byte_fetcher::Function;
    pool::ChunkPool = HTTP_CHUNK_POOL,
)::ChunkedArray{T, N} where {T, N}
    chunks_per_shard = Zarr.Codecs.V3Codecs.calculate_chunks_per_shard(shape, chunk_shape)
    sharding_codec =
        build_shard_metadata(T, shape, chunk_shape, v3_bytes_codecs_for(codec, T), index_location).pipeline.array_bytes
    index_size = Zarr.Codecs.V3Codecs.compute_encoded_index_size(chunks_per_shard, sharding_codec)
    # Fetched and decoded once, even when several threads read the array for the first time together.
    shard_index = OncePerProcess{Zarr.Codecs.V3Codecs.ShardIndex{N}}() do
        index_bytes = if index_location == :end
            suffix_byte_fetcher(index_size)  # UNTESTED
        else
            byte_fetcher(0, index_size)
        end
        return Zarr.Codecs.V3Codecs.decode_shard_index(
            resident_bytes_as_vector(index_bytes),
            chunks_per_shard,
            sharding_codec,
        )
    end

    function ensure_index()::Nothing
        shard_index()
        return nothing
    end

    function chunk_byte_range(chunk_coords::CartesianIndex{N})::Maybe{Tuple{Int, Int, UInt16}}
        range = Zarr.Codecs.V3Codecs.get_chunk_slice(shard_index(), Tuple(chunk_coords))
        if range === nothing
            return nothing  # UNTESTED
        end
        # Zarr's result isn't inferred, so the reads of every chunk would box it.
        return (Int(range[1])::Int, Int(range[2])::Int, UInt16(0))
    end

    # The sharding codec pads trailing-edge chunks to the full inner-chunk shape with the array's fill value.
    function decode_chunk!(destination::AbstractArray{T, N}, encoded::AbstractVector{UInt8}, method::UInt16)::Nothing
        if isbitstype(T)
            decode_packed_chunk!(destination, encoded, codec.compression, method)
        else
            Zarr.pipeline_decode!(sharding_codec.codecs, destination, bytes_as_vector(encoded))
        end
        return nothing
    end

    chunk_reader = EncodedChunkReader(decode_chunk!, true, ensure_index, chunk_byte_range, byte_fetcher)
    return ChunkedArray{T, N}(shape, chunk_shape, chunk_reader, pool)
end

"""
    ZipShardArray(
        ::Type{T},
        shape::NTuple{N, Int},
        chunk_shape::NTuple{N, Int},
        codec::PackedCodec,
        byte_fetcher::Function,
        suffix_byte_fetcher::Function;
        pool::ChunkPool = HTTP_CHUNK_POOL,
    )::ChunkedArray{T, N}

Factory for a lazy N-dimensional `DiskArrays.AbstractDiskArray` that reads a ZIP-archive shard file via its
central directory. `byte_fetcher` and `suffix_byte_fetcher` abstract over the source (HTTP range GETs, an
mmap of a local file, the in-memory bytes of an outer-ZIP entry).

On first read, the EOCD region (a fixed-size tail block) is fetched to learn the CD's absolute offset, and then the
whole CD is fetched in one read. Each chunk's CD entry is located in it at `(chunk_index - 1) * cd_entry_size`
(fixed-size entries, see `inner_chunk_name_bytes`) and parsed on demand, so no code walks the CD. Per-chunk reads
coalesce adjacent byte ranges and decode through `decode_zip_entry!`.
"""
function ZipShardArray(
    ::Type{T},
    shape::NTuple{N, Int},
    chunk_shape::NTuple{N, Int},
    codec::PackedCodec,
    byte_fetcher::Function,
    suffix_byte_fetcher::Function;
    pool::ChunkPool = HTTP_CHUNK_POOL,
)::ChunkedArray{T, N} where {T, N}
    # Zarr's result isn't inferred. A concrete type keeps the closures below, which capture it, type-stable.
    chunks_per_shard = NTuple{N, Int}(Zarr.Codecs.V3Codecs.calculate_chunks_per_shard(shape, chunk_shape))
    inner_pipeline = build_inner_pipeline(T, v3_bytes_codecs_for(codec, T))
    method = zip_method_for_pipeline(inner_pipeline)
    cd_entry_size =
        CENTRAL_DIRECTORY_ENTRY_FIXED_SIZE +
        inner_chunk_name_length(chunks_per_shard, method) +
        ZIP64_CENTRAL_DIRECTORY_EXTRA_SIZE
    chunk_indices = CartesianIndices(chunks_per_shard)

    # Fetched once, even when several threads read the array for the first time together.
    cd_buffer = OncePerProcess{Vector{UInt8}}() do
        eocd_region = suffix_byte_fetcher(TRAILING_END_OF_CENTRAL_DIRECTORY_REGION_SIZE)
        # ZIP64 EOCD record sits first in the EOCD region; its signature is at byte 1 and the CD's absolute
        # offset is at byte 49 (skipping the 48 bytes of the signature, record size, version-made, version-needed,
        # disk numbers, entries-on-disk, total entries, and CD size).
        @assert read_little_endian_uint32(eocd_region, 1) == ZIP64_END_OF_CENTRAL_DIRECTORY_SIGNATURE
        cd_offset = read_little_endian_uint64(eocd_region, 1 + 48)
        # A concrete `Vector{UInt8}` keeps every `chunk_byte_range`'s `parse_zip_central_directory_entry` calls
        # type-stable. An abstract container boxes every `getindex` (measured ~1800x slowdown + N allocations per read
        # on the hot path).
        return resident_bytes_as_vector(byte_fetcher(Int(cd_offset), Int(prod(chunks_per_shard) * cd_entry_size)))
    end

    function ensure_index()::Nothing
        cd_buffer()
        return nothing
    end

    function chunk_byte_range(chunk_coords::CartesianIndex{N})::Tuple{Int, Int, UInt16}
        chunk_index = LinearIndices(chunk_indices)[chunk_coords]
        cd_buffer_bytes = cd_buffer()
        position = (chunk_index - 1) * cd_entry_size + 1
        data_offset, chunk_size, entry_method = parse_zip_central_directory_entry(cd_buffer_bytes, position)
        name_position = position + CENTRAL_DIRECTORY_ENTRY_FIXED_SIZE
        if !is_inner_chunk_name(cd_buffer_bytes, name_position, chunks_per_shard, chunk_index, entry_method)
            expected_name = inner_chunk_name_bytes(chunks_per_shard, chunk_index, entry_method)  # UNTESTED
            actual_name = view(cd_buffer_bytes, name_position:(name_position + length(expected_name) - 1))  # UNTESTED
            error(chomp("""  # UNTESTED
                        unexpected ZIP CD entry name: $(format_zip_entry_name(actual_name))
                        expected name: $(format_zip_entry_name(expected_name))
                        at chunk: $(chunk_index)
                        """))
        end
        return (Int(data_offset), Int(data_offset + chunk_size), entry_method)
    end

    # Each entry holds a full inner chunk, also at the trailing edge of the array.
    function decode_chunk!(destination::AbstractArray{T, N}, encoded::AbstractVector{UInt8}, method::UInt16)::Nothing
        decode_zip_entry!(destination, method, encoded, inner_pipeline, codec.compression)
        return nothing
    end

    chunk_reader = EncodedChunkReader(decode_chunk!, true, ensure_index, chunk_byte_range, byte_fetcher)
    return ChunkedArray{T, N}(shape, chunk_shape, chunk_reader, pool)
end

# Parse a single CD entry at `position` (1-based) in `cd_region_bytes` and return
# `(data_offset, compressed_size, compression_method)`. Callers compute the position by index
# arithmetic over the fixed-size CD entries (`cd_offset + i * cd_entry_size`), so this provides
# O(1) random access to any chunk's metadata without walking predecessors.
function parse_zip_central_directory_entry(
    cd_region_bytes::AbstractVector{UInt8},
    position::Int,
)::Tuple{UInt64, UInt64, UInt16}
    @assert read_little_endian_uint32(cd_region_bytes, position) == CENTRAL_DIRECTORY_ENTRY_SIGNATURE
    compression_method = read_little_endian_uint16(cd_region_bytes, position + 10)
    name_length = read_little_endian_uint16(cd_region_bytes, position + 28)
    extra_position = position + CENTRAL_DIRECTORY_ENTRY_FIXED_SIZE + Int(name_length)
    @assert read_little_endian_uint16(cd_region_bytes, extra_position) == ZIP64_EXTRA_HEADER_ID
    compressed_size = read_little_endian_uint64(cd_region_bytes, extra_position + 12)
    lfh_offset = read_little_endian_uint64(cd_region_bytes, extra_position + 20)
    # DEFLATE entries omit the ZIP64 extra from their LFH (the writer places the gzip header in
    # the name field, which must end exactly at the DEFLATE payload start, with no extra fields allowed
    # in between). Every other method's LFH carries the standard ZIP64 extra.
    lfh_extra_size = compression_method == DEFLATE_COMPRESSION_METHOD ? 0 : ZIP64_LOCAL_FILE_HEADER_EXTRA_SIZE
    lfh_size = UInt64(LOCAL_FILE_HEADER_FIXED_SIZE) + UInt64(name_length) + UInt64(lfh_extra_size)
    return (lfh_offset + lfh_size, compressed_size, compression_method)
end

# Decode one ZIP entry's bytes into the `destination` chunk per its CD-declared compression method.
# Method 0 (STORED) entry bytes are the output of `inner_pipeline` (the Zarr v3 codec pipeline the
# descriptor implies) verbatim. Method 93 (ZSTD) entry bytes are the same raw zstd frame the Zarr
# ZstdV3Codec produces. Method 8 (DEFLATE) entries hold a raw DEFLATE payload (the gzip header sits
# in the LFH name field and the trailer as dead bytes after the entry). Numbers are decoded by
# [`decode_packed_chunk!`](@ref). Strings go through the pipeline; for DEFLATE, we decompress the
# payload manually and then run only the array-to-bytes step of the pipeline.
#
# The CD-declared method must match what the descriptor codec implies. That is STORED iff the descriptor has
# no bytes-bytes codec, DEFLATE iff gzip, ZSTD iff zstd. Anything else is a contradiction between
# the two layers of metadata (e.g. STORED + zstd descriptor would claim "uncompressed" entry bytes
# that are actually a zstd frame).
function decode_zip_entry!(
    destination::AbstractArray{T},
    method::UInt16,
    encoded::AbstractVector{UInt8},
    inner_pipeline::Zarr.AbstractCodecPipeline,
    compression::Symbol,
)::Nothing where {T}
    expected_method = zip_method_for_pipeline(inner_pipeline)
    if method != expected_method
        descriptor_codec = # UNTESTED
            isempty(inner_pipeline.bytes_bytes) ? :none : nameof(typeof(inner_pipeline.bytes_bytes[1]))
        error(chomp("""  # UNTESTED
                    unexpected ZIP compression method: $(Int(method))
                    expected ZIP compression method: $(Int(expected_method))
                    for descriptor codec: $(descriptor_codec)
                    """))
    end
    if isbitstype(T)
        decode_packed_chunk!(destination, encoded, compression, method)
    elseif method == STORED_COMPRESSION_METHOD || method == ZSTD_COMPRESSION_METHOD
        Zarr.pipeline_decode!(inner_pipeline, destination, bytes_as_vector(encoded))
    elseif method == DEFLATE_COMPRESSION_METHOD
        raw_bytes = transcode(DeflateDecompressor, bytes_as_vector(encoded))
        array_bytes_pipeline = Zarr.V3Pipeline((), inner_pipeline.array_bytes, ())
        Zarr.pipeline_decode!(array_bytes_pipeline, destination, raw_bytes)  # NOJET
    else
        error("unsupported ZIP compression method $(Int(method)) for chunk decode")  # UNTESTED
    end
    return nothing
end

# Decode the `encoded` bytes of one packed numeric chunk into the memory of the `destination`, which must be contiguous
# and hold exactly the decoded chunk. The bytes are compressed by the `compression` codec. A gzip chunk is a raw DEFLATE
# payload in a ZIP entry (`method` 8), and a gzip frame otherwise. Nothing is allocated for the decoded bytes.
function decode_packed_chunk!(
    destination::AbstractArray{T},
    encoded::AbstractVector{UInt8},
    compression::Symbol,
    method::UInt16,
)::Nothing where {T}
    n_bytes = length(destination) * sizeof(T)
    GC.@preserve destination encoded begin
        destination_pointer = Ptr{UInt8}(pointer(destination))
        if compression == :zstd || compression == :gzip
            destination_bytes = unsafe_wrap(Vector{UInt8}, destination_pointer, n_bytes)
            if compression == :zstd
                decoded_size = try_decode!(ZstdCodec(), destination_bytes, encoded)
            elseif method == DEFLATE_COMPRESSION_METHOD
                decoded_size = try_decode!(DeflateCodec(), destination_bytes, encoded)
            else
                decoded_size = try_decode!(GzipCodec(), destination_bytes, encoded)
            end
            is_decoded = is_size(decoded_size) && Int(decoded_size) == n_bytes
        else
            # Every other codec is Blosc, which knows its compressor from its own header.
            decoded_size = blosc_decompress_ctx(pointer(encoded), destination_pointer, n_bytes, 1)
            is_decoded = decoded_size == n_bytes
        end
    end
    if !is_decoded
        error("failed to decode a packed chunk of $(n_bytes) bytes compressed by: $(compression)")  # UNTESTED
    end
    return nothing
end

# Encode the `raw_bytes` of one packed chunk through one bytes-to-bytes `codec` of its pipeline.
function encode_packed_chunk(codec::Zarr.Codecs.V3Codecs.V3Codec, raw_bytes::Vector{UInt8})::Vector{UInt8}
    return Zarr.Codecs.V3Codecs.codec_encode(codec, raw_bytes)
end

function encode_packed_chunk(  # NOT COMPILED
    codec::Zarr.Codecs.V3Codecs.BloscV3Codec,
    raw_bytes::Vector{UInt8},
)::Vector{UInt8}
    encoded = Vector{UInt8}(undef, length(raw_bytes) + MAX_OVERHEAD)
    encoded_size = GC.@preserve encoded blosc_encode!(codec, pointer(encoded), length(encoded), raw_bytes)
    return resize!(encoded, encoded_size)
end

# Encode the `raw_bytes` through Blosc into the `capacity` bytes at `destination`, and return the encoded size. Blosc
# shuffles the bytes of each element together, so it is given the codec's element size. Zarr.jl's own encoder passes it
# the raw bytes, which shuffles them as single bytes. Each call has a Blosc context of its own, so chunks may be encoded
# concurrently.
function blosc_encode!(
    codec::Zarr.Codecs.V3Codecs.BloscV3Codec,
    destination::Ptr{UInt8},
    capacity::Int,
    raw_bytes::Vector{UInt8},
)::Int
    encoded_size = GC.@preserve raw_bytes blosc_compress_ctx(
        codec.clevel,
        codec.shuffle,
        codec.typesize,
        length(raw_bytes),
        pointer(raw_bytes),
        destination,
        capacity,
        codec.cname,
        codec.blocksize,
        1,
    )
    if encoded_size <= 0
        error("failed to encode a packed chunk of $(length(raw_bytes)) bytes by Blosc $(codec.cname)")  # UNTESTED
    end
    return encoded_size
end

# A `(offset, n_bytes) -> AbstractVector{UInt8}` fetcher of the `buffer` (an mmap of a shard file or the in-memory bytes
# of a ZIP entry), with the same signature as `url_byte_fetcher` (which returns `Vector{UInt8}`). It returns a zero-copy
# view of the buffer slice. It is a named type, so `stored_entries_memory` can find the memory of a `ChunkedArray`.
struct BufferByteFetcher{B <: AbstractVector{UInt8}} <: Function
    buffer::B
end

function (fetcher::BufferByteFetcher)(offset::Int, n_bytes::Int)::AbstractVector{UInt8}
    return view(fetcher.buffer, (offset + 1):(offset + n_bytes))
end

function buffer_byte_fetcher(buffer::AbstractVector{UInt8})::Function
    return BufferByteFetcher(buffer)
end

# Closure that captures `buffer` and resolves to a `(n_bytes) -> AbstractVector{UInt8}` suffix
# fetcher with the same signature as `url_suffix_byte_fetcher` (which returns `Vector{UInt8}`).
# The local-buffer variant returns a zero-copy view of the buffer tail.
function buffer_suffix_byte_fetcher(buffer::AbstractVector{UInt8})::Function
    file_size = length(buffer)
    return (n_bytes::Int) -> view(buffer, (file_size - n_bytes + 1):file_size)
end

# The `bytes` as a `Vector{UInt8}` that shares their memory, for the `Zarr.jl` decoders, which require a `Vector`. The
# bytes are a `Vector` from an HTTP fetcher, or a view of one from a local fetcher.
function bytes_as_vector(bytes::Vector{UInt8})::Vector{UInt8}
    return bytes
end

function bytes_as_vector(bytes::AbstractVector{UInt8})::Vector{UInt8}
    return reinterpreted_array(UInt8, bytes, length(bytes))
end

# The `bytes` of an index which is read serially (a ZIP central directory or a Zarr shard index) as a `Vector{UInt8}`
# (see [`bytes_as_vector`](@ref)), made resident first (see `plain_array`), so its reads don't wait for its pages one at
# a time.
function resident_bytes_as_vector(bytes::AbstractVector{UInt8})::Vector{UInt8}
    return bytes_as_vector(plain_array(bytes)::AbstractVector{UInt8})
end

# The lines of the text in the `bytes`, each ending with a newline. The text is split in parallel, in pieces of
# `piece_bytes`: a first pass counts the newlines of each piece, and a second fills the lines whose newlines are in it.
function text_lines(
    bytes::Vector{UInt8};
    piece_bytes::Integer = MEMORY_PIECE_BYTES,
)::Vector{SubString{StringView{Vector{UInt8}}}}
    n_bytes = length(bytes)
    @assert n_bytes == 0 || bytes[n_bytes] == UInt8('\n')
    n_pieces = cld(n_bytes, piece_bytes)

    n_lines_per_piece = zeros(Int, n_pieces)
    last_newline_per_piece = zeros(Int, n_pieces)
    parallel_loop_wo_rng(1:n_pieces; name = "text_lines.count") do piece_index
        piece_end = min(piece_index * piece_bytes, n_bytes)
        n_lines = 0
        last_newline = 0
        newline = next_newline(bytes, (piece_index - 1) * piece_bytes + 1, piece_end)
        while newline > 0
            n_lines += 1
            last_newline = newline
            newline = next_newline(bytes, newline + 1, piece_end)
        end
        n_lines_per_piece[piece_index] = n_lines
        last_newline_per_piece[piece_index] = last_newline
        return nothing
    end

    first_line_per_piece = Vector{Int}(undef, n_pieces)
    first_line_start_per_piece = Vector{Int}(undef, n_pieces)
    n_lines_before = 0
    last_newline_before = 0
    for piece_index in 1:n_pieces
        first_line_per_piece[piece_index] = n_lines_before + 1
        first_line_start_per_piece[piece_index] = last_newline_before + 1
        n_lines_before += n_lines_per_piece[piece_index]
        last_newline_before = max(last_newline_before, last_newline_per_piece[piece_index])
    end

    text = StringView(bytes)
    lines = Vector{SubString{StringView{Vector{UInt8}}}}(undef, n_lines_before)
    parallel_loop_wo_rng(1:n_pieces; name = "text_lines.split") do piece_index
        piece_end = min(piece_index * piece_bytes, n_bytes)
        line_index = first_line_per_piece[piece_index]
        line_start = first_line_start_per_piece[piece_index]
        newline = next_newline(bytes, (piece_index - 1) * piece_bytes + 1, piece_end)
        while newline > 0
            lines[line_index] = SubString(text, line_start, prevind(text, newline))
            line_index += 1
            line_start = newline + 1
            newline = next_newline(bytes, line_start, piece_end)
        end
        return nothing
    end
    return lines
end

# The position of the first newline of the `bytes` from `first_position` through `last_position`, or 0 if there is none.
function next_newline(bytes::Vector{UInt8}, first_position::Integer, last_position::Integer)::Int
    newline = findnext(isequal(UInt8('\n')), bytes, first_position)
    if newline === nothing || newline > last_position
        return 0
    else
        return newline
    end
end

# Reconstruct the [`PackedCodec`](@ref) recorded in a packed-property descriptor (JSON sidecar for
# FilesDaf / ZipDaf / HttpDaf, or a `Zarr` array descriptor lifted into the same shape).
function packed_codec_from_descriptor(descriptor::AbstractDict)::PackedCodec
    return PackedCodec(Symbol(descriptor["compression"]), Int(descriptor["compression_level"]))
end

# Open a packed shard whose bytes are already in `buffer` (mmap of a `<name>.zip` file for FilesDaf,
# `MmapZipStore`-served entry bytes for ZipDaf) as a [`ZipShardArray`](@ref) parameterised by the
# `descriptor`'s codec and inner chunk shape. Its chunks go in the local pool, so on-disk shards don't compete with HTTP
# reads for memory.
function open_packed_shard_from_buffer(
    buffer::AbstractVector{UInt8},
    ::Type{T},
    descriptor::AbstractDict,
    shape::NTuple{N, Int},
)::ChunkedArray{T, N} where {T, N}
    chunk_shape = NTuple{N, Int}(descriptor["chunk_shape"])  # NOJET
    codec = packed_codec_from_descriptor(descriptor)
    return ZipShardArray(
        T,
        shape,
        chunk_shape,
        codec,
        buffer_byte_fetcher(buffer),
        buffer_suffix_byte_fetcher(buffer);
        pool = LOCAL_CHUNK_POOL,
    )
end

# ==============================================================================
# BEGIN: Zarr.jl 0.10 v3 workarounds.
#
# Zarr.jl 0.10's V3 codec registry has no `vlen-utf8` entry, so writing a Zarr v3 array of `String` fails (the
# default `BytesCodec` cannot reinterpret `String`). The codec below mirrors the wire format of Zarr.jl's v2
# `VLenUTF8Filter` (numcodecs `vlen-utf8`) so v3 stores written here round-trip through the same standard
# encoding. `__init__` checks at module load whether Zarr.jl now ships its own `vlen-utf8` v3 codec; if so, it
# logs a warning and skips the local registration. This entire block is meant to be deleted in favour of upstream
# support when Zarr.jl ships v3 vlen-utf8.
# ==============================================================================

struct VLenUTF8V3Codec <: Zarr.Codecs.V3Codecs.V3Codec{:array, :bytes} end

Zarr.Codecs.V3Codecs.name(::VLenUTF8V3Codec) = "vlen-utf8"
Zarr.Codecs.V3Codecs.is_fixed_size(::VLenUTF8V3Codec) = false

JSON.lower(::VLenUTF8V3Codec) = Dict{String, Any}("name" => "vlen-utf8", "configuration" => Dict{String, Any}())

function Zarr.Codecs.V3Codecs.codec_encode(::VLenUTF8V3Codec, data::AbstractArray)::Vector{UInt8}
    buffer = IOBuffer()
    write(buffer, UInt32(length(data)))
    for element in data
        utf8_bytes = codeunits(element)
        write(buffer, UInt32(length(utf8_bytes)))
        write(buffer, utf8_bytes)
    end
    return take!(buffer)
end

function Zarr.Codecs.V3Codecs.codec_decode(
    ::VLenUTF8V3Codec,
    encoded::Vector{UInt8},
    ::Type{T},
    shape::NTuple{N, Int};
    fill_value = nothing,  # NOLINT
)::Array{String, N} where {T, N}
    buffer = IOBuffer(encoded)
    n_items = Int(read(buffer, UInt32))
    output = Array{String, N}(undef, shape)
    if n_items != length(output)
        error(chomp("""
                    wrong number of vlen-utf8 items: $(n_items)
                    for the chunk length: $(length(output))
                    """))
    end
    for index in 1:n_items
        n_bytes = Int(read(buffer, UInt32))
        item_bytes = read(buffer, n_bytes)
        if length(item_bytes) != n_bytes
            error(chomp("""
                        truncated vlen-utf8 item: $(index)
                        of the items: $(n_items)
                        """))
        end
        output[index] = String(item_bytes)
    end
    if !eof(buffer)
        error("extra bytes after the vlen-utf8 items: $(bytesavailable(buffer))")
    end
    close(buffer)
    return output
end

function __init__()
    if haskey(Zarr.Codecs.V3Codecs.codec_parsers, "vlen-utf8")
        @warn(  # UNTESTED
            "Zarr.jl now ships a built-in `vlen-utf8` v3 codec. The local copy in " *
            "`DataAxesFormats.PackedFormat` (the BEGIN/END `vlen-utf8` block in " *
            "`src/packed_format.jl` plus this `__init__`) should be removed in " *
            "favour of the upstream version."
        )
    else
        Zarr.Codecs.V3Codecs.register_codec("vlen-utf8", VLenUTF8V3Codec) do _config, _ctx  # NOLINT
            return VLenUTF8V3Codec()
        end
    end
    Zarr.typemap3["string"] = String
    return nothing
end

# ==============================================================================
# END: Zarr.jl 0.10 v3 workarounds.
# ==============================================================================

# Mmap-backed sink that lets `IncrementalShardWriter` write into a region reserved by
# [`reserve_mmap_zip_entry!`](@ref). The reserved region is over-allocated to an upper bound (raw chunk
# bytes plus exact index size); on close the entry is shrunk via [`shrink_mmap_zip_entry!`](@ref) to the
# high-water mark recorded in `max_offset`, so the only on-disk slack left is the ZIP64 extra-field bytes
# per entry.
mutable struct MmapShardRegion
    store::MmapZipStore
    key::String
    region::AbstractVector{UInt8}
    cursor::UInt64
    max_offset::UInt64
    reserved_size::UInt64
end

# Reserve the `key` entry of the `store` for a shard of `n_chunks` inner chunks, whose raw bytes are at most
# `raw_bytes_bound` (see [`shard_raw_bytes_bound`](@ref)), and return a sink over it. The reservation budgets for: the
# Zarr index slab at offset 0, per-chunk `[LFH | encoded bytes]` with codec slack and a generous LFH/CD overhead
# allowance, plus the trailing ZIP64 EOCD region with one CD entry per chunk.
function reserve_mmap_shard_region(
    store::MmapZipStore,
    key::AbstractString,
    n_chunks::Integer,
    raw_bytes_bound::Integer,
)::MmapShardRegion
    per_chunk_overhead = UInt64(LOCAL_FILE_HEADER_FIXED_SIZE + 64 + ZIP64_LOCAL_FILE_HEADER_EXTRA_SIZE)
    chunks_upper_bound = UInt64(2 * raw_bytes_bound) + UInt64(n_chunks) * (UInt64(4096) + per_chunk_overhead)
    per_cd_entry_overhead = UInt64(CENTRAL_DIRECTORY_ENTRY_FIXED_SIZE + 64 + ZIP64_CENTRAL_DIRECTORY_EXTRA_SIZE)
    index_size = UInt64(16 * n_chunks + 4)
    cd_region_size = UInt64(n_chunks) * per_cd_entry_overhead + UInt64(TRAILING_END_OF_CENTRAL_DIRECTORY_REGION_SIZE)
    reserved_size = index_size + chunks_upper_bound + cd_region_size
    region = reserve_mmap_zip_entry!(store, key, reserved_size)
    return MmapShardRegion(store, key, region, UInt64(0), UInt64(0), reserved_size)
end

# Growable in-memory sink (`InMemorySink`) used when the caller wants the encoded dual-format shard bytes
# returned as a `Vector{UInt8}` rather than persisted directly. After `finalize_shard!`, `take_bytes!`
# returns the underlying buffer trimmed to the high-water mark.
mutable struct InMemorySink
    buffer::Vector{UInt8}
    cursor::UInt64
    max_offset::UInt64
end

InMemorySink()::InMemorySink = InMemorySink(UInt8[], UInt64(0), UInt64(0))

function take_bytes!(sink::InMemorySink)::Vector{UInt8}
    resize!(sink.buffer, Int(sink.max_offset))
    return sink.buffer
end

# Sink-abstraction methods. Each `IncrementalShardWriter` operates on its sink through:
# `position_in_sink` reads the current write cursor, `write_to_sink!` appends bytes (advancing the cursor),
# `seek_in_sink!` repositions the cursor for `:start` index emission, and `Base.close` finishes any
# backend-specific bookkeeping (closes the IO handle, or shrinks the reserved ZIP entry to its
# actual byte size and patches its CRC).
position_in_sink(io::IOStream)::UInt64 = UInt64(position(io))
position_in_sink(region::MmapShardRegion)::UInt64 = region.cursor
position_in_sink(sink::InMemorySink)::UInt64 = sink.cursor

function seek_in_sink!(io::IOStream, offset::UInt64)::Nothing
    seek(io, Int(offset))
    return nothing
end

function seek_in_sink!(region::MmapShardRegion, offset::UInt64)::Nothing
    region.cursor = offset
    return nothing
end

function seek_in_sink!(sink::InMemorySink, offset::UInt64)::Nothing
    sink.cursor = offset
    return nothing
end

function write_to_sink!(io::IOStream, bytes::AbstractVector{UInt8})::Nothing
    write(io, bytes)
    return nothing
end

function write_to_sink!(region::MmapShardRegion, bytes::AbstractVector{UInt8})::Nothing
    n = UInt64(length(bytes))
    region.region[(region.cursor + 1):(region.cursor + n)] .= bytes
    region.cursor += n
    if region.cursor > region.max_offset
        region.max_offset = region.cursor
    end
    return nothing
end

function write_to_sink!(sink::InMemorySink, bytes::AbstractVector{UInt8})::Nothing
    n = UInt64(length(bytes))
    needed = sink.cursor + n
    if needed > UInt64(length(sink.buffer))
        resize!(sink.buffer, Int(needed))
    end
    sink.buffer[(sink.cursor + 1):(sink.cursor + n)] .= bytes
    sink.cursor += n
    if sink.cursor > sink.max_offset
        sink.max_offset = sink.cursor
    end
    return nothing
end

function Base.close(region::MmapShardRegion)::Nothing
    shrink_mmap_zip_entry!(region.store, region.key, region.max_offset)
    patch_mmap_zip_entry_crc!(region.store, region.key)
    return nothing
end

Base.close(::InMemorySink)::Nothing = nothing

# Whether `write_to_sink_at!` may write to the sink from several threads at once, each at its own offset. A growable
# in-memory sink may move its buffer when it grows, so it is written in order, under the writer's lock.
is_positional_sink(::IOStream)::Bool = true
is_positional_sink(::MmapShardRegion)::Bool = true
is_positional_sink(::Any)::Bool = false

# Write the `n_bytes` at `bytes` to the sink at `offset`, without using or moving its cursor. Several threads may do
# this at once, at different offsets.
function write_to_sink_at!(io::IOStream, offset::UInt64, bytes::Ptr{UInt8}, n_bytes::Int)::Nothing
    file_descriptor = Base.cconvert(Cint, fd(io))
    n_written = 0
    while n_written < n_bytes
        result = @ccall gc_safe = true pwrite(
            file_descriptor::Cint,
            (bytes + n_written)::Ptr{UInt8},
            (n_bytes - n_written)::Csize_t,
            (offset + n_written)::Int64,
        )::Cssize_t
        if result < 0
            errno = Libc.errno()  # UNTESTED
            if errno != Libc.EINTR  # UNTESTED
                error("failed to write a packed chunk: $(Libc.strerror(errno))")  # UNTESTED
            end
        else
            n_written += result
        end
    end
    return nothing
end

function write_to_sink_at!(region::MmapShardRegion, offset::UInt64, bytes::Ptr{UInt8}, n_bytes::Int)::Nothing
    if offset + n_bytes > region.reserved_size
        error("packed shard exceeds its reserved size: $(region.reserved_size)")  # UNTESTED
    end
    GC.@preserve region unsafe_copyto!(pointer(region.region, Int(offset) + 1), bytes, n_bytes)
    return nothing
end

# The ZIP entry of one encoded inner chunk: `[local file header | payload | gzip trailer]`, `n_bytes` long. The Zarr
# index points `index_offset` bytes past the start of the entry, at `index_length` bytes.
struct ShardChunkEntry
    n_bytes::Int
    index_offset::UInt64
    index_length::UInt64
    crc::UInt32
    compressed_size::UInt64
    uncompressed_size::UInt64
end

# The buffers for encoding a block of consecutive inner chunks without allocating. `entry` holds their ZIP entries, one
# after the other, and `entries` their metadata. `raw` holds the raw bytes of a chunk when its memory can't be used in
# place. `padded` holds a trailing-edge chunk padded to the full chunk shape. `name` holds a chunk's entry name. Each
# grows to the largest block it encodes.
struct ShardChunkScratch
    entry::Vector{UInt8}
    entries::Vector{Maybe{ShardChunkEntry}}
    raw::Vector{UInt8}
    padded::Vector{UInt8}
    name::Vector{UInt8}
end

function ShardChunkScratch()::ShardChunkScratch
    return ShardChunkScratch(UInt8[], Maybe{ShardChunkEntry}[], UInt8[], UInt8[], UInt8[])
end

# Grow the `buffer` to at least `n_bytes`. It never shrinks, so a reused buffer stops allocating.
function grow_buffer!(buffer::Vector{UInt8}, n_bytes::Integer)::Nothing
    if length(buffer) < n_bytes
        resize!(buffer, n_bytes)
    end
    return nothing
end

# The most blocks that any shard writer held at once, because they arrived before their turn. Tests reset it, to check
# that a writer of blocks in turn holds no more than its window.
const MAX_HELD_SHARD_BLOCKS = Threads.Atomic{Int}(0)

# The window of `write_in_turn` of a shard writer, in chunks, for blocks of `n_block_chunks` chunks. This is two blocks
# per thread: one being written, and one written before its turn.
function shard_window_chunks(n_block_chunks::Integer)::Int
    return 2 * nthreads() * n_block_chunks
end

# A block of consecutive chunks that arrived before its turn. `bytes` holds their ZIP entries, one after the other, and
# `entries` their metadata.
struct HeldShardBlock
    bytes::Vector{UInt8}
    entries::Vector{Maybe{ShardChunkEntry}}
end

# Streaming writer for dual-format shards, each simultaneously a valid Zarr v3 sharded-array byte stream AND a
# valid ZIP archive whose entries are the per-inner-chunk byte blobs. Layout: `[Zarr index | LFH 0 | chunk 0
# bytes | LFH 1 | chunk 1 bytes | ... | CD entries | ZIP64 EOCD region]`. The Zarr index lives at offset 0
# (placeholder reserved at construction; written on `finalize_shard!` after all chunks); the EOCD owns the
# file's tail so the byte stream is also `unzip`-readable. Inner-chunk ZIP entry names are zero-padded
# fixed-width (see [`inner_chunk_name_bytes`](@ref)) so every CD entry and LFH is fixed-stride, enabling
# O(1) random access to any chunk's CD entry by index arithmetic.
#
# Concurrent submitters call `submit_shard_chunk!` with an inner-chunk index and the chunk's `AbstractArray` of data,
# in any order. See there for how the chunks are written in chunk order. Submitters that write the chunks in order wrap
# each block in `write_in_turn` of the writer's `turns`, so it holds a bounded number of blocks (see
# [`shard_window_chunks`](@ref)). Each chunk's offset and size are recorded in
# the in-memory Zarr index and its central directory entry, keyed by chunk index. Elided chunks (the encoder returns
# empty bytes, currently unreachable with the shipped codecs) leave the index slot at the `MAX_UINT64` sentinel and
# produce no ZIP entry.
mutable struct IncrementalShardWriter{S, P1 <: Zarr.AbstractCodecPipeline, P2 <: Zarr.AbstractCodecPipeline, F}
    sink::S
    inner_pipeline::P1
    index_pipeline::P2
    fill_value::F
    index_data::Vector{UInt64}
    index_size::UInt64
    chunks_per_shard::Tuple
    cd_entries::Vector{Maybe{Tuple{UInt32, UInt64, UInt64, UInt64}}}
    codec_json_cd_entry::Maybe{Tuple{UInt32, UInt64, UInt64, UInt64, Vector{UInt8}}}
    next_chunk_index::Int
    next_offset::UInt64
    held_blocks::Dict{Int, HeldShardBlock}
    write_lock::ReentrantLock
    turns::WriteTurns
end

function IncrementalShardWriter(
    sink,
    inner_pipeline::Zarr.AbstractCodecPipeline,
    index_pipeline::Zarr.AbstractCodecPipeline,
    fill_value,
    chunks_per_shard::Tuple,
)::IncrementalShardWriter
    n_chunks = prod(chunks_per_shard)
    index_data = fill(typemax(UInt64), 2 * n_chunks)
    # 16 bytes per inner chunk (8-byte offset + 8-byte length) + 4-byte CRC32c, matching the standard
    # index_pipeline (BytesCodec little-endian + CRC32cV3Codec).
    index_size = UInt64(16 * n_chunks + 4)
    seek_in_sink!(sink, index_size)
    cd_entries = Vector{Maybe{Tuple{UInt32, UInt64, UInt64, UInt64}}}(nothing, n_chunks)
    return IncrementalShardWriter(
        sink,
        inner_pipeline,
        index_pipeline,
        fill_value,
        index_data,
        index_size,
        chunks_per_shard,
        cd_entries,
        nothing,
        1,
        index_size,
        Dict{Int, HeldShardBlock}(),
        ReentrantLock(),
        WriteTurns(),
    )
end

# Run `write()` in turn, for the `column` of a packed dense matrix, whose columns are blocks of `n_column_chunks` chunks
# of the shard of the `writer`.
function write_shard_column_in_turn(
    write::Function,
    writer::IncrementalShardWriter,
    column::Integer,
    n_column_chunks::Integer,
)::Nothing
    write_in_turn(write, writer.turns, (column - 1) * n_column_chunks + 1, shard_window_chunks(n_column_chunks))
    return nothing
end

# Run `write()` in turn, for the elements starting at `first_element` of a streaming packed sparse component, whose
# chunks of `chunk_length` elements are written by the `writer`. An optimistic component has no `writer` until it is
# started, and holds nothing until then.
function write_shard_elements_in_turn(
    write::Function,
    writer::Maybe{IncrementalShardWriter},
    first_element::Integer,
    chunk_length::Integer,
)::Nothing
    if writer === nothing
        write()
    else
        write_in_turn(write, writer.turns, cld(first_element, chunk_length), shard_window_chunks(1))
    end
    return nothing
end

# Encode the chunk at `chunk_index` into the `scratch`, and write it to the shard of the `writer` in chunk order, as a
# block of one chunk (see [`write_shard_block!`](@ref)).
function submit_shard_chunk!(
    writer::IncrementalShardWriter,
    scratch::ShardChunkScratch,
    chunk_index::Int,
    chunk_data::AbstractArray,
)::Nothing
    entry = encode_shard_chunk!(scratch, writer, chunk_index, chunk_data)
    resize!(scratch.entries, 1)
    scratch.entries[1] = entry
    write_shard_block!(writer, scratch, chunk_index, entry === nothing ? 0 : entry.n_bytes)
    return nothing
end

# Write a block of consecutive chunks, starting at `first_chunk_index`, to the shard of the `writer` in chunk order. The
# block is encoded in the `scratch`: the metadata in its `entries`, and `n_bytes` of ZIP entries, one after the other,
# in its `entry`. A block arriving in its turn reserves its offsets under the lock, and is written in one piece after
# the lock is released. A block arriving early is copied out of the `scratch` and held. The block that fills the gap
# also writes the held blocks that follow it, and advances the `turns` of the writer. Nothing here waits, so any number
# of tasks may submit blocks in any order. Only blocks submitted out of order are held.
function write_shard_block!(
    writer::IncrementalShardWriter,
    scratch::ShardChunkScratch,
    first_chunk_index::Int,
    n_bytes::Int,
)::Nothing
    is_positional = is_positional_sink(writer.sink)
    block_offset = UInt64(0)
    held_writes = nothing
    @lock writer.write_lock begin
        if first_chunk_index != writer.next_chunk_index
            @assert first_chunk_index > writer.next_chunk_index && !haskey(writer.held_blocks, first_chunk_index)
            writer.held_blocks[first_chunk_index] = HeldShardBlock(scratch.entry[1:n_bytes], copy(scratch.entries))
            atomic_max!(MAX_HELD_SHARD_BLOCKS, length(writer.held_blocks))
            return nothing
        end
        block_offset = reserve_shard_block!(writer, first_chunk_index, scratch.entries)
        if !is_positional
            write_to_sink!(writer.sink, view(scratch.entry, 1:n_bytes))
        end
        while haskey(writer.held_blocks, writer.next_chunk_index)
            held_first_chunk_index = writer.next_chunk_index
            held_block = pop!(writer.held_blocks, held_first_chunk_index)
            held_offset = reserve_shard_block!(writer, held_first_chunk_index, held_block.entries)
            if is_positional
                if held_writes === nothing
                    held_writes = Tuple{UInt64, Vector{UInt8}}[]
                end
                push!(held_writes, (held_offset, held_block.bytes))
            else
                write_to_sink!(writer.sink, held_block.bytes)
            end
        end
        advance_turns!(writer.turns, writer.next_chunk_index)
    end
    if is_positional
        if n_bytes > 0
            GC.@preserve scratch write_to_sink_at!(writer.sink, block_offset, pointer(scratch.entry), n_bytes)
        end
        if held_writes !== nothing
            for (held_offset, held_bytes) in held_writes
                if !isempty(held_bytes)
                    GC.@preserve held_bytes write_to_sink_at!(
                        writer.sink,
                        held_offset,
                        pointer(held_bytes),
                        length(held_bytes),
                    )
                end
            end
        end
    end
    return nothing
end

# Reserve the offsets of a block of consecutive chunks, starting at `first_chunk_index`, which is next in turn, and
# record each chunk in the Zarr index and the central directory. An elided chunk (a `nothing` entry) gets no offset.
# Returns the offset of the block. The caller holds the write lock.
function reserve_shard_block!(
    writer::IncrementalShardWriter,
    first_chunk_index::Int,
    entries::AbstractVector{Maybe{ShardChunkEntry}},
)::UInt64
    @assert first_chunk_index == writer.next_chunk_index
    block_offset = writer.next_offset
    for entry in entries
        chunk_index = writer.next_chunk_index
        writer.next_chunk_index += 1
        if entry !== nothing
            entry_offset = writer.next_offset
            writer.next_offset += entry.n_bytes
            writer.index_data[2 * chunk_index - 1] = entry_offset + entry.index_offset
            writer.index_data[2 * chunk_index] = entry.index_length
            writer.cd_entries[chunk_index] = (entry.crc, entry_offset, entry.compressed_size, entry.uncompressed_size)
        end
    end
    return block_offset
end

# Encode one inner chunk of the shard of the `writer` into `scratch.entry`, starting at `entry_start`, without writing
# it. Returns the entry, or `nothing` if the chunk is elided. The array-to-bytes step runs separately from the
# bytes-to-bytes codecs. For a ZIP-known method (ZSTD 93, DEFLATE 8), the CRC and the uncompressed size are of the raw
# bytes, which is what a generic ZIP tool sees after decompressing.
function encode_shard_chunk!(
    scratch::ShardChunkScratch,
    writer::IncrementalShardWriter,
    chunk_index::Int,
    chunk_data::AbstractArray;
    entry_start::Int = 1,
)::Maybe{ShardChunkEntry}
    inner = writer.inner_pipeline
    method = zip_method_for_pipeline(inner)
    resize!(scratch.name, inner_chunk_name_length(writer.chunks_per_shard, method))
    all_inner_chunk_name_bytes(writer.chunks_per_shard, chunk_index, method) do offset, byte
        scratch.name[offset] = byte
        return true
    end
    return GC.@preserve chunk_data begin
        raw_bytes = shard_chunk_raw_bytes(scratch, inner, chunk_data)
        if method == DEFLATE_COMPRESSION_METHOD
            encode_deflate_shard_entry!(scratch, entry_start, inner, method, raw_bytes)
        else
            encode_zip64_shard_entry!(scratch, entry_start, inner, method, raw_bytes)
        end
    end
end

# The raw bytes of a chunk, as the array-to-bytes codec of the `inner` pipeline encodes them. The memory of a contiguous
# chunk of a bits type is used in place, since Zarr's little-endian `BytesCodec` doesn't change it on a little-endian
# host. The caller must preserve the `chunk_data`. Any other chunk of a bits type is copied into `scratch.raw`. Other
# chunks (strings) are encoded by the codec.
function shard_chunk_raw_bytes(
    scratch::ShardChunkScratch,
    inner::Zarr.AbstractCodecPipeline,
    chunk_data::AbstractArray{T, N},
)::Vector{UInt8} where {T, N}
    array_bytes = inner.array_bytes
    if !isbitstype(T) ||
       !(array_bytes isa Zarr.Codecs.V3Codecs.BytesCodec) ||
       array_bytes.endian != :little ||
       ENDIAN_BOM != 0x04030201
        return Zarr.Codecs.V3Codecs.codec_encode(array_bytes, chunk_data)
    end
    n_bytes = length(chunk_data) * sizeof(T)
    if is_contiguous_array(chunk_data)
        return unsafe_wrap(Vector{UInt8}, Ptr{UInt8}(pointer(chunk_data)), n_bytes)
    end
    grow_buffer!(scratch.raw, n_bytes)
    copyto!(unsafe_wrap(Array{T, N}, Ptr{T}(pointer(scratch.raw)), size(chunk_data)), chunk_data)
    return unsafe_wrap(Vector{UInt8}, pointer(scratch.raw), n_bytes)
end

# The gzip lie: the name in the local file header is the 10-byte gzip header, the entry data is the raw DEFLATE
# payload, and the 8-byte gzip trailer (the CRC32 and the size modulo 2^32, little-endian) follows as dead bytes. ZIP
# tools ignore the trailer, and the Zarr index range covers `[gzip header][DEFLATE payload][gzip trailer]`, which is a
# valid gzip stream. The header has no ZIP64 extra, so the name ends exactly where the payload starts.
function encode_deflate_shard_entry!(
    scratch::ShardChunkScratch,
    entry_start::Int,
    inner::Zarr.AbstractCodecPipeline,
    method::UInt16,
    raw_bytes::Vector{UInt8},
)::ShardChunkEntry
    gzip_codec = only(inner.bytes_bytes)
    @assert gzip_codec isa Zarr.Codecs.V3Codecs.GzipV3Codec
    options = DeflateEncodeOptions(; level = gzip_codec.level)
    name_length = length(scratch.name)
    header_size = LOCAL_FILE_HEADER_FIXED_SIZE + name_length
    payload_start = entry_start + header_size
    payload_capacity = encode_bound(options, Int64(length(raw_bytes)))
    grow_buffer!(scratch.entry, payload_start - 1 + payload_capacity + 8)
    maybe_payload_size =
        try_encode!(options, view(scratch.entry, payload_start:(payload_start + payload_capacity - 1)), raw_bytes)
    @assert is_size(maybe_payload_size)
    payload_size = Int(maybe_payload_size)
    compressed_size = UInt64(payload_size)
    uncompressed_size = UInt64(length(raw_bytes))
    crc = zip_crc32(raw_bytes)
    trailer_position = payload_start + payload_size
    write_little_endian_uint32!(scratch.entry, trailer_position, crc)
    write_little_endian_uint32!(scratch.entry, trailer_position + 4, UInt32(length(raw_bytes) % UInt32))
    write_local_file_header!(
        scratch.entry,
        entry_start,
        scratch.name,
        compressed_size,
        uncompressed_size,
        crc,
        0,
        method;
        include_zip64_extra = false,
    )
    return ShardChunkEntry(
        header_size + Int(payload_size) + 8,
        UInt64(LOCAL_FILE_HEADER_FIXED_SIZE),
        UInt64(name_length) + compressed_size + UInt64(8),
        crc,
        compressed_size,
        uncompressed_size,
    )
end

# A ZIP entry with a ZIP64 extra field. A STORED entry (no codecs, or Blosc) holds the encoded bytes, and records their
# CRC and size. A ZSTD entry holds the zstd frame, and records the CRC and size of the raw bytes. Returns `nothing` if
# the codecs elide the chunk.
function encode_zip64_shard_entry!(
    scratch::ShardChunkScratch,
    entry_start::Int,
    inner::Zarr.AbstractCodecPipeline,
    method::UInt16,
    raw_bytes::Vector{UInt8},
)::Maybe{ShardChunkEntry}
    header_size = LOCAL_FILE_HEADER_FIXED_SIZE + length(scratch.name) + ZIP64_LOCAL_FILE_HEADER_EXTRA_SIZE
    payload_start = entry_start + header_size
    bytes_codecs = inner.bytes_bytes
    if isempty(bytes_codecs)
        payload_size = length(raw_bytes)
        grow_buffer!(scratch.entry, payload_start - 1 + payload_size)
        copyto!(scratch.entry, payload_start, raw_bytes, 1, payload_size)
    elseif length(bytes_codecs) == 1 && bytes_codecs[1] isa Zarr.Codecs.V3Codecs.BloscV3Codec
        payload_capacity = length(raw_bytes) + MAX_OVERHEAD
        grow_buffer!(scratch.entry, payload_start - 1 + payload_capacity)
        payload_size = GC.@preserve scratch blosc_encode!(
            bytes_codecs[1],
            pointer(scratch.entry, payload_start),
            payload_capacity,
            raw_bytes,
        )
    else
        encoded = raw_bytes
        for bytes_codec in bytes_codecs
            encoded = encode_packed_chunk(bytes_codec, encoded)
        end
        # The v3 sharding spec lets the writer omit chunks whose encoding is empty. The shipped codecs never produce
        # an empty encoding.
        if encoded === nothing || isempty(encoded)
            return nothing  # UNTESTED
        end
        payload_size = length(encoded)
        grow_buffer!(scratch.entry, payload_start - 1 + payload_size)
        copyto!(scratch.entry, payload_start, encoded, 1, payload_size)
    end
    compressed_size = UInt64(payload_size)
    if method == STORED_COMPRESSION_METHOD
        uncompressed_size = compressed_size
        crc = zip_crc32(view(scratch.entry, payload_start:(payload_start + payload_size - 1)))
    else
        uncompressed_size = UInt64(length(raw_bytes))
        crc = zip_crc32(raw_bytes)
    end
    write_local_file_header!(
        scratch.entry,
        entry_start,
        scratch.name,
        compressed_size,
        uncompressed_size,
        crc,
        0,
        method,
    )
    return ShardChunkEntry(
        header_size + payload_size,
        UInt64(header_size),
        compressed_size,
        crc,
        compressed_size,
        uncompressed_size,
    )
end

# Inner-chunk ZIP entry name for the chunk at the linear `chunk_index` (1-based, column-major over
# `chunks_per_shard`, which matches both `CartesianIndices` iteration and Zarr.jl's `encode_shard_index`
# linearisation). The on-disk shape is shard-codec-dependent (per-shard fixed-stride is preserved
# either way, so the CD random-access invariant holds):
#
#   - For ZIP method DEFLATE (gzip codec): the name is the 10-byte gzip header. Bytes 0-3 are the
#     gzip magic and flags (`1f 8b 08 01`, with FTEXT to avoid a NUL in byte 3); bytes 4-7 carry the
#     chunk index as 4-char Base64 (24-bit cap, asserted); byte 8 is `0x02` (xfl=max compression)
#     and byte 9 is `0xff` (OS=unknown), both non-NUL. The bytes look like binary garbage to ZIP
#     listing tools but are a valid C string, and the Zarr shard-index range covers
#     `[name (= gzip header)][DEFLATE payload][8B trailer]`, a contiguous valid gzip stream.
#   - For every other method (STORED, ZSTD 93, etc.): the name is `c/<i_N>/.../<i_1>` (dims reversed
#     from Julia to C order, matching Zarr's `ChunkKeyEncoding('/', true)` ordering), with each dim
#     component zero-padded to `ndigits(chunks_per_shard[d] - 1)`. Per-shard fixed-stride.
function inner_chunk_name_bytes(chunks_per_shard::Tuple, chunk_index::Int, method::UInt16)::Vector{UInt8}
    name_bytes = Vector{UInt8}(undef, inner_chunk_name_length(chunks_per_shard, method))
    all_inner_chunk_name_bytes(chunks_per_shard, chunk_index, method) do offset, byte
        name_bytes[offset] = byte
        return true
    end
    return name_bytes
end

# Whether the `bytes` starting at `position` are the inner-chunk ZIP entry name of the chunk at the linear
# `chunk_index`. Unlike comparing with [`inner_chunk_name_bytes`](@ref), this allocates nothing.
function is_inner_chunk_name(
    bytes::AbstractVector{UInt8},
    position::Int,
    chunks_per_shard::Tuple,
    chunk_index::Int,
    method::UInt16,
)::Bool
    return all_inner_chunk_name_bytes(chunks_per_shard, chunk_index, method) do offset, byte
        return bytes[position + offset - 1] == byte
    end
end

const BASE64_ALPHABET = codeunits("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/")

# Whether `is_expected(offset, byte)` holds for every byte of the inner-chunk ZIP entry name of the chunk at the linear
# `chunk_index` (see [`inner_chunk_name_bytes`](@ref)), where `offset` is the 1-based offset of the `byte` in the name.
# Stops at the first byte for which it doesn't hold.
function all_inner_chunk_name_bytes(
    is_expected::Function,
    chunks_per_shard::Tuple,
    chunk_index::Int,
    method::UInt16,
)::Bool
    if method == DEFLATE_COMPRESSION_METHOD
        # The 10-byte gzip header doubles as the LFH name. `chunk_index` rides in the `mtime` field as
        # 4 Base64 chars (24-bit cap, asserted) so per-chunk names are distinct in `unzip -l` listings;
        # bytes 0-3 / 8 / 9 are non-NUL constants so the name is a valid C string.
        @assert 1 <= chunk_index <= (1 << 24) "chunk_index $(chunk_index) exceeds 2^24 (gzip-header naming cap)"
        mtime = chunk_index - 1
        return is_expected(1, 0x1f) &&
               is_expected(2, 0x8b) &&
               is_expected(3, 0x08) &&
               is_expected(4, 0x01) &&
               is_expected(5, BASE64_ALPHABET[((mtime >> 18) & 0x3f) + 1]) &&
               is_expected(6, BASE64_ALPHABET[((mtime >> 12) & 0x3f) + 1]) &&
               is_expected(7, BASE64_ALPHABET[((mtime >> 6) & 0x3f) + 1]) &&
               is_expected(8, BASE64_ALPHABET[(mtime & 0x3f) + 1]) &&
               is_expected(9, 0x02) &&
               is_expected(10, 0xff)
    end
    cart_index = CartesianIndices(chunks_per_shard)[chunk_index]
    offset = 1
    if !is_expected(offset, UInt8('c'))
        return false
    end
    for julia_dim in length(chunks_per_shard):-1:1
        width = ndigits(chunks_per_shard[julia_dim] - 1)
        offset += 1
        if !is_expected(offset, UInt8('/'))
            return false
        end
        remaining_value = cart_index[julia_dim] - 1
        for digit_offset in width:-1:1
            if !is_expected(offset + digit_offset, UInt8('0') + UInt8(remaining_value % 10))
                return false
            end
            remaining_value = div(remaining_value, 10)
        end
        offset += width
    end
    return true
end

# Fixed length (in bytes) of every inner-chunk ZIP entry name produced by `inner_chunk_name_bytes`
# for the given `chunks_per_shard` and `method`. DEFLATE entries always use a 10-byte gzip-header
# name; other methods use the `c` prefix plus, per dimension, one `/` and a zero-padded index of
# width `ndigits(chunks_per_shard[d] - 1)`.
function inner_chunk_name_length(chunks_per_shard::Tuple, method::UInt16)::Int
    if method == DEFLATE_COMPRESSION_METHOD
        return 10
    end
    name_length = 1
    for K in chunks_per_shard
        name_length += 1 + ndigits(K - 1)
    end
    return name_length
end

# Render a ZIP entry's name bytes for display in error messages. Printable ASCII (0x20-0x7e, except
# `\` which is escaped to avoid ambiguity with the escape sequences) is emitted as-is; every other byte
# is shown as `\xNN`. Gzip-codec names (10-byte binary headers) come out as e.g. `\x1f\x8b\x08\x01AAAB\x02\xff`.
function format_zip_entry_name(bytes::AbstractVector{UInt8})::String
    io = IOBuffer()
    for b in bytes
        if 0x20 <= b <= 0x7e && b != UInt8('\\')
            write(io, Char(b))
        else
            print(io, "\\x", string(b; base = 16, pad = 2))
        end
    end
    return String(take!(io))
end

function finalize_shard!(writer::IncrementalShardWriter)::Nothing
    @lock writer.write_lock begin
        write_held_shard_blocks!(writer)
        seek_in_sink!(writer.sink, writer.next_offset)
        encoded_index = Zarr.pipeline_encode(writer.index_pipeline, writer.index_data, nothing)
        @assert UInt64(length(encoded_index)) == writer.index_size
        if zip_method_for_pipeline(writer.inner_pipeline) == STORED_COMPRESSION_METHOD
            write_codec_json_entry!(writer)
        end
        write_central_directory_and_eocd!(writer)
        seek_in_sink!(writer.sink, UInt64(0))
        write_to_sink!(writer.sink, encoded_index)
        close(writer.sink)
    end
    return nothing
end

# Write the blocks still held when the shard is finalized, in chunk order. They follow chunks that were never submitted,
# whose index slots stay empty. The caller holds the write lock.
function write_held_shard_blocks!(writer::IncrementalShardWriter)::Nothing
    for held_first_chunk_index in sort!(collect(keys(writer.held_blocks)))
        held_block = pop!(writer.held_blocks, held_first_chunk_index)
        held_bytes = held_block.bytes
        writer.next_chunk_index = held_first_chunk_index
        held_offset = reserve_shard_block!(writer, held_first_chunk_index, held_block.entries)
        if is_positional_sink(writer.sink)
            GC.@preserve held_bytes write_to_sink_at!(writer.sink, held_offset, pointer(held_bytes), length(held_bytes))
        else
            seek_in_sink!(writer.sink, held_offset)
            write_to_sink!(writer.sink, held_bytes)
        end
    end
    return nothing
end

const CODEC_JSON_NAME_BYTES = Vector{UInt8}("codec.json")

# Emit a `codec.json` ZIP entry after the last chunk and before the central directory. Used by STORED shards
# (codecs whose entry data is the codec-encoded bytes, i.e. blosc) so that an external tool
# with a Zarr v3 codec implementation can decode the chunks given only the ZIP archive. The entry is a
# regular STORED ZIP entry; daf's reader never reads it (the codec is recovered from the descriptor). The
# Zarr shard index ignores it too, as it has slots only for the `chunks_per_shard` inner chunks.
function write_codec_json_entry!(writer::IncrementalShardWriter)::Nothing
    codecs_list = Any[JSON.lower(writer.inner_pipeline.array_bytes)]
    for bytes_codec in writer.inner_pipeline.bytes_bytes
        push!(codecs_list, JSON.lower(bytes_codec))
    end
    content_buffer = IOBuffer()
    JSON.print(content_buffer, codecs_list)
    content = take!(content_buffer)
    name_bytes = CODEC_JSON_NAME_BYTES
    csize = UInt64(length(content))
    crc = zip_crc32(content)
    lfh_size = UInt64(LOCAL_FILE_HEADER_FIXED_SIZE + length(name_bytes) + ZIP64_LOCAL_FILE_HEADER_EXTRA_SIZE)
    lfh_buffer = Vector{UInt8}(undef, lfh_size)
    write_local_file_header!(lfh_buffer, 1, name_bytes, csize, csize, crc, 0)
    lfh_offset = position_in_sink(writer.sink)
    write_to_sink!(writer.sink, lfh_buffer)
    write_to_sink!(writer.sink, content)
    writer.codec_json_cd_entry = (crc, lfh_offset, csize, csize, name_bytes)
    return nothing
end

# Emit the ZIP central directory (chunks in chunk-index order, then an optional `codec.json` entry for
# STORED shards) and the ZIP64-aware EOCD region at the sink's current cursor. Called from
# `finalize_shard!` before the Zarr index seek-back.
function write_central_directory_and_eocd!(writer::IncrementalShardWriter)::Nothing
    cd_offset = position_in_sink(writer.sink)
    method = zip_method_for_pipeline(writer.inner_pipeline)
    codec_json_entry = writer.codec_json_cd_entry
    # Every chunk's name has the same length, so one buffer holds each name in turn.
    name_bytes = Vector{UInt8}(undef, inner_chunk_name_length(writer.chunks_per_shard, method))
    cd_entries_size = 0
    entry_count = 0
    for entry in writer.cd_entries
        if entry !== nothing
            cd_entries_size +=
                CENTRAL_DIRECTORY_ENTRY_FIXED_SIZE + length(name_bytes) + ZIP64_CENTRAL_DIRECTORY_EXTRA_SIZE
            entry_count += 1
        end
    end
    if codec_json_entry !== nothing
        cd_entries_size +=
            CENTRAL_DIRECTORY_ENTRY_FIXED_SIZE + length(codec_json_entry[5]) + ZIP64_CENTRAL_DIRECTORY_EXTRA_SIZE
        entry_count += 1
    end
    cd_buffer = Vector{UInt8}(undef, cd_entries_size + TRAILING_END_OF_CENTRAL_DIRECTORY_REGION_SIZE)
    position = 1
    for (chunk_index, entry) in enumerate(writer.cd_entries)
        if entry !== nothing
            (crc, lfh_offset, compressed_size, uncompressed_size) = entry
            all_inner_chunk_name_bytes(writer.chunks_per_shard, chunk_index, method) do offset, byte
                name_bytes[offset] = byte
                return true
            end
            write_central_directory_entry!(
                cd_buffer,
                position,
                name_bytes,
                compressed_size,
                uncompressed_size,
                crc,
                lfh_offset,
                method,
            )
            position += CENTRAL_DIRECTORY_ENTRY_FIXED_SIZE + length(name_bytes) + ZIP64_CENTRAL_DIRECTORY_EXTRA_SIZE
        end
    end
    if codec_json_entry !== nothing
        (crc, lfh_offset, compressed_size, uncompressed_size, codec_json_name_bytes) = codec_json_entry
        write_central_directory_entry!(
            cd_buffer,
            position,
            codec_json_name_bytes,
            compressed_size,
            uncompressed_size,
            crc,
            lfh_offset,
            STORED_COMPRESSION_METHOD,
        )
        position +=
            CENTRAL_DIRECTORY_ENTRY_FIXED_SIZE + length(codec_json_name_bytes) + ZIP64_CENTRAL_DIRECTORY_EXTRA_SIZE
    end
    write_end_of_central_directory_region!(cd_buffer, position, cd_offset, UInt64(cd_entries_size), UInt64(entry_count))
    write_to_sink!(writer.sink, cd_buffer)
    return nothing
end

# The `shuffle` values of the Blosc codec.
const BLOSC_SHUFFLE = 1
const BLOSC_BITSHUFFLE = 2

# Translate a `PackedCodec` descriptor to the bytes-to-bytes codec tuple of a v3 codec pipeline. Shared by the
# `ZarrDaf` and `FilesDaf` packed write/read paths. For non-bits eltypes (e.g. any `AbstractString`),
# `typesize` is `1` because the in-memory representation has no fixed bit width and isn't meaningful for
# blosc bitshuffle. Zarr v3 has no standard shuffle codec, so `:gzip_shuffle` is Blosc's `zlib` with byte shuffle.
function v3_bytes_codecs_for(codec::PackedCodec, ::Type{T})::Tuple where {T}
    compression = codec.compression
    compression_level = codec.compression_level
    typesize = isbitstype(T) ? sizeof(T) : 1
    if compression == :blosc_zstd_bitshuffle
        return (Zarr.Codecs.V3Codecs.BloscV3Codec("zstd", compression_level, BLOSC_BITSHUFFLE, 0, typesize),)
    elseif compression == :blosc_lz4_bitshuffle
        return (Zarr.Codecs.V3Codecs.BloscV3Codec("lz4", compression_level, BLOSC_BITSHUFFLE, 0, typesize),)
    elseif compression == :zstd
        return (Zarr.Codecs.V3Codecs.ZstdV3Codec(compression_level),)
    elseif compression == :gzip
        return (Zarr.Codecs.V3Codecs.GzipV3Codec(compression_level),)
    else
        @assert compression == :gzip_shuffle
        return (Zarr.Codecs.V3Codecs.BloscV3Codec("zlib", compression_level, BLOSC_SHUFFLE, 0, typesize),)
    end
end

# Inverse of [`v3_bytes_codecs_for`](@ref): map a Zarr.jl v3 bytes-to-bytes codec instance back to a
# [`PackedCodec`](@ref).
# Used by `zarr_convert.jl` when copying packed-property metadata from a `ZarrDaf` source to a `FilesDaf` JSON sidecar.
# Only the codec instances [`v3_bytes_codecs_for`](@ref) emits are recognised; anything else errors out.
function packed_codec_from_v3_codec(codec)::PackedCodec
    if codec isa Zarr.Codecs.V3Codecs.BloscV3Codec
        if codec.cname == "zstd" && codec.shuffle == BLOSC_BITSHUFFLE
            return PackedCodec(:blosc_zstd_bitshuffle, codec.clevel)
        elseif codec.cname == "lz4" && codec.shuffle == BLOSC_BITSHUFFLE
            return PackedCodec(:blosc_lz4_bitshuffle, codec.clevel)
        elseif codec.cname == "zlib" && codec.shuffle == BLOSC_SHUFFLE
            return PackedCodec(:gzip_shuffle, codec.clevel)
        end
    elseif codec isa Zarr.Codecs.V3Codecs.ZstdV3Codec
        return PackedCodec(:zstd, codec.level)
    elseif codec isa Zarr.Codecs.V3Codecs.GzipV3Codec
        return PackedCodec(:gzip, codec.level)
    end
    return error("unsupported v3 codec for packed conversion: $(codec)")
end

# ZIP compression method that `IncrementalShardWriter` stamps on each entry for the given inner-pipeline's
# bytes-to-bytes codec. For `:zstd` the entry data is a raw zstd frame which matches ZIP method 93, so generic
# ZIP tools auto-decompress it. For `:gzip` the entry data is a raw DEFLATE payload (the gzip header sits in
# the LFH's name field, and the gzip trailer sits as dead bytes after the entry data; see
# [`submit_shard_chunk!`](@ref)) which matches ZIP method 8. Everything else is STORED. Then the entry data is
# the codec-encoded bytes and foreign ZIP tools see opaque bytes (daf's reader recovers the chunk via the
# descriptor's codec pipeline).
function zip_method_for_pipeline(inner_pipeline::Zarr.AbstractCodecPipeline)::UInt16
    if !isempty(inner_pipeline.bytes_bytes)
        codec = inner_pipeline.bytes_bytes[1]
        if codec isa Zarr.Codecs.V3Codecs.ZstdV3Codec
            return ZSTD_COMPRESSION_METHOD
        elseif codec isa Zarr.Codecs.V3Codecs.GzipV3Codec
            return DEFLATE_COMPRESSION_METHOD
        end
    end
    return STORED_COMPRESSION_METHOD
end

# Whether a `Zarr.ZArray`'s on-disk encoding is a one-shard-per-array packed layout (the `ShardingCodec` wrapper that
# `sharded_zcreate` produces). Flat single-chunk uncompressed arrays return `false`.
function is_zarr_array_packed(zarray::Zarr.ZArray)::Bool
    return zarray.metadata.pipeline.array_bytes isa Zarr.Codecs.V3Codecs.ShardingCodec
end

# Extract `(inner_chunk_shape, packed_codec)` from a sharded `ZArray`. Errors if the array is flat or uses a codec
# pipeline this module does not produce.
function packed_codec_from_zarray(zarray::Zarr.ZArray)::Tuple{Tuple, PackedCodec}
    sharding = zarray.metadata.pipeline.array_bytes
    @assert sharding isa Zarr.Codecs.V3Codecs.ShardingCodec
    bytes_bytes = sharding.codecs.bytes_bytes
    @assert length(bytes_bytes) == 1
    return (sharding.chunk_shape, packed_codec_from_v3_codec(bytes_bytes[1]))
end

# Build the v3 `MetadataV3` for a one-shard-per-array sharded layout: outer chunks equal the array
# shape (one shard covers everything), the shard's `array_bytes` codec is a `ShardingCodec` whose
# inner-chunk shape and inner pipeline match the caller-supplied parameters, and the index slab
# lives at the file's `index_location` (`:end` or `:start`). Builds the Zarr shard-index view of a shard, when
# writing (`ZarrFormat.sharded_zcreate`, [`rewrite_index_only_as_dual_format_shard`](@ref)) and when reading
# ([`PackedDenseArray`](@ref)).
function build_shard_metadata(
    ::Type{T},
    shape::NTuple{N, Int},
    inner_chunk_shape::NTuple{N, Int},
    bytes_bytes_codecs::Tuple,
    index_location::Symbol,
)::Zarr.MetadataV3 where {T, N}
    is_string = T <: AbstractString
    metadata_eltype = is_string ? String : T
    inner_pipeline = build_inner_pipeline(T, bytes_bytes_codecs)
    index_pipeline =
        Zarr.V3Pipeline((), Zarr.Codecs.V3Codecs.BytesCodec(:little), (Zarr.Codecs.V3Codecs.CRC32cV3Codec(),))
    sharding = Zarr.Codecs.V3Codecs.ShardingCodec(inner_chunk_shape, inner_pipeline, index_pipeline, index_location)
    pipeline = Zarr.V3Pipeline((), sharding, ())
    chunk_key_encoding = Zarr.ChunkKeyEncoding('/', true)
    typestr = is_string ? "string" : Zarr.typestr3(T)
    return Zarr.MetadataV3{metadata_eltype, N, typeof(pipeline)}(
        3,
        "array",
        shape,
        shape,
        typestr,
        pipeline,
        shard_fill_value(T),
        chunk_key_encoding,
    )
end

# Build the inner-pipeline of a packed-array shard: the array-to-bytes step is `BytesCodec` for numeric
# `T` or `VLenUTF8V3Codec` for `T <: AbstractString` (strings round-trip through Zarr.jl's
# `vlen-utf8` v3 wire format), followed by the caller-supplied bytes-to-bytes codec chain (compression).
function build_inner_pipeline(::Type{T}, bytes_bytes_codecs::Tuple)::Zarr.V3Pipeline where {T}
    array_bytes_codec = T <: AbstractString ? VLenUTF8V3Codec() : Zarr.Codecs.V3Codecs.BytesCodec(:little)
    return Zarr.V3Pipeline((), array_bytes_codec, bytes_bytes_codecs)
end

# Fill value for an inner chunk of a packed-array shard. `""` for strings and `zero(T)` for numerics.
function shard_fill_value(::Type{T}) where {T}
    if T <: AbstractString
        return ""
    else
        return zero(T)
    end
end

# Canonical JSON `eltype` name for a Julia type. Any `AbstractString` subtype is canonicalized to
# `"String"` because the on-disk storage and in-memory materialization are always concrete `String`
# regardless of the user's input subtype (`SubString`, `InlineString7`, ...). Numeric types render
# via `string(T)` which produces names like `"Float32"` or `"Int32"`.
function json_eltype_name(::Type{T})::String where {T}
    if T <: AbstractString
        return "String"
    else
        return string(T)
    end
end

# Resolve a JSON descriptor's `eltype` string (`"String"` / `"string"` for the variable-length UTF-8 encoding, or one
# of [`DTYPE_BY_NAME`](@ref)'s numeric keys) to a Julia type. Centralizes the dispatch so dense and sparse read paths
# handle string-typed properties uniformly.
function eltype_for_descriptor(eltype_name::AbstractString)::Type
    if eltype_name == "String" || eltype_name == "string"
        return String
    else
        eltype = DTYPE_BY_NAME[eltype_name]
        @assert eltype !== nothing
        return eltype
    end
end

# Parse a sparse JSON descriptor into `(eltype_name, indtype_name)`. Accepts both the v1.0 schema (top-level `eltype`
# / `indtype` keys) and the v1.1 per-property schema (top-level `colptr` / `rowval` / `nzval` for matrices or
# `nzind` / `nzval` for vectors, each holding a dense-vector descriptor). The shapes are mutually exclusive. Old
# code wrote the v1.0 form, new code emits only v1.1, but a v1.1 dataset may legally still contain v1.0 sparse files
# written by earlier code that have not been rewritten since the version bump. When the v1.1 `nzval` field is
# omitted (writer skipped the file for a Bool all-`true` property), the `eltype` is `"Bool"` by construction.
function parse_sparse_descriptor(json::AbstractDict, indtype_property::AbstractString)::Tuple{String, String}
    if haskey(json, "eltype")
        return (String(json["eltype"])::String, String(json["indtype"])::String)
    else
        indtype_descriptor = json[indtype_property]
        @assert indtype_descriptor isa AbstractDict
        eltype_name = if haskey(json, "nzval")
            nzval_descriptor = json["nzval"]
            @assert nzval_descriptor isa AbstractDict
            String(nzval_descriptor["eltype"])::String
        else
            "Bool"
        end
        return (eltype_name, String(indtype_descriptor["eltype"])::String)
    end
end

# Build the JSON object string for a single dense component nested inside a sparse-property descriptor.
# If `chunk_shape === nothing` it is flat (`{format,eltype,n_elements}`); otherwise packed
# (`{format,eltype,n_elements,packed,chunk_shape,compression,compression_level,index_location}`). `n_elements` lets
# the reader size each component without falling back to `filesize / sizeof(T)`, which doesn't work for packed
# components (the on-disk file is the compressed shard, not the raw data). The optional `codec` argument lets the
# `zarr_convert.jl` hard-link path declare the source's codec rather than the local global, so the linked bytes stay
# decodable when the writer's `compressor_for()` differs from the source.
function component_descriptor_json(
    ::Type{T},
    n_elements::Integer,
    chunk_shape::Maybe{NTuple{N, Int}},
    codec::PackedCodec = compressor_for(),
)::String where {T, N}
    n_str = string(n_elements)
    eltype_name = json_eltype_name(T)
    if chunk_shape === nothing
        return "{\"format\":\"dense\",\"eltype\":\"$(eltype_name)\",\"n_elements\":$(n_str)}"
    else
        chunk_shape_str = "[" * join(string.(chunk_shape), ",") * "]"
        return "{\"format\":\"dense\",\"eltype\":\"$(eltype_name)\",\"n_elements\":$(n_str)," *
               "\"packed_format\":\"indexed+zipped\",\"chunk_shape\":$(chunk_shape_str)," *
               "\"compression\":\"$(codec.compression)\",\"compression_level\":$(codec.compression_level)," *
               "\"index_location\":\"start\"}"
    end
end

# v1.1 dense flat sidecar: `{format,eltype}`. The bytes-returning form lets every backend route the result through
# its own storage layer (the FilesDaf write helpers wrap `write(path, ...)`, the ZipDaf write paths put the bytes into
# a zip entry, and so on).
function dense_array_json_bytes(eltype::Type{<:StorageScalarBase})::Vector{UInt8}
    return Vector{UInt8}("{\"format\":\"dense\",\"eltype\":\"$(json_eltype_name(eltype))\"}\n")
end

# v1.1 dense packed sidecar: `{format,eltype,packed_format,chunk_shape,compression,compression_level,index_location}`.
# The bytes describe the inner-pipeline parameters of the corresponding `<name>.zip` (or per-component shard).
function packed_array_json_bytes(
    eltype::Type{<:StorageScalarBase},
    chunk_shape::NTuple{N, Int},
    codec::PackedCodec,
)::Vector{UInt8} where {N}
    chunk_shape_str = "[" * join(string.(chunk_shape), ",") * "]"
    return Vector{UInt8}(
        "{\"format\":\"dense\",\"eltype\":\"$(json_eltype_name(eltype))\"," *
        "\"packed_format\":\"indexed+zipped\",\"chunk_shape\":$(chunk_shape_str)," *
        "\"compression\":\"$(codec.compression)\",\"compression_level\":$(codec.compression_level)," *
        "\"index_location\":\"start\"}\n",
    )
end

# v1.1 sparse vector sidecar: `{format,nzind,nzval}` where each component is a `component_descriptor_json` (flat or
# packed depending on its `*_chunk_shape` argument). The `nzval` field is omitted when the writer skips storing the
# `nzval` file on disk (Bool all-`true` optimisation). Readers gate on `haskey(json, "nzval")` to synthesise the
# `nzval` source. Per-component `*_codec` overrides default to `compressor_for()`; `zarr_convert.jl` passes
# explicit codecs so the linked bytes stay decodable when the destination's global compressor setting differs.
function sparse_vector_json_bytes(
    eltype::Type{<:StorageScalarBase},
    indtype::Type{<:StorageInteger},
    n_elements::Integer;
    nzind_chunk_shape::Maybe{NTuple{1, Int}} = nothing,
    nzval_chunk_shape::Maybe{NTuple{1, Int}} = nothing,
    nzind_codec::PackedCodec = compressor_for(),
    nzval_codec::PackedCodec = compressor_for(),
    nzval_present::Bool = true,
)::Vector{UInt8}
    nzind_desc = component_descriptor_json(indtype, n_elements, nzind_chunk_shape, nzind_codec)
    if nzval_present
        nzval_desc = component_descriptor_json(eltype, n_elements, nzval_chunk_shape, nzval_codec)
        return Vector{UInt8}("{\"format\":\"sparse\",\"nzind\":$(nzind_desc),\"nzval\":$(nzval_desc)}\n")
    else
        return Vector{UInt8}("{\"format\":\"sparse\",\"nzind\":$(nzind_desc)}\n")
    end
end

# v1.1 sparse matrix sidecar: `{format,colptr,rowval,nzval}`. `colptr` is sized at `n_columns + 1` and the
# value-bearing components at `nnz`; each is flat or packed independently per its `*_chunk_shape` argument. The
# `nzval` field is omitted when the writer skips storing the `nzval` file on disk (Bool all-`true` optimisation).
# Per-component `*_codec` overrides default to `compressor_for()`; `zarr_convert.jl` passes explicit codecs.
function sparse_matrix_json_bytes(
    eltype::Type{<:StorageScalarBase},
    indtype::Type{<:StorageInteger},
    nnz::Integer,
    n_columns::Integer;
    colptr_chunk_shape::Maybe{NTuple{1, Int}} = nothing,
    rowval_chunk_shape::Maybe{NTuple{1, Int}} = nothing,
    nzval_chunk_shape::Maybe{NTuple{1, Int}} = nothing,
    colptr_codec::PackedCodec = compressor_for(),
    rowval_codec::PackedCodec = compressor_for(),
    nzval_codec::PackedCodec = compressor_for(),
    nzval_present::Bool = true,
)::Vector{UInt8}
    colptr_desc = component_descriptor_json(indtype, n_columns + 1, colptr_chunk_shape, colptr_codec)
    rowval_desc = component_descriptor_json(indtype, nnz, rowval_chunk_shape, rowval_codec)
    if nzval_present
        nzval_desc = component_descriptor_json(eltype, nnz, nzval_chunk_shape, nzval_codec)
        return Vector{UInt8}(
            "{\"format\":\"sparse\"," *
            "\"colptr\":$(colptr_desc),\"rowval\":$(rowval_desc),\"nzval\":$(nzval_desc)}\n",
        )
    else
        return Vector{UInt8}("{\"format\":\"sparse\",\"colptr\":$(colptr_desc),\"rowval\":$(rowval_desc)}\n")
    end
end

# The number of consecutive inner chunks [`write_shard_data!`](@ref) encodes and writes as one block. A block takes one
# loop claim, one hold of the writer's lock and one write, instead of one per chunk. At the target chunk size, a block
# holds about 1 MB before compression. A network disk takes such writes to one file much faster than smaller ones.
const SHARD_WRITE_BLOCK_CHUNKS = 128

# Write all the inner chunks of `data` to the shard of the `writer`. Blocks of consecutive chunks are encoded in
# parallel, each into the scratch of its worker, and written in chunk order (see [`write_shard_block!`](@ref)), so the
# shard holds the same bytes as a serial write. The loop claims one block at a time in order, and writes each block in
# turn, so the writer holds a bounded number of blocks.
function write_shard_data!(
    writer::IncrementalShardWriter,
    data::AbstractArray{T, N},
    inner_chunk_shape::NTuple{N, Int},
)::Nothing where {T, N}
    chunks_per_shard = writer.chunks_per_shard
    n_chunks = prod(chunks_per_shard)
    n_blocks = cld(n_chunks, SHARD_WRITE_BLOCK_CHUNKS)
    fill_value = shard_fill_value(T)
    scratch_per_worker = ShardChunkScratch[ShardChunkScratch() for _ in 1:max_worker_id(n_blocks)]
    parallel_loop_wo_rng(
        1:n_blocks;
        name = "write_shard_data!",
        progress = DebugProgress(n_blocks; group = :daf_loops, desc = "write_shard_data!"),
        nested = true,
    ) do block_index
        scratch = scratch_per_worker[current_worker_id(block_index, n_blocks)]
        first_chunk_index = (block_index - 1) * SHARD_WRITE_BLOCK_CHUNKS + 1
        last_chunk_index = min(block_index * SHARD_WRITE_BLOCK_CHUNKS, n_chunks)
        write_in_turn(writer.turns, first_chunk_index, shard_window_chunks(SHARD_WRITE_BLOCK_CHUNKS)) do
            submit_shard_block!(writer, scratch, first_chunk_index, last_chunk_index) do chunk_index
                return extract_inner_chunk(
                    data,
                    chunk_index,
                    chunks_per_shard,
                    inner_chunk_shape,
                    fill_value;
                    padded_bytes = scratch.padded,
                )
            end
            return nothing
        end
        return nothing
    end
    return nothing
end

# Encode the chunks `first_chunk_index:last_chunk_index` of the shard of the `writer` into the `scratch`, one after the
# other, and write them as one block (see [`write_shard_block!`](@ref)). `chunk_data_of(chunk_index)` returns the data
# of each chunk.
function submit_shard_block!(
    chunk_data_of::Function,
    writer::IncrementalShardWriter,
    scratch::ShardChunkScratch,
    first_chunk_index::Int,
    last_chunk_index::Int,
)::Nothing
    resize!(scratch.entries, last_chunk_index - first_chunk_index + 1)
    n_bytes = 0
    for chunk_index in first_chunk_index:last_chunk_index
        entry = encode_shard_chunk!(scratch, writer, chunk_index, chunk_data_of(chunk_index); entry_start = n_bytes + 1)
        scratch.entries[chunk_index - first_chunk_index + 1] = entry
        if entry !== nothing
            n_bytes += entry.n_bytes
        end
    end
    write_shard_block!(writer, scratch, first_chunk_index, n_bytes)
    return nothing
end

# Encode `data` as a single dual-format shard byte blob and return the bytes. The caller decides where to
# put them: the `FilesDaf` packed write path writes them to a fresh `<name>.zip` `IOStream`; the `ZipDaf`
# packed write path stores them as a new outer-zip entry via `packed_write_bytes!`.
# Implementation: [`write_shard_data!`](@ref) through an [`IncrementalShardWriter`](@ref) over an
# [`InMemorySink`](@ref). The resulting bytes are byte-identical to what a `ZarrDaf` in `DirectoryStore` mode
# would write at `<group>/<name>/c/0[/0]` for the same data, which is the property `zarr_convert.jl` relies
# on for hard-link conversion across backends.
function encode_packed_dense_array(
    data::AbstractArray{T, N},
    inner_chunk_shape::NTuple{N, Int},
    bytes_bytes_codecs::Tuple,
)::Vector{UInt8} where {T, N}
    chunks_per_shard = Zarr.Codecs.V3Codecs.calculate_chunks_per_shard(size(data), inner_chunk_shape)
    sink = InMemorySink()
    writer = make_streaming_shard_writer(sink, T, chunks_per_shard, bytes_bytes_codecs)
    write_shard_data!(writer, data, inner_chunk_shape)
    finalize_shard!(writer)
    return take_bytes!(sink)
end

# Decode the v3-sharded byte stream at `source_path` (any `index_location`) via the Zarr shard index and
# re-encode it as a dual-format shard at `destination_path`. Used by `zarr_convert` when a ZarrDaf-side
# source carries only the Zarr index (a foreign Zarr producer that wrote no ZIP framing, or an explicit
# `"indexed"` `daf_packed_format`); the source bytes cannot be hard-linked into a destination served
# through the ZIP-CD read path, so the data is re-emitted via [`encode_packed_dense_array`](@ref).
function rewrite_index_only_as_dual_format_shard(
    source_path::AbstractString,
    destination_path::AbstractString,
    ::Type{T},
    shape::NTuple{N, Int},
    inner_chunk_shape::NTuple{N, Int},
    bytes_bytes_codecs::Tuple,
    source_index_location::Symbol,
)::Nothing where {T, N}
    source_metadata = build_shard_metadata(T, shape, inner_chunk_shape, bytes_bytes_codecs, source_index_location)
    decoded = Array{T}(undef, shape)
    source_bytes = mmap_with_small_pages(source_path, Vector{UInt8})
    Zarr.pipeline_decode!(source_metadata.pipeline, decoded, source_bytes)
    write(destination_path, encode_packed_dense_array(decoded, inner_chunk_shape, bytes_bytes_codecs))
    return nothing
end

# Decode the ZIP-only byte stream at `source_path` via its central directory (no Zarr index present) and
# re-encode it as a dual-format shard at `destination_path`. Used by `zarr_convert` when a FilesDaf-side
# source carries `packed_format == "zipped"`. Then a foreign FilesDaf-style producer wrote a ZIP archive of
# chunks without prepending the Zarr index, so the source cannot be hard-linked into a ZarrDaf
# destination (which reads through the index).
function rewrite_zip_only_as_dual_format_shard(
    source_path::AbstractString,
    destination_path::AbstractString,
    ::Type{T},
    shape::NTuple{N, Int},
    inner_chunk_shape::NTuple{N, Int},
    codec::PackedCodec,
)::Nothing where {T, N}
    mmap_bytes = mmap_with_small_pages(source_path, Vector{UInt8})
    source_array = ZipShardArray(
        T,
        shape,
        inner_chunk_shape,
        codec,
        buffer_byte_fetcher(mmap_bytes),
        buffer_suffix_byte_fetcher(mmap_bytes);
        pool = LOCAL_CHUNK_POOL,
    )
    decoded = source_array[ntuple(_ -> Colon(), Val(N))...]
    bytes_bytes_codecs = v3_bytes_codecs_for(codec, T)
    write(destination_path, encode_packed_dense_array(decoded, inner_chunk_shape, bytes_bytes_codecs))
    return nothing
end

# Return one inner chunk's `AbstractArray{T, N}` view for `chunk_index` (1-based linear over
# `chunks_per_shard`). When the chunk grid does not divide `size(data)` evenly, the trailing-edge chunks are
# padded with `fill_value` so every submitted chunk has exactly `inner_chunk_shape`. The v3 reader expects
# every inner chunk to be of the declared shape and crops to the array bounds at access time. `Val(N)` keeps
# `ntuple` type-stable so the per-dim tuple accesses are statically resolvable. If `padded_bytes` is given, a padded
# chunk of a bits type is built in it, so it is valid until the buffer is next used.
function extract_inner_chunk(
    data::AbstractArray{T, N},
    chunk_index::Int,
    chunks_per_shard::NTuple{N, Int},
    inner_chunk_shape::NTuple{N, Int},
    fill_value::T;
    padded_bytes::Maybe{Vector{UInt8}} = nothing,
)::AbstractArray{T, N} where {T, N}
    coord = Tuple(CartesianIndices(chunks_per_shard)[chunk_index])
    starts = ntuple(dim -> (coord[dim] - 1) * inner_chunk_shape[dim] + 1, Val(N))
    stops = ntuple(dim -> min(coord[dim] * inner_chunk_shape[dim], size(data, dim)), Val(N))
    ranges = ntuple(dim -> starts[dim]:stops[dim], Val(N))
    if !all(stops .- starts .+ 1 .== inner_chunk_shape)
        if padded_bytes === nothing || !isbitstype(T)
            padded = fill(fill_value, inner_chunk_shape)
        else
            grow_buffer!(padded_bytes, prod(inner_chunk_shape) * sizeof(T))
            padded = unsafe_wrap(Array{T, N}, Ptr{T}(pointer(padded_bytes)), inner_chunk_shape)
            fill!(padded, fill_value)
        end
        live_view = view(padded, ntuple(dim -> 1:(stops[dim] - starts[dim] + 1), Val(N))...)
        live_view .= view(data, ranges...)
        return padded
    elseif data isa DiskArrays.AbstractDiskArray
        # The codecs reshape the chunk, and a reshaped view of a disk array can't be read.
        return data[ranges...]
    else
        return view(data, ranges...)
    end
end

# Build an `IncrementalShardWriter` over the caller-supplied `sink`. The sink can be anything that implements the
# `position_in_sink` / `write_to_sink!` / `seek_in_sink!` interface plus `Base.close`, typically an `IOStream`
# (FilesDaf) or an [`MmapShardRegion`](@ref) (ZipDaf, ZarrDaf-Zip). The inner pipeline is reconstructed for `T`
# from `bytes_bytes_codecs` so the on-disk shard bytes match what the equivalent `ZarrDaf` write would produce
# for the same content under the same codec. `chunks_per_shard` is the inner-chunk grid shape (column-major over
# the shard's array shape), used to name ZIP entries via `Zarr.ChunkKeyEncoding('/', true)`.
function make_streaming_shard_writer(
    sink,
    ::Type{T},
    chunks_per_shard::Tuple,
    bytes_bytes_codecs::Tuple,
)::IncrementalShardWriter where {T}
    inner_pipeline = build_inner_pipeline(T, bytes_bytes_codecs)
    index_pipeline =
        Zarr.V3Pipeline((), Zarr.Codecs.V3Codecs.BytesCodec(:little), (Zarr.Codecs.V3Codecs.CRC32cV3Codec(),))
    return IncrementalShardWriter(sink, inner_pipeline, index_pipeline, shard_fill_value(T), chunks_per_shard)
end

# Open an `IOStream`-sinked `IncrementalShardWriter` for streaming a packed dense array to a single
# `<name>.zip` file. The caller submits inner chunks via `submit_shard_chunk!` and finalizes via
# `finalize_shard!`; the writer emits the dual-format bytes (Zarr index at offset 0, per-chunk ZIP framing,
# CD + EOCD at the tail) and closes the stream.
function open_streaming_shard_writer(
    shard_path::AbstractString,
    ::Type{T},
    chunks_per_shard::Tuple,
    bytes_bytes_codecs::Tuple,
)::IncrementalShardWriter where {T}
    return make_streaming_shard_writer(open(shard_path, "w"), T, chunks_per_shard, bytes_bytes_codecs)
end

# Storage dispatch surface: each on-disk backend (`FilesDaf`, `ZipDaf`) implements these primitives so the shared
# packed-format helpers can address entries by logical relative key (e.g. `"vectors/r/n.json"`) without knowing the
# physical layout. `FilesDaf` resolves a key to `files.path/<key>` (and triggers the cache-invalidation hook on writes);
# `ZipDaf` resolves a key to `group_prefix * <key>` and stores bytes in the underlying `MmapZipStore`.

# Abstract methods every concrete `PackedDaf` backend implements; the typed bodies here exist so static analysis can
# resolve dispatch through the shared `packed_format_*` helpers and serve as a runtime guard if a new subtype forgets
# one. The actual work happens in the `FilesDaf` and `ZipDaf` overrides.

# Write a raw byte blob at the logical key, replacing any existing entry. Used by code paths that have already
# assembled the bytes (e.g. JSON descriptors, encoded shard payloads).
Base.@nospecializeinfer function packed_write_bytes!(  # UNTESTED
    @nospecialize(daf::PackedDaf),
    ::AbstractString,
    ::AbstractVector{UInt8},
)::Nothing
    return error("packed_write_bytes! not implemented for $(typeof(daf))")
end

# Write a numeric vector at the logical key as raw little-endian bytes (zero-copy where possible). Used for the flat
# (unpacked) sparse component path and for the flat dense vector path.
Base.@nospecializeinfer function packed_write_typed_array!(  # UNTESTED
    @nospecialize(daf::PackedDaf),
    ::AbstractString,
    ::AbstractVector,
)::Nothing
    return error("packed_write_typed_array! not implemented for $(typeof(daf))")
end

# Write strings at the logical key, one per line. Used for the flat (unpacked) string paths.
Base.@nospecializeinfer function packed_write_lines!(  # UNTESTED
    @nospecialize(daf::PackedDaf),
    ::AbstractString,
    ::AbstractArray{<:AbstractString},
)::Nothing
    return error("packed_write_lines! not implemented for $(typeof(daf))")
end

# Register a property's JSON descriptor in the format's consolidated index so HTTP clients can enumerate properties
# without fetching data files. `key` is the property's logical relative key (e.g. `vectors/cell/batch`, no `.json`
# suffix); `descriptor` is the JSON bytes that the corresponding sidecar holds (with or without a trailing newline).
# `FilesDaf` appends one entry to `metadata.json` via byte surgery; `ZipDaf` is a no-op (the zip's central directory
# is the index, and we strip any stale `metadata.json` entry on append; see `src/zip_files.jl`).
Base.@nospecializeinfer function packed_register_metadata!(  # UNTESTED
    @nospecialize(daf::PackedDaf),
    ::AbstractString,
    ::AbstractVector{UInt8},
)::Nothing
    return error("packed_register_metadata! not implemented for $(typeof(daf))")
end

# Write one component vector of a sparse property (`nzind`, `nzval`, `colptr`, `rowval`) at `<base_key>.<suffix>` (raw
# little-endian bytes, zero-copy mmap-able) when `chunk_shape === nothing`, or at `<base_key>.<suffix>.zip` (v3
# sharded-array bytes via [`packed_write_shard!`](@ref)) otherwise. `base_key` is a logical relative key like
# `"vectors/r/n"` or `"matrices/r/c/n"` (no leading prefix); each backend's `packed_write_*` dispatch resolves it to its
# physical address.
Base.@nospecializeinfer function packed_format_write_sparse_component!(
    @nospecialize(daf::PackedDaf),
    base_key::AbstractString,
    suffix::AbstractString,
    data::AbstractVector{T},
    chunk_shape::Maybe{NTuple{1, Int}},
)::Nothing where {T}
    if chunk_shape === nothing
        packed_write_typed_array!(daf, "$(base_key).$(suffix)", data)
    else
        packed_write_shard!(daf, "$(base_key).$(suffix).zip", data, chunk_shape, compressor_for())
    end
    return nothing
end

# Write `data` as a packed shard at the logical `shard_key`. It streams into its file or reserved entry as its chunks
# are encoded.
Base.@nospecializeinfer function packed_write_shard!(
    @nospecialize(daf::PackedDaf),
    shard_key::AbstractString,
    data::AbstractArray{T, N},
    chunk_shape::NTuple{N, Int},
    codec::PackedCodec,
)::Nothing where {T, N}
    chunks_per_shard = Zarr.Codecs.V3Codecs.calculate_chunks_per_shard(size(data), chunk_shape)
    raw_bytes_bound = shard_raw_bytes_bound(data, chunk_shape, prod(chunks_per_shard))
    writer = packed_make_streaming_shard_writer(daf, shard_key, T, chunks_per_shard, raw_bytes_bound, codec)
    write_shard_data!(writer, data, chunk_shape)
    finalize_shard!(writer)
    return nothing
end

# An upper bound of the raw bytes of the `n_chunks` inner chunks of `data`, as the array-to-bytes codec encodes them,
# with the trailing-edge chunks padded.
function shard_raw_bytes_bound(
    ::AbstractArray{T},
    chunk_shape::Tuple,
    n_chunks::Integer,
)::UInt64 where {T <: StorageReal}
    return shard_raw_bytes_bound(T, chunk_shape, n_chunks)
end

function shard_raw_bytes_bound(::Type{T}, chunk_shape::Tuple, n_chunks::Integer)::UInt64 where {T <: StorageReal}
    return UInt64(n_chunks * prod(chunk_shape) * sizeof(T))
end

# A `VLenUTF8` chunk is a 4-byte count, then a 4-byte length and the UTF-8 bytes of each string. Padding strings are
# empty.
function shard_raw_bytes_bound(data::AbstractArray{<:AbstractString}, chunk_shape::Tuple, n_chunks::Integer)::UInt64
    return UInt64(4 * n_chunks + 4 * n_chunks * prod(chunk_shape) + sum(ncodeunits, data; init = 0))
end

# Write a packed dense numeric or string property as the descriptor JSON at `<base_key>.json` and the encoded v3
# sharded-array bytes at `<base_key>.zip`. `base_key` is a logical relative key like `"vectors/r/n"` or
# `"matrices/r/c/n"`; each backend's `packed_write_*` dispatch resolves it to its physical address. The encoder
# handles both numeric eltypes (raw little-endian inner chunks) and `<: AbstractString` eltypes (`VLenUTF8V3Codec`).
Base.@nospecializeinfer function packed_format_write_dense_array!(
    @nospecialize(daf::PackedDaf),
    base_key::AbstractString,
    data::AbstractArray{T, N},
    chunk_shape::NTuple{N, Int},
)::Nothing where {T, N}
    codec = compressor_for()
    json_bytes = packed_array_json_bytes(T, chunk_shape, codec)
    packed_write_bytes!(daf, "$(base_key).json", json_bytes)
    packed_write_shard!(daf, "$(base_key).zip", data, chunk_shape, codec)
    packed_register_metadata!(daf, base_key, json_bytes)
    return nothing
end

# Write a dense string property as the flat `<base_key>.txt` line-per-element entry when `chunk_shape === nothing`, or
# as a packed shard otherwise, plus its descriptor JSON.
Base.@nospecializeinfer function packed_format_write_dense_string_array!(
    @nospecialize(daf::PackedDaf),
    base_key::AbstractString,
    data::AbstractArray{<:AbstractString, N},
    chunk_shape::Maybe{NTuple{N, Int}},
)::Nothing where {N}
    if chunk_shape === nothing
        json_bytes = dense_array_json_bytes(String)
        packed_write_bytes!(daf, "$(base_key).json", json_bytes)
        packed_write_lines!(daf, "$(base_key).txt", data)
        packed_register_metadata!(daf, base_key, json_bytes)
    else
        packed_format_write_dense_array!(daf, base_key, data, chunk_shape)
    end
    return nothing
end

# Write the non-empty values of a sparse string property as the flat `<base_key>.nztxt` line-per-value entry when
# `chunk_shape === nothing`, or as the packed `<base_key>.nzval.zip` shard otherwise.
Base.@nospecializeinfer function packed_format_write_sparse_string_nzval!(
    @nospecialize(daf::PackedDaf),
    base_key::AbstractString,
    nzval::AbstractVector{<:AbstractString},
    chunk_shape::Maybe{NTuple{1, Int}},
)::Nothing
    if chunk_shape === nothing
        packed_write_lines!(daf, "$(base_key).nztxt", nzval)
    else
        packed_format_write_sparse_component!(daf, base_key, "nzval", nzval, chunk_shape)
    end
    return nothing
end

# Read the non-empty values of a sparse string property: the packed `nzval` component if the descriptor has one,
# otherwise the flat `<base_key>.nztxt` lines.
Base.@nospecializeinfer function packed_format_read_sparse_string_nzval(
    @nospecialize(daf::PackedDaf),
    base_key::AbstractString,
    json::AbstractDict,
    n_nonempty::Integer,
)::AbstractVector{<:AbstractString}
    if is_packed_component(get(json, "nzval", nothing))
        nzval_strings, _, _ =  # NOJET
            packed_format_open_sparse_component_eager(daf, base_key, "nzval", String, json, n_nonempty)
        return nzval_strings
    else
        nztxt_lines, _ = packed_read_lines(daf, "$(base_key).nztxt")
        return nztxt_lines
    end
end

# An empty string of the concrete type `T`. It fills the empty entries of a sparse string property, so the vector or
# matrix of its values has the concrete element type of its non-empty values.
function empty_string(::Type{String})::String
    return ""
end

function empty_string(::Type{SubString{T}})::SubString{T} where {T <: AbstractString}
    return SubString(empty_string(T), 1, 0)
end

function empty_string(::Type{StringView{Vector{UInt8}}})::StringView{Vector{UInt8}}
    return StringView(UInt8[])
end

# The values of a sparse string vector of `n_elements` entries, whose entries at the `nzind` are the `nzval_strings`, as
# a dense vector. The other entries are empty.
function sparse_strings_vector(
    nzval_strings::AbstractVector{T},
    nzind::AbstractVector{<:Integer},
    n_elements::Integer,
)::Vector{T} where {T <: AbstractString}
    vector = fill(empty_string(T), n_elements)
    vector[nzind] .= nzval_strings
    return vector
end

# The values of a sparse string matrix, whose stored entries (in the column-major layout of the `colptr` and the
# `rowval`) are the `nzval_strings`, as a dense matrix. The other entries are empty.
function sparse_strings_matrix(
    nzval_strings::AbstractVector{T},
    colptr::AbstractVector{<:Integer},
    rowval::AbstractVector{<:Integer},
    n_rows::Integer,
    n_columns::Integer,
)::Matrix{T} where {T <: AbstractString}
    matrix = fill(empty_string(T), n_rows, n_columns)
    for column_index in 1:n_columns
        for position in colptr[column_index]:(colptr[column_index + 1] - 1)
            matrix[rowval[position], column_index] = nzval_strings[position]
        end
    end
    return matrix
end

# Whether a sparse property stores its `nzval` component. In the v1.1 schema (per-component descriptors) the presence of
# the `nzval` descriptor is authoritative. In the legacy v1.0 schema (top-level `eltype` / `indtype`) a `Bool` property
# omits its `nzval` entry when all its values are `true`, so only the entry itself tells.
Base.@nospecializeinfer function packed_format_has_nzval(
    @nospecialize(daf::PackedDaf),
    base_key::AbstractString,
    json::AbstractDict,
)::Bool
    if haskey(json, "eltype")
        return json["eltype"] != "Bool" || packed_has_entry(daf, "$(base_key).nzval")
    else
        return haskey(json, "nzval")
    end
end

# Write a string vector property. A mostly-empty vector is stored sparse: `nzind` plus the non-empty values. Otherwise
# it is stored dense. Each part is packed when `is_packed` and [`chunks_for`](@ref) say so.
Base.@nospecializeinfer function packed_format_write_string_vector!(
    @nospecialize(daf::PackedDaf),
    axis::AbstractString,
    name::AbstractString,
    vector::AbstractVector{<:AbstractString};
    is_packed::Bool,
)::Nothing
    n_empty = 0
    nonempty_size = 0
    for value in vector
        value_size = length(value)
        if value_size > 0
            nonempty_size += value_size
        else
            n_empty += 1
        end
    end

    n_values = length(vector)
    n_nonempty = n_values - n_empty
    ind_type = indtype_for_size(n_values)

    dense_size = nonempty_size + n_values
    sparse_size = nonempty_size + n_nonempty * (1 + sizeof(ind_type))

    base_key = "vectors/$(axis)/$(name)"
    if sparse_size <= dense_size * 0.75
        nzind_chunk_shape = chunks_for((n_nonempty,), ind_type; is_packed)
        nzval_chunk_shape = chunks_for((n_nonempty,), String; is_packed)
        json_bytes = sparse_vector_json_bytes(String, ind_type, n_nonempty; nzind_chunk_shape, nzval_chunk_shape)
        packed_write_bytes!(daf, "$(base_key).json", json_bytes)
        packed_register_metadata!(daf, base_key, json_bytes)

        nzind_vector = Vector{ind_type}(undef, n_nonempty)
        nzval_vector = Vector{eltype(vector)}(undef, n_nonempty)
        position = 1
        for (index, value) in enumerate(vector)
            if length(value) > 0
                @assert !contains(value, '\n')
                nzind_vector[position] = index
                nzval_vector[position] = value
                position += 1
            end
        end
        @assert position == n_nonempty + 1

        packed_format_write_sparse_component!(daf, base_key, "nzind", nzind_vector, nzind_chunk_shape)
        packed_format_write_sparse_string_nzval!(daf, base_key, nzval_vector, nzval_chunk_shape)
    else
        packed_format_write_dense_string_array!(daf, base_key, vector, chunks_for((n_values,), String; is_packed))
    end
    return nothing
end

# Write a string matrix property. A mostly-empty matrix is stored sparse: `colptr`, `rowval` and the non-empty values.
# Otherwise it is stored dense. Each part is packed when `is_packed` and [`chunks_for`](@ref) say so.
Base.@nospecializeinfer function packed_format_write_string_matrix!(
    @nospecialize(daf::PackedDaf),
    rows_axis::AbstractString,
    columns_axis::AbstractString,
    name::AbstractString,
    matrix::AbstractMatrix{<:AbstractString};
    is_packed::Bool,
)::Nothing
    nrows, ncols = size(matrix)

    n_empty = 0
    nonempty_size = 0
    for value in matrix
        value_size = length(value)
        if value_size > 0
            nonempty_size += value_size
        else
            n_empty += 1
        end
    end

    n_values = nrows * ncols
    n_nonempty = n_values - n_empty
    ind_type = indtype_for_size(n_values)

    dense_size = nonempty_size + n_values
    sparse_size = nonempty_size + n_nonempty + (ncols + 1 + n_nonempty) * sizeof(ind_type)

    base_key = "matrices/$(rows_axis)/$(columns_axis)/$(name)"
    if sparse_size <= dense_size * 0.75
        colptr_chunk_shape = chunks_for((ncols + 1,), ind_type; is_packed)
        rowval_chunk_shape = chunks_for((n_nonempty,), ind_type; is_packed)
        nzval_chunk_shape = chunks_for((n_nonempty,), String; is_packed)
        json_bytes = sparse_matrix_json_bytes(
            String,
            ind_type,
            n_nonempty,
            ncols;
            colptr_chunk_shape,
            rowval_chunk_shape,
            nzval_chunk_shape,
        )
        packed_write_bytes!(daf, "$(base_key).json", json_bytes)
        packed_register_metadata!(daf, base_key, json_bytes)

        colptr_vector = Vector{ind_type}(undef, ncols + 1)
        rowval_vector = Vector{ind_type}(undef, n_nonempty)
        nzval_vector = Vector{eltype(matrix)}(undef, n_nonempty)
        position = 1
        for column_index in 1:ncols
            colptr_vector[column_index] = position
            for row_index in 1:nrows
                value = matrix[row_index, column_index]
                if length(value) > 0
                    @assert !contains(value, '\n')
                    rowval_vector[position] = row_index
                    nzval_vector[position] = value
                    position += 1
                end
            end
        end
        @assert position == n_nonempty + 1
        colptr_vector[ncols + 1] = n_nonempty + 1

        packed_format_write_sparse_component!(daf, base_key, "colptr", colptr_vector, colptr_chunk_shape)
        packed_format_write_sparse_component!(daf, base_key, "rowval", rowval_vector, rowval_chunk_shape)
        packed_format_write_sparse_string_nzval!(daf, base_key, nzval_vector, nzval_chunk_shape)
    else
        packed_format_write_dense_string_array!(daf, base_key, matrix, chunks_for((nrows, ncols), String; is_packed))
    end
    return nothing
end

# Write a sparse numeric vector property as the descriptor JSON at `vectors/<axis>/<name>.json` plus per-component
# shard / flat blobs (`nzind`, optionally `nzval`). The `nzval` blob is omitted whenever `eltype == Bool` and all
# nonzeros are `true`, as the v1.1 reader synthesizes the values in that one case. `is_packed` selects flat
# (`chunk_shape == nothing`) versus packed (`chunk_shape !== nothing`) per-component layout via [`chunks_for`](@ref).
Base.@nospecializeinfer function packed_format_write_sparse_numeric_vector!(
    @nospecialize(daf::PackedDaf),
    axis::AbstractString,
    name::AbstractString,
    vector::AbstractVector;
    is_packed::Bool,
)::Nothing
    vector = plain_array(vector)
    nzind_vector = nzind(vector)
    nzval_vector = nzval(vector)
    nnz = length(nzind_vector)
    nzval_present = !(eltype(vector) == Bool && all(nzval_vector))
    nzind_chunk_shape = chunks_for((nnz,), indtype(vector); is_packed)
    nzval_chunk_shape = nzval_present ? chunks_for((nnz,), eltype(vector); is_packed) : nothing
    base_key = "vectors/$(axis)/$(name)"
    json_bytes = sparse_vector_json_bytes(
        eltype(vector),
        indtype(vector),
        nnz;
        nzind_chunk_shape,
        nzval_chunk_shape,
        nzval_present,
    )
    packed_write_bytes!(daf, "$(base_key).json", json_bytes)
    packed_format_write_sparse_component!(daf, base_key, "nzind", nzind_vector, nzind_chunk_shape)
    if nzval_present
        packed_format_write_sparse_component!(daf, base_key, "nzval", nzval_vector, nzval_chunk_shape)
    end
    packed_register_metadata!(daf, base_key, json_bytes)
    return nothing
end

# Reserve a writable `Vector{T}` of length `n_elements` for the entry at the logical key, zero-initialised, and the
# cache group of the property it holds. `FilesDaf` creates the underlying file (filled with zeros), then mmaps it `r+`
# (`MappedData`), unless it is smaller than its `min_mapped_kb`, in which case it returns a vector in memory (`nothing`,
# as for any fresh buffer), written to the file by [`packed_finalize_entry!`](@ref). `ZipDaf` reserves an upper-bound
# entry in the underlying `MmapZipStore` and returns a typed view onto its bytes.
Base.@nospecializeinfer function packed_reserve_typed_vector!(  # UNTESTED
    @nospecialize(daf::PackedDaf),
    ::AbstractString,
    ::Type{T},
    ::Integer,
)::Tuple{Vector{T}, Maybe{Formats.CacheGroup}} where {T <: StorageReal}
    return error("packed_reserve_typed_vector! not implemented for $(typeof(daf))")
end

# Reserve a writable `Matrix{T}` of size `(nrows, ncols)` for the entry at the logical key. Same semantics as
# [`packed_reserve_typed_vector!`](@ref).
Base.@nospecializeinfer function packed_reserve_typed_matrix!(  # UNTESTED
    @nospecialize(daf::PackedDaf),
    ::AbstractString,
    ::Type{T},
    ::Integer,
    ::Integer,
)::Tuple{Matrix{T}, Maybe{Formats.CacheGroup}} where {T <: StorageReal}
    return error("packed_reserve_typed_matrix! not implemented for $(typeof(daf))")
end

# Mark a previously reserved entry as filled with the `filled` array. `FilesDaf` closes the entry's file in the
# background, or writes the `filled` array to it if it was reserved in memory. `ZipDaf` recomputes the entry's CRC32
# from the user-written bytes and patches the local + central directory headers.
Base.@nospecializeinfer function packed_finalize_entry!(  # UNTESTED
    @nospecialize(daf::PackedDaf),
    ::AbstractString,
    ::AbstractArray,
)::Nothing
    return error("packed_finalize_entry! not implemented for $(typeof(daf))")
end

# Build an [`IncrementalShardWriter`](@ref) bound to a backend-specific sink covering the entry at the logical key.
# `raw_bytes_bound` is an upper bound of the raw bytes of all the inner chunks (see [`shard_raw_bytes_bound`](@ref)).
# `FilesDaf` opens the shard file as an `IOStream` and ignores it; `ZipDaf` reserves an upper-bound zip entry sized
# from it (plus per-chunk slack and the index slab) and returns an `MmapShardRegion` over its bytes (the entry is shrunk
# to actual size and CRC-patched at finalize).
Base.@nospecializeinfer function packed_make_streaming_shard_writer(  # UNTESTED
    @nospecialize(daf::PackedDaf),
    ::AbstractString,
    ::Type,
    ::Tuple,
    ::Integer,
    ::PackedCodec,
)::IncrementalShardWriter
    return error("packed_make_streaming_shard_writer not implemented for $(typeof(daf))")
end

# Whether the format can write more than one streaming shard at once. `FilesDaf` writes each shard to its own file.
# `ZipDaf` appends to one archive, which has at most one reserved entry at a time.
Base.@nospecializeinfer function packed_can_stream_concurrently(@nospecialize(daf::PackedDaf))::Bool  # UNTESTED
    return error("packed_can_stream_concurrently not implemented for $(typeof(daf))")
end

# Read a numeric `Vector{T}` from the entry at the logical key. Returns `(vector, cache_group)`. The `vector` keeps its
# memory alive. `FilesDaf` mmap-loads from a file; `ZipDaf` mmap-loads when the entry is uncompressed and aligned,
# otherwise decodes into a fresh `Vector{UInt8}` and wraps it as a typed view.
Base.@nospecializeinfer function packed_read_typed_vector(  # UNTESTED
    @nospecialize(daf::PackedDaf),
    ::AbstractString,
    ::Type{T},
    ::Integer,
)::Tuple{Vector{T}, Formats.CacheGroup} where {T}
    return error("packed_read_typed_vector not implemented for $(typeof(daf))")
end

# Read a `Matrix{T}` of the given `(nrows, ncols)` shape from the entry at the logical key. Same return convention as
# [`packed_read_typed_vector`](@ref).
Base.@nospecializeinfer function packed_read_typed_matrix(  # NOT COMPILED
    @nospecialize(daf::PackedDaf),
    ::AbstractString,
    ::Type{T},
    ::Integer,
    ::Integer,
)::Tuple{Matrix{T}, Formats.CacheGroup} where {T}
    return error("packed_read_typed_matrix not implemented for $(typeof(daf))")
end

# Read the entry at the logical key as one `SubString` per line. Returns `(lines, cache_group)`.
Base.@nospecializeinfer function packed_read_lines(  # UNTESTED
    @nospecialize(daf::PackedDaf),
    ::AbstractString,
)::Tuple{AbstractVector{<:AbstractString}, Formats.CacheGroup}
    return error("packed_read_lines not implemented for $(typeof(daf))")
end

# Whether the entry at the logical key exists.
Base.@nospecializeinfer function packed_has_entry(@nospecialize(daf::PackedDaf), ::AbstractString)::Bool  # UNTESTED
    return error("packed_has_entry not implemented for $(typeof(daf))")
end

# The byte size of the entry at the logical key. Used by the sparse-component reader to derive `n_elements` for v1.0
# sparse properties whose JSON descriptor predates the `n_elements` field.
Base.@nospecializeinfer function packed_entry_size(@nospecialize(daf::PackedDaf), ::AbstractString)::Int  # UNTESTED
    return error("packed_entry_size not implemented for $(typeof(daf))")
end

# Open the entry at the logical key as a lazy `ChunkedArray{T, N}` of the given shape, reading the shard
# through the ZIP central directory. `FilesDaf` mmaps the shard file and wraps it in [`buffer_byte_fetcher`](@ref)
# closures; `ZipDaf` reads the shard bytes from the outer archive and wraps those.
Base.@nospecializeinfer function packed_open_array(  # NOT COMPILED
    @nospecialize(daf::PackedDaf),
    ::AbstractString,
    ::Type{T},
    ::AbstractDict,
    ::NTuple{N, Int},
)::ChunkedArray{T, N} where {T, N}
    return error("packed_open_array not implemented for $(typeof(daf))")
end

# Read the JSON descriptor at the entry's logical key as an `AbstractDict`. `FilesDaf` parses the file; `ZipDaf` reads
# the entry bytes and parses the resulting `String`.
Base.@nospecializeinfer function packed_read_json(  # UNTESTED
    @nospecialize(daf::PackedDaf),
    ::AbstractString,
)::AbstractDict
    return error("packed_read_json not implemented for $(typeof(daf))")
end

# Open one sparse-property component as an eager `Vector{T}`, flat (mmap- or memory-backed via
# [`packed_read_typed_vector`](@ref)) or packed (decoded once via [`packed_open_array`](@ref)). Resolves the
# component descriptor (v1.1 nested per-component dict) or synthesizes one from the v1.0 top-level `eltype` /
# `indtype`. Returns `(vector, n_elements, cache_group)`.
Base.@nospecializeinfer function packed_format_open_sparse_component_eager(
    @nospecialize(daf::PackedDaf),
    base_key::AbstractString,
    component::AbstractString,
    ::Type{T},
    descriptor_json::AbstractDict,
    n_elements_known::Maybe{Int},
)::Tuple{Vector{T}, Int, Formats.CacheGroup} where {T}
    descriptor = component_descriptor_for(descriptor_json, component)
    flat_key = "$(base_key).$(component)"
    is_packed = is_packed_component(descriptor)
    n_elements = if n_elements_known !== nothing
        n_elements_known
    elseif haskey(descriptor, "n_elements")
        Int(descriptor["n_elements"])
    else
        div(packed_entry_size(daf, flat_key), sizeof(T))
    end
    if is_packed
        zarray = packed_open_array(daf, "$(flat_key).zip", T, descriptor, (n_elements,))
        return (zarray[:], n_elements, Formats.MemoryData)  # NOJET
    end
    vector, cache_group = packed_read_typed_vector(daf, flat_key, T, n_elements)
    return (vector, n_elements, cache_group)
end

# Whether a descriptor (a top-level dense descriptor, or a v1.1 sparse-component dict) describes a packed
# (chunked-on-disk) component, i.e. carries a `packed_format` field (regardless of its value). `nothing` (v1.0
# layout with no per-component dict) and flat descriptors return `false`. Used to decide between the flat read
# path and the Zarr-shard-index packed read path.
function is_packed_component(descriptor::Maybe{AbstractDict})::Bool
    return descriptor isa AbstractDict && haskey(descriptor, "packed_format")
end

# Whether a property's JSON descriptor stores any of its components packed. A dense property carries `packed_format` at
# the top level. A sparse property carries it in its per-component descriptors.
function is_packed_property(json::AbstractDict)::Bool
    return is_packed_component(json) || any(
        is_packed_component(get(json, component, nothing)) for component in ("nzind", "colptr", "rowval", "nzval")
    )
end

# The [`PropertyMetadata`](@ref) of a property given its JSON descriptor. The `indices_component` of a sparse property
# is `nzind` for a vector and `rowval` for a matrix. A legacy v1.0 sparse descriptor doesn't record its nnz, so
# `legacy_nnz(indtype)` computes it. It may be `nothing` if the descriptor is known to be v1.1.
function descriptor_metadata(
    json::AbstractDict,
    indices_component::AbstractString,
    legacy_nnz::Maybe{Function},
)::PropertyMetadata
    if json["format"] == "dense"
        return PropertyMetadata(
            eltype_for_descriptor(json["eltype"]),
            false,
            nothing,
            nothing,
            is_packed_property(json),
        )
    end

    @assert json["format"] == "sparse"
    eltype_name, indtype_name = parse_sparse_descriptor(json, indices_component)
    ind_type = eltype_for_descriptor(indtype_name)
    if haskey(json, "eltype")
        @assert legacy_nnz !== nothing
        nnz = legacy_nnz(ind_type)
    else
        nnz = Int(json[indices_component]["n_elements"])
    end
    return PropertyMetadata(eltype_for_descriptor(eltype_name), true, nnz, ind_type, is_packed_property(json))
end

# The [`PropertyMetadata`](@ref) of the property stored at `base_key`. A legacy v1.0 sparse property gets its nnz from
# the size of its `indices_component` entry.
Base.@nospecializeinfer function packed_format_property_metadata(
    @nospecialize(daf::PackedDaf),
    base_key::AbstractString,
    indices_component::AbstractString,
)::PropertyMetadata
    json = packed_read_json(daf, "$(base_key).json")  # NOJET
    return descriptor_metadata(
        json,
        indices_component,
        ind_type -> div(packed_entry_size(daf, "$(base_key).$(indices_component)"), sizeof(ind_type)),
    )
end

# Open one sparse-property component as a lazy `AbstractVector{T}` source. This is a `ChunkedArray`
# for packed components (chunks decode on demand), or a flat-backed `Vector{T}` (mmap or memory) for unpacked
# components. Used by the lazy sparse-read path: the caller wraps the resulting sources in a
# [`LazySparse.LazySparseMatrix`](@ref) and defers materialisation until a consumer asks for one of the
# `SparseArrays` accessors. Returns `(source, n_elements, cache_group)`.
Base.@nospecializeinfer function packed_format_open_sparse_component_source(
    @nospecialize(daf::PackedDaf),
    base_key::AbstractString,
    component::AbstractString,
    ::Type{T},
    descriptor_json::AbstractDict,
    n_elements_known::Maybe{Int},
)::Tuple{AbstractVector{T}, Int, Formats.CacheGroup} where {T}
    descriptor = component_descriptor_for(descriptor_json, component)
    flat_key = "$(base_key).$(component)"
    is_packed = is_packed_component(descriptor)
    n_elements = if n_elements_known !== nothing
        n_elements_known
    elseif haskey(descriptor, "n_elements")
        Int(descriptor["n_elements"])
    else
        div(packed_entry_size(daf, flat_key), sizeof(T))
    end
    if is_packed
        zarray = packed_open_array(daf, "$(flat_key).zip", T, descriptor, (n_elements,))
        return (zarray, n_elements, Formats.MemoryData)
    end
    vector, cache_group = packed_read_typed_vector(daf, flat_key, T, n_elements)
    return (vector, n_elements, cache_group)
end

# Resolve a per-component descriptor: prefer the v1.1 nested dict (`json[component]`), otherwise synthesize a flat one
# from the v1.0 top-level `eltype` / `indtype` fields. Used by both the eager and lazy sparse openers.
function component_descriptor_for(json::AbstractDict, component::AbstractString)::AbstractDict
    if haskey(json, component)
        descriptor = json[component]
        @assert descriptor isa AbstractDict
        return descriptor
    end
    eltype_key = component == "nzval" ? "eltype" : "indtype"
    return Dict("format" => "dense", "eltype" => String(json[eltype_key]))
end

# Empty/Filled dense and sparse property paths shared between `FilesDaf` and `ZipDaf`. The `format_get_empty_*!`
# variants reserve the underlying storage and return a writable view; the user fills the view via the public API; the
# matching `format_filled_empty_*!` variant finalises the entry (e.g. CRC patching for `ZipDaf`) and registers the JSON
# sidecar in the format's secondary index. The packed dense paths defer the on-disk encoding to the fill side: get
# returns an in-RAM `Vector{T}` (vector path) or a [`PackedDenseMatrix`](@ref) streaming wrapper (matrix path), and
# fill encodes/streams to the per-property `.zip` entry plus the descriptor JSON.

Base.@nospecializeinfer function packed_format_get_empty_dense_vector!(
    @nospecialize(daf::PackedDaf),
    axis::AbstractString,
    name::AbstractString,
    ::Type{T},
    n_elements::Integer;
    is_packed::Bool,
)::Tuple{AbstractVector{T}, Maybe{Formats.CacheGroup}} where {T <: StorageReal}
    chunk_shape = chunks_for((Int(n_elements),), T; is_packed)
    if chunk_shape !== nothing
        # The vector packed path has no streaming contract: hand the user a fresh in-RAM `Vector{T}` and encode it to
        # the per-property `.zip` entry at fill time.
        return (Vector{T}(undef, Int(n_elements)), nothing)
    end
    base_key = "vectors/$(axis)/$(name)"
    json_bytes = dense_array_json_bytes(T)
    packed_write_bytes!(daf, "$(base_key).json", json_bytes)
    packed_register_metadata!(daf, base_key, json_bytes)
    return packed_reserve_typed_vector!(daf, "$(base_key).data", T, n_elements)
end

Base.@nospecializeinfer function packed_format_filled_empty_dense_vector!(
    @nospecialize(daf::PackedDaf),
    axis::AbstractString,
    name::AbstractString,
    filled::AbstractVector{T},
)::Nothing where {T <: StorageReal}
    base_key = "vectors/$(axis)/$(name)"
    if !packed_has_entry(daf, "$(base_key).json")
        # The packed branch in `packed_format_get_empty_dense_vector!` defers JSON-write until fill time so the chunk
        # shape can be picked from the actual `filled` size; route through `packed_format_write_dense_array!`, which
        # writes the JSON, the shard, and registers metadata in one step.
        chunk_shape = chunks_for(size(filled), T; is_packed = true)
        @assert chunk_shape !== nothing
        packed_format_write_dense_array!(daf, base_key, filled, chunk_shape)
    else
        packed_finalize_entry!(daf, "$(base_key).data", filled)
    end
    return nothing
end

Base.@nospecializeinfer function packed_format_get_empty_sparse_vector!(
    @nospecialize(daf::PackedDaf),
    axis::AbstractString,
    name::AbstractString,
    ::Type{T},
    nnz::Integer,
    ::Type{I};
    is_packed::Bool,
)::Tuple{AbstractVector{I}, AbstractVector{T}, Maybe{Formats.CacheGroup}} where {T <: StorageReal, I <: StorageInteger}
    if chunks_for((Int(nnz),), T; is_packed) !== nothing
        # The packed sparse writer encodes whole components: hand the user fresh in-RAM buffers and encode them at
        # fill time.
        return (Vector{I}(undef, Int(nnz)), Vector{T}(undef, Int(nnz)), nothing)
    end
    base_key = "vectors/$(axis)/$(name)"
    json_bytes = sparse_vector_json_bytes(T, I, Int(nnz))
    packed_write_bytes!(daf, "$(base_key).json", json_bytes)
    packed_register_metadata!(daf, base_key, json_bytes)
    nzind_vector, nzind_cache_group = packed_reserve_typed_vector!(daf, "$(base_key).nzind", I, nnz)
    nzval_vector, nzval_cache_group = packed_reserve_typed_vector!(daf, "$(base_key).nzval", T, nnz)
    return (nzind_vector, nzval_vector, mapped_cache_group(nzind_cache_group, nzval_cache_group))
end

# `MappedData` if all the `cache_groups` of the parts of a property are, and `nothing` (not cached) if any is a fresh
# buffer in memory.
function mapped_cache_group(cache_groups::Maybe{Formats.CacheGroup}...)::Maybe{Formats.CacheGroup}
    if all(cache_group -> cache_group == Formats.MappedData, cache_groups)
        return Formats.MappedData
    else
        return nothing
    end
end

Base.@nospecializeinfer function packed_format_filled_empty_sparse_vector!(
    @nospecialize(daf::PackedDaf),
    axis::AbstractString,
    name::AbstractString,
    filled::SparseVector{<:StorageReal, <:StorageInteger},
)::Nothing
    base_key = "vectors/$(axis)/$(name)"
    if !packed_has_entry(daf, "$(base_key).json")
        # The packed branch in `packed_format_get_empty_sparse_vector!` defers all writes until fill time.
        packed_format_write_sparse_numeric_vector!(daf, axis, name, filled; is_packed = true)
    else
        packed_finalize_entry!(daf, "$(base_key).nzind", filled.nzind)
        packed_finalize_entry!(daf, "$(base_key).nzval", filled.nzval)
    end
    return nothing
end

Base.@nospecializeinfer function packed_format_get_empty_dense_matrix!(
    @nospecialize(daf::PackedDaf),
    rows_axis::AbstractString,
    columns_axis::AbstractString,
    name::AbstractString,
    ::Type{T},
    nrows::Integer,
    ncols::Integer;
    is_packed::Bool,
)::Tuple{AbstractMatrix{T}, Maybe{Formats.CacheGroup}} where {T <: StorageReal}
    chunk_shape = chunks_for((Int(nrows), Int(ncols)), T; is_packed)
    if chunk_shape !== nothing
        return packed_format_streaming_dense_matrix(daf, rows_axis, columns_axis, name, T, nrows, ncols, chunk_shape)
    end
    base_key = "matrices/$(rows_axis)/$(columns_axis)/$(name)"
    json_bytes = dense_array_json_bytes(T)
    packed_write_bytes!(daf, "$(base_key).json", json_bytes)
    packed_register_metadata!(daf, base_key, json_bytes)
    return packed_reserve_typed_matrix!(daf, "$(base_key).data", T, nrows, ncols)
end

Base.@nospecializeinfer function packed_format_filled_empty_dense_matrix!(
    @nospecialize(daf::PackedDaf),
    rows_axis::AbstractString,
    columns_axis::AbstractString,
    name::AbstractString,
    filled::AbstractMatrix{<:StorageReal},
)::Nothing
    base_key = "matrices/$(rows_axis)/$(columns_axis)/$(name)"
    if filled isa PackedDenseMatrix
        flush_packed_dense_matrix!(filled)
    else
        packed_finalize_entry!(daf, "$(base_key).data", filled)
    end
    return nothing
end

Base.@nospecializeinfer function packed_format_get_empty_sparse_matrix!(
    @nospecialize(daf::PackedDaf),
    rows_axis::AbstractString,
    columns_axis::AbstractString,
    name::AbstractString,
    ::Type{T},
    nnz::Integer,
    ::Type{I},
    n_columns::Integer;
    is_packed::Bool,
    is_streaming::Bool,
)::Tuple{
    AbstractVector{I},
    AbstractVector{I},
    AbstractVector{T},
    Maybe{Formats.CacheGroup},
} where {T <: StorageReal, I <: StorageInteger}
    if chunks_for((Int(nnz),), T; is_packed) !== nothing
        colptr_vector = Vector{I}(undef, Int(n_columns) + 1)
        if !is_streaming
            # The packed sparse writer encodes whole components: hand the user fresh in-RAM buffers and encode them at
            # fill time.
            return (colptr_vector, Vector{I}(undef, Int(nnz)), Vector{T}(undef, Int(nnz)), nothing)
        end
        base_key = "matrices/$(rows_axis)/$(columns_axis)/$(name)"
        rowval_vector = packed_sparse_matrix_component(
            daf,
            base_key,
            "rowval",
            I,
            Int(nnz);
            is_deferred = false,
            is_optimistic = false,
        )
        nzval_vector = packed_sparse_matrix_component(
            daf,
            base_key,
            "nzval",
            T,
            Int(nnz);
            is_deferred = !packed_can_stream_concurrently(daf),
            is_optimistic = T == Bool,
        )
        return (colptr_vector, rowval_vector, nzval_vector, nothing)
    end
    base_key = "matrices/$(rows_axis)/$(columns_axis)/$(name)"
    json_bytes = sparse_matrix_json_bytes(T, I, Int(nnz), Int(n_columns))
    packed_write_bytes!(daf, "$(base_key).json", json_bytes)
    packed_register_metadata!(daf, base_key, json_bytes)
    colptr_vector, colptr_cache_group = packed_reserve_typed_vector!(daf, "$(base_key).colptr", I, n_columns + 1)
    rowval_vector, rowval_cache_group = packed_reserve_typed_vector!(daf, "$(base_key).rowval", I, nnz)
    nzval_vector, nzval_cache_group = packed_reserve_typed_vector!(daf, "$(base_key).nzval", T, nnz)
    return (
        colptr_vector,
        rowval_vector,
        nzval_vector,
        mapped_cache_group(colptr_cache_group, rowval_cache_group, nzval_cache_group),
    )
end

Base.@nospecializeinfer function packed_format_filled_empty_sparse_matrix!(
    @nospecialize(daf::PackedDaf),
    rows_axis::AbstractString,
    columns_axis::AbstractString,
    name::AbstractString,
    colptr::AbstractVector{<:StorageInteger},
    rowval::AbstractVector{<:StorageInteger},
    nzval::AbstractVector{<:StorageReal},
)::Nothing
    base_key = "matrices/$(rows_axis)/$(columns_axis)/$(name)"
    if nzval isa PackedSparseComponent
        packed_format_filled_streaming_sparse_matrix!(daf, base_key, colptr, rowval, nzval)
    elseif !packed_has_entry(daf, "$(base_key).json")
        # The packed branch in `packed_format_get_empty_sparse_matrix!` defers all writes until fill time.
        filled = Formats.filled_sparse_matrix(daf, rows_axis, colptr, rowval, nzval)
        packed_format_write_sparse_numeric_matrix!(daf, rows_axis, columns_axis, name, filled; is_packed = true)
    else
        packed_finalize_entry!(daf, "$(base_key).colptr", colptr)
        packed_finalize_entry!(daf, "$(base_key).rowval", rowval)
        packed_finalize_entry!(daf, "$(base_key).nzval", nzval)
    end
    return nothing
end

# The streaming `rowval` or `nzval` of a packed sparse matrix (see [`PackedSparseComponent`](@ref)), encoded into the
# shard of the `.zip` entry of the `component`. If `is_deferred`, the shard is encoded in memory, and is written into
# the entry when the component is flushed. If `is_optimistic`, the shard is created only when the first `false` is
# written. A component too small to be packed is a plain vector instead, written whole when the matrix is filled.
Base.@nospecializeinfer function packed_sparse_matrix_component(
    @nospecialize(daf::PackedDaf),
    base_key::AbstractString,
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
    codec = compressor_for()
    shard_key = "$(base_key).$(component).zip"
    sink = InMemorySink()
    writer = Ref{Maybe{IncrementalShardWriter}}(nothing)
    start =
        () -> begin
            if is_deferred
                writer[] = make_streaming_shard_writer(sink, T, chunks_per_shard, v3_bytes_codecs_for(codec, T))
            else
                raw_bytes_bound = shard_raw_bytes_bound(T, chunk_shape, chunks_per_shard[1])
                writer[] =
                    packed_make_streaming_shard_writer(daf, shard_key, T, chunks_per_shard, raw_bytes_bound, codec)
            end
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
                submit_shard_block!(shard_writer, scratch, chunk_index, chunk_index) do _
                    return values
                end
                return nothing
            end
            return nothing
        end
    finalizer = () -> begin
        shard_writer = writer[]
        if shard_writer !== nothing
            finalize_shard!(shard_writer)
            if is_deferred
                packed_write_bytes!(daf, shard_key, take_bytes!(sink))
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

# Finish writing a packed sparse matrix whose `nzval` (and maybe `rowval`) streamed. The `rowval` is flushed first, so a
# `ZipDaf` closes its reserved entry before the `nzval` shard is written after it.
Base.@nospecializeinfer function packed_format_filled_streaming_sparse_matrix!(
    @nospecialize(daf::PackedDaf),
    base_key::AbstractString,
    colptr::AbstractVector{I},
    rowval::AbstractVector{I},
    nzval::PackedSparseComponent{T},
)::Nothing where {T <: StorageReal, I <: StorageInteger}
    if rowval isa PackedSparseComponent
        flush_packed_sparse_component!(rowval)
        rowval_chunk_shape = (rowval.chunk_length,)
    else
        rowval_chunk_shape = nothing
        packed_format_write_sparse_component!(daf, base_key, "rowval", rowval, rowval_chunk_shape)
    end
    flush_packed_sparse_component!(nzval)
    nzval_present = !is_only_true(nzval)

    n_columns = length(colptr) - 1
    colptr_chunk_shape = chunks_for((n_columns + 1,), I; is_packed = true)
    packed_format_write_sparse_component!(daf, base_key, "colptr", colptr, colptr_chunk_shape)

    json_bytes = sparse_matrix_json_bytes(
        T,
        I,
        length(nzval),
        n_columns;
        colptr_chunk_shape,
        rowval_chunk_shape,
        nzval_chunk_shape = nzval_present ? (nzval.chunk_length,) : nothing,
        nzval_present,
    )
    packed_write_bytes!(daf, "$(base_key).json", json_bytes)
    packed_register_metadata!(daf, base_key, json_bytes)
    return nothing
end

# Build the streaming wrapper for a packed dense matrix. The streaming contract fills one column at a time, but the
# on-disk inner-chunk shape is whatever `chunks_for(...)` picked. That is the `(n_chunk_rows, 1)` shape from the
# byte-target heuristic, same as the non-streaming `set_matrix!` path. The encoder slices the just-filled column buffer
# into `n_row_tiles` row-tile slices and submits each as a separate inner chunk. Partial-edge tiles (when `nrows`
# doesn't divide evenly into `n_chunk_rows`) are padded (see [`extract_inner_chunk`](@ref)). The whole matrix lives in a
# single `<name>.zip` entry written incrementally as columns finalize.
Base.@nospecializeinfer function packed_format_streaming_dense_matrix(
    @nospecialize(daf::PackedDaf),
    rows_axis::AbstractString,
    columns_axis::AbstractString,
    name::AbstractString,
    ::Type{T},
    nrows::Integer,
    ncols::Integer,
    chunk_shape::NTuple{2, Int},
)::Tuple{PackedDenseMatrix{T}, Maybe{Formats.CacheGroup}} where {T <: StorageReal}
    @assert chunk_shape[2] == 1
    n_chunk_rows = chunk_shape[1]
    n_row_tiles = cld(Int(nrows), n_chunk_rows)
    chunks_per_shard = (n_row_tiles, Int(ncols))
    codec = compressor_for()
    base_key = "matrices/$(rows_axis)/$(columns_axis)/$(name)"
    raw_bytes_bound = shard_raw_bytes_bound(T, chunk_shape, prod(chunks_per_shard))
    writer = packed_make_streaming_shard_writer(daf, "$(base_key).zip", T, chunks_per_shard, raw_bytes_bound, codec)

    # The chunks of a column are consecutive, so each column is written as one block. Columns may be written from any
    # task, so each column takes a scratch from a reusable storage.
    scratches = ReusableStorage(() -> ShardChunkScratch())
    fill_value = shard_fill_value(T)
    encoder =
        (column::Int, chunk_buffer::Vector{T}) -> begin
            column_data = reshape(chunk_buffer, Int(nrows), 1)
            column_base = (column - 1) * n_row_tiles
            with_reusable(scratches) do scratch
                submit_shard_block!(writer, scratch, column_base + 1, column_base + n_row_tiles) do chunk_index
                    return extract_inner_chunk(
                        column_data,
                        chunk_index - column_base,
                        (n_row_tiles, 1),
                        chunk_shape,
                        fill_value;
                        padded_bytes = scratch.padded,
                    )
                end
                return nothing
            end
            return nothing
        end
    finalizer = () -> begin
        finalize_shard!(writer)
        json_bytes = packed_array_json_bytes(T, chunk_shape, codec)
        packed_write_bytes!(daf, "$(base_key).json", json_bytes)
        packed_register_metadata!(daf, base_key, json_bytes)
        return nothing
    end
    in_turn = (write::Function, column::Int) -> write_shard_column_in_turn(write, writer, column, n_row_tiles)
    return (PackedDenseMatrix{T}(Int(nrows), Int(ncols), encoder; finalizer, in_turn), nothing)
end

# Write a sparse numeric matrix property as the descriptor JSON plus per-component blobs (`colptr`, `rowval`, optional
# `nzval`). Same `nzval`-omission rule as [`packed_format_write_sparse_numeric_vector!`](@ref) for an all-`true` `Bool`
# matrix.
Base.@nospecializeinfer function packed_format_write_sparse_numeric_matrix!(
    @nospecialize(daf::PackedDaf),
    rows_axis::AbstractString,
    columns_axis::AbstractString,
    name::AbstractString,
    matrix::AbstractMatrix;
    is_packed::Bool,
)::Nothing
    matrix = plain_array(matrix)
    colptr_vector = colptr(matrix)
    rowval_vector = rowval(matrix)
    nzval_vector = nzval(matrix)
    nnz = length(rowval_vector)
    n_columns = size(matrix, 2)
    nzval_present = !(eltype(matrix) == Bool && all(nzval_vector))
    colptr_chunk_shape = chunks_for((n_columns + 1,), indtype(matrix); is_packed)
    rowval_chunk_shape = chunks_for((nnz,), indtype(matrix); is_packed)
    nzval_chunk_shape = nzval_present ? chunks_for((nnz,), eltype(matrix); is_packed) : nothing
    base_key = "matrices/$(rows_axis)/$(columns_axis)/$(name)"
    json_bytes = sparse_matrix_json_bytes(
        eltype(matrix),
        indtype(matrix),
        nnz,
        n_columns;
        colptr_chunk_shape,
        rowval_chunk_shape,
        nzval_chunk_shape,
        nzval_present,
    )
    packed_write_bytes!(daf, "$(base_key).json", json_bytes)
    packed_format_write_sparse_component!(daf, base_key, "colptr", colptr_vector, colptr_chunk_shape)
    packed_format_write_sparse_component!(daf, base_key, "rowval", rowval_vector, rowval_chunk_shape)
    if nzval_present
        packed_format_write_sparse_component!(daf, base_key, "nzval", nzval_vector, nzval_chunk_shape)
    end
    packed_register_metadata!(daf, base_key, json_bytes)
    return nothing
end

end  # module
