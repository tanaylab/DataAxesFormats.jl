# Build a one-entry non-ZIP64 archive with the given compression method label and pre-compressed
# payload. Used to fabricate foreign archives whose entries use a compression method that
# `ZipArchives.ZipWriter` cannot emit (e.g. BZIP2, ZSTD) while still being valid ZIP files.
function build_single_entry_zip(
    path::AbstractString,
    name::AbstractString,
    method::UInt16,
    raw_payload::AbstractVector{UInt8},
    compressed_payload::AbstractVector{UInt8},
)::Nothing
    name_bytes = Vector{UInt8}(name)
    crc = ZipArchives.zip_crc32(raw_payload)
    compressed_size = UInt32(length(compressed_payload))
    uncompressed_size = UInt32(length(raw_payload))
    name_length = UInt16(length(name_bytes))
    io = IOBuffer()
    # Local file header
    write(io, UInt32(0x04034b50))
    write(io, UInt16(20))                # version needed (no ZIP64)
    write(io, UInt16(0))                 # flags
    write(io, method)
    write(io, UInt16(0))                 # mtime
    write(io, UInt16(0x21))              # mdate (1980-01-01)
    write(io, crc)
    write(io, compressed_size)
    write(io, uncompressed_size)
    write(io, name_length)
    write(io, UInt16(0))                 # extra length
    write(io, name_bytes)
    write(io, compressed_payload)
    # Central directory entry
    cd_offset = UInt32(position(io))
    write(io, UInt32(0x02014b50))
    write(io, UInt16(0x031e))            # version made by (Unix v3.0)
    write(io, UInt16(20))                # version needed
    write(io, UInt16(0))                 # flags
    write(io, method)
    write(io, UInt16(0))                 # mtime
    write(io, UInt16(0x21))              # mdate
    write(io, crc)
    write(io, compressed_size)
    write(io, uncompressed_size)
    write(io, name_length)
    write(io, UInt16(0))                 # extra length
    write(io, UInt16(0))                 # comment length
    write(io, UInt16(0))                 # disk number
    write(io, UInt16(0))                 # internal attrs
    write(io, UInt32(0))                 # external attrs
    write(io, UInt32(0))                 # LFH offset
    write(io, name_bytes)
    cd_size = UInt32(position(io) - cd_offset)
    # End of central directory record
    write(io, UInt32(0x06054b50))
    write(io, UInt16(0))                 # disk number
    write(io, UInt16(0))                 # disk with CD
    write(io, UInt16(1))                 # entries on this disk
    write(io, UInt16(1))                 # total entries
    write(io, cd_size)
    write(io, cd_offset)
    write(io, UInt16(0))                 # comment length
    open(path, "w") do file
        return write(file, take!(io))
    end
    return nothing
end

nested_test("mmap_zip_stores") do
    mktempdir() do tmp_directory
        zip_path = joinpath(tmp_directory, "test.zip")

        nested_test("missing_file_without_create") do
            @test_throws ErrorException MmapZipStore(joinpath(tmp_directory, "does_not_exist.zip"))
        end

        nested_test("create_empty_archive") do
            store = MmapZipStore(zip_path; writable = true, create = true, truncate = true)
            try
                @test sprint(show, store) == "MmapZipStore($(zip_path))"
                @test !haskey(store, "anything")
                @test store["anything"] === nothing
                @test !Zarr.isinitialized(store, "anything")
                @test isempty(Zarr.subkeys(store, ""))
                @test isempty(Zarr.subdirs(store, ""))
                @test Zarr.storagesize(store, "") == 0
            finally
                close(store)
            end

            read_only_store = MmapZipStore(zip_path)
            try
                @test isempty(Zarr.subkeys(read_only_store, ""))
            finally
                close(read_only_store)
            end
        end

        nested_test("write_and_read_back") do
            store = MmapZipStore(zip_path; writable = true, create = true, truncate = true)
            try
                store[".zgroup"] = Vector{UInt8}("{}")
                store["alpha"] = Vector{UInt8}("hello")
                store["sub/beta"] = Vector{UInt8}("world")
                store["sub/gamma/.zarray"] = Vector{UInt8}("{}")

                @test store["alpha"] == Vector{UInt8}("hello")
                @test store["sub/beta"] == Vector{UInt8}("world")
                @test haskey(store, "alpha")
                @test Zarr.isinitialized(store, "alpha")
                @test !haskey(store, "absent")

                @test Set(Zarr.subkeys(store, "")) == Set([".zgroup", "alpha"])
                @test Set(Zarr.subdirs(store, "")) == Set(["sub"])
                @test Set(Zarr.subkeys(store, "sub")) == Set(["beta"])
                @test Set(Zarr.subdirs(store, "sub")) == Set(["gamma"])

                @test Zarr.storagesize(store, "") == length("hello") + length("world") + length("{}")
                @test Zarr.storagesize(store, "sub") == length("world") + length("{}")
            finally
                close(store)
            end

            reopened = MmapZipStore(zip_path)
            try
                @test reopened["alpha"] == Vector{UInt8}("hello")
                @test reopened["sub/beta"] == Vector{UInt8}("world")
                @test Set(Zarr.subkeys(reopened, "")) == Set([".zgroup", "alpha"])
                @test Set(Zarr.subdirs(reopened, "")) == Set(["sub"])
            finally
                close(reopened)
            end
        end

        nested_test("empty_entry") do
            store = MmapZipStore(zip_path; writable = true, create = true, truncate = true)
            try
                store["empty"] = UInt8[]
                @test isempty(store["empty"])
                @test haskey(store, "empty")
            finally
                close(store)
            end

            reopened = MmapZipStore(zip_path)
            try
                @test isempty(reopened["empty"])
            finally
                close(reopened)
            end

            # Opening for writing validates the trailing entries, including an empty one.
            writable = MmapZipStore(zip_path; writable = true)
            try
                @test isempty(writable["empty"])
            finally
                close(writable)
            end
        end

        nested_test("append_to_existing_archive") do
            first_store = MmapZipStore(zip_path; writable = true, create = true, truncate = true)
            try
                first_store["first"] = Vector{UInt8}("AAA")
                first_store["second"] = Vector{UInt8}("BBBB")
            finally
                close(first_store)
            end

            second_store = MmapZipStore(zip_path; writable = true, create = true)
            try
                @test second_store["first"] == Vector{UInt8}("AAA")
                @test second_store["second"] == Vector{UInt8}("BBBB")
                second_store["third"] = Vector{UInt8}("CCCCC")
                @test second_store["third"] == Vector{UInt8}("CCCCC")
            finally
                close(second_store)
            end

            final_store = MmapZipStore(zip_path)
            try
                @test final_store["first"] == Vector{UInt8}("AAA")
                @test final_store["second"] == Vector{UInt8}("BBBB")
                @test final_store["third"] == Vector{UInt8}("CCCCC")
            finally
                close(final_store)
            end
        end

        nested_test("reserve_and_patch_large_entry") do
            reserved_size = 4096
            store = MmapZipStore(zip_path; writable = true, create = true, truncate = true)
            try
                store["before"] = Vector{UInt8}("X")
                reserved_bytes = reserve_mmap_zip_entry!(store, "bulk", reserved_size)
                @test length(reserved_bytes) == reserved_size
                for index in 1:reserved_size
                    reserved_bytes[index] = UInt8((index - 1) % 256)
                end
                patch_mmap_zip_entry_crc!(store, "bulk")
                store["after"] = Vector{UInt8}("Y")
            finally
                close(store)
            end

            reopened = MmapZipStore(zip_path)
            try
                @test reopened["before"] == Vector{UInt8}("X")
                @test reopened["after"] == Vector{UInt8}("Y")
                bulk_bytes = reopened["bulk"]
                @test length(bulk_bytes) == reserved_size
                for index in 1:reserved_size
                    @test bulk_bytes[index] == UInt8((index - 1) % 256)
                end
            finally
                close(reopened)
            end
        end

        nested_test("shrink_reserved_entry") do
            reserved_size = 4096
            actual_size = 1500
            store = MmapZipStore(zip_path; writable = true, create = true, truncate = true)
            try
                reserved_bytes = reserve_mmap_zip_entry!(store, "bulk", reserved_size)
                for index in 1:actual_size
                    reserved_bytes[index] = UInt8((index - 1) % 256)
                end
                shrink_mmap_zip_entry!(store, "bulk", actual_size)
                patch_mmap_zip_entry_crc!(store, "bulk")
                store["next"] = Vector{UInt8}("Z")
            finally
                close(store)
            end

            reopened = MmapZipStore(zip_path)
            try
                bulk_bytes = reopened["bulk"]
                @test length(bulk_bytes) == actual_size
                for index in 1:actual_size
                    @test bulk_bytes[index] == UInt8((index - 1) % 256)
                end
                @test reopened["next"] == Vector{UInt8}("Z")
            finally
                close(reopened)
            end
        end

        nested_test("shrink_to_reserved_size_is_noop") do
            reserved_size = 256
            store = MmapZipStore(zip_path; writable = true, create = true, truncate = true)
            try
                reserved_bytes = reserve_mmap_zip_entry!(store, "exact", reserved_size)
                fill!(reserved_bytes, UInt8(0x42))
                shrink_mmap_zip_entry!(store, "exact", reserved_size)
                patch_mmap_zip_entry_crc!(store, "exact")
            finally
                close(store)
            end

            reopened = MmapZipStore(zip_path)
            try
                bulk_bytes = reopened["exact"]
                @test length(bulk_bytes) == reserved_size
                @test all(byte -> byte == 0x42, bulk_bytes)
            finally
                close(reopened)
            end
        end

        nested_test("recovery_rolls_back_unpatched_reservation") do
            first_store = MmapZipStore(zip_path; writable = true, create = true, truncate = true)
            try
                first_store["keep_one"] = Vector{UInt8}("one")
                first_store["keep_two"] = Vector{UInt8}("two")
            finally
                close(first_store)
            end

            second_store = MmapZipStore(zip_path; writable = true)
            try
                reserved_bytes = reserve_mmap_zip_entry!(second_store, "abandoned", 32)
                for index in 1:32
                    reserved_bytes[index] = UInt8(index)
                end
                # Deliberately do NOT call patch_mmap_zip_entry_crc!, simulating a crash
                # between reservation and patching. The stored CRC32 placeholder of 0 will
                # not match the actual CRC32 of the now-filled data, so the entry must be
                # rolled back on the next write-mode open.
            finally
                close(second_store)
            end

            recovered_store = MmapZipStore(zip_path; writable = true)
            try
                @test recovered_store["keep_one"] == Vector{UInt8}("one")
                @test recovered_store["keep_two"] == Vector{UInt8}("two")
                @test !haskey(recovered_store, "abandoned")
                @test recovered_store["abandoned"] === nothing
                recovered_store["after_recovery"] = Vector{UInt8}("post")
                @test recovered_store["after_recovery"] == Vector{UInt8}("post")
            finally
                close(recovered_store)
            end

            final_store = MmapZipStore(zip_path)
            try
                @test final_store["keep_one"] == Vector{UInt8}("one")
                @test final_store["keep_two"] == Vector{UInt8}("two")
                @test final_store["after_recovery"] == Vector{UInt8}("post")
                @test !haskey(final_store, "abandoned")
            finally
                close(final_store)
            end
        end

        nested_test("overwriting_existing_entry_is_rejected") do
            store = MmapZipStore(zip_path; writable = true, create = true, truncate = true)
            try
                store["entry"] = Vector{UInt8}("first")
                @test_throws ErrorException store["entry"] = Vector{UInt8}("second")
                @test_throws ErrorException reserve_mmap_zip_entry!(store, "entry", 16)
            finally
                close(store)
            end
        end

        nested_test("storefromstring_opens_existing_archive") do
            create_store = MmapZipStore(zip_path; writable = true, create = true, truncate = true)
            try
                create_store["sample"] = Vector{UInt8}("payload")
            finally
                close(create_store)
            end

            opened_store, subkey = Zarr.storefromstring(MmapZipStore, zip_path, nothing)
            try
                @test isempty(subkey)
                @test opened_store["sample"] == Vector{UInt8}("payload")
            finally
                close(opened_store)
            end
        end

        nested_test("truncate_discards_existing_archive") do
            first_store = MmapZipStore(zip_path; writable = true, create = true, truncate = true)
            try
                first_store["stale"] = Vector{UInt8}("old")
            finally
                close(first_store)
            end

            truncated_store = MmapZipStore(zip_path; writable = true, create = true, truncate = true)
            try
                @test !haskey(truncated_store, "stale")
                @test isempty(Zarr.subkeys(truncated_store, ""))
            finally
                close(truncated_store)
            end
        end

        nested_test("reopen_read_only_foreign_deflate_archive") do
            foreign_path = joinpath(tmp_directory, "foreign.zip")
            ZipArchives.ZipWriter(foreign_path) do writer
                ZipArchives.zip_newfile(writer, "compressed"; compress = true, compression_method = ZipArchives.Deflate)
                write(writer, repeat("compressible ", 64))
                ZipArchives.zip_newfile(writer, "plain"; compression_method = ZipArchives.Store)
                return write(writer, "verbatim payload")
            end

            store = MmapZipStore(foreign_path)
            try
                @test String(copy(store["compressed"])) == repeat("compressible ", 64)
                @test String(copy(store["plain"])) == "verbatim payload"
                @test try_mmap_entry_as(store, "absent", UInt8, 1) === nothing
                @test try_mmap_entry_as(store, "compressed", UInt8, length(repeat("compressible ", 64))) === nothing
            finally
                close(store)
            end
        end

        nested_test("reopen_read_only_foreign_bzip2_archive") do
            foreign_path = joinpath(tmp_directory, "foreign_bzip2.zip")
            raw = Vector{UInt8}(repeat("compressible bzip2 payload ", 64))
            build_single_entry_zip(foreign_path, "compressed", UInt16(12), raw, transcode(Bzip2Compressor, raw))
            store = MmapZipStore(foreign_path)
            try
                @test copy(store["compressed"]) == raw
            finally
                close(store)
            end
        end

        nested_test("reopen_read_only_foreign_zstd_archive") do
            foreign_path = joinpath(tmp_directory, "foreign_zstd.zip")
            raw = Vector{UInt8}(repeat("compressible zstd payload ", 64))
            build_single_entry_zip(foreign_path, "compressed", UInt16(93), raw, transcode(ZstdCompressor, raw))
            store = MmapZipStore(foreign_path)
            try
                @test copy(store["compressed"]) == raw
            finally
                close(store)
            end
        end

        nested_test("unsupported_compression_method_errors") do
            foreign_path = joinpath(tmp_directory, "foreign_unsupported.zip")
            raw = Vector{UInt8}("payload")
            build_single_entry_zip(foreign_path, "compressed", UInt16(99), raw, raw)
            store = MmapZipStore(foreign_path)
            try
                @test_throws "unsupported ZIP compression method: 99" store["compressed"]
            finally
                close(store)
            end
        end

        nested_test("append_past_max_file_kb_errors") do
            store = MmapZipStore(zip_path; writable = true, create = true, truncate = true, max_file_kb = 1)
            try
                @test_throws "would grow zip file past max_file_kb: 1 KB" store["too_big"] = Vector{UInt8}(undef, 2048)
            finally
                close(store)
            end
        end

        nested_test("too_long_entry_name_errors") do
            store = MmapZipStore(zip_path; writable = true, create = true, truncate = true)
            try
                @test_throws "zip entry name too long: 65536 bytes" store["x" ^ 65536] = Vector{UInt8}("data")
            finally
                close(store)
            end
        end

        nested_test("remove_entries_from_central_directory") do
            store = MmapZipStore(zip_path; writable = true, create = true, truncate = true)
            try
                store["first"] = Vector{UInt8}("alpha")
                store["middle"] = Vector{UInt8}("beta")
                store["last"] = Vector{UInt8}("gamma")
            finally
                close(store)
            end

            store = MmapZipStore(zip_path; writable = true)
            try
                remove_entries_from_central_directory!(store, String["middle", "absent"])
                @test haskey(store, "first")
                @test !haskey(store, "middle")
                @test haskey(store, "last")
                @test String(copy(store["first"])) == "alpha"
                @test String(copy(store["last"])) == "gamma"
                @test store["middle"] === nothing
                # Idempotent: removing entries that are already gone is a no-op.
                remove_entries_from_central_directory!(store, String["middle"])
                @test haskey(store, "first")
                @test haskey(store, "last")
            finally
                close(store)
            end

            reopened_store = MmapZipStore(zip_path)
            try
                @test sort(Zarr.subkeys(reopened_store, "")) == ["first", "last"]
                @test String(copy(reopened_store["first"])) == "alpha"
                @test String(copy(reopened_store["last"])) == "gamma"
            finally
                close(reopened_store)
            end

            zip_reader = ZipArchives.ZipReader(read(zip_path))
            @test ZipArchives.zip_nentries(zip_reader) == 2
            entry_names = [ZipArchives.zip_name(zip_reader, index) for index in 1:ZipArchives.zip_nentries(zip_reader)]
            @test sort(entry_names) == ["first", "last"]
        end
    end
end
