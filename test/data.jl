const CELL_NAMES = ["TATA", "GATA", "CATA"]
const CELL_TYPES_BY_DEPTH =
    [["Bcell", "TCell", "TCell"], ["TCell", "Bcell", "TCell"], ["TCell", "TCell", "BCell"], ["BCell", "BCell", "TCell"]]
const GENE_NAMES = ["RSPO3", "FOXA1", "WNT6", "TNNI1"]
const MARKER_GENES_BY_DEPTH =
    [[true, false, true, false], [false, true, false, true], [false, false, true, true], [true, true, false, false]]
const UMIS_BY_DEPTH =
    [[0 1 2 3; 1 2 3 0; 2 3 0 1], [1 2 3 0; 2 3 0 1; 3 0 1 2], [2 3 0 1; 3 0 1 2; 0 1 2 3], [3 0 1 2; 0 1 2 3; 1 2 3 0]]
const MASKS_BY_DEPTH = [Matrix{Bool}(Bool.(UMIS .% 2)) for UMIS in UMIS_BY_DEPTH]

const SERVED_DENSE_LABELS = [
    "a" "b" "c" "d"
    "e" "f" "g" "h"
    "i" "j" "k" "l"
]

const BATCH_NAMES = ["B$(lpad(i, 2, '0'))" for i in 1:20]

const BATCH_SPARSE_LABELS = begin
    vector = fill("", 20)
    vector[2] = "foo"
    vector
end

const BATCH_CELL_SPARSE_LABELS = begin
    matrix = fill("", 20, 3)
    matrix[3, 2] = "bar"
    matrix
end

function write_deflate_entry(
    writer::ZipArchives.ZipWriter,
    name::AbstractString,
    data::Union{AbstractString, AbstractVector{UInt8}},
)::Nothing
    bytes = data isa AbstractString ? Vector{UInt8}(data) : Vector{UInt8}(data)
    ZipArchives.zip_newfile(writer, name; compress = true, compression_method = ZipArchives.Deflate)
    write(writer, bytes)
    return nothing
end

# Collect garbage, then fill memory with other values. An array whose memory was freed reads these values afterwards (or
# crashes).
@noinline function reuse_freed_memory(n_bytes::Integer)::Int
    for _ in 1:3
        GC.gc(true)
    end
    garbage = [fill(0xAB, n_bytes) for _ in 1:64]
    return sum(length, garbage)
end

function populate_served_daf!(writer::DafWriter)::Nothing
    set_scalar!(writer, "name", "served!")
    set_scalar!(writer, "depth", Int32(1))
    add_axis!(writer, "cell", CELL_NAMES)
    add_axis!(writer, "gene", GENE_NAMES)
    add_axis!(writer, "batch", BATCH_NAMES)
    set_vector!(writer, "gene", "marker", MARKER_GENES_BY_DEPTH[1])
    set_vector!(writer, "cell", "type", CELL_TYPES_BY_DEPTH[1])
    empty_dense_vector!(writer, "cell", "score", Float32) do vector
        vector .= Float32[1.0, 2.0, 3.0]
        return nothing
    end
    empty_sparse_vector!(writer, "gene", "counts", Int32, 2, Int32) do nzind, nzval
        nzind .= Int32[1, 3]
        nzval .= Int32[10, 20]
        return nothing
    end
    empty_sparse_vector!(writer, "gene", "flag", Bool, 2, Int32) do nzind, nzval
        nzind .= Int32[2, 4]
        nzval .= true
        return nothing
    end
    set_vector!(writer, "batch", "label", BATCH_SPARSE_LABELS)
    set_matrix!(writer, "cell", "gene", "UMIs", UMIS_BY_DEPTH[1]; relayout = false)
    set_matrix!(
        writer,
        "cell",
        "gene",
        "sparse_UMIs",
        SparseMatrixCSC{Int32, Int32}(UMIS_BY_DEPTH[1]);
        relayout = false,
    )
    set_matrix!(writer, "cell", "gene", "mask", MASKS_BY_DEPTH[1]; relayout = false)
    set_matrix!(
        writer,
        "cell",
        "gene",
        "sparse_mask",
        SparseMatrixCSC{Bool, Int32}(MASKS_BY_DEPTH[1]);
        relayout = false,
    )
    set_matrix!(writer, "cell", "gene", "labels", SERVED_DENSE_LABELS; relayout = false)
    set_matrix!(writer, "batch", "cell", "sparse_labels", BATCH_CELL_SPARSE_LABELS; relayout = false)
    return nothing
end

# Write a `[1,0]` data set using the legacy top-level `eltype` / `indtype` JSON shape, calling `write_entry(key, bytes)`
# for each file. A sparse `Bool` property stores its `.nzval` only if some value is `false`.
function write_legacy_v1_0_daf(write_entry::Function)::Nothing
    write_entry("daf.json", Vector{UInt8}("{\"version\":[1,0]}\n"))
    write_entry("axes/cell.txt", Vector{UInt8}("A\nB\nC\nD\n"))
    write_entry("axes/gene.txt", Vector{UInt8}("X\nY\n"))

    write_entry("vectors/cell/age.json", Vector{UInt8}("{\"format\":\"dense\",\"eltype\":\"Int32\"}\n"))
    write_entry("vectors/cell/age.data", Vector{UInt8}(reinterpret(UInt8, Int32[10, 20, 30, 40])))

    sparse_float32_json = Vector{UInt8}("{\"format\":\"sparse\",\"eltype\":\"Float32\",\"indtype\":\"Int32\"}\n")
    sparse_bool_json = Vector{UInt8}("{\"format\":\"sparse\",\"eltype\":\"Bool\",\"indtype\":\"Int32\"}\n")

    write_entry("vectors/cell/marker.json", sparse_float32_json)
    write_entry("vectors/cell/marker.nzind", Vector{UInt8}(reinterpret(UInt8, Int32[1, 3])))
    write_entry("vectors/cell/marker.nzval", Vector{UInt8}(reinterpret(UInt8, Float32[0.5, 1.5])))

    write_entry("vectors/cell/all_true.json", sparse_bool_json)
    write_entry("vectors/cell/all_true.nzind", Vector{UInt8}(reinterpret(UInt8, Int32[2, 4])))

    write_entry("vectors/cell/mixed.json", sparse_bool_json)
    write_entry("vectors/cell/mixed.nzind", Vector{UInt8}(reinterpret(UInt8, Int32[1, 3])))
    write_entry("vectors/cell/mixed.nzval", Vector{UInt8}(reinterpret(UInt8, Bool[true, false])))

    write_entry("matrices/cell/gene/all_true.json", sparse_bool_json)
    write_entry("matrices/cell/gene/all_true.colptr", Vector{UInt8}(reinterpret(UInt8, Int32[1, 2, 3])))
    write_entry("matrices/cell/gene/all_true.rowval", Vector{UInt8}(reinterpret(UInt8, Int32[1, 3])))

    write_entry("matrices/cell/gene/mixed.json", sparse_bool_json)
    write_entry("matrices/cell/gene/mixed.colptr", Vector{UInt8}(reinterpret(UInt8, Int32[1, 2, 3])))
    write_entry("matrices/cell/gene/mixed.rowval", Vector{UInt8}(reinterpret(UInt8, Int32[2, 4])))
    write_entry("matrices/cell/gene/mixed.nzval", Vector{UInt8}(reinterpret(UInt8, Bool[false, true])))
    return nothing
end

function verify_legacy_v1_0_daf(daf::DafReader)::Nothing
    @test get_vector(daf, "cell", "age") == Int32[10, 20, 30, 40]
    marker = get_vector(daf, "cell", "marker")
    @test eltype(parent(marker)) == Float32
    @test marker == Float32[0.5, 0.0, 1.5, 0.0]
    @test get_vector(daf, "cell", "all_true") == Bool[false, true, false, true]
    @test get_vector(daf, "cell", "mixed") == Bool[true, false, false, false]
    @test get_matrix(daf, "cell", "gene", "all_true"; relayout = false) == Bool[1 0; 0 0; 0 1; 0 0]
    @test get_matrix(daf, "cell", "gene", "mixed"; relayout = false) == Bool[0 0; 0 0; 0 0; 0 1]
    return nothing
end

function test_served_read_only(make_daf::Function)::Nothing
    nested_test("scalars") do
        daf = make_daf()
        @test has_scalar(daf, "name")
        @test !has_scalar(daf, "missing")
        @test scalars_set(daf) == Set(["name", "depth"])
        @test get_scalar(daf, "name") == "served!"
        @test get_scalar(daf, "depth") == Int32(1)
        return nothing
    end

    nested_test("axes") do
        daf = make_daf()
        @test has_axis(daf, "cell")
        @test !has_axis(daf, "missing")
        @test axes_set(daf) == Set(["cell", "gene", "batch"])
        @test axis_vector(daf, "cell") == CELL_NAMES
        @test axis_vector(daf, "gene") == GENE_NAMES
        @test axis_vector(daf, "batch") == BATCH_NAMES
        @test axis_length(daf, "cell") == length(CELL_NAMES)
        return nothing
    end

    nested_test("vectors") do
        daf = make_daf()

        nested_test("set") do
            @test has_vector(daf, "cell", "type")
            @test !has_vector(daf, "cell", "missing")
            @test vectors_set(daf, "cell") == Set(["type", "score"])
            @test vectors_set(daf, "gene") == Set(["marker", "counts", "flag"])
            @test vectors_set(daf, "batch") == Set(["label"])
            return nothing
        end

        nested_test("dense") do
            nested_test("string") do
                @test get_vector(daf, "cell", "type") == CELL_TYPES_BY_DEPTH[1]
                return nothing
            end
            nested_test("float") do
                @test get_vector(daf, "cell", "score") == Float32[1.0, 2.0, 3.0]
                return nothing
            end
            nested_test("bool") do
                @test get_vector(daf, "gene", "marker") == MARKER_GENES_BY_DEPTH[1]
                return nothing
            end
        end

        nested_test("sparse") do
            nested_test("int") do
                counts = get_vector(daf, "gene", "counts")
                @test counts isa NamedVector
                @test Vector(counts) == Int32[10, 0, 20, 0]
                return nothing
            end
            nested_test("bool") do
                flag = get_vector(daf, "gene", "flag")
                @test Vector(flag) == Bool[false, true, false, true]
                return nothing
            end
            nested_test("string") do
                label = get_vector(daf, "batch", "label")
                @test Vector(label) == BATCH_SPARSE_LABELS
                return nothing
            end
        end

        nested_test("metadata") do
            for axis in ("cell", "gene", "batch")
                for name in vectors_set(daf, axis)
                    verify_vector_metadata(daf, axis, name)
                end
            end
            return nothing
        end
    end

    nested_test("matrices") do
        daf = make_daf()

        nested_test("set") do
            @test has_matrix(daf, "cell", "gene", "UMIs")
            @test !has_matrix(daf, "cell", "gene", "missing")
            @test matrices_set(daf, "cell", "gene") == Set(["UMIs", "sparse_UMIs", "mask", "sparse_mask", "labels"])
            @test matrices_set(daf, "batch", "cell") == Set(["sparse_labels"])
            return nothing
        end

        nested_test("dense") do
            nested_test("int") do
                @test get_matrix(daf, "cell", "gene", "UMIs") == UMIS_BY_DEPTH[1]
                return nothing
            end
            nested_test("bool") do
                @test get_matrix(daf, "cell", "gene", "mask") == MASKS_BY_DEPTH[1]
                return nothing
            end
            nested_test("string") do
                @test Matrix(get_matrix(daf, "cell", "gene", "labels")) == SERVED_DENSE_LABELS
                return nothing
            end
        end

        nested_test("sparse") do
            nested_test("int") do
                @test get_matrix(daf, "cell", "gene", "sparse_UMIs") == UMIS_BY_DEPTH[1]
                return nothing
            end
            nested_test("bool") do
                @test get_matrix(daf, "cell", "gene", "sparse_mask") == MASKS_BY_DEPTH[1]
                return nothing
            end
            nested_test("string") do
                @test Matrix(get_matrix(daf, "batch", "cell", "sparse_labels")) == BATCH_CELL_SPARSE_LABELS
                return nothing
            end
        end

        nested_test("metadata") do
            for (rows_axis, columns_axis) in (("cell", "gene"), ("batch", "cell"))
                for name in matrices_set(daf, rows_axis, columns_axis; relayout = false)
                    verify_matrix_metadata(daf, rows_axis, columns_axis, name)
                end
            end
            return nothing
        end
    end

    return nothing
end

function test_missing_scalar(daf::DafReader, depth::Int; append_only::Bool = false)::Nothing
    if depth > 2
        return nothing
    end

    if daf isa DafWriter
        nested_test("read_only") do
            test_missing_scalar(read_only(daf), depth; append_only)
            return nothing
        end
    end

    nested_test("has_scalar") do
        @test !has_scalar(daf, "depth")
        @test !has_scalar(daf, "version")
    end

    nested_test("scalars_set") do
        @test isempty(scalars_set(daf))
    end

    nested_test("get_scalar") do
        nested_test("()") do
            @test_throws chomp("""
                         missing scalar: depth
                         in the daf data: $(daf.name)
                         """) get_scalar(daf, "depth")
            @test_throws chomp("""
                         missing scalar: version
                         in the daf data: $(daf.name)
                         """) get_scalar(daf, "version")
        end

        nested_test("default") do
            nested_test("missing") do
                @test get_scalar(daf, "depth"; default = nothing) === nothing
                @test get_scalar(daf, "version"; default = nothing) === nothing
            end

            nested_test("scalar") do
                @test get_scalar(daf, "depth"; default = -2) == -2
                @test get_scalar(daf, "version"; default = 0) == 0
            end
        end
    end

    if !(daf isa DafWriter)
        return nothing
    end

    nested_test("delete_scalar!") do
        nested_test("()") do
            @test_throws chomp("""
                         missing scalar: depth
                         in the daf data: $(daf.name)
                         """) delete_scalar!(daf, "depth")
            @test_throws chomp("""
                         missing scalar: version
                         in the daf data: $(daf.name)
                         """) delete_scalar!(daf, "version")
        end

        nested_test("must_exist") do
            nested_test("true") do
                @test_throws chomp("""
                             missing scalar: depth
                             in the daf data: $(daf.name)
                             """) delete_scalar!(daf, "depth"; must_exist = true)
                @test_throws chomp("""
                             missing scalar: version
                             in the daf data: $(daf.name)
                             """) delete_scalar!(daf, "version"; must_exist = true)
            end

            nested_test("false") do
                @test delete_scalar!(daf, "depth"; must_exist = false) === nothing
                @test delete_scalar!(daf, "version"; must_exist = false) === nothing
            end
        end
    end

    nested_test("set_scalar!") do
        @test set_scalar!(daf, "depth", depth + 1) === nothing
        @test set_scalar!(daf, "version", "1.0") === nothing
        empty_cache!(daf)
        nested_test("created") do
            test_existing_scalar(daf, depth + 1; append_only)
            return nothing
        end
    end
end

function test_existing_scalar(daf::DafReader, depth::Int; append_only::Bool = false)::Nothing
    if daf isa DafWriter
        nested_test("read_only") do
            test_existing_scalar(read_only(daf), depth; append_only)
            return nothing
        end
    end

    if depth > 2
        return nothing
    end

    nested_test("has_scalar") do
        @test has_scalar(daf, "depth")
        @test has_scalar(daf, "version")
    end

    nested_test("scalars_set") do
        @test scalars_set(daf) == Set(["depth", "version"])
    end

    nested_test("get_scalar") do
        nested_test("()") do
            @test get_scalar(daf, "depth") == depth
            @test get_scalar(daf, "version") == "1.0"
        end

        nested_test("default") do
            @test get_scalar(daf, "depth"; default = -2) == depth
            @test get_scalar(daf, "version"; default = -2) == "1.0"
        end
    end

    if !(daf isa DafWriter)
        return nothing
    end

    if !append_only
        nested_test("delete_scalar!") do
            nested_test("()") do
                @test delete_scalar!(daf, "depth") === nothing
                @test delete_scalar!(daf, "version") === nothing
                nested_test("deleted") do
                    test_missing_scalar(daf, depth + 1; append_only)
                    return nothing
                end
            end

            nested_test("must_exist") do
                nested_test("true") do
                    @test delete_scalar!(daf, "depth"; must_exist = true) === nothing
                    @test delete_scalar!(daf, "version"; must_exist = true) === nothing
                    nested_test("deleted") do
                        test_missing_scalar(daf, depth + 1; append_only)
                        return nothing
                    end
                end

                nested_test("false") do
                    @test delete_scalar!(daf, "depth"; must_exist = false) === nothing
                    @test delete_scalar!(daf, "version"; must_exist = false) === nothing
                    nested_test("deleted") do
                        test_missing_scalar(daf, depth + 1; append_only)
                        return nothing
                    end
                end
            end
        end
    end

    nested_test("set_scalar!") do
        nested_test("()") do
            @test_throws chomp("""
                         existing scalar: depth
                         in the daf data: $(daf.name)
                         """) set_scalar!(daf, "depth", -1)
            @test_throws chomp("""
                         existing scalar: version
                         in the daf data: $(daf.name)
                         """) set_scalar!(daf, "version", -1)
        end

        nested_test("overwrite") do
            nested_test("false") do
                @test_throws chomp("""
                             existing scalar: depth
                             in the daf data: $(daf.name)
                             """) set_scalar!(daf, "depth", -1; overwrite = false)
                @test_throws chomp("""
                             existing scalar: version
                             in the daf data: $(daf.name)
                             """) set_scalar!(daf, "version", -1; overwrite = false)
            end

            if !append_only
                nested_test("true") do
                    @test set_scalar!(daf, "depth", depth + 1; overwrite = true) === nothing
                    @test set_scalar!(daf, "version", "1.0"; overwrite = true) === nothing
                    nested_test("overwritten") do
                        test_existing_scalar(daf, depth + 1; append_only)
                        return nothing
                    end
                end
            end
        end
    end
end

function test_missing_axis(daf::DafReader, depth::Int; append_only::Bool = false)::Nothing
    if depth > 2
        return nothing
    end

    if daf isa DafWriter
        nested_test("read_only") do
            test_missing_axis(read_only(daf), depth; append_only)
            return nothing
        end
    end

    nested_test("has_axis") do
        @test !has_axis(daf, "gene")
    end

    nested_test("axis_length") do
        @test_throws chomp("""
                     missing axis: gene
                     for: axis_length
                     of the daf data: $(daf.name)
                     """) axis_length(daf, "gene")
    end

    nested_test("is_same_axis") do
        @test_throws chomp("""
                     missing axis: gene
                     for: axis_length
                     of the daf data: $(daf.name)
                     """) is_same_axis(; first_daf = daf, second_daf = daf, first_axis = "gene")
    end

    nested_test("axes_set") do
        @test isempty(axes_set(daf))
    end

    nested_test("vectors_set") do
        @test_throws chomp("""
                     missing axis: gene
                     for: vectors_set
                     of the daf data: $(daf.name)
                     """) vectors_set(daf, "gene")
    end

    nested_test("axis_vector") do
        nested_test("()") do
            @test_throws chomp("""
                         missing axis: gene
                         for: axis_vector
                         of the daf data: $(daf.name)
                         """) axis_vector(daf, "gene")
        end

        nested_test("default") do
            nested_test("undef") do
                @test_throws chomp("""
                             missing axis: gene
                             for: axis_vector
                             of the daf data: $(daf.name)
                             """) axis_vector(daf, "gene"; default = undef)
            end

            nested_test("nothing") do
                @test axis_vector(daf, "gene"; default = nothing) === nothing
            end
        end
    end

    nested_test("axis_dict") do
        @test_throws chomp("""
                     missing axis: gene
                     for: axis_dict
                     of the daf data: $(daf.name)
                     """) axis_dict(daf, "gene")
    end

    if !(daf isa DafWriter)
        return nothing
    end

    nested_test("delete_axis") do
        nested_test("()") do
            @test_throws chomp("""
                         missing axis: gene
                         for: delete_axis!
                         of the daf data: $(daf.name)
                         """) delete_axis!(daf, "gene")
        end

        nested_test("must_exist") do
            nested_test("true") do
                @test_throws chomp("""
                             missing axis: gene
                             for: delete_axis!
                             of the daf data: $(daf.name)
                             """) delete_axis!(daf, "gene"; must_exist = true)
            end

            nested_test("false") do
                @test delete_axis!(daf, "gene"; must_exist = false) === nothing
            end
        end
    end

    nested_test("add_axis") do
        nested_test("unique") do
            @test add_axis!(daf, "gene", GENE_NAMES) === nothing
            @test add_axis!(daf, "cell", CELL_NAMES) === nothing
            @test (axis_version_counter(daf, "gene") == 0) == (depth == 1)
            @test (axis_version_counter(daf, "cell") == 0) == (depth == 1)
            nested_test("created") do
                test_existing_axis(daf, depth + 1; append_only)
                return nothing
            end
        end

        nested_test("abstract") do
            @test add_axis!(daf, "gene", AbstractString[GENE_NAMES...]) === nothing
            @test axis_vector(daf, "gene") == GENE_NAMES
        end

        nested_test("duplicated") do
            @test_throws chomp("""
                         non-unique entries for new axis: gene
                         in the daf data: $(daf.name)
                         """) add_axis!(daf, "gene", ["FOXA1", "BATF3", "CATD2", "BATF3"])
        end
    end
end

function test_existing_axis(daf::DafReader, depth::Int; append_only::Bool = false)::Nothing
    if daf isa DafWriter
        nested_test("read_only") do
            test_existing_axis(read_only(daf), depth; append_only)
            return nothing
        end
    end

    nested_test("has_axis") do
        @test has_axis(daf, "gene")
    end

    nested_test("axis_length") do
        @test axis_length(daf, "gene") == length(GENE_NAMES)
    end

    nested_test("is_same_axis") do
        other_daf = MemoryDaf(; name = "other!")
        add_axis!(other_daf, "gene", GENE_NAMES)
        add_axis!(other_daf, "cell", reverse(CELL_NAMES))
        @test is_same_axis(; first_daf = daf, second_daf = daf, first_axis = "gene")
        @test is_same_axis(; first_daf = daf, second_daf = other_daf, first_axis = "gene")
        @test !is_same_axis(; first_daf = daf, second_daf = other_daf, first_axis = "cell")
        @test !is_same_axis(; first_daf = daf, second_daf = other_daf, first_axis = "gene", second_axis = "cell")
    end

    nested_test("vectors_set") do
        @test isempty(vectors_set(daf, "gene"))
    end

    nested_test("axes_set") do
        @test axes_set(daf) == Set(["gene", "cell"])
    end

    nested_test("axis_vector") do
        @test axis_vector(daf, "gene") == GENE_NAMES
        @test axis_vector(daf, "cell") == CELL_NAMES
    end

    nested_test("axis_entries") do
        @test axis_entries(daf, "gene", 1:length(GENE_NAMES)) == GENE_NAMES
        @test axis_entries(daf, "cell", [0]; allow_empty = true) == [""]
        @test axis_entries(daf, "cell") == axis_vector(daf, "cell")
    end

    nested_test("axis_dict") do
        @test collect(axis_dict(daf, "gene")) == [name => index for (index, name) in enumerate(GENE_NAMES)]
        @test collect(axis_dict(daf, "cell")) == [name => index for (index, name) in enumerate(CELL_NAMES)]

        # The keys of the dictionary are the `String`s of the axis vector.
        nested_test("shared") do
            for axis in ("gene", "cell")
                dict = axis_dict(daf, axis)
                @test keytype(dict) == String
                @test all(key === entry for (key, entry) in zip(keys(dict), axis_vector(daf, axis)))
            end
        end

        # A `NamedArray` over the dictionary looks up a name of any string type.
        nested_test("substring") do
            named_vector = NamedArray(collect(1:length(GENE_NAMES)), (axis_dict(daf, "gene"),), ("gene",))
            @test named_vector[SubString("x" * GENE_NAMES[2], 2)] == 2
        end
    end

    nested_test("axis_indices") do
        nested_test("()") do
            @test axis_indices(daf, "gene", GENE_NAMES) == collect(1:length(GENE_NAMES))
            @test axis_indices(daf, "cell", reverse(CELL_NAMES)) == collect(reverse(1:length(CELL_NAMES)))
        end

        nested_test("empty") do
            @test axis_indices(daf, "cell", [""]; allow_empty = true) == [0]
        end

        nested_test("!empty") do
            @test_throws chomp("""
                               missing entry: 
                               for the axis: cell
                               in the daf data: $(daf.name)
                               """) axis_indices(daf, "cell", [""])
        end

        nested_test("missing") do
            @test axis_indices(daf, "cell", ["NADA"]; allow_missing = true) == [0]
        end

        nested_test("!missing") do
            @test_throws chomp("""
                               missing entry: NADA
                               for the axis: cell
                               in the daf data: $(daf.name)
                               """) axis_indices(daf, "cell", ["NADA"])
        end
    end

    nested_test("name") do
        @test get_vector(daf, "gene", "name") == GENE_NAMES
        @test get_vector(daf, "cell", "name") == CELL_NAMES
        return verify_vector_metadata(daf, "gene", "name")
    end

    nested_test("index") do
        @test get_vector(daf, "gene", "index") == collect(1:length(GENE_NAMES))
        @test get_vector(daf, "cell", "index") == collect(1:length(CELL_NAMES))
        return verify_vector_metadata(daf, "gene", "index")
    end

    if !(daf isa DafWriter)
        return nothing
    end

    if !append_only
        nested_test("delete_axis!") do
            nested_test("()") do
                @test delete_axis!(daf, "gene") === nothing
                @test delete_axis!(daf, "cell") === nothing
                nested_test("deleted") do
                    test_missing_axis(daf, depth + 1; append_only)
                    return nothing
                end
            end

            nested_test("must_exist") do
                nested_test("true") do
                    @test delete_axis!(daf, "gene"; must_exist = true) === nothing
                    @test delete_axis!(daf, "cell"; must_exist = true) === nothing
                    nested_test("deleted") do
                        test_missing_axis(daf, depth + 1; append_only)
                        return nothing
                    end
                end

                nested_test("false") do
                    @test delete_axis!(daf, "gene"; must_exist = false) === nothing
                    @test delete_axis!(daf, "cell"; must_exist = false) === nothing
                    nested_test("deleted") do
                        test_missing_axis(daf, depth + 1; append_only)
                        return nothing
                    end
                end
            end
        end
    end

    nested_test("add_axis!") do
        nested_test("()") do
            @test_throws chomp("""
                         existing axis: gene
                         in the daf data: $(daf.name)
                         """) add_axis!(daf, "gene", ["Foo", "Bar", "Baz"])
        end

        if !append_only
            nested_test("overwrite") do
                add_axis!(daf, "gene", ["Foo", "Bar", "Baz"]; overwrite = true)
                @test axis_vector(daf, "gene") == ["Foo", "Bar", "Baz"]
            end
        end
    end
end

function test_missing_vector_axis(daf::DafReader, depth::Int; append_only::Bool = false)::Nothing
    if depth > 2
        return nothing
    end

    if daf isa DafWriter
        nested_test("read_only") do
            test_missing_vector_axis(read_only(daf), depth; append_only)
            return nothing
        end
    end

    nested_test("has_vector") do
        @test_throws chomp("""
                     missing axis: gene
                     for has_vector: marker
                     of the daf data: $(daf.name)
                     """) has_vector(daf, "gene", "marker")
    end

    nested_test("vectors_set") do
        @test_throws chomp("""
                     missing axis: gene
                     for: vectors_set
                     of the daf data: $(daf.name)
                     """) vectors_set(daf, "gene")
    end

    nested_test("get_vector") do
        @test_throws chomp("""
                     missing axis: gene
                     for the vector: marker
                     of the daf data: $(daf.name)
                     """) get_vector(daf, "gene", "marker")
    end

    if !(daf isa DafWriter)
        return nothing
    end

    nested_test("delete_vector") do
        nested_test("()") do
            @test_throws chomp("""
                         missing axis: gene
                         for the vector: marker
                         of the daf data: $(daf.name)
                         """) delete_vector!(daf, "gene", "marker")
        end

        nested_test("must_exist") do
            nested_test("true") do
                @test_throws chomp("""
                             missing axis: gene
                             for the vector: marker
                             of the daf data: $(daf.name)
                             """) delete_vector!(daf, "gene", "marker"; must_exist = true)
            end

            nested_test("false") do
                @test_throws chomp("""
                             missing axis: gene
                             for the vector: marker
                             of the daf data: $(daf.name)
                             """) delete_vector!(daf, "gene", "marker"; must_exist = false)
            end
        end
    end

    nested_test("set_vector!") do
        nested_test("()") do
            @test_throws chomp("""
                         missing axis: gene
                         for the vector: marker
                         of the daf data: $(daf.name)
                         """) set_vector!(daf, "gene", "marker", MARKER_GENES_BY_DEPTH[depth])
        end

        nested_test("overwrite") do
            nested_test("true") do
                @test_throws chomp("""
                             missing axis: gene
                             for the vector: marker
                             of the daf data: $(daf.name)
                             """) set_vector!(daf, "gene", "marker", MARKER_GENES_BY_DEPTH[depth]; overwrite = false)
            end

            nested_test("false") do
                @test_throws chomp("""
                             missing axis: gene
                             for the vector: marker
                             of the daf data: $(daf.name)
                             """) set_vector!(daf, "gene", "marker", MARKER_GENES_BY_DEPTH[depth]; overwrite = true)
            end
        end
    end
end

function test_missing_vector(daf::DafReader, depth::Int; append_only::Bool = false)::Nothing
    if depth > 2
        return nothing
    end

    if daf isa DafWriter
        nested_test("read_only") do
            test_missing_vector(read_only(daf), depth; append_only)
            return nothing
        end
    end

    nested_test("has_vector") do
        @test !has_vector(daf, "gene", "marker")
    end

    nested_test("vectors_set") do
        @test isempty(vectors_set(daf, "gene"))
    end

    nested_test("get_vector") do
        nested_test("()") do
            @test_throws chomp("""
                         missing vector: marker
                         for the axis: gene
                         in the daf data: $(daf.name)
                         """) get_vector(daf, "gene", "marker")
            @test_throws chomp("""
                         missing vector: marker
                         for the axis: gene
                         in the daf data: $(daf.name)
                         """) vector_metadata(daf, "gene", "marker")
        end

        nested_test("default") do
            nested_test("undef") do
                @test_throws chomp("""
                             missing vector: marker
                             for the axis: gene
                             in the daf data: $(daf.name)
                             """) get_vector(daf, "gene", "marker"; default = undef)
            end

            nested_test("nothing") do
                @test get_vector(daf, "gene", "marker"; default = nothing) === nothing
            end

            nested_test("scalar") do
                @test get_vector(daf, "gene", "marker"; default = 1) == [1, 1, 1, 1]
                @test get_vector(daf, "gene", "marker"; default = 0) == [0, 0, 0, 0]
                @test dimnames(get_vector(daf, "gene", "marker"; default = 1)) == ["gene"]
                @test names(get_vector(daf, "gene", "marker"; default = 0)) == [GENE_NAMES]
            end

            nested_test("vector") do
                @test get_vector(daf, "gene", "marker"; default = [true, true, false, false]) ==
                      [true, true, false, false]
                @test dimnames(get_vector(daf, "gene", "marker"; default = [true, true, false, false])) == ["gene"]
                @test names(get_vector(daf, "gene", "marker"; default = [true, true, false, false])) == [GENE_NAMES]
            end

            nested_test("named") do
                nested_test("()") do
                    @test get_vector(
                        daf,
                        "gene",
                        "marker";
                        default = NamedArray([true, true, false, false]; names = (GENE_NAMES,), dimnames = ("gene",)),
                    ) == [true, true, false, false]
                    @test dimnames(
                        get_vector(
                            daf,
                            "gene",
                            "marker";
                            default = NamedArray(
                                [true, true, false, false];
                                names = (GENE_NAMES,),
                                dimnames = ("gene",),
                            ),
                        ),
                    ) == ["gene"]
                    @test names(
                        get_vector(
                            daf,
                            "gene",
                            "marker";
                            default = NamedArray(
                                [true, true, false, false];
                                names = (GENE_NAMES,),
                                dimnames = ("gene",),
                            ),
                        ),
                    ) == [GENE_NAMES]
                end

                nested_test("!names") do
                    @test_throws chomp("""
                                 entry names of the: default
                                 mismatch the entry names of the axis: gene
                                 in the daf data: $(daf.name)
                                 """) get_vector(
                        daf,
                        "gene",
                        "marker";
                        default = NamedArray(
                            MARKER_GENES_BY_DEPTH[depth];
                            names = (["A", "B", "C", "D"],),
                            dimnames = ("gene",),
                        ),
                    ) === nothing
                end
            end
        end
    end

    if !(daf isa DafWriter)
        return nothing
    end

    nested_test("delete_vector") do
        nested_test("()") do
            @test_throws chomp("""
                         missing vector: marker
                         for the axis: gene
                         in the daf data: $(daf.name)
                         """) delete_vector!(daf, "gene", "marker")
        end

        nested_test("must_exist") do
            nested_test("true") do
                @test_throws chomp("""
                             missing vector: marker
                             for the axis: gene
                             in the daf data: $(daf.name)
                             """) delete_vector!(daf, "gene", "marker"; must_exist = true)
            end

            nested_test("false") do
                @test delete_vector!(daf, "gene", "marker"; must_exist = false) === nothing
                @test delete_vector!(daf, "cell", "type"; must_exist = false) === nothing
            end
        end
    end

    nested_test("set_vector!") do
        nested_test("scalar") do
            @test set_vector!(daf, "gene", "marker", 1.0) === nothing
            @test get_vector(daf, "gene", "marker") == [1.0, 1.0, 1.0, 1.0]
            @test set_vector!(daf, "gene", "noisy", 0.0; eltype = Int32) === nothing
            @test get_vector(daf, "gene", "noisy") == [0.0, 0.0, 0.0, 0.0]
            @test eltype(get_vector(daf, "gene", "noisy")) == Int32
            @test set_vector!(daf, "cell", "type", "TCell") === nothing
            @test get_vector(daf, "cell", "type") == ["TCell", "TCell", "TCell"]
        end

        nested_test("special") do
            add_axis!(daf, "long", string.(collect(1:100)))

            nested_test("bool") do
                vector = fill(false, 100)
                vector[10] = true
                @test set_vector!(daf, "long", "value", SparseVector(vector)) == nothing
                @test get_vector(daf, "long", "value") == vector
            end

            nested_test("string") do
                vector = fill("", 100)
                vector[10] = "value"
                @test set_vector!(daf, "long", "value", vector) == nothing
                @test get_vector(daf, "long", "value") == vector
            end
        end

        nested_test("vector") do
            nested_test("dense") do
                nested_test("exists") do
                    @test set_vector!(daf, "gene", "marker", MARKER_GENES_BY_DEPTH[depth]) === nothing
                    @test set_vector!(daf, "cell", "type", CELL_TYPES_BY_DEPTH[depth]) === nothing
                    test_existing_vector(daf, depth + 1; append_only)
                    return nothing
                end

                nested_test("eltype") do
                    @test set_vector!(daf, "gene", "marker", MARKER_GENES_BY_DEPTH[depth]; eltype = Float32) === nothing
                    @test eltype(get_vector(daf, "gene", "marker")) == Float32
                    return nothing
                end
            end

            nested_test("sparse") do
                nested_test("exists") do
                    @test set_vector!(daf, "gene", "marker", sparse_vector(MARKER_GENES_BY_DEPTH[depth])) === nothing
                    # TODO: When SparseArrays supports strings, test it.
                    @test set_vector!(daf, "cell", "type", CELL_TYPES_BY_DEPTH[depth]) === nothing
                    test_existing_vector(daf, depth + 1; append_only)
                    return nothing
                end

                nested_test("eltype") do
                    @test set_vector!(
                        daf,
                        "gene",
                        "marker",
                        sparse_vector(MARKER_GENES_BY_DEPTH[depth]);
                        eltype = Float32,
                    ) === nothing
                    @test eltype(get_vector(daf, "gene", "marker")) == Float32
                    return nothing
                end
            end

            nested_test("name") do
                @test_throws chomp("""
                             setting the reserved vector: name
                             for the axis: gene
                             in the daf data: $(daf.name)
                             """) set_vector!(daf, "gene", "name", 1)
            end

            nested_test("index") do
                @test_throws chomp("""
                             setting the reserved vector: index
                             for the axis: gene
                             in the daf data: $(daf.name)
                             """) set_vector!(daf, "gene", "index", 1)
            end

            nested_test("!size") do
                @test_throws chomp("""
                             the length: 3
                             of the vector: marker
                             is different from the length: 4
                             of the axis: gene
                             in the daf data: $(daf.name)
                             """) set_vector!(daf, "gene", "marker", [true, true, true])
            end

            nested_test("named") do
                nested_test("()") do
                    @test set_vector!(
                        daf,
                        "gene",
                        "marker",
                        NamedArray(MARKER_GENES_BY_DEPTH[depth]; names = (GENE_NAMES,), dimnames = ("gene",)),
                    ) === nothing
                    @test set_vector!(
                        daf,
                        "cell",
                        "type",
                        NamedArray(CELL_TYPES_BY_DEPTH[depth]; names = (CELL_NAMES,), dimnames = ("cell",)),
                    ) === nothing
                    test_existing_vector(daf, depth + 1; append_only)
                    return nothing
                end

                nested_test("!names") do
                    @test_throws chomp("""
                                 entry names of the: vector
                                 mismatch the entry names of the axis: gene
                                 in the daf data: $(daf.name)
                                 """) set_vector!(
                        daf,
                        "gene",
                        "marker",
                        NamedArray(MARKER_GENES_BY_DEPTH[depth]; names = (["A", "B", "C", "D"],), dimnames = ("gene",)),
                    ) === nothing
                end
            end
        end
    end

    nested_test("empty_vector!") do
        nested_test("failed_fill") do
            @test_throws "fill failed" empty_dense_vector!(daf, "gene", "marker", Bool) do empty_vector
                return error("fill failed")
            end
            @test !has_vector(daf, "gene", "marker")
            @test_throws "fill failed" empty_sparse_vector!(
                daf,
                "gene",
                "marker",
                Bool,
                1,
                Int32,
            ) do empty_nzind, empty_nzval
                return error("fill failed")
            end
            @test !has_vector(daf, "gene", "marker")
            empty_dense_vector!(daf, "gene", "marker", Bool) do empty_vector
                return empty_vector .= MARKER_GENES_BY_DEPTH[depth]
            end
            @test get_vector(daf, "gene", "marker") == MARKER_GENES_BY_DEPTH[depth]
            return nothing
        end

        nested_test("delete_failed") do
            get_empty_dense_vector!(daf, "gene", "marker", Bool)
            try
                delete_failed_vector!(daf, "gene", "marker")
            finally
                end_data_write_lock(daf)
            end
            @test !has_vector(daf, "gene", "marker")
            get_empty_sparse_vector!(daf, "gene", "marker", Bool, 1, Int32)
            try
                delete_failed_vector!(daf, "gene", "marker")
            finally
                end_data_write_lock(daf)
            end
            @test !has_vector(daf, "gene", "marker")
            set_vector!(daf, "gene", "marker", MARKER_GENES_BY_DEPTH[depth])
            @test get_vector(daf, "gene", "marker") == MARKER_GENES_BY_DEPTH[depth]
            return nothing
        end

        nested_test("dense") do
            previous_version_counter = vector_version_counter(daf, "gene", "marker")
            @test empty_dense_vector!(daf, "gene", "marker", Bool) do empty_vector
                empty_vector .= MARKER_GENES_BY_DEPTH[depth]
                return 7
            end == 7
            @test vector_version_counter(daf, "gene", "marker") > previous_version_counter

            previous_version_counter = vector_version_counter(daf, "cell", "type")
            @test set_vector!(daf, "cell", "type", CELL_TYPES_BY_DEPTH[depth]; overwrite = true) === nothing
            @test vector_version_counter(daf, "cell", "type") > previous_version_counter

            test_existing_vector(daf, depth + 1; append_only)
            return nothing
        end

        nested_test("sparse") do
            previous_version_counter = vector_version_counter(daf, "gene", "marker")
            @test empty_sparse_vector!(
                daf,
                "gene",
                "marker",
                Bool,
                sum(MARKER_GENES_BY_DEPTH[depth]),
                Int32,
            ) do empty_nzind, empty_nzval
                sparse = sparse_vector(MARKER_GENES_BY_DEPTH[depth])
                empty_nzind .= sparse.nzind
                empty_nzval .= sparse.nzval
                return 7
            end == 7

            @test vector_version_counter(daf, "gene", "marker") > previous_version_counter

            previous_version_counter = vector_version_counter(daf, "cell", "type")
            @test set_vector!(daf, "cell", "type", CELL_TYPES_BY_DEPTH[depth]; overwrite = true) === nothing
            @test vector_version_counter(daf, "cell", "type") > previous_version_counter

            test_existing_vector(daf, depth + 1; append_only)
            return nothing
        end
    end
end

function test_existing_vector(daf::DafReader, depth::Int; append_only::Bool = false)::Nothing
    if depth > 2
        return nothing
    end

    if daf isa DafWriter
        nested_test("read_only") do
            test_existing_vector(read_only(daf), depth; append_only)
            return nothing
        end
    end

    nested_test("has_vector") do
        @test has_vector(daf, "gene", "marker")
    end

    nested_test("vectors_set") do
        @test vectors_set(daf, "gene") == Set(["marker"])
    end

    nested_test("get_vector") do
        nested_test("()") do
            @test get_vector(daf, "gene", "marker") == MARKER_GENES_BY_DEPTH[depth - 1]
            @test dimnames(get_vector(daf, "gene", "marker")) == ["gene"]
            @test names(get_vector(daf, "gene", "marker")) == [GENE_NAMES]
            @test get_vector(daf, "cell", "type") == CELL_TYPES_BY_DEPTH[depth - 1]
            @test dimnames(get_vector(daf, "cell", "type")) == ["cell"]
            @test names(get_vector(daf, "cell", "type")) == [CELL_NAMES]
            verify_vector_metadata(daf, "gene", "marker")
            return verify_vector_metadata(daf, "cell", "type")
        end

        nested_test("default") do
            nested_test("()") do
                @test get_vector(daf, "gene", "marker"; default = [false, false, false, false]) ==
                      MARKER_GENES_BY_DEPTH[depth - 1]
                @test dimnames(get_vector(daf, "gene", "marker"; default = [false, false, false, false])) == ["gene"]
                @test names(get_vector(daf, "gene", "marker"; default = [false, false, false, false])) == [GENE_NAMES]
            end

            nested_test("!size") do
                @test_throws chomp("""
                             the length: 3
                             of the default for the vector: marker
                             is different from the length: 4
                             of the axis: gene
                             in the daf data: $(daf.name)
                             """) get_vector(daf, "gene", "marker"; default = [false, false, false])
            end
        end
    end

    if !(daf isa DafWriter)
        return nothing
    end

    if !append_only
        nested_test("delete_vector!") do
            nested_test("()") do
                @test delete_vector!(daf, "gene", "marker") === nothing
                @test delete_vector!(daf, "cell", "type") === nothing
                nested_test("deleted") do
                    test_missing_vector(daf, depth + 1; append_only)
                    return nothing
                end
            end

            nested_test("must_exist") do
                nested_test("true") do
                    @test delete_vector!(daf, "gene", "marker"; must_exist = true) === nothing
                    @test delete_vector!(daf, "cell", "type"; must_exist = true) === nothing
                    nested_test("deleted") do
                        test_missing_vector(daf, depth + 1; append_only)
                        return nothing
                    end
                end

                nested_test("false") do
                    @test delete_vector!(daf, "gene", "marker"; must_exist = false) === nothing
                    @test delete_vector!(daf, "cell", "type"; must_exist = false) === nothing
                    nested_test("deleted") do
                        test_missing_vector(daf, depth + 1; append_only)
                        return nothing
                    end
                end
            end
        end

        nested_test("delete_axis!") do
            @test delete_axis!(daf, "gene") === nothing
            test_missing_vector_axis(daf, depth + 1; append_only)
            return nothing
        end
    end

    nested_test("set_vector!") do
        nested_test("()") do
            @test_throws chomp("""
                         existing vector: marker
                         for the axis: gene
                         in the daf data: $(daf.name)
                         """) set_vector!(daf, "gene", "marker", MARKER_GENES_BY_DEPTH[depth])
        end

        nested_test("overwrite") do
            nested_test("false") do
                @test_throws chomp("""
                             existing vector: marker
                             for the axis: gene
                             in the daf data: $(daf.name)
                             """) set_vector!(daf, "gene", "marker", MARKER_GENES_BY_DEPTH[depth]; overwrite = false)
            end

            if !append_only
                nested_test("true") do
                    @test set_vector!(daf, "gene", "marker", MARKER_GENES_BY_DEPTH[depth]; overwrite = true) === nothing
                    @test set_vector!(daf, "cell", "type", CELL_TYPES_BY_DEPTH[depth]; overwrite = true) === nothing
                    nested_test("overwritten") do
                        test_existing_vector(daf, depth + 1; append_only)
                        return nothing
                    end
                end
            end
        end
    end

    nested_test("empty_vector!") do
        nested_test("dense") do
            nested_test("()") do
                @test_throws chomp("""
                             existing vector: marker
                             for the axis: gene
                             in the daf data: $(daf.name)
                             """) empty_dense_vector!(daf, "gene", "marker", Bool) do empty_vector
                    @assert false
                end
                return nothing
            end

            nested_test("overwrite") do
                nested_test("false") do
                    @test_throws chomp("""
                                 existing vector: marker
                                 for the axis: gene
                                 in the daf data: $(daf.name)
                                 """) empty_dense_vector!(
                        daf,
                        "gene",
                        "marker",
                        Bool;
                        overwrite = false,
                    ) do empty_vector
                        @assert false
                    end
                    return nothing
                end

                if !append_only
                    nested_test("true") do
                        @test empty_dense_vector!(daf, "gene", "marker", Bool; overwrite = true) do empty_vector
                            empty_vector .= MARKER_GENES_BY_DEPTH[depth]
                            return 7
                        end == 7
                        @test set_vector!(daf, "cell", "type", CELL_TYPES_BY_DEPTH[depth]; overwrite = true) === nothing

                        nested_test("overwritten") do
                            test_existing_vector(daf, depth + 1; append_only)
                            return nothing
                        end
                    end
                end
            end
        end

        nested_test("sparse") do
            nested_test("()") do
                @test_throws chomp("""
                             existing vector: marker
                             for the axis: gene
                             in the daf data: $(daf.name)
                             """) empty_sparse_vector!(
                    daf,
                    "gene",
                    "marker",
                    Bool,
                    sum(MARKER_GENES_BY_DEPTH[depth]),
                    Int16,
                ) do empty_nzind, empty_nzval
                    @assert false
                end
                return nothing
            end

            nested_test("overwrite") do
                nested_test("false") do
                    @test_throws chomp("""
                                 existing vector: marker
                                 for the axis: gene
                                 in the daf data: $(daf.name)
                                 """) empty_sparse_vector!(
                        daf,
                        "gene",
                        "marker",
                        Bool,
                        sum(MARKER_GENES_BY_DEPTH[depth]),
                        Int16;
                        overwrite = false,
                    ) do empty_nzind, empty_nzval
                        @assert false
                    end
                end

                if !append_only
                    nested_test("true") do
                        @test empty_sparse_vector!(
                            daf,
                            "gene",
                            "marker",
                            Bool,
                            sum(MARKER_GENES_BY_DEPTH[depth]),
                            Int16;
                            overwrite = true,
                        ) do empty_nzind, empty_nzval
                            sparse = sparse_vector(MARKER_GENES_BY_DEPTH[depth])
                            empty_nzind .= sparse.nzind
                            empty_nzval .= sparse.nzval
                            return 7
                        end == 7
                        @test set_vector!(daf, "cell", "type", CELL_TYPES_BY_DEPTH[depth]; overwrite = true) === nothing
                        test_existing_vector(daf, depth + 1; append_only)
                        return nothing
                    end
                end
            end
        end
    end
end

function test_missing_matrix_axis(daf::DafReader, depth::Int; append_only::Bool = false)::Nothing
    if depth > 2
        return nothing
    end

    if daf isa DafWriter
        nested_test("read_only") do
            test_missing_matrix_axis(read_only(daf), depth; append_only)
            return nothing
        end
    end

    nested_test("has_matrix") do
        @test_throws chomp("""
                     missing axis: cell
                     for the rows of the matrix: UMIs
                     of the daf data: $(daf.name)
                     """) has_matrix(daf, "cell", "gene", "UMIs")

        if daf isa DafWriter
            @test add_axis!(daf, "cell", CELL_NAMES) === nothing
            @test_throws chomp("""
                         missing axis: gene
                         for the columns of the matrix: UMIs
                         of the daf data: $(daf.name)
                         """) has_matrix(daf, "cell", "gene", "UMIs")
        end
    end

    nested_test("matrices_set") do
        @test_throws chomp("""
                     missing axis: cell
                     for the rows of: matrices_set
                     of the daf data: $(daf.name)
                     """) matrices_set(daf, "cell", "gene")

        if daf isa DafWriter
            @test add_axis!(daf, "cell", CELL_NAMES) === nothing
            @test_throws chomp("""
                         missing axis: gene
                         for the columns of: matrices_set
                         of the daf data: $(daf.name)
                         """) matrices_set(daf, "cell", "gene")
        end
    end

    nested_test("get_matrix") do
        @test_throws chomp("""
                     missing axis: cell
                     for the rows of the matrix: UMIs
                     of the daf data: $(daf.name)
                     """) get_matrix(daf, "cell", "gene", "UMIs")

        if daf isa DafWriter
            @test add_axis!(daf, "cell", CELL_NAMES) === nothing
            @test_throws chomp("""
                         missing axis: gene
                         for the columns of the matrix: UMIs
                         of the daf data: $(daf.name)
                         """) get_matrix(daf, "cell", "gene", "UMIs")
        end
    end

    if !(daf isa DafWriter)
        return nothing
    end

    nested_test("delete_matrix") do
        nested_test("()") do
            @test_throws chomp("""
                         missing axis: cell
                         for the rows of the matrix: UMIs
                         of the daf data: $(daf.name)
                         """) delete_matrix!(daf, "cell", "gene", "UMIs")
            @test add_axis!(daf, "cell", CELL_NAMES) === nothing
            @test_throws chomp("""
                         missing axis: gene
                         for the columns of the matrix: UMIs
                         of the daf data: $(daf.name)
                         """) delete_matrix!(daf, "cell", "gene", "UMIs")
        end

        nested_test("must_exist") do
            nested_test("true") do
                @test_throws chomp("""
                             missing axis: cell
                             for the rows of the matrix: UMIs
                             of the daf data: $(daf.name)
                             """) delete_matrix!(daf, "cell", "gene", "UMIs"; must_exist = true)
                @test add_axis!(daf, "cell", CELL_NAMES) === nothing
                @test_throws chomp("""
                             missing axis: gene
                             for the columns of the matrix: UMIs
                             of the daf data: $(daf.name)
                             """) delete_matrix!(daf, "cell", "gene", "UMIs"; must_exist = true)
            end

            nested_test("false") do
                @test_throws chomp("""
                             missing axis: cell
                             for the rows of the matrix: UMIs
                             of the daf data: $(daf.name)
                             """) delete_matrix!(daf, "cell", "gene", "UMIs"; must_exist = false)
                @test add_axis!(daf, "cell", CELL_NAMES) === nothing
                @test_throws chomp("""
                             missing axis: gene
                             for the columns of the matrix: UMIs
                             of the daf data: $(daf.name)
                             """) delete_matrix!(daf, "cell", "gene", "UMIs"; must_exist = false)
            end
        end
    end

    nested_test("set_matrix!") do
        nested_test("()") do
            @test_throws chomp("""
                         missing axis: cell
                         for the rows of the matrix: UMIs
                         of the daf data: $(daf.name)
                         """) set_matrix!(daf, "cell", "gene", "UMIs", UMIS_BY_DEPTH[depth])
            @test add_axis!(daf, "cell", CELL_NAMES) === nothing
            @test_throws chomp("""
                         missing axis: gene
                         for the columns of the matrix: UMIs
                         of the daf data: $(daf.name)
                         """) set_matrix!(daf, "cell", "gene", "UMIs", UMIS_BY_DEPTH[depth])
        end

        nested_test("overwrite") do
            nested_test("false") do
                @test_throws chomp("""
                             missing axis: cell
                             for the rows of the matrix: UMIs
                             of the daf data: $(daf.name)
                             """) set_matrix!(daf, "cell", "gene", "UMIs", UMIS_BY_DEPTH[depth]; overwrite = false)
                @test add_axis!(daf, "cell", CELL_NAMES) === nothing
                @test_throws chomp("""
                             missing axis: gene
                             for the columns of the matrix: UMIs
                             of the daf data: $(daf.name)
                             """) set_matrix!(daf, "cell", "gene", "UMIs", UMIS_BY_DEPTH[depth]; overwrite = false)
            end

            nested_test("true") do
                @test_throws chomp("""
                             missing axis: cell
                             for the rows of the matrix: UMIs
                             of the daf data: $(daf.name)
                             """) set_matrix!(daf, "cell", "gene", "UMIs", UMIS_BY_DEPTH[depth]; overwrite = true)
                @test add_axis!(daf, "cell", CELL_NAMES) === nothing
                @test_throws chomp("""
                             missing axis: gene
                             for the columns of the matrix: UMIs
                             of the daf data: $(daf.name)
                             """) set_matrix!(daf, "cell", "gene", "UMIs", UMIS_BY_DEPTH[depth]; overwrite = true)
            end
        end
    end
end

function test_missing_matrix(daf::DafReader, depth::Int; append_only::Bool = false)::Nothing
    if depth > 2
        return nothing
    end

    if daf isa DafWriter
        nested_test("read_only") do
            test_missing_matrix(read_only(daf), depth; append_only)
            return nothing
        end
    end

    nested_test("has_matrix") do
        @test !has_matrix(daf, "cell", "gene", "UMIs"; relayout = false)
    end

    nested_test("matrices_set") do
        @test isempty(matrices_set(daf, "cell", "gene"; relayout = false))
    end

    nested_test("get_matrix") do
        nested_test("relayout") do
            nested_test("default") do
                @test_throws chomp("""
                             missing matrix: UMIs
                             for the rows axis: cell
                             and the columns axis: gene
                             (and the other way around)
                             in the daf data: $(daf.name)
                             """) get_matrix(daf, "cell", "gene", "UMIs")
            end

            nested_test("true") do
                @test_throws chomp("""
                             missing matrix: UMIs
                             for the rows axis: cell
                             and the columns axis: gene
                             (and the other way around)
                             in the daf data: $(daf.name)
                             """) get_matrix(daf, "cell", "gene", "UMIs"; relayout = true)
            end

            nested_test("false") do
                @test_throws chomp("""
                             missing matrix: UMIs
                             for the rows axis: cell
                             and the columns axis: gene
                             in the daf data: $(daf.name)
                             """) get_matrix(daf, "cell", "gene", "UMIs"; relayout = false)
                @test_throws chomp("""
                             missing matrix: UMIs
                             for the rows axis: cell
                             and the columns axis: gene
                             in the daf data: $(daf.name)
                             """) matrix_metadata(daf, "cell", "gene", "UMIs")
            end

            if daf isa DafWriter
                nested_test("square") do
                    set_matrix!(daf, "cell", "cell", "outgoing_edges", [0 1 2; 1 0 2; 1 2 0])
                    @test_throws chomp("""
                                 can't relayout square matrix: outgoing_edges
                                 of the axis: cell
                                 due to daf representation limitations
                                 in the daf data: $(daf.name)
                                 """) relayout_matrix!(daf, "cell", "cell", "outgoing_edges")
                end
            end
        end

        nested_test("default") do
            nested_test("missing") do
                @test get_matrix(daf, "cell", "gene", "UMIs"; default = nothing) === nothing
            end

            nested_test("scalar") do
                @test get_matrix(daf, "cell", "gene", "UMIs"; default = 1.0) ==
                      [1.0 1.0 1.0 1.0; 1.0 1.0 1.0 1.0; 1.0 1.0 1.0 1.0]
                @test get_matrix(daf, "cell", "gene", "UMIs"; default = 0.0) ==
                      [0.0 0.0 0.0 0.0; 0.0 0.0 0.0 0.0; 0.0 0.0 0.0 0.0]
                @test dimnames(get_matrix(daf, "cell", "gene", "UMIs"; default = 1.0)) == ["cell", "gene"]
                @test names(get_matrix(daf, "cell", "gene", "UMIs"; default = 0.0)) == [CELL_NAMES, GENE_NAMES]
            end

            nested_test("string") do
                @test get_matrix(daf, "cell", "gene", "UMIs"; default = "X") ==
                      ["X" "X" "X" "X"; "X" "X" "X" "X"; "X" "X" "X" "X"]
                @test get_matrix(daf, "cell", "gene", "UMIs"; default = "Y") ==
                      ["Y" "Y" "Y" "Y"; "Y" "Y" "Y" "Y"; "Y" "Y" "Y" "Y"]
                @test dimnames(get_matrix(daf, "cell", "gene", "UMIs"; default = "X")) == ["cell", "gene"]
                @test names(get_matrix(daf, "cell", "gene", "UMIs"; default = "Y")) == [CELL_NAMES, GENE_NAMES]
            end

            nested_test("matrix") do
                nested_test("()") do
                    @test get_matrix(
                        daf,
                        "cell",
                        "gene",
                        "UMIs";
                        default = [0 1 2 3; 1 2 3 4; 2 3 4 5],
                        relayout = false,
                    ) == [0 1 2 3; 1 2 3 4; 2 3 4 5]
                    @test dimnames(get_matrix(daf, "cell", "gene", "UMIs"; default = [0 1 2 3; 1 2 3 4; 2 3 4 5])) ==
                          ["cell", "gene"]
                    @test names(get_matrix(daf, "cell", "gene", "UMIs"; default = [0 1 2 3; 1 2 3 4; 2 3 4 5])) ==
                          [CELL_NAMES, GENE_NAMES]
                end

                nested_test("transpose") do
                    @test_throws "type not in column-major layout: 3 x 4 x Int64 in Rows (Transpose, Dense)" get_matrix(
                        daf,
                        "cell",
                        "gene",
                        "UMIs";
                        default = transpose([0 1 2; 1 2 3; 2 3 4; 4 5 6]),
                    )
                end

                nested_test("!rows") do
                    @test_throws chomp("""
                                 the length: 2
                                 of the rows of the default for the matrix: UMIs
                                 is different from the length: 3
                                 of the axis: cell
                                 in the daf data: $(daf.name)
                                 """) get_matrix(daf, "cell", "gene", "UMIs"; default = [1 2 3 4; 2 3 4 5])
                end

                nested_test("!columns") do
                    @test_throws chomp("""
                                 the length: 2
                                 of the columns of the default for the matrix: UMIs
                                 is different from the length: 4
                                 of the axis: gene
                                 in the daf data: $(daf.name)
                                 """) get_matrix(daf, "cell", "gene", "UMIs"; default = [1 2; 2 3; 3 4])
                end
            end

            nested_test("named") do
                nested_test("()") do
                    @test get_matrix(
                        daf,
                        "cell",
                        "gene",
                        "UMIs";
                        default = NamedArray(
                            [0 1 2 3; 1 2 3 4; 2 3 4 5];
                            names = (CELL_NAMES, GENE_NAMES),
                            dimnames = ("cell", "gene"),
                        ),
                    ) == [0 1 2 3; 1 2 3 4; 2 3 4 5]
                    @test dimnames(
                        get_matrix(
                            daf,
                            "cell",
                            "gene",
                            "UMIs";
                            default = NamedArray(
                                [0 1 2 3; 1 2 3 4; 2 3 4 5];
                                names = (CELL_NAMES, GENE_NAMES),
                                dimnames = ("cell", "gene"),
                            ),
                        ),
                    ) == ["cell", "gene"]
                    @test names(
                        get_matrix(
                            daf,
                            "cell",
                            "gene",
                            "UMIs";
                            default = NamedArray(
                                [0 1 2 3; 1 2 3 4; 2 3 4 5];
                                names = (CELL_NAMES, GENE_NAMES),
                                dimnames = ("cell", "gene"),
                            ),
                        ),
                    ) == [CELL_NAMES, GENE_NAMES]
                end

                nested_test("!rows") do
                    nested_test("name") do
                        @test_throws chomp("""
                                     row names of the: default
                                     mismatch the entry names of the axis: cell
                                     in the daf data: $(daf.name)
                                     """) get_matrix(
                            daf,
                            "cell",
                            "gene",
                            "UMIs";
                            default = NamedArray(
                                [0 1 2 3; 1 2 3 4; 2 3 4 5];
                                names = (["A", "B", "C"], GENE_NAMES),
                                dimnames = ("cell", "gene"),
                            ),
                        )
                    end
                end

                nested_test("!columns") do
                    nested_test("name") do
                        @test_throws chomp("""
                                     column names of the: default
                                     mismatch the entry names of the axis: gene
                                     in the daf data: $(daf.name)
                                     """) get_matrix(
                            daf,
                            "cell",
                            "gene",
                            "UMIs";
                            default = NamedArray(
                                [0 1 2 3; 1 2 3 4; 2 3 4 5];
                                names = (CELL_NAMES, ["A", "B", "C", "D"]),
                                dimnames = ("cell", "gene"),
                            ),
                        )
                    end
                end
            end
        end
    end

    if !(daf isa DafWriter)
        return nothing
    end

    nested_test("delete_matrix") do
        nested_test("relayout") do
            nested_test("default") do
                @test_throws chomp("""
                             missing matrix: UMIs
                             for the rows axis: cell
                             and the columns axis: gene
                             (and the other way around)
                             in the daf data: $(daf.name)
                             """) delete_matrix!(daf, "cell", "gene", "UMIs")
            end

            nested_test("true") do
                @test_throws chomp("""
                             missing matrix: UMIs
                             for the rows axis: cell
                             and the columns axis: gene
                             (and the other way around)
                             in the daf data: $(daf.name)
                             """) delete_matrix!(daf, "cell", "gene", "UMIs"; relayout = true)
            end

            nested_test("false") do
                @test_throws chomp("""
                             missing matrix: UMIs
                             for the rows axis: cell
                             and the columns axis: gene
                             in the daf data: $(daf.name)
                             """) delete_matrix!(daf, "cell", "gene", "UMIs"; relayout = false)
            end
        end

        nested_test("must_exist") do
            nested_test("true") do
                nested_test("relayout") do
                    nested_test("default") do
                        @test_throws chomp("""
                                     missing matrix: UMIs
                                     for the rows axis: cell
                                     and the columns axis: gene
                                     (and the other way around)
                                     in the daf data: $(daf.name)
                                     """) delete_matrix!(daf, "cell", "gene", "UMIs"; must_exist = true)
                    end

                    nested_test("true") do
                        @test_throws chomp("""
                                     missing matrix: UMIs
                                     for the rows axis: cell
                                     and the columns axis: gene
                                     (and the other way around)
                                     in the daf data: $(daf.name)
                                     """) delete_matrix!(
                            daf,
                            "cell",
                            "gene",
                            "UMIs";
                            must_exist = true,
                            relayout = true,
                        )
                    end

                    nested_test("false") do
                        @test_throws chomp("""
                                     missing matrix: UMIs
                                     for the rows axis: cell
                                     and the columns axis: gene
                                     in the daf data: $(daf.name)
                                     """) delete_matrix!(
                            daf,
                            "cell",
                            "gene",
                            "UMIs";
                            must_exist = true,
                            relayout = false,
                        )
                    end
                end
            end

            nested_test("false") do
                @test delete_matrix!(daf, "cell", "gene", "UMIs"; must_exist = false) === nothing
            end
        end
    end

    nested_test("set_matrix!") do
        nested_test("scalar") do
            @test set_matrix!(daf, "cell", "gene", "UMIs", 1.0; relayout = false) === nothing
            @test get_matrix(daf, "cell", "gene", "UMIs"; relayout = false) ==
                  [1.0 1.0 1.0 1.0; 1.0 1.0 1.0 1.0; 1.0 1.0 1.0 1.0]
            @test set_matrix!(daf, "cell", "gene", "LogUMIs", 0.0; relayout = false, eltype = Int32) === nothing
            @test get_matrix(daf, "cell", "gene", "LogUMIs"; relayout = false) == [0 0 0 0; 0 0 0 0; 0 0 0 0]
            @test eltype(get_matrix(daf, "cell", "gene", "LogUMIs"; relayout = false)) == Int32
        end

        nested_test("scalar_relayout") do
            @test set_matrix!(daf, "cell", "gene", "UMIs", 1.0) === nothing
            @test get_matrix(daf, "gene", "cell", "UMIs"; relayout = false) ==
                  [1.0 1.0 1.0; 1.0 1.0 1.0; 1.0 1.0 1.0; 1.0 1.0 1.0]
            @test set_matrix!(daf, "cell", "gene", "LogUMIs", "X") === nothing
            @test get_matrix(daf, "gene", "cell", "LogUMIs"; relayout = false) ==
                  ["X" "X" "X"; "X" "X" "X"; "X" "X" "X"; "X" "X" "X"]
        end

        nested_test("string") do
            @test set_matrix!(daf, "cell", "gene", "UMIs", "X"; relayout = false) === nothing
            @test get_matrix(daf, "cell", "gene", "UMIs"; relayout = false) ==
                  ["X" "X" "X" "X"; "X" "X" "X" "X"; "X" "X" "X" "X"]
            @test set_matrix!(daf, "cell", "gene", "LogUMIs", "Y"; relayout = false, eltype = Int32) === nothing
            @test get_matrix(daf, "cell", "gene", "LogUMIs"; relayout = false) ==
                  ["Y" "Y" "Y" "Y"; "Y" "Y" "Y" "Y"; "Y" "Y" "Y" "Y"]
            @test eltype(get_matrix(daf, "cell", "gene", "LogUMIs"; relayout = false)) <: AbstractString
        end

        nested_test("special") do
            add_axis!(daf, "long", string.(collect(1:200)))

            nested_test("bool") do
                matrix = rand(1:100, 200, 4) .< 10
                @test set_matrix!(daf, "long", "gene", "mask", sparse_matrix_csc(matrix)) === nothing
                @test get_matrix(daf, "long", "gene", "mask") == matrix
                @test get_matrix(daf, "gene", "long", "mask") == permutedims(matrix)
                @test issparse(get_matrix(daf, "gene", "long", "mask"))
            end

            nested_test("string") do
                matrix = rand(1:100, 200, 4)
                matrix = map(x -> x < 10 ? string(x) : "", matrix)
                @test set_matrix!(daf, "long", "gene", "value", matrix) === nothing
                @test get_matrix(daf, "long", "gene", "value") == matrix
                @test get_matrix(daf, "gene", "long", "value") == permutedims(matrix)
            end
        end

        nested_test("matrix") do
            nested_test("relayout") do
                nested_test("dense") do
                    nested_test("exists") do
                        @test set_matrix!(daf, "cell", "gene", "UMIs", UMIS_BY_DEPTH[depth]) === nothing
                        test_existing_relayout_matrix(daf, depth + 1; append_only)
                        return nothing
                    end

                    nested_test("eltype") do
                        @test set_matrix!(daf, "cell", "gene", "UMIs", UMIS_BY_DEPTH[depth]; eltype = UInt32) ===
                              nothing
                        @test eltype(get_matrix(daf, "cell", "gene", "UMIs")) == UInt32
                    end

                    nested_test("string") do
                        @test set_matrix!(daf, "cell", "gene", "UMIs", string.(UMIS_BY_DEPTH[depth])) === nothing
                        @test eltype(get_matrix(daf, "cell", "gene", "UMIs")) <: AbstractString
                    end
                end

                nested_test("sparse") do
                    nested_test("exists") do
                        @test set_matrix!(daf, "cell", "gene", "UMIs", sparse_matrix_csc(UMIS_BY_DEPTH[depth])) ==
                              nothing
                        test_existing_relayout_matrix(daf, depth + 1; append_only)
                        return nothing
                    end

                    nested_test("eltype") do
                        @test set_matrix!(
                            daf,
                            "cell",
                            "gene",
                            "UMIs",
                            sparse_matrix_csc(UMIS_BY_DEPTH[depth]);
                            eltype = UInt32,
                        ) === nothing
                        @test eltype(get_matrix(daf, "cell", "gene", "UMIs")) == UInt32
                    end
                end

                nested_test("true") do
                    nested_test("exists") do
                        @test set_matrix!(daf, "cell", "gene", "UMIs", UMIS_BY_DEPTH[depth]; relayout = true) ===
                              nothing
                        test_existing_relayout_matrix(daf, depth + 1; append_only)
                        return nothing
                    end

                    nested_test("eltype") do
                        @test set_matrix!(
                            daf,
                            "cell",
                            "gene",
                            "UMIs",
                            UMIS_BY_DEPTH[depth];
                            relayout = true,
                            eltype = Float32,
                        ) === nothing
                        @test eltype(get_matrix(daf, "cell", "gene", "UMIs")) == Float32
                    end
                end

                nested_test("false") do
                    @test set_matrix!(daf, "cell", "gene", "UMIs", UMIS_BY_DEPTH[depth]; relayout = false) === nothing

                    nested_test("exists") do
                        test_existing_matrix(daf, depth + 1; append_only)
                        return nothing
                    end

                    nested_test("relayout") do
                        @test relayout_matrix!(daf, "cell", "gene", "UMIs") === nothing
                        test_existing_relayout_matrix(daf, depth + 1; append_only)
                        return nothing
                    end
                end
            end

            nested_test("transpose") do
                @test_throws chomp("""
                             type not in column-major layout: 3 x 4 x Int64 in Rows (Transpose, Dense)
                             """) set_matrix!(daf, "cell", "gene", "UMIs", transpose([0 1 2; 1 2 3; 2 3 4; 4 5 6]))
            end

            nested_test("!rows") do
                @test_throws chomp("""
                             the length: 2
                             of the rows of the matrix: UMIs
                             is different from the length: 3
                             of the axis: cell
                             in the daf data: $(daf.name)
                             """) set_matrix!(daf, "cell", "gene", "UMIs", [1 2 3 4; 2 3 4 5])
            end

            nested_test("!columns") do
                @test_throws chomp("""
                             the length: 2
                             of the columns of the matrix: UMIs
                             is different from the length: 4
                             of the axis: gene
                             in the daf data: $(daf.name)
                             """) set_matrix!(daf, "cell", "gene", "UMIs", [1 2; 2 3; 3 4])
            end
        end

        nested_test("named") do
            nested_test("relayout") do
                nested_test("default") do
                    @test set_matrix!(
                        daf,
                        "cell",
                        "gene",
                        "UMIs",
                        NamedArray(UMIS_BY_DEPTH[depth]; names = (CELL_NAMES, GENE_NAMES), dimnames = ("cell", "gene")),
                    ) === nothing
                    test_existing_relayout_matrix(daf, depth + 1; append_only)
                    return nothing
                end

                nested_test("true") do
                    @test set_matrix!(
                        daf,
                        "cell",
                        "gene",
                        "UMIs",
                        NamedArray(UMIS_BY_DEPTH[depth]; names = (CELL_NAMES, GENE_NAMES), dimnames = ("cell", "gene"));
                        relayout = true,
                    ) === nothing
                    test_existing_relayout_matrix(daf, depth + 1; append_only)
                    return nothing
                end

                nested_test("false") do
                    previous_version_counter = matrix_version_counter(daf, "gene", "cell", "UMIs")
                    @test set_matrix!(
                        daf,
                        "cell",
                        "gene",
                        "UMIs",
                        NamedArray(UMIS_BY_DEPTH[depth]; names = (CELL_NAMES, GENE_NAMES), dimnames = ("cell", "gene"));
                        relayout = false,
                    ) === nothing
                    @test matrix_version_counter(daf, "cell", "gene", "UMIs") > previous_version_counter

                    nested_test("exists") do
                        test_existing_matrix(daf, depth + 1; append_only)
                        return nothing
                    end

                    nested_test("relayout") do
                        @test relayout_matrix!(daf, "cell", "gene", "UMIs") === nothing
                        test_existing_relayout_matrix(daf, depth + 1; append_only)
                        return nothing
                    end
                end
            end

            nested_test("!rows") do
                nested_test("name") do
                    @test_throws chomp("""
                                 row names of the: matrix
                                 mismatch the entry names of the axis: cell
                                 in the daf data: $(daf.name)
                                 """) set_matrix!(
                        daf,
                        "cell",
                        "gene",
                        "UMIs",
                        NamedArray(
                            UMIS_BY_DEPTH[depth];
                            names = (["A", "B", "C"], GENE_NAMES),
                            dimnames = ("cell", "gene"),
                        ),
                    )
                end
            end

            nested_test("!columns") do
                nested_test("name") do
                    @test_throws chomp("""
                                 column names of the: matrix
                                 mismatch the entry names of the axis: gene
                                 in the daf data: $(daf.name)
                                 """) set_matrix!(
                        daf,
                        "cell",
                        "gene",
                        "UMIs",
                        NamedArray(
                            UMIS_BY_DEPTH[depth];
                            names = (CELL_NAMES, ["A", "B", "C", "D"]),
                            dimnames = ("cell", "gene"),
                        ),
                    )
                end
            end
        end
    end

    nested_test("empty_matrix!") do
        nested_test("failed_fill") do
            @test_throws "fill failed" empty_dense_matrix!(daf, "cell", "gene", "UMIs", Int16) do empty_matrix
                return error("fill failed")
            end
            @test !has_matrix(daf, "cell", "gene", "UMIs")
            @test_throws "fill failed" empty_sparse_matrix!(
                daf,
                "cell",
                "gene",
                "UMIs",
                Int16,
                1,
                Int16,
            ) do empty_colptr, empty_rowval, empty_nzval
                return error("fill failed")
            end
            @test !has_matrix(daf, "cell", "gene", "UMIs")
            empty_dense_matrix!(daf, "cell", "gene", "UMIs", Int16) do empty_matrix
                return empty_matrix .= UMIS_BY_DEPTH[depth]
            end
            @test get_matrix(daf, "cell", "gene", "UMIs") == UMIS_BY_DEPTH[depth]
            return nothing
        end

        nested_test("delete_failed") do
            get_empty_dense_matrix!(daf, "cell", "gene", "UMIs", Int16)
            try
                delete_failed_matrix!(daf, "cell", "gene", "UMIs")
            finally
                end_data_write_lock(daf)
            end
            @test !has_matrix(daf, "cell", "gene", "UMIs")
            get_empty_sparse_matrix!(daf, "cell", "gene", "UMIs", Int16, 1, Int16)
            try
                delete_failed_matrix!(daf, "cell", "gene", "UMIs")
            finally
                end_data_write_lock(daf)
            end
            @test !has_matrix(daf, "cell", "gene", "UMIs")
            set_matrix!(daf, "cell", "gene", "UMIs", UMIS_BY_DEPTH[depth])
            @test get_matrix(daf, "cell", "gene", "UMIs") == UMIS_BY_DEPTH[depth]
            return nothing
        end

        nested_test("dense") do
            # These say what `relayout_matrix!` does, so the write has to leave the other layout for it to store.
            previous_version_counter = matrix_version_counter(daf, "cell", "gene", "UMIs")
            @test empty_dense_matrix!(daf, "cell", "gene", "UMIs", Int16; relayout = false) do empty_matrix
                empty_matrix .= UMIS_BY_DEPTH[depth]
                return 7
            end == 7
            @test matrix_version_counter(daf, "gene", "cell", "UMIs") > previous_version_counter

            nested_test("exists") do
                test_existing_matrix(daf, depth + 1; append_only)
                return nothing
            end

            nested_test("relayout") do
                @test relayout_matrix!(daf, "cell", "gene", "UMIs") === nothing
                test_existing_relayout_matrix(daf, depth + 1; append_only)
                return nothing
            end
        end

        nested_test("sparse") do
            # These say what `relayout_matrix!` does, so the write has to leave the other layout for it to store.
            previous_version_counter = matrix_version_counter(daf, "cell", "gene", "UMIs")
            @test empty_sparse_matrix!(
                daf,
                "cell",
                "gene",
                "UMIs",
                Int16,
                sum(UMIS_BY_DEPTH[depth] .> 0),
                Int16;
                relayout = false,
            ) do empty_colptr, empty_rowval, empty_nzval
                sparse = sparse_matrix_csc(UMIS_BY_DEPTH[depth])
                empty_colptr .= sparse.colptr
                empty_rowval .= sparse.rowval
                empty_nzval .= sparse.nzval
                return 7
            end == 7
            @test matrix_version_counter(daf, "gene", "cell", "UMIs") > previous_version_counter

            nested_test("exists") do
                test_existing_matrix(daf, depth + 1; append_only)
                return nothing
            end

            nested_test("relayout") do
                @test relayout_matrix!(daf, "cell", "gene", "UMIs") === nothing
                test_existing_relayout_matrix(daf, depth + 1; append_only)
                return nothing
            end
        end
    end
end

function test_existing_matrix(daf::DafReader, depth::Int; append_only::Bool = false)::Nothing
    if depth > 2
        return nothing
    end

    if daf isa DafWriter
        nested_test("read_only") do
            test_existing_matrix(read_only(daf), depth; append_only)
            return nothing
        end
    end

    nested_test("has_matrix") do
        nested_test("relayout") do
            nested_test("default") do
                @test has_matrix(daf, "cell", "gene", "UMIs")
                @test has_matrix(daf, "gene", "cell", "UMIs")
            end

            nested_test("true") do
                @test has_matrix(daf, "cell", "gene", "UMIs"; relayout = true)
                @test has_matrix(daf, "gene", "cell", "UMIs"; relayout = true)
            end

            nested_test("false") do
                @test has_matrix(daf, "cell", "gene", "UMIs"; relayout = false)
                @test !has_matrix(daf, "gene", "cell", "UMIs"; relayout = false)
            end
        end
    end

    nested_test("matrices_set") do
        nested_test("relayout") do
            nested_test("default") do
                @test matrices_set(daf, "cell", "gene") == Set(["UMIs"])
                @test matrices_set(daf, "gene", "cell") == Set(["UMIs"])
            end

            nested_test("true") do
                @test matrices_set(daf, "cell", "gene"; relayout = true) == Set(["UMIs"])
                @test matrices_set(daf, "gene", "cell"; relayout = true) == Set(["UMIs"])
            end

            nested_test("false") do
                @test matrices_set(daf, "cell", "gene"; relayout = false) == Set(["UMIs"])
                @test isempty(matrices_set(daf, "gene", "cell"; relayout = false))
            end
        end
    end

    nested_test("get_matrix") do
        nested_test("relayout") do
            nested_test("default") do
                @test get_matrix(daf, "cell", "gene", "UMIs") == UMIS_BY_DEPTH[depth - 1]
                @test dimnames(get_matrix(daf, "cell", "gene", "UMIs")) == ["cell", "gene"]
                @test names(get_matrix(daf, "cell", "gene", "UMIs")) == [CELL_NAMES, GENE_NAMES]

                @test get_matrix(daf, "gene", "cell", "UMIs") == transpose(UMIS_BY_DEPTH[depth - 1])
                @test dimnames(get_matrix(daf, "gene", "cell", "UMIs")) == ["gene", "cell"]
                @test names(get_matrix(daf, "gene", "cell", "UMIs")) == [GENE_NAMES, CELL_NAMES]

                if !(daf isa DafWriter)
                    daf = daf.daf
                end

                if !append_only
                    nested_test("!axes") do
                        @test delete_axis!(daf, "cell") === nothing
                        @test delete_axis!(daf, "gene") === nothing
                        test_missing_matrix_axis(daf, depth + 1; append_only)
                        return nothing
                    end
                end
            end

            nested_test("true") do
                @test get_matrix(daf, "cell", "gene", "UMIs"; relayout = true) == UMIS_BY_DEPTH[depth - 1]
                @test dimnames(get_matrix(daf, "cell", "gene", "UMIs"; relayout = true)) == ["cell", "gene"]
                @test names(get_matrix(daf, "cell", "gene", "UMIs"; relayout = true)) == [CELL_NAMES, GENE_NAMES]

                @test get_matrix(daf, "gene", "cell", "UMIs"; relayout = true) == transpose(UMIS_BY_DEPTH[depth - 1])
                @test dimnames(get_matrix(daf, "gene", "cell", "UMIs"; relayout = true)) == ["gene", "cell"]
                @test names(get_matrix(daf, "gene", "cell", "UMIs"; relayout = true)) == [GENE_NAMES, CELL_NAMES]

                if !(daf isa DafWriter)
                    daf = daf.daf
                end

                if !append_only
                    nested_test("!axes") do
                        @test delete_axis!(daf, "cell") === nothing
                        @test delete_axis!(daf, "gene") === nothing
                        test_missing_matrix_axis(daf, depth + 1; append_only)
                        return nothing
                    end
                end
            end

            nested_test("false") do
                @test get_matrix(daf, "cell", "gene", "UMIs"; relayout = false) == UMIS_BY_DEPTH[depth - 1]
                @test dimnames(get_matrix(daf, "cell", "gene", "UMIs"; relayout = false)) == ["cell", "gene"]
                @test names(get_matrix(daf, "cell", "gene", "UMIs"; relayout = false)) == [CELL_NAMES, GENE_NAMES]
                verify_matrix_metadata(daf, "cell", "gene", "UMIs")

                @test_throws chomp("""
                             missing matrix: UMIs
                             for the rows axis: gene
                             and the columns axis: cell
                             in the daf data: $(daf.name)
                             """) get_matrix(daf, "gene", "cell", "UMIs"; relayout = false)
                @test_throws chomp("""
                             missing matrix: UMIs
                             for the rows axis: gene
                             and the columns axis: cell
                             in the daf data: $(daf.name)
                             """) matrix_metadata(daf, "gene", "cell", "UMIs")
            end
        end

        nested_test("default") do
            nested_test("scalar") do
                nested_test("relayout") do
                    nested_test("default") do
                        @test get_matrix(daf, "cell", "gene", "UMIs"; default = 1) == UMIS_BY_DEPTH[depth - 1]
                        @test dimnames(get_matrix(daf, "cell", "gene", "UMIs"; default = 1)) == ["cell", "gene"]
                        @test names(get_matrix(daf, "cell", "gene", "UMIs"; default = 1)) == [CELL_NAMES, GENE_NAMES]

                        @test get_matrix(daf, "gene", "cell", "UMIs"; default = 1) ==
                              transpose(UMIS_BY_DEPTH[depth - 1])
                        @test dimnames(get_matrix(daf, "gene", "cell", "UMIs"; default = 1)) == ["gene", "cell"]
                        @test names(get_matrix(daf, "gene", "cell", "UMIs"; default = 1)) == [GENE_NAMES, CELL_NAMES]
                    end

                    nested_test("true") do
                        @test get_matrix(daf, "cell", "gene", "UMIs"; default = 1, relayout = true) ==
                              UMIS_BY_DEPTH[depth - 1]
                        @test dimnames(get_matrix(daf, "cell", "gene", "UMIs"; default = 1, relayout = true)) ==
                              ["cell", "gene"]
                        @test names(get_matrix(daf, "cell", "gene", "UMIs"; default = 1, relayout = true)) ==
                              [CELL_NAMES, GENE_NAMES]

                        @test get_matrix(daf, "gene", "cell", "UMIs"; default = 1, relayout = true) ==
                              transpose(UMIS_BY_DEPTH[depth - 1])
                        @test dimnames(get_matrix(daf, "gene", "cell", "UMIs"; default = 1, relayout = true)) ==
                              ["gene", "cell"]
                        @test names(get_matrix(daf, "gene", "cell", "UMIs"; default = 1, relayout = true)) ==
                              [GENE_NAMES, CELL_NAMES]
                    end

                    nested_test("false") do
                        @test get_matrix(daf, "cell", "gene", "UMIs"; default = 1, relayout = false) ==
                              UMIS_BY_DEPTH[depth - 1]
                        @test dimnames(get_matrix(daf, "cell", "gene", "UMIs"; default = 1, relayout = false)) ==
                              ["cell", "gene"]
                        @test names(get_matrix(daf, "cell", "gene", "UMIs"; default = 1, relayout = false)) ==
                              [CELL_NAMES, GENE_NAMES]

                        @test get_matrix(daf, "gene", "cell", "UMIs"; default = 1, relayout = false) ==
                              [1 1 1; 1 1 1; 1 1 1; 1 1 1]
                        @test dimnames(get_matrix(daf, "gene", "cell", "UMIs"; default = 1, relayout = true)) ==
                              ["gene", "cell"]
                        @test names(get_matrix(daf, "gene", "cell", "UMIs"; default = 1, relayout = true)) ==
                              [GENE_NAMES, CELL_NAMES]
                    end
                end
            end

            nested_test("matrix") do
                nested_test("relayout") do
                    nested_test("default") do
                        @test get_matrix(daf, "cell", "gene", "UMIs"; default = [0 1 2 3; 1 2 3 4; 2 3 4 5]) ==
                              UMIS_BY_DEPTH[depth - 1]
                        @test dimnames(
                            get_matrix(daf, "cell", "gene", "UMIs"; default = [0 1 2 3; 1 2 3 4; 2 3 4 5]),
                        ) == ["cell", "gene"]
                        @test names(get_matrix(daf, "cell", "gene", "UMIs"; default = [0 1 2 3; 1 2 3 4; 2 3 4 5])) ==
                              [CELL_NAMES, GENE_NAMES]

                        @test get_matrix(daf, "gene", "cell", "UMIs"; default = [0 1 2; 1 2 3; 2 3 4; 4 5 6]) ==
                              transpose(UMIS_BY_DEPTH[depth - 1])
                        @test dimnames(
                            get_matrix(daf, "gene", "cell", "UMIs"; default = [0 1 2; 1 2 3; 2 3 4; 4 5 6]),
                        ) == ["gene", "cell"]
                        @test names(get_matrix(daf, "gene", "cell", "UMIs"; default = [0 1 2; 1 2 3; 2 3 4; 4 5 6])) ==
                              [GENE_NAMES, CELL_NAMES]
                    end

                    nested_test("true") do
                        @test get_matrix(
                            daf,
                            "cell",
                            "gene",
                            "UMIs";
                            default = [0 1 2 3; 1 2 3 4; 2 3 4 5],
                            relayout = true,
                        ) == UMIS_BY_DEPTH[depth - 1]
                        @test dimnames(
                            get_matrix(
                                daf,
                                "cell",
                                "gene",
                                "UMIs";
                                default = [0 1 2 3; 1 2 3 4; 2 3 4 5],
                                relayout = true,
                            ),
                        ) == ["cell", "gene"]
                        @test names(
                            get_matrix(
                                daf,
                                "cell",
                                "gene",
                                "UMIs";
                                default = [0 1 2 3; 1 2 3 4; 2 3 4 5],
                                relayout = true,
                            ),
                        ) == [CELL_NAMES, GENE_NAMES]

                        @test get_matrix(
                            daf,
                            "gene",
                            "cell",
                            "UMIs";
                            default = [0 1 2; 1 2 3; 2 3 4; 4 5 6],
                            relayout = true,
                        ) == transpose(UMIS_BY_DEPTH[depth - 1])
                        @test dimnames(
                            get_matrix(
                                daf,
                                "gene",
                                "cell",
                                "UMIs";
                                default = [0 1 2; 1 2 3; 2 3 4; 4 5 6],
                                relayout = true,
                            ),
                        ) == ["gene", "cell"]
                        @test names(
                            get_matrix(
                                daf,
                                "gene",
                                "cell",
                                "UMIs";
                                default = [0 1 2; 1 2 3; 2 3 4; 4 5 6],
                                relayout = true,
                            ),
                        ) == [GENE_NAMES, CELL_NAMES]
                    end

                    nested_test("false") do
                        @test get_matrix(
                            daf,
                            "cell",
                            "gene",
                            "UMIs";
                            default = [0 1 2 3; 1 2 3 4; 2 3 4 5],
                            relayout = false,
                        ) == UMIS_BY_DEPTH[depth - 1]
                        @test dimnames(
                            get_matrix(
                                daf,
                                "cell",
                                "gene",
                                "UMIs";
                                default = [0 1 2 3; 1 2 3 4; 2 3 4 5],
                                relayout = false,
                            ),
                        ) == ["cell", "gene"]
                        @test names(
                            get_matrix(
                                daf,
                                "cell",
                                "gene",
                                "UMIs";
                                default = [0 1 2 3; 1 2 3 4; 2 3 4 5],
                                relayout = false,
                            ),
                        ) == [CELL_NAMES, GENE_NAMES]

                        @test get_matrix(
                            daf,
                            "gene",
                            "cell",
                            "UMIs";
                            default = [0 1 2; 1 2 3; 2 3 4; 4 5 6],
                            relayout = false,
                        ) == [0 1 2; 1 2 3; 2 3 4; 4 5 6]
                        @test dimnames(
                            get_matrix(
                                daf,
                                "gene",
                                "cell",
                                "UMIs";
                                default = [0 1 2; 1 2 3; 2 3 4; 4 5 6],
                                relayout = false,
                            ),
                        ) == ["gene", "cell"]
                        @test names(
                            get_matrix(
                                daf,
                                "gene",
                                "cell",
                                "UMIs";
                                default = [0 1 2; 1 2 3; 2 3 4; 4 5 6],
                                relayout = false,
                            ),
                        ) == [GENE_NAMES, CELL_NAMES]
                    end
                end

                nested_test("!rows") do
                    @test_throws chomp("""
                                 the length: 2
                                 of the rows of the default for the matrix: UMIs
                                 is different from the length: 3
                                 of the axis: cell
                                 in the daf data: $(daf.name)
                                 """) get_matrix(daf, "cell", "gene", "UMIs"; default = [0 1 2 3; 4 5 6 7])
                end

                nested_test("!columns") do
                    @test_throws chomp("""
                                 the length: 2
                                 of the columns of the default for the matrix: UMIs
                                 is different from the length: 4
                                 of the axis: gene
                                 in the daf data: $(daf.name)
                                 """) get_matrix(daf, "cell", "gene", "UMIs"; default = [0 1; 2 3; 4 5])
                end
            end
        end
    end

    if !(daf isa DafWriter)
        return nothing
    end

    if !append_only
        nested_test("delete_matrix!") do
            nested_test("()") do
                @test delete_matrix!(daf, "cell", "gene", "UMIs"; relayout = false) === nothing
                nested_test("deleted") do
                    test_missing_matrix(daf, depth + 1; append_only)
                    return nothing
                end
            end

            nested_test("must_exist") do
                nested_test("true") do
                    @test delete_matrix!(daf, "cell", "gene", "UMIs"; must_exist = true, relayout = false) === nothing
                    nested_test("deleted") do
                        test_missing_matrix(daf, depth + 1; append_only)
                        return nothing
                    end
                end

                nested_test("false") do
                    @test delete_matrix!(daf, "cell", "gene", "UMIs"; must_exist = false, relayout = false) === nothing
                    nested_test("deleted") do
                        test_missing_matrix(daf, depth + 1; append_only)
                        return nothing
                    end
                end
            end
        end

        nested_test("delete_axis!") do
            @test delete_axis!(daf, "gene") === nothing
            @test delete_axis!(daf, "cell") === nothing
            test_missing_matrix_axis(daf, depth + 1; append_only)
            return nothing
        end
    end

    nested_test("set_matrix!") do
        nested_test("scalar") do
            nested_test("overwrite") do
                nested_test("default") do
                    @test_throws chomp("""
                                 existing matrix: UMIs
                                 for the rows axis: cell
                                 and the columns axis: gene
                                 in the daf data: $(daf.name)
                                 """) set_matrix!(daf, "cell", "gene", "UMIs", 1)
                end

                nested_test("false") do
                    @test_throws chomp("""
                                 existing matrix: UMIs
                                 for the rows axis: cell
                                 and the columns axis: gene
                                 in the daf data: $(daf.name)
                                 """) set_matrix!(daf, "cell", "gene", "UMIs", 1; overwrite = false)
                end

                if !append_only
                    nested_test("true") do
                        @test set_matrix!(daf, "cell", "gene", "UMIs", 1; overwrite = true, relayout = false) ===
                              nothing
                        @test get_matrix(daf, "cell", "gene", "UMIs"; relayout = false) == [1 1 1 1; 1 1 1 1; 1 1 1 1]
                    end
                end
            end
        end

        nested_test("matrix") do
            nested_test("overwrite") do
                nested_test("default") do
                    @test_throws chomp("""
                                 existing matrix: UMIs
                                 for the rows axis: cell
                                 and the columns axis: gene
                                 in the daf data: $(daf.name)
                                 """) set_matrix!(daf, "cell", "gene", "UMIs", UMIS_BY_DEPTH[depth])
                end

                nested_test("false") do
                    @test_throws chomp("""
                                 existing matrix: UMIs
                                 for the rows axis: cell
                                 and the columns axis: gene
                                 in the daf data: $(daf.name)
                                 """) set_matrix!(daf, "cell", "gene", "UMIs", UMIS_BY_DEPTH[depth]; overwrite = false)
                end

                if !append_only
                    nested_test("true") do
                        nested_test("relayout") do
                            nested_test("default") do
                                @test set_matrix!(
                                    daf,
                                    "cell",
                                    "gene",
                                    "UMIs",
                                    UMIS_BY_DEPTH[depth];
                                    overwrite = true,
                                ) == nothing
                                nested_test("overwritten") do
                                    test_existing_relayout_matrix(daf, depth + 1; append_only)
                                    return nothing
                                end
                            end

                            nested_test("true") do
                                @test set_matrix!(
                                    daf,
                                    "cell",
                                    "gene",
                                    "UMIs",
                                    UMIS_BY_DEPTH[depth];
                                    overwrite = true,
                                    relayout = true,
                                ) === nothing
                                nested_test("overwritten") do
                                    test_existing_relayout_matrix(daf, depth + 1; append_only)
                                    return nothing
                                end
                            end

                            nested_test("false") do
                                @test set_matrix!(
                                    daf,
                                    "cell",
                                    "gene",
                                    "UMIs",
                                    UMIS_BY_DEPTH[depth];
                                    overwrite = true,
                                    relayout = false,
                                ) === nothing
                                nested_test("overwritten") do
                                    test_existing_matrix(daf, depth + 1; append_only)
                                    return nothing
                                end
                            end
                        end
                    end
                end
            end
        end
    end

    nested_test("empty_matrix!") do
        nested_test("dense") do
            nested_test("overwrite") do
                nested_test("default") do
                    @test_throws chomp("""
                                 existing matrix: UMIs
                                 for the rows axis: cell
                                 and the columns axis: gene
                                 in the daf data: $(daf.name)
                                 """) empty_dense_matrix!(daf, "cell", "gene", "UMIs", Int16) do empty_matrix
                        @assert false
                    end
                    return nothing
                end

                nested_test("false") do
                    @test_throws chomp("""
                                 existing matrix: UMIs
                                 for the rows axis: cell
                                 and the columns axis: gene
                                 in the daf data: $(daf.name)
                                 """) empty_dense_matrix!(
                        daf,
                        "cell",
                        "gene",
                        "UMIs",
                        Int16;
                        overwrite = false,
                    ) do empty_matrix
                        @assert false
                    end
                    return nothing
                end

                if !append_only
                    nested_test("true") do
                        # These say what `relayout_matrix!` does, so the write has to leave the other layout for it.
                        @test empty_dense_matrix!(
                            daf,
                            "cell",
                            "gene",
                            "UMIs",
                            Int16;
                            overwrite = true,
                            relayout = false,
                        ) do empty_matrix
                            empty_matrix .= UMIS_BY_DEPTH[depth]
                            return 7
                        end == 7

                        nested_test("overwritten") do
                            test_existing_matrix(daf, depth + 1; append_only)
                            return nothing
                        end

                        nested_test("relayout") do
                            @test relayout_matrix!(daf, "cell", "gene", "UMIs") === nothing
                            test_existing_relayout_matrix(daf, depth + 1; append_only)
                            return nothing
                        end
                    end
                end
            end
        end

        nested_test("sparse") do
            nested_test("overwrite") do
                nested_test("default") do
                    @test_throws chomp("""
                                 existing matrix: UMIs
                                 for the rows axis: cell
                                 and the columns axis: gene
                                 in the daf data: $(daf.name)
                                 """) empty_sparse_matrix!(
                        daf,
                        "cell",
                        "gene",
                        "UMIs",
                        Int16,
                        sum(UMIS_BY_DEPTH[depth] .> 0),
                        Int16,
                    ) do empty_colptr, empty_rowval, empty_nzval
                        @assert false
                    end
                    return nothing
                end

                nested_test("false") do
                    @test_throws chomp("""
                                 existing matrix: UMIs
                                 for the rows axis: cell
                                 and the columns axis: gene
                                 in the daf data: $(daf.name)
                                 """) empty_sparse_matrix!(
                        daf,
                        "cell",
                        "gene",
                        "UMIs",
                        Int16,
                        sum(UMIS_BY_DEPTH[depth] .> 0),
                        Int16;
                        overwrite = false,
                    ) do empty_colptr, empty_rowval, empty_nzval
                        @assert false
                    end
                    return nothing
                end

                if !append_only
                    nested_test("true") do
                        # These say what `relayout_matrix!` does, so the write has to leave the other layout for it.
                        @test empty_sparse_matrix!(
                            daf,
                            "cell",
                            "gene",
                            "UMIs",
                            Int16,
                            sum(UMIS_BY_DEPTH[depth] .> 0),
                            Int16;
                            overwrite = true,
                            relayout = false,
                        ) do empty_colptr, empty_rowval, empty_nzval
                            sparse = sparse_matrix_csc(UMIS_BY_DEPTH[depth])
                            empty_colptr .= sparse.colptr
                            empty_rowval .= sparse.rowval
                            empty_nzval .= sparse.nzval
                            return 7
                        end == 7

                        nested_test("overwritten") do
                            test_existing_matrix(daf, depth + 1; append_only)
                            return nothing
                        end

                        nested_test("relayout") do
                            @test relayout_matrix!(daf, "cell", "gene", "UMIs") === nothing
                            test_existing_relayout_matrix(daf, depth + 1; append_only)
                            return nothing
                        end
                    end
                end
            end
        end
    end
end

function test_existing_relayout_matrix(daf::DafReader, depth::Int; append_only::Bool = false)::Nothing
    if depth > 2
        return nothing
    end

    if daf isa DafWriter
        nested_test("read_only") do
            test_existing_relayout_matrix(read_only(daf), depth; append_only)
            return nothing
        end
    end

    nested_test("has_matrix") do
        nested_test("relayout") do
            nested_test("default") do
                @test has_matrix(daf, "cell", "gene", "UMIs")
                @test has_matrix(daf, "gene", "cell", "UMIs")
            end

            nested_test("true") do
                @test has_matrix(daf, "cell", "gene", "UMIs"; relayout = true)
                @test has_matrix(daf, "gene", "cell", "UMIs"; relayout = true)
            end

            nested_test("false") do
                @test has_matrix(daf, "cell", "gene", "UMIs"; relayout = false)
                @test has_matrix(daf, "gene", "cell", "UMIs"; relayout = false)
            end
        end
    end

    nested_test("matrices_set") do
        nested_test("relayout") do
            nested_test("default") do
                @test matrices_set(daf, "cell", "gene") == Set(["UMIs"])
                @test matrices_set(daf, "gene", "cell") == Set(["UMIs"])
            end

            nested_test("true") do
                @test matrices_set(daf, "cell", "gene"; relayout = true) == Set(["UMIs"])
                @test matrices_set(daf, "gene", "cell"; relayout = true) == Set(["UMIs"])
            end

            nested_test("false") do
                @test matrices_set(daf, "cell", "gene"; relayout = false) == Set(["UMIs"])
                @test matrices_set(daf, "gene", "cell"; relayout = false) == Set(["UMIs"])
            end
        end
    end

    nested_test("get_matrix") do
        nested_test("relayout") do
            nested_test("default") do
                @test get_matrix(daf, "cell", "gene", "UMIs") == UMIS_BY_DEPTH[depth - 1]
                @test dimnames(get_matrix(daf, "cell", "gene", "UMIs")) == ["cell", "gene"]
                @test names(get_matrix(daf, "cell", "gene", "UMIs")) == [CELL_NAMES, GENE_NAMES]

                @test get_matrix(daf, "gene", "cell", "UMIs") == transpose(UMIS_BY_DEPTH[depth - 1])
                @test dimnames(get_matrix(daf, "gene", "cell", "UMIs")) == ["gene", "cell"]
                @test names(get_matrix(daf, "gene", "cell", "UMIs")) == [GENE_NAMES, CELL_NAMES]

                if !(daf isa DafWriter)
                    daf = daf.daf
                end

                if !append_only
                    nested_test("!axes") do
                        @test delete_axis!(daf, "cell") === nothing
                        @test delete_axis!(daf, "gene") === nothing
                        test_missing_matrix_axis(daf, depth + 1; append_only)
                        return nothing
                    end
                end
            end

            nested_test("true") do
                @test get_matrix(daf, "cell", "gene", "UMIs"; relayout = true) == UMIS_BY_DEPTH[depth - 1]
                @test dimnames(get_matrix(daf, "cell", "gene", "UMIs"; relayout = true)) == ["cell", "gene"]
                @test names(get_matrix(daf, "cell", "gene", "UMIs"; relayout = true)) == [CELL_NAMES, GENE_NAMES]

                @test get_matrix(daf, "gene", "cell", "UMIs"; relayout = true) == transpose(UMIS_BY_DEPTH[depth - 1])
                @test dimnames(get_matrix(daf, "gene", "cell", "UMIs"; relayout = true)) == ["gene", "cell"]
                @test names(get_matrix(daf, "gene", "cell", "UMIs"; relayout = true)) == [GENE_NAMES, CELL_NAMES]
            end

            nested_test("false") do
                @test get_matrix(daf, "cell", "gene", "UMIs"; relayout = false) == UMIS_BY_DEPTH[depth - 1]
                @test dimnames(get_matrix(daf, "cell", "gene", "UMIs"; relayout = false)) == ["cell", "gene"]
                @test names(get_matrix(daf, "cell", "gene", "UMIs"; relayout = false)) == [CELL_NAMES, GENE_NAMES]

                @test get_matrix(daf, "gene", "cell", "UMIs"; relayout = false) == transpose(UMIS_BY_DEPTH[depth - 1])
                @test dimnames(get_matrix(daf, "gene", "cell", "UMIs"; relayout = false)) == ["gene", "cell"]
                @test names(get_matrix(daf, "gene", "cell", "UMIs"; relayout = false)) == [GENE_NAMES, CELL_NAMES]

                verify_matrix_metadata(daf, "cell", "gene", "UMIs")
                return verify_matrix_metadata(daf, "gene", "cell", "UMIs")
            end
        end

        nested_test("default") do
            nested_test("scalar") do
                nested_test("relayout") do
                    nested_test("default") do
                        @test get_matrix(daf, "cell", "gene", "UMIs"; default = 1) == UMIS_BY_DEPTH[depth - 1]
                        @test dimnames(get_matrix(daf, "cell", "gene", "UMIs"; default = 1)) == ["cell", "gene"]
                        @test names(get_matrix(daf, "cell", "gene", "UMIs"; default = 1)) == [CELL_NAMES, GENE_NAMES]

                        @test get_matrix(daf, "gene", "cell", "UMIs"; default = 1) ==
                              transpose(UMIS_BY_DEPTH[depth - 1])
                        @test dimnames(get_matrix(daf, "gene", "cell", "UMIs"; default = 1)) == ["gene", "cell"]
                        @test names(get_matrix(daf, "gene", "cell", "UMIs"; default = 1)) == [GENE_NAMES, CELL_NAMES]
                    end

                    nested_test("true") do
                        @test get_matrix(daf, "cell", "gene", "UMIs"; default = 1, relayout = true) ==
                              UMIS_BY_DEPTH[depth - 1]
                        @test dimnames(get_matrix(daf, "cell", "gene", "UMIs"; default = 1, relayout = true)) ==
                              ["cell", "gene"]
                        @test names(get_matrix(daf, "cell", "gene", "UMIs"; default = 1, relayout = true)) ==
                              [CELL_NAMES, GENE_NAMES]

                        @test get_matrix(daf, "gene", "cell", "UMIs"; default = 1, relayout = true) ==
                              transpose(UMIS_BY_DEPTH[depth - 1])
                        @test dimnames(get_matrix(daf, "gene", "cell", "UMIs"; default = 1, relayout = true)) ==
                              ["gene", "cell"]
                        @test names(get_matrix(daf, "gene", "cell", "UMIs"; default = 1, relayout = true)) ==
                              [GENE_NAMES, CELL_NAMES]
                    end

                    nested_test("false") do
                        @test get_matrix(daf, "cell", "gene", "UMIs"; default = 1, relayout = false) ==
                              UMIS_BY_DEPTH[depth - 1]
                        @test dimnames(get_matrix(daf, "cell", "gene", "UMIs"; default = 1, relayout = false)) ==
                              ["cell", "gene"]
                        @test names(get_matrix(daf, "cell", "gene", "UMIs"; default = 1, relayout = false)) ==
                              [CELL_NAMES, GENE_NAMES]

                        @test get_matrix(daf, "gene", "cell", "UMIs"; default = 1, relayout = false) ==
                              transpose(UMIS_BY_DEPTH[depth - 1])
                        @test dimnames(get_matrix(daf, "gene", "cell", "UMIs"; default = 1, relayout = false)) ==
                              ["gene", "cell"]
                        @test names(get_matrix(daf, "gene", "cell", "UMIs"; default = 1, relayout = false)) ==
                              [GENE_NAMES, CELL_NAMES]
                    end
                end
            end

            nested_test("matrix") do
                nested_test("relayout") do
                    nested_test("default") do
                        @test get_matrix(daf, "cell", "gene", "UMIs"; default = [0 1 2 3; 1 2 3 4; 2 3 4 5]) ==
                              UMIS_BY_DEPTH[depth - 1]
                        @test dimnames(
                            get_matrix(daf, "cell", "gene", "UMIs"; default = [0 1 2 3; 1 2 3 4; 2 3 4 5]),
                        ) == ["cell", "gene"]
                        @test names(get_matrix(daf, "cell", "gene", "UMIs"; default = [0 1 2 3; 1 2 3 4; 2 3 4 5])) ==
                              [CELL_NAMES, GENE_NAMES]

                        @test get_matrix(daf, "gene", "cell", "UMIs"; default = [0 1 2; 1 2 3; 2 3 4; 4 5 6]) ==
                              transpose(UMIS_BY_DEPTH[depth - 1])
                        @test dimnames(
                            get_matrix(daf, "gene", "cell", "UMIs"; default = [0 1 2; 1 2 3; 2 3 4; 4 5 6]),
                        ) == ["gene", "cell"]
                        @test names(get_matrix(daf, "gene", "cell", "UMIs"; default = [0 1 2; 1 2 3; 2 3 4; 4 5 6])) ==
                              [GENE_NAMES, CELL_NAMES]
                    end

                    nested_test("true") do
                        @test get_matrix(
                            daf,
                            "cell",
                            "gene",
                            "UMIs";
                            default = [0 1 2 3; 1 2 3 4; 2 3 4 5],
                            relayout = true,
                        ) == UMIS_BY_DEPTH[depth - 1]
                        @test dimnames(
                            get_matrix(
                                daf,
                                "cell",
                                "gene",
                                "UMIs";
                                default = [0 1 2 3; 1 2 3 4; 2 3 4 5],
                                relayout = true,
                            ),
                        ) == ["cell", "gene"]
                        @test names(
                            get_matrix(
                                daf,
                                "cell",
                                "gene",
                                "UMIs";
                                default = [0 1 2 3; 1 2 3 4; 2 3 4 5],
                                relayout = true,
                            ),
                        ) == [CELL_NAMES, GENE_NAMES]

                        @test get_matrix(
                            daf,
                            "gene",
                            "cell",
                            "UMIs";
                            default = [0 1 2; 1 2 3; 2 3 4; 4 5 6],
                            relayout = true,
                        ) == transpose(UMIS_BY_DEPTH[depth - 1])
                        @test dimnames(
                            get_matrix(
                                daf,
                                "gene",
                                "cell",
                                "UMIs";
                                default = [0 1 2; 1 2 3; 2 3 4; 4 5 6],
                                relayout = true,
                            ),
                        ) == ["gene", "cell"]
                        @test names(
                            get_matrix(
                                daf,
                                "gene",
                                "cell",
                                "UMIs";
                                default = [0 1 2; 1 2 3; 2 3 4; 4 5 6],
                                relayout = true,
                            ),
                        ) == [GENE_NAMES, CELL_NAMES]
                    end

                    nested_test("false") do
                        @test get_matrix(
                            daf,
                            "cell",
                            "gene",
                            "UMIs";
                            default = [0 1 2 3; 1 2 3 4; 2 3 4 5],
                            relayout = false,
                        ) == UMIS_BY_DEPTH[depth - 1]
                        @test dimnames(
                            get_matrix(
                                daf,
                                "cell",
                                "gene",
                                "UMIs";
                                default = [0 1 2 3; 1 2 3 4; 2 3 4 5],
                                relayout = false,
                            ),
                        ) == ["cell", "gene"]
                        @test names(
                            get_matrix(
                                daf,
                                "cell",
                                "gene",
                                "UMIs";
                                default = [0 1 2 3; 1 2 3 4; 2 3 4 5],
                                relayout = false,
                            ),
                        ) == [CELL_NAMES, GENE_NAMES]

                        @test get_matrix(
                            daf,
                            "gene",
                            "cell",
                            "UMIs";
                            default = [0 1 2; 1 2 3; 2 3 4; 4 5 6],
                            relayout = false,
                        ) == transpose(UMIS_BY_DEPTH[depth - 1])
                        @test dimnames(
                            get_matrix(
                                daf,
                                "gene",
                                "cell",
                                "UMIs";
                                default = [0 1 2; 1 2 3; 2 3 4; 4 5 6],
                                relayout = false,
                            ),
                        ) == ["gene", "cell"]
                        @test names(
                            get_matrix(
                                daf,
                                "gene",
                                "cell",
                                "UMIs";
                                default = [0 1 2; 1 2 3; 2 3 4; 4 5 6],
                                relayout = false,
                            ),
                        ) == [GENE_NAMES, CELL_NAMES]
                    end
                end

                nested_test("!rows") do
                    @test_throws chomp("""
                                 the length: 2
                                 of the rows of the default for the matrix: UMIs
                                 is different from the length: 3
                                 of the axis: cell
                                 in the daf data: $(daf.name)
                                 """) get_matrix(daf, "cell", "gene", "UMIs"; default = [0 1 2 3; 4 5 6 7])
                end

                nested_test("!columns") do
                    @test_throws chomp("""
                                 the length: 2
                                 of the columns of the default for the matrix: UMIs
                                 is different from the length: 4
                                 of the axis: gene
                                 in the daf data: $(daf.name)
                                 """) get_matrix(daf, "cell", "gene", "UMIs"; default = [0 1; 2 3; 4 5])
                end
            end
        end
    end

    if !(daf isa DafWriter)
        return nothing
    end

    if !append_only
        nested_test("delete_matrix!") do
            nested_test("relayout") do
                nested_test("default") do
                    @test delete_matrix!(daf, "gene", "cell", "UMIs") === nothing
                    nested_test("deleted") do
                        test_missing_matrix(daf, depth + 1; append_only)
                        return nothing
                    end
                end

                nested_test("true") do
                    @test delete_matrix!(daf, "gene", "cell", "UMIs"; relayout = true) === nothing
                    nested_test("deleted") do
                        test_missing_matrix(daf, depth + 1; append_only)
                        return nothing
                    end
                end

                nested_test("false") do
                    @test delete_matrix!(daf, "gene", "cell", "UMIs"; relayout = false) === nothing
                    nested_test("deleted") do
                        test_existing_matrix(daf, depth; append_only)
                        return nothing
                    end
                end
            end

            nested_test("must_exist") do
                nested_test("true") do
                    @test delete_matrix!(daf, "cell", "gene", "UMIs"; must_exist = true) === nothing
                    nested_test("deleted") do
                        test_missing_matrix(daf, depth + 1; append_only)
                        return nothing
                    end
                end

                nested_test("false") do
                    @test delete_matrix!(daf, "cell", "gene", "UMIs"; must_exist = false) === nothing
                    nested_test("deleted") do
                        test_missing_matrix(daf, depth + 1; append_only)
                        return nothing
                    end
                end
            end
        end

        nested_test("delete_axis!") do
            @test delete_axis!(daf, "gene") === nothing
            @test delete_axis!(daf, "cell") === nothing
            test_missing_matrix_axis(daf, depth + 1; append_only)
            return nothing
        end
    end

    nested_test("set_matrix!") do
        nested_test("scalar") do
            nested_test("overwrite") do
                nested_test("default") do
                    @test_throws chomp("""
                                 existing matrix: UMIs
                                 for the rows axis: cell
                                 and the columns axis: gene
                                 in the daf data: $(daf.name)
                                 """) set_matrix!(daf, "cell", "gene", "UMIs", 1)
                end

                nested_test("false") do
                    @test_throws chomp("""
                                 existing matrix: UMIs
                                 for the rows axis: cell
                                 and the columns axis: gene
                                 in the daf data: $(daf.name)
                                 """) set_matrix!(daf, "cell", "gene", "UMIs", 1; overwrite = false)
                end

                if !append_only
                    nested_test("true") do
                        @test set_matrix!(daf, "cell", "gene", "UMIs", 1; overwrite = true, relayout = false) ===
                              nothing
                        @test get_matrix(daf, "cell", "gene", "UMIs"; relayout = false) == [1 1 1 1; 1 1 1 1; 1 1 1 1]
                    end
                end
            end
        end

        nested_test("matrix") do
            nested_test("overwrite") do
                nested_test("default") do
                    @test_throws chomp("""
                                 existing matrix: UMIs
                                 for the rows axis: cell
                                 and the columns axis: gene
                                 in the daf data: $(daf.name)
                                 """) set_matrix!(daf, "cell", "gene", "UMIs", UMIS_BY_DEPTH[depth])
                end

                nested_test("false") do
                    @test_throws chomp("""
                                 existing matrix: UMIs
                                 for the rows axis: cell
                                 and the columns axis: gene
                                 in the daf data: $(daf.name)
                                 """) set_matrix!(daf, "cell", "gene", "UMIs", UMIS_BY_DEPTH[depth]; overwrite = false)
                end

                if !append_only
                    nested_test("true") do
                        nested_test("relayout") do
                            nested_test("default") do
                                @test set_matrix!(
                                    daf,
                                    "cell",
                                    "gene",
                                    "UMIs",
                                    UMIS_BY_DEPTH[depth];
                                    overwrite = true,
                                ) == nothing
                                nested_test("overwritten") do
                                    test_existing_relayout_matrix(daf, depth + 1; append_only)
                                    return nothing
                                end
                            end

                            nested_test("true") do
                                @test set_matrix!(
                                    daf,
                                    "cell",
                                    "gene",
                                    "UMIs",
                                    UMIS_BY_DEPTH[depth];
                                    overwrite = true,
                                    relayout = true,
                                ) === nothing
                                nested_test("overwritten") do
                                    test_existing_relayout_matrix(daf, depth + 1; append_only)
                                    return nothing
                                end

                                nested_test("relayout") do
                                    nested_test("overwrite") do
                                        nested_test("default") do
                                            @test_throws chomp("""
                                                         existing matrix: UMIs
                                                         for the rows axis: gene
                                                         and the columns axis: cell
                                                         in the daf data: $(daf.name)
                                                         """) relayout_matrix!(daf, "cell", "gene", "UMIs") === nothing
                                        end

                                        nested_test("false") do
                                            @test_throws chomp("""
                                                         existing matrix: UMIs
                                                         for the rows axis: gene
                                                         and the columns axis: cell
                                                         in the daf data: $(daf.name)
                                                         """) relayout_matrix!(
                                                daf,
                                                "cell",
                                                "gene",
                                                "UMIs";
                                                overwrite = false,
                                            ) === nothing
                                        end

                                        nested_test("true") do
                                            @test relayout_matrix!(daf, "cell", "gene", "UMIs"; overwrite = true) ===
                                                  nothing
                                            test_existing_relayout_matrix(daf, depth + 1; append_only)
                                            return nothing
                                        end
                                    end
                                end
                            end

                            nested_test("false") do
                                @test delete_matrix!(daf, "cell", "gene", "UMIs"; relayout = true) === nothing

                                @test set_matrix!(
                                    daf,
                                    "cell",
                                    "gene",
                                    "UMIs",
                                    UMIS_BY_DEPTH[depth];
                                    overwrite = true,
                                    relayout = false,
                                ) === nothing

                                nested_test("delete") do
                                    @test_throws chomp("""
                                                 missing matrix: UMIs
                                                 for the rows axis: gene
                                                 and the columns axis: cell
                                                 in the daf data: $(daf.name)
                                                 """) delete_matrix!(daf, "gene", "cell", "UMIs"; relayout = false) ===
                                                      nothing
                                    test_existing_matrix(daf, depth + 1; append_only)
                                    return nothing
                                end

                                nested_test("relayout") do
                                    @test relayout_matrix!(daf, "cell", "gene", "UMIs") === nothing
                                    test_existing_relayout_matrix(daf, depth + 1; append_only)
                                    return nothing
                                end

                                nested_test("cached_relayout") do
                                    @test matrices_set(daf, "gene", "cell"; relayout = false) == Set{String}()
                                    @test size(get_matrix(daf, "gene", "cell", "UMIs")) ==
                                          (axis_length(daf, "gene"), axis_length(daf, "cell"))
                                    @test relayout_matrix!(daf, "cell", "gene", "UMIs"; overwrite = true) === nothing
                                    @test matrices_set(daf, "gene", "cell"; relayout = false) == Set(["UMIs"])
                                    test_existing_relayout_matrix(daf, depth + 1; append_only)
                                    return nothing
                                end
                            end
                        end
                    end
                end
            end
        end
    end

    nested_test("empty_matrix!") do
        nested_test("dense") do
            nested_test("overwrite") do
                nested_test("default") do
                    @test_throws chomp("""
                                 existing matrix: UMIs
                                 for the rows axis: cell
                                 and the columns axis: gene
                                 in the daf data: $(daf.name)
                                 """) empty_dense_matrix!(daf, "cell", "gene", "UMIs", Int16) do empty_matrix
                        @assert false
                    end
                    return nothing
                end

                nested_test("false") do
                    @test_throws chomp("""
                                 existing matrix: UMIs
                                 for the rows axis: cell
                                 and the columns axis: gene
                                 in the daf data: $(daf.name)
                                 """) empty_dense_matrix!(
                        daf,
                        "cell",
                        "gene",
                        "UMIs",
                        Int16;
                        overwrite = false,
                    ) do empty_matrix
                        @assert false
                    end
                    return nothing
                end

                if !append_only
                    nested_test("true") do
                        @test empty_dense_matrix!(
                            daf,
                            "cell",
                            "gene",
                            "UMIs",
                            Int16;
                            overwrite = true,
                        ) do empty_matrix
                            empty_matrix .= UMIS_BY_DEPTH[depth]
                            return 7
                        end == 7
                        @test delete_matrix!(daf, "gene", "cell", "UMIs"; relayout = false) === nothing

                        nested_test("overwritten") do
                            test_existing_matrix(daf, depth + 1; append_only)
                            return nothing
                        end

                        nested_test("relayout") do
                            @test relayout_matrix!(daf, "cell", "gene", "UMIs") === nothing
                            test_existing_relayout_matrix(daf, depth + 1; append_only)
                            return nothing
                        end
                    end
                end
            end
        end

        nested_test("sparse") do
            nested_test("overwrite") do
                nested_test("default") do
                    @test_throws chomp("""
                                 existing matrix: UMIs
                                 for the rows axis: cell
                                 and the columns axis: gene
                                 in the daf data: $(daf.name)
                                 """) empty_sparse_matrix!(
                        daf,
                        "cell",
                        "gene",
                        "UMIs",
                        Int16,
                        sum(UMIS_BY_DEPTH[depth] .> 0),
                        Int16,
                    ) do empty_colptr, empty_rowval, empty_nzval
                        @assert false
                    end
                    return nothing
                end

                nested_test("false") do
                    @test_throws chomp("""
                                 existing matrix: UMIs
                                 for the rows axis: cell
                                 and the columns axis: gene
                                 in the daf data: $(daf.name)
                                 """) empty_sparse_matrix!(
                        daf,
                        "cell",
                        "gene",
                        "UMIs",
                        Int16,
                        sum(UMIS_BY_DEPTH[depth] .> 0),
                        Int16;
                        overwrite = false,
                    ) do empty_colptr, empty_rowval, empty_nzval
                        @assert false
                    end
                    return nothing
                end

                if !append_only
                    nested_test("true") do
                        @test empty_sparse_matrix!(
                            daf,
                            "cell",
                            "gene",
                            "UMIs",
                            Int16,
                            sum(UMIS_BY_DEPTH[depth] .> 0),
                            Int16;
                            overwrite = true,
                        ) do empty_colptr, empty_rowval, empty_nzval
                            sparse = sparse_matrix_csc(UMIS_BY_DEPTH[depth])
                            empty_colptr .= sparse.colptr
                            empty_rowval .= sparse.rowval
                            empty_nzval .= sparse.nzval
                            return 7
                        end == 7
                        @test delete_matrix!(daf, "gene", "cell", "UMIs"; relayout = false) === nothing

                        nested_test("overwritten") do
                            test_existing_matrix(daf, depth + 1; append_only)
                            return nothing
                        end

                        nested_test("relayout") do
                            @test relayout_matrix!(daf, "cell", "gene", "UMIs") === nothing
                            test_existing_relayout_matrix(daf, depth + 1; append_only)
                            return nothing
                        end
                    end
                end
            end
        end
    end
end

function test_format(daf::DafWriter; append_only::Bool = false)
    nested_test("scalar") do
        nested_test("missing") do
            test_missing_scalar(daf, 1; append_only)
            return nothing
        end
    end

    nested_test("axis") do
        nested_test("missing") do
            test_missing_axis(daf, 1; append_only)
            return nothing
        end
    end

    nested_test("vector") do
        nested_test("!axis") do
            test_missing_vector_axis(daf, 1; append_only)
            return nothing
        end

        nested_test("axis") do
            @test add_axis!(daf, "gene", GENE_NAMES) === nothing
            @test add_axis!(daf, "cell", CELL_NAMES) === nothing
            test_missing_vector(daf, 1; append_only)
            return nothing
        end
    end

    nested_test("matrix") do
        nested_test("!axes") do
            test_missing_matrix_axis(daf, 1; append_only)
            return nothing
        end

        nested_test("axes") do
            @test add_axis!(daf, "cell", CELL_NAMES) === nothing
            @test add_axis!(daf, "gene", GENE_NAMES) === nothing
            test_missing_matrix(daf, 1; append_only)
            return nothing
        end
    end
end

# Exercise the parts of the lifecycle that are identical for every append-only ZIP-backed Daf
# format (today: `ZarrDaf` over `.daf.zarr.zip`, `ZipDaf` over `.daf.zip`). The single-Daf and
# multi-Daf path forms, the empty / two-phase reserve-and-patch round trip, and the deletion /
# overwrite rejection messages all parameterize cleanly. Format-specific concerns (path-form
# error wording, sidecar stripping, conversion round-trips) are tested in each format's own
# block above this helper's call site.
function test_zip_backed_format(;
    open_format::Type{<:DafWriter},
    type_name::AbstractString,
    single_daf_suffix::AbstractString,
    multi_dafs_suffix::AbstractString,
    delete_error::AbstractString,
    open_directory_format::Type{<:DafWriter},
    directory_suffix::AbstractString,
    has_consolidated_metadata::Function,
)::Nothing
    # NestedTests replays each leaf path from the root, so this helper is invoked once per leaf.
    # The previous leaf's `MmapZipStore` is held only by a global weak-cache entry. GC here
    # releases it (and its 128 GiB virtual-address reservation) before the new leaf opens its own.
    GC.gc()

    nested_test("single") do
        mktempdir() do path
            zip_path = path * "/test" * single_daf_suffix
            daf = open_format(zip_path, "w+"; name = "zip!")
            @test complete_path(daf) == abspath(zip_path)
            @test daf.name == "zip!"
            @test string(daf) == "$(type_name) zip!"
            @test string(read_only(daf)) == "ReadOnly $(type_name) zip!.read_only"
            test_format(daf; append_only = true)
            daf = open_format(zip_path, "r+")
            @test complete_path(daf) == abspath(zip_path)
            daf = open_format(zip_path, "r")
            @test complete_path(daf) == abspath(zip_path)
            @test endswith(daf.name, ".read_only")
            return nothing
        end
    end

    nested_test("multi") do
        mktempdir() do path
            container_path = path * "/test" * multi_dafs_suffix
            zip_path = container_path * "#/root"
            daf = open_format(zip_path, "w+"; name = "zip!")
            @test complete_path(daf) == abspath(container_path) * "#/root"
            @test daf.name == "zip!"
            test_format(daf; append_only = true)
            return nothing
        end
    end

    # Two repos of a container which doesn't exist yet, opened together, share the one store of the archive, so writing
    # both keeps the archive valid.
    nested_test("multi_live") do
        mktempdir() do path
            container_path = path * "/test" * multi_dafs_suffix
            first = open_format(container_path * "#/first", "w+"; name = "first!")
            second = open_format(container_path * "#/second", "w+"; name = "second!")
            add_axis!(first, "cell", CELL_NAMES)
            add_axis!(second, "gene", GENE_NAMES)
            set_vector!(first, "cell", "age", Int32[10, 20, 30])
            set_vector!(second, "gene", "len", Int32[1, 2, 3, 4])
            first = nothing  # NOLINT
            second = nothing  # NOLINT
            GC.gc()

            first = open_format(container_path * "#/first", "r")
            @test get_vector(first, "cell", "age") == Int32[10, 20, 30]
            second = open_format(container_path * "#/second", "r")
            @test get_vector(second, "gene", "len") == Int32[1, 2, 3, 4]
            return nothing
        end
    end

    nested_test("multi_coexist") do
        # Two independent repos in the same container archive: writing/appending to one must not
        # disturb the other, and neither's enumerations may leak the other's properties. Every open
        # is dropped + GC'd before the next so the shared (per-container) `MmapZipStore` is released
        # between steps. All writable opens come first, then all reads. A read-only handle held over
        # a later writable open of the same container would be rejected (the container's writability
        # is fixed by its first live handle; see the sub-daf sharing note in the module docs).
        mktempdir() do path
            container_path = path * "/test" * multi_dafs_suffix
            first_path = container_path * "#/first"
            second_path = container_path * "#/second"

            first = open_format(first_path, "w+"; name = "first!")
            add_axis!(first, "cell", CELL_NAMES)
            set_vector!(first, "cell", "age", Int32[10, 20, 30])
            first = nothing  # NOLINT
            GC.gc()

            # Append `second` into the same archive that already holds `first`.
            second = open_format(second_path, "w+"; name = "second!")
            add_axis!(second, "gene", GENE_NAMES)
            set_vector!(second, "gene", "len", Int32[1, 2, 3, 4])
            second = nothing  # NOLINT
            GC.gc()

            # Append a new property to `first` after `second` was written into the same archive.
            first = open_format(first_path, "r+")
            set_vector!(first, "cell", "batch", ["U", "V", "W"])
            first = nothing  # NOLINT
            GC.gc()

            # `first` carries its own axes / properties (including the late append) and none of
            # `second`'s, despite both living in the same archive.
            first = open_format(first_path, "r")
            @test axes_set(first) == Set(["cell"])
            @test vectors_set(first, "cell") == Set(["age", "batch"])
            @test get_vector(first, "cell", "age") == Int32[10, 20, 30]
            @test get_vector(first, "cell", "batch") == ["U", "V", "W"]
            first = nothing  # NOLINT
            GC.gc()

            # `second` is untouched by either write to `first`.
            second = open_format(second_path, "r")
            @test axes_set(second) == Set(["gene"])
            @test vectors_set(second, "gene") == Set(["len"])
            @test get_vector(second, "gene", "len") == Int32[1, 2, 3, 4]
            return nothing
        end
    end

    nested_test("named_from_scalar") do
        # Open a fresh archive without `name = ...`, after a writable open had stored a `name`
        # scalar. The constructor should adopt the stored value as the daf's name.
        mktempdir() do path
            zip_path = path * "/test" * single_daf_suffix
            writer = open_format(zip_path, "w+"; name = "writer!")
            set_scalar!(writer, "name", "stored!")
            writer = nothing  # NOLINT
            GC.gc()

            reopened = open_format(zip_path, "r")
            @test string(reopened) == "ReadOnly $(type_name) stored!.read_only"
            return nothing
        end
    end

    nested_test("empty_crc") do
        mktempdir() do path
            zip_path = path * "/test" * single_daf_suffix
            daf = open_format(zip_path, "w+"; name = "zip!")
            add_axis!(daf, "cell", CELL_NAMES)
            add_axis!(daf, "gene", GENE_NAMES)
            empty_dense_vector!(daf, "gene", "score", Int32) do empty_vector
                empty_vector .= Int32[11, 22, 33, 44]
                return nothing
            end
            empty_dense_matrix!(daf, "cell", "gene", "UMIs", Int16) do empty_matrix
                empty_matrix .= Int16.(UMIS_BY_DEPTH[1])
                return nothing
            end
            empty_sparse_vector!(daf, "gene", "marker", Float32, 2, Int32) do nzind, nzval
                nzind .= Int32[2, 4]
                nzval .= Float32[1.5, 2.5]
                return nothing
            end
            daf = nothing  # NOLINT
            GC.gc()

            reopened = open_format(zip_path, "r")
            @test get_vector(reopened, "gene", "score") == Int32[11, 22, 33, 44]
            @test get_matrix(reopened, "cell", "gene", "UMIs") == Int16.(UMIS_BY_DEPTH[1])
            marker = get_vector(reopened, "gene", "marker")
            @test isapprox(marker[2], 1.5f0)
            @test isapprox(marker[4], 2.5f0)
            @test marker[1] == 0.0f0
            @test marker[3] == 0.0f0
            return nothing
        end
    end

    nested_test("append_only_rejects") do
        nested_test("delete_scalar") do
            mktempdir() do path
                zip_path = path * "/test" * single_daf_suffix
                daf = open_format(zip_path, "w+"; name = "zip!")
                set_scalar!(daf, "depth", 1)
                @test_throws delete_error delete_scalar!(daf, "depth")
                return nothing
            end
        end

        nested_test("overwrite_scalar") do
            mktempdir() do path
                zip_path = path * "/test" * single_daf_suffix
                daf = open_format(zip_path, "w+"; name = "zip!")
                set_scalar!(daf, "depth", 1)
                @test_throws delete_error set_scalar!(daf, "depth", 2; overwrite = true)
                return nothing
            end
        end

        nested_test("delete_axis") do
            mktempdir() do path
                zip_path = path * "/test" * single_daf_suffix
                daf = open_format(zip_path, "w+"; name = "zip!")
                add_axis!(daf, "gene", GENE_NAMES)
                @test_throws delete_error delete_axis!(daf, "gene")
                return nothing
            end
        end

        nested_test("delete_vector") do
            mktempdir() do path
                zip_path = path * "/test" * single_daf_suffix
                daf = open_format(zip_path, "w+"; name = "zip!")
                add_axis!(daf, "gene", GENE_NAMES)
                set_vector!(daf, "gene", "marker", MARKER_GENES_BY_DEPTH[1])
                @test_throws delete_error delete_vector!(daf, "gene", "marker")
                return nothing
            end
        end

        nested_test("delete_matrix") do
            mktempdir() do path
                zip_path = path * "/test" * single_daf_suffix
                daf = open_format(zip_path, "w+"; name = "zip!")
                add_axis!(daf, "cell", CELL_NAMES)
                add_axis!(daf, "gene", GENE_NAMES)
                set_matrix!(daf, "cell", "gene", "UMIs", UMIS_BY_DEPTH[1]; relayout = false)
                @test_throws delete_error delete_matrix!(daf, "cell", "gene", "UMIs"; relayout = false)
                return nothing
            end
        end
    end

    # Populate the archive, decompose its entries back into a directory of the matching
    # directory-form of this format (the `unzip` workflow), and verify the directory format reads
    # the same data, and that it lazily rebuilt the missing metadata sidecar on its first open.
    nested_test("unzip_round_trip") do
        mktempdir() do path
            zip_path = path * "/source" * single_daf_suffix
            writer = open_format(zip_path, "w+"; name = "writer!")
            add_axis!(writer, "cell", CELL_NAMES)
            add_axis!(writer, "gene", GENE_NAMES)
            set_vector!(writer, "gene", "marker", MARKER_GENES_BY_DEPTH[1])
            set_matrix!(writer, "cell", "gene", "UMIs", UMIS_BY_DEPTH[1]; relayout = false)
            writer = nothing  # NOLINT
            GC.gc()

            extracted_path = path * "/extracted" * directory_suffix
            mkpath(extracted_path)
            reader = ZipArchives.ZipReader(read(zip_path))
            for entry_index in 1:ZipArchives.zip_nentries(reader)
                entry_name = ZipArchives.zip_name(reader, entry_index)
                entry_path = "$(extracted_path)/$(entry_name)"
                mkpath(dirname(entry_path))
                write(entry_path, ZipArchives.zip_readentry(reader, entry_index))
            end

            @test !has_consolidated_metadata(extracted_path)  # the archive never carried the consolidated metadata

            directory_daf = open_directory_format(extracted_path, "r+"; name = "extracted!")
            @test has_consolidated_metadata(extracted_path)  # rebuilt by the directory format's ensure-on-open
            @test get_vector(directory_daf, "gene", "marker") == MARKER_GENES_BY_DEPTH[1]
            @test get_matrix(directory_daf, "cell", "gene", "UMIs"; relayout = false) == UMIS_BY_DEPTH[1]
            return nothing
        end
    end

    return nothing
end

nested_test("data") do
    nested_test("memory") do
        daf = MemoryDaf(; name = "memory!")
        @test complete_path(daf) === nothing
        @test daf.name == "memory!"
        @test string(daf) == "MemoryDaf memory!"
        @test string(read_only(daf)) == "ReadOnly MemoryDaf memory!.read_only"
        @test string(read_only(daf; name = "read-only memory!")) == "ReadOnly MemoryDaf read-only memory!"
        @test description(daf) == """
            name: memory!
            type: MemoryDaf
            """
        @test description(read_only(daf)) == """
            name: memory!.read_only
            type: ReadOnly
            base: MemoryDaf memory!
            """
        @test description(read_only(daf); deep = true) == """
            name: memory!.read_only
            type: ReadOnly
            base:
              name: memory!
              type: MemoryDaf
            """
        test_format(daf)
        return nothing
    end

    # A function is compiled once for all the formats of an abstract `Daf` type, and once for each concrete format.
    nested_test("unspecialized_types") do
        @test is_unspecialized_type(DafReader)
        @test is_unspecialized_type(DafWriter)
        @test !is_unspecialized_type(MemoryDaf)
    end

    # Checking the names of a named vector or matrix doesn't copy them. The first overwrite compiles what it calls.
    nested_test("named_writes") do
        daf = MemoryDaf(; name = "memory!")
        cell_names = ["c$(index)" for index in 1:100_000]
        add_axis!(daf, "cell", cell_names)
        add_axis!(daf, "gene", ["g1", "g2"])

        nested_test("vector") do
            set_vector!(daf, "cell", "base", zeros(Float32, 100_000))
            nested_test("own") do
                vector = NamedArray(zeros(Float32, 100_000); names = (cell_names,), dimnames = ("cell",))
                @test set_vector!(daf, "cell", "copy", vector) === nothing
                set_vector!(daf, "cell", "copy", vector; overwrite = true)
                @test @allocated(set_vector!(daf, "cell", "copy", vector; overwrite = true)) < 100_000
            end
            nested_test("cached") do
                vector = get_vector(daf, "cell", "base")
                @test set_vector!(daf, "cell", "copy", vector) === nothing
                set_vector!(daf, "cell", "copy", vector; overwrite = true)
                @test @allocated(set_vector!(daf, "cell", "copy", vector; overwrite = true)) < 100_000
            end
            nested_test("chain") do
                chain = chain_writer([daf]; name = "chain!")
                vector = get_vector(chain, "cell", "base")
                @test set_vector!(chain, "cell", "copy", vector) === nothing
                set_vector!(chain, "cell", "copy", vector; overwrite = true)
                @test @allocated(set_vector!(chain, "cell", "copy", vector; overwrite = true)) < 100_000
            end
            nested_test("view") do
                nested_test("identity") do
                    view = viewer(daf; axes = ["cell" => "="], data = [VIEW_ALL_VECTORS])
                    default = get_vector(view, "cell", "base")
                    @test get_vector(view, "cell", "missing"; default) == default
                end
                nested_test("masked") do
                    set_vector!(daf, "cell", "is_kept", [index <= 10 for index in 1:100_000])
                    view = viewer(daf; axes = ["cell" => "@ cell [ is_kept ]"], data = [VIEW_ALL_VECTORS])
                    default = get_vector(view, "cell", "base")
                    @test get_vector(view, "cell", "missing"; default) == default
                end
            end
        end

        nested_test("matrix") do
            set_matrix!(daf, "cell", "gene", "base", zeros(Float32, 100_000, 2); relayout = false)
            nested_test("own") do
                matrix = NamedArray(
                    zeros(Float32, 100_000, 2);
                    names = (cell_names, ["g1", "g2"]),
                    dimnames = ("cell", "gene"),
                )
                @test set_matrix!(daf, "cell", "gene", "copy", matrix; relayout = false) === nothing
                set_matrix!(daf, "cell", "gene", "copy", matrix; overwrite = true, relayout = false)
                n_bytes =
                    @allocated(set_matrix!(daf, "cell", "gene", "copy", matrix; overwrite = true, relayout = false))
                @test n_bytes < 100_000
            end
            nested_test("cached") do
                matrix = get_matrix(daf, "cell", "gene", "base")
                @test set_matrix!(daf, "cell", "gene", "copy", matrix; relayout = false) === nothing
                set_matrix!(daf, "cell", "gene", "copy", matrix; overwrite = true, relayout = false)
                n_bytes =
                    @allocated(set_matrix!(daf, "cell", "gene", "copy", matrix; overwrite = true, relayout = false))
                @test n_bytes < 100_000
            end
        end
    end

    # Writing a vector of `String` doesn't copy it. The first overwrite compiles what it calls.
    nested_test("string_writes") do
        daf = MemoryDaf(; name = "memory!")
        add_axis!(daf, "cell", ["c$(index)" for index in 1:100_000])
        vector = ["v$(index)" for index in 1:100_000]
        @test set_vector!(daf, "cell", "value", vector) === nothing
        set_vector!(daf, "cell", "value", vector; overwrite = true)
        @test @allocated(set_vector!(daf, "cell", "value", vector; overwrite = true)) < 100_000
    end

    # Listing the matrices doesn't build the axis dictionaries, unless a matrix name may be a tensor matrix.
    nested_test("matrices_without_tensors") do
        mktempdir() do path
            writer = FilesDaf(path * "/daf", "w+"; name = "files!")
            add_axis!(writer, "cell", ["c$(index)" for index in 1:100_000])
            add_axis!(writer, "gene", ["g1", "g2"])
            set_matrix!(writer, "cell", "gene", "UMIs", zeros(Float32, 100_000, 2); relayout = false)
            matrices_set(FilesDaf(path * "/daf", "r"; name = "warm!"), "cell", "gene")
            reader = FilesDaf(path * "/daf", "r"; name = "files!")
            @test @allocated(matrices_set(reader, "cell", "gene")) < 1_000_000
            @test matrices_set(reader, "cell", "gene") == Set(["UMIs"])
            return nothing
        end
    end

    # The index vector of an axis doesn't look up its entries, and is `UInt32`, whatever the axis length.
    nested_test("index_vector") do
        daf = MemoryDaf(; name = "memory!")
        add_axis!(daf, "cell", ["c$(index)" for index in 1:100_000])
        add_axis!(daf, "metacell", ["m$(index)" for index in 1:300])
        add_axis!(daf, "type", ["t$(index)" for index in 1:3])
        set_vector!(daf, "cell", "metacell", ["m$(1 + index % 300)" for index in 1:100_000])
        set_vector!(daf, "metacell", "type", ["t$(1 + index % 3)" for index in 1:300])
        @test get_vector(daf, "cell", "index") == 1:100_000
        @test @allocated(get_vector(daf, "cell", "index")) < 100_000
        @test eltype(get_vector(daf, "cell", "index")) == UInt32
        @test eltype(get_vector(daf, "metacell", "index")) == UInt32
        @test eltype(get_vector(daf, "type", "index")) == UInt32
        @test vector_metadata(daf, "cell", "index").eltype == UInt32
        @test vector_metadata(daf, "type", "index").eltype == UInt32
        @test eltype(daf["@ cell : metacell : index"]) == UInt32
        @test eltype(daf["@ cell : metacell : type : index"]) == UInt32
        @test daf["@ cell : metacell : type : index"] == [1 + (1 + index % 300) % 3 for index in 1:100_000]
    end

    # The dictionary of an axis maps its entries to `UInt32` indices, whatever the axis length.
    nested_test("axis_dict_type") do
        daf = MemoryDaf(; name = "memory!")
        add_axis!(daf, "cell", ["c$(index)" for index in 1:100_000])
        add_axis!(daf, "metacell", ["m$(index)" for index in 1:300])
        add_axis!(daf, "type", ["t$(index)" for index in 1:3])
        set_vector!(daf, "cell", "metacell", ["m$(1 + index % 300)" for index in 1:100_000])
        @test valtype(axis_dict(daf, "cell")) == UInt32
        @test valtype(axis_dict(daf, "metacell")) == UInt32
        @test valtype(axis_dict(daf, "type")) == UInt32
        @test valtype(get_vector(daf, "cell", "metacell").dicts[1]) == UInt32
        @test axis_indices(daf, "metacell", ["m7", "m300"]) == [7, 300]
        @test eltype(axis_indices(daf, "metacell", ["m7", "m300"])) == UInt32
        @test axis_indices(daf, "metacell", ["m7", ""]; allow_empty = true) isa Vector{UInt32}
        @test get_vector(daf, "cell", "metacell")["c299"] == "m300"
    end

    # Adding an axis caches the dictionary built while checking that its entries are unique.
    nested_test("add_axis_dict") do
        cell_names = ["c$(index)" for index in 1:100_000]
        nested_test("memory") do
            daf = MemoryDaf(; name = "memory!")
            add_axis!(daf, "warm", ["w"])
            axis_dict(daf, "warm")
            add_axis!(daf, "cell", cell_names)
            @test @allocated(axis_dict(daf, "cell")) < 100_000
        end
        nested_test("chain") do
            chain = chain_writer([MemoryDaf(; name = "memory!")]; name = "chain!")
            add_axis!(chain, "warm", ["w"])
            axis_dict(chain, "warm")
            add_axis!(chain, "cell", cell_names)
            @test @allocated(axis_dict(chain, "cell")) < 100_000
        end
    end

    nested_test("contract") do
        daf = MemoryDaf(; name = "memory!")
        contract = Contract(;
            axes = [
                "cell" => (OptionalOutput, "cell"),
                "gene" => (OptionalOutput, "gene"),
                "long" => (OptionalOutput, "long"),
            ],
            data = [
                "depth" => (OptionalOutput, StorageScalar, "depth"),
                "version" => (OptionalOutput, StorageScalar, "version"),
                ("long", "mask") => (OptionalOutput, Bool, "mask"),
                ("long", "value") => (OptionalOutput, AbstractString, "value"),
                ("long", "gene", "mask") => (OptionalOutput, Bool, "value"),
                ("long", "gene", "value") => (OptionalOutput, AbstractString, "value"),
                ("gene", "marker") => (OptionalOutput, Bool, "is marker"),
                ("gene", "noisy") => (OptionalOutput, Bool, "is noisy"),
                ("cell", "type") => (OptionalOutput, AbstractString, "type"),
                ("cell", "gene", "UMIs") => (OptionalOutput, StorageReal, "UMIs"),
                ("cell", "gene", "value") => (OptionalOutput, AbstractString, "value"),
                ("cell", "gene", "LogUMIs") => (OptionalOutput, StorageReal, "LogUMIs"),
                ("cell", "cell", "outgoing_edges") => (OptionalOutput, StorageReal, "UMIs"),
            ],
        )
        contract_daf = contractor("computation", contract, daf; overwrite = true)
        @test contract_daf.name == "memory!.for.computation"
        @test string(contract_daf) == "Contract MemoryDaf memory!.for.computation"
        test_format(contract_daf)
        return nothing
    end

    nested_test("h5df") do
        nested_test("strided_views") do
            mktempdir() do path
                daf = H5df(path * "/test.h5df", "w+"; name = "h5df!")
                add_axis!(daf, "cell", ["A", "B", "C"])
                add_axis!(daf, "gene", ["X", "Y"])
                values = Float64.(1:6)
                set_vector!(daf, "cell", "score", view(values, 1:2:6))
                @test get_vector(daf, "cell", "score") == [1.0, 3.0, 5.0]
                matrix = Float64[row + 10 * column for row in 1:6, column in 1:4]
                set_matrix!(daf, "cell", "gene", "level", view(matrix, 1:2:6, 1:2:4); relayout = false)
                @test get_matrix(daf, "cell", "gene", "level"; relayout = false) == matrix[1:2:6, 1:2:4]
                return nothing
            end
        end

        nested_test("held_after_overwrite") do
            mktempdir() do path
                daf = H5df(path * "/test.h5df", "w+"; name = "h5df!")
                add_axis!(daf, "cell", ["c$(index)" for index in 1:100_000])
                values = Float64.(1:100_000)
                set_vector!(daf, "cell", "score", values)
                score = get_vector(daf, "cell", "score")
                GC.gc()
                set_vector!(daf, "cell", "score", zeros(Float64, 100_000); overwrite = true)
                set_vector!(daf, "cell", "other", fill(-1.0, 100_000))
                @test score == values
                return nothing
            end
        end

        nested_test("invalid") do
            mktempdir() do path
                h5open(path * "/test.h5df", "w") do h5file
                    @test_throws "invalid mode: a" H5df(h5file, "a")
                    println("Ignore the following warning:")
                    @test_throws "not a daf data set: HDF5.File: (read-write) $(path)/test.h5df" H5df(h5file)
                    println("Ignore the following warning:")
                    @test_logs (
                        :warn,
                        """
                        unsafe HDF5 file alignment for Daf: (1, 1)
                        the safe HDF5 file alignment is: (1, 8)
                        note that unaligned data is inefficient,
                        and will break the empty_* functions;
                        to force the alignment, create the file using:
                        h5open(...;fapl=HDF5.FileAccessProperties(;alignment=(1,8))
                        """,
                    ) H5df(h5file, "w+"; name = "h5df!")
                    delete_object(h5file, "daf")
                    h5file["daf"] = [UInt(2), UInt(0)]
                    @test_throws chomp("""
                                 incompatible format version: 2.0
                                 the code supports version: 1.1
                                 in daf data: HDF5.File: (read-write) $(path)/test.h5df
                                 """) H5df(h5file; name = "version!")
                end
                empty_group_path = path * "/eg.h5dfs#/"
                @test_throws "empty group name after '#/' in H5df path: $(empty_group_path)" H5df(empty_group_path)
            end
        end

        nested_test("root") do
            mktempdir() do path
                daf = H5df("$(path)/test.h5df", "w+"; name = "h5df!")
                @test daf.name == "h5df!"
                @test complete_path(daf) == abspath(path) * "/test.h5df"
                @test string(daf) == "H5df h5df!"
                @test string(read_only(daf)) == "ReadOnly H5df h5df!.read_only"
                @test string(read_only(daf; name = "renamed!")) == "ReadOnly H5df renamed!"
                @test description(daf) == """
                    name: h5df!
                    type: H5df
                    root: HDF5.File: (read-write) $(path)/test.h5df
                    mode: w+
                    """
                test_format(daf)
                daf = H5df(path * "/test.h5df", "r+")
                @test occursin(Regex("^\\Q$(path)/test.h5df\\E(#[0-9]+)?\$"), daf.name)
                @test string(daf) == "H5df $(daf.name)"
                return nothing
            end
        end

        nested_test("nested") do
            mktempdir() do path
                h5open(path * "/test.h5dfs", "w"; fapl = HDF5.FileAccessProperties(; alignment = (1, 8))) do h5file
                    HDF5.create_group(h5file, "root")
                    return nothing
                end

                daf = H5df(path * "/test.h5dfs#/root", "w")
                @test complete_path(daf) == abspath(path) * "/test.h5dfs#/root"
                @test occursin(Regex("^\\Q$(path)/test.h5dfs#/root\\E(#[0-9]+)?\$"), daf.name)
                @test string(daf) == "H5df $(daf.name)"
                @test occursin(Regex("^ReadOnly H5df \\Q$(daf.name).read_only\\E(#[0-9]+)?\$"), string(read_only(daf)))
                @test string(read_only(daf; name = "renamed!")) == "ReadOnly H5df renamed!"
                @test description(daf) == """
                    name: $(daf.name)
                    type: H5df
                    root: HDF5.Group: /root (file: $(path)/test.h5dfs)
                    mode: w+
                    """
                test_format(daf)

                h5open(path * "/test.h5dfs", "r+"; fapl = HDF5.FileAccessProperties(; alignment = (1, 8))) do h5file
                    attributes(h5file["root"])["will_be_deleted"] = 1
                    @test length(attributes(h5file["root"])) == 1

                    h5file["root/scalars/name"] = "h5df!"
                    daf = H5df(h5file["root"], "r")
                    @test daf.name == "h5df!.read_only"

                    daf = H5df(h5file["root"], "w"; name = "h5df!")
                    @test daf.name == "h5df!"
                    @test string(daf) == "H5df h5df!"
                    @test length(attributes(h5file["root"])) == 0
                    return nothing
                end

                return nothing
            end
        end
    end

    nested_test("files") do
        nested_test("invalid") do
            mktempdir() do path
                @test_throws "invalid mode: a" FilesDaf(path, "a")
                write("$(path)/file", "")
                @test_throws "not a directory: $path/file" FilesDaf("$(path)/file")
                @test_throws "not a daf directory: $path" FilesDaf(path)
                open("$(path)/daf.json", "w") do file
                    println(file, "{\"version\":[2,0]}")
                    return nothing
                end
                @test_throws chomp("""
                             incompatible format version: 2.0
                             the code supports version: 1.2
                             in daf directory: $(path)
                             """) FilesDaf(path; name = "version!")
            end
        end

        nested_test("legacy_v1_0") do
            mktempdir() do path
                # The v1.1 reader detects the legacy schema by shape and routes through the same flat-mmap code path.
                mkpath("$(path)/scalars")
                write_legacy_v1_0_daf() do key, bytes
                    mkpath(dirname("$(path)/$(key)"))
                    write("$(path)/$(key)", bytes)
                    return nothing
                end

                verify_legacy_v1_0_daf(FilesDaf(path; name = "legacy!"))

                nested_test("http") do
                    with_served_directory(path) do url
                        verify_legacy_v1_0_daf(HttpDaf(url; name = "legacy!"))
                        return nothing
                    end
                    return nothing
                end
            end
        end

        nested_test("current_marker") do
            mktempdir() do path
                # Even when no packed properties are written, `daf.json` records the current version.
                FilesDaf(path, "w+"; name = "fresh!")
                @test JSON.parsefile("$(path)/daf.json")["version"] == [1, 2]
            end
        end

        # A `BitArray` is stored one byte per element, so it reads back the same.
        nested_test("bits") do
            mktempdir() do path
                daf = FilesDaf(path * "/bits", "w+"; name = "bits!")
                add_axis!(daf, "cell", CELL_NAMES)
                add_axis!(daf, "gene", GENE_NAMES)
                set_vector!(daf, "cell", "is_good", BitVector([true, false, true]))
                set_matrix!(daf, "cell", "gene", "is_high", BitMatrix(MASKS_BY_DEPTH[1]); relayout = false)
                reopened = FilesDaf(path * "/bits", "r"; name = "reopened!")
                @test get_vector(reopened, "cell", "is_good") == [true, false, true]
                @test get_matrix(reopened, "cell", "gene", "is_high"; relayout = false) == MASKS_BY_DEPTH[1]
                return nothing
            end
        end

        nested_test("root") do
            mktempdir() do path
                path = path * "/test"
                daf = FilesDaf(path, "w+"; name = "files!")
                @test complete_path(daf) == abspath(path)
                @test daf.name == "files!"
                @test string(daf) == "FilesDaf files!"
                @test string(read_only(daf)) == "ReadOnly FilesDaf files!.read_only"
                @test string(read_only(daf; name = "renamed!")) == "ReadOnly FilesDaf renamed!"
                @test description(daf) == """
                    name: files!
                    type: FilesDaf
                    path: $(path)
                    mode: w+
                    """
                test_format(daf)
                mkdir(path * "/deleted")
                daf = FilesDaf(path, "r")
                @test occursin(Regex("^\\Q$(path)\\E(#[0-9]+)?\\.read_only(#[0-9]+)?\$"), daf.name)
                write(path * "/scalars/name.json", "{\"type\":\"String\",\"value\":\"files!\"}\n")
                report_modified!(path * "/scalars")
                daf = FilesDaf(path, "r")
                @test isdir(path * "/deleted")
                @test string(daf) == "ReadOnly FilesDaf files!.read_only"
                daf = FilesDaf(path, "w"; name = "empty!")
                @test string(daf) == "FilesDaf empty!"
                @test !ispath(path * "/deleted")
                return nothing
            end
        end

        nested_test("metadata.json") do
            mktempdir() do path
                path = path * "/test"
                daf = FilesDaf(path, "w+"; name = "meta!")
                set_scalar!(daf, "version", "1.0")
                add_axis!(daf, "cell", CELL_NAMES)
                add_axis!(daf, "gene", GENE_NAMES)
                set_vector!(daf, "gene", "is_marker", MARKER_GENES_BY_DEPTH[1])
                set_vector!(daf, "cell", "type", CELL_TYPES_BY_DEPTH[1])
                set_matrix!(daf, "cell", "gene", "UMIs", UMIS_BY_DEPTH[1])
                empty_dense_vector!(daf, "cell", "score", Float32) do vector
                    vector .= Float32[1.0, 2.0, 3.0]
                    return nothing
                end
                empty_sparse_vector!(daf, "gene", "counts", Int32, 2, Int32) do nzind, nzval
                    nzind .= Int32[1, 3]
                    nzval .= Int32[10, 20]
                    return nothing
                end

                # Every per-property `.json` sidecar's content (without trailing newline) must equal the corresponding
                # entry in `metadata.json`. Axes are present as `axes/<name>` entries with `{format,n_entries}`
                # descriptors (no per-axis sidecar on disk).
                metadata = JSON.parse(read("$(path)/metadata.json", String))
                @test metadata isa AbstractDict
                expected_keys = Set{String}()
                for (root, _, filenames) in walkdir(path)
                    for filename in filenames
                        if endswith(filename, ".json") && filename != "metadata.json" && filename != "daf.json"
                            relative = relpath("$(root)/$(filename)", path)
                            push!(expected_keys, chop(String(relative); tail = 5))
                        end
                    end
                end
                push!(expected_keys, "axes/cell", "axes/gene")
                @test Set(keys(metadata)) == expected_keys

                for key in keys(metadata)
                    if startswith(key, "axes/")
                        descriptor = metadata[key]
                        @test descriptor["format"] == "axis"
                        @test descriptor["n_entries"] isa Integer
                    else
                        sidecar_bytes = read("$(path)/$(key).json")
                        if !isempty(sidecar_bytes) && sidecar_bytes[end] == UInt8('\n')
                            sidecar_bytes = sidecar_bytes[1:(end - 1)]
                        end
                        @test JSON.parse(String(sidecar_bytes)) == metadata[key]
                    end
                end
                @test metadata["axes/cell"]["n_entries"] == length(CELL_NAMES)
                @test metadata["axes/gene"]["n_entries"] == length(GENE_NAMES)

                delete_vector!(daf, "cell", "type")
                metadata_after_delete = JSON.parse(read("$(path)/metadata.json", String))
                @test !haskey(metadata_after_delete, "vectors/cell/type")

                delete_axis!(daf, "gene")
                metadata_after_axis = JSON.parse(read("$(path)/metadata.json", String))
                @test !haskey(metadata_after_axis, "axes/gene")
                @test !haskey(metadata_after_axis, "vectors/gene/is_marker")
                @test !haskey(metadata_after_axis, "vectors/gene/counts")
                @test !haskey(metadata_after_axis, "matrices/cell/gene/UMIs")
                @test haskey(metadata_after_axis, "axes/cell")

                rm("$(path)/metadata.json")
                FilesDaf(path, "r+")
                @test isfile("$(path)/metadata.json")
                rebuilt = JSON.parse(read("$(path)/metadata.json", String))
                @test Set(keys(rebuilt)) == Set(keys(metadata_after_axis))

                return nothing
            end
        end

        nested_test("http") do
            mktempdir() do path
                files_path = path * "/served.daf"
                writer = FilesDaf(files_path, "w+"; name = "served!")
                populate_served_daf!(writer)

                with_served_directory(files_path) do url
                    nested_test("invalid_url") do
                        @test_throws "not an HTTP(S) URL: file:///tmp" HttpDaf("file:///tmp")
                        return nothing
                    end

                    nested_test("get_failed") do
                        @test_throws "for URL: http://localhost:1/daf.json" HttpDaf("http://localhost:1")
                        return nothing
                    end

                    nested_test("not_a_daf") do
                        bad_url = "$(url)/nonexistent"
                        @test_throws "HTTP GET non-200 status: 404" HttpDaf(bad_url)
                        return nothing
                    end

                    nested_test("open") do
                        daf = HttpDaf(url)
                        @test string(daf) == "HttpDaf served!"
                        @test complete_path(daf) == url
                        @test description(daf; cache = true) isa AbstractString
                        @test DataAxesFormats.Readers.is_leaf(daf)
                        @test DataAxesFormats.Readers.is_leaf(typeof(daf))
                        return nothing
                    end

                    test_served_read_only(() -> HttpDaf(url))

                    nested_test("named") do
                        daf = HttpDaf(url; name = "override!")
                        @test string(daf) == "HttpDaf override!"
                        return nothing
                    end

                    nested_test("empty_cache") do
                        daf = HttpDaf(url; name = "cached!")
                        @test get_vector(daf, "cell", "score") == Float32[1.0, 2.0, 3.0]
                        empty_cache!(daf)
                        @test get_vector(daf, "cell", "score") == Float32[1.0, 2.0, 3.0]
                        return nothing
                    end
                    return nothing
                end
                return nothing
            end
        end

        nested_test("http_held_arrays") do
            mktempdir() do path
                files_path = path * "/served.daf"
                writer = FilesDaf(files_path, "w+"; name = "served!")
                add_axis!(writer, "cell", ["c$(index)" for index in 1:512])
                add_axis!(writer, "gene", ["g$(index)" for index in 1:64])
                vector = Float64.(1:512)
                matrix = Float64[row + 1000 * column for row in 1:512, column in 1:64]
                set_vector!(writer, "cell", "score", vector)
                set_matrix!(writer, "cell", "gene", "level", matrix; relayout = false)

                with_served_directory(files_path) do url
                    daf = HttpDaf(url; name = "held!")
                    score = get_vector(daf, "cell", "score")
                    level = get_matrix(daf, "cell", "gene", "level"; relayout = false)
                    empty_cache!(daf)
                    reuse_freed_memory(sizeof(vector))
                    reuse_freed_memory(sizeof(matrix))
                    @test score == vector
                    @test level == matrix
                    return nothing
                end
                return nothing
            end
        end

        nested_test("http_incompatible_version") do
            mktempdir() do path
                write("$(path)/daf.json", "{\"version\":[99,0]}\n")
                write("$(path)/metadata.json", "{}")
                with_served_directory(path) do url
                    @test_throws chomp("""
                                 incompatible format version: 99.0
                                 the code supports version: 1.2
                                 in daf HTTP data set: $(url)
                                 """) HttpDaf(url)
                    return nothing
                end
                return nothing
            end
        end

        nested_test("http_default_name") do
            mktempdir() do path
                files_path = path * "/unnamed.daf"
                FilesDaf(files_path, "w+"; name = "unnamed!")
                with_served_directory(files_path) do url
                    daf = HttpDaf(url)
                    @test string(daf) == "HttpDaf $(url)"
                    return nothing
                end
                return nothing
            end
        end

        nested_test("http_chunked") do
            mktempdir() do path
                n_rows = 4096
                n_columns = 4
                score_vector = Float32[index for index in 1:n_rows]
                umis_matrix = Float32[
                    (row_index - 1) * n_columns + column_index for row_index in 1:n_rows, column_index in 1:n_columns
                ]
                column_pointers = Int32[1 + (column_index - 1) * n_rows for column_index in 1:(n_columns + 1)]
                row_indices = Int32[((position - 1) % n_rows) + 1 for position in 1:(n_columns * n_rows)]
                nz_values = Float32[position for position in 1:(n_columns * n_rows)]
                sparse_umis =
                    SparseMatrixCSC{Float32, Int32}(n_rows, n_columns, column_pointers, row_indices, nz_values)
                sparse_mask = SparseMatrixCSC{Bool, Int32}(
                    n_rows,
                    n_columns,
                    column_pointers,
                    row_indices,
                    fill(true, n_columns * n_rows),
                )

                function populate!(writer::FilesDaf)::Nothing
                    add_axis!(writer, "row", ["r$(index)" for index in 1:n_rows])
                    add_axis!(writer, "col", ["c$(index)" for index in 1:n_columns])
                    set_vector!(writer, "row", "score", score_vector)
                    set_matrix!(writer, "row", "col", "umis", umis_matrix; relayout = false)
                    set_matrix!(writer, "row", "col", "sparse_umis", sparse_umis; relayout = false)
                    set_matrix!(writer, "row", "col", "sparse_mask", sparse_mask; relayout = false)
                    return nothing
                end

                function check_served(daf::HttpDaf)::Nothing
                    @test collect(get_vector(daf, "row", "score")) == score_vector
                    @test Matrix(get_matrix(daf, "row", "col", "umis")) == umis_matrix
                    sparse_umis_named = get_matrix(daf, "row", "col", "sparse_umis")
                    @test SparseMatrixCSC(parent(parent(sparse_umis_named))) == sparse_umis
                    sparse_mask_named = get_matrix(daf, "row", "col", "sparse_mask")
                    @test SparseMatrixCSC(parent(parent(sparse_mask_named))) == sparse_mask
                    return nothing
                end

                nested_test("flat") do
                    flat_path = path * "/flat.daf"
                    writer = FilesDaf(flat_path, "w+"; name = "flat!", packed = false)
                    populate!(writer)
                    with_served_directory(flat_path) do url
                        check_served(HttpDaf(url))
                        return nothing
                    end
                    return nothing
                end

                nested_test("packed") do
                    packed_path = path * "/packed.daf"
                    writer = FilesDaf(packed_path, "w+"; name = "packed!", packed = true)
                    populate!(writer)
                    with_served_directory(packed_path) do url
                        check_served(HttpDaf(url))
                        return nothing
                    end
                    return nothing
                end

                # A packed dense vector whose length is not a multiple of the chunk size produces a partial-edge
                # chunk: the v3 shard decoder allocates a full-sized chunk, decodes, then trims to the actual
                # tail extent. Reading the full vector forces the partial-edge decode path.
                nested_test("packed_partial_edge") do
                    partial_path = path * "/partial.daf"
                    writer = FilesDaf(partial_path, "w+"; name = "partial!", packed = true)
                    n_elements = 2500
                    partial_vector = Float32[index for index in 1:n_elements]
                    add_axis!(writer, "cell", ["c$(index)" for index in 1:n_elements])
                    set_vector!(writer, "cell", "score", partial_vector)
                    with_served_directory(partial_path) do url
                        daf = HttpDaf(url)
                        @test collect(get_vector(daf, "cell", "score")) == partial_vector
                        return nothing
                    end
                    return nothing
                end

                # A packed sparse matrix wide enough for its `colptr` to itself be a packed shard
                # (`(n_columns + 1) * sizeof(indtype)` >= `DAF_PACKED_TARGET_CHUNK_KB * 1024`) triggers the
                # packed-component branch of `read_sparse_component_materialized` on the HTTP side. The same
                # branch fires for any packed component the caller wants eagerly materialised (e.g. a sparse
                # string vector's `nzind`).
                nested_test("packed_wide_sparse_matrix") do
                    wide_path = path * "/wide.daf"
                    writer = FilesDaf(wide_path, "w+"; name = "wide!", packed = true)
                    wide_n_rows = 32
                    wide_n_columns = 2500
                    wide_column_pointers =
                        Int32[1 + (column_index - 1) * wide_n_rows for column_index in 1:(wide_n_columns + 1)]
                    wide_row_indices =
                        Int32[((position - 1) % wide_n_rows) + 1 for position in 1:(wide_n_columns * wide_n_rows)]
                    wide_nz_values = Float32[position for position in 1:(wide_n_columns * wide_n_rows)]
                    wide_sparse = SparseMatrixCSC{Float32, Int32}(
                        wide_n_rows,
                        wide_n_columns,
                        wide_column_pointers,
                        wide_row_indices,
                        wide_nz_values,
                    )
                    add_axis!(writer, "row", ["r$(index)" for index in 1:wide_n_rows])
                    add_axis!(writer, "col", ["c$(index)" for index in 1:wide_n_columns])
                    set_matrix!(writer, "row", "col", "wide", wide_sparse; relayout = false)
                    with_served_directory(wide_path) do url
                        daf = HttpDaf(url)
                        named = get_matrix(daf, "row", "col", "wide")
                        @test SparseMatrixCSC(parent(parent(named))) == wide_sparse
                        return nothing
                    end
                    return nothing
                end

                # Pre-cache the middle chunk of a 3-chunk striped vector, by reading part of it, then read the full
                # range so that the missing chunks straddle the cached one. The coalescer sees non-contiguous missing
                # offsets; with `DAF_HTTP_MAX_COALESCE_GAP_KB = 0` the gap exceeds the threshold and the span is split
                # into separate Range GETs.
                nested_test("coalesce_gap_split") do
                    gap_path = path * "/gap.daf"
                    writer = FilesDaf(gap_path, "w+"; name = "gap!", packed = false)
                    n_gap_elements = 6144
                    gap_vector = Float32[index for index in 1:n_gap_elements]
                    add_axis!(writer, "cell", ["c$(index)" for index in 1:n_gap_elements])
                    set_vector!(writer, "cell", "score", gap_vector)
                    with_served_directory(gap_path) do url
                        saved_gap_kb = DataAxesFormats.PackedFormat.DAF_HTTP_MAX_COALESCE_GAP_KB
                        try
                            DataAxesFormats.PackedFormat.DAF_HTTP_MAX_COALESCE_GAP_KB = 0
                            daf = HttpDaf(url)
                            vector = get_vector(daf, "cell", "score")
                            wrapped = parent(parent(vector))
                            @test wrapped[2050:4095] == gap_vector[2050:4095]
                            @test wrapped[1:n_gap_elements] == gap_vector
                        finally
                            DataAxesFormats.PackedFormat.DAF_HTTP_MAX_COALESCE_GAP_KB = saved_gap_kb
                        end
                        return nothing
                    end
                    return nothing
                end

                return nothing
            end
        end
    end

    nested_test("zip") do
        # A sparse property is mapped only if all of its components are.
        nested_test("cache_groups") do
            combine_cache_groups = DataAxesFormats.ZipFormat.combine_cache_groups
            MappedData = DataAxesFormats.Formats.MappedData
            MemoryData = DataAxesFormats.Formats.MemoryData
            @test combine_cache_groups(MappedData, MappedData) == MappedData
            @test combine_cache_groups(MappedData, MemoryData) == MemoryData
            @test combine_cache_groups(MemoryData, MappedData) == MemoryData
        end

        nested_test("invalid") do
            mktempdir() do path
                @test_throws "invalid mode: a" ZipDaf(path * "/test.daf.zip", "a")
                @test_throws "no such file: $(abspath(path * "/missing.daf.zip"))" ZipDaf(
                    path * "/missing.daf.zip",
                    "r+",
                )

                bogus_path = path * "/bogus.foo"
                @test_throws "can't parse as ZipDaf path: $(bogus_path)" ZipDaf(bogus_path)

                empty_group_path = path * "/eg.dafs.zip#/"
                @test_throws "empty group name after '#/' in ZipDaf path: $(empty_group_path)" ZipDaf(empty_group_path)

                bare_dafs_path = path * "/bare.dafs.zip"
                @test_throws "missing '#/<group>' in plural ZipDaf path: $(bare_dafs_path)" ZipDaf(bare_dafs_path)

                singular_with_group_path = path * "/singular.daf.zip#/oops"
                @test_throws "can't address a sub-daf in a singular ZipDaf path" ZipDaf(singular_with_group_path)

                sub_zip = path * "/sub.dafs.zip#/root"
                ZipDaf(sub_zip, "w+")
                @test_throws "can't truncate a sub-daf inside a ZipDaf; the ZIP backend is append-only" ZipDaf(
                    sub_zip,
                    "w",
                )

                version_path = path * "/version.daf.zip"
                ZipDaf(version_path, "w+")
                version_store = MmapZipStore(abspath(version_path); writable = true)
                try
                    remove_entries_from_central_directory!(version_store, String["daf.json"])
                    version_store["daf.json"] = Vector{UInt8}("{\"version\":[2,0]}\n")
                finally
                    close(version_store)
                end
                GC.gc()
                @test_throws chomp("""
                             incompatible format version: 2.0
                             the code supports version: 1.2
                             in daf zip archive: $(abspath(version_path))
                             """) ZipDaf(version_path; name = "version!")

                empty_zip_path = path * "/empty.daf.zip"
                close(MmapZipStore(abspath(empty_zip_path); writable = true, create = true))
                GC.gc()
                @test_throws "not a daf data set: $(abspath(empty_zip_path))" ZipDaf(empty_zip_path)
            end
        end

        test_zip_backed_format(;
            open_format = ZipDaf,
            type_name = "ZipDaf",
            single_daf_suffix = ".daf.zip",
            multi_dafs_suffix = ".dafs.zip",
            delete_error = "ZipDaf is append-only",
            open_directory_format = FilesDaf,
            directory_suffix = ".daf",
            has_consolidated_metadata = path -> isfile("$(path)/metadata.json"),
        )

        nested_test("legacy_v1_0") do
            mktempdir() do path
                # The v1.1 reader detects the legacy schema by shape and routes through the same flat-mmap code path.
                zip_path = path * "/legacy.daf.zip"
                store = MmapZipStore(zip_path; writable = true, create = true)
                write_legacy_v1_0_daf() do key, bytes
                    store[key] = bytes
                    return nothing
                end
                close(store)
                GC.gc()

                return verify_legacy_v1_0_daf(ZipDaf(zip_path; name = "legacy!"))
            end
        end

        nested_test("strip_files_daf_sidecars") do
            # Build a FilesDaf directory (which writes the consolidated `metadata.json`), bundle its tree into a
            # fresh archive (the `zip -r` workflow), and verify ZipDaf strips the sidecar from the central directory
            # on first writable open. After the strip, an unzip of the resulting archive produces a directory whose
            # next FilesDaf open will rebuild `metadata.json` from the per-property sidecars.
            mktempdir() do path
                files_path = path * "/source.daf"
                files_daf = FilesDaf(files_path, "w+"; name = "source!")
                add_axis!(files_daf, "cell", CELL_NAMES)
                set_vector!(files_daf, "cell", "type", CELL_TYPES_BY_DEPTH[1])

                @test isfile(files_path * "/metadata.json")

                zip_path = path * "/bundled.daf.zip"
                store = MmapZipStore(abspath(zip_path); writable = true, create = true)
                try
                    for (root, _, filenames) in walkdir(files_path)
                        for filename in filenames
                            full_path = "$(root)/$(filename)"
                            relative_path = relpath(full_path, files_path)
                            store[relative_path] = read(full_path)
                        end
                    end
                finally
                    close(store)
                end
                GC.gc()

                names_before = Set(ZipArchives.zip_names(ZipArchives.ZipReader(read(zip_path))))
                @test "metadata.json" in names_before

                ZipDaf(zip_path, "r+"; name = "bundled!")
                GC.gc()

                names_after = Set(ZipArchives.zip_names(ZipArchives.ZipReader(read(zip_path))))
                @test !("metadata.json" in names_after)
                @test "daf.json" in names_after
                @test "axes/cell.txt" in names_after
                @test "vectors/cell/type.json" in names_after
                return nothing
            end
        end

        nested_test("foreign_deflate_archive") do
            # Build an archive whose entries are all deflate-compressed (the typical output of `zip -r`).
            # On reads, every `try_mmap_entry_as` returns `nothing` (compressed entries can't be
            # zero-copy mmap'd), so ZipDaf falls through to the decoded-bytes path in
            # `read_entry_raw_bytes`, `read_entry_typed_vector`, and `read_entry_typed_matrix`.
            mktempdir() do path
                zip_path = path * "/foreign.daf.zip"
                ZipArchives.ZipWriter(zip_path) do writer
                    write_deflate_entry(writer, "daf.json", "{\"version\":[1,0]}\n")
                    write_deflate_entry(writer, "axes/cell.txt", "alpha\nbeta\ngamma\n")
                    write_deflate_entry(
                        writer,
                        "vectors/cell/score.json",
                        "{\"format\":\"dense\",\"eltype\":\"Int32\"}\n",
                    )
                    write_deflate_entry(writer, "vectors/cell/score.data", reinterpret(UInt8, Int32[10, 20, 30]))
                    write_deflate_entry(
                        writer,
                        "vectors/cell/label.json",
                        "{\"format\":\"dense\",\"eltype\":\"String\"}\n",
                    )
                    write_deflate_entry(writer, "vectors/cell/label.txt", "first\nsecond\nthird\n")
                    write_deflate_entry(
                        writer,
                        "matrices/cell/cell/edges.json",
                        "{\"format\":\"dense\",\"eltype\":\"Int16\"}\n",
                    )
                    return write_deflate_entry(
                        writer,
                        "matrices/cell/cell/edges.data",
                        reinterpret(UInt8, Int16[1, 2, 3, 4, 5, 6, 7, 8, 9]),
                    )
                end

                daf = ZipDaf(zip_path, "r"; name = "foreign!")
                @test get_vector(daf, "cell", "score") == Int32[10, 20, 30]
                @test get_vector(daf, "cell", "label") == ["first", "second", "third"]
                @test get_matrix(daf, "cell", "cell", "edges") == reshape(Int16[1, 2, 3, 4, 5, 6, 7, 8, 9], 3, 3)
                return nothing
            end
        end

        nested_test("foreign_deflate_held_arrays") do
            mktempdir() do path
                zip_path = path * "/foreign.daf.zip"
                values = Float64.(1:100_000)
                ZipArchives.ZipWriter(zip_path) do writer
                    write_deflate_entry(writer, "daf.json", "{\"version\":[1,0]}\n")
                    write_deflate_entry(writer, "axes/cell.txt", join(["c$(index)\n" for index in 1:100_000]))
                    write_deflate_entry(
                        writer,
                        "vectors/cell/score.json",
                        "{\"format\":\"dense\",\"eltype\":\"Float64\"}\n",
                    )
                    return write_deflate_entry(writer, "vectors/cell/score.data", reinterpret(UInt8, values))
                end

                daf = ZipDaf(zip_path, "r"; name = "foreign!")
                score = get_vector(daf, "cell", "score")
                chained_score = get_vector(chain_reader([daf]; name = "chain!"), "cell", "score")
                empty_cache!(daf)
                reuse_freed_memory(sizeof(values))
                @test score == values
                @test chained_score == values
                return nothing
            end
        end

        nested_test("held_after_dropped") do
            mktempdir() do path
                zip_path = path * "/test.daf.zip"
                values = Float64.(1:100_000)
                writer = ZipDaf(zip_path, "w+"; name = "writer!")
                add_axis!(writer, "cell", ["c$(index)" for index in 1:100_000])
                set_vector!(writer, "cell", "score", values)
                writer = nothing
                reader = ZipDaf(zip_path, "r"; name = "reader!")
                weak_reader = WeakRef(reader)
                score = get_vector(reader, "cell", "score")
                reader = nothing
                reuse_freed_memory(sizeof(values))
                @test weak_reader.value === nothing
                @test score == values
                return nothing
            end
        end

        nested_test("reorder_axes_rejected") do
            # Reorder is unsupported on the append-only ZIP backend. `reorder_axes!` exercises both
            # `format_has_reorder_lock` (returns `false`) and `format_lock_reorder!` (raises).
            mktempdir() do path
                zip_path = path * "/test.daf.zip"
                daf = ZipDaf(zip_path, "w+"; name = "zip!")
                add_axis!(daf, "cell", CELL_NAMES)
                @test_throws "ZipDaf is append-only; can't reorder" reorder_axes!(daf, Dict("cell" => [3, 1, 2]))
                return nothing
            end
        end

        nested_test("reset_reorder_axes_is_noop") do
            # `reset_reorder_axes!` calls `format_reset_reorder!` which returns `false` (no lock to
            # reset), exercising the corresponding ZipDaf method.
            mktempdir() do path
                zip_path = path * "/test.daf.zip"
                daf = ZipDaf(zip_path, "w+"; name = "zip!")
                add_axis!(daf, "cell", CELL_NAMES)
                @test reset_reorder_axes!(daf) == false
                return nothing
            end
        end
    end

    # A layout that is only a cached relayout of the stored one isn't stored, so it can be written without `overwrite`.
    nested_test("cached_relayout_is_not_stored") do
        daf = MemoryDaf(; name = "memory!")
        add_axis!(daf, "cell", ["A", "B"])
        add_axis!(daf, "gene", ["X", "Y"])
        set_matrix!(daf, "cell", "gene", "UMIs", [1 2; 3 4]; relayout = false)
        @test get_matrix(daf, "gene", "cell", "UMIs") == [1 3; 2 4]
        set_matrix!(daf, "gene", "cell", "UMIs", [5 7; 6 8]; relayout = false)
        @test get_matrix(daf, "gene", "cell", "UMIs"; relayout = false) == [5 7; 6 8]
        @test get_matrix(daf, "gene", "cell", "UMIs") == [5 7; 6 8]
        @test_throws "existing matrix: UMIs" set_matrix!(daf, "gene", "cell", "UMIs", [5 7; 6 8]; relayout = false)
    end

    nested_test("packed_dense_matrix_of_no_columns") do
        mktempdir() do path
            for daf in (
                ZipDaf("$(path)/test.daf.zip", "w+"; name = "zip!", packed = true),
                ZarrDaf("$(path)/test.daf.zarr", "w+"; name = "zarr!", packed = true),
                ZarrDaf("$(path)/test.daf.zarr.zip", "w+"; name = "zarr_zip!", packed = true),
            )
                add_axis!(daf, "cell", ["c$(cell_index)" for cell_index in 1:60])
                add_axis!(daf, "gene", String[])
                set_matrix!(daf, "cell", "gene", "set", zeros(Float32, 60, 0); relayout = false)
                empty_dense_matrix!(daf, "cell", "gene", "filled", Float32; relayout = false) do matrix
                    matrix .= 0
                    return nothing
                end
                @test size(get_matrix(daf, "cell", "gene", "set")) == (60, 0)
                @test size(get_matrix(daf, "cell", "gene", "filled")) == (60, 0)
            end
        end
    end

    nested_test("zarr") do
        # A flat empty vector can't be mapped, which isn't the same as being packed.
        nested_test("empty_dense_vector_of_no_entries") do
            mktempdir() do path
                for is_packed in (false, true)
                    for daf in (
                        ZarrDaf("$(path)/$(is_packed).daf.zarr", "w+"; name = "zarr_dir!", packed = is_packed),
                        ZarrDaf("$(path)/$(is_packed).daf.zarr.zip", "w+"; name = "zarr_zip!", packed = is_packed),
                        ZarrDaf(; name = "zarr_memory!", packed = is_packed),
                    )
                        add_axis!(daf, "cell", String[])
                        empty_dense_vector!(daf, "cell", "score", Float32) do vector
                            vector .= 0
                            return nothing
                        end
                        @test isempty(get_vector(daf, "cell", "score"))
                    end
                end
            end
        end

        nested_test("memory_held_after_overwrite") do
            daf = ZarrDaf(; name = "memory!")
            add_axis!(daf, "cell", ["c$(index)" for index in 1:100_000])
            add_axis!(daf, "gene", ["g1", "g2"])
            vector = Float64.(1:100_000)
            matrix = Float64[row + 1_000_000 * column for row in 1:100_000, column in 1:2]
            set_vector!(daf, "cell", "score", vector)
            set_matrix!(daf, "cell", "gene", "level", matrix; relayout = false)
            score = get_vector(daf, "cell", "score")
            level = get_matrix(daf, "cell", "gene", "level"; relayout = false)
            set_vector!(daf, "cell", "score", zeros(Float64, 100_000); overwrite = true)
            set_matrix!(daf, "cell", "gene", "level", zeros(Float64, 100_000, 2); overwrite = true, relayout = false)
            reuse_freed_memory(sizeof(vector))
            reuse_freed_memory(sizeof(matrix))
            @test score == vector
            @test level == matrix
            return nothing
        end

        nested_test("invalid") do
            mktempdir() do path
                @test_throws "invalid mode: a" ZarrDaf(path * "/test.daf.zarr", "a")
                @test_throws "no such directory: $(path)/missing.daf.zarr" ZarrDaf(path * "/missing.daf.zarr", "r+")
                v2_path = path * "/v2.daf.zarr"
                mkpath(v2_path)
                write(v2_path * "/.zgroup", "{\"zarr_format\":2}")
                @test_throws "Zarr v2 store at: $(abspath(v2_path))" ZarrDaf(v2_path)

                empty_path = path * "/empty.daf.zarr"
                mkpath(empty_path)
                write(empty_path * "/zarr.json", "{\"zarr_format\":3,\"node_type\":\"group\"}")
                @test_throws "not a daf data set: $(abspath(empty_path))" ZarrDaf(empty_path)

                version_path = path * "/version.daf.zarr"
                ZarrDaf(version_path, "w+"; name = "v!")
                write(
                    version_path * "/zarr.json",
                    "{\"zarr_format\":3,\"node_type\":\"group\",\"attributes\":{\"daf\":[2,0]}}",
                )
                @test_throws chomp("""
                             incompatible format version: 2.0
                             the code supports version: 1.1
                             in daf zarr group: $(abspath(version_path))
                             """) ZarrDaf(version_path; name = "version!")

                bogus_path = path * "/bogus.foo"
                @test_throws "can't parse as ZarrDaf path: $(bogus_path)" ZarrDaf(bogus_path)

                empty_group_path = path * "/eg.dafs.zarr.zip#/"
                @test_throws "empty group name after '#/' in ZarrDaf path: $(empty_group_path)" ZarrDaf(
                    empty_group_path,
                )

                missing_zip = path * "/missing.daf.zarr.zip"
                @test_throws "no such file: $(abspath(missing_zip))" ZarrDaf(missing_zip)

                sub_zip = path * "/sub.dafs.zarr.zip#/root"
                ZarrDaf(sub_zip, "w+")
                @test_throws "can't truncate a sub-daf inside a zip-backed ZarrDaf" ZarrDaf(sub_zip, "w")

                missing_group_zip = path * "/mg.dafs.zarr.zip#/missing"
                ZarrDaf(path * "/mg.dafs.zarr.zip#/present", "w+")
                @test_throws "not a zarr group: $(abspath(path * "/mg.dafs.zarr.zip"))#/missing" ZarrDaf(
                    missing_group_zip,
                    "r",
                )

                not_daf_path = path * "/notdaf.daf.zarr"
                mkpath(not_daf_path)
                write(not_daf_path * "/zarr.json", "{\"zarr_format\":3,\"node_type\":\"group\"}")
                daf = ZarrDaf(not_daf_path, "w+"; name = "upgraded!")
                @test daf.name == "upgraded!"
            end
        end

        nested_test("root") do
            mktempdir() do path
                zarr_path = path * "/test.daf.zarr"
                daf = ZarrDaf(zarr_path, "w+"; name = "zarr!")
                @test complete_path(daf) == abspath(zarr_path)
                @test daf.name == "zarr!"
                @test string(daf) == "ZarrDaf zarr!"
                @test string(read_only(daf)) == "ReadOnly ZarrDaf zarr!.read_only"
                @test string(read_only(daf; name = "renamed!")) == "ReadOnly ZarrDaf renamed!"
                @test description(daf) == """
                    name: zarr!
                    type: ZarrDaf
                    path: $(abspath(zarr_path))
                    mode: w+
                    """
                test_format(daf)
                daf = ZarrDaf(zarr_path, "r+")
                @test complete_path(daf) == abspath(zarr_path)
                daf = ZarrDaf(zarr_path, "r")
                @test complete_path(daf) == abspath(zarr_path)
                @test startswith(daf.name, abspath(zarr_path))
                @test endswith(daf.name, ".read_only")
                daf = ZarrDaf(zarr_path, "r+")
                set_scalar!(daf, "name", "zarr!")
                daf = ZarrDaf(zarr_path, "r")
                @test string(daf) == "ReadOnly ZarrDaf zarr!.read_only"
                daf = ZarrDaf(zarr_path, "w"; name = "empty!")
                @test string(daf) == "ZarrDaf empty!"
                @test !has_scalar(daf, "name")
                return nothing
            end
        end

        nested_test("consolidated_metadata") do
            mktempdir() do path
                zarr_path = path * "/test.daf.zarr"

                function read_consolidated(zp::AbstractString)::Dict{String, Any}
                    root_zarr_json = JSON.parse(read("$(zp)/zarr.json", String); dicttype = Dict{String, Any})
                    consolidated_field = root_zarr_json["consolidated_metadata"]::AbstractDict
                    @test consolidated_field["kind"] == "inline"
                    @test consolidated_field["must_understand"] === false
                    return consolidated_field["metadata"]::Dict{String, Any}
                end

                daf = ZarrDaf(zarr_path, "w+"; name = "zarr!")
                # Built lazily by `ensure_consolidated_metadata!` on open: root `zarr.json` carries an inline
                # `consolidated_metadata` field even before any write happens.
                @test haskey(JSON.parse(read("$(zarr_path)/zarr.json", String)), "consolidated_metadata")
                set_scalar!(daf, "depth", 2)
                # Each `set!` appends to root `zarr.json` in place, so it stays the same file.
                root_inode = stat("$(zarr_path)/zarr.json").inode

                add_axis!(daf, "cell", CELL_NAMES)
                add_axis!(daf, "gene", GENE_NAMES)
                set_vector!(daf, "gene", "marker", MARKER_GENES_BY_DEPTH[1])
                set_matrix!(daf, "cell", "gene", "UMIs", UMIS_BY_DEPTH[1]; relayout = false)
                empty_dense_vector!(daf, "gene", "score", Int16) do empty_vector
                    empty_vector .= Int16[1, 2, 3, 4]
                    return nothing
                end
                empty_dense_matrix!(daf, "cell", "gene", "counts", Int32) do empty_matrix
                    empty_matrix .= Int32.(UMIS_BY_DEPTH[2])
                    return nothing
                end
                empty_sparse_vector!(daf, "gene", "weight", Float32, 2, Int32) do empty_nzind, empty_nzval
                    empty_nzind .= Int32[1, 3]
                    empty_nzval .= Float32[0.5, 1.5]
                    return nothing
                end

                metadata = read_consolidated(zarr_path)
                @test metadata["scalars/depth"]["node_type"] == "array"
                @test metadata["axes/cell"]["node_type"] == "array"
                @test metadata["axes/gene"]["node_type"] == "array"
                @test metadata["vectors/gene/marker"]["node_type"] == "array"
                @test metadata["vectors/gene/score"]["node_type"] == "array"
                @test metadata["matrices/cell/gene/UMIs"]["node_type"] == "array"
                @test metadata["matrices/cell/gene/counts"]["node_type"] == "array"
                @test metadata["vectors/gene/weight"]["node_type"] == "group"
                @test metadata["vectors/gene/weight/nzind"]["node_type"] == "array"
                @test metadata["vectors/gene/weight/nzval"]["node_type"] == "array"
                @test stat("$(zarr_path)/zarr.json").inode == root_inode

                # A root `zarr.json` changed by someone else is rewritten rather than appended to.
                write("$(zarr_path)/zarr.json", read("$(zarr_path)/zarr.json", String) * "\n")
                set_scalar!(daf, "version", 1)
                metadata = read_consolidated(zarr_path)
                @test metadata["scalars/version"]["node_type"] == "array"
                @test metadata["vectors/gene/score"]["node_type"] == "array"

                # A crash during an append leaves a torn root `zarr.json`. The next open cuts the consolidated
                # metadata out of it and rebuilds it.
                root_bytes = read("$(zarr_path)/zarr.json")
                write("$(zarr_path)/zarr.json", root_bytes[1:(end - 10)])
                daf = ZarrDaf(zarr_path, "r+"; name = "zarr!")
                @test get_scalar(daf, "version") == 1
                metadata = read_consolidated(zarr_path)
                @test metadata["scalars/version"]["node_type"] == "array"
                @test metadata["vectors/gene/weight/nzval"]["node_type"] == "array"

                delete_vector!(daf, "gene", "marker")
                metadata = read_consolidated(zarr_path)
                @test !haskey(metadata, "vectors/gene/marker")

                delete_matrix!(daf, "cell", "gene", "UMIs"; relayout = false)
                metadata = read_consolidated(zarr_path)
                @test !haskey(metadata, "matrices/cell/gene/UMIs")

                delete_axis!(daf, "cell")
                metadata = read_consolidated(zarr_path)
                @test !haskey(metadata, "axes/cell")
                @test !haskey(metadata, "matrices/cell")

                delete_scalar!(daf, "depth")
                metadata = read_consolidated(zarr_path)
                @test !haskey(metadata, "scalars/depth")
                return nothing
            end
        end

        nested_test("non_canonical") do
            nested_test("chunked_dense_vector") do
                mktempdir() do path
                    zarr_path = path * "/test.daf.zarr"
                    daf = ZarrDaf(zarr_path, "w"; name = "zarr!")
                    add_axis!(daf, "cell", CELL_NAMES)
                    cell_vec = daf.root.groups["vectors"].groups["cell"]
                    age = zcreate(
                        Int64,
                        cell_vec,
                        "age",
                        length(CELL_NAMES);
                        chunks = (2,),
                        compressor = Zarr.NoCompressor(),
                    )
                    age[:] = [11, 22, 33]
                    daf = ZarrDaf(zarr_path, "r"; name = "ro!")
                    @test get_vector(daf, "cell", "age") == [11, 22, 33]
                    return nothing
                end
            end

            nested_test("compressed_dense_vector") do
                mktempdir() do path
                    zarr_path = path * "/test.daf.zarr"
                    daf = ZarrDaf(zarr_path, "w"; name = "zarr!")
                    add_axis!(daf, "cell", CELL_NAMES)
                    cell_vec = daf.root.groups["vectors"].groups["cell"]
                    age = zcreate(Int64, cell_vec, "age", length(CELL_NAMES); compressor = Zarr.BloscCompressor())
                    age[:] = [11, 22, 33]
                    daf = ZarrDaf(zarr_path, "r"; name = "ro!")
                    @test get_vector(daf, "cell", "age") == [11, 22, 33]
                    return nothing
                end
            end

            nested_test("chunked_compressed_dense_vector") do
                mktempdir() do path
                    zarr_path = path * "/test.daf.zarr"
                    daf = ZarrDaf(zarr_path, "w"; name = "zarr!")
                    add_axis!(daf, "cell", CELL_NAMES)
                    cell_vec = daf.root.groups["vectors"].groups["cell"]
                    age = zcreate(
                        Int64,
                        cell_vec,
                        "age",
                        length(CELL_NAMES);
                        chunks = (2,),
                        compressor = Zarr.BloscCompressor(),
                    )
                    age[:] = [11, 22, 33]
                    daf = ZarrDaf(zarr_path, "r"; name = "ro!")
                    @test get_vector(daf, "cell", "age") == [11, 22, 33]
                    return nothing
                end
            end

            nested_test("chunked_string_vector") do
                mktempdir() do path
                    zarr_path = path * "/test.daf.zarr"
                    daf = ZarrDaf(zarr_path, "w"; name = "zarr!")
                    add_axis!(daf, "cell", CELL_NAMES)
                    cell_vec = daf.root.groups["vectors"].groups["cell"]
                    color = DataAxesFormats.ZarrFormat.string_zcreate(cell_vec, "color", (length(CELL_NAMES),), (2,))
                    color[:] = ["red", "green", "blue"]
                    daf = ZarrDaf(zarr_path, "r"; name = "ro!")
                    @test get_vector(daf, "cell", "color") == ["red", "green", "blue"]
                    return nothing
                end
            end

            nested_test("chunked_dense_matrix") do
                mktempdir() do path
                    zarr_path = path * "/test.daf.zarr"
                    daf = ZarrDaf(zarr_path, "w"; name = "zarr!")
                    add_axis!(daf, "cell", CELL_NAMES)
                    add_axis!(daf, "gene", GENE_NAMES)
                    group = daf.root.groups["matrices"].groups["cell"].groups["gene"]
                    umis = zcreate(
                        Int64,
                        group,
                        "UMIs",
                        length(CELL_NAMES),
                        length(GENE_NAMES);
                        chunks = (2, 2),
                        compressor = Zarr.NoCompressor(),
                    )
                    umis[:, :] = UMIS_BY_DEPTH[1]
                    daf = ZarrDaf(zarr_path, "r"; name = "ro!")
                    @test get_matrix(daf, "cell", "gene", "UMIs") == UMIS_BY_DEPTH[1]
                    return nothing
                end
            end

            nested_test("compressed_dense_matrix") do
                mktempdir() do path
                    zarr_path = path * "/test.daf.zarr"
                    daf = ZarrDaf(zarr_path, "w"; name = "zarr!")
                    add_axis!(daf, "cell", CELL_NAMES)
                    add_axis!(daf, "gene", GENE_NAMES)
                    group = daf.root.groups["matrices"].groups["cell"].groups["gene"]
                    umis = zcreate(
                        Int64,
                        group,
                        "UMIs",
                        length(CELL_NAMES),
                        length(GENE_NAMES);
                        compressor = Zarr.BloscCompressor(),
                    )
                    umis[:, :] = UMIS_BY_DEPTH[1]
                    daf = ZarrDaf(zarr_path, "r"; name = "ro!")
                    @test get_matrix(daf, "cell", "gene", "UMIs") == UMIS_BY_DEPTH[1]
                    return nothing
                end
            end

            nested_test("compressed_sparse_vector") do
                mktempdir() do path
                    zarr_path = path * "/test.daf.zarr"
                    daf = ZarrDaf(zarr_path, "w"; name = "zarr!")
                    add_axis!(daf, "cell", CELL_NAMES)
                    cell_vec = daf.root.groups["vectors"].groups["cell"]
                    v_group = zgroup(cell_vec, "marker")
                    nzind = zcreate(Int32, v_group, "nzind", 2; compressor = Zarr.BloscCompressor())
                    nzind[:] = Int32[1, 3]
                    nzval = zcreate(Int64, v_group, "nzval", 2; compressor = Zarr.BloscCompressor())
                    nzval[:] = Int64[7, 9]
                    daf = ZarrDaf(zarr_path, "r"; name = "ro!")
                    @test get_vector(daf, "cell", "marker") == [7, 0, 9]
                    return nothing
                end
            end

            nested_test("compressed_sparse_matrix") do
                mktempdir() do path
                    zarr_path = path * "/test.daf.zarr"
                    daf = ZarrDaf(zarr_path, "w"; name = "zarr!")
                    add_axis!(daf, "cell", CELL_NAMES)
                    add_axis!(daf, "gene", GENE_NAMES)
                    group = daf.root.groups["matrices"].groups["cell"].groups["gene"]
                    m_group = zgroup(group, "UMIs")
                    colptr = zcreate(Int32, m_group, "colptr", 5; compressor = Zarr.BloscCompressor())
                    colptr[:] = Int32[1, 2, 3, 4, 5]
                    rowval = zcreate(Int32, m_group, "rowval", 4; compressor = Zarr.BloscCompressor())
                    rowval[:] = Int32[1, 2, 3, 1]
                    nzval = zcreate(Int64, m_group, "nzval", 4; compressor = Zarr.BloscCompressor())
                    nzval[:] = Int64[10, 20, 30, 40]
                    daf = ZarrDaf(zarr_path, "r"; name = "ro!")
                    @test get_matrix(daf, "cell", "gene", "UMIs") == [10 0 0 40; 0 20 0 0; 0 0 30 0]
                    return nothing
                end
            end
        end

        nested_test("memory") do
            daf = ZarrDaf(; name = "zarr!")
            @test complete_path(daf) == "<memory>"
            @test daf.name == "zarr!"
            @test string(daf) == "ZarrDaf zarr!"
            test_format(daf)
            return nothing
        end

        nested_test("zip") do
            return test_zip_backed_format(;
                open_format = ZarrDaf,
                type_name = "ZarrDaf",
                single_daf_suffix = ".daf.zarr.zip",
                multi_dafs_suffix = ".dafs.zarr.zip",
                delete_error = "can't delete or overwrite properties in a zip-backed ZarrDaf; " *
                               "the ZIP backend is append-only",
                open_directory_format = ZarrDaf,
                directory_suffix = ".daf.zarr",
                has_consolidated_metadata = path ->
                    haskey(JSON.parse(read("$(path)/zarr.json", String)), "consolidated_metadata"),
            )
        end

        # Build a `DirectoryStore`-backed ZarrDaf (which embeds inline `consolidated_metadata` in root `zarr.json`),
        # bundle its tree into a fresh archive (the `zip -r` workflow), and verify ZarrDaf-Zip strips the field from
        # the rewritten root `zarr.json` entry on first writable open. After the strip, an unzip of the resulting
        # archive produces a directory whose root `zarr.json` lacks `consolidated_metadata`, and the next writable
        # open of that directory rebuilds the field from the per-node `zarr.json` files.
        nested_test("strip_zip_consolidated_metadata") do
            mktempdir() do path
                directory_path = path * "/source.daf.zarr"
                directory_daf = ZarrDaf(directory_path, "w+"; name = "src!")
                add_axis!(directory_daf, "cell", CELL_NAMES)
                set_vector!(directory_daf, "cell", "type", CELL_TYPES_BY_DEPTH[1])
                @test haskey(JSON.parse(read("$(directory_path)/zarr.json", String)), "consolidated_metadata")

                zip_path = path * "/bundled.daf.zarr.zip"
                store = MmapZipStore(zip_path; writable = true, create = true)
                try
                    for (root, _, filenames) in walkdir(directory_path)
                        for filename in filenames
                            full_path = "$(root)/$(filename)"
                            relative_path = relpath(full_path, directory_path)
                            store[relative_path] = read(full_path)
                        end
                    end
                finally
                    close(store)
                end
                GC.gc()

                ZarrDaf(zip_path, "r+"; name = "bundled!")
                GC.gc()

                extracted_path = path * "/extracted.daf.zarr"
                mkpath(extracted_path)
                reader = ZipArchives.ZipReader(read(zip_path))
                for entry_index in 1:ZipArchives.zip_nentries(reader)
                    entry_name = ZipArchives.zip_name(reader, entry_index)
                    entry_path = "$(extracted_path)/$(entry_name)"
                    mkpath(dirname(entry_path))
                    write(entry_path, ZipArchives.zip_readentry(reader, entry_index))
                end
                @test !haskey(JSON.parse(read("$(extracted_path)/zarr.json", String)), "consolidated_metadata")

                rebuilt_daf = ZarrDaf(extracted_path, "r+"; name = "rebuilt!")
                @test haskey(JSON.parse(read("$(extracted_path)/zarr.json", String)), "consolidated_metadata")
                @test get_vector(rebuilt_daf, "cell", "type") == CELL_TYPES_BY_DEPTH[1]
                return nothing
            end
        end

        nested_test("http") do
            mktempdir() do path
                zarr_path = path * "/test.daf.zarr"
                writer = ZarrDaf(zarr_path, "w+"; name = "served!")
                populate_served_daf!(writer)

                with_served_directory(zarr_path) do url
                    nested_test("invalid_mode") do
                        @test_throws chomp(
                            """
                      can't open an http(s)://... ZarrDaf in mode: r+; the HTTP backend is read-only: $(url)
                      """,
                        ) ZarrDaf(url, "r+")
                        return nothing
                    end

                    nested_test("not_a_daf") do
                        bad_url = "$(url)/nonexistent"
                        @test_throws "failed to fetch remote zarr group: $(bad_url)/zarr.json" ZarrDaf(bad_url)
                        return nothing
                    end

                    nested_test("not_a_group") do
                        # Serve a `zarr.json` whose `node_type` is `"array"` (the only other valid v3 node type) at
                        # the URL root; the open path should reject it before any consolidated-metadata lookup.
                        mktempdir() do path2
                            write(path2 * "/zarr.json", "{\"zarr_format\":3,\"node_type\":\"array\"}")
                            with_served_directory(path2) do url2
                                @test_throws "not a zarr group: $(url2)" ZarrDaf(url2)
                                return nothing
                            end
                            return nothing
                        end
                        return nothing
                    end

                    nested_test("missing_consolidated_metadata") do
                        # Serve a `zarr.json` that's a valid v3 group but lacks the inline `consolidated_metadata`
                        # field. The open path should refuse with a guidance message about seeding the field.
                        mktempdir() do path2
                            write(path2 * "/zarr.json", "{\"zarr_format\":3,\"node_type\":\"group\",\"attributes\":{}}")
                            with_served_directory(path2) do url2
                                @test_throws (
                                    "remote zarr group lacks an inline `consolidated_metadata` field: $(url2)"
                                ) ZarrDaf(url2)
                                return nothing
                            end
                            return nothing
                        end
                        return nothing
                    end

                    nested_test("open") do
                        daf = ZarrDaf(url)
                        @test string(daf) == "ReadOnly ZarrDaf served!.read_only"
                        @test complete_path(daf) == url
                        return nothing
                    end

                    test_served_read_only(() -> ZarrDaf(url))

                    nested_test("named") do
                        daf = ZarrDaf(url; name = "override!")
                        @test string(daf) == "ReadOnly ZarrDaf override!.read_only"
                        return nothing
                    end
                    return nothing
                end
                return nothing
            end
        end

        # Above-threshold ZarrDaf properties served over HTTP route per-chunk Range GETs via
        # `StripedVector` / `StripedMatrix` (flat single-chunk uncompressed) or
        # `PackedDenseArray` (v3-sharded packed) instead of fetching whole chunk files. Mirrors the
        # `data/files/http_chunked` block from the FilesDaf side.
        nested_test("http_chunked") do
            mktempdir() do path
                n_rows = 4096
                n_columns = 4
                score_vector = Float32[index for index in 1:n_rows]
                umis_matrix = Float32[
                    (row_index - 1) * n_columns + column_index for row_index in 1:n_rows, column_index in 1:n_columns
                ]
                column_pointers = Int32[1 + (column_index - 1) * n_rows for column_index in 1:(n_columns + 1)]
                row_indices = Int32[((position - 1) % n_rows) + 1 for position in 1:(n_columns * n_rows)]
                nz_values = Float32[position for position in 1:(n_columns * n_rows)]
                sparse_umis =
                    SparseMatrixCSC{Float32, Int32}(n_rows, n_columns, column_pointers, row_indices, nz_values)
                sparse_mask = SparseMatrixCSC{Bool, Int32}(
                    n_rows,
                    n_columns,
                    column_pointers,
                    row_indices,
                    fill(true, n_columns * n_rows),
                )

                function populate!(writer::ZarrDaf)::Nothing
                    add_axis!(writer, "row", ["r$(index)" for index in 1:n_rows])
                    add_axis!(writer, "col", ["c$(index)" for index in 1:n_columns])
                    set_vector!(writer, "row", "score", score_vector)
                    set_matrix!(writer, "row", "col", "umis", umis_matrix; relayout = false)
                    set_matrix!(writer, "row", "col", "sparse_umis", sparse_umis; relayout = false)
                    set_matrix!(writer, "row", "col", "sparse_mask", sparse_mask; relayout = false)
                    return nothing
                end

                function check_served(daf)::Nothing
                    @test collect(get_vector(daf, "row", "score")) == score_vector
                    @test Matrix(get_matrix(daf, "row", "col", "umis")) == umis_matrix
                    sparse_umis_named = get_matrix(daf, "row", "col", "sparse_umis")
                    @test SparseMatrixCSC(parent(parent(sparse_umis_named))) == sparse_umis
                    sparse_mask_named = get_matrix(daf, "row", "col", "sparse_mask")
                    @test SparseMatrixCSC(parent(parent(sparse_mask_named))) == sparse_mask
                    return nothing
                end

                nested_test("flat") do
                    flat_path = path * "/flat.daf.zarr"
                    writer = ZarrDaf(flat_path, "w+"; name = "flat!", packed = false)
                    populate!(writer)
                    with_served_directory(flat_path) do url
                        check_served(ZarrDaf(url))
                        return nothing
                    end
                    return nothing
                end

                nested_test("packed") do
                    packed_path = path * "/packed.daf.zarr"
                    writer = ZarrDaf(packed_path, "w+"; name = "packed!", packed = true)
                    populate!(writer)
                    with_served_directory(packed_path) do url
                        check_served(ZarrDaf(url))
                        return nothing
                    end
                    return nothing
                end

                return nothing
            end
        end
    end
end
