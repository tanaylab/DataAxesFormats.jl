# TODO: Using `REPL` magically changes `@doc` to return `Markdown.MD`. Up to Julia 1.10 we could just call `doc(foo)`
# and get the Markdown string. As of Julia 1.11 we need to do this instead. Sigh. There's probably a better way but life
# is too short.
using REPL
using Markdown

function formatdoc(md::Markdown.MD)::String
    return repr("text/markdown", md)
end

"""
None

Just a function with a default `x` of $(DEFAULT.x).
"""
@documented function none(; x = 1)
    return x
end

const SINGLE_CONTRACT = Contract(;
    axes = [
        "cell" => (RequiredInput, "The sampled single cells."),
        "gene" => (RequiredInput, "The sampled genes."),
        "block" => (OptionalOutput, "Blocks of cells."),
    ],
    data = [
        "version" => (OptionalInput, String, "In major.minor.patch format."),
        "quality" => (CreatedOutput, Float64, "Overall output quality score between 0.0 and 1.0."),
        ("gene", "noisy") => (OptionalInput, Bool, "Mask of genes with high variability."),
        ("cell", "special") => (OptionalOutput, Bool, "Computed mask of special cells, if requested."),
        ("cell", "gene", "UMIs") =>
            (RequiredInput, Union{UInt8, UInt16, UInt32, UInt64}, "The number of sampled scRNA molecules."),
        ("block", "cell", "gene", "match") =>
            (OptionalOutput, StorageFloat, "How well the gene of the cell match the block."),
    ],
)

const LINKED_DESCRIPTION = "See [`Contract`](@ref) for details."

"""
Local

$(CONTRACT)
"""
@computation Contract(; axes = ["cell" => (RequiredInput, LINKED_DESCRIPTION)]) function local_link(
    daf::DafWriter,
)::Nothing
    axis_vector(daf, "cell")
    return nothing
end

"""
Stripped

$(CONTRACT)
"""
@computation Contract(; link = nothing, axes = ["cell" => (RequiredInput, LINKED_DESCRIPTION)]) function stripped_link(
    daf::DafWriter,
)::Nothing
    axis_vector(daf, "cell")
    return nothing
end

const EXTERNAL_CONTRACT = Contract(; link = DataAxesFormats, axes = ["cell" => (RequiredInput, LINKED_DESCRIPTION)])

"""
External

$(CONTRACT)
"""
@computation EXTERNAL_CONTRACT function external_link(daf::DafWriter)::Nothing
    axis_vector(daf, "cell")
    return nothing
end

"""
Single

The `quality` is mandatory. The default `optional` is $(DEFAULT.optional). The default `named` is $(DEFAULT.named).

$(CONTRACT)
"""
@computation SINGLE_CONTRACT @logged function single(
    daf::DafWriter,
    quality::Float64,
    optional::Int = 1;
    named::AbstractString = "Foo",
)::Nothing
    get_matrix(daf, "cell", "gene", "UMIs")
    set_scalar!(daf, "quality", quality)
    return nothing
end

"""
Dual

# First

$(CONTRACT1)

# Second

$(CONTRACT2)
"""
@logged @computation Contract(
    data = [
        "version" => (RequiredInput, String, "In major.minor.patch format."),
        "quality" => (CreatedOutput, Float64, "Overall output quality score between 0.0 and 1.0."),
    ],
) Contract(
    name = "second",
    data = [
        "version" => (CreatedOutput, String, "In major.minor.patch format."),
        "quality" => (RequiredInput, Float64, "Overall output quality score between 0.0 and 1.0."),
    ],
) function cross(first::DafWriter; second::DafWriter, overwrite::Bool = false)::Nothing
    set_scalar!(second, "version", get_scalar(first, "version"); overwrite = overwrite)
    set_scalar!(first, "quality", get_scalar(second, "quality"); overwrite = overwrite)
    return nothing
end

"""
Triple

# First

$(CONTRACT1)

# Second

$(CONTRACT2)

# Third

$(CONTRACT3)
"""
@logged @computation Contract(
    data = [
        "version" => (RequiredInput, String, "In major.minor.patch format."),
        "quality" => (CreatedOutput, Float64, "Overall output quality score between 0.0 and 1.0."),
    ],
) Contract(
    name = "second",
    data = [
        "version" => (CreatedOutput, String, "In major.minor.patch format."),
        "quality" => (RequiredInput, Float64, "Overall output quality score between 0.0 and 1.0."),
    ],
) Contract(name = "third", data = ["note" => (CreatedOutput, String, "Some note.")]) function cross_note(
    first::DafWriter;
    second::DafWriter,
    third::DafWriter,
    overwrite::Bool = false,
)::Nothing
    set_scalar!(third, "note", "Noteworthy.")
    set_scalar!(second, "version", get_scalar(first, "version"); overwrite = overwrite)
    set_scalar!(first, "quality", get_scalar(second, "quality"); overwrite = overwrite)
    return nothing
end

"""
Maybe

# First

$(CONTRACT1)

# Second

Only if `second` is given.

$(CONTRACT2)
"""
@computation Contract(
    data = ["quality" => (CreatedOutput, Float64, "Overall output quality score between 0.0 and 1.0.")],
) Contract(
    name = "second",
    data = ["quality" => (RequiredInput, Float64, "Overall output quality score between 0.0 and 1.0.")],
) function maybe_cross(first::DafWriter; second::Maybe{DafReader} = nothing)::Nothing
    set_scalar!(first, "quality", second === nothing ? 0.0 : get_scalar(second, "quality"))
    return nothing
end

"""
Relaxed

$(CONTRACT)
"""
@computation Contract(is_relaxed = true) function relaxed(daf::DafWriter)::Nothing  # UNTESTED
    return nothing
end

"""
Missing

$(DEFAULT.x)
"""
@computation Contract() function missing_default(daf::DafWriter, x::Int)::Nothing  # UNTESTED
    return nothing
end

"""
Missing

$(CONTRACT1)

$(CONTRACT2)
"""
@computation Contract() function missing_second(first::DafWriter, second::DafWriter)::Nothing  # UNTESTED
    return nothing
end

function not_computation()::Nothing  # UNTESTED
    return nothing
end

"""
Draws from the global random generator, without an `rng` parameter.
"""
@computation Contract() function draws_without_rng(daf::DafWriter)::Float64
    return rand()
end

"""
Draws from the global random generator, ignoring its `rng` parameter.
"""
@computation Contract() function draws_ignoring_rng(
    daf::DafWriter;
    rng::Random.AbstractRNG = Random.default_rng(),
)::Float64
    return rand()
end

"""
Draws from its `rng` parameter.
"""
@computation Contract() function draws_from_rng(daf::DafWriter; rng::Random.AbstractRNG = Random.default_rng())::Float64
    return rand(rng)
end

# The argument types of each specialization of the function which does the work of the computation `name`. This
# function is a closure of the computation, so it is found by its generated name.
function compute_specialization_types(name::AbstractString)::Vector{Type}
    specialization_types = Type[]
    for binding_name in names(Main; all = true)
        if occursin("#$(name)_compute#", string(binding_name))
            callable_type = getfield(Main, binding_name)
            if callable_type isa Type
                matches = Base._methods_by_ftype(Tuple{callable_type, Vararg{Any}}, -1, Base.get_world_counter())
                for match in matches
                    for instance in Base.specializations(match.method)
                        push!(specialization_types, instance.specTypes)
                    end
                end
            end
        end
    end
    return specialization_types
end

# Whether a specialization's argument types include a concrete type of `Daf` data.
function is_specialized_on_daf(specialization_type::Type)::Bool
    return any(
        parameter isa Type && parameter <: DafReader && isconcretetype(parameter) for
        parameter in Base.unwrap_unionall(specialization_type).parameters
    )
end

nested_test("computations") do
    nested_test("access") do
        nested_test("!contract") do
            @test_throws "not a @documented function: Main.not_computation" function_contract(not_computation)
        end

        nested_test("contract") do
            @test function_contract(single) === SINGLE_CONTRACT
        end

        nested_test("default") do
            @test function_default(single, :optional) == 1
        end

        nested_test("!default") do
            @test_throws chomp("""
                         no parameter (with default): quality
                         exists for the function: Main.single
                         """) function_default(single, :quality)
        end
    end

    nested_test("none") do
        nested_test("default") do
            @test none() == 1
        end

        nested_test("parameter") do
            @test none(; x = 2) == 2
        end

        nested_test("docs") do
            @test formatdoc(@doc none) == """
                                          None

                                          Just a function with a default `x` of `1`.
                                          """
        end
    end

    nested_test("random generators") do
        daf = MemoryDaf(; name = "memory!")

        nested_test("!without_rng") do
            message = "the computation: Main.draws_without_rng changed the global random generator"
            @test_throws message draws_without_rng(daf)
        end

        nested_test("!ignoring_rng") do
            message = "the computation: Main.draws_ignoring_rng changed the global random generator"
            @test_throws message draws_ignoring_rng(daf; rng = Random.Xoshiro(1))
        end

        nested_test("global_rng") do
            @test draws_ignoring_rng(daf) isa Float64
        end

        nested_test("own_rng") do
            next_draw = rand(copy(Random.default_rng()), UInt64)
            @test draws_from_rng(daf; rng = Random.Xoshiro(1)) == draws_from_rng(daf; rng = Random.Xoshiro(1))
            @test rand(copy(Random.default_rng()), UInt64) == next_draw
        end
    end

    nested_test("single") do
        daf = MemoryDaf(; name = "memory!")

        nested_test("()") do
            add_axis!(daf, "cell", ["A", "B"])
            add_axis!(daf, "gene", ["X", "Y", "Z"])
            set_matrix!(daf, "cell", "gene", "UMIs", UInt8[0 1 2; 3 4 5])
            @test single(daf, 0.0) === nothing
        end

        nested_test("missing") do
            @test_throws chomp("""
                         missing input axis: gene
                         for the computation: Main.single
                         on the daf data: memory!
                         """) single(daf, 0.0)
        end

        nested_test("docs") do
            @test formatdoc(@doc single) == """
                                            Single

                                            The `quality` is mandatory. The default `optional` \
                                            is `1`. The default `named` is `\"Foo\"`.

                                            ## Inputs

                                            ### Scalars

                                            **version**::String (optional): In major.minor.patch format.

                                            ### Axes

                                            **cell** (required): The sampled single cells.

                                            **gene** (required): The sampled genes.

                                            ### Vectors

                                            **gene @ noisy**::Bool (optional): Mask of genes with high variability.

                                            ### Matrices

                                            **cell, gene @ UMIs**::Union{UInt16, UInt32, UInt64, UInt8} \
                                            (required): The number of sampled scRNA molecules.

                                            ## Outputs

                                            ### Scalars

                                            **quality**::Float64 (created): Overall output quality \
                                            score between 0.0 and 1.0.

                                            ### Axes

                                            **block** (optional): Blocks of cells.

                                            ### Vectors

                                            **cell @ special**::Bool (optional): Computed \
                                            mask of special cells, if requested.

                                            ### Tensors

                                            **block; cell, gene @ match**::Union{Float32, Float64} (optional): How \
                                            well the gene of the cell match the block.
                                            """
        end

        nested_test("links") do
            # The `@ref` of a description resolves only in the package documenting what it refers to, so the contract
            # says which package that is.
            nested_test("local") do
                @test formatdoc(@doc local_link) == """
                                                    Local

                                                    ## Inputs

                                                    ### Axes

                                                    **cell** (required): See [`Contract`](@ref) for details.
                                                    """
            end

            nested_test("stripped") do
                @test formatdoc(@doc stripped_link) == """
                                                       Stripped

                                                       ## Inputs

                                                       ### Axes

                                                       **cell** (required): See `Contract` for details.
                                                       """
            end

            nested_test("compute") do
                daf = MemoryDaf(; name = "test!")
                add_axis!(daf, "cell", ["A", "B"])
                @test local_link(daf) === nothing
                @test stripped_link(daf) === nothing
                @test external_link(daf) === nothing
                return nothing
            end

            nested_test("external") do
                @test formatdoc(@doc external_link) == """
                                                       External

                                                       ## Inputs

                                                       ### Axes

                                                       **cell** (required): See [`Contract`](@extref \
                                                       DataAxesFormats DataAxesFormats.Contracts.Contract) for details.
                                                       """
            end
        end

        nested_test("relaxed") do
            @test formatdoc(@doc relaxed) == """
                                             Relaxed

                                             ## Inputs

                                             Additional inputs may be used depending on the parameter(s).

                                             ## Outputs

                                             Additional outputs may be created depending on the parameter(s).
                                             """
        end
    end

    nested_test("cross") do
        first = MemoryDaf(; name = "first!")
        second = MemoryDaf(; name = "second!")

        nested_test("()") do
            set_scalar!(first, "version", "0.0")
            set_scalar!(second, "quality", 1.0)
            @test cross(first; second) === nothing
            @test get_scalar(first, "quality") == 1.0
            @test get_scalar(second, "version") == "0.0"
        end

        nested_test("unspecialized") do
            set_scalar!(first, "version", "0.0")
            set_scalar!(second, "quality", 1.0)
            chain = chain_writer([second, MemoryDaf(; name = "top!")]; name = "chain!")
            @test cross(first; second) === nothing
            @test cross(first; second = chain, overwrite = true) === nothing
            specialization_types = compute_specialization_types("cross")
            @test !isempty(specialization_types)
            @test !any(is_specialized_on_daf, specialization_types)
        end

        nested_test("note") do
            third = MemoryDaf(; name = "third!")
            set_scalar!(first, "version", "0.0")
            set_scalar!(second, "quality", 1.0)
            @test cross_note(first; second, third) === nothing
            @test get_scalar(first, "quality") == 1.0
            @test get_scalar(second, "version") == "0.0"
            @test get_scalar(third, "note") == "Noteworthy."
        end

        nested_test("overwrite") do
            set_scalar!(first, "version", "0.0")
            set_scalar!(first, "quality", 0.0)
            set_scalar!(second, "quality", 1.0)
            set_scalar!(second, "version", "1.0")
            @test cross(first; second, overwrite = true) === nothing
            @test get_scalar(first, "quality") == 1.0
            @test get_scalar(second, "version") == "0.0"
        end

        nested_test("!overwrite") do
            set_scalar!(first, "version", "0.0")
            set_scalar!(first, "quality", 0.0)
            set_scalar!(second, "quality", 1.0)
            set_scalar!(second, "version", "1.0")
            @test_throws chomp("""
                         pre-existing CreatedOutput scalar: quality
                         for the computation: Main.cross
                         on the daf data: first!
                         """) cross(first; second)
            @test get_scalar(first, "quality") == 0.0
            @test get_scalar(second, "version") == "1.0"
        end

        nested_test("maybe") do
            nested_test("given") do
                set_scalar!(second, "quality", 1.0)
                @test maybe_cross(first; second) === nothing
                @test get_scalar(first, "quality") == 1.0
            end

            nested_test("missing") do
                @test_throws chomp("""
                             missing input scalar: quality
                             with type: Float64
                             for the computation: Main.maybe_cross
                             on the daf data: second!
                             """) maybe_cross(first; second)
            end

            nested_test("nothing") do
                @test maybe_cross(first; second = nothing) === nothing
                @test get_scalar(first, "quality") == 0.0
            end

            nested_test("omitted") do
                @test maybe_cross(first) === nothing
                @test get_scalar(first, "quality") == 0.0
            end
        end

        nested_test("missing") do
            nested_test("first") do
                set_scalar!(second, "quality", 0.0)
                @test_throws chomp("""
                             missing input scalar: version
                             with type: String
                             for the computation: Main.cross
                             on the daf data: first!
                             """) cross(first; second)
            end

            nested_test("second") do
                set_scalar!(first, "version", "0.0")
                @test_throws chomp("""
                             missing input scalar: quality
                             with type: Float64
                             for the computation: Main.cross
                             on the daf data: second!
                             """) cross(first; second)
            end
        end

        nested_test("docs") do
            nested_test("dual") do
                @test formatdoc(@doc cross) == """
                    Dual

                    # First

                    ## Inputs

                    ### Scalars

                    **version**::String (required): In major.minor.patch format.

                    ## Outputs

                    ### Scalars

                    **quality**::Float64 (created): Overall output quality \
                    score between 0.0 and 1.0.

                    # Second

                    ## Inputs

                    ### Scalars

                    **quality**::Float64 (required): Overall output quality score between 0.0 and 1.0.

                    ## Outputs

                    ### Scalars

                    **version**::String (created): In major.minor.patch format.
                    """
            end

            nested_test("triple") do
                @test formatdoc(@doc cross_note) == """
                    Triple

                    # First

                    ## Inputs

                    ### Scalars

                    **version**::String (required): In major.minor.patch format.

                    ## Outputs

                    ### Scalars

                    **quality**::Float64 (created): Overall output quality \
                    score between 0.0 and 1.0.

                    # Second

                    ## Inputs

                    ### Scalars

                    **quality**::Float64 (required): Overall output quality score between 0.0 and 1.0.

                    ## Outputs

                    ### Scalars

                    **version**::String (created): In major.minor.patch format.

                    # Third

                    ## Outputs

                    ### Scalars

                    **note**::String (created): Some note.
                    """
            end
        end

        nested_test("!doc2") do
            @test_throws chomp("""
                         no second contract associated with: Main.missing_second
                         use: @computation Contract(...) Contract(...) function Main.missing_second(...)
                         """) formatdoc(@doc missing_second)
        end

        nested_test("!default") do
            @test_throws chomp("""
                         no parameter (with default): x
                         exists for the function: Main.missing_default
                         """) formatdoc(@doc missing_default)
        end
    end
end
