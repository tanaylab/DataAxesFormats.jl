# Test that the computations follow their contracts. This is read when `DataAxesFormats` is loaded.
ENV["DAF_ENFORCE_CONTRACTS"] = "true"

using DataAxesFormats

using Test

using Base.MathConstants
using CodecBzip2
using CodecZstd
using DiskArrays
using Documenter
using ExceptionUnwrapping
using H5Zblosc
using H5Zzstd
using HDF5
using HTTP
using JSON
using LinearAlgebra
using Sockets
using Logging
using Muon
using NamedArrays
using NestedTests
using SparseArrays
using TanayLabUtilities
using Zarr
using ZipArchives

import Random

setup_logger(; level = Info)

test_prefixes(ARGS)

Random.seed!(123456)
TanayLabUtilities.MatrixLayouts.GLOBAL_INEFFICIENT_ACTION_HANDLER = ErrorHandler
abort_on_first_failure(true)
start_hang_watchdog()

function with_unwrapping_exceptions(action::Function)::Any
    try
        return action()
    catch exception
        while true
            if exception isa CompositeException
                inner_exception = exception.exceptions[1]
            elseif exception isa TaskFailedException
                inner_exception = unwrap_exception_to_root(exception)
            else
                inner_exception = exception
            end
            if inner_exception === exception
                throw(exception)
            end
            exception = inner_exception
        end
    end
end

nested_test("doctests") do
    DocMeta.setdocmeta!(DataAxesFormats, :DocTestSetup, :(using DataAxesFormats); recursive = true)
    return doctest(DataAxesFormats; manual = false)
end

include("http_helpers.jl")
include("metadata_helpers.jl")
include("keys.jl")
include("packed_format.jl")
include("lazy_sparse.jl")
include("read_only.jl")
include("cache_groups.jl")
include("data.jl")
include("anndata.jl")
include("reconstruction.jl")
include("tokens.jl")
include("queries.jl")
include("registry.jl")
include("operations.jl")
include("chains.jl")
include("complete.jl")
include("views.jl")
include("contracts.jl")
include("computations.jl")
include("copies.jl")
include("copy_packed.jl")
include("concat.jl")
include("adapters.jl")
include("groups.jl")
include("reorder.jl")
include("zarr_convert.jl")
include("mmap_zip_stores.jl")
include("memory_mappings.jl")
include("example_data.jl")
include("workloads.jl")

run_nested_tests()
