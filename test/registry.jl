import DataAxesFormats.Registry.EltwiseOperation
import DataAxesFormats.Registry.@query_operation
import DataAxesFormats.Registry.ReductionOperation
import DataAxesFormats.Registry.register_query_operation

struct TestEltwiseOp <: EltwiseOperation end
@query_operation TestEltwiseOp

struct TestReductionOp <: ReductionOperation end
@query_operation TestReductionOp

struct TestInitEltwiseOp <: EltwiseOperation end

# A package registers its operations from its `__init__`, so a function.
function register_test_init_operations()::Nothing
    @query_operation TestInitEltwiseOp
    return nothing
end

nested_test("registry") do
    nested_test("registered from a function") do
        register_test_init_operations()
        @test haskey(DataAxesFormats.Registry.ELTWISE_REGISTERED_OPERATIONS, "TestInitEltwiseOp")
        register_test_init_operations()
        @test haskey(DataAxesFormats.Registry.ELTWISE_REGISTERED_OPERATIONS, "TestInitEltwiseOp")
    end

    nested_test("conflicting") do
        nested_test("eltwise") do
            @test_throws chomp("""
                         conflicting registrations for the eltwise operation: TestEltwiseOp
                         first in: $(@__FILE__):7
                         second in: $(@__FILE__):-1
                         """) register_query_operation(TestEltwiseOp, @__FILE__, -1)
        end

        nested_test("reduction") do
            @test_throws chomp("""
                         conflicting registrations for the reduction operation: TestReductionOp
                         first in: $(@__FILE__):10
                         second in: $(@__FILE__):-1
                         """) register_query_operation(TestReductionOp, @__FILE__, -1)
        end
    end
end
