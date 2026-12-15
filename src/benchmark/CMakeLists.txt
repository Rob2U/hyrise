include_directories(${CMAKE_CURRENT_SOURCE_DIR})

add_executable(
    hyriseMicroBenchmarks

    micro_benchmark_basic_fixture.cpp
    micro_benchmark_basic_fixture.hpp
    micro_benchmark_main.cpp
    micro_benchmark_utils.cpp
    micro_benchmark_utils.hpp
    operators/aggregate_benchmark.cpp
    operators/difference_benchmark.cpp
    operators/join_benchmark.cpp
    operators/join_aggregate_benchmark.cpp
    operators/projection_benchmark.cpp
    operators/union_positions_benchmark.cpp
    operators/sort_benchmark.cpp
    operators/sql_benchmark.cpp
    operators/table_scan_benchmark.cpp
    operators/table_scan_sorted_benchmark.cpp
    operators/union_all_benchmark.cpp
    tpch_data_micro_benchmark.cpp
    tpch_table_generator_benchmark.cpp
)

target_link_libraries(
    hyriseMicroBenchmarks
    PRIVATE

    hyrise
    hyriseBenchmarkLib
)

# We link google benchmark as system library to ignore -Wshift-sign-overflow warnings introduced with
# https://github.com/google/benchmark/commit/926f61da9ac8d0100eb75a5246b45484cc9c94b7
target_link_libraries_system(
    hyriseMicroBenchmarks

    benchmark::benchmark
)

add_executable(
    hyriseBenchmarkPlayground

    benchmark_playground.cpp
    micro_benchmark_basic_fixture.cpp
    micro_benchmark_basic_fixture.hpp
    micro_benchmark_main.cpp
    micro_benchmark_utils.cpp
    micro_benchmark_utils.hpp
)

target_link_libraries(
    hyriseBenchmarkPlayground
    PRIVATE

    hyrise
    hyriseBenchmarkLib
)

# Ignore -Wshift-sign-overflow of google benchmark introduced with
# https://github.com/google/benchmark/commit/926f61da9ac8d0100eb75a5246b45484cc9c94b7
target_link_libraries_system(
    hyriseBenchmarkPlayground

    benchmark::benchmark
)

# General purpose benchmark runner
add_executable(
    hyriseBenchmarkFileBased

    file_based_benchmark.cpp
)

target_link_libraries(
    hyriseBenchmarkFileBased

    hyrise
    hyriseBenchmarkLib
)

# Configure hyriseBenchmarkTPCH
add_executable(hyriseBenchmarkTPCH tpch_benchmark.cpp)

target_link_libraries(
    hyriseBenchmarkTPCH

    hyrise
    hyriseBenchmarkLib
)

# Configure hyriseBenchmarkTPCC
add_executable(hyriseBenchmarkTPCC tpcc_benchmark.cpp)
target_link_libraries(
    hyriseBenchmarkTPCC

    hyrise
    hyriseBenchmarkLib
)

# Configure hyriseBenchmarkTPCDS
add_executable(hyriseBenchmarkTPCDS tpcds_benchmark.cpp)

target_link_libraries(
    hyriseBenchmarkTPCDS

    hyrise
    hyriseBenchmarkLib
)

# Configure hyriseBenchmarkJoinOrder
add_executable(
    hyriseBenchmarkJoinOrder

    join_order_benchmark.cpp
)

target_link_libraries(
    hyriseBenchmarkJoinOrder

    hyrise
    hyriseBenchmarkLib
)

# Configure hyriseBenchmarkStarSchema
add_executable(
    hyriseBenchmarkStarSchema

    star_schema_benchmark.cpp
)

target_link_libraries(
    hyriseBenchmarkStarSchema

    hyrise
    hyriseBenchmarkLib
)

# Evaluation of the input modes of ordered partition execution (scan mode) with TPC-H Q9
add_executable(hyriseScanModeEvaluation scan_mode_evaluation.cpp)

target_link_libraries(
    hyriseScanModeEvaluation

    hyrise
    hyriseBenchmarkLib
)

# Benchmark of ordered partition execution (OPE) with the SmartRabbit versions of TPC-H. One program for each query in
# ope/qNN.cpp, with a shared framework. The query programs do not fail on warnings, so that a plan in progress can be
# built.
add_library(hyriseOpeFramework STATIC ope/ope_framework.cpp)
target_link_libraries(
    hyriseOpeFramework

    hyrise
    hyriseBenchmarkLib
)

file(GLOB OPE_QUERY_SOURCES CONFIGURE_DEPENDS ${CMAKE_CURRENT_SOURCE_DIR}/ope/q*.cpp)
foreach(OPE_QUERY_SOURCE ${OPE_QUERY_SOURCES})
    get_filename_component(OPE_QUERY ${OPE_QUERY_SOURCE} NAME_WE)
    add_executable(hyriseOpe_${OPE_QUERY} ${OPE_QUERY_SOURCE})
    target_compile_options(hyriseOpe_${OPE_QUERY} PRIVATE -Wno-error)
    target_link_libraries(
        hyriseOpe_${OPE_QUERY}

        hyriseOpeFramework
        hyrise
        hyriseBenchmarkLib
    )
endforeach()
