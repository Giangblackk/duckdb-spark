cmake_minimum_required(VERSION 3.20...3.29)

# set cmake standard to 17 due to protobuf
set(CMAKE_CXX_STANDARD 17)

# Set extension name here
set(TARGET_NAME spark)

set(EXTENSION_NAME ${TARGET_NAME}_extension)
set(LOADABLE_EXTENSION_NAME ${TARGET_NAME}_loadable_extension)

add_subdirectory(proto)

# find Protobuf and gRPC libraries
find_package(Protobuf CONFIG REQUIRED)
find_package(gRPC CONFIG REQUIRED)
find_package(Snappy CONFIG REQUIRED)
if(TARGET Snappy::snappy AND NOT TARGET Snappy::snappy-static)
# Arrow 20's static config expects Snappy::snappy-static, while vcpkg exports Snappy::snappy.
add_library(Snappy::snappy-static INTERFACE IMPORTED)
set_target_properties(Snappy::snappy-static
PROPERTIES INTERFACE_LINK_LIBRARIES Snappy::snappy)
endif()
find_package(Arrow REQUIRED)

project(${TARGET_NAME})
include_directories(src/include)
include_directories(src/include/storage)

set(EXTENSION_SOURCES
    src/spark_extension.cpp
    src/spark_client.cpp
    src/spark_storage.cpp
    src/spark_utils.cpp
    src/spark_execute_query.cpp
    src/spark_execute_command.cpp
    src/spark_scan_table.cpp
    src/spark_arrow_reader.cpp
    src/storage/spark_catalog.cpp
    src/storage/spark_transaction.cpp
    src/storage/spark_catalog_set.cpp
    src/storage/spark_schema_entry.cpp
    src/storage/spark_schema_set.cpp
    src/storage/spark_table_set.cpp
    src/storage/spark_table_entry.cpp
    src/storage/spark_insert.cpp
    src/spark_expressions.cpp
    src/spark_optimizer.cpp)

build_static_extension(${TARGET_NAME} ${EXTENSION_SOURCES})
build_loadable_extension(${TARGET_NAME} " " ${EXTENSION_SOURCES})

# The static DuckDB extension is consumed by DuckDB helper tools such as
# `plan_serializer`, which are built as C++11 in DuckDB v1.5.x. The Spark
# dependency graph requires C++17, so we link these dependencies normally for
# building the extension itself, then rewrite the static extension interface so
# downstream consumers only inherit link requirements, not compile features.

function(link_libraries_to_extension target_name)
    set(extension_link_deps
        gRPC::gpr
        gRPC::grpc
        gRPC::grpc++
        gRPC::grpc++_alts
        protobuf::libprotobuf
        "$<IF:$<BOOL:${ARROW_BUILD_STATIC}>,Arrow::arrow_static,Arrow::arrow_shared>"
        spark_proto
    )
    target_link_libraries(${target_name} ${extension_link_deps})

    get_target_property(target_type ${target_name} TYPE)
    if(target_type STREQUAL "STATIC_LIBRARY")
        get_target_property(interface_link_libraries ${target_name}
                            INTERFACE_LINK_LIBRARIES)
        if(interface_link_libraries STREQUAL
           "interface_link_libraries-NOTFOUND")
            set(interface_link_libraries "")
        endif()
        foreach(link_dep IN LISTS extension_link_deps)
            list(REMOVE_ITEM interface_link_libraries "${link_dep}")
            list(APPEND interface_link_libraries "$<LINK_ONLY:${link_dep}>")
        endforeach()
        set_property(
            TARGET ${target_name} PROPERTY INTERFACE_LINK_LIBRARIES
                                           "${interface_link_libraries}")
    endif()
endfunction()

link_libraries_to_extension(${EXTENSION_NAME})
link_libraries_to_extension(${LOADABLE_EXTENSION_NAME})

install(
  TARGETS ${EXTENSION_NAME}
  EXPORT "${DUCKDB_EXPORT_SET}"
  LIBRARY DESTINATION "${INSTALL_LIB_DIR}"
  ARCHIVE DESTINATION "${INSTALL_LIB_DIR}")
