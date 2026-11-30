cmake_minimum_required(VERSION 3.5)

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

# Link OpenSSL in both the static library as the loadable extension
target_link_libraries(
  ${EXTENSION_NAME}
  gRPC::gpr
  gRPC::grpc
  gRPC::grpc++
  gRPC::grpc++_alts
  protobuf::libprotobuf
  "$<IF:$<BOOL:${ARROW_BUILD_STATIC}>,Arrow::arrow_static,Arrow::arrow_shared>"
  spark_proto)

install(
  TARGETS ${EXTENSION_NAME}
  EXPORT "${DUCKDB_EXPORT_SET}"
  LIBRARY DESTINATION "${INSTALL_LIB_DIR}"
  ARCHIVE DESTINATION "${INSTALL_LIB_DIR}")
