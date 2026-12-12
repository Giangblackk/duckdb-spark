#include "duckdb/common/helper.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/optimizer/optimizer_extension.hpp"
#include "duckdb/storage/storage_extension.hpp"
#include "spark_execute_command.hpp"
#include "spark_execute_query.hpp"
#include "spark_optimizer.hpp"
#include "spark_scan_table.hpp"
#include "spark_storage.hpp"
#define DUCKDB_EXTENSION_MAIN

#include "spark_extension.hpp"

#include <duckdb/parser/parsed_data/create_scalar_function_info.hpp>
#include <grpc/grpc.h>
#include <grpcpp/grpcpp.h>

#define SPARK_EXTENSION_VERSION "0.1.1"

namespace duckdb {

static void LoadInternal(ExtensionLoader &loader) {
	ScalarFunction spark_version_fn("spark_version", {LogicalType::VARCHAR}, LogicalType::VARCHAR,
	                                spark::SparkVersionFunction);
	spark_version_fn.SetFallible();
	loader.RegisterFunction(std::move(spark_version_fn));

	spark::SparkScanTableFunction spark_scan_table_function;
	loader.RegisterFunction(spark_scan_table_function);

	spark::SparkExecuteQueryFunction spark_query_function;
	loader.RegisterFunction(spark_query_function);

	spark::SparkExecuteCommandFunction spark_command_function;
	loader.RegisterFunction(spark_command_function);

	auto &config = DBConfig::GetConfig(loader.GetDatabaseInstance());
	StorageExtension::Register(config, "spark", make_shared_ptr<spark::SparkStorageExtension>());

	// Register Spark optimizer extension, which rewrites supported pushdown to spark queries
	OptimizerExtension spark_optimizer;
	spark_optimizer.pre_optimize_function = spark::SparkOptimizer::PreOptimize;
	spark_optimizer.optimize_function = spark::SparkOptimizer::Optimize;
	OptimizerExtension::Register(config, std::move(spark_optimizer));
}

void SparkExtension::Load(ExtensionLoader &loader) {
	LoadInternal(loader);
}
std::string SparkExtension::Name() {
	return "spark";
}

std::string SparkExtension::Version() const {
	return SPARK_EXTENSION_VERSION;
}

} // namespace duckdb

extern "C" {

DUCKDB_CPP_EXTENSION_ENTRY(spark, loader) {
	duckdb::LoadInternal(loader);
}
}
