#include "spark_arrow_reader.hpp"

#include "spark_client.hpp"

#include <arrow/buffer.h>
#include <arrow/io/memory.h>
#include <arrow/ipc/api.h>
#include <arrow/util/iterator.h>

namespace duckdb {
namespace spark {

unique_ptr<ArrowArrayStreamWrapper> SparkStreamFactory::ProduceStream(ArrowStreamParameters & /*params*/) {
	auto wrapper = make_uniq<ArrowArrayStreamWrapper>();

	auto st = spark_client->GetSparkStreamState(plan);

	// Create Arrow iterator
	auto iter = arrow::MakeFunctionIterator([st]() -> arrow::Result<std::shared_ptr<arrow::RecordBatch>> {
		return SparkGRPCClient::IterateSparkSteamState(st);
	});
	// Convert Iterator => RecordBatchReader => ArrowArrayStream
	auto schema = spark_client->AnalyzePlanToArrowSchema(plan);
	auto rb_reader = std::make_shared<IteratorBatchReader>(std::move(iter), schema);

	auto export_status = arrow::ExportRecordBatchReader(rb_reader, &wrapper->arrow_array_stream);
	if (!export_status.ok()) {
		throw BinderException("Arrow export failed: " + export_status.ToString());
	}
	return wrapper;
}

void SparkStreamFactory::GetSchema(ArrowSchema &schema) {
	auto arrow_schema = spark_client->AnalyzePlanToArrowSchema(plan);

	auto status = arrow::ExportSchema(*arrow_schema, &schema);
	if (!status.ok()) {
		throw BinderException("Arrow export failed: " + status.ToString());
	}
}

} // namespace spark
} // namespace duckdb
