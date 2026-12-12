#include "storage/spark_catalog.hpp"

#include "duckdb/catalog/catalog_entry.hpp"
#include "duckdb/common/enum_util.hpp"
#include "duckdb/common/enums/on_create_conflict.hpp"
#include "duckdb/common/exception/binder_exception.hpp"
#include "duckdb/common/helper.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/parser/parsed_data/create_schema_info.hpp"
#include "duckdb/parser/parsed_data/drop_info.hpp"
#include "duckdb/parser/qualified_name.hpp"
#include "duckdb/storage/database_size.hpp"
#include "spark_client.hpp"
#include "spark_options.hpp"
#include "spark_schema_entry.hpp"
#include "spark_schema_set.hpp"
#include "spark_utils.hpp"

#include <utility>

namespace duckdb {
namespace spark {
SparkCatalog::SparkCatalog(AttachedDatabase &db_p, const string &connection_str, SparkAttachOptions options_p)
    : Catalog(db_p), config(SparkConfig::FromURI(connection_str)), options(std::move(options_p)), schemas(*this),
      db_path(connection_str) {
}

void SparkCatalog::Initialize(bool load_builtin) {
}

void SparkCatalog::Initialize(optional_ptr<ClientContext> context, bool load_builtin) {
	if (context) {
		spark_client = SparkGRPCClient::GetOrCreateSparkClient(*context, config.GetEndpoint());
		// if not default spark catalog, set current catalog for spark gRPC client
		if (options.catalog != SPARK_DEFAULT_CATALOG) {
			auto plan = spark_client->PlanSetCurrentCatalog(options.catalog);
			auto status = spark_client->GetStatus(plan);
			if (!status.ok()) {
				throw BinderException("Fail to set spark catalog: `%s`. Error: `%s`.", options.catalog,
				                      status.error_message());
			}
		}
	}
	Initialize(load_builtin);
}

optional_ptr<CatalogEntry> SparkCatalog::CreateSchema(CatalogTransaction transaction, CreateSchemaInfo &info) {
	// short-circuit for not implemented cases
	if (info.on_conflict == OnCreateConflict::ALTER_ON_CONFLICT) {
		throw NotImplementedException("ALTER ON CONFLICT in CreateSchema is not implemented for Spark");
	} else if (info.on_conflict == OnCreateConflict::REPLACE_ON_CONFLICT) {
		throw NotImplementedException("REPLACE ON CONFLICT in CreateSchema is not supported by Spark");
	}
	EntryLookupInfo lookup_info(CatalogType::SCHEMA_ENTRY, QualifiedName(info.SchemaName()));
	auto existing_entry = LookupSchema(transaction, lookup_info, OnEntryNotFound::RETURN_NULL);
	if (existing_entry) {
		if (info.on_conflict == OnCreateConflict::ERROR_ON_CONFLICT) {
			// CREATE SCHEMA: if the schema already exists, throw error
			throw CatalogException("schema `%s.%s` already existed.", info.SchemaCatalog().GetIdentifierName(),
			                       info.SchemaName().GetIdentifierName());
		} else if (info.on_conflict == OnCreateConflict::IGNORE_ON_CONFLICT) {
			// CREATE SCHEMA IF NOT EXISTS: if the schema already exists, simply return the existing entry
			return existing_entry->Cast<CatalogEntry>();
		} else if (info.on_conflict == OnCreateConflict::REPLACE_ON_CONFLICT) {
			// CREATE OR REPLACE TABLE: if the schema already exists, drop schema first.
			// The drop will fail if the schema exists and is NOT EMPTY.
			DropInfo drop_info;
			drop_info.SetCatalog(info.SchemaCatalog());
			drop_info.SetName(info.SchemaName());
			drop_info.type = CatalogType::SCHEMA_ENTRY;
			drop_info.if_not_found = OnEntryNotFound::RETURN_NULL;
			DropSchema(transaction.GetContext(), drop_info);
		}
	}
	return schemas.CreateSchema(transaction.GetContext(), info);
}

void SparkCatalog::DropSchema(ClientContext &context, DropInfo &info) {
	return schemas.DropEntry(context, info);
};

optional_ptr<SchemaCatalogEntry> SparkCatalog::LookupSchema(CatalogTransaction transaction,
                                                            const EntryLookupInfo &schema_lookup,
                                                            OnEntryNotFound if_not_found) {
	auto &schema_name = schema_lookup.GetEntryName();
	if (schema_name == DEFAULT_SCHEMA) {
		if (if_not_found == OnEntryNotFound::RETURN_NULL) {
			return nullptr;
		}
		throw CatalogException(schema_lookup.GetErrorContext(), "Schema with name \"%s\" not found", schema_name);
	}
	auto entry = schemas.GetEntry(transaction.GetContext(), schema_lookup);
	if (!entry && if_not_found != OnEntryNotFound::RETURN_NULL) {
		throw CatalogException(schema_lookup.GetErrorContext(), "Schema with name \"%s\" not found", schema_name);
	}
	return reinterpret_cast<SchemaCatalogEntry *>(entry.get());
	return nullptr;
}

void SparkCatalog::ScanSchemas(ClientContext &context, std::function<void(SchemaCatalogEntry &)> callback) {
	schemas.Scan(context, [&](CatalogEntry &schema) { callback(schema.Cast<SparkSchemaEntry>()); });
}

PhysicalOperator &SparkCatalog::PlanDelete(ClientContext &context, PhysicalPlanGenerator &planner, LogicalDelete &op,
                                           PhysicalOperator &plan) {
	throw BinderException("Spark does not supported DELETE yet.");
}
PhysicalOperator &SparkCatalog::PlanUpdate(ClientContext &context, PhysicalPlanGenerator &planner, LogicalUpdate &op,
                                           PhysicalOperator &plan) {
	throw BinderException("Spark does not supported UPDATE yet.");
}
PhysicalOperator &SparkCatalog::PlanMergeInto(ClientContext &context, PhysicalPlanGenerator &planner,
                                              LogicalMergeInto &op, PhysicalOperator &plan) {
	throw BinderException("Spark does not supported MERGE INTO yet.");
}

DatabaseSize SparkCatalog::GetDatabaseSize(ClientContext &context) {
	// Use the tables.list API method to list all tables in the dataset
	// for each table, get the "numBytes" property
	// Sum these up to get the total size of the dataset
	throw BinderException("Spark does not support getting database size");
}

bool SparkCatalog::HasConflictingAttachOptions(const string &path, const AttachOptions &options) {
	// Currently there is no way to identify conflicts in attach options from `ATTACH OR REPLACE` command for Spark
	// Catalog. Just to be sure the Spark catalog is updated, this function always return true for conflict.
	return true;
}
} // namespace spark
} // namespace duckdb
