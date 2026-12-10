#include "spark_expressions.hpp"

#include "duckdb.h"
#include "duckdb/common/enums/expression_type.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/helper.hpp"
#include "duckdb/common/hugeint.hpp"
#include "duckdb/common/types.hpp"
#include "duckdb/common/types/date.hpp"
#include "duckdb/common/types/hugeint.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include "duckdb/common/types/value.hpp"
#include "duckdb/common/unique_ptr.hpp"
#include "duckdb/common/vector.hpp"
#include "duckdb/planner/bound_tokens.hpp"
#include "duckdb/planner/expression/bound_between_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/expression/legacy_bound_comparison_expression.hpp"
#include "spark/connect/expressions.pb.h"
#include "spark/connect/types.pb.h"
#include "spark_utils.hpp"

#include <cstddef>
#include <cstdint>
#include <string>

namespace duckdb {
namespace spark {

unique_ptr<::spark::connect::Expression::Literal> ValueToLiteral(const Value &value) {
	auto literal = make_uniq<::spark::connect::Expression::Literal>();

	// Handle NULL value case first, because any data type can be NULL
	if (value.IsNull()) {
		auto literal_null = literal->mutable_null();
		literal_null->mutable_null()->CopyFrom(::spark::connect::DataType::NULL_());
		return literal;
	}

	// parsing only duckdb literal/primitive data types to Spark literal data types
	switch (value.type().id()) {
	case LogicalTypeId::SQLNULL: {
		auto literal_null = literal->mutable_null();
		literal_null->mutable_null()->CopyFrom(::spark::connect::DataType::NULL_());
		break;
	}
	case LogicalTypeId::BOOLEAN: {
		literal->set_boolean(value.GetValue<bool>());
		break;
	}
	case LogicalTypeId::TINYINT: {
		literal->set_byte(value.GetValue<int8_t>());
		break;
	}
	case LogicalTypeId::SMALLINT: {
		literal->set_short_(value.GetValue<int16_t>());
		break;
	}
	case LogicalTypeId::INTEGER: {
		literal->set_integer(value.GetValue<int32_t>());
		break;
	}
	case LogicalTypeId::BIGINT: {
		literal->set_long_(value.GetValue<int64_t>());
		break;
	}
	case LogicalTypeId::DATE: {
		literal->set_date(value.GetValue<date_t>().days);
		break;
	}
	// all timestamp types is converted to int64 - units of microseconds since the UNIX epoch.
	case LogicalTypeId::TIMESTAMP_SEC: {
		literal->set_timestamp(value.GetValue<timestamp_sec_t>().epoch().value);
		break;
	}
	case LogicalTypeId::TIMESTAMP_MS: {
		literal->set_timestamp(value.GetValue<timestamp_ms_t>().epoch().value);
		break;
	}
	case LogicalTypeId::TIMESTAMP: {
		literal->set_timestamp_ntz(value.GetValue<timestamp_t>().epoch().value);
		break;
	}
	case LogicalTypeId::TIMESTAMP_TZ: {
		literal->set_timestamp(value.GetValue<timestamp_tz_t>().epoch().value);
		break;
	}
	case LogicalTypeId::TIMESTAMP_NS: {
		literal->set_timestamp(value.GetValue<timestamp_ns_t>().epoch().value);
		break;
	}
	case LogicalTypeId::DECIMAL: {
		auto literal_decimal = literal->mutable_decimal();
		auto hugeint_val = value.GetValueUnsafe<hugeint_t>();
		auto decimal_str = Hugeint::ToString(hugeint_val);
		auto scale = DecimalType::GetScale(value.type());
		auto precision = DecimalType::GetWidth(value.type());

		if (scale > 0) {
			if (decimal_str.length() <= static_cast<size_t>(scale)) {
				// Add leading zeros if necessary
				decimal_str = string(scale - decimal_str.length(), '0') + decimal_str;
			}
			decimal_str.insert(decimal_str.length() - scale, ".");
		}
		literal_decimal->set_value(decimal_str);
		literal_decimal->set_scale(scale);
		literal_decimal->set_precision(precision);
		break;
	}
	case LogicalTypeId::FLOAT: {
		literal->set_float_(value.GetValue<float>());
		break;
	}
	case LogicalTypeId::DOUBLE: {
		literal->set_double_(value.GetValue<double>());
		break;
	}
	case LogicalTypeId::CHAR:
	case LogicalTypeId::VARCHAR: {
		literal->set_string(value.GetValue<string>());
		break;
	}
	case LogicalTypeId::BLOB: {
		auto str_val = value.GetValue<string>();
		auto *chr = str_val.c_str();
		literal->set_binary(chr, str_val.size());
		break;
	}
	case LogicalTypeId::BIT: {
		literal->set_string(value.GetValue<string>());
		break;
	}

	case LogicalTypeId::STRUCT: {
		const auto &value_type = value.type();
		auto struct_literal = literal->mutable_struct_();

		auto child_types_and_names = StructType::GetChildTypes(value_type);
		vector<string> child_names;
		vector<LogicalType> child_types;
		for (auto &[child_name, child_type] : child_types_and_names) {
			child_names.push_back(child_name.GetIdentifierName());
			child_types.push_back(child_type);
		}
		vector<idx_t> not_nulls;
		struct_literal->mutable_struct_type()->CopyFrom(ConvertDuckDBToSparkType(child_types, child_names));

		vector<Value> children = StructValue::GetChildren(value);
		for (auto &child : children) {
			auto child_lit = ValueToLiteral(child);
			if (!child_lit) {
				return nullptr;
			}
			struct_literal->mutable_elements()->Add()->CopyFrom(*child_lit);
		}
		break;
	}
	case LogicalTypeId::MAP: {
		auto map_literal = literal->mutable_map();

		auto key_type = MapType::KeyType(value.type());
		map_literal->mutable_key_type()->CopyFrom(SetSparkType(key_type));
		auto value_type = MapType::ValueType(value.type());
		map_literal->mutable_value_type()->CopyFrom(SetSparkType(value_type));
		auto map_literal_keys = map_literal->mutable_keys();
		auto map_literal_values = map_literal->mutable_values();
		const vector<Value> children = MapValue::GetChildren(value);
		for (auto &child : children) {
			const vector<Value> &struct_child = StructValue::GetChildren(child);
			// key first, value second
			const Value &child_key = struct_child[0];
			const Value &child_value = struct_child[1];
			auto child_key_lit = ValueToLiteral(child_key);
			if (!child_key_lit) {
				return nullptr;
			}
			map_literal_keys->Add()->CopyFrom(*child_key_lit);
			auto child_value_lit = ValueToLiteral(child_value);
			if (!child_value_lit) {
				return nullptr;
			}
			map_literal_values->Add()->CopyFrom(*child_value_lit);
		}
		break;
	}
	case LogicalTypeId::LIST: {
		auto array_literal = literal->mutable_array();

		// extract child type, convert to spark type and set element_type attribute
		auto &child_type = ListType::GetChildType(value.type());
		array_literal->mutable_element_type()->CopyFrom(SetSparkType(child_type));

		// extract children and add to elements list
		const vector<Value> &children = ListValue::GetChildren(value);
		auto array_elements = array_literal->mutable_elements();
		for (auto &child : children) {
			auto child_lit = ValueToLiteral(child);
			if (!child_lit) {
				return nullptr;
			}
			array_elements->Add()->CopyFrom(*child_lit);
		}
		break;
	}
	case LogicalTypeId::ARRAY: {
		auto array_literal = literal->mutable_array();

		// extract child type, convert to spark type and set element_type attribute
		auto &child_type = ArrayType::GetChildType(value.type());
		array_literal->mutable_element_type()->CopyFrom(SetSparkType(child_type));

		// extract children and add to elements list
		const vector<Value> &children = ArrayValue::GetChildren(value);
		auto array_elements = array_literal->mutable_elements();
		for (auto &child : children) {
			auto child_lit = ValueToLiteral(child);
			if (!child_lit) {
				return nullptr;
			}
			array_elements->Add()->CopyFrom(*child_lit);
		}
		break;
	}

	default: {
		return nullptr;
		// throw NotImplementedException("Unsupported literal type for filter pushdown: %s", value.type().ToString());
	}
	}
	return literal;
}

::spark::connect::Expression CombineExpressionWithAnd(const vector<unique_ptr<::spark::connect::Expression>> &exprs) {
	::spark::connect::Expression and_expr;
	auto and_func = and_expr.mutable_unresolved_function();
	and_func->set_function_name("and");
	for (const auto &expr : exprs) {
		and_func->add_arguments()->CopyFrom(*expr);
	}
	return and_expr;
}

unique_ptr<::spark::connect::Expression> ConvertComparisonFunction(const BoundFunctionExpression &expr) {
	auto spark_expr = make_uniq<::spark::connect::Expression>();
	auto func = spark_expr->mutable_unresolved_function();

	auto expr_type = expr.GetExpressionType();

	if (expr_type == ExpressionType::COMPARE_NOT_IN || expr_type == ExpressionType::COMPARE_DISTINCT_FROM) {
		func->set_function_name("not");
		auto sub_expr = func->add_arguments();
		auto sub_func = sub_expr->mutable_unresolved_function();
		switch (expr_type) {
		case ExpressionType::COMPARE_NOT_IN:
			sub_func->set_function_name("in");
			break;
		case ExpressionType::COMPARE_DISTINCT_FROM:
			sub_func->set_function_name("<=>");
			break;
		default:
			break;
		}
		auto left_expr = ConvertExpression(BoundComparisonExpression::Left(expr));
		if (!left_expr) {
			return nullptr;
		}
		sub_func->add_arguments()->CopyFrom(*left_expr);
		auto right_expr = ConvertExpression(BoundComparisonExpression::Right(expr));
		if (!right_expr) {
			return nullptr;
		}
		sub_func->add_arguments()->CopyFrom(*right_expr);
		return spark_expr;
	}

	string function_name;
	switch (expr_type) {
	case ExpressionType::COMPARE_EQUAL:
		function_name = "=";
		break;
	case ExpressionType::COMPARE_NOTEQUAL:
		function_name = "!=";
		break;
	case ExpressionType::COMPARE_LESSTHAN:
		function_name = "<";
		break;
	case ExpressionType::COMPARE_GREATERTHAN:
		function_name = ">";
		break;
	case ExpressionType::COMPARE_LESSTHANOREQUALTO:
		function_name = "<=";
		break;
	case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
		function_name = ">=";
		break;
	case ExpressionType::COMPARE_IN:
		function_name = "in";
		break;
	case ExpressionType::COMPARE_NOT_DISTINCT_FROM:
		function_name = "<=>";
		break;
	default:
		return nullptr;
	}

	func->set_function_name(function_name);
	auto left_expr = ConvertExpression(BoundComparisonExpression::Left(expr));
	if (!left_expr) {
		return nullptr;
	}
	func->add_arguments()->CopyFrom(*left_expr);
	auto right_expr = ConvertExpression(BoundComparisonExpression::Right(expr));
	if (!right_expr) {
		return nullptr;
	}
	func->add_arguments()->CopyFrom(*right_expr);
	return spark_expr;
}

unique_ptr<::spark::connect::Expression> ConvertBetweenFunction(const BoundFunctionExpression &expr) {
	auto spark_expr = make_uniq<::spark::connect::Expression>();
	// X between A and B equivalent to X >= A and X <= B
	auto &input_expr = BoundBetweenExpression::Input(expr);
	auto &lower_expr = BoundBetweenExpression::LowerBound(expr);
	auto &upper_expr = BoundBetweenExpression::UpperBound(expr);
	bool lower_inclusive = BoundBetweenExpression::LowerInclusive(expr);
	bool upper_inclusive = BoundBetweenExpression::UpperInclusive(expr);

	auto func = spark_expr->mutable_unresolved_function();
	func->set_function_name("and");

	auto spark_input_expr = ConvertExpression(input_expr);
	if (!spark_input_expr) {
		return nullptr;
	}
	auto spark_lower_expr = ConvertExpression(lower_expr);
	if (!spark_lower_expr) {
		return nullptr;
	}
	auto spark_upper_expr = ConvertExpression(upper_expr);
	if (!spark_upper_expr) {
		return nullptr;
	}

	// X >= A (or X > A) part
	auto gte_expr = func->add_arguments();
	auto gte_func = gte_expr->mutable_unresolved_function();
	gte_func->set_function_name(lower_inclusive ? ">=" : ">");
	gte_func->add_arguments()->CopyFrom(*spark_input_expr);
	gte_func->add_arguments()->CopyFrom(*spark_lower_expr);

	// X <= B (or X < B) part
	auto lte_expr = func->add_arguments();
	auto lte_func = lte_expr->mutable_unresolved_function();
	lte_func->set_function_name(upper_inclusive ? "<=" : "<");
	lte_func->add_arguments()->CopyFrom(*spark_input_expr);
	lte_func->add_arguments()->CopyFrom(*spark_upper_expr);

	return spark_expr;
}

unique_ptr<::spark::connect::Expression> ConvertOperator(const BoundOperatorExpression &expr) {
	auto spark_expr = make_uniq<::spark::connect::Expression>();
	auto func = spark_expr->mutable_unresolved_function();
	auto op_type = expr.GetExpressionType();
	switch (op_type) {
	case ExpressionType::OPERATOR_NOT: {
		func->set_function_name("not");
		break;
	}
	case duckdb::ExpressionType::COMPARE_IN: {
		func->set_function_name("in");
		break;
	}
	default:
		return nullptr;
		// throw NotImplementedException("Unsupported operation type: %s in BOUND_OPERATOR",
		//                               ExpressionTypeToString(op_type));
	}
	for (idx_t i = 0; i < expr.GetChildren().size(); i++) {
		auto &child_expr = *expr.GetChildren()[i];
		auto spark_child_expr = ConvertExpression(child_expr);
		if (!spark_child_expr) {
			return nullptr;
		} else {
			func->add_arguments()->CopyFrom(*spark_child_expr);
		}
	}
	return spark_expr;
}

unique_ptr<::spark::connect::Expression> ConvertConjunction(const BoundConjunctionExpression &expr) {
	auto spark_expr = make_uniq<::spark::connect::Expression>();
	auto func = spark_expr->mutable_unresolved_function();
	auto conj_type = expr.GetExpressionType();
	switch (conj_type) {
	case ExpressionType::CONJUNCTION_AND:
		func->set_function_name("and");
		break;
	case ExpressionType::CONJUNCTION_OR:
		func->set_function_name("and");
		break;
	case ExpressionType::COMPARE_IN:
		func->set_function_name("in");
		break;
	default:
		return nullptr;
		// throw NotImplementedException("Unsupported operation type: %s in BOUND_CONJUNCTION",
		//                               ExpressionTypeToString(conj_type));
	}
	for (idx_t i = 0; i < expr.GetChildren().size(); i++) {
		auto &child_expr = *expr.GetChildren()[i];
		auto spark_child_expr = ConvertExpression(child_expr);
		if (!spark_child_expr) {
			return nullptr;
		} else {
			func->add_arguments()->CopyFrom(*spark_child_expr);
		}
	}
	return spark_expr;
}

unique_ptr<::spark::connect::Expression> ConvertFunction(const BoundFunctionExpression &expr) {
	// Check if this is actually a comparison (DuckDB 2.0 represents comparisons as BoundFunctionExpression)
	if (BoundComparisonExpression::IsComparison(expr)) {
		return ConvertComparisonFunction(expr);
	}
	// Check if this is a BETWEEN expression
	if (BoundBetweenExpression::HasValidBindData(expr)) {
		return ConvertBetweenFunction(expr);
	}
	// TODO: verify that function is available in Spark Catalog and the function signature is correct
	auto spark_expr = make_uniq<::spark::connect::Expression>();
	auto func = spark_expr->mutable_unresolved_function();
	func->set_function_name(expr.Function().GetName().GetIdentifierName());
	for (idx_t i = 0; i < expr.GetChildren().size(); i++) {
		auto &child_expr = *expr.GetChildren()[i];
		auto spark_child_expr = ConvertExpression(child_expr);
		if (!spark_child_expr) {
			return nullptr;
		} else {
			func->add_arguments()->CopyFrom(*spark_child_expr);
		}
	}
	return spark_expr;
}

unique_ptr<::spark::connect::Expression> ConvertExpression(const Expression &expression) {
	auto expression_class = expression.GetExpressionClass();
	switch (expression_class) {
	case ExpressionClass::INVALID:
		return nullptr;
		// throw InvalidInputException("Invalid Expression");
	case ExpressionClass::LEGACY_BOUND_COMPARISON: {
		auto &comp_expr = expression.Cast<LegacyBoundComparisonExpression>();
		// build a temporary BoundComparisonExpression-like wrapper for reuse
		auto spark_expr = make_uniq<::spark::connect::Expression>();
		auto func = spark_expr->mutable_unresolved_function();
		auto expr_type = comp_expr.GetExpressionType();
		string function_name;
		switch (expr_type) {
		case ExpressionType::COMPARE_EQUAL:
			function_name = "=";
			break;
		case ExpressionType::COMPARE_NOTEQUAL:
			function_name = "!=";
			break;
		case ExpressionType::COMPARE_LESSTHAN:
			function_name = "<";
			break;
		case ExpressionType::COMPARE_GREATERTHAN:
			function_name = ">";
			break;
		case ExpressionType::COMPARE_LESSTHANOREQUALTO:
			function_name = "<=";
			break;
		case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
			function_name = ">=";
			break;
		case ExpressionType::COMPARE_IN:
			function_name = "in";
			break;
		case ExpressionType::COMPARE_NOT_DISTINCT_FROM:
			function_name = "<=>";
			break;
		case ExpressionType::COMPARE_NOT_IN: {
			func->set_function_name("not");
			auto sub_expr = func->add_arguments();
			auto sub_func = sub_expr->mutable_unresolved_function();
			sub_func->set_function_name("in");
			auto left_expr = ConvertExpression(*comp_expr.left);
			if (!left_expr) {
				return nullptr;
			}
			sub_func->add_arguments()->CopyFrom(*left_expr);
			auto right_expr = ConvertExpression(*comp_expr.right);
			if (!right_expr) {
				return nullptr;
			}
			sub_func->add_arguments()->CopyFrom(*right_expr);
			return spark_expr;
		}
		case ExpressionType::COMPARE_DISTINCT_FROM: {
			func->set_function_name("not");
			auto sub_expr = func->add_arguments();
			auto sub_func = sub_expr->mutable_unresolved_function();
			sub_func->set_function_name("<=>");
			auto left_expr = ConvertExpression(*comp_expr.left);
			if (!left_expr) {
				return nullptr;
			}
			sub_func->add_arguments()->CopyFrom(*left_expr);
			auto right_expr = ConvertExpression(*comp_expr.right);
			if (!right_expr) {
				return nullptr;
			}
			sub_func->add_arguments()->CopyFrom(*right_expr);
			return spark_expr;
		}
		default:
			return nullptr;
		}
		func->set_function_name(function_name);
		auto left_expr = ConvertExpression(*comp_expr.left);
		if (!left_expr) {
			return nullptr;
		}
		func->add_arguments()->CopyFrom(*left_expr);
		auto right_expr = ConvertExpression(*comp_expr.right);
		if (!right_expr) {
			return nullptr;
		}
		func->add_arguments()->CopyFrom(*right_expr);
		return spark_expr;
	}
	case ExpressionClass::BOUND_CONSTANT: {
		auto &const_expr = expression.Cast<BoundConstantExpression>();
		const auto &value = const_expr.GetValue();
		// set second argument - the constant value
		auto spark_expr = make_uniq<::spark::connect::Expression>();
		auto literal = ValueToLiteral(value);
		if (!literal) {
			return nullptr;
		}
		spark_expr->mutable_literal()->CopyFrom(*literal);
		return spark_expr;
	}
	case ExpressionClass::BOUND_COLUMN_REF: {
		auto &col_expr = expression.Cast<BoundColumnRefExpression>();
		auto spark_expr = make_uniq<::spark::connect::Expression>();
		spark_expr->mutable_unresolved_attribute()->set_unparsed_identifier(col_expr.GetName().GetIdentifierName());
		return spark_expr;
	}
	case ExpressionClass::LEGACY_BOUND_BETWEEN: {
		auto &between_expr = expression.Cast<BoundFunctionExpression>();
		return ConvertBetweenFunction(between_expr);
	}
	case ExpressionClass::BOUND_OPERATOR: {
		auto &op_expr = expression.Cast<BoundOperatorExpression>();
		return ConvertOperator(op_expr);
	}
	case ExpressionClass::BOUND_CONJUNCTION: {
		auto &conj_expr = expression.Cast<BoundConjunctionExpression>();
		return ConvertConjunction(conj_expr);
	}
	case ExpressionClass::BOUND_FUNCTION: {
		auto &func_expr = expression.Cast<BoundFunctionExpression>();
		return ConvertFunction(func_expr);
	}

	case ExpressionClass::AGGREGATE:
	case ExpressionClass::CASE:
	case ExpressionClass::CAST:
	case ExpressionClass::COLUMN_REF:
	case ExpressionClass::COMPARISON:
	case ExpressionClass::CONJUNCTION:
	case ExpressionClass::CONSTANT:
	case ExpressionClass::DEFAULT:
	case ExpressionClass::FUNCTION:
	case ExpressionClass::OPERATOR:
	case ExpressionClass::STAR:
	case ExpressionClass::SUBQUERY:
	case ExpressionClass::WINDOW:
	case ExpressionClass::PARAMETER:
	case ExpressionClass::COLLATE:
	case ExpressionClass::LAMBDA:
	case ExpressionClass::POSITIONAL_REFERENCE:
	case ExpressionClass::BETWEEN:
	case ExpressionClass::LAMBDA_REF:

	case ExpressionClass::BOUND_AGGREGATE:
	case ExpressionClass::BOUND_CASE:
	case ExpressionClass::LEGACY_BOUND_CAST:
	case ExpressionClass::BOUND_DEFAULT:
	case ExpressionClass::BOUND_PARAMETER:
	case ExpressionClass::BOUND_REF:
	case ExpressionClass::BOUND_SUBQUERY:
	case ExpressionClass::BOUND_WINDOW:
	case ExpressionClass::BOUND_UNNEST:
	case ExpressionClass::BOUND_LAMBDA:
	case ExpressionClass::BOUND_LAMBDA_REF:
	case ExpressionClass::BOUND_EXPANDED:
	default: {
		return nullptr;
		// throw InvalidInputException("Unsupported Expression class: %s", ExpressionClassToString(expression_class));
	}
	}
}
} // namespace spark
} // namespace duckdb
