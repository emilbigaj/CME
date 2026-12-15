#pragma once

// The week's product summary, as Scripts/products.py stages it beside the security definitions (fetch-config step 8): one
// row per futures product, carrying what a price move of 1.0 is worth (PointValue) and how the product settles. No CME field
// states the point value on its own, so the script takes one only when two of CME's sources agree and writes 0 otherwise;
// the security definitions stamp it on every header from here, and the trading server refuses to allocate a future still at
// 0, so an unresolved product stays visible but untradeable rather than priced by a guess. Field names are the file's own.

#include "Json.hpp"

#include <cstdint>
#include <filesystem>
#include <fstream>
#include <optional>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

namespace SecDef
{

// One futures product, as the summary names its fields.
struct Product
{
	std::string ProductCode;                  // CME's product code: the security definition's tag 6937
	std::string Exchange;                     // the MIC: tag 207
	double PointValue = 0;                    // what a price move of 1.0 is worth in the product's currency; 0 when unresolved
	std::string PointValueRule;               // which two sources agreed, or Unresolved
	std::optional<std::string> SettleMethod;  // the Reference Data API's settlement method ("Financially Settled", "Deliverable"), absent when it gives none

	struct glaze
	{
		using T = Product;
		static constexpr auto value = glz::object(
			"ProductCode", &T::ProductCode,
			"Exchange", &T::Exchange,
			"PointValue", &T::PointValue,
			"PointValueRule", &T::PointValueRule,
			"SettleMethod", &T::SettleMethod);
	};
};

// Every futures product of one week's security definitions.
struct Products
{
	std::string Environment;
	std::string FetchedAt;   // when the script ran (UTC)
	std::vector<Product> Rows;

	// The product's row, or null when the summary does not list it.
	const Product* Get(std::string_view exchange, std::string_view productCode) const
	{
		auto it = _byKey.find(KeyOf(exchange, productCode));
		return it == _byKey.end() ? nullptr : &Rows[it->second];
	}

	bool IsEmpty() const { return Rows.empty(); }

	// Read the staged file; an absent file is no products at all (every point value then 0), an unreadable one throws.
	static Products Load(const std::filesystem::path& filePath)
	{
		// Step 1: Absent is a week staged without the Reference Data API, not an error; the caller says so.
		Products products;
		if (!std::filesystem::exists(filePath))
			return products;
		std::ifstream stream(filePath);
		if (!stream.is_open())
			throw std::runtime_error("Products::Load: cannot open " + filePath.string());
		std::stringstream buffer;
		buffer << stream.rdbuf();

		// Step 2: Parse, and index by exchange and product code for the security definitions' lookups.
		products = Tools::Json::Deserialize<Products>(buffer.str());
		for (size_t index = 0; index < products.Rows.size(); ++index)
			products._byKey.emplace(KeyOf(products.Rows[index].Exchange, products.Rows[index].ProductCode), index);
		return products;
	}

	struct glaze
	{
		using T = Products;
		static constexpr auto value = glz::object(
			"Environment", &T::Environment,
			"FetchedAt", &T::FetchedAt,
			"Rows", &T::Rows);
	};

private:
	std::unordered_map<std::string, size_t> _byKey;   // "exchange product" -> index into Rows

	static std::string KeyOf(std::string_view exchange, std::string_view productCode)
	{
		return std::string(exchange) + ' ' + std::string(productCode);
	}
};

} // namespace SecDef
