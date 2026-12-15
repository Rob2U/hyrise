// TPC-H Q9 (SmartRabbit version) with ordered partition execution.
//
// Ordering O = (n_name, o_orderdate DESC). The plans come from the scan mode evaluation (knowledge document
// 2026-12-14_scan-mode-evaluation.md):
//
//   C_propagation  D = lineitem with the nation of its supplier from a lookup array. One parallel pass partitions D by
//                  nation in the preparation. orders is a prepared hash table. One unit for each nation.
//   B_scan_dbl     D = nation. lineitem in scan mode: phase 1 of each unit scans lineitem for its nations. orders is a
//                  prepared hash table. Batches of 1, 2, 4, 8 and 10 nations.
//   B2_scan_dbl    As B_scan_dbl, but orders is also in scan mode.
//   B2_scan_1      As B2_scan_dbl, but one nation for each unit.

#include <algorithm>
#include <array>
#include <cstdint>
#include <memory>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "ope_framework.hpp"

using namespace hyrise;       // NOLINT(build/namespaces)
using namespace hyrise::ope;  // NOLINT(build/namespaces)

namespace {

// Static information about the nations. The planner knows it, because nation has 25 rows. The setup of the query
// loads it one time before the runs.
struct NationInfo {
  std::vector<std::string> name_by_code;
  std::vector<uint8_t> code_by_nationkey;
};

NationInfo nations;

void load_nations() {
  const auto nation = table_by_name("nation");
  auto keys = std::vector<int32_t>{};
  auto names = std::vector<std::string>{};
  const auto key_column = nation->column_id_by_name("n_nationkey");
  const auto name_column = nation->column_id_by_name("n_name");
  for (auto chunk_id = ChunkID{0}; chunk_id < nation->chunk_count(); ++chunk_id) {
    iterate_column<int32_t>(*nation, chunk_id, key_column, [&](size_t /*offset*/, int32_t key) {
      keys.push_back(key);
    });
    iterate_column<pmr_string>(*nation, chunk_id, name_column, [&](size_t /*offset*/, const pmr_string& name) {
      names.emplace_back(name);
    });
  }
  auto order = std::vector<size_t>(keys.size());
  for (auto index = size_t{0}; index < order.size(); ++index) {
    order[index] = index;
  }
  std::sort(order.begin(), order.end(), [&](size_t left, size_t right) {
    return names[left] < names[right];
  });
  nations = NationInfo{};
  nations.code_by_nationkey.assign(*std::max_element(keys.begin(), keys.end()) + 1, 0);
  for (auto code = size_t{0}; code < order.size(); ++code) {
    nations.name_by_code.push_back(names[order[code]]);
    nations.code_by_nationkey[keys[order[code]]] = static_cast<uint8_t>(code);
  }
}

struct ResultRow {
  uint8_t nation_code;
  int32_t date;
  double sum_profit;
};

// The ordering of Q9: n_name ascending (the nation codes follow the names), then o_orderdate descending.
bool ordering_less(const ResultRow& left, const ResultRow& right) {
  if (left.nation_code != right.nation_code) {
    return left.nation_code < right.nation_code;
  }
  return left.date > right.date;
}

struct GreenParts {
  std::vector<uint8_t> is_green;  // Index: p_partkey.
};

// Selects the parts with "green" in their name (cheap filter on part).
GreenParts prepare_green_parts() {
  const auto part = table_by_name("part");
  auto result = GreenParts{};
  result.is_green.assign(part->row_count() + 2, 0);
  const auto name_column = part->column_id_by_name("p_name");
  const auto key_column = part->column_id_by_name("p_partkey");
  run_tasks(part->chunk_count(), [&](size_t index) {
    const auto chunk_id = chunk_id_of(index);
    auto green = std::vector<uint8_t>(part->get_chunk(chunk_id)->size(), 0);
    iterate_column<pmr_string>(*part, chunk_id, name_column, [&](size_t offset, const pmr_string& name) {
      green[offset] = name.find("green") != pmr_string::npos ? 1 : 0;
    });
    iterate_column<int32_t>(*part, chunk_id, key_column, [&](size_t offset, int32_t partkey) {
      if (green[offset]) {
        result.is_green[partkey] = 1;
      }
    });
  });
  return result;
}

struct SupplierNations {
  std::vector<uint8_t> nation_code_by_suppkey;  // Index: s_suppkey.
};

// Lookup array from s_suppkey to the nation code. This is the propagation of n_name to supplier.
SupplierNations prepare_supplier_nations() {
  const auto supplier = table_by_name("supplier");
  auto result = SupplierNations{};
  result.nation_code_by_suppkey.assign(supplier->row_count() + 2, 0);
  const auto key_column = supplier->column_id_by_name("s_suppkey");
  const auto nation_column = supplier->column_id_by_name("s_nationkey");
  run_tasks(supplier->chunk_count(), [&](size_t index) {
    const auto chunk_id = chunk_id_of(index);
    auto nationkeys = std::vector<int32_t>(supplier->get_chunk(chunk_id)->size());
    iterate_column<int32_t>(*supplier, chunk_id, nation_column, [&](size_t offset, int32_t nationkey) {
      nationkeys[offset] = nationkey;
    });
    iterate_column<int32_t>(*supplier, chunk_id, key_column, [&](size_t offset, int32_t suppkey) {
      result.nation_code_by_suppkey[suppkey] = nations.code_by_nationkey[nationkeys[offset]];
    });
  });
  return result;
}

uint64_t partsupp_key(const int32_t partkey, const int32_t suppkey) {
  return (static_cast<uint64_t>(partkey) << 32U) | static_cast<uint32_t>(suppkey);
}

// Hash table on partsupp: (ps_partkey, ps_suppkey) -> ps_supplycost. A semi join reduction with the green parts keeps
// only about 5 % of the rows.
FlatMap<float> prepare_partsupp(const GreenParts& green) {
  const auto partsupp = table_by_name("partsupp");
  const auto chunk_count = static_cast<size_t>(partsupp->chunk_count());

  struct Entry {
    uint64_t key;
    float cost;
  };

  auto entries_by_chunk = std::vector<std::vector<Entry>>(chunk_count);
  const auto partkey_column = partsupp->column_id_by_name("ps_partkey");
  const auto suppkey_column = partsupp->column_id_by_name("ps_suppkey");
  const auto cost_column = partsupp->column_id_by_name("ps_supplycost");
  run_tasks(chunk_count, [&](size_t index) {
    const auto chunk_id = chunk_id_of(index);
    const auto size = static_cast<size_t>(partsupp->get_chunk(chunk_id)->size());
    auto partkeys = std::vector<int32_t>(size);
    auto suppkeys = std::vector<int32_t>(size);
    auto costs = std::vector<float>(size);
    iterate_column<int32_t>(*partsupp, chunk_id, partkey_column, [&](size_t offset, int32_t value) {
      partkeys[offset] = value;
    });
    iterate_column<int32_t>(*partsupp, chunk_id, suppkey_column, [&](size_t offset, int32_t value) {
      suppkeys[offset] = value;
    });
    iterate_column<float>(*partsupp, chunk_id, cost_column, [&](size_t offset, float value) {
      costs[offset] = value;
    });
    auto& entries = entries_by_chunk[index];
    for (auto offset = size_t{0}; offset < size; ++offset) {
      if (green.is_green[partkeys[offset]]) {
        entries.push_back(Entry{partsupp_key(partkeys[offset], suppkeys[offset]), costs[offset]});
      }
    }
  });
  auto total = size_t{0};
  for (const auto& entries : entries_by_chunk) {
    total += entries.size();
  }
  auto map = FlatMap<float>{};
  map.reserve(total);
  for (const auto& entries : entries_by_chunk) {
    for (const auto& entry : entries) {
      map.insert(entry.key, murmur3_finalizer(entry.key), entry.cost);
    }
  }
  return map;
}

// Radix partitioned hash table on all of orders: o_orderkey -> o_orderdate (as YYYYMMDD). Phase 1 has one task for
// each stored chunk and writes the pairs into the buckets of their parts. Phase 2 has one task for each part.
RadixMap<int32_t> prepare_orders() {
  const auto orders = table_by_name("orders");
  const auto chunk_count = static_cast<size_t>(orders->chunk_count());

  struct Entry {
    uint64_t key;
    uint64_t hash;
    int32_t date;
  };

  auto buckets = std::vector<std::array<std::vector<Entry>, RADIX_PARTS>>(chunk_count);
  const auto key_column = orders->column_id_by_name("o_orderkey");
  const auto date_column = orders->column_id_by_name("o_orderdate");
  run_tasks(chunk_count, [&](size_t index) {
    const auto chunk_id = chunk_id_of(index);
    const auto size = static_cast<size_t>(orders->get_chunk(chunk_id)->size());
    auto dates = std::vector<int32_t>(size);
    iterate_column<pmr_string>(*orders, chunk_id, date_column, [&](size_t offset, const pmr_string& date) {
      dates[offset] = date_code(date);
    });
    auto& chunk_buckets = buckets[index];
    for (auto& bucket : chunk_buckets) {
      bucket.reserve(size / RADIX_PARTS + 64);
    }
    iterate_column<int32_t>(*orders, chunk_id, key_column, [&](size_t offset, int32_t orderkey) {
      const auto key = static_cast<uint64_t>(orderkey);
      const auto hash = murmur3_finalizer(key);
      chunk_buckets[hash & (RADIX_PARTS - 1)].push_back(Entry{key, hash, dates[offset]});
    });
  });
  auto map = RadixMap<int32_t>{};
  run_tasks(RADIX_PARTS, [&](size_t part) {
    auto total = size_t{0};
    for (const auto& chunk_buckets : buckets) {
      total += chunk_buckets[part].size();
    }
    auto& part_map = map.parts[part];
    part_map.reserve(total);
    for (const auto& chunk_buckets : buckets) {
      for (const auto& entry : chunk_buckets[part]) {
        part_map.insert(entry.key, entry.hash, entry.date);
      }
    }
  });
  return map;
}

//------------------------------------------------------------------------------------------------------------------
// The scan of lineitem. Scan mode uses it in phase 1 of each unit. The propagation plan uses it one time in the
// preparation.

struct LineRow {
  int32_t orderkey;
  int32_t partkey;
  int32_t suppkey;
  float quantity;
  float extendedprice;
  float discount;
};

struct LineitemColumns {
  ColumnID orderkey;
  ColumnID partkey;
  ColumnID suppkey;
  ColumnID quantity;
  ColumnID extendedprice;
  ColumnID discount;
};

LineitemColumns lineitem_columns(const Table& lineitem) {
  return LineitemColumns{lineitem.column_id_by_name("l_orderkey"),      lineitem.column_id_by_name("l_partkey"),
                         lineitem.column_id_by_name("l_suppkey"),       lineitem.column_id_by_name("l_quantity"),
                         lineitem.column_id_by_name("l_extendedprice"), lineitem.column_id_by_name("l_discount")};
}

// The rows of a nation range, for each nation code in the range and each stored chunk: rows[nation - low][chunk].
using NationRows = std::vector<std::vector<std::vector<LineRow>>>;

// Scans all of lineitem in parallel, with one task for each stored chunk. Keeps the rows of green parts whose supplier
// has a nation code in [low, high]. Reads l_suppkey and l_partkey for all rows and the other columns only for the
// kept rows.
//
// The two passes have no data dependent branches. A branch on the range test is hard to predict for a range in the
// middle of the nation codes. With such branches, the scan for the nation in the middle took almost two times as long
// as the scan for the first nation (SF 1: 17 ms and 9 ms). Thus pass 2 writes each offset at the next free position
// and increments the position by the result of the test (0 or 1). The buffers are not initialized, because each
// pass writes them before it reads them.
NationRows scan_lineitem(const GreenParts& green, const SupplierNations& suppliers, const uint8_t low,
                         const uint8_t high) {
  const auto lineitem = table_by_name("lineitem");
  const auto chunk_count = static_cast<size_t>(lineitem->chunk_count());
  const auto columns = lineitem_columns(*lineitem);
  const auto nation_count = static_cast<size_t>(high - low + 1);
  const auto range_width = static_cast<uint8_t>(high - low);
  auto result = NationRows(nation_count, std::vector<std::vector<LineRow>>(chunk_count));
  run_tasks(chunk_count, [&](size_t index) {
    const auto chunk_id = chunk_id_of(index);
    const auto chunk = lineitem->get_chunk(chunk_id);
    const auto size = static_cast<size_t>(chunk->size());
    // Pass 1: 1 if the nation of the supplier is in the range, else 0. One unsigned comparison tests
    // low <= code <= high.
    const auto in_range = std::make_unique_for_overwrite<uint8_t[]>(size);
    iterate_column<int32_t>(*lineitem, chunk_id, columns.suppkey, [&](size_t offset, int32_t suppkey) {
      const auto code = suppliers.nation_code_by_suppkey[suppkey];
      in_range[offset] = static_cast<uint8_t>(code - low) <= range_width ? 1 : 0;
    });
    // Pass 2: the offsets of the rows in the range whose part is green. kept_count is never larger than the number of
    // rows that the pass has read before, thus each write is inside the buffer.
    const auto kept_offsets = std::make_unique_for_overwrite<ChunkOffset::base_type[]>(size);
    auto kept_count = size_t{0};
    iterate_column<int32_t>(*lineitem, chunk_id, columns.partkey, [&](size_t offset, int32_t partkey) {
      kept_offsets[kept_count] = static_cast<ChunkOffset::base_type>(offset);
      kept_count += static_cast<size_t>(in_range[offset] & green.is_green[partkey]);
    });
    if (kept_count == 0) {
      return;
    }
    const auto orderkeys = create_segment_accessor<int32_t>(chunk->get_segment(columns.orderkey));
    const auto partkeys = create_segment_accessor<int32_t>(chunk->get_segment(columns.partkey));
    const auto suppkeys = create_segment_accessor<int32_t>(chunk->get_segment(columns.suppkey));
    const auto quantities = create_segment_accessor<float>(chunk->get_segment(columns.quantity));
    const auto prices = create_segment_accessor<float>(chunk->get_segment(columns.extendedprice));
    const auto discounts = create_segment_accessor<float>(chunk->get_segment(columns.discount));
    for (auto kept_index = size_t{0}; kept_index < kept_count; ++kept_index) {
      const auto offset = ChunkOffset{kept_offsets[kept_index]};
      const auto suppkey = *suppkeys->access(offset);
      const auto nation = suppliers.nation_code_by_suppkey[suppkey];
      result[nation - low][index].push_back(LineRow{*orderkeys->access(offset), *partkeys->access(offset), suppkey,
                                                    *quantities->access(offset), *prices->access(offset),
                                                    *discounts->access(offset)});
    }
  });
  return result;
}

// Scan mode for orders: finds the date of each order in `dates` with one parallel scan of orders. `dates` contains the
// order keys of the unit with the value 0.
void scan_orders(FlatMap<int32_t>& dates) {
  const auto orders = table_by_name("orders");
  const auto key_column = orders->column_id_by_name("o_orderkey");
  const auto date_column = orders->column_id_by_name("o_orderdate");
  run_tasks(orders->chunk_count(), [&](size_t index) {
    const auto chunk_id = chunk_id_of(index);
    const auto chunk = orders->get_chunk(chunk_id);
    auto matches = std::vector<std::pair<ChunkOffset, int32_t*>>{};
    iterate_column<int32_t>(*orders, chunk_id, key_column, [&](size_t offset, int32_t orderkey) {
      auto* const date = dates.find(static_cast<uint64_t>(orderkey));
      if (date) {
        matches.emplace_back(ChunkOffset{static_cast<ChunkOffset::base_type>(offset)}, date);
      }
    });
    if (matches.empty()) {
      return;
    }
    const auto order_dates = create_segment_accessor<pmr_string>(chunk->get_segment(date_column));
    for (const auto& [offset, date] : matches) {
      // Each order key occurs one time in orders, so no other task writes this slot.
      *date = date_code(*order_dates->access(offset));
    }
  });
}

//------------------------------------------------------------------------------------------------------------------
// Phase 2 of a unit: probes, partial aggregation and local sort.

struct DateLookup {
  const RadixMap<int32_t>* prepared{nullptr};
  const FlatMap<int32_t>* scanned{nullptr};

  int32_t operator()(const int32_t orderkey) const {
    const auto* const date = prepared ? prepared->find(orderkey) : scanned->find(orderkey);
    DebugAssert(date, "Order not found.");
    return *date;
  }
};

// Aggregates the rows of the nations [low, high] by (nation, o_orderdate) and sorts the groups by the ordering.
std::vector<ResultRow> aggregate_unit(const NationRows& rows, const uint8_t low, const FlatMap<float>& partsupp,
                                      const DateLookup& dates) {
  // Hyrise computes each operation of the amount expression with float rounding. A fused multiply add would round
  // differently, so the compiler must not contract the expression.
#pragma clang fp contract(off)
  auto result = std::vector<ResultRow>{};
  for (auto nation_index = size_t{0}; nation_index < rows.size(); ++nation_index) {
    auto sums = std::unordered_map<int32_t, double>{};
    sums.reserve(4096);
    for (const auto& chunk_rows : rows[nation_index]) {
      for (const auto& row : chunk_rows) {
        const auto* const cost = partsupp.find(partsupp_key(row.partkey, row.suppkey));
        DebugAssert(cost, "Partsupp row not found.");
        const auto amount = row.extendedprice * (1.0f - row.discount) - *cost * row.quantity;
        sums[dates(row.orderkey)] += static_cast<double>(amount);
      }
    }
    const auto first = result.size();
    for (const auto& [date, sum] : sums) {
      result.push_back(ResultRow{static_cast<uint8_t>(low + nation_index), date, sum});
    }
    std::sort(result.begin() + static_cast<std::ptrdiff_t>(first), result.end(), ordering_less);
  }
  return result;
}

std::vector<Row> to_rows(const std::vector<ResultRow>& rows) {
  auto result = std::vector<Row>{};
  result.reserve(rows.size());
  for (const auto& row : rows) {
    result.push_back(Row{AllTypeVariant{pmr_string{nations.name_by_code[row.nation_code]}},
                         AllTypeVariant{date_string(row.date)}, AllTypeVariant{row.sum_profit}});
  }
  return result;
}

// The value ranges of the unit generator, as pairs of nation codes [low, high].
std::vector<std::pair<uint8_t, uint8_t>> unit_ranges(const size_t nation_count, const bool doubling) {
  auto ranges = std::vector<std::pair<uint8_t, uint8_t>>{};
  auto low = size_t{0};
  auto batch = size_t{1};
  while (low < nation_count) {
    const auto high = std::min(nation_count, low + batch) - 1;
    ranges.emplace_back(static_cast<uint8_t>(low), static_cast<uint8_t>(high));
    low = high + 1;
    if (doubling) {
      batch *= 2;
    }
  }
  return ranges;
}

struct PlanOptions {
  bool scan_lineitem_in_units{false};  // Input mode of lineitem: scan mode (true) or prepared partitioned (false).
  bool scan_orders_in_units{false};    // Input mode of orders: scan mode (true) or prepared complete (false).
  bool doubling_batches{false};        // Unit generator: batches of 1, 2, 4, ... nations (true) or one nation.
};

void run_plan(PlanContext& context, const PlanOptions& options) {
  const auto nation_count = nations.name_by_code.size();

  // Preparation (Step 3): only the relations with a prepared input mode.
  auto green = GreenParts{};
  auto suppliers = SupplierNations{};
  auto partsupp = FlatMap<float>{};
  auto orders = RadixMap<int32_t>{};
  auto partitions = NationRows{};  // Plan C: lineitem partitioned by nation.
  auto parts = std::vector<std::pair<std::string, std::function<void()>>>{};
  // The green parts, the supplier lookup array and the partsupp hash table are small. One thread prepares them in
  // sequence, because partsupp and the lineitem partitioning need the green parts.
  parts.emplace_back("part_supplier_partsupp", [&]() {
    green = prepare_green_parts();
    suppliers = prepare_supplier_nations();
    partsupp = prepare_partsupp(green);
    if (!options.scan_lineitem_in_units) {
      partitions = scan_lineitem(green, suppliers, 0, static_cast<uint8_t>(nation_count - 1));
    }
  });
  if (!options.scan_orders_in_units) {
    parts.emplace_back("orders_hash_table", [&]() {
      orders = prepare_orders();
    });
  }
  context.prepare(parts);

  const auto ranges = unit_ranges(nation_count, options.scan_lineitem_in_units && options.doubling_batches);
  const auto unit_count = ranges.size();
  // The rows and the scanned dates of each unit live until its phase 2 is complete.
  auto unit_rows = std::vector<NationRows>(unit_count);
  auto unit_dates = std::vector<FlatMap<int32_t>>(unit_count);
  auto& counters = context.metrics().counters;
  counters["scans_of_lineitem"] = options.scan_lineitem_in_units ? 0.0 : 1.0;
  counters["scans_of_orders"] = options.scan_orders_in_units ? 0.0 : 1.0;

  auto spec = UnitSpec<std::vector<ResultRow>>{};
  spec.unit_count = unit_count;
  // Phase 1: the scans of the relations in scan mode, parallel over the stored chunks.
  spec.phase1 = [&](const size_t unit) {
    const auto low = ranges[unit].first;
    const auto high = ranges[unit].second;
    if (options.scan_lineitem_in_units) {
      unit_rows[unit] = scan_lineitem(green, suppliers, low, high);
      counters["scans_of_lineitem"] += 1.0;
    } else {
      unit_rows[unit].push_back(std::move(partitions[low]));
    }
    if (options.scan_orders_in_units) {
      auto& dates = unit_dates[unit];
      auto count = size_t{0};
      for (const auto& nation_rows : unit_rows[unit]) {
        for (const auto& chunk_rows : nation_rows) {
          count += chunk_rows.size();
        }
      }
      dates.reserve(count);
      for (const auto& nation_rows : unit_rows[unit]) {
        for (const auto& chunk_rows : nation_rows) {
          for (const auto& row : chunk_rows) {
            dates.insert(static_cast<uint64_t>(row.orderkey), 0);
          }
        }
      }
      scan_orders(dates);
      counters["scans_of_orders"] += 1.0;
    }
  };
  spec.phase2 = [&](const size_t unit) {
    const auto lookup =
        options.scan_orders_in_units ? DateLookup{nullptr, &unit_dates[unit]} : DateLookup{&orders, nullptr};
    auto rows = aggregate_unit(unit_rows[unit], ranges[unit].first, partsupp, lookup);
    unit_rows[unit] = {};
    unit_dates[unit] = {};
    return rows;
  };
  spec.finalize = [](std::vector<ResultRow>&& rows) {
    return to_rows(rows);
  };
  context.run_units(spec);
}

}  // namespace

int main(int argc, char* argv[]) {
  auto spec = QuerySpec{};
  spec.name = "q09";
  spec.description =
      "O = (n_name, o_orderdate DESC). D = nation (scan mode) or lineitem with the nation (propagation).";
  spec.sql = R"(
SELECT nation, o_orderdate, sum(amount) AS sum_profit
FROM (
  SELECT n_name AS nation, o_orderdate, l_extendedprice * (1 - l_discount) - ps_supplycost * l_quantity AS amount
  FROM part, supplier, lineitem, partsupp, orders, nation
  WHERE s_suppkey = l_suppkey AND ps_suppkey = l_suppkey AND ps_partkey = l_partkey AND p_partkey = l_partkey
    AND o_orderkey = l_orderkey AND s_nationkey = n_nationkey AND p_name LIKE '%green%') AS profit
GROUP BY nation, o_orderdate
ORDER BY nation, o_orderdate DESC;)";
  spec.ordering = Ordering{{0, 1}, {false, true}};
  spec.setup = load_nations;
  spec.plans = {
      {"C_propagation", "lineitem prepared partitioned by nation, orders hash table, one nation for each unit",
       [](PlanContext& context) {
         run_plan(context, {false, false, false});
       }},
      {"B_scan_dbl", "lineitem in scan mode, orders hash table, batches that double",
       [](PlanContext& context) {
         run_plan(context, {true, false, true});
       }},
      {"B2_scan_dbl", "lineitem and orders in scan mode, batches that double",
       [](PlanContext& context) {
         run_plan(context, {true, true, true});
       }},
      {"B2_scan_1", "lineitem and orders in scan mode, one nation for each unit",
       [](PlanContext& context) {
         run_plan(context, {true, true, false});
       }},
  };
  return run_benchmark(spec, argc, argv);
}
