// Evaluation of the input modes of ordered partition execution with TPC-H Q9.
//
// All plans give the result of Q9 (SmartRabbit version) in the order (n_name, o_orderdate DESC). A plan creates work
// units in ascending order of their lower bound. An output thread emits the rows of all complete units below the
// watermark. The plans differ in the input mode of lineitem and orders and in the unit generator:
//
//   A_sql_join        D = part x lineitem x partsupp x supplier x nation, a Hyrise SQL join in the preparation. D is
//                     partitioned by nation. orders is a prepared hash table. One unit for each nation.
//   C_propagation     D = lineitem with the nation of its supplier from a lookup array. One parallel pass partitions D
//                     by nation. orders is a prepared hash table. One unit for each nation.
//   B_scan_1          D = nation. lineitem is scanned in each unit (scan mode). orders is a prepared hash table.
//                     One nation for each unit.
//   B_scan_dbl        As B_scan_1, but batches of 1, 2, 4, 8 and 10 nations.
//   B2_scan_1         As B_scan_1, but orders is also scanned in each unit.
//   B2_scan_dbl       As B2_scan_1, but batches of 1, 2, 4, 8 and 10 nations.
//
// The program also measures the blocking Hyrise plan, micro benchmarks for scans and joins, and a dual execution, in
// which the blocking plan and an interactive plan run at the same time.

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cmath>
#include <condition_variable>
#include <cstdint>
#include <cstdlib>
#include <fstream>
#include <functional>
#include <iomanip>
#include <iostream>
#include <memory>
#include <mutex>
#include <numeric>
#include <optional>
#include <sstream>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

#include "benchmark_config.hpp"
#include "hyrise.hpp"
#include "scheduler/abstract_task.hpp"
#include "scheduler/job_task.hpp"
#include "scheduler/node_queue_scheduler.hpp"
#include "sql/sql_pipeline_builder.hpp"
#include "sql/sql_plan_cache.hpp"
#include "storage/chunk.hpp"
#include "storage/segment_accessor.hpp"
#include "storage/segment_iterate.hpp"
#include "storage/table.hpp"
#include "tpch/tpch_table_generator.hpp"
#include "types.hpp"
#include "utils/assert.hpp"

using namespace hyrise;  // NOLINT(build/namespaces)

namespace {

using Clock = std::chrono::steady_clock;

double milliseconds(const Clock::duration duration) {
  return std::chrono::duration<double, std::milli>(duration).count();
}

double median(std::vector<double> values) {
  if (values.empty()) {
    return 0.0;
  }
  std::sort(values.begin(), values.end());
  const auto middle = values.size() / 2;
  if (values.size() % 2 == 1) {
    return values[middle];
  }
  return (values[middle - 1] + values[middle]) / 2.0;
}

// Finalizer of murmur3. The low bits select the radix part, the other bits select the slot.
uint64_t murmur3_finalizer(uint64_t key) {
  key ^= key >> 33U;
  key *= 0xff51afd7ed558ccdULL;
  key ^= key >> 33U;
  key *= 0xc4ceb9fe1a85ec53ULL;
  key ^= key >> 33U;
  return key;
}

// Hash map with open addressing and linear probing. The key 0 marks an empty slot, so keys must not be 0.
template <typename Value>
class FlatMap {
 public:
  void reserve(const size_t count) {
    auto capacity = size_t{16};
    while (capacity < 2 * count) {
      capacity *= 2;
    }
    _keys.assign(capacity, 0);
    _values.assign(capacity, Value{});
    _mask = capacity - 1;
  }

  // Inserts the key or overwrites its value.
  void insert(const uint64_t key, const uint64_t hash, const Value value) {
    auto slot = (hash >> 4U) & _mask;
    while (_keys[slot] != 0 && _keys[slot] != key) {
      slot = (slot + 1) & _mask;
    }
    _keys[slot] = key;
    _values[slot] = value;
  }

  Value* find(const uint64_t key, const uint64_t hash) {
    auto slot = (hash >> 4U) & _mask;
    while (true) {
      const auto stored_key = _keys[slot];
      if (stored_key == key) {
        return &_values[slot];
      }
      if (stored_key == 0) {
        return nullptr;
      }
      slot = (slot + 1) & _mask;
    }
  }

  const Value* find(const uint64_t key, const uint64_t hash) const {
    return const_cast<FlatMap*>(this)->find(key, hash);  // NOLINT(cppcoreguidelines-pro-type-const-cast)
  }

  Value* find(const uint64_t key) {
    return find(key, murmur3_finalizer(key));
  }

  const Value* find(const uint64_t key) const {
    return find(key, murmur3_finalizer(key));
  }

 private:
  std::vector<uint64_t> _keys;
  std::vector<Value> _values;
  size_t _mask{0};
};

constexpr auto RADIX_PARTS = size_t{16};

// Hash map with RADIX_PARTS parts. Each part is a FlatMap, so the parts can be built in parallel.
template <typename Value>
class RadixMap {
 public:
  std::array<FlatMap<Value>, RADIX_PARTS> parts;

  const Value* find(const uint64_t key) const {
    const auto hash = murmur3_finalizer(key);
    return parts[hash & (RADIX_PARTS - 1)].find(key, hash);
  }
};

// Runs function(index) for each index in [0, count), with one scheduler task for each index, and waits for them. The
// calling thread must not be a worker thread, because a waiting worker executes unrelated tasks.
// The priority of the phase 2 tasks. The environment variable SCAN_MODE_PHASE2_PRIORITY=default selects the default
// priority, to measure the effect of the high priority.
SchedulePriority phase_two_priority() {
  static const auto priority = []() {
    const auto* const value = std::getenv("SCAN_MODE_PHASE2_PRIORITY");
    return (value && std::string_view{value} == "default") ? SchedulePriority::Default : SchedulePriority::High;
  }();
  return priority;
}

void run_tasks(const size_t count, const std::function<void(size_t)>& function) {
  auto tasks = std::vector<std::shared_ptr<AbstractTask>>{};
  tasks.reserve(count);
  for (auto index = size_t{0}; index < count; ++index) {
    tasks.emplace_back(std::make_shared<JobTask>([&function, index]() {
      function(index);
    }));
  }
  Hyrise::get().scheduler()->schedule_and_wait_for_tasks(tasks);
}

std::shared_ptr<Table> table_by_name(const std::string& name) {
  return Hyrise::get().storage_manager.get_table(name);
}

ChunkID chunk_id_of(const size_t index) {
  return ChunkID{static_cast<ChunkID::base_type>(index)};
}

// Calls functor(offset, value) for each row of one column in one chunk. The columns of the TPC-H tables have no NULL
// values.
template <typename T, typename Functor>
void iterate_column(const Table& table, const ChunkID chunk_id, const ColumnID column_id, const Functor& functor) {
  const auto segment = table.get_chunk(chunk_id)->get_segment(column_id);
  segment_iterate<T>(*segment, [&](const auto& position) {
    functor(static_cast<size_t>(position.chunk_offset()), position.value());
  });
}

// Converts a date string "YYYY-MM-DD" into the integer YYYYMMDD.
int32_t date_code(const std::string_view date) {
  const auto digit = [&](const size_t index) {
    return static_cast<int32_t>(date[index] - '0');
  };
  return digit(0) * 10000000 + digit(1) * 1000000 + digit(2) * 100000 + digit(3) * 10000 + digit(5) * 1000 +
         digit(6) * 100 + digit(8) * 10 + digit(9);
}

// Calls functor(offset, value) with the value as double for a column of type float or double.
template <typename Functor>
void iterate_number_column(const Table& table, const ChunkID chunk_id, const ColumnID column_id,
                           const Functor& functor) {
  const auto data_type = table.column_data_type(column_id);
  if (data_type == DataType::Double) {
    iterate_column<double>(table, chunk_id, column_id, [&](size_t offset, double value) {
      functor(offset, value);
    });
    return;
  }
  Assert(data_type == DataType::Float, "Expected a float or double column.");
  iterate_column<float>(table, chunk_id, column_id, [&](size_t offset, float value) {
    functor(offset, static_cast<double>(value));
  });
}

//------------------------------------------------------------------------------------------------------------------
// Result rows and the check of the result.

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

struct CheckResult {
  bool rows_equal{false};
  bool prefix_ordered{false};
  size_t row_count{0};
  std::string message;
};

CheckResult check_result(const std::vector<ResultRow>& emitted, const std::vector<ResultRow>& reference) {
  auto result = CheckResult{};
  result.row_count = emitted.size();
  result.prefix_ordered = true;
  for (auto index = size_t{1}; index < emitted.size(); ++index) {
    if (!ordering_less(emitted[index - 1], emitted[index])) {
      result.prefix_ordered = false;
      result.message = "order violated at row " + std::to_string(index);
      break;
    }
  }
  if (emitted.size() != reference.size()) {
    result.message += " row count " + std::to_string(emitted.size()) + " != " + std::to_string(reference.size());
    return result;
  }
  for (auto index = size_t{0}; index < emitted.size(); ++index) {
    const auto& left = emitted[index];
    const auto& right = reference[index];
    const auto tolerance = 1e-6 * std::max(1.0, std::abs(right.sum_profit));
    if (left.nation_code != right.nation_code || left.date != right.date ||
        std::abs(left.sum_profit - right.sum_profit) > tolerance) {
      result.message += " row " + std::to_string(index) + " differs: (" + std::to_string(left.nation_code) + ", " +
                        std::to_string(left.date) + ", " + std::to_string(left.sum_profit) + ") != (" +
                        std::to_string(right.nation_code) + ", " + std::to_string(right.date) + ", " +
                        std::to_string(right.sum_profit) + ")";
      return result;
    }
  }
  result.rows_equal = true;
  return result;
}

//------------------------------------------------------------------------------------------------------------------
// Static information about the nations. The planner knows it, because nation has 25 rows.

struct NationInfo {
  std::vector<std::string> name_by_code;
  std::vector<uint8_t> code_by_nationkey;
  std::unordered_map<std::string, uint8_t> code_by_name;
};

NationInfo load_nations() {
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
  auto info = NationInfo{};
  info.code_by_nationkey.assign(*std::max_element(keys.begin(), keys.end()) + 1, 0);
  for (auto code = size_t{0}; code < order.size(); ++code) {
    info.name_by_code.push_back(names[order[code]]);
    info.code_by_nationkey[keys[order[code]]] = static_cast<uint8_t>(code);
    info.code_by_name[names[order[code]]] = static_cast<uint8_t>(code);
  }
  return info;
}

//------------------------------------------------------------------------------------------------------------------
// The blocking plan.

const auto Q9_SQL = std::string{R"(
SELECT nation, o_orderdate, sum(amount) AS sum_profit
FROM (
  SELECT n_name AS nation, o_orderdate, l_extendedprice * (1 - l_discount) - ps_supplycost * l_quantity AS amount
  FROM part, supplier, lineitem, partsupp, orders, nation
  WHERE s_suppkey = l_suppkey AND ps_suppkey = l_suppkey AND ps_partkey = l_partkey AND p_partkey = l_partkey
    AND o_orderkey = l_orderkey AND s_nationkey = n_nationkey AND p_name LIKE '%green%') AS profit
GROUP BY nation, o_orderdate
ORDER BY nation, o_orderdate DESC;)"};

std::shared_ptr<const Table> run_sql(const std::string& sql) {
  auto pipeline = SQLPipelineBuilder{sql}.create_pipeline();
  const auto [status, table] = pipeline.get_result_table();
  Assert(status == SQLPipelineStatus::Success, "SQL failed: " + sql);
  return table;
}

std::vector<ResultRow> rows_of_q9_table(const Table& table, const NationInfo& nations) {
  auto rows = std::vector<ResultRow>{};
  rows.reserve(table.row_count());
  for (auto chunk_id = ChunkID{0}; chunk_id < table.chunk_count(); ++chunk_id) {
    const auto size = static_cast<size_t>(table.get_chunk(chunk_id)->size());
    const auto first = rows.size();
    rows.resize(first + size);
    iterate_column<pmr_string>(table, chunk_id, ColumnID{0}, [&](size_t offset, const pmr_string& name) {
      rows[first + offset].nation_code = nations.code_by_name.at(std::string{name});
    });
    iterate_column<pmr_string>(table, chunk_id, ColumnID{1}, [&](size_t offset, const pmr_string& date) {
      rows[first + offset].date = date_code(date);
    });
    iterate_number_column(table, chunk_id, ColumnID{2}, [&](size_t offset, double sum) {
      rows[first + offset].sum_profit = sum;
    });
  }
  return rows;
}

//------------------------------------------------------------------------------------------------------------------
// The parts of the preparation (Step 3). Each part is one prepared relation.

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
SupplierNations prepare_supplier_nations(const NationInfo& nations) {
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

//------------------------------------------------------------------------------------------------------------------
// The output step with the watermark, and the measurements of one run.

struct EmitEvent {
  double time_ms;
  size_t rows;
};

struct RunMetrics {
  std::string plan;
  double ttfr_ms{-1.0};  // -1 if the plan emitted no rows.
  double total_ms{0.0};
  double preparation_ms{0.0};
  std::vector<std::pair<std::string, double>> ready_ms;  // ready(R) of each prepared relation.
  std::vector<double> phase1_ms;                         // Phase 1 of each unit.
  std::vector<double> phase2_ms;                         // Phase 2 of each unit.
  std::vector<double> phase1_lineitem_ms;                // Scan of lineitem in phase 1 of each unit.
  std::vector<double> phase1_orders_ms;                  // Scan of orders in phase 1 of each unit.
  std::vector<EmitEvent> emits;
  // Time line of the first unit, from the start of the plan: end of phase 1, start and end of phase 2.
  std::array<double, 3> first_unit_ms{-1.0, -1.0, -1.0};
  size_t units{0};
  size_t scans_of_lineitem{0};
  size_t scans_of_orders{0};
  bool stopped_by_handover{false};
  size_t rows_before_handover{0};
  CheckResult check;
};

// The output step. Units complete in any order. The rows of all complete units before the first unit that is not
// complete are below the watermark.
//
// The output step has no own thread. The task that completes the unit at the watermark emits the rows itself. A first
// version had an output thread. While the workers scanned the next unit, this thread waited 2 to 4 ms for a core
// before it could emit the first unit (SF 1, 4 cores).
class OutputStep {
 public:
  OutputStep(const Clock::time_point start, const size_t unit_count)
      : _start{start}, _buffers(unit_count), _complete(unit_count, false) {}

  // Called by the task that completes a unit. If the unit is at the watermark, the task emits the rows of this unit and
  // of all complete units after it. The rows of each unit are sorted, and the units follow the ordering, so the
  // emitted rows are sorted.
  void complete(const size_t unit, std::vector<ResultRow>&& rows) {
    const auto lock = std::lock_guard<std::mutex>{_mutex};
    if (_stopped) {
      return;
    }
    _buffers[unit] = std::move(rows);
    _complete[unit] = true;
    if (unit != _next) {
      return;
    }
    while (_next < _buffers.size() && _complete[_next]) {
      auto& buffer = _buffers[_next];
      _emitted.insert(_emitted.end(), buffer.begin(), buffer.end());
      buffer = {};
      ++_next;
    }
    _emits.push_back(EmitEvent{milliseconds(Clock::now() - _start), _emitted.size()});
  }

  // Handover: emit nothing more and keep the rows that are already emitted.
  void stop() {
    const auto lock = std::lock_guard<std::mutex>{_mutex};
    _stopped = true;
    _stopped_by_handover = _next < _buffers.size();
  }

  bool stopped() const {
    return _stopped_by_handover;
  }

  const std::vector<ResultRow>& emitted() const {
    return _emitted;
  }

  const std::vector<EmitEvent>& emits() const {
    return _emits;
  }

 private:
  const Clock::time_point _start;
  std::vector<std::vector<ResultRow>> _buffers;
  std::vector<bool> _complete;
  size_t _next{0};
  std::mutex _mutex;
  bool _stopped{false};
  bool _stopped_by_handover{false};
  std::vector<ResultRow> _emitted;
  std::vector<EmitEvent> _emits;
};

// Limits the number of units in phase 2 (W_2) and waits for all of them at the end.
class PhaseTwoLimit {
 public:
  explicit PhaseTwoLimit(const size_t limit) : _limit{limit} {}

  void acquire() {
    auto lock = std::unique_lock<std::mutex>{_mutex};
    _condition.wait(lock, [&]() {
      return _running < _limit;
    });
    ++_running;
  }

  void release() {
    const auto lock = std::lock_guard<std::mutex>{_mutex};
    --_running;
    _condition.notify_all();
  }

  void wait_for_all() {
    auto lock = std::unique_lock<std::mutex>{_mutex};
    _condition.wait(lock, [&]() {
      return _running == 0;
    });
  }

 private:
  const size_t _limit;
  size_t _running{0};
  std::mutex _mutex;
  std::condition_variable _condition;
};

// Runs a list of preparation parts, each in its own thread (not a worker thread), and records ready(R) of each part.
void prepare_in_parallel(const Clock::time_point start,
                         const std::vector<std::pair<std::string, std::function<void()>>>& parts, RunMetrics& metrics) {
  auto threads = std::vector<std::thread>{};
  auto ready = std::vector<double>(parts.size());
  for (auto index = size_t{0}; index < parts.size(); ++index) {
    threads.emplace_back([&, index]() {
      parts[index].second();
      ready[index] = milliseconds(Clock::now() - start);
    });
  }
  for (auto& thread : threads) {
    thread.join();
  }
  for (auto index = size_t{0}; index < parts.size(); ++index) {
    metrics.ready_ms.emplace_back(parts[index].first, ready[index]);
  }
  metrics.preparation_ms = milliseconds(Clock::now() - start);
}

//------------------------------------------------------------------------------------------------------------------
// The plans.

struct PlanOptions {
  std::string name;
  bool scan_lineitem_in_units{false};     // Input mode of lineitem: scanned (true) or prepared partitioned (false).
  bool scan_orders_in_units{false};       // Input mode of orders: scanned (true) or prepared complete (false).
  bool doubling_batches{false};           // Unit generator: batches of 1, 2, 4, ... nations (true) or one nation.
  bool sql_join_driving_relation{false};  // Plan A: D is a Hyrise SQL join.
};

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

const auto D_JOIN_SQL = std::string{R"(
SELECT n_nationkey, l_orderkey, l_extendedprice * (1 - l_discount) - ps_supplycost * l_quantity AS amount
FROM part, supplier, lineitem, partsupp, nation
WHERE s_suppkey = l_suppkey AND ps_suppkey = l_suppkey AND ps_partkey = l_partkey AND p_partkey = l_partkey
  AND s_nationkey = n_nationkey AND p_name LIKE '%green%';)"};

struct DrivingRow {
  int32_t orderkey;
  double amount;
};

// Plan A: phase 2 of a unit with the rows of D (n_nationkey, l_orderkey, amount) of one nation.
std::vector<ResultRow> aggregate_sql_unit(const std::vector<std::vector<DrivingRow>>& rows, const uint8_t nation,
                                          const RadixMap<int32_t>& orders) {
  auto sums = std::unordered_map<int32_t, double>{};
  sums.reserve(4096);
  for (const auto& chunk_rows : rows) {
    for (const auto& row : chunk_rows) {
      sums[*orders.find(row.orderkey)] += row.amount;
    }
  }
  auto result = std::vector<ResultRow>{};
  result.reserve(sums.size());
  for (const auto& [date, sum] : sums) {
    result.push_back(ResultRow{nation, date, sum});
  }
  std::sort(result.begin(), result.end(), ordering_less);
  return result;
}

std::pair<RunMetrics, std::vector<ResultRow>> run_plan_a(const NationInfo& nations, const std::atomic<bool>* handover) {
  auto metrics = RunMetrics{};
  metrics.plan = "A_sql_join";
  const auto start = Clock::now();
  const auto nation_count = nations.name_by_code.size();

  // Preparation: D = SQL join, partitioned by nation, and the hash table on orders.
  auto partitions = std::vector<std::vector<std::vector<DrivingRow>>>{};  // [nation][result chunk]
  auto orders = RadixMap<int32_t>{};
  prepare_in_parallel(
      start,
      {{"D_sql_join_and_partition",
        [&]() {
          const auto driving = run_sql(D_JOIN_SQL);
          const auto chunk_count = static_cast<size_t>(driving->chunk_count());
          partitions.assign(nation_count, std::vector<std::vector<DrivingRow>>(chunk_count));
          run_tasks(chunk_count, [&](size_t index) {
            const auto chunk_id = chunk_id_of(index);
            const auto size = static_cast<size_t>(driving->get_chunk(chunk_id)->size());
            auto codes = std::vector<uint8_t>(size);
            auto orderkeys = std::vector<int32_t>(size);
            iterate_column<int32_t>(*driving, chunk_id, ColumnID{0}, [&](size_t offset, int32_t nationkey) {
              codes[offset] = nations.code_by_nationkey[nationkey];
            });
            iterate_column<int32_t>(*driving, chunk_id, ColumnID{1}, [&](size_t offset, int32_t orderkey) {
              orderkeys[offset] = orderkey;
            });
            iterate_number_column(*driving, chunk_id, ColumnID{2}, [&](size_t offset, double amount) {
              partitions[codes[offset]][index].push_back(DrivingRow{orderkeys[offset], amount});
            });
          });
        }},
       {"orders_hash_table",
        [&]() {
          orders = prepare_orders();
        }}},
      metrics);
  // The D join reads lineitem one time, and the hash table on orders reads orders one time.
  metrics.scans_of_lineitem = 1;
  metrics.scans_of_orders = 1;
  metrics.first_unit_ms[0] = milliseconds(Clock::now() - start);

  // Units: one unit for each nation partition. Phase 1 is empty.
  auto output = OutputStep{start, nation_count};
  auto limit = PhaseTwoLimit{Hyrise::get().topology.num_cpus()};
  metrics.phase2_ms.assign(nation_count, 0.0);
  auto created_units = size_t{0};
  for (auto nation = size_t{0}; nation < nation_count; ++nation) {
    if (handover && handover->load()) {
      break;
    }
    limit.acquire();
    const auto task = std::make_shared<JobTask>(
        [&, nation]() {
          const auto phase2_start = Clock::now();
          auto rows = aggregate_sql_unit(partitions[nation], static_cast<uint8_t>(nation), orders);
          const auto phase2_end = Clock::now();
          metrics.phase2_ms[nation] = milliseconds(phase2_end - phase2_start);
          if (nation == 0) {
            metrics.first_unit_ms[1] = milliseconds(phase2_start - start);
            metrics.first_unit_ms[2] = milliseconds(phase2_end - start);
          }
          output.complete(nation, std::move(rows));
          limit.release();
        },
        phase_two_priority());
    task->schedule();
    ++created_units;
  }
  limit.wait_for_all();
  metrics.units = created_units;
  metrics.phase2_ms.resize(created_units);
  if (handover && handover->load()) {
    output.stop();
  }
  metrics.total_ms = milliseconds(Clock::now() - start);
  metrics.emits = output.emits();
  metrics.ttfr_ms = metrics.emits.empty() ? -1.0 : metrics.emits.front().time_ms;
  metrics.stopped_by_handover = output.stopped();
  metrics.rows_before_handover = output.emitted().size();
  return {metrics, output.emitted()};
}

// Plans B, B2 and C. Returns the metrics and the emitted rows.
std::pair<RunMetrics, std::vector<ResultRow>> run_plan(const PlanOptions& options, const NationInfo& nations,
                                                       const std::atomic<bool>* handover) {
  auto metrics = RunMetrics{};
  metrics.plan = options.name;
  const auto start = Clock::now();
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
    suppliers = prepare_supplier_nations(nations);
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
  prepare_in_parallel(start, parts, metrics);
  if (!options.scan_lineitem_in_units) {
    metrics.scans_of_lineitem = 1;
  }
  if (!options.scan_orders_in_units) {
    metrics.scans_of_orders = 1;
  }

  // Units (Step 4) and output (Step 5).
  const auto ranges = options.scan_lineitem_in_units ? unit_ranges(nation_count, options.doubling_batches)
                                                     : unit_ranges(nation_count, false);
  const auto unit_count = ranges.size();
  metrics.phase1_ms.assign(unit_count, 0.0);
  metrics.phase2_ms.assign(unit_count, 0.0);
  metrics.phase1_lineitem_ms.assign(unit_count, 0.0);
  metrics.phase1_orders_ms.assign(unit_count, 0.0);
  auto output = OutputStep{start, unit_count};
  auto limit = PhaseTwoLimit{Hyrise::get().topology.num_cpus()};
  // The rows and the scanned dates of each unit live until its phase 2 is complete.
  auto unit_rows = std::vector<NationRows>(unit_count);
  auto unit_dates = std::vector<FlatMap<int32_t>>(unit_count);

  auto created_units = size_t{0};
  for (auto unit = size_t{0}; unit < unit_count; ++unit) {
    if (handover && handover->load()) {
      break;
    }
    const auto low = ranges[unit].first;
    const auto high = ranges[unit].second;
    // Phase 1 (W_1 = 1): the scans of the relations in scan mode. The generator thread runs it, and the scan is
    // parallel over the stored chunks.
    const auto phase1_start = Clock::now();
    if (options.scan_lineitem_in_units) {
      unit_rows[unit] = scan_lineitem(green, suppliers, low, high);
      ++metrics.scans_of_lineitem;
    } else {
      unit_rows[unit].push_back(std::move(partitions[low]));
    }
    metrics.phase1_lineitem_ms[unit] = milliseconds(Clock::now() - phase1_start);
    if (options.scan_orders_in_units) {
      const auto orders_start = Clock::now();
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
            dates.insert(static_cast<uint64_t>(row.orderkey), murmur3_finalizer(static_cast<uint64_t>(row.orderkey)),
                         0);
          }
        }
      }
      scan_orders(dates);
      ++metrics.scans_of_orders;
      metrics.phase1_orders_ms[unit] = milliseconds(Clock::now() - orders_start);
    }
    metrics.phase1_ms[unit] = milliseconds(Clock::now() - phase1_start);
    if (unit == 0) {
      metrics.first_unit_ms[0] = milliseconds(Clock::now() - start);
    }

    // Phase 2 (W_2 = workers) as a new task. The generator continues with phase 1 of the next unit.
    limit.acquire();
    // Phase 2 has a higher priority than the scan tasks of phase 1. Else phase 2 of a unit waits in the queues behind
    // the scan tasks of the next unit, and the first output comes later.
    const auto task = std::make_shared<JobTask>(
        [&, unit, low]() {
          const auto phase2_start = Clock::now();
          const auto lookup =
              options.scan_orders_in_units ? DateLookup{nullptr, &unit_dates[unit]} : DateLookup{&orders, nullptr};
          auto rows = aggregate_unit(unit_rows[unit], low, partsupp, lookup);
          unit_rows[unit] = {};
          const auto phase2_end = Clock::now();
          metrics.phase2_ms[unit] = milliseconds(phase2_end - phase2_start);
          if (unit == 0) {
            metrics.first_unit_ms[1] = milliseconds(phase2_start - start);
            metrics.first_unit_ms[2] = milliseconds(phase2_end - start);
          }
          output.complete(unit, std::move(rows));
          limit.release();
        },
        phase_two_priority());
    task->schedule();
    ++created_units;
  }
  limit.wait_for_all();
  metrics.units = created_units;
  metrics.phase1_ms.resize(created_units);
  metrics.phase2_ms.resize(created_units);
  metrics.phase1_lineitem_ms.resize(created_units);
  metrics.phase1_orders_ms.resize(created_units);
  if (handover && handover->load()) {
    output.stop();
  }
  metrics.total_ms = milliseconds(Clock::now() - start);
  metrics.emits = output.emits();
  metrics.ttfr_ms = metrics.emits.empty() ? -1.0 : metrics.emits.front().time_ms;
  metrics.stopped_by_handover = output.stopped();
  metrics.rows_before_handover = output.emitted().size();
  return {metrics, output.emitted()};
}

//------------------------------------------------------------------------------------------------------------------
// Micro benchmarks: the cost of a scan of lineitem against the cost of a join of one chunk with lineitem.

struct MicroResult {
  std::string name;
  double median_ms;
  size_t rows;
};

std::vector<MicroResult> run_micro_benchmarks(const size_t runs, const NationInfo& nations) {
  auto results = std::vector<MicroResult>{};
  const auto lineitem = table_by_name("lineitem");
  const auto orders = table_by_name("orders");
  const auto lineitem_chunks = static_cast<size_t>(lineitem->chunk_count());
  const auto columns = lineitem_columns(*lineitem);
  const auto green = prepare_green_parts();
  const auto suppliers = prepare_supplier_nations(nations);

  // The order keys of the first stored chunk of orders (65,535 rows at the default chunk size).
  auto chunk_orderkeys = std::vector<int32_t>{};
  iterate_column<int32_t>(*orders, ChunkID{0}, orders->column_id_by_name("o_orderkey"),
                          [&](size_t /*offset*/, int32_t key) {
                            chunk_orderkeys.push_back(key);
                          });
  const auto max_chunk_orderkey = *std::max_element(chunk_orderkeys.begin(), chunk_orderkeys.end());

  const auto measure = [&](const std::string& name, const std::function<size_t()>& function) {
    auto times = std::vector<double>{};
    auto rows = size_t{0};
    for (auto run = size_t{0}; run < runs + 1; ++run) {
      const auto start = Clock::now();
      rows = function();
      const auto time = milliseconds(Clock::now() - start);
      if (run > 0) {
        times.push_back(time);
      }
    }
    results.push_back(MicroResult{name, median(times), rows});
    std::cout << "  micro " << name << ": " << median(times) << " ms, " << rows << " rows" << std::endl;
  };

  // M1: scan of one integer column of lineitem with a predicate.
  measure("M1_scan_l_suppkey_one_column", [&]() {
    auto counts = std::vector<size_t>(lineitem_chunks, 0);
    run_tasks(lineitem_chunks, [&](size_t index) {
      auto count = size_t{0};
      iterate_column<int32_t>(*lineitem, chunk_id_of(index), columns.suppkey, [&](size_t /*offset*/, int32_t key) {
        count += key <= 400 ? 1 : 0;
      });
      counts[index] = count;
    });
    return std::accumulate(counts.begin(), counts.end(), size_t{0});
  });

  // M2: the phase 1 scan of one nation (two columns, lookup array, green parts, gather of the kept rows).
  measure("M2_phase1_scan_one_nation", [&]() {
    const auto rows = scan_lineitem(green, suppliers, 0, 0);
    auto count = size_t{0};
    for (const auto& chunk_rows : rows[0]) {
      count += chunk_rows.size();
    }
    return count;
  });

  // M2b: the phase 1 scan of the nation in the middle of the nation codes. Its cost must be the same as for M2.
  measure("M2b_phase1_scan_middle_nation", [&]() {
    const auto middle = static_cast<uint8_t>(nations.name_by_code.size() / 2);
    const auto rows = scan_lineitem(green, suppliers, middle, middle);
    auto count = size_t{0};
    for (const auto& chunk_rows : rows[0]) {
      count += chunk_rows.size();
    }
    return count;
  });

  // M3: the phase 1 scan of all nations with the partitioning by nation (plan C).
  measure("M3_scan_all_nations_partitioned", [&]() {
    const auto rows = scan_lineitem(green, suppliers, 0, static_cast<uint8_t>(nations.name_by_code.size() - 1));
    auto count = size_t{0};
    for (const auto& nation_rows : rows) {
      for (const auto& chunk_rows : nation_rows) {
        count += chunk_rows.size();
      }
    }
    return count;
  });

  // M4: scan mode join of one chunk of orders with lineitem: hash table on 65,535 order keys, probed by a scan of
  // l_orderkey.
  measure("M4_scan_probe_65k_orderkeys", [&]() {
    auto keys = FlatMap<int32_t>{};
    keys.reserve(chunk_orderkeys.size());
    for (const auto key : chunk_orderkeys) {
      keys.insert(static_cast<uint64_t>(key), murmur3_finalizer(static_cast<uint64_t>(key)), 1);
    }
    auto counts = std::vector<size_t>(lineitem_chunks, 0);
    run_tasks(lineitem_chunks, [&](size_t index) {
      auto count = size_t{0};
      iterate_column<int32_t>(*lineitem, chunk_id_of(index), columns.orderkey, [&](size_t /*offset*/, int32_t key) {
        count += keys.find(static_cast<uint64_t>(key)) ? 1 : 0;
      });
      counts[index] = count;
    });
    return std::accumulate(counts.begin(), counts.end(), size_t{0});
  });

  // M5: the Hyrise scan operator on one column of lineitem.
  measure("M5_hyrise_sql_scan", [&]() {
    const auto table = run_sql("SELECT l_orderkey FROM lineitem WHERE l_suppkey <= 400;");
    return static_cast<size_t>(table->row_count());
  });

  // M6: the Hyrise hash join of one chunk of orders with lineitem.
  measure("M6_hyrise_sql_join_65k_orders", [&]() {
    const auto table = run_sql(
        "SELECT l_orderkey, o_orderdate FROM lineitem, orders WHERE l_orderkey = o_orderkey "
        "AND o_orderkey <= " +
        std::to_string(max_chunk_orderkey) + ";");
    return static_cast<size_t>(table->row_count());
  });

  // M7: the Hyrise join of D in plan A.
  measure("M7_hyrise_sql_d_join_plan_a", [&]() {
    const auto table = run_sql(D_JOIN_SQL);
    return static_cast<size_t>(table->row_count());
  });

  // M8: the prepared hash table on orders.
  measure("M8_orders_radix_hash_table", [&]() {
    const auto map = prepare_orders();
    return map.find(static_cast<uint64_t>(chunk_orderkeys.front())) ? static_cast<size_t>(orders->row_count())
                                                                    : size_t{0};
  });

  // M9: the small preparation of plan B (green parts, supplier lookup array, partsupp hash table).
  measure("M9_preparation_part_supplier_partsupp", [&]() {
    const auto green_parts = prepare_green_parts();
    const auto supplier_nations = prepare_supplier_nations(nations);
    const auto map = prepare_partsupp(green_parts);
    return supplier_nations.nation_code_by_suppkey.size();
  });

  // M10: scan mode for orders with the order keys of one nation.
  {
    const auto rows = scan_lineitem(green, suppliers, 0, 0);
    auto orderkeys = std::vector<int32_t>{};
    for (const auto& chunk_rows : rows[0]) {
      for (const auto& row : chunk_rows) {
        orderkeys.push_back(row.orderkey);
      }
    }
    measure("M10_scan_orders_for_one_nation", [&]() {
      auto dates = FlatMap<int32_t>{};
      dates.reserve(orderkeys.size());
      for (const auto key : orderkeys) {
        dates.insert(static_cast<uint64_t>(key), murmur3_finalizer(static_cast<uint64_t>(key)), 0);
      }
      scan_orders(dates);
      return orderkeys.size();
    });
  }

  return results;
}

//------------------------------------------------------------------------------------------------------------------
// Output of the results as JSON.

std::string json_string(const std::string& value) {
  auto stream = std::ostringstream{};
  stream << '"';
  for (const auto character : value) {
    if (character == '"' || character == '\\') {
      stream << '\\';
    }
    stream << character;
  }
  stream << '"';
  return stream.str();
}

template <typename T>
std::string json_array(const std::vector<T>& values) {
  auto stream = std::ostringstream{};
  stream << std::setprecision(6) << '[';
  for (auto index = size_t{0}; index < values.size(); ++index) {
    stream << (index > 0 ? "," : "") << values[index];
  }
  stream << ']';
  return stream.str();
}

std::string json_run(const RunMetrics& metrics) {
  auto stream = std::ostringstream{};
  stream << std::setprecision(6) << "{\"plan\":" << json_string(metrics.plan) << ",\"ttfr_ms\":" << metrics.ttfr_ms
         << ",\"total_ms\":" << metrics.total_ms << ",\"preparation_ms\":" << metrics.preparation_ms
         << ",\"units\":" << metrics.units << ",\"scans_of_lineitem\":" << metrics.scans_of_lineitem
         << ",\"scans_of_orders\":" << metrics.scans_of_orders << ",\"ready_ms\":{";
  for (auto index = size_t{0}; index < metrics.ready_ms.size(); ++index) {
    stream << (index > 0 ? "," : "") << json_string(metrics.ready_ms[index].first) << ':'
           << metrics.ready_ms[index].second;
  }
  stream << "},\"phase1_ms\":" << json_array(metrics.phase1_ms)
         << ",\"phase1_lineitem_ms\":" << json_array(metrics.phase1_lineitem_ms)
         << ",\"phase1_orders_ms\":" << json_array(metrics.phase1_orders_ms)
         << ",\"phase2_ms\":" << json_array(metrics.phase2_ms) << ",\"first_unit_ms\":[" << metrics.first_unit_ms[0]
         << ',' << metrics.first_unit_ms[1] << ',' << metrics.first_unit_ms[2] << "],\"emits\":[";
  for (auto index = size_t{0}; index < metrics.emits.size(); ++index) {
    stream << (index > 0 ? "," : "") << '[' << metrics.emits[index].time_ms << ',' << metrics.emits[index].rows << ']';
  }
  stream << "],\"stopped_by_handover\":" << (metrics.stopped_by_handover ? "true" : "false")
         << ",\"rows_before_handover\":" << metrics.rows_before_handover
         << ",\"rows_equal\":" << (metrics.check.rows_equal ? "true" : "false")
         << ",\"prefix_ordered\":" << (metrics.check.prefix_ordered ? "true" : "false")
         << ",\"check_message\":" << json_string(metrics.check.message) << '}';
  return stream.str();
}

}  // namespace

int main(int argc, char* argv[]) {
  // Arguments: scale factor, number of runs, output file, list of parts ("micro", "solo", "dual").
  const auto scale_factor = argc > 1 ? std::stof(argv[1]) : 1.0f;
  const auto runs = argc > 2 ? static_cast<size_t>(std::stoul(argv[2])) : size_t{5};
  const auto output_path = argc > 3 ? std::string{argv[3]} : std::string{"scan_mode_evaluation.json"};
  const auto parts = argc > 4 ? std::string{argv[4]} : std::string{"micro,solo,dual"};
  const auto cores = argc > 5 ? static_cast<uint32_t>(std::stoul(argv[5])) : uint32_t{0};

  Hyrise::get().topology.use_default_topology(cores);
  Hyrise::get().set_scheduler(std::make_shared<NodeQueueScheduler>());

  const auto generation_start = Clock::now();
  TPCHTableGenerator{scale_factor, ClusteringConfiguration::None}.generate_and_store();
  std::cout << "Generation: " << milliseconds(Clock::now() - generation_start) << " ms" << std::endl;

  // The table generator sets its own topology and scheduler. Set the requested ones again after the generation.
  Hyrise::get().topology.use_default_topology(cores);
  Hyrise::get().set_scheduler(std::make_shared<NodeQueueScheduler>());
  // Cache the plans as the benchmark runner does. Then the blocking plan does not optimize the query in each run.
  Hyrise::get().default_pqp_cache = std::make_shared<SQLPhysicalPlanCache>();
  Hyrise::get().default_lqp_cache = std::make_shared<SQLLogicalPlanCache>();
  std::cout << "Workers: " << Hyrise::get().topology.num_cpus() << ", scale factor: " << scale_factor
            << ", runs: " << runs
            << ", phase 2 priority: " << (phase_two_priority() == SchedulePriority::High ? "high" : "default")
            << std::endl;

  const auto nations = load_nations();

  auto json = std::ostringstream{};
  json << std::setprecision(6) << "{\"scale_factor\":" << scale_factor
       << ",\"workers\":" << Hyrise::get().topology.num_cpus() << ",\"runs\":" << runs
       << ",\"phase2_priority\":" << (phase_two_priority() == SchedulePriority::High ? "\"high\"" : "\"default\"");

  // The blocking plan alone. It also gives the reference result.
  auto reference = std::vector<ResultRow>{};
  auto blocking_times = std::vector<double>{};
  for (auto run = size_t{0}; run < runs + 1; ++run) {
    const auto start = Clock::now();
    const auto table = run_sql(Q9_SQL);
    const auto time = milliseconds(Clock::now() - start);
    if (run == 0) {
      reference = rows_of_q9_table(*table, nations);
    } else {
      blocking_times.push_back(time);
    }
  }
  std::cout << "Blocking Q9: median " << median(blocking_times) << " ms, " << reference.size() << " rows" << std::endl;
  json << ",\"result_rows\":" << reference.size() << ",\"blocking_ms\":" << json_array(blocking_times);

  if (parts.find("micro") != std::string::npos) {
    std::cout << "Micro benchmarks" << std::endl;
    const auto micro = run_micro_benchmarks(runs, nations);
    json << ",\"micro\":{";
    for (auto index = size_t{0}; index < micro.size(); ++index) {
      json << (index > 0 ? "," : "") << json_string(micro[index].name) << ":{\"median_ms\":" << micro[index].median_ms
           << ",\"rows\":" << micro[index].rows << '}';
    }
    json << '}';
  }

  const auto plans = std::vector<PlanOptions>{
      {"A_sql_join", false, false, false, true}, {"C_propagation", false, false, false, false},
      {"B_scan_1", true, false, false, false},   {"B_scan_dbl", true, false, true, false},
      {"B2_scan_1", true, true, false, false},   {"B2_scan_dbl", true, true, true, false},
  };

  const auto run_one = [&](const PlanOptions& options, const std::atomic<bool>* handover) {
    auto [metrics, emitted] =
        options.sql_join_driving_relation ? run_plan_a(nations, handover) : run_plan(options, nations, handover);
    if (!handover) {
      metrics.check = check_result(emitted, reference);
    } else {
      // With a handover, the emitted rows must be a prefix of the reference result.
      const auto length = std::min(emitted.size(), reference.size());
      const auto prefix =
          std::vector<ResultRow>(reference.begin(), reference.begin() + static_cast<std::ptrdiff_t>(length));
      metrics.check = check_result(emitted, prefix);
    }
    return metrics;
  };

  if (parts.find("solo") != std::string::npos) {
    std::cout << "Interactive plans alone" << std::endl;
    json << ",\"solo\":[";
    auto first_entry = true;
    // Warm up each plan one time, then alternate the plans in each run.
    for (const auto& options : plans) {
      run_one(options, nullptr);
    }
    for (auto run = size_t{0}; run < runs; ++run) {
      for (const auto& options : plans) {
        const auto metrics = run_one(options, nullptr);
        std::cout << "  run " << run << " " << metrics.plan << ": TTFR " << metrics.ttfr_ms << " ms, total "
                  << metrics.total_ms << " ms, preparation " << metrics.preparation_ms << " ms, units " << metrics.units
                  << ", equal " << metrics.check.rows_equal << ", ordered " << metrics.check.prefix_ordered << " "
                  << metrics.check.message << std::endl;
        json << (first_entry ? "" : ",") << json_run(metrics);
        first_entry = false;
      }
    }
    json << ']';
  }

  if (parts.find("dual") != std::string::npos) {
    std::cout << "Dual execution" << std::endl;
    json << ",\"dual\":[";
    auto first_entry = true;
    for (auto run = size_t{0}; run < runs; ++run) {
      for (const auto& options : plans) {
        auto handover = std::atomic<bool>{false};
        auto blocking_ms = 0.0;
        const auto start = Clock::now();
        auto blocking_thread = std::thread([&]() {
          const auto table = run_sql(Q9_SQL);
          blocking_ms = milliseconds(Clock::now() - start);
          handover = true;
        });
        auto metrics = run_one(options, &handover);
        blocking_thread.join();
        // The handover happens when the blocking plan completes. Count only the rows that were emitted before.
        metrics.rows_before_handover = 0;
        for (const auto& emit : metrics.emits) {
          if (emit.time_ms <= blocking_ms) {
            metrics.rows_before_handover = emit.rows;
          }
        }
        std::cout << "  run " << run << " " << metrics.plan << ": TTFR " << metrics.ttfr_ms << " ms, blocking "
                  << blocking_ms << " ms, rows before handover " << metrics.rows_before_handover << " of "
                  << reference.size() << ", stopped " << metrics.stopped_by_handover << std::endl;
        json << (first_entry ? "" : ",") << "{\"blocking_ms\":" << blocking_ms << ",\"run\":" << json_run(metrics)
             << '}';
        first_entry = false;
      }
    }
    json << ']';
  }

  json << '}';
  auto file = std::ofstream{output_path};
  file << json.str() << std::endl;
  std::cout << "Results written to " << output_path << std::endl;

  Hyrise::get().scheduler()->finish();
  return 0;
}
