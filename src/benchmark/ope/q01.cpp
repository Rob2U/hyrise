// TPC-H Q1 (SmartRabbit version, no change) with ordered partition execution.
//
// Ordering O = (l_returnflag, l_linestatus). D = lineitem with the filter on l_shipdate. No joins.
//
//   P_chunks  The preparation scans lineitem in parallel (one task for each stored chunk), applies the filter and
//             partitions the positions by (l_returnflag, l_linestatus). Each partition is a group. Each unit is the
//             part of one stored chunk in one partition (chunk combinations with one relation). Phase 2 aggregates the
//             rows of its unit. The output step merges the partial aggregates of a group and emits the group when all
//             its units are complete.

#include <algorithm>
#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "ope_framework.hpp"

using namespace hyrise;       // NOLINT(build/namespaces)
using namespace hyrise::ope;  // NOLINT(build/namespaces)

namespace {

const auto SHIPDATE_LIMIT = std::string_view{"1998-09-02"};

struct Aggregate {
  double sum_quantity{0.0};
  double sum_price{0.0};
  double sum_discounted_price{0.0};
  double sum_charge{0.0};
  double sum_discount{0.0};
  int64_t count{0};

  void add(const Aggregate& other) {
    sum_quantity += other.sum_quantity;
    sum_price += other.sum_price;
    sum_discounted_price += other.sum_discounted_price;
    sum_charge += other.sum_charge;
    sum_discount += other.sum_discount;
    count += other.count;
  }
};

// The key of a partition: the values of l_returnflag and l_linestatus.
using Key = std::pair<pmr_string, pmr_string>;

void run_plan(PlanContext& context) {
  const auto lineitem = table_by_name("lineitem");
  const auto chunk_count = static_cast<size_t>(lineitem->chunk_count());
  const auto shipdate_column = lineitem->column_id_by_name("l_shipdate");
  const auto returnflag_column = lineitem->column_id_by_name("l_returnflag");
  const auto linestatus_column = lineitem->column_id_by_name("l_linestatus");
  const auto quantity_column = lineitem->column_id_by_name("l_quantity");
  const auto price_column = lineitem->column_id_by_name("l_extendedprice");
  const auto discount_column = lineitem->column_id_by_name("l_discount");
  const auto tax_column = lineitem->column_id_by_name("l_tax");

  // positions[partition][chunk]: the offsets of the kept rows of a stored chunk in a partition.
  auto keys = std::vector<Key>{};
  auto positions = std::vector<std::vector<std::vector<ChunkOffset>>>{};

  context.prepare(
      {{"lineitem_scan_and_partition", [&]() {
          // Pass 1 (parallel): the filter and a local key for each row, from the value IDs of the
          // dictionary segments. The local key is returnflag_id * linestatus_values + linestatus_id. 255
          // marks a row that the filter removes.
          auto local_keys = std::vector<std::vector<Key>>(chunk_count);  // Local key -> values.
          auto local_used = std::vector<std::vector<uint8_t>>(chunk_count);
          auto local_ids = std::vector<std::vector<uint8_t>>(chunk_count);
          run_tasks(chunk_count, [&](size_t index) {
            const auto chunk_id = chunk_id_of(index);
            const auto size = static_cast<size_t>(lineitem->get_chunk(chunk_id)->size());
            auto& ids = local_ids[index];
            ids.resize(size);
            auto limit_id = uint32_t{0};
            auto found = iterate_value_ids<pmr_string>(
                *lineitem, chunk_id, shipdate_column,
                [&](const pmr_vector<pmr_string>& dictionary) {
                  limit_id =
                      static_cast<uint32_t>(std::upper_bound(dictionary.begin(), dictionary.end(), SHIPDATE_LIMIT,
                                                             [](std::string_view value, const pmr_string& entry) {
                                                               return value < std::string_view{entry};
                                                             }) -
                                            dictionary.begin());
                },
                [&](size_t offset, uint32_t value_id) {
                  ids[offset] = value_id < limit_id ? 0 : 255;
                });
            auto flags = pmr_vector<pmr_string>{};
            auto flag_ids = std::vector<uint8_t>(size);
            found &= iterate_value_ids<pmr_string>(
                *lineitem, chunk_id, returnflag_column,
                [&](const pmr_vector<pmr_string>& dictionary) {
                  flags = dictionary;
                },
                [&](size_t offset, uint32_t value_id) {
                  flag_ids[offset] = static_cast<uint8_t>(value_id);
                });
            auto statuses = pmr_vector<pmr_string>{};
            found &= iterate_value_ids<pmr_string>(
                *lineitem, chunk_id, linestatus_column,
                [&](const pmr_vector<pmr_string>& dictionary) {
                  statuses = dictionary;
                },
                [&](size_t offset, uint32_t value_id) {
                  if (ids[offset] != 255) {
                    ids[offset] = static_cast<uint8_t>(flag_ids[offset] * statuses.size() + value_id);
                  }
                });
            Assert(found, "Expected dictionary segments.");
            Assert(flags.size() * statuses.size() < 255, "Too many partitions.");
            auto& chunk_keys = local_keys[index];
            for (const auto& flag : flags) {
              for (const auto& status : statuses) {
                chunk_keys.emplace_back(flag, status);
              }
            }
            auto& used = local_used[index];
            used.assign(chunk_keys.size(), 0);
            for (const auto id : ids) {
              if (id != 255) {
                used[id] = 1;
              }
            }
          });
          // The global keys that occur, sorted by the ordering.
          for (auto index = size_t{0}; index < chunk_count; ++index) {
            for (auto id = size_t{0}; id < local_keys[index].size(); ++id) {
              const auto& key = local_keys[index][id];
              if (local_used[index][id] && std::find(keys.begin(), keys.end(), key) == keys.end()) {
                keys.push_back(key);
              }
            }
          }
          std::sort(keys.begin(), keys.end());
          positions.assign(keys.size(), std::vector<std::vector<ChunkOffset>>(chunk_count));
          // Pass 2 (parallel): write the positions into the partitions.
          run_tasks(chunk_count, [&](size_t index) {
            auto global = std::vector<size_t>{};
            for (const auto& key : local_keys[index]) {
              global.push_back(static_cast<size_t>(std::find(keys.begin(), keys.end(), key) - keys.begin()));
            }
            const auto& ids = local_ids[index];
            for (auto offset = size_t{0}; offset < ids.size(); ++offset) {
              if (ids[offset] != 255) {
                positions[global[ids[offset]]][index].emplace_back(static_cast<ChunkOffset::base_type>(offset));
              }
            }
          });
        }}});

  // The units: one for each non empty (partition, stored chunk) pair, in the order of the partitions.
  auto units = std::vector<std::pair<size_t, size_t>>{};
  for (auto partition = size_t{0}; partition < keys.size(); ++partition) {
    for (auto index = size_t{0}; index < chunk_count; ++index) {
      if (!positions[partition][index].empty()) {
        units.emplace_back(partition, index);
      }
    }
  }

  // The partial result of a unit carries its partition, so that finalize() knows the key of the group.
  struct Partial {
    size_t partition;
    Aggregate aggregate;
  };

  auto spec = UnitSpec<Partial>{};
  spec.unit_count = units.size();
  spec.group_of = [&](size_t unit) {
    return units[unit].first;
  };
  spec.phase2 = [&](size_t unit) {
  // Hyrise computes each operation of the expressions with float rounding. A fused multiply add would round
  // differently, so the compiler must not contract the expressions.
#pragma clang fp contract(off)
    const auto [partition, index] = units[unit];
    const auto chunk = lineitem->get_chunk(chunk_id_of(index));
    const auto quantities = create_segment_accessor<float>(chunk->get_segment(quantity_column));
    const auto prices = create_segment_accessor<float>(chunk->get_segment(price_column));
    const auto discounts = create_segment_accessor<float>(chunk->get_segment(discount_column));
    const auto taxes = create_segment_accessor<float>(chunk->get_segment(tax_column));
    auto partial = Partial{partition, Aggregate{}};
    auto& aggregate = partial.aggregate;
    for (const auto offset : positions[partition][index]) {
      const auto quantity = *quantities->access(offset);
      const auto price = *prices->access(offset);
      const auto discount = *discounts->access(offset);
      const auto tax = *taxes->access(offset);
      const auto discounted_price = price * (1.0f - discount);
      aggregate.sum_quantity += static_cast<double>(quantity);
      aggregate.sum_price += static_cast<double>(price);
      aggregate.sum_discounted_price += static_cast<double>(discounted_price);
      aggregate.sum_charge += static_cast<double>(discounted_price * (1.0f + tax));
      aggregate.sum_discount += static_cast<double>(discount);
      ++aggregate.count;
    }
    return partial;
  };
  spec.merge = [](Partial& group, Partial&& unit) {
    group.aggregate.add(unit.aggregate);
  };
  spec.finalize = [&](Partial&& partial) {
    const auto& key = keys[partial.partition];
    const auto& aggregate = partial.aggregate;
    const auto count = static_cast<double>(aggregate.count);
    return std::vector<Row>{Row{AllTypeVariant{key.first}, AllTypeVariant{key.second},
                                AllTypeVariant{aggregate.sum_quantity}, AllTypeVariant{aggregate.sum_price},
                                AllTypeVariant{aggregate.sum_discounted_price}, AllTypeVariant{aggregate.sum_charge},
                                AllTypeVariant{aggregate.sum_quantity / count},
                                AllTypeVariant{aggregate.sum_price / count},
                                AllTypeVariant{aggregate.sum_discount / count}, AllTypeVariant{aggregate.count}}};
  };
  context.metrics().counters["partitions"] = static_cast<double>(keys.size());
  context.run_units(spec);
}

}  // namespace

int main(int argc, char* argv[]) {
  auto spec = QuerySpec{};
  spec.name = "q01";
  spec.description =
      "O = (l_returnflag, l_linestatus). D = lineitem, partitioned by O, one unit for each stored chunk "
      "and partition.";
  spec.sql = R"(
SELECT l_returnflag, l_linestatus, SUM(l_quantity) AS sum_qty, SUM(l_extendedprice) AS sum_base_price,
  SUM(l_extendedprice * (1 - l_discount)) AS sum_disc_price,
  SUM(l_extendedprice * (1 - l_discount) * (1 + l_tax)) AS sum_charge, AVG(l_quantity) AS avg_qty,
  AVG(l_extendedprice) AS avg_price, AVG(l_discount) AS avg_disc, COUNT(*) AS count_order
FROM lineitem
WHERE l_shipdate <= '1998-09-02'
GROUP BY l_returnflag, l_linestatus
ORDER BY l_returnflag, l_linestatus;)";
  spec.ordering = Ordering{{0, 1}, {false, false}};
  spec.plans = {
      {"P_chunks", "lineitem prepared partitioned by (l_returnflag, l_linestatus), one unit for each stored chunk",
       run_plan},
  };
  return run_benchmark(spec, argc, argv);
}
