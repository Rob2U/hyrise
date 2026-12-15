// Framework for the benchmark of ordered partition execution (OPE) with the SmartRabbit versions of TPC-H.
//
// Each query has its own program (ope/qNN.cpp). The program gives a QuerySpec: the SQL text of the blocking plan, the
// ordering O of the interactive result, and one or more interactive plans that are written by hand. The framework
// generates the data, runs the blocking Hyrise plan, runs each interactive plan alone and in dual execution, checks the
// rows and writes a JSON file.
//
// An interactive plan uses a PlanContext:
//   1. prepare(): the preparation (Step 3 of the approach). Each part runs in its own thread, which is not a worker
//      thread. A part can start worker tasks with run_tasks().
//   2. run_units(): the work units (Step 4) and the output step (Step 5). The generator runs phase 1 of each unit in
//      its own thread, one unit at a time, and starts phase 2 as a task. At most W units are in phase 2. The task that
//      completes the last unit of a group finalizes the group. The output step emits each group when all groups before
//      it are emitted (watermark).
//
// Rules for the plans (fairness):
//   - All work that reads table data happens inside the timed run. A plan must not keep data between runs.
//   - A plan can use what the stored tables give for free: the dictionaries of the segments, the chunk statistics and
//     the key constraints. It must compute everything else in the run.
//   - A plan can use the constants of the query text.

#pragma once

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstdlib>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#include "all_type_variant.hpp"
#include "hyrise.hpp"
#include "scheduler/abstract_task.hpp"
#include "scheduler/job_task.hpp"
#include "storage/chunk.hpp"
#include "storage/dictionary_segment.hpp"
#include "storage/segment_accessor.hpp"
#include "storage/segment_iterate.hpp"
#include "storage/table.hpp"
#include "storage/vector_compression/resolve_compressed_vector_type.hpp"
#include "types.hpp"
#include "utils/assert.hpp"

namespace hyrise::ope {

using Clock = std::chrono::steady_clock;

double milliseconds(Clock::duration duration);

double median(std::vector<double> values);

//------------------------------------------------------------------------------------------------------------------
// Hash tables.

// Finalizer of murmur3. The low bits select the radix part, the other bits select the slot.
inline uint64_t murmur3_finalizer(uint64_t key) {
  key ^= key >> 33U;
  key *= 0xff51afd7ed558ccdULL;
  key ^= key >> 33U;
  key *= 0xc4ceb9fe1a85ec53ULL;
  key ^= key >> 33U;
  return key;
}

// Hash map with open addressing and linear probing. The key 0 marks an empty slot, so keys must not be 0. Add an
// offset to a key that can be 0.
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
    _size = 0;
  }

  // Inserts the key or overwrites its value.
  void insert(const uint64_t key, const uint64_t hash, const Value& value) {
    find_or_insert(key, hash) = value;
  }

  void insert(const uint64_t key, const Value& value) {
    insert(key, murmur3_finalizer(key), value);
  }

  // Returns the value of the key. Inserts the key with Value{} if it is not in the map. The map must have space: call
  // reserve() with the maximum number of keys.
  Value& find_or_insert(const uint64_t key, const uint64_t hash) {
    DebugAssert(key != 0, "Key 0 is not allowed.");
    auto slot = (hash >> 4U) & _mask;
    while (_keys[slot] != 0 && _keys[slot] != key) {
      slot = (slot + 1) & _mask;
    }
    if (_keys[slot] == 0) {
      _keys[slot] = key;
      ++_size;
    }
    return _values[slot];
  }

  Value& find_or_insert(const uint64_t key) {
    return find_or_insert(key, murmur3_finalizer(key));
  }

  Value* find(const uint64_t key, const uint64_t hash) {
    if (_keys.empty()) {
      return nullptr;
    }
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

  size_t size() const {
    return _size;
  }

  // Calls functor(key, value) for each entry.
  template <typename Functor>
  void for_each(const Functor& functor) const {
    for (auto slot = size_t{0}; slot < _keys.size(); ++slot) {
      if (_keys[slot] != 0) {
        functor(_keys[slot], _values[slot]);
      }
    }
  }

  // Calls functor(key, value&) for each entry. The functor can change the value.
  template <typename Functor>
  void for_each_mutable(const Functor& functor) {
    for (auto slot = size_t{0}; slot < _keys.size(); ++slot) {
      if (_keys[slot] != 0) {
        functor(_keys[slot], _values[slot]);
      }
    }
  }

 private:
  std::vector<uint64_t> _keys;
  std::vector<Value> _values;
  size_t _mask{0};
  size_t _size{0};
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

  static size_t part_of(const uint64_t hash) {
    return hash & (RADIX_PARTS - 1);
  }
};

// Hash table for keys with more than one value (for example o_orderkey -> lineitem rows). build() groups the values by
// key: one count pass and one scatter pass. find() gives the values of a key as a contiguous range.
template <typename Value>
class MultiMap {
 public:
  struct Range {
    const Value* begin;
    const Value* end;
  };

  // Builds the map from parallel arrays of keys (not 0) and values. expected_keys is an upper bound of the number of
  // distinct keys (default: the number of values).
  void build(const std::vector<uint64_t>& keys, const std::vector<Value>& values, size_t expected_keys = 0) {
    DebugAssert(keys.size() == values.size(), "Keys and values must have the same size.");
    _index = FlatMap<std::pair<uint32_t, uint32_t>>{};
    _index.reserve(expected_keys == 0 ? keys.size() : expected_keys);
    // Pass 1: count the values of each key in entry.second.
    for (const auto key : keys) {
      ++_index.find_or_insert(key).second;
    }
    // Start positions: entry.first is the start, entry.second the next free position.
    auto position = uint32_t{0};
    _index.for_each_mutable([&](uint64_t /*key*/, std::pair<uint32_t, uint32_t>& entry) {
      const auto count = entry.second;
      entry.first = position;
      entry.second = position;
      position += count;
    });
    // Pass 2: scatter. After it, entry.second is the end position.
    _values.resize(values.size());
    for (auto index = size_t{0}; index < keys.size(); ++index) {
      auto& entry = *_index.find(keys[index]);
      _values[entry.second++] = values[index];
    }
  }

  Range find(const uint64_t key) const {
    const auto* const entry = _index.find(key);
    if (!entry) {
      return Range{nullptr, nullptr};
    }
    return Range{_values.data() + entry->first, _values.data() + entry->second};
  }

  size_t key_count() const {
    return _index.size();
  }

 private:
  FlatMap<std::pair<uint32_t, uint32_t>> _index;
  std::vector<Value> _values;
};

//------------------------------------------------------------------------------------------------------------------
// Tasks and tables.

// The priority of the phase 2 tasks. Phase 2 runs before the queued tasks of the blocking plan and before the scan
// tasks of the next unit.
SchedulePriority phase_two_priority();

// Runs function(index) for each index in [0, count), with one scheduler task for each index, and waits for them. The
// calling thread must not be a worker thread, because a waiting worker executes unrelated tasks. Thus call it only in
// a preparation part or in phase 1, not in phase 2.
void run_tasks(size_t count, const std::function<void(size_t)>& function);

std::shared_ptr<Table> table_by_name(const std::string& name);

ChunkID chunk_id_of(size_t index);

// Calls functor(offset, value) for each row of one column in one chunk. The columns of the TPC-H tables have no NULL
// values.
template <typename T, typename Functor>
void iterate_column(const Table& table, const ChunkID chunk_id, const ColumnID column_id, const Functor& functor) {
  const auto segment = table.get_chunk(chunk_id)->get_segment(column_id);
  segment_iterate<T>(*segment, [&](const auto& position) {
    functor(static_cast<size_t>(position.chunk_offset()), position.value());
  });
}

// Fast scan of a dictionary encoded segment. Calls dictionary_functor(const pmr_vector<T>& dictionary) one time, then
// functor(offset, value_id) for each row. A value ID is the position of the value in the sorted dictionary of this
// segment. Thus a filter or a key can test the dictionary one time and then use the value IDs of the rows (as the
// Hyrise table scan does). Returns false (and calls nothing) if the segment is not dictionary encoded.
template <typename T, typename DictionaryFunctor, typename Functor>
bool iterate_value_ids(const Table& table, const ChunkID chunk_id, const ColumnID column_id,
                       const DictionaryFunctor& dictionary_functor, const Functor& functor) {
  const auto segment = table.get_chunk(chunk_id)->get_segment(column_id);
  const auto dictionary_segment = std::dynamic_pointer_cast<const DictionarySegment<T>>(segment);
  if (!dictionary_segment) {
    return false;
  }
  dictionary_functor(*dictionary_segment->dictionary());
  resolve_compressed_vector_type(*dictionary_segment->attribute_vector(), [&](const auto& vector) {
    auto offset = size_t{0};
    for (auto iterator = vector.cbegin(); iterator != vector.cend(); ++iterator) {
      functor(offset, static_cast<uint32_t>(*iterator));
      ++offset;
    }
  });
  return true;
}

// Calls functor(offset, value) with the value as double for a column of type int, long, float or double.
template <typename Functor>
void iterate_number_column(const Table& table, const ChunkID chunk_id, const ColumnID column_id,
                           const Functor& functor) {
  const auto data_type = table.column_data_type(column_id);
  switch (data_type) {
    case DataType::Double:
      iterate_column<double>(table, chunk_id, column_id, [&](size_t offset, double value) {
        functor(offset, value);
      });
      return;
    case DataType::Float:
      iterate_column<float>(table, chunk_id, column_id, [&](size_t offset, float value) {
        functor(offset, static_cast<double>(value));
      });
      return;
    case DataType::Int:
      iterate_column<int32_t>(table, chunk_id, column_id, [&](size_t offset, int32_t value) {
        functor(offset, static_cast<double>(value));
      });
      return;
    case DataType::Long:
      iterate_column<int64_t>(table, chunk_id, column_id, [&](size_t offset, int64_t value) {
        functor(offset, static_cast<double>(value));
      });
      return;
    default:
      Fail("Expected a number column.");
  }
}

// Converts a date string "YYYY-MM-DD" into the integer YYYYMMDD, and back.
int32_t date_code(std::string_view date);
pmr_string date_string(int32_t code);

// Runs a SQL statement with the Hyrise SQL pipeline (with the plan caches) and returns the result table.
std::shared_ptr<const Table> run_sql(const std::string& sql);

//------------------------------------------------------------------------------------------------------------------
// Result rows, the ordering and the check of the result.

using Row = std::vector<AllTypeVariant>;

// The ordering O over the columns of a result row.
struct Ordering {
  std::vector<size_t> columns;
  std::vector<bool> descending;
};

// Compares two values. Numbers of different types compare as double. Returns -1, 0 or 1.
int compare_values(const AllTypeVariant& left, const AllTypeVariant& right);

// Compares two rows by the ordering. Returns -1, 0 or 1.
int compare_by_ordering(const Row& left, const Row& right, const Ordering& ordering);

// Sorts rows by the ordering (stable).
void sort_by_ordering(std::vector<Row>& rows, const Ordering& ordering);

struct CheckResult {
  bool rows_equal{false};
  bool prefix_ordered{false};
  size_t row_count{0};
  std::string message;
};

// Checks the emitted rows. They must be sorted by the ordering. If prefix is false, they must be equal to the
// reference rows. If prefix is true (handover), they must be equal to the first rows of the reference. Numbers are equal
// with a relative tolerance of 1e-6. The reference must be sorted by the ordering, then by all columns.
CheckResult check_rows(const std::vector<Row>& emitted, const std::vector<Row>& reference, const Ordering& ordering,
                       bool prefix);

//------------------------------------------------------------------------------------------------------------------
// Measurements.

struct EmitEvent {
  double time_ms;
  size_t rows;
};

struct RunMetrics {
  std::string plan;
  double ttfr_ms{-1.0};  // -1 if the plan emitted no rows.
  double total_ms{0.0};
  double preparation_ms{0.0};
  std::vector<std::pair<std::string, double>> ready_ms;  // ready(R) of each preparation part.
  std::vector<double> phase1_ms;                         // Phase 1 of each unit.
  std::vector<double> phase2_ms;                         // Phase 2 of each unit.
  // Time line of the first unit, from the start of the plan: end of phase 1, start and end of phase 2.
  std::array<double, 3> first_unit_ms{-1.0, -1.0, -1.0};
  size_t units{0};
  size_t groups{0};
  std::vector<EmitEvent> emits;
  std::map<std::string, double> counters;  // Free counters of the plan, for example scans of a relation.
  bool stopped_by_handover{false};
  size_t rows_before_handover{0};
  CheckResult check;
};

//------------------------------------------------------------------------------------------------------------------
// Units and output.

// Limits the number of units in phase 2 and waits for all of them at the end.
class PhaseTwoLimit {
 public:
  explicit PhaseTwoLimit(size_t limit);
  void acquire();
  void release();
  void wait_for_all();

 private:
  const size_t _limit;
  size_t _running{0};
  std::mutex _mutex;
  std::condition_variable _condition;
};

// The work units of a plan. The units come in ascending order of their lower bound. Each unit belongs to a group, and
// the groups are ascending too: group_of(unit) must not decrease and starts with 0. Each group is a range of the
// ordering O, and all rows of the result with a key in this range come from the units of this group. Thus the output
// step can emit a group when all its units and all groups before it are complete. This is the watermark of the approach
// with the lower bounds of the groups.
//
// Partial is the result of phase 2 of one unit, for example the rows or the partial groups of an aggregate.
template <typename Partial>
struct UnitSpec {
  size_t unit_count{0};
  // The group of a unit. Empty: each unit is its own group.
  std::function<size_t(size_t)> group_of;
  // Phase 1 of a unit (scan mode). It runs in the generator thread and can start worker tasks with run_tasks(). Empty:
  // no phase 1.
  std::function<void(size_t)> phase1;
  // Phase 2 of a unit. It runs as one task with phase_two_priority(). It must not wait for other tasks.
  std::function<Partial(size_t)> phase2;
  // Merges the partial result of a unit into the partial result of its group. Needed if a group has more than one unit.
  std::function<void(Partial&, Partial&&)> merge;
  // Makes the rows of a complete group, sorted by the ordering.
  std::function<std::vector<Row>(Partial&&)> finalize;
};

class PlanContext {
 public:
  PlanContext(std::string plan, const std::atomic<bool>* handover);

  // Runs the preparation parts in parallel, each in its own thread, and records ready(R) of each part.
  void prepare(const std::vector<std::pair<std::string, std::function<void()>>>& parts);

  // Runs the units and the output step. Returns when all created units are complete. If the handover flag is set, the
  // generator creates no more units.
  template <typename Partial>
  void run_units(const UnitSpec<Partial>& spec);

  // Emits rows without units, for a plan that has the complete result at once.
  void emit_all(std::vector<Row>&& rows);

  bool handover() const {
    return _handover && _handover->load();
  }

  double elapsed_ms() const {
    return milliseconds(Clock::now() - _start);
  }

  RunMetrics& metrics() {
    return _metrics;
  }

  // Called by the framework after the plan.
  void finish();

  const std::vector<Row>& emitted() const {
    return _emitted;
  }

 private:
  void _emit(std::vector<Row>&& rows);

  const std::atomic<bool>* _handover;
  Clock::time_point _start;
  RunMetrics _metrics;
  std::mutex _output_mutex;
  bool _output_stopped{false};
  std::vector<Row> _emitted;
};

template <typename Partial>
void PlanContext::run_units(const UnitSpec<Partial>& spec) {
  const auto unit_count = spec.unit_count;
  auto group_of_unit = std::vector<size_t>(unit_count);
  for (auto unit = size_t{0}; unit < unit_count; ++unit) {
    group_of_unit[unit] = spec.group_of ? spec.group_of(unit) : unit;
    Assert(unit == 0
               ? group_of_unit[unit] == 0
               : (group_of_unit[unit] == group_of_unit[unit - 1] || group_of_unit[unit] == group_of_unit[unit - 1] + 1),
           "The groups must start with 0 and increase by at most 1.");
  }
  const auto group_count = unit_count == 0 ? size_t{0} : group_of_unit.back() + 1;
  _metrics.units = 0;
  _metrics.groups = group_count;

  struct GroupState {
    std::mutex mutex;
    std::optional<Partial> partial;
    size_t remaining{0};
  };

  auto groups = std::vector<std::unique_ptr<GroupState>>(group_count);
  for (auto& group : groups) {
    group = std::make_unique<GroupState>();
  }
  for (const auto group : group_of_unit) {
    ++groups[group]->remaining;
  }

  // The rows of the finalized groups that wait for an earlier group.
  auto ready_rows = std::vector<std::optional<std::vector<Row>>>(group_count);
  auto next_group = size_t{0};

  const auto complete_unit = [&](const size_t unit, Partial&& partial) {
    auto& group = *groups[group_of_unit[unit]];
    auto finished = std::optional<Partial>{};
    {
      const auto lock = std::lock_guard<std::mutex>{group.mutex};
      if (!group.partial) {
        group.partial.emplace(std::move(partial));
      } else {
        spec.merge(*group.partial, std::move(partial));
      }
      --group.remaining;
      if (group.remaining == 0) {
        finished.emplace(std::move(*group.partial));
        group.partial.reset();
      }
    }
    if (!finished) {
      return;
    }
    // The merge and the sort of the group run without the output lock. Only the emit step takes it.
    auto rows = spec.finalize(std::move(*finished));
    const auto lock = std::lock_guard<std::mutex>{_output_mutex};
    if (_output_stopped) {
      return;
    }
    ready_rows[group_of_unit[unit]].emplace(std::move(rows));
    auto emitted_any = false;
    while (next_group < group_count && ready_rows[next_group]) {
      auto& group_rows = *ready_rows[next_group];
      if (!group_rows.empty()) {
        _emitted.insert(_emitted.end(), std::make_move_iterator(group_rows.begin()),
                        std::make_move_iterator(group_rows.end()));
        emitted_any = true;
      }
      ready_rows[next_group].reset();
      ++next_group;
    }
    if (emitted_any) {
      _metrics.emits.push_back(EmitEvent{elapsed_ms(), _emitted.size()});
    }
  };

  _metrics.phase1_ms.assign(unit_count, 0.0);
  _metrics.phase2_ms.assign(unit_count, 0.0);
  auto limit = PhaseTwoLimit{Hyrise::get().topology.num_cpus()};
  auto created_units = size_t{0};
  for (auto unit = size_t{0}; unit < unit_count; ++unit) {
    if (handover()) {
      break;
    }
    if (spec.phase1) {
      const auto phase1_start = Clock::now();
      spec.phase1(unit);
      _metrics.phase1_ms[unit] = milliseconds(Clock::now() - phase1_start);
    }
    if (unit == 0) {
      _metrics.first_unit_ms[0] = elapsed_ms();
    }
    // Phase 2 as a new task. The generator continues with phase 1 of the next unit.
    limit.acquire();
    const auto task = std::make_shared<JobTask>(
        [&, unit]() {
          const auto phase2_start = Clock::now();
          auto partial = spec.phase2(unit);
          const auto phase2_end = Clock::now();
          _metrics.phase2_ms[unit] = milliseconds(phase2_end - phase2_start);
          if (unit == 0) {
            _metrics.first_unit_ms[1] = milliseconds(phase2_start - _start);
            _metrics.first_unit_ms[2] = milliseconds(phase2_end - _start);
          }
          complete_unit(unit, std::move(partial));
          limit.release();
        },
        phase_two_priority());
    task->schedule();
    ++created_units;
  }
  limit.wait_for_all();
  _metrics.units = created_units;
  _metrics.phase1_ms.resize(created_units);
  _metrics.phase2_ms.resize(created_units);
  if (created_units < unit_count) {
    const auto lock = std::lock_guard<std::mutex>{_output_mutex};
    _output_stopped = true;
    _metrics.stopped_by_handover = true;
  }
}

//------------------------------------------------------------------------------------------------------------------
// The benchmark driver.

struct PlanVariant {
  std::string name;
  std::string description;
  std::function<void(PlanContext&)> run;
};

struct QuerySpec {
  std::string name;         // For example "q09".
  std::string description;  // The ordering, D and the plans in a few words.
  std::string sql;          // The SmartRabbit version in Hyrise syntax.
  Ordering ordering;        // The ordering O over the result columns of the SQL query.
  std::vector<PlanVariant> plans;
  // Optional: runs one time after the generation of the data, outside the timed runs. Use it only for the information
  // that a planner has before the query starts (for example the names of the 25 nations).
  std::function<void()> setup;
};

// Arguments: scale factor, runs, output JSON file, parts ("check", "solo", "dual", comma separated), workers (0: all
// cores), plans (comma separated names, empty: all).
int run_benchmark(const QuerySpec& spec, int argc, char* argv[]);

}  // namespace hyrise::ope
