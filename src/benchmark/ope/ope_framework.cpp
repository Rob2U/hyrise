#include "ope_framework.hpp"

#include <cmath>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <sstream>

#include "benchmark_config.hpp"
#include "scheduler/node_queue_scheduler.hpp"
#include "sql/sql_pipeline_builder.hpp"
#include "sql/sql_plan_cache.hpp"
#include "tpch/tpch_table_generator.hpp"

namespace hyrise::ope {

double milliseconds(const Clock::duration duration) {
  return std::chrono::duration<double, std::milli>(duration).count();
}

double median(std::vector<double> values) {
  if (values.empty()) {
    return -1.0;
  }
  std::sort(values.begin(), values.end());
  const auto middle = values.size() / 2;
  if (values.size() % 2 == 1) {
    return values[middle];
  }
  return (values[middle - 1] + values[middle]) / 2.0;
}

SchedulePriority phase_two_priority() {
  return SchedulePriority::High;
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

int32_t date_code(const std::string_view date) {
  const auto digit = [&](const size_t index) {
    return static_cast<int32_t>(date[index] - '0');
  };
  return digit(0) * 10000000 + digit(1) * 1000000 + digit(2) * 100000 + digit(3) * 10000 + digit(5) * 1000 +
         digit(6) * 100 + digit(8) * 10 + digit(9);
}

pmr_string date_string(const int32_t code) {
  auto text = pmr_string(10, '-');
  auto value = code;
  for (const auto index : {9, 8, 6, 5, 3, 2, 1, 0}) {
    text[static_cast<size_t>(index)] = static_cast<char>('0' + value % 10);
    value /= 10;
  }
  return text;
}

std::shared_ptr<const Table> run_sql(const std::string& sql) {
  auto pipeline = SQLPipelineBuilder{sql}.create_pipeline();
  const auto [status, table] = pipeline.get_result_table();
  Assert(status == SQLPipelineStatus::Success, "SQL failed: " + sql);
  return table;
}

//------------------------------------------------------------------------------------------------------------------
// Rows and the check.

namespace {

std::optional<double> number_of(const AllTypeVariant& value) {
  if (const auto* const int_value = boost::get<int32_t>(&value)) {
    return static_cast<double>(*int_value);
  }
  if (const auto* const long_value = boost::get<int64_t>(&value)) {
    return static_cast<double>(*long_value);
  }
  if (const auto* const float_value = boost::get<float>(&value)) {
    return static_cast<double>(*float_value);
  }
  if (const auto* const double_value = boost::get<double>(&value)) {
    return *double_value;
  }
  return std::nullopt;
}

bool values_equal(const AllTypeVariant& left, const AllTypeVariant& right) {
  const auto left_number = number_of(left);
  const auto right_number = number_of(right);
  if (left_number && right_number) {
    const auto tolerance = 1e-6 * std::max(1.0, std::abs(*right_number));
    return std::abs(*left_number - *right_number) <= tolerance;
  }
  return compare_values(left, right) == 0;
}

std::string value_text(const AllTypeVariant& value) {
  auto stream = std::ostringstream{};
  stream << std::setprecision(12) << value;
  return stream.str();
}

std::string row_text(const Row& row) {
  auto text = std::string{"("};
  for (auto index = size_t{0}; index < row.size(); ++index) {
    text += (index > 0 ? ", " : "") + value_text(row[index]);
  }
  return text + ")";
}

// Sorts by the ordering, then by all columns, so that rows with the same key have a fixed sequence.
void sort_completely(std::vector<Row>& rows, const Ordering& ordering) {
  std::sort(rows.begin(), rows.end(), [&](const Row& left, const Row& right) {
    const auto by_ordering = compare_by_ordering(left, right, ordering);
    if (by_ordering != 0) {
      return by_ordering < 0;
    }
    for (auto index = size_t{0}; index < left.size(); ++index) {
      const auto result = compare_values(left[index], right[index]);
      if (result != 0) {
        return result < 0;
      }
    }
    return false;
  });
}

}  // namespace

int compare_values(const AllTypeVariant& left, const AllTypeVariant& right) {
  const auto left_null = variant_is_null(left);
  const auto right_null = variant_is_null(right);
  if (left_null || right_null) {
    return left_null == right_null ? 0 : (left_null ? -1 : 1);
  }
  const auto left_number = number_of(left);
  const auto right_number = number_of(right);
  if (left_number && right_number) {
    return *left_number < *right_number ? -1 : (*left_number > *right_number ? 1 : 0);
  }
  const auto* const left_string = boost::get<pmr_string>(&left);
  const auto* const right_string = boost::get<pmr_string>(&right);
  Assert(left_string && right_string, "Cannot compare a number with a string.");
  const auto result = left_string->compare(*right_string);
  return result < 0 ? -1 : (result > 0 ? 1 : 0);
}

int compare_by_ordering(const Row& left, const Row& right, const Ordering& ordering) {
  for (auto index = size_t{0}; index < ordering.columns.size(); ++index) {
    const auto column = ordering.columns[index];
    const auto result = compare_values(left[column], right[column]);
    if (result != 0) {
      return ordering.descending[index] ? -result : result;
    }
  }
  return 0;
}

void sort_by_ordering(std::vector<Row>& rows, const Ordering& ordering) {
  std::stable_sort(rows.begin(), rows.end(), [&](const Row& left, const Row& right) {
    return compare_by_ordering(left, right, ordering) < 0;
  });
}

CheckResult check_rows(const std::vector<Row>& emitted, const std::vector<Row>& reference, const Ordering& ordering,
                       const bool prefix) {
  auto result = CheckResult{};
  result.row_count = emitted.size();
  result.prefix_ordered = true;
  for (auto index = size_t{1}; index < emitted.size(); ++index) {
    if (compare_by_ordering(emitted[index - 1], emitted[index], ordering) > 0) {
      result.prefix_ordered = false;
      result.message = "order violated at row " + std::to_string(index) + ": " + row_text(emitted[index - 1]) +
                       " before " + row_text(emitted[index]);
      break;
    }
  }
  const auto expected_count = prefix ? std::min(emitted.size(), reference.size()) : reference.size();
  if (emitted.size() != expected_count) {
    result.message += " row count " + std::to_string(emitted.size()) + " != " + std::to_string(expected_count);
    return result;
  }
  auto sorted = emitted;
  sort_completely(sorted, ordering);
  for (auto index = size_t{0}; index < sorted.size(); ++index) {
    const auto& left = sorted[index];
    const auto& right = reference[index];
    auto equal = left.size() == right.size();
    for (auto column = size_t{0}; equal && column < left.size(); ++column) {
      equal = values_equal(left[column], right[column]);
    }
    if (!equal) {
      result.message += " row " + std::to_string(index) + " differs: " + row_text(left) + " != " + row_text(right);
      return result;
    }
  }
  result.rows_equal = true;
  return result;
}

//------------------------------------------------------------------------------------------------------------------
// Units and output.

PhaseTwoLimit::PhaseTwoLimit(const size_t limit) : _limit{limit} {}

void PhaseTwoLimit::acquire() {
  auto lock = std::unique_lock<std::mutex>{_mutex};
  _condition.wait(lock, [&]() {
    return _running < _limit;
  });
  ++_running;
}

void PhaseTwoLimit::release() {
  const auto lock = std::lock_guard<std::mutex>{_mutex};
  --_running;
  _condition.notify_all();
}

void PhaseTwoLimit::wait_for_all() {
  auto lock = std::unique_lock<std::mutex>{_mutex};
  _condition.wait(lock, [&]() {
    return _running == 0;
  });
}

PlanContext::PlanContext(std::string plan, const std::atomic<bool>* handover)
    : _handover{handover}, _start{Clock::now()} {
  _metrics.plan = std::move(plan);
}

void PlanContext::prepare(const std::vector<std::pair<std::string, std::function<void()>>>& parts) {
  auto threads = std::vector<std::thread>{};
  auto ready = std::vector<double>(parts.size());
  for (auto index = size_t{0}; index < parts.size(); ++index) {
    threads.emplace_back([&, index]() {
      parts[index].second();
      ready[index] = elapsed_ms();
    });
  }
  for (auto& thread : threads) {
    thread.join();
  }
  for (auto index = size_t{0}; index < parts.size(); ++index) {
    _metrics.ready_ms.emplace_back(parts[index].first, ready[index]);
  }
  _metrics.preparation_ms = elapsed_ms();
}

void PlanContext::emit_all(std::vector<Row>&& rows) {
  const auto lock = std::lock_guard<std::mutex>{_output_mutex};
  if (_output_stopped) {
    return;
  }
  _emitted.insert(_emitted.end(), std::make_move_iterator(rows.begin()), std::make_move_iterator(rows.end()));
  _metrics.emits.push_back(EmitEvent{elapsed_ms(), _emitted.size()});
}

void PlanContext::finish() {
  _metrics.total_ms = elapsed_ms();
  _metrics.ttfr_ms = _metrics.emits.empty() ? -1.0 : _metrics.emits.front().time_ms;
  _metrics.rows_before_handover = _emitted.size();
}

//------------------------------------------------------------------------------------------------------------------
// JSON.

namespace {

std::string json_string(const std::string& value) {
  auto stream = std::ostringstream{};
  stream << '"';
  for (const auto character : value) {
    if (character == '"' || character == '\\') {
      stream << '\\';
      stream << character;
    } else if (character == '\n') {
      stream << "\\n";
    } else {
      stream << character;
    }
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
         << ",\"units\":" << metrics.units << ",\"groups\":" << metrics.groups << ",\"ready_ms\":{";
  for (auto index = size_t{0}; index < metrics.ready_ms.size(); ++index) {
    stream << (index > 0 ? "," : "") << json_string(metrics.ready_ms[index].first) << ':'
           << metrics.ready_ms[index].second;
  }
  stream << "},\"counters\":{";
  auto first = true;
  for (const auto& [name, value] : metrics.counters) {
    stream << (first ? "" : ",") << json_string(name) << ':' << value;
    first = false;
  }
  stream << "},\"phase1_ms\":" << json_array(metrics.phase1_ms) << ",\"phase2_ms\":" << json_array(metrics.phase2_ms)
         << ",\"first_unit_ms\":[" << metrics.first_unit_ms[0] << ',' << metrics.first_unit_ms[1] << ','
         << metrics.first_unit_ms[2] << "],\"emits\":[";
  // Keep the JSON small: at most 200 emit events.
  const auto emit_count = metrics.emits.size();
  const auto step = std::max(size_t{1}, emit_count / 200);
  auto written = size_t{0};
  for (auto index = size_t{0}; index < emit_count; index += step) {
    stream << (written > 0 ? "," : "") << '[' << metrics.emits[index].time_ms << ',' << metrics.emits[index].rows
           << ']';
    ++written;
  }
  if (emit_count > 0 && (emit_count - 1) % step != 0) {
    stream << ",[" << metrics.emits.back().time_ms << ',' << metrics.emits.back().rows << ']';
  }
  stream << "],\"emit_count\":" << emit_count
         << ",\"stopped_by_handover\":" << (metrics.stopped_by_handover ? "true" : "false")
         << ",\"rows_before_handover\":" << metrics.rows_before_handover
         << ",\"rows_equal\":" << (metrics.check.rows_equal ? "true" : "false")
         << ",\"prefix_ordered\":" << (metrics.check.prefix_ordered ? "true" : "false")
         << ",\"check_message\":" << json_string(metrics.check.message) << '}';
  return stream.str();
}

std::vector<std::string> split(const std::string& text) {
  auto parts = std::vector<std::string>{};
  auto stream = std::istringstream{text};
  auto part = std::string{};
  while (std::getline(stream, part, ',')) {
    if (!part.empty()) {
      parts.push_back(part);
    }
  }
  return parts;
}

bool contains(const std::vector<std::string>& list, const std::string& value) {
  return std::find(list.begin(), list.end(), value) != list.end();
}

}  // namespace

//------------------------------------------------------------------------------------------------------------------
// The driver.

int run_benchmark(const QuerySpec& spec, int argc, char* argv[]) {
  const auto scale_factor = argc > 1 ? std::stof(argv[1]) : 0.1f;
  const auto runs = argc > 2 ? static_cast<size_t>(std::stoul(argv[2])) : size_t{7};
  const auto output_path = argc > 3 ? std::string{argv[3]} : spec.name + ".json";
  const auto parts = split(argc > 4 ? std::string{argv[4]} : std::string{"solo,dual"});
  const auto cores = argc > 5 ? static_cast<uint32_t>(std::stoul(argv[5])) : uint32_t{0};
  const auto plan_filter = split(argc > 6 ? std::string{argv[6]} : std::string{});

  auto plans = std::vector<PlanVariant>{};
  for (const auto& plan : spec.plans) {
    if (plan_filter.empty() || contains(plan_filter, plan.name)) {
      plans.push_back(plan);
    }
  }

  Hyrise::get().topology.use_default_topology(cores);
  Hyrise::get().set_scheduler(std::make_shared<NodeQueueScheduler>());

  // The tables are cached as binary files in ./tpch_cached_tables, as in the benchmark runner.
  const auto generation_start = Clock::now();
  auto config = std::make_shared<BenchmarkConfig>(Chunk::DEFAULT_SIZE, true);
  TPCHTableGenerator{scale_factor, ClusteringConfiguration::None, config}.generate_and_store();
  std::cout << "Data: " << milliseconds(Clock::now() - generation_start) << " ms" << std::endl;

  // The table generator sets its own topology and scheduler. Set the requested ones again after the generation.
  Hyrise::get().topology.use_default_topology(cores);
  Hyrise::get().set_scheduler(std::make_shared<NodeQueueScheduler>());
  // Cache the plans as the benchmark runner does. Then the blocking plan does not optimize the query in each run.
  Hyrise::get().default_pqp_cache = std::make_shared<SQLPhysicalPlanCache>();
  Hyrise::get().default_lqp_cache = std::make_shared<SQLLogicalPlanCache>();
  std::cout << spec.name << ": workers " << Hyrise::get().topology.num_cpus() << ", scale factor " << scale_factor
            << ", runs " << runs << std::endl;

  if (spec.setup) {
    spec.setup();
  }

  auto json = std::ostringstream{};
  json << std::setprecision(6) << "{\"query\":" << json_string(spec.name)
       << ",\"description\":" << json_string(spec.description) << ",\"scale_factor\":" << scale_factor
       << ",\"workers\":" << Hyrise::get().topology.num_cpus() << ",\"runs\":" << runs << ",\"plans\":{";
  for (auto index = size_t{0}; index < plans.size(); ++index) {
    json << (index > 0 ? "," : "") << json_string(plans[index].name) << ':' << json_string(plans[index].description);
  }
  json << '}';

  // The blocking plan alone. The first run is a warm up and gives the reference result.
  auto reference = std::vector<Row>{};
  auto blocking_times = std::vector<double>{};
  const auto blocking_runs = contains(parts, "check") && !contains(parts, "solo") ? size_t{1} : runs + 1;
  for (auto run = size_t{0}; run < blocking_runs; ++run) {
    const auto start = Clock::now();
    const auto table = run_sql(spec.sql);
    const auto time = milliseconds(Clock::now() - start);
    if (run == 0) {
      reference = table->get_rows();
      sort_completely(reference, spec.ordering);
    } else {
      blocking_times.push_back(time);
    }
  }
  std::cout << "Blocking: median " << median(blocking_times) << " ms, " << reference.size() << " rows" << std::endl;
  json << ",\"result_rows\":" << reference.size() << ",\"blocking_ms\":" << json_array(blocking_times);

  const auto run_one = [&](const PlanVariant& plan, const std::atomic<bool>* handover) {
    auto context = PlanContext{plan.name, handover};
    plan.run(context);
    context.finish();
    auto metrics = context.metrics();
    metrics.check = check_rows(context.emitted(), reference, spec.ordering, handover != nullptr);
    return metrics;
  };

  auto all_correct = true;
  const auto print = [&](const std::string& label, const RunMetrics& metrics) {
    std::cout << "  " << label << " " << metrics.plan << ": TTFR " << metrics.ttfr_ms << " ms, total "
              << metrics.total_ms << " ms, preparation " << metrics.preparation_ms << " ms, units " << metrics.units
              << ", groups " << metrics.groups << ", rows " << metrics.check.row_count << ", equal "
              << metrics.check.rows_equal << ", ordered " << metrics.check.prefix_ordered << " "
              << metrics.check.message << std::endl;
    if (!metrics.check.rows_equal || !metrics.check.prefix_ordered) {
      all_correct = false;
    }
  };

  if (contains(parts, "check")) {
    std::cout << "Check" << std::endl;
    json << ",\"check\":[";
    for (auto index = size_t{0}; index < plans.size(); ++index) {
      const auto metrics = run_one(plans[index], nullptr);
      print("check", metrics);
      json << (index > 0 ? "," : "") << json_run(metrics);
    }
    json << ']';
  }

  auto solo_ttfr = std::map<std::string, std::vector<double>>{};
  auto solo_total = std::map<std::string, std::vector<double>>{};
  if (contains(parts, "solo")) {
    std::cout << "Interactive plans alone" << std::endl;
    json << ",\"solo\":[";
    auto first_entry = true;
    // Warm up each plan one time, then alternate the plans in each run.
    for (const auto& plan : plans) {
      print("warm up", run_one(plan, nullptr));
    }
    for (auto run = size_t{0}; run < runs; ++run) {
      for (const auto& plan : plans) {
        const auto metrics = run_one(plan, nullptr);
        print("run " + std::to_string(run), metrics);
        solo_ttfr[plan.name].push_back(metrics.ttfr_ms);
        solo_total[plan.name].push_back(metrics.total_ms);
        json << (first_entry ? "" : ",") << json_run(metrics);
        first_entry = false;
      }
    }
    json << ']';
  }

  auto dual_ttfr = std::map<std::string, std::vector<double>>{};
  auto dual_blocking = std::map<std::string, std::vector<double>>{};
  if (contains(parts, "dual")) {
    std::cout << "Dual execution" << std::endl;
    json << ",\"dual\":[";
    auto first_entry = true;
    for (auto run = size_t{0}; run < runs; ++run) {
      for (const auto& plan : plans) {
        auto handover = std::atomic<bool>{false};
        auto blocking_ms = 0.0;
        const auto start = Clock::now();
        auto blocking_thread = std::thread([&]() {
          const auto table = run_sql(spec.sql);
          blocking_ms = milliseconds(Clock::now() - start);
          handover = true;
        });
        auto metrics = run_one(plan, &handover);
        blocking_thread.join();
        // The handover happens when the blocking plan completes. Count only the rows that were emitted before.
        metrics.rows_before_handover = 0;
        for (const auto& emit : metrics.emits) {
          if (emit.time_ms <= blocking_ms) {
            metrics.rows_before_handover = emit.rows;
          }
        }
        // The TTFR in dual execution is the earlier of the first interactive output and the end of the blocking plan.
        const auto ttfr = metrics.ttfr_ms < 0.0 ? blocking_ms : std::min(metrics.ttfr_ms, blocking_ms);
        dual_ttfr[plan.name].push_back(ttfr);
        dual_blocking[plan.name].push_back(blocking_ms);
        std::cout << "  run " << run << " " << metrics.plan << ": TTFR " << metrics.ttfr_ms << " ms, blocking "
                  << blocking_ms << " ms, rows before handover " << metrics.rows_before_handover << " of "
                  << reference.size() << ", stopped " << metrics.stopped_by_handover << ", ordered "
                  << metrics.check.prefix_ordered << ", prefix equal " << metrics.check.rows_equal << " "
                  << metrics.check.message << std::endl;
        if (!metrics.check.rows_equal || !metrics.check.prefix_ordered) {
          all_correct = false;
        }
        json << (first_entry ? "" : ",") << "{\"blocking_ms\":" << blocking_ms << ",\"run\":" << json_run(metrics)
             << '}';
        first_entry = false;
      }
    }
    json << ']';
  }

  json << ",\"all_correct\":" << (all_correct ? "true" : "false") << '}';
  auto file = std::ofstream{output_path};
  file << json.str() << std::endl;

  // Summary.
  const auto blocking_median = median(blocking_times);
  std::cout << "Summary " << spec.name << " (median ms): blocking " << blocking_median << std::endl;
  for (const auto& plan : plans) {
    std::cout << "  " << plan.name << ": TTFR " << median(solo_ttfr[plan.name]) << ", total "
              << median(solo_total[plan.name]) << ", TTFR / blocking "
              << (blocking_median > 0 ? median(solo_ttfr[plan.name]) / blocking_median : -1.0) << ", dual TTFR "
              << median(dual_ttfr[plan.name]) << ", dual blocking " << median(dual_blocking[plan.name]) << std::endl;
  }
  std::cout << (all_correct ? "All runs correct" : "SOME RUNS ARE NOT CORRECT") << std::endl;
  std::cout << "Results written to " << output_path << std::endl;

  Hyrise::get().scheduler()->finish();
  return all_correct ? 0 : 1;
}

}  // namespace hyrise::ope
