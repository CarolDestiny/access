#include "config.hpp"

#include <cstddef>
#include <cstdio>
#include <fstream>
#include <functional>
#include <map>
#include <optional>
#include <stdexcept>
#include <utility>
#include <vector>

#include <nlohmann/json.hpp>

namespace raftsim::config {
        using Milliseconds = std::chrono::milliseconds;
        using Json = nlohmann::json;

        static bool loaded{false};

        static int node_count{};
        bool get_node_count(int& out) noexcept
        {
                if (!loaded)
                {
                        return false;
                }
                out = node_count;
                return true;
        }

        static std::uint64_t seed{};
        bool get_seed(std::uint64_t& out) noexcept
        {
                if (!loaded)
                {
                        return false;
                }
                out = seed;
                return true;
        }

        static Milliseconds election_timeout_min{};
        static Milliseconds election_timeout_max{};
        bool get_election_timeout_range(Milliseconds& min_out, Milliseconds& max_out) noexcept
        {
                if (!loaded)
                {
                        return false;
                }
                min_out = election_timeout_min;
                max_out = election_timeout_max;
                return true;
        }

        static Milliseconds heartbeat_interval{};
        bool get_heartbeat_interval(Milliseconds& out) noexcept
        {
                if (!loaded)
                {
                        return false;
                }
                out = heartbeat_interval;
                return true;
        }

        using DelayMatrix = std::vector<std::vector<Milliseconds>>;
        static std::map<std::string, DelayMatrix, std::less<>> base_delays;
        bool base_delay(std::string_view network, NodeId from, NodeId to, Milliseconds& out) noexcept
        {
                if (!loaded || from < 0 || to < 0 || from >= node_count || to >= node_count)
                {
                        return false;
                }
                const auto it = base_delays.find(network);
                if (it == base_delays.end())
                {
                        return false;
                }
                out = it->second[static_cast<std::size_t>(from)][static_cast<std::size_t>(to)];
                return true;
        }

        static std::map<std::string, Milliseconds, std::less<>> network_jitters;
        bool get_jitter(std::string_view network, Milliseconds& out) noexcept
        {
                if (!loaded)
                {
                        return false;
                }
                const auto it = network_jitters.find(network);
                if (it == network_jitters.end())
                {
                        return false;
                }
                out = it->second;
                return true;
        }

        static std::vector<std::string> scenario_names;
        bool get_scenario_count(std::size_t& out) noexcept
        {
                if (!loaded)
                {
                        return false;
                }
                out = scenario_names.size();
                return true;
        }

        bool get_scenario_name(std::size_t index, std::string_view& out) noexcept
        {
                if (!loaded || index >= scenario_names.size())
                {
                        return false;
                }
                out = scenario_names[index];
                return true;
        }

        template <typename Value, typename Output>
        static bool get_scenario_field(const std::map<std::string, Value, std::less<>>& values, std::string_view scenario, Output& out) noexcept
        {
                if (!loaded)
                {
                        return false;
                }
                const auto it = values.find(scenario);
                if (it == values.end())
                {
                        return false;
                }
                out = it->second;
                return true;
        }

        static std::map<std::string, std::string, std::less<>> scenario_networks;
        bool get_scenario_network(std::string_view scenario, std::string_view& out) noexcept
        {
                return get_scenario_field(scenario_networks, scenario, out);
        }

        static std::map<std::string, std::uint64_t, std::less<>> workload_writes;
        bool get_workload_writes(std::string_view scenario, std::uint64_t& out) noexcept
        {
                return get_scenario_field(workload_writes, scenario, out);
        }

        static std::map<std::string, Milliseconds, std::less<>> workload_intervals;
        bool get_workload_interval(std::string_view scenario, Milliseconds& out) noexcept
        {
                return get_scenario_field(workload_intervals, scenario, out);
        }

        static std::map<std::string, Milliseconds, std::less<>> max_times;
        bool get_max_time(std::string_view scenario, Milliseconds& out) noexcept
        {
                return get_scenario_field(max_times, scenario, out);
        }

        struct Fault {
                FaultType type{};
                std::optional<Milliseconds> at;
                std::optional<std::uint64_t> after_committed_writes;
                std::optional<NodeId> node;
                std::vector<NodeId> first_group;
                std::vector<NodeId> second_group;
                std::optional<Milliseconds> duration;
        };

        static std::map<std::string, std::vector<Fault>, std::less<>> scenario_faults;
        bool get_fault_count(std::string_view scenario, std::size_t& out) noexcept
        {
                if (!loaded)
                {
                        return false;
                }
                const auto it = scenario_faults.find(scenario);
                if (it == scenario_faults.end())
                {
                        return false;
                }
                out = it->second.size();
                return true;
        }

        static const Fault* find_fault(std::string_view scenario, std::size_t index) noexcept
        {
                if (!loaded)
                {
                        return nullptr;
                }
                const auto it = scenario_faults.find(scenario);
                if (it == scenario_faults.end() || index >= it->second.size())
                {
                        return nullptr;
                }
                return &it->second[index];
        }

        bool get_fault_type(std::string_view scenario, std::size_t index, FaultType& out) noexcept
        {
                const auto* fault = find_fault(scenario, index);
                if (!fault)
                {
                        return false;
                }
                out = fault->type;
                return true;
        }

        template <typename Value>
        static bool get_fault_field(std::string_view scenario, std::size_t index, std::optional<Value> Fault::* field, Value& out) noexcept
        {
                const auto* fault = find_fault(scenario, index);
                if (!fault || !(fault->*field))
                {
                        return false;
                }
                out = *(fault->*field);
                return true;
        }

        bool get_fault_at(std::string_view scenario, std::size_t index, Milliseconds& out) noexcept
        {
                return get_fault_field(scenario, index, &Fault::at, out);
        }

        bool get_fault_after_committed_writes(std::string_view scenario, std::size_t index, std::uint64_t& out) noexcept
        {
                return get_fault_field(scenario, index, &Fault::after_committed_writes, out);
        }

        bool get_fault_node(std::string_view scenario, std::size_t index, NodeId& out) noexcept
        {
                return get_fault_field(scenario, index, &Fault::node, out);
        }

        bool get_fault_groups(std::string_view scenario, std::size_t index, std::span<const NodeId>& first, std::span<const NodeId>& second) noexcept
        {
                const auto* fault = find_fault(scenario, index);
                if (!fault || fault->type != FaultType::partition)
                {
                        return false;
                }
                first = fault->first_group;
                second = fault->second_group;
                return true;
        }

        bool get_fault_duration(std::string_view scenario, std::size_t index, Milliseconds& out) noexcept
        {
                return get_fault_field(scenario, index, &Fault::duration, out);
        }

        static const Json& require_field(const Json& object, const char* key, std::string_view path)
        {
                const auto it = object.find(key);
                if (it == object.end())
                {
                        throw std::runtime_error(std::string{path} + ": required field is missing");
                }
                return *it;
        }

        static std::uint64_t read_unsigned(const Json& value, std::string_view path)
        {
                if (value.is_number_unsigned())
                {
                        return value.get<std::uint64_t>();
                }
                if (value.is_number_integer())
                {
                        const auto number = value.get<std::int64_t>();
                        if (number >= 0)
                        {
                                return static_cast<std::uint64_t>(number);
                        }
                }
                throw std::runtime_error(std::string{path} + ": expected an integer in the uint64 range");
        }

        static Milliseconds read_positive_ms(const Json& value, std::string_view path)
        {
                const auto number = read_unsigned(value, path);
                if (number == 0 || !std::in_range<Milliseconds::rep>(number))
                {
                        throw std::runtime_error(std::string{path} + ": expected a positive millisecond count in range");
                }
                return Milliseconds{static_cast<Milliseconds::rep>(number)};
        }

        static Milliseconds read_nonnegative_ms(const Json& value, std::string_view path)
        {
                const auto number = read_unsigned(value, path);
                if (!std::in_range<Milliseconds::rep>(number))
                {
                        throw std::runtime_error(std::string{path} + ": millisecond count is out of range");
                }
                return Milliseconds{static_cast<Milliseconds::rep>(number)};
        }

        static DelayMatrix read_delay_matrix(const Json& network, std::size_t count, const std::string& path)
        {
                const bool has_delay = network.contains("delay_ms");
                if (has_delay == network.contains("latency_matrix_ms"))
                {
                        throw std::runtime_error(path + ": expected exactly one of delay_ms and latency_matrix_ms");
                }
                if (has_delay)
                {
                        const auto delay = read_nonnegative_ms(network.at("delay_ms"), path + ".delay_ms");
                        DelayMatrix matrix(count, std::vector<Milliseconds>(count, delay));
                        for (std::size_t i = 0; i < count; ++i)
                        {
                                matrix[i][i] = Milliseconds{0};
                        }
                        return matrix;
                }

                const auto matrix_path = path + ".latency_matrix_ms";
                const auto& value = network.at("latency_matrix_ms");
                if (!value.is_array() || value.size() != count)
                {
                        throw std::runtime_error(matrix_path + ": expected " + std::to_string(count) + " rows");
                }
                DelayMatrix matrix(count, std::vector<Milliseconds>(count));
                for (std::size_t from = 0; from < count; ++from)
                {
                        const auto row_path = matrix_path + '[' + std::to_string(from) + ']';
                        const auto& row = value[from];
                        if (!row.is_array() || row.size() != count)
                        {
                                throw std::runtime_error(row_path + ": expected " + std::to_string(count) + " columns");
                        }
                        for (std::size_t to = 0; to < count; ++to)
                        {
                                const auto cell_path = row_path + '[' + std::to_string(to) + ']';
                                const auto delay = read_nonnegative_ms(row[to], cell_path);
                                if (from == to && delay != Milliseconds{0})
                                {
                                        throw std::runtime_error(cell_path + ": diagonal delay must be zero");
                                }
                                matrix[from][to] = delay;
                        }
                }
                return matrix;
        }

        static NodeId read_fault_node(const Json& value, int count, const std::string& path)
        {
                const auto node = read_unsigned(value, path);
                if (node >= static_cast<std::uint64_t>(count))
                {
                        throw std::runtime_error(path + ": node index is out of range");
                }
                return static_cast<NodeId>(node);
        }

        static std::vector<Fault> read_faults(const Json& value, int count, std::uint64_t writes, Milliseconds max_time, const std::string& path)
        {
                if (!value.is_array())
                {
                        throw std::runtime_error(path + ": expected an array");
                }
                std::vector<Fault> faults;
                faults.reserve(value.size());
                for (std::size_t i = 0; i < value.size(); ++i)
                {
                        const auto fault_path = path + '[' + std::to_string(i) + ']';
                        const auto& item = value[i];
                        if (!item.is_object())
                        {
                                throw std::runtime_error(fault_path + ": expected an object");
                        }

                        Fault fault;
                        const auto type_path = fault_path + ".type";
                        const auto& type = require_field(item, "type", type_path);
                        if (type == "crash_node")
                        {
                                fault.type = FaultType::crash_node;
                        }
                        else if (type == "crash_leader")
                        {
                                fault.type = FaultType::crash_leader;
                        }
                        else if (type == "partition")
                        {
                                fault.type = FaultType::partition;
                        }
                        else
                        {
                                throw std::runtime_error(type_path + ": expected crash_node, crash_leader or partition");
                        }

                        const bool has_at = item.contains("at_ms");
                        if (has_at == item.contains("after_committed_writes"))
                        {
                                throw std::runtime_error(fault_path + ": expected exactly one of at_ms and after_committed_writes");
                        }
                        if (has_at)
                        {
                                const auto at_path = fault_path + ".at_ms";
                                const auto at = read_nonnegative_ms(item.at("at_ms"), at_path);
                                if (at >= max_time)
                                {
                                        throw std::runtime_error(at_path + ": must be less than max_time_ms");
                                }
                                fault.at = at;
                        }
                        else
                        {
                                const auto trigger_path = fault_path + ".after_committed_writes";
                                const auto trigger = read_unsigned(item.at("after_committed_writes"), trigger_path);
                                if (trigger == 0 || trigger > writes)
                                {
                                        throw std::runtime_error(trigger_path + ": must be between 1 and workload.writes");
                                }
                                fault.after_committed_writes = trigger;
                        }

                        const auto node_path = fault_path + ".node";
                        if (fault.type == FaultType::crash_node)
                        {
                                fault.node = read_fault_node(require_field(item, "node", node_path), count, node_path);
                        }
                        else if (item.contains("node"))
                        {
                                throw std::runtime_error(node_path + ": only applicable to crash_node");
                        }

                        const auto groups_path = fault_path + ".groups";
                        const auto duration_path = fault_path + ".duration_ms";
                        if (fault.type == FaultType::partition)
                        {
                                const auto& groups = require_field(item, "groups", groups_path);
                                if (!groups.is_array() || groups.size() != 2)
                                {
                                        throw std::runtime_error(groups_path + ": expected two groups");
                                }
                                std::vector<bool> seen(static_cast<std::size_t>(count));
                                std::size_t members = 0;
                                for (std::size_t group_index = 0; group_index < groups.size(); ++group_index)
                                {
                                        const auto group_path = groups_path + '[' + std::to_string(group_index) + ']';
                                        const auto& group = groups[group_index];
                                        if (!group.is_array() || group.empty())
                                        {
                                                throw std::runtime_error(group_path + ": expected a non-empty array");
                                        }
                                        auto& nodes = group_index == 0 ? fault.first_group : fault.second_group;
                                        for (std::size_t j = 0; j < group.size(); ++j)
                                        {
                                                const auto member_path = group_path + '[' + std::to_string(j) + ']';
                                                const NodeId node = read_fault_node(group[j], count, member_path);
                                                if (seen[node])
                                                {
                                                        throw std::runtime_error(member_path + ": node appears more than once");
                                                }
                                                seen[node] = true;
                                                nodes.push_back(node);
                                                ++members;
                                        }
                                }
                                if (members != seen.size())
                                {
                                        throw std::runtime_error(groups_path + ": groups must cover all nodes");
                                }
                                const auto duration = read_positive_ms(require_field(item, "duration_ms", duration_path), duration_path);
                                if (fault.at && duration > Milliseconds::max() - *fault.at)
                                {
                                        throw std::runtime_error(duration_path + ": recovery time is out of range");
                                }
                                fault.duration = duration;
                        }
                        else if (item.contains("groups") || item.contains("duration_ms"))
                        {
                                throw std::runtime_error(fault_path + ": groups and duration_ms are only applicable to partition");
                        }
                        faults.push_back(std::move(fault));
                }
                return faults;
        }

        bool onload(Set set) noexcept
        {
                try
                {
                        std::ifstream input{set.path};
                        if (!input)
                        {
                                throw std::runtime_error("cannot open file");
                        }

                        const Json root = Json::parse(input);
                        if (!root.is_object())
                        {
                                throw std::runtime_error("expected a JSON object at the root");
                        }
                        const Json& cluster = require_field(root, "cluster", "cluster");
                        if (!cluster.is_object())
                        {
                                throw std::runtime_error("cluster: expected an object");
                        }

                        const auto parsed_node_count = read_unsigned(require_field(cluster, "nodes", "cluster.nodes"), "cluster.nodes");
                        if (parsed_node_count != 5)
                        {
                                throw std::runtime_error("cluster.nodes: expected 5");
                        }

                        const auto parsed_seed = read_unsigned(require_field(cluster, "seed", "cluster.seed"), "cluster.seed");

                        const Json& range = require_field(cluster, "election_timeout_ms", "cluster.election_timeout_ms");
                        if (!range.is_array() || range.size() != 2)
                        {
                                throw std::runtime_error("cluster.election_timeout_ms: expected [min, max]");
                        }
                        const auto parsed_timeout_min = read_positive_ms(range[0], "cluster.election_timeout_ms[0]");
                        const auto parsed_timeout_max = read_positive_ms(range[1], "cluster.election_timeout_ms[1]");
                        if (parsed_timeout_min >= parsed_timeout_max)
                        {
                                throw std::runtime_error("cluster.election_timeout_ms: min must be less than max");
                        }

                        const auto parsed_heartbeat = read_positive_ms(require_field(cluster, "heartbeat_interval_ms", "cluster.heartbeat_interval_ms"), "cluster.heartbeat_interval_ms");
                        if (parsed_heartbeat >= parsed_timeout_min)
                        {
                                throw std::runtime_error("cluster.heartbeat_interval_ms: must be less than the minimum election timeout");
                        }

                        const auto& networks = require_field(root, "networks", "networks");
                        if (!networks.is_object() || networks.empty())
                        {
                                throw std::runtime_error("networks: expected a non-empty object");
                        }
                        decltype(base_delays) parsed_delays;
                        decltype(network_jitters) parsed_jitters;
                        for (const auto& [name, network] : networks.items())
                        {
                                if (name.empty())
                                {
                                        throw std::runtime_error("networks: network name must not be empty");
                                }
                                const auto path = "networks." + name;
                                if (!network.is_object())
                                {
                                        throw std::runtime_error(path + ": expected an object");
                                }
                                parsed_delays.emplace(name, read_delay_matrix(network, static_cast<std::size_t>(parsed_node_count), path));
                                const auto jitter_path = path + ".jitter_ms";
                                parsed_jitters.emplace(name, read_nonnegative_ms(require_field(network, "jitter_ms", jitter_path), jitter_path));
                        }

                        const auto& scenarios = require_field(root, "scenarios", "scenarios");
                        if (!scenarios.is_object() || scenarios.empty())
                        {
                                throw std::runtime_error("scenarios: expected a non-empty object");
                        }
                        decltype(scenario_names) parsed_scenario_names;
                        decltype(scenario_networks) parsed_scenario_networks;
                        decltype(workload_writes) parsed_writes;
                        decltype(workload_intervals) parsed_intervals;
                        decltype(max_times) parsed_max_times;
                        decltype(scenario_faults) parsed_faults;
                        parsed_scenario_names.reserve(scenarios.size());
                        for (const auto& [name, scenario] : scenarios.items())
                        {
                                if (name.empty())
                                {
                                        throw std::runtime_error("scenarios: scenario name must not be empty");
                                }
                                parsed_scenario_names.push_back(name);
                                const auto path = "scenarios." + name;
                                if (!scenario.is_object())
                                {
                                        throw std::runtime_error(path + ": expected an object");
                                }

                                const auto network_path = path + ".network";
                                const auto& network = require_field(scenario, "network", network_path);
                                if (!network.is_string())
                                {
                                        throw std::runtime_error(network_path + ": expected a network name");
                                }
                                const auto& network_name = network.get_ref<const std::string&>();
                                if (!parsed_delays.contains(network_name))
                                {
                                        throw std::runtime_error(network_path + ": unknown network '" + network_name + "'");
                                }
                                parsed_scenario_networks.emplace(name, network_name);

                                const auto workload_path = path + ".workload";
                                const auto& workload = require_field(scenario, "workload", workload_path);
                                if (!workload.is_object())
                                {
                                        throw std::runtime_error(workload_path + ": expected an object");
                                }
                                const auto writes_path = workload_path + ".writes";
                                const auto writes = read_unsigned(require_field(workload, "writes", writes_path), writes_path);
                                if (writes == 0)
                                {
                                        throw std::runtime_error(writes_path + ": expected a positive write count");
                                }
                                parsed_writes.emplace(name, writes);

                                const auto interval_path = workload_path + ".interval_ms";
                                parsed_intervals.emplace(name, read_positive_ms(require_field(workload, "interval_ms", interval_path), interval_path));

                                // Fault times are validated against this scenario's time limit.
                                const auto max_time_path = path + ".max_time_ms";
                                const auto max_time = read_positive_ms(require_field(scenario, "max_time_ms", max_time_path), max_time_path);
                                parsed_max_times.emplace(name, max_time);

                                const auto faults_path = path + ".faults";
                                parsed_faults.emplace(name, read_faults(require_field(scenario, "faults", faults_path), static_cast<int>(parsed_node_count), writes, max_time, faults_path));
                        }

                        // Publish only after every field has passed validation.
                        node_count = static_cast<int>(parsed_node_count);
                        seed = parsed_seed;
                        election_timeout_min = parsed_timeout_min;
                        election_timeout_max = parsed_timeout_max;
                        heartbeat_interval = parsed_heartbeat;
                        base_delays.swap(parsed_delays);
                        network_jitters.swap(parsed_jitters);
                        scenario_names.swap(parsed_scenario_names);
                        scenario_networks.swap(parsed_scenario_networks);
                        workload_writes.swap(parsed_writes);
                        workload_intervals.swap(parsed_intervals);
                        max_times.swap(parsed_max_times);
                        scenario_faults.swap(parsed_faults);
                        loaded = true;
                        return true;
                }
                catch (const std::exception& error)
                {
                        std::fprintf(stderr, "Config '%s': %s\n", set.path.c_str(), error.what());
                        return false;
                }
        }

        bool unload() noexcept
        {
                loaded = false;
                node_count = {};
                seed = {};
                election_timeout_min = {};
                election_timeout_max = {};
                heartbeat_interval = {};
                base_delays.clear();
                network_jitters.clear();
                scenario_names.clear();
                scenario_networks.clear();
                workload_writes.clear();
                workload_intervals.clear();
                max_times.clear();
                scenario_faults.clear();
                return true;
        }
}
