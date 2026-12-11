#include "config.hpp"
#include "raft_validator.hpp"
#include "simulator.hpp"

#include <nlohmann/json.hpp>

#include <chrono>
#include <fstream>
#include <iostream>
#include <string>
#include <string_view>

namespace {
        using Json = nlohmann::json;

        bool add_baseline_result(std::string_view name, const raftsim::SimulationResult& result, Json& baseline)
        {
                if (name != "normal_writes" && name != "leader_crash" && name != "network_partition")
                {
                        return true;
                }
                const auto& validation = result.validation;
                Json entry = {
                        {"committed_entries", validation.committed_entries},
                        {"invariants_passed", validation.election_safety_passed &&
                                validation.committed_log_consistency_passed && validation.majority_replication_passed}
                };
                if (name == "leader_crash")
                {
                        if (!result.reelection_time)
                        {
                                std::cerr << "leader_crash: no measured reelection time\n";
                                return false;
                        }
                        entry["reelection_time_ms"] = result.reelection_time->count();
                }
                else if (name == "network_partition")
                {
                        entry["logs_consistent_after_heal"] = result.logs_consistent_after_heal;
                }
                baseline[std::string{name}] = entry;
                return true;
        }

        bool write_result(const Json& baseline)
        {
                for (const auto* name : {"normal_writes", "leader_crash", "network_partition"})
                {
                        if (!baseline.contains(name))
                        {
                                std::cerr << "Missing required baseline scenario: " << name << '\n';
                                return false;
                        }
                }
                int nodes{};
                std::uint64_t seed{};
                std::chrono::milliseconds min{}, max{};
                if (!raftsim::config::get_node_count(nodes) || !raftsim::config::get_seed(seed) ||
                        !raftsim::config::get_election_timeout_range(min, max))
                {
                        return false;
                }
                const Json result = {
                        {"cluster", {
                                {"nodes", nodes},
                                {"seed", seed},
                                {"election_timeout_ms", Json::array({min.count(), max.count()})}
                        }},
                        {"baseline", baseline},
                        {"exploration", {
                                {"problem_identified", ""},
                                {"proposed_mechanism", ""},
                                {"metrics_compared", {{"standard_raft", Json::object()}, {"improved_raft", Json::object()}}},
                                {"conclusion", ""}
                        }}
                };
                std::ofstream output{"result.json", std::ios::binary};
                if (output)
                {
                        output << result.dump(4) << '\n';
                        output.close();
                }
                if (!output)
                {
                        std::cerr << "Failed to write result.json\n";
                        return false;
                }
                return true;
        }
}

int main(int argc, char* argv[])
{
        std::string_view config_path = "scenarios.json";

        for (int i = 1; i < argc; i++)
        {
                const std::string_view arg = argv[i];

                if (arg == "-h" || arg == "--help")
                {
                        std::cout << "Usage: raftsim [-c <path>]\n"
                                     "       raftsim -h | --help\n\n"
                                     "Run a five-node Raft simulation for each scenario in a JSON configuration.\n\n"
                                     "Options:\n"
                                     "  -c, --config <path>  Read configuration from <path> (default: scenarios.json).\n"
                                     "  -h, --help           Show this help and exit without running scenarios.\n\n"
                                     "Both default and custom configurations must include normal_writes,\n"
                                     "leader_crash, and network_partition. If any is missing, the command\n"
                                     "exits with an error without writing result.json.\n\n"
                                     "Results: Prints per-scenario validation and writes result.json in the\n"
                                     "working directory, replacing any existing file.\n";
                        return 0;
                }

                if (arg == "-c" || arg == "--config")
                {
                        if (i + 1 >= argc)
                        {
                                std::cerr << arg << " requires a file path\n";
                                return 1;
                        }
                        const std::string_view path = argv[i + 1];
                        if (path.empty() || path.starts_with('-'))
                        {
                                std::cerr << arg << " requires a file path\n";
                                return 1;
                        }

                        config_path = path;
                        ++i;
                        continue;
                }

                std::cerr << "Unknown argument: " << arg << '\n';
                return 1;
        }

        if (!raftsim::config::onload({.path = std::string{config_path}}))
        {
                return 1;
        }

        std::cout << "Config: " << config_path << '\n';

        std::size_t scenario_count{};
        if (!raftsim::config::get_scenario_count(scenario_count))
        {
                return 1;
        }

        auto baseline = Json::object();
        for (std::size_t i = 0; i < scenario_count; ++i)
        {
                std::string_view scenario_name;
                if (!raftsim::config::get_scenario_name(i, scenario_name))
                {
                        return 1;
                }

                raftsim::Simulator simulator;
                if (!simulator.init(scenario_name))
                {
                        std::cerr << "Failed to initialize scenario: " << scenario_name << '\n';
                        return 1;
                }

                std::cout << "Running scenario: " << scenario_name << '\n';
                raftsim::SimulationResult result;
                if (!simulator.exec(result))
                {
                        std::cerr << "Scenario failed: " << scenario_name << '\n';
                        return 1;
                }

                if (!add_baseline_result(scenario_name, result, baseline))
                {
                        return 1;
                }
                const auto& validation = result.validation;
                std::cout << "Validation: " << scenario_name
                          << " committed_entries=" << validation.committed_entries
                          << " election_safety=" << (validation.election_safety_passed ? "passed" : "failed")
                          << " committed_log_consistency=" << (validation.committed_log_consistency_passed ? "passed" : "failed")
                          << " majority_replication=" << (validation.majority_replication_passed ? "passed" : "failed")
                          << " expected_writes=" << (validation.expected_writes_passed ? "passed" : "failed") << '\n';
        }

        const bool written = write_result(baseline);
        (void)raftsim::config::unload();
        return written ? 0 : 1;
}
