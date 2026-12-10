#include "config.hpp"

#include <algorithm>
#include <array>
#include <exception>
#include <filesystem>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <random>
#include <sstream>
#include <stdexcept>
#include <system_error>

namespace {
        namespace config = raftsim::config;
        namespace fs = std::filesystem;
        using Ms = std::chrono::milliseconds;

        constexpr std::string_view valid_json = R"json({
    "cluster": {
        "nodes": 5,
        "seed": 19,
        "election_timeout_ms": [160, 310],
        "heartbeat_interval_ms": 45
    },
    "networks": {
        "uniform": { "delay_ms": 7, "jitter_ms": 0 },
        "asymmetric": {
            "latency_matrix_ms": [
                [0,  5,  5, 120, 120],
                [5,  0,  5, 120, 120],
                [5,  5,  0, 120, 120],
                [80, 80, 80,  0,   3],
                [80, 80, 80,  3,   0]
            ],
            "jitter_ms": 4
        }
    },
    "scenarios": {
        "with_faults": {
            "network": "asymmetric",
            "workload": { "writes": 23, "interval_ms": 11 },
            "max_time_ms": 9000,
            "faults": [
                { "type": "crash_node", "at_ms": 0, "node": 4 },
                { "type": "crash_leader", "after_committed_writes": 6 },
                { "type": "partition", "at_ms": 550, "groups": [[0, 1, 2], [3, 4]], "duration_ms": 800 }
            ]
        },
        "normal": {
            "network": "uniform",
            "workload": { "writes": 12, "interval_ms": 15 },
            "max_time_ms": 8000,
            "faults": []
        }
    }
})json";

        void check(bool passed, const char* message)
        {
                if (!passed)
                {
                        throw std::runtime_error(message);
                }
        }

        class TempDirectory {
        public:
                TempDirectory()
                {
                        const auto root = fs::temp_directory_path();
                        std::random_device random;
                        std::uniform_int_distribution<std::uint32_t> word;
                        for (int attempt = 0; attempt < 16; ++attempt)
                        {
                                std::ostringstream name;
                                name << "raftsim-config-test-" << std::hex << std::setfill('0');
                                for (int i = 0; i < 4; ++i)
                                {
                                        name << std::setw(8) << word(random);
                                }
                                auto candidate = root / name.str();
                                if (fs::create_directory(candidate))
                                {
                                        path_.swap(candidate);
                                        return;
                                }
                        }
                        throw std::runtime_error("could not create a unique temporary directory");
                }

                TempDirectory(const TempDirectory&) = delete;
                TempDirectory& operator=(const TempDirectory&) = delete;

                ~TempDirectory()
                {
                        std::error_code error;
                        fs::remove_all(path_, error);
                }

                std::string write_json(const char* name, std::string_view json) const
                {
                        const auto file = path_ / name;
                        std::ofstream output{file, std::ios::binary};
                        output.exceptions(std::ios::failbit | std::ios::badbit);
                        output << json;
                        output.close();
                        return file.string();
                }

        private:
                fs::path path_;
        };

        void check_cluster()
        {
                int nodes{};
                std::uint64_t seed{};
                Ms min{}, max{}, heartbeat{};
                check(config::get_node_count(nodes) && nodes == 5, "node count");
                check(config::get_seed(seed) && seed == 19, "random seed");
                check(config::get_election_timeout_range(min, max) && min == Ms{160} && max == Ms{310}, "election timeout range");
                check(config::get_heartbeat_interval(heartbeat) && heartbeat == Ms{45}, "heartbeat interval");
        }

        void check_networks()
        {
                Ms delay{}, jitter{};
                for (raftsim::NodeId from = 0; from < 5; ++from)
                {
                        for (raftsim::NodeId to = 0; to < 5; ++to)
                        {
                                check(config::base_delay("uniform", from, to, delay) && delay == Ms{from == to ? 0 : 7}, "uniform matrix expansion");
                        }
                }
                check(config::base_delay("asymmetric", 0, 3, delay) && delay == Ms{120}, "forward delay");
                check(config::base_delay("asymmetric", 3, 0, delay) && delay == Ms{80}, "reverse delay");
                check(config::get_jitter("uniform", jitter) && jitter == Ms{0}, "zero jitter");
                check(config::get_jitter("asymmetric", jitter) && jitter == Ms{4}, "asymmetric network jitter");
        }

        void check_scenarios()
        {
                std::size_t count{};
                std::string_view name, network;
                std::uint64_t writes{};
                Ms interval{}, max_time{};
                check(config::get_scenario_count(count) && count == 2, "scenario count");
                check(config::get_scenario_name(0, name) && name == "normal", "first scenario by name");
                check(config::get_scenario_network(name, network) && network == "uniform", "normal scenario network");
                check(config::get_scenario_name(1, name) && name == "with_faults", "second scenario by name");
                check(config::get_scenario_network(name, network) && network == "asymmetric", "fault scenario network");
                check(config::get_workload_writes(name, writes) && writes == 23, "workload write count");
                check(config::get_workload_interval(name, interval) && interval == Ms{11}, "workload interval");
                check(config::get_max_time(name, max_time) && max_time == Ms{9000}, "scenario time limit");
        }

        void check_faults()
        {
                using config::FaultType;
                constexpr std::string_view scenario{"with_faults"};
                constexpr std::array<raftsim::NodeId, 3> first_expected{0, 1, 2};
                constexpr std::array<raftsim::NodeId, 2> second_expected{3, 4};
                std::size_t count{};
                FaultType type{};
                Ms at{999}, duration{};
                std::uint64_t committed{};
                raftsim::NodeId node{};
                std::span<const raftsim::NodeId> first, second;

                check(config::get_fault_count("normal", count) && count == 0, "empty fault list");
                check(config::get_fault_count(scenario, count) && count == 3, "fault count");
                check(config::get_fault_type(scenario, 0, type) && type == FaultType::crash_node, "first fault type");
                check(config::get_fault_at(scenario, 0, at) && at == Ms{0}, "crash at zero milliseconds");
                check(config::get_fault_node(scenario, 0, node) && node == 4, "crash target node");
                check(config::get_fault_type(scenario, 1, type) && type == FaultType::crash_leader, "second fault type");
                check(config::get_fault_after_committed_writes(scenario, 1, committed) && committed == 6, "commit-count trigger");
                check(!config::get_fault_at(scenario, 1, at) && at == Ms{0}, "unused time trigger leaves output unchanged");
                check(config::get_fault_type(scenario, 2, type) && type == FaultType::partition, "third fault type");
                check(config::get_fault_at(scenario, 2, at) && at == Ms{550}, "partition start");
                check(config::get_fault_groups(scenario, 2, first, second) && std::ranges::equal(first, first_expected) && std::ranges::equal(second, second_expected), "partition groups");
                check(config::get_fault_duration(scenario, 2, duration) && duration == Ms{800}, "partition duration");
        }
}

int main()
{
        try
        {
                const TempDirectory temp;
                const auto file = temp.write_json("valid.json", valid_json);
                check(config::onload({.path = file}), "load test configuration");
                check_cluster();
                check_networks();
                check_scenarios();
                check_faults();

                const auto invalid = temp.write_json("invalid-reload.json", "{");
                check(!config::onload({.path = invalid}), "reject invalid reload");
                check_cluster();
                check_faults();

                check(config::unload(), "unload configuration");
                int nodes{-1};
                check(!config::get_node_count(nodes) && nodes == -1, "unloaded query leaves output unchanged");
                return 0;
        }
        catch (const std::exception& error)
        {
                std::cerr << "Config test failed: " << error.what() << '\n';
                return 1;
        }
}
