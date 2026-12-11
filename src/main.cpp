#include "config.hpp"
#include "raft_validator.hpp"
#include "simulator.hpp"

#include <iostream>
#include <string>
#include <string_view>

int main(int argc, char* argv[])
{
        std::string_view config_path = "scenarios.json";

        for (int i = 1; i < argc; i++)
        {
                const std::string_view arg = argv[i];

                if (arg == "-h" || arg == "--help")
                {
                        std::cout << "Usage: raftsim [-c <config.json>]\n";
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
                raftsim::RaftValidationResult validation;
                if (!simulator.exec(validation))
                {
                        std::cerr << "Scenario failed: " << scenario_name << '\n';
                        return 1;
                }

                std::cout << "Validation: " << scenario_name
                          << " committed_entries=" << validation.committed_entries
                          << " election_safety=" << (validation.election_safety_passed ? "passed" : "failed")
                          << " committed_log_consistency=" << (validation.committed_log_consistency_passed ? "passed" : "failed")
                          << " majority_replication=" << (validation.majority_replication_passed ? "passed" : "failed")
                          << " expected_writes=" << (validation.expected_writes_passed ? "passed" : "failed") << '\n';
        }

        (void)raftsim::config::unload();
        return 0;
}
