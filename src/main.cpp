#include "config.hpp"
#include "event_log.hpp"
#include "simulator.hpp"

#include <nlohmann/json.hpp>

#include <array>
#include <charconv>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <optional>
#include <sstream>
#include <string>
#include <string_view>

namespace {
        using raftsim::AckMode;
        using Json = nlohmann::json;
        constexpr std::array<std::string_view, 3> baseline_names{
                "normal_writes", "leader_crash", "network_partition"
        };

        struct ScenarioRun {
                std::string_view name;
                std::uint64_t expected_writes{};
                raftsim::SimulationResult result;
        };

        // The simulation's existing event trace is only needed when execution fails.
        class EventTrace {
        public:
                EventTrace() : previous_{std::cerr.rdbuf(buffer_.rdbuf())} {}
                EventTrace(const EventTrace&) = delete;
                EventTrace& operator=(const EventTrace&) = delete;
                ~EventTrace() { std::cerr.rdbuf(previous_); }

                [[nodiscard]] std::string text() const { return buffer_.str(); }

        private:
                std::ostringstream buffer_;
                std::streambuf* previous_;
        };

        void print_help()
        {
                std::cout << "Usage: raftsim [-c <path>] [--scenario <name>] [--event-log <path>]\n"
                             "       raftsim -h | --help\n\n"
                             "Without --scenario, run normal_writes, leader_crash, and\n"
                             "network_partition. The configuration must contain all three.\n"
                             "Print a summary and write result.json in the current directory,\n"
                             "replacing any existing file.\n\n"
                             "Options:\n"
                             "  -c, --config <path>  Read this configuration (default: ./scenarios.json).\n"
                             "  --scenario <name>    Run only this scenario; do not write result.json.\n"
                             "  --event-log <path>   Write the selected run's detailed event log. Requires --scenario.\n"
                             "  --events-per-ms N   Limit each node to N dispatches per simulated ms. Requires --scenario.\n"
                             "  --ack-delay-ms N    Fixed cumulative ACK window for data (requires --scenario).\n"
                             "  --pressure-ack-ms N G3: queue pressure, up to N ms (requires --scenario).\n"
                             "  --quorum-ack-ms N   G4: pressure and quorum progress, up to N ms (requires --scenario).\n"
                             "  --joint-ack-ms N    G4J: score direct and joint progress (requires --scenario).\n"
                             "  --direct-ack-ms N   G4D: omit joint progress from G4J (requires --scenario).\n"
                             "  --cost-ack-ms N     G4C: pressure-dependent contribution threshold (requires --scenario).\n"
                             "  --ranked-ack-ms N   G4R: prioritize missing quorum replies (requires --scenario).\n"
                "  --adaptive-ack-ms N Limit cumulative ACK wait to N ms and half the estimated quorum slack.\n"
                             "  --boost-leader N    At 1000 ms, raise the current Leader node's limit to N. Requires --events-per-ms.\n"
                             "  -h, --help           Show this help without running the simulation.\n\n"
                             "Exit status: 0 if all selected checks pass; 1 on failed checks or errors.\n"
                             "A completed baseline still writes its results when checks fail.\n"
                             "An unobserved reelection is reported as null, not a measured time.\n";
        }

        [[nodiscard]] bool invariants_passed(const raftsim::RaftValidationResult& validation)
        {
                return validation.election_safety_passed && validation.committed_log_consistency_passed &&
                        validation.majority_replication_passed;
        }

        [[nodiscard]] bool passed(const ScenarioRun& run)
        {
                return invariants_passed(run.result.validation) && run.result.validation.expected_writes_passed &&
                        (run.name != "leader_crash" || run.result.reelection_time.has_value()) &&
                        (run.name != "network_partition" || run.result.logs_consistent_after_heal);
        }

        [[nodiscard]] bool run_scenario(ScenarioRun& run, raftsim::EventLog* event_log = nullptr,
                unsigned node_limit = 0, unsigned boosted_limit = 0, unsigned ack_ms = 0, AckMode ack_mode = AckMode::fixed)
        {
                raftsim::Simulator simulator;
                simulator.set_event_observer(event_log);
                if (!simulator.init(run.name))
                {
                        std::cerr << "Failed to initialize scenario: " << run.name << '\n';
                        return false;
                }
                if (ack_ms)
                {
                        simulator.configure_ack_delay(std::chrono::milliseconds{ack_ms}, ack_mode);
                }
                if (node_limit)
                {
                        simulator.limit_node_events(node_limit, boosted_limit);
                }
                std::string trace;
                {
                        const EventTrace capture;
                        if (simulator.exec(run.result))
                        {
                                return true;
                        }
                        trace = capture.text();
                }
                std::cerr << "Simulation failed: " << run.name << '\n' << trace;
                return false;
        }

        void print_summary(const ScenarioRun& run)
        {
                const auto& result = run.result;
                const auto& validation = result.validation;
                std::cout << "  " << run.name << ": " << (passed(run) ? "PASS" : "FAIL") << "  "
                          << validation.committed_entries << '/' << run.expected_writes << " committed";
                if (result.reelection_time)
                {
                        std::cout << "; reelection " << result.reelection_time->count() << " ms";
                }
                else if (run.name == "leader_crash")
                {
                        std::cout << "; reelection not observed";
                }
                if (run.name == "network_partition")
                {
                        std::cout << (result.logs_consistent_after_heal ? "; committed logs consistent after heal" :
                                "; recovery consistency check failed");
                }
                std::cout << '\n';
                if (!validation.election_safety_passed)
                {
                        std::cout << "    Failed: election safety\n";
                }
                if (!validation.committed_log_consistency_passed)
                {
                        std::cout << "    Failed: committed log consistency\n";
                }
                if (!validation.majority_replication_passed)
                {
                        std::cout << "    Failed: majority replication\n";
                }
                if (!validation.expected_writes_passed)
                {
                        std::cout << "    Failed: committed writes do not match the workload\n";
                }
        }

        [[nodiscard]] bool write_result(const std::array<ScenarioRun, baseline_names.size()>& runs)
        {
                auto baseline = Json::object();
                for (const auto& run : runs)
                {
                        const auto& result = run.result;
                        Json entry = {
                                {"committed_entries", result.validation.committed_entries},
                                {"invariants_passed", invariants_passed(result.validation)}
                        };
                        if (run.name == "leader_crash")
                        {
                                entry["reelection_time_ms"] = result.reelection_time ? Json(result.reelection_time->count()) : Json(nullptr);
                        }
                        else if (run.name == "network_partition")
                        {
                                entry["logs_consistent_after_heal"] = result.logs_consistent_after_heal;
                        }
                        baseline[std::string{run.name}] = entry;
                }

                int nodes{};
                std::uint64_t seed{};
                std::chrono::milliseconds min{}, max{};
                if (!raftsim::config::get_node_count(nodes) || !raftsim::config::get_seed(seed) ||
                        !raftsim::config::get_election_timeout_range(min, max))
                {
                        std::cerr << "Failed to read cluster settings for result.json\n";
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
                        std::cerr << "Failed to write result.json in the current directory\n";
                        return false;
                }
                return true;
        }

        int run_selected(std::string_view selected, std::string_view event_log_path, unsigned node_limit, unsigned boosted_limit, unsigned ack_ms, AckMode ack_mode)
        {
                if (!selected.empty())
                {
                        ScenarioRun run{.name = selected, .result = {}};
                        if (!raftsim::config::get_workload_writes(selected, run.expected_writes))
                        {
                                std::cerr << "Unknown scenario: " << selected << '\n';
                                return 1;
                        }
                        std::ofstream log_output;
                        std::optional<raftsim::EventLog> event_log;
                        if (!event_log_path.empty())
                        {
                                std::error_code error;
                                const auto status = std::filesystem::symlink_status(event_log_path, error);
                                if (std::filesystem::exists(status))
                                {
                                        std::cerr << "Event log path already exists: " << event_log_path << '\n';
                                        return 1;
                                }
                                if (error && error != std::errc::no_such_file_or_directory)
                                {
                                        std::cerr << "Failed to inspect event log path: " << event_log_path << ": " << error.message() << '\n';
                                        return 1;
                                }
                                log_output.open(std::string{event_log_path});
                                if (!log_output)
                                {
                                        std::cerr << "Failed to open event log: " << event_log_path << '\n';
                                        return 1;
                                }
                                event_log.emplace(log_output);
                        }
                        const bool completed = run_scenario(run, event_log ? &*event_log : nullptr, node_limit, boosted_limit, ack_ms, ack_mode);
                        if (event_log)
                        {
                                log_output.close();
                                if (!log_output)
                                {
                                        std::cerr << "Failed to write event log: " << event_log_path << '\n';
                                        return 1;
                                }
                                std::cout << "Event log: " << event_log_path << '\n';
                        }
                        if (!completed)
                        {
                                return 1;
                        }
                        std::cout << "Scenario:\n";
                        print_summary(run);
                        return passed(run) ? 0 : 1;
                }

                std::array<ScenarioRun, baseline_names.size()> runs{};
                bool complete = true;
                for (std::size_t i = 0; i < baseline_names.size(); ++i)
                {
                        auto& run = runs[i];
                        run.name = baseline_names[i];
                        if (!raftsim::config::get_workload_writes(run.name, run.expected_writes))
                        {
                                std::cerr << "Missing required baseline scenario: " << run.name << '\n';
                                complete = false;
                        }
                }
                if (!complete)
                {
                        return 1;
                }

                std::size_t passed_count{};
                for (auto& run : runs)
                {
                        if (!run_scenario(run))
                        {
                                return 1;
                        }
                        passed_count += passed(run);
                }
                const bool success = passed_count == runs.size();
                std::cout << "Baseline: " << (success ? "PASS" : "FAIL") << " (" << passed_count << '/' << runs.size() << ")\n";
                for (const auto& run : runs)
                {
                        print_summary(run);
                }
                if (!write_result(runs))
                {
                        return 1;
                }
                std::cout << "Result: result.json\n";
                return success ? 0 : 1;
        }
}

int main(int argc, char* argv[])
{
        std::string_view config_path = "scenarios.json";
        std::string_view selected;
        std::string_view event_log_path;
        unsigned node_limit{}, boosted_limit{}, ack_ms{};
        AckMode ack_mode{AckMode::fixed};
        for (int i = 1; i < argc; ++i)
        {
                const std::string_view arg = argv[i];
                if (arg == "-h" || arg == "--help")
                {
                        print_help();
                        return 0;
                }
                const bool config = arg == "-c" || arg == "--config";
                const bool log = arg == "--event-log";
                const bool ack = arg == "--ack-delay-ms" || arg == "--adaptive-ack-ms" ||
                        arg == "--pressure-ack-ms" || arg == "--quorum-ack-ms" || arg == "--ranked-ack-ms" ||
                        arg == "--cost-ack-ms" || arg == "--joint-ack-ms" || arg == "--direct-ack-ms";
                if (ack && ack_ms)
                {
                        std::cerr << "Specify only one ACK delay mode\n";
                        return 1;
                }
                if (ack)
                {
                        if (arg == "--adaptive-ack-ms") ack_mode = AckMode::rtt;
                        if (arg == "--pressure-ack-ms") ack_mode = AckMode::pressure;
                        if (arg == "--quorum-ack-ms") ack_mode = AckMode::quorum;
                        if (arg == "--ranked-ack-ms") ack_mode = AckMode::ranked;
                        if (arg == "--cost-ack-ms") ack_mode = AckMode::cost;
                        if (arg == "--joint-ack-ms") ack_mode = AckMode::joint;
                        if (arg == "--direct-ack-ms") ack_mode = AckMode::direct;
                }
                if (ack || arg == "--events-per-ms" || arg == "--boost-leader")
                {
                        const std::string_view value = i + 1 < argc ? argv[i + 1] : "";
                        auto& limit = ack ? ack_ms : arg == "--events-per-ms" ? node_limit : boosted_limit;
                        const auto [end, error] = std::from_chars(value.data(), value.data() + value.size(), limit);
                        if (error != std::errc{} || end != value.data() + value.size() || !limit)
                        {
                                std::cerr << arg << " requires a positive integer\n";
                                return 1;
                        }
                        ++i;
                        continue;
                }
                if (!config && !log && arg != "--scenario")
                {
                        std::cerr << "Unknown argument: " << arg << " (see --help)\n";
                        return 1;
                }
                const std::string_view value = i + 1 < argc ? argv[i + 1] : "";
                if (value.empty() || value.starts_with('-'))
                {
                        std::cerr << arg << (config || log ? " requires a file path\n" : " requires a scenario name\n");
                        return 1;
                }
                (config ? config_path : log ? event_log_path : selected) = value;
                ++i;
        }

        if (!event_log_path.empty() && selected.empty())
        {
                std::cerr << "--event-log requires --scenario\n";
                return 1;
        }
        if (ack_ms && selected.empty())
        {
                std::cerr << "ACK delay requires --scenario\n";
                return 1;
        }
        if ((node_limit && selected.empty()) || (boosted_limit && (!node_limit || boosted_limit <= node_limit)))
        {
                std::cerr << "--events-per-ms requires --scenario; --boost-leader must exceed --events-per-ms\n";
                return 1;
        }
        if (!raftsim::config::onload({.path = std::string{config_path}}))
        {
                return 1;
        }
        const auto status = run_selected(selected, event_log_path, node_limit, boosted_limit, ack_ms, ack_mode);
        (void)raftsim::config::unload();
        return status;
}
