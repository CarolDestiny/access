#include "simulator.hpp"

#include "append_entries_event.hpp"
#include "client_write_event.hpp"
#include "config.hpp"
#include "raft_validator.hpp"
#include "workload_write_event.hpp"

#include <filesystem>
#include <fstream>
#include <iostream>
#include <random>
#include <sstream>
#include <stdexcept>
#include <string>
#include <system_error>

namespace raftsim {
        struct SimulatorTestAccess {
                static const auto& nodes(const Simulator& simulator)
                {
                        return simulator.nodes_;
                }

                static void check_retry_responses(Simulator& simulator);
        };
}

namespace {
        namespace fs = std::filesystem;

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
                        for (int attempt = 0; attempt < 16; ++attempt)
                        {
                                std::ostringstream name;
                                name << "raftsim-simulator-test-" << std::hex << random() << random();
                                auto candidate = root / name.str();
                                if (fs::create_directory(candidate))
                                {
                                        path_ = std::move(candidate);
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

                std::string write_config() const
                {
                        const auto file = path_ / "scenario.json";
                        std::ofstream output{file, std::ios::binary};
                        output.exceptions(std::ios::failbit | std::ios::badbit);
                        output << R"json({
    "cluster": {
        "nodes": 5,
        "seed": 17,
        "election_timeout_ms": [10, 11],
        "heartbeat_interval_ms": 5
    },
    "networks": {
        "uniform": { "delay_ms": 1, "jitter_ms": 0 }
    },
    "scenarios": {
        "valid": {
            "network": "uniform",
            "workload": { "writes": 2, "interval_ms": 10 },
            "max_time_ms": 1000,
            "faults": []
        },
        "short": {
            "network": "uniform",
            "workload": { "writes": 2, "interval_ms": 10 },
            "max_time_ms": 1,
            "faults": []
        }
    }
})json";
                        output.close();
                        return file.string();
                }

        private:
                fs::path path_;
        };

        void check_simulator_lifecycle()
        {
                raftsim::Simulator simulator;
                raftsim::RaftValidationResult result{.committed_entries = 99};
                check(!simulator.exec(result) && result.committed_entries == 99, "exec before init fails without changing the result");
                check(!simulator.init("missing"), "unknown scenario fails initialization");

                const TempDirectory temp;
                check(raftsim::config::onload({.path = temp.write_config()}), "load isolated test configuration");
                check(simulator.init("valid"), "initialize valid scenario");
                std::ostringstream output;
                auto* original_output = std::cerr.rdbuf(output.rdbuf());
                const bool first_run_completed = simulator.exec(result);
                std::cerr.rdbuf(original_output);
                check(first_run_completed, "exec processes stop event and completes");
                check(result.committed_entries == 2 && result.election_safety_passed &&
                        result.committed_log_consistency_passed && result.majority_replication_passed &&
                        result.expected_writes_passed, "normal run passes all validator checks");
                check(output.str().find("started election for term ") != std::string::npos, "election timeout reaches candidate state");
                check(output.str().find("became leader for term ") != std::string::npos, "candidate receives majority and becomes leader");
                bool found_leader = false;
                for (const auto& node : raftsim::SimulatorTestAccess::nodes(simulator))
                {
                        if (node.role() == raftsim::NodeRole::leader)
                        {
                                found_leader = true;
                                check(node.commit_index() == 2 && node.log().size() == 2 &&
                                        node.log()[0].command == "write-0" && node.log()[1].command == "write-1",
                                        "the pre-election write and the following write commit in FIFO order");
                        }
                }
                check(found_leader, "a Leader remains at the end of the scenario");

                check(simulator.init("valid"), "simulator can be reinitialized for another run");
                raftsim::SimulatorTestAccess::check_retry_responses(simulator);
                check(simulator.init("valid"), "reset the scenario after checking retry responses");
                check(simulator.exec(result) && result.committed_entries == 2 && result.expected_writes_passed,
                        "reinitialized simulator validates from fresh state");
                check(simulator.init("short"), "initialize a scenario that stops before any write");
                check(simulator.exec(result), "a failed validation check does not fail the simulation");
                check(result.committed_entries == 0 && result.election_safety_passed &&
                        result.committed_log_consistency_passed && result.majority_replication_passed &&
                        !result.expected_writes_passed, "report missing writes without retaining prior commits");
                check(raftsim::config::unload(), "unload isolated test configuration");
        }
}

void raftsim::SimulatorTestAccess::check_retry_responses(Simulator& simulator)
{
        using events::ClientWriteEvent;
        using events::ClientWriteFailure;
        using events::ClientWriteResponseEvent;
        using events::HeartbeatTimeoutEvent;
        using events::WorkloadTarget;
        using events::WorkloadWriteEvent;
        using scheduler::EventId;

        auto& scheduler = simulator.scheduler_;
        auto& nodes = simulator.nodes_;
        const auto& network = simulator.network_name_;
        const auto min = simulator.election_timeout_min_;
        const auto max = simulator.election_timeout_max_;
        const auto seed = simulator.seed_;
        scheduler = scheduler::Scheduler{};
        const auto dispatch = [&simulator](const scheduler::Event& event)
        {
                bool stop = true;
                return simulator.dispatch(event, stop) && !stop;
        };
        const scheduler::Event malformed_stop{EventId::stop, scheduler.now()};
        bool stop = true;
        check(!simulator.dispatch(malformed_stop, stop) && !stop, "malformed stop reports failure without requesting termination");
        check(!nodes[0].pop_pending_client_write(), "popping an empty pending queue reports failure");

        const ClientWriteEvent write{scheduler.now(), 0, 8, "first", scheduler, nodes, network, min, max, seed};
        check(dispatch(write), "dispatch a write with no known Leader");
        scheduler::EventPtr event;
        check(scheduler.pop_next(event) && event->id == EventId::client_write_response &&
                dispatch(*event), "dispatch the retryable response");

        nodes[0].set_current_term(2);
        nodes[0].set_role(NodeRole::leader);
        const ClientWriteResponseEvent stale{scheduler.now(), write, 1, 0, 9, ClientWriteFailure::stale_redirect, "second"};
        const ClientWriteResponseEvent lost{scheduler.now(), write, 1, 0, 10, ClientWriteFailure::leadership_lost};
        check(dispatch(stale) && dispatch(lost), "receive stale redirect and leadership loss responses");
        const WorkloadWriteEvent next{scheduler.now(), 11, "third", WorkloadTarget::current_leader, scheduler, nodes, network, min, max, seed};
        check(dispatch(next) && nodes[0].log().empty(), "fresh workload joins the tail while the queue is nonempty");

        const HeartbeatTimeoutEvent old_heartbeat{scheduler.now(), 0, 1, simulator.workload_interval_, scheduler, nodes, network, min, max, seed};
        check(dispatch(old_heartbeat) && !scheduler.pop_next(event), "stale heartbeat does not release the queue");
        const HeartbeatTimeoutEvent heartbeat{scheduler.now(), 0, 2, simulator.workload_interval_, scheduler, nodes, network, min, max, seed};
        check(dispatch(heartbeat), "colocated Leader heartbeat releases the queue");
        for (const auto request_id : {8, 9, 11})
        {
                check(scheduler.pop_next(event) && event->id == EventId::client_write, "pop rescheduled client write");
                const auto& retry = static_cast<const ClientWriteEvent&>(*event);
                check(retry.request_id == static_cast<std::uint64_t>(request_id) && retry.target_id == 0, "retries keep request identity and FIFO order");
                check(dispatch(retry), "deliver rescheduled client write");
        }
        check(nodes[0].log().size() == 3 && nodes[0].log()[0].command == "first" &&
                nodes[0].log()[1].command == "second" && nodes[0].log()[2].command == "third", "the FIFO preserves commands and omits leadership_lost");
}

int main()
{
        try
        {
                check_simulator_lifecycle();
                return 0;
        }
        catch (const std::exception& error)
        {
                std::cerr << "Simulator test failed: " << error.what() << '\n';
                return 1;
        }
}
