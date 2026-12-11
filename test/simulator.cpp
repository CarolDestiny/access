#include "simulator.hpp"

#include "append_entries_event.hpp"
#include "client_write_event.hpp"
#include "config.hpp"
#include "election_timeout_event.hpp"
#include "raft_validator.hpp"
#include "request_vote_event.hpp"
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

                static void schedule_initial_election(Simulator& simulator, NodeId candidate);
                static void check_retry_responses(Simulator& simulator);
                static void check_crash_delivery(Simulator& simulator);
                static void check_crash_result(const Simulator& simulator);
                static void check_follower_crash(const Simulator& simulator);
                static void check_partition_delivery(Simulator& simulator);
                static void check_partition_recovery(Simulator& simulator);
                static void check_commit_triggered_partition(const Simulator& simulator)
                {
                        if (simulator.partitions_.size() != 1 || !simulator.partitions_.front().start ||
                                *simulator.partitions_.front().start <= std::chrono::milliseconds{80} ||
                                *simulator.partitions_.front().start >= std::chrono::milliseconds{160})
                        {
                                throw std::runtime_error("partition starts on the first commit, not at initialization or the second write");
                        }
                }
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
        "crash": {
            "network": "uniform",
            "workload": { "writes": 4, "interval_ms": 30 },
            "max_time_ms": 1000,
            "faults": [{"type": "crash_leader", "after_committed_writes": 1}]
        },
        "timed_crash": {
            "network": "uniform",
            "workload": { "writes": 4, "interval_ms": 30 },
            "max_time_ms": 1000,
            "faults": [{"type": "crash_leader", "at_ms": 55}]
        },
        "early_crash": {
            "network": "uniform",
            "workload": { "writes": 4, "interval_ms": 30 },
            "max_time_ms": 1000,
            "faults": [{"type": "crash_leader", "at_ms": 0}]
        },
        "timed_node_crash": {
            "network": "uniform",
            "workload": { "writes": 4, "interval_ms": 30 },
            "max_time_ms": 1000,
            "faults": [{"type": "crash_node", "node": 0, "at_ms": 55},
                       {"type": "crash_node", "node": 0, "at_ms": 65}]
        },
        "commit_node_crash": {
            "network": "uniform",
            "workload": { "writes": 4, "interval_ms": 30 },
            "max_time_ms": 1000,
            "faults": [{"type": "crash_node", "node": 1, "after_committed_writes": 1}]
        },
        "partitioned": {
            "network": "uniform",
            "workload": { "writes": 4, "interval_ms": 250 },
            "max_time_ms": 1500,
            "faults": [{"type": "partition", "at_ms": 60, "groups": [[0, 2, 3], [1, 4]], "duration_ms": 600}]
        },
        "partition_after_commit": {
            "network": "uniform",
            "workload": { "writes": 2, "interval_ms": 80 },
            "max_time_ms": 1000,
            "faults": [{"type": "partition", "after_committed_writes": 1, "groups": [[0, 2, 3], [1, 4]], "duration_ms": 100}]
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
                const auto init_with_election = [&simulator](std::string_view scenario)
                {
                        check(simulator.init(scenario), "initialize integration scenario");
                        raftsim::SimulatorTestAccess::schedule_initial_election(simulator, 1);
                };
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
                for (const auto* scenario : {"crash", "timed_crash", "commit_node_crash"})
                {
                        init_with_election(scenario);
                        raftsim::SimulationResult run;
                        check(simulator.exec(run) && run.validation.committed_entries == 4 && run.validation.election_safety_passed &&
                                run.validation.committed_log_consistency_passed && run.validation.majority_replication_passed &&
                                run.validation.expected_writes_passed, "surviving cluster passes all checks after Leader crash");
                        check(run.reelection_time && run.reelection_time->count() > 0 && !run.logs_consistent_after_heal,
                                "measure reelection without reporting partition recovery");
                        raftsim::SimulatorTestAccess::check_crash_result(simulator);
                }
                check(simulator.init("early_crash"), "initialize time trigger before any election");
                raftsim::SimulationResult run;
                check(simulator.exec(run) && run.validation.committed_entries == 4 && run.validation.expected_writes_passed &&
                        !run.reelection_time && !run.logs_consistent_after_heal,
                        "a skipped time trigger does not measure an ordinary election");
                init_with_election("timed_node_crash");
                check(simulator.exec(run) && run.validation.committed_entries == 4 && run.validation.expected_writes_passed &&
                        run.validation.majority_replication_passed && !run.reelection_time,
                        "Follower crash does not require reelection or stop writes");
                raftsim::SimulatorTestAccess::check_follower_crash(simulator);
                check(simulator.init("valid"), "reset before checking delivery to a crashed Leader");
                raftsim::SimulatorTestAccess::check_crash_delivery(simulator);
                check(simulator.init("partitioned"), "initialize timed network partition");
                raftsim::SimulatorTestAccess::check_partition_delivery(simulator);
                init_with_election("partitioned");
                raftsim::SimulatorTestAccess::check_partition_recovery(simulator);
                check(simulator.init("partition_after_commit"), "initialize commit-triggered network partition");
                check(simulator.exec(run) && run.validation.committed_entries == 2 && run.validation.expected_writes_passed &&
                        run.validation.election_safety_passed && run.validation.committed_log_consistency_passed &&
                        run.validation.majority_replication_passed && run.logs_consistent_after_heal && !run.reelection_time,
                        "commit-triggered partition heals and all live committed logs converge");
                raftsim::SimulatorTestAccess::check_commit_triggered_partition(simulator);
                check(raftsim::config::unload(), "unload isolated test configuration");
        }
}

void raftsim::SimulatorTestAccess::schedule_initial_election(Simulator& simulator, NodeId candidate)
{
        // Give the candidate time to collect a majority before any random timeout.
        const auto generation = simulator.nodes_[static_cast<std::size_t>(candidate)].election_timer_generation();
        check(simulator.scheduler_.schedule(std::make_unique<events::ElectionTimeoutEvent>(
                std::chrono::milliseconds{1}, candidate, generation, simulator.scheduler_, simulator.nodes_,
                simulator.network_name_, simulator.election_timeout_min_, simulator.election_timeout_max_, simulator.seed_)),
                "schedule a deterministic first election");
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

void raftsim::SimulatorTestAccess::check_crash_result(const Simulator& simulator)
{
        check(simulator.nodes_.size() == 5 && simulator.live_nodes_.size() == 4,
                "exactly one of the five configured nodes crashed");
        NodeId leader{};
        check(simulator.find_live_leader(leader), "a surviving node became Leader");
        const auto& replacement = simulator.nodes_[static_cast<std::size_t>(leader)];
        check(replacement.commit_index() == 4, "the new Leader commits the remaining writes");
        for (NodeId id = 0; id < 5; ++id)
        {
                if (!simulator.is_live(id))
                {
                        const auto& crashed = simulator.nodes_[static_cast<std::size_t>(id)];
                        check(crashed.role() == NodeRole::leader && crashed.commit_index() == 1 &&
                                replacement.current_term() > crashed.current_term(),
                                "the old Leader remains frozen at the crash threshold and is replaced in a higher term");
                }
        }
}

void raftsim::SimulatorTestAccess::check_follower_crash(const Simulator& simulator)
{
        check(simulator.live_nodes_.size() == 4 && !simulator.is_live(0) && simulator.client_node_ == 1,
                "only the configured Follower stays down and the client moves to a live node");
        check(simulator.nodes_[0].role() == NodeRole::follower && simulator.nodes_[0].commit_index() == 1 &&
                simulator.nodes_[0].log().size() == 1, "the crashed Follower no longer processes replication");
        NodeId leader{};
        check(simulator.find_live_leader(leader) && leader == 1 && simulator.nodes_[1].current_term() == 1,
                "crashing a Follower does not replace the Leader or advance its term");
}

void raftsim::SimulatorTestAccess::check_crash_delivery(Simulator& simulator)
{
        using namespace events;
        auto& scheduler = simulator.scheduler_;
        auto& nodes = simulator.nodes_;
        const auto& network = simulator.network_name_;
        const auto min = simulator.election_timeout_min_;
        const auto max = simulator.election_timeout_max_;
        const auto seed = simulator.seed_;
        scheduler = scheduler::Scheduler{};
        nodes[0].set_current_term(2);
        nodes[0].set_role(NodeRole::leader);
        check(simulator.crash_leader() && !simulator.is_live(0) && simulator.client_node_ == 1,
                "crashing the colocated Leader moves the client to a surviving node");

        const auto dispatch = [&simulator](const scheduler::Event& event)
        {
                bool stop = true;
                return simulator.dispatch(event, stop) && !stop;
        };
        const HeartbeatTimeoutEvent heartbeat{scheduler.now(), 0, 2, simulator.workload_interval_, scheduler, nodes, network, min, max, seed};
        const ClientWriteEvent undelivered{scheduler.now(), 0, 8, "retry", scheduler, nodes, network, min, max, seed, 1};
        check(dispatch(heartbeat) && dispatch(undelivered), "skip the dead Leader's timer and prevent delivery of writes");
        scheduler::EventPtr event;
        check(!scheduler.pop_next(event) && nodes[0].log().empty() && simulator.deferred_writes_.size() == 1,
                "the dead Leader schedules nothing; the undelivered write goes back to the FIFO");

        check(send_append_entries(scheduler, nodes, network, min, max, seed, 0, 1, 2, 0, 0, {}, 0),
                "queue an AppendEntries representing a message already sent before the crash");
        check(scheduler.pop_next(event) && dispatch(*event) && nodes[1].leader_hint() == 0,
                "deliver messages to a surviving node even when the sender is dead");
        check(simulator.deferred_writes_.size() == 1, "a dead Leader's delayed heartbeat cannot release the FIFO");
        check(scheduler.pop_next(event) && event->id == scheduler::EventId::append_entries_response && dispatch(*event),
                "drop the response addressed to the dead Leader");
}

void raftsim::SimulatorTestAccess::check_partition_delivery(Simulator& simulator)
{
        using namespace std::chrono_literals;
        using namespace events;
        auto& scheduler = simulator.scheduler_;
        auto& nodes = simulator.nodes_;
        const auto& network = simulator.network_name_;
        const auto min = simulator.election_timeout_min_;
        const auto max = simulator.election_timeout_max_;
        const auto seed = simulator.seed_;
        scheduler = scheduler::Scheduler{};
        const auto advance_to = [&scheduler](scheduler::SimTime time)
        {
                scheduler::EventPtr tick;
                check(scheduler.schedule(std::make_unique<scheduler::Event>(scheduler::EventId::stop, time)) &&
                        scheduler.pop_next(tick) && scheduler.now() == time, "advance to a partition boundary");
        };
        const auto dispatch = [&simulator](const scheduler::Event& event)
        {
                bool stop = true;
                check(simulator.dispatch(event, stop) && !stop, "dispatch partition test event");
        };
        const auto vote = [&](NodeId from, NodeId to, std::uint64_t term)
        {
                dispatch(RequestVoteRequestEvent{scheduler.now(), term, from, to, 0, 0, scheduler, nodes, network, min, max, seed});
        };
        const auto clear_pending = [&scheduler]
        {
                // Reset the queue before testing the next timestamp in isolation.
                scheduler = scheduler::Scheduler{};
        };

        advance_to(59ms);
        vote(1, 0, 1);
        check(nodes[0].current_term() == 1, "cross-group delivery works before the start");
        clear_pending();
        advance_to(60ms);
        vote(1, 0, 2);
        vote(0, 1, 2);
        dispatch(RequestVoteResponseEvent{scheduler.now(), 3, 0, 1, true, scheduler, nodes, network, min, max, seed});
        dispatch(AppendEntriesResponseEvent{scheduler.now(), 3, 0, 1, true, 0, scheduler, nodes, network, min, max, seed});
        check(nodes[0].current_term() == 1 && nodes[1].current_term() == 0,
                "the start instant drops requests in both directions and cross-group responses");
        const ClientWriteEvent cross_group{scheduler.now(), 1, 8, "retry", scheduler, nodes, network, min, max, seed};
        dispatch(cross_group);
        dispatch(ClientWriteResponseEvent{scheduler.now(), cross_group, 1, 0, 9, ClientWriteFailure::leader_unknown, "lost reply"});
        check(simulator.deferred_writes_.size() == 1 && simulator.deferred_writes_.front().request_id == 8,
                "retry an undelivered write but not a lost response");
        vote(2, 0, 2);
        check(nodes[0].current_term() == 2, "same-group messages still arrive");
        clear_pending();
        advance_to(659ms);
        vote(1, 0, 3);
        check(nodes[0].current_term() == 2, "the link remains blocked just before recovery");
        advance_to(660ms);
        vote(1, 0, 3);
        check(nodes[0].current_term() == 3, "delivery resumes at the exact recovery instant");
}

void raftsim::SimulatorTestAccess::check_partition_recovery(Simulator& simulator)
{
        using namespace std::chrono_literals;
        auto& scheduler = simulator.scheduler_;
        auto& nodes = simulator.nodes_;
        RaftValidator validator;
        bool saw_old_leader = false;
        bool checked_recovery_boundary = false;
        bool stop = false;
        scheduler::EventPtr event;
        while (scheduler.pop_next(event))
        {
                if (scheduler.now() >= 60ms && !saw_old_leader)
                {
                        saw_old_leader = true;
                        check(nodes[1].role() == NodeRole::leader && nodes[1].commit_index() == 0,
                                "the original Leader is in the two-node group at partition start");
                        const events::ClientWriteEvent local{scheduler.now(), 1, 99, "minority-only", scheduler, nodes,
                                simulator.network_name_, simulator.election_timeout_min_, simulator.election_timeout_max_, simulator.seed_, 1};
                        check(simulator.dispatch(local, stop) && nodes[1].log().size() == 1,
                                "the isolated Leader can append a local write");
                }
                if (scheduler.now() >= 660ms && !checked_recovery_boundary)
                {
                        checked_recovery_boundary = true;
                        check(nodes[1].commit_index() == 0, "minority Leader did not commit its local write");
                        bool majority_progress = false;
                        for (const auto id : {0, 2, 3})
                        {
                                majority_progress |= nodes[id].role() == NodeRole::leader &&
                                        nodes[id].current_term() > nodes[1].current_term() && nodes[id].commit_index() >= 2;
                        }
                        check(majority_progress, "majority group elects and commits during the partition");
                }
                check(simulator.dispatch(*event, stop) && validator.observe(nodes), "run and observe the partition scenario");
                if (stop)
                {
                        break;
                }
        }
        RaftValidationResult result;
        check(stop && saw_old_leader && checked_recovery_boundary &&
                validator.validate(nodes, simulator.live_nodes_, simulator.expected_commands_, result) &&
                result.committed_entries == 4 && result.election_safety_passed && result.committed_log_consistency_passed &&
                result.majority_replication_passed && result.expected_writes_passed, "partition scenario passes independent validation");
        for (const auto& node : nodes)
        {
                check(node.commit_index() == 4 && node.log().size() == 4, "every node catches up after recovery");
                for (std::size_t index = 0; index < node.log().size(); ++index)
                {
                        check(node.log()[index].command == simulator.expected_commands_[index],
                                "the isolated uncommitted entry is overwritten and the final logs match");
                }
        }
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
