#pragma once

#include "node_state.hpp"
#include "raft_validator.hpp"
#include "scheduler.hpp"
#include "types.hpp"

#include <chrono>
#include <cstdint>
#include <deque>
#include <optional>
#include <random>
#include <string>
#include <string_view>
#include <vector>

namespace raftsim {
        struct SimulationResult;
        class Simulator;
}

struct raftsim::SimulationResult {
        RaftValidationResult validation;
        std::optional<scheduler::SimTime> reelection_time;
        bool logs_consistent_after_heal{};
};

class raftsim::Simulator {
public:
        [[nodiscard]] bool init(std::string_view scenario_name);
        [[nodiscard]] bool exec(RaftValidationResult& out);
        [[nodiscard]] bool exec(SimulationResult& out);
        void set_event_observer(scheduler::ScheduleObserver* observer) noexcept;
        // Probes are off by default; bias is meaningful only with probes enabled.
        void set_latency_probes(bool enabled, bool bias) noexcept;

private:
        friend struct SimulatorTestAccess;

        class StopEvent;
        class LeaderCrashEvent;
        class NodeCrashEvent;
        struct CommitTriggeredCrash;
        struct DeferredWrite;
        struct Partition;
        struct LeaderCrash;

        [[nodiscard]] bool init_faults();
        [[nodiscard]] bool init_partition(std::size_t index);
        void activate_commit_triggered_partitions();
        [[nodiscard]] bool is_valid_node(NodeId node) const noexcept;
        [[nodiscard]] bool is_partitioned(NodeId from, NodeId to) const noexcept;
        [[nodiscard]] bool is_live(NodeId node) const noexcept;
        [[nodiscard]] bool find_live_leader(NodeId& out) const noexcept;
        [[nodiscard]] bool crash_node(NodeId id);
        [[nodiscard]] bool crash_leader();
        [[nodiscard]] bool check_commit_triggered_crash();
        [[nodiscard]] bool dispatch(const scheduler::Event& event, bool& stop_out);
        [[nodiscard]] bool handle_stop(const scheduler::Event& event) const noexcept;
        [[nodiscard]] bool handle_append_entries_request(const scheduler::Event& event);
        [[nodiscard]] bool handle_heartbeat_timeout(const scheduler::Event& event);
        [[nodiscard]] bool handle_client_write_response(const scheduler::Event& event);
        [[nodiscard]] bool handle_workload_write(const scheduler::Event& event);
        [[nodiscard]] bool retry_deferred_writes(NodeId leader_id, std::uint64_t term);
        [[nodiscard]] bool schedule_probe(scheduler::EventId kind, NodeId from, NodeId to, scheduler::SimTime sent_at);
        [[nodiscard]] bool handle_probe(const scheduler::Event& event);
        void finish_probe_round(NodeId node, scheduler::SimTime sent_at);
        [[nodiscard]] bool probe_rms(NodeId node, NodeId peer, scheduler::SimTime round, double& out) const noexcept;
        [[nodiscard]] bool raw_latency_score(NodeId node, scheduler::SimTime round, double& out) const;
        [[nodiscard]] scheduler::SimTime election_penalty(NodeId node) const;

        struct ProbeSample {
                scheduler::SimTime sent_at;
                scheduler::SimTime received_at;
                double rtt_ms;
        };

        struct LatencyScore {
                std::optional<scheduler::SimTime> last_round;
                double value{};
        };

        bool probes_enabled_{};
        bool latency_bias_{};
        std::mt19937_64 probe_random_;
        std::vector<std::vector<std::deque<ProbeSample>>> probe_samples_;
        std::vector<LatencyScore> latency_scores_;
        bool initial_election_completed_{};

        struct CommitTriggeredCrash {
                std::uint64_t threshold;
                std::optional<NodeId> target;
        };

        struct DeferredWrite {
                std::uint64_t request_id;
                std::string command;
        };

        struct Partition {
                std::optional<scheduler::SimTime> start;
                std::uint64_t after_committed_writes{};
                scheduler::SimTime duration;
                std::vector<bool> second_group;
        };

        struct LeaderCrash {
                scheduler::SimTime at;
                std::uint64_t term;
        };

        std::string scenario_name_;
        std::string network_name_;
        std::uint64_t workload_writes_{};
        std::chrono::milliseconds workload_interval_{};
        std::chrono::milliseconds max_time_{};
        scheduler::Scheduler scheduler_;
        std::chrono::milliseconds election_timeout_min_{};
        std::chrono::milliseconds election_timeout_max_{};
        std::uint64_t seed_{};
        std::vector<NodeState> nodes_;
        std::vector<NodeId> live_nodes_;
        std::vector<CommitTriggeredCrash> commit_triggered_crashes_;
        std::vector<Partition> partitions_;
        std::optional<LeaderCrash> first_leader_crash_;
        NodeId client_node_{};
        std::vector<std::string> expected_commands_;
        std::deque<DeferredWrite> deferred_writes_;
        scheduler::ScheduleObserver* event_observer_{};
        bool initialized_{};
};
