#pragma once

#include "node_state.hpp"
#include "scheduler.hpp"
#include "types.hpp"

#include <chrono>
#include <cstdint>
#include <deque>
#include <string>
#include <string_view>
#include <vector>

namespace raftsim {
        struct RaftValidationResult;
        class Simulator;
}

class raftsim::Simulator {
public:
        [[nodiscard]] bool init(std::string_view scenario_name);
        [[nodiscard]] bool exec(RaftValidationResult& out);

private:
        friend struct SimulatorTestAccess;

        class StopEvent;
        class LeaderCrashEvent;
        struct DeferredWrite;

        [[nodiscard]] bool init_leader_crashes();
        [[nodiscard]] bool is_live(NodeId node) const noexcept;
        [[nodiscard]] bool find_live_leader(NodeId& out) const noexcept;
        [[nodiscard]] bool crash_leader();
        [[nodiscard]] bool check_commit_triggered_crash();
        [[nodiscard]] bool dispatch(const scheduler::Event& event, bool& stop_out);
        [[nodiscard]] bool handle_stop(const scheduler::Event& event) const noexcept;
        [[nodiscard]] bool handle_append_entries_request(const scheduler::Event& event);
        [[nodiscard]] bool handle_heartbeat_timeout(const scheduler::Event& event);
        [[nodiscard]] bool handle_client_write_response(const scheduler::Event& event);
        [[nodiscard]] bool handle_workload_write(const scheduler::Event& event);
        [[nodiscard]] bool retry_deferred_writes(NodeId leader_id, std::uint64_t term);

        struct DeferredWrite {
                std::uint64_t request_id;
                std::string command;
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
        std::vector<std::uint64_t> commit_triggered_crashes_;
        NodeId client_node_{};
        std::vector<std::string> expected_commands_;
        std::deque<DeferredWrite> deferred_writes_;
        bool initialized_{};
};
