#pragma once

#include "node_state.hpp"
#include "scheduler.hpp"
#include "types.hpp"

#include <chrono>
#include <cstdint>
#include <string>
#include <vector>

namespace raftsim::events {
        class AppendEntriesRequestEvent;
        class AppendEntriesResponseEvent;
        class HeartbeatTimeoutEvent;
        class AckTimeoutEvent;

        [[nodiscard]] bool send_heartbeat_timeout(
                scheduler::Scheduler& scheduler,
                std::vector<NodeState>& nodes,
                const std::string& network_name,
                std::chrono::milliseconds election_timeout_min,
                std::chrono::milliseconds election_timeout_max,
                std::uint64_t seed,
                std::chrono::milliseconds heartbeat_interval,
                NodeId leader_id,
                std::uint64_t term
        );
        [[nodiscard]] bool handle_heartbeat_timeout(const scheduler::Event& event);
        [[nodiscard]] bool send_append_entries(
                scheduler::Scheduler& scheduler,
                std::vector<NodeState>& nodes,
                const std::string& network_name,
                std::chrono::milliseconds election_timeout_min,
                std::chrono::milliseconds election_timeout_max,
                std::uint64_t seed,
                NodeId leader_id,
                NodeId follower_id,
                std::uint64_t term,
                std::uint64_t previous_index = 0,
                std::uint64_t previous_term = 0,
                std::vector<NodeState::LogEntry> entries = {},
                std::uint64_t leader_commit = 0
        );
        [[nodiscard]] bool handle_append_entries(const scheduler::Event& event);
}

class raftsim::events::AckTimeoutEvent final : public raftsim::scheduler::Event {
public:
        AckTimeoutEvent(raftsim::scheduler::SimTime deadline, const AppendEntriesRequestEvent& request) noexcept;
        const raftsim::NodeId follower_id;
        const raftsim::NodeId leader_id;
        const std::uint64_t term;
};

class raftsim::events::HeartbeatTimeoutEvent final : public raftsim::scheduler::Event {
public:
        HeartbeatTimeoutEvent(
                raftsim::scheduler::SimTime at,
                raftsim::NodeId leader_id,
                std::uint64_t term,
                std::chrono::milliseconds heartbeat_interval,
                raftsim::scheduler::Scheduler& scheduler,
                std::vector<raftsim::NodeState>& nodes,
                const std::string& network_name,
                std::chrono::milliseconds election_timeout_min,
                std::chrono::milliseconds election_timeout_max,
                std::uint64_t seed
        ) noexcept;

        const raftsim::NodeId leader_id;
        const std::uint64_t term;
        const std::chrono::milliseconds heartbeat_interval;
};

class raftsim::events::AppendEntriesRequestEvent final : public raftsim::scheduler::Event {
public:
        AppendEntriesRequestEvent(
                raftsim::scheduler::SimTime at,
                std::uint64_t term,
                raftsim::NodeId leader_id,
                raftsim::NodeId follower_id,
                raftsim::scheduler::Scheduler& scheduler,
                std::vector<raftsim::NodeState>& nodes,
                const std::string& network_name,
                std::chrono::milliseconds election_timeout_min,
                std::chrono::milliseconds election_timeout_max,
                std::uint64_t seed,
                std::uint64_t previous_index,
                std::uint64_t previous_term,
                std::vector<raftsim::NodeState::LogEntry> entries,
                std::uint64_t leader_commit
        );

        const std::uint64_t term;
        const raftsim::NodeId leader_id;
        const raftsim::NodeId follower_id;
        const std::uint64_t previous_index;
        const std::uint64_t previous_term;
        const std::vector<raftsim::NodeState::LogEntry> entries;
        const std::uint64_t leader_commit;
        std::chrono::milliseconds ack_delay{};
        std::optional<raftsim::NodeState::AckFeedback> feedback;
};

class raftsim::events::AppendEntriesResponseEvent final : public raftsim::scheduler::Event {
public:
        AppendEntriesResponseEvent(
                raftsim::scheduler::SimTime at,
                std::uint64_t term,
                raftsim::NodeId leader_id,
                raftsim::NodeId follower_id,
                bool success,
                std::uint64_t match_index,
                raftsim::scheduler::Scheduler& scheduler,
                std::vector<raftsim::NodeState>& nodes,
                const std::string& network_name,
                std::chrono::milliseconds election_timeout_min,
                std::chrono::milliseconds election_timeout_max,
                std::uint64_t seed
        ) noexcept;

        const std::uint64_t term;
        const raftsim::NodeId leader_id;
        const raftsim::NodeId follower_id;
        const bool success;
        const std::uint64_t match_index;
        std::chrono::milliseconds request_elapsed{};
};
