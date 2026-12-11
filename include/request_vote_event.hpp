#pragma once

#include "node_state.hpp"
#include "scheduler.hpp"
#include "types.hpp"

#include <chrono>
#include <cstdint>
#include <string>
#include <vector>

namespace raftsim::events {
        class RequestVoteRequestEvent;
        class RequestVoteResponseEvent;

        [[nodiscard]] bool send_request_vote(
                scheduler::Scheduler& scheduler,
                std::vector<NodeState>& nodes,
                const std::string& network_name,
                std::chrono::milliseconds election_timeout_min,
                std::chrono::milliseconds election_timeout_max,
                std::uint64_t seed,
                NodeId candidate_id,
                NodeId target_id,
                std::uint64_t term
        );
        [[nodiscard]] bool handle_request_vote(const scheduler::Event& event);
}

class raftsim::events::RequestVoteRequestEvent final : public raftsim::scheduler::Event {
public:
        RequestVoteRequestEvent(
                raftsim::scheduler::SimTime at,
                std::uint64_t term,
                raftsim::NodeId candidate_id,
                raftsim::NodeId target_id,
                std::uint64_t last_log_term,
                std::uint64_t last_log_index,
                raftsim::scheduler::Scheduler& scheduler,
                std::vector<raftsim::NodeState>& nodes,
                const std::string& network_name,
                std::chrono::milliseconds election_timeout_min,
                std::chrono::milliseconds election_timeout_max,
                std::uint64_t seed
        ) noexcept;

        const std::uint64_t term;
        const raftsim::NodeId candidate_id;
        const raftsim::NodeId target_id;
        const std::uint64_t last_log_term;
        const std::uint64_t last_log_index;
};

class raftsim::events::RequestVoteResponseEvent final : public raftsim::scheduler::Event {
public:
        RequestVoteResponseEvent(
                raftsim::scheduler::SimTime at,
                std::uint64_t term,
                raftsim::NodeId candidate_id,
                raftsim::NodeId voter_id,
                bool vote_granted,
                raftsim::scheduler::Scheduler& scheduler,
                std::vector<raftsim::NodeState>& nodes,
                const std::string& network_name,
                std::chrono::milliseconds election_timeout_min,
                std::chrono::milliseconds election_timeout_max,
                std::uint64_t seed
        ) noexcept;

        const std::uint64_t term;
        const raftsim::NodeId candidate_id;
        const raftsim::NodeId voter_id;
        const bool vote_granted;
};
