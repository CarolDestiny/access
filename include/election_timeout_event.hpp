#pragma once

#include "node_state.hpp"
#include "scheduler.hpp"
#include "types.hpp"

#include <chrono>
#include <cstdint>
#include <string>
#include <vector>

namespace raftsim::events {
        class ElectionTimeoutEvent;

        [[nodiscard]] bool send_election_timeout(
                scheduler::Scheduler& scheduler,
                std::vector<NodeState>& nodes,
                const std::string& network_name,
                std::chrono::milliseconds election_timeout_min,
                std::chrono::milliseconds election_timeout_max,
                std::uint64_t seed,
                NodeId node,
                std::uint64_t generation
        );
        [[nodiscard]] bool handle_election_timeout(const scheduler::Event& event);
}

class raftsim::events::ElectionTimeoutEvent final : public raftsim::scheduler::Event {
public:
        ElectionTimeoutEvent(
                raftsim::scheduler::SimTime at,
                raftsim::NodeId node,
                std::uint64_t generation,
                raftsim::scheduler::Scheduler& scheduler,
                std::vector<raftsim::NodeState>& nodes,
                const std::string& network_name,
                std::chrono::milliseconds election_timeout_min,
                std::chrono::milliseconds election_timeout_max,
                std::uint64_t seed
        ) noexcept;

        const raftsim::NodeId node;
        const std::uint64_t generation;
};
