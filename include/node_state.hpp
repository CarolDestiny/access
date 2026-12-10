#pragma once

#include "types.hpp"

#include <cstdint>
#include <optional>
#include <set>

namespace raftsim {
        enum class NodeRole : std::uint8_t;
        struct NodeState;
}

enum class raftsim::NodeRole : std::uint8_t
{
        follower,
        candidate,
        leader
};

struct raftsim::NodeState {
        raftsim::NodeRole role{raftsim::NodeRole::follower};
        std::uint64_t current_term{};
        std::optional<raftsim::NodeId> voted_for;
        std::uint64_t election_timer_generation{};
        std::set<raftsim::NodeId> votes_received;
};
