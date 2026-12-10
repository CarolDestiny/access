#pragma once

#include "scheduler.hpp"
#include "types.hpp"

#include <cstdint>

namespace raftsim::events {
        class ElectionTimeoutEvent;
}

class raftsim::events::ElectionTimeoutEvent final : public raftsim::scheduler::Event {
public:
        ElectionTimeoutEvent(
                raftsim::scheduler::SimTime at,
                raftsim::NodeId node,
                std::uint64_t generation
        ) noexcept;

        const raftsim::NodeId node;
        const std::uint64_t generation;
};
