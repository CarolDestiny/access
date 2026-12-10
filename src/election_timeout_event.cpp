#include "election_timeout_event.hpp"

namespace raftsim::events {
        ElectionTimeoutEvent::ElectionTimeoutEvent(
                raftsim::scheduler::SimTime at,
                raftsim::NodeId node,
                std::uint64_t generation
        ) noexcept : raftsim::scheduler::Event{at}, node{node}, generation{generation}
        {
        }
}
