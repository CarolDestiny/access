#pragma once

#include "scheduler.hpp"
#include "types.hpp"

namespace raftsim::events {
        class LatencyProbeEvent;
}

class raftsim::events::LatencyProbeEvent final : public raftsim::scheduler::Event {
public:
        LatencyProbeEvent(scheduler::EventId kind, scheduler::SimTime at, NodeId from, NodeId to,
                scheduler::SimTime sent_at) noexcept : Event{kind, at}, from{from}, to{to}, sent_at{sent_at}
        {
        }

        const NodeId from;
        const NodeId to;
        const scheduler::SimTime sent_at;
};
