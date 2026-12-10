#pragma once

#include <chrono>
#include <cstdint>
#include <memory>
#include <vector>

namespace raftsim::scheduler {
        using SimTime = std::chrono::milliseconds;
        struct Event;
        using EventPtr = std::unique_ptr<Event>;
        class Scheduler;
}

struct raftsim::scheduler::Event {
        explicit Event(raftsim::scheduler::SimTime event_at) noexcept : at{event_at}
        {
        }
        virtual ~Event() = default;

        const raftsim::scheduler::SimTime at;
};

class raftsim::scheduler::Scheduler {
public:
        [[nodiscard]] bool schedule(EventPtr event);
        [[nodiscard]] bool pop_next(EventPtr& out) noexcept;
        [[nodiscard]] SimTime now() const noexcept;

private:
        struct QueuedEvent {
                EventPtr event;
                std::uint64_t sequence{};
        };

        struct LaterEvent {
                [[nodiscard]] bool operator()(const QueuedEvent& lhs, const QueuedEvent& rhs) const noexcept;
        };

        SimTime now_{};
        std::uint64_t next_sequence_{};
        std::vector<QueuedEvent> events_;
};
