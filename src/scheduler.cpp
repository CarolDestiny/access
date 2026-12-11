#include "scheduler.hpp"

#include <algorithm>
#include <limits>
#include <utility>

namespace raftsim::scheduler {
        bool Scheduler::schedule(EventPtr event)
        {
                if (!event || event->at < now_ || next_sequence_ == std::numeric_limits<std::uint64_t>::max())
                {
                        return false;
                }

                events_.push_back({std::move(event), next_sequence_});
                std::push_heap(events_.begin(), events_.end(), LaterEvent{});
                ++next_sequence_;
                return true;
        }

        bool Scheduler::pop_next(EventPtr& out) noexcept
        {
                if (events_.empty())
                {
                        return false;
                }

                std::pop_heap(events_.begin(), events_.end(), LaterEvent{});
                auto queued = std::move(events_.back());
                events_.pop_back();
                now_ = queued.event->at;
                out = std::move(queued.event);
                return true;
        }

        SimTime Scheduler::now() const noexcept
        {
                return now_;
        }

        std::mt19937_64& Scheduler::network_random() noexcept
        {
                return network_random_;
        }

        bool Scheduler::LaterEvent::operator()(const QueuedEvent& lhs, const QueuedEvent& rhs) const noexcept
        {
                if (lhs.event->at != rhs.event->at)
                {
                        return lhs.event->at > rhs.event->at;
                }
                return lhs.sequence > rhs.sequence;
        }
}
