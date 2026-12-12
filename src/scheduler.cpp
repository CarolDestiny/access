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

                event->sequence = next_sequence_;
                event->parent_sequence = last_popped_sequence_;
                event->enqueued_at = now_;
                const auto& scheduled = *event;
                events_.push_back(std::move(event));
                std::push_heap(events_.begin(), events_.end(), LaterEvent{});
                ++next_sequence_;
                if (observer_)
                {
                        observer_->scheduled(scheduled);
                }
                return true;
        }

        bool Scheduler::pop_next(EventPtr& out) noexcept
        {
                if (events_.empty())
                {
                        return false;
                }

                std::pop_heap(events_.begin(), events_.end(), LaterEvent{});
                out = std::move(events_.back());
                events_.pop_back();
                now_ = out->at;
                last_popped_sequence_ = out->sequence;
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

        void Scheduler::set_election_penalty(std::function<SimTime(int)> penalty)
        {
                election_penalty_ = std::move(penalty);
        }

        SimTime Scheduler::election_penalty(int node) const
        {
                return election_penalty_ ? election_penalty_(node) : SimTime{};
        }

        void Scheduler::set_observer(ScheduleObserver* observer) noexcept
        {
                observer_ = observer;
        }

        ScheduleObserver* Scheduler::observer() const noexcept
        {
                return observer_;
        }

        void Scheduler::note(std::string_view detail) const
        {
                if (observer_)
                {
                        observer_->note(detail);
                }
        }

        bool Scheduler::LaterEvent::operator()(const EventPtr& lhs, const EventPtr& rhs) const noexcept
        {
                if (lhs->at != rhs->at)
                {
                        return lhs->at > rhs->at;
                }
                return lhs->sequence > rhs->sequence;
        }
}
