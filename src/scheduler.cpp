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

        bool Scheduler::pop_next(EventPtr& out)
        {
                if (!capacity_limited())
                {
                        if (events_.empty())
                        {
                                return false;
                        }
                        pop_arrival(out);
                        now_ = out->at;
                        last_popped_sequence_ = out->sequence;
                        return true;
                }

                constexpr SimTime boost_at{1000};
                while (true)
                {
                        auto next = events_.empty() ? SimTime::max() : events_.front()->at;
                        const Event* selected = events_.empty() ? nullptr : events_.front().get();
                        std::optional<std::size_t> service;
                        for (std::size_t i = 0; i < node_queues_.size(); ++i)
                        {
                                const auto& queue = node_queues_[i];
                                if (queue.waiting.empty())
                                {
                                        continue;
                                }
                                const auto ready = queue.used_at == now_ && queue.used >= node_limit(i) ? now_ + SimTime{1} : now_;
                                const auto* front = queue.waiting.front().get();
                                if (!selected || ready < next || (ready == next && front->sequence < selected->sequence))
                                {
                                        next = ready;
                                        selected = front;
                                        service = i;
                                }
                        }
                        if (!selected)
                        {
                                return false;
                        }
                        if (boosted_limit_ && !boost_checked_ && next >= boost_at)
                        {
                                now_ = boost_at;
                                boost_checked_ = true;
                                const auto leader = leader_();
                                if (leader >= 0)
                                {
                                        boosted_node_ = static_cast<std::size_t>(leader);
                                }
                                note("capacity boost at=1000 node=" + std::to_string(leader) + " limit=" + std::to_string(boosted_limit_));
                                continue;
                        }
                        now_ = next;
                        if (service)
                        {
                                take_service(*service, out);
                        }
                        else
                        {
                                pop_arrival(out);
                                if (out->id == EventId::stop)
                                {
                                        for (std::size_t i = 0; i < node_queues_.size(); ++i)
                                        {
                                                note("capacity cutoff at=" + std::to_string(now_.count()) + " node=" + std::to_string(i) +
                                                        " depth=" + std::to_string(node_queues_[i].waiting.size()));
                                        }
                                }
                                const auto node = recipient_(*out);
                                if (node >= 0 && static_cast<std::size_t>(node) < node_queues_.size())
                                {
                                        const auto index = static_cast<std::size_t>(node);
                                        auto& queue = node_queues_[index];
                                        queue.waiting.push_back(std::move(out));
                                        note("capacity arrival at=" + std::to_string(now_.count()) + " node=" + std::to_string(index) +
                                                " event=" + std::to_string(queue.waiting.back()->sequence) + " depth=" + std::to_string(queue.waiting.size()));
                                        if (queue.waiting.size() != 1 || (queue.used_at == now_ && queue.used >= node_limit(index)))
                                        {
                                                continue;
                                        }
                                        take_service(index, out);
                                }
                        }
                        last_popped_sequence_ = out->sequence;
                        return true;
                }
        }

        void Scheduler::limit_nodes(std::size_t count, unsigned limit, std::function<int(const Event&)> recipient,
                std::function<int()> leader, unsigned boosted_limit)
        {
                node_queues_.resize(count);
                recipient_ = std::move(recipient);
                leader_ = std::move(leader);
                limit_ = limit;
                boosted_limit_ = boosted_limit;
        }

        bool Scheduler::capacity_limited() const noexcept
        {
                return limit_ != 0;
        }

        unsigned Scheduler::node_limit(std::size_t node) const noexcept
        {
                return boosted_node_ == node ? boosted_limit_ : limit_;
        }

        void Scheduler::pop_arrival(EventPtr& out)
        {
                std::pop_heap(events_.begin(), events_.end(), LaterEvent{});
                out = std::move(events_.back());
                events_.pop_back();
        }

        void Scheduler::take_service(std::size_t node, EventPtr& out)
        {
                auto& queue = node_queues_[node];
                if (queue.used_at != now_)
                {
                        queue.used_at = now_;
                        queue.used = 0;
                }
                ++queue.used;
                out = std::move(queue.waiting.front());
                queue.waiting.pop_front();
                out->capacity_service = now_;
                note("capacity service at=" + std::to_string(now_.count()) + " node=" + std::to_string(node) +
                        " event=" + std::to_string(out->sequence) + " depth=" + std::to_string(queue.waiting.size()) +
                        " wait=" + std::to_string((now_ - out->at).count()));
        }

        SimTime Scheduler::now() const noexcept
        {
                return now_;
        }

        std::mt19937_64& Scheduler::network_random() noexcept
        {
                return network_random_;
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
