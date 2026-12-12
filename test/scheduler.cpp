#include "scheduler.hpp"

#include <exception>
#include <iostream>
#include <memory>
#include <stdexcept>
#include <utility>

namespace {
        using raftsim::scheduler::Event;
        using raftsim::scheduler::Scheduler;
        using raftsim::scheduler::SimTime;

        struct TestEvent final : Event {
                TestEvent(SimTime at, int event_tag) : Event{raftsim::scheduler::EventId::stop, at}, tag{event_tag}
                {
                }

                int tag{};
        };

        std::unique_ptr<Event> event_at(SimTime at, int tag)
        {
                return std::make_unique<TestEvent>(at, tag);
        }

        int tag_of(const Event& event)
        {
                const auto* typed_event = dynamic_cast<const TestEvent*>(&event);
                if (!typed_event)
                {
                        throw std::runtime_error("unexpected event subtype");
                }
                return typed_event->tag;
        }

        void check(bool passed, const char* message)
        {
                if (!passed)
                {
                        throw std::runtime_error(message);
                }
        }

        void check_order_and_time_progression()
        {
                Scheduler scheduler;
                check(scheduler.now() == SimTime{0}, "initial virtual time");
                check(scheduler.schedule(event_at(SimTime{1300}, 0)), "schedule late event");
                check(scheduler.schedule(event_at(SimTime{500}, 1)), "schedule first event at 500ms");
                check(scheduler.schedule(event_at(SimTime{500}, 2)), "schedule second event at 500ms");

                std::unique_ptr<Event> event;
                check(scheduler.pop_next(event) && tag_of(*event) == 1, "first-in same-time ordering");
                check(event->at == SimTime{500} && scheduler.now() == SimTime{500}, "advance to first event time");
                check(scheduler.pop_next(event) && tag_of(*event) == 2, "second-in same-time ordering");
                check(event->at == SimTime{500} && scheduler.now() == SimTime{500}, "same-time event keeps clock");
                check(scheduler.pop_next(event) && tag_of(*event) == 0, "earliest-time ordering");
                check(event->at == SimTime{1300} && scheduler.now() == SimTime{1300}, "advance to final event time");
                check(!scheduler.pop_next(event), "empty queue reports no event");
                check(scheduler.now() == SimTime{1300}, "empty queue leaves time unchanged");
        }

        void check_scheduling_at_current_time()
        {
                Scheduler scheduler;
                std::unique_ptr<Event> event;
                check(scheduler.schedule(event_at(SimTime{500}, 0)), "schedule first event");
                check(scheduler.pop_next(event) && scheduler.now() == SimTime{500}, "advance clock before scheduling at now");
                check(scheduler.schedule(event_at(scheduler.now(), 1)), "schedule event at current time");
                check(scheduler.pop_next(event) && tag_of(*event) == 1, "process event at current time");
                check(scheduler.now() == SimTime{500}, "current-time event does not advance clock");
        }

        void check_capacity_fifo_and_independent_budgets()
        {
                Scheduler scheduler;
                scheduler.limit_nodes(2, 1, [](const Event& event) { return tag_of(event) >= 10 ? 1 : 0; }, {}, 0);
                std::unique_ptr<Event> event;
                check(scheduler.schedule(event_at(SimTime{3}, 0)), "schedule first node-0 arrival");
                check(scheduler.schedule(event_at(SimTime{3}, 1)), "schedule second node-0 arrival");
                check(scheduler.schedule(event_at(SimTime{3}, 10)), "schedule node-1 arrival");
                check(scheduler.schedule(event_at(SimTime{4}, 2)), "schedule newer node-0 arrival");
                check(scheduler.pop_next(event) && tag_of(*event) == 0 && scheduler.now() == SimTime{3}, "first node-0 service");
                check(scheduler.pop_next(event) && tag_of(*event) == 10 && scheduler.now() == SimTime{3}, "node-1 budget is independent");
                check(scheduler.pop_next(event) && tag_of(*event) == 1 && event->at == SimTime{3} &&
                        event->capacity_service == SimTime{4} && scheduler.now() == SimTime{4}, "queued event retains arrival and gets the next slot");
                check(scheduler.pop_next(event) && tag_of(*event) == 2 && scheduler.now() == SimTime{5}, "new arrivals do not jump the queue");
                check(!scheduler.pop_next(event), "capacity queues are empty");
        }

        void check_capacity_boost_stays_on_selected_node()
        {
                Scheduler scheduler;
                int leader = 0;
                scheduler.limit_nodes(2, 1, [](const Event& event) { return tag_of(event) >= 10 ? 1 : 0; },
                        [&leader] { return leader; }, 2);
                std::unique_ptr<Event> event;
                check(scheduler.schedule(event_at(SimTime{999}, 0)), "schedule pre-boost first arrival");
                check(scheduler.schedule(event_at(SimTime{999}, 1)), "schedule pre-boost queued arrival");
                check(scheduler.schedule(event_at(SimTime{1000}, 2)), "schedule boost-time node-0 arrival");
                check(scheduler.schedule(event_at(SimTime{1000}, 10)), "schedule boost-time node-1 arrival");
                check(scheduler.schedule(event_at(SimTime{1000}, 11)), "schedule second node-1 arrival");
                check(scheduler.pop_next(event) && tag_of(*event) == 0 && scheduler.now() == SimTime{999}, "no boost before intervention");
                check(scheduler.pop_next(event) && tag_of(*event) == 1 && scheduler.now() == SimTime{1000}, "boost time drains the queued head first");
                leader = 1;
                check(scheduler.pop_next(event) && tag_of(*event) == 2 && scheduler.now() == SimTime{1000}, "boost remains on original node");
                check(scheduler.pop_next(event) && tag_of(*event) == 10 && scheduler.now() == SimTime{1000}, "node-1 keeps original limit");
                check(scheduler.pop_next(event) && tag_of(*event) == 11 && scheduler.now() == SimTime{1001}, "boost does not follow the new leader");
        }

        void check_null_event_is_rejected()
        {
                Scheduler scheduler;
                std::unique_ptr<Event> no_event;
                check(!scheduler.schedule(std::move(no_event)), "reject null event");
                check(scheduler.now() == SimTime{0}, "rejecting null event leaves clock unchanged");
        }

        void check_past_event_is_rejected_without_mutation()
        {
                Scheduler scheduler;
                std::unique_ptr<Event> event;
                check(scheduler.schedule(event_at(SimTime{500}, 0)), "schedule future event");
                check(scheduler.now() == SimTime{0}, "scheduling does not advance virtual time");
                check(scheduler.pop_next(event) && tag_of(*event) == 0, "pop event to advance the clock");
                check(scheduler.now() == SimTime{500}, "clock advances to popped event");
                check(!scheduler.schedule(event_at(SimTime{499}, 1)), "reject event before current time");
                check(!scheduler.pop_next(event), "rejected past event is not queued");
                check(scheduler.now() == SimTime{500}, "rejected schedule leaves clock unchanged");
        }
}

int main()
{
        try
        {
                check_order_and_time_progression();
                check_scheduling_at_current_time();
                check_capacity_fifo_and_independent_budgets();
                check_capacity_boost_stays_on_selected_node();
                check_null_event_is_rejected();
                check_past_event_is_rejected_without_mutation();
                return 0;
        }
        catch (const std::exception& error)
        {
                std::cerr << "Scheduler test failed: " << error.what() << '\n';
                return 1;
        }
}
