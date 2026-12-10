#include "election_timeout_event.hpp"

#include <exception>
#include <iostream>
#include <memory>
#include <stdexcept>

namespace {
        using raftsim::NodeId;
        using raftsim::events::ElectionTimeoutEvent;
        using raftsim::scheduler::Event;
        using raftsim::scheduler::SimTime;

        void check(bool passed, const char* message)
        {
                if (!passed)
                {
                        throw std::runtime_error(message);
                }
        }

        void check_event_fields()
        {
                const ElectionTimeoutEvent event{SimTime{275}, NodeId{3}, 12};
                check(event.at == SimTime{275}, "event time is initialized in the base class");
                check(event.node == NodeId{3}, "node identifier is stored");
                check(event.generation == 12, "timer generation is stored");
        }

        void check_polymorphic_destruction()
        {
                std::unique_ptr<Event> event = std::make_unique<ElectionTimeoutEvent>(SimTime{410}, NodeId{1}, 7);
                check(event->at == SimTime{410}, "derived event can be owned through the base type");
                event.reset();
        }
}

int main()
{
        try
        {
                check_event_fields();
                check_polymorphic_destruction();
                return 0;
        }
        catch (const std::exception& error)
        {
                std::cerr << "Election timeout event test failed: " << error.what() << '\n';
                return 1;
        }
}
