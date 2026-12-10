#include "client_write_event.hpp"

#include <iostream>
#include <memory>
#include <stdexcept>
#include <string>
#include <vector>

namespace {
        using raftsim::NodeRole;
        using raftsim::NodeState;
        using raftsim::scheduler::Event;
        using raftsim::scheduler::Scheduler;
        using raftsim::scheduler::SimTime;

        void check(bool passed, const char* message)
        {
                if (!passed)
                {
                        throw std::runtime_error(message);
                }
        }

        void check_client_write_is_appended_by_leader()
        {
                Scheduler scheduler;
                std::vector<NodeState> nodes(3);
                nodes[1].set_role(NodeRole::leader);
                nodes[1].set_current_term(4);

                check(raftsim::events::send_client_write(scheduler, nodes, 1, 12, "write-12"), "schedule client write request");
                check(!raftsim::events::send_client_write(scheduler, nodes, -1, 13, "write-13"), "reject invalid leader id");
                check(!raftsim::events::send_client_write(scheduler, nodes, 1, 14, ""), "reject empty command");

                std::unique_ptr<Event> event;
                check(scheduler.pop_next(event) && event->id == raftsim::scheduler::EventId::client_write, "pop client write request");
                const auto* write = dynamic_cast<const raftsim::events::ClientWriteEvent*>(event.get());
                check(write && write->leader_id == 1 && write->request_id == 12 && write->command == "write-12", "request owns its target and command");
                check(raftsim::events::handle_client_write(*event), "handle client write request");
                check(nodes[1].log().size() == 1 && nodes[1].log()[0].term == 4 && nodes[1].log()[0].command == "write-12", "leader appends command in current term");
                check(nodes[0].log().empty() && nodes[2].log().empty(), "client request does not directly mutate follower logs");

                nodes[0].set_role(NodeRole::follower);
                check(raftsim::events::send_client_write(scheduler, nodes, 0, 15, "write-15"), "schedule request to follower id");
                check(scheduler.pop_next(event), "pop request delivered to follower");
                check(raftsim::events::handle_client_write(*event), "ignore request if target is not leader");
                check(nodes[0].log().empty(), "non-leader does not append a client request");

                Event malformed{raftsim::scheduler::EventId::client_write, SimTime{}, scheduler, nodes};
                check(!raftsim::events::handle_client_write(malformed), "reject base event with mismatched derived type");
        }
}

int main()
{
        try
        {
                check_client_write_is_appended_by_leader();
                return 0;
        }
        catch (const std::exception& error)
        {
                std::cerr << "Client write event test failed: " << error.what() << '\n';
                return 1;
        }
}
