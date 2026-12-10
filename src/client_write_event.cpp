#include "client_write_event.hpp"

#include "node_state.hpp"

#include <memory>
#include <utility>

namespace raftsim::events {
        ClientWriteEvent::ClientWriteEvent(
                scheduler::SimTime at,
                NodeId leader_id,
                std::uint64_t request_id,
                std::string command,
                scheduler::Scheduler& scheduler,
                std::vector<NodeState>& nodes
        ) noexcept : scheduler::Event{scheduler::EventId::client_write, at, scheduler, nodes}, leader_id{leader_id}, request_id{request_id}, command{std::move(command)}
        {
        }

        bool send_client_write(
                scheduler::Scheduler& scheduler,
                std::vector<NodeState>& nodes,
                NodeId leader_id,
                std::uint64_t request_id,
                std::string command
        )
        {
                if (leader_id < 0 || static_cast<std::size_t>(leader_id) >= nodes.size() || command.empty())
                {
                        return false;
                }
                auto event = std::make_unique<ClientWriteEvent>(scheduler.now(), leader_id, request_id, std::move(command), scheduler, nodes);
                return scheduler.schedule(std::move(event));
        }

        bool handle_client_write(const scheduler::Event& base_event)
        {
                const auto* event = dynamic_cast<const ClientWriteEvent*>(&base_event);
                if (!event || !event->nodes || event->leader_id < 0 || static_cast<std::size_t>(event->leader_id) >= event->nodes->size() || event->command.empty())
                {
                        return false;
                }

                auto& leader = (*event->nodes)[static_cast<std::size_t>(event->leader_id)];
                if (leader.role() != NodeRole::leader)
                {
                        return true;
                }
                return leader.append_log_entry({.term = leader.current_term(), .command = event->command});
        }
}
