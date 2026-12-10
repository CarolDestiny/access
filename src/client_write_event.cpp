#include "client_write_event.hpp"

#include "append_entries_event.hpp"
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
                std::vector<NodeState>& nodes,
                const std::string& network_name,
                std::chrono::milliseconds election_timeout_min,
                std::chrono::milliseconds election_timeout_max,
                std::uint64_t seed
        ) : scheduler::Event{scheduler::EventId::client_write, at, scheduler, nodes, network_name, election_timeout_min, election_timeout_max, seed}, leader_id{leader_id}, request_id{request_id}, command{std::move(command)}
        {
        }

        bool send_client_write(
                scheduler::Scheduler& scheduler,
                std::vector<NodeState>& nodes,
                const std::string& network_name,
                std::chrono::milliseconds election_timeout_min,
                std::chrono::milliseconds election_timeout_max,
                std::uint64_t seed,
                NodeId leader_id,
                std::uint64_t request_id,
                std::string command
        )
        {
                if (leader_id < 0 || static_cast<std::size_t>(leader_id) >= nodes.size() || command.empty())
                {
                        return false;
                }
                auto event = std::make_unique<ClientWriteEvent>(scheduler.now(), leader_id, request_id, std::move(command), scheduler, nodes, network_name, election_timeout_min, election_timeout_max, seed);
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
                if (leader.next_index().size() != event->nodes->size())
                {
                        leader.initialize_replication_progress(event->nodes->size());
                }
                if (!leader.append_log_entry({.term = leader.current_term(), .command = event->command}))
                {
                        return false;
                }
                for (NodeId follower = 0; follower < static_cast<NodeId>(event->nodes->size()); ++follower)
                {
                        if (follower == event->leader_id)
                        {
                                continue;
                        }
                        const auto next_index = leader.next_index()[static_cast<std::size_t>(follower)];
                        const auto previous_index = next_index - 1;
                        std::uint64_t previous_term{};
                        if (!leader.log_term(previous_index, previous_term))
                        {
                                return false;
                        }
                        std::vector<NodeState::LogEntry> entries(leader.log().begin() + static_cast<std::ptrdiff_t>(next_index - 1), leader.log().end());
                        if (!send_append_entries(*event->scheduler, *event->nodes, *event->network_name, event->election_timeout_min, event->election_timeout_max, event->seed, event->leader_id, follower, leader.current_term(), previous_index, previous_term, std::move(entries), leader.commit_index()))
                        {
                                return false;
                        }
                }
                return true;
        }
}
