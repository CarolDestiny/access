#include "client_write_event.hpp"

#include "append_entries_event.hpp"
#include "network_delay.hpp"

#include <memory>
#include <utility>

namespace raftsim::events {
        namespace {
                bool valid_node(const std::vector<NodeState>& nodes, NodeId node)
                {
                        return node >= 0 && static_cast<std::size_t>(node) < nodes.size();
                }

                bool send_response(
                        const scheduler::Event& context,
                        NodeId server_id,
                        NodeId client_node,
                        std::uint64_t request_id,
                        ClientWriteResult result,
                        std::string retry_command = {}
                )
                {
                        scheduler::SimTime delay{};
                        if ((server_id != client_node && !network_delay::delivery_delay(*context.network_name, server_id, client_node, context.scheduler->network_random(), delay)) ||
                                delay > scheduler::SimTime::max() - context.scheduler->now())
                        {
                                return false;
                        }
                        auto response = std::make_unique<ClientWriteResponseEvent>(
                                context.scheduler->now() + delay, context, server_id, client_node, request_id, std::move(result), std::move(retry_command));
                        return context.scheduler->schedule(std::move(response));
                }
        }

        ClientWriteEvent::ClientWriteEvent(
                scheduler::SimTime at,
                NodeId target_id,
                std::uint64_t request_id,
                std::string command,
                scheduler::Scheduler& scheduler,
                std::vector<NodeState>& nodes,
                const std::string& network_name,
                std::chrono::milliseconds election_timeout_min,
                std::chrono::milliseconds election_timeout_max,
                std::uint64_t seed,
                NodeId client_node,
                std::optional<std::uint64_t> redirected_term
        ) : scheduler::Event{scheduler::EventId::client_write, at, scheduler, nodes, network_name, election_timeout_min, election_timeout_max, seed}, target_id{target_id}, request_id{request_id}, command{std::move(command)}, client_node{client_node}, redirected_term{redirected_term}
        {
        }

        ClientWriteResponseEvent::ClientWriteResponseEvent(
                scheduler::SimTime at,
                const scheduler::Event& context,
                NodeId server_id,
                NodeId client_node,
                std::uint64_t request_id,
                ClientWriteResult result,
                std::string retry_command
        ) : scheduler::Event{scheduler::EventId::client_write_response, at}, server_id{server_id}, client_node{client_node}, request_id{request_id}, result{std::move(result)}, retry_command{std::move(retry_command)}
        {
                scheduler = context.scheduler;
                nodes = context.nodes;
                network_name = context.network_name;
                election_timeout_min = context.election_timeout_min;
                election_timeout_max = context.election_timeout_max;
                seed = context.seed;
        }

        bool send_client_write(
                scheduler::Scheduler& scheduler,
                std::vector<NodeState>& nodes,
                const std::string& network_name,
                std::chrono::milliseconds election_timeout_min,
                std::chrono::milliseconds election_timeout_max,
                std::uint64_t seed,
                NodeId target_id,
                std::uint64_t request_id,
                std::string command,
                NodeId client_node,
                std::optional<std::uint64_t> redirected_term
        )
        {
                if (!valid_node(nodes, target_id) || !valid_node(nodes, client_node) || command.empty())
                {
                        return false;
                }
                scheduler::SimTime delay{};
                if ((client_node != target_id && !network_delay::delivery_delay(network_name, client_node, target_id, scheduler.network_random(), delay)) ||
                        delay > scheduler::SimTime::max() - scheduler.now())
                {
                        return false;
                }
                auto event = std::make_unique<ClientWriteEvent>(scheduler.now() + delay, target_id, request_id, std::move(command), scheduler, nodes, network_name, election_timeout_min, election_timeout_max, seed, client_node, redirected_term);
                return scheduler.schedule(std::move(event));
        }

        bool handle_client_write(const scheduler::Event& base_event)
        {
                const auto* event = dynamic_cast<const ClientWriteEvent*>(&base_event);
                if (!event || !event->scheduler || !event->nodes || !event->network_name || !valid_node(*event->nodes, event->target_id) || !valid_node(*event->nodes, event->client_node) || event->command.empty())
                {
                        return false;
                }

                auto& target = (*event->nodes)[static_cast<std::size_t>(event->target_id)];
                if (target.role() != NodeRole::leader)
                {
                        if (event->redirected_term && target.current_term() <= *event->redirected_term)
                        {
                                return send_response(*event, event->target_id, event->client_node, event->request_id, ClientWriteFailure::stale_redirect, event->command);
                        }
                        if (const auto& hint = target.leader_hint())
                        {
                                return send_response(*event, event->target_id, event->client_node, event->request_id,
                                        ClientWriteRedirect{*hint, target.current_term(), event->command});
                        }
                        return send_response(*event, event->target_id, event->client_node, event->request_id, ClientWriteFailure::leader_unknown, event->command);
                }
                auto& leader = target;
                if (event->redirected_term && leader.current_term() < *event->redirected_term)
                {
                        return send_response(*event, event->target_id, event->client_node, event->request_id, ClientWriteFailure::stale_redirect, event->command);
                }
                if (leader.next_index().size() != event->nodes->size())
                {
                        leader.initialize_replication_progress(event->nodes->size());
                }
                if (!leader.append_log_entry({.term = leader.current_term(), .command = event->command}))
                {
                        return false;
                }
                const auto log_index = static_cast<std::uint64_t>(leader.log().size());
                if (event->scheduler->observer())
                {
                        event->scheduler->note("leader appended request=" + std::to_string(event->request_id) +
                                " command=" + event->command + " index=" + std::to_string(log_index));
                }
                leader.record_client_write({log_index, event->request_id, event->client_node});
                if (event->nodes->size() == 1)
                {
                        return leader.set_commit_index(log_index) && respond_to_pending_client_writes(*event, event->target_id);
                }
                for (NodeId follower = 0; follower < static_cast<NodeId>(event->nodes->size()); ++follower)
                {
                        if (follower == event->target_id)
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
                        if (!send_append_entries(*event->scheduler, *event->nodes, *event->network_name, event->election_timeout_min, event->election_timeout_max, event->seed, event->target_id, follower, leader.current_term(), previous_index, previous_term, std::move(entries), leader.commit_index()))
                        {
                                return false;
                        }
                }
                return true;
        }

        bool handle_client_write_response(const scheduler::Event& base_event)
        {
                const auto* event = dynamic_cast<const ClientWriteResponseEvent*>(&base_event);
                if (!event || !event->scheduler || !event->nodes || !event->network_name || !valid_node(*event->nodes, event->server_id) || !valid_node(*event->nodes, event->client_node))
                {
                        return false;
                }
                if (const auto* redirect = std::get_if<ClientWriteRedirect>(&event->result))
                {
                        return redirect->leader_id != event->server_id && send_client_write(*event->scheduler, *event->nodes, *event->network_name, event->election_timeout_min, event->election_timeout_max, event->seed, redirect->leader_id, event->request_id, redirect->command, event->client_node, redirect->term);
                }
                return true;
        }

        bool respond_to_pending_client_writes(const scheduler::Event& event, NodeId server_id)
        {
                if (!event.scheduler || !event.nodes || !event.network_name || !valid_node(*event.nodes, server_id))
                {
                        return false;
                }
                auto& server = (*event.nodes)[static_cast<std::size_t>(server_id)];
                const auto& pending = server.pending_client_writes();
                while (!pending.empty())
                {
                        const auto& write = pending.front();
                        ClientWriteResult result = ClientWriteSuccess{};
                        if (write.log_index > server.commit_index())
                        {
                                if (server.role() == NodeRole::leader)
                                {
                                        break;
                                }
                                result = ClientWriteFailure::leadership_lost;
                        }
                        if (!send_response(event, server_id, write.client_node, write.request_id, std::move(result)))
                        {
                                return false;
                        }
                        if (!server.pop_pending_client_write())
                        {
                                return false;
                        }
                }
                return true;
        }
}
