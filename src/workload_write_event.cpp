#include "workload_write_event.hpp"

#include "client_write_event.hpp"

#include <algorithm>
#include <memory>
#include <numeric>
#include <random>
#include <utility>

namespace raftsim::events {
        WorkloadWriteEvent::WorkloadWriteEvent(
                scheduler::SimTime at,
                std::uint64_t request_id,
                std::string command,
                WorkloadTarget target,
                scheduler::Scheduler& scheduler,
                std::vector<NodeState>& nodes,
                const std::string& network_name,
                std::chrono::milliseconds election_timeout_min,
                std::chrono::milliseconds election_timeout_max,
                std::uint64_t seed
        ) : scheduler::Event{scheduler::EventId::workload_write, at, scheduler, nodes, network_name, election_timeout_min, election_timeout_max, seed}, request_id{request_id}, command{std::move(command)}, target{target}
        {
        }

        bool send_workload_write(
                scheduler::Scheduler& scheduler,
                std::vector<NodeState>& nodes,
                const std::string& network_name,
                std::chrono::milliseconds election_timeout_min,
                std::chrono::milliseconds election_timeout_max,
                std::uint64_t seed,
                scheduler::SimTime at,
                std::uint64_t request_id,
                std::string command,
                WorkloadTarget target
        )
        {
                if (nodes.empty() || at < scheduler.now() || command.empty())
                {
                        return false;
                }
                auto event = std::make_unique<WorkloadWriteEvent>(at, request_id, std::move(command), target, scheduler, nodes, network_name, election_timeout_min, election_timeout_max, seed);
                return scheduler.schedule(std::move(event));
        }

        bool handle_workload_write(const scheduler::Event& event)
        {
                if (!event.nodes)
                {
                        return false;
                }
                std::vector<NodeId> live_nodes(event.nodes->size());
                std::iota(live_nodes.begin(), live_nodes.end(), NodeId{0});
                return handle_workload_write(event, live_nodes, default_client_node);
        }

        bool handle_workload_write(const scheduler::Event& base_event, std::span<const NodeId> live_nodes, NodeId client_node)
        {
                const auto* event = dynamic_cast<const WorkloadWriteEvent*>(&base_event);
                if (!event || !event->scheduler || !event->nodes || !event->network_name || event->command.empty() ||
                        std::ranges::find(live_nodes, client_node) == live_nodes.end())
                {
                        return false;
                }

                std::vector<NodeId> candidates;
                for (const auto node : live_nodes)
                {
                        if (node < 0 || static_cast<std::size_t>(node) >= event->nodes->size())
                        {
                                return false;
                        }
                        const bool leader = (*event->nodes)[static_cast<std::size_t>(node)].role() == NodeRole::leader;
                        switch (event->target)
                        {
                                case WorkloadTarget::current_leader:
                                        if (leader)
                                        {
                                                candidates.push_back(node);
                                        }
                                        break;
                                case WorkloadTarget::random_follower:
                                        if (!leader)
                                        {
                                                candidates.push_back(node);
                                        }
                                        break;
                                case WorkloadTarget::random_node:
                                        candidates.push_back(node);
                                        break;
                                default:
                                        return false;
                        }
                }

                if (candidates.empty())
                {
                        return true;
                }
                std::mt19937_64 random{event->seed ^ event->request_id};
                std::uniform_int_distribution<std::size_t> choose{0, candidates.size() - 1};
                const auto target = candidates[choose(random)];
                if (target == client_node && !event->scheduler->capacity_limited())
                {
                        if (event->scheduler->observer())
                        {
                                event->scheduler->note("local ClientWrite request=" + std::to_string(event->request_id) +
                                        " target=" + std::to_string(target) + " executed inline");
                        }
                        ClientWriteEvent request{event->scheduler->now(), target, event->request_id, event->command, *event->scheduler, *event->nodes, *event->network_name, event->election_timeout_min, event->election_timeout_max, event->seed, client_node};
                        return handle_client_write(request);
                }
                return send_client_write(*event->scheduler, *event->nodes, *event->network_name, event->election_timeout_min, event->election_timeout_max, event->seed, target, event->request_id, event->command, client_node);
        }
}
