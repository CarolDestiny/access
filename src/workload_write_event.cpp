#include "workload_write_event.hpp"

#include "client_write_event.hpp"

#include <memory>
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

        bool handle_workload_write(const scheduler::Event& base_event)
        {
                const auto* event = dynamic_cast<const WorkloadWriteEvent*>(&base_event);
                if (!event || !event->scheduler || !event->nodes || !event->network_name || event->nodes->empty() || event->command.empty())
                {
                        return false;
                }

                std::vector<NodeId> leaders;
                std::vector<NodeId> followers;
                for (NodeId node = 0; node < static_cast<NodeId>(event->nodes->size()); ++node)
                {
                        if ((*event->nodes)[static_cast<std::size_t>(node)].role() == NodeRole::leader)
                        {
                                leaders.push_back(node);
                        }
                        else
                        {
                                followers.push_back(node);
                        }
                }

                std::vector<NodeId>* candidates = nullptr;
                switch (event->target)
                {
                        case WorkloadTarget::current_leader:
                                if (leaders.empty())
                                {
                                        return true;
                                }
                                candidates = &leaders;
                                break;
                        case WorkloadTarget::random_follower:
                                candidates = &followers;
                                break;
                        case WorkloadTarget::random_node:
                                candidates = nullptr;
                                break;
                        default:
                                return false;
                }

                const auto candidate_count = candidates ? candidates->size() : event->nodes->size();
                if (candidate_count == 0)
                {
                        return true;
                }
                std::mt19937_64 random{event->seed ^ event->request_id};
                std::uniform_int_distribution<std::size_t> choose{0, candidate_count - 1};
                const auto target = candidates ? (*candidates)[choose(random)] : static_cast<NodeId>(choose(random));
                if (target == default_client_node)
                {
                        ClientWriteEvent request{event->scheduler->now(), target, event->request_id, event->command, *event->scheduler, *event->nodes, *event->network_name, event->election_timeout_min, event->election_timeout_max, event->seed};
                        return handle_client_write(request);
                }
                return send_client_write(*event->scheduler, *event->nodes, *event->network_name, event->election_timeout_min, event->election_timeout_max, event->seed, target, event->request_id, event->command);
        }
}
