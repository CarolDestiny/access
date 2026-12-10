#include "append_entries_event.hpp"

#include "config.hpp"
#include "election_timeout_event.hpp"

#include <iostream>
#include <limits>
#include <memory>

namespace raftsim::events {
        HeartbeatTimeoutEvent::HeartbeatTimeoutEvent(
                scheduler::SimTime at,
                NodeId leader_id,
                std::uint64_t term,
                std::chrono::milliseconds heartbeat_interval,
                scheduler::Scheduler& scheduler,
                std::vector<NodeState>& nodes,
                const std::string& network_name,
                std::chrono::milliseconds election_timeout_min,
                std::chrono::milliseconds election_timeout_max,
                std::uint64_t seed
        ) noexcept : scheduler::Event{scheduler::EventId::heartbeat_timeout, at, scheduler, nodes, network_name, election_timeout_min, election_timeout_max, seed}, leader_id{leader_id}, term{term}, heartbeat_interval{heartbeat_interval}
        {
        }

        bool send_heartbeat_timeout(
                scheduler::Scheduler& scheduler,
                std::vector<NodeState>& nodes,
                const std::string& network_name,
                std::chrono::milliseconds election_timeout_min,
                std::chrono::milliseconds election_timeout_max,
                std::uint64_t seed,
                std::chrono::milliseconds heartbeat_interval,
                NodeId leader_id,
                std::uint64_t term
        )
        {
                if (leader_id < 0 || static_cast<std::size_t>(leader_id) >= nodes.size() || heartbeat_interval <= std::chrono::milliseconds::zero())
                {
                        return false;
                }
                const auto& leader = nodes[static_cast<std::size_t>(leader_id)];
                if (leader.role() != NodeRole::leader || leader.current_term() != term)
                {
                        return false;
                }
                auto event = std::make_unique<HeartbeatTimeoutEvent>(scheduler.now(), leader_id, term, heartbeat_interval, scheduler, nodes, network_name, election_timeout_min, election_timeout_max, seed);
                return scheduler.schedule(std::move(event));
        }

        bool handle_heartbeat_timeout(const scheduler::Event& base_event)
        {
                const auto* event = dynamic_cast<const HeartbeatTimeoutEvent*>(&base_event);
                if (!event || !event->scheduler || !event->nodes || !event->network_name || event->leader_id < 0 || static_cast<std::size_t>(event->leader_id) >= event->nodes->size() || event->heartbeat_interval <= std::chrono::milliseconds::zero())
                {
                        return false;
                }

                const auto& leader = (*event->nodes)[static_cast<std::size_t>(event->leader_id)];
                if (leader.role() != NodeRole::leader || leader.current_term() != event->term)
                {
                        return true;
                }
                for (NodeId follower = 0; follower < static_cast<NodeId>(event->nodes->size()); ++follower)
                {
                        if (follower != event->leader_id && !send_append_entries(*event->scheduler, *event->nodes, *event->network_name, event->election_timeout_min, event->election_timeout_max, event->seed, event->leader_id, follower, event->term))
                        {
                                return false;
                        }
                }
                auto next = std::make_unique<HeartbeatTimeoutEvent>(event->scheduler->now() + event->heartbeat_interval, event->leader_id, event->term, event->heartbeat_interval, *event->scheduler, *event->nodes, *event->network_name, event->election_timeout_min, event->election_timeout_max, event->seed);
                return event->scheduler->schedule(std::move(next));
        }

        AppendEntriesRequestEvent::AppendEntriesRequestEvent(
                scheduler::SimTime at,
                std::uint64_t term,
                NodeId leader_id,
                NodeId follower_id,
                scheduler::Scheduler& scheduler,
                std::vector<NodeState>& nodes,
                const std::string& network_name,
                std::chrono::milliseconds election_timeout_min,
                std::chrono::milliseconds election_timeout_max,
                std::uint64_t seed
        ) noexcept : scheduler::Event{scheduler::EventId::append_entries_request, at, scheduler, nodes, network_name, election_timeout_min, election_timeout_max, seed}, term{term}, leader_id{leader_id}, follower_id{follower_id}
        {
        }

        AppendEntriesResponseEvent::AppendEntriesResponseEvent(
                scheduler::SimTime at,
                std::uint64_t term,
                NodeId leader_id,
                NodeId follower_id,
                bool success,
                scheduler::Scheduler& scheduler,
                std::vector<NodeState>& nodes,
                const std::string& network_name,
                std::chrono::milliseconds election_timeout_min,
                std::chrono::milliseconds election_timeout_max,
                std::uint64_t seed
        ) noexcept : scheduler::Event{scheduler::EventId::append_entries_response, at, scheduler, nodes, network_name, election_timeout_min, election_timeout_max, seed}, term{term}, leader_id{leader_id}, follower_id{follower_id}, success{success}
        {
        }

        bool send_append_entries(
                scheduler::Scheduler& scheduler,
                std::vector<NodeState>& nodes,
                const std::string& network_name,
                std::chrono::milliseconds election_timeout_min,
                std::chrono::milliseconds election_timeout_max,
                std::uint64_t seed,
                NodeId leader_id,
                NodeId follower_id,
                std::uint64_t term
        )
        {
                if (leader_id < 0 || follower_id < 0 || leader_id == follower_id || static_cast<std::size_t>(leader_id) >= nodes.size() || static_cast<std::size_t>(follower_id) >= nodes.size())
                {
                        return false;
                }
                const auto& leader = nodes[static_cast<std::size_t>(leader_id)];
                if (leader.role() != NodeRole::leader || leader.current_term() != term)
                {
                        return false;
                }

                std::chrono::milliseconds delay{};
                if (!config::base_delay(network_name, leader_id, follower_id, delay))
                {
                        return false;
                }
                auto event = std::make_unique<AppendEntriesRequestEvent>(scheduler.now() + delay, term, leader_id, follower_id, scheduler, nodes, network_name, election_timeout_min, election_timeout_max, seed);
                return scheduler.schedule(std::move(event));
        }

        bool handle_append_entries(const scheduler::Event& base_event)
        {
                if (!base_event.scheduler || !base_event.nodes || !base_event.network_name)
                {
                        return false;
                }

                if (base_event.id == scheduler::EventId::append_entries_request)
                {
                        const auto* event = dynamic_cast<const AppendEntriesRequestEvent*>(&base_event);
                        if (!event || event->leader_id < 0 || event->follower_id < 0 || event->leader_id == event->follower_id || static_cast<std::size_t>(event->leader_id) >= event->nodes->size() || static_cast<std::size_t>(event->follower_id) >= event->nodes->size())
                        {
                                return false;
                        }

                        auto& follower = (*event->nodes)[static_cast<std::size_t>(event->follower_id)];
                        bool success = event->term >= follower.current_term();
                        if (success)
                        {
                                if (event->term > follower.current_term())
                                {
                                        follower.set_current_term(event->term);
                                        follower.set_voted_for(std::nullopt);
                                }
                                follower.set_role(NodeRole::follower);
                                follower.clear_votes();
                                if (follower.election_timer_generation() == std::numeric_limits<std::uint64_t>::max() || !send_election_timeout(*event->scheduler, *event->nodes, *event->network_name, event->election_timeout_min, event->election_timeout_max, event->seed, event->follower_id, follower.election_timer_generation() + 1))
                                {
                                        return false;
                                }
                                follower.increment_election_timer_generation();
                        }

                        std::chrono::milliseconds delay{};
                        if (!config::base_delay(*event->network_name, event->follower_id, event->leader_id, delay))
                        {
                                return false;
                        }
                        auto response = std::make_unique<AppendEntriesResponseEvent>(event->scheduler->now() + delay, follower.current_term(), event->leader_id, event->follower_id, success, *event->scheduler, *event->nodes, *event->network_name, event->election_timeout_min, event->election_timeout_max, event->seed);
                        return event->scheduler->schedule(std::move(response));
                }

                if (base_event.id == scheduler::EventId::append_entries_response)
                {
                        const auto* event = dynamic_cast<const AppendEntriesResponseEvent*>(&base_event);
                        if (!event || event->leader_id < 0 || event->follower_id < 0 || event->leader_id == event->follower_id || static_cast<std::size_t>(event->leader_id) >= event->nodes->size() || static_cast<std::size_t>(event->follower_id) >= event->nodes->size())
                        {
                                return false;
                        }

                        auto& leader = (*event->nodes)[static_cast<std::size_t>(event->leader_id)];
                        if (event->term > leader.current_term())
                        {
                                leader.set_current_term(event->term);
                                leader.set_role(NodeRole::follower);
                                leader.set_voted_for(std::nullopt);
                                leader.clear_votes();
                        }
                        return true;
                }

                std::cerr << "Unknown AppendEntries event id\n";
                return false;
        }
}
