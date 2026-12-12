#include "election_timeout_event.hpp"

#include "append_entries_event.hpp"
#include "config.hpp"
#include "request_vote_event.hpp"

#include <iostream>
#include <limits>
#include <memory>
#include <random>

namespace raftsim::events {
        namespace {
                [[nodiscard]] bool schedule_election_timeout(ElectionTimeoutEvent const& event, NodeId node, std::uint64_t generation)
                {
                        if (node < 0 || static_cast<std::size_t>(node) >= event.nodes->size())
                        {
                                return false;
                        }

                        const auto derived_seed = event.seed + static_cast<std::uint64_t>(node) * 0x9E3779B97F4A7C15ULL + generation;
                        std::mt19937_64 random{derived_seed};
                        std::uniform_int_distribution<std::chrono::milliseconds::rep> distribution{event.election_timeout_min.count(), event.election_timeout_max.count()};
                        const auto at = event.scheduler->now() + std::chrono::milliseconds{distribution(random)};
                        auto next_event = std::make_unique<ElectionTimeoutEvent>(at, node, generation, *event.scheduler, *event.nodes, *event.network_name, event.election_timeout_min, event.election_timeout_max, event.seed);
                        return event.scheduler->schedule(std::move(next_event));
                }
        }

        bool send_election_timeout(
                scheduler::Scheduler& scheduler,
                std::vector<NodeState>& nodes,
                const std::string& network_name,
                std::chrono::milliseconds election_timeout_min,
                std::chrono::milliseconds election_timeout_max,
                std::uint64_t seed,
                NodeId node,
                std::uint64_t generation
        )
        {
                if (node < 0 || static_cast<std::size_t>(node) >= nodes.size())
                {
                        return false;
                }

                const auto derived_seed = seed + static_cast<std::uint64_t>(node) * 0x9E3779B97F4A7C15ULL + generation;
                std::mt19937_64 random{derived_seed};
                std::uniform_int_distribution<std::chrono::milliseconds::rep> distribution{election_timeout_min.count(), election_timeout_max.count()};
                const auto at = scheduler.now() + std::chrono::milliseconds{distribution(random)};
                auto event = std::make_unique<ElectionTimeoutEvent>(at, node, generation, scheduler, nodes, network_name, election_timeout_min, election_timeout_max, seed);
                return scheduler.schedule(std::move(event));
        }

        ElectionTimeoutEvent::ElectionTimeoutEvent(
                scheduler::SimTime at,
                NodeId node,
                std::uint64_t generation,
                scheduler::Scheduler& scheduler,
                std::vector<NodeState>& nodes,
                const std::string& network_name,
                std::chrono::milliseconds election_timeout_min,
                std::chrono::milliseconds election_timeout_max,
                std::uint64_t seed
        ) noexcept : scheduler::Event{scheduler::EventId::election_timeout, at, scheduler, nodes, network_name, election_timeout_min, election_timeout_max, seed}, node{node}, generation{generation}
        {
        }

        bool handle_election_timeout(const scheduler::Event& base_event)
        {
                const auto* event = dynamic_cast<const ElectionTimeoutEvent*>(&base_event);
                if (!event || !event->scheduler || !event->nodes || !event->network_name || event->node < 0 || static_cast<std::size_t>(event->node) >= event->nodes->size())
                {
                        std::cerr << "Election timeout references an invalid event or node\n";
                        return false;
                }

                auto& candidate = (*event->nodes)[static_cast<std::size_t>(event->node)];
                if (event->generation != candidate.election_timer_generation() || candidate.role() == NodeRole::leader)
                {
                        if (event->scheduler->observer())
                        {
                                event->scheduler->note("ignored: " + std::string{candidate.role() == NodeRole::leader ? "node is already Leader" : "stale election timer"} +
                                        "; current_generation=" + std::to_string(candidate.election_timer_generation()));
                        }
                        return true;
                }
                if (candidate.current_term() == std::numeric_limits<std::uint64_t>::max() || candidate.election_timer_generation() == std::numeric_limits<std::uint64_t>::max())
                {
                        return false;
                }

                candidate.set_current_term(candidate.current_term() + 1);
                candidate.set_role(NodeRole::candidate);
                candidate.set_voted_for(event->node);
                candidate.clear_votes();
                candidate.record_vote(event->node);
                candidate.increment_election_timer_generation();
                if (!schedule_election_timeout(*event, event->node, candidate.election_timer_generation()))
                {
                        return false;
                }

                if (event->scheduler->observer())
                {
                        event->scheduler->note("started election; cast self-vote");
                }
                else
                {
                        std::cerr << "Node " << event->node << " started election for term " << candidate.current_term() << " at " << event->at.count() << " ms\n";
                }
                if (candidate.votes_received().size() >= event->nodes->size() / 2 + 1)
                {
                        candidate.set_role(NodeRole::leader);
                        candidate.initialize_replication_progress(event->nodes->size());
                        std::chrono::milliseconds heartbeat_interval{};
                        return config::get_heartbeat_interval(heartbeat_interval) && send_heartbeat_timeout(*event->scheduler, *event->nodes, *event->network_name, event->election_timeout_min, event->election_timeout_max, event->seed, heartbeat_interval, event->node, candidate.current_term());
                }

                for (NodeId target = 0; target < static_cast<NodeId>(event->nodes->size()); ++target)
                {
                        if (target != event->node && !send_request_vote(*event->scheduler, *event->nodes, *event->network_name, event->election_timeout_min, event->election_timeout_max, event->seed, event->node, target, candidate.current_term()))
                        {
                                return false;
                        }
                }
                return true;
        }
}
