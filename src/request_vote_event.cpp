#include "request_vote_event.hpp"

#include "append_entries_event.hpp"
#include "client_write_event.hpp"
#include "config.hpp"
#include "election_timeout_event.hpp"
#include "network_delay.hpp"

#include <iostream>
#include <limits>
#include <memory>

namespace raftsim::events {
        RequestVoteRequestEvent::RequestVoteRequestEvent(
                scheduler::SimTime at,
                std::uint64_t term,
                NodeId candidate_id,
                NodeId target_id,
                std::uint64_t last_log_term,
                std::uint64_t last_log_index,
                scheduler::Scheduler& scheduler,
                std::vector<NodeState>& nodes,
                const std::string& network_name,
                std::chrono::milliseconds election_timeout_min,
                std::chrono::milliseconds election_timeout_max,
                std::uint64_t seed
        ) noexcept : scheduler::Event{scheduler::EventId::request_vote_request, at, scheduler, nodes, network_name, election_timeout_min, election_timeout_max, seed}, term{term}, candidate_id{candidate_id}, target_id{target_id}, last_log_term{last_log_term}, last_log_index{last_log_index}
        {
        }

        RequestVoteResponseEvent::RequestVoteResponseEvent(
                scheduler::SimTime at,
                std::uint64_t term,
                NodeId candidate_id,
                NodeId voter_id,
                bool vote_granted,
                scheduler::Scheduler& scheduler,
                std::vector<NodeState>& nodes,
                const std::string& network_name,
                std::chrono::milliseconds election_timeout_min,
                std::chrono::milliseconds election_timeout_max,
                std::uint64_t seed
        ) noexcept : scheduler::Event{scheduler::EventId::request_vote_response, at, scheduler, nodes, network_name, election_timeout_min, election_timeout_max, seed}, term{term}, candidate_id{candidate_id}, voter_id{voter_id}, vote_granted{vote_granted}
        {
        }

        bool send_request_vote(
                scheduler::Scheduler& scheduler,
                std::vector<NodeState>& nodes,
                const std::string& network_name,
                std::chrono::milliseconds election_timeout_min,
                std::chrono::milliseconds election_timeout_max,
                std::uint64_t seed,
                NodeId candidate_id,
                NodeId target_id,
                std::uint64_t term
        )
        {
                if (candidate_id < 0 || target_id < 0 || candidate_id == target_id || static_cast<std::size_t>(candidate_id) >= nodes.size() || static_cast<std::size_t>(target_id) >= nodes.size() || nodes[static_cast<std::size_t>(candidate_id)].current_term() != term)
                {
                        return false;
                }

                std::chrono::milliseconds delay{};
                if (!network_delay::delivery_delay(network_name, candidate_id, target_id, scheduler.network_random(), delay) ||
                        delay > scheduler::SimTime::max() - scheduler.now())
                {
                        return false;
                }
                const auto& log = nodes[static_cast<std::size_t>(candidate_id)].log();
                const auto last_log_term = log.empty() ? std::uint64_t{0} : log.back().term;
                const auto last_log_index = static_cast<std::uint64_t>(log.size());
                auto event = std::make_unique<RequestVoteRequestEvent>(scheduler.now() + delay, term, candidate_id, target_id, last_log_term, last_log_index, scheduler, nodes, network_name, election_timeout_min, election_timeout_max, seed);
                return scheduler.schedule(std::move(event));
        }

        bool handle_request_vote(const scheduler::Event& base_event)
        {
                if (!base_event.scheduler || !base_event.nodes || !base_event.network_name)
                {
                        return false;
                }

                if (base_event.id == scheduler::EventId::request_vote_request)
                {
                        const auto* event = dynamic_cast<const RequestVoteRequestEvent*>(&base_event);
                        if (!event || event->candidate_id < 0 || event->target_id < 0 || static_cast<std::size_t>(event->candidate_id) >= event->nodes->size() || static_cast<std::size_t>(event->target_id) >= event->nodes->size())
                        {
                                return false;
                        }

                        auto& voter = (*event->nodes)[static_cast<std::size_t>(event->target_id)];
                        const auto previous_term = voter.current_term();
                        bool vote_granted = false;
                        bool leader_stepped_down = false;
                        if (event->term > voter.current_term())
                        {
                                leader_stepped_down = voter.role() == NodeRole::leader;
                                voter.set_current_term(event->term);
                                voter.set_role(NodeRole::follower);
                                voter.set_voted_for(std::nullopt);
                                voter.clear_votes();
                                if (!respond_to_pending_client_writes(*event, event->target_id))
                                {
                                        return false;
                                }
                        }
                        const auto& log = voter.log();
                        const auto last_log_term = log.empty() ? std::uint64_t{0} : log.back().term;
                        const bool log_up_to_date = event->last_log_term > last_log_term ||
                                (event->last_log_term == last_log_term && event->last_log_index >= log.size());
                        const bool vote_not_already_cast = !voter.voted_for() || *voter.voted_for() == event->candidate_id;
                        if (event->term == voter.current_term() && log_up_to_date && vote_not_already_cast)
                        {
                                voter.set_voted_for(event->candidate_id);
                                vote_granted = true;
                        }
                        if (event->scheduler->observer())
                        {
                                const auto* decision = vote_granted ? "granted" : event->term < previous_term ? "stale_term" :
                                        !log_up_to_date ? "candidate_log_older" : "already_voted_for_another_candidate";
                                event->scheduler->note("vote decision=" + std::string{decision} +
                                        " prior_local_term=" + std::to_string(previous_term) +
                                        " local_log=(term=" + std::to_string(last_log_term) + ",index=" + std::to_string(log.size()) + ")" +
                                        (leader_stepped_down ? "; stepped down on higher term" : ""));
                        }
                        if (vote_granted || leader_stepped_down)
                        {
                                const auto generation = voter.election_timer_generation();
                                if (generation == std::numeric_limits<std::uint64_t>::max() || !send_election_timeout(*event->scheduler, *event->nodes, *event->network_name, event->election_timeout_min, event->election_timeout_max, event->seed, event->target_id, generation + 1))
                                {
                                        return false;
                                }
                                voter.increment_election_timer_generation();
                        }

                        std::chrono::milliseconds delay{};
                        if (!network_delay::delivery_delay(*event->network_name, event->target_id, event->candidate_id, event->scheduler->network_random(), delay) ||
                                delay > scheduler::SimTime::max() - event->scheduler->now())
                        {
                                return false;
                        }
                        auto response = std::make_unique<RequestVoteResponseEvent>(event->scheduler->now() + delay, voter.current_term(), event->candidate_id, event->target_id, vote_granted, *event->scheduler, *event->nodes, *event->network_name, event->election_timeout_min, event->election_timeout_max, event->seed);
                        return event->scheduler->schedule(std::move(response));
                }

                if (base_event.id == scheduler::EventId::request_vote_response)
                {
                        const auto* event = dynamic_cast<const RequestVoteResponseEvent*>(&base_event);
                        if (!event || event->candidate_id < 0 || event->voter_id < 0 || static_cast<std::size_t>(event->candidate_id) >= event->nodes->size() || static_cast<std::size_t>(event->voter_id) >= event->nodes->size())
                        {
                                return false;
                        }

                        auto& candidate = (*event->nodes)[static_cast<std::size_t>(event->candidate_id)];
                        if (event->term > candidate.current_term())
                        {
                                const bool was_leader = candidate.role() == NodeRole::leader;
                                candidate.set_current_term(event->term);
                                candidate.set_role(NodeRole::follower);
                                candidate.set_voted_for(std::nullopt);
                                candidate.clear_votes();
                                if (was_leader)
                                {
                                        const auto generation = candidate.election_timer_generation();
                                        if (generation == std::numeric_limits<std::uint64_t>::max() || !send_election_timeout(*event->scheduler, *event->nodes, *event->network_name, event->election_timeout_min, event->election_timeout_max, event->seed, event->candidate_id, generation + 1))
                                        {
                                                return false;
                                        }
                                        candidate.increment_election_timer_generation();
                                }
                                return respond_to_pending_client_writes(*event, event->candidate_id);
                        }
                        if (candidate.role() != NodeRole::candidate || candidate.current_term() != event->term || !event->vote_granted)
                        {
                                event->scheduler->note(!event->vote_granted ? "no vote counted: vote denied" : "ignored: candidate role or term no longer matches");
                                return true;
                        }
                        candidate.record_vote(event->voter_id);
                        if (candidate.votes_received().size() >= event->nodes->size() / 2 + 1)
                        {
                                candidate.set_role(NodeRole::leader);
                                candidate.initialize_replication_progress(event->nodes->size());
                                candidate.set_voted_for(event->candidate_id);
                                if (candidate.election_timer_generation() == std::numeric_limits<std::uint64_t>::max())
                                {
                                        return false;
                                }
                                candidate.increment_election_timer_generation();
                                std::chrono::milliseconds heartbeat_interval{};
                                if (!config::get_heartbeat_interval(heartbeat_interval) || !send_heartbeat_timeout(*event->scheduler, *event->nodes, *event->network_name, event->election_timeout_min, event->election_timeout_max, event->seed, heartbeat_interval, event->candidate_id, event->term))
                                {
                                        return false;
                                }
                                if (event->scheduler->observer())
                                {
                                        event->scheduler->note("elected Leader: quorum reached");
                                }
                                else
                                {
                                        std::cerr << "Node " << event->candidate_id << " became leader for term " << event->term << '\n';
                                }
                        }
                        return true;
                }

                return false;
        }
}
