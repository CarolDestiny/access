#include "append_entries_event.hpp"

#include "client_write_event.hpp"
#include "election_timeout_event.hpp"
#include "network_delay.hpp"

#include <algorithm>
#include <cstddef>
#include <iostream>
#include <limits>
#include <memory>
#include <utility>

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
                auto& leader = nodes[static_cast<std::size_t>(leader_id)];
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
                        event->scheduler->note("ignored: heartbeat timer belongs to an old role or term");
                        return true;
                }
                for (NodeId follower = 0; follower < static_cast<NodeId>(event->nodes->size()); ++follower)
                {
                        if (follower == event->leader_id)
                        {
                                continue;
                        }
                        const auto& leader_state = (*event->nodes)[static_cast<std::size_t>(event->leader_id)];
                        const auto follower_index = static_cast<std::size_t>(follower);
                        const auto next_index = leader_state.next_index().size() == event->nodes->size() ? leader_state.next_index()[follower_index] : static_cast<std::uint64_t>(leader_state.log().size()) + 1;
                        const auto previous_index = next_index - 1;
                        std::uint64_t previous_term{};
                        if (!leader_state.log_term(previous_index, previous_term))
                        {
                                return false;
                        }
                        std::vector<NodeState::LogEntry> entries;
                        if (next_index <= leader_state.log().size())
                        {
                                entries.assign(leader_state.log().begin() + static_cast<std::ptrdiff_t>(next_index - 1), leader_state.log().end());
                        }
                        if (!send_append_entries(*event->scheduler, *event->nodes, *event->network_name, event->election_timeout_min, event->election_timeout_max, event->seed, event->leader_id, follower, event->term, previous_index, previous_term, std::move(entries), leader_state.commit_index()))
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
                std::uint64_t seed,
                std::uint64_t previous_index,
                std::uint64_t previous_term,
                std::vector<NodeState::LogEntry> entries,
                std::uint64_t leader_commit
        ) : scheduler::Event{scheduler::EventId::append_entries_request, at, scheduler, nodes, network_name, election_timeout_min, election_timeout_max, seed}, term{term}, leader_id{leader_id}, follower_id{follower_id}, previous_index{previous_index}, previous_term{previous_term}, entries{std::move(entries)}, leader_commit{leader_commit}
        {
        }

        AppendEntriesResponseEvent::AppendEntriesResponseEvent(
                scheduler::SimTime at,
                std::uint64_t term,
                NodeId leader_id,
                NodeId follower_id,
                bool success,
                std::uint64_t match_index,
                scheduler::Scheduler& scheduler,
                std::vector<NodeState>& nodes,
                const std::string& network_name,
                std::chrono::milliseconds election_timeout_min,
                std::chrono::milliseconds election_timeout_max,
                std::uint64_t seed
        ) noexcept : scheduler::Event{scheduler::EventId::append_entries_response, at, scheduler, nodes, network_name, election_timeout_min, election_timeout_max, seed}, term{term}, leader_id{leader_id}, follower_id{follower_id}, success{success}, match_index{match_index}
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
                std::uint64_t term,
                std::uint64_t previous_index,
                std::uint64_t previous_term,
                std::vector<NodeState::LogEntry> entries,
                std::uint64_t leader_commit
        )
        {
                if (leader_id < 0 || follower_id < 0 || leader_id == follower_id || static_cast<std::size_t>(leader_id) >= nodes.size() || static_cast<std::size_t>(follower_id) >= nodes.size())
                {
                        return false;
                }
                auto& leader = nodes[static_cast<std::size_t>(leader_id)];
                if (leader.role() != NodeRole::leader || leader.current_term() != term)
                {
                        return false;
                }

                std::uint64_t expected_previous_term{};
                if (previous_index > leader.log().size() || leader_commit > leader.log().size() || !leader.log_term(previous_index, expected_previous_term) || expected_previous_term != previous_term || previous_index + entries.size() > leader.log().size())
                {
                        return false;
                }
                std::chrono::milliseconds delay{};
                if (!network_delay::delivery_delay(network_name, leader_id, follower_id, scheduler.network_random(), delay) ||
                        delay > scheduler::SimTime::max() - scheduler.now())
                {
                        return false;
                }
                auto event = std::make_unique<AppendEntriesRequestEvent>(scheduler.now() + delay, term, leader_id, follower_id, scheduler, nodes, network_name, election_timeout_min, election_timeout_max, seed, previous_index, previous_term, std::move(entries), leader_commit);
                event->feedback = leader.ack_feedback(leader_id, follower_id, scheduler.now());
                if (!event->entries.empty())
                {
                        event->ack_delay = leader.ack_delay(follower_id);
                }
                return scheduler.schedule(std::move(event));
        }

        AckTimeoutEvent::AckTimeoutEvent(scheduler::SimTime deadline, const AppendEntriesRequestEvent& request) noexcept
                : scheduler::Event{scheduler::EventId::ack_timeout, deadline, *request.scheduler, *request.nodes,
                        *request.network_name, request.election_timeout_min, request.election_timeout_max, request.seed},
                  follower_id{request.follower_id}, leader_id{request.leader_id}, term{request.term}
        {
        }

        static bool send_ack(const scheduler::Event& event, NodeId leader, NodeId follower, std::uint64_t term,
                bool success, std::uint64_t index, scheduler::SimTime request_elapsed)
        {
                scheduler::SimTime delay{};
                if (!network_delay::delivery_delay(*event.network_name, follower, leader, event.scheduler->network_random(), delay) ||
                        delay > scheduler::SimTime::max() - event.scheduler->now())
                {
                        return false;
                }
                auto response = std::make_unique<AppendEntriesResponseEvent>(event.scheduler->now() + delay, term, leader,
                        follower, success, index, *event.scheduler, *event.nodes, *event.network_name,
                        event.election_timeout_min, event.election_timeout_max, event.seed);
                response->request_elapsed = request_elapsed;
                return event.scheduler->schedule(std::move(response));
        }

        static bool flush_ack(const scheduler::Event& event, NodeState& follower, NodeId id)
        {
                const auto ack = *follower.pending_ack();
                follower.set_pending_ack(std::nullopt);
                if (event.scheduler->observer())
                {
                        event.scheduler->note("cumulative ACK requests=" + std::to_string(ack.count) +
                                " match_index=" + std::to_string(ack.match_index));
                }
                // Exclude the deliberate wait, but retain queueing beyond the deadline.
                const auto elapsed = ack.request_processed - ack.request_sent +
                        std::max(scheduler::SimTime::zero(), event.scheduler->now() - std::max(ack.deadline, ack.request_processed));
                return send_ack(event, ack.leader, id, ack.term, true, ack.match_index, elapsed);
        }

        static bool acknowledge(const AppendEntriesRequestEvent& event, NodeState& follower, std::uint64_t index)
        {
                const auto now = event.scheduler->now();
                const auto& pending = follower.pending_ack();
                auto wait = event.entries.empty() ? scheduler::SimTime::zero() : event.ack_delay;
                if (event.feedback)
                {
                        const auto& hint = follower.accept_feedback(*event.feedback);
                        const auto prefix = pending ? std::max(index, pending->match_index) : index;
                        const auto gain = hint.gain(prefix);
                        if (!hint.busy || hint.stalled)
                        {
                                wait = scheduler::SimTime::zero();
                        }
                        else if (hint.expedite(prefix))
                        {
                                wait /= 2;
                        }
                        if (event.scheduler->observer())
                        {
                                event.scheduler->note("ACK policy epoch=" + std::to_string(hint.epoch) +
                                        " busy=" + std::to_string(hint.busy) + " stalled=" + std::to_string(hint.stalled) +
                                        " boundary=" + std::to_string(hint.boundary) + " highest_other=" + std::to_string(hint.highest_other) +
                                        (hint.priority ? " priority=" + std::to_string(*hint.priority) : "") +
                                        (hint.severe ? " severe=" + std::to_string(*hint.severe) : "") +
                                        (hint.joint.has_value() ? " joint=" + std::to_string(*hint.joint) +
                                                " pair=" + std::to_string(hint.top_pair) + " shared=" + std::to_string(hint.shared_suffix(prefix)) +
                                                " utility=" + std::to_string(hint.utility(prefix)) : "") +
                                        " gain=" + std::to_string(gain) + " budget=" + std::to_string(wait.count()));
                        }
                }
                if (!pending && wait == scheduler::SimTime::zero())
                {
                        return send_ack(event, event.leader_id, event.follower_id, event.term, true, index, now - event.enqueued_at);
                }
                if (wait > scheduler::SimTime::max() - now)
                {
                        return false;
                }
                auto ack = pending.value_or(NodeState::PendingAck{event.term, event.leader_id, index, now + wait,
                        event.enqueued_at, now, 0});
                ++ack.count;
                if (index >= ack.match_index)
                {
                        ack.match_index = index;
                        ack.request_sent = event.enqueued_at;
                        ack.request_processed = now;
                }
                ack.deadline = std::min(ack.deadline, now + wait);
                const bool arm = !pending || ack.deadline < pending->deadline;
                follower.set_pending_ack(ack);
                constexpr unsigned max_requests = 16;
                if (ack.deadline <= now || ack.count >= max_requests)
                {
                        return flush_ack(event, follower, event.follower_id);
                }
                if (arm && event.scheduler->observer())
                {
                        event.scheduler->note("deferred ACK deadline=" + std::to_string(ack.deadline.count()));
                }
                return !arm || event.scheduler->schedule(std::make_unique<AckTimeoutEvent>(ack.deadline, event));
        }

        bool handle_append_entries(const scheduler::Event& base_event)
        {
                if (!base_event.scheduler || !base_event.nodes || !base_event.network_name)
                {
                        return false;
                }

                if (base_event.id == scheduler::EventId::ack_timeout)
                {
                        const auto* event = dynamic_cast<const AckTimeoutEvent*>(&base_event);
                        if (!event || static_cast<std::size_t>(event->follower_id) >= event->nodes->size())
                        {
                                return false;
                        }
                        auto& follower = (*event->nodes)[event->follower_id];
                        const auto& ack = follower.pending_ack();
                        if (!ack || ack->term != event->term || ack->leader != event->leader_id || ack->deadline != event->at)
                        {
                                event->scheduler->note("ignored stale ACK timeout");
                                return true;
                        }
                        return flush_ack(*event, follower, event->follower_id);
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
                        std::uint64_t matched_index = event->previous_index;
                        if (success)
                        {
                                if (event->term > follower.current_term())
                                {
                                        follower.set_current_term(event->term);
                                        follower.set_voted_for(std::nullopt);
                                }
                                follower.set_role(NodeRole::follower);
                                follower.set_leader_hint(event->leader_id);
                                follower.clear_votes();
                                if (!respond_to_pending_client_writes(*event, event->follower_id))
                                {
                                        return false;
                                }
                                if (follower.election_timer_generation() == std::numeric_limits<std::uint64_t>::max() || !send_election_timeout(*event->scheduler, *event->nodes, *event->network_name, event->election_timeout_min, event->election_timeout_max, event->seed, event->follower_id, follower.election_timer_generation() + 1))
                                {
                                        return false;
                                }
                                follower.increment_election_timer_generation();

                                std::uint64_t local_previous_term{};
                                const bool has_previous = follower.log_term(event->previous_index, local_previous_term);
                                success = has_previous && local_previous_term == event->previous_term;
                                if (success)
                                {
                                        const auto old_size = follower.log().size();
                                        std::size_t matching{};
                                        if (event->scheduler->observer())
                                        {
                                                while (matching < event->entries.size() && event->previous_index + matching < old_size &&
                                                        follower.log()[event->previous_index + matching].term == event->entries[matching].term)
                                                {
                                                        ++matching;
                                                }
                                        }
                                        success = follower.append_entries(event->previous_index, event->entries);
                                        if (success && event->scheduler->observer() && matching < event->entries.size())
                                        {
                                                const auto first = event->previous_index + matching + 1;
                                                if (first <= old_size)
                                                {
                                                        event->scheduler->note("truncated log indexes " + std::to_string(first) + ".." + std::to_string(old_size));
                                                }
                                                event->scheduler->note("appended log indexes " + std::to_string(first) + ".." + std::to_string(follower.log().size()));
                                        }
                                        if (!success)
                                        {
                                                event->scheduler->note("AppendEntries rejected: incoming entries conflict with committed log");
                                        }
                                }
                                else if (event->scheduler->observer())
                                {
                                        event->scheduler->note(has_previous ? "AppendEntries rejected: previous log term mismatch; local_term=" + std::to_string(local_previous_term) :
                                                "AppendEntries rejected: previous log index missing");
                                }
                                if (success)
                                {
                                        matched_index = event->previous_index + static_cast<std::uint64_t>(event->entries.size());
                                        const auto previous_commit = follower.commit_index();
                                        const auto commit_index = std::min(event->leader_commit, matched_index);
                                        if (commit_index > previous_commit)
                                        {
                                                success = follower.set_commit_index(commit_index);
                                        }
                                        if (event->scheduler->observer())
                                        {
                                                event->scheduler->note("AppendEntries matched through index " + std::to_string(matched_index));
                                        }
                                }
                        }
                        else
                        {
                                event->scheduler->note("AppendEntries rejected: stale request term");
                        }

                        if (!success)
                        {
                                return send_ack(*event, event->leader_id, event->follower_id, follower.current_term(), false, matched_index, {});
                        }
                        return acknowledge(*event, follower, matched_index);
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
                                const bool was_leader = leader.role() == NodeRole::leader;
                                leader.set_current_term(event->term);
                                leader.set_role(NodeRole::follower);
                                leader.set_voted_for(std::nullopt);
                                leader.clear_votes();
                                if (was_leader)
                                {
                                        const auto generation = leader.election_timer_generation();
                                        if (generation == std::numeric_limits<std::uint64_t>::max() || !send_election_timeout(*event->scheduler, *event->nodes, *event->network_name, event->election_timeout_min, event->election_timeout_max, event->seed, event->leader_id, generation + 1))
                                        {
                                                return false;
                                        }
                                        leader.increment_election_timer_generation();
                                }
                                return respond_to_pending_client_writes(*event, event->leader_id);
                        }
                        if (leader.role() != NodeRole::leader || leader.current_term() != event->term)
                        {
                                event->scheduler->note("ignored: AppendEntries response belongs to an old role or term");
                                return true;
                        }

                        if (leader.next_index().size() != event->nodes->size())
                        {
                                leader.initialize_replication_progress(event->nodes->size());
                        }
                        auto next_index = leader.next_index()[static_cast<std::size_t>(event->follower_id)];
                        if (event->success)
                        {
                                if (event->match_index > leader.log().size())
                                {
                                        return false;
                                }
                                leader.observe_ack(event->follower_id, event->request_elapsed + (event->scheduler->now() - event->enqueued_at));
                                const auto current_match = leader.match_index().size() == event->nodes->size() ? leader.match_index()[static_cast<std::size_t>(event->follower_id)] : 0;
                                if (event->success && event->match_index < current_match)
                                {
                                        if (event->scheduler->observer())
                                        {
                                                event->scheduler->note("ignored stale success response: match_index=" + std::to_string(event->match_index) + " current_match=" + std::to_string(current_match));
                                        }
                                        return true;
                                }
                                if (event->match_index > current_match)
                                {
                                        if (event->scheduler->observer())
                                        {
                                                event->scheduler->note("follower " + std::to_string(event->follower_id) + " match_index " + std::to_string(current_match) + "->" + std::to_string(event->match_index));
                                        }
                                        if (!leader.set_match_index(event->follower_id, event->match_index))
                                        {
                                                return false;
                                        }
                                }
                                if (event->match_index < leader.log().size())
                                {
                                        next_index = event->match_index + 1;
                                }
                                else
                                {
                                        next_index = static_cast<std::uint64_t>(leader.log().size()) + 1;
                                }
                                const auto old_next = leader.next_index()[static_cast<std::size_t>(event->follower_id)];
                                if (event->scheduler->observer() && next_index != old_next)
                                {
                                        event->scheduler->note("next_index " + std::to_string(old_next) + "->" + std::to_string(next_index));
                                }
                                if (!leader.set_next_index(event->follower_id, next_index))
                                {
                                        return false;
                                }

                                const auto previous_commit = leader.commit_index();
                                for (std::uint64_t index = leader.commit_index() + 1; index <= leader.log().size(); ++index)
                                {
                                        std::size_t replicated = 1;
                                        for (std::size_t node = 0; node < event->nodes->size(); ++node)
                                        {
                                                if (node != static_cast<std::size_t>(event->leader_id) && leader.match_index().size() == event->nodes->size() && leader.match_index()[node] >= index)
                                                {
                                                        ++replicated;
                                                }
                                        }
                                        if (replicated > event->nodes->size() / 2 && leader.log()[static_cast<std::size_t>(index - 1)].term == leader.current_term())
                                        {
                                                (void)leader.set_commit_index(index);
                                        }
                                }
                                if (event->scheduler->observer() && leader.commit_index() > previous_commit)
                                {
                                        const auto committed = leader.commit_index();
                                        std::string quorum = std::to_string(event->leader_id);
                                        for (std::size_t node = 0; node < leader.match_index().size(); ++node)
                                        {
                                                if (node != static_cast<std::size_t>(event->leader_id) && leader.match_index()[node] >= committed)
                                                {
                                                        quorum += ',' + std::to_string(node);
                                                }
                                        }
                                        for (auto index = previous_commit + 1; index <= committed; ++index)
                                        {
                                                event->scheduler->note("leader committed index=" + std::to_string(index) +
                                                        " command=" + leader.log()[index - 1].command + " quorum_through=" +
                                                        std::to_string(committed) + " quorum_nodes=" + quorum);
                                        }
                                }
                                if (!respond_to_pending_client_writes(*event, event->leader_id))
                                {
                                        return false;
                                }
                        }
                        else if (next_index > 1)
                        {
                                --next_index;
                                if (event->scheduler->observer())
                                {
                                        event->scheduler->note("replication rejected; next_index " + std::to_string(next_index + 1) + "->" + std::to_string(next_index));
                                }
                                if (!leader.set_next_index(event->follower_id, next_index))
                                {
                                        return false;
                                }
                        }

                        if (event->success && event->match_index < leader.log().size())
                        {
                                const auto previous_index = next_index - 1;
                                std::uint64_t previous_term{};
                                if (!leader.log_term(previous_index, previous_term))
                                {
                                        return false;
                                }
                                std::vector<NodeState::LogEntry> entries(leader.log().begin() + static_cast<std::ptrdiff_t>(next_index - 1), leader.log().end());
                                return send_append_entries(*event->scheduler, *event->nodes, *event->network_name, event->election_timeout_min, event->election_timeout_max, event->seed, event->leader_id, event->follower_id, leader.current_term(), previous_index, previous_term, std::move(entries), leader.commit_index());
                        }
                        if (!event->success)
                        {
                                const auto previous_index = next_index - 1;
                                std::uint64_t previous_term{};
                                if (!leader.log_term(previous_index, previous_term))
                                {
                                        return false;
                                }
                                std::vector<NodeState::LogEntry> entries;
                                if (next_index <= leader.log().size())
                                {
                                        entries.assign(leader.log().begin() + static_cast<std::ptrdiff_t>(next_index - 1), leader.log().end());
                                }
                                return send_append_entries(*event->scheduler, *event->nodes, *event->network_name, event->election_timeout_min, event->election_timeout_max, event->seed, event->leader_id, event->follower_id, leader.current_term(), previous_index, previous_term, std::move(entries), leader.commit_index());
                        }
                        return true;
                }

                std::cerr << "Unknown AppendEntries event id\n";
                return false;
        }
}
