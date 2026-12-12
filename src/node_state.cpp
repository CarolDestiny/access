#include "node_state.hpp"

#include <algorithm>
#include <utility>

namespace raftsim {
        NodeRole NodeState::role() const noexcept
        {
                return role_;
        }

        std::uint64_t NodeState::current_term() const noexcept
        {
                return current_term_;
        }

        const std::optional<NodeId>& NodeState::voted_for() const noexcept
        {
                return voted_for_;
        }

        std::uint64_t NodeState::election_timer_generation() const noexcept
        {
                return election_timer_generation_;
        }

        const std::set<NodeId>& NodeState::votes_received() const noexcept
        {
                return votes_received_;
        }

        const std::vector<NodeState::LogEntry>& NodeState::log() const noexcept
        {
                return log_;
        }

        std::uint64_t NodeState::commit_index() const noexcept
        {
                return commit_index_;
        }

        std::uint64_t NodeState::last_applied() const noexcept
        {
                return last_applied_;
        }

        const std::vector<std::uint64_t>& NodeState::next_index() const noexcept
        {
                return next_index_;
        }

        const std::vector<std::uint64_t>& NodeState::match_index() const noexcept
        {
                return match_index_;
        }

        const std::optional<NodeId>& NodeState::leader_hint() const noexcept
        {
                return leader_hint_;
        }

        void NodeState::set_leader_hint(NodeId leader) noexcept
        {
                if (leader_hint_ != leader)
                {
                        pending_ack_.reset();
                        feedback_ = {};
                }
                leader_hint_ = leader;
        }

        const std::deque<NodeState::PendingClientWrite>& NodeState::pending_client_writes() const noexcept
        {
                return pending_client_writes_;
        }

        void NodeState::record_client_write(PendingClientWrite write)
        {
                pending_client_writes_.push_back(write);
        }

        bool NodeState::pop_pending_client_write() noexcept
        {
                if (pending_client_writes_.empty())
                {
                        return false;
                }
                pending_client_writes_.pop_front();
                return true;
        }

        void NodeState::set_role(NodeRole role) noexcept
        {
                role_ = role;
                if (role != NodeRole::follower)
                {
                        leader_hint_.reset();
                        pending_ack_.reset();
                }
        }

        void NodeState::set_current_term(std::uint64_t term) noexcept
        {
                if (current_term_ != term)
                {
                        pending_ack_.reset();
                        ack_rtt_.clear();
                        feedback_ = {};
                        last_busy_.reset();
                        last_severe_.reset();
                        pending_since_.reset();
                        leader_hint_.reset();
                }
                current_term_ = term;
        }

        void NodeState::set_voted_for(std::optional<NodeId> node) noexcept
        {
                voted_for_ = node;
        }

        void NodeState::set_election_timer_generation(std::uint64_t generation) noexcept
        {
                election_timer_generation_ = generation;
        }

        void NodeState::increment_election_timer_generation() noexcept
        {
                ++election_timer_generation_;
        }

        void NodeState::clear_votes() noexcept
        {
                votes_received_.clear();
        }

        void NodeState::record_vote(NodeId node)
        {
                votes_received_.insert(node);
        }

        bool NodeState::append_log_entry(LogEntry entry)
        {
                if (log_.size() >= static_cast<std::size_t>(UINT64_MAX))
                {
                        return false;
                }
                log_.push_back(std::move(entry));
                return true;
        }

        bool NodeState::log_term(std::uint64_t index, std::uint64_t& term) const noexcept
        {
                if (index == 0)
                {
                        term = 0;
                        return true;
                }
                if (index > log_.size())
                {
                        return false;
                }
                term = log_[static_cast<std::size_t>(index - 1)].term;
                return true;
        }

        bool NodeState::append_entries(std::uint64_t previous_index, const std::vector<LogEntry>& entries)
        {
                if (previous_index > log_.size())
                {
                        return false;
                }
                std::size_t offset{};
                while (offset < entries.size())
                {
                        const auto index = previous_index + static_cast<std::uint64_t>(offset) + 1;
                        if (index > log_.size())
                        {
                                break;
                        }
                        if (log_[static_cast<std::size_t>(index - 1)].term != entries[offset].term)
                        {
                                if (index <= commit_index_)
                                {
                                        return false;
                                }
                                log_.resize(static_cast<std::size_t>(index - 1));
                                break;
                        }
                        ++offset;
                }
                for (; offset < entries.size(); ++offset)
                {
                        log_.push_back(entries[offset]);
                }
                return true;
        }

        bool NodeState::set_commit_index(std::uint64_t index) noexcept
        {
                if (index < commit_index_ || index > log_.size())
                {
                        return false;
                }
                commit_index_ = index;
                return true;
        }

        bool NodeState::set_last_applied(std::uint64_t index) noexcept
        {
                if (index < last_applied_ || index > commit_index_)
                {
                        return false;
                }
                last_applied_ = index;
                return true;
        }

        const std::optional<NodeState::PendingAck>& NodeState::pending_ack() const noexcept
        {
                return pending_ack_;
        }

        void NodeState::set_pending_ack(std::optional<PendingAck> ack) noexcept
        {
                pending_ack_ = ack;
        }

        void NodeState::configure_ack_delay(std::chrono::milliseconds limit, AckMode mode) noexcept
        {
                ack_limit_ = limit;
                ack_mode_ = mode;
        }

        bool NodeState::uses_cost() const noexcept
        {
                return ack_mode_ == AckMode::cost || ack_mode_ == AckMode::joint || ack_mode_ == AckMode::direct;
        }

        bool NodeState::uses_pressure() const noexcept
        {
                return ack_mode_ == AckMode::pressure || ack_mode_ == AckMode::quorum || ack_mode_ == AckMode::ranked || uses_cost();
        }

        void NodeState::observe_queue(std::chrono::milliseconds now, std::chrono::milliseconds arrival) noexcept
        {
                if (role_ == NodeRole::leader && uses_pressure() &&
                        now - arrival >= std::chrono::milliseconds{3})
                {
                        last_busy_ = now;
                        if (uses_cost() && now - arrival >= std::chrono::milliseconds{6})
                        {
                                last_severe_ = now;
                        }
                }
        }

        std::optional<NodeState::AckFeedback> NodeState::ack_feedback(NodeId leader, NodeId follower, std::chrono::milliseconds now)
        {
                if (!uses_pressure())
                {
                        return std::nullopt;
                }
                // A sustained lack of commit progress overrides batching until progress resumes.
                if (commit_index_ == log_.size())
                {
                        pending_since_.reset();
                }
                else if (!pending_since_ || observed_commit_ != commit_index_)
                {
                        pending_since_ = now;
                }
                observed_commit_ = commit_index_;
                AckFeedback hint{.epoch = ++feedback_.epoch,
                        .busy = last_busy_ && now - *last_busy_ < std::chrono::milliseconds{100},
                        .stalled = pending_since_ && now - *pending_since_ >= std::chrono::milliseconds{100}};
                const bool ranked = ack_mode_ == AckMode::ranked || uses_cost();
                if ((ack_mode_ == AckMode::quorum || ranked) && match_index_.size() == 5 && follower < 5)
                {
                        // Five voters: the Leader needs the second highest confirmed follower prefix.
                        std::uint64_t highest{};
                        unsigned ahead{};
                        for (NodeId peer = 0; peer < 5; ++peer)
                        {
                                if (peer == leader) continue;
                                const auto index = match_index_[peer];
                                hint.boundary = std::max(hint.boundary, std::min(highest, index));
                                highest = std::max(highest, index);
                                if (peer != follower)
                                {
                                        hint.highest_other = std::max(hint.highest_other, index);
                                        if (index > match_index_[follower] || (index == match_index_[follower] && peer < follower))
                                        {
                                                ++ahead;
                                        }
                                }
                        }
                        if (ranked)
                        {
                                // The second peer can complete a pair. When nobody is ahead, start the pair too.
                                hint.priority = ahead == 1 || (ahead == 0 && highest == hint.boundary);
                                if (ack_mode_ == AckMode::joint || ack_mode_ == AckMode::direct)
                                {
                                        hint.joint = ack_mode_ == AckMode::joint;
                                        hint.highest = highest;
                                        hint.top_pair = ahead < 2;
                                }
                                if (uses_cost())
                                {
                                        hint.severe = last_severe_ && now - *last_severe_ < std::chrono::milliseconds{100};
                                }
                        }
                }
                return hint;
        }

        std::uint64_t NodeState::AckFeedback::gain(std::uint64_t index) const noexcept
        {
                const auto possible = std::min(index, highest_other);
                return possible > boundary ? possible - boundary : 0;
        }

        std::uint64_t NodeState::AckFeedback::shared_suffix(std::uint64_t index) const noexcept
        {
                // Above the best confirmed prefix, two new follower ACKs are needed.
                return index > highest ? index - highest : 0;
        }

        int NodeState::AckFeedback::utility(std::uint64_t index) const noexcept
        {
                // Saturation protects score arithmetic without changing the sign decision.
                constexpr std::uint64_t cap = 1000000;
                const int direct = 4 * static_cast<int>(std::min(cap, gain(index)));
                const int shared = joint.value_or(false) ? 2 * static_cast<int>(std::min(cap, shared_suffix(index))) : 0;
                const int redundant = top_pair ? 0 : direct + shared;
                const int cost = severe.value_or(false) ? 3 : 1;
                return direct + shared - redundant - cost;
        }

        bool NodeState::AckFeedback::expedite(std::uint64_t index) const noexcept
        {
                if (joint.has_value()) return utility(index) > 0;
                if (!priority) return gain(index) > 0;
                if (!*priority || index <= boundary) return false;
                if (!severe) return true;
                if (*severe) return gain(index) >= 2;
                // A tied pair can advance together, but neither has an individual gain yet.
                return gain(index) > 0 || (highest_other == boundary && index - boundary >= 2);
        }

        const NodeState::AckFeedback& NodeState::accept_feedback(const AckFeedback& feedback) noexcept
        {
                if (feedback.epoch > feedback_.epoch)
                {
                        feedback_ = feedback;
                }
                return feedback_;
        }

        void NodeState::observe_ack(NodeId follower, std::chrono::milliseconds elapsed)
        {
                if (ack_mode_ != AckMode::rtt || static_cast<std::size_t>(follower) >= ack_rtt_.size())
                {
                        return;
                }
                auto& sample = ack_rtt_[follower];
                sample = sample ? *sample + (elapsed - *sample) / 2 : elapsed;
        }

        std::chrono::milliseconds NodeState::ack_delay(NodeId follower) const
        {
                if (ack_mode_ != AckMode::rtt)
                {
                        return ack_limit_;
                }
                if (static_cast<std::size_t>(follower) >= ack_rtt_.size() || !ack_rtt_[follower])
                {
                        return {};
                }
                std::vector<std::chrono::milliseconds> samples;
                for (const auto& sample : ack_rtt_)
                {
                        if (sample)
                        {
                                samples.push_back(*sample);
                        }
                }
                // Wait for every peer. The Leader itself needs no round trip.
                const auto required = ack_rtt_.size() / 2;
                if (!required || samples.size() + 1 != ack_rtt_.size())
                {
                        return {};
                }
                std::ranges::sort(samples);
                const auto slack = samples[required - 1] - *ack_rtt_[follower];
                return std::clamp(slack / 2, std::chrono::milliseconds::zero(), ack_limit_);
        }

        void NodeState::initialize_replication_progress(std::size_t node_count)
        {
                if (ack_mode_ == AckMode::rtt)
                {
                        ack_rtt_.assign(node_count, std::nullopt);
                }
                next_index_.assign(node_count, static_cast<std::uint64_t>(log_.size()) + 1);
                match_index_.assign(node_count, 0);
        }

        bool NodeState::set_next_index(NodeId node, std::uint64_t index) noexcept
        {
                if (node < 0 || static_cast<std::size_t>(node) >= next_index_.size() || index == 0 || index > static_cast<std::uint64_t>(log_.size()) + 1)
                {
                        return false;
                }
                next_index_[static_cast<std::size_t>(node)] = index;
                return true;
        }

        bool NodeState::set_match_index(NodeId node, std::uint64_t index) noexcept
        {
                if (node < 0 || static_cast<std::size_t>(node) >= match_index_.size() || index < match_index_[static_cast<std::size_t>(node)] || index > log_.size())
                {
                        return false;
                }
                match_index_[static_cast<std::size_t>(node)] = index;
                return true;
        }
}
