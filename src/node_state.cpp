#include "node_state.hpp"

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
                }
        }

        void NodeState::set_current_term(std::uint64_t term) noexcept
        {
                if (current_term_ != term)
                {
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

        void NodeState::initialize_replication_progress(std::size_t node_count)
        {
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
