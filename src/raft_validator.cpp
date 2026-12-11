#include "raft_validator.hpp"

#include <algorithm>
#include <map>
#include <string_view>
#include <utility>

namespace raftsim {
        namespace {
                bool valid_snapshot(std::span<const NodeState> nodes)
                {
                        return !nodes.empty() && std::in_range<NodeId>(nodes.size() - 1) &&
                                std::ranges::all_of(nodes, [](const NodeState& node)
                                {
                                        return node.commit_index() <= node.log().size();
                                });
                }

                bool same_entry(const NodeState::LogEntry& lhs, const NodeState::LogEntry& rhs) noexcept
                {
                        return lhs.term == rhs.term && lhs.command == rhs.command;
                }
        }

        bool RaftValidator::observe(std::span<const NodeState> nodes)
        {
                if (!valid_snapshot(nodes) || (node_count_ != 0 && nodes.size() != node_count_))
                {
                        return false;
                }
                node_count_ = nodes.size();

                for (std::size_t id = 0; id < nodes.size(); ++id)
                {
                        const auto& node = nodes[id];
                        if (node.role() == NodeRole::leader)
                        {
                                const auto leader_id = static_cast<NodeId>(id);
                                const auto [leader, inserted] = leaders_by_term_.try_emplace(node.current_term(), leader_id);
                                if (!inserted && leader->second != leader_id)
                                {
                                        election_safety_passed_ = false;
                                }
                        }

                        const auto committed = std::span{node.log()}.first(static_cast<std::size_t>(node.commit_index()));
                        const auto overlap = std::min(committed.size(), committed_prefix_.size());
                        if (!std::ranges::equal(committed.first(overlap), std::span{committed_prefix_}.first(overlap), same_entry))
                        {
                                committed_log_consistency_passed_ = false;
                        }
                        for (const auto& entry : committed.subspan(overlap))
                        {
                                committed_prefix_.push_back(entry);
                        }
                }
                return true;
        }

        bool RaftValidator::validate(
                std::span<const NodeState> nodes,
                std::span<const NodeId> live_nodes,
                std::span<const std::string> expected_commands,
                RaftValidationResult& out
        ) const
        {
                if (nodes.size() != node_count_ || !valid_snapshot(nodes))
                {
                        return false;
                }

                std::vector<bool> seen(nodes.size());
                std::size_t matching_nodes{};
                bool live_committed_logs_consistent = !live_nodes.empty();
                for (const auto id : live_nodes)
                {
                        if (id < 0 || static_cast<std::size_t>(id) >= nodes.size() || seen[static_cast<std::size_t>(id)])
                        {
                                return false;
                        }
                        const auto index = static_cast<std::size_t>(id);
                        seen[index] = true;
                        const auto& log = nodes[index].log();
                        const bool matches = log.size() >= committed_prefix_.size() &&
                                std::ranges::equal(std::span{log}.first(committed_prefix_.size()), committed_prefix_, same_entry);
                        if (matches)
                        {
                                ++matching_nodes;
                        }
                        live_committed_logs_consistent &= matches && nodes[index].commit_index() == committed_prefix_.size();
                }

                bool expected_writes_passed = expected_commands.size() == committed_prefix_.size();
                if (expected_writes_passed)
                {
                        std::map<std::string_view, std::size_t> remaining;
                        for (const auto& command : expected_commands)
                        {
                                ++remaining[command];
                        }
                        for (const auto& entry : committed_prefix_)
                        {
                                const auto command = remaining.find(entry.command);
                                if (command == remaining.end())
                                {
                                        expected_writes_passed = false;
                                        break;
                                }
                                if (--command->second == 0)
                                {
                                        remaining.erase(command);
                                }
                        }
                }

                out = {
                        .committed_entries = static_cast<std::uint64_t>(committed_prefix_.size()),
                        .election_safety_passed = election_safety_passed_,
                        .committed_log_consistency_passed = committed_log_consistency_passed_,
                        .majority_replication_passed = matching_nodes > nodes.size() / 2,
                        .expected_writes_passed = expected_writes_passed,
                        .live_committed_logs_consistent = committed_log_consistency_passed_ && live_committed_logs_consistent
                };
                return true;
        }
}
