#pragma once

#include "types.hpp"

#include <cstddef>
#include <cstdint>
#include <deque>
#include <optional>
#include <set>
#include <string>
#include <vector>

namespace raftsim {
        enum class NodeRole : std::uint8_t;
        class NodeState;
}

enum class raftsim::NodeRole : std::uint8_t
{
        follower,
        candidate,
        leader
};

class raftsim::NodeState {
public:
        struct LogEntry;
        struct PendingClientWrite;

        [[nodiscard]] NodeRole role() const noexcept;
        [[nodiscard]] std::uint64_t current_term() const noexcept;
        [[nodiscard]] const std::optional<NodeId>& voted_for() const noexcept;
        [[nodiscard]] std::uint64_t election_timer_generation() const noexcept;
        [[nodiscard]] const std::set<NodeId>& votes_received() const noexcept;
        [[nodiscard]] const std::vector<LogEntry>& log() const noexcept;
        [[nodiscard]] std::uint64_t commit_index() const noexcept;
        [[nodiscard]] std::uint64_t last_applied() const noexcept;
        [[nodiscard]] const std::vector<std::uint64_t>& next_index() const noexcept;
        [[nodiscard]] const std::vector<std::uint64_t>& match_index() const noexcept;

        void set_role(NodeRole role) noexcept;
        void set_current_term(std::uint64_t term) noexcept;
        void set_voted_for(std::optional<NodeId> node) noexcept;
        void set_election_timer_generation(std::uint64_t generation) noexcept;
        void increment_election_timer_generation() noexcept;
        void clear_votes() noexcept;
        void record_vote(NodeId node);

        [[nodiscard]] bool append_log_entry(LogEntry entry);
        [[nodiscard]] bool log_term(std::uint64_t index, std::uint64_t& term) const noexcept;
        [[nodiscard]] bool append_entries(std::uint64_t previous_index, const std::vector<LogEntry>& entries);
        [[nodiscard]] bool set_commit_index(std::uint64_t index) noexcept;
        [[nodiscard]] bool set_last_applied(std::uint64_t index) noexcept;

        void initialize_replication_progress(std::size_t node_count);
        [[nodiscard]] bool set_next_index(NodeId node, std::uint64_t index) noexcept;
        [[nodiscard]] bool set_match_index(NodeId node, std::uint64_t index) noexcept;

        [[nodiscard]] const std::optional<NodeId>& leader_hint() const noexcept;
        void set_leader_hint(NodeId leader) noexcept;
        [[nodiscard]] const std::deque<PendingClientWrite>& pending_client_writes() const noexcept;
        void record_client_write(PendingClientWrite write);
        [[nodiscard]] bool pop_pending_client_write() noexcept;

        struct LogEntry {
                std::uint64_t term{};
                std::string command;
        };

        struct PendingClientWrite {
                std::uint64_t log_index;
                std::uint64_t request_id;
                NodeId client_node;
        };

private:
        NodeRole role_{NodeRole::follower};
        std::uint64_t current_term_{};
        std::optional<NodeId> voted_for_;
        std::uint64_t election_timer_generation_{};
        std::set<NodeId> votes_received_;
        std::vector<LogEntry> log_;
        std::uint64_t commit_index_{};
        std::uint64_t last_applied_{};
        std::vector<std::uint64_t> next_index_;
        std::vector<std::uint64_t> match_index_;
        std::optional<NodeId> leader_hint_;
        std::deque<PendingClientWrite> pending_client_writes_;
};
