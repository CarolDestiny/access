#pragma once

#include "node_state.hpp"
#include "types.hpp"

#include <cstddef>
#include <cstdint>
#include <map>
#include <span>
#include <string>
#include <vector>

namespace raftsim {
        struct RaftValidationResult;
        class RaftValidator;
}

struct raftsim::RaftValidationResult {
        std::uint64_t committed_entries{};
        bool election_safety_passed{};
        bool committed_log_consistency_passed{};
        bool majority_replication_passed{};
        bool expected_writes_passed{};
        bool live_committed_logs_consistent{};
};

class raftsim::RaftValidator {
public:
        // Use one validator per run. Observe after each event; node IDs are indices in nodes.
        // Return false for invalid input. Safety violations are retained for validate().
        [[nodiscard]] bool observe(
                std::span<const NodeState> nodes
        );

        // Observe the final snapshot before validating it. Only live nodes count toward a
        // majority of the configured cluster; their stored entries need not be locally committed.
        // Expected commands must match the committed commands with the same multiplicities.
        // Return false for invalid input, not for a failed check; inspect out for check results.
        [[nodiscard]] bool validate(
                std::span<const NodeState> nodes,
                std::span<const NodeId> live_nodes,
                std::span<const std::string> expected_commands,
                RaftValidationResult& out
        ) const;

private:
        std::size_t node_count_{};
        std::map<std::uint64_t, NodeId> leaders_by_term_;
        std::vector<NodeState::LogEntry> committed_prefix_;
        bool election_safety_passed_{true};
        bool committed_log_consistency_passed_{true};
};
