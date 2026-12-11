#include "raft_validator.hpp"

#include <array>
#include <iostream>
#include <stdexcept>
#include <string>
#include <utility>

namespace {
        using raftsim::NodeId;
        using raftsim::NodeRole;
        using raftsim::NodeState;
        using raftsim::RaftValidationResult;
        using raftsim::RaftValidator;

        void check(bool passed, const char* message)
        {
                if (!passed)
                {
                        throw std::runtime_error(message);
                }
        }

        void add_entry(NodeState& node, std::uint64_t term, std::string command)
        {
                check(node.append_log_entry({term, std::move(command)}), "append test entry");
        }

        void check_majority_and_expected_writes()
        {
                std::array<NodeState, 5> nodes;
                for (const auto id : {0, 1, 2})
                {
                        add_entry(nodes[id], 1, "first");
                        add_entry(nodes[id], 1, "second");
                }
                check(nodes[0].set_commit_index(2), "commit on the Leader only");
                add_entry(nodes[0], 1, "uncommitted");
                RaftValidator validator;
                check(validator.observe(nodes), "observe committed Leader and lagging followers");

                const std::array<std::string, 2> expected{"second", "first"};
                const std::array<NodeId, 4> live{0, 1, 2, 3};
                RaftValidationResult result;
                check(validator.validate(nodes, live, expected, result), "validate the final snapshot");
                check(result.committed_entries == 2 && result.election_safety_passed &&
                        result.committed_log_consistency_passed && result.majority_replication_passed &&
                        result.expected_writes_passed && !result.live_committed_logs_consistent,
                        "majority replication does not imply convergence of all live committed prefixes");

                check(nodes[1].set_commit_index(2) && nodes[2].set_commit_index(2), "advance the followers' commits");
                const std::array<NodeId, 3> caught_up{0, 1, 2};
                check(validator.observe(nodes) && validator.validate(nodes, caught_up, expected, result) &&
                        result.live_committed_logs_consistent, "all live committed prefixes match despite an uncommitted tail");

                const std::array<NodeId, 3> reduced_live{0, 1, 3};
                const std::array<std::string, 2> duplicate{"first", "first"};
                check(validator.validate(nodes, reduced_live, duplicate, result), "report checks rather than rejecting a valid call");
                check(result.committed_entries == 2 && !result.majority_replication_passed &&
                        !result.expected_writes_passed, "exclude dead copies and detect a same-count command mismatch");
        }

        void check_violations_survive_later_observations()
        {
                std::array<NodeState, 3> nodes;
                nodes[0].set_current_term(2);
                nodes[0].set_role(NodeRole::leader);
                add_entry(nodes[0], 1, "first");
                check(nodes[0].set_commit_index(1), "commit the first log");
                RaftValidator validator;
                check(validator.observe(nodes), "observe the first Leader");

                nodes[0] = NodeState{};
                nodes[1].set_current_term(2);
                nodes[1].set_role(NodeRole::leader);
                add_entry(nodes[1], 2, "first");
                check(nodes[1].set_commit_index(1), "commit conflicting term at the same index");
                check(validator.observe(nodes), "record violations without failing observation");

                nodes[1] = NodeState{};
                check(validator.observe(nodes), "observe after the violations are no longer visible");
                const std::array<NodeId, 3> live{0, 1, 2};
                const std::array<std::string, 1> expected{"first"};
                RaftValidationResult result;
                check(validator.validate(nodes, live, expected, result) && result.committed_entries == 1 &&
                        !result.election_safety_passed && !result.committed_log_consistency_passed &&
                        !result.majority_replication_passed, "preserve observed violations and committed history");
        }

        void check_invalid_input()
        {
                std::array<NodeState, 3> nodes;
                const std::array<NodeId, 3> live{0, 1, 2};
                RaftValidator validator;
                RaftValidationResult result{.committed_entries = 99};
                check(!validator.observe({}), "reject an empty cluster");
                check(!validator.validate(nodes, live, {}, result), "reject validation before observation");
                check(validator.observe(nodes), "observe an empty log on each node");
                check(!validator.observe(std::span{nodes}.first(2)), "reject a changed cluster size");
                const std::array<NodeId, 2> duplicate{0, 0};
                const std::array<NodeId, 1> negative{-1};
                const std::array<NodeId, 1> out_of_range{3};
                check(!validator.validate(nodes, duplicate, {}, result), "reject duplicate live nodes");
                check(!validator.validate(nodes, negative, {}, result), "reject negative node IDs");
                check(!validator.validate(nodes, out_of_range, {}, result), "reject out-of-range node IDs");
                check(result.committed_entries == 99, "leave the output unchanged on invalid input");
                check(validator.validate(nodes, live, {}, result) && result.committed_entries == 0 &&
                        result.majority_replication_passed && result.expected_writes_passed, "accept an empty committed prefix");
        }
}

int main()
{
        try
        {
                check_majority_and_expected_writes();
                check_violations_survive_later_observations();
                check_invalid_input();
                return 0;
        }
        catch (const std::exception& error)
        {
                std::cerr << "Raft validator test failed: " << error.what() << '\n';
                return 1;
        }
}
