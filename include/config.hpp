#pragma once

#include "types.hpp"

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <span>
#include <string>
#include <string_view>

namespace raftsim::config {
        struct Set;
        enum class FaultType;

        [[nodiscard]] bool get_node_count(int& out) noexcept;
        [[nodiscard]] bool get_seed(std::uint64_t& out) noexcept;
        [[nodiscard]] bool get_election_timeout_range(
                std::chrono::milliseconds& min_out,
                std::chrono::milliseconds& max_out
        ) noexcept;
        [[nodiscard]] bool get_heartbeat_interval(std::chrono::milliseconds& out) noexcept;

        [[nodiscard]] bool base_delay(
                std::string_view network,
                NodeId from,
                NodeId to,
                std::chrono::milliseconds& out
        ) noexcept;
        [[nodiscard]] bool get_jitter(std::string_view network, std::chrono::milliseconds& out) noexcept;

        // Scenario indices follow name order. Views remain valid until the next successful load or unload.
        [[nodiscard]] bool get_scenario_count(std::size_t& out) noexcept;
        [[nodiscard]] bool get_scenario_name(std::size_t index, std::string_view& out) noexcept;
        [[nodiscard]] bool get_scenario_network(std::string_view scenario, std::string_view& out) noexcept;
        [[nodiscard]] bool get_workload_writes(std::string_view scenario, std::uint64_t& out) noexcept;
        [[nodiscard]] bool get_workload_interval(std::string_view scenario, std::chrono::milliseconds& out) noexcept;
        [[nodiscard]] bool get_max_time(std::string_view scenario, std::chrono::milliseconds& out) noexcept;

        // Fault indices follow JSON array order. Inapplicable fields leave the outputs unchanged.
        [[nodiscard]] bool get_fault_count(std::string_view scenario, std::size_t& out) noexcept;
        [[nodiscard]] bool get_fault_type(std::string_view scenario, std::size_t index, FaultType& out) noexcept;
        [[nodiscard]] bool get_fault_at(std::string_view scenario, std::size_t index, std::chrono::milliseconds& out) noexcept;
        [[nodiscard]] bool get_fault_after_committed_writes(std::string_view scenario, std::size_t index, std::uint64_t& out) noexcept;
        [[nodiscard]] bool get_fault_node(std::string_view scenario, std::size_t index, NodeId& out) noexcept;
        // Group views remain valid until the next successful load or unload.
        [[nodiscard]] bool get_fault_groups(std::string_view scenario, std::size_t index, std::span<const NodeId>& first, std::span<const NodeId>& second) noexcept;
        [[nodiscard]] bool get_fault_duration(std::string_view scenario, std::size_t index, std::chrono::milliseconds& out) noexcept;

        [[nodiscard]] bool onload(Set set) noexcept;
        [[nodiscard]] bool unload() noexcept;
}

struct raftsim::config::Set {
        std::string path;
};

enum class raftsim::config::FaultType
{
        crash_node,
        crash_leader,
        partition
};
