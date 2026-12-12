#pragma once

#include "node_state.hpp"
#include "scheduler.hpp"

#include <cstddef>
#include <cstdint>
#include <iosfwd>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

namespace raftsim {
        class EventLog;
}

class raftsim::EventLog final : public scheduler::ScheduleObserver {
public:
        explicit EventLog(std::ostream& output);

        void scheduled(const scheduler::Event& event) override;
        void begin_event(const scheduler::Event& event, std::uint64_t handled, std::span<const NodeState> nodes) override;
        void note(std::string_view detail) override;
        void end_event(const scheduler::Event& event, bool success, bool stopped, std::span<const NodeState> nodes) override;
        void finish(std::string_view outcome) override;

private:
        struct NodeSnapshot {
                NodeRole role;
                std::uint64_t term;
                std::uint64_t commit_index;
                std::size_t log_size;
        };

        [[nodiscard]] std::string describe(const scheduler::Event& event) const;
        void print_time(scheduler::SimTime time);
        void print_snapshot_changes(std::span<const NodeState> nodes);

        std::ostream& output_;
        std::vector<NodeSnapshot> before_;
        std::vector<std::string> scheduled_during_event_;
        std::optional<scheduler::SimTime> current_time_;
        std::uint64_t handled_{};
        bool event_open_{};
};
