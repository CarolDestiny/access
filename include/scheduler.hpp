#pragma once

#include <chrono>
#include <cstdint>
#include <deque>
#include <functional>
#include <memory>
#include <optional>
#include <random>
#include <span>
#include <string>
#include <string_view>
#include <vector>

namespace raftsim {
        class NodeState;
}

namespace raftsim::scheduler {
        using SimTime = std::chrono::milliseconds;
        enum class EventId : std::uint32_t;
        struct Event;
        using EventPtr = std::unique_ptr<Event>;
        class ScheduleObserver;
        class Scheduler;
}

enum class raftsim::scheduler::EventId : std::uint32_t
{
        stop = 0,
        election_timeout = 1,
        request_vote_request = 2,
        request_vote_response = 3,
        append_entries_request = 4,
        append_entries_response = 5,
        heartbeat_timeout = 6,
        client_write = 7,
        workload_write = 8,
        client_write_response = 9,
        leader_crash = 10,
        node_crash = 11,
        ack_timeout = 12
};

struct raftsim::scheduler::Event {
        Event(raftsim::scheduler::EventId event_id, raftsim::scheduler::SimTime event_at) noexcept : id{event_id}, at{event_at}
        {
        }
        Event(
                raftsim::scheduler::EventId event_id,
                raftsim::scheduler::SimTime event_at,
                raftsim::scheduler::Scheduler& event_scheduler,
                std::vector<raftsim::NodeState>& event_nodes
        ) noexcept : id{event_id}, at{event_at}, scheduler{&event_scheduler}, nodes{&event_nodes}
        {
        }
        Event(
                raftsim::scheduler::EventId event_id,
                raftsim::scheduler::SimTime event_at,
                raftsim::scheduler::Scheduler& event_scheduler,
                std::vector<raftsim::NodeState>& event_nodes,
                const std::string& event_network_name,
                std::chrono::milliseconds timeout_min,
                std::chrono::milliseconds timeout_max,
                std::uint64_t event_seed
        ) noexcept : id{event_id}, at{event_at}, scheduler{&event_scheduler}, nodes{&event_nodes}, network_name{&event_network_name}, election_timeout_min{timeout_min}, election_timeout_max{timeout_max}, seed{event_seed}
        {
        }
        virtual ~Event() = default;

        const raftsim::scheduler::EventId id;
        const raftsim::scheduler::SimTime at;
        raftsim::scheduler::Scheduler* scheduler{};
        std::vector<raftsim::NodeState>* nodes{};
        const std::string* network_name{};
        std::chrono::milliseconds election_timeout_min{};
        std::chrono::milliseconds election_timeout_max{};
        std::uint64_t seed{};
        std::uint64_t sequence{};
        std::optional<std::uint64_t> parent_sequence;
        SimTime enqueued_at{};
        std::optional<SimTime> capacity_service;
};

class raftsim::scheduler::ScheduleObserver {
public:
        virtual ~ScheduleObserver() = default;
        virtual void scheduled(const Event& event) = 0;
        virtual void begin_event(const Event& event, std::uint64_t handled, std::span<const NodeState> nodes) = 0;
        virtual void note(std::string_view detail) = 0;
        virtual void end_event(const Event& event, bool success, bool stopped, std::span<const NodeState> nodes) = 0;
        virtual void finish(std::string_view outcome) = 0;
};

class raftsim::scheduler::Scheduler {
public:
        Scheduler() = default;
        explicit Scheduler(std::uint64_t seed) : network_random_{seed}
        {
        }

        [[nodiscard]] bool schedule(EventPtr event);
        [[nodiscard]] bool pop_next(EventPtr& out);
        void limit_nodes(std::size_t count, unsigned limit, std::function<int(const Event&)> recipient,
                std::function<int()> leader, unsigned boosted_limit);
        [[nodiscard]] bool capacity_limited() const noexcept;
        [[nodiscard]] SimTime now() const noexcept;
        [[nodiscard]] std::mt19937_64& network_random() noexcept;
        void set_observer(ScheduleObserver* observer) noexcept;
        [[nodiscard]] ScheduleObserver* observer() const noexcept;
        void note(std::string_view detail) const;

private:
        struct LaterEvent;
        struct NodeQueue;

        struct NodeQueue {
                NodeQueue() = default;
                NodeQueue(const NodeQueue&) = delete;
                NodeQueue& operator=(const NodeQueue&) = delete;
                NodeQueue(NodeQueue&&) noexcept = default;
                NodeQueue& operator=(NodeQueue&&) noexcept = default;

                std::deque<EventPtr> waiting;
                SimTime used_at{};
                unsigned used{};
        };

        [[nodiscard]] unsigned node_limit(std::size_t node) const noexcept;
        void pop_arrival(EventPtr& out);
        void take_service(std::size_t node, EventPtr& out);

        struct LaterEvent {
                [[nodiscard]] bool operator()(const EventPtr& lhs, const EventPtr& rhs) const noexcept;
        };

        SimTime now_{};
        std::uint64_t next_sequence_{};
        std::vector<EventPtr> events_;
        std::mt19937_64 network_random_;
        ScheduleObserver* observer_{};
        std::optional<std::uint64_t> last_popped_sequence_;
        std::vector<NodeQueue> node_queues_;
        std::function<int(const Event&)> recipient_;
        std::function<int()> leader_;
        std::optional<std::size_t> boosted_node_;
        unsigned limit_{};
        unsigned boosted_limit_{};
        bool boost_checked_{};
};
