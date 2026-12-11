#pragma once

#include <chrono>
#include <cstdint>
#include <memory>
#include <random>
#include <string>
#include <vector>

namespace raftsim {
        class NodeState;
}

namespace raftsim::scheduler {
        using SimTime = std::chrono::milliseconds;
        enum class EventId : std::uint32_t;
        struct Event;
        using EventPtr = std::unique_ptr<Event>;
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
        node_crash = 11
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
};

class raftsim::scheduler::Scheduler {
public:
        Scheduler() = default;
        explicit Scheduler(std::uint64_t seed) : network_random_{seed}
        {
        }

        [[nodiscard]] bool schedule(EventPtr event);
        [[nodiscard]] bool pop_next(EventPtr& out) noexcept;
        [[nodiscard]] SimTime now() const noexcept;
        [[nodiscard]] std::mt19937_64& network_random() noexcept;

private:
        struct QueuedEvent;
        struct LaterEvent;

        struct QueuedEvent {
                EventPtr event;
                std::uint64_t sequence{};
        };

        struct LaterEvent {
                [[nodiscard]] bool operator()(const QueuedEvent& lhs, const QueuedEvent& rhs) const noexcept;
        };

        SimTime now_{};
        std::uint64_t next_sequence_{};
        std::vector<QueuedEvent> events_;
        std::mt19937_64 network_random_;
};
