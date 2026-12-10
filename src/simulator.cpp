#include "simulator.hpp"

#include "config.hpp"
#include "election_timeout_event.hpp"

#include <cstddef>
#include <iostream>
#include <limits>
#include <memory>
#include <optional>
#include <random>
#include <typeinfo>
#include <utility>

namespace raftsim {
        class Simulator::StopEvent final : public scheduler::Event {
        public:
                explicit StopEvent(scheduler::SimTime at) noexcept : Event{at}
                {
                }
        };

        bool Simulator::init(std::string_view scenario_name)
        {
                initialized_ = false;
                std::string_view network_name;
                std::uint64_t workload_writes{};
                std::chrono::milliseconds workload_interval{};
                std::chrono::milliseconds max_time{};
                std::chrono::milliseconds election_timeout_min{};
                std::chrono::milliseconds election_timeout_max{};
                std::uint64_t seed{};
                int node_count{};

                if (!config::get_scenario_network(scenario_name, network_name) || !config::get_workload_writes(scenario_name, workload_writes) || !config::get_workload_interval(scenario_name, workload_interval) || !config::get_max_time(scenario_name, max_time) || !config::get_election_timeout_range(election_timeout_min, election_timeout_max) || !config::get_seed(seed) || !config::get_node_count(node_count))
                {
                        return false;
                }

                scenario_name_ = scenario_name;
                network_name_ = network_name;
                workload_writes_ = workload_writes;
                workload_interval_ = workload_interval;
                max_time_ = max_time;
                election_timeout_min_ = election_timeout_min;
                election_timeout_max_ = election_timeout_max;
                seed_ = seed;
                scheduler_ = scheduler::Scheduler{};
                nodes_.assign(static_cast<std::size_t>(node_count), NodeState{});

                for (NodeId node = 0; node < node_count; ++node)
                {
                        if (!schedule_election_timeout(node, nodes_[static_cast<std::size_t>(node)].election_timer_generation))
                        {
                                return false;
                        }
                }

                auto stop_event = std::make_unique<StopEvent>(max_time_);
                if (!scheduler_.schedule(std::move(stop_event)))
                {
                        return false;
                }

                initialized_ = true;
                return true;
        }

        bool Simulator::exec()
        {
                if (!initialized_)
                {
                        return false;
                }

                scheduler::EventPtr event;
                while (scheduler_.pop_next(event))
                {
                        switch (dispatch(*event))
                        {
                                case DispatchResult::continue_loop:
                                        break;
                                case DispatchResult::stop_loop:
                                        return true;
                                case DispatchResult::failure:
                                        return false;
                        }
                }

                std::cerr << "Event queue became empty before the stop event\n";
                return false;
        }

        Simulator::DispatchResult Simulator::dispatch(const scheduler::Event& event)
        {
                if (const auto* stop_event = dynamic_cast<const StopEvent*>(&event))
                {
                        return handle_stop(*stop_event);
                }
                if (const auto* election_timeout_event = dynamic_cast<const events::ElectionTimeoutEvent*>(&event))
                {
                        return handle_election_timeout(*election_timeout_event);
                }

                std::cerr << "Unknown simulator event type: " << typeid(event).name() << '\n';
                return DispatchResult::failure;
        }

        Simulator::DispatchResult Simulator::handle_election_timeout(const events::ElectionTimeoutEvent& event)
        {
                if (event.node < 0 || static_cast<std::size_t>(event.node) >= nodes_.size())
                {
                        std::cerr << "Election timeout references an invalid node\n";
                        return DispatchResult::failure;
                }

                const auto node_index = static_cast<std::size_t>(event.node);
                if (event.generation != nodes_[node_index].election_timer_generation)
                {
                        return DispatchResult::continue_loop;
                }

                if (nodes_[node_index].current_term == std::numeric_limits<std::uint64_t>::max())
                {
                        std::cerr << "Election term overflow for node " << event.node << '\n';
                        return DispatchResult::failure;
                }

                ++nodes_[node_index].current_term;
                nodes_[node_index].role = NodeRole::candidate;
                nodes_[node_index].voted_for = event.node;

                std::cerr << "Node " << event.node << " started election for term " << nodes_[node_index].current_term << " at " << event.at.count() << " ms\n";
                return DispatchResult::continue_loop;
        }

        bool Simulator::schedule_election_timeout(NodeId node, std::uint64_t generation)
        {
                if (node < 0 || static_cast<std::size_t>(node) >= nodes_.size())
                {
                        return false;
                }

                const auto seed = seed_ + static_cast<std::uint64_t>(node) * 0x9E3779B97F4A7C15ULL + generation;
                std::mt19937_64 random{seed};
                const auto min_count = election_timeout_min_.count();
                const auto max_count = election_timeout_max_.count();
                std::uniform_int_distribution<std::chrono::milliseconds::rep> distribution{min_count, max_count};
                const auto delay = std::chrono::milliseconds{distribution(random)};
                const auto at = scheduler_.now() + delay;

                auto event = std::make_unique<events::ElectionTimeoutEvent>(at, node, generation);
                return scheduler_.schedule(std::move(event));
        }

        Simulator::DispatchResult Simulator::handle_stop(const StopEvent& event)
        {
                (void)event;
                return DispatchResult::stop_loop;
        }
}
