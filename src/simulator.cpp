#include "simulator.hpp"

#include "config.hpp"

#include <iostream>
#include <memory>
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

                if (!config::get_scenario_network(scenario_name, network_name) || !config::get_workload_writes(scenario_name, workload_writes) || !config::get_workload_interval(scenario_name, workload_interval) || !config::get_max_time(scenario_name, max_time))
                {
                        return false;
                }

                scenario_name_ = scenario_name;
                network_name_ = network_name;
                workload_writes_ = workload_writes;
                workload_interval_ = workload_interval;
                max_time_ = max_time;
                scheduler_ = scheduler::Scheduler{};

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

                std::cerr << "Unknown simulator event type: " << typeid(event).name() << '\n';
                return DispatchResult::failure;
        }

        Simulator::DispatchResult Simulator::handle_stop(const StopEvent& event)
        {
                (void)event;
                return DispatchResult::stop_loop;
        }
}
