#include "workload_write_event.hpp"

#include "client_write_event.hpp"
#include "config.hpp"

#include <filesystem>
#include <fstream>
#include <iostream>
#include <memory>
#include <random>
#include <sstream>
#include <stdexcept>
#include <string>
#include <system_error>
#include <vector>

namespace {
        using raftsim::NodeRole;
        using raftsim::NodeState;
        using raftsim::scheduler::Event;
        using raftsim::scheduler::Scheduler;
        using raftsim::scheduler::SimTime;

        void check(bool passed, const char* message)
        {
                if (!passed)
                {
                        throw std::runtime_error(message);
                }
        }

        class ConfigFixture {
        public:
                ConfigFixture()
                {
                        const auto root = std::filesystem::temp_directory_path();
                        std::random_device random;
                        for (int attempt = 0; attempt < 16; ++attempt)
                        {
                                std::ostringstream name;
                                name << "raftsim-workload-write-test-" << std::hex << random() << random();
                                path_ = root / name.str();
                                if (std::filesystem::create_directory(path_))
                                {
                                        break;
                                }
                        }
                        if (path_.empty())
                        {
                                throw std::runtime_error("could not create test configuration directory");
                        }

                        const auto file = path_ / "config.json";
                        std::ofstream output{file, std::ios::binary};
                        output.exceptions(std::ios::failbit | std::ios::badbit);
                        output << R"json({
    "cluster": {"nodes": 5, "seed": 7, "election_timeout_ms": [10, 11], "heartbeat_interval_ms": 5},
    "networks": {"uniform": {"delay_ms": 1, "jitter_ms": 0}},
    "scenarios": {"test": {"network": "uniform", "workload": {"writes": 1, "interval_ms": 1}, "max_time_ms": 100, "faults": []}}
})json";
                        output.close();
                        check(raftsim::config::onload({.path = file.string()}), "load workload event test configuration");
                }

                ConfigFixture(const ConfigFixture&) = delete;
                ConfigFixture& operator=(const ConfigFixture&) = delete;

                ~ConfigFixture()
                {
                        const auto unloaded = raftsim::config::unload();
                        (void)unloaded;
                        std::error_code error;
                        std::filesystem::remove_all(path_, error);
                }

        private:
                std::filesystem::path path_;
        };

        void check_workload_write_targets_current_leader_without_requeue()
        {
                Scheduler scheduler;
                std::vector<NodeState> nodes(3);
                nodes[0].set_role(NodeRole::leader);
                nodes[0].set_current_term(4);
                nodes[0].initialize_replication_progress(nodes.size());
                const std::string network_name{"uniform"};
                check(scheduler.schedule(std::make_unique<Event>(raftsim::scheduler::EventId::stop, SimTime{5})), "schedule clock advancement event");
                std::unique_ptr<Event> event;
                check(scheduler.pop_next(event), "advance scheduler clock");

                check(raftsim::events::send_workload_write(scheduler, nodes, network_name, SimTime{10}, SimTime{11}, 7, SimTime{5}, 21, "write-21", raftsim::events::WorkloadTarget::current_leader), "schedule workload write");
                check(!raftsim::events::send_workload_write(scheduler, nodes, network_name, SimTime{10}, SimTime{11}, 7, SimTime{4}, 22, "write-22", raftsim::events::WorkloadTarget::current_leader), "reject workload event in the past");
                check(!raftsim::events::send_workload_write(scheduler, nodes, network_name, SimTime{10}, SimTime{11}, 7, SimTime{6}, 23, "", raftsim::events::WorkloadTarget::current_leader), "reject empty workload command");

                check(scheduler.pop_next(event) && event->id == raftsim::scheduler::EventId::workload_write, "pop workload write event");
                const auto* workload = dynamic_cast<const raftsim::events::WorkloadWriteEvent*>(event.get());
                check(workload && workload->request_id == 21 && workload->command == "write-21", "workload event owns request data");
                check(raftsim::events::handle_workload_write(*event), "handle workload write event");
                check(nodes[0].log().size() == 1 && nodes[0].log()[0].command == "write-21", "write reaches the colocated leader in the same handler");
                check(scheduler.pop_next(event) && event->id == raftsim::scheduler::EventId::append_entries_request, "only replication events are enqueued after workload handling");
        }

        void check_workload_write_uses_network_delay_for_remote_leader()
        {
                Scheduler scheduler;
                std::vector<NodeState> nodes(3);
                nodes[2].set_role(NodeRole::leader);
                nodes[2].set_current_term(4);
                const std::string network_name{"uniform"};
                check(raftsim::events::send_workload_write(scheduler, nodes, network_name, SimTime{10}, SimTime{11}, 7, SimTime{5}, 21, "write-21"), "schedule workload for remote Leader");
                std::unique_ptr<Event> event;
                check(scheduler.pop_next(event) && raftsim::events::handle_workload_write(*event), "resolve Leader at workload time");
                check(nodes[2].log().empty(), "remote Leader has not received the request yet");
                check(scheduler.pop_next(event) && event->id == raftsim::scheduler::EventId::client_write && event->at == SimTime{6}, "deliver request after cross-node delay");
                check(raftsim::events::handle_client_write(*event) && nodes[2].log().size() == 1, "remote Leader appends on delivery");
        }

        void check_workload_write_without_leader_is_not_appended()
        {
                Scheduler scheduler;
                std::vector<NodeState> nodes(3);
                const std::string network_name{"uniform"};
                check(raftsim::events::send_workload_write(scheduler, nodes, network_name, SimTime{10}, SimTime{11}, 7, SimTime{5}, 1, "write-1", raftsim::events::WorkloadTarget::current_leader), "schedule workload without leader");
                std::unique_ptr<Event> event;
                check(scheduler.pop_next(event), "pop workload without leader");
                check(raftsim::events::handle_workload_write(*event), "handle workload without leader");
                check(!scheduler.pop_next(event), "no client request is requeued when no leader exists");
                for (const auto& node : nodes)
                {
                        check(node.log().empty(), "no node appends before a leader is elected");
                }
        }
}

int main()
{
        try
        {
                ConfigFixture config;
                check_workload_write_targets_current_leader_without_requeue();
                check_workload_write_uses_network_delay_for_remote_leader();
                check_workload_write_without_leader_is_not_appended();
                return 0;
        }
        catch (const std::exception& error)
        {
                std::cerr << "Workload write event test failed: " << error.what() << '\n';
                return 1;
        }
}
