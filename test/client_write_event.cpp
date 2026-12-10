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
                                name << "raftsim-client-write-test-" << std::hex << random() << random();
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
                        check(raftsim::config::onload({.path = file.string()}), "load client write test configuration");
                }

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

        void check_client_write_is_appended_by_leader()
        {
                Scheduler scheduler;
                std::vector<NodeState> nodes(3);
                nodes[1].set_role(NodeRole::leader);
                nodes[1].set_current_term(4);

                const std::string network_name{"uniform"};
                check(raftsim::events::send_client_write(scheduler, nodes, network_name, SimTime{10}, SimTime{11}, 7, 1, 12, "write-12"), "schedule client write request");
                check(!raftsim::events::send_client_write(scheduler, nodes, network_name, SimTime{10}, SimTime{11}, 7, -1, 13, "write-13"), "reject invalid leader id");
                check(!raftsim::events::send_client_write(scheduler, nodes, network_name, SimTime{10}, SimTime{11}, 7, 1, 14, ""), "reject empty command");

                std::unique_ptr<Event> event;
                check(scheduler.pop_next(event) && event->id == raftsim::scheduler::EventId::client_write, "pop client write request");
                const auto* write = dynamic_cast<const raftsim::events::ClientWriteEvent*>(event.get());
                check(write && write->leader_id == 1 && write->request_id == 12 && write->command == "write-12", "request owns its target and command");
                check(raftsim::events::handle_client_write(*event), "handle client write request");
                check(nodes[1].log().size() == 1 && nodes[1].log()[0].term == 4 && nodes[1].log()[0].command == "write-12", "leader appends command in current term");
                check(nodes[1].commit_index() == 0, "client append does not commit before replication acknowledgements");
                check(scheduler.pop_next(event) && event->id == raftsim::scheduler::EventId::append_entries_request, "leader schedules replication to a follower");
                check(nodes[0].log().empty() && nodes[2].log().empty(), "AppendEntries messages are independently scheduled for followers");

                nodes[0].set_role(NodeRole::follower);
                check(raftsim::events::send_client_write(scheduler, nodes, network_name, SimTime{10}, SimTime{11}, 7, 0, 15, "write-15"), "schedule request to follower id");
                while (scheduler.pop_next(event) && event->id != raftsim::scheduler::EventId::client_write)
                {
                }
                check(static_cast<bool>(event), "pop request delivered to follower");
                check(raftsim::events::handle_client_write(*event), "ignore request if target is not leader");
                check(nodes[0].log().empty(), "non-leader does not append a client request");

                Event malformed{raftsim::scheduler::EventId::client_write, scheduler.now(), scheduler, nodes, network_name, SimTime{10}, SimTime{11}, 7};
                check(!raftsim::events::handle_client_write(malformed), "reject base event with mismatched derived type");
        }
}

int main()
{
        try
        {
                ConfigFixture config;
                check_client_write_is_appended_by_leader();
                return 0;
        }
        catch (const std::exception& error)
        {
                std::cerr << "Client write event test failed: " << error.what() << '\n';
                return 1;
        }
}
