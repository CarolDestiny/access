#include "append_entries_event.hpp"

#include "config.hpp"

#include <exception>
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
                                name << "raftsim-append-entries-test-" << std::hex << random() << random();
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
                        check(raftsim::config::onload({.path = file.string()}), "load event test configuration");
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

        void check_heartbeat_sends_one_request_per_follower()
        {
                Scheduler scheduler;
                std::vector<NodeState> nodes(4);
                const std::string network_name{"uniform"};
                nodes[2].set_role(NodeRole::leader);
                nodes[2].set_current_term(8);
                check(raftsim::events::send_heartbeat_timeout(scheduler, nodes, network_name, SimTime{10}, SimTime{11}, 7, SimTime{5}, 2, 8), "schedule immediate leader heartbeat");

                std::unique_ptr<Event> event;
                check(scheduler.pop_next(event) && event->id == raftsim::scheduler::EventId::heartbeat_timeout, "pop heartbeat timeout");
                check(raftsim::events::handle_heartbeat_timeout(*event), "handle heartbeat timeout");

                std::vector<raftsim::NodeId> targets;
                bool next_timeout_found = false;
                while (scheduler.pop_next(event))
                {
                        if (event->id == raftsim::scheduler::EventId::append_entries_request)
                        {
                                const auto* request = dynamic_cast<const raftsim::events::AppendEntriesRequestEvent*>(event.get());
                                check(request && request->leader_id == 2, "heartbeat request identifies the leader");
                                targets.push_back(request->follower_id);
                        }
                        else if (event->id == raftsim::scheduler::EventId::heartbeat_timeout)
                        {
                                const auto* next = dynamic_cast<const raftsim::events::HeartbeatTimeoutEvent*>(event.get());
                                check(next && next->at == SimTime{5} && next->term == 8, "next heartbeat follows configured interval");
                                next_timeout_found = true;
                        }
                }
                check(targets == std::vector<raftsim::NodeId>{0, 1, 3}, "heartbeat creates one request for each other follower");
                check(next_timeout_found, "heartbeat timeout is rescheduled");
        }

        void check_single_follower_request()
        {
                Scheduler scheduler;
                std::vector<NodeState> nodes(3);
                const std::string network_name{"uniform"};
                nodes[0].set_role(NodeRole::leader);
                nodes[0].set_current_term(3);
                nodes[1].set_current_term(2);
                nodes[2].set_current_term(1);

                check(raftsim::events::send_append_entries(scheduler, nodes, network_name, SimTime{10}, SimTime{11}, 7, 0, 1, 3), "send AppendEntries to one follower");
                check(!raftsim::events::send_append_entries(scheduler, nodes, network_name, SimTime{10}, SimTime{11}, 7, 0, 0, 3), "reject self-targeted AppendEntries");
                check(!raftsim::events::send_append_entries(scheduler, nodes, network_name, SimTime{10}, SimTime{11}, 7, 0, 2, 2), "reject request with mismatched leader term");

                std::unique_ptr<Event> event;
                check(scheduler.pop_next(event) && event->id == raftsim::scheduler::EventId::append_entries_request, "pop AppendEntries request");
                const auto* request = dynamic_cast<const raftsim::events::AppendEntriesRequestEvent*>(event.get());
                check(request && request->leader_id == 0 && request->follower_id == 1, "request names exactly one follower");
                check(raftsim::events::handle_append_entries(*event), "handle AppendEntries request");
                check(nodes[1].role() == NodeRole::follower && nodes[1].current_term() == 3 && nodes[1].election_timer_generation() == 1, "follower adopts leader term and resets timeout");
                check(nodes[2].current_term() == 1 && nodes[2].election_timer_generation() == 0, "other follower remains untouched");

                check(scheduler.pop_next(event) && event->id == raftsim::scheduler::EventId::append_entries_response, "pop AppendEntries response");
                const auto* response = dynamic_cast<const raftsim::events::AppendEntriesResponseEvent*>(event.get());
                check(response && response->success && response->follower_id == 1, "response acknowledges this follower");
                check(raftsim::events::handle_append_entries(*event), "handle AppendEntries response");
                check(nodes[0].role() == NodeRole::leader && nodes[0].current_term() == 3, "leader remains leader for same-term response");

                raftsim::events::AppendEntriesResponseEvent higher_term_response{scheduler.now(), 4, 0, 1, false, scheduler, nodes, network_name, SimTime{10}, SimTime{11}, 7};
                check(raftsim::events::handle_append_entries(higher_term_response), "handle response with newer term");
                check(nodes[0].role() == NodeRole::follower && nodes[0].current_term() == 4 && !nodes[0].voted_for(), "leader steps down on a newer term");
        }
}

int main()
{
        try
        {
                ConfigFixture config;
                check_heartbeat_sends_one_request_per_follower();
                check_single_follower_request();
                return 0;
        }
        catch (const std::exception& error)
        {
                std::cerr << "AppendEntries event test failed: " << error.what() << '\n';
                return 1;
        }
}
