#include "request_vote_event.hpp"

#include "config.hpp"

#include <exception>
#include <filesystem>
#include <fstream>
#include <iostream>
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
                                name << "raftsim-request-vote-test-" << std::hex << random() << random();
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

        void check_request_vote_flow()
        {
                Scheduler scheduler;
                std::vector<NodeState> nodes(5);
                const std::string network_name{"uniform"};
                nodes[0].set_role(NodeRole::candidate);
                nodes[0].set_current_term(1);
                nodes[0].set_voted_for(0);
                nodes[0].record_vote(0);

                check(raftsim::events::send_request_vote(scheduler, nodes, network_name, SimTime{10}, SimTime{10}, 5, 0, 1, 1), "send RequestVote request");
                check(!raftsim::events::send_request_vote(scheduler, nodes, network_name, SimTime{10}, SimTime{10}, 5, 0, 0, 1), "reject self-targeted request");
                check(!raftsim::events::send_request_vote(scheduler, nodes, network_name, SimTime{10}, SimTime{10}, 5, 0, 1, 2), "reject request for a different term");

                std::unique_ptr<Event> event;
                check(scheduler.pop_next(event) && event->id == raftsim::scheduler::EventId::request_vote_request, "pop RequestVote request");
                check(raftsim::events::handle_request_vote(*event), "handle RequestVote request");
                check(nodes[1].voted_for() == 0 && nodes[1].election_timer_generation() == 1, "voter grants one vote and resets timeout");

                check(scheduler.pop_next(event) && event->id == raftsim::scheduler::EventId::request_vote_response, "pop RequestVote response");
                std::unique_ptr<Event> timeout_event;
                check(scheduler.pop_next(timeout_event) && timeout_event->id == raftsim::scheduler::EventId::election_timeout, "voter timeout is rescheduled");
                check(raftsim::events::handle_request_vote(*event), "handle granted response");
                check(nodes[0].role() == NodeRole::candidate && nodes[0].votes_received().size() == 2, "candidate records the granted vote");

                check(raftsim::events::send_request_vote(scheduler, nodes, network_name, SimTime{10}, SimTime{10}, 5, 0, 2, 1), "send second RequestVote request");
                check(scheduler.pop_next(event) && event->id == raftsim::scheduler::EventId::request_vote_request, "pop second RequestVote request");
                check(raftsim::events::handle_request_vote(*event), "handle second RequestVote request");
                while (scheduler.pop_next(event) && event->id != raftsim::scheduler::EventId::request_vote_response)
                {
                }
                check(event && raftsim::events::handle_request_vote(*event), "handle second granted response");
                check(nodes[0].role() == NodeRole::leader, "candidate becomes leader after majority");
        }
}

int main()
{
        try
        {
                ConfigFixture config;
                check_request_vote_flow();
                return 0;
        }
        catch (const std::exception& error)
        {
                std::cerr << "RequestVote event test failed: " << error.what() << '\n';
                return 1;
        }
}
