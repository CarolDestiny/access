#include "client_write_event.hpp"

#include "append_entries_event.hpp"
#include "config.hpp"
#include "network_delay.hpp"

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
    "networks": {
        "uniform": {"delay_ms": 1, "jitter_ms": 0},
        "with_jitter": {"latency_matrix_ms": [[0,3,4,4,4],[7,0,4,4,4],[4,4,0,4,4],[4,4,4,0,4],[4,4,4,4,0]], "jitter_ms": 2},
        "asymmetric": {"latency_matrix_ms": [[0,3,4,4,4],[7,0,4,4,4],[4,4,0,4,4],[4,4,4,0,4],[4,4,4,4,0]], "jitter_ms": 0}
    },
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
                check(write && write->target_id == 1 && write->request_id == 12 && write->command == "write-12" && write->at == SimTime{1}, "remote request owns its target and command and uses outbound delay");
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
                check(raftsim::events::handle_client_write(*event), "handle request sent to a follower");
                check(nodes[0].log().empty(), "non-leader does not append a client request");
                const auto request_time = scheduler.now();
                check(scheduler.pop_next(event), "pop failure response");
                const auto* response = dynamic_cast<const raftsim::events::ClientWriteResponseEvent*>(event.get());
                const auto* failure = response ? std::get_if<raftsim::events::ClientWriteFailure>(&response->result) : nullptr;
                check(response && response->request_id == 15 && response->at == request_time &&
                        failure && *failure == raftsim::events::ClientWriteFailure::leader_unknown,
                        "follower without a hint replies with leader_unknown");

                Event malformed{raftsim::scheduler::EventId::client_write, scheduler.now(), scheduler, nodes, network_name, SimTime{10}, SimTime{11}, 7};
                check(!raftsim::events::handle_client_write(malformed), "reject base event with mismatched derived type");
        }

        void check_jitter_on_both_directions()
        {
                using namespace raftsim::events;
                using raftsim::network_delay::delivery_delay;
                Scheduler scheduler{7};
                std::mt19937_64 expected_random{7};
                std::vector<NodeState> nodes(3);
                const std::string network_name{"with_jitter"};
                SimTime forward{}, reverse{};
                check(delivery_delay(network_name, 0, 1, expected_random, forward) &&
                        delivery_delay(network_name, 1, 0, expected_random, reverse), "sample expected delays in send order");
                check(send_client_write(scheduler, nodes, network_name, SimTime{10}, SimTime{11}, 7, 1, 19, "write-19"),
                        "schedule a remote write with jitter");
                std::unique_ptr<Event> event;
                check(scheduler.pop_next(event) && event->id == raftsim::scheduler::EventId::client_write && event->at == forward,
                        "request uses the outbound delay sample");
                check(handle_client_write(*event) && scheduler.pop_next(event) &&
                        event->id == raftsim::scheduler::EventId::client_write_response && event->at == forward + reverse,
                        "response uses a separate sample in the reverse direction");
                check(scheduler.network_random() == expected_random, "exactly one sample is taken for each remote send");
        }

        void check_leadership_loss_returns_failure()
        {
                using namespace raftsim::events;
                Scheduler scheduler;
                std::vector<NodeState> nodes(3);
                nodes[0].set_role(NodeRole::leader);
                nodes[0].set_current_term(4);
                const std::string network_name{"uniform"};
                check(send_client_write(scheduler, nodes, network_name, SimTime{10}, SimTime{11}, 7, 0, 17, "write-17"), "schedule a local write");
                std::unique_ptr<Event> event;
                check(scheduler.pop_next(event) && handle_client_write(*event), "append an uncommitted write");
                AppendEntriesResponseEvent higher_term{scheduler.now(), 5, 0, 1, false, 0,
                        scheduler, nodes, network_name, SimTime{10}, SimTime{11}, 7};
                check(handle_append_entries(higher_term), "step down on a higher-term response");
                check(scheduler.pop_next(event) && event->at == SimTime{0}, "deliver failure locally at the time of step-down");
                const auto* response = dynamic_cast<const ClientWriteResponseEvent*>(event.get());
                const auto* failure = response ? std::get_if<ClientWriteFailure>(&response->result) : nullptr;
                check(response && response->request_id == 17 && failure && *failure == ClientWriteFailure::leadership_lost,
                        "uncommitted write reports an unknown commit outcome");
                check(nodes[0].pending_client_writes().empty(), "step-down clears the pending response");
        }

        void check_redirect_then_commit_response()
        {
                using namespace raftsim::events;
                using raftsim::scheduler::EventId;
                Scheduler scheduler;
                std::vector<NodeState> nodes(3);
                nodes[1].set_role(NodeRole::leader);
                nodes[1].set_current_term(4);
                const std::string network_name{"asymmetric"};
                check(send_append_entries(scheduler, nodes, network_name, SimTime{10}, SimTime{11}, 7, 1, 0, 4, 0, 0, {}, 0), "schedule a heartbeat from Leader to Follower");
                std::unique_ptr<Event> event;
                check(scheduler.pop_next(event) && event->at == SimTime{7} && handle_append_entries(*event), "Follower learns Leader address from heartbeat");
                check(send_client_write(scheduler, nodes, network_name, SimTime{10}, SimTime{11}, 7, 0, 16, "write-16"), "send write to colocated Follower");
                check(scheduler.pop_next(event) && event->at == SimTime{7} && handle_client_write(*event), "handle local write at the current time");
                check(scheduler.pop_next(event) && event->at == SimTime{7}, "deliver local redirect without delay");
                const auto* response = dynamic_cast<const ClientWriteResponseEvent*>(event.get());
                const auto* redirect = response ? std::get_if<ClientWriteRedirect>(&response->result) : nullptr;
                check(redirect && redirect->leader_id == 1 && redirect->term == 4 && response->request_id == 16, "redirect uses the Leader learned from a heartbeat");
                check(handle_client_write_response(*event), "client resends the same write to the hinted Leader");

                std::optional<SimTime> commit_time;
                const ClientWriteResponseEvent* success = nullptr;
                while (scheduler.pop_next(event))
                {
                        if (event->id == EventId::client_write)
                        {
                                const auto* retry = dynamic_cast<const ClientWriteEvent*>(event.get());
                                check(retry && retry->at == SimTime{10} && retry->request_id == 16 && retry->command == "write-16", "retry preserves the request and uses client-to-Leader delay");
                                check(handle_client_write(*event) && nodes[1].commit_index() == 0, "appending the retried write does not commit it immediately");
                        }
                        else if (event->id == EventId::append_entries_request || event->id == EventId::append_entries_response)
                        {
                                check(handle_append_entries(*event), "process log replication");
                                if (nodes[1].commit_index() == 1 && !commit_time)
                                {
                                        commit_time = scheduler.now();
                                }
                        }
                        else if (event->id == EventId::client_write_response)
                        {
                                success = dynamic_cast<const ClientWriteResponseEvent*>(event.get());
                                break;
                        }
                }
                check(commit_time && success && success->request_id == 16 && success->at == *commit_time + SimTime{7} &&
                        std::holds_alternative<ClientWriteSuccess>(success->result), "success arrives after quorum commit plus Leader-to-client delay");
                check(handle_client_write_response(*event), "client consumes success");
                check(nodes[1].pending_client_writes().empty(), "successful response clears the pending write");
        }
}

int main()
{
        try
        {
                ConfigFixture config;
                check_client_write_is_appended_by_leader();
                check_jitter_on_both_directions();
                check_redirect_then_commit_response();
                check_leadership_loss_returns_failure();
                return 0;
        }
        catch (const std::exception& error)
        {
                std::cerr << "Client write event test failed: " << error.what() << '\n';
                return 1;
        }
}
