cmake_minimum_required(VERSION 3.25)
project(raftsim VERSION 0.1.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

find_package(nlohmann_json CONFIG REQUIRED)

add_executable(
        raftsim
        src/main.cpp
        src/event_log.cpp
        src/config.cpp
        src/network_delay.cpp
        src/scheduler.cpp
        src/simulator.cpp
        src/election_timeout_event.cpp
        src/request_vote_event.cpp
        src/append_entries_event.cpp
        src/node_state.cpp
        src/client_write_event.cpp
        src/workload_write_event.cpp
        src/raft_validator.cpp
)

target_include_directories(raftsim PRIVATE include)
target_link_libraries(raftsim PRIVATE nlohmann_json::nlohmann_json)

if(CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
        target_compile_options(raftsim PRIVATE -Wall -Wextra -Wpedantic)
endif()

include(CTest)
if(BUILD_TESTING)
        add_test(NAME cli COMMAND "${CMAKE_COMMAND}"
                "-DRAFTSIM=$<TARGET_FILE:raftsim>"
                "-DSCENARIOS=${CMAKE_CURRENT_SOURCE_DIR}/scenarios.json"
                -P "${CMAKE_CURRENT_SOURCE_DIR}/test/cli.cmake")

        add_executable(
                raftsim_network_delay_test
                test/network_delay.cpp
                src/config.cpp
                src/network_delay.cpp
        )
        target_include_directories(raftsim_network_delay_test PRIVATE include)
        target_link_libraries(raftsim_network_delay_test PRIVATE nlohmann_json::nlohmann_json)
        add_test(NAME network_delay COMMAND raftsim_network_delay_test "${CMAKE_CURRENT_SOURCE_DIR}/test/network_delay.json")

        add_executable(
                raftsim_config_test
                test/config.cpp
                src/config.cpp
        )
        target_include_directories(raftsim_config_test PRIVATE include)
        target_link_libraries(raftsim_config_test PRIVATE nlohmann_json::nlohmann_json)
        add_test(NAME config COMMAND raftsim_config_test)

        add_executable(
                raftsim_scheduler_test
                test/scheduler.cpp
                src/scheduler.cpp
        )
        target_include_directories(raftsim_scheduler_test PRIVATE include)
        add_test(NAME scheduler COMMAND raftsim_scheduler_test)

        add_executable(
                raftsim_simulator_test
                test/simulator.cpp
                src/config.cpp
                src/network_delay.cpp
                src/scheduler.cpp
                src/simulator.cpp
                src/election_timeout_event.cpp
                src/request_vote_event.cpp
                src/append_entries_event.cpp
                src/node_state.cpp
                src/client_write_event.cpp
                src/workload_write_event.cpp
                src/raft_validator.cpp
        )
        target_include_directories(raftsim_simulator_test PRIVATE include)
        target_link_libraries(raftsim_simulator_test PRIVATE nlohmann_json::nlohmann_json)
        add_test(NAME simulator COMMAND raftsim_simulator_test)

        add_executable(
                raftsim_election_timeout_event_test
                test/election_timeout_event.cpp
                src/config.cpp
                src/network_delay.cpp
                src/scheduler.cpp
                src/simulator.cpp
                src/election_timeout_event.cpp
                src/request_vote_event.cpp
                src/append_entries_event.cpp
                src/node_state.cpp
                src/client_write_event.cpp
                src/workload_write_event.cpp
                src/raft_validator.cpp
        )
        target_include_directories(raftsim_election_timeout_event_test PRIVATE include)
        target_link_libraries(raftsim_election_timeout_event_test PRIVATE nlohmann_json::nlohmann_json)
        add_test(NAME election_timeout_event COMMAND raftsim_election_timeout_event_test)

        add_executable(
                raftsim_request_vote_event_test
                test/request_vote_event.cpp
                src/config.cpp
                src/network_delay.cpp
                src/scheduler.cpp
                src/election_timeout_event.cpp
                src/request_vote_event.cpp
                src/append_entries_event.cpp
                src/node_state.cpp
                src/client_write_event.cpp
                src/workload_write_event.cpp
        )
        target_include_directories(raftsim_request_vote_event_test PRIVATE include)
        target_link_libraries(raftsim_request_vote_event_test PRIVATE nlohmann_json::nlohmann_json)
        add_test(NAME request_vote_event COMMAND raftsim_request_vote_event_test)

        add_executable(
                raftsim_append_entries_event_test
                test/append_entries_event.cpp
                src/config.cpp
                src/network_delay.cpp
                src/scheduler.cpp
                src/election_timeout_event.cpp
                src/request_vote_event.cpp
                src/append_entries_event.cpp
                src/node_state.cpp
                src/client_write_event.cpp
                src/workload_write_event.cpp
        )
        target_include_directories(raftsim_append_entries_event_test PRIVATE include)
        target_link_libraries(raftsim_append_entries_event_test PRIVATE nlohmann_json::nlohmann_json)
        add_test(NAME append_entries_event COMMAND raftsim_append_entries_event_test)

        add_executable(
                raftsim_client_write_event_test
                test/client_write_event.cpp
                src/config.cpp
                src/network_delay.cpp
                src/scheduler.cpp
                src/node_state.cpp
                src/election_timeout_event.cpp
                src/request_vote_event.cpp
                src/append_entries_event.cpp
                src/client_write_event.cpp
                src/workload_write_event.cpp
        )
        target_include_directories(raftsim_client_write_event_test PRIVATE include)
        target_link_libraries(raftsim_client_write_event_test PRIVATE nlohmann_json::nlohmann_json)
        add_test(NAME client_write_event COMMAND raftsim_client_write_event_test)

        add_executable(
                raftsim_workload_write_event_test
                test/workload_write_event.cpp
                src/config.cpp
                src/network_delay.cpp
                src/scheduler.cpp
                src/node_state.cpp
                src/election_timeout_event.cpp
                src/request_vote_event.cpp
                src/append_entries_event.cpp
                src/client_write_event.cpp
                src/workload_write_event.cpp
        )
        target_include_directories(raftsim_workload_write_event_test PRIVATE include)
        target_link_libraries(raftsim_workload_write_event_test PRIVATE nlohmann_json::nlohmann_json)
        add_test(NAME workload_write_event COMMAND raftsim_workload_write_event_test)

        add_executable(
                raftsim_raft_validator_test
                test/raft_validator.cpp
                src/raft_validator.cpp
                src/node_state.cpp
        )
        target_include_directories(raftsim_raft_validator_test PRIVATE include)
        add_test(NAME raft_validator COMMAND raftsim_raft_validator_test)

        if(WIN32 AND CMAKE_CXX_COMPILER_ID STREQUAL "GNU")
                get_filename_component(CXX_COMPILER_BIN "${CMAKE_CXX_COMPILER}" DIRECTORY)
                set_tests_properties(
                        config
                        network_delay
                        scheduler
                        simulator
                        election_timeout_event
                        request_vote_event
                        append_entries_event
                        client_write_event
                        workload_write_event
                        raft_validator
                        PROPERTIES ENVIRONMENT_MODIFICATION "PATH=path_list_prepend:${CXX_COMPILER_BIN}"
                )
        endif()
endif()
