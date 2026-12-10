cmake_minimum_required(VERSION 3.25)
project(raftsim VERSION 0.1.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

find_package(nlohmann_json CONFIG REQUIRED)

add_executable(
        raftsim
        src/main.cpp
        src/config.cpp
        src/scheduler.cpp
        src/simulator.cpp
        src/election_timeout_event.cpp
)

target_include_directories(raftsim PRIVATE include)
target_link_libraries(raftsim PRIVATE nlohmann_json::nlohmann_json)

if(CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
        target_compile_options(raftsim PRIVATE -Wall -Wextra -Wpedantic)
endif()

include(CTest)
if(BUILD_TESTING)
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
                src/scheduler.cpp
                src/simulator.cpp
                src/election_timeout_event.cpp
        )
        target_include_directories(raftsim_simulator_test PRIVATE include)
        target_link_libraries(raftsim_simulator_test PRIVATE nlohmann_json::nlohmann_json)
        add_test(NAME simulator COMMAND raftsim_simulator_test)

        add_executable(
                raftsim_election_timeout_event_test
                test/election_timeout_event.cpp
                src/election_timeout_event.cpp
        )
        target_include_directories(raftsim_election_timeout_event_test PRIVATE include)
        add_test(NAME election_timeout_event COMMAND raftsim_election_timeout_event_test)
endif()
