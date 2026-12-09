#include "config.hpp"

#include <iostream>
#include <string>
#include <string_view>

int main(int argc, char* argv[])
{
        std::string_view config_path = "scenarios.json";

        for (int i = 1; i < argc; i++)
        {
                const std::string_view arg = argv[i];

                if (arg == "-h" || arg == "--help")
                {
                        std::cout << "Usage: raftsim [-c <config.json>]\n";
                        return 0;
                }

                if (arg == "-c" || arg == "--config")
                {
                        if (i + 1 >= argc)
                        {
                                std::cerr << arg << " requires a file path\n";
                                return 1;
                        }
                        const std::string_view path = argv[i + 1];
                        if (path.empty() || path.starts_with('-'))
                        {
                                std::cerr << arg << " requires a file path\n";
                                return 1;
                        }

                        config_path = path;
                        ++i;
                        continue;
                }

                std::cerr << "Unknown argument: " << arg << '\n';
                return 1;
        }

        if (!raftsim::config::onload({.path = std::string{config_path}}))
        {
                return 1;
        }

        std::cout << "Config: " << config_path << '\n';
        return 0;
}
