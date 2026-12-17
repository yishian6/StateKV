#include <exception>
#include <iostream>
#include <string>

void probeRaft(int port);

int main(int argc, char** argv) {
    if (argc != 2) {
        return 2;
    }
    try {
        probeRaft(std::stoi(argv[1]));
        return 0;
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
