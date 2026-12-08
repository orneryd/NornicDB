#include "parser/parser.h"
#include <chrono>
#include <cstdlib>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <stdexcept>
#include <string>
int main(int argc, char** argv) {
    if (argc != 2) return 2;
    std::ifstream input(argv[1]);
    std::string line;
    while (std::getline(input, line)) {
        auto split = line.find('\t');
        if (split == std::string::npos) return 3;
        std::string_view query(line.data() + split + 1, line.size() - split - 1);
        const auto parse = [&] {
            if (lbug::parser::Parser::parseQuery(query).size() != 1) {
                throw std::runtime_error("expected one statement");
            }
        };
        const int iterations = query.size() < 400 ? 3000 : 250;
        for (int i = 0; i < iterations; ++i) parse();
        for (int rep = 0; rep < 5; ++rep) {
            const auto start = std::chrono::steady_clock::now();
            for (int i = 0; i < iterations; ++i) parse();
            const auto elapsed = std::chrono::duration<double, std::nano>(std::chrono::steady_clock::now()-start).count();
            std::cout << line.substr(0, split) << '\t' << rep << '\t' << std::fixed << std::setprecision(2) << elapsed/iterations << std::endl;
        }
    }
}
