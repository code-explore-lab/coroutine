#define ASIO_STANDALONE 1
#include <asio.hpp>
#include <iostream>
#include <thread>
#include <vector>

int main() {
  {
    asio::io_context io;

    int counter = 0;

    for (int i = 0; i < 10000; ++i) {
      asio::post(io, [&] { ++counter; });
    }

    std::vector<std::thread> threads;

    for (int i = 0; i < 4; ++i) {
      threads.emplace_back([&] { io.run(); });
    }

    for (auto &t : threads) {
      t.join();
    }

    std::cout << counter << '\n';
  }
  {
    std::mutex mtx;
    asio::io_context io;

    int counter = 0;

    for (int i = 0; i < 10000; ++i) {
      asio::post(io, [&] {
        std::lock_guard<std::mutex> lock(mtx);
        ++counter;
      });
    }

    std::vector<std::thread> threads;

    for (int i = 0; i < 4; ++i) {
      threads.emplace_back([&] { io.run(); });
    }

    for (auto &t : threads) {
      t.join();
    }

    std::cout << counter << '\n';
  }
}
/*
 g++ -std=c++17 -Wall -Wextra race.cpp -o race.exe -Ithird_party/asio/include
 -D_WIN32_WINNT=0x0601 -lws2_32 -lmswsock
*/