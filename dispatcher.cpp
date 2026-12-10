#define ASIO_STANDALONE 1
#include <asio.hpp>
#include <iostream>

int main() {
  {
    asio::io_context io;

    asio::dispatch(io, [] { std::cout << "Task A\n"; });

    std::cout << "Main\n";
    io.run();
  }
  {
    asio::io_context io;

    asio::post(io, [&] {
      std::cout << "A\n";

      asio::dispatch(io, [] { std::cout << "B\n"; });

      std::cout << "C\n";
    });

    io.run();
  }
  {
    asio::io_context io;
    asio::post(io, [&] {
      std::cout << "A\n";

      asio::post(io, [] { std::cout << "B\n"; });

      std::cout << "C\n";
    });

    io.run();
  }
}

// clang-format off
// 编译（仓库根目录 C:\Users\WK112\syloe1\coroutine 下执行）：
// g++ -std=c++17 -Wall -Wextra dispatcher.cpp -o dispatcher.exe -Ithird_party/asio/include -D_WIN32_WINNT=0x0601 -lws2_32 -lmswsock
// 输出是 Main 再 Task A：run() 之前调用 dispatch 时，没有线程在跑这个 context，
// dispatch 只能退化成 post 排队。只有在 handler 内部调 dispatch 才会就地内联执行。
// clang-format on