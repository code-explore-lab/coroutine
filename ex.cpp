#define ASIO_STANDALONE 1
#include <asio.hpp>
#include <iostream>
// Executor 不负责创造线程，它负责定义任务提交和执行的策略。

//     真正由哪些线程执行任务，取决于谁调用执行上下文的run()。
int main() {
  asio::io_context io;
  auto executor = io.get_executor();
  asio::post(executor, [] { std::cout << "Hello, World!" << std::endl; });
  io.run();
  return 0;
}

// clang-format off
// 编译（仓库根目录 C:\Users\WK112\syloe1\coroutine 下执行）：
// g++ -std=c++17 -Wall -Wextra ex.cpp -o ex.exe -Ithird_party/asio/include -D_WIN32_WINNT=0x0601 -lws2_32 -lmswsock
// 第 1 行已经 #define ASIO_STANDALONE 1，所以命令行不必再加 -DASIO_STANDALONE；
// 但 -I 不能省：asio 在仓库的 third_party 里，编译器默认搜索路径里没有它。
// clang-format on