#define ASIO_STANDALONE 1
#include <asio.hpp>
#include <iostream>
int main() {
  asio::io_context io;

  asio::post(io, [&] {
    std::cout << "A\n";

    asio::dispatch(io, [] { std::cout << "B\n"; });

    asio::post(io, [] { std::cout << "C\n"; });

    std::cout << "D\n";
  });

  io.run();

  /*
g++ -std=c++17 -Wall -Wextra dispatch_vs_post.cpp -o dispatch_vs_post.exe
-I../third_party/asio/include -D_WIN32_WINNT=0x0601 -lws2_32 -lmswsock
*/
}