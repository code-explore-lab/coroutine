#define ASIO_STANDALONE 1
#include <array>
#include <asio.hpp>
#include <cstdint>
#include <iostream>
#include <string>
#include <vector>

using asio::ip::tcp;

int main() {
  try {
    asio::io_context io;
    tcp::socket socket(io);
    // 注意：连的是"对端地址"，必须写 127.0.0.1，不能写 tcp::v4()
    // tcp::v4() 是 0.0.0.0，那是"监听本机所有网卡"的地址，Linux 上碰巧能连，
    // Windows 上会被直接拒绝（connect: 由于目标计算机积极拒绝…）
    socket.connect(tcp::endpoint(asio::ip::make_address("127.0.0.1"), 8080));

    std::string line;
    while (std::getline(std::cin, line)) {
      std::string frame;
      // 长度前缀
      std::uint32_t len = static_cast<std::uint32_t>(line.size());
      frame.push_back(static_cast<char>((len >> 24) & 0xFF));
      frame.push_back(static_cast<char>((len >> 16) & 0xFF));
      frame.push_back(static_cast<char>((len >> 8) & 0xFF));
      frame.push_back(static_cast<char>(len & 0xFF));
      frame.append(line);

      asio::write(socket, asio::buffer(frame));

      std::array<char, 4> hdr;
      asio::read(socket, asio::buffer(hdr));
      std::uint32_t rlen =
          (static_cast<std::uint32_t>(static_cast<std::uint8_t>(hdr[0]))
           << 24) |
          (static_cast<std::uint32_t>(static_cast<std::uint8_t>(hdr[1]))
           << 16) |
          (static_cast<std::uint32_t>(static_cast<std::uint8_t>(hdr[2])) << 8) |
          static_cast<std::uint32_t>(static_cast<std::uint8_t>(hdr[3]));
      std::vector<char> rbuf(rlen);
      if (rlen)
        asio::read(socket, asio::buffer(rbuf));
      std::cout << "echo: " << std::string(rbuf.begin(), rbuf.end()) << "\n";
    }
  } catch (const std::exception &e) {
    std::cerr << "client exception: " << e.what() << "\n";
  }
}

// ------------------- 编译与运行（先 cd 到本文件所在目录）-------------------
// g++ -std=c++17 client.cpp -o client.exe -I..\third_party\asio\include -D_WIN32_WINNT=0x0601 -lws2_32 -lmswsock
// ./client.exe    （逐行输入文本，回车发送一帧；Ctrl-Z 回车结束）
// ---------------------------------------------------------------------
