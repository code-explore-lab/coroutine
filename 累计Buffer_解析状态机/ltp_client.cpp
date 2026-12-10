// Len_type_payload.cpp 的配套客户端（同步阻塞版，交互式）
// 与同目录 client.cpp 的区别：client.cpp 说的是 [4B len][payload]，
// 这个说的是 [4B body_len][1B type][payload]，body_len 含那 1 字节 type。
#define ASIO_STANDALONE 1
#include <array>
#include <asio.hpp>
#include <chrono>
#include <cstdint>
#include <iostream>
#include <string>
#include <thread>
#include <vector>

using asio::ip::tcp;

// ---------- 协议常量：必须和服务端 Len_type_payload.cpp 保持一致 ----------
constexpr std::size_t HEAD_LEN = 4;
constexpr std::uint32_t MIN_BODY = 1; // body 至少要有 1 字节 type
constexpr std::uint32_t MAX_BODY = 64 * 1024;

// ---------- 小工具 ----------

static std::int64_t now_ms() {
  using namespace std::chrono;
  return duration_cast<milliseconds>(steady_clock::now().time_since_epoch())
      .count();
}

// 把二进制/带换行的内容压成一行可打印形式，否则 ": 1 秒" 这种日志会把终端搅乱
static std::string preview(const std::string &s, std::size_t limit = 32) {
  static const char *HEX = "0123456789abcdef";
  std::string out;
  std::size_t n = s.size() < limit ? s.size() : limit;
  for (std::size_t i = 0; i < n; ++i) {
    unsigned char c = static_cast<unsigned char>(s[i]);
    if (c == '\n')
      out += "\\n";
    else if (c == '\r')
      out += "\\r";
    else if (c == '\t')
      out += "\\t";
    else if (c >= 0x20 && c < 0x7f)
      out.push_back(static_cast<char>(c));
    else {
      out += "\\x";
      out.push_back(HEX[c >> 4]);
      out.push_back(HEX[c & 0xf]);
    }
  }
  if (s.size() > limit)
    out += "...";
  return out;
}

static std::string hex_preview(const std::vector<char> &v,
                              std::size_t limit = 16) {
  static const char *HEX = "0123456789abcdef";
  std::string out;
  std::size_t n = v.size() < limit ? v.size() : limit;
  for (std::size_t i = 0; i < n; ++i) {
    if (i)
      out.push_back(' ');
    unsigned char c = static_cast<unsigned char>(v[i]);
    out.push_back(HEX[c >> 4]);
    out.push_back(HEX[c & 0xf]);
  }
  if (v.size() > limit)
    out += " ...";
  return out;
}

// 连上之后才知道本端用的是哪个临时端口，调试多连接时很有用
static std::string peer_of(tcp::socket &socket) {
  std::error_code ec;
  auto ep = socket.remote_endpoint(ec);
  if (ec)
    return "<unknown>";
  return ep.address().to_string() + ":" + std::to_string(ep.port());
}

// ---------- 帧编解码 ----------

static void put_be32(std::vector<char> &out, std::uint32_t v) {
  out.push_back(static_cast<char>((v >> 24) & 0xff));
  out.push_back(static_cast<char>((v >> 16) & 0xff));
  out.push_back(static_cast<char>((v >> 8) & 0xff));
  out.push_back(static_cast<char>(v & 0xff));
}

static std::uint32_t get_be32(const char *p) {
  return (static_cast<std::uint32_t>(static_cast<std::uint8_t>(p[0])) << 24) |
         (static_cast<std::uint32_t>(static_cast<std::uint8_t>(p[1])) << 16) |
         (static_cast<std::uint32_t>(static_cast<std::uint8_t>(p[2])) << 8) |
         static_cast<std::uint32_t>(static_cast<std::uint8_t>(p[3]));
}

static void send_frame(tcp::socket &socket, std::uint8_t type,
                       const std::string &payload) {
  std::vector<char> frame;
  std::uint32_t body_len = static_cast<std::uint32_t>(1 + payload.size());
  frame.reserve(HEAD_LEN + body_len);
  put_be32(frame, body_len);
  frame.push_back(static_cast<char>(type));
  frame.insert(frame.end(), payload.begin(), payload.end());
  asio::write(socket, asio::buffer(frame));
}

// 读满 n 字节，超过 timeout_ms 还没读完就返回 false。
// 为什么不用 asio::read：它是"要么读满、要么抛异常"，服务器不回包时
// 客户端会永远挂在那儿 —— 那正是"跑起来没反应"最容易被误判成 bug 的情形。
static bool recv_exact(tcp::socket &socket, void *data, std::size_t n,
                       int timeout_ms) {
  socket.non_blocking(true);
  char *p = static_cast<char *>(data);
  std::size_t got = 0;
  std::int64_t deadline = now_ms() + timeout_ms;
  bool ok = false;
  while (got < n) {
    std::error_code ec;
    std::size_t k = socket.read_some(asio::buffer(p + got, n - got), ec);
    got += k;
    if (ec == asio::error::would_block) {
      if (now_ms() > deadline)
        break; // 超时，交给调用方决定说什么
      std::this_thread::sleep_for(std::chrono::milliseconds(5));
      continue;
    }
    if (ec)
      throw std::system_error(ec); // eof / reset 之类，连接真的没了
  }
  ok = (got == n);
  socket.non_blocking(false);
  return ok;
}

// 读一帧回包，成功返回 true；超时返回 false；连接断了抛 system_error
static bool recv_frame(tcp::socket &socket, std::uint8_t &type,
                       std::string &payload, std::uint32_t &body_len,
                       int timeout_ms) {
  std::array<char, HEAD_LEN> hdr{};
  if (!recv_exact(socket, hdr.data(), hdr.size(), timeout_ms))
    return false;
  body_len = get_be32(hdr.data());
  if (body_len < MIN_BODY || body_len > MAX_BODY)
    throw std::runtime_error("server sent bad body_len " +
                             std::to_string(body_len));
  std::vector<char> body(body_len);
  if (!recv_exact(socket, body.data(), body.size(), timeout_ms))
    return false;
  type = static_cast<std::uint8_t>(body[0]);
  payload.assign(body.begin() + 1, body.end());
  return true;
}

// 解析 "00 00 00 00" / "00000000" / "00,00" 这类写法，用来手造畸形帧
static bool parse_hex(const std::string &in, std::vector<char> &out,
                      std::string &err) {
  std::vector<int> nibbles;
  for (char c : in) {
    if (c == ' ' || c == '\t' || c == ',' || c == '-' || c == ':')
      continue;
    int v;
    if (c >= '0' && c <= '9')
      v = c - '0';
    else if (c >= 'a' && c <= 'f')
      v = c - 'a' + 10;
    else if (c >= 'A' && c <= 'F')
      v = c - 'A' + 10;
    else {
      err = std::string("not a hex digit: '") + c + "'";
      return false;
    }
    nibbles.push_back(v);
  }
  if (nibbles.empty()) {
    err = "empty";
    return false;
  }
  if (nibbles.size() % 2) {
    err = "odd number of hex digits";
    return false;
  }
  out.clear();
  for (std::size_t i = 0; i < nibbles.size(); i += 2)
    out.push_back(static_cast<char>((nibbles[i] << 4) | nibbles[i + 1]));
  return true;
}

static void print_usage() {
  std::cout << "commands:\n"
            << "  <text>          send type=1, server echoes it back\n"
            << "  time            send type=2, get server time\n"
            << "  t=<n> <text>    send arbitrary type, e.g. t=9 hi\n"
            << "  raw <hex>       send raw bytes, e.g. raw 00 00 00 00\n"
            << "  help / quit\n"
            << std::endl;
}

int main(int argc, char **argv) {
  short port = 8080;
  if (argc > 1)
    port = static_cast<short>(std::stoi(argv[1]));
  const int reply_timeout_ms = 2000; // 服务器不回包时别把终端挂死

  try {
    asio::io_context io;
    tcp::socket socket(io);
    // 连的是对端地址，必须写 127.0.0.1；tcp::v4() 是 0.0.0.0（只用于监听）
    socket.connect(tcp::endpoint(asio::ip::make_address("127.0.0.1"), port));
    std::cout << "connected to " << peer_of(socket) << std::endl;
    print_usage();

    std::string line;
    while (true) {
      std::cout << "> " << std::flush;
      if (!std::getline(std::cin, line))
        break;
      if (line.empty())
        continue;
      if (line == "quit" || line == "exit")
        break;
      if (line == "help" || line == "?") {
        print_usage();
        continue;
      }

      std::uint8_t type = 1;
      std::string payload = line;
      bool is_raw = false;
      std::vector<char> raw;

      if (line == "time") {
        type = 2;
        payload.clear();
      } else if (line.rfind("t=", 0) == 0) {
        std::size_t sp = line.find(' ');
        std::string num = (sp == std::string::npos)
                              ? line.substr(2)
                              : line.substr(2, sp - 2);
        int t = 0;
        try {
          t = std::stoi(num);
        } catch (const std::exception &) {
          std::cout << "bad type: " << num << std::endl;
          continue;
        }
        if (t < 0 || t > 255) {
          std::cout << "type must be 0..255, got " << t << std::endl;
          continue;
        }
        type = static_cast<std::uint8_t>(t);
        payload = (sp == std::string::npos) ? std::string() : line.substr(sp + 1);
      } else if (line.rfind("raw ", 0) == 0) {
        std::string err;
        if (!parse_hex(line.substr(4), raw, err)) {
          std::cout << "bad hex: " << err << std::endl;
          continue;
        }
        is_raw = true;
      }

      try {
        std::int64_t t0 = now_ms();
        if (is_raw) {
          asio::write(socket, asio::buffer(raw));
          std::cout << "-> raw " << raw.size() << " bytes: "
                    << hex_preview(raw) << std::endl;
        } else {
          send_frame(socket, type, payload);
          std::cout << "-> type=" << static_cast<int>(type)
                    << " body=" << (1 + payload.size())
                    << " payload=\"" << preview(payload) << "\"" << std::endl;
        }

        std::uint8_t rtype = 0;
        std::string rpayload;
        std::uint32_t rlen = 0;
        if (!recv_frame(socket, rtype, rpayload, rlen, reply_timeout_ms)) {
          // 典型场景：raw 发了个半帧，服务器还在等剩下的字节，
          // 而客户端在等一个永远不会来的回包
          std::cout << "<- no reply in " << reply_timeout_ms
                    << "ms (server may be waiting for more bytes; "
                       "the stream is now out of sync, reconnect)"
                    << std::endl;
          continue;
        }
        std::cout << "<- type=" << static_cast<int>(rtype) << " body=" << rlen
                  << " rtt=" << (now_ms() - t0) << "ms payload=\""
                  << preview(rpayload) << "\"" << std::endl;
      } catch (const std::system_error &e) {
        // 服务器判帧非法 close 掉连接，客户端这边看到的就是 eof
        std::cout << "<- connection dropped: " << e.what() << std::endl;
        break;
      }
    }
    std::error_code ec;
    socket.shutdown(tcp::socket::shutdown_both, ec);
    socket.close(ec);
  } catch (const std::exception &e) {
    std::cerr << "client exception: " << e.what() << std::endl;
    return 1;
  }
  return 0;
}

// ------------------- 编译与运行（先 cd 到本文件所在目录）-------------------
// g++ -std=c++17 ltp_client.cpp -o ltp_client.exe -I..\third_party\asio\include -D_WIN32_WINNT=0x0601 -lws2_32 -lmswsock
// ./ltp_client.exe        （默认连 8080，可传端口：./ltp_client.exe 9090）
//
// 服务端配套：Len_type_payload.cpp
// 协议：每帧 = 4 字节大端 body_len N + 1 字节 type + (N-1) 字节 payload
//   注意 N 含 type 字节，所以 N 最小是 1，不是 0
// 用法示例：
//   hello            → type=1，服务器原样回显
//   time             → type=2，返回服务器时间
//   t=9 whatever     → 任意 type（9 会回 "unknown type"）
//   raw 00 00 00 00  → 手造非法帧，观察服务器是否只断这一条连接
// ---------------------------------------------------------------------
