// do_write_8kb_Limit.cpp 的配套客户端
// 专治一件事：发一个很大的 payload，看服务器有没有把回包切成 8KB 分片发完、
// 发回来的字节有没有少一个或错一个。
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

// ---------- 协议常量：必须和服务端 do_write_8kb_Limit.cpp 一致 ----------
constexpr std::size_t HEAD_LEN = 4;
constexpr std::uint32_t MIN_BODY = 1;
constexpr std::uint32_t MAX_BODY = 1024 * 1024; // 服务端本版放宽到 1MB
constexpr std::size_t SERVER_CHUNK = 8192;      // 只用于"预计分几片"的提示

// ---------- 小工具 ----------

static std::int64_t now_ms() {
  using namespace std::chrono;
  return duration_cast<milliseconds>(steady_clock::now().time_since_epoch())
      .count();
}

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

static std::string peer_of(tcp::socket &socket) {
  std::error_code ec;
  auto ep = socket.remote_endpoint(ec);
  if (ec)
    return "<unknown>";
  return ep.address().to_string() + ":" + std::to_string(ep.port());
}

// 造一个"错位/丢字节都能被定位"的 payload：第 i 个字节 = i % 251
// 用质数取模而不是 %256，这样交换两个字节、整体平移都会立刻暴露
static std::string make_pattern(std::size_t n) {
  std::string s(n, '\0');
  for (std::size_t i = 0; i < n; ++i)
    s[i] = static_cast<char>(i % 251);
  return s;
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

// 读满 n 字节，超过 timeout_ms 还没读完返回 false（不挂死终端）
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
        break;
      std::this_thread::sleep_for(std::chrono::milliseconds(5));
      continue;
    }
    if (ec)
      throw std::system_error(ec);
  }
  ok = (got == n);
  socket.non_blocking(false);
  return ok;
}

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
            << "  big [n]         send n bytes of pattern and verify the echo\n"
            << "                  byte by byte (default 1048575 = 128 chunks)\n"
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

  try {
    asio::io_context io;
    tcp::socket socket(io);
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

      try {
        // ---------- big：整条大包链路的核心测试 ----------
        if (line.rfind("big", 0) == 0 &&
            (line.size() == 3 || line[3] == ' ')) {
          // 默认取"服务端能接受的最大 payload"：body = n + 1 必须 <= MAX_BODY
          // 1048575 + 1 = 1048576，正好 128 片 8KB，不多不少
          std::size_t n = MAX_BODY - 1;
          if (line.size() > 3) {
            try {
              n = static_cast<std::size_t>(std::stoul(line.substr(4)));
            } catch (const std::exception &) {
              std::cout << "bad size: " << line.substr(4) << std::endl;
              continue;
            }
          }
          if (n == 0 || n > MAX_BODY - 1) {
            std::cout << "size must be 1.." << (MAX_BODY - 1) << std::endl;
            continue;
          }

          std::string payload = make_pattern(n);
          std::uint32_t body = static_cast<std::uint32_t>(1 + n);
          // 关键：服务端切的是"整帧"（4B 头 + body），不是 body。
          // 按 body 算会少一片：1048576/8192=128，实际 1048580 要 129 片
          std::size_t frame_bytes = HEAD_LEN + body;
          std::size_t expect_chunks =
              (frame_bytes + SERVER_CHUNK - 1) / SERVER_CHUNK;
          // 大包给足时间：基础 2 秒 + 每 KB 1 毫秒
          int timeout_ms = 2000 + static_cast<int>(n / 1024);

          std::int64_t t0 = now_ms();
          send_frame(socket, 1, payload);
          std::cout << "-> big payload=" << n << " body=" << body << " frame="
                    << frame_bytes << "B (server should split it into "
                    << expect_chunks << " writes of " << SERVER_CHUNK << "B)"
                    << std::endl;

          std::uint8_t rtype = 0;
          std::string rpayload;
          std::uint32_t rlen = 0;
          if (!recv_frame(socket, rtype, rpayload, rlen, timeout_ms)) {
            std::cout << "<- TIMEOUT: got no complete reply within "
                      << timeout_ms << "ms" << std::endl;
            continue;
          }
          std::int64_t ms = now_ms() - t0;
          double mbps = (ms > 0) ? (static_cast<double>(n) / 1048576.0 * 1000.0 /
                                    static_cast<double>(ms))
                                 : 0.0;
          std::cout << "<- type=" << static_cast<int>(rtype)
                    << " body=" << rlen << " rtt=" << ms << "ms " << mbps
                    << " MB/s" << std::endl;

          // 逐字节校验：少一个字节、错一个字节、整体平移都会在这里暴露
          if (rtype != 1) {
            std::cout << "   verify: FAIL, reply type is "
                      << static_cast<int>(rtype) << ", expected 1" << std::endl;
          } else if (rpayload.size() != payload.size()) {
            std::cout << "   verify: FAIL, size " << rpayload.size()
                      << " != sent " << payload.size() << std::endl;
          } else {
            std::size_t i = 0;
            while (i < rpayload.size() && rpayload[i] == payload[i])
              ++i;
            if (i == rpayload.size()) {
              std::cout << "   verify: OK, " << rpayload.size()
                        << " bytes identical" << std::endl;
            } else {
              std::cout << "   verify: FAIL at offset " << i << " (sent \\x"
                        << std::hex << (static_cast<int>(
                                           static_cast<unsigned char>(
                                               payload[i])))
                        << ", got \\x"
                        << (static_cast<int>(
                                static_cast<unsigned char>(rpayload[i])))
                        << std::dec << ")" << std::endl;
            }
          }
          continue;
        }

        // ---------- 普通小帧 ----------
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
          payload =
              (sp == std::string::npos) ? std::string() : line.substr(sp + 1);
        } else if (line.rfind("raw ", 0) == 0) {
          std::string err;
          if (!parse_hex(line.substr(4), raw, err)) {
            std::cout << "bad hex: " << err << std::endl;
            continue;
          }
          is_raw = true;
        }

        std::int64_t t0 = now_ms();
        if (is_raw) {
          asio::write(socket, asio::buffer(raw));
          std::cout << "-> raw " << raw.size() << " bytes: " << hex_preview(raw)
                    << std::endl;
        } else {
          send_frame(socket, type, payload);
          std::cout << "-> type=" << static_cast<int>(type)
                    << " body=" << (1 + payload.size()) << " payload=\""
                    << preview(payload) << "\"" << std::endl;
        }

        std::uint8_t rtype = 0;
        std::string rpayload;
        std::uint32_t rlen = 0;
        if (!recv_frame(socket, rtype, rpayload, rlen, 2000)) {
          std::cout << "<- no reply in 2000ms (server may be waiting for more "
                       "bytes; the stream is now out of sync, reconnect)"
                    << std::endl;
          continue;
        }
        std::cout << "<- type=" << static_cast<int>(rtype) << " body=" << rlen
                  << " rtt=" << (now_ms() - t0) << "ms payload=\""
                  << preview(rpayload) << "\"" << std::endl;
      } catch (const std::system_error &e) {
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
// g++ -std=c++17 do_write_8kb_Limit_client.cpp -o do_write_8kb_Limit_client.exe -I..\third_party\asio\include -D_WIN32_WINNT=0x0601 -lws2_32 -lmswsock
// ./do_write_8kb_Limit_client.exe     （默认连 8080，可传端口）
//
// 服务端配套：do_write_8kb_Limit.cpp
// 协议：每帧 = 4 字节大端 body_len N + 1 字节 type + (N-1) 字节 payload
//   N 含 type 字节，1 <= N <= 1MB
// 用法：
//   hello             → 小帧，验证基本回显
//   big               → 1MB 测试包（body=1048577，服务端应切 129 片）
//   big 8193          → 正好 2 片（8193/8192 向上取整）
//   raw 00 00 00 00   → 非法帧，服务器应只断这一条连接
// ---------------------------------------------------------------------
