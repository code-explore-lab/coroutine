#define ASIO_STANDALONE 1
#include <asio.hpp>
#include <atomic>
#include <chrono>
#include <iostream>
#include <thread>
#include <vector>

std::atomic<int> running{0};
std::atomic<int> max_running{0};

void reset_stat() {
  running = 0;
  max_running = 0;
}

// 任务 handler：计数并发，模拟耗时工作
void work() {
  int cur = ++running;
  int old_max = max_running.load();
  while (cur > old_max && !max_running.compare_exchange_weak(old_max, cur)) {
  }

  // 模拟计算/IO 耗时，放大并发现象
  std::this_thread::sleep_for(std::chrono::milliseconds(5));

  --running;
}

int main() {
  const int thread_cnt = 4;
  const int task_cnt = 100;

  // ========== 第一轮：不使用 strand ==========
  {
    reset_stat();
    asio::io_context ioc;

    auto t0 = std::chrono::steady_clock::now();
    for (int i = 0; i < task_cnt; ++i) {
      // asio 1.39 已经没有 ioc.post() 这个成员函数了，只能用自由函数 asio::post
      asio::post(ioc, work);
    }

    std::vector<std::thread> workers;
    for (int i = 0; i < thread_cnt; ++i) {
      workers.emplace_back([&] { ioc.run(); });
    }
    for (auto &t : workers)
      t.join();
    auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                  std::chrono::steady_clock::now() - t0)
                  .count();

    std::cout << "=== Without strand ===\n";
    std::cout << "max concurrent: " << max_running << "  elapsed: " << ms
              << "ms\n\n"
              << std::endl;
  }

  // ========== 第二轮：全部放到同一个 strand ==========
  {
    reset_stat();
    asio::io_context ioc;
    auto strand = asio::make_strand(ioc);

    auto t0 = std::chrono::steady_clock::now();
    for (int i = 0; i < task_cnt; ++i) {
      // 直接 post 到 strand：等价于旧的 asio::post(ioc, strand.wrap(work))，
      // 1.39 里 strand 已经没有 wrap() 了
      asio::post(strand, work);
    }

    std::vector<std::thread> workers;
    for (int i = 0; i < thread_cnt; ++i) {
      workers.emplace_back([&] { ioc.run(); });
    }
    for (auto &t : workers)
      t.join();
    auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                  std::chrono::steady_clock::now() - t0)
                  .count();

    std::cout << "=== With one shared strand ===\n";
    std::cout << "max concurrent: " << max_running << "  elapsed: " << ms
              << "ms" << std::endl;
  }

  return 0;
}

/*
编译命令（在仓库根目录 C:\Users\WK112\syloe1\coroutine 下执行，整行粘贴）：
g++ -std=c++17 -O2 -Wall -Wextra Strand_ex/race.cpp -o Strand_ex/race.exe -Ithird_party/asio/include -D_WIN32_WINNT=0x0601 -lws2_32 -lmswsock

如果是在 Strand_ex 目录里编译，-I 要改成上一级：
g++ -std=c++17 -O2 -Wall -Wextra race.cpp -o race.exe -I../third_party/asio/include -D_WIN32_WINNT=0x0601 -lws2_32 -lmswsock

第 1 行已经 #define ASIO_STANDALONE 1，命令行不用再加 -DASIO_STANDALONE。
-lws2_32 -lmswsock 必须放在源文件后面，放前面会被链接器忽略掉。

本机实测（4 线程 / 100 个任务 / 每个任务 sleep 5ms，跑两次）：
  Without strand        : max concurrent = 4，elapsed 379 / 386ms
  With one shared strand: max concurrent = 1，elapsed 1561 / 1554ms

为什么不是 100 * 5ms = 500ms？因为 Windows 默认时钟粒度约 15.6ms，
sleep_for(5ms) 实际会睡满一个 tick ≈ 15.6ms：
  不带 strand：每个线程分到 25 个任务，25 * 15.6 ≈ 390ms（实测 379ms）
  带一个 strand：100 个任务彻底串起来，100 * 15.6 ≈ 1560ms（实测 1561ms）
两个数字的比值 4.1 ≈ 线程数，正好说明"并行度从 4 掉到 1"。

结论：strand 不减少工作量，它把同一 strand 上的 handler 强制串行，
用 CPU 并行度换"同一个 Session 的状态不会被两个线程同时改"。
要跨平台看到"漂亮的 5ms"，把 sleep 换成忙等（while 到 5ms）即可。
*/
