#include <chrono>
#include <coroutine>
#include <exception>
#include <iomanip>
#include <iostream>
#include <map>
#include <mutex>
#include <queue>
#include <stdexcept>
#include <string>
#include <thread>
#include <tuple>
#include <utility>
#include <vector>

using clock_type = std::chrono::steady_clock;

// ---------------------------------------------------------------------------
// 调度器：一个就绪队列 + 一张按 deadline 排序的定时器表。
// 单线程，全部靠 coroutine_handle::resume() 驱动，没有工作线程。
// ---------------------------------------------------------------------------
std::queue<std::coroutine_handle<>> run_queue;
std::multimap<clock_type::time_point, std::coroutine_handle<>> timers;
std::mutex q_mtx;

long long elapsed_ms() {
  static const auto t0 = clock_type::now();
  return std::chrono::duration_cast<std::chrono::milliseconds>(
             clock_type::now() - t0)
      .count();
}

void log(const std::string &s) {
  std::cout << "[" << std::setw(4) << elapsed_ms() << " ms] " << s << "\n"
            << std::flush;
}

void schedule(std::coroutine_handle<> h) {
  if (!h || h.done())
    return;
  std::lock_guard lk(q_mtx);
  run_queue.push(h);
}
// 在锁保护下，把 `(到期时间点, 协程句柄)` 插入
// `std::multimap`，登记这个协程要等到 `when` 才就绪。
void add_timer(clock_type::time_point when, std::coroutine_handle<> h) {
  std::lock_guard lk(q_mtx);
  timers.emplace(when, h);
}

// 就绪队列空时，把时钟推进到最早的 deadline：这段时间线程是真的在睡，不空转。
// 一个定时器都没有 -> 返回 false，说明所有协程都卡住了（死锁）。
bool advance_clock() {
  clock_type::time_point next{};
  {
    std::lock_guard lk(q_mtx);
    if (timers.empty())
      return false;
    next = timers.begin()->first;
  }
  if (next > clock_type::now())
    std::this_thread::sleep_until(next); // 整个程序唯一会阻塞的地方
  std::lock_guard lk(q_mtx);
  const auto now = clock_type::now();
  while (!timers.empty() && timers.begin()->first <= now) {
    run_queue.push(timers.begin()->second);
    timers.erase(timers.begin());
  }
  return true;
}

void run_all() {
  while (run_one()) {
  }
}

// ---------------------------------------------------------------------------
// co_await sleep_for(100ms)：只登记 (deadline, handle) 就挂起，不占用线程。
// ---------------------------------------------------------------------------
// 实现awaiter接口， 满足co_await的要求
struct sleep_awaiter {
  clock_type::duration d;

  bool await_ready() const noexcept {
    return d <= clock_type::duration::zero();
  }
  void await_suspend(std::coroutine_handle<> h) const {
    add_timer(clock_type::now() + d, h);
  }
  void await_resume() const noexcept {}
};

sleep_awaiter sleep_for(clock_type::duration d) { return sleep_awaiter{d}; }

// ---------------------------------------------------------------------------
// task<T>
// ---------------------------------------------------------------------------
template <typename T> struct task {
  struct promise_type {
    T result{};
    std::exception_ptr ex;
    std::coroutine_handle<> cont{}; // 正在 co_await 我的那个协程

    task get_return_object() {
      return task{std::coroutine_handle<promise_type>::from_promise(*this)};
    }
    std::suspend_always initial_suspend() noexcept { return {}; }
    std::suspend_always final_suspend() noexcept {
      // 完工后把续延丢回调度器，而不是直接 resume(cont)：
      // 直接 transfer 过去的话，续延在 await_resume 之后就会析构我这个
      // task，而我自己的 resume() 调用栈还没返回，帧会被提前释放。
      if (cont)
        schedule(cont);
      return {};
    }
    void return_value(T v) noexcept { result = std::move(v); }
    void unhandled_exception() noexcept { ex = std::current_exception(); }
  };

  std::coroutine_handle<promise_type> h;

  explicit task(std::coroutine_handle<promise_type> hh) : h(hh) {}
  // 必须自己写移动语义：否则 push_back 会走隐式拷贝，两个 task 持同一
  // handle，析构时 double destroy。
  task(task &&o) noexcept : h(std::exchange(o.h, {})) {}
  task &operator=(task &&o) noexcept {
    if (this != &o) {
      if (h)
        h.destroy();
      h = std::exchange(o.h, {});
    }
    return *this;
  }
  task(const task &) = delete;
  task &operator=(const task &) = delete;
  ~task() {
    if (h)
      h.destroy();
  }

  // 只是入队，不在这里递归执行
  void start() {
    if (h && !h.done())
      schedule(h);
  }

  // 把事件循环跑到我结束
  void wait() {
    if (!h) // 空句柄：静默当成功
      return;
    while (!h.done()) { // 我还没结束
      if (!run_one())   // 跑一个「别人的」任务；跑不动了就是死锁
        throw std::runtime_error(
            "deadlock: no ready task and no pending timer");
    }
  }

  T sync_wait() {
    if (!h)
      throw std::runtime_error("sync_wait on empty task");
    start();
    wait();
    if (h.promise().ex)
      std::rethrow_exception(h.promise().ex);
    return std::move(h.promise().result);
  }

  bool await_ready() const noexcept { return !h || h.done(); }
  void await_suspend(std::coroutine_handle<> c) noexcept {
    h.promise().cont = c; // 记住谁在等我，我完工时通知它
    schedule(h);          // 我被挂起，交给调度器跑
  }
  T await_resume() {
    if (h.promise().ex)
      std::rethrow_exception(h.promise().ex);
    return std::move(h.promise().result);
  }
};

// ---------------------------------------------------------------------------
// task<void>
// ---------------------------------------------------------------------------
template <> struct task<void> {
  struct promise_type {
    std::exception_ptr ex;
    std::coroutine_handle<> cont{};

    task<void> get_return_object() {
      return task<void>{
          std::coroutine_handle<promise_type>::from_promise(*this)};
    }
    std::suspend_always initial_suspend() noexcept { return {}; }
    std::suspend_always final_suspend() noexcept {
      if (cont)
        schedule(cont);
      return {};
    }
    void return_void() noexcept {}
    void unhandled_exception() noexcept { ex = std::current_exception(); }
  };

  std::coroutine_handle<promise_type> h;

  explicit task(std::coroutine_handle<promise_type> hh) : h(hh) {}
  task(task &&o) noexcept : h(std::exchange(o.h, {})) {}
  task &operator=(task &&o) noexcept {
    if (this != &o) {
      if (h)
        h.destroy();
      h = std::exchange(o.h, {});
    }
    return *this;
  }
  task(const task &) = delete;
  task &operator=(const task &) = delete;
  ~task() {
    if (h)
      h.destroy();
  }

  void start() {
    if (h && !h.done())
      schedule(h);
  }

  void wait() {
    if (!h)
      return;
    while (!h.done()) {
      if (!run_one())
        throw std::runtime_error(
            "deadlock: no ready task and no pending timer");
    }
  }

  void sync_wait() {
    if (!h)
      throw std::runtime_error("sync_wait on empty task");
    start();
    wait();
    if (h.promise().ex)
      std::rethrow_exception(h.promise().ex);
  }

  bool await_ready() const noexcept { return !h || h.done(); }
  void await_suspend(std::coroutine_handle<> c) noexcept {
    h.promise().cont = c;
    schedule(h);
  }
  void await_resume() {
    if (h.promise().ex)
      std::rethrow_exception(h.promise().ex);
  }
};

// 顺序 await（不是并发）：想并发就用 scope.spawn 一起丢进调度器
template <typename... Ts>
auto when_all(task<Ts>... ts) -> task<std::tuple<Ts...>> {
  auto tup = std::tuple{co_await ts...};
  co_return tup;
}

// ---------------------------------------------------------------------------
// async_scope：结构化并发
// ---------------------------------------------------------------------------
struct async_scope {
  std::vector<task<void>> children;

  void spawn(task<void> t) { children.push_back(std::move(t)); }

  void join() {
    // 关键：先把所有子任务全部入队，再统一等。
    // 如果边 start 边 wait，第一个子任务的 sleep 会把时间轴占满，退化成串行。
    for (auto &c : children)
      c.start();
    for (auto &c : children)
      c.wait();
    children.clear();
  }

  ~async_scope() { join(); } // 兜底：忘了 join 也不至于把任务丢了
};

// ---------------------------------------------------------------------------
// 业务协程
// ---------------------------------------------------------------------------
task<int> work(int id) {
  log("work" + std::to_string(id) + " start");
  co_await sleep_for(std::chrono::milliseconds(100 * id)); // 挂起，不占线程
  log("task " + std::to_string(id) + " done");
  // 协程函数里 `co_return val`：把值交给这个 `task<int>` 的 `promise_type`。
  co_return id *id;
}

task<void> scope_example() {
  async_scope scope;
  scope.spawn([&]() -> task<void> {
    auto v = co_await work(1);
    log("work1 result: " + std::to_string(v));
  }());
  scope.spawn([&]() -> task<void> {
    auto v = co_await work(2);
    log("work2 result: " + std::to_string(v));
  }());
  scope.join(); // 协程结束前把子任务收干净
  co_return;
}

int main() {
  auto t = scope_example();
  t.sync_wait();
  log("all done");
  return 0;
}

// clang++ -std=c++20 coro_scope.cpp -o coro_scope
