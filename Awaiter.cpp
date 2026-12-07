/*
模拟一个异步任务：
    1. 协程执行到 co_await。
    2.协程挂起。
    3.主函数手动恢复协程。
    4. 协程拿到结果并继续执行。
*/

#include <coroutine>
#include <iostream>
#include <utility>

struct Task {
  struct promise_type {
    Task get_return_object() {
      return Task{std::coroutine_handle<promise_type>::from_promise(*this)};
    }

    std::suspend_always initial_suspend() noexcept { return {}; }

    std::suspend_always final_suspend() noexcept { return {}; }

    void return_void() noexcept {}

    void unhandled_exception() { std::terminate(); }
  };

  std::coroutine_handle<promise_type> handle;

  explicit Task(std::coroutine_handle<promise_type> h) : handle(h) {}

  Task(const Task &) = delete;

  Task(Task &&other) noexcept : handle(std::exchange(other.handle, {})) {}

  ~Task() {
    if (handle) {
      handle.destroy();
    }
  }

  void resume() {
    if (handle && !handle.done()) {
      handle.resume();
    }
  }
};

// 自定义 Awaiter
struct AsyncAwaiter {
  bool await_ready() const noexcept {
    std::cout << "1. await_ready\n";
    return false;
  }

  void await_suspend(std::coroutine_handle<> h) const noexcept {
    std::cout << "2. await_suspend\n";
    // 当前协程挂起，暂时不做任何事情
  }

  int await_resume() const noexcept {
    std::cout << "4. await_resume\n";
    return 100;
  }
};

Task my_task() {
  std::cout << "A. coroutine started\n";

  int result = co_await AsyncAwaiter{};

  std::cout << "B. result = " << result << '\n';

  co_return;
}

int main() {
  std::cout << "main started\n";

  auto task = my_task();

  std::cout << "main: first resume\n";
  task.resume();

  std::cout << "main: second resume\n";
  task.resume();

  std::cout << "main finished\n";
}
