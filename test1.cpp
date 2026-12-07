#include <coroutine>
#include <iostream>
#include <utility>
struct Task {
  struct promise_type {
    Task get_return_object() {
      std::cout << "1. get_return_object\n";
      return Task{std::coroutine_handle<promise_type>::from_promise(*this)};
    }

    std::suspend_always initial_suspend() {
      std::cout << "2. initial_suspend\n";
      return {};
    }

    std::suspend_always final_suspend() noexcept {
      std::cout << "6. final_suspend\n";
      return {};
    }

    void return_void() { std::cout << "5. return_void\n"; }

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

Task foo() {
  std::cout << "3. coroutine body\n";

  co_await std::suspend_always{};

  std::cout << "4. resumed\n";

  co_return;
}

int main() {
  std::cout << "main start\n";

  auto task = foo();

  std::cout << "main after foo\n";

  task.resume();

  std::cout << "main after first resume\n";

  task.resume();

  std::cout << "main after second resume\n";
}
