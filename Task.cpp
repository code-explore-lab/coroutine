#include <coroutine>
#include <exception>
#include <iostream>
#include <utility>

template <typename T> struct Task {
  struct promise_type {
    T result;
    std::exception_ptr ex;

    // 协程创建时，返回给外部的 Task 对象
    Task get_return_object() {
      return Task{std::coroutine_handle<promise_type>::from_promise(*this)};
    }

    // 初始挂起：suspend_always → 延迟执行
    std::suspend_always initial_suspend() noexcept { return {}; }
    // 结束挂起：交给外部销毁
    std::suspend_always final_suspend() noexcept { return {}; }

    // co_return value
    void return_value(T v) noexcept { result = std::move(v); }

    // 协程内部异常会走到这里保存
    void unhandled_exception() noexcept { ex = std::current_exception(); }
  };

  std::coroutine_handle<promise_type> hdl;

  explicit Task(std::coroutine_handle<promise_type> h) : hdl(h) {}
  ~Task() {
    if (hdl)
      hdl.destroy();
  }

  // 禁止拷贝，移动允许
  Task(const Task &) = delete;
  Task &operator=(const Task &) = delete;
  Task(Task &&o) noexcept : hdl(std::exchange(o.hdl, {})) {}
  Task &operator=(Task &&o) noexcept {
    if (this != &o) {
      if (hdl)
        hdl.destroy();
      hdl = std::exchange(o.hdl, {});
    }
    return *this;
  }

  // 让 Task 可以被 co_await
  bool await_ready() noexcept {
    // 协程一开始是挂起的，所以 await_ready=false → 走 await_suspend
    return false;
  }

  void await_suspend(std::coroutine_handle<> caller) noexcept {
    // 简单版本：直接 resume 这个 Task；生产会放进调度器
    hdl.resume();
    // 这里简化：跑完 Task 之后，我们可以恢复 caller；本示例只做同步 resume
  }

  T await_resume() {
    // resume 回来之后，先检查异常
    if (hdl.promise().ex) {
      std::rethrow_exception(hdl.promise().ex);
    }
    return hdl.promise().result;
  }
};

// 特化 Task<void>，没有 return_value，用 return_void
template <> struct Task<void> {
  struct promise_type {
    std::exception_ptr ex;

    Task<void> get_return_object() {
      return Task<void>{
          std::coroutine_handle<promise_type>::from_promise(*this)};
    }
    std::suspend_always initial_suspend() noexcept { return {}; }
    std::suspend_always final_suspend() noexcept { return {}; }
    void return_void() noexcept {}
    void unhandled_exception() noexcept { ex = std::current_exception(); }
  };

  std::coroutine_handle<promise_type> hdl;

  explicit Task(std::coroutine_handle<promise_type> h) : hdl(h) {}
  ~Task() {
    if (hdl)
      hdl.destroy();
  }
  Task(const Task &) = delete;
  Task &operator=(const Task &) = delete;
  Task(Task &&o) noexcept : hdl(std::exchange(o.hdl, {})) {}
  Task &operator=(Task &&o) noexcept {
    if (this != &o) {
      if (hdl)
        hdl.destroy();
      hdl = std::exchange(o.hdl, {});
    }
    return *this;
  }

  bool await_ready() noexcept { return false; }
  void await_suspend(std::coroutine_handle<>) noexcept { hdl.resume(); }
  void await_resume() {
    if (hdl.promise().ex)
      std::rethrow_exception(hdl.promise().ex);
  }
};

// 测试
Task<int> compute() { co_return 42; }

Task<void> demo() {
  int v = co_await compute();
  std::cout << v << "\n";
  co_return;
}

int main() {
  auto t = demo();
  // 上面只是创建 Task，因为 initial_suspend 是 suspend_always，还没跑！
  // 我们手动 resume 根任务（简易调度）
  if (t.hdl)
    t.hdl.resume();
  return 0;
}
