## compile

```cpp
// TDM-GCC使用这个
g++ -std=c++20 -fcoroutines -o coroutine coroutine.cpp
```

## promise_type

- 一个协程返回类型必须提供对应的 promise_type
> get_return_object() 创建返回给调用者的对象
> initial_suspend() 决定协程刚创建时是否挂起
> final_suspend() 决定协程结束时如何处理
> return_void() 处理 co_return;
> unhandled_exception() 处理未捕获异常

```cpp
struct Task {
    struct promise_type {
        Task get_return_object() {
            return {};
        }

        std::suspend_always initial_suspend() {
            return {};
        }

        std::suspend_always final_suspend() noexcept {
            return {};
        }

        void return_void() {}

        void unhandled_exception() {
            std::terminate();
        }
    };
};
#include <coroutine>
std::coroutine_handle<> h;
handle.resume();  // 恢复协程
handle.destroy(); // 销毁协程帧
handle.done();    // 是否已经到达最终挂起点
```

## cpp coroutine vs golang goroutine

| 对比项       | C++20 Coroutine      | Go Goroutine           |
| ------------ | -------------------- | ---------------------- |
| 栈模型       | 无栈                 | 有栈                   |
| 状态保存     | Coroutine Frame      | Goroutine Stack        |
| 调度器       | 不内置               | Runtime 内置           |
| 创建执行单元 | 调用协程函数         | go func()              |
| 挂起         | co_await             | Runtime 自动管理       |
| 恢复         | Handle / Executor    | Runtime 调度           |
| 栈增长       | 不需要完整独立协程栈 | 动态增长和收缩         |
| 异常处理     | Promise 自定义       | Panic / Recover        |
| IO 集成      | 依赖库和 Executor    | Runtime 网络轮询等机制 |

### review

```md
- 无栈指的是没有独立的完整协程调用栈，协程帧仍然保存必要状态。
- suspend_always 会让 await_ready 返回 false，并在 await_suspend 阶段挂起协程。
- C++20 标准规定了协程机制，但不规定通用调度器。Go Runtime 则提供完整的 Goroutine 调度体系。
```

## 实现协程需要的接口

| 方法              | 职责               | 发生时机   |
| ----------------- | ------------------ | ---------- |
| `await_ready()`   | 判断是否需要挂起   | 挂起之前   |
| `await_suspend()` | 决定挂起后如何处理 | 准备挂起时 |
| `await_resume()`  | 获取恢复后的结果   | 恢复执行时 |

![awaiter 三阶段流程](assets/awaiter_flow.png)

```cpp
 struct suspend_always {
    bool await_ready() const noexcept {
        return false;
    }
    void await_suspend(std::coroutine_handle<> h) const noexcept {}
    void await_resume() const noexcept {}
 };
```
