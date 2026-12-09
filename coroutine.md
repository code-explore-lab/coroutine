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

# `await_suspend()` 的三种返回类型

这是学习 C++ 协程容易忽略的点：`await_suspend()` 支持返回 `void` / `bool` / `std::coroutine_handle<>`，对应三种不同控制语义。

```cpp
//返回 `void`：协程挂起
void await_suspend(std::coroutine_handle<> h) {
    scheduler.enqueue(h);
}
//动态选择是否挂起
bool await_suspend(std::coroutine_handle<> h) {
    if (ready) {
        return false;
    }
    register_callback(h);
    return true;
}
//把执行权直接转移给另一个协程，而不是回到调用方。
std::coroutine_handle<> await_suspend(std::coroutine_handle<> h) {
    return another_coroutine;
}
```

![3种await_suspend区别](assets/await_suspend.png)

## co_await expr 展开

```cpp
auto &&a = expr;
if (!a.await_ready()) {
    a.await_suspend(h);
    // 协程挂起，返回调用方
}
auto ret = a.await_resume();
```

## Awaitable vs Awaiter

- **Awaitable = 可以被 `co_await` 作用的东西；Awaiter = 真正拥有 `await_ready / await_suspend / await_resume` 这三个函数的对象。**
  > **对外给用户一个干净、稳定的 Awaitable；内部实现细节藏在 Awaiter 里**。

```cpp
// 对外给用户：Awaitable，轻量、干净
struct ReadOp {
    int fd;
    char* buf;
    // 提供转换，产出真正干活的 awaiter
    auto operator co_await() {
        return ReadAwaiter{fd, buf};
    }
};

// 内部：Awaiter，实现协程等待协议
struct ReadAwaiter {
    int fd;
    char* buf;

    bool await_ready() const noexcept;
    void await_suspend(std::coroutine_handle<> h) const noexcept;
    int await_resume() noexcept;
};

```

![cpp vs go](assets/cppvsgo.png)

## 立即完成Awaiter

```cpp
if (!awaiter.await_ready()) {
    // 只有不 ready 才进入挂起流程
    awaiter.await_suspend(handle);
}

awaiter.await_resume();
```

![co_await](assets/co_await.png)

## 协程类型

> Task<T>：表示一个异步任务，可以返回一个结果。
> Generator<T>：表示一个生成器，可以逐个产生数据。

![Task vs Generator](assets/task_generator.png)

- C++20 协程只是挂起 / 恢复语法；你要自己实现：

```txt
- `task<T>`：持有 coroutine_handle，RAII 销毁；
- `when_all`：等待一组协程全部完成；
- `async_scope`：收集 spawn 出来的子任务，析构时等待全部完成。
```

## 结构化并发

- **结构化并发是一层库约定（scope + join + 异常）**。
  > 子任务在父作用域内 spawn
  > 父离开 scope 前隐式 join 全部子任务；
  > 任意子任务异常可以向上传播，不会静默丢异常。

## co_await ts... 展开是什么

- 协程函数里 `co_return val`：把值交给这个 `task<int>` 的 `promise_type`。

```
auto tup = std::tuple{co_await ts...};
```

参数包展开之后等价于：

```
auto v1 = co_await ts1;
auto v2 = co_await ts2;
auto v3 = co_await ts3;
auto tup = std::tuple{v1, v2, v3};
```

执行顺序：

- 先 `co_await ts1`：挂起，等 ts1 全部跑完、返回结果，才继续往下
- 再 `co_await ts2`
- 再 `co_await ts3`

## 为什么和 `scope.spawn` 不一样

`scope.spawn` 的语义：

> 把子任务立刻交给调度器入队，父协程继续往下走；父 scope 析构的时候统一等全部子任务结束。

流程：

```
async_scope scope;
scope.spawn(taskA);
scope.spawn(taskB);
scope.spawn(taskC);
// 到这里 A/B/C 都已经在调度队列里并发跑了
// scope 离开作用域自动等待全部完成
```
