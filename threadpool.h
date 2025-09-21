#ifndef THREADPOOL_H
#define THREADPOOL_H

#include <vector>
#include <queue>
#include <memory>
#include <atomic>
#include <mutex>
#include <condition_variable>
#include <functional>
#include <unordered_map>
#include <thread>

// （咱不李姐？）可以接收任意类型的数据，类似于c++17中提供的std::any
class Any
{
public:
    Any() = default;
    ~Any() = default;
    Any(const Any &other) = delete;            // 禁止拷贝构造
    Any &operator=(const Any &other) = delete; // 禁止拷贝赋值
    Any(Any &&othr) = default;                 // 允许移动构造
    Any &operator=(Any &&other) = default;     // 允许移动赋值

    template <typename T>
    Any(T base) : base_(std::make_unique<Derived<T>>(base)) {} // 允许Any类的构造函数支持任意类型的数据

    // 获取Any类型对象里的data数据成员
    template <typename T>
    T cast_() // 从base中找到其对应的derived对象，并获得其data成员变量
    {
        Derived<T> *pd = dynamic_cast<Derived<T> *>(base_.get());
        if (pd == nullptr)
            throw "type is incompatiable!";
        return pd->data_;
    }

private:
    class Base // 基类
    {
    public:
        virtual ~Base() {}; // 虚析构函数
    };

    template <typename T>
    class Derived : public Base // 派生类
    {
    public:
        Derived() = default;
        ~Derived() = default;
        Derived(T data) : data_(data) {}
        T data_;
    };

private:
    std::unique_ptr<Base> base_;
};

// 实现一个信号量的类 mutex + 条件变量
class Semaphore
{
public:
    Semaphore(size_t cnt = 0) : cnt_(cnt) {}
    ~Semaphore() = default;
    Semaphore(const Semaphore &) = delete;            // 禁止拷贝构造
    Semaphore &operator=(const Semaphore &) = delete; // 禁止拷贝赋值
    Semaphore(Semaphore &&) = default;                // 允许移动构造
    Semaphore &operator=(Semaphore &&) = default;     // 允许移动赋值

    // 获取信号量资源
    void wait()
    {
        std::unique_lock<std::mutex> lock(mtx_);
        cond_.wait(lock, [&]() -> bool
                   { return cnt_ > 0; });
        --cnt_;
    }

    // 释放信号量资源
    void post()
    {
        std::unique_lock<std::mutex> lock(mtx_);
        ++cnt_;
        cond_.notify_all();
    }

private:
    size_t cnt_;
    std::mutex mtx_;
    std::condition_variable cond_;
};

class Result; // 前置声明

// 抽象的任务基类
class TaskType
{
public:
    TaskType() : result_(nullptr) {}
    ~TaskType() = default;

    void exec();
    void setResult(Result *result);
    virtual Any run() = 0; // 用户自定义实现run方法
private:
    Result *result_; // result比task的生命周期长
};

// ---重点！！实现接收 提交到线程池task任务队列执行完成后的 类型为Result的返回值
class Result
{
public:
    Result(std::shared_ptr<TaskType> ptr = nullptr, bool isvalid = true);
    ~Result() = default;
    Result(Result &&) = default;                // 允许移动构造
    Result &operator=(Result &&) = default;     // 允许移动赋值
    Result(const Result &) = delete;            // 禁止拷贝构造
    Result &operator=(const Result &) = delete; // 禁止拷贝赋值

    void setVal(Any any); // 1.设置任务执行完的返回值
    Any get();            // 2.用户调用该方法获取任务task执行完后的返回值

private:
    Any any_;                           // 保存任务执行完后的返回值
    Semaphore sem_;                     // 信号量，阻塞等待任务执行完
    std::shared_ptr<TaskType> task_ptr; // 指向需要获取返回值的任务对象
    std::atomic_bool isVaild_;          // 标记当前获取的返回值是否有效
};

// 线程池工作模式，加上class限定作用域，防止与其他枚举变量冲突
enum class POOLMODE
{
    MODE_FIXED = 1, // 线程数量固定不变
    MODE_CACHED = 2 // 线程数量动态变化
};

class Thread
{
public:
    // 线程函数对象类型
    using ThreadFunc = std::function<void(int)>;
    Thread() = default;
    Thread(ThreadFunc func);
    ~Thread();

    void start(); // 线程启动
    int getId() const;

private:
    ThreadFunc func_; // 线程函数对象
    static int generateId_;
    int threadId_; // 线程id
};

class ThreadPool
{
public:
    ThreadPool();
    ~ThreadPool();
    ThreadPool(const ThreadPool &) = delete;
    ThreadPool &operator=(const ThreadPool &) = delete;

    void setMode(POOLMODE mode_);                                                  // 设置线程池工作模式
    void setThreadMaxSize(size_t threadMaxSize);                                   // 设置任务队列最大任务数量
    void setTaskQueMaxSize(size_t taskQueMaxSize_);                                // 设置任务队列最大任务数量
    void start(size_t initThreadSize = (size_t)std::thread::hardware_concurrency); // 启动线程池
    Result submitTask(std::shared_ptr<TaskType> task);                             // 生产者，提交任务

private:
    void threadFunc(int tid); // 消费者，工作线程函数

    bool checkRunningStatus() const;

private:
    // std::vector<std::unique_ptr<Thread>> threads_; // 线程容器，使用unique_ptr自动管理指针
    std::unordered_map<int, std::unique_ptr<Thread>> threads_;
    size_t initThreadSize_; // 线程池初始线程数量
    size_t threadMaxSize_;  // 线程池最大线程数量

    // std::queue<TaskType *> taskQue_; // 使用基类指针调用重写的run方法实现多态，但是基类裸指针TaskType *会引发内存泄漏
    std::queue<std::shared_ptr<TaskType>> taskQue_; // 任务队列
    std::atomic_uint taskSize_;                     // 任务数量
    size_t taskQueMaxSize_;                         // 任务队列最大任务数量

    /**
     * 线程通信
     */
    std::mutex taskQueMtx_;            // 保护任务队列的互斥锁
    std::condition_variable notEmpty_; // 任务队列不为空的条件变量
    std::condition_variable notFull_;  // 任务队列不为满的条件变量
    std::condition_variable exitCond_; // 线程池销毁时，等待线程池里所有线程返回

    POOLMODE mode_;                  // 线程池工作模式
    std::atomic_bool isPoolRunning_; // 线程池是否在运行
    std::atomic_int curThreadSize_;  // 线程池当前线程数量
    std::atomic_int idleThreadSize_; // 空闲线程数量
};

#endif // THREADPOOL_H