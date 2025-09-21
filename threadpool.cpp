#include "threadpool.h"
#include <thread>
#include <functional>
#include <iostream>

const int TASK_MAX_NUM = INT32_MAX; // 任务队列最大任务数量
const int THREASD_MAX_NUM = 200;    // 线程池最大线程数量
const int THREAD_IDLE_TIME = 10;    // 线程空闲时间，单位：秒

ThreadPool::ThreadPool()
    : initThreadSize_(0),
      threadMaxSize_(THREASD_MAX_NUM),
      taskSize_(0),
      taskQueMaxSize_(TASK_MAX_NUM),
      mode_(POOLMODE::MODE_FIXED),
      isPoolRunning_(false),
      curThreadSize_(0),
      idleThreadSize_(0)
{
}

ThreadPool::~ThreadPool()
{
    isPoolRunning_ = false;
    // 等待所有线程池里的线程返回 线程的可能状态：
    // 阻塞 or 正在执行任务 or 有一个线程刚好进入threadFunc中的while循环里
    std::unique_lock<std::mutex> lock(taskQueMtx_);
    notEmpty_.notify_all(); // 唤醒所有线程，让线程池里的线程返回
    exitCond_.wait(lock, [&]() -> bool
                   { return threads_.size() == 0; });
}

void ThreadPool::setMode(POOLMODE mode)
{
    mode_ = mode;
}

void ThreadPool::setThreadMaxSize(size_t maxsize)
{
    if (checkRunningStatus()) // 线程池运行中，不允许修改
        return;
    threadMaxSize_ = maxsize;
}

void ThreadPool::setTaskQueMaxSize(size_t maxsize)
{
    if (checkRunningStatus()) // 线程池运行中，不允许修改
        return;
    taskQueMaxSize_ = maxsize;
}

// 提交任务，用户调用此接口，上传任务对象，生产任务
Result ThreadPool::submitTask(std::shared_ptr<TaskType> task)
{
    // 1.拿锁
    std::unique_lock<std::mutex> lock(taskQueMtx_);

    // 2.线程通信，等待任务队列有空余  wait wait_for wait_until
    // while (taskQue_.size() >= taskQueMaxSize_)
    // {
    //     notFull_.wait(lock); // 释放lock；阻塞，等待唤醒
    // }
    // 等价于上述三行while循环的代码
    // notFull_.wait(lock, [&]() -> bool{ return taskQue_.size() < taskQueMaxSize_; });
    // 注意：需要考虑阻塞不超过1s，否则判断任务提交失败，返回
    bool ret = notFull_.wait_for(lock, std::chrono::seconds(1), [&]() -> bool
                                 { return taskQue_.size() < taskQueMaxSize_; });
    if (!ret)
    {
        printf("task queue is full, submit task failed.\n");
        // 不采用此设计：随着task被执行完，会被析构掉，那么依赖于task的getResult方法也没了
        // return task->getResult();
        return Result(task, false);
    }

    // 3.任务放入队列
    taskQue_.push(task);
    ++taskSize_;

    // 4.通知线程列表，有任务可领取
    notEmpty_.notify_all();

    // cached模式下，任务处理紧急，空闲线程数量不够，可以创建新线程，适用场景：突发性小而快的任务
    if (mode_ == POOLMODE::MODE_CACHED &&
        taskSize_ > idleThreadSize_ &&
        threads_.size() < threadMaxSize_)
    {
        // 创建新线程时，线程函数需要访问当前线程池对象的成员变量
        auto ptr = std::make_unique<Thread>(std::bind(&ThreadPool::threadFunc, this, std::placeholders::_1));
        int tid = ptr->getId();
        threads_.emplace(tid, std::move(ptr));
        threads_[tid]->start();
        ++idleThreadSize_;
        ++curThreadSize_;
        printf("create new thread %d\n", tid);
    }

    return Result(task);
}

void ThreadPool::start(size_t initThreadSize)
{
    isPoolRunning_ = true;
    initThreadSize_ = initThreadSize;
    // 集中创建所有的初始线程对象
    for (size_t i = 0; i < initThreadSize_; ++i)
    {
        // 线程池中的线程对象去执行池中定义的线程函数threadFunc，this是ThreadPool对象的指针
        auto ptr = std::make_unique<Thread>(std::bind(&ThreadPool::threadFunc, this, std::placeholders::_1)); // c++14
        // unique_ptr不允许左值引用拷贝构造，但可以作资源转移
        threads_.emplace(ptr->getId(), std::move(ptr));
    }
    // 启动所有线程对象
    for (const auto &th : threads_)
    {
        th.second->start();
        ++idleThreadSize_;
        ++curThreadSize_;
    }
}

bool ThreadPool::checkRunningStatus() const
{
    return isPoolRunning_;
}

// 从任务队列取任务，消费任务
void ThreadPool::threadFunc(int tid)
{
    auto lastTime = std::chrono::high_resolution_clock().now();

    for (;;)
    {
        std::shared_ptr<TaskType> task = nullptr;
        { // 此作用域结束，即可释放lock，不耽误其他线程处理别的事情
            // 1.lock
            std::unique_lock<std::mutex> lock(taskQueMtx_);
            printf("thread %d try to get task......\n", tid);

            while (taskQue_.size() == 0)
            {
                if (!isPoolRunning_)
                {
                    threads_.erase(tid); // 移除线程列表中的某空闲线程
                    --idleThreadSize_;
                    --curThreadSize_;
                    printf("thread %d exit, because idle time too long.\n", tid);
                    exitCond_.notify_all();
                    return;
                }
                // cache模式下，回收掉空闲时间过长的超过初始线程数量的线程
                if (mode_ == POOLMODE::MODE_CACHED)
                {
                    if (std::cv_status::timeout == notEmpty_.wait_for(lock, std::chrono::seconds(1)))
                    {
                        auto now = std::chrono::high_resolution_clock().now();
                        auto dur = std::chrono::duration_cast<std::chrono::seconds>(now - lastTime);
                        if (dur.count() >= THREAD_IDLE_TIME &&
                            curThreadSize_ > initThreadSize_)
                        {
                            threads_.erase(tid); // 移除线程列表中的某空闲线程
                            --idleThreadSize_;
                            --curThreadSize_;
                            printf("thread %d exit, because idle time too long.\n", tid);
                            return;
                        }
                    }
                }
                else
                {
                    // 2.等待队列有任务
                    notEmpty_.wait(lock);
                }
                // if (!isPoolRunning_) // 线程要结束，回收线程资源
                // {
                //     threads_.erase(tid); // 移除线程列表中的某空闲线程
                //     printf("thread %lu exit, because idle time too long.\n", std::this_thread::get_id());
                //     exitCond_.notify_all();
                //     return;
                // }
            }
            --idleThreadSize_;
            printf("thread %d get task successfully!\n", tid);

            // 3.领取任务
            task = taskQue_.front();
            taskQue_.pop();
            --taskSize_;

            // 4.如还有任务，继续通知其他线程执行任务
            if (taskQue_.size() > 0)
            {
                notEmpty_.notify_all();
            }

            // 5.通知生产者可继续发布任务
            notFull_.notify_all();
        }

        // 6.执行任务，多态
        if (task != nullptr)
        {
            // task->run();
            task->exec();
        }
        ++idleThreadSize_;
        lastTime = std::chrono::high_resolution_clock().now();
    }
}

int Thread::generateId_ = 0;

Thread::Thread(ThreadFunc func)
    : func_(func),
      threadId_(generateId_++) {}

Thread::~Thread() {}

void Thread::start()
{
    std::thread t(func_, threadId_); // 创建线程对象，传入线程函数对象
    t.detach();                      // 分离线程
}

int Thread::getId() const
{
    return threadId_;
}

Result::Result(std::shared_ptr<TaskType> ptr, bool isvalid)
    : task_ptr(ptr),
      isVaild_(isvalid)
{
    task_ptr->setResult(this); // 让任务对象持有当前Result对象的指针
}

Any Result::get()
{
    if (!isVaild_)
        return "";
    sem_.wait(); // 阻塞等待任务执行完
    return std::move(any_);
}

void Result::setVal(Any any)
{
    try
    {
        any_ = std::move(any);
        sem_.post(); // 释放信号量资源，唤醒阻塞的get方法
    }
    catch (...)
    {
        getchar();
    }
}

void TaskType::setResult(Result *result)
{
    result_ = result;
}

void TaskType::exec()
{
    if (result_ != nullptr)
    {
        result_->setVal(run()); // 多态调用用户重写的run方法
    }
}