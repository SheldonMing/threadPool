#include <iostream>
#include "threadpool.h"
#include <chrono>
#include <thread>

class MyTask : public TaskType
{
public:
    Any run() override
    {
        printf("tid: %lu is begin\n", std::this_thread::get_id());
        std::this_thread::sleep_for(std::chrono::seconds(2));
        printf("tid: %lu is end\n", std::this_thread::get_id());
        return 0;
    }
};

void test()
{
    ThreadPool pool;
    pool.start(3);
    Result res = pool.submitTask(std::make_shared<MyTask>());
    getchar();
};

/**
 * 需要获得线程函数执行完后的返回值
 *
 */
using ULONG = unsigned long long;
class MyTask2 : public TaskType
{
public:
    MyTask2(ULONG begin, ULONG end) : begin_(begin), end_(end) {}

    // 问题：如何设计run函数的返回值，可以表示任意类型
    // C++17 any类型，如果不用该特性，而是自己写一个Any类
    Any run() override
    {
        ULONG sum = 0;
        std::this_thread::sleep_for(std::chrono::seconds(3));
        printf("tid: %lu is begin\n", std::this_thread::get_id());
        for (ULONG i = begin_; i <= end_; ++i)
        {
            sum += i;
        }
        printf("tid: %lu is end\n", std::this_thread::get_id());
        return sum;
    }

private:
    ULONG begin_;
    ULONG end_;
};
void test2()
{
    {
        ThreadPool pool;
        pool.setMode(POOLMODE::MODE_CACHED);
        pool.start(2);
        pool.submitTask(std::make_shared<MyTask2>(1, 1e8));
        pool.submitTask(std::make_shared<MyTask2>(1 + 1e8, 2e8));
        pool.submitTask(std::make_shared<MyTask2>(1 + 2e8, 3e8));

        // Result res4 = pool.submitTask(std::make_shared<MyTask2>(1 + 2e8, 3e8));
        // Result res5 = pool.submitTask(std::make_shared<MyTask2>(1 + 2e8, 3e8));
        // Result res6 = pool.submitTask(std::make_shared<MyTask2>(1 + 2e8, 3e8));
        // Result res7 = pool.submitTask(std::make_shared<MyTask2>(1 + 2e8, 3e8));

        // Master - Slave模型前者分解任务，后者执行任务，等待各slave执行完任务，返回结果，master汇总结果并输出
        // printf("multi res = %lu\n", res1.get().cast_<ULONG>() + res2.get().cast_<ULONG>() + res3.get().cast_<ULONG>());

        // ULONG sum = 0;
        // for (ULONG i = 1; i <= 3e8; ++i)
        //     sum += i;
        // printf("single res = %lu\n", sum);
        // int sum = res.get().cast<int>(); // 阻塞等待任务执行完，获取返回值
    }
    printf("thread pool destoryed!\n");
    getchar();
};

int main()
{
    test2();
    return 0;
}