cmake_minimum_required(VERSION 3.10)
project(threadPool)

# 设置 C++ 标准
set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

# 包含当前目录（用于头文件）
include_directories(${CMAKE_SOURCE_DIR})

# 自动获取当前目录下所有 cpp 文件
file(GLOB SOURCES *.cpp)

# 生成可执行文件
add_executable(threadPool ${SOURCES})
