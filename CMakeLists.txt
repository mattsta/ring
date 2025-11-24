cmake_minimum_required(VERSION 3.10)

project(ring C)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

if (TARGET ${PROJECT_NAME})
    return()
endif()

add_subdirectory(src)
# vi:ai et sw=4 ts=4:
