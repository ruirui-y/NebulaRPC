# PostgreSQL 异步访问层：四条 Pipeline 连接，全程不阻塞 EventLoop。
#
# 需要 libpq-dev。这个目录是无条件编的（用户要求：不加开关，直接全量编译）。
find_package(Threads REQUIRED)
find_package(PkgConfig REQUIRED)
pkg_check_modules(LIBPQ REQUIRED IMPORTED_TARGET libpq>=14)

add_library(nebula_db STATIC
    db_connection.cpp
    db_executor.cpp
)

target_include_directories(nebula_db
    PUBLIC
        ${PROJECT_SOURCE_DIR}
)

target_link_libraries(nebula_db
    PUBLIC
        nebula_build_options
        nebula_net
        Threads::Threads
        spdlog::spdlog
        PkgConfig::LIBPQ
)
