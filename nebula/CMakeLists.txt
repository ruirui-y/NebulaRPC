find_package(spdlog REQUIRED)

add_subdirectory(net)
add_subdirectory(rpc)

# PostgreSQL 异步访问层（libpq-dev）。这套东西只有本机在用，不做开关，直接编。
add_subdirectory(db)
