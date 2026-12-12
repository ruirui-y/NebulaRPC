#!/usr/bin/env bash
# NebulaRPC 一键构建（Ubuntu 22.04 / 24.04）
#
# 干三件事：装齐依赖 → 按 preset 配置编译 → 可选跑 ctest。
# 重复执行是安全的：装过的包 apt 会跳过，配好的构建目录走增量编译。
#
# 用法：
#   bash scripts/build_ubuntu.sh              # release 构建
#   bash scripts/build_ubuntu.sh --debug      # debug 构建
#   bash scripts/build_ubuntu.sh --test       # 编完顺手跑 ctest
#   bash scripts/build_ubuntu.sh --no-apt     # 不装包（依赖已经齐了、或者没网）
#
# 为什么单独写一个：README 里那四行命令漏了 libpq-dev（nebula/db/CMakeLists.txt:6 要求
# libpq>=14）和 libfmt-dev，换台机器照抄就会在 find_package 那一步断掉。
set -euo pipefail

PRESET=linux-release
BUILD_PRESET=build-linux-release
TEST_PRESET=test-linux-release
DO_APT=1
DO_TEST=0

for arg in "$@"; do
    case "$arg" in
        --debug)  PRESET=linux-debug; BUILD_PRESET=build-linux-debug; TEST_PRESET=test-linux-debug ;;
        --test)   DO_TEST=1 ;;
        --no-apt) DO_APT=0 ;;
        -h|--help)
            sed -n '2,14p' "$0"
            exit 0
            ;;
        *)
            echo "不认识的参数：$arg（可用：--debug --test --no-apt --help）" >&2
            exit 2
            ;;
    esac
done

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
echo "工程根目录：$ROOT"

# 一、依赖：只装 CMake 里真正 find_package 的那几样
#     spdlog（nebula/CMakeLists.txt:1）、Protobuf（nebula/rpc/CMakeLists.txt:3）、
#     Threads、libpq>=14（nebula/db/CMakeLists.txt:6）、fmt（spdlog 的头文件要用）
if [ "$DO_APT" = 1 ]; then
    echo "== 1/3 装依赖（要 sudo）=="
    sudo apt-get update -qq
    sudo apt-get install -y --no-install-recommends \
        build-essential cmake ninja-build pkg-config git \
        protobuf-compiler libprotobuf-dev libspdlog-dev libfmt-dev libpq-dev
else
    echo "== 1/3 跳过装依赖（--no-apt）=="
fi

# preset 用的生成器是 Ninja；--no-apt 时它可能还没装，先给一句人话提示，
# 否则 CMake 只会甩一句 "unable to find a build program corresponding to Ninja"
if ! command -v ninja >/dev/null 2>&1; then
    echo "!! 没装 ninja（preset 用的生成器就是它）：先 sudo apt install -y ninja-build，或者去掉 --no-apt 重跑" >&2
    exit 1
fi

# 二、配置 + 编译。preset 定义在 CMakePresets.json，产物落在 build/<preset>/bin
echo "== 2/3 配置并编译：preset $PRESET =="
cmake --preset "$PRESET"
cmake --build --preset "$BUILD_PRESET" -j"$(nproc)"

# 三、可选自测。挂着的用例不挡构建，只报出来
if [ "$DO_TEST" = 1 ]; then
    echo "== 3/3 ctest =="
    ctest --preset "$TEST_PRESET" --output-on-failure || true
else
    echo "== 3/3 跳过 ctest（要跑就加 --test）=="
fi

echo
echo "== 完成，可执行文件 =="
ls -1 "build/$PRESET/bin" 2>/dev/null | head -20 || echo "（没找到 build/$PRESET/bin，看看上面的报错）"
