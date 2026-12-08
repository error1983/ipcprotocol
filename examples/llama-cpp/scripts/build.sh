#!/usr/bin/env bash
# 拉取 llama.cpp（固定 commit）→ 打补丁 → 编译 llama-ipc
# 用法:
#   ./scripts/build.sh            # 编译
#   ./scripts/build.sh --model    # 下载 Qwen3.5-0.8B Q4_0 到 models/
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
LLAMA_DIR="${LLAMA_DIR:-$HERE/llama.cpp}"
LLAMA_REF="${LLAMA_REF:-4f4b5b261909eadb92758631c13506a7291b0c87}"   # 补丁已验证的 commit
MODEL_DIR="${MODEL_DIR:-$HERE/models}"
MODEL_FILE="$MODEL_DIR/Qwen3.5-0.8B-Q4_0.gguf"
MODEL_URL="https://huggingface.co/ggml-org/Qwen3.5-0.8B-GGUF/resolve/main/Qwen3.5-0.8B-Q4_0.gguf"

if [ "${1:-}" = "--model" ]; then
    mkdir -p "$MODEL_DIR"
    if [ -f "$MODEL_FILE" ]; then
        echo "[build] 模型已存在: $MODEL_FILE"
    else
        echo "[build] 下载模型（约 537MB）..."
        curl -fL --progress-bar -o "$MODEL_FILE" "$MODEL_URL"
    fi
    exit 0
fi

command -v cmake >/dev/null || { echo "缺少 cmake"; exit 1; }
command -v git   >/dev/null || { echo "缺少 git";   exit 1; }

if [ ! -d "$LLAMA_DIR/.git" ]; then
    echo "[build] 拉取 llama.cpp @ $LLAMA_REF"
    git init -q "$LLAMA_DIR"
    git -C "$LLAMA_DIR" remote add origin https://github.com/ggml-org/llama.cpp
    git -C "$LLAMA_DIR" fetch --depth 1 origin "$LLAMA_REF"
    git -C "$LLAMA_DIR" checkout -q FETCH_HEAD
else
    echo "[build] 复用已有仓库: $LLAMA_DIR"
fi

cd "$LLAMA_DIR"
if git apply --check "$HERE/patches/0001-add-llama-ipc.patch" 2>/dev/null; then
    git apply "$HERE/patches/0001-add-llama-ipc.patch"
    echo "[build] 补丁已应用"
else
    echo "[build] 补丁无法直接应用（上游可能已变动）。"
    echo "        可执行: LLAMA_REF=$LLAMA_REF rm -rf $LLAMA_DIR && ./scripts/build.sh"
    exit 1
fi

cmake -B build -G Ninja -DCMAKE_BUILD_TYPE=Release \
    -DLLAMA_BUILD_SERVER=OFF -DLLAMA_BUILD_EXAMPLES=OFF \
    -DLLAMA_BUILD_TESTS=OFF -DLLAMA_CURL=OFF -DLLAMA_BUILD_COMMON=ON
cmake --build build --target llama-ipc -j"$(nproc 2>/dev/null || echo 4)"

echo
echo "[build] 完成: $LLAMA_DIR/build/bin/llama-ipc"
echo "[build] 接着跑: node case.mjs"
