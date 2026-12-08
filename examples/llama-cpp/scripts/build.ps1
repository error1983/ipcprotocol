# 拉取 llama.cpp（固定 commit）→ 打补丁 → 编译 llama-ipc（Windows）
# 用法:
#   .\scripts\build.ps1            编译
#   .\scripts\build.ps1 -Model     下载 Qwen3.5-0.8B Q4_0 到 models\
param(
    [switch]$Model,
    [string]$LlamaDir = "",
    [string]$LlamaRef = "4f4b5b261909eadb92758631c13506a7291b0c87"
)

$ErrorActionPreference = "Stop"
$Here = Split-Path -Parent (Split-Path -Parent $MyInvocation.MyCommand.Path)
if (-not $LlamaDir) { $LlamaDir = Join-Path $Here "llama.cpp" }
$ModelDir  = Join-Path $Here "models"
$ModelFile = Join-Path $ModelDir "Qwen3.5-0.8B-Q4_0.gguf"
$ModelUrl  = "https://huggingface.co/ggml-org/Qwen3.5-0.8B-GGUF/resolve/main/Qwen3.5-0.8B-Q4_0.gguf"

if ($Model) {
    New-Item -ItemType Directory -Force -Path $ModelDir | Out-Null
    if (Test-Path $ModelFile) {
        Write-Host "[build] 模型已存在: $ModelFile"
    } else {
        Write-Host "[build] 下载模型（约 537MB）..."
        Invoke-WebRequest -Uri $ModelUrl -OutFile $ModelFile
    }
    exit 0
}

if (-not (Test-Path (Join-Path $LlamaDir ".git"))) {
    Write-Host "[build] 拉取 llama.cpp @ $LlamaRef"
    git init -q $LlamaDir
    git -C $LlamaDir remote add origin https://github.com/ggml-org/llama.cpp
    git -C $LlamaDir fetch --depth 1 origin $LlamaRef
    git -C $LlamaDir checkout -q FETCH_HEAD
}

Push-Location $LlamaDir
try {
    $patch = Join-Path $Here "patches\0001-add-llama-ipc.patch"
    git apply --check $patch
    if ($LASTEXITCODE -ne 0) {
        Write-Host "[build] 补丁无法应用（上游可能已变动）。"
        Write-Host "        可删除 $LlamaDir 后重跑，或设置 -LlamaRef"
        exit 1
    }
    git apply $patch
    Write-Host "[build] 补丁已应用"

    # 单文件取向：静态链接，不依赖同目录 ggml*.dll / llama.dll
    cmake -B build -G "Visual Studio 17 2022" -A x64 `
        -DBUILD_SHARED_LIBS=OFF `
        -DGGML_CUDA=OFF -DGGML_VULKAN=OFF `
        -DLLAMA_BUILD_SERVER=OFF -DLLAMA_BUILD_EXAMPLES=OFF `
        -DLLAMA_BUILD_TESTS=OFF -DLLAMA_CURL=OFF `
        -DCMAKE_MSVC_RUNTIME_LIBRARY=MultiThreaded
    cmake --build build --config Release --target llama-ipc
}
finally {
    Pop-Location
}

Write-Host ""
Write-Host "[build] 完成: $LlamaDir\build\bin\Release\llama-ipc.exe"
Write-Host "[build] 接着跑: node case.mjs"
