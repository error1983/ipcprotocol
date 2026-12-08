# 拉取 llama.cpp（固定 commit）→ 编译 llama-ipc（Windows / 纯 CPU / 静态链接）
#
# 用法:
#   .\scripts\build.ps1            编译（产物: llama.cpp\build-cpu\bin\llama-ipc.exe）
#   .\scripts\build.ps1 -Model     下载 Qwen3.5-0.8B Q4_0 到 models\
#   .\scripts\build.ps1 -Clean     删掉 build-cpu 重新配置
#
# 说明:
#   * 用 Ninja 而不是 "Visual Studio 17 2022" 生成器：本机装 VS2025 时旧生成器会直接失败。
#   * 用 -S/-B 显式指定源目录与构建目录：漏掉 -S 时 cmake 会把当前目录当源目录报错。
#   * GGML_OPENMP=OFF：否则会依赖 VCOMP140.DLL（需要装 VC 运行库），关掉后只剩 KERNEL32/ADVAPI32。
param(
    [switch]$Model,
    [switch]$Clean,
    [string]$LlamaDir = "",
    [string]$LlamaRef = "4f4b5b261909eadb92758631c13506a7291b0c87"
)

$ErrorActionPreference = "Stop"
$Here = Split-Path -Parent (Split-Path -Parent $MyInvocation.MyCommand.Path)
if (-not $LlamaDir) { $LlamaDir = Join-Path $Here "llama.cpp" }
$BuildDir  = Join-Path $LlamaDir "build-cpu"
$ModelDir  = Join-Path $Here "models"
$ModelFile = Join-Path $ModelDir "Qwen3.5-0.8B-Q4_0.gguf"
$ModelUrl  = "https://huggingface.co/ggml-org/Qwen3.5-0.8B-GGUF/resolve/main/Qwen3.5-0.8B-Q4_0.gguf"

function Write-Step($msg) { Write-Host "[build] $msg" }

# ---------- 模型 ----------
if ($Model) {
    New-Item -ItemType Directory -Force -Path $ModelDir | Out-Null
    if (Test-Path $ModelFile) {
        Write-Step "模型已存在: $ModelFile"
    } else {
        Write-Step "下载模型（约 537MB）..."
        Invoke-WebRequest -Uri $ModelUrl -OutFile "$ModelFile.part"
        Move-Item -Force "$ModelFile.part" $ModelFile
    }
    exit 0
}

# ---------- 源码 ----------
if (-not (Test-Path (Join-Path $LlamaDir ".git"))) {
    Write-Step "拉取 llama.cpp @ $LlamaRef"
    git init -q $LlamaDir
    git -C $LlamaDir remote add origin https://github.com/ggml-org/llama.cpp
    git -C $LlamaDir fetch --depth 1 origin $LlamaRef
    git -C $LlamaDir checkout -q FETCH_HEAD
}
if (-not (Test-Path (Join-Path $LlamaDir "tools\llama-ipc\main.cpp"))) {
    Write-Step "源码里没有 tools\llama-ipc，先应用补丁:"
    Write-Step "  git -C `"$LlamaDir`" apply `"$Here\patches\0001-add-llama-ipc.patch`""
    exit 1
}

if ($Clean -and (Test-Path $BuildDir)) { Remove-Item -Recurse -Force $BuildDir; Write-Step "已清理 $BuildDir" }

# ---------- 定位 VS 工具链 ----------
$vswhere = Join-Path "${env:ProgramFiles(x86)}" "Microsoft Visual Studio\Installer\vswhere.exe"
if (-not (Test-Path $vswhere)) { throw "找不到 vswhere.exe，请确认已安装 Visual Studio（含 C++ 工作负载）" }
$vsRoot = & $vswhere -latest -products * -requires Microsoft.VisualStudio.Component.VC.Tools.x86.x64 -property installationPath
if (-not $vsRoot) { throw "vswhere 没有找到带 MSVC 的 Visual Studio" }

$vcvars  = Join-Path $vsRoot "VC\Auxiliary\Build\vcvars64.bat"
$vsCmake = Join-Path $vsRoot "Common7\IDE\CommonExtensions\Microsoft\CMake\CMake\bin\cmake.exe"
$vsNinja = Join-Path $vsRoot "Common7\IDE\CommonExtensions\Microsoft\CMake\Ninja\ninja.exe"
if (-not (Test-Path $vcvars)) { throw "找不到 vcvars64.bat: $vcvars" }

$cmake = if (Test-Path $vsCmake) { $vsCmake } else { "cmake" }
$ninja = if (Test-Path $vsNinja) { $vsNinja } else { "ninja" }
Write-Step "VS:    $vsRoot"
Write-Step "cmake: $cmake"
Write-Step "ninja: $ninja"

# ---------- 配置 + 编译（必须在 vcvars64 环境里，否则没有 cl.exe） ----------
$bat = Join-Path $env:TEMP "llama-ipc-build.ps1.bat"
$script = @"
@echo off
call "$vcvars" >nul 2>&1
if errorlevel 1 ( echo [build] vcvars64 初始化失败 & exit /b 1 )

"$cmake" -S "$LlamaDir" -B "$BuildDir" -G Ninja -DCMAKE_MAKE_PROGRAM="$ninja" ^
  -DCMAKE_BUILD_TYPE=Release ^
  -DBUILD_SHARED_LIBS=OFF ^
  -DGGML_CUDA=OFF -DGGML_VULKAN=OFF -DGGML_OPENMP=OFF ^
  -DLLAMA_BUILD_SERVER=OFF -DLLAMA_BUILD_EXAMPLES=OFF ^
  -DLLAMA_BUILD_TESTS=OFF -DLLAMA_CURL=OFF ^
  -DCMAKE_MSVC_RUNTIME_LIBRARY=MultiThreaded
if errorlevel 1 ( echo [build] CMake 配置失败 & exit /b 1 )

"$cmake" --build "$BuildDir" --target llama-ipc
if errorlevel 1 ( echo [build] 编译失败 & exit /b 1 )

echo [build] 依赖检查：
dumpbin /dependents "$BuildDir\bin\llama-ipc.exe" | findstr /i ".dll"
exit /b 0
"@
Set-Content -LiteralPath $bat -Value $script -Encoding ASCII

& cmd /c "`"$bat`""
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

$exe = Join-Path $BuildDir "bin\llama-ipc.exe"
$size = [math]::Round((Get-Item $exe).Length / 1MB, 2)
Write-Host ""
Write-Step "完成: $exe ($size MB)"
Write-Step "自检: node win-selftest.mjs stdio|pipe-server|pipe-connect"
