# Producer 稳定性 Demo

这个 demo 用于压测两个 C Producer 的并发写入、创建和析构稳定性。

- 固定 Project: `shuizhao-demo-test`
- 固定 Logstore: `test`
- `producer-1`: topic 为 `producer-1`，进程内只创建一次，持续 100 条/秒写入，默认退出时也不调用 `destroy_log_producer`
- `producer-2`: topic 为 `producer-2`，每轮创建后并发写入 60 秒，然后先停止写入线程并 `join`，再调用 `destroy_log_producer`，随后重新创建进入下一轮
- 单条日志发送不打印日志；demo 会打印创建、停止、析构、发送回调和每秒聚合写入统计

## Windows 依赖下载

推荐使用 Visual Studio 2022 + vcpkg。直接打开 Visual Studio 的项目使用动态 curl，配置最少。

1. 安装 Visual Studio 2022，勾选 `Desktop development with C++`，包含 MSVC、Windows SDK、CMake。
2. 下载并初始化 vcpkg:

```bat
git clone https://github.com/microsoft/vcpkg C:\dev\vcpkg
cd /d C:\dev\vcpkg
bootstrap-vcpkg.bat
vcpkg install curl:x64-windows
setx VCPKG_ROOT C:\dev\vcpkg
```

如果要编译 Win32 配置，再额外安装：

```bat
vcpkg install curl:x86-windows
```

`curl:x64-windows` 会自动拉取并编译 curl 需要的依赖。执行 `setx` 后，需要重新打开 Visual Studio，让 `VCPKG_ROOT` 生效。

## 直接用 Visual Studio 运行

打开这个 solution：

```text
projects\windows\producer_stability_demo\producer_stability_demo.sln
```

选择 `Debug | x64`，项目里已经配置了：

- SDK 所有 `.c` 源文件
- `producer_stability_demo.cpp`
- vcpkg include/lib 路径，默认读取 `VCPKG_ROOT`，没有设置时默认用 `C:\dev\vcpkg`
- Debug 启动时的 curl DLL 路径：`$(VcpkgRoot)\installed\$(VcpkgTriplet)\debug\bin`

运行前设置环境变量。可以在系统环境变量里设置，也可以在 Visual Studio 的 `Project Properties -> Debugging -> Environment` 中追加，注意保留已有的 `PATH=...` 行：

```text
PATH=$(VcpkgRoot)\installed\$(VcpkgTriplet)\debug\bin;%PATH%
SLS_ENDPOINT=cn-hangzhou.log.aliyuncs.com
SLS_ACCESS_KEY_ID=<your_access_key_id>
SLS_ACCESS_KEY_SECRET=<your_access_key_secret>
```

如果使用 STS token，再加：

```text
SLS_SECURITY_TOKEN=<your_security_token>
```

然后按 `F5` 即可用 Debug 模式运行。默认会一直运行，直到按 `Ctrl+C` 或停止调试。

## 可选：CMake Debug 编译

在 `x64 Native Tools Command Prompt for VS 2022` 中执行：

```bat
cd /d <aliyun-log-c-sdk>\sample\producer_stability_demo

cmake -S . -B build -G "Visual Studio 17 2022" -A x64 ^
  -DCMAKE_TOOLCHAIN_FILE=C:\dev\vcpkg\scripts\buildsystems\vcpkg.cmake ^
  -DVCPKG_TARGET_TRIPLET=x64-windows

cmake --build build --config Debug
```

生成的可执行文件：

```text
sample\producer_stability_demo\build\Debug\log_producer_stability_demo.exe
```

也可以打开 `build\log_producer_stability_demo.sln`，选择 `Debug | x64` 后用 Visual Studio 调试运行。

## 运行

Endpoint 不要带 `http://`，SDK 内部会拼接协议。

CMD 示例：

```bat
set PATH=C:\dev\vcpkg\installed\x64-windows\debug\bin;%PATH%
set SLS_ENDPOINT=cn-hangzhou.log.aliyuncs.com
set SLS_ACCESS_KEY_ID=<your_access_key_id>
set SLS_ACCESS_KEY_SECRET=<your_access_key_secret>

build\Debug\log_producer_stability_demo.exe
```

PowerShell 示例：

```powershell
$env:PATH = "C:\dev\vcpkg\installed\x64-windows\debug\bin;$env:PATH"
$env:SLS_ENDPOINT = "cn-hangzhou.log.aliyuncs.com"
$env:SLS_ACCESS_KEY_ID = "<your_access_key_id>"
$env:SLS_ACCESS_KEY_SECRET = "<your_access_key_secret>"

.\build\Debug\log_producer_stability_demo.exe
```

默认会一直运行，直到按 `Ctrl+C`。如果要跑固定时长，例如 1 小时：

```bat
build\Debug\log_producer_stability_demo.exe --total-seconds 3600
```

如果使用 STS token：

```bat
set SLS_SECURITY_TOKEN=<your_security_token>
build\Debug\log_producer_stability_demo.exe
```

## 常用参数

```text
--endpoint <endpoint>                等价于 SLS_ENDPOINT
--access-id <id>                     等价于 SLS_ACCESS_KEY_ID
--access-key <secret>                等价于 SLS_ACCESS_KEY_SECRET
--security-token <token>             等价于 SLS_SECURITY_TOKEN
--total-seconds <n>                  总运行秒数，0 表示无限运行
--producer2-cycles <n>               producer-2 创建/写入/析构轮数，0 表示无限轮
--producer2-active-seconds <n>       producer-2 每轮写入秒数，默认 60
--producer2-pause-ms <n>             producer-2 析构后重新创建前的暂停，默认 1000
--logs-per-second <n>                每个活跃 producer 每秒写入条数，默认 100
--send-thread-count <n>              每个 producer 的发送线程数，默认 2
--cleanup-producer1                  退出时也 destroy producer-1；默认不 destroy
--quiet-success-callback             不打印成功发送回调，只打印失败回调和每秒统计
```

为了符合本次稳定性测试目标，默认情况下 `producer-1` 在程序退出时也不会调用 `destroy_log_producer`，并且不会调用 `log_producer_env_destroy`。如果需要验证完整清理流程，可以额外加 `--cleanup-producer1`。

## 预期日志

关键日志包括：

- `producer-1 create producer done`
- `producer-1 writer started`
- `producer-2 create producer begin/done`
- `producer-2 cycle N writer phase begin`
- `producer-2 cycle N stopping writer before destroy`
- `producer-2 cycle N writer joined; destroy next`
- `producer-2 destroy producer begin/done`
- `producer-1 add summary` 和 `producer-2 add summary`
- `send callback failed`，用于定位网络、鉴权、quota 或服务端错误

每秒聚合统计中的 `ok_delta` 正常应接近 `100`。`drop_delta` 增加表示 producer 缓冲区满或发送端跟不上；`invalid_delta` 增加通常表示写入线程仍在对已析构 client 写入，需要重点排查。
