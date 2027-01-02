# 更新日志

## 0.3.4

- Linux 托盘改用 ksni（StatusNotifierItem），不依赖 GTK；Windows 托盘保持 tray-icon/muda/winit
- 非 Windows 默认配置路径遵循 XDG：`$XDG_CONFIG_HOME/gkdl/config.yaml`，回退 `~/.config/gkdl/config.yaml`
- 非 Windows 用 `xdg-open` 打开设置/日志文件夹
- Linux 无图形会话（`WAYLAND_DISPLAY` 与 `DISPLAY` 均未设置）时自动跳过托盘，`--no-tray` 可显式关闭
- 下载后命令 `.ps1` 的 powershell 包装仅在 Windows 生效，非 Windows 直接执行脚本
- 集成测试平台化：Unix 用带 shebang 的 `.sh` 脚本验证下载后命令
- CI 新增 Linux 检查与发行产物 `gkdl-v<版本>-linux-x86_64.zip`

## 0.3.3

- 依赖升级，代码无改动：
  - tray-icon 0.28 → 0.29（仅 KSNI 后端 Click 事件新增 activation_token，Windows 无变化）
  - flate2 1.1.11 → 1.2.0：新增可选 Sirocco 后端与压缩状态复用接口，默认后端仍为 miniz_oxide；
    锁文件随之新增可选依赖 sirocco 0.4.3、adler32furious 0.1.2
  - thiserror 2.0.21 → 2.0.27
  - tokio 1.55.0 → 1.55.1：修复 fs ReadDir 在 JoinError 后状态复位、io::copy_buf 在 EOF 后不再读、
    rt::CURRENT_PARKER 并发使用、sync::broadcast 在互斥区外丢弃值
  - 锁文件其余传递依赖刷新：cc 1.15.0 → 1.16.0、proc-macro2 1.0.107 → 1.0.113、
    syn 3.0.10 → 3.0.12、rustix 1.1.6 → 1.1.7、wasm-bindgen 系列 0.2.130 → 0.2.131、
    web-sys 0.3.107 → 0.3.108 等

## 0.3.2

- 依赖升级，代码无改动：
  - rusqlite 0.40 → 0.44（libsqlite3-sys 0.38 → 0.41），捆绑 SQLite 升到 3.55.0，
    修掉 RUSTSEC-2026-0459 / CVE-2026-119375：特制的一对 db 与 wal 文件能让查询返回进程内存里的陈旧字节
  - tray-icon 0.26 → 0.28、muda 0.21 → 0.22：带进上游修复——菜单打开期间调 set_icon / set_tooltip
    触发 RefCell 双借用 panic、Windows 10 1809 以下调 uxtheme 深色模式序号崩溃、深色模式菜单图标缺失
  - libloading 0.8 → 0.9、ico 0.4 → 0.6
  - 锁文件全量刷新：serde_json 1.0.157（RUSTSEC-2026-0649 / 0650 / 0659）、tokio 1.55
    （RUSTSEC-2026-0386，仅 Unix 的 AsyncFd）等

## 0.3.1

- aria2.getVersion 的 TLS 条目补回后端名：此前 `curlffi::tls_version` 只回传版本号，
  AriaNg「已启用功能」里显示成光杆 `TLS: 4.4.1`；函数更名 `tls_backend`，条目形如
  `TLS: LibreSSL 4.4.1`（发行 zip 附带的官方 mingw DLL 即 LibreSSL 4.4.1）

## 0.3.0

- 移除 curl crate（curl-sys 静态编译 curl 8.22.0，上游维护停滞），改为自写 FFI 绑定层 `src/download/curlffi.rs`，运行时动态加载 libcurl 8.x（唯一新增依赖 `libloading`）
  - Windows：加载 exe 同目录的 `libcurl-x64.dll`（官方 curl.se mingw 构建，LibreSSL TLS，无 CA 文件开箱即用）；发行 zip 改为 `gkdl.exe + libcurl-x64.dll`
  - Linux：加载系统 `libcurl.so.4`
- 构建不再编译 curl / nghttp2 的 C 源码，编译显著提速
- 传输语义不变：分段并行、工作窃取、慢线程检测、令牌桶限速、跨段连接复用、403/429 冷却、IDN 转码；中止机制由「进度回调 + 取消标志」等价替换 curl-rust 的 transfer drop-abort
- aria2.getVersion 的运行时版本条目（libcurl/TLS/zlib/nghttp2）改从 curl_version() 字符串解析

## 0.2.12

- 之前版本（无独立变更记录）
