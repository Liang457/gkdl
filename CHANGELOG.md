# 更新日志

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
