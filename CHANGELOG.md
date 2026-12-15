# 更新日志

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
