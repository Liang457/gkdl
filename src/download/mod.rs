//! 下载引擎：源探测、工作窃取调度、多连接分段下载与落盘。

pub mod config;
/// libcurl FFI 绑定层：运行时动态加载，unsafe 集中于此。
pub mod curlffi;
pub mod detector;
pub mod engine;
pub mod pwrite_writer;
pub mod rate_limit;
pub mod scheduler;
pub mod segment;
pub mod source;
pub mod worker;
pub mod writer;

// 文件名保留 curl.rs（libcurl 传输层）；模块名用 http，避免与旧 curl crate 的路径写法混淆
#[path = "curl.rs"]
pub mod http;
