//! libcurl FFI 绑定层：运行时动态加载系统 libcurl，手写符号表与常量。
//!
//! 取代 curl-rust（上游停滞，静态编译整份 curl 源码拖慢构建）。Windows 加载
//! `libcurl-x64.dll`（官方 curl.se mingw 构建，exe 同目录优先）；Unix 加载系统
//! `libcurl.so.4`。库进程内只加载一次并全局保活（不调 global_cleanup，随进程退出）。
//! 所有 unsafe 集中在本文件，对外只暴露安全封装（EasyHandle / Slist / 闭包回调）。

use anyhow::{anyhow, Result};
use libloading::Library;
use std::ffi::{c_char, c_int, c_long, c_void, CStr, CString};
use std::ptr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

pub type CurlCode = c_int;
pub type CurlOption = c_int;

// ---------- 常量（libcurl ABI 稳定值，对照 curl-sys 0.4.91 lib.rs / curl/curl.h 核对） ----------

/// CURLOPT 类型：对象指针
const CURLOPTTYPE_OBJECTPOINT: CurlOption = 10_000;
/// CURLOPT 类型：函数指针
const CURLOPTTYPE_FUNCTIONPOINT: CurlOption = 20_000;

pub const OPT_URL: CurlOption = CURLOPTTYPE_OBJECTPOINT + 2;
pub const OPT_WRITEDATA: CurlOption = CURLOPTTYPE_OBJECTPOINT + 1;
pub const OPT_RANGE: CurlOption = CURLOPTTYPE_OBJECTPOINT + 7;
pub const OPT_ERRORBUFFER: CurlOption = CURLOPTTYPE_OBJECTPOINT + 10;
pub const OPT_WRITEFUNCTION: CurlOption = CURLOPTTYPE_FUNCTIONPOINT + 11;
pub const OPT_POSTFIELDS: CurlOption = CURLOPTTYPE_OBJECTPOINT + 15;
pub const OPT_REFERER: CurlOption = CURLOPTTYPE_OBJECTPOINT + 16;
pub const OPT_USERAGENT: CurlOption = CURLOPTTYPE_OBJECTPOINT + 18;
pub const OPT_LOW_SPEED_LIMIT: CurlOption = 19;
pub const OPT_LOW_SPEED_TIME: CurlOption = 20;
pub const OPT_HTTPHEADER: CurlOption = CURLOPTTYPE_OBJECTPOINT + 23;
pub const OPT_NOPROGRESS: CurlOption = 43;
pub const OPT_NOBODY: CurlOption = 44;
pub const OPT_FOLLOWLOCATION: CurlOption = 52;
pub const OPT_POST: CurlOption = 47;
pub const OPT_XFERINFODATA: CurlOption = CURLOPTTYPE_OBJECTPOINT + 57; // = CURLOPT_PROGRESSDATA
pub const OPT_MAXREDIRS: CurlOption = 68;
pub const OPT_POSTFIELDSIZE: CurlOption = 60;
pub const OPT_HEADERFUNCTION: CurlOption = CURLOPTTYPE_FUNCTIONPOINT + 79;
pub const OPT_HTTP_VERSION: CurlOption = 84;
pub const OPT_ACCEPT_ENCODING: CurlOption = CURLOPTTYPE_OBJECTPOINT + 102;
pub const OPT_TIMEOUT_MS: CurlOption = 155;
pub const OPT_CONNECTTIMEOUT_MS: CurlOption = 156;
pub const OPT_HEADERDATA: CurlOption = CURLOPTTYPE_OBJECTPOINT + 29; // = CURLOPT_WRITEHEADER
pub const OPT_XFERINFOFUNCTION: CurlOption = CURLOPTTYPE_FUNCTIONPOINT + 219;

/// CURLINFO_LONG(0x200000) + 2
pub const INFO_RESPONSE_CODE: CurlOption = 0x200000 + 2;

/// HTTPS 走 HTTP/2（ALPN 协商，失败自动回落 1.1）
pub const HTTP_VERSION_2TLS: c_int = 4;

pub const CURLE_OK: CurlCode = 0;
pub const CURLE_COULDNT_RESOLVE_HOST: CurlCode = 6;
pub const CURLE_COULDNT_CONNECT: CurlCode = 7;
pub const CURLE_PARTIAL_FILE: CurlCode = 18;
pub const CURLE_WRITE_ERROR: CurlCode = 23;
pub const CURLE_OPERATION_TIMEDOUT: CurlCode = 28;
pub const CURLE_ABORTED_BY_CALLBACK: CurlCode = 42;

/// 值 3 即 CURL_GLOBAL_ALL（= CURL_GLOBAL_SSL | CURL_GLOBAL_WIN32），等同 CURL_GLOBAL_DEFAULT
const GLOBAL_DEFAULT: c_long = 3;

// ---------- 动态加载与符号表（11 个函数指针） ----------

type GlobalInitFn = unsafe extern "C" fn(c_long) -> CurlCode;
type EasyInitFn = unsafe extern "C" fn() -> *mut c_void;
type EasyCleanupFn = unsafe extern "C" fn(*mut c_void);
type EasyResetFn = unsafe extern "C" fn(*mut c_void);
/// curl_easy_setopt 为 C 变参函数，Rust 侧用变参函数指针声明
type EasySetoptFn = unsafe extern "C" fn(*mut c_void, CurlOption, ...) -> CurlCode;
type EasyPerformFn = unsafe extern "C" fn(*mut c_void) -> CurlCode;
/// curl_easy_getinfo 同为 C 变参函数，声明与 setopt 一致
type EasyGetinfoFn = unsafe extern "C" fn(*mut c_void, CurlOption, ...) -> CurlCode;
type EasyStrerrorFn = unsafe extern "C" fn(CurlCode) -> *const c_char;
type SlistAppendFn = unsafe extern "C" fn(*mut c_void, *const c_char) -> *mut c_void;
type SlistFreeAllFn = unsafe extern "C" fn(*mut c_void);
type VersionFn = unsafe extern "C" fn() -> *const c_char;

/// 头回调（write 回调同型）：buffer, size, nmemb, userdata → 实际处理字节数
type DataTrampoline = unsafe extern "C" fn(*mut c_char, usize, usize, *mut c_void) -> usize;
/// 进度回调：userdata, dltotal, dlnow, ultotal, ulnow → 非零即中止（返回 CURLE_ABORTED_BY_CALLBACK）
type XferinfoTrampoline = unsafe extern "C" fn(*mut c_void, i64, i64, i64, i64) -> c_int;

struct LibCurl {
    /// 保活：函数指针在整个进程生命周期内有效
    _lib: Library,
    global_init: GlobalInitFn,
    easy_init: EasyInitFn,
    easy_cleanup: EasyCleanupFn,
    easy_reset: EasyResetFn,
    easy_setopt: EasySetoptFn,
    easy_perform: EasyPerformFn,
    easy_getinfo: EasyGetinfoFn,
    easy_strerror: EasyStrerrorFn,
    slist_append: SlistAppendFn,
    slist_free_all: SlistFreeAllFn,
    version: VersionFn,
}

/// 加载结果进程内缓存；Err 存首次失败的中文错误（加载失败为终态，不重试）。
static LIB: OnceLock<Result<LibCurl, String>> = OnceLock::new();

fn library_name() -> &'static str {
    if cfg!(windows) {
        "libcurl-x64.dll"
    } else {
        "libcurl.so.4"
    }
}

fn load_error(name: &str, detail: &str) -> String {
    if cfg!(windows) {
        format!("未找到 {name}，请将其放在 exe 同目录（官方 curl mingw 构建）: {detail}")
    } else {
        format!("未找到 {name}，请安装系统 libcurl: {detail}")
    }
}

fn load_library() -> Result<LibCurl, String> {
    let name = library_name();
    let lib = unsafe { Library::new(name) }.map_err(|e| load_error(name, &e.to_string()))?;
    let easy_init: EasyInitFn = symbol(&lib, "curl_easy_init")?;
    let easy_cleanup: EasyCleanupFn = symbol(&lib, "curl_easy_cleanup")?;
    let easy_reset: EasyResetFn = symbol(&lib, "curl_easy_reset")?;
    let easy_setopt: EasySetoptFn = symbol(&lib, "curl_easy_setopt")?;
    let easy_perform: EasyPerformFn = symbol(&lib, "curl_easy_perform")?;
    let easy_getinfo: EasyGetinfoFn = symbol(&lib, "curl_easy_getinfo")?;
    let easy_strerror: EasyStrerrorFn = symbol(&lib, "curl_easy_strerror")?;
    let slist_append: SlistAppendFn = symbol(&lib, "curl_slist_append")?;
    let slist_free_all: SlistFreeAllFn = symbol(&lib, "curl_slist_free_all")?;
    let version: VersionFn = symbol(&lib, "curl_version")?;
    let global_init: GlobalInitFn = symbol(&lib, "curl_global_init")?;

    let loaded = LibCurl {
        _lib: lib,
        global_init,
        easy_init,
        easy_cleanup,
        easy_reset,
        easy_setopt,
        easy_perform,
        easy_getinfo,
        easy_strerror,
        slist_append,
        slist_free_all,
        version,
    };
    // 全局初始化（幂等，重复调用无害）；必须在首个 easy_init 之前完成
    let code = unsafe { (loaded.global_init)(GLOBAL_DEFAULT) };
    if code != CURLE_OK {
        return Err(format!(
            "curl_global_init 失败: {}",
            strerror_text(&loaded.easy_strerror, code)
        ));
    }
    Ok(loaded)
}

/// 取函数指针（库保活后裸函数指针可安全跨 Symbol 生命周期持有）。
fn symbol<T: Copy>(lib: &Library, name: &str) -> Result<T, String> {
    unsafe { lib.get::<T>(name.as_bytes()) }
        .map(|s| *s)
        .map_err(|e| format!("libcurl 缺少符号 {name}: {e}"))
}

fn strerror_text(f: &EasyStrerrorFn, code: CurlCode) -> String {
    let p = unsafe { f(code) };
    if p.is_null() {
        return String::new();
    }
    unsafe { CStr::from_ptr(p) }.to_string_lossy().into_owned()
}

/// 进程内首次调用时加载 libcurl 并执行 curl_global_init；失败返回中文错误。
pub fn ensure_init() -> Result<(), String> {
    match LIB.get_or_init(load_library) {
        Ok(_) => Ok(()),
        Err(e) => Err(e.clone()),
    }
}

fn lib() -> &'static LibCurl {
    LIB.get_or_init(load_library)
        .as_ref()
        .expect("libcurl 加载失败（ensure_init 应先行拦截）")
}

fn strerror(code: CurlCode) -> String {
    strerror_text(&lib().easy_strerror, code)
}

// ---------- 错误类型 ----------

/// libcurl 错误：CURLcode + ERRORBUFFER 细节文案（可能为空）。
#[derive(Debug, Clone)]
pub struct CurlError {
    code: CurlCode,
    detail: String,
}

impl CurlError {
    pub fn code(&self) -> CurlCode {
        self.code
    }
}

impl std::fmt::Display for CurlError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "libcurl 错误 {}: {}", self.code, strerror(self.code))?;
        if !self.detail.is_empty() {
            write!(f, "（{}）", self.detail)?;
        }
        Ok(())
    }
}

// ---------- Slist RAII ----------

/// CURLOPT_HTTPHEADER 的链表：libcurl 不拷贝，必须与句柄同生命周期
/// （EasyHandle 持有，见 `set_slist`）。
pub struct Slist {
    head: *mut c_void,
}

unsafe impl Send for Slist {}

impl Default for Slist {
    fn default() -> Self {
        Self::new()
    }
}

impl Slist {
    pub fn new() -> Self {
        Self {
            head: ptr::null_mut(),
        }
    }

    pub fn append(&mut self, item: &str) -> Result<()> {
        let c = CString::new(item).map_err(|_| anyhow!("请求头含非法 NUL 字节"))?;
        let head = unsafe { (lib().slist_append)(self.head, c.as_ptr()) };
        if head.is_null() {
            anyhow::bail!("curl_slist_append 失败");
        }
        self.head = head;
        Ok(())
    }
}

impl Drop for Slist {
    fn drop(&mut self) {
        unsafe { (lib().slist_free_all)(self.head) };
    }
}

// ---------- EasyHandle RAII ----------

type HeaderCb = Box<dyn FnMut(&[u8]) -> bool + Send>;
type WriteCb = Box<dyn FnMut(&[u8]) -> usize + Send>;
type XferinfoCb = Box<dyn FnMut() -> c_int + Send>;

/// libcurl Easy 句柄：init 时创建，Drop 时清理；错误缓冲（256B）随句柄存放，
/// perform 失败时读取细节文案。回调闭包由句柄持有（perform 期间必须存活），
/// reset 时释放。跨线程转移安全（spawn_blocking 内使用、经通道归还）。
pub struct EasyHandle {
    ptr: *mut c_void,
    errbuf: Box<[u8; 256]>,
    /// Box<dyn FnMut> 外再包一层 Box：userdata 需要瘦指针
    header_cb: Option<Box<HeaderCb>>,
    write_cb: Option<Box<WriteCb>>,
    xferinfo_cb: Option<Box<XferinfoCb>>,
    slist: Option<Slist>,
}

unsafe impl Send for EasyHandle {}

unsafe extern "C" fn header_trampoline(
    ptr: *mut c_char,
    size: usize,
    nmemb: usize,
    ud: *mut c_void,
) -> usize {
    let b = &mut *(ud as *mut HeaderCb);
    let total = size.wrapping_mul(nmemb);
    let data = if total == 0 {
        &[][..]
    } else {
        std::slice::from_raw_parts(ptr as *const u8, total)
    };
    if (b)(data) {
        total
    } else {
        0 // 与写入数不符 → curl 以 CURLE_WRITE_ERROR 中止
    }
}

unsafe extern "C" fn write_trampoline(
    ptr: *mut c_char,
    size: usize,
    nmemb: usize,
    ud: *mut c_void,
) -> usize {
    let b = &mut *(ud as *mut WriteCb);
    let total = size.wrapping_mul(nmemb);
    let data = if total == 0 {
        &[][..]
    } else {
        std::slice::from_raw_parts(ptr as *const u8, total)
    };
    (b)(data) // 返回值小于 total → CURLE_WRITE_ERROR 中止
}

unsafe extern "C" fn xferinfo_trampoline(
    _ud: *mut c_void,
    _: i64,
    _: i64,
    _: i64,
    _: i64,
) -> c_int {
    let b = &mut *(_ud as *mut XferinfoCb);
    (b)() // 非零 → CURLE_ABORTED_BY_CALLBACK 中止
}

impl EasyHandle {
    pub fn new() -> Result<Self> {
        ensure_init().map_err(anyhow::Error::msg)?;
        let ptr = unsafe { (lib().easy_init)() };
        if ptr.is_null() {
            anyhow::bail!("libcurl 句柄创建失败");
        }
        let mut h = Self {
            ptr,
            errbuf: Box::new([0; 256]),
            header_cb: None,
            write_cb: None,
            xferinfo_cb: None,
            slist: None,
        };
        h.attach_error_buffer();
        Ok(h)
    }

    /// ERRORBUFFER 由 curl 直接写入（不拷贝），reset 后必须重挂。
    fn attach_error_buffer(&mut self) {
        let code = unsafe {
            (lib().easy_setopt)(
                self.ptr,
                OPT_ERRORBUFFER,
                self.errbuf.as_mut_ptr() as *mut c_void,
            )
        };
        debug_assert_eq!(code, CURLE_OK);
    }

    pub fn reset(&mut self) {
        // 先释放回调闭包与头链表（reset 后旧回调不再触发），再重置选项
        self.header_cb = None;
        self.write_cb = None;
        self.xferinfo_cb = None;
        self.slist = None;
        unsafe { (lib().easy_reset)(self.ptr) };
        self.attach_error_buffer();
    }

    fn check(&self, code: CurlCode) -> Result<()> {
        if code == CURLE_OK {
            Ok(())
        } else {
            Err(anyhow!(
                "{}",
                CurlError {
                    code,
                    detail: String::new()
                }
            ))
        }
    }

    /// 设置字符串选项（libcurl 7.17 起拷贝字符串，调用后原值可释放；
    /// POSTFIELDS 等不拷贝的选项走 `set_post_fields`）。
    pub fn set_str(&mut self, opt: CurlOption, value: &str) -> Result<()> {
        let c = CString::new(value).map_err(|_| anyhow!("选项 {opt} 含非法 NUL 字节"))?;
        let code = unsafe { (lib().easy_setopt)(self.ptr, opt, c.as_ptr()) };
        self.check(code)
    }

    pub fn set_long(&mut self, opt: CurlOption, value: c_long) -> Result<()> {
        let code = unsafe { (lib().easy_setopt)(self.ptr, opt, value) };
        self.check(code)
    }

    /// 设置链表选项：链表所有权移交句柄（libcurl 不拷贝，读取发生在 perform 期间）。
    /// 每次传输前注册一次；重复注册必须先 reset()。
    pub fn set_slist(&mut self, opt: CurlOption, list: Slist) -> Result<()> {
        let code = unsafe { (lib().easy_setopt)(self.ptr, opt, list.head) };
        self.check(code)?;
        self.slist = Some(list);
        Ok(())
    }

    /// 设置 POST 请求体：libcurl 不拷贝，`body` 必须在 perform 结束前存活。
    pub fn set_post_fields(&mut self, body: &[u8]) -> Result<()> {
        self.set_long(OPT_POSTFIELDSIZE, body.len() as c_long)?;
        let code = unsafe {
            (lib().easy_setopt)(self.ptr, OPT_POSTFIELDS, body.as_ptr() as *const c_void)
        };
        self.check(code)
    }

    /// 注册头回调。返回 false 即中止传输（CURLE_WRITE_ERROR）。
    /// 每次传输前注册一次；重复注册必须先 reset()——注册时旧闭包先被释放，
    /// setopt 失败会残留指向已释放闭包的 userdata 指针。
    pub fn set_header_callback(&mut self, f: HeaderCb) -> Result<()> {
        let ud = Box::into_raw(Box::new(f));
        self.header_cb = Some(unsafe { Box::from_raw(ud) });
        let fp: DataTrampoline = header_trampoline;
        self.check(unsafe { (lib().easy_setopt)(self.ptr, OPT_HEADERFUNCTION, fp) })?;
        self.check(unsafe { (lib().easy_setopt)(self.ptr, OPT_HEADERDATA, ud as *mut c_void) })
    }

    /// 注册写回调。返回实际处理的字节数；小于入参即中止传输。
    /// 每次传输前注册一次；重复注册必须先 reset()——注册时旧闭包先被释放，
    /// setopt 失败会残留指向已释放闭包的 userdata 指针。
    pub fn set_write_callback(&mut self, f: WriteCb) -> Result<()> {
        let ud = Box::into_raw(Box::new(f));
        self.write_cb = Some(unsafe { Box::from_raw(ud) });
        let fp: DataTrampoline = write_trampoline;
        self.check(unsafe { (lib().easy_setopt)(self.ptr, OPT_WRITEFUNCTION, fp) })?;
        self.check(unsafe { (lib().easy_setopt)(self.ptr, OPT_WRITEDATA, ud as *mut c_void) })
    }

    /// 注册进度回调并启用（NOPROGRESS=0）。返回非零即中止传输
    /// （ABORTED_BY_CALLBACK）。取消机制依赖此回调周期性检查取消标志。
    /// 每次传输前注册一次；重复注册必须先 reset()——注册时旧闭包先被释放，
    /// setopt 失败会残留指向已释放闭包的 userdata 指针。
    pub fn set_xferinfo_callback(&mut self, f: XferinfoCb) -> Result<()> {
        let ud = Box::into_raw(Box::new(f));
        self.xferinfo_cb = Some(unsafe { Box::from_raw(ud) });
        let fp: XferinfoTrampoline = xferinfo_trampoline;
        self.check(unsafe { (lib().easy_setopt)(self.ptr, OPT_XFERINFOFUNCTION, fp) })?;
        self.check(unsafe { (lib().easy_setopt)(self.ptr, OPT_XFERINFODATA, ud as *mut c_void) })?;
        self.set_long(OPT_NOPROGRESS, 0)
    }

    /// 阻塞执行传输；失败时错误携带 ERRORBUFFER 细节文案。
    pub fn perform(&mut self) -> std::result::Result<(), CurlError> {
        let code = unsafe { (lib().easy_perform)(self.ptr) };
        if code == CURLE_OK {
            Ok(())
        } else {
            Err(self.error_with_detail(code))
        }
    }

    /// 注册内部写回调收集完整响应体后执行，返回 (结果, 状态码, 响应体)。
    pub fn perform_collect(&mut self) -> (std::result::Result<(), CurlError>, u32, Vec<u8>) {
        let buf = Arc::new(Mutex::new(Vec::new()));
        let slot = Arc::clone(&buf);
        // 注册失败必须上报：无写回调时响应体落到 libcurl 默认 stdout，传输却显示成功
        if let Err(e) = self.set_write_callback(Box::new(move |data: &[u8]| {
            slot.lock().unwrap().extend_from_slice(data);
            data.len()
        })) {
            // setopt 失败拿不到 ERRORBUFFER 细节，按写失败上报，anyhow 文案进 detail
            return (
                Err(CurlError {
                    code: CURLE_WRITE_ERROR,
                    detail: format!("{e:#}"),
                }),
                0,
                Vec::new(),
            );
        }
        let result = self.perform();
        let status = self.response_code().unwrap_or(0);
        let data = std::mem::take(&mut *buf.lock().unwrap());
        (result, status, data)
    }

    pub fn response_code(&self) -> std::result::Result<u32, CurlError> {
        let mut v: c_long = 0;
        let code = unsafe { (lib().easy_getinfo)(self.ptr, INFO_RESPONSE_CODE, &mut v) };
        if code == CURLE_OK {
            Ok(v.max(0) as u32)
        } else {
            Err(CurlError {
                code,
                detail: String::new(),
            })
        }
    }

    fn error_with_detail(&self, code: CurlCode) -> CurlError {
        // ERRORBUFFER 为 NUL 结尾文本；perform 未失败时保持空
        let end = self
            .errbuf
            .iter()
            .position(|&b| b == 0)
            .unwrap_or(self.errbuf.len());
        let detail = String::from_utf8_lossy(&self.errbuf[..end]).into_owned();
        CurlError { code, detail }
    }
}

impl Drop for EasyHandle {
    fn drop(&mut self) {
        // 先释放回调闭包（cleanup 后不再触发），再清理句柄
        self.header_cb = None;
        self.write_cb = None;
        self.xferinfo_cb = None;
        self.slist = None;
        unsafe { (lib().easy_cleanup)(self.ptr) };
    }
}

// ---------- 版本信息 ----------

/// curl_version() 原始串，形如
/// `libcurl/8.24.0 LibreSSL/3.9.2 zlib/1.3.1 nghttp2/1.61.0 ...`；加载失败返回空串。
pub fn version_string() -> String {
    let l = match LIB.get_or_init(load_library) {
        Ok(l) => l,
        Err(_) => return String::new(),
    };
    let p = unsafe { (l.version)() };
    if p.is_null() {
        return String::new();
    }
    unsafe { CStr::from_ptr(p) }.to_string_lossy().into_owned()
}

/// 从版本串取 `name/版本` 组件的版本部分（如 name="libcurl" → "8.24.0"）。
pub fn version_component(name: &str) -> Option<String> {
    let prefix = format!("{name}/");
    version_string()
        .split_whitespace()
        .find_map(|t| t.strip_prefix(&prefix).map(|s| s.to_string()))
}

/// 版本串中的 TLS 后端组件（LibreSSL/OpenSSL/GnuTLS 等）。
const TLS_BACKENDS: &[&str] = &[
    "OpenSSL",
    "LibreSSL",
    "BoringSSL",
    "GnuTLS",
    "mbedTLS",
    "wolfSSL",
    "Schannel",
    "SecureTransport",
    "AmiSSL",
];

/// TLS 后端条目，形如 `LibreSSL 4.4.1`；加载失败或版本串无识别后端时返回 None。
pub fn tls_backend() -> Option<String> {
    version_string().split_whitespace().find_map(|t| {
        let (name, ver) = t.split_once('/')?;
        TLS_BACKENDS
            .contains(&name)
            .then(|| format!("{name} {ver}"))
    })
}

/// 便捷取消标志：进度回调每次调用检查，置位即中止传输。
pub fn abort_flag() -> Arc<AtomicBool> {
    Arc::new(AtomicBool::new(false))
}

/// 进度回调通用实现：取消标志置位 → 返回 ABORTED_BY_CALLBACK。
pub fn xferinfo_check_cancel(flag: Arc<AtomicBool>) -> XferinfoCb {
    Box::new(move || {
        if flag.load(Ordering::Relaxed) {
            CURLE_ABORTED_BY_CALLBACK
        } else {
            0
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn library_loads_and_reports_version() {
        // 动态加载成功时版本串以 libcurl/ 开头；组件解析取「/」后的版本号
        ensure_init().unwrap();
        let s = version_string();
        assert!(s.starts_with("libcurl/"), "版本串: {s}");
        let ver = version_component("libcurl").unwrap();
        assert!(ver.split('.').count() >= 2, "版本号形如 8.24.0: {ver}");
    }

    #[test]
    fn easy_handle_setopt_reset_lifecycle() {
        // 句柄创建/选项设置/reset/回调注册/释放全流程不崩溃
        let mut easy = EasyHandle::new().unwrap();
        easy.set_str(OPT_URL, "http://127.0.0.1:1/x").unwrap();
        easy.set_long(OPT_TIMEOUT_MS, 200).unwrap();
        let mut list = Slist::new();
        list.append("X-Probe: 1").unwrap();
        easy.set_slist(OPT_HTTPHEADER, list).unwrap();
        easy.set_xferinfo_callback(xferinfo_check_cancel(abort_flag()))
            .unwrap();
        easy.reset();
        // reset 后 slist 已释放，再次设置可用
        let mut list = Slist::new();
        list.append("X-Probe: 2").unwrap();
        easy.set_slist(OPT_HTTPHEADER, list).unwrap();
    }

    #[test]
    fn tls_backend_detected_when_loaded() {
        // 官方 mingw 构建（LibreSSL）与常见系统构建（OpenSSL）均能识别 TLS 后端
        ensure_init().unwrap();
        let tls = tls_backend();
        assert!(tls.is_some(), "版本串应含 TLS 后端: {}", version_string());
        let tls = tls.unwrap();
        let name = tls.split(' ').next().unwrap();
        assert!(TLS_BACKENDS.contains(&name), "TLS 条目应带后端名: {tls}");
    }
}
