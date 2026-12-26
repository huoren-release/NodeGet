//! NTP 时间偏移获取与后台监视模块。
//!
//! 启动时向配置的 NTP 服务器查询本地时间与参考时间的偏差，
//! 校准结果通过 [`ng_core::utils::set_ntp_offset_ms`] 写入全局偏移，
//! 供后续时间戳生成使用。连接失败或超时时回退到本地时间（偏移为 0）。
//!
//! [`watch_ntp_offset`] 在后台持续运行：检测到系统时钟被 step（开机后
//! `systemd-timesyncd` 首次对时等）时立刻重取偏移，并定期兜底重取，
//! 避免冻结的偏移把之后所有上报时间戳整体平移。

use futures_util::stream::{FuturesUnordered, StreamExt};
use log::{info, warn};
use ng_core::utils::{get_ntp_offset_ms, set_ntp_offset_ms};
use sntpc::{NtpContext, NtpTimestampGenerator, get_time};
use sntpc_net_tokio::UdpSocketWrapper;
use tokio::net::UdpSocket;
use tokio::time::{Duration, timeout};

/// NTP 协议默认端口。
const DEFAULT_NTP_PORT: u16 = 123;
/// 单次 NTP 请求超时时间。
const NTP_TIMEOUT: Duration = Duration::from_secs(10);

/// 基于 `SystemTime` 的 NTP 时间戳生成器，供 sntpc 库使用。
#[derive(Copy, Clone, Default)]
struct StdTimestampGen {
    /// 距 Unix Epoch 的时长，`init()` 时设置。
    duration: Option<std::time::Duration>,
}

impl NtpTimestampGenerator for StdTimestampGen {
    fn init(&mut self) {
        self.duration = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .ok();
    }

    fn timestamp_sec(&self) -> u64 {
        self.duration.map_or(0, |d| d.as_secs())
    }

    fn timestamp_subsec_micros(&self) -> u32 {
        self.duration.map_or(0, |d| d.subsec_micros())
    }
}

/// 从指定的 NTP 服务器获取本地时间与 NTP 参考时间的偏差（毫秒）。
///
/// - `ntp_server` - NTP 服务器主机名或 IP 地址
///
/// 连接失败或超时时返回 0，等同于使用本地时间。
pub async fn fetch_ntp_offset(ntp_server: &str) -> i64 {
    try_fetch_ntp_offset(ntp_server).await.unwrap_or(0)
}

/// 与 [`fetch_ntp_offset`] 相同，但探测失败时返回 `None` 而不是 0。
///
/// 周期性刷新偏移时必须区分「探测失败」与「偏移确实是 0」：探测失败要保留旧偏移，
/// 否则一次 NTP 抖动就会把有效的校正值抹成 0。
pub async fn try_fetch_ntp_offset(ntp_server: &str) -> Option<i64> {
    let addrs = match resolve_ntp_addrs(ntp_server).await {
        Some(a) if !a.is_empty() => a,
        _ => {
            warn!(
                "Failed to resolve NTP server address for: {ntp_server}; falling back to local time (offset=0)"
            );
            return None;
        }
    };

    // 并发探测全部已解析地址：哪个地址族（IPv4/IPv6）先成功就直接采用，
    // 避免串行重试在多地址全部超时时把启动时间放大到 N * timeout。
    let mut probes = FuturesUnordered::new();
    for addr in addrs {
        probes.push(probe_ntp_addr(addr));
    }

    while let Some(result) = probes.next().await {
        match result {
            Ok((addr, offset_us)) => {
                // 有符号整数除法在 Rust 中对负数向 0 截断，例如 -1999 / 1000 = -1 而非 -2。
                // NTP offset 在局域网里经常就是 ±几十 us 这种小数量级，直接整除会把符号丢掉并且
                // 偏离真实值。用 f64 round 做四舍五入到最近的 ms，再转回 i64。
                #[allow(clippy::cast_possible_truncation)]
                let offset_ms = (offset_us as f64 / 1000.0).round() as i64;
                info!(
                    "NTP sync success: server={ntp_server}, addr={addr}, offset={offset_ms} ms (raw={offset_us} us)"
                );
                return Some(offset_ms);
            }
            Err((addr, msg)) => {
                warn!(
                    "NTP probe failed for {ntp_server} ({addr}): {msg}; waiting for other addresses"
                );
            }
        }
    }

    warn!(
        "All resolved NTP addresses for {ntp_server} failed; falling back to local time (offset=0)"
    );
    None
}

/// 对单个已解析的 NTP 地址发起一次探测。
///
/// 返回成功时的 `(addr, 原始微秒偏移)`；失败时返回 `(addr, 错误消息)` 供调用方统一记录。
async fn probe_ntp_addr(
    addr: std::net::SocketAddr,
) -> Result<(std::net::SocketAddr, i64), (std::net::SocketAddr, String)> {
    let bind_addr = if addr.is_ipv4() {
        "0.0.0.0:0"
    } else {
        "[::]:0"
    };
    let socket = UdpSocket::bind(bind_addr).await.map_err(|e| {
        (
            addr,
            format!("failed to bind {bind_addr} for address family: {e}"),
        )
    })?;

    let context = NtpContext::new(StdTimestampGen::default());
    match timeout(
        NTP_TIMEOUT,
        get_time(addr, &UdpSocketWrapper::from(socket), context),
    )
    .await
    {
        Ok(Ok(time)) => Ok((addr, time.offset())),
        Ok(Err(e)) => Err((addr, format!("request error: {e:?}"))),
        Err(_) => Err((addr, format!("timed out after {}s", NTP_TIMEOUT.as_secs()))),
    }
}

/// 将 NTP 服务器地址解析为全部 `SocketAddr`（默认端口 123）。
///
/// - `server` - NTP 服务器主机名或 IP 地址
///
/// 返回所有解析结果（通常含 IPv4 与/或 IPv6）；解析失败返回 `None`。
/// 保留全部地址以便按地址族逐一尝试，兼容纯 IPv4 / 纯 IPv6 环境。
async fn resolve_ntp_addrs(server: &str) -> Option<Vec<std::net::SocketAddr>> {
    let with_port = format!("{server}:{DEFAULT_NTP_PORT}");
    let addrs = tokio::net::lookup_host(&with_port).await.ok()?;
    Some(addrs.collect())
}

/// 系统时钟跳变判定阈值：墙钟流逝与单调钟流逝相差达到该值即认为系统时钟被 step 过。
const CLOCK_STEP_THRESHOLD: Duration = Duration::from_secs(5);
/// 时钟跳变检查间隔。
const CLOCK_CHECK_INTERVAL: Duration = Duration::from_secs(30);
/// 兜底重取 NTP 偏移的间隔（即便没检测到跳变也定期校准）。
const NTP_REFRESH_INTERVAL: Duration = Duration::from_secs(600);

/// 系统时钟跳变检测器。
///
/// 单调钟（`Instant`）不受改系统时间影响，墙钟（`SystemTime`）会被 NTP step 改变；
/// 两者流逝之差超过阈值即说明墙钟被跳过。
struct ClockStep {
    /// 上一次观察到的墙钟时间。
    wall: std::time::SystemTime,
    /// 上一次观察到的单调钟时间。
    mono: std::time::Instant,
}

impl ClockStep {
    /// 以当前时刻为基线创建检测器。
    fn new() -> Self {
        Self {
            wall: std::time::SystemTime::now(),
            mono: std::time::Instant::now(),
        }
    }

    /// 观察一次并更新基线；墙钟相对单调钟发生跳变时返回跳变量（毫秒，正数=向前跳）。
    fn observe(&mut self, wall: std::time::SystemTime, mono: std::time::Instant) -> Option<i64> {
        let wall_delta = wall_delta_ms(wall, self.wall);
        let mono_delta = i64::try_from(mono.saturating_duration_since(self.mono).as_millis())
            .unwrap_or(i64::MAX);
        self.wall = wall;
        self.mono = mono;
        let skew = wall_delta.saturating_sub(mono_delta);
        let threshold = i64::try_from(CLOCK_STEP_THRESHOLD.as_millis()).unwrap_or(i64::MAX);
        (skew.abs() >= threshold).then_some(skew)
    }
}

/// 计算两个墙钟时间的差值（毫秒；`a` 早于 `b` 时为负）。
fn wall_delta_ms(a: std::time::SystemTime, b: std::time::SystemTime) -> i64 {
    match a.duration_since(b) {
        Ok(d) => i64::try_from(d.as_millis()).unwrap_or(i64::MAX),
        Err(e) => -i64::try_from(e.duration().as_millis()).unwrap_or(i64::MAX),
    }
}

/// 后台任务：监视系统时钟跳变并周期性重取 NTP 偏移。
///
/// 偏移原本只在进程启动时取一次。若启动时系统时钟还是错的（开机 RTC 未对时等），
/// 随后 `systemd-timesyncd` 把时钟 step 到正确值，冻结的偏移会让之后所有上报时间戳
/// 整体平移：面板上表现为节点离线（时间戳停在过去）或时间戳落在未来。
/// 这里检测到跳变就立刻重取，并每 [`NTP_REFRESH_INTERVAL`] 兜底重取一次；
/// 探测失败时保留旧偏移。
pub async fn watch_ntp_offset(ntp_server: String) {
    let mut step = ClockStep::new();
    let mut ticker = tokio::time::interval(CLOCK_CHECK_INTERVAL);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut last_refresh = tokio::time::Instant::now();

    loop {
        ticker.tick().await;

        let skew = step.observe(std::time::SystemTime::now(), std::time::Instant::now());
        let periodic_due = last_refresh.elapsed() >= NTP_REFRESH_INTERVAL;
        if skew.is_none() && !periodic_due {
            continue;
        }

        if let Some(skew_ms) = skew {
            warn!("System clock stepped by {skew_ms} ms; refreshing NTP offset from {ntp_server}");
        }
        last_refresh = tokio::time::Instant::now();

        match try_fetch_ntp_offset(&ntp_server).await {
            Some(offset_ms) => {
                let previous = get_ntp_offset_ms();
                set_ntp_offset_ms(offset_ms);
                if offset_ms == previous {
                    info!("NTP offset unchanged at {offset_ms} ms");
                } else {
                    warn!("NTP offset updated: {previous} ms -> {offset_ms} ms");
                }
            }
            None => warn!("NTP offset refresh failed; keeping previous offset"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::ClockStep;
    use std::time::{Duration, Instant, SystemTime};

    #[test]
    fn clock_step_ignores_normal_flow() {
        let mut step = ClockStep::new();
        let mono = Instant::now();
        assert_eq!(
            step.observe(
                SystemTime::now() + Duration::from_secs(30),
                mono + Duration::from_secs(30)
            ),
            None
        );
    }

    #[test]
    fn clock_step_ignores_slow_drift() {
        let mut step = ClockStep::new();
        let mono = Instant::now();
        // 30 秒内墙钟多走 500ms（slew 量级）不应判定为跳变
        assert_eq!(
            step.observe(
                SystemTime::now() + Duration::from_secs(30) + Duration::from_millis(500),
                mono + Duration::from_secs(30)
            ),
            None
        );
    }

    #[test]
    fn clock_step_detects_forward_step() {
        let mut step = ClockStep::new();
        let mono = Instant::now();
        let skew = step
            .observe(
                SystemTime::now() + Duration::from_secs(3600),
                mono + Duration::from_secs(30),
            )
            .expect("forward step must be detected");
        assert!(skew > 3_500_000, "unexpected skew: {skew}");
    }

    #[test]
    fn clock_step_detects_backward_step() {
        let mut step = ClockStep::new();
        let mono = Instant::now();
        let skew = step
            .observe(
                SystemTime::now() - Duration::from_secs(28800),
                mono + Duration::from_secs(30),
            )
            .expect("backward step must be detected");
        assert!(skew < -28_000_000, "unexpected skew: {skew}");
    }

    #[test]
    fn clock_step_resets_baseline_after_step() {
        let mut step = ClockStep::new();
        let mono = Instant::now();
        let jumped_wall = SystemTime::now() + Duration::from_secs(600);
        assert!(
            step.observe(jumped_wall, mono + Duration::from_secs(30))
                .is_some()
        );
        assert_eq!(
            step.observe(
                jumped_wall + Duration::from_secs(30),
                mono + Duration::from_secs(60)
            ),
            None
        );
    }
}
