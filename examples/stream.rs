#![no_std]
#![no_main]

use core::fmt::Write as _;
use core::sync::atomic::{AtomicI32, AtomicU32, Ordering::Relaxed};

use embassy_executor::Spawner;
use embassy_futures::{
    join::join4,
    select::{Either, select},
};
use embassy_net::{
    IpAddress, IpEndpoint, Ipv4Address, Runner, Stack, StackResources,
    tcp::TcpSocket,
    udp::{PacketMetadata, UdpSocket},
};
use embassy_sync::{blocking_mutex::raw::NoopRawMutex, channel::Channel};
use embassy_time::{Duration, Instant, Timer};
use esp_backtrace as _;
use esp_hal::{
    clock::CpuClock,
    dma::DmaRxBuf,
    lcd_cam::cam::EofMode,
    psram::{Psram, PsramConfig, SpiRamFreq, SpiTimingConfigCoreClock},
    rng::Rng,
    timer::timg::TimerGroup,
    tsens::{Config as TsConfig, TemperatureSensor},
};
use esp_println::println;
use esp_radio::wifi::{
    AuthenticationMethodConfig, Config as WifiConfig, Interface, PowerSaveMode, WifiController,
    sta::StationConfig,
};
use heapless::String;
use static_cell::StaticCell;
use video_rust::{
    Esp32S3Eye, ensure_flash_qe, jpeg_buffers, jpeg_slice,
    sensors::{Resolution, ov5640::Ov5640},
};

esp_bootloader_esp_idf::esp_app_desc!();

const SSID: &str = env!("WIFI_SSID");
const PASSWORD: &str = env!("WIFI_PASSWORD");

const SERVER: (u8, u8, u8, u8) = (192, 168, 80, 136);
const INGEST_PORT: u16 = 9000; // UDP, RTP/JPEG
const STATS_PORT: u16 = 9001;

// const RESOLUTION: Resolution = Resolution::Hd720;
const RESOLUTION: Resolution = Resolution::FullHd;
const JPEG_QSCALE: u8 = 0x04;

// Counters shared between tasks; `stats_push` reports and resets them once a second.
static CAPTURED: AtomicU32 = AtomicU32::new(0);
static INVALID: AtomicU32 = AtomicU32::new(0);
static ERRORS: AtomicU32 = AtomicU32::new(0);
static SENT: AtomicU32 = AtomicU32::new(0);
static SENT_BYTES: AtomicU32 = AtomicU32::new(0);
static SEND_US: AtomicU32 = AtomicU32::new(0);
static DROPPED: AtomicU32 = AtomicU32::new(0);
static FREE_WAIT_US: AtomicU32 = AtomicU32::new(0);
static LAG_MAX_US: AtomicU32 = AtomicU32::new(0);
// Totals since boot (never reset)
static WIFI_DROPS: AtomicU32 = AtomicU32::new(0);
static PUSH_DROPS: AtomicU32 = AtomicU32::new(0);
static RSSI: AtomicI32 = AtomicI32::new(0);

macro_rules! mk_static {
    ($t:ty, $val:expr) => {{
        static CELL: StaticCell<$t> = StaticCell::new();
        CELL.init($val)
    }};
}

trait WriteAll {
    async fn write_all(&mut self, data: &[u8]) -> Result<(), embassy_net::tcp::Error>;
}

impl WriteAll for TcpSocket<'_> {
    async fn write_all(&mut self, mut data: &[u8]) -> Result<(), embassy_net::tcp::Error> {
        while !data.is_empty() {
            let n = self.write(data).await?;
            if n == 0 {
                return Err(embassy_net::tcp::Error::ConnectionReset);
            }
            data = &data[n..];
        }
        Ok(())
    }
}

type BufChannel = Channel<NoopRawMutex, DmaRxBuf, 2>;

#[embassy_executor::task]
async fn wifi_task(mut controller: WifiController<'static>) {
    let cfg = WifiConfig::Station(
        StationConfig::default()
            .with_ssid(match SSID.try_into() {
                Ok(s) => s,
                Err(_) => panic!("SSID is too long"),
            })
            .with_authentication(AuthenticationMethodConfig::Wpa2Personal(
                match PASSWORD.try_into() {
                    Ok(p) => p,
                    Err(_) => panic!("Wrong Wi-Fi password"),
                },
            )),
    );

    controller.set_config(&cfg).unwrap();

    controller.set_power_saving(PowerSaveMode::None).unwrap();

    loop {
        match controller.connect_async().await {
            Ok(_) => {
                println!("[wifi] connected");
                loop {
                    let ev =
                        select(controller.wait_for_disconnect_async(), Timer::after_secs(1)).await;
                    match ev {
                        Either::First(_) => break,
                        Either::Second(_) => {
                            if let Ok(r) = controller.rssi() {
                                RSSI.store(r, Relaxed);
                            }
                        }
                    }
                }
                WIFI_DROPS.fetch_add(1, Relaxed);
                println!("[wifi] disconnected, reconnecting");
            }
            Err(e) => println!("[wifi] connect failed: {:?}", e),
        }
        Timer::after_millis(1000).await;
    }
}

#[embassy_executor::task]
async fn net_task(mut runner: Runner<'static, Interface>) {
    runner.run().await
}

async fn capture_loop(eye: &mut Esp32S3Eye<Ov5640>, free: &BufChannel, filled: &BufChannel) -> ! {
    let (mut total, mut invalid, mut errors) = (0u32, 0u32, 0u32);
    let mut t0 = Instant::now();
    loop {
        let waited = Instant::now();
        let buf = free.receive().await;
        FREE_WAIT_US.fetch_add(waited.elapsed().as_micros() as u32, Relaxed);
        let started = Instant::now();
        match eye.capture(buf).await {
            Ok(buf) => {
                total += 1;
                CAPTURED.fetch_add(1, Relaxed);

                if jpeg_slice(&buf).is_some() {
                    filled.send(buf).await;
                } else {
                    invalid += 1;
                    INVALID.fetch_add(1, Relaxed);
                    free.send(buf).await;
                }
            }
            Err((e, buf)) => {
                errors += 1;
                ERRORS.fetch_add(1, Relaxed);

                let rx = buf.number_of_received_bytes();
                let valid = jpeg_slice(&buf).is_some();
                println!(
                    "[cam] {:?} after {} ms: rx {} B, jpeg {}",
                    e,
                    started.elapsed().as_millis(),
                    rx,
                    if valid {
                        "VALID (salvaged)"
                    } else {
                        "incomplete"
                    }
                );
                if valid {
                    filled.send(buf).await;
                } else {
                    free.send(buf).await;
                    Timer::after_millis(10).await;
                }
            }
        }
        if t0.elapsed() >= Duration::from_secs(1) {
            println!(
                "[cap] captures/s {} (invalid {}), errors {}",
                total, invalid, errors
            );
            (total, invalid, errors) = (0, 0, 0);
            t0 = Instant::now();
        }
    }
}

// ---------------------------------------------------------------------------
// RTP/JPEG (RFC 2435) over UDP
// ---------------------------------------------------------------------------

/// Max size of one UDP payload (RTP header + JPEG header + data), below Wi-Fi MTU.
const RTP_MTU: usize = 1400;
const RTP_PT_JPEG: u8 = 26;
const RTP_SSRC: u32 = 0x4553_3345; // arbitrary
/// Q >= 128 means "quantization tables are sent in-band" (in the first packet of a frame).
const RTP_Q: u8 = 255;
/// Short pause after this many packets so we don't hit the AP with one huge burst.
const PACE_EVERY: usize = 8;
const PACE_US: u64 = 800;

const UDP_TX_BUF: usize = 32 * 1024;
const UDP_TX_PKTS: usize = 40;

struct JpegInfo<'a> {
    width: u16,
    height: u16,
    /// RFC 2435 type: 0 = YUV 4:2:2, 1 = YUV 4:2:0 (+64 if restart markers are used)
    typ: u8,
    dri: u16,
    q_luma: &'a [u8],
    q_chroma: &'a [u8],
    /// Entropy-coded scan data (after SOS header, without EOI)
    scan: &'a [u8],
}

/// Minimal baseline JPEG parser: extracts what RFC 2435 needs.
fn parse_jpeg(j: &[u8]) -> Option<JpegInfo<'_>> {
    if j.len() < 4 || j[0] != 0xFF || j[1] != 0xD8 {
        return None;
    }
    let mut i = 2;
    let (mut w, mut h, mut typ) = (0u16, 0u16, None);
    let mut dri = 0u16;
    let mut q: [Option<&[u8]>; 2] = [None, None];

    while i + 4 <= j.len() {
        if j[i] != 0xFF {
            return None;
        }
        let m = j[i + 1];
        if m == 0xFF {
            i += 1; // fill byte
            continue;
        }
        if m == 0xD8 || m == 0x01 || (0xD0..=0xD7).contains(&m) {
            i += 2;
            continue;
        }
        let len = u16::from_be_bytes([j[i + 2], j[i + 3]]) as usize;
        if len < 2 {
            return None;
        }
        let seg = j.get(i + 4..i + 2 + len)?;
        match m {
            0xDB => {
                let mut s = seg;
                while s.len() >= 65 {
                    if s[0] >> 4 != 0 {
                        return None; // 16-bit tables are not supported by RFC 2435
                    }
                    let id = (s[0] & 0x0F) as usize;
                    if id < 2 {
                        q[id] = Some(&s[1..65]);
                    }
                    s = &s[65..];
                }
            }
            0xC0 => {
                // P(1) H(2) W(2) N(1) then N * [id, HV, Tq]
                if seg.len() < 15 || seg[5] != 3 {
                    return None;
                }
                h = u16::from_be_bytes([seg[1], seg[2]]);
                w = u16::from_be_bytes([seg[3], seg[4]]);
                typ = match seg[7] {
                    0x21 => Some(0u8),
                    0x22 => Some(1u8),
                    _ => return None,
                };
            }
            0xC1..=0xCF if m != 0xC4 && m != 0xC8 && m != 0xCC => return None, // progressive etc.
            0xDD => {
                if seg.len() >= 2 {
                    dri = u16::from_be_bytes([seg[0], seg[1]]);
                }
            }
            0xDA => {
                let start = i + 2 + len;
                let mut end = j.len();
                if end >= 2 && j[end - 2] == 0xFF && j[end - 1] == 0xD9 {
                    end -= 2;
                }
                let typ = typ? + if dri != 0 { 64 } else { 0 };
                if w == 0 || h == 0 || (w + 7) / 8 > 255 || (h + 7) / 8 > 255 || start >= end {
                    return None;
                }
                return Some(JpegInfo {
                    width: w,
                    height: h,
                    typ,
                    dri,
                    q_luma: q[0]?,
                    q_chroma: q[1]?,
                    scan: &j[start..end],
                });
            }
            _ => {}
        }
        i += 2 + len;
    }
    None
}

/// Splits one JPEG frame into RTP packets and sends them. Returns Err if a packet failed.
async fn send_frame(
    sock: &UdpSocket<'_>,
    ep: IpEndpoint,
    seq: &mut u16,
    ts: u32,
    jpeg: &[u8],
) -> Result<(), ()> {
    let Some(info) = parse_jpeg(jpeg) else {
        return Err(());
    };

    let mut pkt = [0u8; RTP_MTU];
    let mut off = 0usize;
    let mut sent_pkts = 0usize;

    loop {
        // RTP header
        pkt[0] = 0x80;
        pkt[1] = RTP_PT_JPEG;
        pkt[2..4].copy_from_slice(&seq.to_be_bytes());
        pkt[4..8].copy_from_slice(&ts.to_be_bytes());
        pkt[8..12].copy_from_slice(&RTP_SSRC.to_be_bytes());

        // JPEG main header
        pkt[12] = 0; // type-specific
        pkt[13..16].copy_from_slice(&(off as u32).to_be_bytes()[1..]);
        pkt[16] = info.typ;
        pkt[17] = RTP_Q;
        pkt[18] = ((info.width + 7) / 8) as u8;
        pkt[19] = ((info.height + 7) / 8) as u8;
        let mut n = 20;

        // Restart marker header
        if info.typ >= 64 {
            pkt[n..n + 2].copy_from_slice(&info.dri.to_be_bytes());
            pkt[n + 2] = 0xFF;
            pkt[n + 3] = 0xFF;
            n += 4;
        }

        // Quantization tables, first packet of the frame only
        if off == 0 {
            pkt[n] = 0; // MBZ
            pkt[n + 1] = 0; // precision: both tables 8-bit
            pkt[n + 2..n + 4].copy_from_slice(&128u16.to_be_bytes());
            pkt[n + 4..n + 68].copy_from_slice(info.q_luma);
            pkt[n + 68..n + 132].copy_from_slice(info.q_chroma);
            n += 132;
        }

        let take = (RTP_MTU - n).min(info.scan.len() - off);
        pkt[n..n + take].copy_from_slice(&info.scan[off..off + take]);
        n += take;
        off += take;

        let last = off >= info.scan.len();
        if last {
            pkt[1] |= 0x80; // marker bit = end of frame
        }

        sock.send_to(&pkt[..n], ep).await.map_err(|_| ())?;
        *seq = seq.wrapping_add(1);

        if last {
            return Ok(());
        }
        sent_pkts += 1;
        if sent_pkts % PACE_EVERY == 0 {
            Timer::after_micros(PACE_US).await;
        }
    }
}

async fn push(stack: Stack<'static>, free: &BufChannel, filled: &BufChannel) -> ! {
    let rx_meta = mk_static!([PacketMetadata; 1], [PacketMetadata::EMPTY; 1]);
    let rx = mk_static!([u8; 64], [0; 64]);
    let tx_meta = mk_static!(
        [PacketMetadata; UDP_TX_PKTS],
        [PacketMetadata::EMPTY; UDP_TX_PKTS]
    );
    let tx = mk_static!([u8; UDP_TX_BUF], [0; UDP_TX_BUF]);

    let mut sock = UdpSocket::new(stack, rx_meta, rx, tx_meta, tx);
    sock.bind(0).unwrap();

    let ep = IpEndpoint::new(
        IpAddress::Ipv4(Ipv4Address::new(SERVER.0, SERVER.1, SERVER.2, SERVER.3)),
        INGEST_PORT,
    );
    println!("[push] RTP/JPEG -> udp://{}", ep);

    let mut seq: u16 = 0;

    loop {
        let mut buf = filled.receive().await;
        // keep only the newest frame
        while let Ok(newer) = filled.try_receive() {
            free.send(buf).await;
            buf = newer;
            DROPPED.fetch_add(1, Relaxed);
        }

        let mut failed = false;
        if let Some(j) = jpeg_slice(&buf) {
            let t = Instant::now();
            // RTP clock for JPEG is 90 kHz
            let ts = (t.as_micros() * 9 / 100) as u32;
            if send_frame(&sock, ep, &mut seq, ts, j).await.is_ok() {
                SENT.fetch_add(1, Relaxed);
                SENT_BYTES.fetch_add(j.len() as u32, Relaxed);
                SEND_US.fetch_add(t.elapsed().as_micros() as u32, Relaxed);
            } else {
                failed = true;
            }
        }
        free.send(buf).await;

        if failed {
            // no route / Wi-Fi down / unparsable frame: don't spin
            PUSH_DROPS.fetch_add(1, Relaxed);
            Timer::after_millis(100).await;
        }
    }
}

// Sends one JSON line per second to the collector on the laptop.
async fn stats_push(stack: Stack<'static>, mut tsens: TemperatureSensor<'static>) -> ! {
    let rx = mk_static!([u8; 64], [0; 64]);
    let tx = mk_static!([u8; 512], [0; 512]);
    let ep = (
        Ipv4Address::new(SERVER.0, SERVER.1, SERVER.2, SERVER.3),
        STATS_PORT,
    );
    let boot = Instant::now();

    loop {
        let mut sock = TcpSocket::new(stack, rx, tx);
        sock.set_timeout(Some(Duration::from_secs(5)));
        if sock.connect(ep).await.is_err() {
            Timer::after_millis(1000).await;
            continue;
        }
        println!("[stats] connected");
        // don't report what piled up while disconnected
        for c in [
            &CAPTURED,
            &INVALID,
            &ERRORS,
            &SENT,
            &SENT_BYTES,
            &SEND_US,
            &DROPPED,
            &FREE_WAIT_US,
            &LAG_MAX_US,
        ] {
            c.store(0, Relaxed);
        }
        loop {
            Timer::after_secs(1).await;
            let sent = SENT.swap(0, Relaxed);
            let bytes = SENT_BYTES.swap(0, Relaxed);
            let us = SEND_US.swap(0, Relaxed);
            let send_ms = if sent > 0 { us / sent / 1000 } else { 0 };
            let kb_frame = if sent > 0 { bytes / sent / 1024 } else { 0 };
            let wait_pct = FREE_WAIT_US.swap(0, Relaxed) / 10_000;
            let lag_ms = LAG_MAX_US.swap(0, Relaxed) / 1000;
            let heap_kb = (esp_alloc::HEAP.free() / 1024) as u32;
            let temp_c = tsens
                .get_temperature()
                .to_celsius()
                .map(|t| t as i32)
                .unwrap_or(0);

            let mut line: String<384> = String::new();
            let _ = write!(
                line,
                "{{\"up\":{},\"cap\":{},\"inv\":{},\"err\":{},\"fps\":{},\"kbs\":{},\"send_ms\":{},\"drop\":{},\
                    \"wait\":{},\"kb_frame\":{},\"lag\":{},\"wdrops\":{},\"pdrops\":{},\
                    \"heap\":{},\"rssi\":{},\"temp\":{}}}\n",
                boot.elapsed().as_secs(),
                CAPTURED.swap(0, Relaxed),
                INVALID.swap(0, Relaxed),
                ERRORS.swap(0, Relaxed),
                sent,
                bytes / 1024,
                send_ms,
                DROPPED.swap(0, Relaxed),
                wait_pct,
                kb_frame,
                lag_ms,
                WIFI_DROPS.load(Relaxed),
                PUSH_DROPS.load(Relaxed),
                heap_kb,
                RSSI.load(Relaxed),
                temp_c
            );
            if sock.write_all(line.as_bytes()).await.is_err() {
                break;
            }
        }
        sock.abort();
        println!("[stats] disconnected");
    }
}

// Measures how late a 10 ms timer fires: a proxy for how busy the executor is.
async fn lag_probe() -> ! {
    loop {
        let t = Instant::now();
        Timer::after_millis(10).await;
        let lag = t.elapsed().as_micros().saturating_sub(10_000) as u32;
        LAG_MAX_US.fetch_max(lag, Relaxed);
    }
}

#[esp_rtos::main]
async fn main(spawner: Spawner) {
    let p = esp_hal::init(esp_hal::Config::default().with_cpu_clock(CpuClock::max()));

    esp_alloc::heap_allocator!(#[esp_hal::ram(reclaimed)] size: 64 * 1024);
    esp_alloc::heap_allocator!(size: 96 * 1024);
    ensure_flash_qe();

    let timg0 = TimerGroup::new(p.TIMG0);
    esp_rtos::start(timg0.timer0);

    let psram = Psram::new(
        p.PSRAM,
        PsramConfig {
            ram_frequency: SpiRamFreq::Freq80m,
            core_clock: Some(SpiTimingConfigCoreClock::SpiTimingConfigCoreClock160m),
            ..Default::default()
        },
    );
    let (psram_base, _psram_size) = psram.raw_parts();
    let [buf_a, buf_b] = jpeg_buffers(psram_base);

    let controller = WifiController::new(p.WIFI, Default::default()).unwrap();
    let sta = Interface::station();

    let rng = Rng::new();
    let seed = (rng.random() as u64) << 32 | rng.random() as u64;
    let (stack, runner) = embassy_net::new(
        sta,
        embassy_net::Config::dhcpv4(Default::default()),
        mk_static!(StackResources<6>, StackResources::<6>::new()),
        seed,
    );
    spawner.spawn(wifi_task(controller).expect("REASON"));
    spawner.spawn(net_task(runner).expect("REASON"));

    let mut eye = Esp32S3Eye::<Ov5640>::init(
        p.LCD_CAM,
        p.DMA_CH0,
        EofMode::VsyncSignal,
        p.I2C0,
        p.GPIO15, // xclk
        p.GPIO13, // pclk
        p.GPIO6,  // vsync
        p.GPIO7,  // href
        p.GPIO11,
        p.GPIO9,
        p.GPIO8,
        p.GPIO10, // d0-d3
        p.GPIO12,
        p.GPIO18,
        p.GPIO17,
        p.GPIO16, // d4-d7
        p.GPIO4,  // sda
        p.GPIO5,  // scl
    )
    .unwrap();

    eye.set_jpeg(RESOLUTION, JPEG_QSCALE).unwrap();
    Timer::after_millis(300).await;

    let tsens = TemperatureSensor::new(p.TSENS, TsConfig::default()).unwrap();
    Timer::after_micros(300).await;

    let free = BufChannel::new();
    let filled = BufChannel::new();
    free.send(buf_a).await;
    free.send(buf_b).await;

    stack.wait_config_up().await;
    if let Some(cfg) = stack.config_v4() {
        println!("[main] ip: {}", cfg.address.address());
    }

    join4(
        capture_loop(&mut eye, &free, &filled),
        push(stack, &free, &filled),
        stats_push(stack, tsens),
        lag_probe(),
    )
    .await;
}
