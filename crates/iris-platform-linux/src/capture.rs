//! Multi-tier Wayland screen capture backend:
//!
//! 1. `ext-image-copy-capture-v1` + `ext-image-capture-source-v1`
//!    (DMA-BUF zero-copy when `shared == true`, otherwise `wl_shm`)
//! 2. `wlr-screencopy-unstable-v1` (DMA-BUF v3 when `shared == true`,
//!    otherwise `wl_shm`, v1–v3)
//! 3. `xdg-desktop-portal` (`ScreenCast` + `gst-launch-1.0` PipeWire snapshot
//!    with persisted `restore_token`, falling back to `Screenshot` portal)
//!
//! `IRISPICK_LINUX_CAPTURE=auto|ext|wlr|portal` selects or pins a backend.

use std::os::fd::{AsFd, FromRawFd, OwnedFd};
use std::path::PathBuf;
use std::process::Command;
use std::sync::mpsc::{self, Receiver, Sender, SyncSender};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use iris_core::color::ColorState;
use iris_core::frame::{CapturedFrame, FrameFormat, MonitorInfo};
use iris_core::pin::decode_image_bytes;
use iris_platform::{Capture, CaptureError};
use wayland_client::globals::{GlobalListContents, registry_queue_init};
use wayland_client::protocol::wl_buffer::WlBuffer;
use wayland_client::protocol::wl_output::{self, Transform, WlOutput};
use wayland_client::protocol::wl_registry;
use wayland_client::protocol::wl_shm::{self, WlShm};
use wayland_client::protocol::wl_shm_pool::WlShmPool;
use wayland_client::{Connection, Dispatch, Proxy, QueueHandle, WEnum, delegate_noop};
use wayland_protocols::ext::image_capture_source::v1::client::ext_image_capture_source_v1::ExtImageCaptureSourceV1;
use wayland_protocols::ext::image_capture_source::v1::client::ext_output_image_capture_source_manager_v1::ExtOutputImageCaptureSourceManagerV1;
use wayland_protocols::ext::image_copy_capture::v1::client::ext_image_copy_capture_frame_v1::{
    self, ExtImageCopyCaptureFrameV1,
};
use wayland_protocols::ext::image_copy_capture::v1::client::ext_image_copy_capture_manager_v1::{
    ExtImageCopyCaptureManagerV1, Options as CaptureOptions,
};
use wayland_protocols::ext::image_copy_capture::v1::client::ext_image_copy_capture_session_v1::{
    self, ExtImageCopyCaptureSessionV1,
};
#[cfg(feature = "wgpu-backend")]
use wayland_protocols::wp::linux_dmabuf::zv1::client::zwp_linux_buffer_params_v1::{
    self, Flags as DmabufFlags, ZwpLinuxBufferParamsV1,
};
#[cfg(feature = "wgpu-backend")]
use wayland_protocols::wp::linux_dmabuf::zv1::client::zwp_linux_dmabuf_v1::{
    self, ZwpLinuxDmabufV1,
};
use wayland_protocols_wlr::screencopy::v1::client::zwlr_screencopy_frame_v1::{
    self, Flags as ScreencopyFlags, ZwlrScreencopyFrameV1,
};
use wayland_protocols_wlr::screencopy::v1::client::zwlr_screencopy_manager_v1::ZwlrScreencopyManagerV1;

#[cfg(feature = "wgpu-backend")]
use crate::gpu::{DmabufAllocator, DmabufOffer};

const CAPTURE_TIMEOUT: Duration = Duration::from_secs(15);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CaptureMode {
    Auto,
    Ext,
    Wlr,
    Portal,
}

impl CaptureMode {
    fn from_env() -> Self {
        match std::env::var("IRISPICK_LINUX_CAPTURE")
            .unwrap_or_default()
            .trim()
            .to_ascii_lowercase()
            .as_str()
        {
            "ext" => Self::Ext,
            "wlr" => Self::Wlr,
            "portal" => Self::Portal,
            _ => Self::Auto,
        }
    }
}

struct CaptureRequest {
    monitor: MonitorInfo,
    shared: bool,
    reply: SyncSender<Result<CapturedFrame, CaptureError>>,
}

enum Job {
    Capture(Box<CaptureRequest>),
    Release,
}

pub struct LinuxCapture {
    tx: Mutex<Option<Sender<Job>>>,
    join: Mutex<Option<JoinHandle<()>>>,
}

impl Default for LinuxCapture {
    fn default() -> Self {
        Self::new()
    }
}

impl LinuxCapture {
    pub fn new() -> Self {
        Self {
            tx: Mutex::new(None),
            join: Mutex::new(None),
        }
    }

    fn ensure_worker(&self) -> Result<Sender<Job>, CaptureError> {
        let mut tx_guard = self
            .tx
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(tx) = tx_guard.as_ref() {
            return Ok(tx.clone());
        }
        let (tx, rx) = mpsc::channel::<Job>();
        let join = std::thread::Builder::new()
            .name("iris-capture-linux".into())
            .spawn(move || worker_loop(rx))
            .map_err(|err| CaptureError::Backend(format!("spawn capture worker: {err}")))?;
        *tx_guard = Some(tx.clone());
        let mut join_guard = self
            .join
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        *join_guard = Some(join);
        Ok(tx)
    }
}

impl Drop for LinuxCapture {
    fn drop(&mut self) {
        if let Ok(mut tx) = self.tx.lock() {
            tx.take();
        }
        if let Ok(mut join) = self.join.lock()
            && let Some(handle) = join.take()
        {
            let _ = handle.join();
        }
    }
}

impl Capture for LinuxCapture {
    fn monitors(&self) -> Vec<MonitorInfo> {
        crate::display::monitors()
    }

    fn monitor_at_pointer(&self) -> Option<MonitorInfo> {
        crate::display::monitor_at_pointer()
    }

    fn capture(&self, monitor: &MonitorInfo, shared: bool) -> Result<CapturedFrame, CaptureError> {
        let tx = self.ensure_worker()?;
        let (reply, rx) = mpsc::sync_channel(1);
        tx.send(Job::Capture(Box::new(CaptureRequest {
            monitor: monitor.clone(),
            shared,
            reply,
        })))
        .map_err(|_| CaptureError::Backend("capture worker stopped".into()))?;
        rx.recv_timeout(CAPTURE_TIMEOUT)
            .map_err(|_| CaptureError::Timeout)?
    }

    fn discard(&self) {}

    fn release_idle(&self) {
        if let Ok(tx_guard) = self.tx.lock()
            && let Some(tx) = tx_guard.as_ref()
        {
            let _ = tx.send(Job::Release);
        }
    }
}

#[cfg(feature = "wgpu-backend")]
type AllocatorSlot = Option<DmabufAllocator>;
#[cfg(not(feature = "wgpu-backend"))]
type AllocatorSlot = ();

fn worker_loop(rx: Receiver<Job>) {
    let mut wl_conn: Option<Connection> = None;
    #[cfg(feature = "wgpu-backend")]
    let mut allocator: AllocatorSlot = None;
    #[cfg(not(feature = "wgpu-backend"))]
    let mut allocator: AllocatorSlot = ();
    for job in rx {
        match job {
            Job::Capture(request) => {
                let result = capture_once(
                    &request.monitor,
                    request.shared,
                    &mut wl_conn,
                    &mut allocator,
                );
                let _ = request.reply.send(result);
            }
            Job::Release => {
                wl_conn = None;
                #[cfg(feature = "wgpu-backend")]
                {
                    allocator = None;
                }
            }
        }
    }
}

#[cfg(feature = "wgpu-backend")]
fn env_truthy(name: &str) -> bool {
    matches!(
        std::env::var(name)
            .unwrap_or_default()
            .trim()
            .to_ascii_lowercase()
            .as_str(),
        "1" | "true" | "yes" | "on"
    )
}

#[cfg(feature = "wgpu-backend")]
fn parse_dev_t(bytes: &[u8]) -> Option<u64> {
    if bytes.len() >= 8 {
        Some(u64::from_ne_bytes([
            bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
        ]))
    } else if bytes.len() >= 4 {
        Some(u64::from(u32::from_ne_bytes([
            bytes[0], bytes[1], bytes[2], bytes[3],
        ])))
    } else {
        None
    }
}

#[cfg(feature = "wgpu-backend")]
fn parse_modifiers(bytes: &[u8]) -> Vec<u64> {
    bytes
        .as_chunks::<8>()
        .0
        .iter()
        .map(|chunk| u64::from_ne_bytes(*chunk))
        .collect()
}

#[cfg(feature = "wgpu-backend")]
fn ensure_allocator(
    slot: &mut AllocatorSlot,
    target_dev_t: Option<u64>,
) -> Result<&DmabufAllocator, String> {
    let needs_new = match slot.as_ref() {
        Some(alloc) => target_dev_t.is_some() && !alloc.matches_device(target_dev_t),
        None => true,
    };
    if needs_new {
        *slot = Some(DmabufAllocator::new(target_dev_t)?);
    }
    Ok(slot.as_ref().expect("allocator initialized"))
}

fn capture_once(
    monitor: &MonitorInfo,
    shared: bool,
    wl_conn: &mut Option<Connection>,
    allocator: &mut AllocatorSlot,
) -> Result<CapturedFrame, CaptureError> {
    let mode = CaptureMode::from_env();
    let started = Instant::now();

    if matches!(mode, CaptureMode::Auto | CaptureMode::Ext) {
        match capture_ext_image_copy(monitor, shared, wl_conn, allocator) {
            Ok(frame) => {
                log::info!(
                    "capture (ext-image-copy-capture{}): {} {}x{} in {} ms",
                    if frame.shared.is_some() {
                        " dmabuf"
                    } else {
                        ""
                    },
                    monitor.device_name,
                    frame.width,
                    frame.height,
                    started.elapsed().as_millis()
                );
                return Ok(frame);
            }
            Err(err) if mode == CaptureMode::Ext => return Err(err),
            Err(err) => {
                log::debug!("ext-image-copy-capture unavailable ({err}); trying next backend");
            }
        }
    }

    if matches!(mode, CaptureMode::Auto | CaptureMode::Wlr) {
        match capture_wlr_screencopy(monitor, shared, wl_conn, allocator) {
            Ok(frame) => {
                log::info!(
                    "capture (wlr-screencopy{}): {} {}x{} in {} ms",
                    if frame.shared.is_some() {
                        " dmabuf"
                    } else {
                        ""
                    },
                    monitor.device_name,
                    frame.width,
                    frame.height,
                    started.elapsed().as_millis()
                );
                return Ok(frame);
            }
            Err(err) if mode == CaptureMode::Wlr => return Err(err),
            Err(err) => {
                log::debug!("wlr-screencopy unavailable ({err}); trying next backend");
            }
        }
    }

    if matches!(mode, CaptureMode::Auto) && crate::wm::is_kwin() {
        match try_capture_kwin_screenshot2(monitor) {
            Ok(frame) => {
                log::info!(
                    "capture (kwin-screenshot2): {} {}x{} in {} ms",
                    monitor.device_name,
                    frame.width,
                    frame.height,
                    started.elapsed().as_millis()
                );
                return Ok(frame);
            }
            Err(err) => {
                log::debug!("kwin-screenshot2 unavailable ({err}); falling back to portal");
            }
        }
    }

    let frame = capture_portal(monitor)?;
    log::info!(
        "capture (xdg-desktop-portal): {} {}x{} in {} ms",
        monitor.device_name,
        frame.width,
        frame.height,
        started.elapsed().as_millis()
    );
    Ok(frame)
}

fn ensure_conn(slot: &mut Option<Connection>) -> Result<Connection, CaptureError> {
    if let Some(conn) = slot.as_ref() {
        return Ok(conn.clone());
    }
    let conn = Connection::connect_to_env()
        .map_err(|err| CaptureError::Backend(format!("wayland connect: {err}")))?;
    *slot = Some(conn.clone());
    Ok(conn)
}

// ---------------------------------------------------------------------------
// RAII memfd + mmap shared-memory buffer
// ---------------------------------------------------------------------------

struct ShmSlot {
    fd: OwnedFd,
    ptr: *mut u8,
    len: usize,
}

impl ShmSlot {
    fn new(len: usize) -> Result<Self, CaptureError> {
        if len == 0 {
            return Err(CaptureError::Backend("zero-length shm buffer".into()));
        }
        let raw_fd = unsafe { libc::memfd_create(c"irispick-shm".as_ptr(), libc::MFD_CLOEXEC) };
        if raw_fd < 0 {
            return Err(CaptureError::Backend(format!(
                "memfd_create: {}",
                std::io::Error::last_os_error()
            )));
        }
        let fd = unsafe { OwnedFd::from_raw_fd(raw_fd) };
        let rc = unsafe { libc::ftruncate(raw_fd, len as libc::off_t) };
        if rc != 0 {
            return Err(CaptureError::Backend(format!(
                "ftruncate: {}",
                std::io::Error::last_os_error()
            )));
        }
        let ptr = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                len,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_SHARED,
                raw_fd,
                0,
            )
        };
        if ptr == libc::MAP_FAILED {
            return Err(CaptureError::Backend(format!(
                "mmap: {}",
                std::io::Error::last_os_error()
            )));
        }
        Ok(Self {
            fd,
            ptr: ptr.cast::<u8>(),
            len,
        })
    }

    fn as_slice(&self) -> &[u8] {
        unsafe { std::slice::from_raw_parts(self.ptr, self.len) }
    }
}

impl Drop for ShmSlot {
    fn drop(&mut self) {
        if !self.ptr.is_null() && self.len > 0 {
            unsafe {
                libc::munmap(self.ptr.cast::<libc::c_void>(), self.len);
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Pixel format selection & conversion -> Bgra8Srgb
// ---------------------------------------------------------------------------

fn format_priority(format: wl_shm::Format) -> Option<u8> {
    match format {
        wl_shm::Format::Argb8888 => Some(0),
        wl_shm::Format::Xrgb8888 => Some(1),
        wl_shm::Format::Abgr8888 => Some(2),
        wl_shm::Format::Xbgr8888 => Some(3),
        wl_shm::Format::Argb2101010 => Some(4),
        wl_shm::Format::Xrgb2101010 => Some(5),
        wl_shm::Format::Abgr2101010 => Some(6),
        wl_shm::Format::Xbgr2101010 => Some(7),
        _ => None,
    }
}

fn pick_shm_format(formats: &[wl_shm::Format]) -> Option<wl_shm::Format> {
    formats
        .iter()
        .copied()
        .filter_map(|fmt| format_priority(fmt).map(|prio| (prio, fmt)))
        .min_by_key(|(prio, _)| *prio)
        .map(|(_, fmt)| fmt)
}

#[inline]
fn quantize_10bit(v: u32) -> u8 {
    (((v & 0x3FF) * 255 + 511) / 1023) as u8
}

#[inline]
fn read_bgra_pixel(src: &[u8], off: usize, format: wl_shm::Format) -> [u8; 4] {
    match format {
        wl_shm::Format::Argb8888 | wl_shm::Format::Xrgb8888 => {
            [src[off], src[off + 1], src[off + 2], 0xFF]
        }
        wl_shm::Format::Abgr8888 | wl_shm::Format::Xbgr8888 => {
            [src[off + 2], src[off + 1], src[off], 0xFF]
        }
        wl_shm::Format::Argb2101010 | wl_shm::Format::Xrgb2101010 => {
            let px = u32::from_le_bytes([src[off], src[off + 1], src[off + 2], src[off + 3]]);
            let b = quantize_10bit(px);
            let g = quantize_10bit(px >> 10);
            let r = quantize_10bit(px >> 20);
            [b, g, r, 0xFF]
        }
        wl_shm::Format::Abgr2101010 | wl_shm::Format::Xbgr2101010 => {
            let px = u32::from_le_bytes([src[off], src[off + 1], src[off + 2], src[off + 3]]);
            let r = quantize_10bit(px);
            let g = quantize_10bit(px >> 10);
            let b = quantize_10bit(px >> 20);
            [b, g, r, 0xFF]
        }
        _ => [0, 0, 0, 0xFF],
    }
}

/// Map an upright output coordinate `(dx, dy)` in `(out_w, out_h)` back to a
/// buffer coordinate `(sx, sy)` in `(src_w, src_h)` given the Wayland transform
/// that was applied to the buffer contents.
#[inline]
fn inverse_transform_coords(
    dx: u32,
    dy: u32,
    src_w: u32,
    src_h: u32,
    transform: Transform,
) -> (u32, u32) {
    match transform {
        Transform::Normal => (dx, dy),
        Transform::_90 => (src_w - 1 - dy, dx),
        Transform::_180 => (src_w - 1 - dx, src_h - 1 - dy),
        Transform::_270 => (dy, src_h - 1 - dx),
        Transform::Flipped => (src_w - 1 - dx, dy),
        Transform::Flipped90 => (src_w - 1 - dy, src_h - 1 - dx),
        Transform::Flipped180 => (dx, src_h - 1 - dy),
        Transform::Flipped270 => (dy, dx),
        _ => (dx, dy),
    }
}

fn convert_shm_to_bgra8(
    src: &[u8],
    width: u32,
    height: u32,
    src_stride: usize,
    format: wl_shm::Format,
    y_invert: bool,
    transform: Transform,
) -> Result<(u32, u32, Vec<u8>), CaptureError> {
    if format_priority(format).is_none() {
        return Err(CaptureError::Backend(format!(
            "unsupported wl_shm format: {format:?}"
        )));
    }
    let row_min = (width as usize)
        .checked_mul(4)
        .ok_or_else(|| CaptureError::Backend("frame row overflow".into()))?;
    if width == 0 || height == 0 || src_stride < row_min {
        return Err(CaptureError::Backend("invalid shm geometry".into()));
    }
    let needed = src_stride
        .checked_mul(height as usize)
        .ok_or_else(|| CaptureError::Backend("frame size overflow".into()))?;
    if src.len() < needed {
        return Err(CaptureError::Backend("shm buffer truncated".into()));
    }

    let swaps_axes = matches!(
        transform,
        Transform::_90 | Transform::_270 | Transform::Flipped90 | Transform::Flipped270
    );
    let (out_w, out_h) = if swaps_axes {
        (height, width)
    } else {
        (width, height)
    };
    let out_stride = out_w as usize * 4;
    let mut dst = vec![0u8; out_stride * out_h as usize];

    if !swaps_axes && matches!(transform, Transform::Normal) {
        let copy_alpha_only = matches!(format, wl_shm::Format::Argb8888 | wl_shm::Format::Xrgb8888);
        for dy in 0..height {
            let sy = if y_invert { height - 1 - dy } else { dy };
            let src_row = &src[sy as usize * src_stride..sy as usize * src_stride + row_min];
            let dst_row = &mut dst[dy as usize * out_stride..(dy as usize + 1) * out_stride];
            if copy_alpha_only {
                dst_row.copy_from_slice(src_row);
                for px in dst_row.as_chunks_mut::<4>().0 {
                    px[3] = 0xFF;
                }
            } else {
                for (x, px) in dst_row.as_chunks_mut::<4>().0.iter_mut().enumerate() {
                    px.copy_from_slice(&read_bgra_pixel(src_row, x * 4, format));
                }
            }
        }
        return Ok((out_w, out_h, dst));
    }

    for dy in 0..out_h {
        let dst_row = &mut dst[dy as usize * out_stride..(dy as usize + 1) * out_stride];
        for (dx, px) in dst_row.as_chunks_mut::<4>().0.iter_mut().enumerate() {
            let (sx, mut sy) = inverse_transform_coords(dx as u32, dy, width, height, transform);
            if y_invert {
                sy = height - 1 - sy;
            }
            let off = sy as usize * src_stride + sx as usize * 4;
            px.copy_from_slice(&read_bgra_pixel(src, off, format));
        }
    }
    Ok((out_w, out_h, dst))
}

fn rgba_to_bgra_frame(
    rgba: &[u8],
    width: u32,
    height: u32,
    monitor: &MonitorInfo,
) -> CapturedFrame {
    let mut bgra = vec![0u8; width as usize * height as usize * 4];
    for (src, dst) in rgba
        .as_chunks::<4>()
        .0
        .iter()
        .zip(bgra.as_chunks_mut::<4>().0.iter_mut())
    {
        dst[0] = src[2];
        dst[1] = src[1];
        dst[2] = src[0];
        dst[3] = 0xFF;
    }
    CapturedFrame {
        width,
        height,
        stride: width as usize * 4,
        format: FrameFormat::Bgra8Srgb,
        bytes: Arc::from(bgra.into_boxed_slice()),
        shared: None,
        monitor: monitor.clone(),
        color_state: ColorState::SDR,
    }
}

fn bgra_frame(bytes: Vec<u8>, width: u32, height: u32, monitor: &MonitorInfo) -> CapturedFrame {
    CapturedFrame {
        width,
        height,
        stride: width as usize * 4,
        format: FrameFormat::Bgra8Srgb,
        bytes: Arc::from(bytes.into_boxed_slice()),
        shared: None,
        monitor: monitor.clone(),
        color_state: ColorState::SDR,
    }
}

// ---------------------------------------------------------------------------
// Shared output lookup state
// ---------------------------------------------------------------------------

struct OutputInfo {
    global_name: u32,
    output: WlOutput,
    name: Option<String>,
}

fn find_target_output(outputs: &[OutputInfo], target: &MonitorInfo) -> Option<WlOutput> {
    outputs
        .iter()
        .find(|entry| entry.name.as_deref() == Some(target.device_name.as_str()))
        .or_else(|| {
            outputs
                .iter()
                .find(|entry| entry.global_name as isize == target.native_handle)
        })
        .or_else(|| outputs.first())
        .map(|entry| entry.output.clone())
}

// ---------------------------------------------------------------------------
// Tier 1: ext-image-copy-capture-v1 + ext-image-capture-source-v1
// ---------------------------------------------------------------------------

struct ExtState {
    outputs: Vec<OutputInfo>,
    width: u32,
    height: u32,
    shm_formats: Vec<wl_shm::Format>,
    #[cfg(feature = "wgpu-backend")]
    dmabuf_device: Option<u64>,
    #[cfg(feature = "wgpu-backend")]
    dmabuf_offers: Vec<DmabufOffer>,
    #[cfg(feature = "wgpu-backend")]
    buffer_created: Option<WlBuffer>,
    #[cfg(feature = "wgpu-backend")]
    buffer_failed: bool,
    constraints_done: bool,
    stopped: bool,
    transform: Transform,
    ready: bool,
    failed: bool,
}

impl Dispatch<wl_registry::WlRegistry, GlobalListContents> for ExtState {
    fn event(
        _state: &mut Self,
        _proxy: &wl_registry::WlRegistry,
        _event: wl_registry::Event,
        _data: &GlobalListContents,
        _conn: &Connection,
        _qh: &QueueHandle<Self>,
    ) {
    }
}

impl Dispatch<WlOutput, u32> for ExtState {
    fn event(
        state: &mut Self,
        _proxy: &WlOutput,
        event: wl_output::Event,
        global_name: &u32,
        _conn: &Connection,
        _qh: &QueueHandle<Self>,
    ) {
        if let wl_output::Event::Name { name } = event
            && !name.is_empty()
            && let Some(entry) = state
                .outputs
                .iter_mut()
                .find(|o| o.global_name == *global_name)
        {
            entry.name = Some(name);
        }
    }
}

delegate_noop!(ExtState: ignore WlShm);
delegate_noop!(ExtState: ignore WlShmPool);
delegate_noop!(ExtState: ignore WlBuffer);
delegate_noop!(ExtState: ignore ExtOutputImageCaptureSourceManagerV1);
delegate_noop!(ExtState: ignore ExtImageCaptureSourceV1);
delegate_noop!(ExtState: ignore ExtImageCopyCaptureManagerV1);
#[cfg(feature = "wgpu-backend")]
delegate_noop!(ExtState: ignore ZwpLinuxDmabufV1);

#[cfg(feature = "wgpu-backend")]
impl Dispatch<ZwpLinuxBufferParamsV1, ()> for ExtState {
    fn event(
        state: &mut Self,
        _proxy: &ZwpLinuxBufferParamsV1,
        event: zwp_linux_buffer_params_v1::Event,
        _data: &(),
        _conn: &Connection,
        _qh: &QueueHandle<Self>,
    ) {
        match event {
            zwp_linux_buffer_params_v1::Event::Created { buffer } => {
                state.buffer_created = Some(buffer);
            }
            zwp_linux_buffer_params_v1::Event::Failed => {
                state.buffer_failed = true;
            }
            _ => {}
        }
    }

    wayland_client::event_created_child!(ExtState, ZwpLinuxBufferParamsV1, [
        zwp_linux_buffer_params_v1::EVT_CREATED_OPCODE => (WlBuffer, ()),
    ]);
}

impl Dispatch<ExtImageCopyCaptureSessionV1, ()> for ExtState {
    fn event(
        state: &mut Self,
        _proxy: &ExtImageCopyCaptureSessionV1,
        event: ext_image_copy_capture_session_v1::Event,
        _data: &(),
        _conn: &Connection,
        _qh: &QueueHandle<Self>,
    ) {
        match event {
            ext_image_copy_capture_session_v1::Event::BufferSize { width, height } => {
                state.width = width;
                state.height = height;
            }
            ext_image_copy_capture_session_v1::Event::ShmFormat {
                format: WEnum::Value(fmt),
            } => {
                state.shm_formats.push(fmt);
            }
            #[cfg(feature = "wgpu-backend")]
            ext_image_copy_capture_session_v1::Event::DmabufDevice { device } => {
                state.dmabuf_device = parse_dev_t(&device);
            }
            #[cfg(feature = "wgpu-backend")]
            ext_image_copy_capture_session_v1::Event::DmabufFormat { format, modifiers } => {
                state.dmabuf_offers.push(DmabufOffer {
                    format,
                    modifiers: parse_modifiers(&modifiers),
                });
            }
            ext_image_copy_capture_session_v1::Event::Done => {
                state.constraints_done = true;
            }
            ext_image_copy_capture_session_v1::Event::Stopped => {
                state.stopped = true;
            }
            _ => {}
        }
    }
}

impl Dispatch<ExtImageCopyCaptureFrameV1, ()> for ExtState {
    fn event(
        state: &mut Self,
        _proxy: &ExtImageCopyCaptureFrameV1,
        event: ext_image_copy_capture_frame_v1::Event,
        _data: &(),
        _conn: &Connection,
        _qh: &QueueHandle<Self>,
    ) {
        match event {
            ext_image_copy_capture_frame_v1::Event::Transform {
                transform: WEnum::Value(t),
            } => {
                state.transform = t;
            }
            ext_image_copy_capture_frame_v1::Event::Ready => {
                state.ready = true;
            }
            ext_image_copy_capture_frame_v1::Event::Failed { .. } => {
                state.failed = true;
            }
            _ => {}
        }
    }
}

#[cfg(feature = "wgpu-backend")]
#[allow(clippy::too_many_arguments)]
fn try_ext_dmabuf_capture(
    monitor: &MonitorInfo,
    dmabuf: &ZwpLinuxDmabufV1,
    session: &ExtImageCopyCaptureSessionV1,
    queue: &mut wayland_client::EventQueue<ExtState>,
    qh: &QueueHandle<ExtState>,
    state: &mut ExtState,
    allocator_slot: &mut AllocatorSlot,
    deadline: Instant,
) -> Result<CapturedFrame, String> {
    if state.dmabuf_offers.is_empty() {
        return Err("compositor offered no DMA-BUF formats".into());
    }
    let want_hdr = monitor.hdr.is_some() && !env_truthy("IRISPICK_FORCE_SDR");
    let allocator = ensure_allocator(allocator_slot, state.dmabuf_device)?;
    let alloc = allocator.allocate(state.width, state.height, &state.dmabuf_offers, want_hdr)?;

    state.buffer_created = None;
    state.buffer_failed = false;
    let params = dmabuf.create_params(qh, ());
    params.add(
        alloc.as_fd(),
        0,
        alloc.offset as u32,
        alloc.stride as u32,
        (alloc.modifier >> 32) as u32,
        alloc.modifier as u32,
    );
    params.create(
        state.width as i32,
        state.height as i32,
        alloc.drm_format,
        DmabufFlags::empty(),
    );

    while state.buffer_created.is_none() && !state.buffer_failed {
        if Instant::now() >= deadline {
            params.destroy();
            return Err("DMA-BUF wl_buffer creation timed out".into());
        }
        queue
            .blocking_dispatch(state)
            .map_err(|err| format!("DMA-BUF buffer dispatch: {err}"))?;
    }
    params.destroy();

    let Some(buffer) = state.buffer_created.take() else {
        return Err("compositor rejected DMA-BUF wl_buffer".into());
    };

    state.ready = false;
    state.failed = false;
    state.transform = Transform::Normal;
    let frame = session.create_frame(qh, ());
    frame.attach_buffer(&buffer);
    frame.damage_buffer(0, 0, state.width as i32, state.height as i32);
    frame.capture();

    while !state.ready && !state.failed && !state.stopped {
        if Instant::now() >= deadline {
            frame.destroy();
            buffer.destroy();
            return Err("ext DMA-BUF capture timed out".into());
        }
        queue
            .blocking_dispatch(state)
            .map_err(|err| format!("ext DMA-BUF wait: {err}"))?;
    }
    frame.destroy();
    buffer.destroy();

    if !state.ready {
        return Err("ext DMA-BUF frame failed".into());
    }
    if state.transform != Transform::Normal {
        return Err(format!(
            "ext DMA-BUF transform {:?} requires CPU rotation fallback",
            state.transform
        ));
    }

    let width = state.width;
    let height = state.height;
    let format = alloc.frame_format;
    let color_state = if format.is_hdr() {
        monitor
            .hdr
            .map(|h| h.color_state())
            .unwrap_or_else(|| format.default_color_state())
    } else {
        ColorState::SDR
    };
    let shared = alloc.into_shared_texture();
    Ok(CapturedFrame {
        width,
        height,
        stride: width as usize * format.bytes_per_pixel(),
        format,
        bytes: Arc::from([]),
        shared: Some(shared),
        monitor: monitor.clone(),
        color_state,
    })
}

fn capture_ext_image_copy(
    monitor: &MonitorInfo,
    shared: bool,
    wl_conn: &mut Option<Connection>,
    allocator_slot: &mut AllocatorSlot,
) -> Result<CapturedFrame, CaptureError> {
    let conn = ensure_conn(wl_conn)?;
    let (globals, mut queue) = registry_queue_init::<ExtState>(&conn)
        .map_err(|err| CaptureError::Backend(format!("ext registry: {err}")))?;
    let qh = queue.handle();

    let shm: WlShm = globals
        .bind(&qh, 1..=1, ())
        .map_err(|_| CaptureError::Unsupported)?;
    let source_mgr: ExtOutputImageCaptureSourceManagerV1 = globals
        .bind(&qh, 1..=1, ())
        .map_err(|_| CaptureError::Unsupported)?;
    let capture_mgr: ExtImageCopyCaptureManagerV1 = globals
        .bind(&qh, 1..=1, ())
        .map_err(|_| CaptureError::Unsupported)?;
    #[cfg(feature = "wgpu-backend")]
    let dmabuf: Option<ZwpLinuxDmabufV1> = if shared {
        globals.bind(&qh, 3..=4, ()).ok()
    } else {
        None
    };

    let mut state = ExtState {
        outputs: Vec::new(),
        width: 0,
        height: 0,
        shm_formats: Vec::new(),
        #[cfg(feature = "wgpu-backend")]
        dmabuf_device: None,
        #[cfg(feature = "wgpu-backend")]
        dmabuf_offers: Vec::new(),
        #[cfg(feature = "wgpu-backend")]
        buffer_created: None,
        #[cfg(feature = "wgpu-backend")]
        buffer_failed: false,
        constraints_done: false,
        stopped: false,
        transform: Transform::Normal,
        ready: false,
        failed: false,
    };

    globals.contents().with_list(|list| {
        for global in list {
            if global.interface == "wl_output" {
                let output: WlOutput =
                    globals
                        .registry()
                        .bind(global.name, global.version.min(4), &qh, global.name);
                state.outputs.push(OutputInfo {
                    global_name: global.name,
                    output,
                    name: None,
                });
            }
        }
    });
    queue
        .roundtrip(&mut state)
        .map_err(|err| CaptureError::Backend(format!("ext roundtrip outputs: {err}")))?;

    let target_output =
        find_target_output(&state.outputs, monitor).ok_or(CaptureError::NoMonitor)?;
    let source = source_mgr.create_source(&target_output, &qh, ());
    let session = capture_mgr.create_session(&source, CaptureOptions::empty(), &qh, ());

    let deadline = Instant::now() + CAPTURE_TIMEOUT;
    while !state.constraints_done && !state.stopped {
        if Instant::now() >= deadline {
            session.destroy();
            source.destroy();
            capture_mgr.destroy();
            source_mgr.destroy();
            #[cfg(feature = "wgpu-backend")]
            if let Some(dmabuf) = dmabuf {
                dmabuf.destroy();
            }
            return Err(CaptureError::Timeout);
        }
        queue
            .blocking_dispatch(&mut state)
            .map_err(|err| CaptureError::Backend(format!("ext constraints: {err}")))?;
    }

    let result = (|| {
        if state.stopped || state.width == 0 || state.height == 0 {
            return Err(CaptureError::Backend("ext capture session stopped".into()));
        }

        #[cfg(feature = "wgpu-backend")]
        if shared && let Some(dmabuf_mgr) = dmabuf.as_ref() {
            match try_ext_dmabuf_capture(
                monitor,
                dmabuf_mgr,
                &session,
                &mut queue,
                &qh,
                &mut state,
                allocator_slot,
                deadline,
            ) {
                Ok(frame) => return Ok(frame),
                Err(err) => {
                    log::debug!("ext DMA-BUF capture skipped ({err}); falling back to wl_shm");
                }
            }
        }
        #[cfg(not(feature = "wgpu-backend"))]
        let _ = (shared, allocator_slot);

        let format = pick_shm_format(&state.shm_formats).ok_or_else(|| {
            CaptureError::Backend(format!(
                "ext capture offered no supported shm format: {:?}",
                state.shm_formats
            ))
        })?;
        let stride = state.width as usize * 4;
        let len = stride
            .checked_mul(state.height as usize)
            .ok_or_else(|| CaptureError::Backend("ext shm size overflow".into()))?;
        let slot = ShmSlot::new(len)?;
        let pool = shm.create_pool(slot.fd.as_fd(), len as i32, &qh, ());
        let buffer = pool.create_buffer(
            0,
            state.width as i32,
            state.height as i32,
            stride as i32,
            format,
            &qh,
            (),
        );
        state.ready = false;
        state.failed = false;
        state.transform = Transform::Normal;
        let frame = session.create_frame(&qh, ());
        frame.attach_buffer(&buffer);
        frame.damage_buffer(0, 0, state.width as i32, state.height as i32);
        frame.capture();

        while !state.ready && !state.failed && !state.stopped {
            if Instant::now() >= deadline {
                frame.destroy();
                buffer.destroy();
                pool.destroy();
                return Err(CaptureError::Timeout);
            }
            queue
                .blocking_dispatch(&mut state)
                .map_err(|err| CaptureError::Backend(format!("ext capture wait: {err}")))?;
        }
        let converted = if state.ready {
            convert_shm_to_bgra8(
                slot.as_slice(),
                state.width,
                state.height,
                stride,
                format,
                false,
                state.transform,
            )
            .map(|(w, h, bytes)| bgra_frame(bytes, w, h, monitor))
        } else {
            Err(CaptureError::Backend("ext capture frame failed".into()))
        };
        frame.destroy();
        buffer.destroy();
        pool.destroy();
        converted
    })();

    session.destroy();
    source.destroy();
    capture_mgr.destroy();
    source_mgr.destroy();
    #[cfg(feature = "wgpu-backend")]
    if let Some(dmabuf) = dmabuf {
        dmabuf.destroy();
    }
    for entry in state.outputs {
        if entry.output.version() >= 3 {
            entry.output.release();
        }
    }
    let _ = conn.flush();
    result
}

// ---------------------------------------------------------------------------
// Tier 2: wlr-screencopy-unstable-v1 (v1–v3)
// ---------------------------------------------------------------------------

#[derive(Clone, Copy)]
struct WlrBufferOffer {
    format: wl_shm::Format,
    width: u32,
    height: u32,
    stride: u32,
}

#[cfg(feature = "wgpu-backend")]
#[derive(Clone, Copy)]
struct WlrDmabufOffer {
    format: u32,
    width: u32,
    height: u32,
}

struct WlrState {
    outputs: Vec<OutputInfo>,
    offers: Vec<WlrBufferOffer>,
    #[cfg(feature = "wgpu-backend")]
    dmabuf_offers: Vec<WlrDmabufOffer>,
    #[cfg(feature = "wgpu-backend")]
    dmabuf_modifiers: std::collections::HashMap<u32, Vec<u64>>,
    #[cfg(feature = "wgpu-backend")]
    buffer_created: Option<WlBuffer>,
    #[cfg(feature = "wgpu-backend")]
    buffer_failed: bool,
    buffer_done: bool,
    y_invert: bool,
    ready: bool,
    failed: bool,
}

impl Dispatch<wl_registry::WlRegistry, GlobalListContents> for WlrState {
    fn event(
        _state: &mut Self,
        _proxy: &wl_registry::WlRegistry,
        _event: wl_registry::Event,
        _data: &GlobalListContents,
        _conn: &Connection,
        _qh: &QueueHandle<Self>,
    ) {
    }
}

impl Dispatch<WlOutput, u32> for WlrState {
    fn event(
        state: &mut Self,
        _proxy: &WlOutput,
        event: wl_output::Event,
        global_name: &u32,
        _conn: &Connection,
        _qh: &QueueHandle<Self>,
    ) {
        if let wl_output::Event::Name { name } = event
            && !name.is_empty()
            && let Some(entry) = state
                .outputs
                .iter_mut()
                .find(|o| o.global_name == *global_name)
        {
            entry.name = Some(name);
        }
    }
}

delegate_noop!(WlrState: ignore WlShm);
delegate_noop!(WlrState: ignore WlShmPool);
delegate_noop!(WlrState: ignore WlBuffer);
delegate_noop!(WlrState: ignore ZwlrScreencopyManagerV1);

#[cfg(feature = "wgpu-backend")]
impl Dispatch<ZwpLinuxDmabufV1, ()> for WlrState {
    fn event(
        state: &mut Self,
        _proxy: &ZwpLinuxDmabufV1,
        event: zwp_linux_dmabuf_v1::Event,
        _data: &(),
        _conn: &Connection,
        _qh: &QueueHandle<Self>,
    ) {
        if let zwp_linux_dmabuf_v1::Event::Modifier {
            format,
            modifier_hi,
            modifier_lo,
        } = event
        {
            let modifier = (u64::from(modifier_hi) << 32) | u64::from(modifier_lo);
            state
                .dmabuf_modifiers
                .entry(format)
                .or_default()
                .push(modifier);
        }
    }
}

#[cfg(feature = "wgpu-backend")]
impl Dispatch<ZwpLinuxBufferParamsV1, ()> for WlrState {
    fn event(
        state: &mut Self,
        _proxy: &ZwpLinuxBufferParamsV1,
        event: zwp_linux_buffer_params_v1::Event,
        _data: &(),
        _conn: &Connection,
        _qh: &QueueHandle<Self>,
    ) {
        match event {
            zwp_linux_buffer_params_v1::Event::Created { buffer } => {
                state.buffer_created = Some(buffer);
            }
            zwp_linux_buffer_params_v1::Event::Failed => {
                state.buffer_failed = true;
            }
            _ => {}
        }
    }

    wayland_client::event_created_child!(WlrState, ZwpLinuxBufferParamsV1, [
        zwp_linux_buffer_params_v1::EVT_CREATED_OPCODE => (WlBuffer, ()),
    ]);
}

impl Dispatch<ZwlrScreencopyFrameV1, ()> for WlrState {
    fn event(
        state: &mut Self,
        _proxy: &ZwlrScreencopyFrameV1,
        event: zwlr_screencopy_frame_v1::Event,
        _data: &(),
        _conn: &Connection,
        _qh: &QueueHandle<Self>,
    ) {
        match event {
            zwlr_screencopy_frame_v1::Event::Buffer {
                format: WEnum::Value(fmt),
                width,
                height,
                stride,
            } => {
                state.offers.push(WlrBufferOffer {
                    format: fmt,
                    width,
                    height,
                    stride,
                });
            }
            #[cfg(feature = "wgpu-backend")]
            zwlr_screencopy_frame_v1::Event::LinuxDmabuf {
                format,
                width,
                height,
            } => {
                state.dmabuf_offers.push(WlrDmabufOffer {
                    format,
                    width,
                    height,
                });
            }
            zwlr_screencopy_frame_v1::Event::BufferDone => {
                state.buffer_done = true;
            }
            zwlr_screencopy_frame_v1::Event::Flags {
                flags: WEnum::Value(f),
            } => {
                state.y_invert = f.contains(ScreencopyFlags::YInvert);
            }
            zwlr_screencopy_frame_v1::Event::Ready { .. } => {
                state.ready = true;
            }
            zwlr_screencopy_frame_v1::Event::Failed => {
                state.failed = true;
            }
            _ => {}
        }
    }
}

#[cfg(feature = "wgpu-backend")]
#[allow(clippy::too_many_arguments)]
fn try_wlr_dmabuf_capture(
    monitor: &MonitorInfo,
    dmabuf: &ZwpLinuxDmabufV1,
    frame: &ZwlrScreencopyFrameV1,
    queue: &mut wayland_client::EventQueue<WlrState>,
    qh: &QueueHandle<WlrState>,
    state: &mut WlrState,
    allocator_slot: &mut AllocatorSlot,
    deadline: Instant,
) -> Result<CapturedFrame, String> {
    if state.dmabuf_offers.is_empty() {
        return Err("wlr screencopy offered no linux_dmabuf formats".into());
    }
    let width = state.dmabuf_offers[0].width;
    let height = state.dmabuf_offers[0].height;
    if width == 0 || height == 0 {
        return Err("wlr linux_dmabuf offered zero dimensions".into());
    }
    let offers: Vec<DmabufOffer> = state
        .dmabuf_offers
        .iter()
        .filter(|o| o.width == width && o.height == height)
        .map(|o| DmabufOffer {
            format: o.format,
            modifiers: state
                .dmabuf_modifiers
                .get(&o.format)
                .cloned()
                .unwrap_or_default(),
        })
        .collect();
    let want_hdr = monitor.hdr.is_some() && !env_truthy("IRISPICK_FORCE_SDR");
    let allocator = ensure_allocator(allocator_slot, None)?;
    let alloc = allocator.allocate(width, height, &offers, want_hdr)?;

    state.buffer_created = None;
    state.buffer_failed = false;
    let params = dmabuf.create_params(qh, ());
    params.add(
        alloc.as_fd(),
        0,
        alloc.offset as u32,
        alloc.stride as u32,
        (alloc.modifier >> 32) as u32,
        alloc.modifier as u32,
    );
    params.create(
        width as i32,
        height as i32,
        alloc.drm_format,
        DmabufFlags::empty(),
    );

    while state.buffer_created.is_none() && !state.buffer_failed {
        if Instant::now() >= deadline {
            params.destroy();
            return Err("wlr DMA-BUF wl_buffer creation timed out".into());
        }
        queue
            .blocking_dispatch(state)
            .map_err(|err| format!("wlr DMA-BUF buffer dispatch: {err}"))?;
    }
    params.destroy();

    let Some(buffer) = state.buffer_created.take() else {
        return Err("compositor rejected wlr DMA-BUF wl_buffer".into());
    };

    state.ready = false;
    state.failed = false;
    state.y_invert = false;
    frame.copy(&buffer);

    while !state.ready && !state.failed {
        if Instant::now() >= deadline {
            buffer.destroy();
            return Err("wlr DMA-BUF capture timed out".into());
        }
        queue
            .blocking_dispatch(state)
            .map_err(|err| format!("wlr DMA-BUF wait: {err}"))?;
    }
    buffer.destroy();

    if !state.ready {
        return Err("wlr DMA-BUF frame failed".into());
    }
    if state.y_invert {
        return Err("wlr DMA-BUF frame is y-inverted; falling back to wl_shm".into());
    }

    let format = alloc.frame_format;
    let color_state = if format.is_hdr() {
        monitor
            .hdr
            .map(|h| h.color_state())
            .unwrap_or_else(|| format.default_color_state())
    } else {
        ColorState::SDR
    };
    let shared = alloc.into_shared_texture();
    Ok(CapturedFrame {
        width,
        height,
        stride: width as usize * format.bytes_per_pixel(),
        format,
        bytes: Arc::from([]),
        shared: Some(shared),
        monitor: monitor.clone(),
        color_state,
    })
}

fn capture_wlr_screencopy(
    monitor: &MonitorInfo,
    shared: bool,
    wl_conn: &mut Option<Connection>,
    allocator_slot: &mut AllocatorSlot,
) -> Result<CapturedFrame, CaptureError> {
    let conn = ensure_conn(wl_conn)?;
    let (globals, mut queue) = registry_queue_init::<WlrState>(&conn)
        .map_err(|err| CaptureError::Backend(format!("wlr registry: {err}")))?;
    let qh = queue.handle();

    let shm: WlShm = globals
        .bind(&qh, 1..=1, ())
        .map_err(|_| CaptureError::Unsupported)?;
    let manager: ZwlrScreencopyManagerV1 = globals
        .bind(&qh, 1..=3, ())
        .map_err(|_| CaptureError::Unsupported)?;
    #[cfg(feature = "wgpu-backend")]
    let dmabuf: Option<ZwpLinuxDmabufV1> = if shared && manager.version() >= 3 {
        globals.bind(&qh, 3..=3, ()).ok()
    } else {
        None
    };

    let mut state = WlrState {
        outputs: Vec::new(),
        offers: Vec::new(),
        #[cfg(feature = "wgpu-backend")]
        dmabuf_offers: Vec::new(),
        #[cfg(feature = "wgpu-backend")]
        dmabuf_modifiers: std::collections::HashMap::new(),
        #[cfg(feature = "wgpu-backend")]
        buffer_created: None,
        #[cfg(feature = "wgpu-backend")]
        buffer_failed: false,
        buffer_done: false,
        y_invert: false,
        ready: false,
        failed: false,
    };

    globals.contents().with_list(|list| {
        for global in list {
            if global.interface == "wl_output" {
                let output: WlOutput =
                    globals
                        .registry()
                        .bind(global.name, global.version.min(4), &qh, global.name);
                state.outputs.push(OutputInfo {
                    global_name: global.name,
                    output,
                    name: None,
                });
            }
        }
    });
    queue
        .roundtrip(&mut state)
        .map_err(|err| CaptureError::Backend(format!("wlr roundtrip outputs: {err}")))?;

    let target_output =
        find_target_output(&state.outputs, monitor).ok_or(CaptureError::NoMonitor)?;
    #[cfg_attr(not(feature = "wgpu-backend"), allow(unused_mut))]
    let mut frame = manager.capture_output(0, &target_output, &qh, ());
    let wait_buffer_done = manager.version() >= 3;

    let deadline = Instant::now() + CAPTURE_TIMEOUT;
    if wait_buffer_done {
        while !state.buffer_done && !state.failed {
            if Instant::now() >= deadline {
                frame.destroy();
                manager.destroy();
                #[cfg(feature = "wgpu-backend")]
                if let Some(dmabuf) = dmabuf {
                    dmabuf.destroy();
                }
                return Err(CaptureError::Timeout);
            }
            queue
                .blocking_dispatch(&mut state)
                .map_err(|err| CaptureError::Backend(format!("wlr buffer_done: {err}")))?;
        }
    } else {
        queue
            .roundtrip(&mut state)
            .map_err(|err| CaptureError::Backend(format!("wlr buffer roundtrip: {err}")))?;
    }

    let result = (|| {
        if state.failed {
            return Err(CaptureError::Backend("wlr screencopy failed".into()));
        }

        #[cfg(feature = "wgpu-backend")]
        if shared && let Some(dmabuf_mgr) = dmabuf.as_ref() {
            match try_wlr_dmabuf_capture(
                monitor,
                dmabuf_mgr,
                &frame,
                &mut queue,
                &qh,
                &mut state,
                allocator_slot,
                deadline,
            ) {
                Ok(captured) => return Ok(captured),
                Err(err) => {
                    log::debug!("wlr DMA-BUF capture skipped ({err}); falling back to wl_shm");
                    // A screencopy frame cannot be reused after a copy attempt.
                    frame.destroy();
                    state.offers.clear();
                    state.buffer_done = false;
                    state.ready = false;
                    state.failed = false;
                    frame = manager.capture_output(0, &target_output, &qh, ());
                    if wait_buffer_done {
                        while !state.buffer_done && !state.failed {
                            if Instant::now() >= deadline {
                                return Err(CaptureError::Timeout);
                            }
                            queue.blocking_dispatch(&mut state).map_err(|e| {
                                CaptureError::Backend(format!("wlr shm retry buffer_done: {e}"))
                            })?;
                        }
                    } else {
                        queue.roundtrip(&mut state).map_err(|e| {
                            CaptureError::Backend(format!("wlr shm retry roundtrip: {e}"))
                        })?;
                    }
                    if state.failed {
                        return Err(CaptureError::Backend("wlr screencopy retry failed".into()));
                    }
                }
            }
        }
        #[cfg(not(feature = "wgpu-backend"))]
        let _ = (shared, allocator_slot);

        let offer = state
            .offers
            .iter()
            .copied()
            .filter_map(|offer| format_priority(offer.format).map(|prio| (prio, offer)))
            .min_by_key(|(prio, _)| *prio)
            .map(|(_, offer)| offer)
            .ok_or_else(|| {
                CaptureError::Backend("wlr screencopy offered no supported shm format".into())
            })?;
        let len = (offer.stride as usize)
            .checked_mul(offer.height as usize)
            .ok_or_else(|| CaptureError::Backend("wlr shm size overflow".into()))?;
        let slot = ShmSlot::new(len)?;
        let pool = shm.create_pool(slot.fd.as_fd(), len as i32, &qh, ());
        let buffer = pool.create_buffer(
            0,
            offer.width as i32,
            offer.height as i32,
            offer.stride as i32,
            offer.format,
            &qh,
            (),
        );
        frame.copy(&buffer);

        while !state.ready && !state.failed {
            if Instant::now() >= deadline {
                buffer.destroy();
                pool.destroy();
                return Err(CaptureError::Timeout);
            }
            queue
                .blocking_dispatch(&mut state)
                .map_err(|err| CaptureError::Backend(format!("wlr capture wait: {err}")))?;
        }
        let converted = if state.ready {
            convert_shm_to_bgra8(
                slot.as_slice(),
                offer.width,
                offer.height,
                offer.stride as usize,
                offer.format,
                state.y_invert,
                Transform::Normal,
            )
            .map(|(w, h, bytes)| bgra_frame(bytes, w, h, monitor))
        } else {
            Err(CaptureError::Backend("wlr screencopy frame failed".into()))
        };
        buffer.destroy();
        pool.destroy();
        converted
    })();

    frame.destroy();
    manager.destroy();
    #[cfg(feature = "wgpu-backend")]
    if let Some(dmabuf) = dmabuf {
        dmabuf.destroy();
    }
    for entry in state.outputs {
        if entry.output.version() >= 3 {
            entry.output.release();
        }
    }
    let _ = conn.flush();
    result
}

// ---------------------------------------------------------------------------
// Tier 2.5: org.kde.KWin.ScreenShot2 (KDE Plasma Wayland)
// ---------------------------------------------------------------------------

fn qimage_to_bgra8(
    raw: &[u8],
    width: u32,
    height: u32,
    stride: usize,
    qformat: u32,
) -> Result<Vec<u8>, String> {
    let row_bytes = (width as usize)
        .checked_mul(4)
        .ok_or_else(|| "KWin screenshot row overflow".to_string())?;
    if stride < row_bytes || raw.len() < stride * height as usize {
        return Err("KWin screenshot buffer truncated".into());
    }
    let is_rgba = matches!(qformat, 17 | 18); // Format_RGBX8888 / Format_RGBA8888
    let is_bgra = matches!(qformat, 4..=6); // Format_RGB32 / ARGB32 / ARGB32_Premultiplied
    if !is_rgba && !is_bgra {
        return Err(format!("unsupported KWin QImage format {qformat}"));
    }
    let mut out = vec![0u8; row_bytes * height as usize];
    for y in 0..height as usize {
        let src_row = &raw[y * stride..y * stride + row_bytes];
        let dst_row = &mut out[y * row_bytes..(y + 1) * row_bytes];
        if is_bgra {
            dst_row.copy_from_slice(src_row);
            for px in dst_row.as_chunks_mut::<4>().0 {
                px[3] = 0xFF;
            }
        } else {
            for (src, dst) in src_row
                .as_chunks::<4>()
                .0
                .iter()
                .zip(dst_row.as_chunks_mut::<4>().0.iter_mut())
            {
                dst[0] = src[2];
                dst[1] = src[1];
                dst[2] = src[0];
                dst[3] = 0xFF;
            }
        }
    }
    Ok(out)
}

fn try_capture_kwin_screenshot2(monitor: &MonitorInfo) -> Result<CapturedFrame, CaptureError> {
    use std::collections::HashMap;
    use std::io::Read;
    use zbus::zvariant::{Fd, OwnedValue, Value};

    let mut fds = [0i32; 2];
    if unsafe { libc::pipe2(fds.as_mut_ptr(), libc::O_CLOEXEC) } != 0 {
        return Err(CaptureError::Backend(format!(
            "pipe2: {}",
            std::io::Error::last_os_error()
        )));
    }
    let read_fd = unsafe { OwnedFd::from_raw_fd(fds[0]) };
    let write_fd = unsafe { OwnedFd::from_raw_fd(fds[1]) };

    let reader = std::thread::spawn(move || {
        let mut file = std::fs::File::from(read_fd);
        let mut buf = Vec::new();
        let _ = file.read_to_end(&mut buf);
        buf
    });

    let meta: HashMap<String, OwnedValue> = futures_lite::future::block_on(async {
        let conn = zbus::Connection::session()
            .await
            .map_err(|e| CaptureError::Backend(format!("kwin dbus connect: {e}")))?;
        let proxy = zbus::Proxy::new(
            &conn,
            "org.kde.KWin",
            "/org/kde/KWin/ScreenShot2",
            "org.kde.KWin.ScreenShot2",
        )
        .await
        .map_err(|e| CaptureError::Backend(format!("kwin screenshot2 proxy: {e}")))?;
        let mut options: HashMap<&str, Value<'_>> = HashMap::new();
        options.insert("include-cursor", Value::Bool(false));
        options.insert("native-resolution", Value::Bool(true));
        let fd_arg = Fd::from(write_fd.as_fd());
        let reply: HashMap<String, OwnedValue> = proxy
            .call(
                "CaptureScreen",
                &(monitor.device_name.as_str(), options, fd_arg),
            )
            .await
            .map_err(|e| CaptureError::Backend(format!("kwin CaptureScreen: {e}")))?;
        drop(write_fd);
        Ok::<_, CaptureError>(reply)
    })?;

    let raw = reader
        .join()
        .map_err(|_| CaptureError::Backend("kwin screenshot reader panicked".into()))?;
    let get_u32 = |key: &str| -> Option<u32> {
        let v = meta.get(key)?;
        v.downcast_ref::<u32>().ok().or_else(|| {
            v.downcast_ref::<i32>()
                .ok()
                .and_then(|n| u32::try_from(n).ok())
        })
    };
    let width =
        get_u32("width").ok_or_else(|| CaptureError::Backend("kwin missing width".into()))?;
    let height =
        get_u32("height").ok_or_else(|| CaptureError::Backend("kwin missing height".into()))?;
    let stride = get_u32("stride").unwrap_or(width * 4) as usize;
    let qformat = get_u32("format").unwrap_or(4);
    let bgra =
        qimage_to_bgra8(&raw, width, height, stride, qformat).map_err(CaptureError::Backend)?;
    Ok(bgra_frame(bgra, width, height, monitor))
}

// ---------------------------------------------------------------------------
// Tier 3: xdg-desktop-portal (ScreenCast/PipeWire or Screenshot)
// ---------------------------------------------------------------------------

fn screencast_token_path() -> Option<PathBuf> {
    iris_core::color::app_data_dir().map(|dir| dir.join("screencast_token"))
}

fn load_screencast_token() -> Option<String> {
    let path = screencast_token_path()?;
    let token = std::fs::read_to_string(path).ok()?;
    let token = token.trim();
    (!token.is_empty()).then(|| token.to_owned())
}

fn save_screencast_token(token: &str) {
    if let Some(path) = screencast_token_path() {
        if let Some(parent) = path.parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        let _ = std::fs::write(path, token);
    }
}

fn clear_screencast_token() {
    if let Some(path) = screencast_token_path() {
        let _ = std::fs::remove_file(path);
    }
}

fn has_gst_launch() -> bool {
    Command::new("gst-launch-1.0")
        .arg("--version")
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .is_ok_and(|status| status.success())
}

fn capture_portal(monitor: &MonitorInfo) -> Result<CapturedFrame, CaptureError> {
    if has_gst_launch() {
        match futures_lite::future::block_on(capture_portal_screencast(monitor)) {
            Ok(frame) => return Ok(frame),
            Err(err) => {
                log::debug!(
                    "ScreenCast portal capture unavailable ({err}); falling back to Screenshot portal"
                );
            }
        }
    }
    futures_lite::future::block_on(capture_portal_screenshot(monitor))
}

async fn capture_portal_screencast(monitor: &MonitorInfo) -> Result<CapturedFrame, CaptureError> {
    use ashpd::desktop::PersistMode;
    use ashpd::desktop::screencast::{CursorMode, Screencast, SourceType};

    let proxy = Screencast::new()
        .await
        .map_err(|err| CaptureError::Backend(format!("screencast proxy: {err}")))?;
    let session = proxy
        .create_session()
        .await
        .map_err(|err| CaptureError::Backend(format!("screencast session: {err}")))?;
    let saved_token = load_screencast_token();
    if let Err(err) = proxy
        .select_sources(
            &session,
            CursorMode::Hidden,
            SourceType::Monitor.into(),
            false,
            saved_token.as_deref(),
            PersistMode::ExplicitlyRevoked,
        )
        .await
    {
        if saved_token.is_some() {
            clear_screencast_token();
        }
        return Err(CaptureError::Backend(format!("screencast select: {err}")));
    }
    let response = proxy
        .start(&session, None)
        .await
        .map_err(|err| CaptureError::Backend(format!("screencast start: {err}")))?
        .response()
        .map_err(|err| {
            if saved_token.is_some() {
                clear_screencast_token();
            }
            CaptureError::Backend(format!("screencast response: {err}"))
        })?;
    if let Some(token) = response.restore_token() {
        save_screencast_token(token);
    }
    let stream = response
        .streams()
        .first()
        .ok_or_else(|| CaptureError::Backend("screencast returned no streams".into()))?;
    let node_id = stream.pipe_wire_node_id();
    let pw_fd = proxy
        .open_pipe_wire_remote(&session)
        .await
        .map_err(|err| CaptureError::Backend(format!("open_pipe_wire_remote: {err}")))?;

    use std::os::fd::AsRawFd;
    let dup_fd = unsafe { libc::dup(pw_fd.as_raw_fd()) };
    if dup_fd < 0 {
        return Err(CaptureError::Backend("dup pipewire fd failed".into()));
    }
    let dup_owned = unsafe { OwnedFd::from_raw_fd(dup_fd) };
    let flags = unsafe { libc::fcntl(dup_fd, libc::F_GETFD) };
    if flags >= 0 {
        unsafe { libc::fcntl(dup_fd, libc::F_SETFD, flags & !libc::FD_CLOEXEC) };
    }

    let output = Command::new("gst-launch-1.0")
        .args([
            "-q",
            "pipewiresrc",
            &format!("fd={dup_fd}"),
            &format!("path={node_id}"),
            "num-buffers=1",
            "!",
            "videoconvert",
            "!",
            "pngenc",
            "snapshot=true",
            "!",
            "fdsink",
            "fd=1",
        ])
        .output()
        .map_err(|err| CaptureError::Backend(format!("gst-launch-1.0: {err}")))?;
    drop(dup_owned);
    let _ = session.close().await;

    if !output.status.success() || output.stdout.is_empty() {
        return Err(CaptureError::Backend(
            "gst-launch-1.0 produced no PNG frame".into(),
        ));
    }
    let image = decode_image_bytes(&output.stdout).map_err(CaptureError::Backend)?;
    Ok(rgba_to_bgra_frame(
        &image.rgba,
        image.width,
        image.height,
        monitor,
    ))
}

async fn capture_portal_screenshot(monitor: &MonitorInfo) -> Result<CapturedFrame, CaptureError> {
    use ashpd::desktop::screenshot::Screenshot;

    let response = Screenshot::request()
        .interactive(false)
        .modal(false)
        .send()
        .await
        .map_err(|err| CaptureError::Backend(format!("screenshot portal send: {err}")))?
        .response()
        .map_err(|err| CaptureError::Backend(format!("screenshot portal response: {err}")))?;
    let path = response
        .uri()
        .to_file_path()
        .map_err(|_| CaptureError::Backend("screenshot portal returned non-file URI".into()))?;
    let bytes = std::fs::read(&path)
        .map_err(|err| CaptureError::Backend(format!("read portal screenshot: {err}")))?;
    let _ = std::fs::remove_file(&path);
    let image = decode_image_bytes(&bytes).map_err(CaptureError::Backend)?;

    let bounds = monitor.bounds_phys;
    let crop_x = bounds.x.max(0) as u32;
    let crop_y = bounds.y.max(0) as u32;
    let crop_w = bounds.width_u32();
    let crop_h = bounds.height_u32();
    if image.width > crop_w
        && image.height >= crop_h
        && crop_x + crop_w <= image.width
        && crop_y + crop_h <= image.height
    {
        let mut cropped = vec![0u8; crop_w as usize * crop_h as usize * 4];
        for row in 0..crop_h as usize {
            let src_start = ((crop_y as usize + row) * image.width as usize + crop_x as usize) * 4;
            let dst_start = row * crop_w as usize * 4;
            let len = crop_w as usize * 4;
            cropped[dst_start..dst_start + len]
                .copy_from_slice(&image.rgba[src_start..src_start + len]);
        }
        return Ok(rgba_to_bgra_frame(&cropped, crop_w, crop_h, monitor));
    }
    Ok(rgba_to_bgra_frame(
        &image.rgba,
        image.width,
        image.height,
        monitor,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn converts_8bit_formats_with_padded_stride_and_y_invert() {
        // 2x2 image, stride 12 (4 bytes padding per row).
        // Row 0: pixel(0,0)=(B=1,G=2,R=3,A=0), pixel(1,0)=(4,5,6,0)
        // Row 1: pixel(0,1)=(7,8,9,0),         pixel(1,1)=(10,11,12,0)
        let src = vec![
            1, 2, 3, 0, 4, 5, 6, 0, 0xAA, 0xBB, 0xCC, 0xDD, // row 0 + pad
            7, 8, 9, 0, 10, 11, 12, 0, 0xEE, 0xFF, 0x11, 0x22, // row 1 + pad
        ];

        let (w, h, out) = convert_shm_to_bgra8(
            &src,
            2,
            2,
            12,
            wl_shm::Format::Xrgb8888,
            false,
            Transform::Normal,
        )
        .unwrap();
        assert_eq!((w, h), (2, 2));
        assert_eq!(&out[0..4], &[1, 2, 3, 0xFF]);
        assert_eq!(&out[12..16], &[10, 11, 12, 0xFF]);

        let (_, _, flipped) = convert_shm_to_bgra8(
            &src,
            2,
            2,
            12,
            wl_shm::Format::Xbgr8888,
            true,
            Transform::Normal,
        )
        .unwrap();
        // Top-left after Y invert is source row 1 col 0, R/B swapped.
        assert_eq!(&flipped[0..4], &[9, 8, 7, 0xFF]);
        // Bottom-right is source row 0 col 1, R/B swapped.
        assert_eq!(&flipped[12..16], &[6, 5, 4, 0xFF]);
    }

    #[test]
    fn converts_10bit_formats_and_90deg_rotation() {
        // Xrgb2101010: R=1023, G=512, B=0 -> [0, 128, 255, 255]
        let px_xrgb: u32 = (1023 << 20) | (512 << 10);
        // Xbgr2101010: B=1023, G=0, R=255 -> [255, 0, 64, 255]
        let px_xbgr: u32 = (1023 << 20) | 255;

        let (_, _, out_r) = convert_shm_to_bgra8(
            &px_xrgb.to_le_bytes(),
            1,
            1,
            4,
            wl_shm::Format::Xrgb2101010,
            false,
            Transform::Normal,
        )
        .unwrap();
        assert_eq!(out_r, vec![0, 128, 255, 255]);

        let (_, _, out_b) = convert_shm_to_bgra8(
            &px_xbgr.to_le_bytes(),
            1,
            1,
            4,
            wl_shm::Format::Xbgr2101010,
            false,
            Transform::Normal,
        )
        .unwrap();
        assert_eq!(out_b, vec![255, 0, 64, 255]);

        // 2x1 buffer rotated 90 degrees -> 1x2 upright output.
        let src = vec![10, 20, 30, 0, 40, 50, 60, 0];
        let (w, h, rot) = convert_shm_to_bgra8(
            &src,
            2,
            1,
            8,
            wl_shm::Format::Argb8888,
            false,
            Transform::_90,
        )
        .unwrap();
        assert_eq!((w, h), (1, 2));
        assert_eq!(&rot[0..4], &[40, 50, 60, 255]);
        assert_eq!(&rot[4..8], &[10, 20, 30, 255]);
    }
}
