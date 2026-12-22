#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

/// Apply Linux Wayland + NVIDIA WebKitGTK DMABUF workaround before GTK/WebKit initializes.
/// Prevents blank/flickering WebView windows on Ubuntu Wayland with proprietary NVIDIA drivers.
#[cfg(target_os = "linux")]
fn apply_linux_webkit_workarounds() {
    let on_wayland = std::env::var_os("WAYLAND_DISPLAY").is_some()
        || std::env::var("XDG_SESSION_TYPE")
            .map(|v| v.eq_ignore_ascii_case("wayland"))
            .unwrap_or(false);
    let has_nvidia = std::path::Path::new("/proc/driver/nvidia/version").exists();
    let user_overrode = std::env::var_os("WEBKIT_DISABLE_DMABUF_RENDERER").is_some();

    if on_wayland && has_nvidia && !user_overrode {
        std::env::set_var("WEBKIT_DISABLE_DMABUF_RENDERER", "1");
    }
}

fn main() {
    #[cfg(target_os = "linux")]
    apply_linux_webkit_workarounds();

    mote_tauri_lib::run();
}
