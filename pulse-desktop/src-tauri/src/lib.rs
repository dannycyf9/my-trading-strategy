use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fs;
use std::path::PathBuf;
use std::sync::Mutex;
use tauri::{
    AppHandle, LogicalPosition, LogicalSize, Manager, WebviewUrl, WebviewWindowBuilder, WindowEvent,
};

const ALLOWED_PANELS: &[&str] = &["chart", "flow", "ignition", "forecast", "volatility"];
const BOUNDS_FILE: &str = "window_bounds.json";

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct WindowBounds {
    pub x: f64,
    pub y: f64,
    pub width: f64,
    pub height: f64,
}

#[derive(Default)]
struct BoundsState {
    path: Option<PathBuf>,
    map: HashMap<String, WindowBounds>,
}

pub fn validate_panel(panel: &str) -> Result<String, String> {
    let trimmed = panel.trim();
    if ALLOWED_PANELS.contains(&trimmed) {
        Ok(trimmed.to_string())
    } else {
        Err(format!("unsupported popout panel: {}", trimmed))
    }
}

pub fn validate_ticker(ticker: &str) -> Result<String, String> {
    let up = ticker.trim().to_ascii_uppercase();
    if !up.is_empty() && up.len() <= 6 && up.bytes().all(|b| b.is_ascii_uppercase()) {
        Ok(up)
    } else {
        Err(format!("invalid ticker: {}", ticker))
    }
}

pub fn validate_loopback_base(raw: &str) -> Option<String> {
    let trimmed = raw.trim().trim_end_matches('/');
    let rest = trimmed
        .strip_prefix("http://127.0.0.1:")
        .or_else(|| trimmed.strip_prefix("http://localhost:"))?;
    if !rest.is_empty() && rest.len() <= 5 && rest.bytes().all(|b| b.is_ascii_digit()) {
        Some(trimmed.to_string())
    } else {
        None
    }
}

fn encode_query_value(val: &str) -> String {
    let mut out = String::with_capacity(val.len());
    for b in val.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b':') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{:02X}", b));
        }
    }
    out
}

pub fn build_popout_url(
    panel: &str,
    ticker: &str,
    date: Option<&str>,
    as_of: Option<&str>,
    api_base: Option<&str>,
) -> Result<String, String> {
    let p = validate_panel(panel)?;
    let tk = validate_ticker(ticker)?;
    let mut qs = vec![
        format!("popout={}", encode_query_value(&p)),
        format!("ticker={}", encode_query_value(&tk)),
    ];
    if let Some(d) = date {
        let dt = d.trim();
        if dt.len() == 10
            && dt.as_bytes()[4] == b'-'
            && dt.as_bytes()[7] == b'-'
            && dt
                .bytes()
                .enumerate()
                .all(|(i, b)| i == 4 || i == 7 || b.is_ascii_digit())
        {
            qs.push(format!("date={}", encode_query_value(dt)));
        }
    }
    if let Some(a) = as_of {
        let trimmed = a.trim();
        if !trimmed.is_empty() {
            qs.push(format!("as_of={}", encode_query_value(trimmed)));
        }
    }
    if let Some(raw_api) = api_base {
        if let Some(valid) = validate_loopback_base(raw_api) {
            qs.push(format!("api={}", encode_query_value(&valid)));
        }
    }
    Ok(format!("index.html?{}", qs.join("&")))
}

fn load_bounds(path: &PathBuf) -> HashMap<String, WindowBounds> {
    fs::read_to_string(path)
        .ok()
        .and_then(|s| serde_json::from_str(&s).ok())
        .unwrap_or_default()
}

fn save_bounds(path: &PathBuf, map: &HashMap<String, WindowBounds>) {
    if let Some(parent) = path.parent() {
        let _ = fs::create_dir_all(parent);
    }
    if let Ok(json) = serde_json::to_string_pretty(map) {
        let _ = fs::write(path, json);
    }
}

fn persist_window_geometry(app: &AppHandle, label: &str) {
    let Some(win) = app.get_webview_window(label) else {
        return;
    };
    let Ok(scale) = win.scale_factor() else {
        return;
    };
    let (Ok(pos), Ok(size)) = (win.outer_position(), win.inner_size()) else {
        return;
    };
    let bounds = WindowBounds {
        x: (pos.x as f64) / scale,
        y: (pos.y as f64) / scale,
        width: ((size.width as f64) / scale).max(360.0),
        height: ((size.height as f64) / scale).max(320.0),
    };
    let state = app.state::<Mutex<BoundsState>>();
    if let Ok(mut guard) = state.lock() {
        guard.map.insert(label.to_string(), bounds);
        if let Some(path) = &guard.path {
            save_bounds(path, &guard.map);
        }
    };
}

#[tauri::command]
fn open_popout_window(
    app: AppHandle,
    panel: String,
    title: String,
    ticker: String,
    date: Option<String>,
    as_of: Option<String>,
    api_base: Option<String>,
) -> Result<String, String> {
    let valid_panel = validate_panel(&panel)?;
    let label = format!("popout_{}", valid_panel);
    if let Some(existing) = app.get_webview_window(&label) {
        let _ = existing.set_focus();
        return Ok(label);
    }
    let rel_url = build_popout_url(
        &valid_panel,
        &ticker,
        date.as_deref(),
        as_of.as_deref(),
        api_base.as_deref(),
    )?;
    let saved = {
        let state = app.state::<Mutex<BoundsState>>();
        state
            .lock()
            .ok()
            .and_then(|g| g.map.get(&label).cloned())
    };
    let (w, h) = match saved.as_ref() {
        Some(b) => (b.width.max(420.0), b.height.max(420.0)),
        None => match valid_panel.as_str() {
            "chart" => (1080.0, 720.0),
            _ => (540.0, 780.0),
        },
    };
    let safe_title = if title.trim().is_empty() {
        format!("Pulse Desktop · {}", valid_panel)
    } else {
        title.trim().chars().take(64).collect()
    };
    let mut builder = WebviewWindowBuilder::new(&app, &label, WebviewUrl::App(rel_url.into()))
        .title(safe_title)
        .inner_size(w, h)
        .min_inner_size(360.0, 320.0)
        .resizable(true);
    if let Some(b) = saved {
        builder = builder.position(b.x, b.y);
    }
    let win = builder.build().map_err(|e| e.to_string())?;
    let app_clone = app.clone();
    let label_clone = label.clone();
    win.on_window_event(move |ev| {
        if matches!(
            ev,
            WindowEvent::Moved(_) | WindowEvent::Resized(_) | WindowEvent::CloseRequested { .. }
        ) {
            persist_window_geometry(&app_clone, &label_clone);
        }
    });
    Ok(label)
}

#[tauri::command]
fn list_popout_windows(app: AppHandle) -> Vec<String> {
    app.webview_windows()
        .keys()
        .filter(|k| k.starts_with("popout_"))
        .cloned()
        .collect()
}

#[tauri::command]
fn close_popout_window(app: AppHandle, panel: String) -> Result<bool, String> {
    let label = format!("popout_{}", validate_panel(&panel)?);
    if let Some(win) = app.get_webview_window(&label) {
        persist_window_geometry(&app, &label);
        win.close().map_err(|e| e.to_string())?;
        Ok(true)
    } else {
        Ok(false)
    }
}

#[cfg_attr(mobile, tauri::mobile_entry_point)]
pub fn run() {
    tauri::Builder::default()
        .manage(Mutex::new(BoundsState::default()))
        .setup(|app| {
            let bounds_path = app.path().app_config_dir().ok().map(|d| d.join(BOUNDS_FILE));
            let initial_map = bounds_path
                .as_ref()
                .map(load_bounds)
                .unwrap_or_default();
            if let Some(main_bounds) = initial_map.get("main").cloned() {
                if let Some(main_win) = app.get_webview_window("main") {
                    let _ = main_win.set_size(LogicalSize::new(
                        main_bounds.width.max(1024.0),
                        main_bounds.height.max(680.0),
                    ));
                    let _ = main_win.set_position(LogicalPosition::new(main_bounds.x, main_bounds.y));
                }
            }
            {
                let state = app.state::<Mutex<BoundsState>>();
                if let Ok(mut guard) = state.lock() {
                    guard.path = bounds_path;
                    guard.map = initial_map;
                };
            }
            if let Some(main_win) = app.get_webview_window("main") {
                let handle = app.handle().clone();
                main_win.on_window_event(move |ev| {
                    if matches!(
                        ev,
                        WindowEvent::Moved(_)
                            | WindowEvent::Resized(_)
                            | WindowEvent::CloseRequested { .. }
                    ) {
                        persist_window_geometry(&handle, "main");
                    }
                });
            }
            Ok(())
        })
        .invoke_handler(tauri::generate_handler![
            open_popout_window,
            list_popout_windows,
            close_popout_window
        ])
        .run(tauri::generate_context!())
        .expect("error while running Pulse Desktop");
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn panel_whitelist_allows_only_known_kinds() {
        for ok in ALLOWED_PANELS {
            assert_eq!(validate_panel(ok).unwrap(), *ok);
        }
        assert!(validate_panel("shell").is_err());
        assert!(validate_panel("../secret").is_err());
        assert!(validate_panel("").is_err());
    }

    #[test]
    fn ticker_validation_matches_contract() {
        assert_eq!(validate_ticker("spx").unwrap(), "SPX");
        assert_eq!(validate_ticker("NVDA").unwrap(), "NVDA");
        assert!(validate_ticker("SPX;rm").is_err());
        assert!(validate_ticker("TOOLONGX").is_err());
        assert!(validate_ticker("").is_err());
    }

    #[test]
    fn popout_url_rejects_non_loopback_api_base() {
        let safe = build_popout_url(
            "forecast",
            "SPX",
            Some("2026-12-15"),
            Some("2026-12-15T15:05:10Z"),
            Some("http://127.0.0.1:8765"),
        )
        .unwrap();
        assert!(safe.starts_with("index.html?popout=forecast&ticker=SPX&date=2026-12-15"));
        assert!(safe.contains("api=http:%2F%2F127.0.0.1:8765"));

        let blocked = build_popout_url(
            "flow",
            "SPY",
            Some("2026-12-15"),
            None,
            Some("https://evil.example"),
        )
        .unwrap();
        assert!(!blocked.contains("api="));
        assert!(!blocked.contains("evil"));
    }

    #[test]
    fn bounds_round_trip_json() {
        let mut m = HashMap::new();
        m.insert(
            "main".to_string(),
            WindowBounds {
                x: 40.0,
                y: 80.0,
                width: 1480.0,
                height: 900.0,
            },
        );
        let raw = serde_json::to_string(&m).unwrap();
        let parsed: HashMap<String, WindowBounds> = serde_json::from_str(&raw).unwrap();
        assert_eq!(parsed, m);
    }

    #[test]
    fn tauri_conf_enforces_strict_loopback_csp() {
        let raw = include_str!("../tauri.conf.json");
        let v: serde_json::Value = serde_json::from_str(raw).unwrap();
        let csp = v["app"]["security"]["csp"].as_str().expect("csp required");
        assert!(csp.contains("default-src 'self'"));
        assert!(csp.contains("connect-src 'self' http://127.0.0.1:* http://localhost:*"));
        assert!(!csp.contains("unpkg"));
        assert!(!csp.contains("jsdelivr"));
        assert!(!csp.contains("cdnjs"));
        assert!(!csp.contains("https://*"));
        assert_eq!(v["app"]["withGlobalTauri"], serde_json::Value::Bool(false));
    }
}
