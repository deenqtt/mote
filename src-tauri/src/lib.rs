mod commands;
mod state;

use state::AppState;
use tauri::Manager;
use tracing_subscriber::EnvFilter;

#[cfg_attr(mobile, tauri::mobile_entry_point)]
pub fn run() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| EnvFilter::new("info,rumqttc=warn")),
        )
        .try_init();

    let (app_state, event_rx) =
        AppState::new().expect("failed to initialize Mote application state");
    let bg_state = app_state.clone();

    tauri::Builder::default()
        .plugin(tauri_plugin_dialog::init())
        .manage(app_state)
        .setup(move |_app| {
            tauri::async_runtime::spawn(state::run_event_and_frame_loop(bg_state, event_rx));
            Ok(())
        })
        .invoke_handler(tauri::generate_handler![
            commands::list_brokers,
            commands::save_broker,
            commands::delete_broker,
            commands::connect_broker,
            commands::disconnect_broker,
            commands::subscribe_topic,
            commands::unsubscribe_topic,
            commands::publish_message,
            commands::clear_retained,
            commands::set_paused,
            commands::select_topic,
            commands::list_presets,
            commands::save_preset,
            commands::delete_preset,
            commands::import_mqttx_json,
            commands::get_settings,
            commands::save_settings,
            commands::subscribe_frames,
            commands::set_filter,
            commands::query_history,
            commands::export_history_jsonl,
        ])
        .build(tauri::generate_context!())
        .expect("error while building Mote")
        .run(|app_handle, event| {
            if let tauri::RunEvent::Exit = event {
                // Flush MQTT DISCONNECTs and join SQLite writers before the process exits.
                app_handle.state::<AppState>().shutdown_blocking();
            }
        });
}
