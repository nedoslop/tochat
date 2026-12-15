#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

mod audio;
mod commands;
mod crypto;
mod db;
mod file_transfer;
mod p2p;
mod protocol;
mod sound;
mod state;
mod stream_file;
mod tls;
mod util;
mod ws;

use mimalloc::MiMalloc;
use std::sync::Arc;
use tauri::Manager;

use crate::state::{read_theme, AppState};

#[global_allocator]
static ALLOCATOR: MiMalloc = MiMalloc;

#[cfg_attr(mobile, tauri::mobile_entry_point)]
pub fn run() {
    tauri::Builder::default()
        .plugin(tauri_plugin_notification::init())
        .plugin(tauri_plugin_dialog::init())
        .setup(|app| {
            let dir = app.path().app_local_data_dir()?;
            std::fs::create_dir_all(&dir)?;
            let theme = read_theme(&dir);
            commands::apply_window_theme(app.handle(), &theme);
            let state = AppState::new(app.handle().clone(), dir);
            let state = Arc::new(state);
            let weak = Arc::downgrade(&state);
            tauri::async_runtime::spawn(async move {
                loop {
                    tokio::time::sleep(std::time::Duration::from_secs(30)).await;
                    let Some(state) = weak.upgrade() else { return };
                    state.files.expire().await;
                }
            });
            app.manage(state);
            Ok(())
        })
        .invoke_handler(tauri::generate_handler![
            commands::register,
            commands::connect,
            commands::disconnect,
            commands::request_reconnect,
            commands::direct_chat_peers,
            commands::is_window_focused,
            commands::check_notifications_enabled,
            commands::send_p2p_signal,
            commands::check_lan_connection,
            commands::set_auto_lan_peer,
            commands::send_direct_test_text,
            commands::send_message,
            commands::retry_text_message,
            commands::send_media,
            commands::cancel_file_transfer,
            commands::edit_message,
            commands::delete_message,
            commands::pull_history,
            commands::mark_read,
            commands::get_unread_counts,
            commands::list_pending,
            commands::delete_account,
            commands::get_messages,
            commands::has_messages_before,
            commands::update_badge,
            commands::wipe_local_data,
            commands::set_encryption,
            commands::get_encryption,
            commands::get_theme,
            commands::set_theme,
            commands::is_release,
            commands::set_status,
            commands::clear_chat,
            commands::leave_chat,
            commands::block_user,
            commands::unblock_user,
            commands::list_blocked,
            commands::generate_psk,
            commands::generate_psk_qr_svg,
            commands::scan_psk_qr_image,
            commands::set_profile,
            commands::resolve_user,
            commands::get_peer,
            commands::list_local_peers,
            commands::save_data_url,
            file_transfer::begin_file_upload,
            file_transfer::append_file_upload,
            file_transfer::discard_file_upload,
            file_transfer::finish_file_upload,
            file_transfer::save_streamed_file,
            commands::audio_play,
            commands::audio_probe,
            commands::audio_pause,
            commands::audio_resume,
            commands::audio_seek,
            commands::audio_set_volume,
            commands::audio_stop,
            commands::audio_stop_all,
        ])
        .run(tauri::generate_context!())
        .expect("error while running tauri application");
}
