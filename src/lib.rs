mod client;
mod models;
mod storage;

use std::cell::RefCell;
use std::rc::Rc;
use std::sync::{Arc, Mutex};

use android_logger::Config;
use log::LevelFilter;
use slint::{ComponentHandle, Model, ModelRc, SharedString, VecModel};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::client::StreamEvent;
use crate::models::{ChatMessage, EndpointConfig};
use crate::storage::Storage;

slint::include_modules!();

#[derive(Default)]
struct SharedState {
    config: EndpointConfig,
    history: Vec<ChatMessage>,
    active_cancel: Option<CancellationToken>,
}

fn to_chat_item(msg: &ChatMessage) -> ChatItem {
    ChatItem {
        role: SharedString::from(msg.role.as_str()),
        content: SharedString::from(msg.content.as_str()),
    }
}

fn apply_config_to_ui(ui: &MainWindow, cfg: &EndpointConfig) {
    ui.set_base_url_input(SharedString::from(cfg.base_url.as_str()));
    ui.set_api_key_input(SharedString::from(cfg.api_key.as_str()));
    ui.set_model_id_input(SharedString::from(cfg.model_id.as_str()));
    ui.set_system_prompt_input(SharedString::from(cfg.system_prompt.as_str()));
    ui.set_temperature_input(SharedString::from(format!("{:.2}", cfg.temperature)));
    let label = if cfg.model_id.trim().is_empty() {
        "No model selected"
    } else {
        cfg.model_id.trim()
    };
    ui.set_active_model_label(SharedString::from(label));
}

#[no_mangle]
pub fn android_main(app: slint::android::AndroidApp) {
    android_logger::init_once(
        Config::default()
            .with_max_level(LevelFilter::Info)
            .with_tag("rust_ai_chat"),
    );

    let data_dir = app.internal_data_path();
    let storage = Arc::new(Storage::new(data_dir));

    if let Err(err) = slint::android::init(app) {
        log::error!("Failed to initialize Slint Android backend: {err}");
        return;
    }

    let runtime = Arc::new(
        tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .expect("Failed to start Tokio runtime"),
    );

    let http_client = match client::build_http_client() {
        Ok(c) => c,
        Err(err) => {
            log::error!("{err}");
            return;
        }
    };

    let initial_config = storage.load_config();
    let initial_history = storage.load_history();

    let state = Rc::new(RefCell::new(SharedState {
        config: initial_config.clone(),
        history: initial_history.clone(),
        active_cancel: None,
    }));

    let chat_model = Rc::new(VecModel::from(
        initial_history.iter().map(to_chat_item).collect::<Vec<_>>(),
    ));
    let available_models = Rc::new(VecModel::<SharedString>::default());

    let ui = MainWindow::new().expect("Failed to create MainWindow");
    ui.set_messages(ModelRc::from(chat_model.clone()));
    ui.set_available_models(ModelRc::from(available_models.clone()));
    apply_config_to_ui(&ui, &initial_config);

    // Send message callback
    {
        let ui_weak = ui.as_weak();
        let state = state.clone();
        let chat_model = chat_model.clone();
        let runtime = runtime.clone();
        let http_client = http_client.clone();

        ui.on_send_clicked(move |raw_text| {
            let Some(ui) = ui_weak.upgrade() else {
                return;
            };
            let text = raw_text.trim().to_string();
            if text.is_empty() || ui.get_is_streaming() {
                return;
            }

            ui.set_draft_text(SharedString::default());
            ui.set_error_banner(SharedString::default());
            ui.set_is_streaming(true);

            let user_msg = ChatMessage {
                role: "user".to_string(),
                content: text,
            };
            let assistant_msg = ChatMessage {
                role: "assistant".to_string(),
                content: String::new(),
            };

            let (config, history_snapshot, cancel_token) = {
                let mut s = state.borrow_mut();
                s.history.push(user_msg.clone());
                let history_snapshot = s.history.clone();
                s.history.push(assistant_msg.clone());
                let cancel = CancellationToken::new();
                s.active_cancel = Some(cancel.clone());
                (s.config.clone(), history_snapshot, cancel)
            };

            chat_model.push(to_chat_item(&user_msg));
            chat_model.push(to_chat_item(&assistant_msg));

            let (tx, mut rx) = mpsc::unbounded_channel::<StreamEvent>();
            let client_clone = http_client.clone();
            let cancel_for_stream = cancel_token.clone();

            runtime.spawn(async move {
                client::stream_chat(client_clone, config, history_snapshot, tx, cancel_for_stream)
                    .await;
            });

            // Forward streamed tokens back to the Slint UI thread.
            // Rc handles stay exclusively on the UI thread; only Send data crosses threads.
            let acc_buffer = Arc::new(Mutex::new(String::new()));
            let ui_handle = ui_weak.clone();

            runtime.spawn(async move {
                while let Some(event) = rx.recv().await {
                    match event {
                        StreamEvent::Token(tok) => {
                            let full = {
                                let mut buf = acc_buffer.lock().unwrap();
                                buf.push_str(&tok);
                                buf.clone()
                            };
                            let ui_tok = ui_handle.clone();
                            let _ = slint::invoke_from_event_loop(move || {
                                if let Some(ui) = ui_tok.upgrade() {
                                    ui.invoke_internal_update_last_assistant(
                                        SharedString::from(full.as_str()),
                                    );
                                }
                            });
                        }
                        StreamEvent::Done => {
                            let ui_done = ui_handle.clone();
                            let _ = slint::invoke_from_event_loop(move || {
                                if let Some(ui) = ui_done.upgrade() {
                                    ui.invoke_internal_stream_finished(SharedString::default());
                                }
                            });
                            break;
                        }
                        StreamEvent::Cancelled => {
                            let ui_cancel = ui_handle.clone();
                            let _ = slint::invoke_from_event_loop(move || {
                                if let Some(ui) = ui_cancel.upgrade() {
                                    ui.invoke_internal_stream_finished(SharedString::from(
                                        "Generation stopped.",
                                    ));
                                }
                            });
                            break;
                        }
                        StreamEvent::Error(err_msg) => {
                            let ui_err = ui_handle.clone();
                            let _ = slint::invoke_from_event_loop(move || {
                                if let Some(ui) = ui_err.upgrade() {
                                    ui.invoke_internal_stream_finished(SharedString::from(
                                        err_msg.as_str(),
                                    ));
                                }
                            });
                            break;
                        }
                    }
                }
            });
        });
    }

    // Internal UI-thread callbacks invoked from the Tokio forwarder
    {
        let state = state.clone();
        let chat_model = chat_model.clone();
        ui.on_internal_update_last_assistant(move |full_text| {
            let text_str = full_text.to_string();
            if let Some(last) = state.borrow_mut().history.last_mut() {
                if last.role == "assistant" {
                    last.content = text_str;
                }
            }
            let count = chat_model.row_count();
            if count > 0 {
                chat_model.set_row_data(
                    count - 1,
                    ChatItem {
                        role: SharedString::from("assistant"),
                        content: full_text,
                    },
                );
            }
        });
    }

    {
        let ui_weak = ui.as_weak();
        let state = state.clone();
        let storage = storage.clone();
        let chat_model = chat_model.clone();
        ui.on_internal_stream_finished(move |banner| {
            let Some(ui) = ui_weak.upgrade() else {
                return;
            };
            ui.set_is_streaming(false);
            if !banner.is_empty() {
                ui.set_error_banner(banner);
            }

            let history_to_save = {
                let mut s = state.borrow_mut();
                s.active_cancel = None;
                // Drop empty trailing assistant placeholder if the request failed before any token arrived.
                if let Some(last) = s.history.last() {
                    if last.role == "assistant" && last.content.is_empty() {
                        s.history.pop();
                        let count = chat_model.row_count();
                        if count > 0 {
                            chat_model.remove(count - 1);
                        }
                    }
                }
                s.history.clone()
            };

            if let Err(err) = storage.save_history(&history_to_save) {
                log::warn!("Failed to save history: {err}");
            }
        });
    }

    // Stop streaming callback
    {
        let state = state.clone();
        ui.on_stop_clicked(move || {
            if let Some(token) = state.borrow().active_cancel.as_ref() {
                token.cancel();
            }
        });
    }

    // New chat callback
    {
        let ui_weak = ui.as_weak();
        let state = state.clone();
        let chat_model = chat_model.clone();
        let storage = storage.clone();
        ui.on_new_chat_clicked(move || {
            {
                let mut s = state.borrow_mut();
                if let Some(token) = s.active_cancel.take() {
                    token.cancel();
                }
                s.history.clear();
            }
            chat_model.set_vec(Vec::new());
            if let Some(ui) = ui_weak.upgrade() {
                ui.set_is_streaming(false);
                ui.set_error_banner(SharedString::default());
            }
            let _ = storage.save_history(&[]);
        });
    }

    // Save settings callback
    {
        let ui_weak = ui.as_weak();
        let state = state.clone();
        let storage = storage.clone();
        ui.on_save_settings_clicked(move |base_url, api_key, model_id, sys_prompt, temp_str| {
            let temperature = temp_str
                .trim()
                .parse::<f32>()
                .unwrap_or(0.7)
                .clamp(0.0, 2.0);
            let new_cfg = EndpointConfig {
                base_url: base_url.trim().to_string(),
                api_key: api_key.trim().to_string(),
                model_id: model_id.trim().to_string(),
                system_prompt: sys_prompt.trim().to_string(),
                temperature,
            };
            state.borrow_mut().config = new_cfg.clone();

            if let Some(ui) = ui_weak.upgrade() {
                apply_config_to_ui(&ui, &new_cfg);
                ui.set_show_settings(false);
                match storage.save_config(&new_cfg) {
                    Ok(()) => ui.set_error_banner(SharedString::default()),
                    Err(err) => ui.set_error_banner(SharedString::from(err.as_str())),
                }
            }
        });
    }

    // Fetch models callback
    {
        let ui_weak = ui.as_weak();
        let runtime = runtime.clone();
        let http_client = http_client.clone();

        ui.on_fetch_models_clicked(move |base_url, api_key| {
            let Some(ui) = ui_weak.upgrade() else {
                return;
            };
            ui.set_models_status(SharedString::from("Fetching models…"));

            let temp_cfg = EndpointConfig {
                base_url: base_url.trim().to_string(),
                api_key: api_key.trim().to_string(),
                ..EndpointConfig::default()
            };
            let client_clone = http_client.clone();
            let ui_handle = ui_weak.clone();

            runtime.spawn(async move {
                match client::fetch_models(&client_clone, &temp_cfg).await {
                    Ok(models) => {
                        let _ = slint::invoke_from_event_loop(move || {
                            if let Some(ui) = ui_handle.upgrade() {
                                ui.invoke_internal_set_models(ModelRc::from(Rc::new(
                                    VecModel::from(
                                        models
                                            .into_iter()
                                            .map(SharedString::from)
                                            .collect::<Vec<_>>(),
                                    ),
                                )));
                            }
                        });
                    }
                    Err(err) => {
                        let _ = slint::invoke_from_event_loop(move || {
                            if let Some(ui) = ui_handle.upgrade() {
                                ui.set_models_status(SharedString::from(err.as_str()));
                            }
                        });
                    }
                }
            });
        });
    }

    {
        let ui_weak = ui.as_weak();
        let available_models = available_models.clone();
        ui.on_internal_set_models(move |new_models| {
            let collected: Vec<SharedString> = new_models.iter().collect();
            let count = collected.len();
            available_models.set_vec(collected);
            if let Some(ui) = ui_weak.upgrade() {
                ui.set_models_status(SharedString::from(format!("Found {count} models.")));
            }
        });
    }

    if let Err(err) = ui.run() {
        log::error!("Slint event loop exited with error: {err}");
    }
}
