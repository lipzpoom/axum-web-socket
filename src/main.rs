use axum::{
    extract::{
        ws::{Message, WebSocket, WebSocketUpgrade},
        State,
    },
    response::Response,
    routing::{get, get_service},
    Router,
};
use futures_util::{SinkExt, StreamExt};
use std::{
    collections::HashMap,
    net::SocketAddr,
    sync::{Arc, Mutex},
};
use tokio::sync::broadcast;
use tower::ServiceBuilder;
use tower_http::{services::ServeDir, trace::TraceLayer};
use tracing::{info, warn};

// App State สำหรับเก็บ broadcast channel
type AppState = Arc<Mutex<HashMap<String, broadcast::Sender<String>>>>;

#[tokio::main]
async fn main() {
    // Initialize tracing
    tracing_subscriber::fmt::init();

    // สร้าง shared state
    let app_state: AppState = Arc::new(Mutex::new(HashMap::new()));

    // สร้าง broadcast channel สำหรับ chat
    let (tx, _rx) = broadcast::channel::<String>(100);
    app_state.lock().unwrap().insert("global".to_string(), tx);

    // สร้าง router - ใช้ static files
    let app = Router::new()
        .route("/ws", get(websocket_handler))
        .nest_service("/", get_service(ServeDir::new("static")))
        .layer(ServiceBuilder::new().layer(TraceLayer::new_for_http()))
        .with_state(app_state);

    // รัน server
    let addr = SocketAddr::from(([127, 0, 0, 1], 3000));
    info!("Starting server on {}", addr);
    info!("Open http://localhost:3000 in your browser");

    let listener = tokio::net::TcpListener::bind(addr).await.unwrap();
    axum::serve(listener, app).await.unwrap();
}

// Handler สำหรับ WebSocket
async fn websocket_handler(ws: WebSocketUpgrade, State(state): State<AppState>) -> Response {
    ws.on_upgrade(|socket| handle_socket(socket, state))
}

// จัดการ WebSocket connection
async fn handle_socket(socket: WebSocket, state: AppState) {
    let (mut sender, mut receiver) = socket.split();

    // รับ broadcast receiver
    let mut rx = {
        let state_lock = state.lock().unwrap();
        state_lock.get("global").unwrap().subscribe()
    };

    // สร้าง task สำหรับส่งข้อความจาก broadcast ไปยัง client
    let mut send_task = tokio::spawn(async move {
        while let Ok(msg) = rx.recv().await {
            if sender.send(Message::Text(msg)).await.is_err() {
                break;
            }
        }
    });

    // สร้าง task สำหรับรับข้อความจาก client
    let tx = {
        let state_lock = state.lock().unwrap();
        state_lock.get("global").unwrap().clone()
    };

    let mut recv_task = tokio::spawn(async move {
        while let Some(Ok(Message::Text(text))) = receiver.next().await {
            info!("Received message: {}", text);

            // ส่งข้อความไปยัง broadcast channel
            if tx.send(format!("Echo: {}", text)).is_err() {
                warn!("Failed to send message to broadcast channel");
                break;
            }
        }
    });

    // รอให้ task ใดๆ เสร็จสิ้น แล้วยกเลิกอีก task หนึ่ง
    tokio::select! {
        _ = (&mut send_task) => {
            recv_task.abort();
        },
        _ = (&mut recv_task) => {
            send_task.abort();
        }
    }

    info!("WebSocket connection closed");
}
