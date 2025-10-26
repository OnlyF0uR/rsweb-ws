//! Simple ping-pong WebSocket server example
//!
//! This is the most minimal example showing how to use tokio-socket-hub.
//! It implements a simple ping-pong server that responds to ping messages.
//!
//! Run with: cargo run --example simple_ping_pong
//! Connect with: ws://127.0.0.1:3030/ws?user_id=test

use async_trait::async_trait;
use rsweb_ws::{handle_client_connection, ConnectionHandler, Hub, MessageHandler};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use warp::Filter;

// Define message types
#[derive(Debug, Deserialize)]
#[serde(tag = "type")]
enum IncomingMessage {
    Ping,
}

#[derive(Debug, Serialize, Clone)]
#[serde(tag = "type")]
enum OutgoingMessage {
    Pong,
}

// Simple handler that responds to pings with pongs
struct PingPongHandler;

#[async_trait]
impl MessageHandler for PingPongHandler {
    type IncomingMessage = IncomingMessage;
    type OutgoingMessage = OutgoingMessage;

    async fn handle_message(
        &self,
        user_id: &str,
        message: Self::IncomingMessage,
        hub: &Arc<Hub<Self::OutgoingMessage>>,
    ) {
        match message {
            IncomingMessage::Ping => {
                println!("📩 Received Ping from {}", user_id);
                let _ = hub.send_to_user(user_id, &OutgoingMessage::Pong);
                println!("📤 Sent Pong to {}", user_id);
            }
        }
    }
}

#[async_trait]
impl ConnectionHandler for PingPongHandler {
    async fn on_connect(&self, user_id: &str) {
        println!("✅ User {} connected", user_id);
    }

    async fn on_disconnect(&self, user_id: &str) {
        println!("❌ User {} disconnected", user_id);
    }

    async fn on_error(&self, user_id: &str, error: &str) {
        eprintln!("⚠️  Error for user {}: {}", user_id, error);
    }
}

#[tokio::main]
async fn main() {
    println!("🚀 Starting simple ping-pong server...\n");

    // Create hub and handler
    let hub = Arc::new(Hub::<OutgoingMessage>::new());
    let handler = Arc::new(PingPongHandler);

    // WebSocket route
    let ws_route = warp::path("ws")
        .and(warp::ws())
        .and(warp::query::<std::collections::HashMap<String, String>>())
        .map(
            move |ws: warp::ws::Ws, params: std::collections::HashMap<String, String>| {
                let hub = Arc::clone(&hub);
                let handler = Arc::clone(&handler);

                let user_id = params.get("user_id").cloned().unwrap_or_else(|| {
                    format!(
                        "user_{}",
                        std::time::SystemTime::now()
                            .duration_since(std::time::UNIX_EPOCH)
                            .unwrap()
                            .as_secs()
                    )
                });

                ws.on_upgrade(move |socket| handle_client_connection(socket, user_id, hub, handler))
            },
        );

    println!("📡 Server running on ws://127.0.0.1:3030/ws?user_id=YOUR_ID");
    println!("\nTry sending this message:");
    println!(r#"  {{"type":"Ping"}}"#);
    println!("\nYou should receive back:");
    println!(r#"  {{"type":"Pong"}}"#);
    println!("\n---\n");

    warp::serve(ws_route).run(([127, 0, 0, 1], 3030)).await;
}
