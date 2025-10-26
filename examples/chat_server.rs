//! Example chat server using tokio-socket-hub with Warp
//!
//! This example demonstrates how to:
//! - Define custom message types
//! - Implement message and connection handlers
//! - Set up a Warp WebSocket server
//! - Handle different message types
//! - Use the hub to send messages to users
//!
//! Run with: cargo run --example chat_server
//! Connect with a WebSocket client to: ws://127.0.0.1:3030/ws?user_id=alice

use async_trait::async_trait;
use rsweb_ws::{handle_client_connection, ConnectionHandler, Hub, HubConfig, MessageHandler};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use warp::Filter;

// Define your incoming message types
#[derive(Debug, Deserialize)]
#[serde(tag = "type", content = "data")]
enum IncomingMessage {
    Ping,
    SendMessage {
        #[serde(rename = "chatId")]
        chat_id: String,
        content: String,
    },
    JoinRoom {
        room: String,
    },
}

// Define your outgoing message types
#[derive(Debug, Serialize, Clone)]
#[serde(tag = "type", content = "data")]
enum OutgoingMessage {
    Pong,
    NewMessage {
        #[serde(rename = "chatId")]
        chat_id: String,
        #[serde(rename = "userId")]
        user_id: String,
        content: String,
        timestamp: u64,
    },
    UserJoined {
        #[serde(rename = "userId")]
        user_id: String,
        room: String,
    },
    Error {
        message: String,
    },
}

// Implement your custom message handler
struct ChatHandler;

#[async_trait]
impl MessageHandler for ChatHandler {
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
                println!("User {} sent Ping", user_id);
                // Respond with Pong
                if let Err(e) = hub.send_to_user(user_id, &OutgoingMessage::Pong) {
                    eprintln!("Failed to send Pong to {}: {:?}", user_id, e);
                }
            }
            IncomingMessage::SendMessage { chat_id, content } => {
                println!(
                    "User {} sent message in chat {}: {}",
                    user_id, chat_id, content
                );

                // Validate message content
                if content.len() > 5000 {
                    let _ = hub.send_to_user(
                        user_id,
                        &OutgoingMessage::Error {
                            message: "Message too long (max 5000 characters)".to_string(),
                        },
                    );
                    return;
                }

                if content.trim().is_empty() {
                    let _ = hub.send_to_user(
                        user_id,
                        &OutgoingMessage::Error {
                            message: "Message cannot be empty".to_string(),
                        },
                    );
                    return;
                }

                // Broadcast message to all connected users (in a real app, you'd filter by chat room)
                let message = OutgoingMessage::NewMessage {
                    chat_id,
                    user_id: user_id.to_string(),
                    content,
                    timestamp: std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .unwrap()
                        .as_secs(),
                };

                // For this example, just echo back to the sender
                // In a real app, you'd broadcast to all users in the chat room
                if let Err(e) = hub.send_to_user(user_id, &message) {
                    eprintln!("Failed to send message: {:?}", e);
                }
            }
            IncomingMessage::JoinRoom { room } => {
                println!("User {} joined room {}", user_id, room);

                // Notify user they joined
                let message = OutgoingMessage::UserJoined {
                    user_id: user_id.to_string(),
                    room: room.clone(),
                };

                if let Err(e) = hub.send_to_user(user_id, &message) {
                    eprintln!("Failed to send join notification: {:?}", e);
                }

                // In a real app, you'd:
                // - Track room memberships
                // - Notify other users in the room
                // - Load chat history
            }
        }
    }

    async fn handle_parse_error(&self, user_id: &str, error: &str, raw_message: &str) {
        eprintln!(
            "Parse error from user {}: {} (message: {})",
            user_id,
            error,
            raw_message.chars().take(100).collect::<String>()
        );
    }
}

#[async_trait]
impl ConnectionHandler for ChatHandler {
    async fn on_connect(&self, user_id: &str) {
        println!("✓ User {} connected", user_id);
    }

    async fn on_disconnect(&self, user_id: &str) {
        println!("✗ User {} disconnected", user_id);
    }

    async fn on_error(&self, user_id: &str, error: &str) {
        eprintln!("⚠ WebSocket error for user {}: {}", user_id, error);
    }
}

#[tokio::main]
async fn main() {
    // Configure the hub
    let config = HubConfig {
        max_connections_per_user: 3,
        cleanup_old_on_max: true,
    };

    // Create hub and handler
    let hub = Arc::new(Hub::with_config(config));
    let handler = Arc::new(ChatHandler);

    // Start cleanup task
    let hub_cleanup = Arc::clone(&hub);
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(std::time::Duration::from_secs(60));
        loop {
            interval.tick().await;
            let cleaned = hub_cleanup.cleanup_closed_connections();
            if cleaned > 0 {
                println!("🧹 Cleaned up {} closed connections", cleaned);
            }
        }
    });

    // Status endpoint
    let hub_status = Arc::clone(&hub);
    let status = warp::path("status").map(move || {
        let user_count = hub_status.user_count();
        let connection_count = hub_status.total_connection_count();
        warp::reply::json(&serde_json::json!({
            "users": user_count,
            "connections": connection_count,
        }))
    });

    // WebSocket endpoint
    let hub_ws = Arc::clone(&hub);
    let handler_ws = Arc::clone(&handler);
    let ws_route = warp::path("ws")
        .and(warp::ws())
        .and(warp::query::<std::collections::HashMap<String, String>>())
        .map(
            move |ws: warp::ws::Ws, params: std::collections::HashMap<String, String>| {
                let hub = Arc::clone(&hub_ws);
                let handler = Arc::clone(&handler_ws);

                // Extract user_id from query parameters
                let user_id = params
                    .get("user_id")
                    .cloned()
                    .unwrap_or_else(|| format!("anonymous_{}", uuid::Uuid::new_v4()));

                ws.on_upgrade(move |socket| handle_client_connection(socket, user_id, hub, handler))
            },
        );

    // Combine routes
    let routes = ws_route.or(status);

    println!("🚀 Chat server starting on http://127.0.0.1:3030");
    println!("   WebSocket: ws://127.0.0.1:3030/ws?user_id=YOUR_USER_ID");
    println!("   Status:    http://127.0.0.1:3030/status");
    println!();
    println!("Example messages to send:");
    println!(r#"  Ping:        {{"type":"Ping"}}"#);
    println!(
        r#"  Message:     {{"type":"SendMessage","data":{{"chatId":"room1","content":"Hello!"}}}}"#
    );
    println!(r#"  Join room:   {{"type":"JoinRoom","data":{{"room":"lobby"}}}}"#);

    warp::serve(routes).run(([127, 0, 0, 1], 3030)).await;
}

// Simple UUID implementation for anonymous users (remove if using uuid crate)
mod uuid {
    use std::time::{SystemTime, UNIX_EPOCH};

    pub struct Uuid;

    impl Uuid {
        pub fn new_v4() -> String {
            let now = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos();
            format!("{:x}", now)
        }
    }
}
