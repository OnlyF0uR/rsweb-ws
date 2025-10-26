//! # rsweb-ws
//!
//! A generic WebSocket connection hub for managing multiple connections per user with
//! customizable message handlers and lifecycle callbacks.
//!
//! ## Features
//!
//! - **Multi-connection per user**: Support multiple simultaneous connections per user with configurable limits
//! - **Generic message types**: Define your own incoming and outgoing message types
//! - **Customizable handlers**: Implement your own message processing and event handling logic
//! - **Thread-safe**: Built with Arc and RwLock for safe concurrent access
//! - **Warp integration**: Works seamlessly with Warp WebSocket connections
//! - **Automatic cleanup**: Periodic cleanup of closed connections
//! - **Broadcasting**: Send messages to specific users, multiple users, or all connected users
//!
//! ## Example
//!
//! ```rust,no_run
//! use rsweb_ws::{Hub, MessageHandler, ConnectionHandler, handle_client_connection};
//! use async_trait::async_trait;
//! use serde::{Deserialize, Serialize};
//! use std::sync::Arc;
//!
//! // Define your message types
//! #[derive(Debug, Deserialize)]
//! enum IncomingMessage {
//!     Ping,
//!     Echo { text: String },
//! }
//!
//! #[derive(Debug, Serialize, Clone)]
//! enum OutgoingMessage {
//!     Pong,
//!     Echo { text: String },
//! }
//!
//! // Implement your message handler
//! struct MyHandler;
//!
//! #[async_trait]
//! impl MessageHandler for MyHandler {
//!     type IncomingMessage = IncomingMessage;
//!     type OutgoingMessage = OutgoingMessage;
//!
//!     async fn handle_message(
//!         &self,
//!         user_id: &str,
//!         message: Self::IncomingMessage,
//!         hub: &Arc<Hub<Self::OutgoingMessage>>,
//!     ) {
//!         match message {
//!             IncomingMessage::Ping => {
//!                 let _ = hub.send_to_user(user_id, &OutgoingMessage::Pong);
//!             }
//!             IncomingMessage::Echo { text } => {
//!                 let _ = hub.send_to_user(user_id, &OutgoingMessage::Echo { text });
//!             }
//!         }
//!     }
//! }
//!
//! #[async_trait]
//! impl ConnectionHandler for MyHandler {
//!     async fn on_connect(&self, user_id: &str) {
//!         println!("User {} connected", user_id);
//!     }
//!
//!     async fn on_disconnect(&self, user_id: &str) {
//!         println!("User {} disconnected", user_id);
//!     }
//! }
//!
//! #[tokio::main]
//! async fn main() {
//!     let hub = Arc::new(Hub::<OutgoingMessage>::new());
//!     let handler = Arc::new(MyHandler);
//!
//!     // Use with Warp
//!     // warp::ws().map(move |ws: warp::ws::Ws| {
//!     //     let hub = Arc::clone(&hub);
//!     //     let handler = Arc::clone(&handler);
//!     //     ws.on_upgrade(move |socket| {
//!     //         handle_client_connection(socket, "user123".to_string(), hub, handler)
//!     //     })
//!     // })
//! }
//! ```

pub mod api;
pub mod callbacks;
pub mod hub;

// Re-export main types for convenience
pub use api::{handle_client_connection, WebSocketHandlerBuilder};
pub use callbacks::{
    CombinedHandler, ConnectionHandler, DefaultConnectionHandler, EventHandler, MessageHandler,
};
pub use hub::{Hub, HubConfig, SendError, Tx, UserId};

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_exports() {
        // Ensure all main types are exported
        let _hub: Hub<String> = Hub::new();
        let _config = HubConfig::default();
    }
}
