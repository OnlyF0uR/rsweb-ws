use std::sync::Arc;

use futures::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;
use warp::filters::ws::WebSocket;

use crate::callbacks::{ConnectionHandler, MessageHandler};
use crate::hub::Hub;

/// Handle a new WebSocket connection for a user
///
/// This function manages the lifecycle of a WebSocket connection, including:
/// - Setting up send/receive channels
/// - Registering the connection in the hub
/// - Handling incoming messages through the provided handler
/// - Cleaning up on disconnection
///
/// # Arguments
/// * `ws` - The WebSocket connection
/// * `user_id` - Unique identifier for the user
/// * `hub` - Shared hub instance for managing connections
/// * `handler` - Handler for processing messages and events
///
/// # Type Parameters
/// * `H` - Handler type that implements both MessageHandler and ConnectionHandler
pub async fn handle_client_connection<H>(
    ws: WebSocket,
    user_id: String,
    hub: Arc<Hub<H::OutgoingMessage>>,
    handler: Arc<H>,
) where
    H: MessageHandler + ConnectionHandler + 'static,
    H::OutgoingMessage: Serialize + Send + Sync + 'static,
    H::IncomingMessage: for<'de> Deserialize<'de> + Send + Sync,
{
    // Split the WebSocket into a sender (ws_tx) and a receiver (ws_rx)
    let (mut ws_tx, mut ws_rx) = ws.split();

    // Create an unbounded mpsc channel for sending events to the client
    let (tx, mut rx) = mpsc::unbounded_channel::<String>();

    // Wrap the sender in an Arc since we're going to store it in the Hub
    let tx = Arc::new(tx);

    // Register the user's connection in the Hub
    hub.add_connection(&user_id, Arc::clone(&tx));

    // Notify connection established
    handler.on_connect(&user_id).await;

    let user_id_clone = user_id.clone();
    let tx_clone = Arc::clone(&tx);

    // Send task: handles sending messages to the WebSocket
    let send_task = tokio::spawn(async move {
        while let Some(event) = rx.recv().await {
            if let Err(err) = ws_tx.send(warp::ws::Message::text(event)).await {
                eprintln!("Failed to send message to user {}: {}", user_id_clone, err);
                break; // Exit the loop if sending fails
            }
        }
        // Ensure websocket is closed
        let _ = ws_tx.close().await;
    });

    // Receive task: handles receiving messages from the WebSocket
    let user_id_owned = user_id.clone();
    let hub_clone = Arc::clone(&hub);
    let handler_clone = Arc::clone(&handler);
    let recv_task = tokio::spawn(async move {
        let user_id = user_id_owned;
        while let Some(result) = ws_rx.next().await {
            match result {
                Ok(msg) => {
                    if msg.is_close() {
                        break;
                    }
                    if msg.is_text() {
                        if let Ok(text) = msg.to_str() {
                            handle_incoming_message(&user_id, text, &hub_clone, &handler_clone)
                                .await;
                        }
                    }
                }
                Err(err) => {
                    handler_clone
                        .on_error(&user_id, &format!("WebSocket error: {}", err))
                        .await;
                    break;
                }
            }
        }
    });

    // Wait for both tasks to finish
    let _ = tokio::join!(send_task, recv_task);

    // Unregister the user when the connection is closed
    hub.remove_connection(&user_id, &tx_clone);
    handler.on_disconnect(&user_id).await;
}

/// Process an incoming text message from a WebSocket
async fn handle_incoming_message<H>(
    user_id: &str,
    msg: &str,
    hub: &Arc<Hub<H::OutgoingMessage>>,
    handler: &Arc<H>,
) where
    H: MessageHandler + ConnectionHandler,
    H::OutgoingMessage: Serialize + Send + Sync + 'static,
    H::IncomingMessage: for<'de> Deserialize<'de>,
{
    match serde_json::from_str::<H::IncomingMessage>(msg) {
        Ok(parsed_message) => {
            handler.handle_message(user_id, parsed_message, hub).await;
        }
        Err(err) => {
            handler
                .handle_parse_error(user_id, &err.to_string(), msg)
                .await;
        }
    }
}

/// Builder for configuring and creating a WebSocket handler
///
/// This provides a fluent API for setting up the hub and handlers
pub struct WebSocketHandlerBuilder<H>
where
    H: MessageHandler + ConnectionHandler + 'static,
{
    hub: Option<Arc<Hub<H::OutgoingMessage>>>,
    handler: Option<Arc<H>>,
    cleanup_interval_secs: u64,
}

impl<H> WebSocketHandlerBuilder<H>
where
    H: MessageHandler + ConnectionHandler + 'static,
    H::OutgoingMessage: Serialize + Send + Sync + 'static,
{
    /// Create a new builder
    pub fn new() -> Self {
        Self {
            hub: None,
            handler: None,
            cleanup_interval_secs: 60,
        }
    }

    /// Set the hub instance
    pub fn with_hub(mut self, hub: Arc<Hub<H::OutgoingMessage>>) -> Self {
        self.hub = Some(hub);
        self
    }

    /// Set the message/event handler
    pub fn with_handler(mut self, handler: Arc<H>) -> Self {
        self.handler = Some(handler);
        self
    }

    /// Set the cleanup interval in seconds (default: 60)
    pub fn with_cleanup_interval(mut self, seconds: u64) -> Self {
        self.cleanup_interval_secs = seconds;
        self
    }

    /// Build and return the configured hub and handler
    ///
    /// Panics if hub or handler are not set
    pub fn build(self) -> (Arc<Hub<H::OutgoingMessage>>, Arc<H>) {
        let hub = self.hub.expect("Hub must be set");
        let handler = self.handler.expect("Handler must be set");

        // Spawn cleanup task
        if self.cleanup_interval_secs > 0 {
            let hub_clone = Arc::clone(&hub);
            tokio::spawn(async move {
                let mut interval = tokio::time::interval(std::time::Duration::from_secs(
                    self.cleanup_interval_secs,
                ));
                loop {
                    interval.tick().await;
                    let cleaned = hub_clone.cleanup_closed_connections();
                    if cleaned > 0 {
                        println!("Cleaned up {} closed connections", cleaned);
                    }
                }
            });
        }

        (hub, handler)
    }
}

impl<H> Default for WebSocketHandlerBuilder<H>
where
    H: MessageHandler + ConnectionHandler + 'static,
    H::OutgoingMessage: Serialize + Send + Sync + 'static,
{
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::callbacks::{ConnectionHandler, MessageHandler};
    use async_trait::async_trait;
    use serde::{Deserialize, Serialize};

    #[derive(Debug, Deserialize)]
    #[serde(tag = "type", content = "data")]
    enum TestIncoming {
        Ping,
        Echo { message: String },
    }

    #[derive(Debug, Serialize, Clone)]
    #[serde(tag = "type", content = "data")]
    enum TestOutgoing {
        Pong,
        Echo { message: String },
    }

    struct TestHandler;

    #[async_trait]
    impl MessageHandler for TestHandler {
        type IncomingMessage = TestIncoming;
        type OutgoingMessage = TestOutgoing;

        async fn handle_message(
            &self,
            user_id: &str,
            message: Self::IncomingMessage,
            hub: &Arc<Hub<Self::OutgoingMessage>>,
        ) {
            match message {
                TestIncoming::Ping => {
                    let _ = hub.send_to_user(user_id, &TestOutgoing::Pong);
                }
                TestIncoming::Echo { message } => {
                    let _ = hub.send_to_user(user_id, &TestOutgoing::Echo { message });
                }
            }
        }
    }

    #[async_trait]
    impl ConnectionHandler for TestHandler {}

    #[tokio::test]
    async fn test_builder() {
        let hub = Arc::new(Hub::new());
        let handler = Arc::new(TestHandler);

        let builder = WebSocketHandlerBuilder::new()
            .with_hub(Arc::clone(&hub))
            .with_handler(Arc::clone(&handler))
            .with_cleanup_interval(30);

        let (built_hub, built_handler) = builder.build();

        assert!(Arc::ptr_eq(&hub, &built_hub));
        assert!(Arc::ptr_eq(&handler, &built_handler));
    }

    #[tokio::test]
    async fn test_handle_incoming_message() {
        let hub = Arc::new(Hub::new());
        let handler = Arc::new(TestHandler);
        let (tx, mut rx) = mpsc::unbounded_channel();

        hub.add_connection("user1", Arc::new(tx));

        // Test ping message
        let ping_msg = r#"{"type":"Ping"}"#;
        handle_incoming_message("user1", ping_msg, &hub, &handler).await;

        // Should receive pong
        let response = rx.recv().await.unwrap();
        assert!(response.contains("Pong"));

        // Test echo message
        let echo_msg = r#"{"type":"Echo","data":{"message":"hello"}}"#;
        handle_incoming_message("user1", echo_msg, &hub, &handler).await;

        let response = rx.recv().await.unwrap();
        assert!(response.contains("hello"));
    }
}
