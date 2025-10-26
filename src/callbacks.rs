use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::sync::Arc;

use crate::hub::Hub;

/// Trait for handling incoming messages from WebSocket clients
///
/// Implement this trait to define custom message handling logic
#[async_trait]
pub trait MessageHandler: Send + Sync {
    /// The type of incoming messages to deserialize
    type IncomingMessage: for<'de> Deserialize<'de> + Send + Sync;

    /// The type of outgoing messages to serialize
    type OutgoingMessage: Serialize + Send + Sync + 'static;

    /// Called when a message is received from a client
    ///
    /// # Arguments
    /// * `user_id` - The ID of the user who sent the message
    /// * `message` - The deserialized message
    /// * `hub` - Reference to the hub for sending responses
    async fn handle_message(
        &self,
        user_id: &str,
        message: Self::IncomingMessage,
        hub: &Arc<Hub<Self::OutgoingMessage>>,
    );

    /// Called when a message fails to deserialize
    ///
    /// Default implementation logs the error
    async fn handle_parse_error(&self, user_id: &str, error: &str, raw_message: &str) {
        eprintln!(
            "Failed to parse message from user {}: {} (message: {})",
            user_id, error, raw_message
        );
    }
}

/// Trait for handling connection lifecycle events
#[async_trait]
pub trait ConnectionHandler: Send + Sync {
    /// Called when a client successfully connects
    ///
    /// # Arguments
    /// * `user_id` - The ID of the connected user
    async fn on_connect(&self, user_id: &str) {
        println!("User {} connected", user_id);
    }

    /// Called when a client disconnects
    ///
    /// # Arguments
    /// * `user_id` - The ID of the disconnected user
    async fn on_disconnect(&self, user_id: &str) {
        println!("User {} disconnected", user_id);
    }

    /// Called when a WebSocket error occurs
    ///
    /// # Arguments
    /// * `user_id` - The ID of the user experiencing the error
    /// * `error` - Description of the error
    async fn on_error(&self, user_id: &str, error: &str) {
        eprintln!("WebSocket error for user {}: {}", user_id, error);
    }
}

/// Combined handler that implements both message and connection handling
#[async_trait]
pub trait EventHandler: MessageHandler + ConnectionHandler {}

/// Default implementation of ConnectionHandler that does nothing
pub struct DefaultConnectionHandler;

#[async_trait]
impl ConnectionHandler for DefaultConnectionHandler {}

/// A simple combined handler that uses separate message and connection handlers
pub struct CombinedHandler<M, C>
where
    M: MessageHandler,
    C: ConnectionHandler,
{
    pub message_handler: M,
    pub connection_handler: C,
}

impl<M, C> CombinedHandler<M, C>
where
    M: MessageHandler,
    C: ConnectionHandler,
{
    pub fn new(message_handler: M, connection_handler: C) -> Self {
        Self {
            message_handler,
            connection_handler,
        }
    }
}

#[async_trait]
impl<M, C> MessageHandler for CombinedHandler<M, C>
where
    M: MessageHandler,
    C: ConnectionHandler,
{
    type IncomingMessage = M::IncomingMessage;
    type OutgoingMessage = M::OutgoingMessage;

    async fn handle_message(
        &self,
        user_id: &str,
        message: Self::IncomingMessage,
        hub: &Arc<Hub<Self::OutgoingMessage>>,
    ) {
        self.message_handler
            .handle_message(user_id, message, hub)
            .await;
    }

    async fn handle_parse_error(&self, user_id: &str, error: &str, raw_message: &str) {
        self.message_handler
            .handle_parse_error(user_id, error, raw_message)
            .await;
    }
}

#[async_trait]
impl<M, C> ConnectionHandler for CombinedHandler<M, C>
where
    M: MessageHandler,
    C: ConnectionHandler,
{
    async fn on_connect(&self, user_id: &str) {
        self.connection_handler.on_connect(user_id).await;
    }

    async fn on_disconnect(&self, user_id: &str) {
        self.connection_handler.on_disconnect(user_id).await;
    }

    async fn on_error(&self, user_id: &str, error: &str) {
        self.connection_handler.on_error(user_id, error).await;
    }
}

#[async_trait]
impl<M, C> EventHandler for CombinedHandler<M, C>
where
    M: MessageHandler,
    C: ConnectionHandler,
{
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::{Deserialize, Serialize};

    #[allow(dead_code)]
    #[derive(Debug, Deserialize)]
    struct TestIncoming {
        message: String,
    }

    #[derive(Debug, Serialize)]
    struct TestOutgoing {
        response: String,
    }

    struct TestMessageHandler;

    #[async_trait]
    impl MessageHandler for TestMessageHandler {
        type IncomingMessage = TestIncoming;
        type OutgoingMessage = TestOutgoing;

        async fn handle_message(
            &self,
            _user_id: &str,
            _message: Self::IncomingMessage,
            _hub: &Arc<Hub<Self::OutgoingMessage>>,
        ) {
            // Test implementation
        }
    }

    struct TestConnectionHandler;

    #[async_trait]
    impl ConnectionHandler for TestConnectionHandler {}

    #[tokio::test]
    async fn test_combined_handler() {
        let handler = CombinedHandler::new(TestMessageHandler, TestConnectionHandler);

        // Test connection callbacks
        handler.on_connect("user1").await;
        handler.on_disconnect("user1").await;
        handler.on_error("user1", "test error").await;
    }
}
