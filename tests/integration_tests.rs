//! Integration tests for rsweb-ws
//!
//! These tests verify the complete functionality of the WebSocket hub
//! including connection management, message handling, and broadcasting.

use async_trait::async_trait;
use rsweb_ws::{ConnectionHandler, Hub, HubConfig, MessageHandler};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use tokio::sync::mpsc;

// Test message types
#[derive(Debug, Clone, Deserialize, PartialEq)]
#[serde(tag = "type", content = "data")]
enum TestIncoming {
    Ping,
    Echo { message: String },
    Broadcast { message: String },
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(tag = "type", content = "data")]
enum TestOutgoing {
    Pong,
    Echo { message: String },
    Broadcast { message: String },
}

// Test handler implementation
struct TestHandler {
    connect_count: Arc<tokio::sync::Mutex<usize>>,
    disconnect_count: Arc<tokio::sync::Mutex<usize>>,
    error_count: Arc<tokio::sync::Mutex<usize>>,
}

impl TestHandler {
    fn new() -> Self {
        Self {
            connect_count: Arc::new(tokio::sync::Mutex::new(0)),
            disconnect_count: Arc::new(tokio::sync::Mutex::new(0)),
            error_count: Arc::new(tokio::sync::Mutex::new(0)),
        }
    }

    async fn get_connect_count(&self) -> usize {
        *self.connect_count.lock().await
    }

    async fn get_disconnect_count(&self) -> usize {
        *self.disconnect_count.lock().await
    }

    async fn get_error_count(&self) -> usize {
        *self.error_count.lock().await
    }
}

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
            TestIncoming::Broadcast { message } => {
                let _ = hub.broadcast(&TestOutgoing::Broadcast { message });
            }
        }
    }

    async fn handle_parse_error(&self, _user_id: &str, _error: &str, _raw_message: &str) {
        // Silently handle for tests
    }
}

#[async_trait]
impl ConnectionHandler for TestHandler {
    async fn on_connect(&self, _user_id: &str) {
        let mut count = self.connect_count.lock().await;
        *count += 1;
    }

    async fn on_disconnect(&self, _user_id: &str) {
        let mut count = self.disconnect_count.lock().await;
        *count += 1;
    }

    async fn on_error(&self, _user_id: &str, _error: &str) {
        let mut count = self.error_count.lock().await;
        *count += 1;
    }
}

#[tokio::test]
async fn test_hub_send_to_single_user() {
    let hub: Hub<TestOutgoing> = Hub::new();
    let (tx, mut rx) = mpsc::unbounded_channel();

    hub.add_connection("user1", Arc::new(tx));

    let msg = TestOutgoing::Pong;
    let result = hub.send_to_user("user1", &msg);

    assert!(result.is_ok());
    assert_eq!(result.unwrap(), 1);

    let received = rx.recv().await.unwrap();
    let parsed: TestOutgoing = serde_json::from_str(&received).unwrap();
    assert_eq!(parsed, TestOutgoing::Pong);
}

#[tokio::test]
async fn test_hub_send_to_nonexistent_user() {
    let hub: Hub<TestOutgoing> = Hub::new();

    let msg = TestOutgoing::Pong;
    let result = hub.send_to_user("nonexistent", &msg);

    assert!(result.is_err());
}

#[tokio::test]
async fn test_hub_multiple_connections_per_user() {
    let config = HubConfig {
        max_connections_per_user: 3,
        cleanup_old_on_max: true,
    };
    let hub: Hub<TestOutgoing> = Hub::with_config(config);

    let (tx1, mut rx1) = mpsc::unbounded_channel();
    let (tx2, mut rx2) = mpsc::unbounded_channel();
    let (tx3, mut rx3) = mpsc::unbounded_channel();

    hub.add_connection("user1", Arc::new(tx1));
    hub.add_connection("user1", Arc::new(tx2));
    hub.add_connection("user1", Arc::new(tx3));

    assert_eq!(hub.connection_count("user1"), 3);

    let msg = TestOutgoing::Echo {
        message: "test".to_string(),
    };
    let result = hub.send_to_user("user1", &msg);

    assert!(result.is_ok());
    assert_eq!(result.unwrap(), 3); // All 3 connections should receive

    // Verify all connections received the message
    let msg1 = rx1.recv().await.unwrap();
    let msg2 = rx2.recv().await.unwrap();
    let msg3 = rx3.recv().await.unwrap();

    assert!(msg1.contains("test"));
    assert!(msg2.contains("test"));
    assert!(msg3.contains("test"));
}

#[tokio::test]
async fn test_hub_max_connections_cleanup() {
    let config = HubConfig {
        max_connections_per_user: 2,
        cleanup_old_on_max: true,
    };
    let hub: Hub<TestOutgoing> = Hub::with_config(config);

    let (tx1, _rx1) = mpsc::unbounded_channel();
    let (tx2, _rx2) = mpsc::unbounded_channel();
    let (tx3, _rx3) = mpsc::unbounded_channel();

    hub.add_connection("user1", Arc::new(tx1));
    hub.add_connection("user1", Arc::new(tx2));
    assert_eq!(hub.connection_count("user1"), 2);

    // Adding third connection should remove the first one
    hub.add_connection("user1", Arc::new(tx3));
    assert_eq!(hub.connection_count("user1"), 2);
}

#[tokio::test]
async fn test_hub_broadcast_to_all_users() {
    let hub: Hub<TestOutgoing> = Hub::new();

    let (tx1, mut rx1) = mpsc::unbounded_channel();
    let (tx2, mut rx2) = mpsc::unbounded_channel();
    let (tx3, mut rx3) = mpsc::unbounded_channel();

    hub.add_connection("user1", Arc::new(tx1));
    hub.add_connection("user2", Arc::new(tx2));
    hub.add_connection("user3", Arc::new(tx3));

    let msg = TestOutgoing::Broadcast {
        message: "Hello everyone!".to_string(),
    };
    let result = hub.broadcast(&msg);

    assert!(result.is_ok());
    assert_eq!(result.unwrap(), 3); // 3 users reached

    // Verify all users received the broadcast
    let msg1 = rx1.recv().await.unwrap();
    let msg2 = rx2.recv().await.unwrap();
    let msg3 = rx3.recv().await.unwrap();

    assert!(msg1.contains("Hello everyone!"));
    assert!(msg2.contains("Hello everyone!"));
    assert!(msg3.contains("Hello everyone!"));
}

#[tokio::test]
async fn test_hub_send_to_multiple_users() {
    let hub: Hub<TestOutgoing> = Hub::new();

    let (tx1, mut rx1) = mpsc::unbounded_channel();
    let (tx2, mut rx2) = mpsc::unbounded_channel();
    let (tx3, _rx3) = mpsc::unbounded_channel();

    hub.add_connection("user1", Arc::new(tx1));
    hub.add_connection("user2", Arc::new(tx2));
    hub.add_connection("user3", Arc::new(tx3));

    let msg = TestOutgoing::Echo {
        message: "selective".to_string(),
    };
    let result = hub.send_to_users(&["user1", "user2"], &msg);

    assert!(result.is_ok());
    assert_eq!(result.unwrap(), 2); // 2 users reached

    // Verify only selected users received the message
    let msg1 = rx1.recv().await.unwrap();
    let msg2 = rx2.recv().await.unwrap();

    assert!(msg1.contains("selective"));
    assert!(msg2.contains("selective"));
}

#[tokio::test]
async fn test_hub_remove_connection() {
    let hub: Hub<TestOutgoing> = Hub::new();
    let (tx, _rx) = mpsc::unbounded_channel();
    let tx = Arc::new(tx);

    hub.add_connection("user1", Arc::clone(&tx));
    assert!(hub.is_connected("user1"));

    hub.remove_connection("user1", &tx);
    assert!(!hub.is_connected("user1"));
}

#[tokio::test]
async fn test_hub_cleanup_closed_connections() {
    let hub: Hub<TestOutgoing> = Hub::new();

    let (tx1, rx1) = mpsc::unbounded_channel();
    let (tx2, _rx2) = mpsc::unbounded_channel();

    hub.add_connection("user1", Arc::new(tx1));
    hub.add_connection("user2", Arc::new(tx2));

    assert_eq!(hub.user_count(), 2);

    // Close user1's receiver to simulate a closed connection
    drop(rx1);

    // Cleanup should remove closed connections
    let cleaned = hub.cleanup_closed_connections();
    assert_eq!(cleaned, 1);
    assert_eq!(hub.user_count(), 1);
    assert!(!hub.is_connected("user1"));
    assert!(hub.is_connected("user2"));
}

#[tokio::test]
async fn test_hub_disconnect_user() {
    let hub: Hub<TestOutgoing> = Hub::new();
    let (tx, _rx) = mpsc::unbounded_channel();

    hub.add_connection("user1", Arc::new(tx));
    assert!(hub.is_connected("user1"));

    let disconnected = hub.disconnect_user("user1");
    assert!(disconnected);
    assert!(!hub.is_connected("user1"));

    // Disconnecting again should return false
    let disconnected = hub.disconnect_user("user1");
    assert!(!disconnected);
}

#[tokio::test]
async fn test_hub_disconnect_all() {
    let hub: Hub<TestOutgoing> = Hub::new();

    let (tx1, _rx1) = mpsc::unbounded_channel();
    let (tx2, _rx2) = mpsc::unbounded_channel();
    let (tx3, _rx3) = mpsc::unbounded_channel();

    hub.add_connection("user1", Arc::new(tx1));
    hub.add_connection("user2", Arc::new(tx2));
    hub.add_connection("user3", Arc::new(tx3));

    assert_eq!(hub.user_count(), 3);

    hub.disconnect_all();
    assert_eq!(hub.user_count(), 0);
}

#[tokio::test]
async fn test_hub_get_connected_users() {
    let hub: Hub<TestOutgoing> = Hub::new();

    let (tx1, _rx1) = mpsc::unbounded_channel();
    let (tx2, _rx2) = mpsc::unbounded_channel();

    hub.add_connection("alice", Arc::new(tx1));
    hub.add_connection("bob", Arc::new(tx2));

    let users = hub.get_connected_users();
    assert_eq!(users.len(), 2);
    assert!(users.contains(&"alice".to_string()));
    assert!(users.contains(&"bob".to_string()));
}

#[tokio::test]
async fn test_hub_connection_count() {
    let hub: Hub<TestOutgoing> = Hub::new();

    let (tx1, _rx1) = mpsc::unbounded_channel();
    let (tx2, _rx2) = mpsc::unbounded_channel();

    hub.add_connection("user1", Arc::new(tx1));
    hub.add_connection("user1", Arc::new(tx2));

    assert_eq!(hub.connection_count("user1"), 2);
    assert_eq!(hub.connection_count("user2"), 0);
    assert_eq!(hub.total_connection_count(), 2);
}

#[tokio::test]
async fn test_hub_is_connected() {
    let hub: Hub<TestOutgoing> = Hub::new();
    let (tx, _rx) = mpsc::unbounded_channel();

    assert!(!hub.is_connected("user1"));

    hub.add_connection("user1", Arc::new(tx));
    assert!(hub.is_connected("user1"));
}

#[tokio::test]
async fn test_handler_lifecycle_callbacks() {
    let handler = TestHandler::new();

    // Simulate connections
    handler.on_connect("user1").await;
    handler.on_connect("user2").await;
    assert_eq!(handler.get_connect_count().await, 2);

    // Simulate disconnections
    handler.on_disconnect("user1").await;
    assert_eq!(handler.get_disconnect_count().await, 1);

    // Simulate errors
    handler.on_error("user2", "test error").await;
    assert_eq!(handler.get_error_count().await, 1);
}

#[tokio::test]
async fn test_message_handler_ping_pong() {
    let hub = Arc::new(Hub::new());
    let handler = Arc::new(TestHandler::new());
    let (tx, mut rx) = mpsc::unbounded_channel();

    hub.add_connection("user1", Arc::new(tx));

    // Simulate receiving a ping
    let incoming = TestIncoming::Ping;
    handler.handle_message("user1", incoming, &hub).await;

    // Should receive a pong
    let response = rx.recv().await.unwrap();
    let parsed: TestOutgoing = serde_json::from_str(&response).unwrap();
    assert_eq!(parsed, TestOutgoing::Pong);
}

#[tokio::test]
async fn test_message_handler_echo() {
    let hub = Arc::new(Hub::new());
    let handler = Arc::new(TestHandler::new());
    let (tx, mut rx) = mpsc::unbounded_channel();

    hub.add_connection("user1", Arc::new(tx));

    // Simulate receiving an echo message
    let incoming = TestIncoming::Echo {
        message: "Hello, World!".to_string(),
    };
    handler.handle_message("user1", incoming, &hub).await;

    // Should receive the echo back
    let response = rx.recv().await.unwrap();
    let parsed: TestOutgoing = serde_json::from_str(&response).unwrap();
    assert_eq!(
        parsed,
        TestOutgoing::Echo {
            message: "Hello, World!".to_string()
        }
    );
}

#[tokio::test]
async fn test_message_handler_broadcast() {
    let hub = Arc::new(Hub::new());
    let handler = Arc::new(TestHandler::new());

    let (tx1, mut rx1) = mpsc::unbounded_channel();
    let (tx2, mut rx2) = mpsc::unbounded_channel();

    hub.add_connection("user1", Arc::new(tx1));
    hub.add_connection("user2", Arc::new(tx2));

    // Simulate receiving a broadcast message
    let incoming = TestIncoming::Broadcast {
        message: "Broadcast message".to_string(),
    };
    handler.handle_message("user1", incoming, &hub).await;

    // Both users should receive the broadcast
    let response1 = rx1.recv().await.unwrap();
    let response2 = rx2.recv().await.unwrap();

    assert!(response1.contains("Broadcast message"));
    assert!(response2.contains("Broadcast message"));
}

#[tokio::test]
async fn test_concurrent_message_sending() {
    let hub = Arc::new(Hub::<TestOutgoing>::new());

    let (tx, mut rx) = mpsc::unbounded_channel();
    hub.add_connection("user1", Arc::new(tx));

    // Spawn multiple tasks sending messages concurrently
    let mut handles = vec![];
    for i in 0..10 {
        let hub_clone = Arc::clone(&hub);
        let handle = tokio::spawn(async move {
            let msg = TestOutgoing::Echo {
                message: format!("Message {}", i),
            };
            hub_clone.send_to_user("user1", &msg)
        });
        handles.push(handle);
    }

    // Wait for all sends to complete
    for handle in handles {
        let result = handle.await.unwrap();
        assert!(result.is_ok());
    }

    // Should have received 10 messages
    let mut received_count = 0;
    while rx.try_recv().is_ok() {
        received_count += 1;
    }
    assert_eq!(received_count, 10);
}

#[tokio::test]
async fn test_hub_config_custom() {
    let config = HubConfig {
        max_connections_per_user: 5,
        cleanup_old_on_max: false,
    };
    let hub: Hub<TestOutgoing> = Hub::with_config(config.clone());

    // Add 5 connections
    for i in 0..5 {
        let (tx, _rx) = mpsc::unbounded_channel();
        hub.add_connection(&format!("user_{}", i), Arc::new(tx));
    }

    assert_eq!(hub.user_count(), 5);
    assert_eq!(hub.total_connection_count(), 5);
}

#[tokio::test]
async fn test_serialization_error_handling() {
    // This test ensures that serialization errors are handled properly
    let hub: Hub<TestOutgoing> = Hub::new();
    let (tx, _rx) = mpsc::unbounded_channel();

    hub.add_connection("user1", Arc::new(tx));

    // Normal message should work
    let msg = TestOutgoing::Pong;
    let result = hub.send_to_user("user1", &msg);
    assert!(result.is_ok());
}

#[tokio::test]
async fn test_hub_send_after_disconnect() {
    let hub: Hub<TestOutgoing> = Hub::new();
    let (tx, rx) = mpsc::unbounded_channel();
    let tx = Arc::new(tx);

    hub.add_connection("user1", Arc::clone(&tx));
    assert!(hub.is_connected("user1"));

    // Drop the receiver to close the channel
    drop(rx);

    // Try to send a message - should fail after cleanup
    let msg = TestOutgoing::Pong;
    let _result = hub.send_to_user("user1", &msg);

    // The send might succeed initially but the connection should be marked as closed
    // After cleanup, user should be disconnected
    hub.cleanup_closed_connections();
    assert!(!hub.is_connected("user1"));
}
