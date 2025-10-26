use std::{
    collections::HashMap,
    sync::{Arc, RwLock},
};

use serde::Serialize;
use std::fmt;
use tokio::sync::mpsc;

pub type UserId = String;
pub type Tx = Arc<mpsc::UnboundedSender<String>>;

/// Configuration for the hub behavior
#[derive(Debug, Clone)]
pub struct HubConfig {
    /// Maximum number of simultaneous connections per user
    pub max_connections_per_user: usize,
    /// Whether to clean up old connections when max is reached
    pub cleanup_old_on_max: bool,
}

impl Default for HubConfig {
    fn default() -> Self {
        Self {
            max_connections_per_user: 2,
            cleanup_old_on_max: true,
        }
    }
}

/// Generic WebSocket hub for managing user connections
///
/// This hub manages multiple connections per user and provides
/// thread-safe message broadcasting capabilities.
#[derive(Debug)]
pub struct Hub<T>
where
    T: Serialize + Send + Sync + 'static,
{
    users: RwLock<HashMap<UserId, Vec<Tx>>>,
    config: HubConfig,
    _phantom: std::marker::PhantomData<T>,
}

impl<T> Hub<T>
where
    T: Serialize + Send + Sync + 'static,
{
    /// Create a new hub with default configuration
    pub fn new() -> Self {
        Self::with_config(HubConfig::default())
    }

    /// Create a new hub with custom configuration
    pub fn with_config(config: HubConfig) -> Self {
        Hub {
            users: RwLock::new(HashMap::new()),
            config,
            _phantom: std::marker::PhantomData,
        }
    }

    /// Add a new connection for a user
    ///
    /// If the user already has the maximum number of connections,
    /// the oldest connection will be removed if cleanup_old_on_max is true
    pub fn add_connection(&self, user_id: &str, tx: Tx) {
        let mut users = self.users.write().unwrap();
        let connections = users.entry(user_id.to_string()).or_default();

        if connections.len() >= self.config.max_connections_per_user
            && self.config.cleanup_old_on_max
        {
            connections.remove(0); // Remove the oldest connection
        }

        connections.push(tx);
    }

    /// Remove a specific connection for a user
    pub fn remove_connection(&self, user_id: &str, tx: &Tx) {
        let mut users = self.users.write().unwrap();
        if let Some(connections) = users.get_mut(user_id) {
            connections.retain(|conn| !Arc::ptr_eq(conn, tx));
            if connections.is_empty() {
                users.remove(user_id);
            }
        }
    }

    /// Check if a user has any active connections
    pub fn is_connected(&self, user_id: &str) -> bool {
        let users = self.users.read().unwrap();
        users.get(user_id).map_or(false, |conns| !conns.is_empty())
    }

    /// Get the number of active connections for a user
    pub fn connection_count(&self, user_id: &str) -> usize {
        let users = self.users.read().unwrap();
        users.get(user_id).map_or(0, |conns| conns.len())
    }

    /// Get the total number of users with active connections
    pub fn user_count(&self) -> usize {
        let users = self.users.read().unwrap();
        users.len()
    }

    /// Get the total number of active connections across all users
    pub fn total_connection_count(&self) -> usize {
        let users = self.users.read().unwrap();
        users.values().map(|conns| conns.len()).sum()
    }

    /// Send a message to all connections of a specific user
    ///
    /// Automatically cleans up closed connections
    pub fn send_to_user(&self, user_id: &str, message: &T) -> Result<usize, SendError> {
        let mut users = self.users.write().unwrap();

        if let Some(connections) = users.get_mut(user_id) {
            // Remove closed connections before sending
            connections.retain(|tx| !tx.is_closed());

            // If all connections are closed, remove user entry
            if connections.is_empty() {
                users.remove(user_id);
                return Err(SendError::UserNotConnected);
            }

            // Serialize message once
            let msg = serde_json::to_string(message)
                .map_err(|e| SendError::SerializationError(e.to_string()))?;

            let mut sent_count = 0;
            let mut failed_sends = Vec::new();

            // Send to all valid connections
            for (idx, tx) in connections.iter().enumerate() {
                match tx.send(msg.clone()) {
                    Ok(_) => sent_count += 1,
                    Err(e) => failed_sends.push((idx, e)),
                }
            }

            // Remove failed connections
            for (idx, _) in failed_sends.iter().rev() {
                connections.remove(*idx);
            }

            if connections.is_empty() {
                users.remove(user_id);
            }

            Ok(sent_count)
        } else {
            Err(SendError::UserNotConnected)
        }
    }

    /// Broadcast a message to all connections of all users
    ///
    /// Returns the number of users reached
    pub fn broadcast(&self, message: &T) -> Result<usize, SendError> {
        let msg = serde_json::to_string(message)
            .map_err(|e| SendError::SerializationError(e.to_string()))?;

        let mut users = self.users.write().unwrap();
        let mut users_reached = 0;

        users.retain(|_user_id, connections| {
            connections.retain(|tx| !tx.is_closed());

            if connections.is_empty() {
                return false;
            }

            let mut any_sent = false;
            for tx in connections.iter() {
                if tx.send(msg.clone()).is_ok() {
                    any_sent = true;
                }
            }

            if any_sent {
                users_reached += 1;
            }

            !connections.is_empty()
        });

        Ok(users_reached)
    }

    /// Send a message to specific users
    ///
    /// Returns the number of users that successfully received the message
    pub fn send_to_users(&self, user_ids: &[&str], message: &T) -> Result<usize, SendError> {
        let msg = serde_json::to_string(message)
            .map_err(|e| SendError::SerializationError(e.to_string()))?;

        let mut users = self.users.write().unwrap();
        let mut users_reached = 0;

        for user_id in user_ids {
            if let Some(connections) = users.get_mut(*user_id) {
                connections.retain(|tx| !tx.is_closed());

                if connections.is_empty() {
                    continue;
                }

                let mut any_sent = false;
                for tx in connections.iter() {
                    if tx.send(msg.clone()).is_ok() {
                        any_sent = true;
                    }
                }

                if any_sent {
                    users_reached += 1;
                }
            }
        }

        Ok(users_reached)
    }

    /// Clean up closed connections periodically
    ///
    /// This should be called periodically to remove stale connections
    pub fn cleanup_closed_connections(&self) -> usize {
        let mut users = self.users.write().unwrap();
        let mut cleaned = 0;

        users.retain(|_user_id, connections| {
            let before = connections.len();
            connections.retain(|tx| !tx.is_closed());
            cleaned += before - connections.len();
            !connections.is_empty()
        });

        cleaned
    }

    /// Get a list of all connected user IDs
    pub fn get_connected_users(&self) -> Vec<UserId> {
        let users = self.users.read().unwrap();
        users.keys().cloned().collect()
    }

    /// Disconnect all connections for a specific user
    pub fn disconnect_user(&self, user_id: &str) -> bool {
        let mut users = self.users.write().unwrap();
        users.remove(user_id).is_some()
    }

    /// Disconnect all users
    pub fn disconnect_all(&self) {
        let mut users = self.users.write().unwrap();
        users.clear();
    }
}

impl<T> Default for Hub<T>
where
    T: Serialize + Send + Sync + 'static,
{
    fn default() -> Self {
        Self::new()
    }
}

/// Errors that can occur when sending messages
#[derive(Debug, Clone)]
pub enum SendError {
    UserNotConnected,
    SerializationError(String),
}

impl fmt::Display for SendError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SendError::UserNotConnected => write!(f, "User is not connected"),
            SendError::SerializationError(msg) => write!(f, "Failed to serialize message: {}", msg),
        }
    }
}

impl std::error::Error for SendError {}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::Serialize;

    #[derive(Debug, Serialize, Clone)]
    struct TestMessage {
        content: String,
    }

    #[tokio::test]
    async fn test_hub_basic_operations() {
        let hub: Hub<TestMessage> = Hub::new();
        let (tx, _rx) = mpsc::unbounded_channel();
        let tx = Arc::new(tx);

        // Test adding connection
        hub.add_connection("user1", Arc::clone(&tx));
        assert!(hub.is_connected("user1"));
        assert_eq!(hub.connection_count("user1"), 1);
        assert_eq!(hub.user_count(), 1);

        // Test removing connection
        hub.remove_connection("user1", &tx);
        assert!(!hub.is_connected("user1"));
        assert_eq!(hub.user_count(), 0);
    }

    #[tokio::test]
    async fn test_max_connections() {
        let config = HubConfig {
            max_connections_per_user: 2,
            cleanup_old_on_max: true,
        };
        let hub: Hub<TestMessage> = Hub::with_config(config);

        let (tx1, _rx1) = mpsc::unbounded_channel();
        let (tx2, _rx2) = mpsc::unbounded_channel();
        let (tx3, _rx3) = mpsc::unbounded_channel();

        hub.add_connection("user1", Arc::new(tx1));
        hub.add_connection("user1", Arc::new(tx2));
        assert_eq!(hub.connection_count("user1"), 2);

        // Adding third should remove first
        hub.add_connection("user1", Arc::new(tx3));
        assert_eq!(hub.connection_count("user1"), 2);
    }

    #[tokio::test]
    async fn test_send_to_user() {
        let hub: Hub<TestMessage> = Hub::new();
        let (tx, mut rx) = mpsc::unbounded_channel();

        hub.add_connection("user1", Arc::new(tx));

        let msg = TestMessage {
            content: "Hello".to_string(),
        };

        let result = hub.send_to_user("user1", &msg);
        assert!(result.is_ok());
        assert_eq!(result.unwrap(), 1);

        // Verify message was received
        let received = rx.recv().await.unwrap();
        assert!(received.contains("Hello"));
    }

    #[tokio::test]
    async fn test_broadcast() {
        let hub: Hub<TestMessage> = Hub::new();
        let (tx1, mut rx1) = mpsc::unbounded_channel();
        let (tx2, mut rx2) = mpsc::unbounded_channel();

        hub.add_connection("user1", Arc::new(tx1));
        hub.add_connection("user2", Arc::new(tx2));

        let msg = TestMessage {
            content: "Broadcast".to_string(),
        };

        let result = hub.broadcast(&msg);
        assert!(result.is_ok());
        assert_eq!(result.unwrap(), 2);

        // Verify both users received
        let msg1 = rx1.recv().await.unwrap();
        let msg2 = rx2.recv().await.unwrap();
        assert!(msg1.contains("Broadcast"));
        assert!(msg2.contains("Broadcast"));
    }

    #[tokio::test]
    async fn test_cleanup_closed_connections() {
        let hub: Hub<TestMessage> = Hub::new();
        let (tx, rx) = mpsc::unbounded_channel();
        let tx = Arc::new(tx);

        hub.add_connection("user1", Arc::clone(&tx));
        assert_eq!(hub.connection_count("user1"), 1);

        // Drop receiver to close the channel
        drop(rx);

        // Cleanup should remove the closed connection
        let cleaned = hub.cleanup_closed_connections();
        assert_eq!(cleaned, 1);
        assert!(!hub.is_connected("user1"));
    }

    #[tokio::test]
    async fn test_disconnect_user() {
        let hub: Hub<TestMessage> = Hub::new();
        let (tx, _rx) = mpsc::unbounded_channel();

        hub.add_connection("user1", Arc::new(tx));
        assert!(hub.is_connected("user1"));

        let disconnected = hub.disconnect_user("user1");
        assert!(disconnected);
        assert!(!hub.is_connected("user1"));
    }

    #[tokio::test]
    async fn test_get_connected_users() {
        let hub: Hub<TestMessage> = Hub::new();
        let (tx1, _rx1) = mpsc::unbounded_channel();
        let (tx2, _rx2) = mpsc::unbounded_channel();

        hub.add_connection("user1", Arc::new(tx1));
        hub.add_connection("user2", Arc::new(tx2));

        let users = hub.get_connected_users();
        assert_eq!(users.len(), 2);
        assert!(users.contains(&"user1".to_string()));
        assert!(users.contains(&"user2".to_string()));
    }
}
