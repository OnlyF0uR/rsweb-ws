# rsweb-ws

A flexible, production-ready WebSocket connection hub for Rust that manages multiple concurrent connections per user with customizable message handlers and lifecycle callbacks.

## Features

- **Multi-connection per user**: Support multiple simultaneous connections per user with configurable limits
- **Generic message types**: Define your own incoming and outgoing message types using Serde
- **Customizable handlers**: Implement your own message processing and event handling logic
- **Thread-safe**: Built with Arc and RwLock for safe concurrent access
- **Warp integration**: Seamless integration with Warp WebSocket connections
- **Automatic cleanup**: Periodic cleanup of closed connections
- **Broadcasting**: Send messages to specific users, multiple users, or all connected users
- **Type-safe**: Fully type-safe message handling with compile-time guarantees
- **Production-ready**: Comprehensive error handling and connection management

## Installation

Add this to your `Cargo.toml`:

```toml
[dependencies]
rsweb-ws = "0.1"
tokio = { version = "1", features = ["full"] }
warp = { version = "0.4", features = ["server", "websocket"] }
serde = { version = "1.0", features = ["derive"] }
serde_json = "1.0"
async-trait = "0.1"
```

## Quick Start

Here's a minimal example to get you started:

```rust
use rsweb_ws::{Hub, MessageHandler, ConnectionHandler, handle_client_connection};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use warp::Filter;

// 1. Define your message types
#[derive(Debug, Deserialize)]
#[serde(tag = "type")]
enum IncomingMessage {
    Ping,
    Echo { message: String },
}

#[derive(Debug, Serialize, Clone)]
#[serde(tag = "type")]
enum OutgoingMessage {
    Pong,
    Echo { message: String },
}

// 2. Implement your message handler
struct MyHandler;

#[async_trait]
impl MessageHandler for MyHandler {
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
                let _ = hub.send_to_user(user_id, &OutgoingMessage::Pong);
            }
            IncomingMessage::Echo { message } => {
                let _ = hub.send_to_user(user_id, &OutgoingMessage::Echo { message });
            }
        }
    }
}

#[async_trait]
impl ConnectionHandler for MyHandler {}

// 3. Set up your WebSocket server
#[tokio::main]
async fn main() {
    let hub = Arc::new(Hub::new());
    let handler = Arc::new(MyHandler);

    let ws_route = warp::path("ws")
        .and(warp::ws())
        .map(move |ws: warp::ws::Ws| {
            let hub = Arc::clone(&hub);
            let handler = Arc::clone(&handler);
            ws.on_upgrade(move |socket| {
                handle_client_connection(socket, "user123".to_string(), hub, handler)
            })
        });

    warp::serve(ws_route).run(([127, 0, 0, 1], 3030)).await;
}
```

## Detailed Usage

### 1. Define Your Message Types

Your message types need to implement `Serialize` (for outgoing) and `Deserialize` (for incoming):

```rust
use serde::{Deserialize, Serialize};

#[derive(Debug, Deserialize)]
#[serde(tag = "type", content = "data")]
pub enum IncomingMessage {
    Ping,
    SendMessage {
        chat_id: String,
        content: String,
    },
    JoinRoom {
        room: String,
    },
}

#[derive(Debug, Serialize, Clone)]
#[serde(tag = "type", content = "data")]
pub enum OutgoingMessage {
    Pong,
    NewMessage {
        chat_id: String,
        user_id: String,
        content: String,
        timestamp: u64,
    },
    Error {
        message: String,
    },
}
```

### 2. Implement Message and Connection Handlers

Implement the `MessageHandler` trait to process incoming messages:

```rust
use async_trait::async_trait;
use rsweb_ws::{MessageHandler, ConnectionHandler, Hub};
use std::sync::Arc;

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
                let _ = hub.send_to_user(user_id, &OutgoingMessage::Pong);
            }
            IncomingMessage::SendMessage { chat_id, content } => {
                // Validate and process the message
                if content.len() > 5000 {
                    let _ = hub.send_to_user(user_id, &OutgoingMessage::Error {
                        message: "Message too long".to_string(),
                    });
                    return;
                }

                // Broadcast to other users, save to database, etc.
                let msg = OutgoingMessage::NewMessage {
                    chat_id,
                    user_id: user_id.to_string(),
                    content,
                    timestamp: std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .unwrap()
                        .as_secs(),
                };
                let _ = hub.broadcast(&msg);
            }
            IncomingMessage::JoinRoom { room } => {
                println!("User {} joined room {}", user_id, room);
                // Handle room joining logic
            }
        }
    }

    async fn handle_parse_error(&self, user_id: &str, error: &str, raw_message: &str) {
        eprintln!("Parse error from {}: {}", user_id, error);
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
        eprintln!("⚠ Error for user {}: {}", user_id, error);
    }
}
```

### 3. Configure the Hub

Create a hub with custom configuration:

```rust
use rsweb_ws::{Hub, HubConfig};
use std::sync::Arc;

let config = HubConfig {
    max_connections_per_user: 3,  // Allow up to 3 simultaneous connections
    cleanup_old_on_max: true,     // Remove oldest when max is reached
};

let hub = Arc::new(Hub::with_config(config));
```

### 4. Set Up Automatic Cleanup

Periodically clean up closed connections:

```rust
let hub_cleanup = Arc::clone(&hub);
tokio::spawn(async move {
    let mut interval = tokio::time::interval(std::time::Duration::from_secs(60));
    loop {
        interval.tick().await;
        let cleaned = hub_cleanup.cleanup_closed_connections();
        if cleaned > 0 {
            println!("Cleaned up {} closed connections", cleaned);
        }
    }
});
```

### 5. Integrate with Warp

Create a WebSocket endpoint:

```rust
use warp::Filter;
use rsweb_ws::handle_client_connection;

let hub = Arc::new(Hub::new());
let handler = Arc::new(ChatHandler);

let ws_route = warp::path("ws")
    .and(warp::ws())
    .and(warp::query::<std::collections::HashMap<String, String>>())
    .map(move |ws: warp::ws::Ws, params: std::collections::HashMap<String, String>| {
        let hub = Arc::clone(&hub);
        let handler = Arc::clone(&handler);
        
        let user_id = params
            .get("user_id")
            .cloned()
            .unwrap_or_else(|| "anonymous".to_string());

        ws.on_upgrade(move |socket| {
            handle_client_connection(socket, user_id, hub, handler)
        })
    });

warp::serve(ws_route).run(([127, 0, 0, 1], 3030)).await;
```

## Hub API Reference

### Sending Messages

```rust
// Send to a specific user (all their connections)
hub.send_to_user("user123", &message)?;

// Send to multiple users
hub.send_to_users(&["user1", "user2", "user3"], &message)?;

// Broadcast to all connected users
hub.broadcast(&message)?;
```

### Connection Management

```rust
// Check if a user is connected
if hub.is_connected("user123") {
    println!("User is online");
}

// Get connection count for a user
let count = hub.connection_count("user123");

// Get all connected user IDs
let users = hub.get_connected_users();

// Disconnect a specific user
hub.disconnect_user("user123");

// Disconnect all users
hub.disconnect_all();
```

### Statistics

```rust
// Get total number of connected users
let user_count = hub.user_count();

// Get total number of active connections
let connection_count = hub.total_connection_count();
```

## Message Format Examples

### Client to Server (Incoming)

```json
{
  "type": "Ping"
}
```

```json
{
  "type": "SendMessage",
  "data": {
    "chatId": "room123",
    "content": "Hello, everyone!"
  }
}
```

### Server to Client (Outgoing)

```json
{
  "type": "Pong"
}
```

```json
{
  "type": "NewMessage",
  "data": {
    "chatId": "room123",
    "userId": "alice",
    "content": "Hello, everyone!",
    "timestamp": 1704067200
  }
}
```

## Advanced Features

### Custom Connection Limits

```rust
let config = HubConfig {
    max_connections_per_user: 5,
    cleanup_old_on_max: true,
};
let hub = Hub::with_config(config);
```

### Combining Handlers

```rust
use tokio_socket_hub::CombinedHandler;

let message_handler = MyMessageHandler;
let connection_handler = MyConnectionHandler;

let combined = CombinedHandler::new(message_handler, connection_handler);
let handler = Arc::new(combined);
```

### Error Handling

All send operations return a `Result<usize, SendError>`:

```rust
match hub.send_to_user(user_id, &message) {
    Ok(count) => println!("Message sent to {} connections", count),
    Err(SendError::UserNotConnected) => {
        println!("User is not connected");
    }
    Err(SendError::SerializationError(e)) => {
        eprintln!("Failed to serialize message: {}", e);
    }
}
```

## Testing

The library includes comprehensive tests. Run them with:

```bash
cargo test
```

Run the example chat server:

```bash
cargo run --example chat_server
```

Then connect with a WebSocket client:

```
ws://127.0.0.1:3030/ws?user_id=alice
```

Send test messages:

```json
{"type":"Ping"}
{"type":"SendMessage","data":{"chatId":"lobby","content":"Hello!"}}
{"type":"JoinRoom","data":{"room":"general"}}
```

## Performance Considerations

- The hub uses `RwLock` for connection management, optimized for read-heavy workloads
- Messages are serialized once and cloned for multiple connections
- Automatic cleanup of closed connections prevents memory leaks
- Arc-based reference counting for efficient memory management
- Custom error handling without external dependencies for minimal overhead

## Thread Safety

All operations are thread-safe and can be called from multiple tasks concurrently:

```rust
// Safe to call from multiple tasks
let hub = Arc::new(Hub::new());
let hub1 = Arc::clone(&hub);
let hub2 = Arc::clone(&hub);

tokio::spawn(async move {
    hub1.send_to_user("user1", &message);
});

tokio::spawn(async move {
    hub2.broadcast(&message);
});
```

## License

This project is dual-licensed under MIT OR Apache-2.0.

## Contributing

Contributions are welcome! Please feel free to submit a Pull Request.

## Examples

Check the `examples/` directory for complete working examples:

- `chat_server.rs` - Full-featured chat server with multiple message types