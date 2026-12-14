use std::collections::HashMap;

use serde::Serialize;
use tokio::sync::{broadcast, RwLock};

use crate::room_access::ViewerIdentity;

const ROOM_EVENT_CAPACITY: usize = 256;

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum RoomEvent {
    ViewerCount {
        count: usize,
    },
    Danmaku {
        id: String,
        sender: ViewerIdentity,
        content: String,
        sent_at: String,
    },
}

pub struct LiveHub {
    rooms: RwLock<HashMap<String, RoomState>>,
}

struct RoomState {
    clients: HashMap<String, String>,
    viewer_sessions: HashMap<String, usize>,
    events: broadcast::Sender<RoomEvent>,
}

impl RoomState {
    fn new() -> Self {
        let (events, _) = broadcast::channel(ROOM_EVENT_CAPACITY);
        Self {
            clients: HashMap::new(),
            viewer_sessions: HashMap::new(),
            events,
        }
    }

    fn viewer_count(&self) -> usize {
        self.viewer_sessions.len()
    }

    fn remove_viewer_session(&mut self, viewer_key: &str) {
        if let Some(sessions) = self.viewer_sessions.get_mut(viewer_key) {
            *sessions -= 1;
            if *sessions == 0 {
                self.viewer_sessions.remove(viewer_key);
            }
        }
    }

    fn broadcast_viewer_change(&self, previous: usize) -> usize {
        let count = self.viewer_count();
        if count != previous {
            let _ = self.events.send(RoomEvent::ViewerCount { count });
        }
        count
    }
}

impl LiveHub {
    pub fn new() -> Self {
        Self {
            rooms: RwLock::new(HashMap::new()),
        }
    }

    pub async fn viewer_count(&self, stream_id: &str) -> usize {
        self.rooms
            .read()
            .await
            .get(stream_id)
            .map(RoomState::viewer_count)
            .unwrap_or(0)
    }

    pub async fn viewer_counts(&self, stream_ids: &[String]) -> HashMap<String, usize> {
        let rooms = self.rooms.read().await;
        stream_ids
            .iter()
            .map(|stream_id| {
                let count = rooms
                    .get(stream_id)
                    .map(RoomState::viewer_count)
                    .unwrap_or(0);
                (stream_id.clone(), count)
            })
            .collect()
    }

    pub async fn play(&self, stream_id: &str, client_id: &str, viewer_key: &str) -> usize {
        let mut rooms = self.rooms.write().await;
        let room = rooms
            .entry(stream_id.to_string())
            .or_insert_with(RoomState::new);
        let previous_count = room.viewer_count();
        if let Some(previous) = room
            .clients
            .insert(client_id.to_string(), viewer_key.to_string())
        {
            if previous == viewer_key {
                return previous_count;
            }
            room.remove_viewer_session(&previous);
        }
        *room
            .viewer_sessions
            .entry(viewer_key.to_string())
            .or_default() += 1;
        room.broadcast_viewer_change(previous_count)
    }

    pub async fn stop(&self, stream_id: &str, client_id: &str) -> usize {
        let mut rooms = self.rooms.write().await;
        let Some(room) = rooms.get_mut(stream_id) else {
            return 0;
        };
        let previous_count = room.viewer_count();
        let Some(viewer_key) = room.clients.remove(client_id) else {
            return previous_count;
        };
        room.remove_viewer_session(&viewer_key);
        let count = room.broadcast_viewer_change(previous_count);
        if count == 0 && room.events.receiver_count() == 0 {
            rooms.remove(stream_id);
        }
        count
    }

    pub async fn clear_stream(&self, stream_id: &str) {
        let mut rooms = self.rooms.write().await;
        let Some(room) = rooms.get_mut(stream_id) else {
            return;
        };
        if room.events.receiver_count() == 0 {
            rooms.remove(stream_id);
            return;
        }
        let previous_count = room.viewer_count();
        room.clients.clear();
        room.viewer_sessions.clear();
        room.broadcast_viewer_change(previous_count);
    }

    pub async fn subscribe(&self, stream_id: &str) -> (usize, broadcast::Receiver<RoomEvent>) {
        let mut rooms = self.rooms.write().await;
        let room = rooms
            .entry(stream_id.to_string())
            .or_insert_with(RoomState::new);
        (room.viewer_count(), room.events.subscribe())
    }

    pub async fn broadcast_danmaku(&self, stream_id: &str, event: RoomEvent) {
        let event_sender = self
            .rooms
            .read()
            .await
            .get(stream_id)
            .map(|room| room.events.clone());

        if let Some(event_sender) = event_sender {
            let _ = event_sender.send(event);
        }
    }
}

impl Default for LiveHub {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use tokio::sync::broadcast::error::TryRecvError;

    use super::{LiveHub, RoomEvent};

    fn expect_viewer_count(
        receiver: &mut tokio::sync::broadcast::Receiver<RoomEvent>,
        count: usize,
    ) {
        assert_eq!(
            receiver
                .try_recv()
                .expect("viewer count event should be sent"),
            RoomEvent::ViewerCount { count }
        );
    }

    #[tokio::test]
    async fn changing_a_clients_viewer_updates_refcounts_and_only_broadcasts_final_count() {
        let hub = LiveHub::new();
        let (_, mut receiver) = hub.subscribe("room").await;

        hub.play("room", "client-a", "viewer-a").await;
        expect_viewer_count(&mut receiver, 1);
        assert_eq!(hub.play("room", "client-a", "viewer-b").await, 1);
        assert_eq!(receiver.try_recv(), Err(TryRecvError::Empty));

        assert_eq!(hub.play("room", "client-b", "viewer-a").await, 2);
        expect_viewer_count(&mut receiver, 2);
        assert_eq!(receiver.try_recv(), Err(TryRecvError::Empty));

        assert_eq!(hub.stop("room", "client-b").await, 1);
        expect_viewer_count(&mut receiver, 1);
        assert_eq!(hub.stop("room", "client-a").await, 0);
        expect_viewer_count(&mut receiver, 0);
    }
}
