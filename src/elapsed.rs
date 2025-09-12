use std::collections::HashMap;
use std::time::{SystemTime, UNIX_EPOCH};
use serde::{Deserialize, Serialize};
use axum::{extract::Path, response::Json, http::StatusCode, extract::State};
use serde_json::{json, Value};
use tracing::info;
use crate::AppState;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ElapsedState {
    pub status: String, // 'hidden'|'running'|'stopped'
    pub start_at: Option<i64>,
    pub stopped_at: Option<i64>,
    pub prev_players: i32,
    pub kind: String,
}

impl ElapsedState {
    pub fn new() -> Self {
        Self {
            status: "hidden".to_string(),
            start_at: None,
            stopped_at: None,
            prev_players: 0,
            kind: "open".to_string(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReconcileRequest {
    pub players: i32,
    pub kind: String,
    pub source_ts: Option<i64>, // optional unix epoch seconds when snapshot was observed
}

pub fn current_timestamp() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

pub fn reconcile_elapsed_state(prev: Option<&ElapsedState>, snapshot: &ReconcileRequest, now: i64) -> ElapsedState {
    let timestamp = snapshot.source_ts.unwrap_or(now);
    let is_empty = snapshot.players == 0;
    
    let default_state = ElapsedState::new();
    let prev = prev.unwrap_or(&default_state);
    
    // Normalize kind to lowercase
    let kind = snapshot.kind.to_lowercase();
    
    // Cleared -> Closed (reset) - check this before empty logic
    if prev.kind == "cleared" && kind == "closed" {
        return ElapsedState {
            status: "hidden".to_string(),
            start_at: None,
            stopped_at: None,
            prev_players: snapshot.players,
            kind,
        };
    }
    
    // Any -> Empty
    if is_empty {
        if prev.status == "running" {
            // reset to hidden
            return ElapsedState {
                status: "hidden".to_string(),
                start_at: None,
                stopped_at: None,
                prev_players: 0,
                kind,
            };
        } else {
            // preserve stopped/hidden state but update prev_players and kind
            return ElapsedState {
                status: prev.status.clone(),
                start_at: prev.start_at,
                stopped_at: prev.stopped_at,
                prev_players: 0,
                kind,
            };
        }
    }
    
    // Empty -> Active (start)
    if prev.prev_players == 0 && snapshot.players > 0 && !matches!(kind.as_str(), "closed" | "cleared") {
        return ElapsedState {
            status: "running".to_string(),
            start_at: Some(timestamp),
            stopped_at: None,
            prev_players: snapshot.players,
            kind,
        };
    }
    
    // Boss -> Cleared (pause/stop)
    if kind == "cleared" && prev.status == "running" {
        return ElapsedState {
            status: "stopped".to_string(),
            start_at: prev.start_at,
            stopped_at: Some(timestamp),
            prev_players: snapshot.players,
            kind,
        };
    }
    
    // Preserve running/stopped on other updates
    ElapsedState {
        status: prev.status.clone(),
        start_at: prev.start_at,
        stopped_at: prev.stopped_at,
        prev_players: snapshot.players,
        kind,
    }
}

// Storage adapter using existing AppState
pub struct ElapsedStorage {
    // In-memory storage for elapsed states - in a real implementation this would be persisted
    states: std::sync::RwLock<HashMap<u64, ElapsedState>>,
}

impl ElapsedStorage {
    pub fn new() -> Self {
        Self {
            states: std::sync::RwLock::new(HashMap::new()),
        }
    }
    
    pub fn get(&self, dungeon_id: u64) -> Option<ElapsedState> {
        self.states.read().unwrap().get(&dungeon_id).cloned()
    }
    
    pub fn save(&self, dungeon_id: u64, state: ElapsedState) -> Result<(), String> {
        self.states.write().unwrap().insert(dungeon_id, state);
        Ok(())
    }
}

pub async fn get_elapsed_state(
    Path(id): Path<u64>,
    State(app_state): State<AppState>,
) -> (StatusCode, Json<Value>) {
    let guard = app_state.snapshot.read().unwrap();
    let dungeon = match guard.get(&id) {
        Some(d) => d,
        None => return (StatusCode::NOT_FOUND, Json(json!({"error": "dungeon not found"}))),
    };
    
    // Get current dungeon state info
    let players = dungeon.players.len() as i32;
    let kind = match dungeon.state {
        crate::DungeonState::Open => "open",
        crate::DungeonState::Cleared(_) => "cleared",
        crate::DungeonState::Closed(_) => "closed",
    };
    drop(guard);
    
    // Load from storage or derive from current dungeon state
    let elapsed_state = app_state.elapsed_storage.get(id).unwrap_or_else(|| {
        // No stored state, derive basic state from current dungeon data
        let status = if players > 0 && kind == "open" {
            "running"
        } else if kind == "cleared" {
            "stopped"
        } else {
            "hidden"
        };
        
        ElapsedState {
            status: status.to_string(),
            start_at: if status == "running" { Some(current_timestamp()) } else { None },
            stopped_at: None,
            prev_players: players,
            kind: kind.to_string(),
        }
    });
    
    let response = json!({
        "id": id.to_string(),
        "status": elapsed_state.status,
        "start_at": elapsed_state.start_at,
        "stopped_at": elapsed_state.stopped_at,
        "prev_players": elapsed_state.prev_players,
        "kind": elapsed_state.kind
    });
    
    (StatusCode::OK, Json(response))
}

pub async fn reconcile_elapsed(
    Path(id): Path<u64>,
    State(app_state): State<AppState>,
    Json(request): Json<ReconcileRequest>,
) -> (StatusCode, Json<Value>) {
    let guard = app_state.snapshot.read().unwrap();
    if !guard.contains_key(&id) {
        return (StatusCode::NOT_FOUND, Json(json!({"error": "dungeon not found"})));
    }
    drop(guard);
    
    let now = current_timestamp();
    
    // Load previous state from storage
    let prev_state = app_state.elapsed_storage.get(id);
    let new_state = reconcile_elapsed_state(prev_state.as_ref(), &request, now);
    
    // Save to storage
    if let Err(e) = app_state.elapsed_storage.save(id, new_state.clone()) {
        tracing::error!("failed to save elapsed state for dungeon {}: {}", id, e);
        return (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({"error": "failed to save state"})));
    }
    
    info!("reconcile dungeon {} state transition: prev={:?} -> new={:?}", id, prev_state, new_state);
    
    let response = json!({
        "id": id.to_string(),
        "status": new_state.status,
        "start_at": new_state.start_at,
        "stopped_at": new_state.stopped_at,
        "prev_players": new_state.prev_players,
        "kind": new_state.kind
    });
    
    (StatusCode::OK, Json(response))
}

#[cfg(test)]
mod tests {
    use super::*;
    
    #[test]
    fn test_empty_to_active_start() {
        let prev = ElapsedState::new();
        let snapshot = ReconcileRequest {
            players: 2,
            kind: "open".to_string(),
            source_ts: Some(1694170496),
        };
        
        let result = reconcile_elapsed_state(Some(&prev), &snapshot, 1694170496);
        
        assert_eq!(result.status, "running");
        assert_eq!(result.start_at, Some(1694170496));
        assert_eq!(result.stopped_at, None);
        assert_eq!(result.prev_players, 2);
        assert_eq!(result.kind, "open");
    }
    
    #[test]
    fn test_running_to_empty_reset() {
        let prev = ElapsedState {
            status: "running".to_string(),
            start_at: Some(1694170496),
            stopped_at: None,
            prev_players: 2,
            kind: "open".to_string(),
        };
        let snapshot = ReconcileRequest {
            players: 0,
            kind: "open".to_string(),
            source_ts: Some(1694170600),
        };
        
        let result = reconcile_elapsed_state(Some(&prev), &snapshot, 1694170600);
        
        assert_eq!(result.status, "hidden");
        assert_eq!(result.start_at, None);
        assert_eq!(result.stopped_at, None);
        assert_eq!(result.prev_players, 0);
    }
    
    #[test]
    fn test_running_to_cleared_stop() {
        let prev = ElapsedState {
            status: "running".to_string(),
            start_at: Some(1694170496),
            stopped_at: None,
            prev_players: 2,
            kind: "open".to_string(),
        };
        let snapshot = ReconcileRequest {
            players: 2,
            kind: "cleared".to_string(),
            source_ts: Some(1694170812),
        };
        
        let result = reconcile_elapsed_state(Some(&prev), &snapshot, 1694170812);
        
        assert_eq!(result.status, "stopped");
        assert_eq!(result.start_at, Some(1694170496));
        assert_eq!(result.stopped_at, Some(1694170812));
        assert_eq!(result.prev_players, 2);
        assert_eq!(result.kind, "cleared");
    }
    
    #[test]
    fn test_cleared_to_closed_reset() {
        let prev = ElapsedState {
            status: "stopped".to_string(),
            start_at: Some(1694170496),
            stopped_at: Some(1694170812),
            prev_players: 2,
            kind: "cleared".to_string(),
        };
        let snapshot = ReconcileRequest {
            players: 0,
            kind: "closed".to_string(),
            source_ts: Some(1694170900),
        };
        
        let result = reconcile_elapsed_state(Some(&prev), &snapshot, 1694170900);
        
        assert_eq!(result.status, "hidden");
        assert_eq!(result.start_at, None);
        assert_eq!(result.stopped_at, None);
        assert_eq!(result.prev_players, 0);
        assert_eq!(result.kind, "closed");
    }
}