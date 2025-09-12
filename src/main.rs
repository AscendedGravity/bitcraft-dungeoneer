mod config;
mod data;
mod elapsed;
use crate::{config::*, data::*, elapsed::*};

use std::collections::HashMap as StdHashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use bindings::region::{DbConnection, DbUpdate, EnemyType, SubscriptionHandle};
use bindings::sdk::{DbContext, IntoQueries, SubscriptionHandle as SdkSubscriptionHandle};
use hashbrown::{HashMap, HashSet};
use itertools::Itertools;
use serde_json::{json, Value};
use tokio::sync::{mpsc::{unbounded_channel, UnboundedReceiver}, watch::{channel, Receiver, Sender}};
use tokio::time::timeout;
use tokio::task::JoinHandle;
use tokio::time::sleep;
use tracing::{error, info};
use axum::{Router, routing::get, extract::Path, response::Json, http::StatusCode};
use std::sync::RwLock;

#[derive(Debug, Clone, Copy)]
enum DungeonState { Open, Cleared(u64), Closed(u64) }
#[derive(Debug, Clone)]
enum BossState { Alive(u64, bool), Dead(Vec<String>) }
#[derive(Debug, Clone)]
struct Dungeon {
    loc: [i32; 2],
    state: DungeonState,
    players: HashSet<String>,
    boss: BossState,
}
type DungeonMap = HashMap<u64, Dungeon>;

#[derive(Clone)]
struct AppState {
    // latest snapshot of dungeons
    snapshot: Arc<RwLock<DungeonMap>>,
    entity_name: StdHashMap<u64, String>,
    // per-dungeon recent contributions (most-recent-first), each entry is a Value::Array of contributions
    contrib_cache: Arc<RwLock<StdHashMap<u64, Vec<Value>>>>,
    // elapsed state storage
    elapsed_storage: Arc<ElapsedStorage>,
}

impl DungeonState {
    pub fn title(&self, active: bool, boss: bool) -> String {
        match self {
            DungeonState::Open if boss => "boss fight!".to_string(),
            DungeonState::Open if active => "active!".to_string(),
            DungeonState::Open => "open!".to_string(),
            DungeonState::Cleared(ts) => format!("clear, closing <t:{}:R>", ts / 1000),
            DungeonState::Closed(ts) => format!("closed, opening <t:{}:R>", ts / 1000),
        }
    }
    pub fn color(&self, active: bool, boss: bool) -> i32 {
        match self {
            DungeonState::Open if boss => 14364802,  // #db3082
            DungeonState::Open if active => 5814783, // #58b9ff
            DungeonState::Open => 8107618,           // #7bb662
            DungeonState::Cleared(_) => 16765697,    // #ffd301
            DungeonState::Closed(_) => 14032671,     // #d61f1f
        }
    }
}
impl Dungeon {
    fn skip_message(&self) -> bool {
        matches!(self.state, DungeonState::Cleared(_)) && !matches!(self.boss, BossState::Dead(_))
    }
}

#[derive(Debug, Clone, PartialEq)]
struct Message {
    title: String,
    description: Option<String>,
    color: i32,
}
impl Message {
    pub fn for_dungeon(name: String, state: &Dungeon) -> Self {
        let boss = matches!(&state.boss, BossState::Alive(_, true));
        let active = !state.players.is_empty();

        Self {
            title: format!("{} `[{}N {}E]` - {}", name, state.loc[1] / 3, state.loc[0] / 3,
                           state.state.title(active, boss)),
            description: match (&state.boss, &state.state, active) {
                (BossState::Dead(contrib), DungeonState::Cleared(_), _) =>
                    Some(format!("**`Player                   Contribution         `**\n{}", contrib.iter().join("\n"))),
                (_, _, true) =>
                    Some(format!("current players: `{}`", state.players.iter().join("`, `"))),
                _ =>
                    None,
            },
            color: state.state.color(active, boss),
        }
    }
    pub fn as_json(&self) -> Value {
        match self.description {
            Some(ref d) =>
                json!({"title": self.title, "description": d}),
            None =>
                json!({"title": self.title})
        }
    }

    /// JSON used for posting to the webhook (includes color)
    pub fn as_webhook_json(&self) -> Value {
        match self.description {
            Some(ref d) =>
                json!({"title": self.title, "description": d, "color": self.color}),
            None =>
                json!({"title": self.title, "color": self.color})
        }
    }
}

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt::init();

    let config = match Config::from("config.json") {
        Err(e) => {
            error!("failed to parse configuration file: {:#?}", e);
            return
        }
        Ok(c) if c.is_empty() => {
            error!("please fill out the configuration file (config.json)!");
            return
        },
        Ok(c) => c,
    };

    let (tx_post, rx_post) = channel(Default::default());

    // shared snapshot for the HTTP server
    let snapshot: Arc<RwLock<DungeonMap>> = Arc::new(RwLock::new(HashMap::new()));
    let contrib_cache: Arc<RwLock<StdHashMap<u64, Vec<Value>>>> = Arc::new(RwLock::new(StdHashMap::new()));
    let elapsed_storage = Arc::new(ElapsedStorage::new());
    let app_state = AppState { 
        snapshot: snapshot.clone(), 
        entity_name: config.entity_name(), 
        contrib_cache: contrib_cache.clone(),
        elapsed_storage: elapsed_storage.clone(),
    };

    // spawn the poster task once (it listens to snapshot updates via watch::Receiver)
    let poster_handle = tokio::spawn({
        let rx_post = rx_post.clone();
        let webhook = config.webhook_url();
        let entity_name = app_state.entity_name.clone();
        async move { post(rx_post, webhook, entity_name).await }
    });

    // spawn HTTP server
    let app = Router::new()
        .route("/dungeondetails", get(list_dungeons))
        .route("/dungeondetails/:id", get(get_dungeon))
        .route("/dungeondetails/:id/contrib", get(get_contribs))
        .route("/dungeondetails/:id/elapsed", get(get_elapsed_state))
        .route("/dungeondetails/:id/elapsed/reconcile", axum::routing::post(reconcile_elapsed))
        .with_state(app_state.clone());

    // spawn HTTP server, bind address comes from configuration (defaults to 127.0.0.1:3030)
    let bind_addr = config.bind();
    let server = tokio::spawn(async move {
        let listener = tokio::net::TcpListener::bind(&bind_addr).await.unwrap();
        let addr = listener.local_addr().unwrap();
        info!("starting http server on {}", addr);
        axum::serve(listener, app).await.unwrap();
    });

    // forward snapshots from poster receiver to shared state
    let snapshot_task = tokio::spawn(async move {
        let mut rx = rx_post;
        while let Ok(()) = rx.changed().await {
            let map = rx.borrow().clone();
            // update snapshot
            if let Ok(mut guard) = snapshot.write() {
                *guard = map.clone();
            }

            // also update contrib cache: for each dungeon, if boss is Dead, push the contributions
            // as an object with a timestamp and the contributions array
            if let Ok(mut cache) = contrib_cache.write() {
                for (id, d) in map.iter() {
                    if let BossState::Dead(ref vec) = d.boss {
                        // parse each string into either structured object (player, percent) or raw string
                        let mut arr = Vec::new();
                        for s in vec.iter() {
                            let parts: Vec<&str> = s.split('`').collect();
                            if parts.len() >= 4 {
                                let name = parts[1].to_string();
                                let pct_str = parts[3].trim_end_matches('%').to_string();
                                if let Ok(pct) = pct_str.parse::<f32>() {
                                    let mut m = serde_json::Map::new();
                                    m.insert("player".to_string(), json!(name));
                                    m.insert("percent".to_string(), json!(pct));
                                    arr.push(Value::Object(m));
                                    continue;
                                }
                            }
                            arr.push(Value::String(s.clone()));
                        }

                        let entry = cache.entry(*id).or_insert_with(Vec::new);

                        // build contributions Value and only insert if it differs from the most-recent
                        let new_contribs = Value::Array(arr);
                        let should_insert = entry.first().map_or(true, |v| {
                            match v {
                                Value::Object(m) => m.get("contributions").map_or(true, |c| *c != new_contribs),
                                _ => true,
                            }
                        });

                        if should_insert {
                            // timestamp in milliseconds since UNIX_EPOCH
                            let ts = SystemTime::now().duration_since(UNIX_EPOCH)
                                .map(|d| d.as_millis() as u64)
                                .unwrap_or(0);

                            let mut obj = serde_json::Map::new();
                            obj.insert("ts".to_string(), json!(ts));
                            obj.insert("contributions".to_string(), new_contribs.clone());

                            entry.insert(0, Value::Object(obj));
                            if entry.len() > 5 { entry.pop(); }
                        }
                    }
                }
            }
        }
    });

    // reconnection loop: try to build and run a DB connection; when it stops, retry with backoff
    let shutdown_flag = Arc::new(AtomicBool::new(false));
    // ctrl-c watcher to set shutdown flag
    {
        let shutdown = shutdown_flag.clone();
        tokio::spawn(async move {
            let _ = tokio::signal::ctrl_c().await;
            shutdown.store(true, Ordering::SeqCst);
        });
    }

    let mut consecutive_failures: u32 = 0;
    let base_backoff = Duration::from_secs(1);
    let max_backoff = Duration::from_secs(300); // 5 minutes

    // run the connect/reconnect loop until shutdown
    while !shutdown_flag.load(Ordering::SeqCst) {
        // create a fresh channel for this connection
        let (tx, rx) = unbounded_channel();

        match DbConnection::builder()
            .configure(&config)
            .with_channel(tx)
            .with_light_mode(true)
            .on_connect(|_, _, _| info!("connected!"))
            .on_disconnect(|_, _| info!("disconnected!"))
            .build()
        {

            Ok(c) => {
                let ctx = Arc::new(c);
                // reset failure counter on successful build
                consecutive_failures = 0;

                // spawn DB exec and consumer tasks for this connection
                let (exec, consumer) = spawn_threads(&ctx, rx, tx_post.clone(), elapsed_storage.clone());

                // wait for the exec (run_async) to finish or for shutdown
                tokio::select! {
                    _ = exec => {
                        info!("db exec task finished, attempting reconnect");
                    }
                    _ = async {
                        while !shutdown_flag.load(Ordering::SeqCst) { tokio::time::sleep(Duration::from_millis(100)).await; }
                    } => {
                        info!("shutdown requested, disconnecting db connection");
                    }
                }

                // ensure we disconnect and give other tasks a moment to finish
                let _ = ctx.disconnect();
                let _ = timeout(Duration::from_secs(5), consumer).await;

                // increment failure count (this counts interruptions between successful running periods)
                consecutive_failures = consecutive_failures.saturating_add(1);
                let shift = consecutive_failures.saturating_sub(1) as u32;
                let multiplier = if shift >= 63 { u64::MAX } else { 1u64 << shift };
                let backoff_secs = base_backoff.as_secs().saturating_mul(multiplier);
                let backoff = std::cmp::min(max_backoff, Duration::from_secs(backoff_secs));
                info!("reconnect backoff: {:?}", backoff);
                tokio::time::sleep(backoff).await;
            }
            Err(e) => {
                error!("failed to build db connection: {:#?}", e);
                consecutive_failures = consecutive_failures.saturating_add(1);
                let shift = consecutive_failures.saturating_sub(1) as u32;
                let multiplier = if shift >= 63 { u64::MAX } else { 1u64 << shift };
                let backoff_secs = base_backoff.as_secs().saturating_mul(multiplier);
                let backoff = std::cmp::min(max_backoff, Duration::from_secs(backoff_secs));
                info!("connect backoff: {:?}", backoff);
                tokio::time::sleep(backoff).await;
            }
        }
    }

    // final shutdown: wait briefly for poster/server/snapshot to finish
    let _ = timeout(Duration::from_secs(5), poster_handle).await;
    let _ = timeout(Duration::from_secs(5), server).await;
    let _ = timeout(Duration::from_secs(5), snapshot_task).await;
}

async fn post(mut rx: Receiver<DungeonMap>, webhook_url: String, entity_name: StdHashMap<u64, String>) {
    let client = reqwest::Client::new();
    let mut last = HashMap::new(); // last sent message per dungeon

    while let Ok(()) = rx.changed().await {
        let mut post = Vec::new();
        sleep(Duration::from_millis(500)).await;

        for (id, dungeon) in rx.borrow_and_update().iter() {
            if dungeon.skip_message() {continue}

            let name = entity_name.get(&id).map_or("Dungeon".to_string(), |n| n.clone());
            let msg = Message::for_dungeon(name, dungeon);

            if last.get(id).is_none_or(|m| *m != msg) {
                post.push(msg.as_webhook_json());
                last.insert(*id, msg);
            }
        }

        if webhook_url.is_empty() {
            if post.is_empty() { info!("received event, no update")}
            for e in post { info!("update: {:?}", e) }
            continue;
        }

        info!("update: {} dungeons", post.len());
        if post.is_empty() {continue}

        let payload = json!({"embeds": post});
        let response = client
            .post(&webhook_url)
            .header("Content-Type", "application/json")
            .body(payload.to_string())
            .send()
            .await;

        match response {
            Ok(response) if !response.status().is_success() => {
                error!("failed to post event: {:#?}", response);
            }
            Err(e) => {
                error!("failed to post event: {:#?}", e);
            }
            _ => {}
        }
    }
}

async fn list_dungeons(axum::extract::State(state): axum::extract::State<AppState>) -> Json<Value> {
    let guard = state.snapshot.read().unwrap();
    let mut list = serde_json::Map::new();
    for (id, d) in guard.iter() {
        let name = state.entity_name.get(id).map_or("Dungeon".to_string(), |n| n.clone());
        let msg = Message::for_dungeon(name, d);
        match msg.as_json() {
            Value::Object(mut m) => { m.remove("color"); list.insert(id.to_string(), Value::Object(m)); }
            other => { list.insert(id.to_string(), other); }
        }
    }
    Json(Value::Object(list))
}

async fn get_dungeon(Path(id): Path<u64>, axum::extract::State(state): axum::extract::State<AppState>) -> (StatusCode, Json<Value>) {
    let guard = state.snapshot.read().unwrap();
    if let Some(d) = guard.get(&id) {
        let name = state.entity_name.get(&id).map_or("Dungeon".to_string(), |n| n.clone());
        let msg = Message::for_dungeon(name, d);

        // take the embed/message object and add a separate `players` array and a `state` object for this endpoint
        let mut obj = match msg.as_json() {
            Value::Object(m) => m,
            _ => serde_json::Map::new(),
        };

        // players list
        let players = d.players.iter().cloned().collect::<Vec<String>>();
        obj.insert("players".to_string(), Value::Array(players.into_iter().map(Value::String).collect()));

        // state object: kind, optional ts, title, color
        let boss_flag = matches!(&d.boss, BossState::Alive(_, true));
        let active = !d.players.is_empty();
        let mut state_map = serde_json::Map::new();
        match d.state {
            DungeonState::Open => {
                state_map.insert("kind".to_string(), json!("Open"));
            }
            DungeonState::Cleared(ts) => {
                state_map.insert("kind".to_string(), json!("Cleared"));
                state_map.insert("ts".to_string(), json!(ts));
            }
            DungeonState::Closed(ts) => {
                state_map.insert("kind".to_string(), json!("Closed"));
                state_map.insert("ts".to_string(), json!(ts));
            }
        }
    state_map.insert("title".to_string(), json!(d.state.title(active, boss_flag)));
        obj.insert("state".to_string(), Value::Object(state_map));

    // contributions: try to parse structured player -> percent from BossState::Dead
        let mut contrib_arr = Vec::new();
        match &d.boss {
            BossState::Dead(vec) => {
                for s in vec.iter() {
                    // expected format: - `Name`: `12.3%`
                    // try to extract the two backtick-wrapped segments
                    let parts: Vec<&str> = s.split('`').collect();
                            if parts.len() >= 4 {
                        let name = parts[1].to_string();
                        let pct_str = parts[3].trim_end_matches('%').to_string();
                        // try parse float
                        if let Ok(pct) = pct_str.parse::<f32>() {
                            let mut m = serde_json::Map::new();
                            m.insert("player".to_string(), json!(name));
                                    m.insert("percent".to_string(), json!(pct));
                            contrib_arr.push(Value::Object(m));
                            continue;
                        }
                    }
                    // fallback to raw string
                    contrib_arr.push(Value::String(s.clone()));
                }
            }
            _ => {}
        }
        obj.insert("contributions".to_string(), Value::Array(contrib_arr));

        (StatusCode::OK, Json(Value::Object(obj)))
    } else {
        (StatusCode::NOT_FOUND, Json(json!({"error": "not found"})))
    }
}

async fn get_contribs(Path(id): Path<u64>, axum::extract::State(state): axum::extract::State<AppState>) -> (StatusCode, Json<Value>) {
    // return the last up to 5 contribution snapshots for the given dungeon id
    if let Ok(cache) = state.contrib_cache.read() {
        if let Some(list) = cache.get(&id) {
            return (StatusCode::OK, Json(Value::Array(list.clone())));
        }
    }
    (StatusCode::NOT_FOUND, Json(json!({"error": "not found"})))
}

async fn consume(ctx: Arc<DbConnection>, mut rx: UnboundedReceiver<DbUpdate>, tx: Sender<DungeonMap>, elapsed_storage: Arc<ElapsedStorage>) {
    let handle = subscribe(ctx.clone(), [
        "SELECT * FROM dungeon_state;",
        "SELECT p.* FROM portal_state p JOIN location_state l ON p.entity_id = l.entity_id;",
        "SELECT l.* FROM location_state l JOIN portal_state p ON l.entity_id = p.entity_id;",
        "SELECT n.* FROM dimension_network_state n JOIN dungeon_state d ON n.entity_id = d.entity_id;",
    ]);
    let Some(update) = rx.recv().await else {return};
    let _ = handle.unsubscribe();

    let (mut dungeons, lookup) = build_dungeons(update);

    let mut queries = vec![
        "SELECT * FROM player_username_state;".to_string(),
        "SELECT n.* FROM dimension_network_state n JOIN dungeon_state d ON n.entity_id = d.entity_id;".to_string(),
    ];
    for dim in lookup.keys() { queries.extend([
        format!("SELECT * FROM mobile_entity_state WHERE dimension = {};", dim),
        format!("SELECT e.* FROM enemy_state e JOIN mobile_entity_state m ON e.entity_id = m.entity_id WHERE m.dimension = {};", dim),
        format!("SELECT c.* FROM contribution_state c JOIN mobile_entity_state m ON c.enemy_entity_id = m.entity_id WHERE m.dimension = {};", dim),
    ]) }
    subscribe(ctx.clone(), queries);

    let mut players = HashMap::new();
    let mut bosses = HashMap::new();
    while let Some(update) = rx.recv().await {
        let mut dirty = false;

        for e in update.player_username_state.inserts {
            players.insert(e.row.entity_id, e.row.username);
        }

        for e in update.dimension_network_state.inserts {
            let id = e.row.entity_id;
            dungeons.get_mut(&id).unwrap().state = e.row.into();

            dirty = true;
        }

        let mut contributions = HashMap::new();
        for e in update.enemy_state.inserts {
            if !matches!(e.row.enemy_type, EnemyType::Sentinel) {continue};
            bosses.entry(e.row.entity_id).or_insert_with(HashMap::new);
        }
        for e in update.contribution_state.deletes {
            let Some(boss) = bosses.get_mut(&e.row.enemy_entity_id) else {continue};
            boss.remove(&e.row.player_entity_id);

            contributions.entry(e.row.enemy_entity_id).or_insert_with(HashMap::new)
                .insert(e.row.player_entity_id, e.row.contribution);
        }
        for e in update.contribution_state.inserts {
            let Some(boss) = bosses.get_mut(&e.row.enemy_entity_id) else {continue};
            boss.insert(e.row.player_entity_id, e.row.contribution);
        }

        for (dungeon, changes) in entity_loc(update.mobile_entity_state, &lookup) {
            let dungeon = dungeons.get_mut(&dungeon).unwrap();

            for id in changes.insert {
                if let Some(name) = players.get(&id) {
                    dirty |= dungeon.players.insert(name.clone());
                }
                if let Some(c) = bosses.get(&id) {
                    dirty |= update_boss(&mut dungeon.boss, BossState::Alive(id, !c.is_empty()));
                }
            }
            for id in changes.delete {
                if let Some(name) = players.get(&id) {
                    dirty |= dungeon.players.remove(name);
                }
                if let Some(c) = contributions.get(&id) {
                    let mut c = c.iter().collect_vec();
                    // inverted sort via total_cmp, highest value first
                    c.sort_by(|(_, l), (_, r)| f32::total_cmp(r, l));

                    let sum = c.iter().map(|(_, v)| *v).sum::<f32>() / 100_f32;
                    let mut c = c.iter()
                        .map(|(id, v)|
                            format!("`{name:<28} {abs:>8.2} {pct:>8}`",
                                    name=players.get(*id).unwrap(),
                                    abs=**v,
                                    pct=format!("({:.1}%)", *v / sum)))
                        .collect_vec();
                    c.push(format!("**`Total:                      {:>9.2}         `**", sum * 100_f32));

                    dirty |= update_boss(&mut dungeon.boss, BossState::Dead(c));
                    bosses.remove(&id);
                }
            }
        }

        for dungeon in dungeons.values_mut() {
            let id = match dungeon.boss {
                BossState::Alive(id, _) => id,
                BossState::Dead(_) => {continue},
            };

            if let Some(c) = bosses.get_mut(&id) {
                dirty |= update_boss(&mut dungeon.boss, BossState::Alive(id, !c.is_empty()));
            }
        }

        if dirty { 
            // Update elapsed states for all dungeons that changed
            update_elapsed_states(&dungeons, &elapsed_storage);
            tx.send(dungeons.clone()).unwrap(); 
        }
    }
}

fn update_elapsed_states(dungeons: &DungeonMap, elapsed_storage: &ElapsedStorage) {
    let now = current_timestamp();
    
    for (id, dungeon) in dungeons {
        let players = dungeon.players.len() as i32;
        let kind = match dungeon.state {
            DungeonState::Open => "open",
            DungeonState::Cleared(_) => "cleared",
            DungeonState::Closed(_) => "closed",
        };
        
        let request = ReconcileRequest {
            players,
            kind: kind.to_string(),
            source_ts: Some(now),
        };
        
        let prev_state = elapsed_storage.get(*id);
        let new_state = reconcile_elapsed_state(prev_state.as_ref(), &request, now);
        
        // Only update if the state actually changed
        let should_update = prev_state.as_ref().map_or(true, |prev| {
            prev.status != new_state.status || 
            prev.start_at != new_state.start_at ||
            prev.stopped_at != new_state.stopped_at ||
            prev.prev_players != new_state.prev_players ||
            prev.kind != new_state.kind
        });
        
        if should_update {
            if let Err(e) = elapsed_storage.save(*id, new_state.clone()) {
                tracing::error!("failed to save elapsed state for dungeon {}: {}", id, e);
            } else {
                tracing::info!("updated elapsed state for dungeon {}: {:?}", id, new_state);
            }
        }
    }
}

fn build_dungeons(update: DbUpdate) -> (HashMap<u64, Dungeon>, HashMap<u32, u64>) {
    let mut rooms = HashMap::new();
    let mut dungeons = HashMap::<u64, Dungeon>::new();

    // fill dungeons
    for e in update.dungeon_state.inserts {
        let id = e.row.entity_id;
        rooms.insert(id, HashSet::new());
        dungeons.insert(id, e.row.into());
    }

    // fill state, add starting room
    for e in update.dimension_network_state.inserts {
        let id = e.row.entity_id;
        rooms.get_mut(&id).unwrap().insert(e.row.entrance_dimension_id);
        dungeons.get_mut(&id).unwrap().state = e.row.into();
    }

    // build portal connections for source dim -> target dim
    let portals = portals(update.location_state, update.portal_state);

    // find all reachable dimensions (except for overworld) for each dungeon
    for dungeon in rooms.values_mut() {
        let mut size = 0;
        while dungeon.len() != size {
            size = dungeon.len();
            for room in dungeon.clone() {
                dungeon.extend(portals.get(&room).unwrap());
            }
            dungeon.remove(&1);
        }
    }

    info!("dungeons: {:?}", dungeons);
    info!("rooms: {:?}", rooms);

    // build dim -> dungeon lookup
    let mut lookup = HashMap::new();
    for (id, dimensions) in rooms.drain() {
        for dim in dimensions {
            lookup.insert(dim, id);
        }
    }

    (dungeons, lookup)
}

fn subscribe<Queries: IntoQueries>(ctx: Arc<DbConnection>, queries: Queries) -> SubscriptionHandle {
    ctx.subscription_builder()
        .on_error({
            let ctx = ctx.clone();
            move |_, e| { error!("subscription error: {}", e); let _ = ctx.disconnect(); }
        })
        .subscribe(queries)
}

fn spawn_threads(
    ctx: &Arc<DbConnection>,
    rx: UnboundedReceiver<DbUpdate>,
    tx_post: Sender<DungeonMap>,
    elapsed_storage: Arc<ElapsedStorage>,
) -> (JoinHandle<()>, JoinHandle<()>) {
    (
        // database exec (run the connection)
        tokio::spawn({
            let ctx = ctx.clone();
            async move {
                let _ = ctx.run_async().await;
            }
        }),
        // consumer task that subscribes and forwards dungeon snapshots
        tokio::spawn({
            let ctx = ctx.clone();
            let elapsed_storage = elapsed_storage.clone();
            consume(ctx, rx, tx_post, elapsed_storage)
        }),
    )
}