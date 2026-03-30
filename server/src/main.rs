use axum::{
    extract::{
        ws::{Message, WebSocket, WebSocketUpgrade},
        State,
    },
    response::{Html, IntoResponse},
    routing::get,
    Router,
};
use futures_util::{SinkExt, StreamExt};
use maud::{html, Markup, PreEscaped, DOCTYPE};
use serde::{Deserialize, Serialize};
use std::{sync::Arc, time::Duration};
use tokio::sync::{broadcast, RwLock};
use tower_http::cors::CorsLayer;
use tracing::info;

// Data structures matching SpacetimeDB tables
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
struct TripStats {
    id: u64,
    total_moments: u64,
    active_now: u64,
    trip_start_unix: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct TripMember {
    identity: String,
    name: String,
    status: String,
    emoji: String,
    last_seen: u64,
    is_online: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Moment {
    id: u64,
    author_name: String,
    text: String,
    emoji: String,
    timestamp: u64,
    likes: u64,
}

// Messages sent to browser clients
#[derive(Debug, Clone, Serialize)]
#[serde(tag = "type")]
enum ClientUpdate {
    #[serde(rename = "stats")]
    Stats {
        active_now: u64,
        total_moments: u64,
        trip_start_unix: u64,
    },
    #[serde(rename = "member")]
    Member {
        name: String,
        status: String,
        emoji: String,
        is_online: bool,
    },
    #[serde(rename = "moment")]
    Moment {
        id: u64,
        author_name: String,
        text: String,
        emoji: String,
        likes: u64,
    },
    #[serde(rename = "like")]
    Like { moment_id: u64, likes: u64 },
    #[serde(rename = "members_list")]
    MembersList { members: Vec<MemberInfo> },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct MemberInfo {
    name: String,
    status: String,
    emoji: String,
    is_online: bool,
    last_seen: u64,
}

// Application state
struct AppState {
    spacetimedb_url: String,
    module_name: String,
    stats: RwLock<TripStats>,
    members: RwLock<Vec<TripMember>>,
    moments: RwLock<Vec<Moment>>,
    tx: broadcast::Sender<ClientUpdate>,
}

impl AppState {
    fn new(spacetimedb_url: String, module_name: String) -> Self {
        let (tx, _) = broadcast::channel(1024);
        Self {
            spacetimedb_url,
            module_name,
            stats: RwLock::new(TripStats {
                trip_start_unix: 1743310800, // Default trip start
                ..Default::default()
            }),
            members: RwLock::new(Vec::new()),
            moments: RwLock::new(Vec::new()),
            tx,
        }
    }
}

type SharedState = Arc<AppState>;

#[tokio::main]
async fn main() {
    let _ = dotenvy::dotenv();

    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "lattice_demo_server=info,tower_http=info".into()),
        )
        .init();

    let spacetimedb_url =
        std::env::var("SPACETIMEDB_URL").unwrap_or_else(|_| "http://localhost:3000".to_string());
    let module_name =
        std::env::var("MODULE_NAME").unwrap_or_else(|_| "waikoloa-live".to_string());
    let port: u16 = std::env::var("PORT")
        .ok()
        .and_then(|p| p.parse().ok())
        .unwrap_or(3800);

    info!("SpacetimeDB URL: {}", spacetimedb_url);
    info!("Module name: {}", module_name);

    let state = Arc::new(AppState::new(spacetimedb_url.clone(), module_name.clone()));

    // Spawn background polling task
    let poll_state = state.clone();
    tokio::spawn(async move {
        poll_spacetimedb(poll_state).await;
    });

    let app = Router::new()
        .route("/", get(index_handler))
        .route("/ws", get(ws_handler))
        .route("/health", get(health_handler))
        .layer(CorsLayer::permissive())
        .with_state(state);

    let listener = tokio::net::TcpListener::bind(format!("0.0.0.0:{}", port))
        .await
        .expect("Failed to bind");

    info!("WAIKOLOA LIVE server listening on port {}", port);

    axum::serve(listener, app).await.expect("Server failed");
}

async fn health_handler() -> &'static str {
    "ok"
}

// Poll SpacetimeDB for updates
async fn poll_spacetimedb(state: SharedState) {
    let client = reqwest::Client::new();
    let mut last_moment_id: u64 = 0;

    loop {
        // Query stats
        if let Ok(stats) = query_stats(&client, &state.spacetimedb_url, &state.module_name).await {
            let mut s = state.stats.write().await;
            *s = stats.clone();

            let _ = state.tx.send(ClientUpdate::Stats {
                active_now: stats.active_now,
                total_moments: stats.total_moments,
                trip_start_unix: stats.trip_start_unix,
            });
        }

        // Query members
        if let Ok(members) =
            query_members(&client, &state.spacetimedb_url, &state.module_name).await
        {
            let mut m = state.members.write().await;
            *m = members.clone();

            let member_infos: Vec<MemberInfo> = members
                .iter()
                .map(|m| MemberInfo {
                    name: m.name.clone(),
                    status: m.status.clone(),
                    emoji: m.emoji.clone(),
                    is_online: m.is_online,
                    last_seen: m.last_seen,
                })
                .collect();

            let _ = state.tx.send(ClientUpdate::MembersList {
                members: member_infos,
            });
        }

        // Query moments
        if let Ok(moments) =
            query_moments(&client, &state.spacetimedb_url, &state.module_name).await
        {
            let mut mom = state.moments.write().await;

            for moment in &moments {
                if moment.id > last_moment_id {
                    last_moment_id = moment.id;
                    let _ = state.tx.send(ClientUpdate::Moment {
                        id: moment.id,
                        author_name: moment.author_name.clone(),
                        text: moment.text.clone(),
                        emoji: moment.emoji.clone(),
                        likes: moment.likes,
                    });
                } else {
                    // Check for like updates
                    if let Some(existing) = mom.iter().find(|m| m.id == moment.id) {
                        if existing.likes != moment.likes {
                            let _ = state.tx.send(ClientUpdate::Like {
                                moment_id: moment.id,
                                likes: moment.likes,
                            });
                        }
                    }
                }
            }

            *mom = moments;
        }

        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

async fn query_stats(
    client: &reqwest::Client,
    base_url: &str,
    module: &str,
) -> Result<TripStats, Box<dyn std::error::Error + Send + Sync>> {
    let url = format!("{}/v1/database/{}/sql", base_url, module);
    let resp = client
        .post(&url)
        .header("Content-Type", "text/plain")
        .body("SELECT * FROM trip_stats WHERE id = 0")
        .send()
        .await?;

    if !resp.status().is_success() {
        return Err("Query failed".into());
    }

    let data: serde_json::Value = resp.json().await?;

    if let Some(rows) = data.get("rows").and_then(|r| r.as_array()) {
        if let Some(row) = rows.first().and_then(|r| r.as_array()) {
            return Ok(TripStats {
                id: row.get(0).and_then(|v| v.as_u64()).unwrap_or(0),
                total_moments: row.get(1).and_then(|v| v.as_u64()).unwrap_or(0),
                active_now: row.get(2).and_then(|v| v.as_u64()).unwrap_or(0),
                trip_start_unix: row
                    .get(3)
                    .and_then(|v| v.as_u64())
                    .unwrap_or(1743310800),
            });
        }
    }

    Ok(TripStats::default())
}

async fn query_members(
    client: &reqwest::Client,
    base_url: &str,
    module: &str,
) -> Result<Vec<TripMember>, Box<dyn std::error::Error + Send + Sync>> {
    let url = format!("{}/v1/database/{}/sql", base_url, module);
    let resp = client
        .post(&url)
        .header("Content-Type", "text/plain")
        .body("SELECT * FROM trip_member ORDER BY last_seen DESC")
        .send()
        .await?;

    if !resp.status().is_success() {
        return Ok(Vec::new());
    }

    let data: serde_json::Value = resp.json().await?;
    let mut members = Vec::new();

    if let Some(rows) = data.get("rows").and_then(|r| r.as_array()) {
        for row in rows {
            if let Some(row) = row.as_array() {
                members.push(TripMember {
                    identity: row.get(0).and_then(|v| v.as_str()).unwrap_or("").to_string(),
                    name: row.get(1).and_then(|v| v.as_str()).unwrap_or("").to_string(),
                    status: row.get(2).and_then(|v| v.as_str()).unwrap_or("").to_string(),
                    emoji: row.get(3).and_then(|v| v.as_str()).unwrap_or("").to_string(),
                    last_seen: row.get(4).and_then(|v| v.as_u64()).unwrap_or(0),
                    is_online: row.get(5).and_then(|v| v.as_bool()).unwrap_or(false),
                });
            }
        }
    }

    Ok(members)
}

async fn query_moments(
    client: &reqwest::Client,
    base_url: &str,
    module: &str,
) -> Result<Vec<Moment>, Box<dyn std::error::Error + Send + Sync>> {
    let url = format!("{}/v1/database/{}/sql", base_url, module);
    let resp = client
        .post(&url)
        .header("Content-Type", "text/plain")
        .body("SELECT * FROM moment ORDER BY id DESC LIMIT 50")
        .send()
        .await?;

    if !resp.status().is_success() {
        return Ok(Vec::new());
    }

    let data: serde_json::Value = resp.json().await?;
    let mut moments = Vec::new();

    if let Some(rows) = data.get("rows").and_then(|r| r.as_array()) {
        for row in rows {
            if let Some(row) = row.as_array() {
                moments.push(Moment {
                    id: row.get(0).and_then(|v| v.as_u64()).unwrap_or(0),
                    author_name: row.get(1).and_then(|v| v.as_str()).unwrap_or("").to_string(),
                    text: row.get(2).and_then(|v| v.as_str()).unwrap_or("").to_string(),
                    emoji: row.get(3).and_then(|v| v.as_str()).unwrap_or("").to_string(),
                    timestamp: row.get(4).and_then(|v| v.as_u64()).unwrap_or(0),
                    likes: row.get(5).and_then(|v| v.as_u64()).unwrap_or(0),
                });
            }
        }
    }

    Ok(moments)
}

async fn ws_handler(
    ws: WebSocketUpgrade,
    State(state): State<SharedState>,
) -> impl IntoResponse {
    ws.on_upgrade(|socket| handle_socket(socket, state))
}

async fn handle_socket(socket: WebSocket, state: SharedState) {
    let (mut sender, mut receiver) = socket.split();
    let mut rx = state.tx.subscribe();

    // Send initial stats
    let stats = state.stats.read().await;
    let initial = ClientUpdate::Stats {
        active_now: stats.active_now,
        total_moments: stats.total_moments,
        trip_start_unix: stats.trip_start_unix,
    };
    drop(stats);

    if let Ok(json) = serde_json::to_string(&initial) {
        let _ = sender.send(Message::Text(json.into())).await;
    }

    // Send current members
    let members = state.members.read().await;
    let member_infos: Vec<MemberInfo> = members
        .iter()
        .map(|m| MemberInfo {
            name: m.name.clone(),
            status: m.status.clone(),
            emoji: m.emoji.clone(),
            is_online: m.is_online,
            last_seen: m.last_seen,
        })
        .collect();
    drop(members);

    if !member_infos.is_empty() {
        if let Ok(json) = serde_json::to_string(&ClientUpdate::MembersList {
            members: member_infos,
        }) {
            let _ = sender.send(Message::Text(json.into())).await;
        }
    }

    // Send recent moments
    let moments = state.moments.read().await;
    for moment in moments.iter().rev().take(20).rev() {
        let update = ClientUpdate::Moment {
            id: moment.id,
            author_name: moment.author_name.clone(),
            text: moment.text.clone(),
            emoji: moment.emoji.clone(),
            likes: moment.likes,
        };
        if let Ok(json) = serde_json::to_string(&update) {
            let _ = sender.send(Message::Text(json.into())).await;
        }
    }
    drop(moments);

    // Forward broadcasts to client
    let send_task = tokio::spawn(async move {
        while let Ok(update) = rx.recv().await {
            if let Ok(json) = serde_json::to_string(&update) {
                if sender.send(Message::Text(json.into())).await.is_err() {
                    break;
                }
            }
        }
    });

    // Handle incoming messages
    while let Some(Ok(msg)) = receiver.next().await {
        match msg {
            Message::Close(_) => break,
            Message::Ping(data) => {
                let _ = data;
            }
            _ => {}
        }
    }

    send_task.abort();
}

async fn index_handler(State(state): State<SharedState>) -> Html<String> {
    let stats = state.stats.read().await;
    let members = state.members.read().await;
    let moments = state.moments.read().await;

    let markup = render_page(&stats, &members, &moments);
    Html(markup.into_string())
}

fn render_page(stats: &TripStats, members: &[TripMember], moments: &[Moment]) -> Markup {
    let online_count = members.iter().filter(|m| m.is_online).count();

    html! {
        (DOCTYPE)
        html lang="en" {
            head {
                meta charset="utf-8";
                meta name="viewport" content="width=device-width, initial-scale=1, maximum-scale=1, user-scalable=no";
                meta name="apple-mobile-web-app-capable" content="yes";
                meta name="mobile-web-app-capable" content="yes";
                title { "WAIKOLOA LIVE" }
                link rel="preconnect" href="https://fonts.googleapis.com";
                link rel="preconnect" href="https://fonts.gstatic.com" crossorigin;
                link href="https://fonts.googleapis.com/css2?family=DM+Mono:wght@400;500&family=Space+Grotesk:wght@400;600;700&display=swap" rel="stylesheet";
                style { (PreEscaped(CSS)) }
            }
            body {
                div.ocean-bg {}
                div.wave-overlay {}

                div.container {
                    header {
                        h1.title { "WAIKOLOA LIVE" }
                        p.subtitle { "Hilton Waikoloa Village, Big Island" }
                        div.header-stats {
                            div.day-counter id="day-counter" data-start=(stats.trip_start_unix) {
                                "DAY 1 OF HAWAII"
                            }
                            div.online-indicator {
                                span.pulse-dot {}
                                span id="online-count" { (online_count) }
                                " online"
                            }
                        }
                    }

                    section.members-section {
                        h2.section-title { "The Crew" }
                        div.members-grid id="members-grid" {
                            @for member in members.iter() {
                                @let online_class = if member.is_online { "member-card online" } else { "member-card" };
                                div class=(online_class) {
                                    span.member-emoji { (member.emoji) }
                                    div.member-info {
                                        span.member-name { (member.name) }
                                        span.member-status { (member.status) }
                                    }
                                }
                            }
                            @if members.is_empty() {
                                p.no-members { "No one has checked in yet. Be the first!" }
                            }
                        }
                    }

                    section.checkin-section {
                        h2.section-title { "Check In" }
                        div.checkin-form {
                            input type="text" id="name-input" placeholder="Your name" maxlength="50" autocomplete="off";
                            input type="text" id="status-input" placeholder="What are you up to?" maxlength="100" autocomplete="off";
                            div.emoji-picker id="emoji-picker" {
                                @for emoji in ["🏊", "🌺", "🍹", "🐬", "🌋", "🏄", "😎", "🤙", "🌴", "🌊", "☀️", "🐢"] {
                                    button.emoji-btn data-emoji=(emoji) { (emoji) }
                                }
                            }
                            button.btn-primary id="checkin-btn" { "Check In" }
                        }
                    }

                    section.moments-section {
                        h2.section-title { "Trip Moments" }
                        div.moment-input {
                            input type="text" id="moment-input" placeholder="Share a moment... (280 chars)" maxlength="280" autocomplete="off";
                            button.btn-secondary id="post-moment-btn" { "Post" }
                        }
                        div.moments-feed id="moments-feed" {
                            @for moment in moments.iter().take(20) {
                                div.moment-card data-id=(moment.id) {
                                    div.moment-header {
                                        span.moment-emoji { (moment.emoji) }
                                        span.moment-author { (moment.author_name) }
                                    }
                                    p.moment-text { (moment.text) }
                                    div.moment-footer {
                                        button.like-btn data-id=(moment.id) {
                                            "🤙 "
                                            span.like-count { (moment.likes) }
                                        }
                                    }
                                }
                            }
                            @if moments.is_empty() {
                                p.no-moments { "No moments yet. Share the first one!" }
                            }
                        }
                    }

                    footer {
                        p { "Built with SpacetimeDB + Axum + Maud" }
                        p.footer-sub { "Have an amazing trip! 🌺" }
                    }
                }

                script { (PreEscaped(JS)) }
            }
        }
    }
}

const CSS: &str = r#"
*, *::before, *::after {
    box-sizing: border-box;
    margin: 0;
    padding: 0;
}

:root {
    --bg-deep: #020d1a;
    --cyan: #00f5d4;
    --coral: #ff6b35;
    --gold: #f7c948;
    --glass-bg: rgba(255,255,255,0.05);
    --glass-border: rgba(0,245,212,0.2);
    --white: #f0f0f5;
    --white-muted: rgba(240,240,245,0.7);
}

html, body {
    height: 100%;
    overflow-x: hidden;
}

body {
    font-family: 'Space Grotesk', system-ui, sans-serif;
    background: var(--bg-deep);
    color: var(--white);
    min-height: 100vh;
    line-height: 1.5;
}

.ocean-bg {
    position: fixed;
    top: 0;
    left: 0;
    width: 100%;
    height: 100%;
    z-index: 0;
    background:
        radial-gradient(ellipse at 30% 20%, rgba(0,245,212,0.08) 0%, transparent 50%),
        radial-gradient(ellipse at 70% 60%, rgba(255,107,53,0.06) 0%, transparent 40%),
        radial-gradient(ellipse at 50% 80%, rgba(247,201,72,0.04) 0%, transparent 50%),
        linear-gradient(180deg, #020d1a 0%, #041525 50%, #031018 100%);
}

.wave-overlay {
    position: fixed;
    bottom: 0;
    left: 0;
    width: 200%;
    height: 200px;
    z-index: 1;
    pointer-events: none;
    background: url("data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 1200 120' preserveAspectRatio='none'%3E%3Cpath d='M0,60 C150,120 350,0 600,60 C850,120 1050,0 1200,60 L1200,120 L0,120 Z' fill='rgba(0,245,212,0.03)'/%3E%3C/svg%3E") repeat-x;
    background-size: 600px 100%;
    animation: wave 15s linear infinite;
}

@keyframes wave {
    0% { transform: translateX(0); }
    100% { transform: translateX(-600px); }
}

.container {
    position: relative;
    z-index: 10;
    max-width: 600px;
    margin: 0 auto;
    padding: 1rem;
    padding-bottom: 2rem;
}

header {
    text-align: center;
    padding: 2rem 0 1.5rem;
}

.title {
    font-family: 'DM Mono', monospace;
    font-size: clamp(2rem, 8vw, 3rem);
    font-weight: 500;
    color: var(--cyan);
    letter-spacing: 0.15em;
    text-shadow:
        0 0 20px rgba(0,245,212,0.5),
        0 0 40px rgba(0,245,212,0.3);
    animation: glow 3s ease-in-out infinite;
}

@keyframes glow {
    0%, 100% { text-shadow: 0 0 20px rgba(0,245,212,0.5), 0 0 40px rgba(0,245,212,0.3); }
    50% { text-shadow: 0 0 30px rgba(0,245,212,0.7), 0 0 60px rgba(0,245,212,0.4); }
}

.subtitle {
    color: var(--white-muted);
    font-size: 0.9rem;
    margin-top: 0.5rem;
    letter-spacing: 0.05em;
}

.header-stats {
    display: flex;
    justify-content: center;
    gap: 2rem;
    margin-top: 1.5rem;
    flex-wrap: wrap;
}

.day-counter {
    font-family: 'DM Mono', monospace;
    font-size: 1.1rem;
    color: var(--gold);
    font-weight: 500;
}

.online-indicator {
    display: flex;
    align-items: center;
    gap: 0.5rem;
    font-size: 0.95rem;
    color: var(--white-muted);
}

.pulse-dot {
    width: 8px;
    height: 8px;
    background: var(--cyan);
    border-radius: 50%;
    animation: pulse 2s ease-in-out infinite;
}

@keyframes pulse {
    0%, 100% { opacity: 1; transform: scale(1); }
    50% { opacity: 0.5; transform: scale(1.2); }
}

section {
    margin-bottom: 2rem;
}

.section-title {
    font-size: 0.85rem;
    color: var(--coral);
    letter-spacing: 0.1em;
    text-transform: uppercase;
    margin-bottom: 1rem;
    font-weight: 600;
}

.members-grid {
    display: grid;
    grid-template-columns: repeat(auto-fill, minmax(140px, 1fr));
    gap: 0.75rem;
}

.member-card {
    background: var(--glass-bg);
    border: 1px solid var(--glass-border);
    border-radius: 12px;
    padding: 1rem;
    display: flex;
    flex-direction: column;
    align-items: center;
    text-align: center;
    transition: all 0.3s ease;
    backdrop-filter: blur(10px);
}

.member-card.online {
    border-color: var(--cyan);
    box-shadow: 0 0 20px rgba(0,245,212,0.15);
}

.member-emoji {
    font-size: 2rem;
    margin-bottom: 0.5rem;
}

.member-info {
    display: flex;
    flex-direction: column;
}

.member-name {
    font-weight: 600;
    font-size: 0.95rem;
    color: var(--white);
}

.member-status {
    font-size: 0.8rem;
    color: var(--white-muted);
    margin-top: 0.25rem;
}

.no-members, .no-moments {
    color: var(--white-muted);
    font-style: italic;
    text-align: center;
    padding: 2rem;
}

.checkin-form {
    background: var(--glass-bg);
    border: 1px solid var(--glass-border);
    border-radius: 12px;
    padding: 1rem;
    display: flex;
    flex-direction: column;
    gap: 0.75rem;
    backdrop-filter: blur(10px);
}

input[type="text"] {
    width: 100%;
    background: rgba(0,0,0,0.3);
    border: 1px solid rgba(0,245,212,0.2);
    border-radius: 8px;
    padding: 0.75rem 1rem;
    color: var(--white);
    font-family: inherit;
    font-size: 1rem;
    outline: none;
    transition: border-color 0.2s, box-shadow 0.2s;
}

input[type="text"]:focus {
    border-color: var(--cyan);
    box-shadow: 0 0 15px rgba(0,245,212,0.2);
}

input[type="text"]::placeholder {
    color: rgba(240,240,245,0.4);
}

.emoji-picker {
    display: flex;
    flex-wrap: wrap;
    gap: 0.5rem;
    justify-content: center;
}

.emoji-btn {
    width: 40px;
    height: 40px;
    background: rgba(0,0,0,0.3);
    border: 1px solid transparent;
    border-radius: 8px;
    font-size: 1.4rem;
    cursor: pointer;
    transition: all 0.2s;
    display: flex;
    align-items: center;
    justify-content: center;
}

.emoji-btn:hover, .emoji-btn.selected {
    background: rgba(0,245,212,0.1);
    border-color: var(--cyan);
    transform: scale(1.1);
}

.btn-primary {
    background: linear-gradient(135deg, var(--cyan), #00c9b7);
    border: none;
    border-radius: 8px;
    padding: 0.85rem 1.5rem;
    color: var(--bg-deep);
    font-family: inherit;
    font-weight: 600;
    font-size: 1rem;
    cursor: pointer;
    transition: transform 0.2s, box-shadow 0.2s;
}

.btn-primary:hover {
    transform: translateY(-2px);
    box-shadow: 0 5px 20px rgba(0,245,212,0.4);
}

.btn-primary:active {
    transform: translateY(0);
}

.btn-secondary {
    background: linear-gradient(135deg, var(--coral), #e55a2b);
    border: none;
    border-radius: 8px;
    padding: 0.75rem 1.25rem;
    color: white;
    font-family: inherit;
    font-weight: 600;
    font-size: 0.9rem;
    cursor: pointer;
    transition: transform 0.2s, box-shadow 0.2s;
}

.btn-secondary:hover {
    transform: translateY(-2px);
    box-shadow: 0 5px 20px rgba(255,107,53,0.4);
}

.moment-input {
    display: flex;
    gap: 0.75rem;
    margin-bottom: 1rem;
}

.moment-input input {
    flex: 1;
}

.moments-feed {
    display: flex;
    flex-direction: column;
    gap: 0.75rem;
    max-height: 60vh;
    overflow-y: auto;
    padding-right: 0.5rem;
}

.moments-feed::-webkit-scrollbar {
    width: 6px;
}

.moments-feed::-webkit-scrollbar-track {
    background: rgba(0,0,0,0.2);
    border-radius: 3px;
}

.moments-feed::-webkit-scrollbar-thumb {
    background: var(--cyan);
    border-radius: 3px;
}

.moment-card {
    background: var(--glass-bg);
    border: 1px solid var(--glass-border);
    border-radius: 12px;
    padding: 1rem;
    backdrop-filter: blur(10px);
    animation: slideIn 0.4s ease-out;
}

@keyframes slideIn {
    from {
        opacity: 0;
        transform: translateY(-15px);
    }
    to {
        opacity: 1;
        transform: translateY(0);
    }
}

.moment-header {
    display: flex;
    align-items: center;
    gap: 0.5rem;
    margin-bottom: 0.5rem;
}

.moment-emoji {
    font-size: 1.25rem;
}

.moment-author {
    font-weight: 600;
    color: var(--cyan);
    font-size: 0.9rem;
}

.moment-text {
    color: var(--white);
    font-size: 0.95rem;
    line-height: 1.5;
    word-break: break-word;
}

.moment-footer {
    margin-top: 0.75rem;
    display: flex;
    justify-content: flex-end;
}

.like-btn {
    background: transparent;
    border: 1px solid rgba(0,245,212,0.3);
    border-radius: 20px;
    padding: 0.4rem 0.8rem;
    color: var(--white);
    font-family: inherit;
    font-size: 0.85rem;
    cursor: pointer;
    transition: all 0.2s;
    display: flex;
    align-items: center;
    gap: 0.3rem;
}

.like-btn:hover {
    background: rgba(0,245,212,0.1);
    border-color: var(--cyan);
}

.like-btn:active {
    transform: scale(0.95);
}

@keyframes bounce {
    0%, 100% { transform: scale(1); }
    50% { transform: scale(1.3); }
}

.like-btn.liked {
    animation: bounce 0.3s ease;
}

footer {
    text-align: center;
    padding: 2rem 0;
    color: var(--white-muted);
    font-size: 0.8rem;
}

.footer-sub {
    margin-top: 0.5rem;
    font-size: 1rem;
}

@media (max-width: 480px) {
    .container {
        padding: 0.75rem;
    }

    .members-grid {
        grid-template-columns: repeat(2, 1fr);
    }

    .header-stats {
        gap: 1rem;
    }

    .moment-input {
        flex-direction: column;
    }
}
"#;

const JS: &str = r#"
(function() {
    'use strict';

    let ws = null;
    let selectedEmoji = '😎';
    let tripStartUnix = 1743310800;

    // Load saved name from localStorage
    const savedName = localStorage.getItem('waikoloa_name') || '';
    const nameInput = document.getElementById('name-input');
    if (nameInput && savedName) {
        nameInput.value = savedName;
    }

    // Day counter update
    function updateDayCounter() {
        const counter = document.getElementById('day-counter');
        if (!counter) return;

        const startDate = new Date(tripStartUnix * 1000);
        const now = new Date();
        const diffTime = now - startDate;
        const diffDays = Math.floor(diffTime / (1000 * 60 * 60 * 24));

        if (diffDays < 0) {
            const daysUntil = Math.abs(diffDays);
            counter.textContent = daysUntil === 1 ? 'LEAVING TOMORROW!' : `${daysUntil} DAYS UNTIL HAWAII`;
        } else {
            const day = diffDays + 1;
            counter.textContent = `DAY ${day} OF HAWAII`;
        }
    }

    // Emoji picker
    const emojiPicker = document.getElementById('emoji-picker');
    if (emojiPicker) {
        emojiPicker.addEventListener('click', function(e) {
            if (e.target.classList.contains('emoji-btn')) {
                // Remove selected from all
                emojiPicker.querySelectorAll('.emoji-btn').forEach(btn => btn.classList.remove('selected'));
                // Add to clicked
                e.target.classList.add('selected');
                selectedEmoji = e.target.dataset.emoji;
            }
        });
        // Default selection
        const defaultBtn = emojiPicker.querySelector('[data-emoji="😎"]');
        if (defaultBtn) defaultBtn.classList.add('selected');
    }

    // Check in button
    const checkinBtn = document.getElementById('checkin-btn');
    if (checkinBtn) {
        checkinBtn.addEventListener('click', function() {
            const name = document.getElementById('name-input').value.trim();
            const status = document.getElementById('status-input').value.trim();

            if (!name) {
                alert('Please enter your name');
                return;
            }

            // Save name
            localStorage.setItem('waikoloa_name', name);

            // In demo mode, add card locally
            addMemberCard(name, status || 'Just vibing', selectedEmoji, true);

            // Clear status input
            document.getElementById('status-input').value = '';
        });
    }

    // Post moment button
    const postBtn = document.getElementById('post-moment-btn');
    const momentInput = document.getElementById('moment-input');

    function postMoment() {
        const text = momentInput.value.trim();
        if (!text) return;

        const name = localStorage.getItem('waikoloa_name') || 'Anonymous';

        // Add moment locally
        addMomentCard({
            id: Date.now(),
            author_name: name,
            text: text,
            emoji: selectedEmoji,
            likes: 0
        });

        momentInput.value = '';
    }

    if (postBtn) {
        postBtn.addEventListener('click', postMoment);
    }
    if (momentInput) {
        momentInput.addEventListener('keypress', function(e) {
            if (e.key === 'Enter') postMoment();
        });
    }

    // Add member card to grid
    function addMemberCard(name, status, emoji, isOnline) {
        const grid = document.getElementById('members-grid');
        if (!grid) return;

        // Remove "no members" message
        const noMembers = grid.querySelector('.no-members');
        if (noMembers) noMembers.remove();

        // Check if already exists
        const existing = Array.from(grid.querySelectorAll('.member-name')).find(el => el.textContent === name);
        if (existing) {
            const card = existing.closest('.member-card');
            card.querySelector('.member-status').textContent = status;
            card.querySelector('.member-emoji').textContent = emoji;
            card.classList.toggle('online', isOnline);
            return;
        }

        const card = document.createElement('div');
        card.className = 'member-card' + (isOnline ? ' online' : '');
        card.innerHTML = `
            <span class="member-emoji">${escapeHtml(emoji)}</span>
            <div class="member-info">
                <span class="member-name">${escapeHtml(name)}</span>
                <span class="member-status">${escapeHtml(status)}</span>
            </div>
        `;
        grid.insertBefore(card, grid.firstChild);
    }

    // Add moment card to feed
    function addMomentCard(moment) {
        const feed = document.getElementById('moments-feed');
        if (!feed) return;

        // Remove "no moments" message
        const noMoments = feed.querySelector('.no-moments');
        if (noMoments) noMoments.remove();

        const card = document.createElement('div');
        card.className = 'moment-card';
        card.dataset.id = moment.id;
        card.innerHTML = `
            <div class="moment-header">
                <span class="moment-emoji">${escapeHtml(moment.emoji)}</span>
                <span class="moment-author">${escapeHtml(moment.author_name)}</span>
            </div>
            <p class="moment-text">${escapeHtml(moment.text)}</p>
            <div class="moment-footer">
                <button class="like-btn" data-id="${moment.id}">
                    🤙 <span class="like-count">${moment.likes}</span>
                </button>
            </div>
        `;
        feed.insertBefore(card, feed.firstChild);
    }

    // Like button handler
    document.addEventListener('click', function(e) {
        const likeBtn = e.target.closest('.like-btn');
        if (likeBtn) {
            likeBtn.classList.add('liked');
            const countEl = likeBtn.querySelector('.like-count');
            if (countEl) {
                countEl.textContent = parseInt(countEl.textContent) + 1;
            }
            setTimeout(() => likeBtn.classList.remove('liked'), 300);
        }
    });

    // WebSocket connection
    function connectWebSocket() {
        const protocol = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
        const wsUrl = `${protocol}//${window.location.host}/ws`;

        ws = new WebSocket(wsUrl);

        ws.onopen = function() {
            console.log('Connected to WAIKOLOA LIVE');
        };

        ws.onmessage = function(event) {
            try {
                const data = JSON.parse(event.data);
                handleUpdate(data);
            } catch (e) {
                console.error('Parse error:', e);
            }
        };

        ws.onclose = function() {
            console.log('Disconnected, reconnecting...');
            setTimeout(connectWebSocket, 2000);
        };

        ws.onerror = function(err) {
            console.error('WebSocket error:', err);
        };
    }

    function handleUpdate(data) {
        switch (data.type) {
            case 'stats':
                tripStartUnix = data.trip_start_unix;
                updateDayCounter();
                document.getElementById('online-count').textContent = data.active_now;
                break;
            case 'members_list':
                data.members.forEach(m => {
                    addMemberCard(m.name, m.status, m.emoji, m.is_online);
                });
                break;
            case 'member':
                addMemberCard(data.name, data.status, data.emoji, data.is_online);
                break;
            case 'moment':
                addMomentCard(data);
                break;
            case 'like':
                const card = document.querySelector(`.moment-card[data-id="${data.moment_id}"]`);
                if (card) {
                    const countEl = card.querySelector('.like-count');
                    if (countEl) countEl.textContent = data.likes;
                }
                break;
        }
    }

    function escapeHtml(text) {
        const div = document.createElement('div');
        div.textContent = text;
        return div.innerHTML;
    }

    // Initialize
    updateDayCounter();
    setInterval(updateDayCounter, 60000);
    connectWebSocket();
})();
"#;
