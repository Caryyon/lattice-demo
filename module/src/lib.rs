use spacetimedb::{Identity, ReducerContext, Table, Timestamp};

/// A family member on the trip
#[spacetimedb::table(name = trip_member, public)]
pub struct TripMember {
    #[primary_key]
    pub identity: Identity,
    pub name: String,
    pub status: String,
    pub emoji: String,
    pub last_seen: Timestamp,
    pub is_online: bool,
}

/// A moment shared during the trip
#[spacetimedb::table(name = moment, public)]
pub struct Moment {
    #[auto_inc]
    #[primary_key]
    pub id: u64,
    pub author_name: String,
    pub text: String,
    pub emoji: String,
    pub timestamp: Timestamp,
    pub likes: u64,
}

/// Trip statistics
#[spacetimedb::table(name = trip_stats, public)]
pub struct TripStats {
    #[primary_key]
    pub id: u64,
    pub total_moments: u64,
    pub active_now: u64,
    /// March 29, 2026 evening CDT (trip start)
    pub trip_start_unix: u64,
}

/// Initialize trip stats on module deploy
#[spacetimedb::reducer(init)]
pub fn init(ctx: &ReducerContext) {
    // March 29, 2026 10:00 PM CDT = March 30, 2026 03:00 UTC
    // Unix timestamp: 1743310800
    ctx.db.trip_stats().insert(TripStats {
        id: 0,
        total_moments: 0,
        active_now: 0,
        trip_start_unix: 1743310800,
    });
}

/// Track when a client connects
#[spacetimedb::reducer(client_connected)]
pub fn on_connect(ctx: &ReducerContext) {
    let identity = ctx.sender;
    let now = ctx.timestamp;

    // Check if member exists
    if let Some(existing) = ctx.db.trip_member().identity().find(identity) {
        // Mark as online
        ctx.db.trip_member().identity().update(TripMember {
            identity,
            name: existing.name,
            status: existing.status,
            emoji: existing.emoji,
            last_seen: now,
            is_online: true,
        });
    }

    // Update active count
    update_active_count(ctx);
}

/// Track when a client disconnects
#[spacetimedb::reducer(client_disconnected)]
pub fn on_disconnect(ctx: &ReducerContext) {
    let identity = ctx.sender;
    let now = ctx.timestamp;

    // Mark as offline
    if let Some(existing) = ctx.db.trip_member().identity().find(identity) {
        ctx.db.trip_member().identity().update(TripMember {
            identity,
            name: existing.name,
            status: existing.status,
            emoji: existing.emoji,
            last_seen: now,
            is_online: false,
        });
    }

    // Update active count
    update_active_count(ctx);
}

/// Helper to update active member count
fn update_active_count(ctx: &ReducerContext) {
    let active = ctx.db.trip_member().iter().filter(|m| m.is_online).count() as u64;

    if let Some(stats) = ctx.db.trip_stats().id().find(0) {
        ctx.db.trip_stats().id().update(TripStats {
            id: 0,
            total_moments: stats.total_moments,
            active_now: active,
            trip_start_unix: stats.trip_start_unix,
        });
    }
}

/// Check in with name, status, and emoji
#[spacetimedb::reducer]
pub fn check_in(ctx: &ReducerContext, name: String, status: String, emoji: String) {
    let identity = ctx.sender;
    let now = ctx.timestamp;

    // Validate and truncate inputs
    let name = truncate(&name, 50);
    let status = truncate(&status, 100);
    let emoji = truncate(&emoji, 16);

    if name.trim().is_empty() {
        return;
    }

    // Upsert member
    if ctx.db.trip_member().identity().find(identity).is_some() {
        ctx.db.trip_member().identity().update(TripMember {
            identity,
            name,
            status,
            emoji,
            last_seen: now,
            is_online: true,
        });
    } else {
        ctx.db.trip_member().insert(TripMember {
            identity,
            name,
            status,
            emoji,
            last_seen: now,
            is_online: true,
        });
    }

    update_active_count(ctx);
}

/// Post a moment to the feed
#[spacetimedb::reducer]
pub fn post_moment(ctx: &ReducerContext, text: String, emoji: String) {
    let identity = ctx.sender;
    let now = ctx.timestamp;

    // Get author name from trip member
    let author_name = ctx
        .db
        .trip_member()
        .identity()
        .find(identity)
        .map(|m| m.name.clone())
        .unwrap_or_else(|| "Anonymous".to_string());

    // Validate inputs
    let text = truncate(&text, 280);
    let emoji = truncate(&emoji, 16);

    if text.trim().is_empty() {
        return;
    }

    // Insert moment
    ctx.db.moment().insert(Moment {
        id: 0, // auto_inc
        author_name,
        text,
        emoji,
        timestamp: now,
        likes: 0,
    });

    // Update total moments
    if let Some(stats) = ctx.db.trip_stats().id().find(0) {
        ctx.db.trip_stats().id().update(TripStats {
            id: 0,
            total_moments: stats.total_moments + 1,
            active_now: stats.active_now,
            trip_start_unix: stats.trip_start_unix,
        });
    }
}

/// Like a moment
#[spacetimedb::reducer]
pub fn like_moment(ctx: &ReducerContext, moment_id: u64) {
    if let Some(moment) = ctx.db.moment().id().find(moment_id) {
        ctx.db.moment().id().update(Moment {
            id: moment_id,
            author_name: moment.author_name,
            text: moment.text,
            emoji: moment.emoji,
            timestamp: moment.timestamp,
            likes: moment.likes + 1,
        });
    }
}

/// Truncate a string to max bytes (UTF-8 safe)
fn truncate(s: &str, max_chars: usize) -> String {
    s.chars().take(max_chars).collect()
}
