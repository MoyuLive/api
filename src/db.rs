use percent_encoding::{percent_encode, NON_ALPHANUMERIC};
use sea_orm::{ConnectionTrait, Database, DatabaseConnection, DbErr};
use tracing::info;

const MIGRATIONS: &[&str] = &[
    include_str!("../migrations/01_create_users.sql"),
    include_str!("../migrations/02_create_srs_servers.sql"),
    include_str!("../migrations/03_create_live_sessions.sql"),
    include_str!("../migrations/04_create_forward_rules.sql"),
    include_str!("../migrations/05_add_user_room_title.sql"),
    include_str!("../migrations/06_create_live_stream_states.sql"),
    include_str!("../migrations/07_create_platform_admin_and_live_rooms.sql"),
    include_str!("../migrations/08_add_live_room_cover_url.sql"),
    include_str!("../migrations/09_add_live_room_privacy.sql"),
];

pub async fn init_db(dsn: &str) -> DatabaseConnection {
    info!("Connecting to database...");
    let url = to_postgres_url(dsn);

    let db = Database::connect(&url)
        .await
        .expect("Failed to connect sea-orm");

    run_migrations(&db)
        .await
        .expect("Database migration failed");

    db.ping().await.expect("Failed to ping database");
    info!("Database connected successfully");
    db
}

pub(crate) async fn run_migrations(db: &impl ConnectionTrait) -> Result<(), DbErr> {
    for sql in MIGRATIONS {
        db.execute_unprepared(sql).await?;
    }
    info!("Database migration complete");
    Ok(())
}

fn to_postgres_url(dsn: &str) -> String {
    if dsn.starts_with("postgres://") || dsn.starts_with("postgresql://") {
        return dsn.to_string();
    }
    let mut host = "localhost";
    let mut port = "5432";
    let mut user = "";
    let mut password = "";
    let mut dbname = "";
    for part in dsn.split_whitespace() {
        let (key, value) = part.split_once('=').unwrap_or((part, ""));
        match key {
            "host" => host = value,
            "port" => port = value,
            "user" => user = value,
            "password" => password = value,
            "dbname" => dbname = value,
            _ => {}
        }
    }
    if password.is_empty() {
        format!("postgres://{}@{}:{}/{}", user, host, port, dbname)
    } else {
        let encoded_pw: String = percent_encode(password.as_bytes(), NON_ALPHANUMERIC).collect();
        format!(
            "postgres://{}:{}@{}:{}/{}",
            user, encoded_pw, host, port, dbname
        )
    }
}

#[cfg(test)]
mod tests {
    use sea_orm::{EntityTrait, TransactionTrait};

    use super::*;
    use crate::entities::{live_room, user};

    #[tokio::test]
    #[ignore = "requires PostgreSQL and YANTUBE_TEST_DATABASE_URL"]
    async fn legacy_owner_keeps_their_room_across_restarts() -> Result<(), DbErr> {
        let database_url = std::env::var("YANTUBE_TEST_DATABASE_URL")
            .expect("set YANTUBE_TEST_DATABASE_URL to run PostgreSQL tests");
        let db = Database::connect(&database_url).await?;
        let txn = db.begin().await?;
        txn.execute_unprepared("SET LOCAL search_path = pg_temp")
            .await?;
        for sql in &MIGRATIONS[..6] {
            txn.execute_unprepared(sql).await?;
        }
        txn.execute_unprepared(
            r#"INSERT INTO "user" (username, password, stream_code, room_title)
               VALUES ('host', 'hash', 'existing-key', '开播啦')"#,
        )
        .await?;

        run_migrations(&txn).await?;
        let owner = user::Entity::find().one(&txn).await?.unwrap();
        let room = live_room::Entity::find().one(&txn).await?.unwrap();
        assert_eq!(room.user_id, owner.id);
        assert_eq!(room.stream_id, owner.username);
        assert_eq!(room.stream_code, owner.stream_code);
        assert_eq!(room.title, owner.room_title);
        assert!(!room.require_login && room.password_hash.is_empty());

        run_migrations(&txn).await?;
        assert_eq!(live_room::Entity::find().all(&txn).await?, [room]);
        txn.rollback().await
    }
}
