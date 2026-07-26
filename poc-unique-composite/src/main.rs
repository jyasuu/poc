use tokio_postgres::{Config, NoTls};

const DB_URL: &str = "host=localhost port=5433 user=poc password=poc dbname=poc";

struct UpsertResult {
    success: bool,
    key_hash: Vec<u8>,
    existing_id: Option<i64>,
}

/// Calls upsert_entity_signature via a fresh connection.
/// We expand the composite result with `(...).*` so we can read plain
/// columns instead of decoding a Postgres composite type in Rust.
async fn call_upsert(
    db_url: &str,
    id: i64,
    frag_a: Option<&str>,
    frag_c: Option<&str>,
) -> Result<UpsertResult, tokio_postgres::Error> {
    let (client, connection) = tokio_postgres::connect(db_url, NoTls).await?;
    tokio::spawn(async move {
        if let Err(e) = connection.await {
            eprintln!("connection error: {e}");
        }
    });

    let row = client
        .query_one(
            "SELECT (upsert_entity_signature($1, $2, $3)).*",
            &[&id, &frag_a, &frag_c],
        )
        .await?;

    Ok(UpsertResult {
        success: row.get("success"),
        key_hash: row.get("key_hash"),
        existing_id: row.get("existing_id"),
    })
}

async fn insert_b_rows(
    db_url: &str,
    id: i64,
    pairs: &[(&str, &str)],
) -> Result<(), tokio_postgres::Error> {
    let (client, connection) = tokio_postgres::connect(db_url, NoTls).await?;
    tokio::spawn(async move {
        if let Err(e) = connection.await {
            eprintln!("connection error: {e}");
        }
    });
    client
        .execute(
            "INSERT INTO master (id) VALUES ($1) ON CONFLICT (id) DO NOTHING",
            &[&id],
        )
        .await?;
    for (k, v) in pairs {
        client
            .execute(
                "INSERT INTO b (id, key, value) VALUES ($1, $2, $3)
                 ON CONFLICT (id, key) DO UPDATE SET value = EXCLUDED.value",
                &[&id, k, v],
            )
            .await?;
    }
    Ok(())
}

fn print_result(label: &str, r: &Result<UpsertResult, tokio_postgres::Error>) {
    match r {
        Ok(res) => println!(
            "[{label}] success={} hash={} existing_id={:?}",
            res.success,
            hex::encode(&res.key_hash),
            res.existing_id
        ),
        Err(e) => println!("[{label}] ERROR: {e}"),
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // sanity-check the connection config parses (also documents the DSN)
    let _ = DB_URL.parse::<Config>().ok();

    println!("== Scenario 1: entity 1 writes its composite key (frag_b comes from seeded B rows: region=tw|tier=gold) ==");
    let r1 = call_upsert(DB_URL, 1, Some("alpha"), Some("gamma")).await;
    print_result("entity 1, first write", &r1);

    println!("\n== Scenario 2: entity 2 has different B rows -> different composite -> succeeds independently ==");
    let r2 = call_upsert(DB_URL, 2, Some("alpha"), Some("gamma")).await;
    print_result("entity 2, different frag_b", &r2);

    println!("\n== Scenario 3: entity 3 is made to match entity 1's exact composite -> rejected ==");
    insert_b_rows(DB_URL, 3, &[("region", "tw"), ("tier", "gold")]).await?;
    let r3 = call_upsert(DB_URL, 3, Some("alpha"), Some("gamma")).await;
    print_result("entity 3, duplicate of entity 1", &r3);

    println!("\n== Scenario 4: re-running entity 1's own write is idempotent (ON CONFLICT DO UPDATE), not treated as a duplicate ==");
    let r1b = call_upsert(DB_URL, 1, Some("alpha"), Some("gamma")).await;
    print_result("entity 1, re-write", &r1b);

    println!("\n== Scenario 5: concurrency race - 8 DIFFERENT entities all try to claim the SAME composite key at once ==");
    // Each racer id gets identical B fragments and identical frag_a/frag_c,
    // so all 8 resolve to the exact same key_hash. Only one should win;
    // the advisory lock (keyed on the hash) serializes the rest so exactly
    // one INSERT succeeds and the other 7 see it as an existing_id conflict
    // rather than racing past each other.
    let racer_ids: Vec<i64> = (100..108).collect();
    for &id in &racer_ids {
        insert_b_rows(DB_URL, id, &[("region", "race"), ("tier", "shared")]).await?;
    }

    let mut handles = Vec::new();
    for (i, id) in racer_ids.into_iter().enumerate() {
        handles.push(tokio::spawn(async move {
            let res = call_upsert(DB_URL, id, Some("race-a"), Some("race-c")).await;
            (i, res)
        }));
    }
    let mut success_count = 0;
    for h in handles {
        let (i, res) = h.await?;
        if let Ok(r) = &res {
            if r.success {
                success_count += 1;
            }
        }
        print_result(&format!("race task {i}"), &res);
    }
    println!(
        "\nExpected exactly 1 success out of 8 concurrent attempts on the same key: got {success_count}"
    );

    Ok(())
}
