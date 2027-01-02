#![cfg(feature = "core")]
#![allow(deprecated)]

use libsql::{Connection, Database, Error, Limit};
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;

// Count requested Rust allocation bytes, not wall-clock time. The batch runs
// synchronously on this test thread, so unrelated test allocations are ignored.
thread_local! {
    static ALLOCATED: Cell<Option<usize>> = const { Cell::new(None) };
}

struct CountingAllocator;

fn record(bytes: usize) {
    let _ = ALLOCATED.try_with(|counter| {
        if let Some(total) = counter.get() {
            counter.set(Some(total.saturating_add(bytes)));
        }
    });
}

// SAFETY: All operations forward the same pointer/layout to System.
unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        record(layout.size());
        unsafe { System.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        record(layout.size());
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        record(size);
        unsafe { System.realloc(ptr, layout, size) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static ALLOCATOR: CountingAllocator = CountingAllocator;

async fn setup() -> Connection {
    let conn = Database::open(":memory:").unwrap().connect().unwrap();
    conn.execute("CREATE TABLE entries (value INTEGER UNIQUE)", ())
        .await
        .unwrap();
    conn
}

async fn count(conn: &Connection) -> i64 {
    let mut rows = conn
        .query("SELECT count(*) FROM entries", ())
        .await
        .unwrap();
    rows.next().await.unwrap().unwrap().get(0).unwrap()
}

async fn measure(transactional: bool, n: usize) -> usize {
    let conn = setup().await;
    let script = (0..n)
        .map(|i| format!("INSERT INTO entries VALUES ({i});\n"))
        .collect::<String>();
    let length = script.len();
    ALLOCATED.with(|counter| counter.set(Some(0)));
    if transactional {
        conn.execute_transactional_batch(&script).await.unwrap();
    } else {
        conn.execute_batch(&script).await.unwrap();
    }
    let bytes = ALLOCATED.with(|counter| counter.replace(None).unwrap());
    assert_eq!(count(&conn).await, n as i64);
    eprintln!(
        "transactional={transactional} statements={n} sql_bytes={length} allocated_bytes={bytes}"
    );
    bytes
}

async fn assert_linear(transactional: bool) {
    let small = measure(transactional, 1024).await;
    let large = measure(transactional, 2048).await;
    // Doubling the script should not quadruple the allocated bytes.
    // Allow generous headroom for container growth and fixed parser overhead.
    assert!(large < 3 * small, "allocated {large} vs {small} bytes");
}

#[tokio::test]
async fn batch_allocation_growth_is_linear() {
    assert_linear(false).await;
}

#[tokio::test]
async fn transactional_batch_allocation_growth_is_linear() {
    assert_linear(true).await;
}

#[tokio::test]
async fn batch_preserves_comments_rows_and_nuls() {
    let conn = setup().await;
    for script in [
        "",
        " \t\n",
        "-- comment; only",
        "/* ; */",
        "\0",
        "\0INSERT INTO entries VALUES (9)",
    ] {
        let mut batch = conn.execute_batch(script).await.unwrap();
        assert!(batch.next_stmt_row().is_none());
    }
    let mut batch = conn
        .execute_batch(
            "/* semicolon ; 🦀 */ INSERT INTO entries VALUES (1); SELECT 'é;🦀'; -- ;\nSELECT 2",
        )
        .await
        .unwrap();
    assert!(batch.next_stmt_row().unwrap().is_none());
    let mut rows = batch.next_stmt_row().unwrap().unwrap();
    assert_eq!(
        rows.next()
            .await
            .unwrap()
            .unwrap()
            .get::<String>(0)
            .unwrap(),
        "é;🦀"
    );
    assert!(rows.next().await.unwrap().is_none());
    let mut rows = batch.next_stmt_row().unwrap().unwrap();
    assert_eq!(
        rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap(),
        2
    );
    assert!(batch.next_stmt_row().is_none());
    conn.execute_batch("INSERT INTO entries VALUES (2);\0INSERT INTO entries VALUES (3);")
        .await
        .unwrap();
    conn.execute_batch("INSERT INTO entries VALUES (4)\0")
        .await
        .unwrap();
    assert_eq!(count(&conn).await, 3);
}

#[tokio::test]
async fn batches_preserve_error_and_transaction_semantics() {
    let conn = setup().await;
    let err = conn
        .execute_batch(
            "INSERT INTO entries VALUES (1); INVALID SQL; INSERT INTO entries VALUES (2)",
        )
        .await
        .err()
        .unwrap();
    assert!(matches!(err, Error::SqliteFailure(1, _)));
    assert_eq!(count(&conn).await, 1);
    let err = conn
        .execute_transactional_batch("INSERT INTO entries VALUES (2); INVALID SQL")
        .await
        .unwrap_err();
    assert!(matches!(err, Error::SqliteFailure(1, _)));
    assert_eq!(count(&conn).await, 1);
    assert!(conn
        .execute_transactional_batch(
            "INSERT INTO entries VALUES (2); INSERT INTO entries VALUES (1)"
        )
        .await
        .is_err());
    assert_eq!(count(&conn).await, 1);
    assert!(conn
        .execute_transactional_batch("INSERT INTO entries VALUES (2); COMMIT;")
        .await
        .is_err());
    assert_eq!(count(&conn).await, 1);
    for script in [
        "",
        " \n",
        "-- comment; only",
        "/* ; */",
        "\0INSERT INTO entries VALUES (9)",
    ] {
        conn.execute_transactional_batch(script).await.unwrap();
    }
    conn.execute_transactional_batch(
        "/* ; 🦀 */ INSERT INTO entries VALUES (2);\0INSERT INTO entries VALUES (3);",
    )
    .await
    .unwrap();
    conn.execute_transactional_batch("INSERT INTO entries VALUES (4)\0")
        .await
        .unwrap();
    assert_eq!(count(&conn).await, 3);
}

#[tokio::test]
async fn batches_preserve_sql_length_limit() {
    let conn = setup().await;
    conn.set_limit(Limit::SqlLength, 64).unwrap();
    let script = "INSERT INTO entries VALUES (1); INSERT INTO entries VALUES (2); INSERT INTO entries VALUES (3);";
    let err = conn.execute_batch(script).await.err().unwrap();
    assert!(
        matches!(err, Error::SqliteFailure(18, ref message) if message == "statement too long"),
        "{err:?}"
    );
    let err = conn.execute_transactional_batch(script).await.unwrap_err();
    assert!(
        matches!(err, Error::SqliteFailure(18, ref message) if message == "statement too long"),
        "{err:?}"
    );
    assert_eq!(count(&conn).await, 0);

    // Length exactly at the configured limit is still allowed.
    let conn = setup().await;
    conn.set_limit(Limit::SqlLength, script.len() as i32)
        .unwrap();
    conn.execute_batch(script).await.unwrap();
    assert_eq!(count(&conn).await, 3);

    // An already NUL-terminated input historically uses SQLite's per-statement
    // limit rather than the total input length. Do not change that behavior.
    let terminated = format!("{script}\0");
    for transactional in [false, true] {
        let conn = setup().await;
        conn.set_limit(Limit::SqlLength, 64).unwrap();
        if transactional {
            conn.execute_transactional_batch(&terminated).await.unwrap();
        } else {
            conn.execute_batch(&terminated).await.unwrap();
        }
        assert_eq!(count(&conn).await, 3);
    }
}

#[tokio::test]
#[ignore = "manual local timing; allocation tests are the deterministic regression"]
async fn batch_timing() {
    for n in [2_000, 4_000, 8_000, 16_000] {
        let script = (0..n)
            .map(|i| format!("INSERT INTO entries VALUES ({i:08});\n"))
            .collect::<String>();
        let mut timings = Vec::new();
        for _ in 0..3 {
            let conn = setup().await;
            let begin = std::time::Instant::now();
            conn.execute_transactional_batch(&script).await.unwrap();
            timings.push(begin.elapsed());
            assert_eq!(count(&conn).await, n);
        }
        timings.sort();
        eprintln!(
            "statements={n} sql_bytes={} median_ms={:.3}",
            script.len(),
            timings[1].as_secs_f64() * 1e3
        );
    }
}
