#![allow(deprecated)]

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering};

use libsql::Database;

struct CountingAllocator;

static ALLOCATED: AtomicUsize = AtomicUsize::new(0);

unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        ALLOCATED.fetch_add(layout.size(), Ordering::Relaxed);
        System.alloc(layout)
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        System.dealloc(ptr, layout)
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        ALLOCATED.fetch_add(new_size, Ordering::Relaxed);
        System.realloc(ptr, layout, new_size)
    }
}

#[global_allocator]
static GLOBAL: CountingAllocator = CountingAllocator;

const STATEMENTS: usize = 4000;
const MAX_ALLOCATED: usize = 8 * 1024 * 1024;

fn statement() -> String {
    "SELECT 1 WHERE 0;\n".repeat(STATEMENTS)
}

#[tokio::test(flavor = "current_thread")]
async fn execute_batch_allocates_linear_memory() {
    let db = Database::open(":memory:").unwrap();
    let conn = db.connect().unwrap();
    let sql = statement();

    ALLOCATED.store(0, Ordering::SeqCst);
    conn.execute_batch(&sql).await.unwrap();
    let allocated = ALLOCATED.load(Ordering::SeqCst);

    assert!(
        allocated < MAX_ALLOCATED,
        "execute_batch allocated {allocated} bytes for {} bytes of SQL",
        sql.len()
    );
}

#[tokio::test(flavor = "current_thread")]
async fn execute_transactional_batch_allocates_linear_memory() {
    let db = Database::open(":memory:").unwrap();
    let conn = db.connect().unwrap();
    let sql = statement();

    ALLOCATED.store(0, Ordering::SeqCst);
    conn.execute_transactional_batch(&sql).await.unwrap();
    let allocated = ALLOCATED.load(Ordering::SeqCst);

    assert!(
        allocated < MAX_ALLOCATED,
        "execute_transactional_batch allocated {allocated} bytes for {} bytes of SQL",
        sql.len()
    );
}
