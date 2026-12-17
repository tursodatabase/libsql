use libsql::{Builder, Error};

macro_rules! mismatch_test {
    ($name:ident, $ty:ty, $sql:expr) => {
        #[tokio::test]
        async fn $name() {
            let db = Builder::new_local(":memory:").build().await.unwrap();
            let conn = db.connect().unwrap();
            let mut rows = conn.query($sql, ()).await.unwrap();
            let row = rows.next().await.unwrap().unwrap();
            assert!(matches!(row.get::<$ty>(0), Err(Error::InvalidColumnType)));
        }
    };
}

mismatch_test!(text_as_i32, i32, "SELECT 'text'");
mismatch_test!(text_as_u32, u32, "SELECT 'text'");
mismatch_test!(text_as_i64, i64, "SELECT 'text'");
mismatch_test!(text_as_u64, u64, "SELECT 'text'");
mismatch_test!(integer_as_f64, f64, "SELECT 42");
mismatch_test!(text_as_blob, Vec<u8>, "SELECT 'text'");
mismatch_test!(text_as_byte_array, [u8; 2], "SELECT 'text'");
mismatch_test!(integer_as_string, String, "SELECT 42");
mismatch_test!(text_as_bool, bool, "SELECT 'text'");
mismatch_test!(text_as_optional_integer, Option<i64>, "SELECT 'text'");

#[tokio::test]
async fn valid_types_and_existing_errors_are_preserved() {
    let db = Builder::new_local(":memory:").build().await.unwrap();
    let conn = db.connect().unwrap();
    let mut rows = conn
        .query("SELECT 'text', 42, 1.5, x'0102', NULL", ())
        .await
        .unwrap();
    let row = rows.next().await.unwrap().unwrap();

    assert_eq!(row.get::<String>(0).unwrap(), "text");
    assert_eq!(row.get::<i32>(1).unwrap(), 42);
    assert_eq!(row.get::<u32>(1).unwrap(), 42);
    assert_eq!(row.get::<i64>(1).unwrap(), 42);
    assert_eq!(row.get::<u64>(1).unwrap(), 42);
    assert_eq!(row.get::<f64>(2).unwrap(), 1.5);
    assert_eq!(row.get::<Vec<u8>>(3).unwrap(), [1, 2]);
    assert_eq!(row.get::<[u8; 2]>(3).unwrap(), [1, 2]);
    assert!(matches!(
        row.get::<[u8; 3]>(3),
        Err(Error::InvalidBlobSize(3))
    ));
    assert!(matches!(row.get::<i64>(4), Err(Error::NullValue)));
    assert_eq!(row.get::<Option<i64>>(4).unwrap(), None);

    let mut rows = conn.query("SELECT 0, 1, 2", ()).await.unwrap();
    let row = rows.next().await.unwrap().unwrap();
    assert!(!row.get::<bool>(0).unwrap());
    assert!(row.get::<bool>(1).unwrap());
    assert!(matches!(row.get::<bool>(2), Err(Error::InvalidColumnType)));
}
