use std::sync::Arc;
use std::time::Duration;

use futures::StreamExt;
use hyper::StatusCode;
use insta::{assert_json_snapshot, assert_snapshot};
use libsql::{params, Database};
use libsql_server::config::UserApiConfig;
use libsql_server::hrana_proto::{self, Batch, BatchStep, Stmt};
use prost::Message as _;
use serde_json::json;
use tokio::sync::Notify;

use crate::common::http::Client;
use crate::common::net::{init_tracing, SimServer as _, TestServer, TurmoilConnector};

#[test]
fn sample_request() {
    let mut sim = turmoil::Builder::new()
        .simulation_duration(Duration::from_secs(1000))
        .build();
    sim.host("primary", super::make_standalone_server);
    sim.client("client", async {
        let batch = Batch {
            steps: vec![BatchStep {
                condition: None,
                stmt: Stmt {
                    sql: Some("create table test (x)".to_string()),
                    ..Default::default()
                },
            }],
            replication_index: None,
        };
        let client = Client::new();

        let resp = client
            .post(
                "http://primary:8080/v1/batch",
                serde_json::json!({ "batch": batch }),
            )
            .await
            .unwrap();

        let mut json = resp.json_value().await.unwrap();

        for result in json["result"]["step_results"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
        {
            result
                .as_object_mut()
                .unwrap()
                .remove("query_duration_ms")
                .expect("expected query_duration_ms");
        }

        assert_json_snapshot!(json);

        Ok(())
    });

    sim.run().unwrap();
}

#[test]
fn execute_individual_statements() {
    let mut sim = turmoil::Builder::new()
        .simulation_duration(Duration::from_secs(1000))
        .build();
    sim.host("primary", super::make_standalone_server);
    sim.client("client", async {
        let db = Database::open_remote_with_connector("http://primary:8080", "", TurmoilConnector)?;
        let conn = db.connect()?;

        conn.execute("create table t(x text)", ()).await?;
        conn.execute("insert into t(x) values(?)", params!["hello"])
            .await?;
        let mut rows = conn
            .query("select * from t where x = ?", params!["hello"])
            .await?;

        assert_eq!(rows.column_count(), 1);
        assert_eq!(rows.column_name(0), Some("x"));
        assert_eq!(rows.next().await?.unwrap().get::<String>(0)?, "hello");
        assert!(rows.next().await?.is_none());

        Ok(())
    });

    sim.run().unwrap();
}

#[test]
fn execute_batch() {
    let mut sim = turmoil::Builder::new()
        .simulation_duration(Duration::from_secs(1000))
        .build();
    sim.host("primary", super::make_standalone_server);
    sim.client("client", async {
        let db = Database::open_remote_with_connector("http://primary:8080", "", TurmoilConnector)?;
        let conn = db.connect()?;

        conn.execute_batch(
            r#"
        begin;
        create table t(x text);
        insert into t(x) values('hello; world');
        end;"#,
        )
        .await?;
        let mut rows = conn
            .query("select * from t where x = ?", params!["hello; world"])
            .await?;

        assert_eq!(rows.column_count(), 1);
        assert_eq!(rows.column_name(0), Some("x"));
        assert_eq!(
            rows.next().await?.unwrap().get::<String>(0)?,
            "hello; world"
        );
        assert!(rows.next().await?.is_none());

        Ok(())
    });

    sim.run().unwrap();
}

#[test]
fn execute_batch_returning() {
    let mut sim = turmoil::Builder::new()
        .simulation_duration(Duration::from_secs(1000))
        .build();
    sim.host("primary", super::make_standalone_server);
    sim.client("client", async {
        let db = Database::open_remote_with_connector("http://primary:8080", "", TurmoilConnector)?;
        let conn = db.connect()?;

        let mut batch_rows = conn
            .execute_transactional_batch(
                r#"
        create table t(x text);
        insert into t(x) values('hello; world') RETURNING *;
        "#,
            )
            .await?;

        batch_rows.next_stmt_row();

        let mut rows = batch_rows.next_stmt_row().unwrap().unwrap();

        assert!(batch_rows.next_stmt_row().is_none());

        assert_eq!(rows.column_count(), 1);
        assert_eq!(rows.column_name(0), Some("x"));
        assert_eq!(
            rows.next().await?.unwrap().get::<String>(0)?,
            "hello; world"
        );
        assert!(rows.next().await?.is_none());

        let mut batch_rows = conn
            .execute_batch(
                r#"
        create table t2(x text);
        insert into t2(x) values('hello; world') RETURNING *;
        "#,
            )
            .await?;

        batch_rows.next_stmt_row();

        let mut rows = batch_rows.next_stmt_row().unwrap().unwrap();

        assert!(batch_rows.next_stmt_row().is_none());

        assert_eq!(rows.column_count(), 1);
        assert_eq!(rows.column_name(0), Some("x"));
        assert_eq!(
            rows.next().await?.unwrap().get::<String>(0)?,
            "hello; world"
        );
        assert!(rows.next().await?.is_none());

        Ok(())
    });

    sim.run().unwrap();
}

#[test]
fn multistatement_query() {
    let mut sim = turmoil::Builder::new()
        .simulation_duration(Duration::from_secs(1000))
        .build();
    sim.host("primary", super::make_standalone_server);
    sim.client("client", async {
        let db = Database::open_remote_with_connector("http://primary:8080", "", TurmoilConnector)?;
        let conn = db.connect()?;
        let mut rows = conn
            .query("select 1 + ?; select 'abc';", params![1])
            .await?;

        assert_eq!(rows.column_count(), 1);
        assert_eq!(rows.next().await?.unwrap().get::<i32>(0)?, 2);
        assert!(rows.next().await?.is_none());

        Ok(())
    });

    sim.run().unwrap();
}

#[test]
fn affected_rows_and_last_rowid() {
    let mut sim = turmoil::Builder::new()
        .simulation_duration(Duration::from_secs(1000))
        .build();
    sim.host("primary", super::make_standalone_server);
    sim.client("client", async {
        let db = Database::open_remote_with_connector("http://primary:8080", "", TurmoilConnector)?;
        let conn = db.connect()?;

        conn.execute(
            "create table t(id integer primary key autoincrement, x text);",
            (),
        )
        .await?;

        let r = conn.execute("insert into t(x) values('a');", ()).await?;
        assert_eq!(r, 1, "1st row inserted");
        assert_eq!(conn.last_insert_rowid(), 1, "1st row id");

        let r = conn
            .execute("insert into t(x) values('b'),('c');", ())
            .await?;
        assert_eq!(r, 2, "2nd and 3rd rows inserted");
        assert_eq!(conn.last_insert_rowid(), 3, "3rd row id");

        let r = conn.execute("update t set x = 'd';", ()).await?;
        assert_eq!(r, 3, "all three rows updated");
        assert_eq!(conn.last_insert_rowid(), 3, "last row id unchanged");

        Ok(())
    });

    sim.run().unwrap();
}

#[test]
fn stats() {
    let mut sim = turmoil::Builder::new()
        .simulation_duration(Duration::from_secs(1000))
        .build();
    sim.host("primary", super::make_standalone_server);
    sim.client("client", async {
        let req = serde_json::json!({
            "requests": [
                {"type": "execute", "stmt": { "sql": "CREATE TABLE foo (x INT)" }},
                {"type": "execute", "stmt": { "sql": "INSERT INTO foo VALUES (42)"}},
                {"type": "execute", "stmt": { "sql": "SELECT * FROM foo"}}
            ]
        });
        let client = Client::new();

        let resp = client
            .post("http://primary:8080/v2/pipeline", req)
            .await
            .unwrap();

        let mut json = resp.json_value().await.unwrap();
        json.as_object_mut().unwrap().remove("baton");

        for results in json["results"].as_array_mut().unwrap().iter_mut() {
            results["response"]["result"]
                .as_object_mut()
                .unwrap()
                .remove("query_duration_ms")
                .expect("expected query_duration_ms");
        }

        assert_json_snapshot!(json);

        Ok(())
    });

    sim.run().unwrap();
}

#[test]
fn stats_legacy() {
    let mut sim = turmoil::Builder::new()
        .simulation_duration(Duration::from_secs(1000))
        .build();
    sim.host("primary", super::make_standalone_server);
    sim.client("client", async {
        let req = serde_json::json!({
            "statements": [
                "CREATE TABLE foo (x INT)",
                "INSERT INTO foo VALUES (42)",
                "SELECT * FROM foo"
            ]
        });
        let client = Client::new();

        let resp = client.post("http://primary:8080/", req).await.unwrap();

        let mut json = resp.json_value().await.unwrap();

        for result in json.as_array_mut().unwrap() {
            result["results"]
                .as_object_mut()
                .unwrap()
                .remove("query_duration_ms")
                .expect("expected query_duration_ms");
        }

        assert_json_snapshot!(json);

        Ok(())
    });

    sim.run().unwrap();
}

#[test]
fn stream() {
    let mut sim = turmoil::Builder::new()
        .simulation_duration(Duration::from_secs(1000))
        .build();
    sim.host("primary", super::make_standalone_server);
    sim.client("client", async {
        let db = Database::open_remote_with_connector("http://primary:8080", "", TurmoilConnector)?;
        let conn = db.connect()?;

        conn.execute("create table t(x text)", ()).await?;
        conn.execute("insert into t(x) values(?)", params!["hello"])
            .await?;

        conn.execute("insert into t(x) values(?)", params!["hello"])
            .await?;

        conn.execute("insert into t(x) values(?)", params!["hello"])
            .await?;

        conn.execute("insert into t(x) values(?)", params!["hello"])
            .await?;

        let rows = conn
            .query("select * from t where x = ?", params!["hello"])
            .await?
            .into_stream();

        let rows = rows.collect::<Vec<_>>().await;

        assert_eq!(rows.len(), 4);

        Ok(())
    });

    sim.run().unwrap();
}

#[test]
fn reindex_statement() {
    let mut sim = turmoil::Builder::new()
        .simulation_duration(Duration::from_secs(1000))
        .build();
    sim.host("primary", super::make_standalone_server);
    sim.client("client", async {
        let db = Database::open_remote_with_connector("http://primary:8080", "", TurmoilConnector)?;
        let conn = db.connect()?;

        conn.execute("create table t(x text)", ()).await?;
        conn.execute("create index t_idx on t(x)", ()).await?;
        conn.execute("insert into t(x) values(?)", params!["hello"])
            .await?;
        conn.execute("insert into t(x) values(?)", params!["hello"])
            .await?;
        conn.execute("reindex t_idx", ()).await?;

        Ok(())
    });

    sim.run().unwrap();
}

#[test]
fn test_simulate_vector_index_load_from_dump() {
    let mut sim = turmoil::Builder::new()
        .simulation_duration(Duration::from_secs(1000))
        .build();
    sim.host("primary", super::make_standalone_server);
    sim.client("client", async {
        let db = Database::open_remote_with_connector("http://primary:8080", "", TurmoilConnector)?;
        let conn = db.connect()?;

        conn.execute("CREATE TABLE t ( v FLOAT32(2) );", ()).await?;
        conn.execute("CREATE TABLE t_idx_shadow(index_key  INTEGER , data BLOB, PRIMARY KEY (index_key));", ()).await?;
        conn.execute("CREATE TABLE libsql_vector_meta_shadow ( name TEXT PRIMARY KEY, metadata BLOB ) WITHOUT ROWID", ()).await?;
        conn.execute("INSERT INTO libsql_vector_meta_shadow VALUES ('t_idx', x'');", ()).await?;
        conn.execute("INSERT INTO t VALUES (vector('[1,2]')), (vector('[2,3]'));", ()).await?;
        conn.execute("CREATE INDEX t_idx ON t (libsql_vector_idx(v));", ()).await?;

        Ok(())
    });

    sim.run().unwrap();
}

#[test]
fn baton_errors() {
    async fn pipeline(
        client: &Client,
        baton: &serde_json::Value,
        requests: serde_json::Value,
    ) -> (StatusCode, serde_json::Value) {
        let resp = client
            .post(
                "http://primary:8080/v3/pipeline",
                json!({ "baton": baton, "requests": requests }),
            )
            .await
            .unwrap();
        (resp.status(), resp.json_value().await.unwrap())
    }

    let mut sim = turmoil::Builder::new()
        .simulation_duration(Duration::from_secs(1000))
        .build();
    sim.host("primary", super::make_standalone_server);
    sim.client("client", async {
        let client = Client::new();

        let (_, resp) = pipeline(&client, &json!(null), json!([])).await;
        let used_baton = resp["baton"].clone();
        let (_, resp) = pipeline(&client, &used_baton, json!([])).await;
        let baton = resp["baton"].clone();

        let (status, resp) = pipeline(&client, &used_baton, json!([])).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(
            resp,
            json!({
                "message": "Received a baton that has already been used",
                "code": "BATON_REUSED",
            })
        );

        let requests = json!([{ "type": "close" }, { "type": "get_autocommit" }]);
        let (status, resp) = pipeline(&client, &baton, requests).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(
            resp,
            json!({
                "message": "Stream for this baton was closed",
                "code": "BATON_STREAM_CLOSED",
            })
        );

        let (status, resp) = pipeline(&client, &baton, json!([])).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(
            resp,
            json!({
                "message": "Received an invalid baton",
                "code": "BATON_INVALID",
            })
        );

        Ok(())
    });

    sim.run().unwrap();
}

#[test]
fn baton_error_protobuf() {
    let mut sim = turmoil::Builder::new()
        .simulation_duration(Duration::from_secs(1000))
        .build();
    sim.host("primary", super::make_standalone_server);
    sim.client("client", async {
        let body = hrana_proto::PipelineReqBody {
            baton: Some("invalid".to_string()),
            requests: vec![],
        };
        let req = hyper::Request::post("http://primary:8080/v3-protobuf/pipeline")
            .body(hyper::Body::from(body.encode_to_vec()))?;

        let client = hyper::Client::builder().build::<_, hyper::Body>(TurmoilConnector);
        let resp = client.request(req).await?;
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
        assert_eq!(resp.headers()["content-type"], "application/x-protobuf");

        let body = hyper::body::to_bytes(resp.into_body()).await?;
        let err = hrana_proto::Error::decode(body)?;
        assert_eq!(err.message, "Received an invalid baton");
        assert_eq!(err.code, "BATON_INVALID");

        Ok(())
    });

    sim.run().unwrap();
}

#[test]
fn server_restart_query_execute_invalid_baton() {
    server_restart(|notify, db| async move {
        let conn = db.connect().unwrap();

        conn.query("select 1;", ()).await.unwrap();

        notify.notify_waiters();
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;

        let err = conn.execute("select 1;", ()).await.unwrap_err();
        assert_snapshot!(err);

        Ok(())
    });
}

#[test]
fn server_restart_txn_execute_execute_invalid_baton() {
    server_restart(|notify, db| async move {
        let conn = db.connect().unwrap();

        let txn = conn.transaction().await.unwrap();

        txn.execute("select 1;", ()).await.unwrap();

        notify.notify_waiters();

        tokio::time::sleep(std::time::Duration::from_secs(1)).await;

        let err = txn.execute("select 1;", ()).await.unwrap_err();

        assert_snapshot!(err);

        Ok(())
    });
}

#[test]
fn server_restart_txn_query_execute_invalid_baton() {
    server_restart(|notify, db| async move {
        let conn = db.connect().unwrap();

        let txn = conn.transaction().await.unwrap();

        txn.query("select 1;", ()).await.unwrap();

        notify.notify_waiters();

        tokio::time::sleep(std::time::Duration::from_secs(1)).await;

        let err = txn.execute("select 1;", ()).await.unwrap_err();

        assert_snapshot!(err);

        Ok(())
    });
}

#[test]
fn server_restart_txn_execute_query_invalid_baton() {
    server_restart(|notify, db| async move {
        let conn = db.connect().unwrap();

        let txn = conn.transaction().await.unwrap();

        txn.execute("select 1;", ()).await.unwrap();

        notify.notify_waiters();

        tokio::time::sleep(std::time::Duration::from_secs(1)).await;

        let err = txn.query("select 1;", ()).await.unwrap_err();

        assert_snapshot!(err);

        Ok(())
    });
}

#[test]
fn server_restart_execute_query() {
    server_restart(|notify, db| async move {
        let conn = db.connect().unwrap();
        conn.execute("select 1;", ()).await.unwrap();

        notify.notify_waiters();

        tokio::time::sleep(std::time::Duration::from_secs(1)).await;

        conn.query("select 1;", ()).await.unwrap();

        Ok(())
    });
}

#[test]
fn server_timeout() {
    server_restart(|_notify, db| async move {
        let conn = db.connect().unwrap();
        conn.query("select 1;", ()).await.unwrap();

        tokio::time::sleep(std::time::Duration::from_secs(20)).await;

        let err = conn.execute("select 1;", ()).await.unwrap_err();

        assert_snapshot!(err);

        let conn = db.connect().unwrap();
        conn.execute("select 1;", ()).await.unwrap();

        tokio::time::sleep(std::time::Duration::from_secs(20)).await;

        conn.execute("select 1;", ()).await.unwrap();

        Ok(())
    });
}

#[track_caller]
fn server_restart<F, Fut>(f: F)
where
    F: Fn(Arc<Notify>, Database) -> Fut + 'static,
    Fut: std::future::Future<Output = Result<(), libsql::Error>> + 'static,
{
    let mut sim = turmoil::Builder::new()
        .simulation_duration(Duration::from_secs(1000))
        .build();

    init_tracing();

    let notify = Arc::new(Notify::new());

    let notify_clone = notify.clone();

    sim.host("primary", move || {
        let notify = notify.clone();
        async move {
            let tmp = tempfile::tempdir()?;

            let make_server = || TestServer {
                path: tmp.path().to_owned().into(),
                user_api_config: UserApiConfig {
                    hrana_ws_acceptor: None,
                    ..Default::default()
                },
                ..Default::default()
            };

            let server = make_server();

            tokio::select! {
                res = server.start_sim(8080) => {
                    res.unwrap()
                }
                _ = notify.notified() => (),
            }

            let server = make_server();
            server.start_sim(8080).await.unwrap();

            Ok(())
        }
    });

    sim.client("client", async move {
        let db = Database::open_remote_with_connector("http://primary:8080", "", TurmoilConnector)?;

        f(notify_clone, db).await.unwrap();

        Ok(())
    });

    sim.run().unwrap();
}
