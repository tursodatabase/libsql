#![cfg(feature = "remote")]

use hyper::service::{make_service_fn, service_fn};
use hyper::{Body, Request, Response};
use libsql_hrana::proto::{
    BatchResult, Col, DescribeResult, PipelineReqBody, PipelineRespBody, Row, StmtResult,
    StreamRequest, StreamResponse, StreamResult, Value,
};
use serde_json::json;
use std::collections::HashMap;
use std::convert::Infallible;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

#[derive(Default)]
struct MockStreamState {
    foreign_keys: bool,
    is_autocommit: bool,
}

impl MockStreamState {
    fn new() -> Self {
        Self {
            foreign_keys: true,
            is_autocommit: true,
        }
    }
}

#[derive(Clone, Default)]
struct MockHranaServer {
    streams: Arc<Mutex<HashMap<String, MockStreamState>>>,
    next_stream_id: Arc<AtomicU64>,
}

impl MockHranaServer {
    async fn handle(&self, req: Request<Body>) -> Result<Response<Body>, Infallible> {
        let path = req.uri().path().to_owned();
        let body = hyper::body::to_bytes(req.into_body()).await.unwrap();
        let response = match path.as_str() {
            "/v3/pipeline" => self.handle_pipeline(&body),
            "/v3/cursor" => self.handle_cursor(&body),
            _ => Response::builder().status(404).body(Body::empty()).unwrap(),
        };
        Ok(response)
    }

    fn stream_for_baton(&self, baton: Option<String>) -> (String, bool) {
        if let Some(baton) = baton {
            let exists = self.streams.lock().unwrap().contains_key(&baton);
            return (baton, exists);
        }

        let id = self.next_stream_id.fetch_add(1, Ordering::SeqCst);
        let baton = format!("stream-{id}");
        self.streams
            .lock()
            .unwrap()
            .insert(baton.clone(), MockStreamState::new());
        (baton, true)
    }

    fn handle_pipeline(&self, body: &[u8]) -> Response<Body> {
        let req: PipelineReqBody = serde_json::from_slice(body).unwrap();
        let (baton, valid) = self.stream_for_baton(req.baton);
        if !valid {
            return Response::builder()
                .status(400)
                .body(Body::from(
                    json!({"message": "The stream has expired due to inactivity", "code": "STREAM_EXPIRED"}).to_string(),
                ))
                .unwrap();
        }

        let mut results = Vec::new();
        let mut close = false;
        for request in req.requests {
            let response = match request {
                StreamRequest::Batch(batch_req) => {
                    let result = self.execute_batch(&baton, batch_req.batch);
                    StreamResponse::Batch(libsql_hrana::proto::BatchStreamResp { result })
                }
                StreamRequest::GetAutocommit(_) => {
                    let is_autocommit = self.streams.lock().unwrap()[&baton].is_autocommit;
                    StreamResponse::GetAutocommit(libsql_hrana::proto::GetAutocommitStreamResp {
                        is_autocommit,
                    })
                }
                StreamRequest::Describe(describe) => {
                    let sql = describe.sql.unwrap_or_default();
                    let cols = if sql.eq_ignore_ascii_case("pragma foreign_keys") {
                        vec![libsql_hrana::proto::DescribeCol {
                            name: "foreign_keys".to_string(),
                            decltype: None,
                        }]
                    } else {
                        Vec::new()
                    };
                    StreamResponse::Describe(libsql_hrana::proto::DescribeStreamResp {
                        result: DescribeResult {
                            params: Vec::new(),
                            cols,
                            is_explain: false,
                            is_readonly: true,
                        },
                    })
                }
                StreamRequest::Close(_) => {
                    close = true;
                    StreamResponse::Close(libsql_hrana::proto::CloseStreamResp {})
                }
                other => panic!("unexpected mock Hrana request: {other:?}"),
            };
            results.push(StreamResult::Ok { response });
        }

        let response_baton = if close {
            self.streams.lock().unwrap().remove(&baton);
            None
        } else {
            Some(baton)
        };
        let body = serde_json::to_string(&PipelineRespBody {
            baton: response_baton,
            base_url: None,
            results,
        })
        .unwrap();
        Response::new(Body::from(body))
    }

    fn execute_batch(&self, baton: &str, batch: libsql_hrana::proto::Batch) -> BatchResult {
        let mut step_results = Vec::new();
        let mut step_errors = Vec::new();
        for step in batch.steps {
            let sql = step.stmt.sql.unwrap_or_default();
            let normalized = sql.trim().trim_end_matches(';').to_ascii_lowercase();
            let mut streams = self.streams.lock().unwrap();
            let state = streams.get_mut(baton).unwrap();

            let mut rows = Vec::new();
            let mut cols = Vec::new();
            if normalized == "pragma foreign_keys = off" || normalized == "pragma foreign_keys = 0"
            {
                state.foreign_keys = false;
            } else if normalized == "pragma foreign_keys = on"
                || normalized == "pragma foreign_keys = 1"
            {
                state.foreign_keys = true;
            } else if normalized == "pragma foreign_keys" {
                cols.push(Col {
                    name: Some("foreign_keys".to_string()),
                    decltype: None,
                });
                rows.push(Row {
                    values: vec![Value::Integer {
                        value: i64::from(state.foreign_keys),
                    }],
                });
            } else if normalized.starts_with("begin") {
                state.is_autocommit = false;
            } else if normalized == "commit" || normalized == "rollback" {
                state.is_autocommit = true;
            }

            step_results.push(Some(StmtResult {
                cols,
                rows,
                affected_row_count: 0,
                last_insert_rowid: None,
                replication_index: None,
                rows_read: 0,
                rows_written: 0,
                query_duration_ms: 0.0,
            }));
            step_errors.push(None);
        }
        BatchResult {
            step_results,
            step_errors,
            replication_index: None,
        }
    }

    fn handle_cursor(&self, body: &[u8]) -> Response<Body> {
        let req: libsql_hrana::proto::CursorReqBody = serde_json::from_slice(body).unwrap();
        let (baton, valid) = self.stream_for_baton(req.baton);
        if !valid {
            return Response::builder()
                .status(400)
                .body(Body::from(
                    json!({"message": "The stream has expired due to inactivity", "code": "STREAM_EXPIRED"}).to_string(),
                ))
                .unwrap();
        }

        let foreign_keys = self.streams.lock().unwrap()[&baton].foreign_keys;
        let mut lines = vec![json!({"baton": baton, "base_url": null}).to_string()];
        for (step_index, step) in req.batch.steps.iter().enumerate() {
            let sql = step.stmt.sql.as_deref().unwrap_or_default();
            if sql
                .trim()
                .trim_end_matches(';')
                .eq_ignore_ascii_case("pragma foreign_keys")
            {
                lines.push(
                    json!({
                        "type": "step_begin",
                        "step": step_index as u32,
                        "cols": [{"name": "foreign_keys", "decltype": null}],
                    })
                    .to_string(),
                );
                lines.push(
                    json!({
                        "type": "row",
                        "row": [{"type": "integer", "value": i64::from(foreign_keys).to_string()}],
                    })
                    .to_string(),
                );
                lines.push(
                    json!({
                        "type": "step_end",
                        "affected_row_count": 0,
                        "last_inserted_rowid": null,
                    })
                    .to_string(),
                );
            } else {
                panic!("unexpected mock Hrana cursor SQL: {sql}");
            }
        }
        Response::new(Body::from(format!("{}\n", lines.join("\n"))))
    }
}

async fn start_mock_hrana_server() -> String {
    let listener = std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let addr = listener.local_addr().unwrap();
    let server = MockHranaServer::default();

    tokio::spawn(async move {
        let make_service = make_service_fn(move |_| {
            let server = server.clone();
            async move {
                Ok::<_, Infallible>(service_fn(move |req| {
                    let server = server.clone();
                    async move { server.handle(req).await }
                }))
            }
        });
        hyper::Server::from_tcp(listener)
            .unwrap()
            .serve(make_service)
            .await
            .unwrap();
    });

    format!("http://{addr}")
}

#[tokio::test]
async fn remote_connection_preserves_foreign_keys_before_transaction() {
    let url = start_mock_hrana_server().await;
    let db = libsql::Builder::new_remote(url, String::new())
        .connector(hyper::client::HttpConnector::new())
        .build()
        .await
        .unwrap();
    let conn = db.connect().unwrap();

    conn.execute("PRAGMA foreign_keys = OFF", ()).await.unwrap();
    conn.execute("BEGIN", ()).await.unwrap();

    let mut rows = conn.query("PRAGMA foreign_keys", ()).await.unwrap();
    let row = rows.next().await.unwrap().unwrap();
    assert_eq!(row.get::<i64>(0).unwrap(), 0);
}
