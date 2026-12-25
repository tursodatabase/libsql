use std::sync::{Arc, OnceLock};
use std::time::Duration;
use std::{fmt, path::Path};

use crate::{
    connection::{AuthHook, BatchRows, Conn, UpdateHook},
    params::Params,
    rows::{ColumnsInner, RowInner, RowsInner},
    statement::Stmt,
    transaction::Tx,
    Column, Connection, Limit, Result, Row, Rows, Statement, Transaction, TransactionBehavior, Value,
    ValueType,
};

#[derive(Clone)]
pub(crate) struct LibsqlConnection {
    pub(crate) conn: super::Connection,
}

#[async_trait::async_trait]
impl Conn for LibsqlConnection {
    async fn execute(&self, sql: &str, params: Params) -> Result<u64> {
        self.conn.execute(sql, params)
    }

    async fn execute_batch(&self, sql: &str) -> Result<BatchRows> {
        self.conn.execute_batch(sql)
    }

    async fn execute_transactional_batch(&self, sql: &str) -> Result<BatchRows> {
        self.conn.execute_transactional_batch(sql)?;
        Ok(BatchRows::empty())
    }

    async fn prepare(&self, sql: &str) -> Result<Statement> {
        let sql = sql.to_string();

        let stmt = self.conn.prepare(sql)?;

        Ok(Statement {
            inner: Box::new(LibsqlStmt(stmt)),
        })
    }

    async fn transaction(&self, tx_behavior: TransactionBehavior) -> Result<Transaction> {
        let tx = crate::local::Transaction::begin(self.conn.clone(), tx_behavior)?;
        // TODO(lucio): Can we just use the conn passed to the transaction?
        Ok(Transaction {
            inner: Box::new(LibsqlTx(Some(tx))),
            conn: Connection {
                conn: Arc::new(self.clone()),
            },
            close: None,
        })
    }

    fn interrupt(&self) -> Result<()> {
        self.conn.interrupt()
    }

    fn busy_timeout(&self, timeout: Duration) -> Result<()> {
        self.conn.busy_timeout(timeout)
    }

    fn is_autocommit(&self) -> bool {
        self.conn.is_autocommit()
    }

    fn changes(&self) -> u64 {
        self.conn.changes()
    }

    fn total_changes(&self) -> u64 {
        self.conn.total_changes()
    }

    fn last_insert_rowid(&self) -> i64 {
        self.conn.last_insert_rowid()
    }

    async fn reset(&self) {}

    fn set_reserved_bytes(&self, reserved_bytes: i32) -> Result<()> {
        self.conn.set_reserved_bytes(reserved_bytes)
    }

    fn get_reserved_bytes(&self) -> Result<i32> {
        self.conn.get_reserved_bytes()
    }

    fn enable_load_extension(&self, onoff: bool) -> Result<()> {
        self.conn.enable_load_extension(onoff)
    }

    fn load_extension(&self, dylib_path: &Path, entry_point: Option<&str>) -> Result<()> {
        self.conn.load_extension(dylib_path, entry_point)
    }

    fn authorizer(&self, hook: Option<AuthHook>) -> Result<()> {
        self.conn.authorizer(hook)
    }

    fn add_update_hook(&self, cb: Box<UpdateHook>) -> Result<()> {
        Ok(self.conn.add_update_hook(cb))
    }

    fn limit(&self, limit: Limit) -> Result<i32> {
        Ok(self.conn.limit(limit))
    }

    fn set_limit(&self, limit: Limit, new_val: i32) -> Result<i32> {
        Ok(self.conn.set_limit(limit, new_val))
    }
}

impl Drop for LibsqlConnection {
    fn drop(&mut self) {
        self.conn.disconnect()
    }
}

pub(crate) struct LibsqlStmt(pub crate::local::Statement);

#[async_trait::async_trait]
impl Stmt for LibsqlStmt {
    fn finalize(&mut self) {
        self.0.finalize();
    }

    async fn execute(&self, params: &Params) -> Result<usize> {
        let params = params.clone();
        let stmt = self.0.clone();

        stmt.execute(&params).map(|i| i as usize)
    }

    async fn query(&self, params: &Params) -> Result<Rows> {
        let params = params.clone();
        let stmt = self.0.clone();

        stmt.query(&params).map(LibsqlRows::new).map(Rows::new)
    }

    async fn run(&self, params: &Params) -> Result<()> {
        let params = params.clone();
        let stmt = self.0.clone();

        stmt.run(&params)
    }

    fn interrupt(&self) -> Result<()> {
        self.0.interrupt()
    }

    fn reset(&self) {
        self.0.reset();
    }

    fn parameter_count(&self) -> usize {
        self.0.parameter_count()
    }

    fn parameter_name(&self, idx: i32) -> Option<&str> {
        self.0.parameter_name(idx)
    }

    fn column_count(&self) -> usize {
        self.0.column_count()
    }

    fn columns(&self) -> Vec<Column> {
        self.0.columns()
    }
}

pub(super) struct LibsqlTx(pub(super) Option<crate::local::Transaction>);

#[async_trait::async_trait]
impl Tx for LibsqlTx {
    async fn commit(&mut self) -> Result<()> {
        let tx = self.0.take().expect("Tx already dropped");
        tx.commit()
    }

    async fn rollback(&mut self) -> Result<()> {
        let tx = self.0.take().expect("Tx already dropped");
        tx.rollback()
    }
}

pub(crate) struct LibsqlRows {
    rows: crate::local::Rows,
    cols: OnceLock<Arc<[Option<String>]>>,
}

impl LibsqlRows {
    pub(crate) fn new(rows: crate::local::Rows) -> Self {
        Self {
            rows,
            cols: OnceLock::new(),
        }
    }
}

#[async_trait::async_trait]
impl RowsInner for LibsqlRows {
    async fn next(&mut self) -> Result<Option<Row>> {
        let Some(r) = self.rows.next()? else {
            return Ok(None);
        };

        let col_count = self.rows.column_count();
        let mut values = Vec::with_capacity(col_count.max(0) as usize);
        for i in 0..col_count {
            values.push(r.get_value(i)?);
        }

        let cols = Arc::clone(self.cols.get_or_init(|| {
            (0..col_count)
                .map(|i| self.rows.column_name(i).map(str::to_owned))
                .collect::<Vec<_>>()
                .into()
        }));

        Ok(Some(Row {
            inner: Box::new(LibsqlRow { cols, values }),
        }))
    }
}

impl ColumnsInner for LibsqlRows {
    fn column_count(&self) -> i32 {
        self.rows.column_count()
    }

    fn column_name(&self, idx: i32) -> Option<&str> {
        self.rows.column_name(idx)
    }

    fn column_type(&self, idx: i32) -> Result<ValueType> {
        self.rows.column_type(idx).map(ValueType::from)
    }
}

struct LibsqlRow {
    cols: Arc<[Option<String>]>,
    values: Vec<Value>,
}

impl LibsqlRow {
    fn value_at(&self, idx: i32) -> Result<&Value> {
        usize::try_from(idx)
            .ok()
            .and_then(|i| self.values.get(i))
            .ok_or(crate::Error::InvalidColumnIndex)
    }
}

impl RowInner for LibsqlRow {
    fn column_value(&self, idx: i32) -> Result<Value> {
        self.value_at(idx).cloned()
    }

    fn column_str(&self, idx: i32) -> Result<&str> {
        match self.value_at(idx)? {
            Value::Text(s) => Ok(s.as_str()),
            _ => Err(crate::Error::InvalidColumnType),
        }
    }
}

impl ColumnsInner for LibsqlRow {
    fn column_name(&self, idx: i32) -> Option<&str> {
        usize::try_from(idx)
            .ok()
            .and_then(|i| self.cols.get(i))
            .and_then(|s| s.as_deref())
    }

    fn column_type(&self, idx: i32) -> Result<ValueType> {
        Ok(match self.value_at(idx)? {
            Value::Null => ValueType::Null,
            Value::Integer(_) => ValueType::Integer,
            Value::Real(_) => ValueType::Real,
            Value::Text(_) => ValueType::Text,
            Value::Blob(_) => ValueType::Blob,
        })
    }

    fn column_count(&self) -> i32 {
        self.values.len() as i32
    }
}

impl fmt::Debug for LibsqlRow {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> std::result::Result<(), fmt::Error> {
        let mut dbg_map = f.debug_map();
        for (i, value) in self.values.iter().enumerate() {
            let name = self.cols.get(i).and_then(|s| s.as_deref());
            dbg_map.key(&name);
            match value {
                Value::Null => dbg_map.value(&(ValueType::Null, ())),
                Value::Integer(v) => dbg_map.value(&(ValueType::Integer, v)),
                Value::Real(v) => dbg_map.value(&(ValueType::Real, v)),
                Value::Text(s) => dbg_map.value(&(ValueType::Text, s)),
                Value::Blob(b) => dbg_map.value(&(ValueType::Blob, b.len())),
            };
        }
        dbg_map.finish()
    }
}
