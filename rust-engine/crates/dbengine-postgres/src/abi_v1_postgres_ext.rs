// ---- replication (the abi-v1 `dbengine_postgres_replication_*` exports) -------------

impl PostgresConn {
    /// Runs one constant read-only SELECT on the connection's own database and
    /// returns its rows as text cells. The simple query protocol renders every
    /// value as the server writes it (booleans `t`/`f`, numbers as text), which is
    /// what the replication parsers in `crate::replication` read. The abi-v1 twin
    /// of the v2 driver's method of the same name (v2/postgres_ext.rs): the shared
    /// source keeps the client private, so each abi build extends the connection
    /// from inside its module.
    pub(crate) async fn replication_text_rows(&self, sql: &str) -> Result<Vec<Vec<Option<String>>>, String> {
        let messages = self.client.simple_query(sql).await.map_err(|error| {
            // The server's own words, not tokio's generic "db error": the health
            // notes quote them (a denied read says permission denied, for whom).
            let mut text = postgres_error_detail(&error);
            let mut source = std::error::Error::source(&error);
            while let Some(cause) = source {
                text.push_str(&format!(": {cause}"));
                source = cause.source();
            }
            text
        })?;
        let mut rows = Vec::new();
        for message in messages {
            if let tokio_postgres::SimpleQueryMessage::Row(row) = message {
                rows.push((0..row.columns().len()).map(|index| row.get(index).map(str::to_owned)).collect());
            }
        }
        Ok(rows)
    }

    /// Runs one replication DDL statement on the named database (the connection's
    /// own when empty), with no transaction around it: replication DDL is not
    /// transactional (`CREATE SUBSCRIPTION` cannot run inside a transaction block),
    /// so each statement stands on its own, unlike `execute_mutation`'s
    /// BEGIN/COMMIT. Serialized on the connection's mutation lock, like every
    /// other mutation.
    pub(crate) async fn replication_execute(&self, database: &str, sql: &str) -> Result<(), String> {
        let _lock = self.mutation_lock.lock().await;
        let client = self.client_for_database(database).await?;
        client.batch_execute(sql).await.map_err(|error| postgres_error_detail(&error))
    }
}
