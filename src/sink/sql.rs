//! Every SQL statement the stores run, rendered from table definitions.
//!
//! Statements are built here from a [`TableDef`], never written by hand at a call site,
//! so identifier quoting, the primary key, and each table's indexes are decided in one
//! place. What differs between engines — type names, how a staging table is made — is a
//! [`Dialect`]. Every statement filters by chain as `$1`; both engines accept `$n`
//! placeholders.

use std::fmt::Write as _;

use crate::sink::table::{ColumnType, Index, PRIMARY_KEY, TableDef, TableError, fit_identifier};

/// What an engine says differently.
pub trait Dialect {
    /// Whether the engine builds the tables' secondary indexes.
    const INDEXES: bool;

    /// Lifts the session's statement timeout until the end of the transaction, run first
    /// in the one that creates the tables: an index newly declared on a large table is
    /// built there, and a build cut short by the timeout would fail every start alike.
    /// `None` for an engine that sets no timeout.
    const UNTIMED: Option<&'static str> = None;

    /// The type a column of `kind` is stored as.
    fn type_name(kind: ColumnType) -> String;

    /// Makes `schema` the session's default, so later statements name tables unqualified.
    fn use_schema(schema: &str) -> String;

    /// Creates `staging`, an empty table shaped like `table`, once a session: each flush
    /// loads its rows of `table` into it, merges them, and leaves it empty again.
    fn create_staging(table: &TableDef, staging: &str) -> String;

    /// How a statement names `staging`.
    #[must_use]
    fn staging(staging: &str) -> String {
        ident(staging)
    }

    /// Empties `staging` after its merge, in the flush's transaction.
    #[must_use]
    fn clear_staging(staging: &str) -> String {
        format!("DELETE FROM {}", Self::staging(staging))
    }

    /// Reclaims the space the deletes of [`clear_staging`](Self::clear_staging) left in
    /// the staging tables `staging`, run between transactions; `None` for an engine that
    /// needs no such step.
    #[must_use]
    fn vacuum_staging(_staging: &[&str]) -> Option<String> {
        None
    }

    /// Whether `table` is created as a declaratively range-partitioned table on
    /// `block_timestamp`, with `(chain, dedupe_key, block_timestamp)` as its primary key.
    #[must_use]
    fn create_partitioned(_table: &TableDef) -> bool {
        false
    }

    /// Storage settings `table` needs beyond its columns, set on every start after it is
    /// created (so a table that already exists gets them too); `None` when it needs none.
    #[must_use]
    fn tune_table(_table: &TableDef) -> Option<String> {
        None
    }

    /// Lists every table's columns in the session's schema, as table, name, and type
    /// rows in column order: one query for the startup check, not one a table.
    const DESCRIBE: &'static str;

    /// Whether text `column` equals one element of the text-list parameter `param`.
    fn any_of(column: &str, param: &str) -> String;

    /// The type a column of `kind` is reported as by [`DESCRIBE`](Self::DESCRIBE).
    #[must_use]
    fn reported_type(kind: ColumnType) -> String {
        Self::type_name(kind)
    }
}

/// `name` as a quoted SQL identifier.
pub(crate) fn ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// The table's columns, quoted and comma-separated.
pub(crate) fn column_list(table: &TableDef) -> String {
    list(table.columns.iter().map(|column| column.name.as_ref()))
}

fn list<'a>(names: impl IntoIterator<Item = &'a str>) -> String {
    names.into_iter().map(ident).collect::<Vec<_>>().join(", ")
}

/// Creates the database schema `schema` if it does not exist.
pub(crate) fn create_schema(schema: &str) -> String {
    format!("CREATE SCHEMA IF NOT EXISTS {}", ident(schema))
}

/// Creates `table` if it does not exist, keyed on its primary key.
pub(crate) fn create_table<D: Dialect>(table: &TableDef) -> String {
    let mut sql = format!("CREATE TABLE IF NOT EXISTS {} (", ident(&table.name));
    for column in &table.columns {
        let null = if column.nullable { "" } else { " NOT NULL" };
        let _ = write!(
            sql,
            "{} {}{null}, ",
            ident(&column.name),
            D::type_name(column.kind)
        );
    }
    if D::create_partitioned(table) {
        let _ = write!(
            sql,
            "PRIMARY KEY ({})) PARTITION BY RANGE (\"block_timestamp\")",
            list(PARTITIONED_KEY.iter().copied())
        );
    } else {
        let _ = write!(sql, "PRIMARY KEY ({}))", list(PRIMARY_KEY));
    }
    sql
}

/// Creates each of `table`'s indexes that does not exist, for an engine that builds them.
pub(crate) fn create_indexes<D: Dialect>(table: &TableDef) -> Vec<String> {
    if !D::INDEXES {
        return Vec::new();
    }
    table
        .indexes
        .iter()
        .map(|index| {
            format!(
                "CREATE INDEX IF NOT EXISTS {} ON {} ({})",
                ident(&index_name(&table.name, index)),
                ident(&table.name),
                list(index.columns.iter().map(AsRef::as_ref))
            )
        })
        .collect()
}

/// `{table}_{columns}_index`, fitted to `PostgreSQL`'s identifier limit by
/// [`fit_identifier`].
fn index_name(table: &str, index: &Index) -> String {
    fit_identifier(format!("{table}_{}_index", index.columns.join("_")))
}

/// Primary key of a declaratively partitioned table (PostgreSQL requires the partition key).
pub(crate) const PARTITIONED_KEY: &[&str] = &["chain", "dedupe_key", "block_timestamp"];

/// Merges `staging` into `table`, replacing a row whose primary key (`key`) is already stored.
///
/// The staging table holds each key once, so the conflict clause only meets rows an
/// earlier batch wrote.
pub(crate) fn upsert<D: Dialect>(table: &TableDef, staging: &str, key: &[&str]) -> String {
    let columns = column_list(table);
    let assignments = table
        .columns
        .iter()
        .filter(|column| !key.contains(&column.name.as_ref()))
        .map(|column| {
            let name = ident(&column.name);
            format!("{name} = EXCLUDED.{name}")
        })
        .collect::<Vec<_>>()
        .join(", ");
    format!(
        "INSERT INTO {} ({columns}) SELECT {columns} FROM {} \
         ON CONFLICT ({}) DO UPDATE SET {assignments}",
        ident(&table.name),
        D::staging(staging),
        list(key.iter().copied())
    )
}

/// Deletes chain `$1`'s rows of the blocks listed in `$3`, all at height `$2` or above,
/// for a table whose rows belong to a block: one statement for every block a reorg
/// orphans, so a remote database pays one round trip a table rather than one a block.
/// The height bound is what finds them: `PostgreSQL` reads the block index from the reorg
/// on, and `DuckDB`, which keeps no index, skips the row groups below it.
pub(crate) fn delete_blocks<D: Dialect>(table: &TableDef) -> Option<String> {
    let (hash, number) = table.block_hash.as_ref().zip(table.block_number.as_ref())?;
    Some(format!(
        "DELETE FROM {} WHERE \"chain\" = $1 AND {} >= $2 AND {}",
        ident(&table.name),
        ident(number),
        D::any_of(&ident(hash), "$3")
    ))
}

/// Deletes chain `$1`'s rows of every block above height `$2`, for a table whose rows
/// belong to a block: one statement for the whole rewind, so a remote database pays one
/// round trip a table rather than one a block. `PostgreSQL` finds the rows through the
/// block index, and `DuckDB`, which keeps no index, skips the row groups below.
///
/// By height alone, as the lake rewinds: the ledger cannot name the blocks, since each
/// flush prunes it to the window below the tip and a store is rewound only when it is
/// more than that window ahead. Everything above the height goes, whatever its hash.
pub(crate) fn delete_above(table: &TableDef) -> Option<String> {
    let number = table.block_number.as_ref()?;
    Some(format!(
        "DELETE FROM {} WHERE \"chain\" = $1 AND {} > $2",
        ident(&table.name),
        ident(number)
    ))
}

/// Deletes chain `$1`'s rows whose `column` is below `$2`.
///
/// # Errors
///
/// Returns [`TableError::UnknownColumn`] when the table has no `column`.
pub(crate) fn delete_below(table: &TableDef, column: &str) -> Result<String, TableError> {
    table.require(column)?;
    Ok(format!(
        "DELETE FROM {} WHERE \"chain\" = $1 AND {} < $2",
        ident(&table.name),
        ident(column)
    ))
}

/// Selects chain `$1`'s rows of `table`.
pub(crate) fn select<'a>(table: &'a TableDef, columns: &'a [&'a str]) -> Select<'a> {
    Select {
        table,
        columns,
        order: None,
        limit: false,
    }
}

/// A `SELECT` of one chain's rows.
#[derive(Debug)]
pub(crate) struct Select<'a> {
    table: &'a TableDef,
    columns: &'a [&'a str],
    /// The column to order by, and whether highest first.
    order: Option<(&'a str, bool)>,
    limit: bool,
}

impl<'a> Select<'a> {
    /// Orders by `column`, highest first.
    pub(crate) const fn newest_first(mut self, column: &'a str) -> Self {
        self.order = Some((column, true));
        self
    }

    /// Orders by `column`, lowest first.
    pub(crate) const fn ordered_by(mut self, column: &'a str) -> Self {
        self.order = Some((column, false));
        self
    }

    /// Returns at most `$2` rows.
    pub(crate) const fn limit(mut self) -> Self {
        self.limit = true;
        self
    }

    /// The statement.
    ///
    /// # Errors
    ///
    /// Returns [`TableError::UnknownColumn`] when it names a column the table does not
    /// have.
    pub(crate) fn render(&self) -> Result<String, TableError> {
        for column in self
            .columns
            .iter()
            .chain(self.order.as_ref().map(|(column, _)| column))
        {
            self.table.require(column)?;
        }
        let mut sql = format!(
            "SELECT {} FROM {} WHERE \"chain\" = $1",
            list(self.columns.iter().copied()),
            ident(&self.table.name)
        );
        if let Some((column, descending)) = self.order {
            let direction = if descending { "DESC" } else { "ASC" };
            let _ = write!(sql, " ORDER BY {} {direction}", ident(column));
        }
        if self.limit {
            sql.push_str(" LIMIT $2");
        }
        Ok(sql)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sink::table::MAX_IDENTIFIER;

    /// Two long tables that share a prefix get distinct index names within the limit; a
    /// name that fits is left as it is.
    #[test]
    fn long_index_names_stay_distinct_and_within_the_limit() {
        let index = Index {
            columns: vec!["chain".into(), "block_hash".into()],
        };
        let long = "x".repeat(60);
        let first = index_name(&format!("{long}_a"), &index);
        let second = index_name(&format!("{long}_b"), &index);
        for name in [&first, &second] {
            assert_eq!(name.len(), MAX_IDENTIFIER, "{name}");
        }
        assert_ne!(first, second);
        assert_eq!(index_name("logs", &index), "logs_chain_block_hash_index");
    }
}
