//! The SQL text of the PostgreSQL store, built once per table name `<name>`. `<log>` is the
//! quoted `"<name>_log"` and `<meta>` the quoted `"<name>_meta"`.
//!
//! | statement      | text |
//! |----------------|------|
//! | `create_log`   | `CREATE TABLE IF NOT EXISTS <log> (pk text COLLATE "C" NOT NULL, sk text COLLATE "C" NOT NULL, val bytea NOT NULL, PRIMARY KEY (pk, sk))` |
//! | `create_meta`  | `CREATE TABLE IF NOT EXISTS <meta> (vt text COLLATE "C" NOT NULL PRIMARY KEY, val bytea NOT NULL, ver bigint NOT NULL)` |
//! | `insert_slot`  | `INSERT INTO <log> (pk, sk, val) VALUES ($1, $2, $3) ON CONFLICT (pk, sk) DO NOTHING` |
//! | `select_slot`  | `SELECT val FROM <log> WHERE pk = $1 AND sk = $2` |
//! | `list_slots`   | `SELECT sk, val FROM (SELECT sk, val, sum(octet_length(val)) OVER (ORDER BY sk) - octet_length(val) AS before FROM <log> WHERE pk = $1 AND sk >= $2 ORDER BY sk LIMIT $3) page WHERE before < $4 ORDER BY sk` |
//! | `insert_chain` | `INSERT INTO <meta> (vt, val, ver) VALUES ($1, $2, 1) ON CONFLICT (vt) DO NOTHING` |
//! | `update_chain` | `UPDATE <meta> SET val = $2, ver = ver + 1 WHERE vt = $1 AND ver = $3` |
//! | `select_chain` | `SELECT val, ver FROM <meta> WHERE vt = $1` |
//!
//! The `"C"` collation makes text order byte order, so the zero-padded positions sort the same
//! as they do in DynamoDB whatever the database's own collation is.
//!
//! `list_slots` takes `$3 = limit + 1` and `$4 =` the page byte cap. The window sum gives each
//! row the number of value bytes before it, and the outer `WHERE` keeps rows that start below
//! the cap: the first row always does, the row that crosses the cap is kept, and the rows after
//! it are not.
use pulicat_core::TableName;

/// PostgreSQL keeps at most this many bytes of an identifier and silently cuts the rest.
const MAX_IDENTIFIER_BYTES: usize = 63;
/// The longest suffix added to a table name (`_meta`).
const SUFFIX_BYTES: usize = 5;

/// A table name longer than PostgreSQL keeps once a suffix is added, so it could collide with
/// another name.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TableNameTooLong;

impl std::fmt::Display for TableNameTooLong {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "table name is longer than {} bytes, which leaves no room for the suffix within the PostgreSQL identifier limit",
            MAX_IDENTIFIER_BYTES - SUFFIX_BYTES
        )
    }
}

impl std::error::Error for TableNameTooLong {}

/// Every statement the store runs, for one table name.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Statements {
    pub create_log: String,
    pub create_meta: String,
    pub insert_slot: String,
    pub select_slot: String,
    pub list_slots: String,
    pub insert_chain: String,
    pub update_chain: String,
    pub select_chain: String,
}

impl Statements {
    /// The statements over tables `<name>_log` and `<name>_meta`, each a double-quoted
    /// identifier. A `TableName` has no `"`, and a `.` is part of the name, not a schema
    /// separator: the schema comes from the connection's `search_path`.
    pub(crate) fn for_table(table: &TableName) -> Result<Self, TableNameTooLong> {
        let name = table.as_str();
        if name.len() > MAX_IDENTIFIER_BYTES - SUFFIX_BYTES {
            return Err(TableNameTooLong);
        }
        let log = format!("\"{name}_log\"");
        let meta = format!("\"{name}_meta\"");
        Ok(Self {
            create_log: format!(
                "CREATE TABLE IF NOT EXISTS {log} (pk text COLLATE \"C\" NOT NULL, \
                 sk text COLLATE \"C\" NOT NULL, val bytea NOT NULL, PRIMARY KEY (pk, sk))"
            ),
            create_meta: format!(
                "CREATE TABLE IF NOT EXISTS {meta} (vt text COLLATE \"C\" NOT NULL PRIMARY KEY, \
                 val bytea NOT NULL, ver bigint NOT NULL)"
            ),
            insert_slot: format!(
                "INSERT INTO {log} (pk, sk, val) VALUES ($1, $2, $3) \
                 ON CONFLICT (pk, sk) DO NOTHING"
            ),
            select_slot: format!("SELECT val FROM {log} WHERE pk = $1 AND sk = $2"),
            list_slots: format!(
                "SELECT sk, val FROM (SELECT sk, val, \
                 sum(octet_length(val)) OVER (ORDER BY sk) - octet_length(val) AS before \
                 FROM {log} WHERE pk = $1 AND sk >= $2 ORDER BY sk LIMIT $3) page \
                 WHERE before < $4 ORDER BY sk"
            ),
            insert_chain: format!(
                "INSERT INTO {meta} (vt, val, ver) VALUES ($1, $2, 1) ON CONFLICT (vt) DO NOTHING"
            ),
            update_chain: format!(
                "UPDATE {meta} SET val = $2, ver = ver + 1 WHERE vt = $1 AND ver = $3"
            ),
            select_chain: format!("SELECT val, ver FROM {meta} WHERE vt = $1"),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn name(s: &str) -> TableName {
        TableName::try_from(s.to_owned()).unwrap()
    }
    fn statements(s: &str) -> Statements {
        Statements::for_table(&name(s)).unwrap()
    }

    #[test]
    fn statements_for_a_plain_name() {
        let got = statements("log");
        assert_eq!(
            got.create_log,
            "CREATE TABLE IF NOT EXISTS \"log_log\" (pk text COLLATE \"C\" NOT NULL, sk text COLLATE \"C\" NOT NULL, val bytea NOT NULL, PRIMARY KEY (pk, sk))"
        );
        assert_eq!(
            got.create_meta,
            "CREATE TABLE IF NOT EXISTS \"log_meta\" (vt text COLLATE \"C\" NOT NULL PRIMARY KEY, val bytea NOT NULL, ver bigint NOT NULL)"
        );
        assert_eq!(
            got.insert_slot,
            "INSERT INTO \"log_log\" (pk, sk, val) VALUES ($1, $2, $3) ON CONFLICT (pk, sk) DO NOTHING"
        );
        assert_eq!(
            got.select_slot,
            "SELECT val FROM \"log_log\" WHERE pk = $1 AND sk = $2"
        );
        assert_eq!(
            got.list_slots,
            "SELECT sk, val FROM (SELECT sk, val, sum(octet_length(val)) OVER (ORDER BY sk) - octet_length(val) AS before FROM \"log_log\" WHERE pk = $1 AND sk >= $2 ORDER BY sk LIMIT $3) page WHERE before < $4 ORDER BY sk"
        );
        assert_eq!(
            got.insert_chain,
            "INSERT INTO \"log_meta\" (vt, val, ver) VALUES ($1, $2, 1) ON CONFLICT (vt) DO NOTHING"
        );
        assert_eq!(
            got.update_chain,
            "UPDATE \"log_meta\" SET val = $2, ver = ver + 1 WHERE vt = $1 AND ver = $3"
        );
        assert_eq!(
            got.select_chain,
            "SELECT val, ver FROM \"log_meta\" WHERE vt = $1"
        );
    }

    #[test]
    fn dots_and_dashes_stay_inside_one_identifier() {
        let got = statements("my.log-1");
        assert!(got.select_slot.contains("FROM \"my.log-1_log\" WHERE"));
        assert!(got.select_chain.contains("FROM \"my.log-1_meta\" WHERE"));
    }

    #[test]
    fn name_limit_leaves_room_for_the_suffix() {
        assert!(Statements::for_table(&name(&"a".repeat(58))).is_ok());
        assert_eq!(
            Statements::for_table(&name(&"a".repeat(59))),
            Err(TableNameTooLong)
        );
    }
}
