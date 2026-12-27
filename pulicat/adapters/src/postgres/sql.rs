//! The SQL text of the PostgreSQL store, built once per table name `<name>`. `<log>` is the
//! quoted `"<name>_log"` and `<meta>` the quoted `"<name>_meta"`.
//!
//! | statement      | text |
//! |----------------|------|
//! | `create_log`   | `CREATE TABLE IF NOT EXISTS <log> (pk text COLLATE "C" NOT NULL, sk text COLLATE "C" NOT NULL, val bytea NOT NULL, PRIMARY KEY (pk, sk))` |
//! | `create_meta`  | `CREATE TABLE IF NOT EXISTS <meta> (vt text COLLATE "C" NOT NULL PRIMARY KEY, val bytea NOT NULL, ver bigint NOT NULL)` |
//! | `insert_slot`  | `<changed>` of `INSERT INTO <log> (pk, sk, val) VALUES ($1, $2, $3) ON CONFLICT (pk, sk) DO NOTHING` |
//! | `select_slot`  | `SELECT clock, val FROM <clock> LEFT JOIN <log> ON pk = $1 AND sk = $2` |
//! | `list_slots`   | `SELECT clock, sk, val FROM <clock> LEFT JOIN (SELECT sk, val FROM <log> WHERE pk = $1 AND sk >= $2 ORDER BY sk LIMIT $3) AS page ON true ORDER BY sk` |
//! | `delete_slots` | `DELETE FROM <log> WHERE pk = $1 AND sk BETWEEN $2 AND $3` |
//! | `insert_chain` | `<changed>` of `INSERT INTO <meta> (vt, val, ver) VALUES ($1, $2, 1) ON CONFLICT (vt) DO NOTHING` |
//! | `update_chain` | `<changed>` of `UPDATE <meta> SET val = $2, ver = ver + 1 WHERE vt = $1 AND ver = $3` |
//! | `select_chain` | `SELECT clock, val, ver FROM <clock> LEFT JOIN <meta> ON vt = $1` |
//!
//! Every statement but the delete returns the server's time in `clock`, on at least one row:
//!
//! - `<changed>` of a write is `WITH written AS (<write> RETURNING 1) SELECT count(*) AS changed,
//!   clock_timestamp() AS clock FROM written`. It is one statement, so the write is as atomic as it
//!   is alone. The outer query cannot see the write in the table, only the rows it returns: one if
//!   it took effect, none if the key was taken or the version differed. The clock is read once
//!   those rows are counted, so after any wait for another writer of the row.
//! - `<clock>` is `(SELECT clock_timestamp() AS clock) AS now`, one row, which a left join keeps
//!   with NULLs beside it when nothing is found. The clock is read after the statement's snapshot
//!   is taken, so the rows are never newer than the time says.
//!
//! The `"C"` collation makes text order byte order, so the zero-padded positions sort the same
//! as they do in DynamoDB whatever the database's own collation is.
//!
//! `list_slots` takes `$3 = limit + 1`; the store applies the page byte cap to the rows it gets.
use pulicat_core::TableName;

/// PostgreSQL keeps at most this many bytes of an identifier and silently cuts the rest.
const MAX_IDENTIFIER_BYTES: usize = 63;
/// The longest suffix added to a table name (`_meta`).
const SUFFIX_BYTES: usize = 5;

/// One row that holds the server's time.
const CLOCK: &str = "(SELECT clock_timestamp() AS clock) AS now";

/// The statement that runs `write` and returns one row: how many rows it changed, and the
/// server's time after it.
fn changed(write: &str) -> String {
    format!(
        "WITH written AS ({write} RETURNING 1) \
         SELECT count(*) AS changed, clock_timestamp() AS clock FROM written"
    )
}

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
    pub delete_slots: String,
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
            insert_slot: changed(&format!(
                "INSERT INTO {log} (pk, sk, val) VALUES ($1, $2, $3) \
                 ON CONFLICT (pk, sk) DO NOTHING"
            )),
            select_slot: format!(
                "SELECT clock, val FROM {CLOCK} LEFT JOIN {log} ON pk = $1 AND sk = $2"
            ),
            list_slots: format!(
                "SELECT clock, sk, val FROM {CLOCK} LEFT JOIN (SELECT sk, val FROM {log} \
                 WHERE pk = $1 AND sk >= $2 ORDER BY sk LIMIT $3) AS page ON true ORDER BY sk"
            ),
            delete_slots: format!("DELETE FROM {log} WHERE pk = $1 AND sk BETWEEN $2 AND $3"),
            insert_chain: changed(&format!(
                "INSERT INTO {meta} (vt, val, ver) VALUES ($1, $2, 1) ON CONFLICT (vt) DO NOTHING"
            )),
            update_chain: changed(&format!(
                "UPDATE {meta} SET val = $2, ver = ver + 1 WHERE vt = $1 AND ver = $3"
            )),
            select_chain: format!(
                "SELECT clock, val, ver FROM {CLOCK} LEFT JOIN {meta} ON vt = $1"
            ),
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
            "WITH written AS (INSERT INTO \"log_log\" (pk, sk, val) VALUES ($1, $2, $3) ON CONFLICT (pk, sk) DO NOTHING RETURNING 1) SELECT count(*) AS changed, clock_timestamp() AS clock FROM written"
        );
        assert_eq!(
            got.select_slot,
            "SELECT clock, val FROM (SELECT clock_timestamp() AS clock) AS now LEFT JOIN \"log_log\" ON pk = $1 AND sk = $2"
        );
        assert_eq!(
            got.list_slots,
            "SELECT clock, sk, val FROM (SELECT clock_timestamp() AS clock) AS now LEFT JOIN (SELECT sk, val FROM \"log_log\" WHERE pk = $1 AND sk >= $2 ORDER BY sk LIMIT $3) AS page ON true ORDER BY sk"
        );
        assert_eq!(
            got.insert_chain,
            "WITH written AS (INSERT INTO \"log_meta\" (vt, val, ver) VALUES ($1, $2, 1) ON CONFLICT (vt) DO NOTHING RETURNING 1) SELECT count(*) AS changed, clock_timestamp() AS clock FROM written"
        );
        assert_eq!(
            got.update_chain,
            "WITH written AS (UPDATE \"log_meta\" SET val = $2, ver = ver + 1 WHERE vt = $1 AND ver = $3 RETURNING 1) SELECT count(*) AS changed, clock_timestamp() AS clock FROM written"
        );
        assert_eq!(
            got.select_chain,
            "SELECT clock, val, ver FROM (SELECT clock_timestamp() AS clock) AS now LEFT JOIN \"log_meta\" ON vt = $1"
        );
    }

    #[test]
    fn dots_and_dashes_stay_inside_one_identifier() {
        let got = statements("my.log-1");
        assert!(got.select_slot.contains("JOIN \"my.log-1_log\" ON"));
        assert!(got.select_chain.contains("JOIN \"my.log-1_meta\" ON"));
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
