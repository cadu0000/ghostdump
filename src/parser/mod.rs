//! Splits a dump, byte by byte, into data rows and everything around
//! them, which passes through unchanged.

pub(crate) mod lexer;
pub(crate) mod schema;
pub(crate) mod state;

use std::fmt;
use std::sync::Arc;

pub use schema::{HeaderMetadata, detect_dialect};
pub(crate) use schema::{
    SessionSetting, SettingValue, Statement, TableChange, TableName, extract_metadata, has_values,
};
pub use state::{InsertFormat, Remainder, SqlDialect};

use state::{
    InsertHeaderEvent, InsertHeaderState, NormalEvent, NormalState, State, ValueEvent, ValueState,
};

/// Largest row or data block header accepted by default: 256 MiB.
pub const DEFAULT_MAX_ROW_BYTES: usize = 256 * 1024 * 1024;

/// Why the parser cannot go on.
#[derive(Debug, Clone, PartialEq)]
pub enum ParseError {
    /// A row, a data block header or a statement held for checking grew
    /// past the size limit.
    TooLarge {
        /// The limit, in bytes.
        limit: usize,
    },
    /// A client command that dump tools do not write, while such commands
    /// are refused (see [`SqlParser::refusing_client_commands`]).
    ClientCommand {
        /// The name of the command, as the dump writes it.
        command: String,
    },
    /// A comment that clients or servers read in different ways, while
    /// client commands are refused: what follows it could pass in clear for
    /// one of them.
    AmbiguousComment(Ambiguity),
}

/// Why clients or servers read a comment, and what follows it, in different
/// ways. mysqldump and mariadb-dump write none of these.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Ambiguity {
    /// A MariaDB `/*M! ... */` comment whose content opens a string, a
    /// quoted name or a comment: mysql skips the content and MariaDB runs it.
    MariadbComment,
    /// A `/*! ... */` comment that starts a statement and is followed by the
    /// start of another: a server older than the comment's version skips the
    /// comment and runs what follows.
    VersionComment,
    /// `--` with no space after it, at the start of a statement: a comment
    /// for the MariaDB client, and code for mysql 8.0.
    BareDashes,
}

impl fmt::Display for Ambiguity {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Ambiguity::MariadbComment => {
                "a MariaDB `/*M! ... */` comment that opens a string, a quoted name or a \
                 comment: mysql skips its content and MariaDB runs it"
            }
            Ambiguity::VersionComment => {
                "a `/*! ... */` comment followed by the start of another statement: a server \
                 older than the comment's version skips the comment and runs what follows"
            }
            Ambiguity::BareDashes => {
                "a statement that starts with `--` and no space: the MariaDB client reads a \
                 comment, and mysql reads code"
            }
        })
    }
}

impl fmt::Display for ParseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ParseError::TooLarge { limit } => write!(
                f,
                "a data row or a statement is longer than {limit} bytes \
                 (raise --max-row-size if the dump really has ones this large)"
            ),
            ParseError::ClientCommand { command } => write!(
                f,
                "the dump runs the client command `{command}`, which GhostDump does not \
                 read: client commands can hold data or change how the rest of the dump is \
                 read (variables, other files, another delimiter). Remove it, or run \
                 without rules"
            ),
            ParseError::AmbiguousComment(ambiguity) => write!(
                f,
                "the dump has {ambiguity}. They read what follows differently, so a value \
                 could pass in clear for one of them. Remove the comment, or run without rules"
            ),
        }
    }
}

impl std::error::Error for ParseError {}

/// What the parser reports for each input byte. Writing every byte of
/// `DefaultStatement`, `Passthrough`, `Statement`, `Header`, `Tuple` and
/// `Footer`, in order, reproduces the input exactly.
#[derive(Debug, PartialEq)]
pub enum SqlEvent {
    /// A byte outside data rows, to be written unchanged.
    DefaultStatement(u8),
    /// Bytes outside data rows, to be written unchanged.
    Passthrough(Vec<u8>),
    /// A whole statement that may write data in a form GhostDump cannot mask
    /// (`UPDATE`, `INSERT ... SELECT`, `CREATE TABLE ... AS SELECT`, ...).
    /// It is written unchanged unless it refers to a table with rules.
    Statement(Vec<u8>),
    /// The header of a data block, up to its first row: `INSERT ... VALUES`
    /// or `COPY ... FROM stdin;`.
    Header {
        /// The bytes of the header, to be written unchanged.
        raw_bytes: Vec<u8>,
        /// Shared between identical headers (`pg_dump --inserts` repeats
        /// the same header on every row).
        metadata: Option<Arc<HeaderMetadata>>,
        /// A COPY with options the row codec cannot read.
        opaque: bool,
    },
    /// One data row and the format of its block: a `(...)` tuple of `VALUES`,
    /// or a line of `COPY`.
    Tuple(Vec<u8>, InsertFormat),
    /// What ends a data block: the `;` of `VALUES`, with any clause after the
    /// rows (`ON CONFLICT ...`), or the `\.` line of COPY.
    Footer(Vec<u8>),
    /// The input cannot be processed safely; the run must stop.
    Error(ParseError),
}

/// Splits a dump into [`SqlEvent`]s, one byte at a time, holding at most
/// one row, header or statement.
pub struct SqlParser {
    state: State,
    dialect: SqlDialect,
    /// The last header seen and its metadata, so repeated headers are not
    /// parsed again.
    last_header: Vec<u8>,
    last_metadata: Option<Arc<HeaderMetadata>>,
    max_row_bytes: usize,
    refuse_commands: bool,
}

impl SqlParser {
    /// A parser for `dialect` with the default size limit, which passes
    /// client commands through.
    pub fn new(dialect: SqlDialect) -> Self {
        Self {
            state: State::Normal(NormalState::at_input_start(dialect, DEFAULT_MAX_ROW_BYTES)),
            dialect,
            last_header: Vec::new(),
            last_metadata: None,
            max_row_bytes: DEFAULT_MAX_ROW_BYTES,
            refuse_commands: false,
        }
    }

    /// Rows and data block headers longer than `limit` bytes are reported
    /// as errors instead of growing the buffer without bound.
    pub fn with_max_row_bytes(mut self, limit: usize) -> Self {
        self.max_row_bytes = limit;
        self.state = State::Normal(self.normal_state(true));
        self
    }

    /// Client commands that dump tools do not write (psql `\echo`, mysql
    /// `\g` or `source`, sqlite3 `.print`) are reported as errors instead
    /// of being passed through. Set when there are rules: those commands
    /// can carry data, or change how what follows is read.
    pub fn refusing_client_commands(mut self, refuse: bool) -> Self {
        self.refuse_commands = refuse;
        self.state = State::Normal(self.normal_state(true));
        self
    }

    fn normal_state(&self, at_input_start: bool) -> NormalState {
        let state = if at_input_start {
            NormalState::at_input_start(self.dialect, self.max_row_bytes)
        } else {
            NormalState::new(self.dialect, self.max_row_bytes)
        };
        state.refusing_commands(self.refuse_commands)
    }

    /// Takes the next byte of the input. Returns an event when the byte ends
    /// one; at the end of the input, [`finish`](Self::finish) returns what is
    /// left.
    pub fn handle_byte(&mut self, byte: u8) -> Option<SqlEvent> {
        match &mut self.state {
            State::Normal(normal_state) => match normal_state.process_byte(byte) {
                NormalEvent::StartInsertHeader {
                    before,
                    initial_bytes,
                    keyword,
                    delimiter,
                } => {
                    self.state = State::InsertHeader(InsertHeaderState::new(
                        self.dialect,
                        keyword,
                        initial_bytes,
                        delimiter,
                        self.max_row_bytes,
                    ));
                    (!before.is_empty()).then_some(SqlEvent::Passthrough(before))
                }
                NormalEvent::Continue => None,
                NormalEvent::DefaultStatement(byte) => Some(SqlEvent::DefaultStatement(byte)),
                NormalEvent::Released(bytes) => Some(SqlEvent::Passthrough(bytes)),
                NormalEvent::Statement(bytes) => Some(SqlEvent::Statement(bytes)),
                NormalEvent::TooLarge => Some(self.too_large()),
                NormalEvent::ClientCommand(command) => {
                    Some(SqlEvent::Error(ParseError::ClientCommand {
                        command: String::from_utf8_lossy(&command).into_owned(),
                    }))
                }
                NormalEvent::AmbiguousComment(ambiguity) => {
                    Some(SqlEvent::Error(ParseError::AmbiguousComment(ambiguity)))
                }
            },
            State::InsertHeader(header_state) => match header_state.process_byte(byte) {
                InsertHeaderEvent::HeaderComplete {
                    format,
                    mut header_bytes,
                    carry,
                    opaque,
                } => {
                    let mut v_state = ValueState::new(self.dialect, format, self.max_row_bytes)
                        .refusing_ambiguity(self.refuse_commands);
                    if let Some(carry) = carry
                        && !v_state.take_carry(carry)
                    {
                        header_bytes.push(carry);
                    }
                    self.state = State::ValueMode(v_state);

                    let metadata = self.metadata_for(&header_bytes);
                    Some(SqlEvent::Header {
                        raw_bytes: header_bytes,
                        metadata,
                        opaque,
                    })
                }
                InsertHeaderEvent::NotData(bytes) => {
                    self.state = State::Normal(self.normal_state(false));
                    Some(SqlEvent::Statement(bytes))
                }
                InsertHeaderEvent::TooLarge => Some(self.too_large()),
                InsertHeaderEvent::Continue => None,
            },
            State::ValueMode(v_state) => match v_state.process_byte(byte) {
                ValueEvent::TupleComplete(data) => Some(SqlEvent::Tuple(data, v_state.format)),
                ValueEvent::ExitValuesMode(footer_bytes) => {
                    self.state = State::Normal(self.normal_state(false));
                    Some(SqlEvent::Footer(footer_bytes))
                }
                ValueEvent::Passthrough(byte) => Some(SqlEvent::DefaultStatement(byte)),
                ValueEvent::RowTooLarge => Some(self.too_large()),
                ValueEvent::AmbiguousComment => Some(SqlEvent::Error(
                    ParseError::AmbiguousComment(Ambiguity::VersionComment),
                )),
                ValueEvent::Continue => None,
            },
        }
    }

    fn too_large(&self) -> SqlEvent {
        SqlEvent::Error(ParseError::TooLarge {
            limit: self.max_row_bytes,
        })
    }

    fn metadata_for(&mut self, header: &[u8]) -> Option<Arc<HeaderMetadata>> {
        if header != self.last_header.as_slice() {
            self.last_metadata = extract_metadata(header, self.dialect).map(Arc::new);
            self.last_header.clear();
            self.last_header.extend_from_slice(header);
        }
        self.last_metadata.clone()
    }

    /// Ends the input and returns what the parser still holds.
    pub fn finish(&mut self) -> Remainder {
        match &mut self.state {
            State::Normal(normal_state) => normal_state.finish(),
            State::InsertHeader(header_state) => {
                Remainder::Statement(std::mem::take(&mut header_state.keyword_buf))
            }
            State::ValueMode(v_state) => v_state.finish(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Feeds `sql` and returns every byte written outside data blocks, and
    /// whether a data block was opened.
    fn passthrough(dialect: SqlDialect, sql: &[u8]) -> (Vec<u8>, bool) {
        let mut parser = SqlParser::new(dialect);
        let mut out = Vec::new();
        let mut opened = false;
        for &byte in sql {
            match parser.handle_byte(byte) {
                Some(SqlEvent::DefaultStatement(b)) => out.push(b),
                Some(SqlEvent::Passthrough(bytes) | SqlEvent::Statement(bytes)) => {
                    out.extend_from_slice(&bytes)
                }
                Some(SqlEvent::Header { .. }) => opened = true,
                _ => {}
            }
        }
        if let Remainder::Bytes(rest) | Remainder::Statement(rest) = parser.finish() {
            out.extend_from_slice(&rest);
        }
        (out, opened)
    }

    fn assert_passes_through(dialect: SqlDialect, sql: &[u8]) {
        let (out, opened) = passthrough(dialect, sql);
        assert!(
            !opened,
            "a data block was opened in {:?}",
            String::from_utf8_lossy(sql)
        );
        assert_eq!(String::from_utf8_lossy(&out), String::from_utf8_lossy(sql));
    }

    fn opens_data_block(dialect: SqlDialect, sql: &[u8]) -> bool {
        passthrough(dialect, sql).1
    }

    fn remainder(dialect: SqlDialect, sql: &[u8]) -> Remainder {
        let mut parser = SqlParser::new(dialect);
        for &byte in sql {
            parser.handle_byte(byte);
        }
        parser.finish()
    }

    /// Everything the parser reports for `sql`, with single bytes merged
    /// into runs, plus the remainder at the end of the input.
    #[derive(Debug, PartialEq)]
    enum Seen {
        Bytes(String),
        Statement(String),
        Header(String),
        Tuple(String),
        Footer(String),
    }

    fn parse(dialect: SqlDialect, sql: &[u8]) -> (Vec<Seen>, Remainder) {
        let mut parser = SqlParser::new(dialect);
        let mut seen: Vec<Seen> = Vec::new();
        let text = |bytes: &[u8]| String::from_utf8_lossy(bytes).into_owned();
        let push_bytes = |seen: &mut Vec<Seen>, bytes: &[u8]| match seen.last_mut() {
            Some(Seen::Bytes(run)) => run.push_str(&text(bytes)),
            _ => seen.push(Seen::Bytes(text(bytes))),
        };
        for &byte in sql {
            match parser.handle_byte(byte) {
                Some(SqlEvent::DefaultStatement(b)) => push_bytes(&mut seen, &[b]),
                Some(SqlEvent::Passthrough(bytes)) => push_bytes(&mut seen, &bytes),
                Some(SqlEvent::Statement(bytes)) => seen.push(Seen::Statement(text(&bytes))),
                Some(SqlEvent::Header { raw_bytes, .. }) => {
                    seen.push(Seen::Header(text(&raw_bytes)))
                }
                Some(SqlEvent::Tuple(row, _)) => seen.push(Seen::Tuple(text(&row))),
                Some(SqlEvent::Footer(bytes)) => seen.push(Seen::Footer(text(&bytes))),
                Some(SqlEvent::Error(e)) => panic!("unexpected error: {e}"),
                None => {}
            }
        }
        (seen, parser.finish())
    }

    fn bytes(s: &str) -> Seen {
        Seen::Bytes(s.into())
    }
    fn header(s: &str) -> Seen {
        Seen::Header(s.into())
    }
    fn tuple(s: &str) -> Seen {
        Seen::Tuple(s.into())
    }
    fn footer(s: &str) -> Seen {
        Seen::Footer(s.into())
    }

    #[test]
    fn test_parser_with_traditional_insert() {
        let (seen, _) = parse(
            SqlDialect::Mysql,
            b"INSERT INTO users (id, name) VALUES (1, 'Alice'), (2, 'Bob, the Builder');",
        );
        assert_eq!(
            seen,
            [
                header("INSERT INTO users (id, name) VALUES "),
                tuple("(1, 'Alice')"),
                bytes(", "),
                tuple("(2, 'Bob, the Builder')"),
                footer(";"),
            ]
        );
    }

    #[test]
    fn test_parser_with_postgres_copy() {
        let (seen, _) = parse(
            SqlDialect::Postgres,
            b"COPY public.users (id, name) FROM stdin;\n1\tAlice\n2\tBob\n\\.\n",
        );
        assert_eq!(
            seen,
            [
                header("COPY public.users (id, name) FROM stdin;"),
                bytes("\n"),
                tuple("1\tAlice\n"),
                tuple("2\tBob\n"),
                footer("\\.\n"),
            ]
        );
    }

    #[test]
    fn test_every_byte_is_delivered_in_order() {
        let sql = b"SET x = 1;\nINSERT INTO t (a, b) VALUES\n  (1, 'x') , -- first\n  (2, ')')\nON CONFLICT (a) DO NOTHING;\nCOPY t (a) FROM stdin;\n\n1\n\\.\nSELECT 1;\n";
        let (seen, rest) = parse(SqlDialect::Postgres, sql);
        let mut out = String::new();
        for item in &seen {
            match item {
                Seen::Bytes(s)
                | Seen::Statement(s)
                | Seen::Header(s)
                | Seen::Tuple(s)
                | Seen::Footer(s) => out.push_str(s),
            }
        }
        if let Remainder::Bytes(rest) = rest {
            out.push_str(&String::from_utf8_lossy(&rest));
        }
        assert_eq!(out, String::from_utf8_lossy(sql));
        assert!(seen.contains(&tuple("(2, ')')")));
        assert!(!seen.contains(&tuple("(a)")));
    }

    #[test]
    fn test_values_rows_are_framed_with_dialect_rules() {
        // PostgreSQL: 'C:\' ends at the second quote, so the row ends at `)`.
        let (seen, _) = parse(
            SqlDialect::Postgres,
            b"INSERT INTO t (a) VALUES ('C:\\'), ('x');",
        );
        assert_eq!(seen[1], tuple("('C:\\')"));
        assert_eq!(seen[3], tuple("('x')"));

        // MySQL: the backslash escapes the quote.
        let (seen, _) = parse(
            SqlDialect::Mysql,
            b"INSERT INTO t (a) VALUES ('it\\'s)'), ('x');",
        );
        assert_eq!(seen[1], tuple("('it\\'s)')"));
    }

    #[test]
    fn test_replace_and_value_are_mysql_data_statements() {
        let (seen, _) = parse(SqlDialect::Mysql, b"REPLACE INTO t (a) VALUE (1);");
        assert_eq!(
            seen,
            [
                header("REPLACE INTO t (a) VALUE "),
                tuple("(1)"),
                footer(";")
            ]
        );

        // PostgreSQL has neither REPLACE nor VALUE.
        assert_passes_through(SqlDialect::Postgres, b"REPLACE INTO t (a) VALUES (1);");
        assert_passes_through(SqlDialect::Postgres, b"INSERT INTO t (a) VALUE (1);");
    }

    #[test]
    fn test_copy_with_options_is_opaque() {
        let opaque = |sql: &[u8]| -> Vec<bool> {
            let mut parser = SqlParser::new(SqlDialect::Postgres);
            sql.iter()
                .filter_map(|&byte| match parser.handle_byte(byte) {
                    Some(SqlEvent::Header { opaque, .. }) => Some(opaque),
                    _ => None,
                })
                .collect()
        };
        assert_eq!(
            opaque(b"COPY t (a) FROM stdin WITH (FORMAT csv);\n\"x\"\n\\.\n"),
            [true]
        );
        assert_eq!(opaque(b"COPY t (a) FROM stdin ;\n1\n\\.\n"), [false]);
    }

    #[test]
    fn test_rows_longer_than_the_limit_are_reported() {
        let errors = |sql: &[u8]| -> Vec<SqlEvent> {
            let mut parser = SqlParser::new(SqlDialect::Postgres).with_max_row_bytes(16);
            sql.iter()
                .filter_map(|&byte| parser.handle_byte(byte))
                .filter(|event| matches!(event, SqlEvent::Error(_)))
                .collect()
        };
        let too_large = SqlEvent::Error(ParseError::TooLarge { limit: 16 });
        assert_eq!(
            errors(b"COPY t FROM stdin;\n0123456789abcdefghij\n").first(),
            Some(&too_large)
        );
        assert_eq!(
            errors(b"INSERT INTO t VALUES ('0123456789abcdef');").first(),
            Some(&too_large)
        );
        // The header counts too.
        assert_eq!(
            errors(b"INSERT INTO a_very_long_table_name (a) VALUES (1);").first(),
            Some(&too_large)
        );
    }

    #[test]
    fn test_repeated_headers_share_metadata() {
        let mut parser = SqlParser::new(SqlDialect::Postgres);
        // Headers start at the keyword, so repeated headers are identical.
        let sql = b"INSERT INTO t (a) VALUES (1);\nINSERT INTO t (a) VALUES (2);\nINSERT INTO t (a) VALUES (3);\n";
        let metadata: Vec<Arc<HeaderMetadata>> = sql
            .iter()
            .filter_map(|&byte| match parser.handle_byte(byte) {
                Some(SqlEvent::Header { metadata, .. }) => metadata,
                _ => None,
            })
            .collect();
        assert_eq!(metadata.len(), 3);
        assert!(Arc::ptr_eq(&metadata[0], &metadata[1]));
        assert!(Arc::ptr_eq(&metadata[1], &metadata[2]));
        assert_eq!(metadata[0].table, "t");
    }

    #[test]
    fn test_keywords_inside_literals_are_ignored() {
        assert_passes_through(
            SqlDialect::Postgres,
            b"SELECT 'INSERT INTO fake';\nSELECT 'a--b';\n",
        );
    }

    #[test]
    fn test_comments_pass_through_unchanged() {
        let sql = b"-- INSERT INTO fake VALUES (1);\n/* COPY fake FROM stdin; ' */\nSELECT 1;\n";
        assert_passes_through(SqlDialect::Postgres, sql);
        assert_passes_through(
            SqlDialect::Mysql,
            b"# INSERT INTO t VALUES (1);\nSELECT 1;\n",
        );
    }

    #[test]
    fn test_keywords_inside_identifiers_are_ignored() {
        assert_passes_through(
            SqlDialect::Postgres,
            b"CREATE TABLE t (inserted_at date, copy_count int);\nALTER TABLE t ADD insert_id int;\n",
        );
    }

    #[test]
    fn test_function_bodies_pass_through() {
        let sql = b"CREATE FUNCTION f() RETURNS void AS $$\nBEGIN\n  INSERT INTO log VALUES (1);\nEND;\n$$ LANGUAGE plpgsql;\n";
        assert_passes_through(SqlDialect::Postgres, sql);
    }

    #[test]
    fn test_backslash_strings_follow_the_dialect() {
        // PostgreSQL: 'C:\' is complete and E'it\'s' honors the backslash.
        assert_passes_through(
            SqlDialect::Postgres,
            b"SELECT 'C:\\';\nSELECT E'it\\'s INSERT';\n",
        );
        assert!(opens_data_block(
            SqlDialect::Postgres,
            b"SELECT 'C:\\';\nINSERT INTO t (a) VALUES (1);\n"
        ));
    }

    #[test]
    fn test_psql_meta_commands_pass_through() {
        assert_passes_through(
            SqlDialect::Postgres,
            b"\\restrict abc'def\n\\connect db\nSELECT 1;\n",
        );
        assert!(opens_data_block(
            SqlDialect::Postgres,
            b"\\connect it's\nINSERT INTO t (a) VALUES (1);\n"
        ));
    }

    #[test]
    fn test_statements_that_are_not_data_pass_through() {
        assert_passes_through(SqlDialect::Postgres, b"INSERT INTO t SELECT * FROM u;\n");
        assert_passes_through(SqlDialect::Postgres, b"COPY t TO stdout;\n");
        assert_passes_through(SqlDialect::Postgres, b"INSERT INTO t DEFAULT VALUES;\n");
    }

    #[test]
    fn test_values_needs_a_word_boundary() {
        assert_passes_through(
            SqlDialect::Postgres,
            b"INSERT INTO t (values_count) SELECT 1;\n",
        );
    }

    #[test]
    fn test_insert_after_other_statements_is_detected() {
        assert!(opens_data_block(
            SqlDialect::Postgres,
            b"SET x = 1;\n-- comment\n  insert into t (a) values (1);\n"
        ));
    }

    #[test]
    fn test_insert_after_utf8_bom_is_detected() {
        let sql = b"\xEF\xBB\xBFINSERT INTO t (a) VALUES (1);\n";
        assert!(opens_data_block(SqlDialect::Postgres, sql));
        assert_passes_through(SqlDialect::Postgres, b"\xEF\xBB\xBFSELECT 1;\n");
    }

    #[test]
    fn test_copy_end_marker_is_a_whole_line() {
        let mut parser = SqlParser::new(SqlDialect::Postgres);
        let sql = b"COPY t (a) FROM stdin;\nC:\\\\.\n\\.\n";
        let tuples: Vec<Vec<u8>> = sql
            .iter()
            .filter_map(|&byte| match parser.handle_byte(byte) {
                Some(SqlEvent::Tuple(row, _)) => Some(row),
                _ => None,
            })
            .collect();
        assert_eq!(tuples, [b"C:\\\\.\n".to_vec()]);
    }

    #[test]
    fn test_empty_copy_lines_are_rows() {
        let mut parser = SqlParser::new(SqlDialect::Postgres);
        let sql = b"COPY t (a) FROM stdin;\n\nx\n\\.\n";
        let rows = sql
            .iter()
            .filter(|&&byte| matches!(parser.handle_byte(byte), Some(SqlEvent::Tuple(..))))
            .count();
        assert_eq!(rows, 2);
    }

    #[test]
    fn test_buffered_bytes_are_returned_at_the_end() {
        assert_passes_through(SqlDialect::Postgres, b"SELECT 1");
        assert_passes_through(SqlDialect::Postgres, b"INSERT INTO t SELECT 1");
    }

    #[test]
    fn test_truncated_rows_are_reported() {
        assert_eq!(
            remainder(SqlDialect::Postgres, b"INSERT INTO t (a) VALUES (1), (2"),
            Remainder::UnterminatedData {
                partial_row: true,
                footer: Vec::new()
            }
        );
        assert_eq!(
            remainder(SqlDialect::Postgres, b"COPY t (a) FROM stdin;\n1\n2"),
            Remainder::UnterminatedData {
                partial_row: true,
                footer: Vec::new()
            }
        );
        assert_eq!(
            remainder(SqlDialect::Postgres, b"COPY t (a) FROM stdin;\n1\n"),
            Remainder::UnterminatedData {
                partial_row: false,
                footer: Vec::new()
            }
        );
    }

    /// The statements `sql` is split into by `Statement` events, and whether
    /// a data block was opened.
    fn held(dialect: SqlDialect, sql: &[u8]) -> (Vec<String>, bool) {
        let (seen, rest) = parse(dialect, sql);
        let mut statements: Vec<String> = seen
            .iter()
            .filter_map(|item| match item {
                Seen::Statement(s) => Some(s.clone()),
                _ => None,
            })
            .collect();
        if let Remainder::Statement(rest) = rest {
            statements.push(String::from_utf8_lossy(&rest).into_owned());
        }
        let opened = seen.iter().any(|item| matches!(item, Seen::Header(_)));
        (statements, opened)
    }

    #[test]
    fn test_postgres_sql_function_bodies_are_one_statement() {
        // pg_dump writes SQL-standard bodies this way (PostgreSQL 14 and later).
        let sql = b"CREATE OR REPLACE FUNCTION public.f(n text) RETURNS void\n    LANGUAGE sql\n    BEGIN ATOMIC\n INSERT INTO public.t (a)\n   VALUES (f.n);\n UPDATE public.t SET a = CASE WHEN true THEN 'x' END;\nEND;\nINSERT INTO t (a) VALUES (1);\n";
        let (statements, opened) = held(SqlDialect::Postgres, sql);
        assert!(statements.is_empty(), "{statements:?}");
        assert!(opened, "the INSERT after the function is data");
        assert_passes_through(SqlDialect::Postgres, &sql[..sql.len() - 30]);
    }

    #[test]
    fn test_postgres_statements_end_outside_parentheses() {
        // pg_dump writes rules with several actions in parentheses.
        let sql = b"CREATE RULE r AS\n    ON INSERT TO public.t DO ( INSERT INTO public.log (x)\n  VALUES (new.x);\n INSERT INTO public.log (x)\n  VALUES (new.x);\n);\n";
        assert_passes_through(SqlDialect::Postgres, sql);
    }

    #[test]
    fn test_mysql_delimiter_keeps_routine_bodies_whole() {
        let sql = b"DELIMITER //\nCREATE PROCEDURE p(IN n TEXT)\nBEGIN\n  DECLARE c INT;\n  INSERT INTO users (name) VALUES (n);\n  UPDATE users SET name = 'x';\nEND//\nDELIMITER ;\n";
        assert_passes_through(SqlDialect::Mysql, sql);

        // mysqldump's form, with `;;`.
        let sql = b"DELIMITER ;;\n/*!50003 CREATE*/ /*!50003 TRIGGER t AFTER INSERT ON users FOR EACH ROW BEGIN INSERT INTO audit (n) VALUES (NEW.name); END */;;\nCREATE PROCEDURE p()\nBEGIN INSERT INTO users (name) VALUES ('x'); END ;;\nDELIMITER ;\n";
        assert_passes_through(SqlDialect::Mysql, sql);

        // Back to `;`, data blocks open again.
        let sql = b"DELIMITER $$\nSELECT 1$$\ndelimiter ;\nINSERT INTO t (a) VALUES (1);\n";
        assert!(opens_data_block(SqlDialect::Mysql, sql));
    }

    #[test]
    fn test_mysql_version_comments_are_read_as_code() {
        // mysql runs what `/*!` holds, and ends statements inside it.
        let my = SqlDialect::Mysql;
        assert!(opens_data_block(
            my,
            b"/*!40000 INSERT INTO users (name) VALUES ('x') */;\n"
        ));
        assert!(opens_data_block(
            my,
            b"/*!40000 SELECT 1; */ INSERT INTO users (name) VALUES ('x');\n"
        ));
        let (statements, _) = held(my, b"/*!40000 UPDATE users SET name = 'x' */;\n");
        assert_eq!(statements, ["UPDATE users SET name = 'x' */;"]);
        // MariaDB runs `/*M!`, so a row inside is read as code and masked;
        // optimizer hints stay comments.
        assert!(opens_data_block(
            my,
            b"/*M!100000 INSERT INTO users (name) VALUES ('x') */;\n"
        ));
        assert!(!opens_data_block(
            my,
            b"/*+ INSERT INTO users (name) VALUES ('x') */;\n"
        ));
    }

    #[test]
    fn test_mysql_double_dash_is_a_comment_only_before_a_space() {
        let my = SqlDialect::Mysql;
        assert!(opens_data_block(
            my,
            b"-- c\nINSERT INTO users (name) VALUES ('x');\n"
        ));
        assert!(opens_data_block(
            my,
            b"--\tc\nINSERT INTO users (name) VALUES ('x');\n"
        ));
        // `1--1` is arithmetic: the statement ends at its `;`.
        assert!(opens_data_block(
            my,
            b"DO 1--1;\nINSERT INTO users (name) VALUES ('x');\n"
        ));
        let (statements, _) = held(my, b"SET @x = 1--1, @y = 'it''s';\n");
        assert_eq!(statements, ["SET @x = 1--1, @y = 'it''s';"]);
    }

    /// The client command the parser stops at, with commands refused.
    fn refused_command(dialect: SqlDialect, sql: &[u8]) -> Option<String> {
        let mut parser = SqlParser::new(dialect).refusing_client_commands(true);
        sql.iter().find_map(|&byte| match parser.handle_byte(byte) {
            Some(SqlEvent::Error(ParseError::ClientCommand { command })) => Some(command),
            _ => None,
        })
    }

    #[test]
    fn test_ambiguous_mariadb_comments_are_refused() {
        let refused = |sql: &[u8], refuse: bool| {
            let mut parser = SqlParser::new(SqlDialect::Mysql).refusing_client_commands(refuse);
            sql.iter().any(|&byte| {
                matches!(
                    parser.handle_byte(byte),
                    Some(SqlEvent::Error(ParseError::AmbiguousComment(
                        Ambiguity::MariadbComment
                    )))
                )
            })
        };
        let quote = b"/*M!100000 it's */ INSERT INTO users (id, name) VALUES (10, 'x');\n";
        assert!(refused(quote, true));
        // Without rules nothing is refused.
        assert!(!refused(quote, false));
        // What mariadb-dump writes reads the same in both clients, and its
        // sandbox command is not refused.
        let sandbox = b"/*M!999999\\- enable the sandbox mode */\n";
        assert!(!refused(sandbox, true));
        let mut parser = SqlParser::new(SqlDialect::Mysql).refusing_client_commands(true);
        assert!(
            !sandbox
                .iter()
                .any(|&byte| matches!(parser.handle_byte(byte), Some(SqlEvent::Error(_))))
        );
        assert!(!refused(
            b"/*M!100616 SET @OLD_NOTE_VERBOSITY=@@NOTE_VERBOSITY */;\n",
            true
        ));
    }

    /// Why the parser stops at `sql`, a MySQL dump read with rules; `None`
    /// when it reads it to the end.
    fn ambiguity(sql: &str) -> Option<Ambiguity> {
        let mut parser = SqlParser::new(SqlDialect::Mysql).refusing_client_commands(true);
        sql.bytes().find_map(|byte| match parser.handle_byte(byte) {
            Some(SqlEvent::Error(ParseError::AmbiguousComment(ambiguity))) => Some(ambiguity),
            Some(SqlEvent::Error(e)) => panic!("{sql}: {e}"),
            _ => None,
        })
    }

    #[test]
    fn test_the_sandbox_line_of_mariadb_dump_starts_no_statement() {
        // MariaDB 10.11.9 and later, and 10.11.8.
        for line in [
            "/*M!999999\\- enable the sandbox mode */ \n",
            "/*!999999\\- enable the sandbox mode */ \n",
        ] {
            for insert in ["INSERT INTO", "/*!40000 INSERT INTO", "REPLACE INTO"] {
                let sql = format!("{line}{insert} users (name) VALUES ('x') */;\n");
                assert_eq!(ambiguity(&sql), None, "{sql}");
                assert!(opens_data_block(SqlDialect::Mysql, sql.as_bytes()), "{sql}");
            }
            // The statement after it is held whole, to be checked.
            let sql = format!("{line}/*!40101 SET NAMES utf8mb4 */;\n");
            let (statements, _) = held(SqlDialect::Mysql, sql.as_bytes());
            assert_eq!(statements, ["SET NAMES utf8mb4 */;"]);
        }
    }

    #[test]
    fn test_a_statement_after_a_version_comment_is_refused() {
        // A server older than the comment skips it and runs the INSERT.
        let insert = "INSERT INTO users (name) VALUES ('x');\n";
        for before in [
            "/*!99999 foo */ ",
            "/*!99999 foo */ /*!40000 ",
            "/*!99999 foo */ /*!99999 bar */ ",
            "/*!99999 ( */ ",
            "/*!99999 'a' */ ",
            "/*!99999 COMMIT */ ",
            "/*!99999 CREATE */ ",
            "/*!99999 SET x = 1 */ ",
            "/*!99999 SELECT 1; foo */ ",
            "/*!999999 SET x = 1 */ ",
            "/*M!110000 COMMIT */ ",
            "/*!99999 INSERT INTO logs VALUES (1) */ ",
            "/*!99999 INSERT INTO logs VALUES (1), */ ",
            "/*!99999 INSERT INTO logs VALUES */ ",
            "/*!99999 INSERT INTO logs VALUES (1, */ ",
        ] {
            let sql = format!("{before}{insert}");
            assert_eq!(ambiguity(&sql), Some(Ambiguity::VersionComment), "{sql}");
        }
        // A table made by a query is held whole, as without the comment.
        let (statements, _) = held(
            SqlDialect::Mysql,
            b"/*!40000 CREATE*/ TABLE users AS SELECT 'x' AS name;\n",
        );
        assert_eq!(statements, ["CREATE*/ TABLE users AS SELECT 'x' AS name;"]);
    }

    #[test]
    fn test_version_comments_of_dump_tools_are_not_refused() {
        let insert = "INSERT INTO users (name) VALUES ('x');\n";
        for before in [
            "/*!40101 SET NAMES utf8mb4 */;\n",
            "/*!40000 ALTER TABLE `users` DISABLE KEYS */;\n",
            "/*!50003 SET sql_mode = '' */ ;\nDELIMITER ;;\n\
             /*!50003 CREATE*/ /*!50017 DEFINER=`a`@`b`*/ /*!50003 TRIGGER t AFTER INSERT \
             ON users FOR EACH ROW BEGIN INSERT INTO logs VALUES (1); END */;;\nDELIMITER ;\n",
            "/*!50001 CREATE ALGORITHM=UNDEFINED */\n/*!50013 DEFINER=`a`@`b` SQL SECURITY \
             DEFINER */\n/*!50001 VIEW `v` AS select 1 AS `a` */;\n",
            "/*!50106 CREATE*/ /*!50117 DEFINER=`a`@`b`*/ /*!50106 EVENT `e` ON SCHEDULE \
             EVERY 1 DAY DO DELETE FROM logs */ ;\n",
            "CREATE DATABASE /*!32312 IF NOT EXISTS*/ `d` /*!40100 DEFAULT CHARACTER SET \
             utf8mb4 */;\n",
            "CREATE TABLE t (a int) /*!50100 PARTITION BY HASH (a) */;\n",
            "/*!40000 INSERT INTO logs VALUES (1),(2) */;\n",
            "/*!40000 INSERT INTO logs VALUES (1); */\n",
            "INSERT INTO logs VALUES (/*!50705 1,*/ 2);\n",
        ] {
            let sql = format!("{before}{insert}");
            assert_eq!(ambiguity(&sql), None, "{sql}");
            assert!(opens_data_block(SqlDialect::Mysql, sql.as_bytes()), "{sql}");
        }
    }

    #[test]
    fn test_a_statement_that_starts_with_two_dashes_is_refused() {
        // The MariaDB client skips the line, and mysql 8.0 does not.
        for sql in ["--x\n", "SELECT 1; --x\n", "/* c */ --'\n", "---x\n"] {
            assert_eq!(ambiguity(sql), Some(Ambiguity::BareDashes), "{sql}");
        }
        for sql in [
            "-- x\n",
            "--\n",
            "-----\n",
            "SELECT 1\n--1;\n",
            "SELECT 1--1;",
        ] {
            assert_eq!(ambiguity(sql), None, "{sql}");
        }
        // Other dialects read a comment in every case.
        for dialect in [SqlDialect::Postgres, SqlDialect::Sqlite] {
            assert!(opens_data_block(
                dialect,
                b"--it's\nINSERT INTO users (name) VALUES ('x');\n"
            ));
        }
    }

    #[test]
    fn test_client_commands_are_refused_unless_dump_tools_write_them() {
        let pg = SqlDialect::Postgres;
        // What pg_dump and pg_dumpall write, the first two lines for a
        // database whose name holds a byte other than a letter, a digit, `_`
        // or `.`.
        for sql in [
            "\\encoding SQL_ASCII\n\\connect -reuse-previous=on \"dbname='shop-db'\"\n",
            "\\encoding SQL_ASCII\r\n\\connect shop\r\n",
            "\\connect shop\nINSERT INTO t (a) VALUES (1);\n",
            "\\restrict AbC123\n\\unrestrict AbC123\n",
            "  \\c shop\n",
        ] {
            assert_eq!(refused_command(pg, sql.as_bytes()), None, "{sql}");
        }
        for (sql, command) in [
            ("\\echo it's\n", "\\echo"),
            ("\\set v 'x'\n", "\\set"),
            (
                "\\connect shop \\\\ INSERT INTO t (a) VALUES (1);\n",
                "\\\\",
            ),
            ("SELECT 1 \\g\n", "\\g"),
            ("\\copy t FROM stdin\n", "\\copy"),
            // Any other `\encoding` changes how psql reads the bytes after it.
            ("\\encoding SJIS\n", "\\encoding"),
            ("\\encoding 'SQL_ASCII'\n", "\\encoding"),
            ("\\encoding sql_ascii\n", "\\encoding"),
            ("\\encoding SQL_ASCII extra\n", "\\encoding"),
            ("\\encoding  SQL_ASCII\n", "\\encoding"),
            ("\\encoding SQL_ASCII\\\\ SELECT 1;\n", "\\encoding"),
            ("\\encoding\n", "\\encoding"),
        ] {
            assert_eq!(
                refused_command(pg, sql.as_bytes()).as_deref(),
                Some(command),
                "{sql}"
            );
        }

        let my = SqlDialect::Mysql;
        for sql in [
            "USE `shop`;\n",
            "DELIMITER //\nSELECT 1//\nDELIMITER ;\n",
            "INSERT INTO t (a) VALUES ('C:\\\\');\n",
        ] {
            assert_eq!(refused_command(my, sql.as_bytes()), None, "{sql}");
        }
        for (sql, command) in [
            ("DO 1 \\g\n", "\\g"),
            ("\\d //\n", "\\d"),
            ("source other.sql\n", "source"),
            ("charset latin1\n", "charset"),
        ] {
            assert_eq!(
                refused_command(my, sql.as_bytes()).as_deref(),
                Some(command),
                "{sql}"
            );
        }

        // sqlite3: a dot-command line is refused, a `#` line is a comment.
        let lite = SqlDialect::Sqlite;
        assert_eq!(
            refused_command(lite, b".print it's\n").as_deref(),
            Some(".print")
        );
        assert_eq!(refused_command(lite, b"SELECT 1;\n  .print x\n"), None);
        assert!(opens_data_block(
            lite,
            b"# it's\nINSERT INTO t (a) VALUES ('x');\n"
        ));
        // Without refusing, every command passes through as it is.
        assert_passes_through(pg, b"\\echo it's\n");
        assert_passes_through(lite, b".print it's\n");
    }

    #[test]
    fn test_mysql_use_ends_at_its_line() {
        // mysql runs `use db` without a `;` as a client command.
        let my = SqlDialect::Mysql;
        let sql = b"use shop\nINSERT INTO users (name) VALUES ('x');\n";
        let (statements, opened) = held(my, sql);
        assert_eq!(statements, ["use shop\n"]);
        assert!(opened);
        let (statements, _) = held(my, b"USE `shop`; SELECT 1;\n");
        assert_eq!(statements, ["USE `shop`;", "SELECT 1;"]);
    }

    #[test]
    fn test_a_delimiter_inside_a_word_ends_the_statement_there() {
        // mysql ends `END$$INSERT` at `$$`: the INSERT starts a statement.
        let my = SqlDialect::Mysql;
        let sql = b"DELIMITER $$\nSELECT 1 END$$INSERT INTO users (name) VALUES ('x')$$\n";
        let (statements, _) = held(my, sql);
        assert_eq!(
            statements,
            ["SELECT 1 END$$", "INSERT INTO users (name) VALUES ('x')$$"]
        );
        // Found by fuzzing: a word cut by the delimiter used to carry over.
        assert_passes_through(my, b"DELIMITER T\nUPDATE UPDATE ");
    }

    #[test]
    fn test_mysql_data_with_a_custom_delimiter_is_held() {
        let sql = b"DELIMITER //\nINSERT INTO users (name) VALUES ('Ana')//\nDELIMITER ;\n";
        let (statements, opened) = held(SqlDialect::Mysql, sql);
        assert!(!opened);
        assert_eq!(statements, ["INSERT INTO users (name) VALUES ('Ana')//"]);
    }

    #[test]
    fn test_sqlite_triggers_end_at_end() {
        // sqlite3 .dump writes the whole trigger on one line.
        let sql = b"CREATE TRIGGER trg AFTER UPDATE ON users BEGIN UPDATE audit SET n = CASE WHEN 1 THEN 2 END; INSERT INTO audit (n) VALUES (NEW.name); -- c\n END;\nINSERT INTO t (a) VALUES (1);\n";
        let (statements, opened) = held(SqlDialect::Sqlite, sql);
        assert!(statements.is_empty(), "{statements:?}");
        assert!(opened);
        assert_passes_through(SqlDialect::Sqlite, &sql[..sql.len() - 30]);
        assert_passes_through(
            SqlDialect::Sqlite,
            b"CREATE TEMP TRIGGER t BEFORE DELETE ON a BEGIN DELETE FROM b; INSERT INTO c (x) VALUES (1); END;\n",
        );
    }

    #[test]
    fn test_statements_that_may_write_are_held_whole() {
        let sql = b"SET x = 1;\nUPDATE users SET name = 'Ana';\nCREATE INDEX i ON users (name);\nDELETE FROM users WHERE name = 'Ana';\nCREATE TEMP TABLE t AS SELECT 'Ana';\nINSERT INTO t SELECT 1;\nWITH x AS (SELECT 1) SELECT 2;\n";
        let (statements, opened) = held(SqlDialect::Postgres, sql);
        assert!(!opened);
        assert_eq!(
            statements,
            [
                // Held for the settings it may change, not because it writes.
                "SET x = 1;",
                "UPDATE users SET name = 'Ana';",
                "DELETE FROM users WHERE name = 'Ana';",
                "CREATE TEMP TABLE t AS SELECT 'Ana';",
                "INSERT INTO t SELECT 1;",
                "WITH x AS (SELECT 1) SELECT 2;",
            ]
        );
        assert_passes_through(
            SqlDialect::Postgres,
            b"CREATE VIEW v AS SELECT 'Ana';\nSELECT;\n",
        );
        // Without its end, the statement is still held.
        let (statements, _) = held(SqlDialect::Postgres, b"UPDATE users SET name = 'Ana'");
        assert_eq!(statements, ["UPDATE users SET name = 'Ana'"]);
    }

    #[test]
    fn test_create_of_something_other_than_a_table_is_not_held() {
        assert_passes_through(
            SqlDialect::Postgres,
            b"CREATE(x;\nCREATE \"t\" AS SELECT 1;\nCREATE OR REPLACE VIEW v AS SELECT 1;\n",
        );
    }

    #[test]
    fn test_values_inside_a_query_is_not_a_data_block() {
        let (statements, opened) = held(
            SqlDialect::Postgres,
            b"INSERT INTO t (a) SELECT * FROM (VALUES (1)) v;\nINSERT INTO t DEFAULT VALUES;\n",
        );
        assert!(!opened);
        assert_eq!(statements.len(), 2);
    }

    #[test]
    fn test_copy_from_stdout_reads_rows() {
        // The server reads `FROM STDOUT` as `FROM STDIN`, and psql sends the rows.
        let (seen, _) = parse(SqlDialect::Postgres, b"COPY t (a) FROM STDOUT;\nx\n\\.\n");
        assert!(seen.contains(&tuple("x\n")), "{seen:?}");
        let (statements, opened) = held(SqlDialect::Postgres, b"COPY t TO STDIN;\n");
        assert!(!opened);
        assert_eq!(statements, ["COPY t TO STDIN;"]);
    }

    #[test]
    fn test_clauses_after_the_rows_are_in_the_footer() {
        let (seen, _) = parse(
            SqlDialect::Mysql,
            b"INSERT INTO t (a) VALUES (1) ON DUPLICATE KEY UPDATE a = 'x';\n",
        );
        assert_eq!(seen[3], footer("ON DUPLICATE KEY UPDATE a = 'x';"));
        assert_eq!(
            remainder(
                SqlDialect::Postgres,
                b"INSERT INTO t (a) VALUES (1) ON CONFLICT DO NOTHING"
            ),
            Remainder::UnterminatedData {
                partial_row: false,
                footer: b"ON CONFLICT DO NOTHING".to_vec()
            }
        );
    }

    #[test]
    fn test_copy_marker_without_final_newline() {
        let parsed = remainder(SqlDialect::Postgres, b"COPY t (a) FROM stdin;\n1\n\\.");
        assert_eq!(parsed, Remainder::Bytes(b"\\.".to_vec()));
    }
}
