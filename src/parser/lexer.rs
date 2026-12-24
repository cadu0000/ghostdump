//! Byte-level SQL lexer for the parts of a dump outside data blocks.
//!
//! For each byte it answers one question: is this byte SQL code, or part of a
//! string literal, a quoted identifier or a comment? Keyword matching and
//! statement boundaries are left to the parser states that use it.

use crate::parser::state::SqlDialect;

/// What a byte is, as seen by the lexer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ByteClass {
    /// SQL code, outside literals, quoted identifiers and comments.
    Code,
    /// Part of a string literal or quoted identifier, delimiters included.
    Literal,
    /// Part of a comment, delimiters included.
    Comment,
    /// Second byte of a `--` or `/*` comment opener. The first byte was
    /// reported as `Code`, before the lexer could know it opened a comment.
    /// In MySQL, `--` opens a comment only before a space or a control
    /// character: this is then that byte, and both dashes were `Code`.
    CommentStart,
    /// The `/` of the `*/` that closes a MySQL `/*! ... */` comment, whose
    /// content is code. The `*` was reported as `Code`.
    VersionEnd,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LexState {
    Code,
    /// MySQL: after `--`, which opens a comment only if a space or a
    /// control character follows.
    DashDash,
    LineComment,
    BlockComment,
    /// After `/*!` in MySQL: the version number, then code.
    VersionNumber,
    /// Inside text delimited by the given quote byte: `'`, `"` or `` ` ``.
    Quoted(u8),
    /// After a `$` that may open a PostgreSQL dollar-quoted string.
    DollarTag,
    DollarQuoted,
}

/// The number of a version comment that no server runs: it would take a
/// version 99.99.99.
const NEVER_RUN: u32 = 999_999;

/// Longest dollar-quote tag accepted (PostgreSQL's identifier length limit).
const MAX_DOLLAR_TAG: usize = 63;

pub struct Lexer {
    dialect: SqlDialect,
    state: LexState,
    /// The two previous bytes in code context, most recent first.
    prev: u8,
    prev2: u8,
    /// Whether a backslash escapes the next byte in the current quoted text.
    backslash_escapes: bool,
    escape_next: bool,
    comment_depth: u32,
    comment_prev: u8,
    /// Whether the next byte is the first one inside a block comment.
    comment_first: bool,
    /// MySQL: inside a `/*! ... */` comment, whose content is code.
    version_comment: bool,
    /// MySQL: the number of the last version comment (`/*!40101 ... */`).
    version: u32,
    /// MySQL: a `*/` in code closed a version comment opened before this
    /// lexer started.
    stray_close: bool,
    /// MySQL: the comment opened with `/*M`, which MariaDB's `/*M!` continues.
    mariadb_marker: bool,
    /// MySQL: the current version comment is MariaDB's `/*M! ... */`.
    mariadb_comment: bool,
    /// Set when the content of a `/*M!` comment opens a string, a quoted
    /// name or a comment: mysql skips that content and MariaDB runs it, so
    /// the two clients read the rest of the dump differently.
    ambiguous: bool,
    /// Tag of the current dollar-quoted string, without the `$` signs.
    dollar_tag: Vec<u8>,
    /// How many bytes of the closing `$tag$` have been matched so far.
    dollar_matched: usize,
}

impl Lexer {
    pub fn new(dialect: SqlDialect) -> Self {
        Self {
            dialect,
            state: LexState::Code,
            prev: 0,
            prev2: 0,
            backslash_escapes: false,
            escape_next: false,
            comment_depth: 0,
            comment_prev: 0,
            comment_first: false,
            version_comment: false,
            version: 0,
            stray_close: false,
            mariadb_marker: false,
            mariadb_comment: false,
            ambiguous: false,
            dollar_tag: Vec::new(),
            dollar_matched: 0,
        }
    }

    pub fn feed(&mut self, byte: u8) -> ByteClass {
        let was_code = self.state == LexState::Code;
        let class = self.feed_state(byte);
        if self.mariadb_comment
            && was_code
            && !matches!(self.state, LexState::Code | LexState::VersionNumber)
        {
            self.ambiguous = true;
        }
        class
    }

    /// Whether a MariaDB `/*M!` comment opened a string, a quoted name or a
    /// comment since the last call: mysql and MariaDB then disagree on how
    /// the rest of the dump reads.
    pub fn take_ambiguous(&mut self) -> bool {
        std::mem::take(&mut self.ambiguous)
    }

    fn feed_state(&mut self, byte: u8) -> ByteClass {
        match self.state {
            LexState::Code => self.code_byte(byte),
            LexState::DashDash => {
                if byte <= b' ' || byte == 0x7f {
                    if byte == b'\n' {
                        self.back_to_code(byte);
                    } else {
                        self.state = LexState::LineComment;
                    }
                    return ByteClass::CommentStart;
                }
                // `1--1` is one minus another in MySQL.
                self.state = LexState::Code;
                self.code_byte(byte)
            }
            LexState::LineComment => {
                if byte == b'\n' {
                    self.back_to_code(byte);
                }
                ByteClass::Comment
            }
            LexState::BlockComment => self.block_comment_byte(byte),
            LexState::VersionNumber => {
                if byte.is_ascii_digit() {
                    let digit = u32::from(byte - b'0');
                    self.version = self.version.saturating_mul(10).saturating_add(digit);
                    return ByteClass::Comment;
                }
                self.version_comment = true;
                self.back_to_code(0);
                self.code_byte(byte)
            }
            LexState::Quoted(quote) => self.quoted_byte(byte, quote),
            LexState::DollarTag => self.dollar_tag_byte(byte),
            LexState::DollarQuoted => self.dollar_quoted_byte(byte),
        }
    }

    /// Whether the last byte fed left the lexer inside quoted text: a
    /// string, a quoted identifier or a dollar-quoted string.
    pub fn in_quotes(&self) -> bool {
        matches!(self.state, LexState::Quoted(_) | LexState::DollarQuoted)
    }

    /// MySQL: whether the last byte fed is in a `/*! ... */` or `/*M! ... */`
    /// comment, whose content is code.
    pub fn in_version_comment(&self) -> bool {
        self.version_comment
    }

    /// MySQL: whether no server runs the last version comment. mariadb-dump
    /// gives its sandbox line the number of a version 99.99.99.
    pub fn no_server_runs_comment(&self) -> bool {
        self.version == NEVER_RUN
    }

    /// MySQL: whether a `*/` read since the last call closed a version
    /// comment that was open when this lexer started.
    pub fn take_stray_close(&mut self) -> bool {
        std::mem::take(&mut self.stray_close)
    }

    fn code_byte(&mut self, byte: u8) -> ByteClass {
        if byte == b'/' && self.prev == b'*' && self.dialect == SqlDialect::Mysql {
            if self.version_comment {
                self.version_comment = false;
                self.mariadb_comment = false;
                self.back_to_code(0);
                return ByteClass::VersionEnd;
            }
            self.stray_close = true;
        }
        let class = match byte {
            b'-' if self.prev == b'-' && self.dialect == SqlDialect::Mysql => {
                self.state = LexState::DashDash;
                ByteClass::Code
            }
            b'-' if self.prev == b'-' => {
                self.state = LexState::LineComment;
                ByteClass::CommentStart
            }
            b'*' if self.prev == b'/' => {
                self.state = LexState::BlockComment;
                self.comment_depth = 1;
                self.comment_prev = 0;
                self.comment_first = true;
                ByteClass::CommentStart
            }
            b'#' if self.dialect == SqlDialect::Mysql => {
                self.state = LexState::LineComment;
                ByteClass::Comment
            }
            b'\'' => {
                // `''` closes a literal and reopens it at once: keep its escape mode.
                if self.prev != b'\'' {
                    self.backslash_escapes = self.single_quote_escapes();
                }
                self.state = LexState::Quoted(b'\'');
                ByteClass::Literal
            }
            b'"' => {
                // MySQL reads "..." as a string with backslash escapes; the
                // other dialects read it as a quoted identifier.
                self.backslash_escapes = self.dialect == SqlDialect::Mysql;
                self.state = LexState::Quoted(b'"');
                ByteClass::Literal
            }
            b'`' if self.dialect != SqlDialect::Postgres => {
                self.backslash_escapes = false;
                self.state = LexState::Quoted(b'`');
                ByteClass::Literal
            }
            b'[' if self.dialect == SqlDialect::Sqlite => {
                // SQLite also quotes identifiers as [name], which ends at `]`.
                self.backslash_escapes = false;
                self.state = LexState::Quoted(b']');
                ByteClass::Literal
            }
            b'$' if self.dialect == SqlDialect::Postgres && !is_ident_byte(self.prev) => {
                self.dollar_tag.clear();
                self.state = LexState::DollarTag;
                ByteClass::Code
            }
            _ => ByteClass::Code,
        };
        self.prev2 = self.prev;
        self.prev = byte;
        class
    }

    fn single_quote_escapes(&self) -> bool {
        match self.dialect {
            SqlDialect::Mysql => true,
            SqlDialect::Sqlite => false,
            // With standard_conforming_strings (on by default since 9.1 and
            // set by pg_dump), only E'...' strings honor backslash escapes.
            SqlDialect::Postgres => {
                self.prev.eq_ignore_ascii_case(&b'e') && !is_ident_byte(self.prev2)
            }
        }
    }

    fn quoted_byte(&mut self, byte: u8, quote: u8) -> ByteClass {
        if self.escape_next {
            self.escape_next = false;
        } else if byte == b'\\' && self.backslash_escapes {
            self.escape_next = true;
        } else if byte == quote {
            self.back_to_code(byte);
        }
        ByteClass::Literal
    }

    fn block_comment_byte(&mut self, byte: u8) -> ByteClass {
        let first = std::mem::take(&mut self.comment_first);
        let mariadb = std::mem::take(&mut self.mariadb_marker);
        let mysql = self.dialect == SqlDialect::Mysql && !self.version_comment;
        if (first || mariadb) && byte == b'!' && mysql {
            self.mariadb_comment = mariadb;
            self.version = 0;
            // MySQL runs what follows `/*!` (`/*!40101 SET NAMES utf8mb4 */`),
            // and the mysql client ends statements inside it, so after the
            // version number it is code. MariaDB runs what follows `/*M!`
            // in the same way; mysql 8.0 skips it, but a dump can be loaded
            // into MariaDB, so it is read as code too: a row inside is then
            // masked rather than copied in clear. `/*+` stays a comment.
            self.state = LexState::VersionNumber;
            return ByteClass::Comment;
        }
        if first && byte == b'M' && mysql {
            self.mariadb_marker = true;
        }
        if self.comment_prev == b'*' && byte == b'/' {
            self.comment_depth -= 1;
            self.comment_prev = 0;
            if self.comment_depth == 0 {
                // The closing `/` must not pair with a following `*`.
                self.back_to_code(0);
            }
        } else if self.comment_prev == b'/' && byte == b'*' && self.dialect == SqlDialect::Postgres
        {
            // Only PostgreSQL nests block comments.
            self.comment_depth += 1;
            self.comment_prev = 0;
        } else {
            self.comment_prev = byte;
        }
        ByteClass::Comment
    }

    fn dollar_tag_byte(&mut self, byte: u8) -> ByteClass {
        if byte == b'$' {
            self.state = LexState::DollarQuoted;
            self.dollar_matched = 0;
            return ByteClass::Literal;
        }

        let allowed = if self.dollar_tag.is_empty() {
            byte.is_ascii_alphabetic() || byte == b'_' || byte >= 0x80
        } else {
            byte.is_ascii_alphanumeric() || byte == b'_' || byte >= 0x80
        };

        if allowed && self.dollar_tag.len() < MAX_DOLLAR_TAG {
            self.dollar_tag.push(byte);
            self.prev2 = self.prev;
            self.prev = byte;
            return ByteClass::Code;
        }

        // Not a dollar quote after all (`$1`, `$ `, ...).
        self.state = LexState::Code;
        self.code_byte(byte)
    }

    fn dollar_quoted_byte(&mut self, byte: u8) -> ByteClass {
        // The closing delimiter is `$tag$`, and a tag never contains `$`.
        let tag_len = self.dollar_tag.len();
        let expected = match self.dollar_matched {
            0 => b'$',
            n if n <= tag_len => self.dollar_tag[n - 1],
            _ => b'$',
        };

        if byte == expected {
            self.dollar_matched += 1;
            if self.dollar_matched == tag_len + 2 {
                self.back_to_code(0);
            }
        } else {
            self.dollar_matched = usize::from(byte == b'$');
        }
        ByteClass::Literal
    }

    fn back_to_code(&mut self, prev: u8) {
        self.state = LexState::Code;
        self.prev = prev;
        self.prev2 = 0;
    }
}

/// Bytes that can continue an unquoted identifier or keyword.
pub fn is_ident_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'$' || byte >= 0x80
}

#[cfg(test)]
mod tests {
    use super::*;

    /// One letter per input byte: `c` code, `l` literal, `m` comment, `s`
    /// for the second byte of a comment opener and `v` for the `/` that
    /// closes a MySQL version comment.
    fn classes(dialect: SqlDialect, input: &[u8]) -> String {
        let mut lexer = Lexer::new(dialect);
        input
            .iter()
            .map(|&byte| match lexer.feed(byte) {
                ByteClass::Code => 'c',
                ByteClass::Literal => 'l',
                ByteClass::Comment => 'm',
                ByteClass::CommentStart => 's',
                ByteClass::VersionEnd => 'v',
            })
            .collect()
    }

    #[test]
    fn test_doubled_quote_stays_inside_literal() {
        assert_eq!(classes(SqlDialect::Postgres, b"'it''s' x"), "lllllllcc");
    }

    #[test]
    fn test_postgres_backslash_is_plain_in_standard_strings() {
        assert_eq!(classes(SqlDialect::Postgres, b"'C:\\' x"), "lllllcc");
    }

    #[test]
    fn test_postgres_escape_string_honors_backslash() {
        assert_eq!(classes(SqlDialect::Postgres, b"E'\\'' x"), "cllllcc");
        assert_eq!(classes(SqlDialect::Postgres, b"e'\\'' x"), "cllllcc");
    }

    #[test]
    fn test_escape_mode_survives_doubled_quote() {
        // E'a''\'' is one literal: `''` and `\'` are both escaped quotes.
        assert_eq!(classes(SqlDialect::Postgres, b"E'a''\\'' x"), "clllllllcc");
    }

    #[test]
    fn test_mysql_backslash_escapes_quote() {
        assert_eq!(classes(SqlDialect::Mysql, b"'O\\'B' x"), "llllllcc");
    }

    #[test]
    fn test_sqlite_backslash_is_plain() {
        assert_eq!(classes(SqlDialect::Sqlite, b"'a\\' x"), "llllcc");
    }

    #[test]
    fn test_mariadb_comment_that_opens_a_quote_is_ambiguous() {
        let mut lexer = Lexer::new(SqlDialect::Mysql);
        for &byte in b"/*M!100000 SET x = 1 */;" {
            lexer.feed(byte);
            assert!(!lexer.take_ambiguous());
        }
        let mut lexer = Lexer::new(SqlDialect::Mysql);
        let ambiguous = b"/*M!100000 it's */ x".iter().any(|&byte| {
            lexer.feed(byte);
            lexer.take_ambiguous()
        });
        assert!(ambiguous);
        // A MySQL `/*!` comment is code for both clients: not ambiguous.
        let mut lexer = Lexer::new(SqlDialect::Mysql);
        let ambiguous = b"/*!40101 SET x='a' */;".iter().any(|&byte| {
            lexer.feed(byte);
            lexer.take_ambiguous()
        });
        assert!(!ambiguous);
    }

    #[test]
    fn test_mysql_version_comment_is_code() {
        let mysql = SqlDialect::Mysql;
        // The opener and the version number are a comment, the rest is code,
        // with its quotes.
        assert_eq!(
            classes(mysql, b"/*!40101 SET x='*/' */;"),
            "csmmmmmmcccccccllllccvc"
        );
        assert_eq!(classes(mysql, b"/*!SET */;"), "csmcccccvc");
        assert_eq!(classes(mysql, b"/*!*/a"), "csmcvc");
        // MariaDB's `/*M!` opens code too; optimizer hints and `/*M` without
        // `!` do not.
        assert_eq!(classes(mysql, b"/*M! a */b"), "csmmccccvc");
        assert_eq!(classes(mysql, b"/*M!100000 a*/"), "csmmmmmmmmcccv");
        assert_eq!(classes(mysql, b"/*M a */b"), "csmmmmmmc");
        assert_eq!(classes(mysql, b"/*+ a */b"), "csmmmmmmc");
        // A comment inside, and a second version comment after the first.
        assert_eq!(classes(mysql, b"/*!1 a/*b*/c*/"), "csmmcccsmmmccv");
        assert_eq!(classes(mysql, b"/*!1 a*/ /*!2 b*/"), "csmmcccvccsmmcccv");
        // Elsewhere `*/` is plain code, and `/*!` a comment.
        assert_eq!(classes(mysql, b"a*/b"), "cccc");
        assert_eq!(classes(SqlDialect::Postgres, b"/*!a*/b"), "csmmmmc");
    }

    #[test]
    fn test_mysql_double_dash_needs_a_space() {
        let mysql = SqlDialect::Mysql;
        // `1--1` is 1 - (-1); the quote after it opens a string.
        assert_eq!(classes(mysql, b"1--1,'x'"), "ccccclll");
        assert_eq!(classes(mysql, b"a-- 'x\nb"), "cccsmmmc");
        assert_eq!(classes(mysql, b"a--\tx\nb"), "cccsmmc");
        assert_eq!(classes(mysql, b"a--\nb"), "cccsc");
        assert_eq!(classes(mysql, b"a--- x"), "ccccsm");
        assert_eq!(classes(SqlDialect::Postgres, b"1--1,'x'"), "ccsmmmmm");
    }

    #[test]
    fn test_line_comment() {
        assert_eq!(classes(SqlDialect::Postgres, b"a--b\nc"), "ccsmmc");
    }

    #[test]
    fn test_hash_comment_only_in_mysql() {
        assert_eq!(classes(SqlDialect::Mysql, b"#x\ny"), "mmmc");
        assert_eq!(classes(SqlDialect::Postgres, b"#x"), "cc");
    }

    #[test]
    fn test_block_comments_nest_only_in_postgres() {
        let input = b"/* a /* b */ c */d";
        let postgres = classes(SqlDialect::Postgres, input);
        let mysql = classes(SqlDialect::Mysql, input);
        assert_eq!(&postgres[13..], "mmmmc");
        assert_eq!(&mysql[13..], "ccccc");
    }

    #[test]
    fn test_block_comment_closer_does_not_reopen() {
        assert_eq!(classes(SqlDialect::Postgres, b"/**/*x"), "csmmcc");
    }

    #[test]
    fn test_dollar_quoted_string() {
        assert_eq!(classes(SqlDialect::Postgres, b"$f$ x $f$;"), "cclllllllc");
        assert_eq!(classes(SqlDialect::Postgres, b"$$'$$;"), "cllllc");
    }

    #[test]
    fn test_dollar_quote_ignores_other_tags() {
        let input = b"$a$ $b$ ; $a$;";
        assert_eq!(classes(SqlDialect::Postgres, input).pop(), Some('c'));
        assert_eq!(classes(SqlDialect::Postgres, input).as_bytes()[8], b'l');
    }

    #[test]
    fn test_dollar_sign_that_is_not_a_quote() {
        assert_eq!(classes(SqlDialect::Postgres, b"$1;"), "ccc");
        assert_eq!(classes(SqlDialect::Postgres, b"a$b$c"), "ccccc");
        assert_eq!(classes(SqlDialect::Mysql, b"$$'"), "ccl");
    }

    #[test]
    fn test_double_quoted_identifier_hides_quote() {
        assert_eq!(classes(SqlDialect::Postgres, b"\"it's\" x"), "llllllcc");
    }

    #[test]
    fn test_square_brackets_quote_only_in_sqlite() {
        assert_eq!(classes(SqlDialect::Sqlite, b"[a;'b] x"), "llllllcc");
        assert_eq!(classes(SqlDialect::Postgres, b"[a] x"), "ccccc");
    }

    #[test]
    fn test_in_quotes_follows_the_text() {
        let mut lexer = Lexer::new(SqlDialect::Postgres);
        let inside: Vec<bool> = b"'a''b' x $$c$$"
            .iter()
            .map(|&byte| {
                lexer.feed(byte);
                lexer.in_quotes()
            })
            .collect();
        let expected = [
            true, true, false, true, true, false, false, false, false, false, true, true, true,
            false,
        ];
        assert_eq!(inside, expected);
    }

    #[test]
    fn test_backticks_outside_postgres() {
        assert_eq!(classes(SqlDialect::Mysql, b"`a'` b"), "llllcc");
        assert_eq!(classes(SqlDialect::Postgres, b"`a` b"), "ccccc");
    }
}
