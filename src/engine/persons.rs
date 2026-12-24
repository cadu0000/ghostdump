//! `ghostdump persons`: how many rows each person has, and so how much ε a
//! person spends.
//!
//! A row spends the sum of the ε of its ε-LDP columns, and a person who has k
//! rows spends k times that (P2 in docs/guarantees.md). A masking run cannot
//! know k: it keeps no state across rows. This second pass counts, for a
//! column that names the person in each table (`users.id`, `orders.user_id`),
//! the rows of each value of that column, and adds up what each person
//! spends over every table.
//!
//! It keeps a 64-bit hash of each value, never the value, with a key drawn at
//! random for each run. Two values with the same hash count as one person,
//! which can only raise what a person is counted to spend. Memory grows with
//! the number of persons, not with the rows.

use std::collections::HashMap;
use std::collections::hash_map::RandomState;
use std::hash::BuildHasher;

use crate::codec::SqlValue;
use crate::engine::config::{
    ColumnConfig, CompiledConfig, Config, ConfigError, NullPolicy, TableConfig, fold_case,
};
use crate::engine::observe::Observe;
use crate::engine::strategy::StrategyConfig;

/// The column that names the person in one table, and what a row of that
/// table spends.
#[derive(Debug, Clone, PartialEq)]
pub struct PersonKey {
    /// The table, as given.
    pub table: String,
    /// The column that names the person.
    pub column: String,
    /// ε spent by one row of the table: the sum over its ε-LDP columns.
    pub epsilon_per_row: f64,
}

/// The rows of each person, counted per table.
#[derive(Debug)]
pub struct PersonCounts {
    keys: Vec<KeyCounts>,
    by_rule: HashMap<usize, usize>,
    hasher: RandomState,
}

#[derive(Debug)]
struct KeyCounts {
    key: PersonKey,
    rows: u64,
    nulls: u64,
    counts: HashMap<u64, u64>,
}

/// What one table says about the persons in it.
#[derive(Debug, Clone, PartialEq)]
pub struct TableCount {
    /// The column that names the person, and what a row spends.
    pub key: PersonKey,
    /// Rows read.
    pub rows: u64,
    /// Rows whose key is NULL: whose they are is unknown.
    pub null_keys: u64,
    /// Distinct non-NULL keys.
    pub persons: usize,
    /// The most rows that share one key: the k of P2 in this table.
    pub most_rows_per_person: u64,
}

impl PersonCounts {
    /// Empty counts for `keys`, the key of each table paired with the id of
    /// the rule the run reads it through.
    pub fn new(keys: Vec<(usize, PersonKey)>) -> Self {
        let mut by_rule = HashMap::new();
        let keys = keys
            .into_iter()
            .enumerate()
            .map(|(index, (rule, key))| {
                by_rule.insert(rule, index);
                KeyCounts {
                    key,
                    rows: 0,
                    nulls: 0,
                    counts: HashMap::new(),
                }
            })
            .collect();
        Self {
            keys,
            by_rule,
            hasher: RandomState::new(),
        }
    }

    /// What each table says, in the order the keys were given.
    pub fn tables(&self) -> Vec<TableCount> {
        self.keys
            .iter()
            .map(|k| TableCount {
                key: k.key.clone(),
                rows: k.rows,
                null_keys: k.nulls,
                persons: k.counts.len(),
                most_rows_per_person: k.counts.values().copied().max().unwrap_or(0),
            })
            .collect()
    }

    /// The most ε that one person spends over every table, with the rows of
    /// NULL keys left out, and the number of distinct persons.
    pub fn most_epsilon_per_person(&self) -> (f64, usize) {
        let mut spent: HashMap<u64, f64> = HashMap::new();
        for k in &self.keys {
            for (&person, &rows) in &k.counts {
                *spent.entry(person).or_default() += rows as f64 * k.key.epsilon_per_row;
            }
        }
        let most = spent.values().copied().fold(0.0, f64::max);
        (most, spent.len())
    }
}

/// The rules a `persons` run reads the keys through, one per key column,
/// and empty counts for them. The rules are `nullify`, which the run never
/// applies: they make the run parse the rows of each key's table, and refuse
/// what a masking run would.
pub fn key_rules(keys: Vec<PersonKey>) -> Result<(CompiledConfig, PersonCounts), ConfigError> {
    let mut seen = std::collections::HashSet::new();
    if let Some(twice) = keys.iter().find(|k| !seen.insert(fold_case(&k.table))) {
        return Err(ConfigError {
            table: twice.table.clone(),
            column: String::new(),
            message: "the table has more than one key (names are compared without case)".into(),
        });
    }
    let tables = keys
        .iter()
        .map(|key| {
            let column = ColumnConfig {
                name: key.column.clone(),
                null_policy: NullPolicy::Keep,
                strategy: StrategyConfig::Nullify {},
            };
            (
                key.table.clone(),
                TableConfig {
                    columns: vec![column],
                },
            )
        })
        .collect::<HashMap<_, _>>();
    let rules = Config { tables }.compile()?;
    let ids = keys
        .into_iter()
        .map(|key| {
            let id = rules.tables[&fold_case(&key.table)][0].id;
            (id, key)
        })
        .collect();
    Ok((rules, PersonCounts::new(ids)))
}

impl Observe for PersonCounts {
    fn wants(&self, id: usize) -> bool {
        self.by_rule.contains_key(&id)
    }

    fn observe(&mut self, id: usize, value: &SqlValue) {
        let Some(&index) = self.by_rule.get(&id) else {
            return;
        };
        let hash = value.as_bytes().map(|bytes| self.hasher.hash_one(bytes));
        let counts = &mut self.keys[index];
        counts.rows += 1;
        match hash {
            Some(hash) => *counts.counts.entry(hash).or_default() += 1,
            None => counts.nulls += 1,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(table: &str, column: &str, epsilon_per_row: f64) -> PersonKey {
        PersonKey {
            table: table.into(),
            column: column.into(),
            epsilon_per_row,
        }
    }

    fn text(value: &str) -> SqlValue {
        SqlValue::Text(value.into())
    }

    #[test]
    fn a_person_spends_the_rows_of_every_table() {
        let mut counts = PersonCounts::new(vec![
            (0, key("users", "id", 2.0)),
            (7, key("orders", "user_id", 0.5)),
        ]);
        for id in ["1", "2", "3"] {
            counts.observe(0, &text(id));
        }
        // User 2 has three orders, user 3 one, and one order has no user.
        for user in ["2", "2", "2", "3"] {
            counts.observe(7, &SqlValue::Raw(user.as_bytes().to_vec()));
        }
        counts.observe(7, &SqlValue::Null);
        counts.observe(3, &text("ignored: not a key"));

        let tables = counts.tables();
        assert_eq!(tables[0].rows, 3);
        assert_eq!(tables[0].persons, 3);
        assert_eq!(tables[0].most_rows_per_person, 1);
        assert_eq!(tables[1].rows, 5);
        assert_eq!(tables[1].null_keys, 1);
        assert_eq!(tables[1].persons, 2);
        assert_eq!(tables[1].most_rows_per_person, 3);
        // User 2: one row of users (2.0) and three of orders (1.5). A quoted
        // '2' and an unquoted 2 are the same person.
        let (most, persons) = counts.most_epsilon_per_person();
        assert!((most - 3.5).abs() < 1e-12, "{most}");
        assert_eq!(persons, 3);
        assert!(counts.wants(7) && !counts.wants(3));
    }

    #[test]
    fn key_rules_read_each_key_once() {
        let (rules, counts) = key_rules(vec![
            key("Users", "id", 2.0),
            key("shop.orders", "user_id", 1.0),
        ])
        .unwrap();
        assert_eq!(rules.tables.len(), 2);
        for columns in rules.tables.values() {
            assert_eq!(columns.len(), 1);
            assert!(counts.wants(columns[0].id));
        }
        let twice = key_rules(vec![key("users", "id", 1.0), key("USERS", "email", 1.0)]);
        assert_eq!(
            twice.unwrap_err().message,
            "the table has more than one key (names are compared without case)"
        );
    }

    #[test]
    fn no_rows_spend_nothing() {
        let counts = PersonCounts::new(vec![(0, key("users", "id", 1.0))]);
        assert_eq!(counts.most_epsilon_per_person(), (0.0, 0));
        assert_eq!(counts.tables()[0].most_rows_per_person, 0);
    }
}
