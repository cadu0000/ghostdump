//! Runs that read the values of some rules without writing anything: the
//! dump goes through the same parser and refusals as a masking run.

use std::io;
use std::sync::Arc;

use crate::codec::{self, FieldMasker, SqlValue};
use crate::engine::config::CompiledColumn;
use crate::engine::mask::MaskStats;
use crate::engine::sink::{MaskingPlan, Sink};
use crate::parser::state::{InsertFormat, SqlDialect};

/// Reads the values of the rules it wants, one call per value.
pub trait Observe {
    /// Whether the values of the rule with `id` are read.
    fn wants(&self, id: usize) -> bool;
    /// Reads one value of the rule with `id`.
    fn observe(&mut self, id: usize, value: &SqlValue);
}

/// A sink that writes nothing and hands the values it is asked for to an
/// [`Observe`].
pub(crate) struct ObservingSink<'o, O: Observe> {
    dialect: SqlDialect,
    observer: &'o mut O,
}

impl<'o, O: Observe> ObservingSink<'o, O> {
    pub(crate) fn new(dialect: SqlDialect, observer: &'o mut O) -> Self {
        Self { dialect, observer }
    }
}

impl<'a, O: Observe> Sink<'a> for ObservingSink<'_, O> {
    fn write(&mut self, _bytes: &[u8]) -> io::Result<()> {
        Ok(())
    }

    fn mask(
        &mut self,
        row: Vec<u8>,
        format: InsertFormat,
        plan: &Arc<MaskingPlan<'a>>,
    ) -> io::Result<()> {
        let mut fields = Fields {
            plan,
            observer: self.observer,
        };
        codec::rewrite_row(&row, format, self.dialect, &mut fields, &mut io::sink())
    }

    fn finish(self) -> io::Result<MaskStats> {
        Ok(MaskStats::default())
    }
}

/// Reads the fields of a row without changing them.
struct Fields<'p, 'a, O: Observe> {
    plan: &'p [Option<&'a CompiledColumn>],
    observer: &'p mut O,
}

impl<O: Observe> FieldMasker for Fields<'_, '_, O> {
    fn masks(&self, column: usize) -> bool {
        matches!(self.plan.get(column), Some(Some(rule)) if self.observer.wants(rule.id))
    }

    fn mask(&mut self, column: usize, value: SqlValue) -> SqlValue {
        if let Some(Some(rule)) = self.plan.get(column) {
            self.observer.observe(rule.id, &value);
        }
        value
    }
}
