//! Bounded multi-result-set row collection shared by providers.

use crate::{DbError, ErrorKind, Row, RowLimit};

/// Incremental [`Row`] collector that enforces [`RowLimit`] row, byte, and set bounds.
///
/// Providers use this to enforce consistent `Row::encoded_bytes()` accounting across
/// single-set and multi-set queries without duplicating limit checks.
#[derive(Debug)]
pub struct BoundedRowCollector {
    limit: RowLimit,
    sets: Vec<Vec<Row>>,
    total_rows: usize,
    total_bytes: usize,
}

impl BoundedRowCollector {
    /// Creates a new collector enforcing `limit`.
    ///
    /// Starts without an active set; call [`Self::begin_set`] before pushing rows, or
    /// [`Self::push_row`] will implicitly start the first set.
    #[must_use]
    pub fn new(limit: RowLimit) -> Self {
        Self {
            limit,
            sets: Vec::new(),
            total_rows: 0,
            total_bytes: 0,
        }
    }

    /// Returns the configured limit.
    #[must_use]
    pub const fn limit(&self) -> RowLimit {
        self.limit
    }

    /// Returns the aggregate number of collected rows across all sets.
    #[must_use]
    pub const fn row_count(&self) -> usize {
        self.total_rows
    }

    /// Returns the aggregate encoded byte cost across all collected rows.
    #[must_use]
    pub const fn byte_count(&self) -> usize {
        self.total_bytes
    }

    /// Begins a new result set, enforcing [`RowLimit::max_sets`].
    ///
    /// # Errors
    /// Returns [`ErrorKind::Overflow`] if starting this set exceeds `max_sets`.
    pub fn begin_set(&mut self) -> Result<(), DbError> {
        if self.sets.len() >= self.limit.max_sets() {
            return Err(DbError::new(ErrorKind::Overflow));
        }
        self.sets.push(Vec::new());
        Ok(())
    }

    /// Reserves byte and row capacity for an incoming cell/row before allocating owned row memory.
    ///
    /// # Errors
    /// Returns [`ErrorKind::Overflow`] if adding `additional_bytes` exceeds [`RowLimit::bytes`].
    pub fn check_add_bytes(&self, additional_bytes: usize) -> Result<usize, DbError> {
        let next = self
            .total_bytes
            .checked_add(additional_bytes)
            .ok_or_else(|| DbError::new(ErrorKind::Overflow))?;
        if next > self.limit.bytes() {
            return Err(DbError::new(ErrorKind::Overflow));
        }
        Ok(next)
    }

    /// Appends one row to the current result set, enforcing row and byte limits.
    ///
    /// If no result set has been started yet, starts the first result set.
    ///
    /// # Errors
    /// Returns [`ErrorKind::Overflow`] if any row, byte, or set bound is exceeded.
    pub fn push_row(&mut self, row: Row) -> Result<(), DbError> {
        if self.sets.is_empty() {
            self.begin_set()?;
        }
        if self.total_rows >= self.limit.rows() {
            return Err(DbError::new(ErrorKind::Overflow));
        }
        if row.len() > self.limit.max_columns() {
            return Err(DbError::new(ErrorKind::Overflow));
        }
        let size = row.encoded_bytes()?;
        let next_bytes = self.check_add_bytes(size)?;
        self.total_bytes = next_bytes;
        self.total_rows = self
            .total_rows
            .checked_add(1)
            .ok_or_else(|| DbError::new(ErrorKind::Overflow))?;
        if let Some(current) = self.sets.last_mut() {
            current.push(row);
        }
        Ok(())
    }

    /// Returns all collected result sets (at least one empty set if no rows or sets were pushed).
    #[must_use]
    pub fn into_sets(mut self) -> Vec<Vec<Row>> {
        if self.sets.is_empty() {
            self.sets.push(Vec::new());
        }
        self.sets
    }

    /// Returns all collected rows flattened across result sets.
    #[must_use]
    pub fn into_rows(self) -> Vec<Row> {
        self.sets.into_iter().flatten().collect()
    }
}

#[cfg(test)]
mod tests {
    use super::BoundedRowCollector;
    use crate::{ErrorKind, Row, RowLimit, Value};

    #[test]
    fn enforces_row_byte_and_set_limits() {
        let limit = RowLimit::with_max_sets(2, 20, 2).unwrap();
        let mut collector = BoundedRowCollector::new(limit);
        collector.begin_set().unwrap();
        collector
            .push_row(Row::new(vec![("a".into(), Value::I64(1))]).unwrap())
            .unwrap();
        assert_eq!(collector.row_count(), 1);
        assert_eq!(collector.byte_count(), 9);

        collector.begin_set().unwrap();
        assert_eq!(
            collector.begin_set().unwrap_err().kind(),
            ErrorKind::Overflow
        );

        let err = collector
            .push_row(Row::new(vec![("b".into(), Value::Text("12345678901".into()))]).unwrap())
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Overflow);
    }

    #[test]
    fn empty_collector_yields_single_empty_set() {
        let collector = BoundedRowCollector::new(RowLimit::default());
        assert_eq!(collector.into_sets(), vec![Vec::<Row>::new()]);
    }
}
