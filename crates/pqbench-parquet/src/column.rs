//! The scalar column-reader loop shared by `profile` and `lint`.
//!
//! A leaf's values are read in batches through a `ColumnReaderImpl`, with one
//! definition level per value and, for a repeated leaf, one repetition level
//! per record. Both readers need the same loop; only what they do with each
//! cell differs.

use parquet::column::reader::ColumnReaderImpl;
use parquet::data_type::DataType;

use crate::footer::Error;

/// Visit one cell per record: `Some(value)` for a value, `None` for a null.
///
/// `max_rep` is 0 for a scalar leaf; a repeated leaf passes its maximum
/// repetition level and the loop consumes whole records rather than levels.
pub(crate) fn visit_cells<T: DataType>(
    reader: &mut ColumnReaderImpl<T>,
    max_def: i16,
    max_rep: i16,
    rows: usize,
    mut visit: impl FnMut(Option<&T::T>),
) -> Result<(), Error> {
    let mut remaining = rows;
    let mut values = Vec::new();
    let mut def_levels = Vec::new();
    let mut rep_levels = Vec::new();
    while remaining > 0 {
        let batch = remaining.min(1024);
        values.clear();
        def_levels.clear();
        rep_levels.clear();
        let (records, _, levels) = reader.read_records(
            batch,
            (max_def > 0).then_some(&mut def_levels),
            (max_rep > 0).then_some(&mut rep_levels),
            &mut values,
        )?;
        let consumed = if max_rep > 0 {
            records
        } else if max_def > 0 {
            levels
        } else {
            values.len()
        };
        if consumed == 0 {
            break;
        }
        if max_def == 0 {
            for value in &values {
                visit(Some(value));
            }
        } else {
            let mut at = 0;
            for &def in &def_levels[..levels] {
                if def == max_def {
                    visit(Some(&values[at]));
                    at += 1;
                } else {
                    visit(None);
                }
            }
        }
        remaining = remaining.saturating_sub(consumed);
    }
    Ok(())
}

/// Read one cell per record into a vector: [`visit_cells`] with the cells
/// cloned out.
pub(crate) fn read_cells<T: DataType>(
    reader: &mut ColumnReaderImpl<T>,
    max_def: i16,
    rows: usize,
) -> Result<Vec<Option<T::T>>, Error> {
    let mut cells = Vec::with_capacity(rows);
    visit_cells(reader, max_def, 0, rows, |cell| {
        cells.push(cell.cloned());
    })?;
    Ok(cells)
}
