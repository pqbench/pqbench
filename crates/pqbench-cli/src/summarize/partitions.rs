//! `summarize partitions`: fold Partition records into one PartitionStats per
//! catalog, schema and table.

use pqbench::partition::stats::Summary;
use pqbench::v1;

use crate::emit::Emitter;
use crate::CliError;

const COMMAND: &str = "summarize partitions";

/// Read Partition records on standard input (from `list partitions`, live or
/// from the driver's store) and write the totals in name order once the input
/// ends. A record that is not a partition fails the run.
pub(crate) fn run() -> Result<(), CliError> {
    let mut summary = Summary::default();
    for partition in crate::filter::parents::<v1::Partition>(COMMAND)? {
        summary.add(&partition?)?;
    }
    let mut out = Emitter::open();
    for stats in summary.into_stats() {
        if out.write(&stats)?.is_break() {
            break;
        }
    }
    out.finish()
}
