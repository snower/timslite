uniffi::include_scaffolding!("timslite");

mod bridge;
mod config;
mod errors;
mod query;
mod queue;

pub use bridge::{
    CompiledIndexFilterBridge, CompiledIndexStructBridge, DatasetBridge, DatasetDictionaryBridge,
    DataSetInfo, DataSetInspectResult, DataSetState, IndexDataRecord, IndexStructValue,
    JournalIndexInfo,
    JournalQueueBridge, JournalQueueConsumerBridge, JournalRecord, LengthEntry, PeriodCount,
    QueueBridge, QueueConsumerInfo, QueueConsumerInspectResult, QueueConsumerPendingEntry,
    QueueConsumerState, Record, RecordWithIndexData, StoreBridge, TickResult,
};
pub use config::{CreateDatasetOptions, DatasetConfig, QueueConsumerConfig, QueueConsumerOptions, StoreConfig};
pub use errors::TmslError;
pub use query::{QueryIteratorBridge, QueryLengthIteratorBridge};
pub use queue::QueueConsumerBridge;

fn version() -> String {
    env!("CARGO_PKG_VERSION").to_string()
}
