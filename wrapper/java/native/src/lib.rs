uniffi::include_scaffolding!("timslite");

mod bridge;
mod config;
mod errors;
mod query;
mod queue;

// Re-export all UDL-defined types so the scaffolding can find them at the crate root.
pub use bridge::{
    CompiledIndexFilterBridge, CompiledIndexStructBridge, DataSetInfo, DataSetInspectResult,
    DataSetState, DatasetBridge, DatasetDictionaryBridge, IndexDataRecord, IndexStructValue,
    JournalQueueBridge, JournalQueueConsumerBridge, JournalRecord, LengthEntry, PeriodCount,
    QueueBridge, QueueConsumerInfo, QueueConsumerInspectResult, QueueConsumerPendingEntry,
    QueueConsumerState, Record, RecordWithIndexData, StoreBridge, TickResult,
};
pub use config::{
    CreateDatasetOptions, DatasetConfig, QueueConsumerConfig, QueueConsumerOptions, StoreConfig,
};
pub use errors::TmslError;
pub use query::{QueryIteratorBridge, QueryLengthIteratorBridge};
pub use queue::QueueConsumerBridge;

fn version() -> String {
    timslite::VERSION.to_string()
}
