#[derive(Debug, Clone, Default)]
pub struct StoreConfig {
    pub flush_interval_secs: Option<u64>,
    pub idle_timeout_secs: Option<u64>,
    pub data_segment_size: Option<u64>,
    pub index_segment_size: Option<u64>,
    pub initial_data_segment_size: Option<u64>,
    pub initial_index_segment_size: Option<u64>,
    pub compress_level: Option<u8>,
    pub cache_max_memory: Option<u64>,
    pub cache_idle_timeout_secs: Option<u64>,
    pub retention_check_hour: Option<u8>,
    pub enable_background_thread: Option<bool>,
    pub enable_journal: Option<bool>,
    pub read_only: Option<bool>,
}

impl StoreConfig {
    pub fn to_inner(&self) -> timslite::StoreConfig {
        let mut builder = timslite::StoreConfig::builder();

        if let Some(v) = self.flush_interval_secs {
            builder = builder.flush_interval(std::time::Duration::from_secs(v));
        }
        if let Some(v) = self.idle_timeout_secs {
            builder = builder.idle_timeout(std::time::Duration::from_secs(v));
        }
        if let Some(v) = self.data_segment_size {
            builder = builder.data_segment_size(v);
        }
        if let Some(v) = self.index_segment_size {
            builder = builder.index_segment_size(v);
        }
        if let Some(v) = self.initial_data_segment_size {
            builder = builder.initial_data_segment_size(v);
        }
        if let Some(v) = self.initial_index_segment_size {
            builder = builder.initial_index_segment_size(v);
        }
        if let Some(v) = self.compress_level {
            builder = builder.compress_level(v);
        }
        if let Some(v) = self.cache_max_memory {
            builder = builder.cache_max_memory(v as usize);
        }
        if let Some(v) = self.cache_idle_timeout_secs {
            builder = builder.cache_idle_timeout(std::time::Duration::from_secs(v));
        }
        if let Some(v) = self.retention_check_hour {
            builder = builder.retention_check_hour(v);
        }
        if let Some(v) = self.enable_background_thread {
            builder = builder.enable_background_thread(v);
        }
        if let Some(v) = self.enable_journal {
            builder = builder.enable_journal(v);
        }
        if let Some(v) = self.read_only {
            builder = builder.read_only(Some(v));
        }

        builder.build()
    }
}

#[derive(Debug, Clone, Default)]
pub struct DatasetConfig {
    pub data_segment_size: Option<u64>,
    pub index_segment_size: Option<u64>,
    pub initial_data_segment_size: Option<u64>,
    pub initial_index_segment_size: Option<u64>,
    pub compress_level: Option<u8>,
    pub compress_type: Option<u8>,
    pub index_continuous: Option<u8>,
    pub retention_window: Option<u64>,
    pub timestamp_units_per_seconds: Option<u64>,
    pub index_data_size: Option<u32>,
    pub enable_journal: Option<bool>,
    pub index_reserved_size: Option<u64>,
}

impl DatasetConfig {
    pub fn apply_to_builder(&self, mut builder: timslite::DataSetConfigBuilder) -> timslite::DataSetConfigBuilder {
        if let Some(v) = self.data_segment_size {
            builder = builder.data_segment_size(v);
        }
        if let Some(v) = self.index_segment_size {
            builder = builder.index_segment_size(v);
        }
        if let Some(v) = self.initial_data_segment_size {
            builder = builder.initial_data_segment_size(v);
        }
        if let Some(v) = self.initial_index_segment_size {
            builder = builder.initial_index_segment_size(v);
        }
        if let Some(v) = self.compress_level {
            builder = builder.compress_level(v);
        }
        if let Some(v) = self.compress_type {
            builder = builder.compress_type(v);
        }
        if let Some(v) = self.index_continuous {
            builder = builder.index_continuous(v);
        }
        if let Some(v) = self.retention_window {
            builder = builder.retention_window(v);
        }
        if let Some(v) = self.timestamp_units_per_seconds {
            builder = builder.timestamp_units_per_seconds(v);
        }
        if let Some(v) = self.index_data_size {
            builder = builder.index_data_size(v);
        }
        if let Some(v) = self.enable_journal {
            builder = builder.enable_journal(v);
        }
        if let Some(v) = self.index_reserved_size {
            builder = builder.index_reserved_size(v);
        }
        builder
    }
}

#[cfg(test)]
mod tests {
    use super::DatasetConfig;

    fn build(config: &DatasetConfig) -> timslite::DataSetConfig {
        config
            .apply_to_builder(timslite::DataSetConfigBuilder::default())
            .build()
            .expect("dataset config should be valid")
    }

    #[test]
    fn unset_index_reserved_size_inherits_sparse_default() {
        let config = DatasetConfig {
            index_continuous: Some(0),
            ..Default::default()
        };
        assert_eq!(build(&config).index_reserved_size(), 1024);
    }

    #[test]
    fn explicit_zero_index_reserved_size_disables_reservation() {
        let config = DatasetConfig {
            index_continuous: Some(0),
            index_reserved_size: Some(0),
            ..Default::default()
        };
        assert_eq!(build(&config).index_reserved_size(), 0);
    }

    #[test]
    fn explicit_nonzero_index_reserved_size_is_preserved() {
        let config = DatasetConfig {
            index_continuous: Some(0),
            index_reserved_size: Some(2048),
            ..Default::default()
        };
        assert_eq!(build(&config).index_reserved_size(), 2048);
    }

    #[test]
    fn continuous_index_rejects_nonzero_index_reserved_size() {
        let config = DatasetConfig {
            index_continuous: Some(1),
            index_reserved_size: Some(1024),
            ..Default::default()
        };
        let result = config
            .apply_to_builder(timslite::DataSetConfigBuilder::default())
            .build();
        assert!(matches!(result, Err(timslite::TmslError::InvalidData(_))));
    }

    #[test]
    fn continuous_index_allows_unset_or_zero_index_reserved_size() {
        let unset = DatasetConfig {
            index_continuous: Some(1),
            ..Default::default()
        };
        assert_eq!(build(&unset).index_reserved_size(), 0);

        let zero = DatasetConfig {
            index_continuous: Some(1),
            index_reserved_size: Some(0),
            ..Default::default()
        };
        assert_eq!(build(&zero).index_reserved_size(), 0);
    }
}

#[derive(Debug, Clone)]
pub struct CreateDatasetOptions {
    pub config: Option<DatasetConfig>,
}

impl Default for CreateDatasetOptions {
    fn default() -> Self {
        Self { config: None }
    }
}

#[derive(Debug, Clone)]
pub struct QueueConsumerOptions {
    pub config: Option<QueueConsumerConfig>,
}

impl Default for QueueConsumerOptions {
    fn default() -> Self {
        Self { config: None }
    }
}

#[derive(Debug, Clone, Default)]
pub struct QueueConsumerConfig {
    pub running_expired_seconds: Option<u64>,
    pub max_retry_count: Option<u16>,
}
