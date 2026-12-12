// Generated from the Go reflection oracle (newLimitsFieldRegistry over validation.Limits).
// Order matches Go: struct field declaration order, yaml tags with ",omitempty" stripped.
use crate::LimitsConfig;

pub(crate) struct LimitsField {
    pub yaml_tag: &'static str,
    pub rust_field: &'static str,
    pub go_type: &'static str,
    pub exportable: bool,
}

pub(crate) static LIMITS_FIELDS: &[LimitsField] = &[
    LimitsField {
        yaml_tag: "max_active_series_per_user",
        rust_field: "max_active_series_per_user",
        go_type: "int",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "active_series_limit_response_code",
        rust_field: "active_series_limit_response_code",
        go_type: "int",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "request_rate",
        rust_field: "request_rate",
        go_type: "float64",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "request_burst_size",
        rust_field: "request_burst_size",
        go_type: "int",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "ingestion_rate",
        rust_field: "ingestion_rate",
        go_type: "float64",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "ingestion_burst_size",
        rust_field: "ingestion_burst_size",
        go_type: "int",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "ingestion_burst_factor",
        rust_field: "ingestion_burst_factor",
        go_type: "float64",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "accept_ha_samples",
        rust_field: "accept_ha_samples",
        go_type: "bool",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "ha_tracker_per_sample_dedupe",
        rust_field: "ha_tracker_per_sample_dedupe",
        go_type: "bool",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "merge_duplicate_timeseries",
        rust_field: "merge_duplicate_timeseries",
        go_type: "bool",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "ha_cluster_label",
        rust_field: "ha_cluster_label",
        go_type: "string",
        exportable: false,
    },
    LimitsField {
        yaml_tag: "ha_replica_label",
        rust_field: "ha_replica_label",
        go_type: "string",
        exportable: false,
    },
    LimitsField {
        yaml_tag: "ha_max_clusters",
        rust_field: "ha_max_clusters",
        go_type: "int",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "ha_tracker_update_timeout",
        rust_field: "ha_tracker_update_timeout",
        go_type: "model.Duration",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "ha_tracker_update_timeout_jitter_max",
        rust_field: "ha_tracker_update_timeout_jitter_max",
        go_type: "model.Duration",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "ha_tracker_failover_timeout",
        rust_field: "ha_tracker_failover_timeout",
        go_type: "model.Duration",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "ha_tracker_sample_failover_timeout",
        rust_field: "ha_tracker_sample_failover_timeout",
        go_type: "model.Duration",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "drop_labels",
        rust_field: "drop_labels",
        go_type: "flagext.StringSlice",
        exportable: false,
    },
    LimitsField {
        yaml_tag: "max_label_name_length",
        rust_field: "max_label_name_length",
        go_type: "int",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "max_label_value_length",
        rust_field: "max_label_value_length",
        go_type: "int",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "label_value_length_over_limit_strategy",
        rust_field: "label_value_length_over_limit_strategy",
        go_type: "validation.LabelValueLengthOverLimitStrategy",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "blocked_label_names_for_label_value_bytes",
        rust_field: "blocked_label_names_for_label_value_bytes",
        go_type: "flagext.StringSliceCSV",
        exportable: false,
    },
    LimitsField {
        yaml_tag: "max_label_names_per_series",
        rust_field: "max_label_names_per_series",
        go_type: "int",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "max_label_names_per_info_series",
        rust_field: "max_label_names_per_info_series",
        go_type: "int",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "max_metadata_length",
        rust_field: "max_metadata_length",
        go_type: "int",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "max_native_histogram_buckets",
        rust_field: "max_native_histogram_buckets",
        go_type: "int",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "max_exemplars_per_series_per_request",
        rust_field: "max_exemplars_per_series_per_request",
        go_type: "int",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "reduce_native_histogram_over_max_buckets",
        rust_field: "reduce_native_histogram_over_max_buckets",
        go_type: "bool",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "creation_grace_period",
        rust_field: "creation_grace_period",
        go_type: "model.Duration",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "past_grace_period",
        rust_field: "past_grace_period",
        go_type: "model.Duration",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "enforce_out_of_order_window_on_distributor",
        rust_field: "enforce_out_of_order_window_on_distributor",
        go_type: "bool",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "enforce_metadata_metric_name",
        rust_field: "enforce_metadata_metric_name",
        go_type: "bool",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "ingestion_tenant_shard_size",
        rust_field: "ingestion_tenant_shard_size",
        go_type: "int",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "metric_relabel_configs",
        rust_field: "metric_relabel_configs",
        go_type: "[]*relabel.Config",
        exportable: false,
    },
    LimitsField {
        yaml_tag: "ingestion_artificial_delay",
        rust_field: "ingestion_artificial_delay",
        go_type: "model.Duration",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "max_global_series_per_user",
        rust_field: "max_global_series_per_user",
        go_type: "int",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "max_global_series_per_metric",
        rust_field: "max_global_series_per_metric",
        go_type: "int",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "label_value_bytes_metric_threshold",
        rust_field: "label_value_bytes_metric_threshold",
        go_type: "int",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "max_global_metadata_per_user",
        rust_field: "max_global_metadata_per_user",
        go_type: "int",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "max_global_metadata_per_metric",
        rust_field: "max_global_metadata_per_metric",
        go_type: "int",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "max_global_exemplars_per_user",
        rust_field: "max_global_exemplars_per_user",
        go_type: "int",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "ignore_ooo_exemplars",
        rust_field: "ignore_ooo_exemplars",
        go_type: "bool",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "early_head_compaction_owned_series_threshold",
        rust_field: "early_head_compaction_owned_series_threshold",
        go_type: "int",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "early_head_compaction_min_estimated_series_reduction_percentage",
        rust_field: "early_head_compaction_min_estimated_series_reduction_percentage",
        go_type: "int",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "native_histograms_ingestion_enabled",
        rust_field: "native_histograms_ingestion_enabled",
        go_type: "bool",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "float_chunk_encoding",
        rust_field: "float_chunk_encoding",
        go_type: "string",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "histogram_chunk_encoding",
        rust_field: "histogram_chunk_encoding",
        go_type: "string",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "active_series_custom_trackers",
        rust_field: "active_series_custom_trackers",
        go_type: "activeseriesmodel.CustomTrackersConfig",
        exportable: false,
    },
    LimitsField {
        yaml_tag: "active_series_additional_custom_trackers",
        rust_field: "active_series_additional_custom_trackers",
        go_type: "activeseriesmodel.CustomTrackersConfig",
        exportable: false,
    },
    LimitsField {
        yaml_tag: "max_active_series_additional_custom_trackers",
        rust_field: "max_active_series_additional_custom_trackers",
        go_type: "int",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "out_of_order_time_window",
        rust_field: "out_of_order_time_window",
        go_type: "model.Duration",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "out_of_order_blocks_external_label_enabled",
        rust_field: "out_of_order_blocks_external_label_enabled",
        go_type: "bool",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "separate_metrics_group_label",
        rust_field: "separate_metrics_group_label",
        go_type: "string",
        exportable: false,
    },
    LimitsField {
        yaml_tag: "max_fetched_chunks_per_query",
        rust_field: "max_fetched_chunks_per_query",
        go_type: "int",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "max_estimated_fetched_chunks_per_query_multiplier",
        rust_field: "max_estimated_fetched_chunks_per_query_multiplier",
        go_type: "float64",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "max_fetched_series_per_query",
        rust_field: "max_fetched_series_per_query",
        go_type: "int",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "max_fetched_chunk_bytes_per_query",
        rust_field: "max_fetched_chunk_bytes_per_query",
        go_type: "int",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "max_estimated_memory_consumption_per_query",
        rust_field: "max_estimated_memory_consumption_per_query",
        go_type: "uint64",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "max_blocks_per_store_request",
        rust_field: "max_blocks_per_store_request",
        go_type: "int",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "max_query_lookback",
        rust_field: "max_query_lookback",
        go_type: "model.Duration",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "max_partial_query_length",
        rust_field: "max_partial_query_length",
        go_type: "model.Duration",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "max_query_parallelism",
        rust_field: "max_query_parallelism",
        go_type: "int",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "max_labels_query_length",
        rust_field: "max_labels_query_length",
        go_type: "model.Duration",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "max_series_query_limit",
        rust_field: "max_series_query_limit",
        go_type: "int",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "max_label_names_limit",
        rust_field: "max_label_names_limit",
        go_type: "int",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "max_label_values_limit",
        rust_field: "max_label_values_limit",
        go_type: "int",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "max_cache_freshness",
        rust_field: "max_cache_freshness",
        go_type: "model.Duration",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "max_queriers_per_tenant",
        rust_field: "max_queriers_per_tenant",
        go_type: "int",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "query_sharding_total_shards",
        rust_field: "query_sharding_total_shards",
        go_type: "int",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "query_sharding_max_sharded_queries",
        rust_field: "query_sharding_max_sharded_queries",
        go_type: "int",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "query_sharding_max_regexp_size_bytes",
        rust_field: "query_sharding_max_regexp_size_bytes",
        go_type: "int",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "cardinality_sharding_max_sharded_queries",
        rust_field: "cardinality_sharding_max_sharded_queries",
        go_type: "int",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "query_ingesters_within",
        rust_field: "query_ingesters_within",
        go_type: "model.Duration",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "enable_delayed_name_removal",
        rust_field: "enable_delayed_name_removal",
        go_type: "bool",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "max_total_query_length",
        rust_field: "max_total_query_length",
        go_type: "model.Duration",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "results_cache_ttl",
        rust_field: "results_cache_ttl",
        go_type: "model.Duration",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "results_cache_ttl_for_out_of_order_time_window",
        rust_field: "results_cache_ttl_for_out_of_order_time_window",
        go_type: "model.Duration",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "results_cache_ttl_for_cardinality_query",
        rust_field: "results_cache_ttl_for_cardinality_query",
        go_type: "model.Duration",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "results_cache_ttl_for_labels_query",
        rust_field: "results_cache_ttl_for_labels_query",
        go_type: "model.Duration",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "results_cache_ttl_for_errors",
        rust_field: "results_cache_ttl_for_errors",
        go_type: "model.Duration",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "cache_unaligned_requests",
        rust_field: "cache_unaligned_requests",
        go_type: "bool",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "max_query_expression_size_bytes",
        rust_field: "max_query_expression_size_bytes",
        go_type: "int",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "blocked_queries",
        rust_field: "blocked_queries",
        go_type: "validation.BlockedQueriesConfig",
        exportable: false,
    },
    LimitsField {
        yaml_tag: "limited_queries",
        rust_field: "limited_queries",
        go_type: "validation.LimitedQueriesConfig",
        exportable: false,
    },
    LimitsField {
        yaml_tag: "blocked_requests",
        rust_field: "blocked_requests",
        go_type: "validation.BlockedRequestsConfig",
        exportable: false,
    },
    LimitsField {
        yaml_tag: "align_queries_with_step",
        rust_field: "align_queries_with_step",
        go_type: "bool",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "enabled_promql_experimental_functions",
        rust_field: "enabled_promql_experimental_functions",
        go_type: "flagext.StringSliceCSV",
        exportable: false,
    },
    LimitsField {
        yaml_tag: "enabled_promql_extended_range_selectors",
        rust_field: "enabled_promql_extended_range_selectors",
        go_type: "flagext.StringSliceCSV",
        exportable: false,
    },
    LimitsField {
        yaml_tag: "enabled_promql_binop_fill_modifiers",
        rust_field: "enabled_promql_binop_fill_modifiers",
        go_type: "flagext.StringSliceCSV",
        exportable: false,
    },
    LimitsField {
        yaml_tag: "prom2_range_compat",
        rust_field: "prom2_range_compat",
        go_type: "bool",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "subquery_spin_off_enabled",
        rust_field: "subquery_spin_off_enabled",
        go_type: "bool",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "labels_query_optimizer_enabled",
        rust_field: "labels_query_optimizer_enabled",
        go_type: "bool",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "cardinality_analysis_enabled",
        rust_field: "cardinality_analysis_enabled",
        go_type: "bool",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "label_names_and_values_results_max_size_bytes",
        rust_field: "label_names_and_values_results_max_size_bytes",
        go_type: "int",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "label_values_max_cardinality_label_names_per_request",
        rust_field: "label_values_max_cardinality_label_names_per_request",
        go_type: "int",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "cardinality_analysis_max_results",
        rust_field: "cardinality_analysis_max_results",
        go_type: "int",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "active_series_results_max_size_bytes",
        rust_field: "active_series_results_max_size_bytes",
        go_type: "int",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "cost_attribution_labels_structured",
        rust_field: "cost_attribution_labels_structured",
        go_type: "costattributionmodel.Labels",
        exportable: false,
    },
    LimitsField {
        yaml_tag: "cost_attribution_trackers",
        rust_field: "cost_attribution_trackers",
        go_type: "costattributionmodel.TrackerConfigs",
        exportable: false,
    },
    LimitsField {
        yaml_tag: "additional_cost_attribution_trackers",
        rust_field: "additional_cost_attribution_trackers",
        go_type: "costattributionmodel.TrackerConfigs",
        exportable: false,
    },
    LimitsField {
        yaml_tag: "cost_attribution_cooldown",
        rust_field: "cost_attribution_cooldown",
        go_type: "model.Duration",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "max_cost_attribution_cardinality",
        rust_field: "max_cost_attribution_cardinality",
        go_type: "int",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "ruler_evaluation_delay_duration",
        rust_field: "ruler_evaluation_delay_duration",
        go_type: "model.Duration",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "ruler_evaluation_consistency_max_delay",
        rust_field: "ruler_evaluation_consistency_max_delay",
        go_type: "model.Duration",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "ruler_tenant_shard_size",
        rust_field: "ruler_tenant_shard_size",
        go_type: "int",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "ruler_max_rules_per_rule_group",
        rust_field: "ruler_max_rules_per_rule_group",
        go_type: "int",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "ruler_max_rule_groups_per_tenant",
        rust_field: "ruler_max_rule_groups_per_tenant",
        go_type: "int",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "ruler_recording_rules_evaluation_enabled",
        rust_field: "ruler_recording_rules_evaluation_enabled",
        go_type: "bool",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "ruler_alerting_rules_evaluation_enabled",
        rust_field: "ruler_alerting_rules_evaluation_enabled",
        go_type: "bool",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "ruler_sync_rules_on_changes_enabled",
        rust_field: "ruler_sync_rules_on_changes_enabled",
        go_type: "bool",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "ruler_max_rules_per_rule_group_by_namespace",
        rust_field: "ruler_max_rules_per_rule_group_by_namespace",
        go_type: "flagext.LimitsMap[int]",
        exportable: false,
    },
    LimitsField {
        yaml_tag: "ruler_max_rule_groups_per_tenant_by_namespace",
        rust_field: "ruler_max_rule_groups_per_tenant_by_namespace",
        go_type: "flagext.LimitsMap[int]",
        exportable: false,
    },
    LimitsField {
        yaml_tag: "ruler_protected_namespaces",
        rust_field: "ruler_protected_namespaces",
        go_type: "flagext.StringSliceCSV",
        exportable: false,
    },
    LimitsField {
        yaml_tag: "ruler_max_independent_rule_evaluation_concurrency_per_tenant",
        rust_field: "ruler_max_independent_rule_evaluation_concurrency_per_tenant",
        go_type: "int64",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "ruler_alertmanager_client_config",
        rust_field: "ruler_alertmanager_client_config",
        go_type: "notifier.AlertmanagerClientConfig",
        exportable: false,
    },
    LimitsField {
        yaml_tag: "ruler_min_rule_evaluation_interval",
        rust_field: "ruler_min_rule_evaluation_interval",
        go_type: "model.Duration",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "ruler_max_rule_evaluation_results",
        rust_field: "ruler_max_rule_evaluation_results",
        go_type: "int",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "store_gateway_tenant_shard_size",
        rust_field: "store_gateway_tenant_shard_size",
        go_type: "int",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "store_gateway_tenant_shard_size_per_zone",
        rust_field: "store_gateway_tenant_shard_size_per_zone",
        go_type: "int",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "compactor_blocks_retention_period",
        rust_field: "compactor_blocks_retention_period",
        go_type: "model.Duration",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "compactor_split_and_merge_shards",
        rust_field: "compactor_split_and_merge_shards",
        go_type: "int",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "compactor_ooo_split_and_merge_shards",
        rust_field: "compactor_ooo_split_and_merge_shards",
        go_type: "int",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "compactor_split_groups",
        rust_field: "compactor_split_groups",
        go_type: "int",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "compactor_tenant_shard_size",
        rust_field: "compactor_tenant_shard_size",
        go_type: "int",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "compactor_partial_block_deletion_delay",
        rust_field: "compactor_partial_block_deletion_delay",
        go_type: "model.Duration",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "compactor_block_upload_enabled",
        rust_field: "compactor_block_upload_enabled",
        go_type: "bool",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "compactor_block_upload_validation_enabled",
        rust_field: "compactor_block_upload_validation_enabled",
        go_type: "bool",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "compactor_block_upload_verify_chunks",
        rust_field: "compactor_block_upload_verify_chunks",
        go_type: "bool",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "compactor_block_upload_max_block_size_bytes",
        rust_field: "compactor_block_upload_max_block_size_bytes",
        go_type: "int64",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "compactor_max_lookback",
        rust_field: "compactor_max_lookback",
        go_type: "model.Duration",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "compactor_max_per_block_upload_concurrency",
        rust_field: "compactor_max_per_block_upload_concurrency",
        go_type: "int",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "s3_sse_type",
        rust_field: "s3_sse_type",
        go_type: "string",
        exportable: false,
    },
    LimitsField {
        yaml_tag: "s3_sse_kms_key_id",
        rust_field: "s3_sse_kms_key_id",
        go_type: "string",
        exportable: false,
    },
    LimitsField {
        yaml_tag: "s3_sse_kms_encryption_context",
        rust_field: "s3_sse_kms_encryption_context",
        go_type: "string",
        exportable: false,
    },
    LimitsField {
        yaml_tag: "alertmanager_receivers_firewall_block_cidr_networks",
        rust_field: "alertmanager_receivers_firewall_block_cidr_networks",
        go_type: "flagext.CIDRSliceCSV",
        exportable: false,
    },
    LimitsField {
        yaml_tag: "alertmanager_receivers_firewall_block_private_addresses",
        rust_field: "alertmanager_receivers_firewall_block_private_addresses",
        go_type: "bool",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "alertmanager_notification_rate_limit",
        rust_field: "alertmanager_notification_rate_limit",
        go_type: "float64",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "alertmanager_notification_rate_limit_per_integration",
        rust_field: "alertmanager_notification_rate_limit_per_integration",
        go_type: "flagext.LimitsMap[float64]",
        exportable: false,
    },
    LimitsField {
        yaml_tag: "alertmanager_max_config_size_bytes",
        rust_field: "alertmanager_max_config_size_bytes",
        go_type: "int",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "alertmanager_max_silences_count",
        rust_field: "alertmanager_max_silences_count",
        go_type: "int",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "alertmanager_max_silence_size_bytes",
        rust_field: "alertmanager_max_silence_size_bytes",
        go_type: "int",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "alertmanager_max_templates_count",
        rust_field: "alertmanager_max_templates_count",
        go_type: "int",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "alertmanager_max_template_size_bytes",
        rust_field: "alertmanager_max_template_size_bytes",
        go_type: "int",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "alertmanager_max_dispatcher_aggregation_groups",
        rust_field: "alertmanager_max_dispatcher_aggregation_groups",
        go_type: "int",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "alertmanager_max_alerts_count",
        rust_field: "alertmanager_max_alerts_count",
        go_type: "int",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "alertmanager_max_alerts_size_bytes",
        rust_field: "alertmanager_max_alerts_size_bytes",
        go_type: "int",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "otel_metric_suffixes_enabled",
        rust_field: "otel_metric_suffixes_enabled",
        go_type: "*bool",
        exportable: false,
    },
    LimitsField {
        yaml_tag: "otel_created_timestamp_zero_ingestion_enabled",
        rust_field: "otel_created_timestamp_zero_ingestion_enabled",
        go_type: "bool",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "promote_otel_resource_attributes",
        rust_field: "promote_otel_resource_attributes",
        go_type: "flagext.StringSliceCSV",
        exportable: false,
    },
    LimitsField {
        yaml_tag: "otel_keep_identifying_resource_attributes",
        rust_field: "otel_keep_identifying_resource_attributes",
        go_type: "bool",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "otel_convert_histograms_to_nhcb",
        rust_field: "otel_convert_histograms_to_nhcb",
        go_type: "bool",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "otel_promote_scope_metadata",
        rust_field: "otel_promote_scope_metadata",
        go_type: "bool",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "otel_native_delta_ingestion",
        rust_field: "otel_native_delta_ingestion",
        go_type: "bool",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "otel_translation_strategy",
        rust_field: "otel_translation_strategy",
        go_type: "validation.OTelTranslationStrategyValue",
        exportable: false,
    },
    LimitsField {
        yaml_tag: "otel_label_name_underscore_sanitization",
        rust_field: "otel_label_name_underscore_sanitization",
        go_type: "bool",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "otel_label_name_preserve_multiple_underscores",
        rust_field: "otel_label_name_preserve_multiple_underscores",
        go_type: "bool",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "ingest_storage_read_consistency",
        rust_field: "ingest_storage_read_consistency",
        go_type: "string",
        exportable: false,
    },
    LimitsField {
        yaml_tag: "ingestion_partitions_tenant_shard_size",
        rust_field: "ingestion_partitions_tenant_shard_size",
        go_type: "int",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "ingestion_partitions_tenant_write_shard_size",
        rust_field: "ingestion_partitions_tenant_write_shard_size",
        go_type: "int",
        exportable: true,
    },
    LimitsField {
        yaml_tag: "name_validation_scheme",
        rust_field: "name_validation_scheme",
        go_type: "model.ValidationScheme",
        exportable: true,
    },
];

/// Go newLimitsFieldRegistry.
pub struct LimitsFieldRegistry {
    fields: &'static [LimitsField],
}

/// Go newLimitsFieldRegistry.
pub fn limits_field_registry() -> &'static LimitsFieldRegistry {
    static REGISTRY: LimitsFieldRegistry = LimitsFieldRegistry {
        fields: LIMITS_FIELDS,
    };
    &REGISTRY
}

impl LimitsFieldRegistry {
    /// Go LimitsFieldRegistry.GetAllowedMetricNames (struct field order).
    pub fn allowed_metric_names(&self) -> Vec<&'static str> {
        self.fields.iter().map(|f| f.yaml_tag).collect()
    }

    /// All registered fields, including unsupported-type fields.
    pub(crate) fn all_fields(&self) -> &'static [LimitsField] {
        self.fields
    }

    pub(crate) fn find(&self, yaml_tag: &str) -> Option<&'static LimitsField> {
        self.fields.iter().find(|f| f.yaml_tag == yaml_tag)
    }

    /// Go LimitsFieldRegistry.ValidateMetricName.
    pub fn validate_metric_name(&self, metric_name: &str) -> Result<(), String> {
        let Some(field) = self.find(metric_name) else {
            return Err(format!(
                "enabled-metrics: unknown metric name '{metric_name}' - must match a yaml tag in the Limits struct"
            ));
        };
        if field.exportable {
            return Ok(());
        }
        Err(format!(
            "enabled-metrics: metric '{metric_name}' has unsupported type {0} - cannot convert type {0} to float64",
            field.go_type
        ))
    }
}

/// Reads an exportable LimitsConfig field by its Rust field name and converts it to
/// f64 with the same semantics as the Go exporters convertToFloat64 reflection path.
pub(crate) fn reflected_value(rust_field: &str, limits: &LimitsConfig) -> Option<f64> {
    let value = match rust_field {
        "max_active_series_per_user" => limits.max_active_series_per_user as f64,
        "active_series_limit_response_code" => limits.active_series_limit_response_code as f64,
        "request_rate" => limits.request_rate,
        "request_burst_size" => limits.request_burst_size as f64,
        "ingestion_rate" => limits.ingestion_rate,
        "ingestion_burst_size" => limits.ingestion_burst_size as f64,
        "ingestion_burst_factor" => limits.ingestion_burst_factor,
        "accept_ha_samples" => {
            if limits.accept_ha_samples {
                1.0
            } else {
                0.0
            }
        }
        "ha_tracker_per_sample_dedupe" => {
            if limits.ha_tracker_per_sample_dedupe {
                1.0
            } else {
                0.0
            }
        }
        "merge_duplicate_timeseries" => {
            if limits.merge_duplicate_timeseries {
                1.0
            } else {
                0.0
            }
        }
        "ha_max_clusters" => limits.ha_max_clusters as f64,
        "ha_tracker_update_timeout" => {
            limits.ha_tracker_update_timeout.as_nanos() as f64 / 1_000_000_000.0
        }
        "ha_tracker_update_timeout_jitter_max" => {
            limits.ha_tracker_update_timeout_jitter_max.as_nanos() as f64 / 1_000_000_000.0
        }
        "ha_tracker_failover_timeout" => {
            limits.ha_tracker_failover_timeout.as_nanos() as f64 / 1_000_000_000.0
        }
        "ha_tracker_sample_failover_timeout" => {
            limits.ha_tracker_sample_failover_timeout.as_nanos() as f64 / 1_000_000_000.0
        }
        "max_label_name_length" => limits.max_label_name_length as f64,
        "max_label_value_length" => limits.max_label_value_length as f64,
        "label_value_length_over_limit_strategy" => {
            match limits.label_value_length_over_limit_strategy {
                crate::LabelValueLengthOverLimitStrategy::Error => 0.0,
                crate::LabelValueLengthOverLimitStrategy::Truncate => 1.0,
                crate::LabelValueLengthOverLimitStrategy::Drop => 2.0,
            }
        }
        "max_label_names_per_series" => limits.max_label_names_per_series as f64,
        "max_label_names_per_info_series" => limits.max_label_names_per_info_series as f64,
        "max_metadata_length" => limits.max_metadata_length as f64,
        "max_native_histogram_buckets" => limits.max_native_histogram_buckets as f64,
        "max_exemplars_per_series_per_request" => {
            limits.max_exemplars_per_series_per_request as f64
        }
        "reduce_native_histogram_over_max_buckets" => {
            if limits.reduce_native_histogram_over_max_buckets {
                1.0
            } else {
                0.0
            }
        }
        "creation_grace_period" => limits.creation_grace_period.as_nanos() as f64 / 1_000_000_000.0,
        "past_grace_period" => limits.past_grace_period.as_nanos() as f64 / 1_000_000_000.0,
        "enforce_out_of_order_window_on_distributor" => {
            if limits.enforce_out_of_order_window_on_distributor {
                1.0
            } else {
                0.0
            }
        }
        "enforce_metadata_metric_name" => {
            if limits.enforce_metadata_metric_name {
                1.0
            } else {
                0.0
            }
        }
        "ingestion_tenant_shard_size" => limits.ingestion_tenant_shard_size as f64,
        "ingestion_artificial_delay" => {
            limits.ingestion_artificial_delay.as_nanos() as f64 / 1_000_000_000.0
        }
        "max_global_series_per_user" => limits.max_global_series_per_user as f64,
        "max_global_series_per_metric" => limits.max_global_series_per_metric as f64,
        "label_value_bytes_metric_threshold" => limits.label_value_bytes_metric_threshold as f64,
        "max_global_metadata_per_user" => limits.max_global_metadata_per_user as f64,
        "max_global_metadata_per_metric" => limits.max_global_metadata_per_metric as f64,
        "max_global_exemplars_per_user" => limits.max_global_exemplars_per_user as f64,
        "ignore_ooo_exemplars" => {
            if limits.ignore_ooo_exemplars {
                1.0
            } else {
                0.0
            }
        }
        "early_head_compaction_owned_series_threshold" => {
            limits.early_head_compaction_owned_series_threshold as f64
        }
        "early_head_compaction_min_estimated_series_reduction_percentage" => {
            limits.early_head_compaction_min_estimated_series_reduction_percentage as f64
        }
        "native_histograms_ingestion_enabled" => {
            if limits.native_histograms_ingestion_enabled {
                1.0
            } else {
                0.0
            }
        }
        "max_active_series_additional_custom_trackers" => {
            limits.max_active_series_additional_custom_trackers as f64
        }
        "out_of_order_time_window" => {
            limits.out_of_order_time_window.as_nanos() as f64 / 1_000_000_000.0
        }
        "out_of_order_blocks_external_label_enabled" => {
            if limits.out_of_order_blocks_external_label_enabled {
                1.0
            } else {
                0.0
            }
        }
        "max_fetched_chunks_per_query" => limits.max_fetched_chunks_per_query as f64,
        "max_estimated_fetched_chunks_per_query_multiplier" => {
            limits.max_estimated_fetched_chunks_per_query_multiplier
        }
        "max_fetched_series_per_query" => limits.max_fetched_series_per_query as f64,
        "max_fetched_chunk_bytes_per_query" => limits.max_fetched_chunk_bytes_per_query as f64,
        "max_estimated_memory_consumption_per_query" => {
            limits.max_estimated_memory_consumption_per_query as f64
        }
        "max_blocks_per_store_request" => limits.max_blocks_per_store_request as f64,
        "max_query_lookback" => limits.max_query_lookback.as_nanos() as f64 / 1_000_000_000.0,
        "max_partial_query_length" => {
            limits.max_partial_query_length.as_nanos() as f64 / 1_000_000_000.0
        }
        "max_query_parallelism" => limits.max_query_parallelism as f64,
        "max_labels_query_length" => {
            limits.max_labels_query_length.as_nanos() as f64 / 1_000_000_000.0
        }
        "max_series_query_limit" => limits.max_series_query_limit as f64,
        "max_label_names_limit" => limits.max_label_names_limit as f64,
        "max_label_values_limit" => limits.max_label_values_limit as f64,
        "max_cache_freshness" => limits.max_cache_freshness.as_nanos() as f64 / 1_000_000_000.0,
        "max_queriers_per_tenant" => limits.max_queriers_per_tenant as f64,
        "query_sharding_total_shards" => limits.query_sharding_total_shards as f64,
        "query_sharding_max_sharded_queries" => limits.query_sharding_max_sharded_queries as f64,
        "query_sharding_max_regexp_size_bytes" => {
            limits.query_sharding_max_regexp_size_bytes as f64
        }
        "cardinality_sharding_max_sharded_queries" => {
            limits.cardinality_sharding_max_sharded_queries as f64
        }
        "query_ingesters_within" => {
            limits.query_ingesters_within.as_nanos() as f64 / 1_000_000_000.0
        }
        "enable_delayed_name_removal" => {
            if limits.enable_delayed_name_removal {
                1.0
            } else {
                0.0
            }
        }
        "max_total_query_length" => {
            limits.max_total_query_length.as_nanos() as f64 / 1_000_000_000.0
        }
        "results_cache_ttl" => limits.results_cache_ttl.as_nanos() as f64 / 1_000_000_000.0,
        "results_cache_ttl_for_out_of_order_time_window" => {
            limits
                .results_cache_ttl_for_out_of_order_time_window
                .as_nanos() as f64
                / 1_000_000_000.0
        }
        "results_cache_ttl_for_cardinality_query" => {
            limits.results_cache_ttl_for_cardinality_query.as_nanos() as f64 / 1_000_000_000.0
        }
        "results_cache_ttl_for_labels_query" => {
            limits.results_cache_ttl_for_labels_query.as_nanos() as f64 / 1_000_000_000.0
        }
        "results_cache_ttl_for_errors" => {
            limits.results_cache_ttl_for_errors.as_nanos() as f64 / 1_000_000_000.0
        }
        "cache_unaligned_requests" => {
            if limits.cache_unaligned_requests {
                1.0
            } else {
                0.0
            }
        }
        "max_query_expression_size_bytes" => limits.max_query_expression_size_bytes as f64,
        "align_queries_with_step" => {
            if limits.align_queries_with_step {
                1.0
            } else {
                0.0
            }
        }
        "prom2_range_compat" => {
            if limits.prom2_range_compat {
                1.0
            } else {
                0.0
            }
        }
        "subquery_spin_off_enabled" => {
            if limits.subquery_spin_off_enabled {
                1.0
            } else {
                0.0
            }
        }
        "labels_query_optimizer_enabled" => {
            if limits.labels_query_optimizer_enabled {
                1.0
            } else {
                0.0
            }
        }
        "cardinality_analysis_enabled" => {
            if limits.cardinality_analysis_enabled {
                1.0
            } else {
                0.0
            }
        }
        "label_names_and_values_results_max_size_bytes" => {
            limits.label_names_and_values_results_max_size_bytes as f64
        }
        "label_values_max_cardinality_label_names_per_request" => {
            limits.label_values_max_cardinality_label_names_per_request as f64
        }
        "cardinality_analysis_max_results" => limits.cardinality_analysis_max_results as f64,
        "active_series_results_max_size_bytes" => {
            limits.active_series_results_max_size_bytes as f64
        }
        "cost_attribution_cooldown" => {
            limits.cost_attribution_cooldown.as_nanos() as f64 / 1_000_000_000.0
        }
        "max_cost_attribution_cardinality" => limits.max_cost_attribution_cardinality as f64,
        "ruler_evaluation_delay_duration" => {
            limits.ruler_evaluation_delay_duration.as_nanos() as f64 / 1_000_000_000.0
        }
        "ruler_evaluation_consistency_max_delay" => {
            limits.ruler_evaluation_consistency_max_delay.as_nanos() as f64 / 1_000_000_000.0
        }
        "ruler_tenant_shard_size" => limits.ruler_tenant_shard_size as f64,
        "ruler_max_rules_per_rule_group" => limits.ruler_max_rules_per_rule_group as f64,
        "ruler_max_rule_groups_per_tenant" => limits.ruler_max_rule_groups_per_tenant as f64,
        "ruler_recording_rules_evaluation_enabled" => {
            if limits.ruler_recording_rules_evaluation_enabled {
                1.0
            } else {
                0.0
            }
        }
        "ruler_alerting_rules_evaluation_enabled" => {
            if limits.ruler_alerting_rules_evaluation_enabled {
                1.0
            } else {
                0.0
            }
        }
        "ruler_sync_rules_on_changes_enabled" => {
            if limits.ruler_sync_rules_on_changes_enabled {
                1.0
            } else {
                0.0
            }
        }
        "ruler_max_independent_rule_evaluation_concurrency_per_tenant" => {
            limits.ruler_max_independent_rule_evaluation_concurrency_per_tenant as f64
        }
        "ruler_min_rule_evaluation_interval" => {
            limits.ruler_min_rule_evaluation_interval.as_nanos() as f64 / 1_000_000_000.0
        }
        "ruler_max_rule_evaluation_results" => limits.ruler_max_rule_evaluation_results as f64,
        "store_gateway_tenant_shard_size" => limits.store_gateway_tenant_shard_size as f64,
        "store_gateway_tenant_shard_size_per_zone" => {
            limits.store_gateway_tenant_shard_size_per_zone as f64
        }
        "compactor_blocks_retention_period" => {
            limits.compactor_blocks_retention_period.as_nanos() as f64 / 1_000_000_000.0
        }
        "compactor_split_and_merge_shards" => limits.compactor_split_and_merge_shards as f64,
        "compactor_ooo_split_and_merge_shards" => {
            limits.compactor_ooo_split_and_merge_shards as f64
        }
        "compactor_split_groups" => limits.compactor_split_groups as f64,
        "compactor_tenant_shard_size" => limits.compactor_tenant_shard_size as f64,
        "compactor_partial_block_deletion_delay" => {
            limits.compactor_partial_block_deletion_delay.as_nanos() as f64 / 1_000_000_000.0
        }
        "compactor_block_upload_enabled" => {
            if limits.compactor_block_upload_enabled {
                1.0
            } else {
                0.0
            }
        }
        "compactor_block_upload_validation_enabled" => {
            if limits.compactor_block_upload_validation_enabled {
                1.0
            } else {
                0.0
            }
        }
        "compactor_block_upload_verify_chunks" => {
            if limits.compactor_block_upload_verify_chunks {
                1.0
            } else {
                0.0
            }
        }
        "compactor_block_upload_max_block_size_bytes" => {
            limits.compactor_block_upload_max_block_size_bytes as f64
        }
        "compactor_max_lookback" => {
            limits.compactor_max_lookback.as_nanos() as f64 / 1_000_000_000.0
        }
        "compactor_max_per_block_upload_concurrency" => {
            limits.compactor_max_per_block_upload_concurrency as f64
        }
        "alertmanager_receivers_firewall_block_private_addresses" => {
            if limits.alertmanager_receivers_firewall_block_private_addresses {
                1.0
            } else {
                0.0
            }
        }
        "alertmanager_notification_rate_limit" => limits.alertmanager_notification_rate_limit,
        "alertmanager_max_config_size_bytes" => limits.alertmanager_max_config_size_bytes as f64,
        "alertmanager_max_silences_count" => limits.alertmanager_max_silences_count as f64,
        "alertmanager_max_silence_size_bytes" => limits.alertmanager_max_silence_size_bytes as f64,
        "alertmanager_max_templates_count" => limits.alertmanager_max_templates_count as f64,
        "alertmanager_max_template_size_bytes" => {
            limits.alertmanager_max_template_size_bytes as f64
        }
        "alertmanager_max_dispatcher_aggregation_groups" => {
            limits.alertmanager_max_dispatcher_aggregation_groups as f64
        }
        "alertmanager_max_alerts_count" => limits.alertmanager_max_alerts_count as f64,
        "alertmanager_max_alerts_size_bytes" => limits.alertmanager_max_alerts_size_bytes as f64,
        "otel_created_timestamp_zero_ingestion_enabled" => {
            if limits.otel_created_timestamp_zero_ingestion_enabled {
                1.0
            } else {
                0.0
            }
        }
        "otel_keep_identifying_resource_attributes" => {
            if limits.otel_keep_identifying_resource_attributes {
                1.0
            } else {
                0.0
            }
        }
        "otel_convert_histograms_to_nhcb" => {
            if limits.otel_convert_histograms_to_nhcb {
                1.0
            } else {
                0.0
            }
        }
        "otel_promote_scope_metadata" => {
            if limits.otel_promote_scope_metadata {
                1.0
            } else {
                0.0
            }
        }
        "otel_native_delta_ingestion" => {
            if limits.otel_native_delta_ingestion {
                1.0
            } else {
                0.0
            }
        }
        "otel_label_name_underscore_sanitization" => {
            if limits.otel_label_name_underscore_sanitization {
                1.0
            } else {
                0.0
            }
        }
        "otel_label_name_preserve_multiple_underscores" => {
            if limits.otel_label_name_preserve_multiple_underscores {
                1.0
            } else {
                0.0
            }
        }
        "ingestion_partitions_tenant_shard_size" => {
            limits.ingestion_partitions_tenant_shard_size as f64
        }
        "ingestion_partitions_tenant_write_shard_size" => {
            limits.ingestion_partitions_tenant_write_shard_size as f64
        }
        "name_validation_scheme" => match limits.name_validation_scheme {
            crate::NameValidationScheme::Unset => 0.0,
            crate::NameValidationScheme::Legacy => 1.0,
            crate::NameValidationScheme::Utf8 => 2.0,
        },
        _ => return None,
    };
    Some(value)
}
