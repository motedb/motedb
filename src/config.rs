//! Database configuration and durability levels
//!
//! Provides flexible configuration options for balancing performance and safety.

use serde::{Deserialize, Serialize};

/// 持久性级别（Durability Level）
///
/// 在数据安全性和写入性能之间做权衡：
/// - Synchronous: 最安全，每次写入立即 fsync
/// - GroupCommit: 平衡性能和安全，多个请求共享 fsync
/// - Periodic: 高性能，定期批量 fsync
/// - NoSync: 最快但不安全，仅用于测试
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum DurabilityLevel {
    /// 同步模式：每次写入立即 fsync（最安全，最慢）
    ///
    /// 性能：~50 ops/s
    /// 延迟：~20ms
    /// 安全性：100% 安全，崩溃后零数据丢失
    /// 适用场景：金融交易、支付系统、关键业务数据
    ///
    /// 实测（release, Apple M4, 单线程逐条 INSERT）: 约 260 条/秒 —— 每条语句一次 fsync
    ///
    /// 等价于：
    /// - MySQL: innodb_flush_log_at_trx_commit = 1
    /// - PostgreSQL: synchronous_commit = on
    Synchronous,

    /// Group Commit：多个并发事务共享一次 fsync（推荐）
    ///
    /// 单线程下与 `Synchronous` 相同（实测约 256 条/秒，同上）; 并发写入共享一次 fsync
    /// 安全性：100% 安全
    /// 适用场景：**大多数生产环境**
    ///
    /// 工作原理：
    /// - 多个线程同时提交时，第一个线程负责批量刷盘
    /// - 其他线程等待刷盘完成
    /// - 所有线程共享一次 fsync 的成本
    ///
    /// 配置参数：
    /// - max_batch_size: 单次刷盘的最大记录数
    /// - max_wait_us: 最大等待时间（微秒）
    GroupCommit {
        /// 单次批量刷盘的最大记录数（默认：1000）
        max_batch_size: usize,

        /// 最大等待时间（微秒），超时后强制刷盘（默认：1000 = 1ms）
        max_wait_us: u64,
    },

    /// 定期刷盘：后台线程定期 fsync（高性能，有数据丢失风险）
    ///
    /// 实测（release, Apple M4, 单线程逐条 INSERT）: 约 230,000 条/秒（50 ms 与 100 ms 间隔相同）
    /// 安全性：崩溃时可能丢失最近 N 毫秒的数据
    /// 适用场景：日志收集、监控数据、可容忍少量丢失的场景
    ///
    /// 等价于：
    /// - MySQL: innodb_flush_log_at_trx_commit = 2
    /// - PostgreSQL: synchronous_commit = off
    ///
    /// 配置参数：
    /// - interval_ms: 刷盘间隔（毫秒）
    Periodic {
        /// 刷盘间隔（毫秒），默认 100ms
        ///
        /// 注意：崩溃时最多丢失该时间段内的数据
        /// - 100ms: 高性能，可接受少量丢失
        /// - 1000ms: 最高性能，但可能丢失1秒数据
        interval_ms: u64,
    },

    /// 不刷盘：只写入 OS 缓冲区（仅用于测试和基准测试）
    ///
    /// 实测（release, Apple M4, 单线程逐条 INSERT）: 约 330,000 条/秒
    /// 安全性：⚠️ 非常不安全，崩溃时会丢失所有未刷盘数据
    /// 适用场景：**仅用于性能测试、开发调试**
    ///
    /// ⚠️ 警告：生产环境禁止使用此模式！
    NoSync,
}

impl Default for DurabilityLevel {
    fn default() -> Self {
        // 默认使用 Group Commit（平衡性能和安全性）
        DurabilityLevel::GroupCommit {
            max_batch_size: 1000,
            max_wait_us: 1000, // 1ms
        }
    }
}

impl DurabilityLevel {
    /// 创建同步模式配置
    pub fn synchronous() -> Self {
        Self::Synchronous
    }

    /// 创建 Group Commit 配置（推荐）
    pub fn group_commit() -> Self {
        Self::GroupCommit {
            max_batch_size: 1000,
            max_wait_us: 1000,
        }
    }

    /// 创建定期刷盘配置
    pub fn periodic(interval_ms: u64) -> Self {
        Self::Periodic { interval_ms }
    }

    /// 创建不刷盘配置（仅测试用）
    pub fn no_sync() -> Self {
        Self::NoSync
    }

    /// 判断是否需要立即刷盘
    pub fn requires_immediate_sync(&self) -> bool {
        matches!(self, Self::Synchronous)
    }

    /// 判断是否完全不刷盘
    pub fn is_no_sync(&self) -> bool {
        matches!(self, Self::NoSync)
    }

    /// 获取人类可读的描述
    pub fn description(&self) -> &'static str {
        match self {
            Self::Synchronous => "同步模式（最安全）",
            Self::GroupCommit { .. } => "Group Commit（推荐）",
            Self::Periodic { .. } => "定期刷盘（高性能）",
            Self::NoSync => "不刷盘（仅测试）",
        }
    }

    /// 预期吞吐的量级（行/秒）。实测: release 构建、Apple M4、一条语句一行、逐行
    /// `INSERT` 进同一张表; 括号里是 8 个线程同时写。
    ///
    /// 同步的两档由每次提交的 fsync 决定, 换一块盘就是一个数; `GroupCommit` 在这台
    /// 机器上几乎不合并并发提交（8 个线程 304 行/秒, `Synchronous` 257）。另两档不等盘,
    /// 数字只是量级 —— 多行 `INSERT` 快两三个数量级（见 docs/04）。
    pub fn expected_throughput(&self) -> &'static str {
        match self {
            Self::Synchronous => "~260 rows/s (8 threads: ~260)",
            Self::GroupCommit { .. } => "~270 rows/s (8 threads: ~300)",
            Self::Periodic { .. } => "~280K rows/s (8 threads: ~170K)",
            Self::NoSync => "~520K rows/s (8 threads: ~280K)",
        }
    }

    /// 获取数据安全等级
    pub fn safety_level(&self) -> &'static str {
        match self {
            Self::Synchronous | Self::GroupCommit { .. } => "100% 安全",
            Self::Periodic { interval_ms } => {
                if *interval_ms <= 100 {
                    "丢失 <100ms 数据"
                } else {
                    "丢失数据风险较高"
                }
            }
            Self::NoSync => "⚠️ 不安全",
        }
    }
}

/// WAL 配置
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WALConfig {
    /// 持久性级别
    pub durability_level: DurabilityLevel,

    /// 接受、不读: WAL 固定在数据库目录下的 `wal/` —— 数据库目录自己就是完整的一份,
    /// 拷走目录就带走了还没 checkpoint 的提交。设成别的值, 打开数据库时打一条警告
    /// 日志, 数据照旧写在 `wal/`。留着这个字段是为了旧版本写的配置还能加载
    pub wal_dir: String,

    /// WAL 到了这个大小（字节）就触发 checkpoint。它和 `DBConfig::auto_checkpoint` 的
    /// `max_wal_size_bytes` 是同一个开关的两个说法, 取小者生效; 为 0 或者
    /// `auto_checkpoint` 为 `None` 时这个值不起作用
    pub max_wal_size: u64,

    /// 接受、不读: WAL 帧不压缩。设成 `true` 时打开数据库会打一条警告日志
    pub enable_compression: bool,
}

impl Default for WALConfig {
    fn default() -> Self {
        Self {
            durability_level: DurabilityLevel::default(),
            wal_dir: "wal".to_string(),
            max_wal_size: 64 * 1024 * 1024, // 64MB
            enable_compression: false,
        }
    }
}

impl WALConfig {
    /// 创建用于金融场景的配置（最安全）
    pub fn for_financial() -> Self {
        Self {
            durability_level: DurabilityLevel::Synchronous,
            ..Default::default()
        }
    }

    /// 创建通用场景配置（推荐）
    pub fn for_general() -> Self {
        Self {
            durability_level: DurabilityLevel::group_commit(),
            ..Default::default()
        }
    }

    /// 创建高性能场景配置（日志/监控）
    pub fn for_logging() -> Self {
        Self {
            durability_level: DurabilityLevel::periodic(100),
            ..Default::default()
        }
    }

    /// 创建测试用配置（最快）
    pub fn for_testing() -> Self {
        Self {
            durability_level: DurabilityLevel::NoSync,
            ..Default::default()
        }
    }
}

/// 索引更新策略（Index Update Strategy）
///
/// 🚀 Phase 3+: 支持增量索引更新（Hybrid Mode）
///
/// 在写入性能和查询实时性之间做权衡：
/// - BatchOnly: 只在 checkpoint 时批量构建（默认，最高性能）
/// - Hybrid: 重要索引实时更新 + 其他索引批量构建
/// - Realtime: 所有索引实时更新（最低性能，最好的查询实时性）
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub enum IndexUpdateStrategy {
    /// 批量构建模式（默认）：所有索引只在 checkpoint 时批量构建
    ///
    /// 性能：最高（写入吞吐 +1,412%）
    /// 查询实时性：延迟（直到下次 checkpoint）
    /// 适用场景：批量导入、ETL、日志收集、离线分析
    ///
    /// 说明：
    /// - PRIMARY KEY 索引仍然实时更新（保证查询性能）
    /// - 其他所有索引（vector, spatial, text, secondary columns）延迟构建
    /// - 写入时只写 MemTable，索引构建在 checkpoint 时自动触发
    #[default]
    BatchOnly,

    /// 混合模式（推荐）：重要索引实时更新 + 其他索引批量构建
    ///
    /// 性能：高（写入吞吐 +300~500%）
    /// 查询实时性：好（重要索引立即可用）
    /// 适用场景：**大多数生产环境**
    ///
    /// 实时更新的索引：
    /// - PRIMARY KEY（必须）
    /// - UNIQUE 索引
    /// - 高频查询的二级索引
    ///
    /// 批量构建的索引：
    /// - 向量索引（DiskANN）
    /// - 空间索引（i-Octree）
    /// - 全文索引（FTS）
    /// - 低频查询的索引
    ///
    /// 配置参数：
    /// - realtime_index_types: 哪些索引类型实时更新
    Hybrid {
        /// 实时更新的索引类型（其他类型批量构建）
        realtime_index_types: Vec<RealtimeIndexType>,
    },

    /// 实时模式：所有索引实时更新
    ///
    /// 性能：低（与 Phase 3 之前相同）
    /// 查询实时性：最好（所有索引立即可用）
    /// 适用场景：交易系统、实时分析、在线服务
    ///
    /// 说明：
    /// - 所有索引在插入时立即更新
    /// - 写入吞吐较低，但查询无延迟
    /// - 内存占用较高
    Realtime,
}

/// 实时更新的索引类型
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum RealtimeIndexType {
    /// PRIMARY KEY 索引（必须实时更新）
    PrimaryKey,
    /// UNIQUE 索引
    Unique,
    /// 二级索引（WHERE 过滤）
    SecondaryColumn,
    /// 向量索引
    Vector,
    /// 空间索引
    Spatial,
    /// 全文索引
    FullText,
}

impl IndexUpdateStrategy {
    /// 创建批量构建模式
    pub fn batch_only() -> Self {
        Self::BatchOnly
    }

    /// 创建混合模式（推荐）
    pub fn hybrid_default() -> Self {
        Self::Hybrid {
            realtime_index_types: vec![
                RealtimeIndexType::PrimaryKey,
                RealtimeIndexType::Unique,
                RealtimeIndexType::SecondaryColumn,
            ],
        }
    }

    /// 创建自定义混合模式
    pub fn hybrid_custom(realtime_index_types: Vec<RealtimeIndexType>) -> Self {
        Self::Hybrid {
            realtime_index_types,
        }
    }

    /// 创建实时模式
    pub fn realtime() -> Self {
        Self::Realtime
    }

    /// 判断是否需要实时更新指定索引类型
    pub fn should_update_realtime(&self, index_type: RealtimeIndexType) -> bool {
        match self {
            Self::BatchOnly => {
                // 只有 PRIMARY KEY 实时更新
                index_type == RealtimeIndexType::PrimaryKey
            }
            Self::Hybrid {
                realtime_index_types,
            } => realtime_index_types.contains(&index_type),
            Self::Realtime => true, // 所有索引实时更新
        }
    }

    /// 获取人类可读的描述
    pub fn description(&self) -> &'static str {
        match self {
            Self::BatchOnly => "批量构建（最高性能）",
            Self::Hybrid { .. } => "混合模式（推荐）",
            Self::Realtime => "实时模式（最低延迟）",
        }
    }
}

/// 数据库配置
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DBConfig {
    /// 🔑 容器模式: 只读打开。配合 Database::open_readonly / open() 命中
    /// MOTESNAP 容器 — 写语句被拒, 锁/WAL 追加/后台写线程/关闭盖章全部
    /// 跳过(容器在导出时已 checkpoint, 数据按构造即一致)。
    #[serde(default)]
    pub read_only: bool,

    /// 🔒 B1 共享只读（0.18, `Database::open_shared_readonly`）: 以 flock SH
    /// 打开**活动目录**（N 进程并发读）。与容器模式的 read_only 差异:
    /// - 打开前严格校验"干净关闭"（meta clean_close 旗标 + WAL 空），
    ///   不满足 → 明确报错（先以写模式 open+close 一次或 checkpoint）;
    /// - ColSegmentStore 恢复走 strictly-no-mutation 变体（孤儿段/
    ///   混段/残留文件一律报错而非修复）;
    /// - WAL 分区缺失时不落文件、目录不 mkdir。
    /// 用户不应直接设置本字段 —— 由 `open_shared_readonly` 注入
    /// （pub 仅为不破坏外部 `..Default::default()` 结构体字面量构造）。
    #[serde(default, skip_serializing)]
    pub strict_clean_open: bool,

    /// WAL 配置
    pub wal_config: WALConfig,

    /// 分区数量
    pub num_partitions: u8,

    /// LSM 树配置
    pub lsm_config: LSMConfig,

    /// 🚀 P1: Row cache size (number of rows). `None` = 10,000;
    /// the default configuration sets 2,000.
    ///
    /// Memory usage: ~1KB/row × cache_size
    /// - 2000 rows ≈ 2MB (default)
    /// - 50000 rows ≈ 50MB (high traffic)
    /// - 1000 rows ≈ 1MB (memory-constrained)
    pub row_cache_size: Option<usize>,

    /// PK lookup cache capacity (number of entries per table)
    ///
    /// This bounds the in-memory PK→RowId mapping. When exceeded, least-recently-used
    /// entries are evicted and queries fall back to the disk-based column index.
    ///
    /// Memory usage: ~80 bytes/entry × capacity
    /// - 5000 (default) ≈ 400KB per table
    /// - 50000 ≈ 4MB per table (large tables, many point lookups)
    /// - 10000 ≈ 800KB per table
    pub pk_lookup_capacity: usize,

    /// Column index in-memory write buffer size (bytes)
    ///
    /// Larger buffers reduce B+Tree drain frequency during bulk inserts.
    /// Memory usage: per-index allocation (one per indexed column).
    /// - 4194304 (4MB, default)
    /// - 1048576 (1MB): memory-constrained environments
    pub column_index_buffer_size: usize,

    /// Maximum rows a single SELECT may return. Prevents OOM on large tables.
    /// Default: Some(100_000). None = no limit.
    pub max_result_rows: Option<usize>,

    /// 🚀 Compact storage mode: zstd-compress segment data (Fixed/Text columns).
    ///
    /// - false (default): Fixed/Text columns stored raw for O(1) point queries.
    /// - true: Segment data zstd-compressed (~40-50% smaller disk footprint).
    ///   Reads decode full column to col_cache on first access (slight cold-read
    ///   latency, subsequent accesses zero-cost from cache).
    ///
    /// Recommended for disk-sensitive embedded devices (for_edge defaults true).
    pub compact_storage: bool,

    /// 🚀 Phase 3+: Index update strategy
    ///
    /// Controls when indexes are updated:
    /// - BatchOnly: All indexes built during checkpoint (highest performance)
    /// - Hybrid: Important indexes realtime + others batch (recommended)
    /// - Realtime: All indexes updated immediately (lowest latency)
    pub index_update_strategy: IndexUpdateStrategy,

    /// 🚀 Query timeout (seconds)
    ///
    /// 接受、不读: 没有查询会因为这个值被中止。默认 `None`; 设了的话打开数据库时打一条
    /// 警告日志。留着是为了旧版本写的配置还能加载
    pub query_timeout_secs: Option<u64>,

    /// 🚀 Auto-checkpoint configuration
    ///
    /// Automatically triggers checkpoint to clean up WAL files when:
    /// - WAL size exceeds threshold, OR
    /// - Time interval reached
    ///
    /// None = Disabled (user must manually call checkpoint())
    /// Some(...) = Enabled with automatic cleanup
    pub auto_checkpoint: Option<AutoCheckpointConfig>,

    /// Columnar store configuration (for TimeSeries tables)
    pub columnar_config: crate::storage::columnar::config::ColumnarConfig,

    /// Per-table in-memory budget (MB) for columnar cache residency. Bounds
    /// two structures that otherwise grow linearly with data size:
    /// 1. decoded col_caches (scan reuse) — cleared when over budget;
    /// 2. the eager single-segment file_data preload (pointer-read point
    ///    queries) — skipped when the segment file exceeds the budget.
    /// Larger = faster point/indexed reads on big tables, more RSS; smaller =
    /// hard memory ceiling, oversized tables fall back to seek+read (3-5x
    /// slower point reads depending on OS page cache). None = 64MB.
    ///
    /// - for_general: 64MB (default)
    /// - for_edge: 16MB
    /// - for_robotics: 8MB
    pub col_cache_budget_mb: Option<usize>,

    /// Per-table budget (MB) for decoded VECTOR columns ONLY. Kept separate
    /// from `col_cache_budget_mb` because the vector top-k hot path re-scans
    /// the whole column per query: a cached decode answers in ~6ms where
    /// streaming costs ~13× more. None = 64MB.
    ///
    /// - for_general: 64MB (default)
    /// - for_edge: 32MB (vectors are secondary on IoT/sensor nodes)
    /// - for_robotics: 32MB ("occasional image embeddings")
    /// - for_embodied: 64MB (vector KNN is a primary workload; ~43K×384
    ///   rows stay cached, larger tables stream from the OS page cache)
    pub vector_cache_budget_mb: Option<usize>,
}

/// Auto-checkpoint trigger configuration
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct AutoCheckpointConfig {
    /// Maximum WAL size before auto-checkpoint (bytes)
    /// Default: 16MB (prevents unlimited WAL growth)
    pub max_wal_size_bytes: u64,

    /// Minimum time interval between checkpoints (seconds)
    /// Default: 60 seconds (prevents too-frequent checkpoints)
    pub min_interval_secs: u64,

    /// 🔑 WAL-less 段阵触发: 所有 ColSegmentStore 表的段总数达到此值时
    /// auto-checkpoint (合并段阵)。WAL 大小触发对 insert_arrays / fast
    /// path 加载盲 (WAL 恒 0) — 段计数直接度量被泄漏的资源, 与写粒度无关。
    /// Default: 32
    pub max_segment_count: usize,
}

impl Default for AutoCheckpointConfig {
    fn default() -> Self {
        Self {
            max_wal_size_bytes: 16 * 1024 * 1024, // 16MB
            min_interval_secs: 60,                // 1 minute
            max_segment_count: 32,
        }
    }
}

impl AutoCheckpointConfig {
    /// Embedded/IoT optimized: minimal resource usage
    ///
    /// Use case: Embedded devices, IoT, mobile apps
    /// - Very small WAL size (2MB)
    /// - Infrequent checks (120s = 2 minutes)
    pub fn embedded() -> Self {
        Self {
            max_wal_size_bytes: 2 * 1024 * 1024, // 2MB (tight limit)
            min_interval_secs: 120,              // 2 minutes (fewer wakeups)
            max_segment_count: 16,
        }
    }
}

impl Default for DBConfig {
    fn default() -> Self {
        Self {
            read_only: false,
            strict_clean_open: false,
            wal_config: WALConfig::default(),
            num_partitions: 4,
            lsm_config: LSMConfig::default(),
            row_cache_size: Some(2000), // Limit cache (was unlimited 10000)
            pk_lookup_capacity: 5_000,  // was 10_000 — halve for memory
            column_index_buffer_size: 4 * 1024 * 1024, // was 8MB — halve for memory
            max_result_rows: Some(100_000), // 🚀 P0-2: OOM 防护，默认 100K 行上限
            compact_storage: false,     // 高性能模式：Fixed/Text 裸存
            index_update_strategy: IndexUpdateStrategy::default(), // BatchOnly
            query_timeout_secs: None,   // 接受、不读 —— 默认不设, 免得看起来像有 30 秒的超时
            auto_checkpoint: Some(AutoCheckpointConfig::default()), // ✅ 默认启用自动 checkpoint
            columnar_config: crate::storage::columnar::config::ColumnarConfig::default(),
            col_cache_budget_mb: None, // 64MB default (store: DEFAULT_COL_CACHE_BUDGET_BYTES)
            vector_cache_budget_mb: None, // 64MB default (DEFAULT_VECTOR_COL_CACHE_BUDGET_BYTES)
        }
    }
}

impl DBConfig {
    /// 创建用于金融场景的配置
    pub fn for_financial() -> Self {
        Self {
            wal_config: WALConfig::for_financial(),
            ..Default::default()
        }
    }

    /// 创建通用场景配置
    pub fn for_general() -> Self {
        Self {
            wal_config: WALConfig::for_general(),
            ..Default::default()
        }
    }

    /// 创建测试用配置
    pub fn for_testing() -> Self {
        Self {
            wal_config: WALConfig::for_testing(),
            ..Default::default()
        }
    }

    /// Edge/IoT optimized configuration for resource-constrained devices
    ///
    /// Use case: Embedded devices, IoT sensors, AR glasses, robots
    /// - WAL: Periodic (50ms) - tolerates a small data loss window
    /// - LSM: 1MB memtable
    /// - num_partitions: 1
    /// - row_cache_size: 200
    /// - auto_checkpoint: 2MB of WAL / 30s / 16 segments
    /// - max_result_rows: 50,000; compact_storage: on
    /// - col cache budgets: 16MB per table, 32MB for vector columns
    /// - index_update_strategy: BatchOnly
    pub fn for_edge() -> Self {
        Self {
            wal_config: WALConfig {
                durability_level: DurabilityLevel::Periodic { interval_ms: 50 },
                max_wal_size: 2 * 1024 * 1024, // 2MB (was 8MB — WAL was 74% of disk!)
                ..Default::default()
            },
            num_partitions: 1, // was 2 — single partition halves WAL file count
            lsm_config: LSMConfig {
                memtable_size_limit: 1024 * 1024, // 1MB
                sstable_cache_size: Some(4),
                sstable_cache_memory_limit_mb: Some(10),
                block_size: Some(16 * 1024),
                enable_compression: Some(true), // was false — enable zstd for disk savings
                ..Default::default()
            },
            row_cache_size: Some(200),        // was 500 — cut cache memory
            col_cache_budget_mb: Some(16),    // 16MB decoded-column budget per table
            vector_cache_budget_mb: Some(32), // vectors secondary on sensor nodes
            max_result_rows: Some(50_000),
            compact_storage: true, // 紧凑模式：zstd 压缩 segment（省 ~40% 磁盘）
            pk_lookup_capacity: 5_000, // was 10_000 — halve PK cache
            auto_checkpoint: Some(AutoCheckpointConfig {
                max_wal_size_bytes: 2 * 1024 * 1024, // 2MB trigger (was 8MB via embedded())
                min_interval_secs: 30,
                max_segment_count: 16,
            }),
            index_update_strategy: IndexUpdateStrategy::BatchOnly,
            column_index_buffer_size: 4 * 1024 * 1024, // was 8MB — halve buffer
            columnar_config: crate::storage::columnar::config::ColumnarConfig {
                buffer_row_capacity: 4096,             // was 2048 — fewer, larger segments
                buffer_byte_capacity: 2 * 1024 * 1024, // was 1MB
                segment_target_rows: 50_000,           // was 30_000 — larger segments = fewer files
                enable_merge: true,                    // was false — enable query-time compaction
                merge_threshold_segments: 4,           // was 16 — merge sooner
                enable_column_stats: true,
                enable_bloom_filters: false,
                enable_timestamp_sort: true,
                bloom_filter_bits_per_key: 8,
            },
            ..Default::default()
        }
    }

    /// Robotics preset: optimized for high-frequency sensor ingestion.
    ///
    /// Targets: IMU 100Hz-1kHz, motor controllers, occasional image embeddings.
    ///
    /// - WAL: Periodic 50ms (tolerates a small data loss window)
    /// - LSM: 4MB memtable, 2 partitions
    /// - row_cache_size: 500; max_result_rows: 100,000; compact_storage: on
    /// - Auto-checkpoint: 8MB of WAL / 60s / 32 segments
    /// - col cache budgets: 8MB per table, 32MB for vector columns
    /// - Index strategy: BatchOnly
    pub fn for_robotics() -> Self {
        Self {
            wal_config: WALConfig {
                durability_level: DurabilityLevel::Periodic { interval_ms: 50 },
                max_wal_size: 32 * 1024 * 1024, // 32MB
                ..Default::default()
            },
            num_partitions: 2,
            lsm_config: LSMConfig {
                memtable_size_limit: 4 * 1024 * 1024, // 4MB
                sstable_cache_size: Some(16),
                sstable_cache_memory_limit_mb: Some(20),
                block_size: Some(32 * 1024),
                enable_compression: Some(false), // Skip decompression for sensor reads
                ..Default::default()
            },
            row_cache_size: Some(500),
            max_result_rows: Some(100_000),
            compact_storage: true,            // 紧凑模式：zstd 压缩
            col_cache_budget_mb: Some(8),     // 8MB decoded-column budget per table
            vector_cache_budget_mb: Some(32), // "occasional image embeddings"
            pk_lookup_capacity: 10_000,       // ~0.8MB per table for robotics
            auto_checkpoint: Some(AutoCheckpointConfig {
                max_wal_size_bytes: 8 * 1024 * 1024, // 8MB
                min_interval_secs: 60,
                max_segment_count: 32,
            }),
            index_update_strategy: IndexUpdateStrategy::BatchOnly,
            columnar_config: crate::storage::columnar::config::ColumnarConfig::for_robotics(),
            ..Default::default()
        }
    }

    /// Embodied AI preset: optimized for vision-language models, sensor fusion,
    /// and real-time control loops on edge devices (Jetson Orin, Raspberry Pi 5).
    ///
    /// Targets: Vector KNN (128-768 dim), spatial queries, high-frequency sensor
    /// ingestion (100Hz-1kHz), with tight memory bounds.
    ///
    /// - WAL: Periodic 10ms (real-time control loop priority)
    /// - LSM: 2MB memtable, 1 partition, LSM compression off
    /// - Row cache: 200 rows; max_result_rows: 10,000
    /// - Auto-checkpoint: 4MB of WAL / 30s / 16 segments
    /// - Index strategy: BatchOnly
    /// - compact_storage: on (segment data zstd-compressed)
    /// - col cache budgets: 16MB per table, 64MB for vector columns
    pub fn for_embodied() -> Self {
        Self {
            wal_config: WALConfig {
                durability_level: DurabilityLevel::Periodic { interval_ms: 10 },
                max_wal_size: 16 * 1024 * 1024, // 16MB
                enable_compression: false,
                ..Default::default()
            },
            num_partitions: 1, // Single partition = minimal thread overhead
            lsm_config: LSMConfig {
                memtable_size_limit: 2 * 1024 * 1024, // 2MB
                sstable_cache_size: Some(8),
                sstable_cache_memory_limit_mb: Some(10),
                block_size: Some(16 * 1024), // 16KB — smaller blocks for edge I/O
                enable_compression: Some(false),
                ..Default::default()
            },
            row_cache_size: Some(200),
            max_result_rows: Some(10_000),
            compact_storage: true,         // 紧凑模式：zstd 压缩
            col_cache_budget_mb: Some(16), // 16MB decoded-column budget per table
            // Vector KNN is a PRIMARY workload here, but the preset targets
            // ~80MB peaks on Jetson/Pi-class devices — 64MB keeps ~43K×384
            // rows hot, larger columns stream.
            vector_cache_budget_mb: Some(64),
            pk_lookup_capacity: 5_000,
            auto_checkpoint: Some(AutoCheckpointConfig {
                max_wal_size_bytes: 4 * 1024 * 1024, // 4MB
                min_interval_secs: 30,
                max_segment_count: 16,
            }),
            index_update_strategy: IndexUpdateStrategy::BatchOnly,
            columnar_config: crate::storage::columnar::config::ColumnarConfig::for_edge(),
            ..Default::default()
        }
    }

    pub fn validate(&self) -> crate::Result<()> {
        if self.num_partitions == 0 {
            return Err(crate::StorageError::InvalidData(
                "num_partitions must be >= 1".into(),
            ));
        }
        // 🔴 Must be a power of two: autocommit writes partition by
        // composite_key (table_id << 32 | row_id) while txn commits
        // partition by row_id — the two agree only when 2^32 % np == 0.
        // For np=3 the same row's INSERT and DELETE can land in different
        // partition files and replay order (a HashMap iteration) decides
        // which wins — nondeterministic recovery.
        if !self.num_partitions.is_power_of_two() {
            return Err(crate::StorageError::InvalidData(
                "num_partitions must be a power of two (autocommit and                  transaction writes partition by different key forms that                  only coincide for powers of two)"
                    .into(),
            ));
        }
        if self.lsm_config.memtable_size_limit == 0 {
            return Err(crate::StorageError::InvalidData(
                "lsm.memtable_size_limit must be > 0".into(),
            ));
        }
        if self.row_cache_size == Some(0) {
            return Err(crate::StorageError::InvalidData(
                "row_cache_size must be > 0 if set".into(),
            ));
        }
        if self.query_timeout_secs == Some(0) {
            return Err(crate::StorageError::InvalidData(
                "query_timeout_secs must be > 0 if set".into(),
            ));
        }
        // 下面三项引擎不读。只警告、不拒绝: 旧版本写的配置要能照常打开。
        if self.wal_config.wal_dir != "wal" {
            crate::warn_log!(
                "wal_config.wal_dir = {:?} 不生效: WAL 固定在数据库目录下的 wal/",
                self.wal_config.wal_dir
            );
        }
        if self.wal_config.enable_compression {
            crate::warn_log!("wal_config.enable_compression = true 不生效: WAL 帧不压缩");
        }
        if self.query_timeout_secs.is_some() {
            crate::warn_log!(
                "query_timeout_secs = {:?} 不生效: 没有查询会因为这个值被中止",
                self.query_timeout_secs
            );
        }
        Ok(())
    }

    /// 自动 checkpoint 实际用的配置: WAL 大小触发线是
    /// `auto_checkpoint.max_wal_size_bytes` 与 `wal_config.max_wal_size` 里小的一个
    /// （后者为 0 时不管）。
    pub(crate) fn effective_auto_checkpoint(&self) -> Option<AutoCheckpointConfig> {
        self.auto_checkpoint.map(|mut cfg| {
            if self.wal_config.max_wal_size > 0 {
                cfg.max_wal_size_bytes = cfg.max_wal_size_bytes.min(self.wal_config.max_wal_size);
            }
            cfg
        })
    }
}

/// SSTable block compression algorithm
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
pub enum CompressionAlgorithm {
    #[default]
    Zstd,
    Snappy,
    None,
}

/// LSM 树配置
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LSMConfig {
    /// MemTable 大小限制（字节）
    pub memtable_size_limit: usize,

    /// Level 0 SSTable 数量阈值（触发合并）
    pub level0_compaction_threshold: usize,

    /// Bloom filter bits per key (higher = less false positives, more memory)
    pub bloom_bits_per_key: usize,

    /// SSTable cache entry count (None = storage default 128)
    pub sstable_cache_size: Option<usize>,

    /// SSTable cache memory limit in MB (None = storage default 200MB)
    pub sstable_cache_memory_limit_mb: Option<usize>,

    /// SSTable block size in bytes (None = storage default 64KB)
    pub block_size: Option<usize>,

    /// Enable SSTable block compression (None = storage default: true)
    pub enable_compression: Option<bool>,

    /// Compression algorithm for SSTable blocks (None = storage default: Zstd)
    pub compression_algorithm: Option<CompressionAlgorithm>,

    /// Tombstone TTL in seconds: deleted entries older than this are physically
    /// dropped during compaction. 0 = drop all tombstones immediately.
    /// None = use internal default (86400 = 24h).
    pub tombstone_ttl_secs: Option<u64>,
}

impl Default for LSMConfig {
    fn default() -> Self {
        Self {
            memtable_size_limit: 4 * 1024 * 1024, // 4MB
            level0_compaction_threshold: 4,
            bloom_bits_per_key: 10,
            sstable_cache_size: None,
            sstable_cache_memory_limit_mb: None,
            block_size: None,
            enable_compression: None,
            compression_algorithm: None,
            tombstone_ttl_secs: None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_durability_levels() {
        let sync = DurabilityLevel::Synchronous;
        assert!(sync.requires_immediate_sync());
        assert_eq!(sync.expected_throughput(), "~260 rows/s (8 threads: ~260)");
        // 数字带着测量条件; 它们是 release 构建下逐行 INSERT 的量级, 不是上界
        assert!(DurabilityLevel::NoSync
            .expected_throughput()
            .contains("rows/s"));

        let group = DurabilityLevel::group_commit();
        assert!(!group.requires_immediate_sync());
        assert_eq!(group.safety_level(), "100% 安全");

        let no_sync = DurabilityLevel::NoSync;
        assert!(no_sync.is_no_sync());
        assert!(no_sync.safety_level().contains("不安全"));
    }

    /// `wal_config.max_wal_size` 与 `auto_checkpoint.max_wal_size_bytes` 取小者
    #[test]
    fn the_smaller_of_the_two_wal_limits_wins() {
        let mut config = DBConfig::default();
        config.wal_config.max_wal_size = 1024 * 1024;
        let limit = |c: &DBConfig| c.effective_auto_checkpoint().map(|a| a.max_wal_size_bytes);
        assert_eq!(limit(&config), Some(1024 * 1024));

        config.wal_config.max_wal_size = 512 * 1024 * 1024;
        assert_eq!(limit(&config), Some(16 * 1024 * 1024));

        // 0 = 不管, 交给 auto_checkpoint
        config.wal_config.max_wal_size = 0;
        assert_eq!(limit(&config), Some(16 * 1024 * 1024));

        // 不自动 checkpoint 时没有触发线
        config.auto_checkpoint = None;
        assert_eq!(config.effective_auto_checkpoint(), None);
    }

    #[test]
    fn test_config_presets() {
        let financial = DBConfig::for_financial();
        assert!(financial
            .wal_config
            .durability_level
            .requires_immediate_sync());

        let general = DBConfig::for_general();
        assert!(!general
            .wal_config
            .durability_level
            .requires_immediate_sync());

        let testing = DBConfig::for_testing();
        assert!(testing.wal_config.durability_level.is_no_sync());
    }
}
