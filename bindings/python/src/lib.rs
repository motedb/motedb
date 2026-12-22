//! Python bindings for MoteDB.
//!
//! ```python
//! import motedb
//! db = motedb.Database("/path/store", preset="edge")
//! db.execute("CREATE TABLE IF NOT EXISTS t (id INT PRIMARY KEY, v VECTOR(3), doc TEXT)")
//! db.execute("INSERT INTO t (id, v, doc) VALUES (?, ?, ?)", params=[1, [0.1, 0.2, 0.3], "hello"])
//! rows = db.query("SELECT id, doc FROM t ORDER BY v <-> ? LIMIT 5", params=[[0.1, 0.2, 0.3]])
//! db.close()
//! ```
use motedb_core::types::Value as MValue;
use motedb_core::{DBConfig, Database};
use pyo3::exceptions::{PyConnectionError, PyRuntimeError, PyValueError};
use pyo3::prelude::*;

// ── Value conversion ──────────────────────────────────────────────────

/// FxHash-style multiplicative hasher for the per-query TEXT intern map.
/// std's SipHash costs ~1.3ms per 100K-row projection (unique strings are
/// still hashed for the lookup); the keys are untrusted-free column data,
/// not attacker-controlled table keys, so a fast non-crypto hash suffices.
#[derive(Default)]
struct FxHasher {
    hash: u64,
}
impl std::hash::Hasher for FxHasher {
    fn write(&mut self, bytes: &[u8]) {
        for chunk in bytes.chunks(8) {
            let mut buf = [0u8; 8];
            buf[..chunk.len()].copy_from_slice(chunk);
            self.hash = (self.hash.rotate_left(5) ^ u64::from_le_bytes(buf))
                .wrapping_mul(0x517cc1b727220a95);
        }
    }
    fn write_u8(&mut self, i: u8) {
        self.hash = (self.hash.rotate_left(5) ^ i as u64).wrapping_mul(0x517cc1b727220a95);
    }
    fn write_usize(&mut self, i: usize) {
        self.hash = (self.hash.rotate_left(5) ^ i as u64).wrapping_mul(0x517cc1b727220a95);
    }
    fn finish(&self) -> u64 {
        self.hash
    }
}
type FxBuild = std::hash::BuildHasherDefault<FxHasher>;
type InternMap = std::collections::HashMap<std::sync::Arc<str>, PyObject, FxBuild>;

/// `mote_to_py` with a per-query intern cache for TEXT values.
/// Low-cardinality columns (device ids, enums, statuses) map thousands of
/// rows onto a handful of distinct strings: every hit saves a PyUnicode_New
/// + copy. Uniquely-valued columns stop growing the cache at 8192 entries,
/// so their only overhead is one hash lookup per value.
fn mote_to_py_cached(v: &MValue, text_cache: &mut InternMap) -> PyObject {
    if let MValue::Text(t) = v {
        if let Some(hit) = text_cache.get(t.as_str()) {
            return Python::with_gil(|py| hit.clone_ref(py));
        }
        let obj: PyObject = Python::with_gil(|py| t.as_str().into_py(py));
        if text_cache.len() < 8192 {
            let cloned = Python::with_gil(|py| obj.clone_ref(py));
            text_cache.insert(t.0.clone(), cloned);
        }
        return obj;
    }
    mote_to_py(v)
}

fn mote_to_py(v: &MValue) -> PyObject {
    Python::with_gil(|py| -> PyObject {
        match v {
            MValue::Null => py.None(),
            MValue::Integer(i) => i.into_py(py),
            MValue::Float(f) => f.into_py(py),
            MValue::Bool(b) => b.into_py(py),
            MValue::Text(t) => t.as_str().into_py(py),
            MValue::Vector(vec) => {
                let list: Vec<f64> = vec.0.iter().map(|&x| x as f64).collect();
                list.into_py(py)
            }
            MValue::Timestamp(ts) => ts.as_micros().into_py(py),
            // 🔖 DATE → 'YYYY-MM-DD' string (datetime.date optional-dependency
            // is not worth the coupling; the ISO form round-trips through
            // inserts via Date::parse and compares against string literals).
            MValue::Date(d) => d.to_iso().into_py(py),
            // Spatial: {"type": "Point3D", "x": .., "y": .., "z": ..} /
            // {"type": "Point", "x": .., "y": ..} / {"type": "LineString",
            // "points": [[x, y], ...]} / {"type": "Polygon", ...} — round
            // trippable by py_to_mote below (used to be a "<geometry>" tag,
            // so Python could read back neither coordinates nor equality).
            MValue::Spatial(g) => {
                use motedb_core::types::Geometry;
                match &**g {
                    Geometry::Point(p) => {
                        let dict = pyo3::types::PyDict::new_bound(py);
                        dict.set_item("type", "Point").ok();
                        dict.set_item("x", p.x).ok();
                        dict.set_item("y", p.y).ok();
                        dict.into_any().unbind()
                    }
                    Geometry::Point3D(p) => {
                        let dict = pyo3::types::PyDict::new_bound(py);
                        dict.set_item("type", "Point3D").ok();
                        dict.set_item("x", p.x).ok();
                        dict.set_item("y", p.y).ok();
                        dict.set_item("z", p.z).ok();
                        dict.into_any().unbind()
                    }
                    Geometry::LineString(pts) => {
                        let dict = pyo3::types::PyDict::new_bound(py);
                        dict.set_item("type", "LineString").ok();
                        let list: Vec<(f64, f64)> = pts.iter().map(|p| (p.x, p.y)).collect();
                        dict.set_item("points", list).ok();
                        dict.into_any().unbind()
                    }
                    Geometry::Polygon(pts) => {
                        let dict = pyo3::types::PyDict::new_bound(py);
                        dict.set_item("type", "Polygon").ok();
                        let list: Vec<(f64, f64)> = pts.iter().map(|p| (p.x, p.y)).collect();
                        dict.set_item("points", list).ok();
                        dict.into_any().unbind()
                    }
                }
            }
            MValue::Blob(b) => pyo3::types::PyBytes::new_bound(py, b.as_slice())
                .into_any()
                .unbind(),
            // Tensor / TextDoc: not first-class in Python yet — render as a
            // tag so users see WHAT it is instead of garbage.
            MValue::Tensor(_) => "<tensor>".into_py(py),
            MValue::TextDoc(_) => "<textdoc>".into_py(py),
            // 🔒 Value is #[non_exhaustive]: unknown (future) variants map
            // to None so an older wheel never breaks on a newer engine.
            // Must stay the LAST arm — an earlier wildcard shadows every
            // concrete arm above it (CI e2e: all values became None).
            _ => py.None(),
        }
    })
}

/// 列值提取: numpy 数组 (buffer 协议) → 类型化切片; 2D float32 → 向量列;
/// 其它 (str 列表/标量列表) → 逐对象 py_to_mote。
fn extract_column_values(
    obj: &Bound<'_, pyo3::types::PyAny>,
) -> PyResult<Vec<motedb_core::types::Value>> {
    use motedb_core::types::Value as MValue;

    // 1) numpy 风格数组: tobytes() 一次 memcpy 出原始 C 序字节 (abi3 无
    //    buffer 协议 — PyBuffer 需要完整 API), dtype/shape 自省解码。
    //    仍是零逐元素 Python 对象。
    if obj.hasattr("tobytes")? && obj.hasattr("dtype")? {
        let dtype: String = obj.getattr("dtype")?.getattr("str")?.extract()?;
        let shape: Vec<usize> = obj.getattr("shape")?.extract()?;
        // 🔑 bytes 对象必须 downcast 成 PyBytes 用 as_bytes() 借切片 —
        // extract::<Vec<u8>> 走通用序列提取, 每字节建一个 PyLong (100K×384
        // 的导入 95% 时间在这, sample 剖析实锤), 慢两个数量级。
        let bytes_obj = obj.call_method0("tobytes")?;
        let bytes_bound = bytes_obj
            .downcast::<pyo3::types::PyBytes>()
            .map_err(|_| PyValueError::new_err("tobytes() did not return a bytes object"))?;
        return decode_array_bytes(&dtype, &shape, bytes_bound.as_bytes());
    }
    // 2) 同构列表快路径: 单次批量 C-API 提取 — 逐对象 py_to_mote (每次
    //    先试 bool/i64/f64 再 String) 曾占导入的 2/3。
    if let Ok(strs) = obj.extract::<Vec<String>>() {
        return Ok(strs.into_iter().map(|s| MValue::Text(s.into())).collect());
    }
    if let Ok(ints) = obj.extract::<Vec<i64>>() {
        return Ok(ints.into_iter().map(MValue::Integer).collect());
    }
    if let Ok(floats) = obj.extract::<Vec<f64>>() {
        return Ok(floats.into_iter().map(MValue::Float).collect());
    }
    // 3) 混合列表回退
    if let Ok(seq) = obj.extract::<Vec<Bound<'_, pyo3::types::PyAny>>>() {
        let mut out = Vec::with_capacity(seq.len());
        for item in &seq {
            out.push(py_to_mote(item)?);
        }
        return Ok(out);
    }
    Err(PyValueError::new_err(
        "column value must be a numpy array or a list",
    ))
}

/// 解码 numpy tobytes 的原始字节 (本机小端) 为逐行 Value。
fn decode_array_bytes(
    dtype: &str,
    shape: &[usize],
    bytes: &[u8],
) -> PyResult<Vec<motedb_core::types::Value>> {
    use motedb_core::types::Value as MValue;
    // 🔴 B-13-adjacent: a '>' big-endian dtype used to be decoded as
    // little-endian — silent garbage values (wrong by 2^56 on i64). Fail
    // loudly; the caller can np.byteswap() or astype the little-endian form.
    if dtype.starts_with('>') {
        return Err(PyValueError::new_err(format!(
            "big-endian numpy array ('{dtype}') is not supported —              use arr.byteswap().view(arr.dtype.newbyteorder('<')) or arr.astype('<f4')"
        )));
    }
    let code = dtype.replace(['<', '=', '|', '>'], "");
    // numpy unicode ('<U7'): UTF-32LE 定宽、尾部 \0 填充 — tobytes 后按
    // itemsize 步长切行, 逐 u32 码点解码 (跳过逐 str 的 C-API 提取)。
    if let Some(nstr) = code.strip_prefix('U') {
        let chars_per_item: usize = nstr
            .parse()
            .map_err(|_| PyValueError::new_err(format!("bad unicode dtype: {}", dtype)))?;
        if shape.len() != 1 {
            return Err(PyValueError::new_err("unicode array must be 1-D"));
        }
        let stride = chars_per_item * 4;
        let n = shape[0];
        let mut out = Vec::with_capacity(n);
        for r in 0..n {
            let row = &bytes[r * stride..(r + 1) * stride];
            let mut s = String::with_capacity(chars_per_item);
            for c in (0..stride).step_by(4) {
                let cp = u32::from_le_bytes([row[c], row[c + 1], row[c + 2], row[c + 3]]);
                if cp == 0 {
                    break;
                }
                s.push(char::from_u32(cp).unwrap_or('\u{FFFD}'));
            }
            out.push(MValue::Text(s.into()));
        }
        return Ok(out);
    }
    let code = code.to_ascii_lowercase();
    match (code.as_str(), shape) {
        ("f8" | "d" | "float64", [_n]) => Ok(bytes
            .chunks_exact(8)
            .map(|c| MValue::Float(f64::from_le_bytes(c.try_into().unwrap())))
            .collect()),
        ("f4" | "f" | "float32", [_n]) => Ok(bytes
            .chunks_exact(4)
            .map(|c| MValue::Float(f32::from_le_bytes(c.try_into().unwrap()) as f64))
            .collect()),
        // 2D 整数 (任意宽度) → 向量列 (B-13: np.int64 (N, 384) 曾被拒)
        ("i1" | "i2" | "i4" | "i8" | "l" | "int64" | "u1" | "u2" | "u4" | "u8", [n, d]) => {
            let (n, d) = (*n, *d);
            let w = match code.as_str() {
                "i1" | "u1" => 1usize,
                "i2" | "u2" => 2,
                "i4" | "u4" => 4,
                _ => 8,
            };
            let mut out = Vec::with_capacity(n);
            let mut off = 0usize;
            for _ in 0..n {
                let mut row = Vec::with_capacity(d);
                for _ in 0..d {
                    if off + w > bytes.len() {
                        return Err(PyValueError::new_err("array bytes shorter than shape"));
                    }
                    let mut full = [0u8; 8];
                    full[..w].copy_from_slice(&bytes[off..off + w]);
                    let raw = u64::from_le_bytes(full);
                    let v = if code.starts_with('u') {
                        raw as i64
                    } else {
                        ((raw << (64 - 8 * w)) as i64) >> (64 - 8 * w)
                    };
                    row.push(v as f32);
                    off += w;
                }
                out.push(MValue::Vector(motedb_core::types::ArcVec::new(row)));
            }
            Ok(out)
        }
        ("i1" | "i2" | "i4" | "i8" | "l" | "int64" | "u1" | "u2" | "u4" | "u8", [_n]) => {
            // 1D 整数 (任意宽度) → Integer 列
            let widths: &[(&str, usize)] = &[
                ("i1", 1),
                ("u1", 1),
                ("i2", 2),
                ("u2", 2),
                ("i4", 4),
                ("u4", 4),
                ("i8", 8),
                ("l", 8),
                ("int64", 8),
                ("u8", 8),
            ];
            let w = widths
                .iter()
                .find(|(c, _)| *c == code)
                .map(|(_, w)| *w)
                .unwrap();
            Ok(bytes
                .chunks_exact(w)
                .map(|c| {
                    let mut full = [0u8; 8];
                    full[..w].copy_from_slice(c);
                    // unsigned → zero-extend into i64; signed → sign-extend
                    // (shift the value into the top, then arithmetic-shift back)
                    let raw = u64::from_le_bytes(full);
                    let v = if code.starts_with('u') {
                        raw as i64
                    } else {
                        ((raw << (64 - 8 * w)) as i64) >> (64 - 8 * w)
                    };
                    MValue::Integer(v)
                })
                .collect())
        }
        ("f8" | "d" | "float64" | "f4" | "f" | "float32", [n, d]) => {
            // 2D 浮点 (f4/f8) → 向量列
            let (n, d) = (*n, *d);
            let w = if code == "f8" || code == "d" || code == "float64" {
                8
            } else {
                4
            };
            let mut out = Vec::with_capacity(n);
            let mut off = 0usize;
            for _ in 0..n {
                let mut row = Vec::with_capacity(d);
                for _ in 0..d {
                    if off + w > bytes.len() {
                        return Err(PyValueError::new_err("array bytes shorter than shape"));
                    }
                    let v = if w == 8 {
                        f64::from_le_bytes(bytes[off..off + 8].try_into().unwrap())
                    } else {
                        f32::from_le_bytes(bytes[off..off + 4].try_into().unwrap()) as f64
                    };
                    row.push(v as f32);
                    off += w;
                }
                out.push(MValue::Vector(motedb_core::types::ArcVec::new(row)));
            }
            Ok(out)
        }
        _ => Err(PyValueError::new_err(format!(
            "unsupported numpy dtype/shape: {} {:?}",
            dtype, shape
        ))),
    }
}

/// 运行时 lazy import numpy (sys.modules 命中后 ~µs 级, 无进程缓存 —
/// pyo3 0.22 的 Py<PyAny> 无 GIL 不能 Clone)。缺 numpy → None (回退 bytes)。
fn numpy_module(py: Python<'_>) -> Option<pyo3::Bound<'_, pyo3::types::PyModule>> {
    py.import_bound("numpy").ok()
}

/// np.frombuffer(bytes, dtype) 零拷贝包装; 无 numpy / 调用失败 → bytes 对象
/// (用户可自行 np.frombuffer)。
fn frombuffer_or_bytes(
    py: Python<'_>,
    np: Option<&pyo3::Bound<'_, pyo3::types::PyModule>>,
    buf: &[u8],
    dtype: &str,
) -> PyObject {
    if let Some(np) = np {
        let bytes = pyo3::types::PyBytes::new_bound(py, buf);
        if let Ok(arr) = np.call_method1("frombuffer", (bytes, dtype)) {
            return arr.into_any().unbind();
        }
    }
    pyo3::types::PyBytes::new_bound(py, buf).into_any().unbind()
}

fn py_to_mote(v: &Bound<'_, PyAny>) -> PyResult<MValue> {
    if v.is_none() {
        return Ok(MValue::Null);
    }
    // 🚀 numpy 1D 数组参数 → 向量: tobytes 一次 memcpy 解码 (f4/f8/i8),
    // 免逐元素 C-API 提取 — executemany 向量列用户可直传 emb[i] 行视图,
    // 不再需要每行 .tolist() (124K rows/s 的 Python 侧天花板)。
    if v.hasattr("tobytes")? && v.hasattr("dtype")? {
        let dtype: String = v.getattr("dtype")?.getattr("str")?.extract()?;
        let shape: Vec<usize> = v.getattr("shape")?.extract()?;
        if shape.len() == 1 {
            let n = shape[0];
            let code = dtype.replace(['<', '=', '|', '>'], "").to_ascii_lowercase();
            let bytes_obj = v.call_method0("tobytes")?;
            if let Ok(b) = bytes_obj.downcast::<pyo3::types::PyBytes>() {
                let raw = b.as_bytes();
                let floats: Option<Vec<f32>> = match code.as_str() {
                    "f4" | "f" if raw.len() == n * 4 => Some(
                        raw.chunks_exact(4)
                            .map(|c| f32::from_le_bytes(c.try_into().unwrap()))
                            .collect(),
                    ),
                    "f8" | "d" if raw.len() == n * 8 => Some(
                        raw.chunks_exact(8)
                            .map(|c| f64::from_le_bytes(c.try_into().unwrap()) as f32)
                            .collect(),
                    ),
                    "i8" | "l" if raw.len() == n * 8 => Some(
                        raw.chunks_exact(8)
                            .map(|c| i64::from_le_bytes(c.try_into().unwrap()) as f32)
                            .collect(),
                    ),
                    _ => None,
                };
                if let Some(fs) = floats {
                    return Ok(MValue::Vector(motedb_core::types::ArcVec::new(fs)));
                }
            }
        }
    }
    if let Ok(b) = v.extract::<bool>() {
        return Ok(MValue::Bool(b));
    }
    if let Ok(i) = v.extract::<i64>() {
        return Ok(MValue::Integer(i));
    }
    if let Ok(f) = v.extract::<f64>() {
        return Ok(MValue::Float(f));
    }
    if let Ok(s) = v.extract::<String>() {
        return Ok(MValue::Text(s.into()));
    }
    // 🔖 bytes / bytearray → BLOB (must be AFTER String: PyBytes doesn't
    // extract as str, so ordering only guards intent).
    if let Ok(b) = v.extract::<Vec<u8>>() {
        return Ok(MValue::Blob(motedb_core::types::ArcBytes::new(b)));
    }
    // dict with "type" Point/Point3D/LineString/Polygon → geometry
    if let Ok(dict) =
        v.extract::<std::collections::HashMap<String, pyo3::Bound<pyo3::types::PyAny>>>()
    {
        if let Some(t) = dict.get("type").and_then(|t| t.extract::<String>().ok()) {
            use motedb_core::types::{Geometry, Point, Point3D};
            let geom = match t.as_str() {
                "Point" => {
                    let x = dict.get("x").and_then(|v| v.extract::<f64>().ok());
                    let y = dict.get("y").and_then(|v| v.extract::<f64>().ok());
                    match (x, y) {
                        (Some(x), Some(y)) => Geometry::Point(Point::new(x, y)),
                        _ => {
                            return Err(PyValueError::new_err(
                                "Point geometry requires numeric 'x' and 'y'",
                            ))
                        }
                    }
                }
                "Point3D" => {
                    let x = dict.get("x").and_then(|v| v.extract::<f64>().ok());
                    let y = dict.get("y").and_then(|v| v.extract::<f64>().ok());
                    let z = dict.get("z").and_then(|v| v.extract::<f64>().ok());
                    match (x, y, z) {
                        (Some(x), Some(y), Some(z)) => Geometry::Point3D(Point3D::new(x, y, z)),
                        _ => {
                            return Err(PyValueError::new_err(
                                "Point3D geometry requires numeric 'x', 'y' and 'z'",
                            ))
                        }
                    }
                }
                "LineString" | "Polygon" => {
                    // 🔑 Python users pass [[x, y], ...] lists; pyo3's
                    // Vec<(f64, f64)> extraction only accepts real tuples, so
                    // every list-of-lists insert failed with "requires a
                    // non-empty 'points' list". Accept BOTH shapes.
                    let pts_raw = dict
                        .get("points")
                        .and_then(|v| v.extract::<Vec<(f64, f64)>>().ok())
                        .map(|tuples| {
                            tuples
                                .into_iter()
                                .map(|(x, y)| vec![x, y])
                                .collect::<Vec<_>>()
                        })
                        .or_else(|| {
                            dict.get("points")
                                .and_then(|v| v.extract::<Vec<Vec<f64>>>().ok())
                        });
                    let pts = match pts_raw {
                        Some(p) if !p.is_empty() => p,
                        _ => {
                            return Err(PyValueError::new_err(format!(
                                "{t} geometry requires a non-empty 'points' list of [x, y] pairs"
                            )))
                        }
                    };
                    let mut parsed: Vec<Point> = Vec::with_capacity(pts.len());
                    for pair in &pts {
                        if pair.len() != 2 {
                            return Err(PyValueError::new_err(format!(
                                "{t} geometry points must be [x, y] pairs (got {} values)",
                                pair.len()
                            )));
                        }
                        parsed.push(Point::new(pair[0], pair[1]));
                    }
                    if t == "LineString" {
                        Geometry::LineString(parsed)
                    } else {
                        Geometry::Polygon(parsed)
                    }
                }
                other => {
                    return Err(PyValueError::new_err(format!(
                        "unknown geometry type {other:?} (Point|Point3D|LineString|Polygon)"
                    )))
                }
            };
            return Ok(MValue::Spatial(Box::new(geom)));
        }
    }
    // list/tuple of numbers → embedding vector (f32 storage)
    if let Ok(seq) = v.extract::<Vec<f64>>() {
        return Ok(MValue::Vector(motedb_core::types::ArcVec::new(
            seq.iter().map(|&x| x as f32).collect(),
        )));
    }
    if let Ok(seq) = v.extract::<Vec<i64>>() {
        return Ok(MValue::Vector(motedb_core::types::ArcVec::new(
            seq.iter().map(|&x| x as f32).collect(),
        )));
    }
    Err(PyValueError::new_err(format!(
        "unsupported parameter type: {}",
        v.get_type()
    )))
}

fn py_err(e: motedb_core::StorageError) -> PyErr {
    // Connection-ish errors (open on a corrupt/locked store) map to
    // ConnectionError; everything else is a runtime/query error.
    let msg = e.to_string();
    if msg.contains("IO error") || msg.contains("Database already exists") {
        PyConnectionError::new_err(msg)
    } else {
        PyRuntimeError::new_err(msg)
    }
}

fn config_for_preset(
    preset: Option<&str>,
    durability: Option<&str>,
    periodic_ms: Option<u64>,
    path: &str,
) -> PyResult<DBConfig> {
    let mut config = match preset {
        None => DBConfig::for_general(),
        Some("general") => DBConfig::for_general(),
        Some("edge") => DBConfig::for_edge(),
        Some("robotics") => DBConfig::for_robotics(),
        Some("embodied") => DBConfig::for_embodied(),
        Some(other) => {
            return Err(PyValueError::new_err(format!(
                "unknown preset {other:?} (use general|edge|robotics|embodied)"
            )))
        }
    };
    // 🔑 W2 durability knob (SQLite `PRAGMA synchronous` analogue). The
    // engine has always had the four WAL durability levels; this exposes
    // them. Measured autocommit INSERT throughput, single writer:
    //   synchronous / group_commit  ~300 rows/s (fsync per commit, 100%
    //     durable — matches SQLite synchronous=FULL)
    //   periodic(100)               ~31K rows/s (crash loses ≤100ms of
    //     commits — the WAL itself is still written, so PROCESS crashes
    //     lose nothing; only OS/power loss can)
    //   nosync                      ~31K rows/s, unsafe — tests only
    if let Some(d) = durability {
        use motedb_core::config::DurabilityLevel;
        config.wal_config.durability_level = match d {
            "synchronous" => DurabilityLevel::Synchronous,
            "group_commit" => DurabilityLevel::group_commit(),
            "periodic" => DurabilityLevel::Periodic {
                interval_ms: periodic_ms.unwrap_or(100),
            },
            "nosync" => DurabilityLevel::NoSync,
            other => {
                return Err(PyValueError::new_err(format!(
                    "unknown durability {other:?} (use synchronous|group_commit|periodic|nosync)"
                )))
            }
        };
    } else if periodic_ms.is_some() {
        return Err(PyValueError::new_err(
            "periodic_ms requires durability=\"periodic\"",
        ));
    }
    // The Python layer is for applications, not benchmarks: keep the
    // background auto-checkpoint (durability) enabled with default cadence.
    let _ = path;
    Ok(config)
}

// ── Database ──────────────────────────────────────────────────────────

/// An embedded MoteDB database.
///
/// Create (new store) or open (existing store) — the same call does both
/// when the store already exists and its format is compatible.
#[pyclass]
struct PyDatabase {
    db: Database,
    /// Most recent id returned by begin() — lets commit()/rollback() run
    /// with no argument (sqlite3-style "roll back the current transaction").
    last_tx: std::sync::Mutex<Option<u64>>,
}

#[pymethods]
impl PyDatabase {
    /// Database(path, preset=None, create=True, durability=None, periodic_ms=None,
    ///          read_only=False)
    ///
    /// durability: WAL fsync policy — "synchronous" | "group_commit" |
    /// "periodic" (+ periodic_ms, default 100) | "nosync". Overrides the
    /// preset's level. See README for the durability/throughput tradeoffs.
    /// read_only: engine-level read-only open (multi-reader coexistence, all
    /// write statements rejected) — the safe handle form for tools/agents.
    #[new]
    #[pyo3(signature = (path, preset=None, create=true, durability=None, periodic_ms=None, read_only=false))]
    fn new(
        path: &str,
        preset: Option<&str>,
        create: bool,
        durability: Option<&str>,
        periodic_ms: Option<u64>,
        read_only: bool,
    ) -> PyResult<Self> {
        // 🔑 容器模式 auto-route: a MOTESNAP container file opens read-only
        // (mirrors the Rust Database::open behavior this binding's
        // create-or-open heuristic would otherwise bypass).
        if motedb_core::database::snapshot::is_motesnap_container(std::path::Path::new(path)) {
            let db = Database::open_readonly(path).map_err(py_err)?;
            return Ok(Self {
                db,
                last_tx: std::sync::Mutex::new(None),
            });
        }
        if read_only {
            // Regular directory: engine-level read-only via config (the
            // container branch above already returned). Durability knobs are
            // irrelevant to a reader.
            let mut config = config_for_preset(preset, None, None, path)?;
            config.read_only = true;
            let db = Database::open_with_config(path, config).map_err(py_err)?;
            return Ok(Self {
                db,
                last_tx: std::sync::Mutex::new(None),
            });
        }
        let config = config_for_preset(preset, durability, periodic_ms, path)?;
        let db = if create {
            if std::path::Path::new(path).exists() {
                Database::open_with_config(path, config).map_err(py_err)?
            } else {
                Database::create_with_config(path, config).map_err(py_err)?
            }
        } else {
            Database::open_with_config(path, config).map_err(py_err)?
        };
        Ok(Self {
            db,
            last_tx: std::sync::Mutex::new(None),
        })
    }

    /// 🔑 P4: restore a `.mote` snapshot container into a fresh directory and
    /// open the restored database — Python parity with Node's
    /// `Database.openSnapshot`. `export_to()` produces the container; this
    /// closes the round-trip (the Python side used to be export-only).
    ///
    ///     db2 = motedb.Database.open_snapshot("snap.mote", "restored_dir")
    #[classmethod]
    fn open_snapshot(
        _cls: &pyo3::Bound<'_, pyo3::types::PyType>,
        src: &str,
        dest_dir: &str,
    ) -> PyResult<Self> {
        let db = Database::open_snapshot(src, dest_dir).map_err(py_err)?;
        Ok(Self {
            db,
            last_tx: std::sync::Mutex::new(None),
        })
    }

    /// 🔑 J1 hybrid retrieval: BM25 text list + vector KNN list fused with
    /// Reciprocal Rank Fusion. Returns a list of row dicts (the table's own
    /// columns) with three extra keys:
    ///   "__rrf__"      fused score (higher = better)
    ///   "__bm25__"     BM25 score (None when the text list missed the doc)
    ///   "__distance__" vector distance (None when KNN missed it)
    ///
    ///     db.hybrid_search("docs_body", "rust database",
    ///                      "docs_emb", [0.1, 0.2, 0.3, 0.4], k=10)
    #[pyo3(signature = (text_index, text_query, vector_index, query_vector, k=10, rrf_k=60, fetch_mult=4))]
    fn hybrid_search(
        &self,
        py: Python<'_>,
        text_index: &str,
        text_query: &str,
        vector_index: &str,
        query_vector: Vec<f32>,
        k: usize,
        rrf_k: usize,
        fetch_mult: usize,
    ) -> PyResult<PyObject> {
        let (names, rows, hits) = py
            .allow_threads(|| {
                self.db.hybrid_search_rows(
                    text_index,
                    text_query,
                    vector_index,
                    &query_vector,
                    k,
                    rrf_k,
                    fetch_mult,
                )
            })
            .map_err(py_err)?;
        let keys: Vec<PyObject> = names.iter().map(|c| c.as_str().into_py(py)).collect();
        let list = pyo3::types::PyList::empty_bound(py);
        let mut text_cache: InternMap = std::collections::HashMap::default();
        for (row, hit) in rows.iter().zip(hits.iter()) {
            let dict = pyo3::types::PyDict::new_bound(py);
            for (key, val) in keys.iter().zip(row.iter()) {
                dict.set_item(key, mote_to_py_cached(val, &mut text_cache))?;
            }
            dict.set_item("__rrf__", hit.rrf)?;
            dict.set_item("__bm25__", hit.bm25)?;
            dict.set_item("__distance__", hit.distance)?;
            list.append(dict)?;
        }
        Ok(list.into_any().unbind())
    }

    /// Execute a statement. SELECT returns a list of row dicts;
    /// INSERT/UPDATE/DELETE returns the affected-row count; DDL returns None.
    #[pyo3(signature = (sql, params=None))]
    fn execute(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<Bound<'_, PyAny>>,
    ) -> PyResult<PyObject> {
        let result = self.run(py, sql, params)?;
        Python::with_gil(|py| -> PyResult<PyObject> {
            match result {
                motedb_core::QueryResult::Select { columns, rows } => {
                    // 🚀 Create (and hash) each column-name PyString ONCE per
                    // query. The old per-row `set_item(&String, ..)` built a
                    // fresh PyUnicode key for every (row, column) pair — for
                    // a 100K×5 result that's 500K PyUnicode_New + 500K str
                    // hashes before any value conversion runs; CPython caches
                    // the hash inside the object, so reusing the key objects
                    // makes every later SetItem hash-free.
                    let keys: Vec<PyObject> =
                        columns.iter().map(|c| c.as_str().into_py(py)).collect();
                    let list = pyo3::types::PyList::empty_bound(py);
                    let mut text_cache: InternMap = std::collections::HashMap::default();
                    for row in rows {
                        let dict = pyo3::types::PyDict::new_bound(py);
                        for (key, val) in keys.iter().zip(row.iter()) {
                            dict.set_item(key, mote_to_py_cached(val, &mut text_cache))?;
                        }
                        list.append(dict)?;
                    }
                    Ok(list.into_any().unbind())
                }
                motedb_core::QueryResult::Modification { affected_rows } => {
                    Ok(affected_rows.into_py(py).into())
                }
                _ => Ok(py.None()),
            }
        })
    }

    /// Execute a SELECT and return (columns, list-of-row-tuples).
    /// For large results this is materially cheaper than dicts.
    #[pyo3(signature = (sql, params=None))]
    fn query(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<Bound<'_, PyAny>>,
    ) -> PyResult<PyObject> {
        let result = self.run(py, sql, params)?;
        Python::with_gil(|py| -> PyResult<PyObject> {
            match result {
                motedb_core::QueryResult::Select { columns, rows } => {
                    let cols: Vec<String> = columns;
                    let list = pyo3::types::PyList::empty_bound(py);
                    let mut text_cache: InternMap = std::collections::HashMap::default();
                    for row in rows {
                        let tuple = pyo3::types::PyTuple::new_bound(
                            py,
                            row.iter()
                                .map(|v| mote_to_py_cached(v, &mut text_cache))
                                .collect::<Vec<_>>(),
                        );
                        list.append(tuple)?;
                    }
                    let t = pyo3::types::PyTuple::new_bound(
                        py,
                        vec![cols.into_py(py), list.into_any().unbind()],
                    );
                    Ok(t.into_any().unbind())
                }
                _ => Err(PyValueError::new_err("query() expects a SELECT statement")),
            }
        })
    }

    /// Run a SELECT and return the result column by column:
    /// `(columns, {column_name: numpy array | Python list})`.
    ///
    /// Column mapping (numpy is imported lazily at call time):
    /// - INTEGER / TIMESTAMP → numpy array, dtype '<i8' (TIMESTAMP as
    ///   microseconds, same as execute())
    /// - FLOAT → numpy array, dtype '<f8'
    /// - BOOLEAN → numpy array, dtype 'bool'
    /// - TEXT → list of str (repeated strings share one interned object)
    /// - columns with any NULL, mixed types, VECTOR or SPATIAL values → list of
    ///   Python objects, one per row (None for NULL)
    ///
    /// Zero-copy: homogeneous INTEGER / TIMESTAMP / FLOAT / BOOLEAN columns without
    /// NULLs are built once as raw little-endian bytes and wrapped with
    /// np.frombuffer, without one Python object per value. Without numpy those
    /// columns come back as `bytes` objects instead (wrap them with
    /// np.frombuffer yourself). Raises ValueError for anything but a SELECT.
    /// For large result sets this is about an order of magnitude faster than
    /// building per-row dicts with execute().
    ///
    /// 🚀 列式取回: `(columns, {列名: numpy 数组 | Python 列表})`。
    ///
    /// 同质无 NULL 的列直接走 np.frombuffer 零拷贝 (运行时 lazy import
    /// numpy; 缺 numpy 回退返回 bytes 对象):
    /// - INTEGER / TIMESTAMP → dtype '<i8' (Timestamp 为 micros, 同 execute())
    /// - FLOAT → '<f8'
    /// - BOOLEAN → 'bool'
    /// TEXT 列 → str 列表 (驻留缓存); 含 NULL / 混合类型 / VECTOR /
    /// SPATIAL 列 → 逐值 Python 对象列表 (None 表示 NULL)。
    /// 大结果集比 execute() 的逐行 dict 拼装快一个数量级。
    #[pyo3(signature = (sql, params=None))]
    fn fetch_arrays(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<Bound<'_, pyo3::types::PyAny>>,
    ) -> PyResult<PyObject> {
        let result = self.run(py, sql, params)?;
        match result {
            motedb_core::QueryResult::Select { columns, rows } => {
                let np = numpy_module(py);
                let dict = pyo3::types::PyDict::new_bound(py);
                let mut text_cache: InternMap = std::collections::HashMap::default();
                let ncols = columns.len();
                for (ci, name) in columns.iter().enumerate() {
                    // 单遍分类: 每列判定同质种类 (任一 NULL/异类 → Obj)。
                    #[derive(PartialEq, Clone, Copy)]
                    enum K {
                        Unknown,
                        I64,
                        F64,
                        Bool,
                        Text,
                        Obj,
                    }
                    let mut kind = K::Unknown;
                    for row in rows.iter() {
                        let k = match row.get(ci) {
                            Some(MValue::Integer(_)) | Some(MValue::Timestamp(_)) => K::I64,
                            Some(MValue::Float(_)) => K::F64,
                            Some(MValue::Bool(_)) => K::Bool,
                            Some(MValue::Text(_)) => K::Text,
                            _ => K::Obj,
                        };
                        kind = match (kind, k) {
                            (K::Unknown, k) => k,
                            (a, b) if a == b => a,
                            _ => {
                                kind = K::Obj;
                                break;
                            }
                        };
                    }
                    let n = rows.len();
                    let payload: PyObject = match kind {
                        K::I64 => {
                            let mut buf: Vec<u8> = Vec::with_capacity(n * 8);
                            for row in rows.iter() {
                                let v = match row.get(ci) {
                                    Some(MValue::Integer(i)) => *i,
                                    Some(MValue::Timestamp(t)) => t.as_micros(),
                                    _ => 0,
                                };
                                buf.extend_from_slice(&v.to_le_bytes());
                            }
                            frombuffer_or_bytes(py, np.as_ref(), &buf, "<i8")
                        }
                        K::F64 => {
                            let mut buf: Vec<u8> = Vec::with_capacity(n * 8);
                            for row in rows.iter() {
                                if let Some(MValue::Float(f)) = row.get(ci) {
                                    buf.extend_from_slice(&f.to_le_bytes());
                                }
                            }
                            frombuffer_or_bytes(py, np.as_ref(), &buf, "<f8")
                        }
                        K::Bool => {
                            let mut buf: Vec<u8> = Vec::with_capacity(n);
                            for row in rows.iter() {
                                buf.push(u8::from(matches!(row.get(ci), Some(MValue::Bool(true)))));
                            }
                            frombuffer_or_bytes(py, np.as_ref(), &buf, "bool")
                        }
                        K::Text => {
                            let list = pyo3::types::PyList::empty_bound(py);
                            for row in rows.iter() {
                                let v: motedb_core::types::ArcString = match row.get(ci) {
                                    Some(MValue::Text(t)) => t.clone(),
                                    _ => "".into(), // 分类已保证 Text
                                };
                                list.append(mote_to_py_cached(&MValue::Text(v), &mut text_cache))?;
                            }
                            list.into_any().unbind()
                        }
                        _ => {
                            let list = pyo3::types::PyList::empty_bound(py);
                            for row in rows.iter() {
                                let v = row.get(ci).cloned().unwrap_or(MValue::Null);
                                list.append(mote_to_py_cached(&v, &mut text_cache))?;
                            }
                            list.into_any().unbind()
                        }
                    };
                    dict.set_item(name.as_str(), payload)?;
                }
                let _ = ncols;
                let cols_list: PyObject = columns.into_py(py);
                let t =
                    pyo3::types::PyTuple::new_bound(py, vec![cols_list, dict.into_any().unbind()]);
                Ok(t.into_any().unbind())
            }
            _ => Err(PyValueError::new_err(
                "fetch_arrays() expects a SELECT statement",
            )),
        }
    }

    /// Per-table budget (bytes) for decoded VECTOR columns — edge presets cap
    /// this so vector top-k cannot exceed the device's memory ceiling.
    fn set_vector_cache_budget(&self, table: &str, bytes: usize) -> PyResult<()> {
        self.db
            .set_vector_cache_budget(table, bytes)
            .map_err(py_err)
    }

    /// Current per-table decoded-VECTOR cache budget (bytes).
    fn vector_cache_budget_bytes(&self, table: &str) -> PyResult<usize> {
        self.db.vector_cache_budget_bytes(table).map_err(py_err)
    }

    /// Begin a transaction; returns its id (pass to commit/rollback — or
    /// call commit()/rollback() with no argument to act on the latest one).
    fn begin(&self) -> PyResult<u64> {
        let tx = self.db.begin_transaction().map_err(py_err)?;
        *self.last_tx.lock().unwrap() = Some(tx);
        Ok(tx)
    }

    /// Columnar bulk insert:
    /// `db.insert_arrays("ev", {"id": np_ids, "emb": emb2d, ...})`.
    ///
    /// `columns` is a dict {column_name: numpy array or list} (a sequence of
    /// (column_name, values) pairs is accepted too). Every column must have the
    /// same number of rows. Names match the table schema case-insensitively and
    /// are placed by schema position; schema columns that are left out are
    /// inserted as NULL (an omitted auto-increment primary key gets its auto id).
    ///
    /// Accepted values:
    /// - 1-D numpy arrays of i1/i2/i4/i8, u1/u2/u4/u8, f4 or f8 → one scalar per
    ///   row; 1-D unicode arrays ('<U…') → TEXT
    /// - 2-D numpy arrays of f4/f8 or integers → one VECTOR per row
    /// - lists of str, int or float; mixed lists fall back to per-value
    ///   conversion (None → NULL)
    ///
    /// numpy arrays are read with a single tobytes() copy and decoded by dtype and
    /// shape, with no per-element Python objects. Big-endian dtypes raise
    /// ValueError instead of being decoded silently as little-endian. SQL parsing,
    /// parameter binding and per-row Python objects are skipped, so for a
    /// 100K×384 import the Python-side cost drops from ~0.8s (.tolist() per row) to
    /// ~0. All rows are written as one batch. Returns the number of inserted rows.
    ///
    /// 🔥 列式批量插入: `db.insert_arrays("ev", {"id": np_ids, "emb": emb2d, ...})`
    /// 参数是 {列: numpy 数组或 list} 的列式 dict（也接受 (列, 值) 二元组序列）。
    /// numpy 数组经 buffer 协议零拷贝读取 (1D: i8/u8..64/f4/f8 标量, 2D: f4/f8/
    /// 整数 → 向量; 大端 dtype 显式报错而不是静默按小端解码), 字符串列接受
    /// str 列表。跳过 SQL 解析、参数绑定与逐行 Python 对象构造 — 100K×384
    /// 导入的 Python 侧成本从 ~0.8s (.tolist() 每 384 浮点建列表) 降到 ~0。
    #[pyo3(signature = (table, columns))]
    fn insert_arrays(
        &self,
        py: Python<'_>,
        table: &str,
        columns: &Bound<'_, pyo3::types::PyAny>,
    ) -> PyResult<u64> {
        use motedb_core::types::Value as MValue;

        // B-12: the columnar dict {column: array} is THE form (README/docs),
        // but a bare "cannot be converted to PyDict" told the user nothing.
        // Also accept a sequence of (column, values) pairs; anything else
        // fails with the expected shape spelled out.
        let columns = if let Ok(d) = columns.downcast::<pyo3::types::PyDict>() {
            d.clone()
        } else if let Ok(pairs) = columns.extract::<Vec<(String, Bound<'_, pyo3::types::PyAny>)>>()
        {
            let d = pyo3::types::PyDict::new_bound(py);
            for (name, values) in pairs {
                d.set_item(name, values)?;
            }
            d
        } else {
            return Err(pyo3::exceptions::PyValueError::new_err(
                "insert_arrays expects a columnar dict {column: numpy-array-or-list}                  (or a sequence of (column, values) pairs)",
            ));
        };

        // 🔑 按 schema 位置放置列值。旧实现按字典序转置 — 字典序 ≠ schema
        // 序时值静默落错列 (TEXT 列收到 Float 被清成空串), 省略前导自增 PK
        // 时 row[0] 被 auto id 覆盖, 100 行数据全毁且无报错。
        let schema_cols = self.db.table_columns(table).map_err(py_err)?;
        let mut by_pos: Vec<Option<Vec<MValue>>> = vec![None; schema_cols.len()];
        for key in columns.keys() {
            let name = key
                .extract::<String>()
                .map_err(|_| PyValueError::new_err("column keys must be strings"))?;
            let pos = schema_cols
                .iter()
                .position(|c| c.eq_ignore_ascii_case(&name))
                .ok_or_else(|| {
                    PyValueError::new_err(format!(
                        "unknown column '{}' for table '{}'",
                        name, table
                    ))
                })?;
            if by_pos[pos].is_some() {
                return Err(PyValueError::new_err(format!(
                    "column '{}' given twice",
                    name
                )));
            }
            let obj = columns
                .get_item(&name)
                .map_err(|_| PyValueError::new_err(format!("column '{}' missing", name)))?
                .unwrap_or_else(|| py.None().into_bound(py));
            by_pos[pos] = Some(extract_column_values(&obj)?);
        }
        if by_pos.iter().all(|c| c.is_none()) {
            return Err(PyValueError::new_err("columns dict is empty"));
        }
        let nrows = by_pos
            .iter()
            .find_map(|c| c.as_ref().map(|v| v.len()))
            .unwrap_or(0);
        for (i, c) in by_pos.iter().enumerate() {
            if let Some(vals) = c {
                if vals.len() != nrows {
                    return Err(PyValueError::new_err(format!(
                        "column '{}' has {} rows, expected {}",
                        schema_cols[i],
                        vals.len(),
                        nrows
                    )));
                }
            }
        }
        if nrows == 0 {
            return Ok(0);
        }
        // 转置成 schema 全宽行: 缺失列 = NULL (自增 PK 的 NULL 在批量路径
        // 由引擎填 auto id; 逐列消费避免整列 clone)。
        let ncols = by_pos.len();
        let mut rows: Vec<Vec<MValue>> = Vec::with_capacity(nrows);
        for r in 0..nrows {
            let mut row = Vec::with_capacity(ncols);
            for c in by_pos.iter_mut() {
                row.push(match c {
                    Some(vals) => std::mem::replace(&mut vals[r], MValue::Null),
                    None => MValue::Null,
                });
            }
            rows.push(row);
        }
        py.allow_threads(move || self.db.insert_rows(table, rows).map_err(py_err))
    }

    /// Execute one INSERT once per parameter set (executemany).
    /// All rows go through a single multi-row INSERT — one WAL fsync for the
    /// whole batch. `params` is a list of per-row parameter lists.
    /// Returns the affected-row count.
    #[pyo3(signature = (sql, params))]
    fn executemany(&self, py: Python<'_>, sql: &str, params: Bound<'_, PyAny>) -> PyResult<usize> {
        let list = params
            .extract::<Vec<Bound<'_, PyAny>>>()
            .map_err(|_| PyValueError::new_err("params must be a list of parameter lists"))?;
        let mut batch: Vec<Vec<MValue>> = Vec::with_capacity(list.len());
        for row in &list {
            let vals = row
                .extract::<Vec<Bound<'_, PyAny>>>()
                .map_err(|_| PyValueError::new_err("each params item must be a list"))?;
            let mut converted = Vec::with_capacity(vals.len());
            for v in &vals {
                converted.push(py_to_mote(v)?);
            }
            batch.push(converted);
        }
        // 🔑 GIL released for the Rust-side batch execution (see run()).
        py.allow_threads(move || self.db.execute_prepared_many(sql, batch))
            .map(|n| n as usize)
            .map_err(py_err)
    }

    /// Commit a transaction begun with begin().
    #[pyo3(signature = (tx=None))]
    fn commit(&self, tx: Option<u64>) -> PyResult<()> {
        let tx = tx
            .or_else(|| *self.last_tx.lock().unwrap())
            .ok_or_else(|| {
                pyo3::exceptions::PyValueError::new_err(
                    "no transaction: pass the id returned by begin() or call begin() first",
                )
            })?;
        let r = self.db.commit_transaction(tx).map_err(py_err);
        if r.is_ok() {
            *self.last_tx.lock().unwrap() = None;
        }
        r
    }

    /// Roll back a transaction begun with begin() (no argument = the latest).
    #[pyo3(signature = (tx=None))]
    fn rollback(&self, tx: Option<u64>) -> PyResult<()> {
        let tx = tx
            .or_else(|| *self.last_tx.lock().unwrap())
            .ok_or_else(|| {
                pyo3::exceptions::PyValueError::new_err(
                    "no transaction: pass the id returned by begin() or call begin() first",
                )
            })?;
        let r = self.db.rollback_transaction(tx).map_err(py_err);
        if r.is_ok() {
            *self.last_tx.lock().unwrap() = None;
        }
        r
    }

    /// Flush buffers + fsync (durability point).
    fn checkpoint(&self) -> PyResult<()> {
        self.db.checkpoint().map_err(py_err)
    }

    /// Online backup: copy a consistent point-in-time snapshot of the whole
    /// database directory to `dest` while the database stays open. Every
    /// transaction COMMITted before the call is present in the snapshot;
    /// concurrent autocommit writes queue on the write lock for the duration.
    /// `dest` must not already exist; restore is simply
    /// `motedb.Database(dest)`.
    #[pyo3(signature = (dest))]
    fn backup_to(&self, py: Python<'_>, dest: &str) -> PyResult<()> {
        // Release the GIL for the copy — it can take seconds on large DBs and
        // blocks all write stripes server-side.
        py.allow_threads(|| self.db.backup_to(dest)).map_err(py_err)
    }

    /// 🔑 P4: pack the whole database into a single MOTESNAP file (the
    /// transport form — copy/rsync/checksum ONE file). Returns
    /// {"files": n, "bytes": n}. `compressed` selects per-file zstd.
    #[pyo3(signature = (dest, compressed=false))]
    fn export_to(&self, py: Python<'_>, dest: &str, compressed: bool) -> PyResult<PyObject> {
        let stats = py
            .allow_threads(|| self.db.export_snapshot(dest, compressed))
            .map_err(py_err)?;
        Python::with_gil(|py| -> PyResult<PyObject> {
            let dict = pyo3::types::PyDict::new_bound(py);
            dict.set_item("files", stats.entries)?;
            dict.set_item("bytes", stats.stored_bytes)?;
            Ok(dict.into())
        })
    }

    /// Operational self-check: list of {"name", "status", "detail"} dicts
    /// plus a "verdict" ("PASS" | "WARN" | "FAIL").
    fn doctor(&self) -> PyResult<PyObject> {
        let report = self.db.doctor();
        Python::with_gil(|py| -> PyResult<PyObject> {
            let list = pyo3::types::PyList::empty_bound(py);
            for c in &report.checks {
                let dict = pyo3::types::PyDict::new_bound(py);
                dict.set_item("name", &c.name)?;
                dict.set_item("status", c.status.label())?;
                dict.set_item("detail", &c.detail)?;
                list.append(dict)?;
            }
            let out = pyo3::types::PyDict::new_bound(py);
            out.set_item("verdict", report.worst().label())?;
            out.set_item("checks", list)?;
            Ok(out.into_any().unbind())
        })
    }

    /// Reclaim disk space (full compaction).
    fn vacuum(&self) -> PyResult<()> {
        self.db.vacuum().map_err(py_err)
    }

    /// Import an MCAP robotics bag: one table per topic with
    /// `_uid PK, log_time, publish_time, data BLOB` (+ any columns the
    /// `decode` callback returns). `decode: {topic: callable}` receives
    /// `(log_time_ns: int, raw: bytes)` and returns a dict of extra columns
    /// (values: int/float/str/bytes/list[float]) — ROS2 CDR/protobuf
    /// decoding stays at the Python boundary.
    ///
    /// `migrate_legacy_tables=True` (0.18.8): a topic table that a release
    /// before 0.18.8 made is rebuilt in place, keeping every row, instead of
    /// being refused. The rows are copied twice — time, and twice the disk in
    /// between. The summary's `migrated_tables` lists what was rebuilt.
    #[pyo3(signature = (path, *, include=None, exclude=None, prefix="topic", decode=None, migrate_legacy_tables=false))]
    fn import_mcap(
        &self,
        py: Python<'_>,
        path: &str,
        include: Option<Vec<String>>,
        exclude: Option<Vec<String>>,
        prefix: &str,
        decode: Option<pyo3::Bound<'_, PyAny>>,
        migrate_legacy_tables: bool,
    ) -> PyResult<PyObject> {
        self.db
            .execute("SELECT 1")
            .map_err(py_err)? // ensure_open side effect
            .materialize()
            .map_err(py_err)?;
        let mut hooks: Vec<(String, pyo3::Bound<'_, PyAny>)> = Vec::new();
        if let Some(d) = &decode {
            let dict = d
                .downcast::<pyo3::types::PyDict>()
                .map_err(|_| PyValueError::new_err("decode must be a {topic: callable} dict"))?;
            for (k, v) in dict.iter() {
                let topic: String = k.extract()?;
                hooks.push((topic, v.clone()));
            }
        }
        let has_hooks = !hooks.is_empty();
        let mut current_txn: Option<(String, pyo3::Bound<'_, PyAny>)> = None;
        let mut hook_fn = move |topic: &str,
                                log_time: u64,
                                raw: &[u8]|
              -> Vec<(String, motedb_core::types::Value)> {
            // Bind the matching callback (exact topic match; first call wins).
            if current_txn.is_none() {
                current_txn = hooks.iter().find(|(t, _)| t == topic).cloned();
            }
            let Some((_, cb)) = &current_txn else {
                return Vec::new();
            };
            let out: pyo3::PyObject = Python::with_gil(|py| {
                let raw_b = pyo3::types::PyBytes::new_bound(py, raw);
                match cb.call((log_time, raw_b), None) {
                    Ok(v) => v.into_any().unbind(),
                    Err(e) => {
                        e.print(py);
                        py.None()
                    }
                }
            });
            Python::with_gil(|py| -> Vec<(String, motedb_core::types::Value)> {
                let bound = out.into_bound(py);
                let dict = match bound.downcast::<pyo3::types::PyDict>() {
                    Ok(d) => d,
                    Err(_) => return Vec::new(),
                };
                let mut cols = Vec::new();
                for (k, v) in dict.iter() {
                    let name: String = match k.extract() {
                        Ok(n) => n,
                        Err(_) => continue,
                    };
                    if let Some(val) = py_to_mote(&v).ok() {
                        cols.push((name, val));
                    }
                }
                cols
            })
        };

        let opts = motedb_core::mcap_import::McapImportOptions {
            prefix: prefix.to_string(),
            include: include.unwrap_or_default(),
            exclude: exclude.unwrap_or_default(),
            migrate_legacy_tables,
            ..Default::default()
        };
        // No decode hooks → the whole import runs GIL-free; with hooks the
        // callback re-acquires the GIL per message, so keep it held throughout.
        let summary = if has_hooks {
            motedb_core::mcap_import::import_mcap_file(
                &self.db,
                std::path::Path::new(path),
                &opts,
                &mut hook_fn,
            )
            .map_err(py_err)?
        } else {
            py.allow_threads(|| {
                let mut noop =
                    |_: &str, _: u64, _: &[u8]| -> Vec<(String, motedb_core::types::Value)> {
                        Vec::new()
                    };
                motedb_core::mcap_import::import_mcap_file(
                    &self.db,
                    std::path::Path::new(path),
                    &opts,
                    &mut noop,
                )
            })
            .map_err(py_err)?
        };

        let out = pyo3::types::PyDict::new_bound(py);
        let topics = pyo3::types::PyList::empty_bound(py);
        for (topic, table, rows) in &summary.topics {
            let d = pyo3::types::PyDict::new_bound(py);
            d.set_item("topic", topic).ok();
            d.set_item("table", table).ok();
            d.set_item("rows", rows).ok();
            topics.append(d).ok();
        }
        out.set_item("topics", topics).ok();
        out.set_item("filtered_out", summary.filtered_out).ok();
        out.set_item("migrated_tables", summary.migrated_tables).ok();
        out.set_item("resumed_migrations", summary.resumed_migrations).ok();
        Ok(out.into_any().unbind())
    }

    /// Close the database (also happens on GC/drop).
    fn close(&self) -> PyResult<()> {
        self.db.close().map_err(py_err)
    }

    fn __repr__(&self) -> String {
        "MoteDB::Database".to_string()
    }
}

impl PyDatabase {
    fn run(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<Bound<'_, PyAny>>,
    ) -> PyResult<motedb_core::QueryResult> {
        // 🔑 Release the GIL for the whole Rust-side execution (params are
        // converted to Rust values first; the result converts back after).
        // Holding it serialized all DB calls across threads — a tight reader
        // loop starved a concurrent writer down to ~66 rows/s (vs 322 solo).
        let streaming = match params {
            None => py.allow_threads(|| self.db.execute(sql)).map_err(py_err)?,
            Some(p) => {
                let list = p
                    .extract::<Vec<Bound<'_, PyAny>>>()
                    .map_err(|_| PyValueError::new_err("params must be a list"))?;
                let vals: Vec<MValue> =
                    list.iter().map(py_to_mote).collect::<PyResult<Vec<_>>>()?;
                py.allow_threads(move || self.db.execute_prepared(sql, vals))
                    .map_err(py_err)?
            }
        };
        streaming.materialize().map_err(py_err)
    }
}

/// 🔑 P4: unpack a MOTESNAP snapshot into a fresh directory. Open it
/// afterwards with `motedb.Database(dest_dir)`.
#[pyfunction]
fn import_snapshot(src: &str, dest_dir: &str) -> PyResult<()> {
    // The core MoteDB static (unpack only) — open with Database(dest_dir).
    motedb_core::MoteDB::import_snapshot(std::path::Path::new(src), std::path::Path::new(dest_dir))
        .map(|_| ())
        .map_err(py_err)
}

#[pymodule]
fn _native(m: &Bound<'_, PyModule>) -> PyResult<()> {
    // `Database` is the primary entry point — expose it under that name;
    // PyDatabase remains importable for introspection.
    m.add_class::<PyDatabase>()?;
    m.add("Database", m.getattr("PyDatabase")?)?;
    m.add("__version__", env!("CARGO_PKG_VERSION"))?;
    m.add_function(pyo3::wrap_pyfunction!(import_snapshot, m)?)?;
    Ok(())
}
