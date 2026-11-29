use anyhow::Context;
use bench_suite_collect_results::BenchSuiteCollect;
use polars::prelude::*;
// polars 0.55's prelude exports PolarsContext, whose context()/with_context()
// on PolarsResult make every anyhow .context() on a polars result ambiguous.
// An explicit import shadows the glob's, leaving only anyhow's in scope.
#[allow(unused_imports)]
use anyhow::Context as PolarsContext;
use std::collections::HashMap;
use std::sync::LazyLock;
use string_intern::Intern;

#[derive(Default)]
pub struct BenchSuiteCollectSystemLoad {
    tables: HashMap<Intern, LazyFrame>,
}

impl BenchSuiteCollectSystemLoad {
    #[must_use]
    pub fn boxed() -> Box<dyn BenchSuiteCollect> {
        Box::new(Self::default())
    }
}

fn transform_sadf(lf: LazyFrame) -> LazyFrame {
    lf.with_column(col("timestamp").str().to_datetime(
        Some(TimeUnit::Milliseconds),
        Some(TimeZone::UTC),
        StrptimeOptions {
            format: Some("%Y-%m-%d %H:%M:%S".into()),
            exact: false,
            ..Default::default()
        },
        lit("raise"),
    ))
    .select([all().exclude_cols(["hostname", "interval"]).as_expr()])
}

impl BenchSuiteCollectSystemLoad {
    fn drop_cols(&mut self, table: Intern, columns: impl IntoVec<PlSmallStr>) {
        if let Some(v) = self.tables.get_mut(&table) {
            let tmp = core::mem::take(v);
            *v = tmp.select([all().exclude_cols(columns).as_expr()]);
        }
    }
}

static DROP_VALS: LazyLock<Vec<(Intern, Vec<&'static str>)>> = LazyLock::new(|| {
    vec![
        (Intern::from_static("cpu_all_cores_sadf"), vec!["%idle"]),
        (Intern::from_static("cpu_sadf"), vec!["%idle"]),
        (
            Intern::from_static("memory_sadf"),
            vec!["%memused", "%commit"],
        ),
    ]
});

/// Codes for the non-numeric `INTR` values written by newer sysstat.
///
/// Older sysstat wrote `INTR` as an integer, with `-1` for the all-IRQ sum.
/// Newer versions write `sum` and also report the kernel's named interrupts
/// (`NMI`, `TLB`, ...) from `/proc/interrupts`. Keeping the column Int64 keeps
/// new runs compatible with shards collected from the old format, so `sum`
/// keeps `-1` and each name gets a fixed negative code. These codes are stored
/// in collected data: only append, never reorder.
const NAMED_INTERRUPTS: &[(&str, i64)] = &[
    ("sum", -1),
    ("NMI", -2),
    ("LOC", -3),
    ("SPU", -4),
    ("PMI", -5),
    ("IWI", -6),
    ("RTR", -7),
    ("RES", -8),
    ("CAL", -9),
    ("TLB", -10),
    ("TRM", -11),
    ("THR", -12),
    ("DFR", -13),
    ("MCE", -14),
    ("MCP", -15),
    ("ERR", -16),
    ("MIS", -17),
    ("PIN", -18),
    ("NPI", -19),
    ("PIW", -20),
    ("VPMI", -21),
];

fn interrupt_code(name: &str) -> anyhow::Result<i64> {
    if let Ok(v) = name.parse::<i64>() {
        return Ok(v);
    }
    NAMED_INTERRUPTS
        .iter()
        .find(|(n, _)| *n == name)
        .map(|(_, c)| *c)
        .ok_or_else(|| {
            anyhow::anyhow!("unknown interrupt name {name:?}; add it to NAMED_INTERRUPTS")
        })
}

/// Normalizes newer sysstat's `interrupts.sadf` to the older schema: `INTR`
/// becomes Int64 (see [`NAMED_INTERRUPTS`]) and the value column `CPU*` is
/// renamed back to `intr/s`. Old-format frames pass through unchanged.
fn normalize_interrupts(mut df: DataFrame) -> anyhow::Result<DataFrame> {
    if df.get_column_names().iter().any(|c| c.as_str() == "CPU*") {
        df.rename("CPU*", "intr/s".into())?;
    }
    let intr = df.column("INTR")?;
    if intr.dtype() == &DataType::String {
        let codes = intr
            .str()?
            .iter()
            .map(|v| v.map(interrupt_code).transpose())
            .collect::<anyhow::Result<Int64Chunked>>()?;
        df.with_column(codes.with_name("INTR".into()).into_column())?;
    }
    Ok(df)
}

static ALL_CPU_NAME: LazyLock<Intern> = LazyLock::new(|| Intern::from_static("cpu_all_cores_sadf"));

impl BenchSuiteCollect for BenchSuiteCollectSystemLoad {
    fn process_file(
        &mut self,
        _: &bench_suite_types::BenchSuiteRun,
        file: &mut dyn bench_suite_collect_results::FileInfoInterface,
    ) -> anyhow::Result<()> {
        let (table_name, parse_options) = if file.name() == "cpu_data.csv" {
            (Intern::from_static("cpu_sadf"), CsvParseOptions::default())
        } else if let Some(stem) = file.name().strip_suffix(".sadf") {
            let tmp_name = format!("{stem}_sadf");
            (
                Intern::new(tmp_name),
                CsvParseOptions::default().with_separator(b';'),
            )
        } else {
            return Ok(());
        };

        if self.tables.contains_key(&table_name) {
            return Err(anyhow::anyhow!("Duplicate {} files", file.name()));
        }

        let bytes = file.content_bytes()?;
        // sadf -d header line starts with "# ", strip it so Polars reads it as a normal header
        let bytes = bytes.strip_prefix(b"# ").unwrap_or(bytes);

        let cursor = std::io::Cursor::new(bytes);

        let df = CsvReadOptions::default()
            .with_has_header(true)
            .with_parse_options(parse_options)
            .into_reader_with_file_handle(cursor)
            .finish()
            .with_context(|| format!("Failed to parse {}", file.name()))?;

        let df = if table_name == Intern::from_static("interrupts_sadf") {
            normalize_interrupts(df)
                .with_context(|| format!("Failed to normalize {}", file.name()))?
        } else {
            df
        };

        // Find %idle[...] column to rename lazily
        let idle_col = df
            .get_column_names()
            .into_iter()
            .find(|c| c.starts_with("%idle["))
            .map(PlSmallStr::to_string);

        let mut lf = df.lazy();
        if let Some(col_name) = idle_col {
            lf = lf.rename([col_name], ["%idle"], true);
        }

        self.tables
            .insert(table_name, transform_sadf(lf).collect()?.lazy());

        Ok(())
    }

    fn get_result(
        mut self: Box<Self>,
        _: &bench_suite_types::BenchSuiteRun,
    ) -> anyhow::Result<Vec<(Intern, LazyFrame)>> {
        for (name, cols) in DROP_VALS.iter() {
            self.drop_cols(*name, cols.iter().copied());
        }
        if let Some(v) = self.tables.get_mut(&ALL_CPU_NAME) {
            let tmp = core::mem::take(v);
            *v = tmp.filter(col("CPU").neq(lit(-1)));
        }
        Ok(self.tables.into_iter().collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(text: &str) -> DataFrame {
        let bytes = text.as_bytes();
        let bytes = bytes.strip_prefix(b"# ").unwrap_or(bytes);
        CsvReadOptions::default()
            .with_has_header(true)
            .with_parse_options(CsvParseOptions::default().with_separator(b';'))
            .into_reader_with_file_handle(std::io::Cursor::new(bytes))
            .finish()
            .unwrap()
    }

    const OLD: &str = "# hostname;interval;timestamp;INTR;intr/s\n\
        brazil;1;2026-09-20 07:43:37 UTC;-1;5160.00\n\
        brazil;1;2026-09-20 07:43:37 UTC;0;0.00\n";
    const NEW: &str = "# hostname;interval;timestamp;INTR;CPU*\n\
        brazil;1;2026-11-12 08:22:16 UTC;sum;4652.00\n\
        brazil;1;2026-11-12 08:22:16 UTC;8;0.00\n\
        brazil;1;2026-11-12 08:22:16 UTC;TLB;8.00\n";

    #[test]
    fn old_and_new_formats_stack() {
        let mut old = normalize_interrupts(parse(OLD)).unwrap();
        let new = normalize_interrupts(parse(NEW)).unwrap();
        assert_eq!(old.schema(), new.schema());
        let intr: Vec<_> = new
            .column("INTR")
            .unwrap()
            .i64()
            .unwrap()
            .into_no_null_iter()
            .collect();
        assert_eq!(intr, [-1, 8, -10]);
        old.vstack_mut(&new).unwrap();
    }

    #[test]
    fn unknown_name_errors() {
        let bad = NEW.replace("TLB", "ZZZ");
        let err = normalize_interrupts(parse(&bad)).unwrap_err();
        assert!(format!("{err:#}").contains("ZZZ"));
    }
}
