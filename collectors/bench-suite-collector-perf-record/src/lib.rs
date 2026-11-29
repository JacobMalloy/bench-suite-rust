use anyhow::{Context, anyhow};
use bench_suite_collect_results::{BenchSuiteCollect, FileInfoInterface};
use polars::prelude::*;
// polars 0.55's prelude exports PolarsContext, whose context()/with_context()
// on PolarsResult make every anyhow .context() on a polars result ambiguous.
// An explicit import shadows the glob's, leaving only anyhow's in scope.
#[allow(unused_imports)]
use anyhow::Context as PolarsContext;
use regex::Regex;
use serde::Deserialize;
use std::collections::HashMap;
use std::sync::LazyLock;
use string_intern::Intern;

/// Matches one sample line exactly as `PerfRecord._script_dump` renders it
/// (see `utils/setup.py`), regardless of the `-F` field order that was
/// requested - `perf script` lays every sample out in one fixed order of its
/// own, `-F` only selects which of these pieces are present at all:
///
/// ```text
/// <comm> <pid>/<tid> [<cpu>] <time>: <event>: [<addr> <data_src>] <ip> <sym>+0x<off>|[unknown] (<dso>)
///   <srcline>                                                                         <- own line, optional
/// ```
///
/// Every column is padded to the widest value *anywhere in the file* for
/// human readability, so leading/inter-field whitespace carries no meaning
/// and can never be used to find a field boundary - hence matching on shape
/// (an integer here, a bracketed number there, a trailing hex address) and
/// never on a fixed width or exact spacing. `comm` and a resolved symbol can
/// both legitimately contain spaces (e.g. "GC Thread#0", or a template
/// instantiation with comma-separated arguments), which is exactly why this
/// anchors the *dso* group at the end of the line and works inward from
/// there rather than splitting on whitespace naively.
///
/// `pid`, `tid` and `cpu` are all matched as signed, because perf writes
/// -1 for any of them it could not resolve (with `comm` rendered as ":-1"),
/// and a sample it could not attribute is still a sample that happened -
/// see `parse_task_id`. Matching `cpu` as unsigned would be worse than a
/// parse error: the line would fall through to the continuation branch
/// below and be silently absorbed as the *previous* sample's srcline.
///
/// `addr`/`data_src` appear only when the run's `PerfRecord` had `data=True`
/// (`-d`), and only as this exact pair. This does not yet handle
/// `phys_data`/branch-stack fields (`--phys-data`/`branch`), which land in
/// different positions in the line - a run using those needs this regex
/// extended first, and will fail loudly (a `captures()` miss becomes a parse
/// error, not silently wrong data) rather than mis-parse.
///
/// A line that fails to match this pattern at all is a `srcline` line
/// continuing the *previous* sample, never a sample of its own - `srcline`
/// has no field capture here because it is never on the sample's own line.
static SAMPLE_LINE_REGEX: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r"(?x)
        ^\s*
        (?P<comm>.*?)\s*
        (?P<pid>-?\d+)/(?P<tid>-?\d+)\s+
        \[(?P<cpu>-?\d+)\]\s+
        (?P<time>\d+\.\d+):\s+
        (?P<event>.+):\s+
        (?:(?P<addr>[0-9a-f]+)\s+(?P<data_src>.*?)\s+)?
        (?P<ip>[0-9a-f]+)\s+
        (?P<symrest>.*?)\s+
        \((?P<dso>[^()]*)\)\s*$
        ",
    )
    .expect("SAMPLE_LINE_REGEX is a fixed pattern")
});

/// Splits a resolved `<sym>+0x<offset>` into its parts; `[unknown]` (or
/// anything else without a `+0x` suffix - perf never omits it for a symbol
/// it actually resolved) has no match, meaning "unresolved".
static SYMOFF_REGEX: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"^(?P<sym>.*)\+0x(?P<off>[0-9a-f]+)$").expect("SYMOFF_REGEX is a fixed pattern")
});

/// Splits a trailing BRANCH STACK off a sample line, for runs that set
/// `perf_record_branch` (`--branch-filter`, which adds `brstacksym` to the
/// dumped fields). `perf script` appends the stack to the END of the sample
/// line, after the `(<dso>)` that `SAMPLE_LINE_REGEX` anchors on, so such a
/// line does not match that pattern at all and is a hard parse error without
/// this.
///
/// Deliberately a SEPARATE pass rather than an extra optional group on
/// `SAMPLE_LINE_REGEX`: splitting first and then running that pattern
/// UNCHANGED on the head means every run recorded without branch sampling
/// parses byte-for-byte as it always did, so adding this costs no
/// re-collection of the existing stores.
///
/// `head` is greedy to the LAST `)` on the line, and each stack entry is
/// `<from>/<to>/<flags...>` -- at least two slashes, and NO parentheses. The
/// paren exclusion is what keeps this from mis-anchoring: a plain line ending
/// in `(<dso>)` leaves `head` covering the whole line and no tail to match, so
/// it falls through to the ordinary parse. The cost of that conservatism is
/// that a C++ branch symbol containing parentheses -- `foo(int)+0x10` -- fails
/// LOUDLY here instead of being mis-parsed, which is the same trade the rest
/// of this file makes.
static BRSTACK_TAIL_REGEX: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r"(?x)
        ^
        (?P<head>.*\))
        (?P<tail>(?:\s+[^\s()]+/[^\s()]+/[^\s()]*)+)
        \s*$
        ",
    )
    .expect("BRSTACK_TAIL_REGEX is a fixed pattern")
});

/// Written once by `PerfRecord.__enter__` (`utils/setup.py`) as
/// `time.time()` and `time.monotonic()` read back to back. Every sample's
/// `time` column is on the same clock as `time.monotonic()` (both are
/// `CLOCK_MONOTONIC` - the only clock hardware/PEBS events can use at all,
/// see `PerfRecord`'s docstring for why), so wall clock for a sample is
/// `realtime_epoch + (sample_time - monotonic_seconds)`.
#[derive(Deserialize)]
struct ClockOffset {
    realtime_epoch: f64,
    monotonic_seconds: f64,
}

/// One entry per distinct instruction address seen in this run.  A resolved
/// symbol always carries `symbol_offset` (0 included - perf never omits it),
/// so `symbol.is_none()` is exactly the `[unknown]` case.
struct SymbolInfo {
    symbol: Option<String>,
    symbol_offset: Option<u64>,
    dso: String,
    srcline: Option<String>,
}

#[derive(Default)]
struct ParsedSamples {
    comm: Vec<String>,
    // perf writes -1 for a pid/tid/cpu it could not attribute the sample to
    // -- a kernel sample whose task had already exited, most often, which
    // also renders `comm` as the placeholder ":-1". That is "unknown", not a
    // task numbered -1, so it is kept as null rather than parsed into the
    // unsigned id it is not. These are rare (tens of lines in a file of
    // hundreds of thousands) but they are spread across whole benchmark
    // classes, so treating one as a hard parse error loses entire runs.
    pid: Vec<Option<u64>>,
    tid: Vec<Option<u64>>,
    cpu: Vec<Option<u32>>,
    time: Vec<f64>,
    event: Vec<String>,
    ip: Vec<u64>,
    // The `--branch-filter` field, present only when the run set
    // `perf_record_branch`. Kept as the raw string perf renders -- a
    // space-separated chain of `<from>/<to>/<mispred>/<predicted>/<in_tx>/
    // <abort>/<cycles>/<type>` entries, most recent branch first -- and left
    // for the consumer to split, exactly as `data_src` is. Null throughout on
    // every run without branch sampling, so those runs and these concat into
    // one table.
    brstacksym: Vec<Option<String>>,
    // The `-d` fields, present only when the run's `PerfRecord` had
    // `data=True`. Null throughout otherwise, rather than absent columns, so
    // that runs with and without them concat into one table. `data_src` is
    // kept exactly as perf renders it, which is its raw integer value
    // followed by the decoded form -- e.g.
    // `5080022 |OP LOAD|LVL L3 hit|SNP None|TLB L1 or L2 hit|LCK No`. Both
    // halves are preserved because that string packs several independent
    // fields (op, level, snoop, TLB, lock) and which of them a consumer wants
    // is not knowable here; the decoded part starts at the first space.
    addr: Vec<Option<u64>>,
    data_src: Vec<Option<String>>,
    // ip -> its (stable, deterministic within one run) resolution. Kept
    // separate from the sample rows above so the same libjvm.so function
    // hit by thousands of samples is stored once, not once per sample.
    symbols: HashMap<u64, SymbolInfo>,
}

fn parse_hex_u64(text: &str, what: &str) -> anyhow::Result<u64> {
    u64::from_str_radix(text, 16).with_context(|| format!("Failed to parse {what} {text:?} as hex"))
}

/// Parses a pid/tid/cpu, mapping perf's negative "unknown" placeholder to
/// `None`. Parsing through `i64` first, rather than testing for the literal
/// "-1", keeps any other negative perf might use in the same bucket instead
/// of turning it into a hard error; a value too large for the unsigned
/// target is still an error, since that is a layout change, not a
/// placeholder.
fn parse_task_id<T>(text: &str, what: &str) -> anyhow::Result<Option<T>>
where
    T: TryFrom<i64>,
{
    let raw: i64 = text
        .parse()
        .with_context(|| format!("Failed to parse {what} {text:?}"))?;
    if raw < 0 {
        return Ok(None);
    }
    T::try_from(raw)
        .map(Some)
        .map_err(|_| anyhow!("Failed to parse {what} {text:?}: out of range"))
}

/// Parses a whole `perf_record_symbols.txt`. Fails the file - not just the
/// one line - on the first line that is neither a sample nor a continuation
/// of the sample right before it, since that means this parser's
/// understanding of perf's layout (see `SAMPLE_LINE_REGEX`) no longer
/// matches what actually got written, and everything downstream of that
/// point cannot be trusted either.
/// Would this line parse as a sample, under the run's branch setting?
fn is_sample_line(line: &str, branch: bool) -> bool {
    let head = if branch {
        BRSTACK_TAIL_REGEX.captures(line).map_or(line, |c| {
            c.name("head").expect("head is not optional").as_str()
        })
    } else {
        line
    };
    SAMPLE_LINE_REGEX.is_match(head)
}

fn parse_symbols_txt(content: &str, branch: bool) -> anyhow::Result<ParsedSamples> {
    let mut out = ParsedSamples::default();

    let mut lines = content.lines().peekable();
    while let Some(line) = lines.next() {
        // In branch mode the stack trails the `(<dso>)` the sample pattern
        // anchors on, so split it off first and match the head. `branch` comes
        // from the run's own `perf_record_branch`, not from guessing at the
        // line: a run without it takes the identical path it always took.
        let (line, brstack) = if branch {
            match BRSTACK_TAIL_REGEX.captures(line) {
                Some(c) => (
                    c.name("head").expect("head is not optional").as_str(),
                    Some(c["tail"].trim().to_string()),
                ),
                None => (line, None),
            }
        } else {
            (line, None)
        };

        let Some(caps) = SAMPLE_LINE_REGEX.captures(line) else {
            return Err(anyhow!(
                "perf_record_symbols.txt: line is neither a sample nor a continuation \
                 of the previous one (perf's output layout may have changed): {line:?}"
            ));
        };

        let ip = parse_hex_u64(&caps["ip"], "ip")?;

        out.comm.push(caps["comm"].to_string());
        out.pid.push(parse_task_id(&caps["pid"], "pid")?);
        out.tid.push(parse_task_id(&caps["tid"], "tid")?);
        out.cpu.push(parse_task_id(&caps["cpu"], "cpu")?);
        out.time
            .push(caps["time"].parse().context("Failed to parse time")?);
        out.event.push(caps["event"].to_string());
        out.ip.push(ip);
        // Both come from one optional group, so they are either both there or
        // both absent -- but they are read independently anyway, so a future
        // perf that emits only one does not silently shift the other.
        out.addr.push(
            caps.name("addr")
                .map(|m| parse_hex_u64(m.as_str(), "data address"))
                .transpose()?,
        );
        out.data_src
            .push(caps.name("data_src").map(|m| m.as_str().to_string()));
        out.brstacksym.push(brstack);

        // The srcline continuation, if there is one, has to be consumed here
        // regardless of whether this ip's resolution is cached below already
        // - otherwise it would be mistaken for an orphan continuation or for
        // the next sample when this loop comes back around.
        // The same split has to be applied to the lookahead, or in branch
        // mode every sample line would read as a non-match and be eaten as
        // the previous sample's srcline.
        let srcline = lines
            .peek()
            .filter(|next| !is_sample_line(next, branch))
            .map(|s| s.trim().to_string());
        if srcline.is_some() {
            let _ = lines.next();
        }

        if let std::collections::hash_map::Entry::Vacant(entry) = out.symbols.entry(ip) {
            let symrest = &caps["symrest"];
            let (symbol, symbol_offset) = match SYMOFF_REGEX.captures(symrest) {
                Some(c) => (
                    Some(c["sym"].to_string()),
                    Some(parse_hex_u64(&c["off"], "symbol offset")?),
                ),
                None => (None, None),
            };
            entry.insert(SymbolInfo {
                symbol,
                symbol_offset,
                dso: caps["dso"].to_string(),
                srcline,
            });
        }
    }

    Ok(out)
}

/// Builds the `perf_record_samples` table, converting `time` (an arbitrary
/// per-boot monotonic clock, useless on its own for lining a sample up
/// against another table's wall-clock intervals like `zgc_phases`) to a real
/// `wall_time` wherever an offset was captured. A run with no offset file
/// (`clockid` explicitly disabled on `PerfRecord`) still gets every other
/// column; `wall_time` is just null throughout.
fn samples_lazyframe(
    samples: &ParsedSamples,
    offset: Option<&ClockOffset>,
) -> anyhow::Result<LazyFrame> {
    let samples_df = df![
        "comm" => &samples.comm,
        "pid" => &samples.pid,
        "tid" => &samples.tid,
        "cpu" => &samples.cpu,
        "time" => &samples.time,
        "event" => &samples.event,
        "ip" => &samples.ip,
        "addr" => &samples.addr,
        "data_src" => &samples.data_src,
        "brstacksym" => &samples.brstacksym,
    ]
    .context("Failed to create perf_record_samples DataFrame")?;

    let wall_time_expr = match offset {
        Some(o) => ((col("time") - lit(o.monotonic_seconds) + lit(o.realtime_epoch))
            * lit(1_000_000.0))
        .cast(DataType::Int64)
        .cast(DataType::Datetime(TimeUnit::Microseconds, None)),
        None => lit(NULL).cast(DataType::Datetime(TimeUnit::Microseconds, None)),
    };
    Ok(samples_df
        .lazy()
        .with_column(wall_time_expr.alias("wall_time")))
}

#[derive(Default)]
pub struct BenchSuiteCollectPerfRecord {
    samples: Option<ParsedSamples>,
    offset: Option<ClockOffset>,
}

impl BenchSuiteCollectPerfRecord {
    #[must_use]
    pub fn boxed() -> Box<dyn BenchSuiteCollect> {
        Box::new(Self::default())
    }
}

impl BenchSuiteCollect for BenchSuiteCollectPerfRecord {
    fn process_file(
        &mut self,
        run: &bench_suite_types::BenchSuiteRun,
        file: &mut dyn FileInfoInterface,
    ) -> anyhow::Result<()> {
        match file.name() {
            "perf_record_symbols.txt" => {
                if self.samples.is_some() {
                    return Err(anyhow!("Duplicate perf_record_symbols.txt files"));
                }
                let branch = run.perf_record_branch.is_some();
                self.samples = Some(parse_symbols_txt(file.content_string()?, branch)?);
            }
            "perf_record_clock_offset.json" => {
                if self.offset.is_some() {
                    return Err(anyhow!("Duplicate perf_record_clock_offset.json files"));
                }
                self.offset = Some(
                    serde_json::from_str(file.content_string()?)
                        .context("Failed to parse perf_record_clock_offset.json")?,
                );
            }
            _ => {}
        }
        Ok(())
    }

    fn get_result(
        self: Box<Self>,
        _: &bench_suite_types::BenchSuiteRun,
    ) -> anyhow::Result<Vec<(Intern, LazyFrame)>> {
        let mut rv = Vec::new();
        let BenchSuiteCollectPerfRecord { samples, offset } = *self;
        let Some(samples) = samples else {
            return Ok(rv);
        };

        rv.push((
            Intern::from_static("perf_record_samples"),
            samples_lazyframe(&samples, offset.as_ref())?,
        ));

        let ParsedSamples { symbols, .. } = samples;
        if !symbols.is_empty() {
            let mut ips = Vec::with_capacity(symbols.len());
            let mut syms: Vec<Option<String>> = Vec::with_capacity(symbols.len());
            let mut offs: Vec<Option<u64>> = Vec::with_capacity(symbols.len());
            let mut dsos = Vec::with_capacity(symbols.len());
            let mut srclines: Vec<Option<String>> = Vec::with_capacity(symbols.len());
            for (ip, info) in symbols {
                ips.push(ip);
                syms.push(info.symbol);
                offs.push(info.symbol_offset);
                dsos.push(info.dso);
                srclines.push(info.srcline);
            }
            let symbols_df = df![
                "ip" => ips,
                "symbol" => syms,
                "symbol_offset" => offs,
                "dso" => dsos,
                "srcline" => srclines,
            ]
            .context("Failed to create perf_record_symbols DataFrame")?;
            rv.push((
                Intern::from_static("perf_record_symbols"),
                symbols_df.lazy(),
            ));
        }

        Ok(rv)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn samples(content: &str) -> ParsedSamples {
        parse_symbols_txt(content, false).unwrap()
    }

    fn branch_samples(content: &str) -> ParsedSamples {
        parse_symbols_txt(content, true).unwrap()
    }

    #[test]
    fn parses_a_plain_resolved_sample_with_srcline() {
        let df = samples(
            "         swapper     0/0     [015] 5521401.553801863: cycles:ppp:  \
             ffffffff8d3b0a9d poll_idle+0x8d (/usr/lib/debug/boot/vmlinux-6.1.27)\n\
             \x20\x20bitops.h:207\n",
        );
        assert_eq!(df.comm, vec!["swapper"]);
        assert_eq!(df.pid, vec![Some(0)]);
        assert_eq!(df.tid, vec![Some(0)]);
        assert_eq!(df.cpu, vec![Some(15)]);
        assert_eq!(df.event, vec!["cycles:ppp"]);
        assert_eq!(df.ip, vec![0xffff_ffff_8d3b_0a9d]);
        let info = &df.symbols[&0xffff_ffff_8d3b_0a9d];
        assert_eq!(info.symbol.as_deref(), Some("poll_idle"));
        assert_eq!(info.symbol_offset, Some(0x8d));
        assert_eq!(info.dso, "/usr/lib/debug/boot/vmlinux-6.1.27");
        assert_eq!(info.srcline.as_deref(), Some("bitops.h:207"));
    }

    #[test]
    fn unresolved_symbol_has_no_offset_and_no_srcline() {
        let df = samples(
            "2983417/2983417 [002] 5520679.812756885: cycles:ppp:  \
             7ffff7fede90 [unknown] (/usr/lib/x86_64-linux-gnu/ld-2.31.so)\n",
        );
        let info = &df.symbols[&0x7fff_f7fe_de90];
        assert_eq!(info.symbol, None);
        assert_eq!(info.symbol_offset, None);
        assert_eq!(info.srcline, None);
    }

    #[test]
    fn addr_and_data_src_land_between_event_and_ip() {
        let df = samples(
            "         swapper     0/0     [012] 5521569.016425435: \
             cpu/event=0xd0,umask=0x81,period=2000003/ppp: ffff9a1dc1512000         \
             5080022 |OP LOAD|LVL N/A|SNP N/A|TLB N/A|LCK N/A|BLK  N/A \
             ffffffff8d3b0a9d poll_idle+0x8d (/usr/lib/debug/boot/vmlinux-6.1.27)\n",
        );
        assert_eq!(
            df.event,
            vec!["cpu/event=0xd0,umask=0x81,period=2000003/ppp"]
        );
        assert_eq!(df.ip, vec![0xffff_ffff_8d3b_0a9d]);
        // The point of -d: the address the access TOUCHED, which is what
        // separates (say) a ZGC heap object header from a CHeapBitMap livemap
        // word without depending on symbols -- the hot livemap helpers are
        // .inline.hpp and inline away.
        assert_eq!(df.addr, vec![Some(0xffff_9a1d_c151_2000)]);
        // perf prints data_src as its raw value AND its decoded form; both are
        // kept, so this is the whole token run between addr and ip.
        assert_eq!(
            df.data_src.first().unwrap().as_deref(),
            Some("5080022 |OP LOAD|LVL N/A|SNP N/A|TLB N/A|LCK N/A|BLK  N/A")
        );
    }

    #[test]
    fn a_run_without_data_sampling_leaves_addr_and_data_src_null() {
        let df = samples(
            "         swapper     0/0     [015] 5521401.553801863: cycles:ppp:  \
             ffffffff8d3b0a9d poll_idle+0x8d (/usr/lib/debug/boot/vmlinux-6.1.27)\n",
        );
        assert_eq!(df.addr, vec![None]);
        assert_eq!(df.data_src, vec![None]);
    }

    #[test]
    fn a_comm_with_spaces_does_not_break_the_pid_tid_split() {
        // G1's worker threads are named like this (ZGC's never are, but the
        // parser has to survive any comm, not just ZGC's).
        let df = samples(
            "  GC Thread#0 2983932/2983951 [004] 5521401.554133885: cycles:ppp:  \
             7ffff76efafd some_symbol+0x10 (/lib/libjvm.so)\n",
        );
        assert_eq!(df.comm, vec!["GC Thread#0"]);
        assert_eq!(df.pid, vec![Some(2_983_932)]);
        assert_eq!(df.tid, vec![Some(2_983_951)]);
    }

    #[test]
    fn a_templated_symbol_with_commas_and_parens_is_not_split_early() {
        let df = samples(
            "2983417/2983419 [004] 5520679.817622609: cycles:ppp:  \
             7ffff76efafd QuickSort::sort<Method*, int (*)(Method*, Method*)>+0x535 \
             (/lib/libjvm.so)\n",
        );
        let info = &df.symbols[&0x7fff_f76e_fafd];
        assert_eq!(
            info.symbol.as_deref(),
            Some("QuickSort::sort<Method*, int (*)(Method*, Method*)>")
        );
        assert_eq!(info.symbol_offset, Some(0x535));
        assert_eq!(info.dso, "/lib/libjvm.so");
    }

    #[test]
    fn the_same_ip_across_many_samples_is_stored_once() {
        let df = samples(
            "0/0 [000] 1.0: cycles:ppp:  aa foo+0x1 (/lib/x.so)\n\
             0/0 [001] 2.0: cycles:ppp:  aa foo+0x1 (/lib/x.so)\n\
             0/0 [002] 3.0: cycles:ppp:  aa foo+0x1 (/lib/x.so)\n",
        );
        assert_eq!(df.ip.len(), 3);
        assert_eq!(df.symbols.len(), 1);
    }

    #[test]
    fn an_orphan_continuation_line_fails_the_whole_file() {
        assert!(parse_symbols_txt("  bitops.h:207\n", false).is_err());
    }

    #[test]
    fn wall_time_is_null_without_an_offset_file() {
        let samples = samples("0/0 [000] 1.0: cycles:ppp:  aa foo+0x1 (/lib/x.so)\n");
        let df = samples_lazyframe(&samples, None)
            .unwrap()
            .collect()
            .unwrap();
        assert_eq!(df.column("wall_time").unwrap().null_count(), 1);
    }

    #[test]
    fn wall_time_converts_monotonic_to_the_captured_wall_clock() {
        let samples = samples("0/0 [000] 100.0: cycles:ppp:  aa foo+0x1 (/lib/x.so)\n");
        let offset = Some(ClockOffset {
            realtime_epoch: 1_700_000_000.0,
            monotonic_seconds: 90.0,
        });
        let df = samples_lazyframe(&samples, offset.as_ref())
            .unwrap()
            .collect()
            .unwrap();
        // sample was 10s after the offset capture on the monotonic clock, so
        // wall clock should be 10s after realtime_epoch.
        let wall = df
            .column("wall_time")
            .unwrap()
            .datetime()
            .unwrap()
            .phys
            .get(0)
            .unwrap();
        assert_eq!(wall, 1_700_000_010_000_000);
    }

    #[test]
    fn an_unattributed_sample_keeps_its_row_with_null_ids() {
        // perf could not find the task for these, so it renders comm as
        // ":-1" and tid as -1. Seen 11-17 times in files of ~300k samples
        // on chile's 2026-09-28 sweep - and before this was handled, those
        // few lines failed the whole file and cost 170 of 262 runs.
        let df = samples(
            "             :-1 3047431/-1    [009] 5544502.753297492:  \
             mem_inst_retired.all_loads/period=1000003/ppp: ffff9a1f40b28710         \
             5080022 |OP LOAD|LVL N/A|SNP N/A|TLB N/A|LCK N/A|BLK  N/A      \
             ffffffff8cd15ea7 __mod_memcg_state+0x27 (/usr/lib/debug/boot/vmlinux-6.1.27)\n\
             \x20\x20memcontrol.c:744\n",
        );
        assert_eq!(df.comm, vec![":-1"]);
        assert_eq!(df.pid, vec![Some(3_047_431)]);
        assert_eq!(df.tid, vec![None]);
        assert_eq!(df.cpu, vec![Some(9)]);
        assert_eq!(df.ip, vec![0xffff_ffff_8cd1_5ea7]);
        assert_eq!(df.addr, vec![Some(0xffff_9a1f_40b2_8710)]);
        let info = &df.symbols[&0xffff_ffff_8cd1_5ea7];
        assert_eq!(info.symbol.as_deref(), Some("__mod_memcg_state"));
        assert_eq!(info.srcline.as_deref(), Some("memcontrol.c:744"));
    }

    #[test]
    fn a_wholly_unattributed_sample_nulls_pid_tid_and_cpu_together() {
        let df = samples(
            "             :-1 -1/-1    [-1] 5544502.753297492: cycles:ppp:  \
             ffffffff8d3b0a9d poll_idle+0x8d (/usr/lib/debug/boot/vmlinux-6.1.27)\n",
        );
        assert_eq!(df.pid, vec![None]);
        assert_eq!(df.tid, vec![None]);
        assert_eq!(df.cpu, vec![None]);
        // The row is still here: an unattributed sample is a real sample.
        assert_eq!(df.ip.len(), 1);
    }

    // ----------------------------------------------------------------- branch
    // `perf script` with `--branch-filter` appends the stack to the end of the
    // sample line. These cases are written from perf's documented layout, NOT
    // from a captured run -- no run in either store has ever set
    // `perf_record_branch`, so the exact spacing still wants checking against
    // one real file before the column is trusted.

    const BR_LINE: &str = "java 2159/2171 [002] 8661.952137: 1 br_misp_retired.all_branches:pp: \
7f3a2c0b1240 Interpreter+0x1240 (/tmp/perf-2159.map) \
Interpreter+0x1240/Interpreter+0x11f0/M/-/-/4/COND \
ZBarrierSetRuntime+0x30/Interpreter+0x1240/P/-/-/7/CALL";

    #[test]
    fn branch_mode_splits_the_stack_off_and_keeps_the_sample_intact() {
        let s = branch_samples(&format!("{BR_LINE}\n"));
        assert_eq!(s.ip.len(), 1);
        assert_eq!(s.comm[0], "java");
        assert_eq!(s.pid[0], Some(2159));
        assert_eq!(s.ip[0], 0x7f3a_2c0b_1240);
        let info = &s.symbols[&0x7f3a_2c0b_1240];
        assert_eq!(info.symbol.as_deref(), Some("Interpreter"));
        assert_eq!(info.symbol_offset, Some(0x1240));
        assert_eq!(info.dso, "/tmp/perf-2159.map");
        let br = s.brstacksym[0].as_deref().expect("stack was captured");
        assert!(br.starts_with("Interpreter+0x1240/Interpreter+0x11f0/M/"));
        assert!(br.ends_with("/CALL"));
    }

    #[test]
    fn branch_mode_leaves_a_line_without_a_stack_alone() {
        // Same pattern, no trailing stack: the tail must not match, so the
        // ordinary parse runs and brstacksym is null.
        let line = "java 2159/2171 [002] 8661.952137: 1 cycles:pp: \
7f3a2c0b1240 Interpreter+0x1240 (/tmp/perf-2159.map)\n";
        let s = branch_samples(line);
        assert_eq!(s.ip.len(), 1);
        assert_eq!(s.brstacksym[0], None);
        assert_eq!(s.symbols[&0x7f3a_2c0b_1240].dso, "/tmp/perf-2159.map");
    }

    #[test]
    fn a_plain_run_is_parsed_identically_with_the_flag_off() {
        // The backward-compatibility guarantee: the flag off takes the old
        // path, and a dso path full of slashes is never mistaken for a stack.
        let line = "java 2159/2171 [002] 8661.952137: 1 cycles:pp: \
7f3a2c0b1240 _ZN7ZBarrier4markEv+0x10 (/usr/lib/jvm/lib/server/libjvm.so)\n";
        let off = samples(line);
        let on = branch_samples(line);
        assert_eq!(off.ip, on.ip);
        assert_eq!(off.brstacksym, on.brstacksym);
        assert_eq!(off.brstacksym[0], None);
        assert_eq!(
            off.symbols[&0x7f3a_2c0b_1240].dso,
            "/usr/lib/jvm/lib/server/libjvm.so"
        );
    }

    #[test]
    fn a_stack_entry_with_parentheses_fails_loudly_rather_than_mis_parsing() {
        // A C++ branch symbol with an argument list is outside what the tail
        // pattern allows, on purpose -- the head would otherwise run past the
        // dso. It must error, not silently shift the columns.
        let line = "java 2159/2171 [002] 8661.952137: 1 br_misp_retired.all_branches:pp: \
7f3a2c0b1240 Interpreter+0x1240 (/tmp/perf-2159.map) \
ZBarrier::mark(oopDesc**)+0x10/Interpreter+0x11f0/M/-/-/4/COND\n";
        assert!(parse_symbols_txt(line, true).is_err());
    }
}
