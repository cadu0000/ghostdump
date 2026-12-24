use ghostdump::cli::{
    Args, CheckArgs, Command, DialectArg, EstimateArgs, ExitStatus, InitArgs, MIN_SECRET_BYTES,
    PersonsArgs, SecretError, SecretLength, check_secret, secret_from_file,
};
use ghostdump::engine::config::{CompiledConfig, Config, fold_case};
use ghostdump::engine::estimate::Observations;
use ghostdump::engine::mask::Utility;
use ghostdump::engine::persons::{PersonKey, key_rules};
use ghostdump::engine::{AnonymizerEngine, RunOptions, RunReport};
use ghostdump::inventory::{read_tables, starting_rules};
use ghostdump::io::{InputSource, OutputSource};
use ghostdump::parser::{SqlDialect, detect_dialect};

use clap::parser::ValueSource;
use clap::{CommandFactory, FromArgMatches};
use indicatif::{ProgressBar, ProgressStyle};
use log::{Level, LevelFilter, debug, error, info, warn};
use std::borrow::Cow;
use std::collections::BTreeMap;
use std::io::{self, BufRead, BufReader, Read, Write};
use std::path::Path;
use std::process::ExitCode;
use std::time::{Duration, Instant};

// With glibc's allocator, the threads of --threads end up sharing the main
// thread's arena and wait on its lock (see docs/benchmarks.md).
#[global_allocator]
static ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

/// Why a run stopped: its exit status, and the message for the user.
struct Failure(ExitStatus, String);

impl Failure {
    fn io(context: &str, error: io::Error) -> Self {
        Failure(ExitStatus::Io, format!("{context}: {error}"))
    }
}

// Every message goes to stderr: stdout may carry the sanitized dump.
fn main() -> ExitCode {
    let matches = match Args::command().try_get_matches() {
        Ok(matches) => matches,
        Err(e) if e.use_stderr() => {
            let _ = e.print();
            return ExitCode::from(ExitStatus::Usage as u8);
        }
        // --help and --version.
        Err(e) => e.exit(),
    };
    let args = Args::from_arg_matches(&matches).unwrap_or_else(|e| e.exit());
    init_logger(args.verbose);

    let secret_on_command_line = matches.value_source("secret") == Some(ValueSource::CommandLine);
    let result = match &args.command {
        Some(Command::Check(check)) => run_check(check),
        Some(Command::Init(init)) => run_init(init),
        Some(Command::Estimate(estimate)) => run_estimate(estimate),
        Some(Command::Persons(persons)) => run_persons(persons),
        None => run(&args, secret_on_command_line),
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(Failure(status, message)) => {
            error!("{message}");
            ExitCode::from(status as u8)
        }
    }
}

fn run(args: &Args, secret_on_command_line: bool) -> Result<(), Failure> {
    info!("Starting GhostDump...");
    if secret_on_command_line {
        warn!(
            "the secret given with -s can be read by other users of this machine in the \
             process list, and stays in the shell history. Use --secret-file or \
             GHOSTDUMP_SECRET."
        );
    }

    let config = match &args.config {
        Some(path) => load_rules(path, args.experimental_f64_sampler)?,
        None => {
            info!(
                "No rules (-c) provided. GhostDump will perform an exact copy of the original data."
            );
            CompiledConfig::empty()
        }
    };

    let secret = if config.uses_secret() {
        resolve_secret(args)?
    } else {
        String::new()
    };

    let input = InputSource::new(args.input.clone())
        .map_err(|e| Failure::io("could not open the input", e))?;
    let progress = args.progress.then(|| progress_bar(args.input.as_deref()));
    let input: Box<dyn Read> = match &progress {
        Some(bar) => Box::new(bar.wrap_read(input)),
        None => Box::new(input),
    };
    let mut input = BufReader::with_capacity(64 * 1024, input);
    let dialect = resolve_dialect(args.dialect, &mut input, config.tables.is_empty())?;
    // --dry-run writes nothing, so it does not even open the output file.
    let output_path = if args.dry_run {
        None
    } else {
        args.output.as_deref()
    };
    let (output, pending) =
        OutputSource::open(output_path).map_err(|e| Failure::io("could not open the output", e))?;
    // What an error means for an output file: it is written only at the end.
    let not_written = match &pending {
        Some(pending) => format!(" {} was not written.", pending.target().display()),
        None => String::new(),
    };
    let engine = AnonymizerEngine::new(config, secret);
    let options = RunOptions {
        dry_run: args.dry_run,
        limit: args.limit,
        max_row_bytes: args.max_row_size.saturating_mul(1024 * 1024),
        seed: args.seed,
        threads: args.threads.get(),
        ..RunOptions::new(dialect)
    };
    debug!("masking threads: {}", options.threads);

    if args.seed.is_some() {
        warn!(
            "--seed makes every random choice reproducible: anyone with the seed can recompute \
             the generated values and the noise. Use it for experiments, never on real data."
        );
    }

    if args.dry_run {
        info!("Dry-Run mode enabled. Data will be processed, but nothing will be written to disk.");
    }

    let start_time = Instant::now();
    let report = engine.process_dump(input, output, &options).map_err(|e| {
        let status = match e.kind() {
            io::ErrorKind::InvalidData => ExitStatus::Input,
            _ => ExitStatus::Io,
        };
        Failure(status, format!("{e}{not_written}"))
    })?;
    let duration = start_time.elapsed();
    if let Some(bar) = &progress {
        bar.finish_and_clear();
    }

    for rule in &report.unused_rules {
        warn!("unused rule: {rule}. Check the name: a misspelt rule leaves its column unmasked.");
    }
    if args.strict && !report.unused_rules.is_empty() {
        let written = match pending {
            Some(_) => not_written,
            None => " The output was written, but columns may be unmasked.".to_string(),
        };
        return Err(Failure(
            ExitStatus::Rules,
            format!(
                "{} rule(s) matched nothing in the input (--strict).{written}",
                report.unused_rules.len()
            ),
        ));
    }
    if args.strict && report.unmapped_values > 0 {
        let written = match pending {
            Some(_) => not_written,
            None => " The output was written, but keys may repeat.".to_string(),
        };
        return Err(Failure(
            ExitStatus::Rules,
            format!(
                "{} value(s) could not be mapped one to one by `permutation` or `unique` and \
                 got a keyed hash, which another value may share (--strict).{written}",
                report.unmapped_values
            ),
        ));
    }
    if let Some(pending) = pending {
        pending
            .commit()
            .map_err(|e| Failure::io("could not replace the output file", e))?;
    }

    log_report(&report, duration);
    Ok(())
}

/// `ghostdump check`: runs the rules over the dump without writing it,
/// and writes on stdout what they do. Nothing is written, so no secret is
/// needed: `hmac` rules run with a placeholder.
fn run_check(args: &CheckArgs) -> Result<(), Failure> {
    let config = load_rules(&args.config, true)?;
    let secret = if config.uses_secret() {
        "ghostdump check: no output is written".to_string()
    } else {
        String::new()
    };
    let (input, dialect) = open_dump(args.input.as_deref(), args.dialect)?;
    let engine = AnonymizerEngine::new(config, secret);
    let options = RunOptions {
        dry_run: true,
        max_row_bytes: args.max_row_size.saturating_mul(1024 * 1024),
        ..RunOptions::new(dialect)
    };
    let report = engine
        .process_dump(input, io::sink(), &options)
        .map_err(|e| {
            let status = match e.kind() {
                io::ErrorKind::InvalidData => ExitStatus::Input,
                _ => ExitStatus::Io,
            };
            Failure(status, format!("a run would stop: {e}"))
        })?;

    let mut masked: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
    for (table, column) in &report.applied_rules {
        masked.entry(table).or_default().push(column);
    }
    println!(
        "{} row(s) in {} data statement(s), read as {}",
        report.rows_processed,
        report.data_blocks,
        dialect_name(dialect)
    );
    for (table, columns) in &masked {
        let line = format!("masked: table `{table}`, columns {}", columns.join(", "));
        println!("{}", printable(&line));
    }
    for table in &report.copied_tables {
        println!(
            "{}",
            printable(&format!("copied as it is: table `{table}`"))
        );
    }
    for rule in &report.unused_rules {
        println!("{}", printable(&format!("unused: {rule}")));
    }
    if report.unused_rules.is_empty() {
        Ok(())
    } else {
        Err(Failure(
            ExitStatus::Rules,
            format!(
                "{} rule(s) matched nothing in the input: a misspelt rule leaves its column \
                 unmasked",
                report.unused_rules.len()
            ),
        ))
    }
}

/// `ghostdump estimate`: reads a masked dump once and writes, as CSV on
/// stdout, the statistics of its ε-LDP columns corrected for the noise.
fn run_estimate(args: &EstimateArgs) -> Result<(), Failure> {
    let config = load_rules(&args.config, true)?;
    let mut observations = Observations::new(&config, args.bins);
    let secret = if config.uses_secret() {
        "ghostdump estimate: no output is written".to_string()
    } else {
        String::new()
    };
    let (input, dialect) = open_dump(args.input.as_deref(), args.dialect)?;
    let engine = AnonymizerEngine::new(config, secret);
    let options = RunOptions {
        max_row_bytes: args.max_row_size.saturating_mul(1024 * 1024),
        ..RunOptions::new(dialect)
    };
    let report = engine
        .observe_dump(input, &options, &mut observations)
        .map_err(|e| {
            let status = match e.kind() {
                io::ErrorKind::InvalidData => ExitStatus::Input,
                _ => ExitStatus::Io,
            };
            Failure(status, format!("could not read the masked dump: {e}"))
        })?;
    info!(
        "read {} row(s) in {} data statement(s)",
        report.rows_processed, report.data_blocks
    );
    for rule in &report.unused_rules {
        warn!("{}", printable(&format!("no value to estimate for {rule}")));
    }
    for column in observations.consistent_columns() {
        warn!(
            "{}",
            printable(&format!(
                "{column} has consistent noise: equal values share their noise, and the \
                 standard errors, which assume independent noise, are too small"
            ))
        );
    }
    let unexpected = observations.unexpected_values();
    if unexpected > 0 {
        warn!(
            "{unexpected} value(s) of ε-LDP columns are not values a masked dump holds: \
             is the dump masked, and with these rules?"
        );
    }
    let mut out = io::stdout().lock();
    observations
        .write_csv(&mut out)
        .and_then(|()| out.flush())
        .map_err(|e| Failure::io("could not write the estimates", e))
}

/// `ghostdump persons`: reads a dump once more and counts the rows of each
/// person, from the column that names the person in each table, to give the
/// k of P2 and the most ε one person spends. Prints counts and names, never
/// a value.
fn run_persons(args: &PersonsArgs) -> Result<(), Failure> {
    let config = load_rules(&args.config, true)?;
    let epsilon: BTreeMap<String, f64> = config
        .guarantees()
        .into_iter()
        .map(|table| (table.table.clone(), table.epsilon_per_row()))
        .collect();

    let mut keys = Vec::with_capacity(args.keys.len());
    for key in &args.keys {
        let Some((table, column)) = key
            .rsplit_once('.')
            .filter(|(t, c)| !t.is_empty() && !c.is_empty())
        else {
            return Err(Failure(
                ExitStatus::Usage,
                format!(
                    "--key takes TABLE.COLUMN, as `users.id`: got `{}`",
                    printable(key)
                ),
            ));
        };
        keys.push(PersonKey {
            table: table.to_string(),
            column: column.to_string(),
            epsilon_per_row: epsilon.get(&fold_case(table)).copied().unwrap_or(0.0),
        });
    }
    let keyed: Vec<String> = keys.iter().map(|k| fold_case(&k.table)).collect();
    let missing: Vec<&str> = epsilon
        .iter()
        .filter(|&(table, &e)| e > 0.0 && !keyed.contains(table))
        .map(|(table, _)| table.as_str())
        .collect();
    if !missing.is_empty() {
        return Err(Failure(
            ExitStatus::Usage,
            printable(&format!(
                "the rules give ε to table(s) {} but no --key says whose their rows are: name the \
                 column that names the person in each, with the table spelt as in the rules",
                missing.join(", ")
            ))
            .into_owned(),
        ));
    }

    let (rules, mut counts) = key_rules(keys).map_err(|e| {
        Failure(
            ExitStatus::Usage,
            printable(&format!("--key: {e}")).into_owned(),
        )
    })?;
    let (input, dialect) = open_dump(args.input.as_deref(), args.dialect)?;
    let engine = AnonymizerEngine::new(rules, String::new());
    let options = RunOptions {
        max_row_bytes: args.max_row_size.saturating_mul(1024 * 1024),
        ..RunOptions::new(dialect)
    };
    let report = engine
        .observe_dump(input, &options, &mut counts)
        .map_err(|e| {
            let status = match e.kind() {
                io::ErrorKind::InvalidData => ExitStatus::Input,
                _ => ExitStatus::Io,
            };
            Failure(status, format!("could not read the dump: {e}"))
        })?;
    for rule in &report.unused_rules {
        warn!("{}", printable(&format!("no row read for the key {rule}")));
    }

    for table in counts.tables() {
        let key = &table.key;
        let line = format!(
            "table `{}`: {} row(s), {} person(s) by `{}`, at most {} row(s) per person; \
             ε = {:.4} per row, so at most {:.4} per person in this table",
            key.table,
            table.rows,
            table.persons,
            key.column,
            table.most_rows_per_person,
            key.epsilon_per_row,
            table.most_rows_per_person as f64 * key.epsilon_per_row
        );
        println!("{}", printable(&line));
        if table.null_keys > 0 {
            let line = format!(
                "table `{}`: {} row(s) with a NULL `{}` belong to no one known and are left out; \
                 if they are one person's, that person spends up to {:.4} more",
                key.table,
                table.null_keys,
                key.column,
                table.null_keys as f64 * key.epsilon_per_row
            );
            warn!("{}", printable(&line));
        }
    }
    let (most, persons) = counts.most_epsilon_per_person();
    println!(
        "per person, over these tables: ε at most {most:.4}, over {persons} person(s); \
         T releases with fresh noise spend T times that"
    );
    Ok(())
}

/// `ghostdump init`: writes a starting rules file with every table and
/// column of the dump. An existing file is never replaced: it may hold
/// rules someone wrote.
fn run_init(args: &InitArgs) -> Result<(), Failure> {
    if let Some(path) = &args.output
        && std::fs::symlink_metadata(path).is_ok()
    {
        return Err(Failure(
            ExitStatus::Usage,
            format!(
                "{} exists, and init does not replace a rules file. Remove it, or write to \
                 another path",
                path.display()
            ),
        ));
    }
    let (input, dialect) = open_dump(args.input.as_deref(), args.dialect)?;
    let tables = read_tables(
        input,
        dialect,
        args.max_row_size.saturating_mul(1024 * 1024),
    )
    .map_err(|e| {
        let status = match e.kind() {
            io::ErrorKind::InvalidData => ExitStatus::Input,
            _ => ExitStatus::Io,
        };
        Failure(status, e.to_string())
    })?;
    let source = match &args.input {
        Some(path) => format!("{} ({})", path.display(), dialect_name(dialect)),
        None => format!("stdin ({})", dialect_name(dialect)),
    };
    let rules = starting_rules(&tables, &source);

    let (mut output, pending) = OutputSource::open(args.output.as_deref())
        .map_err(|e| Failure::io("could not open the output", e))?;
    output
        .write_all(rules.as_bytes())
        .and_then(|()| output.flush())
        .map_err(|e| Failure::io("could not write the rules", e))?;
    if let Some(pending) = pending {
        pending
            .commit()
            .map_err(|e| Failure::io("could not write the rules file", e))?;
    }
    info!(
        "{} table(s) found; review every rule before use: a column without one is copied as it is",
        tables.len()
    );
    Ok(())
}

/// Opens the input dump and works out its dialect from its first lines.
fn open_dump(
    path: Option<&Path>,
    choice: DialectArg,
) -> Result<(BufReader<InputSource>, SqlDialect), Failure> {
    let input = InputSource::new(path.map(Path::to_path_buf))
        .map_err(|e| Failure::io("could not open the input", e))?;
    let mut input = BufReader::with_capacity(64 * 1024, input);
    // These subcommands write names, counts and estimates, never a value of
    // a row, so a wrong guess cannot leak one.
    let dialect = resolve_dialect(choice, &mut input, true)?;
    Ok((input, dialect))
}

fn dialect_name(dialect: SqlDialect) -> &'static str {
    match dialect {
        SqlDialect::Postgres => "PostgreSQL",
        SqlDialect::Mysql => "MySQL",
        SqlDialect::Sqlite => "SQLite",
    }
}

/// The summary of a run that succeeded: counts and speed, never values.
fn log_report(report: &RunReport, duration: Duration) {
    info!("Processing completed successfully!");
    info!("Rows processed: {}", report.rows_processed);
    info!(
        "Masked: {} field(s) in {} row(s), in {} data statement(s)",
        report.fields_masked, report.rows_masked, report.data_blocks
    );
    for (table, rows) in &report.rows_by_table {
        debug!("table `{table}`: {rows} row(s)");
    }
    info!("Total time: {:.2?}", duration);

    let seconds = duration.as_secs_f64();
    if seconds > 0.0 {
        let rows_per_sec = (report.rows_processed as f64 / seconds) as u64;
        let mib = report.bytes_read as f64 / (1024.0 * 1024.0);
        info!(
            "Speed: {} rows/second, {:.1} MiB/s ({:.1} MiB read)",
            rows_per_sec,
            mib / seconds,
            mib
        );
    }
}

/// Loads and compiles the rules: every rule is checked before any data is read.
fn load_rules(path: &Path, f64_allowed: bool) -> Result<CompiledConfig, Failure> {
    let config = Config::load_from_file(path).map_err(|e| {
        let status = if e.downcast_ref::<io::Error>().is_some() {
            ExitStatus::Io
        } else {
            ExitStatus::Rules
        };
        Failure(status, format!("could not load the rules file: {e}"))
    })?;
    let config = config.compile().map_err(|e| {
        Failure(
            ExitStatus::Rules,
            format!("invalid rule in {}: {}", path.display(), e),
        )
    })?;
    debug!(
        "loaded rules for {} table(s) from {}",
        config.tables.len(),
        path.display()
    );
    check_f64_sampler(&config, f64_allowed)?;
    log_guarantees(&config);
    log_utility(&config);
    Ok(config)
}

/// What the rules protect, one line per table. ε adds up over the rows of
/// a person and over repeated releases, which GhostDump cannot see.
/// `mechanism = "f64"` runs only with `--experimental-f64-sampler`, and
/// then with a warning.
fn check_f64_sampler(config: &CompiledConfig, allowed: bool) -> Result<(), Failure> {
    if !config.uses_f64_sampler() {
        return Ok(());
    }
    if !allowed {
        return Err(Failure(
            ExitStatus::Rules,
            "mechanism = \"f64\" is kept for experiments: its guarantee holds only while \
             rounding hides the low-order bits of floating-point noise. Use the exact sampler \
             (the default), or pass --experimental-f64-sampler to measure it"
                .to_string(),
        ));
    }
    warn!(
        "--experimental-f64-sampler: the f64 sampler's guarantee holds only while rounding \
         hides the low-order bits of floating-point noise (see \
         docs/experiments/floating-point.md). Use it for experiments, never on real data."
    );
    Ok(())
}

fn log_guarantees(config: &CompiledConfig) {
    for table in config.guarantees() {
        info!("privacy: {table}");
    }
    if config.guarantees().iter().any(|t| !t.ldp.is_empty()) {
        info!(
            "privacy: ε adds up over the rows of one person and over repeated releases \
             (see docs/guarantees.md)"
        );
    }
}

/// What each ε-LDP rule leaves of a value, one line per column, and a
/// warning when single values are mostly noise: Laplace noise wider than the
/// bounds, which `dp_laplace` adds whenever ε < √2, or randomized response
/// that replaces most values, which it does whenever ε < ln(k − 1).
fn log_utility(config: &CompiledConfig) {
    for column in config.utilities() {
        let name = format!("`{}.{}`", column.table, column.column);
        let epsilon = column.epsilon;
        if column.consistent {
            warn!(
                "{name} has consistent noise: rows with equal values get equal outputs, so \
                 the masked column keeps the sizes of the groups of equal values. Whoever \
                 knows how the column's values are distributed can match the largest groups \
                 to the most common values, whatever ε is; ε bounds what one output says \
                 about its value, not this pattern. Use it where the values are many and \
                 rarely repeated (see docs/guarantees.md)"
            );
        }
        match column.utility {
            Utility::Noise { std, width } => {
                info!(
                    "utility: {name}: noise of standard deviation {std:.2}, on bounds {width} wide"
                );
                if std > width {
                    warn!(
                        "the noise of {name} (standard deviation {std:.2}) is wider than its \
                         bounds ({width}) at ε = {epsilon:.4}: single values are mostly noise, \
                         and only aggregates over many rows, such as the mean, stay accurate. \
                         The standard deviation is about √2·width/ε, within the width from \
                         ε = √2 ≈ 1.414 on (see docs/experiments/utility.md)"
                    );
                }
            }
            Utility::KeptCategory { kept, categories } => {
                let other = (1.0 - kept) / (categories - 1) as f64;
                info!(
                    "utility: {name}: the true category is kept with probability {kept:.4}, \
                     each other one written with {other:.4}; the share of a category is \
                     estimated without bias by (observed share − {other:.4}) / {:.4}",
                    kept - other
                );
                if kept < 0.5 {
                    let needed = ((categories - 1) as f64).ln();
                    warn!(
                        "randomized response replaces most values of {name}: over \
                         {categories} categories at ε = {epsilon:.4}, it keeps the true one \
                         with probability {kept:.4}. Read with SQL, the shares are pulled \
                         toward 1/{categories}; ε of at least ln({}) = {needed:.4} keeps half \
                         of the values (see docs/experiments/utility.md)",
                        categories - 1
                    );
                }
            }
        }
    }
}

/// `-v` turns on debug messages; `GHOSTDUMP_LOG` (for example `warn`)
/// replaces the level filter altogether.
fn init_logger(verbose: bool) {
    let level = if verbose {
        LevelFilter::Debug
    } else {
        LevelFilter::Info
    };

    let mut builder = env_logger::Builder::new();
    match std::env::var("GHOSTDUMP_LOG") {
        Ok(filters) => builder.parse_filters(&filters),
        Err(_) => builder
            .filter_level(LevelFilter::Warn)
            .filter_module("ghostdump", level),
    };

    builder
        .target(env_logger::Target::Stderr)
        .format(|buf, record| {
            let message = record.args().to_string();
            let message = printable(&message);
            let prefix = match record.level() {
                Level::Info => return writeln!(buf, "{message}"),
                Level::Error => "error",
                Level::Warn => "warning",
                Level::Debug => "debug",
                Level::Trace => "trace",
            };
            writeln!(buf, "{prefix}: {message}")
        })
        .init();
}

/// Text for the terminal, with its control characters escaped: names come
/// from the dump, and a quoted name can hold any of them, such as the
/// escape sequences that move the cursor or recolor the terminal. Line
/// breaks and tabs stay, for the messages that span lines (TOML errors).
fn printable(text: &str) -> Cow<'_, str> {
    let escaped = |c: char| c.is_control() && c != '\n' && c != '\t';
    if !text.chars().any(escaped) {
        return Cow::Borrowed(text);
    }
    let mut out = String::with_capacity(text.len() + 8);
    for c in text.chars() {
        if escaped(c) {
            out.extend(c.escape_debug());
        } else {
            out.push(c);
        }
    }
    Cow::Owned(out)
}

/// A progress bar on stderr, updated as the input is read. With a plain
/// input file it shows the share read and an ETA; for stdin or a `.gz` file,
/// whose decompressed size is unknown, it shows bytes read and the rate.
/// indicatif draws nothing when stderr is not a terminal.
fn progress_bar(input: Option<&Path>) -> ProgressBar {
    let total = input
        .filter(|path| !path.to_string_lossy().to_lowercase().ends_with(".gz"))
        .and_then(|path| std::fs::metadata(path).ok())
        .map(|metadata| metadata.len());
    let (bar, template) = match total {
        Some(total) => (
            ProgressBar::new(total),
            "{spinner} [{elapsed_precise}] {wide_bar} {binary_bytes}/{binary_total_bytes} \
             {binary_bytes_per_sec} ETA {eta}",
        ),
        None => (
            ProgressBar::new_spinner(),
            "{spinner} [{elapsed_precise}] {binary_bytes} read, {binary_bytes_per_sec}",
        ),
    };
    bar.set_style(ProgressStyle::with_template(template).expect("a valid template"));
    bar
}

/// The dialect given on the command line, or detected from the first bytes of
/// the input. Without markers to detect, PostgreSQL is assumed only if
/// `may_guess`: a masking run with rules must not guess, because a dump read
/// with the wrong dialect can end a string where its client does not, and
/// write a value in clear.
fn resolve_dialect(
    choice: DialectArg,
    input: &mut impl BufRead,
    may_guess: bool,
) -> Result<SqlDialect, Failure> {
    let dialect = match choice {
        DialectArg::Postgres => SqlDialect::Postgres,
        DialectArg::Mysql => SqlDialect::Mysql,
        DialectArg::Sqlite => SqlDialect::Sqlite,
        DialectArg::Auto => {
            // Peek without consuming: the engine still reads these bytes.
            let prefix = input
                .fill_buf()
                .map_err(|e| Failure::io("could not read the input", e))?;
            match detect_dialect(prefix) {
                Some(dialect) => dialect,
                None if may_guess => {
                    warn!("could not detect the SQL dialect; assuming PostgreSQL (use --dialect)");
                    SqlDialect::Postgres
                }
                None => {
                    return Err(Failure(
                        ExitStatus::Input,
                        "could not detect the SQL dialect of the dump, and with rules GhostDump \
                         does not guess it: read with the wrong dialect, a value can pass in \
                         clear. Give it with --dialect postgres, mysql or sqlite."
                            .into(),
                    ));
                }
            }
        }
    };
    debug!("dialect: {dialect:?}");
    Ok(dialect)
}

/// The HMAC secret, from `--secret-file`, `-s` or `GHOSTDUMP_SECRET`: one
/// of them, so that a forgotten variable never takes the place of the file.
fn resolve_secret(args: &Args) -> Result<String, Failure> {
    let secret = match (&args.secret, &args.secret_file) {
        (Some(_), Some(_)) => {
            return Err(Failure(
                ExitStatus::Usage,
                "the secret is given twice, with --secret-file and with -s or \
                 GHOSTDUMP_SECRET. Give it once."
                    .to_string(),
            ));
        }
        (_, Some(path)) => Some(read_secret_file(path)?),
        (secret, None) => secret.clone(),
    };
    match check_secret(secret.as_deref()) {
        Ok(SecretLength::Recommended) => {}
        Ok(SecretLength::Short) => warn!(
            "the secret is shorter than {} bytes. HMAC pseudonyms of low-entropy \
             values (IDs, CPFs) can be brute-forced if the secret is guessed. \
             Use 32 or more random bytes.",
            MIN_SECRET_BYTES
        ),
        Err(SecretError::Missing) => {
            return Err(Failure(
                ExitStatus::Usage,
                "the rules use the secret (`hmac`, `permutation`, `unique = true` or \
                 `consistent = true`), but no secret was given. Pass --secret-file, -s or \
                 set GHOSTDUMP_SECRET."
                    .to_string(),
            ));
        }
        Err(SecretError::Empty) => {
            return Err(Failure(
                ExitStatus::Usage,
                "the secret is empty. Give 32 or more random bytes with --secret-file, -s or \
                 GHOSTDUMP_SECRET."
                    .to_string(),
            ));
        }
    }
    Ok(secret.unwrap_or_default())
}

fn read_secret_file(path: &Path) -> Result<String, Failure> {
    let contents = std::fs::read(path).map_err(|e| {
        Failure::io(
            &format!("could not read the secret file {}", path.display()),
            e,
        )
    })?;
    warn_if_others_can_read(path);
    secret_from_file(contents).ok_or_else(|| {
        Failure(
            ExitStatus::Usage,
            format!(
                "the secret file {} does not hold UTF-8 text",
                path.display()
            ),
        )
    })
}

/// A secret file that its group or other users can read exposes the secret.
#[cfg(unix)]
fn warn_if_others_can_read(path: &Path) {
    use std::os::unix::fs::PermissionsExt;
    if let Ok(metadata) = std::fs::metadata(path) {
        let mode = metadata.permissions().mode() & 0o777;
        if mode & 0o044 != 0 {
            warn!(
                "the secret file {} can be read by its group or by other users (mode {mode:o}). \
                 Restrict it with chmod 600.",
                path.display()
            );
        }
    }
}

#[cfg(not(unix))]
fn warn_if_others_can_read(_: &Path) {}
