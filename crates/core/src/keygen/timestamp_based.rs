/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

use crate::Result;
use crate::config::HudiConfigs;
use crate::config::error::ConfigError;
use crate::config::table::HudiTableConfig;
use crate::error::CoreError;
use crate::expr::ExprOperator;
use crate::expr::filter::Filter;
use crate::keygen::KeyGeneratorFilterTransformer;
use crate::metadata::meta_field::MetaField;
use chrono::format::{ParseError, Parsed, StrftimeItems};
use chrono::{DateTime, Datelike, TimeZone, Timelike, Utc};
use chrono_tz::Tz;
use std::collections::HashMap;

/// Configuration for TimestampBasedKeyGenerator.
///
/// This key generator transforms timestamp values into hierarchical partition paths
/// based on date/time components (year, month, day, hour, etc.).
#[derive(Debug, Clone)]
pub struct TimestampBasedKeyGenerator {
    /// The source field name in the data (e.g., "ts_str", "event_timestamp")
    source_field: String,

    /// Type of timestamp in the source field
    timestamp_type: TimestampType,

    /// `input.dateformat` as a chrono format string (only for DATE_STRING/MIXED type);
    /// see [`parse_input_format`].
    input_format: Option<String>,

    /// Input timezone for interpreting DATE_STRING values without embedded offset
    input_timezone: Option<Tz>,

    /// Time unit for SCALAR timestamp type
    scalar_time_unit: Option<ScalarTimeUnit>,

    /// `output.dateformat` (e.g. "yyyy/MM/dd/HH") split the way the Java writer's Joda formatter reads it, or
    /// `None` when it uses a pattern letter this reader cannot reproduce. Without it no
    /// partition path can be computed, so no filter on the source field prunes.
    output_format: Option<Vec<OutputToken>>,

    /// Output timezone for converting timestamps to partition values
    output_timezone: Tz,

    /// Whether the table records the output timezone. When it does not, `output_timezone` is
    /// only a guess at the zone the writer used.
    records_output_timezone: bool,

    /// Whether partitions use Hive-style naming, i.e. `ts=2024/01/24` rather than
    /// `2024/01/24`. The prefix is the declared partition field name, applied once to the
    /// whole formatted value — see [`Self::render_partition_path`].
    is_hive_style: bool,
}

/// Type of timestamp value in the source field.
#[derive(Debug, Clone, PartialEq)]
pub enum TimestampType {
    /// Unix timestamp in seconds since epoch
    UnixTimestamp,
    /// Epoch milliseconds since epoch
    EpochMilliseconds,
    /// Epoch microseconds since epoch
    EpochMicroseconds,
    /// Date string that needs to be parsed
    DateString,
    /// Numeric value in configurable time units
    Scalar,
    /// Mixed types (treated like DATE_STRING)
    Mixed,
}

/// Time unit for SCALAR timestamp type.
#[derive(Debug, Clone, PartialEq)]
enum ScalarTimeUnit {
    Nanoseconds,
    Microseconds,
    Milliseconds,
    Seconds,
    Minutes,
    Hours,
    Days,
}

impl ScalarTimeUnit {
    fn from_str(s: &str) -> Result<Self> {
        match s.to_uppercase().as_str() {
            "NANOSECONDS" => Ok(Self::Nanoseconds),
            "MICROSECONDS" => Ok(Self::Microseconds),
            "MILLISECONDS" => Ok(Self::Milliseconds),
            "SECONDS" => Ok(Self::Seconds),
            "MINUTES" => Ok(Self::Minutes),
            "HOURS" => Ok(Self::Hours),
            "DAYS" => Ok(Self::Days),
            _ => Err(CoreError::Config(ConfigError::InvalidValue(format!(
                "Unsupported scalar time unit: {s}"
            )))),
        }
    }

    /// Returns `None` when the value does not fit in milliseconds.
    fn to_millis(&self, value: i64) -> Option<i64> {
        match self {
            Self::Nanoseconds => Some(value / 1_000_000),
            Self::Microseconds => Some(value / 1_000),
            Self::Milliseconds => Some(value),
            Self::Seconds => value.checked_mul(1_000),
            Self::Minutes => value.checked_mul(60_000),
            Self::Hours => value.checked_mul(3_600_000),
            Self::Days => value.checked_mul(86_400_000),
        }
    }
}

impl TimestampBasedKeyGenerator {
    /// Config key prefix for timestamp-based key generator properties.
    const CONFIG_PREFIX: &'static str = "hoodie.keygen.timebased.";

    /// Legacy config key prefix (deltastreamer).
    const OLD_CONFIG_PREFIX: &'static str = "hoodie.deltastreamer.keygen.timebased.";

    /// Creates a new TimestampBasedKeyGenerator from Hudi table configurations.
    ///
    /// # Required Configurations
    /// - `hoodie.table.partition.fields` - The source field name
    /// - `hoodie.keygen.timebased.timestamp.type` - Timestamp type
    /// - `hoodie.keygen.timebased.output.dateformat` - Output format like "yyyy/MM/dd"
    ///
    /// # Optional Configurations
    /// - `hoodie.keygen.timebased.input.dateformat` - Required if type is DATE_STRING/MIXED
    /// - `hoodie.keygen.timebased.input.timezone` - Input timezone (default: UTC)
    /// - `hoodie.keygen.timebased.output.timezone` - Output timezone (default: UTC)
    /// - `hoodie.keygen.timebased.timezone` - Fallback timezone for both input/output
    /// - `hoodie.keygen.timebased.timestamp.scalar.time.unit` - Time unit for SCALAR type
    /// - `hoodie.datasource.write.hive_style_partitioning` - Default is false
    pub fn from_configs(hudi_configs: &HudiConfigs) -> Result<Self> {
        let partition_fields: Vec<String> = hudi_configs
            .get_or_default(HudiTableConfig::PartitionFields)
            .into();

        if partition_fields.is_empty() {
            return Err(CoreError::Config(ConfigError::NotFound(
                "No partition fields configured for TimestampBasedKeyGenerator".to_string(),
            )));
        }

        if partition_fields.len() > 1 {
            return Err(CoreError::Config(ConfigError::InvalidValue(
                "TimestampBasedKeyGenerator only supports a single partition field".to_string(),
            )));
        }

        let source_field = partition_fields[0].clone();

        let timestamp_type_str = Self::get_config_value_with_alt(hudi_configs, "timestamp.type")?;

        let timestamp_type = match timestamp_type_str.to_uppercase().as_str() {
            "UNIX_TIMESTAMP" => TimestampType::UnixTimestamp,
            "EPOCHMILLISECONDS" => TimestampType::EpochMilliseconds,
            "EPOCHMICROSECONDS" => TimestampType::EpochMicroseconds,
            "DATE_STRING" => TimestampType::DateString,
            "SCALAR" => TimestampType::Scalar,
            "MIXED" => TimestampType::Mixed,
            _ => {
                return Err(CoreError::Config(ConfigError::InvalidValue(format!(
                    "Unsupported timestamp type: {timestamp_type_str}. Must be one of: \
                     UNIX_TIMESTAMP, EPOCHMILLISECONDS, EPOCHMICROSECONDS, DATE_STRING, SCALAR, MIXED"
                ))));
            }
        };

        let input_format = if timestamp_type == TimestampType::DateString
            || timestamp_type == TimestampType::Mixed
        {
            let input_dateformat =
                Self::get_config_value_with_alt(hudi_configs, "input.dateformat")?;
            Some(parse_input_format(&input_dateformat)?)
        } else {
            None
        };

        let scalar_time_unit = if timestamp_type == TimestampType::Scalar {
            let unit_str = Self::resolve_option_with_alt(
                &hudi_configs.as_options(),
                "timestamp.scalar.time.unit",
            )
            .unwrap_or_else(|| "SECONDS".to_string());
            Some(ScalarTimeUnit::from_str(&unit_str)?)
        } else {
            None
        };

        let output_dateformat = Self::get_config_value_with_alt(hudi_configs, "output.dateformat")?;
        let output_format = parse_output_format(&output_dateformat);
        if output_format.is_none() {
            log::debug!(
                "output.dateformat `{output_dateformat}` uses a pattern this reader cannot \
                 reproduce; filters on `{source_field}` will not prune any partition."
            );
        }

        let options = hudi_configs.as_options();

        // Read input timezone: hoodie.keygen.timebased.timezone → input.timezone → None
        let input_tz_str = Self::resolve_option_with_alt(&options, "timezone")
            .or_else(|| Self::resolve_option_with_alt(&options, "input.timezone"));

        let input_timezone = match input_tz_str {
            Some(tz_str) if !tz_str.trim().is_empty() => {
                Some(tz_str.parse::<Tz>().map_err(|_| {
                    CoreError::Config(ConfigError::InvalidValue(format!(
                        "Invalid input timezone: {tz_str}"
                    )))
                })?)
            }
            _ => None,
        };

        // Read output timezone: hoodie.keygen.timebased.timezone → output.timezone → UTC
        let output_tz_str = Self::resolve_option_with_alt(&options, "timezone")
            .or_else(|| Self::resolve_option_with_alt(&options, "output.timezone"));
        let records_output_timezone = output_tz_str.is_some();
        let output_tz_str = output_tz_str.unwrap_or_else(|| "UTC".to_string());

        let output_timezone: Tz = output_tz_str.parse().map_err(|_| {
            CoreError::Config(ConfigError::InvalidValue(format!(
                "Invalid output timezone: {output_tz_str}"
            )))
        })?;

        let is_hive_style: bool = hudi_configs
            .get_or_default(HudiTableConfig::IsHiveStylePartitioning)
            .into();

        Ok(Self {
            source_field,
            timestamp_type,
            input_format,
            input_timezone,
            scalar_time_unit,
            output_format,
            output_timezone,
            records_output_timezone,
            is_hive_style,
        })
    }

    /// Reads a config value, trying both the standard prefix and the legacy deltastreamer prefix.
    fn get_config_value_with_alt(hudi_configs: &HudiConfigs, suffix: &str) -> Result<String> {
        let options = hudi_configs.as_options();
        let key = format!("{}{suffix}", Self::CONFIG_PREFIX);
        let alt_key = format!("{}{suffix}", Self::OLD_CONFIG_PREFIX);

        options
            .get(&key)
            .or_else(|| options.get(&alt_key))
            .cloned()
            .ok_or_else(|| {
                CoreError::Config(ConfigError::NotFound(format!(
                    "Missing required configuration: {key}"
                )))
            })
    }

    /// Resolves an option value from the options map, trying both prefixes.
    fn resolve_option_with_alt(options: &HashMap<String, String>, suffix: &str) -> Option<String> {
        let key = format!("{}{suffix}", Self::CONFIG_PREFIX);
        let alt_key = format!("{}{suffix}", Self::OLD_CONFIG_PREFIX);
        options.get(&key).or_else(|| options.get(&alt_key)).cloned()
    }

    /// Parses a filter literal into the instant it names.
    ///
    /// The configured `timestamp.type` describes how the *source column* stores its value;
    /// a *literal* is spelled by whoever wrote the query, and the two need not agree. The
    /// configured encoding is tried first, so every input that works today keeps working:
    /// an epoch integer for the epoch types, `input.dateformat` for `DATE_STRING`/`MIXED`.
    ///
    /// Under `EPOCHMICROSECONDS` a datetime spelled as text — `2024-03-01T08:00:00Z`,
    /// `2024-03-01 08:00:00`, `2024-03-01` — is parsed by its own spelling. That is how the
    /// string filter API (Python, C++, `ReadOptions::with_filters`) hands one over, and
    /// microseconds are what Spark hands the key generator for a `TIMESTAMP` column, so
    /// the instant names the partition the writer produced. The spellings accepted are
    /// exactly those of Arrow's string-to-timestamp cast, which the row filter applies to
    /// the same literal. This needs a recorded output timezone: without one the writer
    /// formats partition paths in its JVM's default zone, which the reader cannot know, so
    /// the literal keeps its source error and prunes nothing.
    ///
    /// The other epoch types keep the source error for such a literal. The reader cannot
    /// see whether the declared unit is the one the column holds: Hudi 0.15 formats a
    /// `TIMESTAMP` column's microseconds as milliseconds under `EPOCHMILLISECONDS`, so
    /// the literal's real instant would name a partition the writer never produced and
    /// prune the ones that hold the matching rows.
    ///
    /// For `DATE_STRING`/`MIXED` the column holds a string that the row filter compares
    /// lexically, so no instant read from another spelling can stand in for that
    /// comparison; such a literal keeps its source error and prunes nothing.
    fn parse_filter_literal(&self, value: &str) -> Result<DateTime<Utc>> {
        let source_err = match self.parse_source_encoded(value) {
            Ok(dt) => return Ok(dt),
            Err(e) => e,
        };
        if self.timestamp_type != TimestampType::EpochMicroseconds || !self.records_output_timezone
        {
            return Err(source_err);
        }
        Self::parse_datetime_literal(value).ok_or_else(|| {
            CoreError::TimestampParsingError(format!(
                "Failed to parse filter literal '{value}' either as the source column's \
                 EPOCHMICROSECONDS encoding ({source_err}) or as a datetime or date"
            ))
        })
    }

    /// Parses a datetime literal the way Arrow's string-to-timestamp cast does, taking a
    /// spelling without an offset as UTC.
    fn parse_datetime_literal(value: &str) -> Option<DateTime<Utc>> {
        arrow_cast::parse::string_to_datetime(&Utc, value)
            .ok()
            .map(|dt| dt.with_timezone(&Utc))
    }

    /// Parses a value in the source column's configured encoding.
    fn parse_source_encoded(&self, value: &str) -> Result<DateTime<Utc>> {
        match self.timestamp_type {
            TimestampType::UnixTimestamp => {
                let secs: i64 = value.parse().map_err(|e| {
                    CoreError::TimestampParsingError(format!(
                        "Failed to parse unix timestamp '{value}': {e}"
                    ))
                })?;

                DateTime::from_timestamp(secs, 0).ok_or_else(|| {
                    CoreError::TimestampParsingError(format!("Invalid unix timestamp: {secs}"))
                })
            }
            TimestampType::EpochMilliseconds => {
                let millis: i64 = value.parse().map_err(|e| {
                    CoreError::TimestampParsingError(format!(
                        "Failed to parse epoch milliseconds '{value}': {e}"
                    ))
                })?;

                DateTime::from_timestamp_millis(millis).ok_or_else(|| {
                    CoreError::TimestampParsingError(format!(
                        "Invalid epoch milliseconds: {millis}"
                    ))
                })
            }
            TimestampType::EpochMicroseconds => {
                let micros: i64 = value.parse().map_err(|e| {
                    CoreError::TimestampParsingError(format!(
                        "Failed to parse epoch microseconds '{value}': {e}"
                    ))
                })?;

                DateTime::from_timestamp_micros(micros).ok_or_else(|| {
                    CoreError::TimestampParsingError(format!(
                        "Invalid epoch microseconds: {micros}"
                    ))
                })
            }
            TimestampType::Scalar => {
                let scalar_val: i64 = value.parse().map_err(|e| {
                    CoreError::TimestampParsingError(format!(
                        "Failed to parse scalar timestamp '{value}': {e}"
                    ))
                })?;

                let unit = self.scalar_time_unit.as_ref().ok_or_else(|| {
                    CoreError::Config(ConfigError::NotFound(
                        "Scalar time unit not configured for SCALAR type".to_string(),
                    ))
                })?;
                unit.to_millis(scalar_val)
                    .and_then(DateTime::from_timestamp_millis)
                    .ok_or_else(|| {
                        CoreError::TimestampParsingError(format!(
                            "Invalid scalar timestamp: {scalar_val}"
                        ))
                    })
            }
            TimestampType::DateString | TimestampType::Mixed => {
                let chrono_format = self.input_format.as_deref().ok_or_else(|| {
                    CoreError::Config(ConfigError::NotFound(
                        "Input date format is required for DATE_STRING/MIXED type".to_string(),
                    ))
                })?;

                let parse_error = |e: ParseError| {
                    CoreError::TimestampParsingError(format!(
                        "Failed to parse date string '{value}' with format '{chrono_format}': {e}"
                    ))
                };
                let mut parsed = Parsed::new();
                chrono::format::parse(&mut parsed, value, StrftimeItems::new(chrono_format))
                    .map_err(parse_error)?;

                // Joda leaves a time field the pattern does not name at zero, so
                // `yyyy-MM-dd` reads `2024-03-01` as midnight; chrono would reject it.
                if parsed.hour_div_12().is_none() && parsed.hour_mod_12().is_none() {
                    parsed.set_hour(0).map_err(parse_error)?;
                }
                if parsed.minute().is_none() {
                    parsed.set_minute(0).map_err(parse_error)?;
                }

                // An offset in the value wins over the configured input timezone
                if parsed.offset().is_some() {
                    return Ok(parsed
                        .to_datetime()
                        .map_err(parse_error)?
                        .with_timezone(&Utc));
                }
                let naive_dt = parsed
                    .to_naive_datetime_with_offset(0)
                    .map_err(parse_error)?;

                if let Some(input_tz) = &self.input_timezone {
                    // Apply input timezone: interpret naive datetime as being in input_tz
                    Ok(input_tz
                        .from_local_datetime(&naive_dt)
                        .single()
                        .ok_or_else(|| {
                            CoreError::TimestampParsingError(format!(
                                "Ambiguous or invalid datetime '{value}' in timezone '{input_tz}'"
                            ))
                        })?
                        .with_timezone(&Utc))
                } else {
                    // No input timezone configured: assume UTC
                    Ok(Utc.from_utc_datetime(&naive_dt))
                }
            }
        }
    }

    /// Formats a datetime into the partition path Hudi's writer would produce for it.
    ///
    /// Mirrors `TimestampBasedAvroKeyGenerator.getPartitionPath`, whose final line is:
    ///
    /// ```java
    /// return hiveStylePartitioning ? getPartitionPathFields().get(0) + "=" + partitionPath : partitionPath;
    /// ```
    ///
    /// Two properties of that are load-bearing:
    ///
    /// 1. `output.dateformat` is applied to the timestamp **as a whole**, so any `/` in the
    ///    format stays in the value and becomes a nested directory. It is not a list of
    ///    independently-named partition columns.
    /// 2. Hive-style prepends `<declared partition field>=` **exactly once**, to the whole
    ///    formatted string, using the field named in `hoodie.table.partition.fields`.
    ///
    /// So field `ts` with format `yyyy/MM/dd` yields `ts=2024/03/01` — one hive prefix and
    /// three directory levels — and format `yyyy-MM-dd` yields `ts=2024-03-01`.
    ///
    /// `tokens` is the parsed `output.dateformat`; see [`parse_output_format`].
    fn render_partition_path(&self, tokens: &[OutputToken], dt: &DateTime<Utc>) -> String {
        let local_dt = dt.with_timezone(&self.output_timezone);
        let value: String = tokens
            .iter()
            .map(|token| match token {
                OutputToken::Literal(text) => text.clone(),
                OutputToken::Field(field) => field.format(&local_dt),
            })
            .collect();

        if self.is_hive_style {
            format!("{}={}", self.source_field, value)
        } else {
            value
        }
    }

    /// Returns true if the output date format produces lexicographically sortable
    /// partition paths (i.e., string comparison preserves chronological order).
    ///
    /// Every field is zero-padded to a fixed width and every literal is the same in each
    /// path, so this holds exactly when the fields run from the year down with none
    /// skipped: `yyyy`, `yyyy/MM`, `yyyy-MM-dd'T'HH` and so on. A gap breaks it, since
    /// `yyyy/dd` puts January 20 (`2024/20`) above February 10 (`2024/10`).
    fn is_lex_sortable_format(&self) -> bool {
        let Some(tokens) = &self.output_format else {
            return false;
        };
        let ranks: Vec<u8> = tokens
            .iter()
            .filter_map(|token| match token {
                OutputToken::Field(field) => Some(field.significance()),
                OutputToken::Literal(_) => None,
            })
            .collect();

        !ranks.is_empty()
            && ranks
                .iter()
                .zip((1..=DateField::Year.significance()).rev())
                .all(|(rank, expected)| *rank == expected)
            && ranks.len() <= usize::from(DateField::Year.significance())
    }

    /// Whether the instant's year, in the output timezone, is written with four digits.
    ///
    /// Paths of any other year do not sort chronologically as text: `10000-01-01` is below
    /// `2024-03-01`. An "end of 9999" bound reaches year 10000 in a zone east of UTC.
    fn has_four_digit_year(&self, dt: &DateTime<Utc>) -> bool {
        (0..=9999).contains(&dt.with_timezone(&self.output_timezone).year())
    }
}

/// One piece of an `output.dateformat` pattern.
#[derive(Debug, Clone, PartialEq)]
enum OutputToken {
    /// Text copied into the partition path as it is.
    Literal(String),
    /// A zero-padded date or time field.
    Field(DateField),
}

/// The date and time fields this reader can reproduce, each in its zero-padded form.
#[derive(Debug, Clone, Copy, PartialEq)]
enum DateField {
    /// `yyyy`
    Year,
    /// `MM`
    Month,
    /// `dd`
    Day,
    /// `HH`
    Hour,
    /// `mm`
    Minute,
    /// `ss`
    Second,
}

impl DateField {
    fn significance(self) -> u8 {
        match self {
            Self::Year => 6,
            Self::Month => 5,
            Self::Day => 4,
            Self::Hour => 3,
            Self::Minute => 2,
            Self::Second => 1,
        }
    }

    fn format<T: Datelike + Timelike>(self, dt: &T) -> String {
        match self {
            // Joda pads the digits and then puts the sign in front of them.
            Self::Year if dt.year() < 0 => format!("-{:04}", dt.year().unsigned_abs()),
            Self::Year => format!("{:04}", dt.year()),
            Self::Month => format!("{:02}", dt.month()),
            Self::Day => format!("{:02}", dt.day()),
            Self::Hour => format!("{:02}", dt.hour()),
            Self::Minute => format!("{:02}", dt.minute()),
            Self::Second => format!("{:02}", dt.second()),
        }
    }
}

/// One piece of a Joda `DateTimeFormat.forPattern` pattern.
#[derive(Debug, Clone, PartialEq)]
enum PatternToken {
    /// Literal text, with quoting already removed.
    Literal(String),
    /// A run of one repeated pattern letter, such as `yyyy`.
    Letters(char, usize),
}

/// Splits a date pattern the way Joda's `DateTimeFormat.forPattern` reads it, which is
/// how Hudi's writer reads both `input.dateformat` and `output.dateformat`: every unquoted
/// ASCII letter is a pattern letter, text inside single quotes is literal, and `''` is a
/// single quote. So `yyyy-MM-dd'T'HH` is a year, month, day and hour separated by `-`,
/// `-` and `T`, with no quotes in the value.
///
/// Returns `None` for an unterminated quote.
fn tokenize_joda_pattern(pattern: &str) -> Option<Vec<PatternToken>> {
    let chars: Vec<char> = pattern.chars().collect();
    let mut tokens = Vec::new();
    let mut literal = String::new();
    let mut i = 0;

    while i < chars.len() {
        let c = chars[i];
        if c == '\'' {
            if chars.get(i + 1) == Some(&'\'') {
                literal.push('\'');
                i += 2;
                continue;
            }
            i += 1;
            loop {
                match chars.get(i) {
                    None => return None,
                    Some('\'') if chars.get(i + 1) == Some(&'\'') => {
                        literal.push('\'');
                        i += 2;
                    }
                    Some('\'') => {
                        i += 1;
                        break;
                    }
                    Some(&ch) => {
                        literal.push(ch);
                        i += 1;
                    }
                }
            }
        } else if c.is_ascii_alphabetic() {
            let run = chars[i..].iter().take_while(|&&ch| ch == c).count();
            if !literal.is_empty() {
                tokens.push(PatternToken::Literal(std::mem::take(&mut literal)));
            }
            tokens.push(PatternToken::Letters(c, run));
            i += run;
        } else {
            literal.push(c);
            i += 1;
        }
    }
    if !literal.is_empty() {
        tokens.push(PatternToken::Literal(literal));
    }
    Some(tokens)
}

/// Splits `output.dateformat` the way the Java writer reads it; see
/// [`tokenize_joda_pattern`]. So `yyyy-MM-dd'T'HH` writes `2024-03-01T05`.
///
/// Returns `None` for any letter run other than `yyyy`, `MM`, `dd`, `HH`, `mm` and `ss`,
/// and for an unterminated quote. Guessing at such a pattern would yield a path the
/// writer never produced, and comparing against it would prune partitions that hold
/// matching rows.
fn parse_output_format(pattern: &str) -> Option<Vec<OutputToken>> {
    tokenize_joda_pattern(pattern)?
        .into_iter()
        .map(|token| match token {
            PatternToken::Literal(text) => Some(OutputToken::Literal(text)),
            PatternToken::Letters(c, run) => {
                let field = match (c, run) {
                    ('y', 4) => DateField::Year,
                    ('M', 2) => DateField::Month,
                    ('d', 2) => DateField::Day,
                    ('H', 2) => DateField::Hour,
                    ('m', 2) => DateField::Minute,
                    ('s', 2) => DateField::Second,
                    _ => return None,
                };
                Some(OutputToken::Field(field))
            }
        })
        .collect()
}

/// Translates `input.dateformat` into a chrono format string, reading it the way the Java
/// writer does; see [`tokenize_joda_pattern`]. So `yyyy-MM-dd'T'HH:mm:ss'Z'` parses
/// `2024-03-01T05:06:07Z`, matching the `Z` as text.
///
/// Fails for any letter run other than `yyyy`, `MM`, `dd`, `HH`, `mm`, `ss`, `SSS`, `Z`
/// and `ZZ`, and for an unterminated quote. Passing an unknown letter through would match
/// it as text and reject every value the writer accepted.
fn parse_input_format(pattern: &str) -> Result<String> {
    let invalid = |reason: String| {
        CoreError::Config(ConfigError::InvalidValue(format!(
            "Unsupported input.dateformat `{pattern}`: {reason}"
        )))
    };
    let tokens =
        tokenize_joda_pattern(pattern).ok_or_else(|| invalid("unterminated quote".to_string()))?;

    let mut chrono_format = String::new();
    for token in tokens {
        match token {
            PatternToken::Literal(text) => chrono_format.push_str(&text.replace('%', "%%")),
            PatternToken::Letters(c, run) => chrono_format.push_str(match (c, run) {
                ('y', 4) => "%Y",
                ('M', 2) => "%m",
                ('d', 2) => "%d",
                ('H', 2) => "%H",
                ('m', 2) => "%M",
                ('s', 2) => "%S",
                ('S', 3) => "%3f",
                // Joda prints `+0800` for `Z` and `+08:00` for `ZZ`, and parses `Z` as
                // UTC for both; chrono's `%#z` accepts all three.
                ('Z', 1 | 2) => "%#z",
                _ => {
                    return Err(invalid(format!(
                        "pattern `{}` is not supported; use yyyy, MM, dd, HH, mm, ss, SSS, Z \
                         or ZZ, and quote literal text",
                        c.to_string().repeat(run)
                    )));
                }
            }),
        }
    }
    Ok(chrono_format)
}

impl TimestampBasedKeyGenerator {
    /// Whether this reader can reproduce the partition paths the writer produced from
    /// `output.dateformat`. When it cannot, no filter on the source field can prune.
    pub(crate) fn can_render_partition_path(&self) -> bool {
        self.output_format.is_some()
    }
}

impl KeyGeneratorFilterTransformer for TimestampBasedKeyGenerator {
    fn source_field(&self) -> &str {
        &self.source_field
    }

    fn transform_filter(&self, filter: &Filter) -> Result<Vec<Filter>> {
        if filter.field != self.source_field {
            return Ok(vec![filter.clone()]);
        }

        let Some(tokens) = self.output_format.as_deref() else {
            // No partition path can be computed, so the filter cannot exclude one.
            return Ok(vec![filter.clone()]);
        };

        let field = MetaField::PartitionPath.as_ref().to_string();
        let path_for = |value: &str| -> Result<String> {
            let dt = self.parse_filter_literal(value)?;
            Ok(self.render_partition_path(tokens, &dt))
        };

        match filter.operator {
            // Many timestamps share one partition, so excluding a timestamp cannot exclude it.
            ExprOperator::Ne | ExprOperator::NotIn => Ok(vec![filter.clone()]),
            ExprOperator::Eq => {
                let path = path_for(filter.single_value()?)?;
                Ok(vec![Filter {
                    field,
                    operator: filter.operator,
                    values: vec![path],
                }])
            }
            ExprOperator::In => {
                let paths: Result<Vec<String>> =
                    filter.values.iter().map(|v| path_for(v)).collect();
                Ok(vec![Filter {
                    field,
                    operator: filter.operator,
                    values: paths?,
                }])
            }
            ExprOperator::Gt | ExprOperator::Gte | ExprOperator::Lt | ExprOperator::Lte => {
                if !self.is_lex_sortable_format() {
                    // Not safe for string comparison; skip pruning
                    return Ok(vec![filter.clone()]);
                }
                let dt = self.parse_filter_literal(filter.single_value()?)?;
                if !self.has_four_digit_year(&dt) {
                    return Ok(vec![filter.clone()]);
                }
                let path = self.render_partition_path(tokens, &dt);
                // Widen Gt→Gte and Lt→Lte for safe partition boundary approximation
                let op = match filter.operator {
                    ExprOperator::Gt => ExprOperator::Gte,
                    ExprOperator::Lt => ExprOperator::Lte,
                    other => other,
                };
                Ok(vec![Filter {
                    field,
                    operator: op,
                    values: vec![path],
                }])
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn create_test_configs_date_string() -> HudiConfigs {
        HudiConfigs::new([
            ("hoodie.table.partition.fields", "ts_str"),
            (
                "hoodie.table.keygenerator.class",
                "org.apache.hudi.keygen.TimestampBasedKeyGenerator",
            ),
            ("hoodie.keygen.timebased.timestamp.type", "DATE_STRING"),
            (
                "hoodie.keygen.timebased.input.dateformat",
                "yyyy-MM-dd'T'HH:mm:ss.SSSZ",
            ),
            ("hoodie.keygen.timebased.output.dateformat", "yyyy/MM/dd/HH"),
            ("hoodie.datasource.write.hive_style_partitioning", "true"),
        ])
    }

    fn create_test_configs_unix_timestamp() -> HudiConfigs {
        HudiConfigs::new([
            ("hoodie.table.partition.fields", "event_timestamp"),
            (
                "hoodie.table.keygenerator.class",
                "org.apache.hudi.keygen.TimestampBasedKeyGenerator",
            ),
            ("hoodie.keygen.timebased.timestamp.type", "UNIX_TIMESTAMP"),
            ("hoodie.keygen.timebased.output.dateformat", "yyyy/MM/dd"),
            ("hoodie.datasource.write.hive_style_partitioning", "false"),
        ])
    }

    #[test]
    fn test_parse_input_format() {
        for (pattern, chrono_format) in [
            ("yyyy-MM-dd'T'HH:mm:ss.SSSZ", "%Y-%m-%dT%H:%M:%S.%3f%#z"),
            ("yyyy-MM-dd'T'HH:mm:ssZZ", "%Y-%m-%dT%H:%M:%S%#z"),
            ("yyyy-MM-dd'T'HH:mm:ss'Z'", "%Y-%m-%dT%H:%M:%SZ"),
            ("yyyyMMdd''HH", "%Y%m%d'%H"),
            ("HH'%'", "%H%%"),
        ] {
            assert_eq!(parse_input_format(pattern).unwrap(), chrono_format);
        }

        let err = parse_input_format("yyyy-MM-dd hh").unwrap_err().to_string();
        assert!(err.contains("pattern `hh` is not supported"), "{err}");
        let err = parse_input_format("yyyy'T").unwrap_err().to_string();
        assert!(err.contains("unterminated quote"), "{err}");
    }

    #[test]
    fn test_scalar_time_unit_parsing_and_conversion() {
        for (unit, spelled) in [
            (ScalarTimeUnit::Nanoseconds, "NANOSECONDS"),
            (ScalarTimeUnit::Microseconds, "microseconds"),
            (ScalarTimeUnit::Milliseconds, "MILLISECONDS"),
            (ScalarTimeUnit::Seconds, "seconds"),
            (ScalarTimeUnit::Minutes, "MINUTES"),
            (ScalarTimeUnit::Hours, "hours"),
            (ScalarTimeUnit::Days, "DAYS"),
        ] {
            assert_eq!(ScalarTimeUnit::from_str(spelled).unwrap(), unit);
        }
        let err = ScalarTimeUnit::from_str("fortnights").unwrap_err();
        assert!(err.to_string().contains("Unsupported scalar time unit"));

        // Every unit resolves 2024-01-25T00:00:00Z to the same millisecond instant.
        assert_eq!(
            ScalarTimeUnit::Nanoseconds.to_millis(1_706_140_800_000_000_000),
            Some(1_706_140_800_000)
        );
        assert_eq!(
            ScalarTimeUnit::Microseconds.to_millis(1_706_140_800_000_000),
            Some(1_706_140_800_000)
        );
        assert_eq!(
            ScalarTimeUnit::Milliseconds.to_millis(1_706_140_800_000),
            Some(1_706_140_800_000)
        );
        assert_eq!(
            ScalarTimeUnit::Seconds.to_millis(1_706_140_800),
            Some(1_706_140_800_000)
        );
        assert_eq!(
            ScalarTimeUnit::Minutes.to_millis(28_435_680),
            Some(1_706_140_800_000)
        );
        assert_eq!(
            ScalarTimeUnit::Hours.to_millis(473_928),
            Some(1_706_140_800_000)
        );
        assert_eq!(
            ScalarTimeUnit::Days.to_millis(19_747),
            Some(1_706_140_800_000)
        );
    }

    #[test]
    fn test_epoch_literals_beyond_datetime_range_fail() {
        let unix = TimestampBasedKeyGenerator::from_configs(&create_test_configs_unix_timestamp())
            .unwrap();
        for bad in [i64::MAX.to_string(), (-i64::MAX).to_string()] {
            let err = unix.parse_filter_literal(&bad).unwrap_err();
            assert!(err.to_string().contains("Invalid unix timestamp"), "{bad}");
        }

        let millis_configs = HudiConfigs::new([
            ("hoodie.table.partition.fields", "ts"),
            (
                "hoodie.keygen.timebased.timestamp.type",
                "EPOCHMILLISECONDS",
            ),
            ("hoodie.keygen.timebased.output.dateformat", "yyyy-MM-dd"),
        ]);
        let millis = TimestampBasedKeyGenerator::from_configs(&millis_configs).unwrap();
        let err = millis
            .parse_filter_literal(&i64::MAX.to_string())
            .unwrap_err();
        assert!(err.to_string().contains("Invalid epoch milliseconds"));

        let micros_configs = HudiConfigs::new([
            ("hoodie.table.partition.fields", "ts"),
            (
                "hoodie.keygen.timebased.timestamp.type",
                "EPOCHMICROSECONDS",
            ),
            ("hoodie.keygen.timebased.output.dateformat", "yyyy-MM-dd"),
        ]);
        let micros = TimestampBasedKeyGenerator::from_configs(&micros_configs).unwrap();
        let err = micros
            .parse_filter_literal(&i64::MAX.to_string())
            .unwrap_err();
        assert!(err.to_string().contains("Invalid epoch microseconds"));
    }

    #[test]
    fn test_scalar_type_parsing_and_errors() {
        let configs = HudiConfigs::new([
            ("hoodie.table.partition.fields", "ts"),
            ("hoodie.keygen.timebased.timestamp.type", "SCALAR"),
            ("hoodie.keygen.timebased.output.dateformat", "yyyy-MM-dd"),
            ("hoodie.keygen.timebased.timestamp.scalar.time.unit", "days"),
        ]);
        let keygen = TimestampBasedKeyGenerator::from_configs(&configs).unwrap();

        // A literal that is not an integer cannot be a scalar.
        let err = keygen.parse_filter_literal("not-a-date").unwrap_err();
        assert!(err.to_string().contains("Failed to parse scalar timestamp"));

        // A scalar within i64 but beyond the datetime range overflows.
        let err = keygen.parse_filter_literal("200000000").unwrap_err();
        assert!(err.to_string().contains("Invalid scalar timestamp"));
    }

    #[test]
    fn test_defensive_parse_errors_for_unset_configuration() {
        // from_configs always sets these, so the parse-time guards are reached only by a
        // mis-assembled generator; they must fail as config errors, not panic.
        let mut missing_dateformat =
            TimestampBasedKeyGenerator::from_configs(&create_test_configs_date_string()).unwrap();
        missing_dateformat.input_format = None;
        let err = missing_dateformat
            .parse_filter_literal("not-a-date")
            .unwrap_err();
        assert!(err.to_string().contains("Input date format is required"));

        let scalar_configs = HudiConfigs::new([
            ("hoodie.table.partition.fields", "ts"),
            ("hoodie.keygen.timebased.timestamp.type", "SCALAR"),
            ("hoodie.keygen.timebased.output.dateformat", "yyyy-MM-dd"),
        ]);
        let mut missing_scalar_unit =
            TimestampBasedKeyGenerator::from_configs(&scalar_configs).unwrap();
        missing_scalar_unit.scalar_time_unit = None;
        let err = missing_scalar_unit.parse_filter_literal("1").unwrap_err();
        assert!(err.to_string().contains("Scalar time unit not configured"));
    }

    #[test]
    fn test_ambiguous_wall_clock_datetime_is_rejected() {
        let configs = HudiConfigs::new([
            ("hoodie.table.partition.fields", "ts"),
            ("hoodie.keygen.timebased.timestamp.type", "DATE_STRING"),
            (
                "hoodie.keygen.timebased.input.dateformat",
                "yyyy-MM-dd HH:mm:ss",
            ),
            ("hoodie.keygen.timebased.output.dateformat", "yyyy-MM-dd"),
            ("hoodie.keygen.timebased.input.timezone", "America/New_York"),
        ]);
        let keygen = TimestampBasedKeyGenerator::from_configs(&configs).unwrap();

        // Spring forward: 02:30 does not exist on 2024-03-10 in New York.
        let err = keygen
            .parse_filter_literal("2024-03-10 02:30:00")
            .unwrap_err();
        assert!(err.to_string().contains("Ambiguous or invalid datetime"));

        // Fall back: 01:30 occurs twice on 2024-11-03, so it is equally ambiguous.
        let err = keygen
            .parse_filter_literal("2024-11-03 01:30:00")
            .unwrap_err();
        assert!(err.to_string().contains("Ambiguous or invalid datetime"));
    }

    #[test]
    fn test_construction_and_parsing() {
        // DATE_STRING: hive-style with timezone in input
        let keygen =
            TimestampBasedKeyGenerator::from_configs(&create_test_configs_date_string()).unwrap();
        assert_eq!(keygen.source_field, "ts_str");
        assert_eq!(keygen.timestamp_type, TimestampType::DateString);
        assert!(keygen.is_hive_style);
        let dt = keygen
            .parse_filter_literal("2023-04-01T12:01:00.123Z")
            .unwrap();
        assert_eq!(
            (dt.year(), dt.month(), dt.day(), dt.hour()),
            (2023, 4, 1, 12)
        );

        // DATE_STRING: without timezone — falls back to NaiveDateTime
        let configs = HudiConfigs::new([
            ("hoodie.table.partition.fields", "ts"),
            ("hoodie.keygen.timebased.timestamp.type", "DATE_STRING"),
            (
                "hoodie.keygen.timebased.input.dateformat",
                "yyyy-MM-dd HH:mm:ss",
            ),
            ("hoodie.keygen.timebased.output.dateformat", "yyyy/MM/dd"),
            ("hoodie.datasource.write.hive_style_partitioning", "true"),
        ]);
        let keygen = TimestampBasedKeyGenerator::from_configs(&configs).unwrap();
        let dt = keygen.parse_filter_literal("2023-04-15 18:30:00").unwrap();
        assert_eq!(
            (dt.year(), dt.month(), dt.day(), dt.hour()),
            (2023, 4, 15, 18)
        );

        // DATE_STRING: with input timezone — naive datetime interpreted in that timezone
        let configs = HudiConfigs::new([
            ("hoodie.table.partition.fields", "ts"),
            ("hoodie.keygen.timebased.timestamp.type", "DATE_STRING"),
            (
                "hoodie.keygen.timebased.input.dateformat",
                "yyyy-MM-dd HH:mm:ss",
            ),
            ("hoodie.keygen.timebased.input.timezone", "Asia/Tokyo"),
            ("hoodie.keygen.timebased.output.dateformat", "yyyy/MM/dd"),
            ("hoodie.datasource.write.hive_style_partitioning", "true"),
        ]);
        let keygen = TimestampBasedKeyGenerator::from_configs(&configs).unwrap();
        // 2023-04-15 18:30:00 JST = 2023-04-15 09:30:00 UTC
        let dt = keygen.parse_filter_literal("2023-04-15 18:30:00").unwrap();
        assert_eq!(
            (dt.year(), dt.month(), dt.day(), dt.hour()),
            (2023, 4, 15, 9)
        );

        // UNIX_TIMESTAMP: non-hive-style, seconds since epoch
        let keygen =
            TimestampBasedKeyGenerator::from_configs(&create_test_configs_unix_timestamp())
                .unwrap();
        assert_eq!(keygen.timestamp_type, TimestampType::UnixTimestamp);
        assert!(!keygen.is_hive_style);
        // 2024-01-25 00:00:00 UTC = 1706140800 seconds
        let dt = keygen.parse_filter_literal("1706140800").unwrap();
        assert_eq!((dt.year(), dt.month(), dt.day()), (2024, 1, 25));

        // EPOCHMILLISECONDS
        let configs = HudiConfigs::new([
            ("hoodie.table.partition.fields", "event_time"),
            (
                "hoodie.keygen.timebased.timestamp.type",
                "EPOCHMILLISECONDS",
            ),
            ("hoodie.keygen.timebased.output.dateformat", "yyyy/MM/dd"),
            ("hoodie.datasource.write.hive_style_partitioning", "true"),
        ]);
        let keygen = TimestampBasedKeyGenerator::from_configs(&configs).unwrap();
        assert_eq!(keygen.timestamp_type, TimestampType::EpochMilliseconds);
        // 2024-01-25 00:00:00 UTC = 1706140800000 milliseconds
        let dt = keygen.parse_filter_literal("1706140800000").unwrap();
        assert_eq!((dt.year(), dt.month(), dt.day()), (2024, 1, 25));

        // EPOCHMICROSECONDS
        let configs = HudiConfigs::new([
            ("hoodie.table.partition.fields", "event_time"),
            (
                "hoodie.keygen.timebased.timestamp.type",
                "EPOCHMICROSECONDS",
            ),
            ("hoodie.keygen.timebased.output.dateformat", "yyyy/MM/dd"),
            ("hoodie.datasource.write.hive_style_partitioning", "true"),
        ]);
        let keygen = TimestampBasedKeyGenerator::from_configs(&configs).unwrap();
        assert_eq!(keygen.timestamp_type, TimestampType::EpochMicroseconds);
        // 2024-01-25 00:00:00 UTC = 1706140800000000 microseconds
        let dt = keygen.parse_filter_literal("1706140800000000").unwrap();
        assert_eq!((dt.year(), dt.month(), dt.day()), (2024, 1, 25));

        // MIXED: treated like DATE_STRING
        let configs = HudiConfigs::new([
            ("hoodie.table.partition.fields", "ts"),
            ("hoodie.keygen.timebased.timestamp.type", "MIXED"),
            (
                "hoodie.keygen.timebased.input.dateformat",
                "yyyy-MM-dd'T'HH:mm:ss.SSSZ",
            ),
            ("hoodie.keygen.timebased.output.dateformat", "yyyy/MM/dd"),
            ("hoodie.datasource.write.hive_style_partitioning", "true"),
        ]);
        let keygen = TimestampBasedKeyGenerator::from_configs(&configs).unwrap();
        assert_eq!(keygen.timestamp_type, TimestampType::Mixed);
        let dt = keygen
            .parse_filter_literal("2023-04-01T12:01:00.123Z")
            .unwrap();
        assert_eq!((dt.year(), dt.month(), dt.day()), (2023, 4, 1));

        // SCALAR: default time unit is SECONDS
        let configs = HudiConfigs::new([
            ("hoodie.table.partition.fields", "ts"),
            ("hoodie.keygen.timebased.timestamp.type", "SCALAR"),
            ("hoodie.keygen.timebased.output.dateformat", "yyyy/MM/dd"),
            ("hoodie.datasource.write.hive_style_partitioning", "false"),
        ]);
        let keygen = TimestampBasedKeyGenerator::from_configs(&configs).unwrap();
        assert_eq!(keygen.timestamp_type, TimestampType::Scalar);
        // 1706140800 seconds = 2024-01-25 00:00:00 UTC
        let dt = keygen.parse_filter_literal("1706140800").unwrap();
        assert_eq!((dt.year(), dt.month(), dt.day()), (2024, 1, 25));

        // SCALAR: explicit MILLISECONDS time unit
        let configs = HudiConfigs::new([
            ("hoodie.table.partition.fields", "ts"),
            ("hoodie.keygen.timebased.timestamp.type", "SCALAR"),
            (
                "hoodie.keygen.timebased.timestamp.scalar.time.unit",
                "MILLISECONDS",
            ),
            ("hoodie.keygen.timebased.output.dateformat", "yyyy/MM/dd"),
            ("hoodie.datasource.write.hive_style_partitioning", "false"),
        ]);
        let keygen = TimestampBasedKeyGenerator::from_configs(&configs).unwrap();
        let dt = keygen.parse_filter_literal("1706140800000").unwrap();
        assert_eq!((dt.year(), dt.month(), dt.day()), (2024, 1, 25));

        // Legacy deltastreamer prefix
        let configs = HudiConfigs::new([
            ("hoodie.table.partition.fields", "ts"),
            (
                "hoodie.deltastreamer.keygen.timebased.timestamp.type",
                "UNIX_TIMESTAMP",
            ),
            (
                "hoodie.deltastreamer.keygen.timebased.output.dateformat",
                "yyyy/MM/dd",
            ),
            ("hoodie.datasource.write.hive_style_partitioning", "false"),
        ]);
        let keygen = TimestampBasedKeyGenerator::from_configs(&configs).unwrap();
        assert_eq!(keygen.timestamp_type, TimestampType::UnixTimestamp);
    }

    #[test]
    fn test_from_configs_errors() {
        // Missing partition fields
        let configs = HudiConfigs::new([
            ("hoodie.keygen.timebased.timestamp.type", "UNIX_TIMESTAMP"),
            ("hoodie.keygen.timebased.output.dateformat", "yyyy/MM/dd"),
        ]);
        assert!(TimestampBasedKeyGenerator::from_configs(&configs).is_err());

        // Multiple partition fields
        let configs = HudiConfigs::new([
            ("hoodie.table.partition.fields", "field1,field2"),
            ("hoodie.keygen.timebased.timestamp.type", "UNIX_TIMESTAMP"),
            ("hoodie.keygen.timebased.output.dateformat", "yyyy/MM/dd"),
        ]);
        assert!(
            TimestampBasedKeyGenerator::from_configs(&configs)
                .unwrap_err()
                .to_string()
                .contains("single partition field")
        );

        // Unsupported timestamp type
        let configs = HudiConfigs::new([
            ("hoodie.table.partition.fields", "ts"),
            ("hoodie.keygen.timebased.timestamp.type", "INVALID_TYPE"),
            ("hoodie.keygen.timebased.output.dateformat", "yyyy/MM/dd"),
        ]);
        assert!(
            TimestampBasedKeyGenerator::from_configs(&configs)
                .unwrap_err()
                .to_string()
                .contains("Unsupported timestamp type")
        );

        // Invalid timezone
        let configs = HudiConfigs::new([
            ("hoodie.table.partition.fields", "ts"),
            ("hoodie.keygen.timebased.timestamp.type", "UNIX_TIMESTAMP"),
            ("hoodie.keygen.timebased.output.dateformat", "yyyy/MM/dd"),
            (
                "hoodie.keygen.timebased.output.timezone",
                "Invalid/Timezone",
            ),
        ]);
        assert!(TimestampBasedKeyGenerator::from_configs(&configs).is_err());

        // Invalid input timezone
        let configs = HudiConfigs::new([
            ("hoodie.table.partition.fields", "ts"),
            ("hoodie.keygen.timebased.timestamp.type", "DATE_STRING"),
            ("hoodie.keygen.timebased.input.dateformat", "yyyy-MM-dd"),
            ("hoodie.keygen.timebased.output.dateformat", "yyyy/MM/dd"),
            ("hoodie.keygen.timebased.input.timezone", "Invalid/Timezone"),
        ]);
        assert!(
            TimestampBasedKeyGenerator::from_configs(&configs)
                .unwrap_err()
                .to_string()
                .contains("Invalid input timezone")
        );
    }

    #[test]
    fn test_timezone_config_and_partition_path() {
        // output.timezone shifts date components
        let configs = HudiConfigs::new([
            ("hoodie.table.partition.fields", "ts"),
            ("hoodie.keygen.timebased.timestamp.type", "UNIX_TIMESTAMP"),
            ("hoodie.keygen.timebased.output.dateformat", "yyyy/MM/dd"),
            (
                "hoodie.keygen.timebased.output.timezone",
                "America/New_York",
            ),
            ("hoodie.datasource.write.hive_style_partitioning", "true"),
        ]);
        let keygen = TimestampBasedKeyGenerator::from_configs(&configs).unwrap();

        // 2024-01-25 03:00:00 UTC = 2024-01-24 22:00:00 EST
        let dt = keygen.parse_filter_literal("1706151600").unwrap();
        assert_eq!(
            keygen.render_partition_path(keygen.output_format.as_deref().unwrap(), &dt),
            "ts=2024/01/24"
        );

        // Fallback: hoodie.keygen.timebased.timezone used when output.timezone absent
        let configs = HudiConfigs::new([
            ("hoodie.table.partition.fields", "ts"),
            ("hoodie.keygen.timebased.timestamp.type", "UNIX_TIMESTAMP"),
            ("hoodie.keygen.timebased.output.dateformat", "yyyy/MM/dd"),
            ("hoodie.keygen.timebased.timezone", "Asia/Tokyo"),
            ("hoodie.datasource.write.hive_style_partitioning", "true"),
        ]);
        let keygen = TimestampBasedKeyGenerator::from_configs(&configs).unwrap();
        assert_eq!(keygen.output_timezone, chrono_tz::Asia::Tokyo);

        // 2024-01-25 20:00:00 UTC = 2024-01-26 05:00:00 JST
        let dt = keygen.parse_filter_literal("1706212800").unwrap();
        assert_eq!(
            keygen.render_partition_path(keygen.output_format.as_deref().unwrap(), &dt),
            "ts=2024/01/26"
        );

        // Precedence: deprecated shared `timezone` wins over specific `output.timezone`
        let configs = HudiConfigs::new([
            ("hoodie.table.partition.fields", "ts"),
            ("hoodie.keygen.timebased.timestamp.type", "UNIX_TIMESTAMP"),
            ("hoodie.keygen.timebased.output.dateformat", "yyyy/MM/dd"),
            (
                "hoodie.keygen.timebased.output.timezone",
                "America/New_York",
            ),
            ("hoodie.keygen.timebased.timezone", "Asia/Tokyo"),
            ("hoodie.datasource.write.hive_style_partitioning", "true"),
        ]);
        let keygen = TimestampBasedKeyGenerator::from_configs(&configs).unwrap();
        assert_eq!(keygen.output_timezone, chrono_tz::Asia::Tokyo);
    }

    fn assert_kept_unchanged(keygen: &TimestampBasedKeyGenerator, filter: &Filter) {
        let transformed = keygen.transform_filter(filter).unwrap();
        assert_eq!(format!("{transformed:?}"), format!("[{filter:?}]"));
    }

    #[test]
    fn test_transform_filter() {
        // Equality: DATE_STRING → single _hoodie_partition_path filter with full path
        let keygen =
            TimestampBasedKeyGenerator::from_configs(&create_test_configs_date_string()).unwrap();

        let filter = Filter {
            field: "ts_str".to_string(),
            operator: ExprOperator::Eq,
            values: vec!["2023-04-01T12:01:00.123Z".to_string()],
        };
        let transformed = keygen.transform_filter(&filter).unwrap();
        assert_eq!(transformed.len(), 1);
        assert_eq!(transformed[0].field, "_hoodie_partition_path");
        assert_eq!(transformed[0].operator, ExprOperator::Eq);
        assert_eq!(transformed[0].values[0], "ts_str=2023/04/01/12");

        // Non-hive-style equality
        let keygen =
            TimestampBasedKeyGenerator::from_configs(&create_test_configs_unix_timestamp())
                .unwrap();
        // 2024-01-25 00:00:00 UTC = 1706140800 seconds
        let filter = Filter {
            field: "event_timestamp".to_string(),
            operator: ExprOperator::Eq,
            values: vec!["1706140800".to_string()],
        };
        let transformed = keygen.transform_filter(&filter).unwrap();
        assert_eq!(transformed.len(), 1);
        assert_eq!(transformed[0].values[0], "2024/01/25");

        // Negative predicates must be evaluated against the original timestamps.
        let keygen =
            TimestampBasedKeyGenerator::from_configs(&create_test_configs_date_string()).unwrap();
        let filter = Filter {
            field: "ts_str".to_string(),
            operator: ExprOperator::Ne,
            values: vec!["2023-04-01T12:01:00.123Z".to_string()],
        };
        assert_kept_unchanged(&keygen, &filter);

        // Range operators: Gt/Gte → Gte, Lt/Lte → Lte (safe widening)
        let keygen =
            TimestampBasedKeyGenerator::from_configs(&create_test_configs_unix_timestamp())
                .unwrap();
        for (input_op, expected_op) in [
            (ExprOperator::Gt, ExprOperator::Gte),
            (ExprOperator::Gte, ExprOperator::Gte),
            (ExprOperator::Lt, ExprOperator::Lte),
            (ExprOperator::Lte, ExprOperator::Lte),
        ] {
            let filter = Filter {
                field: "event_timestamp".to_string(),
                operator: input_op,
                values: vec!["1706140800".to_string()],
            };
            let transformed = keygen.transform_filter(&filter).unwrap();
            assert_eq!(transformed.len(), 1, "Expected 1 filter for {input_op:?}");
            assert_eq!(transformed[0].field, "_hoodie_partition_path");
            assert_eq!(transformed[0].values[0], "2024/01/25");
            assert_eq!(
                transformed[0].operator, expected_op,
                "{input_op:?} should coerce to {expected_op:?}"
            );
        }

        // Non-source field passes through unchanged
        let keygen =
            TimestampBasedKeyGenerator::from_configs(&create_test_configs_date_string()).unwrap();
        let filter = Filter {
            field: "other_field".to_string(),
            operator: ExprOperator::Eq,
            values: vec!["value".to_string()],
        };
        let transformed = keygen.transform_filter(&filter).unwrap();
        assert_eq!(transformed.len(), 1);
        assert_eq!(transformed[0].field, "other_field");

        // Invalid timestamp value produces error, not panic
        let unix_keygen =
            TimestampBasedKeyGenerator::from_configs(&create_test_configs_unix_timestamp())
                .unwrap();
        let filter = Filter {
            field: "event_timestamp".to_string(),
            operator: ExprOperator::Eq,
            values: vec!["not_a_number".to_string()],
        };
        assert!(unix_keygen.transform_filter(&filter).is_err());
    }

    #[test]
    fn test_transform_filter_rejects_struct_literal_without_value() {
        let keygen =
            TimestampBasedKeyGenerator::from_configs(&create_test_configs_date_string()).unwrap();
        for operator in [ExprOperator::Eq, ExprOperator::Gte] {
            let filter = Filter {
                field: "ts_str".to_string(),
                operator,
                values: vec![],
            };
            let err = keygen.transform_filter(&filter).unwrap_err();
            assert!(
                err.to_string().contains("requires exactly one value"),
                "unexpected error for {operator}: {err}"
            );
        }
    }

    #[test]
    fn test_transform_filter_in_not_in() {
        let keygen =
            TimestampBasedKeyGenerator::from_configs(&create_test_configs_date_string()).unwrap();

        // IN: multiple timestamps → multiple formatted paths in one filter
        let filter = Filter::new(
            "ts_str".to_string(),
            ExprOperator::In,
            vec![
                "2023-04-01T12:00:00.000Z".to_string(),
                "2023-06-15T08:00:00.000Z".to_string(),
            ],
        )
        .unwrap();
        let transformed = keygen.transform_filter(&filter).unwrap();
        assert_eq!(transformed.len(), 1);
        assert_eq!(transformed[0].operator, ExprOperator::In);
        assert_eq!(
            transformed[0].values,
            vec!["ts_str=2023/04/01/12", "ts_str=2023/06/15/08"]
        );

        // NOT IN
        let filter = Filter::new(
            "ts_str".to_string(),
            ExprOperator::NotIn,
            vec!["2023-04-01T12:00:00.000Z".to_string()],
        )
        .unwrap();
        assert_kept_unchanged(&keygen, &filter);
    }

    #[test]
    fn test_transform_filter_non_lex_sortable_skips_range() {
        // Format MM/dd/yyyy is not lex-sortable → range ops are kept unchanged
        let configs = HudiConfigs::new([
            ("hoodie.table.partition.fields", "ts"),
            ("hoodie.keygen.timebased.timestamp.type", "UNIX_TIMESTAMP"),
            ("hoodie.keygen.timebased.output.dateformat", "MM/dd/yyyy"),
            ("hoodie.datasource.write.hive_style_partitioning", "false"),
        ]);
        let keygen = TimestampBasedKeyGenerator::from_configs(&configs).unwrap();

        // Range ops still name the source field (skip pruning)
        let filter = Filter {
            field: "ts".to_string(),
            operator: ExprOperator::Gte,
            values: vec!["1706140800".to_string()],
        };
        assert_kept_unchanged(&keygen, &filter);

        // But Eq still works
        let filter = Filter {
            field: "ts".to_string(),
            operator: ExprOperator::Eq,
            values: vec!["1706140800".to_string()],
        };
        let transformed = keygen.transform_filter(&filter).unwrap();
        assert_eq!(transformed.len(), 1);
        assert_eq!(transformed[0].operator, ExprOperator::Eq);
    }

    /// A range bound whose year does not have four digits in the output timezone does not
    /// sort against the other partition paths, so it is kept unchanged.
    #[test]
    fn test_transform_filter_range_needs_a_four_digit_year() {
        let make_keygen = |timezone: &str| {
            TimestampBasedKeyGenerator::from_configs(&HudiConfigs::new([
                ("hoodie.table.partition.fields", "ts"),
                (
                    "hoodie.keygen.timebased.timestamp.type",
                    "EPOCHMICROSECONDS",
                ),
                ("hoodie.keygen.timebased.output.dateformat", "yyyy-MM-dd"),
                ("hoodie.keygen.timebased.timezone", timezone),
                ("hoodie.datasource.write.hive_style_partitioning", "true"),
            ]))
            .unwrap()
        };
        // Each instant is spelled as a datetime and as epoch microseconds.
        for (literals, utc_path, other_timezone) in [
            (
                ["9999-12-31T23:59:59Z", "253402300799000000"],
                "ts=9999-12-31",
                "Asia/Tokyo",
            ),
            (
                ["0000-01-01T00:00:00Z", "-62167219200000000"],
                "ts=0000-01-01",
                "America/New_York",
            ),
        ] {
            for literal in literals {
                for operator in [
                    ExprOperator::Gt,
                    ExprOperator::Gte,
                    ExprOperator::Lt,
                    ExprOperator::Lte,
                ] {
                    let filter = Filter {
                        field: "ts".to_string(),
                        operator,
                        values: vec![literal.to_string()],
                    };
                    assert_kept_unchanged(&make_keygen(other_timezone), &filter);

                    let transformed = make_keygen("UTC").transform_filter(&filter).unwrap();
                    assert_eq!(transformed[0].field, "_hoodie_partition_path");
                    assert_eq!(transformed[0].values, vec![utc_path], "{literal}");
                }
            }
        }
    }

    /// The writer pads the digits of a year before 0000 and puts the sign in front of them.
    #[test]
    fn test_transform_filter_pads_a_negative_year_like_joda() {
        let keygen = TimestampBasedKeyGenerator::from_configs(&HudiConfigs::new([
            ("hoodie.table.partition.fields", "ts"),
            (
                "hoodie.keygen.timebased.timestamp.type",
                "EPOCHMICROSECONDS",
            ),
            ("hoodie.keygen.timebased.output.dateformat", "yyyy-MM-dd"),
            ("hoodie.keygen.timebased.timezone", "America/New_York"),
            ("hoodie.datasource.write.hive_style_partitioning", "true"),
        ]))
        .unwrap();
        // 0000-01-01T00:00:00Z
        let filter = Filter {
            field: "ts".to_string(),
            operator: ExprOperator::Eq,
            values: vec!["-62167219200000000".to_string()],
        };
        let transformed = keygen.transform_filter(&filter).unwrap();
        assert_eq!(transformed[0].values, vec!["ts=-0001-12-31"]);
    }

    /// A scalar too large for milliseconds is an error, not a wrapped value that names an
    /// unrelated partition.
    #[test]
    fn test_scalar_literal_overflow_fails() {
        for unit in ["SECONDS", "MINUTES", "HOURS", "DAYS"] {
            let keygen = TimestampBasedKeyGenerator::from_configs(&HudiConfigs::new([
                ("hoodie.table.partition.fields", "ts"),
                ("hoodie.keygen.timebased.timestamp.type", "SCALAR"),
                ("hoodie.keygen.timebased.timestamp.scalar.time.unit", unit),
                ("hoodie.keygen.timebased.output.dateformat", "yyyy-MM-dd"),
            ]))
            .unwrap();
            for literal in [i64::MAX, i64::MIN] {
                let err = keygen
                    .parse_filter_literal(&literal.to_string())
                    .unwrap_err();
                assert!(
                    matches!(err, CoreError::TimestampParsingError(_)),
                    "{unit} {literal}: {err}"
                );
            }
        }
    }

    #[test]
    fn test_is_lex_sortable_format() {
        let make_keygen = |fmt: &str| -> TimestampBasedKeyGenerator {
            let configs = HudiConfigs::new([
                ("hoodie.table.partition.fields", "ts"),
                ("hoodie.keygen.timebased.timestamp.type", "UNIX_TIMESTAMP"),
                ("hoodie.keygen.timebased.output.dateformat", fmt),
                ("hoodie.datasource.write.hive_style_partitioning", "false"),
            ]);
            TimestampBasedKeyGenerator::from_configs(&configs).unwrap()
        };

        // Lex-sortable formats
        assert!(make_keygen("yyyy/MM/dd").is_lex_sortable_format());
        assert!(make_keygen("yyyy/MM/dd/HH").is_lex_sortable_format());
        assert!(make_keygen("yyyy/MM").is_lex_sortable_format());
        assert!(make_keygen("yyyy").is_lex_sortable_format());
        assert!(make_keygen("yyyyMMdd").is_lex_sortable_format());
        assert!(make_keygen("yyyyMMddHH").is_lex_sortable_format());
        assert!(make_keygen("yyyy-MM-dd").is_lex_sortable_format());

        // Not lex-sortable
        assert!(!make_keygen("MM/dd/yyyy").is_lex_sortable_format());
        assert!(!make_keygen("dd/MM/yyyy").is_lex_sortable_format());
        assert!(!make_keygen("ddMMyyyy").is_lex_sortable_format());
        // A skipped field breaks chronological order, as does a missing year.
        assert!(!make_keygen("yyyy/dd").is_lex_sortable_format());
        assert!(!make_keygen("yyyy/MM/HH").is_lex_sortable_format());
        assert!(!make_keygen("MM/dd").is_lex_sortable_format());

        // A quoted literal is fixed text and does not affect the order.
        assert!(make_keygen("yyyy-MM-dd'T'HH").is_lex_sortable_format());
        // A format this reader cannot reproduce cannot be compared at all.
        assert!(!make_keygen("yyyy-MM-dd HH:mm:ss.SSS").is_lex_sortable_format());
    }

    #[test]
    fn test_parse_output_format_follows_joda_quoting() {
        use DateField::*;
        use OutputToken::{Field, Literal};
        let lit = |s: &str| Literal(s.to_string());

        assert_eq!(
            parse_output_format("yyyy-MM-dd'T'HH"),
            Some(vec![
                Field(Year),
                lit("-"),
                Field(Month),
                lit("-"),
                Field(Day),
                lit("T"),
                Field(Hour),
            ])
        );
        // `''` is a single quote, inside or outside a quoted run.
        assert_eq!(
            parse_output_format("yyyy''MM'o''clock'"),
            Some(vec![Field(Year), lit("'"), Field(Month), lit("o'clock")])
        );
        // Pattern letters inside quotes are literal text.
        assert_eq!(
            parse_output_format("'yyyy'yyyy"),
            Some(vec![lit("yyyy"), Field(Year)])
        );
        assert_eq!(
            parse_output_format("yyyy/MM/dd/HH/mm/ss"),
            Some(vec![
                Field(Year),
                lit("/"),
                Field(Month),
                lit("/"),
                Field(Day),
                lit("/"),
                Field(Hour),
                lit("/"),
                Field(Minute),
                lit("/"),
                Field(Second),
            ])
        );

        for unsupported in [
            "yy/MM/dd",
            "yyyy-M-d",
            "yyyy-MM-dd HH:mm:ss.SSS",
            "EEE",
            "yyyyMMddZ",
            "yyyy-MM-dd'T",
        ] {
            assert_eq!(parse_output_format(unsupported), None, "{unsupported}");
        }
    }

    #[test]
    fn test_input_format_follows_joda_quoting() {
        let keygen_for = |input_dateformat: &str| {
            TimestampBasedKeyGenerator::from_configs(&HudiConfigs::new([
                ("hoodie.table.partition.fields", "ts"),
                ("hoodie.keygen.timebased.timestamp.type", "DATE_STRING"),
                ("hoodie.keygen.timebased.input.dateformat", input_dateformat),
                ("hoodie.keygen.timebased.output.dateformat", "yyyy/MM/dd/HH"),
            ]))
        };

        for (input_dateformat, value) in [
            ("yyyy-MM-dd'T'HH:mm:ss'Z'", "2024-03-01T05:06:07Z"),
            ("yyyy-MM-dd' at 'HH:mm", "2024-03-01 at 05:06"),
            ("yyyyMMdd''HHmm", "20240301'0506"),
            ("'day 'yyyy-MM-dd' at 'HH:mm", "day 2024-03-01 at 05:06"),
            ("yyyy-MM-dd HH:mm'%'", "2024-03-01 05:06%"),
            ("yyyy-MM-dd'T'HH:mm:ssZZ", "2024-03-01T07:06:07+02:00"),
            ("yyyy-MM-dd'T'HH:mm:ss.SSSZ", "2024-03-01T05:06:07.123Z"),
        ] {
            let dt = keygen_for(input_dateformat)
                .unwrap()
                .parse_filter_literal(value)
                .unwrap_or_else(|e| panic!("{input_dateformat} / {value}: {e}"));
            assert_eq!(
                (dt.year(), dt.month(), dt.day(), dt.hour()),
                (2024, 3, 1, 5),
                "{input_dateformat}"
            );
        }

        for unsupported in [
            "yyyy-MM-dd hh:mm a",
            "EEE, dd MMM yyyy",
            "yy-MM-dd",
            "yyyy-MM-dd'T",
        ] {
            let err = keygen_for(unsupported).unwrap_err().to_string();
            assert!(err.contains("input.dateformat"), "{unsupported}: {err}");
        }
    }

    #[test]
    fn test_input_format_defaults_missing_time_fields_to_zero() {
        let keygen_for = |input_dateformat: &str, input_timezone: Option<&str>| {
            let mut options = vec![
                ("hoodie.table.partition.fields", "ts"),
                ("hoodie.keygen.timebased.timestamp.type", "DATE_STRING"),
                ("hoodie.keygen.timebased.input.dateformat", input_dateformat),
                ("hoodie.keygen.timebased.output.dateformat", "yyyy/MM/dd/HH"),
            ];
            if let Some(tz) = input_timezone {
                options.push(("hoodie.keygen.timebased.input.timezone", tz));
            }
            TimestampBasedKeyGenerator::from_configs(&HudiConfigs::new(options)).unwrap()
        };

        // Joda leaves an absent time field at zero, so a date-only value is midnight.
        let mut failures = Vec::new();
        for (input_dateformat, input_timezone, value, expected) in [
            ("yyyy-MM-dd", None, "2024-03-01", "2024-03-01T00:00:00Z"),
            ("yyyyMMdd", None, "20240301", "2024-03-01T00:00:00Z"),
            (
                "yyyy-MM-dd HH",
                None,
                "2024-03-01 05",
                "2024-03-01T05:00:00Z",
            ),
            (
                "yyyy-MM-dd'T'HH",
                None,
                "2024-03-01T05",
                "2024-03-01T05:00:00Z",
            ),
            ("yyyyMMdd''HH", None, "20240301'05", "2024-03-01T05:00:00Z"),
            (
                "yyyy-MM-dd HHZ",
                None,
                "2024-03-01 07+0200",
                "2024-03-01T05:00:00Z",
            ),
            (
                "yyyy-MM-dd",
                Some("Asia/Tokyo"),
                "2024-03-01",
                "2024-02-29T15:00:00Z",
            ),
        ] {
            match keygen_for(input_dateformat, input_timezone).parse_filter_literal(value) {
                Ok(dt) if dt.to_rfc3339_opts(chrono::SecondsFormat::Secs, true) == expected => {}
                other => failures.push(format!("{input_dateformat} / {value}: {other:?}")),
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    #[test]
    fn test_unsupported_output_format_keeps_filter_unchanged() {
        let configs = HudiConfigs::new([
            ("hoodie.table.partition.fields", "ts"),
            ("hoodie.keygen.timebased.timestamp.type", "UNIX_TIMESTAMP"),
            (
                "hoodie.keygen.timebased.output.dateformat",
                "yyyy/MM/dd HH:mm:ss.SSS",
            ),
            ("hoodie.datasource.write.hive_style_partitioning", "false"),
        ]);
        let keygen = TimestampBasedKeyGenerator::from_configs(&configs).unwrap();
        for operator in [
            ExprOperator::Eq,
            ExprOperator::In,
            ExprOperator::Lt,
            ExprOperator::Gte,
        ] {
            let filter = Filter {
                field: "ts".to_string(),
                operator,
                values: vec!["1706151600".to_string()],
            };
            assert_kept_unchanged(&keygen, &filter);
        }
    }

    fn epoch_keygen(timestamp_type: &str) -> TimestampBasedKeyGenerator {
        TimestampBasedKeyGenerator::from_configs(&HudiConfigs::new([
            ("hoodie.table.partition.fields", "ts"),
            (
                "hoodie.table.keygenerator.class",
                "org.apache.hudi.keygen.TimestampBasedKeyGenerator",
            ),
            ("hoodie.keygen.timebased.timestamp.type", timestamp_type),
            ("hoodie.keygen.timebased.output.dateformat", "yyyy-MM-dd"),
            ("hoodie.keygen.timebased.timezone", "UTC"),
            ("hoodie.datasource.write.hive_style_partitioning", "true"),
        ]))
        .unwrap()
    }

    fn partition_path_for(keygen: &TimestampBasedKeyGenerator, literal: &str) -> String {
        let filter = Filter {
            field: keygen.source_field.clone(),
            operator: ExprOperator::Eq,
            values: vec![literal.to_string()],
        };
        let transformed = keygen.transform_filter(&filter).unwrap();
        assert_eq!(transformed.len(), 1, "{literal}");
        transformed[0].values[0].clone()
    }

    /// A table whose partition column is a real timestamp can only declare an epoch type
    /// honestly, but a query never spells a timestamp as an epoch integer. The literal is
    /// parsed by its own spelling when the configured encoding rejects it.
    #[test]
    fn test_parse_filter_literal_epoch_micros_accepts_datetime_literals() {
        let timestamp_type = "EPOCHMICROSECONDS";
        let keygen = epoch_keygen(timestamp_type);
        for literal in [
            "2024-03-01T08:00:00Z",
            "2024-03-01T08:00:00.123Z",
            "2024-03-01T09:00:00+01:00",
            "2024-03-01 09:00:00+01:00",
            "2024-03-01T09:00:00.000+0100",
            "2024-03-01T08:00:00",
            "2024-03-01 08:00:00",
            "2024-03-01 08:00:00.5",
            "2024-03-01",
        ] {
            assert_eq!(
                partition_path_for(&keygen, literal),
                "ts=2024-03-01",
                "{timestamp_type} with literal {literal}"
            );
        }
        // An offset moves the instant across the day boundary in UTC.
        assert_eq!(
            partition_path_for(&keygen, "2024-03-01T00:30:00+01:00"),
            "ts=2024-02-29",
            "{timestamp_type}"
        );
    }

    /// Only `EPOCHMICROSECONDS` is known to be the unit a `TIMESTAMP` column hands the key
    /// generator; under the other epoch types the declared unit may not be the column's,
    /// so a datetime literal keeps its source error and the pruner leaves it unapplied.
    #[test]
    fn test_parse_filter_literal_other_epoch_types_reject_datetime_literals() {
        for timestamp_type in ["UNIX_TIMESTAMP", "EPOCHMILLISECONDS"] {
            let keygen = epoch_keygen(timestamp_type);
            for literal in ["2024-03-01T08:00:00Z", "2024-03-01 08:00:00", "2024-03-01"] {
                let filter = Filter {
                    field: keygen.source_field.clone(),
                    operator: ExprOperator::Gte,
                    values: vec![literal.to_string()],
                };
                assert!(
                    keygen.transform_filter(&filter).is_err(),
                    "{timestamp_type} with literal {literal}"
                );
            }
        }
    }

    /// Without a recorded output timezone the writer's zone is unknown, so a datetime literal
    /// must not name a partition: assuming UTC prunes the ones that hold the matching rows.
    #[test]
    fn test_parse_filter_literal_datetime_needs_a_recorded_output_timezone() {
        let keygen_with = |timezone: Option<&'static str>| {
            let mut options = vec![
                ("hoodie.table.partition.fields", "ts"),
                (
                    "hoodie.keygen.timebased.timestamp.type",
                    "EPOCHMICROSECONDS",
                ),
                ("hoodie.keygen.timebased.output.dateformat", "yyyy-MM-dd"),
            ];
            options.extend(timezone.map(|key| (key, "America/Los_Angeles")));
            TimestampBasedKeyGenerator::from_configs(&HudiConfigs::new(options)).unwrap()
        };
        let literal = "2024-02-29T00:00:00Z";

        let err = keygen_with(None).parse_filter_literal(literal).unwrap_err();
        assert!(matches!(err, CoreError::TimestampParsingError(_)), "{err}");

        for key in [
            "hoodie.keygen.timebased.timezone",
            "hoodie.keygen.timebased.output.timezone",
        ] {
            assert_eq!(
                partition_path_for(&keygen_with(Some(key)), literal),
                "2024-02-28",
                "{key}"
            );
        }
    }

    /// The configured encoding is tried first, so an epoch integer means exactly what it
    /// meant before the fallback existed, in the declared unit.
    #[test]
    fn test_parse_filter_literal_epoch_integers_keep_their_configured_unit() {
        // 2024-03-01T08:00:00Z
        for (timestamp_type, literal) in [
            ("UNIX_TIMESTAMP", "1709280000"),
            ("EPOCHMILLISECONDS", "1709280000000"),
            ("EPOCHMICROSECONDS", "1709280000000000"),
        ] {
            assert_eq!(
                partition_path_for(&epoch_keygen(timestamp_type), literal),
                "ts=2024-03-01",
                "{timestamp_type}"
            );
        }
    }

    /// The two spellings are disjoint, so the fallback cannot reinterpret an input the
    /// configured type already accepts: no epoch integer parses as a datetime, and no
    /// datetime parses as an integer.
    #[test]
    fn test_parse_filter_literal_literal_families_are_disjoint() {
        for epoch in [
            "0",
            "1709280000",
            "1709280000000",
            "1709280000000000",
            "-86400",
        ] {
            assert!(
                TimestampBasedKeyGenerator::parse_datetime_literal(epoch).is_none(),
                "{epoch} must not read as a datetime"
            );
        }
        for datetime in ["2024-03-01T08:00:00Z", "2024-03-01 08:00:00", "2024-03-01"] {
            assert!(
                datetime.parse::<i64>().is_err(),
                "{datetime} must not read as an integer"
            );
        }
    }

    /// For `DATE_STRING` the source column is a string that the row filter compares
    /// lexically, so only a literal in `input.dateformat` can name a partition; any other
    /// spelling keeps its source error, and the pruner then leaves the filter to row-level
    /// evaluation.
    #[test]
    fn test_parse_filter_literal_date_string_takes_only_its_input_format() {
        let keygen =
            TimestampBasedKeyGenerator::from_configs(&create_test_configs_date_string()).unwrap();
        assert_eq!(
            partition_path_for(&keygen, "2023-04-01T12:01:00.123Z"),
            "ts_str=2023/04/01/12",
            "the configured input format still applies"
        );
        for literal in [
            "2023-04-01 12:30:00",
            "2023-04-01",
            "2023-04-01 12:30:00+00:00",
            "1680350400",
        ] {
            let filter = Filter {
                field: keygen.source_field.clone(),
                operator: ExprOperator::Gt,
                values: vec![literal.to_string()],
            };
            assert!(keygen.transform_filter(&filter).is_err(), "{literal}");
        }
    }

    /// With `input.timezone` set the column holds local time as a string; a literal with
    /// its own offset in another spelling still sorts against that string lexically, so it
    /// must not be read as an instant either.
    #[test]
    fn test_parse_filter_literal_date_string_with_input_timezone_rejects_other_spellings() {
        let mut configs = create_test_configs_date_string().as_options();
        configs.insert(
            "hoodie.keygen.timebased.timezone".into(),
            "Asia/Tokyo".into(),
        );
        let keygen = TimestampBasedKeyGenerator::from_configs(&HudiConfigs::new(configs)).unwrap();
        for literal in [
            "2023-04-01T12:30:00",
            "2023-04-01 12:30:00",
            "2023-04-01",
            "2023-04-01 12:30:00+00:00",
        ] {
            let filter = Filter {
                field: keygen.source_field.clone(),
                operator: ExprOperator::Gt,
                values: vec![literal.to_string()],
            };
            assert!(keygen.transform_filter(&filter).is_err(), "{literal}");
        }
        // A literal in input.dateformat still prunes.
        assert_eq!(
            partition_path_for(&keygen, "2023-04-01T12:01:00.123+0900"),
            "ts_str=2023/04/01/12"
        );
    }

    /// A literal that is neither an epoch integer nor a datetime still errors, and the
    /// error names both attempts so the reader knows what was tried.
    #[test]
    fn test_parse_filter_literal_rejects_unparseable_literal_with_both_attempts_named() {
        let keygen = epoch_keygen("EPOCHMICROSECONDS");
        let filter = Filter {
            field: "ts".to_string(),
            operator: ExprOperator::Eq,
            values: vec!["yesterday".to_string()],
        };
        let err = keygen.transform_filter(&filter).unwrap_err().to_string();
        assert!(err.contains("'yesterday'"), "{err}");
        assert!(err.contains("EPOCHMICROSECONDS"), "{err}");
        assert!(err.contains("datetime or date"), "{err}");
    }
}
