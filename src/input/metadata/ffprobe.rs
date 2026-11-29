use super::AuxMetadata;
use serde::{de::Error as _, Deserialize, Deserializer, Serialize};
use std::{collections::HashMap, fmt::Display, str::FromStr, time::Duration};

/// Reads an optional number that ffprobe may write as a number, a string, an empty string or null.
fn deserialize_option_number_from_string<'de, T, D>(deserializer: D) -> Result<Option<T>, D::Error>
where
    D: Deserializer<'de>,
    T: FromStr + Deserialize<'de>,
    <T as FromStr>::Err: Display,
{
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum NumberOrText<T> {
        Text(String),
        Number(T),
        Null,
    }

    match NumberOrText::<T>::deserialize(deserializer)? {
        NumberOrText::Text(text) if text.is_empty() => Ok(None),
        NumberOrText::Text(text) => text.parse().map(Some).map_err(D::Error::custom),
        NumberOrText::Number(number) => Ok(Some(number)),
        NumberOrText::Null => Ok(None),
    }
}

/// Reads a flag that ffprobe may write as a bool, 0/1, 0.0/1.0, or any of those as a string.
fn deserialize_bool_from_anything<'de, D>(deserializer: D) -> Result<bool, D::Error>
where
    D: Deserializer<'de>,
{
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Flag {
        Text(String),
        Int(i64),
        Float(f64),
        Bool(bool),
    }

    fn from_int<E: serde::de::Error>(value: i64) -> Result<bool, E> {
        match value {
            1 => Ok(true),
            0 => Ok(false),
            _ => Err(E::custom("The number is neither 1 nor 0")),
        }
    }

    fn from_float<E: serde::de::Error>(value: f64) -> Result<bool, E> {
        if (value - 1.0).abs() < f64::EPSILON {
            Ok(true)
        } else if value == 0.0 {
            Ok(false)
        } else {
            Err(E::custom("The number is neither 1.0 nor 0.0"))
        }
    }

    match Flag::deserialize(deserializer)? {
        Flag::Bool(value) => Ok(value),
        Flag::Int(value) => from_int(value),
        Flag::Float(value) => from_float(value),
        Flag::Text(text) =>
            if let Ok(value) = text.to_lowercase().parse::<bool>() {
                Ok(value)
            } else if let Ok(value) = text.parse::<i64>() {
                from_int(value)
            } else if let Ok(value) = text.parse::<f64>() {
                from_float(value)
            } else {
                Err(D::Error::custom(format!(
                    "Could not parse a bool from {text:?}"
                )))
            },
    }
}

// These have been put together by looking at ffprobe's output
// and the canonical data formats given in
// https://github.com/FFmpeg/FFmpeg/blob/master/doc/ffprobe.xsd

#[derive(Deserialize, Serialize)]
pub struct Output {
    pub streams: Vec<Stream>,
    pub format: Format,
}

#[derive(Deserialize, Serialize)]
pub struct Stream {
    pub index: u64,
    pub codec_name: Option<String>,
    pub codec_long_name: Option<String>,
    pub profile: Option<String>,
    pub codec_type: Option<String>,
    pub codec_tag: String,
    pub codec_tag_string: String,
    pub extradata: Option<String>,
    pub extradata_size: Option<u64>,
    pub extradata_hash: Option<String>,

    // Video attributes skipped.
    pub sample_fmt: Option<String>,
    #[serde(deserialize_with = "deserialize_option_number_from_string")]
    pub sample_rate: Option<u32>,
    pub channels: Option<u32>,
    pub channel_layout: Option<String>,
    pub bits_per_sample: Option<u32>,

    pub id: Option<String>,
    pub r_frame_rate: String,
    pub avg_frame_rate: String,
    pub time_base: String,
    pub start_pts: Option<i64>,
    #[serde(deserialize_with = "deserialize_option_number_from_string")]
    pub start_time: Option<f64>,
    pub duration_ts: Option<u64>,
    #[serde(deserialize_with = "deserialize_option_number_from_string")]
    pub duration: Option<f64>,
    #[serde(deserialize_with = "deserialize_option_number_from_string")]
    pub bit_rate: Option<u64>,
    #[serde(deserialize_with = "deserialize_option_number_from_string")]
    pub max_bit_rate: Option<u64>,
    pub bits_per_raw_sample: Option<u64>,
    pub nb_frames: Option<u64>,
    pub nb_read_frames: Option<u64>,
    pub nb_read_packets: Option<u64>,

    // Side Data List skipped.
    pub disposition: Option<Disposition>,
    pub tags: Option<HashMap<String, String>>,
}

#[allow(clippy::struct_excessive_bools)]
#[derive(Deserialize, Serialize)]
pub struct Disposition {
    #[serde(deserialize_with = "deserialize_bool_from_anything")]
    pub default: bool,
    #[serde(deserialize_with = "deserialize_bool_from_anything")]
    pub dub: bool,
    #[serde(deserialize_with = "deserialize_bool_from_anything")]
    pub original: bool,
    #[serde(deserialize_with = "deserialize_bool_from_anything")]
    pub comment: bool,
    #[serde(deserialize_with = "deserialize_bool_from_anything")]
    pub lyrics: bool,
    #[serde(deserialize_with = "deserialize_bool_from_anything")]
    pub karaoke: bool,
    #[serde(deserialize_with = "deserialize_bool_from_anything")]
    pub forced: bool,
    #[serde(deserialize_with = "deserialize_bool_from_anything")]
    pub hearing_impaired: bool,
    #[serde(deserialize_with = "deserialize_bool_from_anything")]
    pub visual_impaired: bool,
    #[serde(deserialize_with = "deserialize_bool_from_anything")]
    pub clean_effects: bool,
    #[serde(deserialize_with = "deserialize_bool_from_anything")]
    pub attached_pic: bool,
    #[serde(deserialize_with = "deserialize_bool_from_anything")]
    pub timed_thumbnails: bool,
    #[serde(deserialize_with = "deserialize_bool_from_anything")]
    pub captions: bool,
    #[serde(deserialize_with = "deserialize_bool_from_anything")]
    pub descriptions: bool,
    #[serde(deserialize_with = "deserialize_bool_from_anything")]
    pub metadata: bool,
    #[serde(deserialize_with = "deserialize_bool_from_anything")]
    pub dependent: bool,
    #[serde(deserialize_with = "deserialize_bool_from_anything")]
    pub still_image: bool,
}

#[derive(Deserialize, Serialize)]
pub struct Format {
    pub filename: String,
    pub nb_streams: u64,
    pub nb_programs: u64,
    #[serde(rename = "format_name")]
    pub name: String,
    #[serde(rename = "format_long_name")]
    pub long_name: Option<String>,

    #[serde(deserialize_with = "deserialize_option_number_from_string")]
    pub start_time: Option<f64>,
    #[serde(deserialize_with = "deserialize_option_number_from_string")]
    pub duration: Option<f64>,
    #[serde(deserialize_with = "deserialize_option_number_from_string")]
    pub size: Option<u64>,
    #[serde(deserialize_with = "deserialize_option_number_from_string")]
    pub bit_rate: Option<u64>,

    pub probe_score: i64,
    pub tags: Option<HashMap<String, String>>,
}

fn apply_tags(tag_map: HashMap<String, String>, dest: &mut AuxMetadata) {
    for (k, v) in tag_map {
        match k.as_str().to_lowercase().as_str() {
            "title" => dest.title = Some(v),
            "album" => dest.album = Some(v),
            "artist" => dest.artist = Some(v),
            "date" => dest.date = Some(v),
            "channels" =>
                if let Ok(chans) = str::parse::<u8>(&v) {
                    dest.channels = Some(chans);
                },
            "sample_rate" =>
                if let Ok(samples) = str::parse::<u32>(&v) {
                    dest.sample_rate = Some(samples);
                },
            _ => {},
        }
    }
}

impl Output {
    pub fn into_aux_metadata(self) -> AuxMetadata {
        // Local patch: the start time was built from the duration. Also, ffprobe may
        // report negative, NaN or infinite values, on which `from_secs_f64` panics.
        let duration = self
            .format
            .duration
            .and_then(|v| Duration::try_from_secs_f64(v).ok());
        let start_time = self
            .format
            .start_time
            .filter(|v| v.is_finite())
            .map(|v| v.max(0.0))
            .and_then(|v| Duration::try_from_secs_f64(v).ok());

        let mut out = AuxMetadata {
            start_time,
            duration,

            ..AuxMetadata::default()
        };

        if let Some(tags) = self.format.tags {
            apply_tags(tags, &mut out);
        }

        for stream in self.streams {
            if stream.codec_type.as_deref() != Some("audio") {
                continue;
            }

            if let Some(tags) = stream.tags {
                apply_tags(tags, &mut out);
            }
        }

        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn format_json(start_time: &str, duration: &str, size: &str, bit_rate: &str) -> String {
        format!(
            r#"{{"filename":"a.webm","nb_streams":1,"nb_programs":0,"format_name":"matroska,webm",
            "start_time":{start_time},"duration":{duration},"size":{size},"bit_rate":{bit_rate},
            "probe_score":100}}"#
        )
    }

    fn disposition_json(values: [&str; 17]) -> String {
        let names = [
            "default",
            "dub",
            "original",
            "comment",
            "lyrics",
            "karaoke",
            "forced",
            "hearing_impaired",
            "visual_impaired",
            "clean_effects",
            "attached_pic",
            "timed_thumbnails",
            "captions",
            "descriptions",
            "metadata",
            "dependent",
            "still_image",
        ];
        let fields: Vec<String> = names
            .iter()
            .zip(values)
            .map(|(name, value)| format!(r#""{name}":{value}"#))
            .collect();
        format!("{{{}}}", fields.join(","))
    }

    #[test]
    fn numbers_are_read_from_numbers_strings_empty_strings_and_null() {
        let format: Format =
            serde_json::from_str(&format_json(r#""1.5""#, "2.25", r#""""#, "null")).unwrap();
        assert_eq!(format.start_time, Some(1.5));
        assert_eq!(format.duration, Some(2.25));
        assert_eq!(format.size, None);
        assert_eq!(format.bit_rate, None);

        let format: Format =
            serde_json::from_str(&format_json("null", r#""3""#, r#""1024""#, "128000")).unwrap();
        assert_eq!(format.start_time, None);
        assert_eq!(format.duration, Some(3.0));
        assert_eq!(format.size, Some(1024));
        assert_eq!(format.bit_rate, Some(128_000));
    }

    fn aux_metadata_of(start_time: &str, duration: &str) -> AuxMetadata {
        let json = format!(
            r#"{{"streams":[],"format":{}}}"#,
            format_json(start_time, duration, "null", "null")
        );
        serde_json::from_str::<Output>(&json)
            .unwrap()
            .into_aux_metadata()
    }

    // Local patch: the start time comes from the start time, not the duration, and
    // values which `Duration` cannot hold are dropped rather than panicking.
    #[test]
    fn aux_metadata_times_are_read_safely() {
        let meta = aux_metadata_of("1.5", "10");
        assert_eq!(meta.start_time, Some(Duration::from_millis(1500)));
        assert_eq!(meta.duration, Some(Duration::from_secs(10)));

        let meta = aux_metadata_of("-0.5", r#""-3""#);
        assert_eq!(meta.start_time, Some(Duration::ZERO));
        assert_eq!(meta.duration, None);

        let meta = aux_metadata_of(r#""NaN""#, r#""inf""#);
        assert_eq!(meta.start_time, None);
        assert_eq!(meta.duration, None);
    }

    #[test]
    fn number_that_does_not_parse_is_an_error() {
        let result = serde_json::from_str::<Format>(&format_json(r#""abc""#, "1", "1", "1"));
        assert!(result.is_err());
    }

    #[test]
    fn bools_are_read_from_numbers_strings_and_bools() {
        let mut values = ["0"; 17];
        values[0] = "1";
        values[1] = "0";
        values[2] = r#""true""#;
        values[3] = r#""0""#;
        values[4] = "false";
        values[5] = r#""1""#;
        values[6] = "1.0";
        values[7] = r#""TRUE""#;
        values[8] = r#""0.0""#;
        let disposition: Disposition = serde_json::from_str(&disposition_json(values)).unwrap();
        assert!(disposition.default);
        assert!(!disposition.dub);
        assert!(disposition.original);
        assert!(!disposition.comment);
        assert!(!disposition.lyrics);
        assert!(disposition.karaoke);
        assert!(disposition.forced);
        assert!(disposition.hearing_impaired);
        assert!(!disposition.visual_impaired);
        assert!(!disposition.still_image);
    }

    #[test]
    fn bool_from_other_number_or_text_is_an_error() {
        for bad in ["2", "0.5", r#""yes""#, r#""2""#] {
            let mut values = ["0"; 17];
            values[0] = bad;
            let result = serde_json::from_str::<Disposition>(&disposition_json(values));
            assert!(result.is_err(), "{bad} should not parse as a bool");
        }
    }
}
