#![allow(
    clippy::approx_constant,
    clippy::bool_assert_comparison,
    clippy::module_inception
)]

#[cfg(test)]
mod tests {
    use crate::types::{Format, FromSql, ToSql, Type};

    #[test]
    fn test_bool_text() {
        let ty = Type::BOOL;
        assert_eq!(bool::from_sql(&ty, Some(b"t"), Format::Text).unwrap(), true);
        assert_eq!(
            bool::from_sql(&ty, Some(b"f"), Format::Text).unwrap(),
            false
        );
        assert_eq!(
            bool::from_sql(&ty, Some(b"true"), Format::Text).unwrap(),
            true
        );
        assert_eq!(
            bool::from_sql(&ty, Some(b"FALSE"), Format::Text).unwrap(),
            false
        );
    }

    #[test]
    fn test_bool_binary() {
        let ty = Type::BOOL;
        assert_eq!(
            bool::from_sql(&ty, Some(&[1]), Format::Binary).unwrap(),
            true
        );
        assert_eq!(
            bool::from_sql(&ty, Some(&[0]), Format::Binary).unwrap(),
            false
        );
    }

    #[test]
    fn test_i32_text() {
        let ty = Type::INT4;
        assert_eq!(i32::from_sql(&ty, Some(b"-42"), Format::Text).unwrap(), -42);
        assert_eq!(i32::from_sql(&ty, Some(b"0"), Format::Text).unwrap(), 0);
        assert_eq!(
            i32::from_sql(&ty, Some(b"2147483647"), Format::Text).unwrap(),
            i32::MAX
        );
    }

    #[test]
    fn test_i32_binary() {
        let ty = Type::INT4;
        assert_eq!(
            i32::from_sql(&ty, Some(&42i32.to_be_bytes()), Format::Binary).unwrap(),
            42
        );
        assert_eq!(
            i32::from_sql(&ty, Some(&(-1i32).to_be_bytes()), Format::Binary).unwrap(),
            -1
        );
    }

    #[test]
    fn test_i64_text() {
        let ty = Type::INT8;
        assert_eq!(
            i64::from_sql(&ty, Some(b"9223372036854775807"), Format::Text).unwrap(),
            i64::MAX
        );
    }

    #[test]
    fn test_i64_binary() {
        let ty = Type::INT8;
        assert_eq!(
            i64::from_sql(&ty, Some(&123456789i64.to_be_bytes()), Format::Binary).unwrap(),
            123456789
        );
    }

    #[test]
    fn test_f64_text() {
        let ty = Type::FLOAT8;
        assert!((f64::from_sql(&ty, Some(b"3.14"), Format::Text).unwrap() - 3.14).abs() < 0.001);
    }

    #[test]
    fn test_f64_binary() {
        let ty = Type::FLOAT8;
        assert_eq!(
            f64::from_sql(&ty, Some(&2.718f64.to_be_bytes()), Format::Binary).unwrap(),
            2.718
        );
    }

    #[test]
    fn test_string_text() {
        let ty = Type::TEXT;
        assert_eq!(
            String::from_sql(&ty, Some(b"hello world"), Format::Text).unwrap(),
            "hello world"
        );
    }

    #[test]
    fn test_string_text_invalid_utf8_fails() {
        let ty = Type::TEXT;
        assert!(String::from_sql(&ty, Some(&[0xFF, 0xFE]), Format::Text).is_err());
    }

    #[test]
    #[cfg(feature = "uuid")]
    fn test_uuid_text() {
        use uuid::Uuid;
        let ty = Type::UUID;
        let uuid_str = "550e8400-e29b-41d4-a716-446655440000";
        let uuid = Uuid::from_sql(&ty, Some(uuid_str.as_bytes()), Format::Text).unwrap();
        assert_eq!(uuid.to_string(), uuid_str);
    }

    #[test]
    #[cfg(feature = "uuid")]
    fn test_uuid_binary() {
        use uuid::Uuid;
        let ty = Type::UUID;
        let bytes = [
            0x55, 0x0e, 0x84, 0x00, 0xe2, 0x9b, 0x41, 0xd4, 0xa7, 0x16, 0x44, 0x66, 0x55, 0x44,
            0x00, 0x00,
        ];
        let uuid = Uuid::from_sql(&ty, Some(&bytes), Format::Binary).unwrap();
        assert_eq!(uuid.to_string(), "550e8400-e29b-41d4-a716-446655440000");
    }

    #[test]
    #[cfg(feature = "uuid")]
    fn test_uuid_binary_roundtrip() {
        use uuid::Uuid;
        let ty = Type::UUID;
        let original = Uuid::parse_str("a1a2a3a4-b1b2-c1c2-d1d2-d3d4d5d6d7d8").unwrap();

        let mut buf = Vec::new();
        original.to_sql(&ty, &mut buf, Format::Binary).unwrap();
        assert_eq!(buf.len(), 16);

        let decoded = Uuid::from_sql(&ty, Some(&buf), Format::Binary).unwrap();
        assert_eq!(original, decoded);
    }

    #[test]
    #[cfg(feature = "serde-json")]
    fn test_jsonb_binary() {
        use serde_json::json;
        let ty = Type::JSONB;
        let bytes = b"\x01{\"key\": 42}";
        let value = serde_json::Value::from_sql(&ty, Some(bytes), Format::Binary).unwrap();
        assert_eq!(value["key"], json!(42));
    }

    #[test]
    #[cfg(feature = "jiff")]
    fn test_jiff_timestamp_text() {
        use jiff::Timestamp;
        let ty = Type::TIMESTAMPTZ;
        let ts_rfc3339 = "2024-01-15T10:30:00Z";
        let ts = Timestamp::from_sql(&ty, Some(ts_rfc3339.as_bytes()), Format::Text).unwrap();
        assert_eq!(ts.to_string(), ts_rfc3339);

        // PostgreSQL space-separated TIMESTAMPTZ text format with short offset
        let pg_str = "2024-01-15 10:30:00+00";
        let ts_pg = Timestamp::from_sql(&ty, Some(pg_str.as_bytes()), Format::Text).unwrap();
        assert_eq!(ts_pg, ts);

        // PostgreSQL TIMESTAMP without offset (interpreted as UTC)
        let bare_str = "2024-01-15 10:30:00";
        let ts_bare =
            Timestamp::from_sql(&Type::TIMESTAMP, Some(bare_str.as_bytes()), Format::Text).unwrap();
        assert_eq!(ts_bare, ts);
    }

    #[test]
    #[cfg(feature = "jiff")]
    fn test_jiff_timestamp_binary() {
        use jiff::Timestamp;
        let ty = Type::TIMESTAMPTZ;
        let target: Timestamp = "2024-01-15T10:30:00Z".parse().unwrap();
        let pg_epoch: Timestamp = "2000-01-01T00:00:00Z".parse().unwrap();
        let usec = target.as_microsecond() - pg_epoch.as_microsecond();

        let bytes = usec.to_be_bytes();
        let decoded = Timestamp::from_sql(&ty, Some(&bytes), Format::Binary).unwrap();
        assert_eq!(decoded, target);
    }

    #[test]
    #[cfg(feature = "jiff")]
    fn test_jiff_timestamp_binary_roundtrip() {
        use jiff::Timestamp;
        let ty = Type::TIMESTAMPTZ;
        let original: Timestamp = "2024-06-15T12:00:00.123456Z".parse().unwrap();

        let mut buf = Vec::new();
        original.to_sql(&ty, &mut buf, Format::Binary).unwrap();
        assert_eq!(buf.len(), 8);

        let decoded = Timestamp::from_sql(&ty, Some(&buf), Format::Binary).unwrap();
        assert_eq!(original, decoded);
    }

    #[test]
    #[cfg(feature = "jiff")]
    fn test_jiff_civil_types_roundtrip() {
        use jiff::civil::{Date, DateTime, Time};

        let dt = DateTime::constant(2024, 6, 15, 12, 34, 56, 789_000_000);
        let mut buf = Vec::new();
        dt.to_sql(&Type::TIMESTAMP, &mut buf, Format::Binary)
            .unwrap();
        assert_eq!(buf.len(), 8);
        assert_eq!(
            DateTime::from_sql(&Type::TIMESTAMP, Some(&buf), Format::Binary).unwrap(),
            dt
        );
        buf.clear();
        dt.to_sql(&Type::TIMESTAMP, &mut buf, Format::Text).unwrap();
        assert_eq!(
            DateTime::from_sql(&Type::TIMESTAMP, Some(&buf), Format::Text).unwrap(),
            dt
        );

        let date = Date::constant(2024, 6, 15);
        buf.clear();
        date.to_sql(&Type::DATE, &mut buf, Format::Binary).unwrap();
        assert_eq!(buf.len(), 4);
        assert_eq!(
            Date::from_sql(&Type::DATE, Some(&buf), Format::Binary).unwrap(),
            date
        );
        buf.clear();
        date.to_sql(&Type::DATE, &mut buf, Format::Text).unwrap();
        assert_eq!(
            Date::from_sql(&Type::DATE, Some(&buf), Format::Text).unwrap(),
            date
        );

        let time = Time::constant(12, 34, 56, 789_000_000);
        buf.clear();
        time.to_sql(&Type::TIME, &mut buf, Format::Binary).unwrap();
        assert_eq!(buf.len(), 8);
        assert_eq!(
            Time::from_sql(&Type::TIME, Some(&buf), Format::Binary).unwrap(),
            time
        );
        buf.clear();
        time.to_sql(&Type::TIME, &mut buf, Format::Text).unwrap();
        assert_eq!(
            Time::from_sql(&Type::TIME, Some(&buf), Format::Text).unwrap(),
            time
        );
    }

    #[test]
    fn test_option_some() {
        let ty = Type::INT4;
        assert_eq!(
            Option::<i32>::from_sql(&ty, Some(b"7"), Format::Text).unwrap(),
            Some(7)
        );
    }

    #[test]
    fn test_option_none() {
        let ty = Type::INT4;
        assert_eq!(
            Option::<i32>::from_sql(&ty, None, Format::Text).unwrap(),
            None
        );
    }

    #[test]
    fn test_null_non_optional_fails() {
        let ty = Type::INT4;
        assert!(i32::from_sql(&ty, None, Format::Text).is_err());
    }

    #[test]
    fn test_i32_to_sql_text() {
        let ty = Type::INT4;
        let mut buf = Vec::new();
        42i32.to_sql(&ty, &mut buf, Format::Text).unwrap();
        assert_eq!(&buf, b"42");
    }

    #[test]
    fn test_i32_to_sql_binary() {
        let ty = Type::INT4;
        let mut buf = Vec::new();
        42i32.to_sql(&ty, &mut buf, Format::Binary).unwrap();
        assert_eq!(&buf, &[0, 0, 0, 42]);
    }

    #[test]
    fn test_bool_to_sql_text() {
        let ty = Type::BOOL;
        let mut buf = Vec::new();
        true.to_sql(&ty, &mut buf, Format::Text).unwrap();
        assert_eq!(&buf, b"t");
    }

    #[test]
    fn test_string_to_sql() {
        let ty = Type::TEXT;
        let mut buf = Vec::new();
        "hello"
            .to_string()
            .to_sql(&ty, &mut buf, Format::Text)
            .unwrap();
        assert_eq!(&buf, b"hello");
    }

    #[test]
    fn test_vec_u8_to_sql_text_hex() {
        let ty = Type::BYTEA;
        let mut buf = Vec::new();
        vec![0xDEu8, 0xAD, 0xBE, 0xEF]
            .to_sql(&ty, &mut buf, Format::Text)
            .unwrap();
        assert_eq!(&buf, b"\\xDEADBEEF");
    }

    #[test]
    fn test_vec_u8_to_sql_binary() {
        let ty = Type::BYTEA;
        let mut buf = Vec::new();
        vec![1u8, 2, 3]
            .to_sql(&ty, &mut buf, Format::Binary)
            .unwrap();
        assert_eq!(&buf, &[1, 2, 3]);
    }

    #[test]
    fn test_bytea_text_escape_decode() {
        let ty = Type::BYTEA;
        let decoded = Vec::<u8>::from_sql(&ty, Some(b"foo\\\\bar\\123"), Format::Text).unwrap();
        assert_eq!(decoded, b"foo\\barS");
    }

    #[test]
    fn test_bytea_text_hex_odd_length_fails() {
        let ty = Type::BYTEA;
        assert!(Vec::<u8>::from_sql(&ty, Some(b"\\xABC"), Format::Text).is_err());
    }

    #[test]
    fn test_i32_does_not_accept_int2() {
        assert!(!<i32 as ToSql>::accepts(&Type::INT2));
        assert!(<i32 as ToSql>::accepts(&Type::INT4));
        assert!(!<i32 as FromSql>::accepts(&Type::INT2));
        assert!(<i32 as FromSql>::accepts(&Type::INT4));
    }

    #[test]
    fn test_option_to_sql_some() {
        let ty = Type::INT4;
        let mut buf = Vec::new();
        Some(7i32).to_sql(&ty, &mut buf, Format::Text).unwrap();
        assert_eq!(&buf, b"7");
    }

    #[test]
    fn test_option_to_sql_none() {
        let ty = Type::INT4;
        let mut buf = Vec::new();
        None::<i32>.to_sql(&ty, &mut buf, Format::Text).unwrap();
        assert!(buf.is_empty());
    }

    proptest::proptest! {
        #[test]
        fn proptest_i32_roundtrip(val in proptest::arbitrary::any::<i32>()) {
            let ty = Type::INT4;
            let mut buf = Vec::new();
            val.to_sql(&ty, &mut buf, Format::Binary).unwrap();
            let decoded = i32::from_sql(&ty, Some(&buf), Format::Binary).unwrap();
            assert_eq!(val, decoded);
        }

        #[test]
        fn proptest_i64_roundtrip(val in proptest::arbitrary::any::<i64>()) {
            let ty = Type::INT8;
            let mut buf = Vec::new();
            val.to_sql(&ty, &mut buf, Format::Binary).unwrap();
            let decoded = i64::from_sql(&ty, Some(&buf), Format::Binary).unwrap();
            assert_eq!(val, decoded);
        }

        #[test]
        fn proptest_f64_roundtrip(val in proptest::arbitrary::any::<f64>()) {
            let ty = Type::FLOAT8;
            if val.is_nan() {
                let mut buf = Vec::new();
                val.to_sql(&ty, &mut buf, Format::Binary).unwrap();
                let decoded = f64::from_sql(&ty, Some(&buf), Format::Binary).unwrap();
                assert!(decoded.is_nan());
            } else if !val.is_infinite() {
                let mut buf = Vec::new();
                val.to_sql(&ty, &mut buf, Format::Binary).unwrap();
                let decoded = f64::from_sql(&ty, Some(&buf), Format::Binary).unwrap();
                assert_eq!(val, decoded);
            }
        }

        #[test]
        fn proptest_string_roundtrip(s in "\\PC*") {
            let ty = Type::TEXT;
            let mut buf = Vec::new();
            s.to_sql(&ty, &mut buf, Format::Text).unwrap();
            let decoded = String::from_sql(&ty, Some(&buf), Format::Text).unwrap();
            assert_eq!(s, decoded);
        }

        #[test]
        fn proptest_option_i32_roundtrip(val in proptest::arbitrary::any::<Option<i32>>()) {
            let ty = Type::INT4;
            match val {
                Some(v) => {
                    let mut buf = Vec::new();
                    v.to_sql(&ty, &mut buf, Format::Binary).unwrap();
                    let decoded: Option<i32> = Option::from_sql(&ty, Some(&buf), Format::Binary).unwrap();
                    assert_eq!(Some(v), decoded);
                }
                None => {
                    let decoded: Option<i32> = Option::from_sql(&ty, None, Format::Binary).unwrap();
                    assert!(decoded.is_none());
                }
            }
        }

        #[test]
        fn proptest_bool_roundtrip(val in proptest::arbitrary::any::<bool>()) {
            let ty = Type::BOOL;
            let mut buf = Vec::new();
            val.to_sql(&ty, &mut buf, Format::Text).unwrap();
            let decoded = bool::from_sql(&ty, Some(&buf), Format::Text).unwrap();
            assert_eq!(val, decoded);
            let mut buf = Vec::new();
            val.to_sql(&ty, &mut buf, Format::Binary).unwrap();
            let decoded = bool::from_sql(&ty, Some(&buf), Format::Binary).unwrap();
            assert_eq!(val, decoded);
        }
    }
}
