#[cfg(feature = "uuid")]
mod uuid_impl {
    use uuid::Uuid;

    use crate::types::{Error, Format, FromSql, IsNull, Result, ToSql, Type};

    impl ToSql for Uuid {
        fn to_sql(&self, _ty: &Type, out: &mut Vec<u8>, format: Format) -> Result<IsNull> {
            match format {
                Format::Text => {
                    let mut buf = [0u8; uuid::fmt::Hyphenated::LENGTH];
                    let s = self.hyphenated().encode_lower(&mut buf);
                    out.extend_from_slice(s.as_bytes());
                    Ok(IsNull::No)
                }
                Format::Binary => {
                    out.extend_from_slice(self.as_bytes());
                    Ok(IsNull::No)
                }
            }
        }

        fn accepts(ty: &Type) -> bool {
            *ty == Type::UUID
        }

        fn accepts_type(&self, ty: &Type) -> bool {
            <Self as ToSql>::accepts(ty)
        }
    }

    impl FromSql for Uuid {
        fn from_sql(_ty: &Type, raw: Option<&[u8]>, format: Format) -> Result<Self> {
            let bytes = raw.ok_or_else(|| Error::Conversion("unexpected NULL for Uuid".into()))?;
            match format {
                Format::Text => {
                    let s = std::str::from_utf8(bytes).map_err(Error::Utf8Error)?;
                    s.parse::<Uuid>()
                        .map_err(|e| Error::Conversion(format!("UUID parse: {e}")))
                }
                Format::Binary => {
                    if bytes.len() != 16 {
                        return Err(Error::Conversion(format!(
                            "invalid UUID binary length: expected 16, got {}",
                            bytes.len()
                        )));
                    }
                    let mut arr = [0u8; 16];
                    arr.copy_from_slice(bytes);
                    Ok(Uuid::from_bytes(arr))
                }
            }
        }

        fn accepts(ty: &Type) -> bool {
            *ty == Type::UUID
        }
    }
}

#[cfg(feature = "serde-json")]
pub mod serde_json_impl {
    use serde_json::Value;

    use crate::types::{Error, Format, FromSql, IsNull, Result, ToSql, Type};

    impl ToSql for Value {
        fn to_sql(&self, ty: &Type, out: &mut Vec<u8>, format: Format) -> Result<IsNull> {
            if format == Format::Binary && *ty == Type::JSONB {
                out.push(0x01);
            }
            serde_json::to_writer(out, self)
                .map_err(|e| Error::Conversion(format!("JSON serialize: {e}")))?;
            Ok(IsNull::No)
        }

        fn accepts(ty: &Type) -> bool {
            *ty == Type::JSONB || *ty == Type::JSON
        }

        fn accepts_type(&self, ty: &Type) -> bool {
            <Self as ToSql>::accepts(ty)
        }
    }

    impl FromSql for Value {
        fn from_sql(ty: &Type, raw: Option<&[u8]>, format: Format) -> Result<Self> {
            let bytes = raw.ok_or_else(|| Error::Conversion("unexpected NULL for Value".into()))?;
            match format {
                Format::Text => {
                    let s = std::str::from_utf8(bytes).map_err(Error::Utf8Error)?;
                    serde_json::from_str(s)
                        .map_err(|e| Error::Conversion(format!("JSON parse: {e}")))
                }
                Format::Binary => {
                    let json_bytes = if *ty == Type::JSONB {
                        if bytes.is_empty() {
                            return Err(Error::Conversion("empty JSONB value".into()));
                        }
                        if bytes[0] != 0x01 {
                            return Err(Error::Conversion(format!(
                                "unsupported JSONB version: {}",
                                bytes[0]
                            )));
                        }
                        &bytes[1..]
                    } else {
                        bytes
                    };
                    let s = std::str::from_utf8(json_bytes).map_err(Error::Utf8Error)?;
                    serde_json::from_str(s)
                        .map_err(|e| Error::Conversion(format!("JSON parse: {e}")))
                }
            }
        }

        fn accepts(ty: &Type) -> bool {
            *ty == Type::JSONB || *ty == Type::JSON
        }
    }

    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct JsonB<T>(pub T);

    impl ToSql for JsonB<&Value> {
        fn to_sql(&self, ty: &Type, out: &mut Vec<u8>, format: Format) -> Result<IsNull> {
            let effective_ty = if *ty == Type::JSON {
                &Type::JSON
            } else {
                &Type::JSONB
            };
            self.0.to_sql(effective_ty, out, format)
        }

        fn accepts(ty: &Type) -> bool {
            *ty == Type::JSONB || *ty == Type::JSON
        }

        fn accepts_type(&self, ty: &Type) -> bool {
            <Self as ToSql>::accepts(ty)
        }
    }

    impl ToSql for JsonB<Value> {
        fn to_sql(&self, ty: &Type, out: &mut Vec<u8>, format: Format) -> Result<IsNull> {
            JsonB(&self.0).to_sql(ty, out, format)
        }

        fn accepts(ty: &Type) -> bool {
            *ty == Type::JSONB || *ty == Type::JSON
        }

        fn accepts_type(&self, ty: &Type) -> bool {
            <Self as ToSql>::accepts(ty)
        }
    }

    impl FromSql for JsonB<Value> {
        fn from_sql(ty: &Type, raw: Option<&[u8]>, format: Format) -> Result<Self> {
            let effective_ty = if *ty == Type::JSON {
                &Type::JSON
            } else {
                &Type::JSONB
            };
            Value::from_sql(effective_ty, raw, format).map(JsonB)
        }

        fn accepts(ty: &Type) -> bool {
            *ty == Type::JSONB || *ty == Type::JSON
        }
    }
}

#[cfg(feature = "jiff")]
mod jiff_impl {
    use std::io::Write;

    use jiff::{
        civil::{Date, DateTime, Time},
        tz::Offset,
        Span, Timestamp,
    };

    use crate::types::{Error, Format, FromSql, IsNull, Result, ToSql, Type};

    /// Microseconds between the Unix epoch (1970-01-01) and PostgreSQL epoch (2000-01-01).
    const PG_EPOCH_USECS: i64 = 946_684_800 * 1_000_000;

    /// Number of microseconds in a 24-hour day.
    const USECS_PER_DAY: i64 = 86_400_000_000;

    const fn pg_epoch_date() -> Date {
        Date::constant(2000, 1, 1)
    }

    fn timestamp_to_pg_usecs(ts: Timestamp) -> Result<i64> {
        ts.as_microsecond()
            .checked_sub(PG_EPOCH_USECS)
            .ok_or_else(|| Error::Conversion("timestamp out of range".into()))
    }

    fn timestamp_from_pg_usecs(usec: i64) -> Result<Timestamp> {
        let unix_usec = usec
            .checked_add(PG_EPOCH_USECS)
            .ok_or_else(|| Error::Conversion("timestamp out of range".into()))?;
        Timestamp::from_microsecond(unix_usec)
            .map_err(|e| Error::Conversion(format!("timestamp out of range: {e}")))
    }

    impl ToSql for Timestamp {
        fn to_sql(&self, _ty: &Type, out: &mut Vec<u8>, format: Format) -> Result<IsNull> {
            match format {
                Format::Text => {
                    let _ = write!(out, "{}", self);
                    Ok(IsNull::No)
                }
                Format::Binary => {
                    let usec = timestamp_to_pg_usecs(*self)?;
                    out.extend_from_slice(&usec.to_be_bytes());
                    Ok(IsNull::No)
                }
            }
        }

        fn accepts(ty: &Type) -> bool {
            *ty == Type::TIMESTAMPTZ || *ty == Type::TIMESTAMP
        }

        fn accepts_type(&self, ty: &Type) -> bool {
            <Self as ToSql>::accepts(ty)
        }
    }

    impl FromSql for Timestamp {
        fn from_sql(_ty: &Type, raw: Option<&[u8]>, format: Format) -> Result<Self> {
            let bytes =
                raw.ok_or_else(|| Error::Conversion("unexpected NULL for Timestamp".into()))?;
            match format {
                Format::Text => {
                    let s = std::str::from_utf8(bytes).map_err(Error::Utf8Error)?;
                    s.parse::<Timestamp>()
                        .or_else(|_| {
                            s.parse::<DateTime>()
                                .and_then(|dt| Offset::UTC.to_timestamp(dt))
                        })
                        .map_err(|e| Error::ParseDateTimeError(format!("Timestamp parse: {e}")))
                }
                Format::Binary => {
                    if bytes.len() != 8 {
                        return Err(Error::Conversion(format!(
                            "invalid timestamp binary length: expected 8, got {}",
                            bytes.len()
                        )));
                    }
                    let usec = i64::from_be_bytes([
                        bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6],
                        bytes[7],
                    ]);
                    timestamp_from_pg_usecs(usec)
                }
            }
        }

        fn accepts(ty: &Type) -> bool {
            *ty == Type::TIMESTAMPTZ || *ty == Type::TIMESTAMP
        }
    }

    impl ToSql for DateTime {
        fn to_sql(&self, _ty: &Type, out: &mut Vec<u8>, format: Format) -> Result<IsNull> {
            match format {
                Format::Text => {
                    let _ = write!(out, "{}", self);
                    Ok(IsNull::No)
                }
                Format::Binary => {
                    let ts = Offset::UTC
                        .to_timestamp(*self)
                        .map_err(|e| Error::Conversion(format!("DateTime out of range: {e}")))?;
                    let usec = timestamp_to_pg_usecs(ts)?;
                    out.extend_from_slice(&usec.to_be_bytes());
                    Ok(IsNull::No)
                }
            }
        }

        fn accepts(ty: &Type) -> bool {
            *ty == Type::TIMESTAMP
        }

        fn accepts_type(&self, ty: &Type) -> bool {
            <Self as ToSql>::accepts(ty)
        }
    }

    impl FromSql for DateTime {
        fn from_sql(_ty: &Type, raw: Option<&[u8]>, format: Format) -> Result<Self> {
            let bytes =
                raw.ok_or_else(|| Error::Conversion("unexpected NULL for DateTime".into()))?;
            match format {
                Format::Text => {
                    let s = std::str::from_utf8(bytes).map_err(Error::Utf8Error)?;
                    s.parse::<DateTime>()
                        .map_err(|e| Error::ParseDateTimeError(format!("DateTime parse: {e}")))
                }
                Format::Binary => {
                    if bytes.len() != 8 {
                        return Err(Error::Conversion(format!(
                            "invalid timestamp binary length: expected 8, got {}",
                            bytes.len()
                        )));
                    }
                    let usec = i64::from_be_bytes([
                        bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6],
                        bytes[7],
                    ]);
                    let ts = timestamp_from_pg_usecs(usec)?;
                    Ok(Offset::UTC.to_datetime(ts))
                }
            }
        }

        fn accepts(ty: &Type) -> bool {
            *ty == Type::TIMESTAMP
        }
    }

    impl ToSql for Date {
        fn to_sql(&self, _ty: &Type, out: &mut Vec<u8>, format: Format) -> Result<IsNull> {
            match format {
                Format::Text => {
                    let _ = write!(out, "{}", self);
                    Ok(IsNull::No)
                }
                Format::Binary => {
                    let days = self
                        .since(pg_epoch_date())
                        .map_err(|e| Error::Conversion(format!("Date out of range: {e}")))?
                        .get_days();
                    out.extend_from_slice(&days.to_be_bytes());
                    Ok(IsNull::No)
                }
            }
        }

        fn accepts(ty: &Type) -> bool {
            *ty == Type::DATE
        }

        fn accepts_type(&self, ty: &Type) -> bool {
            <Self as ToSql>::accepts(ty)
        }
    }

    impl FromSql for Date {
        fn from_sql(_ty: &Type, raw: Option<&[u8]>, format: Format) -> Result<Self> {
            let bytes = raw.ok_or_else(|| Error::Conversion("unexpected NULL for Date".into()))?;
            match format {
                Format::Text => {
                    let s = std::str::from_utf8(bytes).map_err(Error::Utf8Error)?;
                    s.parse::<Date>()
                        .map_err(|e| Error::ParseDateTimeError(format!("Date parse: {e}")))
                }
                Format::Binary => {
                    if bytes.len() != 4 {
                        return Err(Error::Conversion(format!(
                            "invalid date binary length: expected 4, got {}",
                            bytes.len()
                        )));
                    }
                    let days = i32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]);
                    let span = Span::new()
                        .try_days(days)
                        .map_err(|e| Error::Conversion(format!("date out of range: {e}")))?;
                    pg_epoch_date()
                        .checked_add(span)
                        .map_err(|e| Error::Conversion(format!("date out of range: {e}")))
                }
            }
        }

        fn accepts(ty: &Type) -> bool {
            *ty == Type::DATE
        }
    }

    impl ToSql for Time {
        fn to_sql(&self, _ty: &Type, out: &mut Vec<u8>, format: Format) -> Result<IsNull> {
            match format {
                Format::Text => {
                    let _ = write!(out, "{}", self);
                    Ok(IsNull::No)
                }
                Format::Binary => {
                    let usec = i64::from(self.hour()) * 3_600_000_000
                        + i64::from(self.minute()) * 60_000_000
                        + i64::from(self.second()) * 1_000_000
                        + i64::from(self.subsec_nanosecond() / 1_000);
                    out.extend_from_slice(&usec.to_be_bytes());
                    Ok(IsNull::No)
                }
            }
        }

        fn accepts(ty: &Type) -> bool {
            *ty == Type::TIME
        }

        fn accepts_type(&self, ty: &Type) -> bool {
            <Self as ToSql>::accepts(ty)
        }
    }

    impl FromSql for Time {
        fn from_sql(_ty: &Type, raw: Option<&[u8]>, format: Format) -> Result<Self> {
            let bytes = raw.ok_or_else(|| Error::Conversion("unexpected NULL for Time".into()))?;
            match format {
                Format::Text => {
                    let s = std::str::from_utf8(bytes).map_err(Error::Utf8Error)?;
                    s.parse::<Time>()
                        .map_err(|e| Error::ParseDateTimeError(format!("Time parse: {e}")))
                }
                Format::Binary => {
                    if bytes.len() != 8 {
                        return Err(Error::Conversion(format!(
                            "invalid time binary length: expected 8, got {}",
                            bytes.len()
                        )));
                    }
                    let usec = i64::from_be_bytes([
                        bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6],
                        bytes[7],
                    ]);
                    if !(0..USECS_PER_DAY).contains(&usec) {
                        return Err(Error::Conversion(format!(
                            "time microseconds out of range [0, {USECS_PER_DAY}): {usec}"
                        )));
                    }
                    let span = Span::new()
                        .try_microseconds(usec)
                        .map_err(|e| Error::Conversion(format!("time out of range: {e}")))?;
                    Time::midnight()
                        .checked_add(span)
                        .map_err(|e| Error::Conversion(format!("time out of range: {e}")))
                }
            }
        }

        fn accepts(ty: &Type) -> bool {
            *ty == Type::TIME
        }
    }
}
