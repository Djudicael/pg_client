use std::io::Write;

use postgres_types::Type;

use super::{Error, Format, IsNull, Result};

pub trait ToSql: Send + Sync {
    fn to_sql(&self, ty: &Type, out: &mut Vec<u8>, format: Format) -> Result<IsNull>;

    fn accepts(ty: &Type) -> bool
    where
        Self: Sized;

    /// Object-safe type compatibility check used by parameterized queries.
    ///
    /// Built-in implementations delegate to [`ToSql::accepts`]. Custom
    /// implementations default to `true` for backwards compatibility unless
    /// overridden.
    fn accepts_type(&self, ty: &Type) -> bool {
        let _ = ty;
        true
    }

    /// Encode this value after verifying [`ToSql::accepts_type`] when `ty` is known.
    fn to_sql_checked(&self, ty: &Type, out: &mut Vec<u8>, format: Format) -> Result<IsNull> {
        if !super::is_untyped(ty) && !self.accepts_type(ty) {
            return Err(Error::UnsupportedType(format!(
                "cannot encode parameter as PostgreSQL type {} (oid {})",
                ty.name(),
                ty.oid()
            )));
        }
        self.to_sql(ty, out, format)
    }
}

impl ToSql for bool {
    fn to_sql(&self, _ty: &Type, out: &mut Vec<u8>, format: Format) -> Result<IsNull> {
        match format {
            Format::Text => out.extend_from_slice(if *self { b"t" } else { b"f" }),
            Format::Binary => out.push(if *self { 1 } else { 0 }),
        }
        Ok(IsNull::No)
    }

    fn accepts(ty: &Type) -> bool {
        *ty == Type::BOOL
    }

    fn accepts_type(&self, ty: &Type) -> bool {
        Self::accepts(ty)
    }
}

impl ToSql for i8 {
    fn to_sql(&self, _ty: &Type, out: &mut Vec<u8>, format: Format) -> Result<IsNull> {
        let byte = *self as u8;
        match format {
            Format::Text => match byte {
                0 => {}
                1..=127 => out.push(byte),
                _ => {
                    let _ = write!(out, "\\{:03o}", byte);
                }
            },
            Format::Binary => out.push(byte),
        }
        Ok(IsNull::No)
    }

    fn accepts(ty: &Type) -> bool {
        *ty == Type::CHAR
    }

    fn accepts_type(&self, ty: &Type) -> bool {
        Self::accepts(ty)
    }
}

impl ToSql for i16 {
    fn to_sql(&self, _ty: &Type, out: &mut Vec<u8>, format: Format) -> Result<IsNull> {
        match format {
            Format::Text => {
                let _ = write!(out, "{}", self);
            }
            Format::Binary => out.extend_from_slice(&self.to_be_bytes()),
        }
        Ok(IsNull::No)
    }

    fn accepts(ty: &Type) -> bool {
        *ty == Type::INT2
    }

    fn accepts_type(&self, ty: &Type) -> bool {
        Self::accepts(ty)
    }
}

impl ToSql for i32 {
    fn to_sql(&self, _ty: &Type, out: &mut Vec<u8>, format: Format) -> Result<IsNull> {
        match format {
            Format::Text => {
                let _ = write!(out, "{}", self);
            }
            Format::Binary => out.extend_from_slice(&self.to_be_bytes()),
        }
        Ok(IsNull::No)
    }

    fn accepts(ty: &Type) -> bool {
        *ty == Type::INT4
    }

    fn accepts_type(&self, ty: &Type) -> bool {
        Self::accepts(ty)
    }
}

impl ToSql for i64 {
    fn to_sql(&self, _ty: &Type, out: &mut Vec<u8>, format: Format) -> Result<IsNull> {
        match format {
            Format::Text => {
                let _ = write!(out, "{}", self);
            }
            Format::Binary => out.extend_from_slice(&self.to_be_bytes()),
        }
        Ok(IsNull::No)
    }

    fn accepts(ty: &Type) -> bool {
        *ty == Type::INT8
    }

    fn accepts_type(&self, ty: &Type) -> bool {
        Self::accepts(ty)
    }
}

impl ToSql for u32 {
    fn to_sql(&self, _ty: &Type, out: &mut Vec<u8>, format: Format) -> Result<IsNull> {
        match format {
            Format::Text => {
                let _ = write!(out, "{}", self);
            }
            Format::Binary => out.extend_from_slice(&self.to_be_bytes()),
        }
        Ok(IsNull::No)
    }

    fn accepts(ty: &Type) -> bool {
        *ty == Type::OID
    }

    fn accepts_type(&self, ty: &Type) -> bool {
        Self::accepts(ty)
    }
}

impl ToSql for f32 {
    fn to_sql(&self, _ty: &Type, out: &mut Vec<u8>, format: Format) -> Result<IsNull> {
        match format {
            Format::Text => {
                let _ = write!(out, "{}", self);
            }
            Format::Binary => out.extend_from_slice(&self.to_be_bytes()),
        }
        Ok(IsNull::No)
    }

    fn accepts(ty: &Type) -> bool {
        *ty == Type::FLOAT4
    }

    fn accepts_type(&self, ty: &Type) -> bool {
        Self::accepts(ty)
    }
}

impl ToSql for f64 {
    fn to_sql(&self, _ty: &Type, out: &mut Vec<u8>, format: Format) -> Result<IsNull> {
        match format {
            Format::Text => {
                let _ = write!(out, "{}", self);
            }
            Format::Binary => out.extend_from_slice(&self.to_be_bytes()),
        }
        Ok(IsNull::No)
    }

    fn accepts(ty: &Type) -> bool {
        *ty == Type::FLOAT8
    }

    fn accepts_type(&self, ty: &Type) -> bool {
        Self::accepts(ty)
    }
}

impl ToSql for &str {
    fn to_sql(&self, _ty: &Type, out: &mut Vec<u8>, format: Format) -> Result<IsNull> {
        match format {
            Format::Text | Format::Binary => out.extend_from_slice(self.as_bytes()),
        }
        Ok(IsNull::No)
    }

    fn accepts(ty: &Type) -> bool {
        matches!(
            *ty,
            Type::TEXT | Type::VARCHAR | Type::BPCHAR | Type::NAME | Type::UNKNOWN
        ) || matches!(ty.kind(), postgres_types::Kind::Enum(_))
    }

    fn accepts_type(&self, ty: &Type) -> bool {
        Self::accepts(ty)
    }
}

impl ToSql for String {
    fn to_sql(&self, ty: &Type, out: &mut Vec<u8>, format: Format) -> Result<IsNull> {
        self.as_str().to_sql(ty, out, format)
    }

    fn accepts(ty: &Type) -> bool {
        <&str as ToSql>::accepts(ty)
    }

    fn accepts_type(&self, ty: &Type) -> bool {
        Self::accepts(ty)
    }
}

impl ToSql for &[u8] {
    fn to_sql(&self, _ty: &Type, out: &mut Vec<u8>, format: Format) -> Result<IsNull> {
        match format {
            Format::Text => {
                out.reserve(2 + self.len() * 2);
                out.push(b'\\');
                out.push(b'x');
                for byte in *self {
                    out.push(hex_digit(byte >> 4));
                    out.push(hex_digit(byte & 0x0F));
                }
            }
            Format::Binary => out.extend_from_slice(self),
        }
        Ok(IsNull::No)
    }

    fn accepts(ty: &Type) -> bool {
        *ty == Type::BYTEA
    }

    fn accepts_type(&self, ty: &Type) -> bool {
        Self::accepts(ty)
    }
}

impl ToSql for Vec<u8> {
    fn to_sql(&self, ty: &Type, out: &mut Vec<u8>, format: Format) -> Result<IsNull> {
        self.as_slice().to_sql(ty, out, format)
    }

    fn accepts(ty: &Type) -> bool {
        <&[u8] as ToSql>::accepts(ty)
    }

    fn accepts_type(&self, ty: &Type) -> bool {
        Self::accepts(ty)
    }
}

fn hex_digit(n: u8) -> u8 {
    match n {
        0..=9 => b'0' + n,
        10..=15 => b'A' + (n - 10),
        _ => b'0',
    }
}

impl<T: ToSql> ToSql for Option<T> {
    fn to_sql(&self, ty: &Type, out: &mut Vec<u8>, format: Format) -> Result<IsNull> {
        match self {
            Some(v) => v.to_sql(ty, out, format),
            None => Ok(IsNull::Yes),
        }
    }

    fn accepts(ty: &Type) -> bool {
        T::accepts(ty)
    }

    fn accepts_type(&self, ty: &Type) -> bool {
        Self::accepts(ty)
    }
}
