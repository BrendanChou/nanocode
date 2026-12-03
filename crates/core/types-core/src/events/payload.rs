use std::{fmt, ops::Deref, sync::Arc};

use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;

struct Counted(usize);

impl std::io::Write for Counted {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0 += bytes.len();
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[derive(Clone)]
pub struct EventPayload(Arc<Box<RawValue>>);

impl EventPayload {
    #[must_use]
    pub fn get(&self) -> &str {
        self.0.get()
    }

    #[must_use]
    pub fn raw(&self) -> &RawValue {
        &self.0
    }

    pub fn encode<T: Serialize + ?Sized>(value: &T) -> Result<Self, serde_json::Error> {
        exact_raw_value(value).map(Self::from)
    }
}

/// A value's JSON in a buffer of exactly its length: measured first, then written once, so a
/// large value never holds a doubling buffer's slack or a second copy while it is encoded.
pub fn exact_json<T: Serialize + ?Sized>(value: &T) -> Result<String, serde_json::Error> {
    let mut counted = Counted(0);
    serde_json::to_writer(&mut counted, value)?;
    let mut json = Vec::with_capacity(counted.0);
    serde_json::to_writer(&mut json, value)?;
    assert_eq!(
        json.len(),
        counted.0,
        "an encoding fills its measured length"
    );
    let json = String::from_utf8(json).expect("serde_json writes UTF-8");
    assert_eq!(json.capacity(), json.len(), "an encoding holds no slack");
    Ok(json)
}

/// [`exact_json`] as a raw value, which keeps the buffer.
pub fn exact_raw_value<T: Serialize + ?Sized>(
    value: &T,
) -> Result<Box<RawValue>, serde_json::Error> {
    RawValue::from_string(exact_json(value)?)
}

impl From<Box<RawValue>> for EventPayload {
    fn from(raw: Box<RawValue>) -> Self {
        Self(Arc::new(raw))
    }
}

impl From<&RawValue> for EventPayload {
    fn from(raw: &RawValue) -> Self {
        Self::from(raw.to_owned())
    }
}

impl From<Arc<RawValue>> for EventPayload {
    fn from(raw: Arc<RawValue>) -> Self {
        Self::from(&*raw)
    }
}

impl Deref for EventPayload {
    type Target = RawValue;

    fn deref(&self) -> &RawValue {
        &self.0
    }
}

impl AsRef<RawValue> for EventPayload {
    fn as_ref(&self) -> &RawValue {
        &self.0
    }
}

impl fmt::Debug for EventPayload {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&**self.0, formatter)
    }
}

impl fmt::Display for EventPayload {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&**self.0, formatter)
    }
}

impl Serialize for EventPayload {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.0.serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for EventPayload {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Box::<RawValue>::deserialize(deserializer).map(Self::from)
    }
}
