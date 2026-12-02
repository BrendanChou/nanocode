use serde::Serialize;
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

pub fn length<T: Serialize + ?Sized>(value: &T) -> serde_json::Result<usize> {
    let mut counted = Counted(0);
    serde_json::to_writer(&mut counted, value)?;
    Ok(counted.0)
}

pub fn write<T: Serialize + ?Sized>(value: &T, out: &mut Vec<u8>) -> serde_json::Result<()> {
    let bytes = length(value)?;
    let start = out.len();
    out.reserve_exact(bytes);
    serde_json::to_writer(&mut *out, value)?;
    assert_eq!(
        out.len() - start,
        bytes,
        "a measured value writes its measured length"
    );
    Ok(())
}

pub fn string<T: Serialize + ?Sized>(value: &T) -> serde_json::Result<String> {
    let mut json = Vec::new();
    write(value, &mut json)?;
    assert_eq!(
        json.len(),
        json.capacity(),
        "a measured value is allocated once"
    );
    Ok(String::from_utf8(json).expect("serde_json writes UTF-8"))
}

pub fn raw_value<T: Serialize + ?Sized>(value: &T) -> serde_json::Result<Box<RawValue>> {
    RawValue::from_string(string(value)?)
}
