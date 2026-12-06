use super::Family;

pub(super) const FAMILY: Family = Family {
    name: nanocode_gatelog::formats::SNAPSHOT_FAMILY,
    versions,
    write,
    read,
};

const SESSION: &str = "0190f5a2-7c1e-7000-8000-0000005a7e03";
const FROZEN: [&str; 3] = ["4", "5", "6"];

fn versions() -> Vec<String> {
    FROZEN.iter().map(|version| (*version).to_owned()).collect()
}

fn write(version: &str) -> Result<Vec<u8>, String> {
    Err(format!(
        "no writer writes gatelog_snapshot {version}; its fixture was frozen before the writer was deleted"
    ))
}

fn read(_version: &str, fixture: &[u8]) -> Result<String, String> {
    let key = nanocode_gatelog::Session::new(SESSION).key();
    let (mut text, packed, seq) = nanocode_gates::sim::snapshot_reading(key, fixture)?;
    if let Some(packed) = packed {
        text.push_str(&nanocode::claude::sim::packed_reading_for_sim(
            seq, &packed,
        )?);
    }
    Ok(text)
}
