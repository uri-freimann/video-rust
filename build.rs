fn main() {
    println!("cargo:rerun-if-changed=.env");

    let Ok(text) = std::fs::read_to_string(".env") else {
        return;
    };
    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        if let Some((k, v)) = line.split_once('=') {
            println!(
                "cargo:rustc-env={}={}",
                k.trim(),
                v.trim().trim_matches('"')
            );
        }
    }
}
