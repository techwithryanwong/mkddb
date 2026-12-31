//! `mkdoc` — CLI binary entry point.
//!
//! TODO(M2): wire subcommands from `lib.rs` docs. Keep placeholder output now.

fn main() {
    let args: Vec<String> = std::env::args().collect();
    match args.get(1).map(|s| s.as_str()) {
        Some("init") | Some("shell") | Some("exec") | Some("import") | Some("export")
        | Some("explain") | Some("stats") | Some("doctor") | Some("backup") | Some("restore")
        | Some("index") | Some("bench") | Some("admin") => {
            eprintln!(
                "mkdoc '{}' not implemented yet — see mkdoc/docs/IMPLEMENTATION_PLAN.md",
                args[1]
            );
        }
        _ => {
            println!(
                "mkdoc skeleton v{} (greenfield mkdoc engine)",
                env!("CARGO_PKG_VERSION")
            );
            println!("subcommands: init shell exec import export explain stats doctor backup restore index bench admin");
        }
    }
}
