fn main() {
    println!("cargo:rerun-if-changed=assets/icon.ico");
    if std::env::var_os("CARGO_CFG_WINDOWS").is_some() {
        let mut res = winresource::WindowsResource::new();
        res.set_icon("assets/icon.ico");
        res.set("ProductName", "Discord to Stoat.chat Migrator");
        res.set("FileDescription", "Discord to Stoat.chat Channel Migrator");
        if let Err(e) = res.compile() {
            panic!("Failed to compile Windows icon resource: {}", e);
        }
    }
}
