fn main() {
    println!("cargo:rerun-if-changed=ui/main.slint");
    println!("cargo:rerun-if-changed=assets/nemesis.ico");

    slint_build::compile("ui/main.slint").expect("No se pudo compilar la interfaz Slint");

    if std::env::var("CARGO_CFG_TARGET_OS").unwrap_or_default() == "windows" {
        let mut resource = winresource::WindowsResource::new();
        resource.set_icon("assets/nemesis.ico");
        resource
            .compile()
            .expect("No se pudo insertar el icono de Nemesis en el ejecutable");
    }
}
