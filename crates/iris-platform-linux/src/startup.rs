//! XDG autostart desktop-entry management (`~/.config/autostart/irispick.desktop`).

use std::path::{Path, PathBuf};

fn autostart_path() -> Option<PathBuf> {
    let config = std::env::var_os("XDG_CONFIG_HOME")
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
        .or_else(|| {
            std::env::var_os("HOME")
                .filter(|value| !value.is_empty())
                .map(|home| PathBuf::from(home).join(".config"))
        })?;
    Some(config.join("autostart").join("irispick.desktop"))
}

fn desktop_entry(exec: &Path) -> String {
    let path = exec.display().to_string();
    let escaped = path.replace('\\', "\\\\").replace('"', "\\\"");
    let exec_line = if path.contains(' ') {
        format!("\"{escaped}\"")
    } else {
        escaped
    };
    format!(
        "[Desktop Entry]\nType=Application\nName=IrisPick\nExec={exec_line}\nTerminal=false\nX-GNOME-Autostart-enabled=true\n"
    )
}

fn set_enabled_at(path: &Path, exec: &Path, enabled: bool) -> Result<(), String> {
    if enabled {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).map_err(|err| err.to_string())?;
        }
        std::fs::write(path, desktop_entry(exec)).map_err(|err| err.to_string())?;
    } else if path.exists() {
        std::fs::remove_file(path).map_err(|err| err.to_string())?;
    }
    Ok(())
}

pub fn launch_at_login_enabled() -> Result<bool, String> {
    Ok(autostart_path().is_some_and(|path| path.is_file()))
}

pub fn set_launch_at_login(enabled: bool) -> Result<(), String> {
    let path = autostart_path().ok_or_else(|| "cannot resolve XDG autostart path".to_string())?;
    let exec = std::env::current_exe().map_err(|err| err.to_string())?;
    set_enabled_at(&path, &exec, enabled)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn autostart_entry_toggles_cleanly() {
        let dir = std::env::temp_dir().join(format!("irispick-autostart-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let path = dir.join("autostart").join("irispick.desktop");
        let exec = Path::new("/opt/Iris Pick/irispick");

        set_enabled_at(&path, exec, true).unwrap();
        let contents = std::fs::read_to_string(&path).unwrap();
        assert!(contents.contains("Type=Application"));
        assert!(contents.contains("Exec=\"/opt/Iris Pick/irispick\""));

        set_enabled_at(&path, exec, false).unwrap();
        assert!(!path.exists());
        let _ = std::fs::remove_dir_all(&dir);
    }
}
