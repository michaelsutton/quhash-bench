use anyhow::{Context, Result, ensure};
use std::{collections::HashSet, env, path::PathBuf, str::FromStr};

pub fn value<T>(name: &str, default: T) -> Result<T>
where
    T: FromStr,
    T::Err: std::error::Error + Send + Sync + 'static,
{
    match env::var(name) {
        Ok(raw) => raw.parse().with_context(|| format!("invalid {name}")),
        Err(env::VarError::NotPresent) => Ok(default),
        Err(error) => Err(error).with_context(|| format!("reading {name}")),
    }
}

pub fn list(name: &str, default: &str) -> Result<Vec<String>> {
    let raw = match env::var(name) {
        Ok(raw) => raw,
        Err(env::VarError::NotPresent) => default.to_owned(),
        Err(error) => return Err(error).with_context(|| format!("reading {name}")),
    };
    let items: Vec<String> = raw.split(',').map(|item| item.trim().to_owned()).collect();
    ensure!(
        items.iter().all(|item| !item.is_empty())
            && items.iter().collect::<HashSet<_>>().len() == items.len(),
        "{name} must be a comma-separated list of distinct nonempty names"
    );
    Ok(items)
}

pub fn path(name: &str, default: impl FnOnce() -> PathBuf) -> PathBuf {
    env::var_os(name).map_or_else(default, PathBuf::from)
}
