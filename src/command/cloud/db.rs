use super::Session;
use crate::config::server::SQLITE_FILE_NAME;
use anyhow::{Context as _, bail, ensure};
use reqwest::Url;
use secrecy::{ExposeSecret as _, SecretString};
use std::path::PathBuf;
use std::process::Stdio;

/// A database the cloud replicates for an app.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Db {
    /// The engine's database, which `obelisk server run` uses.
    Obelisk,
    /// The SQL integration's database, which `obelisknet-local sql` serves.
    Sql,
}

impl Db {
    /// Replica path in the app's bucket, local directory under the app's data directory and file name.
    fn layout(self) -> (&'static str, &'static str) {
        match self {
            Db::Obelisk => ("sqlite", SQLITE_FILE_NAME),
            Db::Sql => ("sql", "app.sqlite"),
        }
    }
}

pub(super) struct DbRestore {
    db: Db,
    /// Succeeds without a replica, for an app without the database.
    optional: bool,
    app_name: String,
    directory: PathBuf,
    /// How to run on a database restored outside the default directory.
    hint: Option<&'static str>,
    replica_url: String,
    access_key_id: String,
    secret_access_key: SecretString,
    force: bool,
    verbose: bool,
}

/// Older releases cannot decode the page headers the cloud's Litestream writes.
const MIN_LITESTREAM: (u64, u64, u64) = (0, 5, 18);

/// Fails unless `litestream` is on PATH and at least `MIN_LITESTREAM`; an unparsable version,
/// such as a development build, is let through.
async fn check_litestream() -> anyhow::Result<()> {
    let (major, minor, patch) = MIN_LITESTREAM;
    let output = match tokio::process::Command::new("litestream")
        .arg("version")
        .stdin(Stdio::null())
        .output()
        .await
    {
        Ok(output) => output,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            bail!(
                "`litestream` was not found on PATH; install Litestream {major}.{minor}.{patch} or newer to restore the database"
            )
        }
        Err(err) => return Err(err).context("cannot run `litestream version`"),
    };
    let found = String::from_utf8_lossy(&output.stdout).trim().to_owned();
    if let Some(version) = parse_version(&found) {
        ensure!(
            version >= MIN_LITESTREAM,
            "Litestream {major}.{minor}.{patch} or newer is required to restore the database, found {found}"
        );
    }
    Ok(())
}

fn parse_version(text: &str) -> Option<(u64, u64, u64)> {
    let mut parts = text.strip_prefix('v').unwrap_or(text).splitn(3, '.');
    let mut next = |last: bool| {
        let part = parts.next()?;
        let digits = if last {
            &part[..part
                .find(|c: char| !c.is_ascii_digit())
                .unwrap_or(part.len())]
        } else {
            part
        };
        digits.parse().ok()
    };
    Some((next(false)?, next(false)?, next(true)?))
}

impl DbRestore {
    /// Validates everything a restore needs, including the installed `litestream`.
    pub(super) async fn new(
        session: &Session,
        db: Db,
        optional: bool,
        app_name: String,
        directory: Option<PathBuf>,
        force: bool,
    ) -> anyhow::Result<Self> {
        check_litestream().await?;
        let token = session
            .api_token
            .as_ref()
            .context("An API token is required to read the database replica")?;
        // The replica accepts an `obk_<group>_<secret>` token as the S3 secret, its group as the key ID.
        let Some(group) = super::token_group(token) else {
            bail!(
                "The API token is not an `obk_` token, which reading the database replica requires"
            );
        };
        let api_url = &session.api_url;
        let endpoint = Url::parse(api_url)
            .with_context(|| format!("Invalid cloud API URL `{api_url}`"))?
            .origin()
            .ascii_serialization();
        let (directory, explicit_directory) = match directory {
            Some(directory) => (directory, true),
            None => (
                crate::project_dirs()
                    .context("Cannot determine the data directory; pass the database directory explicitly")?
                    .data_dir()
                    .join("apps")
                    .join(&app_name)
                    .join(db.layout().0),
                false,
            ),
        };
        Ok(DbRestore {
            replica_url: format!(
                "s3://{app_name}/{}?endpoint={endpoint}&forcePathStyle=true",
                db.layout().0
            ),
            db,
            optional,
            app_name,
            directory,
            hint: match db {
                Db::Obelisk if explicit_directory => {
                    Some("Run the server on it with OBELISK__DATABASE__SQLITE__DIRECTORY=")
                }
                Db::Sql if explicit_directory => Some("Serve it with obelisknet-local sql --db "),
                _ => None,
            },
            access_key_id: group.to_owned(),
            secret_access_key: token.clone(),
            force,
            verbose: session.verbose,
        })
    }
    pub(super) async fn run(self) -> anyhow::Result<()> {
        tokio::fs::create_dir_all(&self.directory)
            .await
            .with_context(|| format!("cannot create database directory {:?}", self.directory))?;
        let directory = std::path::absolute(&self.directory)?;
        let db_path = directory.join(self.db.layout().1);
        let mut command = tokio::process::Command::new("litestream");
        command
            .arg("restore")
            .arg("-o")
            .arg(&db_path)
            .args(self.force.then_some("-force"))
            .args(self.optional.then_some("-if-replica-exists"))
            .arg(&self.replica_url)
            .env("LITESTREAM_ACCESS_KEY_ID", &self.access_key_id)
            .env(
                "LITESTREAM_SECRET_ACCESS_KEY",
                self.secret_access_key.expose_secret(),
            )
            .stdin(Stdio::null());
        if self.verbose {
            eprintln!(
                "Running LITESTREAM_ACCESS_KEY_ID={} LITESTREAM_SECRET_ACCESS_KEY=<API token> litestream restore -o {}{} '{}'",
                self.access_key_id,
                db_path.display(),
                if self.force { " -force" } else { "" },
                self.replica_url
            );
        }
        let status = command
            .status()
            .await
            .context("cannot run `litestream restore`")?;
        ensure!(
            status.success(),
            "`litestream restore` failed ({status}){}",
            if self.force || !tokio::fs::try_exists(&db_path).await.unwrap_or_default() {
                ""
            } else {
                "; pass --force to overwrite the existing database"
            }
        );
        if !tokio::fs::try_exists(&db_path).await.unwrap_or_default() {
            eprintln!("App {} has no app database", self.app_name);
            return Ok(());
        }
        eprintln!(
            "Restored the {} database of app {} to {}",
            match self.db {
                Db::Obelisk => "engine",
                Db::Sql => "app",
            },
            self.app_name,
            db_path.display()
        );
        if let Some(hint) = self.hint {
            let path = match self.db {
                Db::Obelisk => &directory,
                Db::Sql => &db_path,
            };
            eprintln!("{hint}{}", path.display());
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::parse_version;

    #[test]
    fn litestream_versions() {
        assert_eq!(parse_version("v0.5.18"), Some((0, 5, 18)));
        assert_eq!(parse_version("0.5.11"), Some((0, 5, 11)));
        assert_eq!(parse_version("0.5.18-rc1"), Some((0, 5, 18)));
        assert_eq!(parse_version("(development build)"), None);
    }
}
