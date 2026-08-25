use crate::assets;
use crate::cli::common::DEFAULT_SEED;
use anyhow::{Result, anyhow};
use clap::{ArgGroup, Args, ValueEnum};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio::fs as tokio_fs;

const DERIVE_SECRET_KEY_FILE: &str = "secret_key.pem";
const DERIVE_RAW_SECRET_KEY_FILE: &str = "secret_key_hex";
const DERIVE_ETH_SECRET_KEY_FILE: &str = "secret_key_eth";
const DERIVE_PUBLIC_KEY_FILE: &str = "public_key_hex";
const DERIVE_ACCOUNT_HASH_FILE: &str = "account_hash";
const DERIVE_ETH_ADDRESS_FILE: &str = "eth_address";

#[derive(Args, Clone)]
#[command(
    group(
        ArgGroup::new("derivation")
            .required(true)
            .multiple(false)
            .args(["account", "path"])
    ),
    group(
        ArgGroup::new("material")
            .required(true)
            .multiple(false)
            .args(["secret_key", "public_key", "account_hash", "eth_address"])
    )
)]
pub(crate) struct DeriveArgs {
    /// Managed network used for account derivation.
    #[arg(value_name = "NETWORK_NAME")]
    network_name: String,

    /// Preseeded account alias (user-N or validator-N).
    #[arg(long, value_name = "ALIAS", group = "derivation")]
    account: Option<String>,

    /// BIP32 derivation path (for example m/44'/506'/0'/0/0).
    #[arg(long, value_name = "PATH", group = "derivation")]
    path: Option<String>,

    /// Print or write the derived secret key.
    #[arg(long, group = "material")]
    secret_key: bool,

    /// Secret key format (default: pem).
    #[arg(
        long,
        value_enum,
        conflicts_with_all = ["public_key", "account_hash", "eth_address"]
    )]
    secret_key_format: Option<SecretKeyFormat>,

    /// Print or write the derived public key hex.
    #[arg(long, group = "material")]
    public_key: bool,

    /// Print or write the derived account hash.
    #[arg(long, group = "material")]
    account_hash: bool,

    /// Print or write the derived Ethereum address.
    #[arg(long, group = "material")]
    eth_address: bool,

    /// Deterministic seed for derivation.
    #[arg(long, default_value = DEFAULT_SEED)]
    seed: Arc<str>,

    /// Override the base path for network runtime assets.
    #[arg(long, value_name = "PATH")]
    net_path: Option<PathBuf>,

    /// Output directory, or `-` to force stdout.
    #[arg(short = 'o', long, value_name = "PATH")]
    output: Option<PathBuf>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, ValueEnum)]
enum SecretKeyFormat {
    Raw,
    Eth,
    #[default]
    Pem,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DeriveSelection {
    SecretKey(SecretKeyFormat),
    PublicKey,
    AccountHash,
    EthAddress,
}

impl DeriveArgs {
    fn selection(&self) -> DeriveSelection {
        if self.secret_key {
            DeriveSelection::SecretKey(self.secret_key_format.unwrap_or_default())
        } else if self.public_key {
            DeriveSelection::PublicKey
        } else if self.account_hash {
            DeriveSelection::AccountHash
        } else {
            DeriveSelection::EthAddress
        }
    }
}

pub(crate) async fn run(args: DeriveArgs) -> Result<()> {
    let selection = args.selection();
    let resolved = match args.account.as_deref() {
        Some(alias) => {
            resolve_account_alias(alias, &args.network_name, args.net_path.as_deref()).await?
        }
        None => ResolvedDerivationTarget {
            path: args
                .path
                .clone()
                .expect("clap requires either --account or --path"),
            expected_account_hash: None,
        },
    };
    let material =
        assets::derive_account_from_seed_path(Arc::clone(&args.seed), &resolved.path).await?;
    if let Some(expected_account_hash) = resolved.expected_account_hash
        && material.account_hash != expected_account_hash
    {
        return Err(anyhow!(
            "derived account hash for alias '{}' does not match derived-accounts.csv; check --seed",
            args.account
                .as_deref()
                .expect("resolved CSV account has an alias")
        ));
    }
    let output = derive_output_content(&material, selection);

    if let Some(path) = args.output.as_deref() {
        if path == Path::new("-") {
            print!("{}", output);
            if !output.ends_with('\n') {
                println!();
            }
            return Ok(());
        }

        let output_path = write_derive_output(path, selection, &output).await?;
        println!("{}", output_path.display());
        return Ok(());
    }

    print!("{}", output);
    if !output.ends_with('\n') {
        println!();
    }
    Ok(())
}

struct ResolvedDerivationTarget {
    path: String,
    expected_account_hash: Option<String>,
}

async fn resolve_account_alias(
    alias: &str,
    network_name: &str,
    net_path: Option<&Path>,
) -> Result<ResolvedDerivationTarget> {
    if !is_preseeded_alias(alias) {
        return Err(anyhow!(
            "invalid preseeded account alias '{}'; expected user-N or validator-N",
            alias
        ));
    }

    let assets_root = match net_path {
        Some(path) => path.to_path_buf(),
        None => assets::default_assets_root()?,
    };
    let layout = assets::AssetsLayout::new(assets_root, network_name.to_string());
    let summary = assets::derived_accounts_summary(&layout)
        .await
        .ok_or_else(|| {
            anyhow!(
                "missing derived-accounts.csv for network '{}' at {}",
                network_name,
                layout.net_dir().display()
            )
        })?;
    let account = assets::parse_derived_accounts_summary(&summary)?
        .into_iter()
        .find(|account| account.alias == alias)
        .ok_or_else(|| {
            anyhow!(
                "preseeded account alias '{}' not found for network '{}'",
                alias,
                network_name
            )
        })?;

    Ok(ResolvedDerivationTarget {
        path: account.path,
        expected_account_hash: Some(account.account_hash),
    })
}

fn is_preseeded_alias(value: &str) -> bool {
    ["user-", "validator-"].iter().any(|prefix| {
        value.strip_prefix(prefix).is_some_and(|number| {
            !number.is_empty() && number.bytes().all(|byte| byte.is_ascii_digit())
        })
    })
}

fn derive_output_content(
    material: &assets::DerivedPathMaterial,
    selection: DeriveSelection,
) -> String {
    match selection {
        DeriveSelection::SecretKey(SecretKeyFormat::Pem) => material.secret_key_pem.clone(),
        DeriveSelection::SecretKey(SecretKeyFormat::Raw) => {
            format!("{}\n", material.secret_key_raw_hex)
        }
        DeriveSelection::SecretKey(SecretKeyFormat::Eth) => {
            format!("0x{}\n", material.secret_key_raw_hex)
        }
        DeriveSelection::PublicKey => format!("{}\n", material.public_key_hex),
        DeriveSelection::AccountHash => format!("{}\n", material.account_hash),
        DeriveSelection::EthAddress => format!("{}\n", material.eth_address),
    }
}

fn derive_output_file_name(selection: DeriveSelection) -> &'static str {
    match selection {
        DeriveSelection::SecretKey(SecretKeyFormat::Pem) => DERIVE_SECRET_KEY_FILE,
        DeriveSelection::SecretKey(SecretKeyFormat::Raw) => DERIVE_RAW_SECRET_KEY_FILE,
        DeriveSelection::SecretKey(SecretKeyFormat::Eth) => DERIVE_ETH_SECRET_KEY_FILE,
        DeriveSelection::PublicKey => DERIVE_PUBLIC_KEY_FILE,
        DeriveSelection::AccountHash => DERIVE_ACCOUNT_HASH_FILE,
        DeriveSelection::EthAddress => DERIVE_ETH_ADDRESS_FILE,
    }
}

async fn write_derive_output(
    output_dir: &Path,
    selection: DeriveSelection,
    content: &str,
) -> Result<PathBuf> {
    if let Ok(metadata) = tokio_fs::metadata(output_dir).await
        && !metadata.is_dir()
    {
        return Err(anyhow!(
            "derive output path {} is not a directory",
            output_dir.display()
        ));
    }

    tokio_fs::create_dir_all(output_dir).await?;
    let output_path = output_dir.join(derive_output_file_name(selection));
    tokio_fs::write(&output_path, content).await?;
    Ok(output_path)
}

#[cfg(test)]
mod tests {
    use super::{
        DeriveSelection, SecretKeyFormat, derive_output_content, derive_output_file_name,
        is_preseeded_alias, resolve_account_alias, write_derive_output,
    };
    use crate::assets::DerivedPathMaterial;
    use tempfile::TempDir;
    use tokio::fs as tokio_fs;

    #[test]
    fn derive_output_file_names_match_selection() {
        assert_eq!(
            derive_output_file_name(DeriveSelection::SecretKey(SecretKeyFormat::Pem)),
            "secret_key.pem"
        );
        assert_eq!(
            derive_output_file_name(DeriveSelection::SecretKey(SecretKeyFormat::Raw)),
            "secret_key_hex"
        );
        assert_eq!(
            derive_output_file_name(DeriveSelection::SecretKey(SecretKeyFormat::Eth)),
            "secret_key_eth"
        );
        assert_eq!(
            derive_output_file_name(DeriveSelection::PublicKey),
            "public_key_hex"
        );
        assert_eq!(
            derive_output_file_name(DeriveSelection::AccountHash),
            "account_hash"
        );
        assert_eq!(
            derive_output_file_name(DeriveSelection::EthAddress),
            "eth_address"
        );
    }

    #[test]
    fn raw_secret_key_output_is_hex_with_newline() {
        let material = DerivedPathMaterial {
            public_key_hex: "public".to_string(),
            account_hash: "account-hash".to_string(),
            eth_address: "0x1234".to_string(),
            secret_key_pem: "pem".to_string(),
            secret_key_raw_hex: "0123abcd".to_string(),
        };

        assert_eq!(
            derive_output_content(&material, DeriveSelection::SecretKey(SecretKeyFormat::Raw)),
            "0123abcd\n"
        );
        assert_eq!(
            derive_output_content(&material, DeriveSelection::SecretKey(SecretKeyFormat::Eth)),
            "0x0123abcd\n"
        );
        assert_eq!(
            derive_output_content(&material, DeriveSelection::EthAddress),
            "0x1234\n"
        );
    }

    #[test]
    fn recognizes_supported_preseeded_aliases() {
        assert!(is_preseeded_alias("user-1"));
        assert!(is_preseeded_alias("validator-42"));
        assert!(!is_preseeded_alias("node-1"));
        assert!(!is_preseeded_alias("user-one"));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn resolves_alias_from_network_summary() {
        let temp_dir = TempDir::new().unwrap();
        let network_dir = temp_dir.path().join("test-net");
        tokio_fs::create_dir_all(&network_dir).await.unwrap();
        tokio_fs::write(
            network_dir.join("derived-accounts.csv"),
            "kind,name,alias,key_type,derivation,path,account_hash,balance\nvalidator,node-1,validator-1,secp256k1,bip32,m/44'/506'/0'/0/0,account-hash-a,100",
        )
        .await
        .unwrap();

        let resolved = resolve_account_alias("validator-1", "test-net", Some(temp_dir.path()))
            .await
            .unwrap();

        assert_eq!(resolved.path, "m/44'/506'/0'/0/0");
        assert_eq!(
            resolved.expected_account_hash.as_deref(),
            Some("account-hash-a")
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn write_derive_output_creates_named_file_in_directory() {
        let temp_dir = TempDir::new().unwrap();
        let output_dir = temp_dir.path().join("derived");

        let output_path = write_derive_output(&output_dir, DeriveSelection::PublicKey, "abc123\n")
            .await
            .unwrap();

        assert_eq!(output_path, output_dir.join("public_key_hex"));
        assert_eq!(
            tokio_fs::read_to_string(&output_path).await.unwrap(),
            "abc123\n"
        );
    }
}
