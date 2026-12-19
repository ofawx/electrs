//! Scripthash inputs: files of scripthashes or addresses, and random scripthashes.

use std::path::{Path, PathBuf};
use std::str::FromStr;

use anyhow::{anyhow, bail, Context, Result};
use bitcoin::hashes::{sha256, Hash};
use bitcoin::{Address, Network};
use clap::Args;
use rand::RngCore;

#[derive(Args, Clone, Debug)]
pub struct InputArgs {
    /// File with one Electrum scripthash (64 hex chars) per line.
    #[arg(long, value_name = "FILE")]
    pub scripthashes: Option<PathBuf>,
    /// File with one address per line (converted to scripthashes).
    #[arg(long, value_name = "FILE")]
    pub addresses: Option<PathBuf>,
    /// Single address (repeatable).
    #[arg(long = "address", value_name = "ADDR")]
    pub address: Vec<String>,
    /// Network used to validate addresses: bitcoin|mainnet, testnet, testnet4, signet, regtest.
    #[arg(long, default_value = "bitcoin", value_parser = parse_network)]
    pub network: Network,
    /// Add K random (almost certainly unused) scripthashes.
    #[arg(long, value_name = "K")]
    pub random: Option<usize>,
}

pub fn parse_network(s: &str) -> Result<Network, String> {
    match s {
        "mainnet" | "main" => Ok(Network::Bitcoin),
        other => Network::from_str(other).map_err(|e| e.to_string()),
    }
}

/// Electrum scripthash of an address: sha256(scriptPubKey), byte-reversed, hex.
pub fn address_to_scripthash(addr: &str, network: Network) -> Result<String> {
    let addr = Address::from_str(addr.trim())
        .with_context(|| format!("invalid address {addr}"))?
        .require_network(network)
        .with_context(|| format!("address {addr} is not for network {network}"))?;
    Ok(script_to_scripthash(addr.script_pubkey().as_bytes()))
}

pub fn script_to_scripthash(script: &[u8]) -> String {
    let mut h = sha256::Hash::hash(script).to_byte_array();
    h.reverse();
    hex(&h)
}

pub fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write;
    bytes
        .iter()
        .fold(String::with_capacity(bytes.len() * 2), |mut s, b| {
            let _ = write!(s, "{b:02x}");
            s
        })
}

pub fn random_scripthash() -> String {
    let mut b = [0u8; 32];
    rand::thread_rng().fill_bytes(&mut b);
    hex(&b)
}

fn lines(path: &Path) -> Result<Vec<String>> {
    let data = std::fs::read_to_string(path).with_context(|| format!("reading {path:?}"))?;
    Ok(data
        .lines()
        .map(str::trim)
        .filter(|l| !l.is_empty() && !l.starts_with('#'))
        .map(str::to_owned)
        .collect())
}

impl InputArgs {
    pub fn is_empty(&self) -> bool {
        self.scripthashes.is_none()
            && self.addresses.is_none()
            && self.address.is_empty()
            && self.random.is_none()
    }

    /// All configured scripthashes, in input order (random ones last).
    pub fn load(&self) -> Result<Vec<String>> {
        let mut out = Vec::new();
        if let Some(path) = &self.scripthashes {
            for l in lines(path)? {
                let l = l.to_ascii_lowercase();
                if l.len() != 64 || !l.bytes().all(|c| c.is_ascii_hexdigit()) {
                    bail!("invalid scripthash in {path:?}: {l}");
                }
                out.push(l);
            }
        }
        if let Some(path) = &self.addresses {
            for l in lines(path)? {
                out.push(address_to_scripthash(&l, self.network)?);
            }
        }
        for a in &self.address {
            out.push(address_to_scripthash(a, self.network)?);
        }
        if let Some(k) = self.random {
            out.extend((0..k).map(|_| random_scripthash()));
        }
        Ok(out)
    }

    pub fn load_nonempty(&self) -> Result<Vec<String>> {
        let v = self.load()?;
        if v.is_empty() {
            return Err(anyhow!(
                "no scripthashes: use --scripthashes FILE, --addresses FILE, --address ADDR or --random K"
            ));
        }
        Ok(v)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scripthash_of_address() {
        // Example from the Electrum protocol documentation.
        assert_eq!(
            address_to_scripthash("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", Network::Bitcoin).unwrap(),
            "8b01df4e368ea28f8dc0423bcf7a4923e3a12d307c875e47a0cfbf90b5c39161"
        );
    }
}
