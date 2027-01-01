use foresight_wire::BoxError;
use rcgen::{BasicConstraints, CertificateParams, DnType, IsCa, Issuer, KeyPair};
use std::io::Write;
use tempfile::NamedTempFile;

pub struct Bundle {
    pub ca: NamedTempFile,
    pub cert: NamedTempFile,
    pub key: NamedTempFile,
}

impl Bundle {
    pub fn new() -> Result<Self, BoxError> {
        let mut root = CertificateParams::new(vec![])?;
        root.distinguished_name
            .push(DnType::CommonName, "Local testbed CA");
        root.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let issuer_key = KeyPair::generate()?;
        let mut ca = NamedTempFile::new()?;
        ca.write_all(root.self_signed(&issuer_key)?.pem().as_bytes())?;
        let mut leaf = CertificateParams::new(vec!["127.0.0.1".into()])?;
        leaf.distinguished_name
            .push(DnType::CommonName, "Local testbed site");
        let leaf_key = KeyPair::generate()?;
        let mut cert = NamedTempFile::new()?;
        cert.write_all(
            leaf.signed_by(&leaf_key, &Issuer::new(root, issuer_key))?
                .pem()
                .as_bytes(),
        )?;
        let mut key = NamedTempFile::new()?;
        key.write_all(leaf_key.serialize_pem().as_bytes())?;
        Ok(Self { ca, cert, key })
    }
}
