use std::sync::{Arc, RwLock};

use derive_where::derive_where;
use ignore_result::Ignore;
use rustls::pki_types::pem::{self, PemObject, SectionKind};
use rustls::pki_types::{CertificateDer, CertificateRevocationListDer, PrivateKeyDer};
use rustls::RootCertStore;

use super::TlsClient;
use crate::client::Result;
use crate::Error;

type PemItem = (SectionKind, Vec<u8>);

/// Ca certificates and crls to authenticate peer.
#[derive(Clone, Debug)]
pub struct TlsCa {
    pub(super) roots: RootCertStore,
    pub(super) crls: Vec<CertificateRevocationListDer<'static>>,
}

impl TlsCa {
    /// Constructs [TlsCa] from pem.
    pub fn from_pem(pem: &str) -> Result<Self> {
        let mut ca = Self { roots: RootCertStore::empty(), crls: Vec::new() };
        for r in PemItem::pem_slice_iter(pem.as_bytes()) {
            match r {
                Ok((SectionKind::Certificate, cert)) => ca.roots.add(cert.into()).ignore(),
                Ok((SectionKind::Crl, crl)) => ca.crls.push(crl.into()),
                Ok(_) => continue,
                Err(err) => return Err(Error::with_other("fail to read ca", err)),
            }
        }
        if ca.roots.is_empty() {
            return Err(Error::BadArguments(&"no valid tls trust anchor in pem"));
        }
        Ok(ca)
    }
}

/// A CA signed certificate and its private key.
#[derive_where(Debug)]
pub struct TlsIdentity {
    /// CA signed certificate.
    pub(super) cert: Vec<CertificateDer<'static>>,

    /// Key to certificate.
    #[derive_where(skip)]
    pub(super) key: PrivateKeyDer<'static>,
}

impl TlsIdentity {
    /// Constructs [TlsIdentity] from pem.
    pub fn from_pem(cert: &str, key: &str) -> Result<Self> {
        let r: Result<Vec<_>, _> = CertificateDer::pem_slice_iter(cert.as_bytes()).collect();
        let cert = match r {
            Err(err) => return Err(Error::with_other("fail to read cert", err)),
            Ok(cert) => cert,
        };
        let key = match PrivateKeyDer::from_pem_slice(key.as_bytes()) {
            Err(pem::Error::NoItemsFound) => return Err(Error::BadArguments(&"no client private key")),
            Err(err) => return Err(Error::with_other("fail to read client private key", err)),
            Ok(key) => key,
        };
        Ok(Self { cert, key })
    }
}

impl Clone for TlsIdentity {
    fn clone(&self) -> Self {
        Self { cert: self.cert.clone(), key: self.key.clone_key() }
    }
}

/// Certificates used by client to authenticate with server.
#[derive(Clone, Debug)]
pub struct TlsCerts {
    /// Ca to authenticate server.
    pub(super) ca: TlsCa,
    /// Optional client side identity for server to authenticate.
    pub(super) identity: Option<TlsIdentity>,
}

impl TlsCerts {
    /// Constructs a builder to build [TlsCerts].
    pub fn builder() -> TlsCertsBuilder {
        TlsCertsBuilder::new()
    }
}

/// Builder to construct [TlsCerts].
#[derive(Clone, Debug)]
pub struct TlsCertsBuilder {
    ca: Option<TlsCa>,
    /// Optional client side identity.
    identity: Option<TlsIdentity>,
}

impl TlsCertsBuilder {
    /// Constructs an empty builder.
    fn new() -> Self {
        Self { ca: None, identity: None }
    }

    /// Specifies ca certificates and also crls.
    pub fn with_ca(mut self, ca: TlsCa) -> Self {
        self.ca = Some(ca);
        self
    }

    /// Specifies client identity for server to authenticate.
    pub fn with_identity(mut self, identity: TlsIdentity) -> Self {
        self.identity = Some(identity);
        self
    }

    /// Builds [TlsCerts] and fails if no ca specified.
    pub fn build(self) -> Result<TlsCerts> {
        let ca = match self.ca {
            None => return Err(Error::BadArguments(&"no tls ca")),
            Some(ca) => ca,
        };
        Ok(TlsCerts { ca, identity: self.identity })
    }
}

/// Options to carry [TlsCerts].
#[derive(Clone, Debug)]
pub struct TlsCertsOptions {
    certs: TlsInnerCerts,
}

#[derive(Clone, Debug)]
pub(super) enum TlsInnerCerts {
    Static(TlsCerts),
    Dynamic(TlsDynamicCerts),
}

impl From<TlsCertsOptions> for TlsInnerCerts {
    fn from(options: TlsCertsOptions) -> Self {
        options.certs
    }
}

impl From<TlsInnerCerts> for TlsCertsOptions {
    fn from(certs: TlsInnerCerts) -> Self {
        Self { certs }
    }
}

impl From<TlsCerts> for TlsCertsOptions {
    fn from(certs: TlsCerts) -> Self {
        TlsInnerCerts::Static(certs).into()
    }
}

impl From<TlsDynamicCerts> for TlsCertsOptions {
    fn from(certs: TlsDynamicCerts) -> Self {
        TlsInnerCerts::Dynamic(certs).into()
    }
}

/// Cell to keep up to date [TlsCerts].
///
/// [TlsDynamicCerts] by itself are concurrent safe in updating certs, but concurrency implies
/// uncertainty which means you won't known which one will last.
#[derive(Clone, Debug)]
pub struct TlsDynamicCerts {
    certs: Arc<RwLock<(u64, Arc<TlsCerts>)>>,
}

impl TlsDynamicCerts {
    /// Constructs [TlsDynamicCerts] with certs.
    pub fn new(certs: TlsCerts) -> Self {
        let certs = certs.into();
        Self { certs: Arc::new(RwLock::new((1, certs))) }
    }

    /// Updates with newer certs.
    pub fn update(&self, certs: TlsCerts) {
        let certs = certs.into();
        let mut writer = self.certs.write().unwrap();
        writer.0 += 1;
        let old = std::mem::replace(&mut writer.1, certs);
        drop(writer);
        drop(old);
    }

    /// Updates with newer ca certificates.
    pub fn update_ca(&self, ca: TlsCa) {
        self.update_partially(|certs| certs.ca = ca.clone())
    }

    /// Updates with newer client tls identity.
    pub fn update_identity(&self, identity: Option<TlsIdentity>) {
        self.update_partially(|certs| certs.identity = identity.clone())
    }

    fn update_versioned(&self, version: u64, certs: TlsCerts) -> bool {
        let certs = certs.into();
        let mut writer = self.certs.write().unwrap();
        if writer.0 != version {
            return false;
        }
        writer.0 += 1;
        let old = std::mem::replace(&mut writer.1, certs);
        drop(writer);
        drop(old);
        true
    }

    fn update_partially(&self, update: impl Fn(&mut TlsCerts)) {
        loop {
            let (version, certs) = self.get_versioned();
            let mut certs = (*certs).clone();
            update(&mut certs);
            if self.update_versioned(version, certs) {
                break;
            }
        }
    }

    pub(crate) fn get_versioned(&self) -> (u64, Arc<TlsCerts>) {
        self.certs.read().unwrap().clone()
    }

    pub(crate) fn get_updated(&self, version: u64) -> Option<(u64, Arc<TlsCerts>)> {
        let locked = self.certs.read().unwrap();
        if version >= locked.0 {
            return None;
        }
        Some(locked.clone())
    }
}

/// Options for tls connection.
#[derive(Clone, Debug)]
pub struct TlsOptions {
    ca: Option<TlsCa>,
    identity: Option<TlsIdentity>,
    certs: Option<TlsCertsOptions>,
    hostname_verification: bool,
    #[cfg(all(feature = "fips", not(feature = "fips-only")))]
    fips: bool,
}

impl Default for TlsOptions {
    /// Same as [Self::new].
    fn default() -> Self {
        Self::new()
    }
}

impl TlsOptions {
    /// Tls options with no ca certificates.
    pub fn new() -> Self {
        Self {
            ca: None,
            identity: None,
            certs: None,
            hostname_verification: true,
            #[cfg(all(feature = "fips", not(feature = "fips-only")))]
            fips: false,
        }
    }

    /// Disables hostname verification in tls handshake.
    ///
    /// # Safety
    /// This exposes risk to man-in-the-middle attacks.
    pub unsafe fn with_no_hostname_verification(mut self) -> Self {
        self.hostname_verification = false;
        self
    }

    /// Enables FIPS mode at runtime for tls connection.
    ///
    /// This is a nop in case of "fips-only" feature is enabled.
    #[cfg(feature = "fips")]
    #[cfg_attr(docsrs, doc(cfg(any(feature = "fips", feature = "fips-only"))))]
    pub fn with_fips(self) -> Self {
        self.with_fips_internal()
    }

    #[cfg(all(feature = "fips", not(feature = "fips-only")))]
    fn with_fips_internal(mut self) -> Self {
        self.fips = true;
        self
    }

    #[cfg(feature = "fips-only")]
    fn with_fips_internal(self) -> Self {
        self
    }

    /// Specifies ca certificates and also crls.
    ///
    /// See also [TlsCa::from_pem].
    pub fn with_pem_ca(mut self, ca: &str) -> Result<Self> {
        self.ca = Some(TlsCa::from_pem(ca)?);
        Ok(self)
    }

    /// Specifies client identity for server to authenticate.
    ///
    /// See also [TlsIdentity::from_pem].
    pub fn with_pem_identity(mut self, cert: &str, key: &str) -> Result<Self> {
        self.identity = Some(TlsIdentity::from_pem(cert, key)?);
        Ok(self)
    }

    /// Specifies certificates to connection to server. This takes precedence over
    /// [TlsOptions::with_pem_identity] and [TlsOptions::with_pem_ca].
    pub fn with_certs(mut self, certs: impl Into<TlsCertsOptions>) -> Self {
        self.certs = Some(certs.into());
        self
    }

    pub(super) fn into_client_options(self) -> Result<TlsClientOptions<TlsInnerCerts>> {
        let certs = match self.certs.map(TlsInnerCerts::from) {
            None => {
                let certs = TlsCertsBuilder { ca: self.ca, identity: self.identity }.build()?;
                TlsInnerCerts::Static(certs)
            },
            Some(certs) => certs,
        };
        Ok(TlsClientOptions {
            certs,
            hostname_verification: self.hostname_verification,
            #[cfg(all(feature = "fips", not(feature = "fips-only")))]
            fips: self.fips,
        })
    }

    pub(crate) fn into_client(self) -> Result<TlsClient> {
        let options = self.into_client_options()?;
        TlsClient::new(options)
    }
}

pub(super) struct TlsClientOptions<Certs> {
    pub certs: Certs,
    pub hostname_verification: bool,
    #[cfg(all(feature = "fips", not(feature = "fips-only")))]
    pub fips: bool,
}

#[cfg(test)]
mod tests {
    use rustls::pki_types::{CertificateRevocationListDer, PrivateKeyDer};
    use rustls::RootCertStore;
    use test_case::test_case;

    use super::{TlsCa, TlsIdentity};
    use crate::Error;

    fn pem(label: &str, base64: &str) -> String {
        format!("-----BEGIN {label}-----\n{base64}\n-----END {label}-----\n")
    }

    fn cert_pem(name: &str) -> (String, rcgen::Certificate) {
        let cert = rcgen::generate_simple_self_signed(vec![name.to_string()]).unwrap().cert;
        (cert.pem(), cert)
    }

    #[test]
    fn ca_from_pem() {
        let (pem1, cert1) = cert_pem("ca1");
        let (pem2, cert2) = cert_pem("ca2");
        let unknown = pem("UNKNOWN", "!!!!");
        let key = pem("PRIVATE KEY", "AQID");
        let crl1 = pem("X509 CRL", "AQID");
        let crl2 = pem("X509 CRL", "BAUG");
        let bundle = ["subject=CN=ca1\n", &crl1, &pem1, &key, &unknown, &pem2, &crl2].concat();
        let ca = TlsCa::from_pem(&bundle).unwrap();

        let mut roots = RootCertStore::empty();
        roots.add(cert1.der().clone()).unwrap();
        roots.add(cert2.der().clone()).unwrap();
        assert_eq!(ca.roots.roots, roots.roots);
        let crls =
            vec![CertificateRevocationListDer::from(vec![1, 2, 3]), CertificateRevocationListDer::from(vec![4, 5, 6])];
        assert_eq!(ca.crls, crls);
    }

    #[test_case("RSA PRIVATE KEY", PrivateKeyDer::Pkcs1(vec![1, 2, 3].into()); "pkcs1")]
    #[test_case("PRIVATE KEY", PrivateKeyDer::Pkcs8(vec![1, 2, 3].into()); "pkcs8")]
    #[test_case("EC PRIVATE KEY", PrivateKeyDer::Sec1(vec![1, 2, 3].into()); "sec1")]
    fn identity_from_pem(label: &str, expected: PrivateKeyDer<'static>) {
        let (pem1, cert1) = cert_pem("client");
        let (pem2, cert2) = cert_pem("ca");
        let certs = [pem1.as_str(), &pem("PRIVATE KEY", "BAUG"), &pem2].concat();
        // The first key is taken and nothing after it is read.
        let key =
            [pem1.as_str(), &pem(label, "AQID"), &pem("PRIVATE KEY", "BAUG"), "-----BEGIN CERTIFICATE-----\n"].concat();
        let identity = TlsIdentity::from_pem(&certs, &key).unwrap();
        assert_eq!(identity.cert, vec![cert1.der().clone(), cert2.der().clone()]);
        assert_eq!(identity.key, expected);
    }

    #[test_case("-----BEGIN CERTIFICATE-----\nAQID\n"; "missing section end")]
    #[test_case("-----BEGIN CERTIFICATE----\nAQID\n-----END CERTIFICATE-----\n"; "illegal section start")]
    #[test_case("-----BEGIN CERTIFICATE-----\n!!!!\n-----END CERTIFICATE-----\n"; "bad base64")]
    #[test_case("-----BEGIN PUBLIC KEY-----\n!!!!\n-----END PUBLIC KEY-----\n"; "bad base64 in unused section")]
    fn from_pem_bad_section(bad: &str) {
        let (good, _) = cert_pem("ca");
        let bundle = good.clone() + bad;
        let err = TlsCa::from_pem(&bundle).unwrap_err();
        assert!(err.to_string().starts_with("fail to read ca: "), "{err}");
        let err = TlsIdentity::from_pem(&bundle, &pem("PRIVATE KEY", "AQID")).unwrap_err();
        assert!(err.to_string().starts_with("fail to read cert: "), "{err}");
        let err = TlsIdentity::from_pem(&good, bad).unwrap_err();
        assert!(err.to_string().starts_with("fail to read client private key: "), "{err}");
    }

    #[test]
    fn from_pem_no_items() {
        let (cert, _) = cert_pem("client");
        assert_eq!(TlsCa::from_pem("garbage").unwrap_err(), Error::BadArguments(&"no valid tls trust anchor in pem"));
        assert_eq!(TlsIdentity::from_pem(&cert, &cert).unwrap_err(), Error::BadArguments(&"no client private key"));
    }
}
