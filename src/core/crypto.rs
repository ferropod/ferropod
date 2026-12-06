use aes_gcm::{
    aead::{Aead, KeyInit, Payload},
    Aes256Gcm, Nonce,
};
use anyhow::{anyhow, Context};
use hmac::{Hmac, Mac};
use rand::RngCore;
use sha2::{Digest, Sha256};

use crate::core::model::{FerroError, Result};

type HmacSha256 = Hmac<Sha256>;

/// Cryptographic utilities for secret envelope encryption, token hashing, and Blob HMAC presigning.
#[derive(Clone)]
pub struct Crypto {
    aes_key_bytes: [u8; 32],
    legacy_aes_key_bytes: [u8; 32],
    hmac_key_bytes: [u8; 32],
    offsite_backup_key_bytes: [u8; 32],
}

fn derive_subkey(domain_prefix: &[u8], master_key: &str) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(domain_prefix);
    hasher.update(master_key.as_bytes());
    let digest = hasher.finalize();
    let mut key_bytes = [0u8; 32];
    key_bytes.copy_from_slice(&digest);
    key_bytes
}

impl Crypto {
    /// Derive distinct domain-separated 32-byte keys from `master_key` for AES-256-GCM and Blob HMAC.
    pub fn from_master_key(master_key: &str) -> Self {
        Self {
            aes_key_bytes: derive_subkey(b"ferropod:aes-gcm:v1:", master_key),
            legacy_aes_key_bytes: derive_subkey(b"ferropod:master-key:v1:", master_key),
            hmac_key_bytes: derive_subkey(b"ferropod:blob-hmac:v1:", master_key),
            offsite_backup_key_bytes: Self::derive_offsite_backup_key(master_key),
        }
    }

    /// Derive the domain-separated 256-bit AES-GCM subkey for encrypted offsite backups.
    pub fn derive_offsite_backup_key(master_key: &str) -> [u8; 32] {
        derive_subkey(b"ferropod:offsite-backup:v1:", master_key)
    }

    /// Return the 256-bit AES-GCM subkey for offsite backups.
    pub fn offsite_backup_key(&self) -> &[u8; 32] {
        &self.offsite_backup_key_bytes
    }

    /// Encrypt an offsite backup payload using the domain-separated AES-256-GCM subkey and AAD.
    pub fn encrypt_offsite_backup(
        &self,
        plaintext: &[u8],
        aad: &[u8],
    ) -> Result<(Vec<u8>, Vec<u8>)> {
        let cipher = Aes256Gcm::new_from_slice(&self.offsite_backup_key_bytes)
            .map_err(|e| FerroError::Internal(anyhow!("offsite aes key init failed: {e}")))?;
        let mut nonce_bytes = [0u8; 12];
        rand::thread_rng().fill_bytes(&mut nonce_bytes);
        let nonce = Nonce::from_slice(&nonce_bytes);
        let ciphertext = cipher
            .encrypt(
                nonce,
                Payload {
                    msg: plaintext,
                    aad,
                },
            )
            .map_err(|e| FerroError::Internal(anyhow!("offsite aes-gcm encrypt failed: {e}")))?;
        Ok((nonce_bytes.to_vec(), ciphertext))
    }

    /// Decrypt an offsite backup payload using the domain-separated AES-256-GCM subkey and AAD.
    pub fn decrypt_offsite_backup(
        &self,
        nonce_bytes: &[u8],
        ciphertext: &[u8],
        aad: &[u8],
    ) -> Result<Vec<u8>> {
        if nonce_bytes.len() != 12 {
            return Err(FerroError::InvalidArgument(
                "invalid offsite backup aes-gcm nonce length".into(),
            ));
        }
        let cipher = Aes256Gcm::new_from_slice(&self.offsite_backup_key_bytes)
            .map_err(|e| FerroError::Internal(anyhow!("offsite aes key init failed: {e}")))?;
        let nonce = Nonce::from_slice(nonce_bytes);
        cipher
            .decrypt(
                nonce,
                Payload {
                    msg: ciphertext,
                    aad,
                },
            )
            .map_err(|e| {
                FerroError::InvalidArgument(format!("offsite backup decryption failed: {e}"))
            })
    }

    /// Encrypt a secret value using AES-256-GCM with a random 96-bit nonce.
    pub fn encrypt_secret(&self, plaintext: &[u8]) -> Result<(Vec<u8>, Vec<u8>)> {
        let cipher = Aes256Gcm::new_from_slice(&self.aes_key_bytes)
            .map_err(|e| FerroError::Internal(anyhow!("aes key init failed: {e}")))?;
        let mut nonce_bytes = [0u8; 12];
        rand::thread_rng().fill_bytes(&mut nonce_bytes);
        let nonce = Nonce::from_slice(&nonce_bytes);
        let ciphertext = cipher
            .encrypt(nonce, plaintext)
            .map_err(|e| FerroError::Internal(anyhow!("aes-gcm encrypt failed: {e}")))?;
        Ok((nonce_bytes.to_vec(), ciphertext))
    }

    /// Decrypt an AES-256-GCM secret value (falling back to legacy v1 subkey for read-only backward compatibility).
    pub fn decrypt_secret(&self, nonce_bytes: &[u8], ciphertext: &[u8]) -> Result<Vec<u8>> {
        if nonce_bytes.len() != 12 {
            return Err(FerroError::Internal(anyhow!(
                "invalid aes-gcm nonce length"
            )));
        }
        let cipher = Aes256Gcm::new_from_slice(&self.aes_key_bytes)
            .map_err(|e| FerroError::Internal(anyhow!("aes key init failed: {e}")))?;
        let nonce = Nonce::from_slice(nonce_bytes);
        if let Ok(plaintext) = cipher.decrypt(nonce, ciphertext) {
            return Ok(plaintext);
        }
        let legacy_cipher = Aes256Gcm::new_from_slice(&self.legacy_aes_key_bytes)
            .map_err(|e| FerroError::Internal(anyhow!("aes key init failed: {e}")))?;
        legacy_cipher
            .decrypt(nonce, ciphertext)
            .map_err(|e| FerroError::Internal(anyhow!("aes-gcm decrypt failed: {e}")))
    }

    /// Hash a bearer token with SHA-256 hex digest for storage lookup.
    pub fn hash_token(raw_token: &str) -> String {
        let mut hasher = Sha256::new();
        hasher.update(raw_token.as_bytes());
        hex::encode(hasher.finalize())
    }

    /// Generate a random bearer token (`fp_<hex>`).
    pub fn generate_token() -> String {
        let mut raw = [0u8; 24];
        rand::thread_rng().fill_bytes(&mut raw);
        format!("fp_{}", hex::encode(raw))
    }

    /// Sign a presigned Blob URL operation (`get` or `put`).
    pub fn sign_blob_op(&self, op: &str, bucket: &str, key: &str, expires_at: i64) -> String {
        let mut mac = <HmacSha256 as Mac>::new_from_slice(&self.hmac_key_bytes)
            .expect("HMAC accepts 32-byte key");
        mac.update(format!("{op}:{bucket}:{key}:{expires_at}").as_bytes());
        hex::encode(mac.finalize().into_bytes())
    }

    /// Compute lowercase hex-encoded HMAC-SHA256 over `payload` with `secret`.
    pub fn hmac_sha256_hex(secret: &[u8], payload: &[u8]) -> String {
        let mut mac =
            <HmacSha256 as Mac>::new_from_slice(secret).expect("HMAC accepts arbitrary key size");
        mac.update(payload);
        hex::encode(mac.finalize().into_bytes())
    }

    /// Verify a presigned Blob URL signature in constant time and check expiry.
    pub fn verify_blob_op(
        &self,
        op: &str,
        bucket: &str,
        key: &str,
        expires_at: i64,
        sig_hex: &str,
        now_secs: i64,
    ) -> Result<()> {
        if now_secs > expires_at {
            return Err(FerroError::Unauthorized("presigned URL expired".into()));
        }
        let sig_bytes = hex::decode(sig_hex)
            .context("invalid presign signature encoding")
            .map_err(|e| FerroError::Unauthorized(e.to_string()))?;
        let mut mac = <HmacSha256 as Mac>::new_from_slice(&self.hmac_key_bytes)
            .expect("HMAC accepts 32-byte key");
        mac.update(format!("{op}:{bucket}:{key}:{expires_at}").as_bytes());
        mac.verify_slice(&sig_bytes)
            .map_err(|_| FerroError::Unauthorized("invalid presign signature".into()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn secret_aes_gcm_roundtrip() {
        let crypto = Crypto::from_master_key("super-secret-master-key");
        let (nonce, ct) = crypto.encrypt_secret(b"db_pass_123").unwrap();
        assert_ne!(ct, b"db_pass_123");
        let pt = crypto.decrypt_secret(&nonce, &ct).unwrap();
        assert_eq!(pt, b"db_pass_123");

        let other = Crypto::from_master_key("wrong-key");
        assert!(other.decrypt_secret(&nonce, &ct).is_err());
        assert_ne!(crypto.aes_key_bytes, crypto.hmac_key_bytes);
        assert_ne!(crypto.aes_key_bytes, crypto.offsite_backup_key_bytes);
        assert_ne!(crypto.hmac_key_bytes, crypto.offsite_backup_key_bytes);
    }

    #[test]
    fn offsite_backup_aes_gcm_roundtrip_and_aad() {
        let crypto = Crypto::from_master_key("super-secret-master-key");
        let (nonce, ct) = crypto
            .encrypt_offsite_backup(b"snapshot-payload", b"sha256-aad")
            .unwrap();
        let pt = crypto
            .decrypt_offsite_backup(&nonce, &ct, b"sha256-aad")
            .unwrap();
        assert_eq!(pt, b"snapshot-payload");

        // Wrong AAD must fail closed
        assert!(crypto
            .decrypt_offsite_backup(&nonce, &ct, b"wrong-aad")
            .is_err());

        // Tampered ciphertext must fail closed
        let mut bad_ct = ct.clone();
        bad_ct[0] ^= 0xff;
        assert!(crypto
            .decrypt_offsite_backup(&nonce, &bad_ct, b"sha256-aad")
            .is_err());
    }

    #[test]
    fn secret_aes_gcm_legacy_decrypt_fallback() {
        let master = "legacy-master-key-for-test";
        let legacy_key = derive_subkey(b"ferropod:master-key:v1:", master);
        let cipher = Aes256Gcm::new_from_slice(&legacy_key).unwrap();
        let nonce_bytes = [7u8; 12];
        let nonce = Nonce::from_slice(&nonce_bytes);
        let ct = cipher
            .encrypt(nonce, b"legacy-secret-value".as_ref())
            .unwrap();

        let crypto = Crypto::from_master_key(master);
        let pt = crypto.decrypt_secret(&nonce_bytes, &ct).unwrap();
        assert_eq!(pt, b"legacy-secret-value");

        let wrong = Crypto::from_master_key("different-master");
        assert!(wrong.decrypt_secret(&nonce_bytes, &ct).is_err());
    }

    #[test]
    fn blob_hmac_presign_and_expiry() {
        let crypto = Crypto::from_master_key("presign-master");
        let sig = crypto.sign_blob_op("put", "assets", "logo.png", 1_700_000_100);
        assert!(crypto
            .verify_blob_op(
                "put",
                "assets",
                "logo.png",
                1_700_000_100,
                &sig,
                1_700_000_000
            )
            .is_ok());
        assert!(crypto
            .verify_blob_op(
                "get",
                "assets",
                "logo.png",
                1_700_000_100,
                &sig,
                1_700_000_000
            )
            .is_err());
        assert!(crypto
            .verify_blob_op(
                "put",
                "assets",
                "logo.png",
                1_700_000_100,
                &sig,
                1_700_000_101
            )
            .is_err());
    }
}
