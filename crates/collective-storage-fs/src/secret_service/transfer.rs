//! FreeDesktop Secret Service section 7.3. This legacy transfer suite is
//! only for the verified local service, never for records or peer traffic.

use aes::Aes128;
use aes::cipher::{BlockModeDecrypt, BlockModeEncrypt, KeyIvInit, block_padding::Pkcs7};
use collective_storage::ProtectionError::{CannotVerifyStore, Unavailable, Unsupported};
use crypto_bigint::{U256, U1024, const_monty_form, const_monty_params, modular::ConstMontyParams};
use guarded_memory::{Guarded, GuardedKey};
use hkdf::Hkdf;
use sha2_11::Sha256;
use zeroize::{Zeroize, Zeroizing};

use super::Access;
use crate::keys::random;

pub(super) const ALGORITHM: &str = "dh-ietf1024-sha256-aes128-cbc-pkcs7";

// RFC 2409, section 6.2 (Oakley group 2).
const_monty_params!(
    Group2,
    U1024,
    concat!(
        "FFFFFFFFFFFFFFFFC90FDAA22168C234C4C6628B80DC1CD129024E088A67CC74",
        "020BBEA63B139B22514A08798E3404DDEF9519B3CD3A431B302B0A6DF25F1437",
        "4FE1356D6D51C245E485B576625E7EC6F44C42E9A637ED6B0BFF5CB6F406B7ED",
        "EE386BFB5A899FA5AE9F24117C4B1FE649286651ECE65381FFFFFFFFFFFFFFFF"
    )
);
const_monty_form!(Element, Group2);

pub(super) struct Exchange(GuardedKey<32>);

impl Exchange {
    pub(super) fn new() -> Access<Self> {
        let mut private = GuardedKey::allocate_transient().map_err(|_| Unavailable)?;
        private.with_key_bytes_mut(|bytes| -> Access<()> {
            random(bytes)?;
            bytes[0] |= 0x80;
            Ok(())
        })?;
        Ok(Self(private))
    }

    fn power(&self, base: &Element) -> Zeroizing<U1024> {
        self.0.with_key_bytes(|bytes| {
            let exponent = Zeroizing::new(U256::from_be_slice(bytes));
            let power = Zeroizing::new(base.pow(&exponent));
            Zeroizing::new(power.retrieve())
        })
    }

    pub(super) fn public(&self) -> [u8; 128] {
        self.power(&Element::new(&U1024::from(2u8)))
            .to_be_bytes()
            .into()
    }

    pub(super) fn finish(self, peer: &[u8]) -> Access<Cipher> {
        if !(1..=128).contains(&peer.len()) {
            return Err(Unsupported);
        }
        let mut padded = [0; 128];
        padded[128 - peer.len()..].copy_from_slice(peer);
        let y = U1024::from_be_slice(&padded);
        let modulus = Element::MODULUS.get();
        if y <= U1024::ONE || y >= modulus - U1024::ONE {
            return Err(Unsupported);
        }
        let base = Element::new(&y);
        if base.pow(&(modulus >> 1u32)) != Element::ONE {
            return Err(Unsupported);
        }

        let shared = Zeroizing::new(self.power(&base).to_be_bytes());
        drop(self);
        let (mut prk, hkdf) = Hkdf::<Sha256>::extract(None, shared.as_slice());
        drop(shared);
        prk.as_mut_slice().zeroize();
        let mut key = GuardedKey::allocate_transient().map_err(|_| Unavailable)?;
        key.with_key_bytes_mut(|bytes| hkdf.expand(&[], bytes))
            .map_err(|_| Unavailable)?;
        Ok(Cipher(key))
    }
}

pub(super) struct Cipher(GuardedKey<16>);

impl Cipher {
    pub(super) fn encrypt(&self, key: &[u8]) -> Access<(Vec<u8>, Vec<u8>)> {
        if !matches!(key.len(), 32 | crate::signing::ITEM_BYTES) {
            return Err(CannotVerifyStore);
        }
        let mut iv = vec![0; 16];
        random(&mut iv)?;
        let mut encrypted = vec![0; 48];
        self.0.with_key_bytes(|aes| -> Access<()> {
            cbc::Encryptor::<Aes128>::new_from_slices(aes, &iv)
                .map_err(|_| Unavailable)?
                .encrypt_padded_b2b::<Pkcs7>(key, &mut encrypted)
                .map_err(|_| Unavailable)?;
            Ok(())
        })?;
        Ok((iv, encrypted))
    }

    pub(super) fn decrypt(&self, iv: &[u8], encrypted: &[u8], key: &mut [u8]) -> Access<()> {
        if iv.len() != 16
            || encrypted.len() != 48
            || !matches!(key.len(), 32 | crate::signing::ITEM_BYTES)
        {
            return Err(CannotVerifyStore);
        }
        let mut scratch = Guarded::<[u8; 48]>::allocate().map_err(|_| Unavailable)?;
        scratch.with_mut(|buf| {
            self.0.with_key_bytes(|aes| {
                let plain = cbc::Decryptor::<Aes128>::new_from_slices(aes, iv)
                    .map_err(|_| CannotVerifyStore)?
                    .decrypt_padded_b2b::<Pkcs7>(encrypted, buf)
                    .map_err(|_| CannotVerifyStore)?;
                if plain.len() != key.len() {
                    return Err(CannotVerifyStore);
                }
                key.copy_from_slice(plain);
                Ok(())
            })
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn interoperates_with_a_padded_group_secret_and_rejects_invalid_responses() {
        // Independent Node crypto HKDF/AES fixture: 8^2, padded to 128 bytes.
        let mut private = GuardedKey::allocate_transient().unwrap();
        private.with_key_bytes_mut(|bytes| bytes[31] = 2);
        let cipher = Exchange(private).finish(&[8]).unwrap();
        let mut ciphertext = [
            0x80, 0x83, 0x34, 0xb5, 0x08, 0x90, 0xb3, 0xf1, 0xba, 0x8e, 0x48, 0x13, 0x91, 0xa7,
            0x51, 0x06, 0x06, 0xa9, 0x1e, 0x5b, 0x4b, 0x4d, 0x00, 0x4d, 0xfc, 0xa1, 0xf3, 0x3f,
            0x00, 0xac, 0x4a, 0x2a, 0x11, 0x8c, 0x5e, 0xaf, 0x0e, 0xc8, 0xc5, 0xe0, 0xe4, 0x71,
            0x1e, 0x88, 0xd6, 0xc8, 0x72, 0x1a,
        ];
        let mut key = Zeroizing::new([0; 32]);
        cipher.decrypt(&[7; 16], &ciphertext, &mut key[..]).unwrap();
        assert!(*key == [0xab; 32]);
        key.zeroize();
        ciphertext[31] ^= 1;
        assert_eq!(
            cipher.decrypt(&[7; 16], &ciphertext, &mut key[..]),
            Err(CannotVerifyStore)
        );
        assert!(*key == [0; 32]);
        for peer in [&[][..], &[0], &[1], &[0xff; 128], &[2; 129]] {
            assert!(matches!(
                Exchange::new().unwrap().finish(peer),
                Err(Unsupported)
            ));
        }
    }
}
