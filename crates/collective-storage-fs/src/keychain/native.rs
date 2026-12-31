//! Synchronous, in-process bridge. Only lend the protected slice for the
//! duration of SecItemAdd or a checked copy out of SecItemCopyMatching.

use super::{GenerationKey, SecItem};

#[swift_bridge::bridge]
mod ffi {
    extern "Swift" {
        #[swift_bridge(swift_name = "checkKeychainLogin")]
        fn collective_keychain_check() -> i32;
        #[swift_bridge(swift_name = "probeKeychain")]
        fn collective_keychain_probe(account: &str) -> i32;
        #[swift_bridge(swift_name = "addKeychainItem")]
        fn collective_keychain_add(account: &str, source: *const u8, count: usize) -> i32;
        #[swift_bridge(swift_name = "readKeychainItem")]
        fn collective_keychain_read(account: &str, destination: *mut u8, count: usize) -> i32;
        #[swift_bridge(swift_name = "deleteKeychainItem")]
        fn collective_keychain_delete(account: &str) -> i32;
    }
}

pub(super) struct DataProtection;

impl SecItem for DataProtection {
    fn check_login(&self) -> i32 {
        ffi::collective_keychain_check()
    }

    fn probe(&self, account: Option<&str>) -> i32 {
        ffi::collective_keychain_probe(account.unwrap_or_default())
    }

    fn add(&self, account: &str, key: &GenerationKey<'_>) -> i32 {
        let bytes = key.as_bytes();
        ffi::collective_keychain_add(account, bytes.as_ptr(), bytes.len())
    }

    fn read(&self, account: &str, key: &mut GenerationKey<'_>) -> i32 {
        let bytes = key.as_bytes_mut();
        ffi::collective_keychain_read(account, bytes.as_mut_ptr(), bytes.len())
    }

    fn delete(&self, account: &str) -> i32 {
        ffi::collective_keychain_delete(account)
    }
}
