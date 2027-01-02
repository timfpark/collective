//! Synchronous, in-process bridge. Only lend the protected slice for the
//! duration of SecItemAdd or a checked copy out of SecItemCopyMatching.

use super::{Item, SecItem};

#[swift_bridge::bridge]
mod ffi {
    extern "Swift" {
        #[swift_bridge(swift_name = "checkKeychainLogin")]
        fn collective_keychain_check() -> i32;
        #[swift_bridge(swift_name = "probeKeychain")]
        fn collective_keychain_probe(account: &str) -> i32;
        #[swift_bridge(swift_name = "addKeychainItem")]
        fn collective_keychain_add(
            account: &str,
            daily: bool,
            source: *const u8,
            count: usize,
        ) -> i32;
        #[swift_bridge(swift_name = "readKeychainItem")]
        fn collective_keychain_read(
            account: &str,
            daily: bool,
            destination: *mut u8,
            count: usize,
        ) -> i32;
        #[swift_bridge(swift_name = "deleteKeychainItem")]
        fn collective_keychain_delete(account: &str) -> i32;
    }
}

pub(super) struct DataProtection;

impl<'a> Item<'a> {
    fn parts(self) -> (&'a str, bool) {
        match self {
            Self::Storage(id) => (id, false),
            Self::Daily(id) => (id, true),
        }
    }
}

impl SecItem for DataProtection {
    fn check_login(&self) -> i32 {
        ffi::collective_keychain_check()
    }

    fn probe(&self, account: Option<&str>) -> i32 {
        ffi::collective_keychain_probe(account.unwrap_or_default())
    }

    fn add(&self, item: Item<'_>, bytes: &[u8]) -> i32 {
        let (id, daily) = item.parts();
        ffi::collective_keychain_add(id, daily, bytes.as_ptr(), bytes.len())
    }

    fn read(&self, item: Item<'_>, bytes: &mut [u8]) -> i32 {
        let (id, daily) = item.parts();
        ffi::collective_keychain_read(id, daily, bytes.as_mut_ptr(), bytes.len())
    }

    fn delete(&self, account: &str) -> i32 {
        ffi::collective_keychain_delete(account)
    }
}
