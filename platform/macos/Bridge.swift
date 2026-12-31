import Security

func checkKeychainLogin() -> Int32 {
    Keychain.authorized { _ in errSecSuccess }
}

func probeKeychain(account: RustStr) -> Int32 {
    Keychain.authorized {
        let name = account.toString()
        return $0.submit(.probe(name.isEmpty ? nil : name)) { SecItemCopyMatching($0, nil) }
    }
}

func addKeychainItem(account: RustStr, source: UnsafePointer<UInt8>, count: UInt) -> Int32 {
    guard count == 32 else { return errSecParam }
    return Keychain.authorized {
        $0.add(account.toString(), UnsafeBufferPointer(start: source, count: Int(count)))
    }
}

func readKeychainItem(
    account: RustStr, destination: UnsafeMutablePointer<UInt8>,
    count: UInt
) -> Int32 {
    guard count == 32 else { return errSecParam }
    return Keychain.authorized {
        $0.read(
            account.toString(), UnsafeMutableBufferPointer(start: destination, count: Int(count)))
    }
}

func deleteKeychainItem(account: RustStr) -> Int32 {
    Keychain.authorized { $0.submit(.delete(account.toString()), SecItemDelete) }
}
