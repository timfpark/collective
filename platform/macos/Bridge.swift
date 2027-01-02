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

func addKeychainItem(account: RustStr, daily: Bool, source: UnsafePointer<UInt8>, count: UInt) -> Int32 {
    guard count <= 33 else { return errSecParam }
    return Keychain.authorized {
        guard let (chain, name) = $0.item(account.toString(), daily: daily, count: Int(count))
        else { return errSecParam }
        return chain.add(name, UnsafeBufferPointer(start: source, count: Int(count)))
    }
}

func readKeychainItem(
    account: RustStr, daily: Bool, destination: UnsafeMutablePointer<UInt8>,
    count: UInt
) -> Int32 {
    guard count <= 33 else { return errSecParam }
    return Keychain.authorized {
        guard let (chain, name) = $0.item(account.toString(), daily: daily, count: Int(count))
        else { return errSecParam }
        return chain.read(name, UnsafeMutableBufferPointer(start: destination, count: Int(count)))
    }
}

func deleteKeychainItem(account: RustStr) -> Int32 {
    Keychain.authorized { $0.submit(.delete(account.toString()), SecItemDelete) }
}
