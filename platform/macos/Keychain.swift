import Foundation
import LocalAuthentication
import Security

struct Login: Equatable {
    let user: uid_t
    let session: SecuritySessionId

    init?(
        user: uid_t, effective: uid_t, session: SecuritySessionId, attributes: SessionAttributeBits
    ) {
        guard user != 0, user == effective, session != noSecuritySession,
            !attributes.contains(.sessionIsRoot),
            !attributes.intersection([.sessionHasGraphicAccess, .sessionHasTTY, .sessionIsRemote])
                .isEmpty
        else { return nil }
        self.user = user
        self.session = session
    }

    static func current() -> Login? {
        var id = SecuritySessionId()
        var attributes = SessionAttributeBits()
        guard SessionGetInfo(callerSecuritySession, &id, &attributes) == errSecSuccess else {
            return nil
        }
        return Login(user: getuid(), effective: geteuid(), session: id, attributes: attributes)
    }
}

struct Keychain {
    let group: String
    private var service = "Collective"

    // Only the original service is searched for storage setup or retirement.
    // The other namespace discloses neither role nor a public verification key.
    func item(_ lookup: String, daily: Bool, count: Int) -> (Keychain, String)? {
        if !daily { return count == 32 ? (self, lookup) : nil }
        guard count == 33, lookup.utf8.count == 64,
            lookup.utf8.allSatisfy({ (48...57).contains($0) || (97...102).contains($0) })
        else { return nil }
        return (Keychain(group: group, service: lookup), "Collective")
    }

    // The process identity is fixed. Never take a group from the caller,
    // a store header, the environment, or the profile's wildcard allowlist.
    private static let application = signedApplication()
    private static let login = Login.current()

    static func authorized(_ operation: (Keychain) -> OSStatus) -> OSStatus {
        autoreleasepool {
            guard let keychain = application.keychain else { return application.status }
            guard let login, login == Login.current() else { return errSessionInvalidId }
            return operation(keychain)
        }
    }

    private static func signedApplication() -> (keychain: Keychain?, status: OSStatus) {
        let bundle = Bundle.main
        let contents = bundle.bundleURL.appendingPathComponent("Contents")
        let profile = contents.appendingPathComponent("embedded.provisionprofile")
        var code: SecCode?
        var disk: SecStaticCode?
        var requirement: SecRequirement?
        guard #available(macOS 11.3, *),
            bundle.bundleURL.pathExtension == "app",
            bundle.executableURL == contents.appendingPathComponent("MacOS/collective"),
            let identifier = bundle.bundleIdentifier,
            let file = try? profile.resourceValues(forKeys: [.isRegularFileKey, .fileSizeKey]),
            file.isRegularFile == true, (file.fileSize ?? 0) > 0,
            SecCodeCopySelf([], &code) == errSecSuccess, let code,
            SecRequirementCreateWithString("anchor apple generic" as CFString, [], &requirement)
                == errSecSuccess, let requirement,
            SecCodeCheckValidity(code, .noNetworkAccess, requirement) == errSecSuccess,
            SecCodeCopyStaticCode(code, [], &disk) == errSecSuccess, let disk,
            SecStaticCodeCheckValidity(disk, .noNetworkAccess, requirement) == errSecSuccess,
            let task = SecTaskCreateFromSelf(nil),
            SecTaskCopySigningIdentifier(task, nil) as String? == identifier
        else { return (nil, errSecCSUnsigned) }

        func entitlement(_ name: String) -> AnyObject? {
            SecTaskCopyValueForEntitlement(task, name as CFString, nil)
        }
        guard
            let keychain = fromEntitlements(
                identifier: identifier,
                team: entitlement("com.apple.developer.team-identifier") as? String,
                app: entitlement("com.apple.application-identifier") as? String,
                groups: entitlement("keychain-access-groups") as? [String])
        else { return (nil, errSecMissingEntitlement) }
        return (keychain, errSecSuccess)
    }

    static func fromEntitlements(
        identifier: String, team: String?, app: String?,
        groups: [String]?
    ) -> Keychain? {
        guard let team, let app, let groups,
            !team.isEmpty, !identifier.isEmpty, !app.contains("*"),
            app == "\(team).\(identifier)", groups == ["\(app).storage"]
        else { return nil }
        return Keychain(group: groups[0])
    }

    enum Request {
        case probe(String?)
        case add(String, CFData)
        case read(String)
        case delete(String)
    }

    func submit(_ request: Request, _ call: (CFDictionary) -> OSStatus) -> OSStatus {
        let context = LAContext()
        defer { context.invalidate() }
        guard let attributes = query(request, context: context) else {
            return errSecInteractionNotAllowed
        }
        return call(attributes)
    }

    func query(_ request: Request, context: LAContext) -> CFDictionary? {
        context.interactionNotAllowed = true
        guard context.interactionNotAllowed else { return nil }
        var attributes: [CFString: Any] = [
            kSecClass: kSecClassGenericPassword,
            kSecUseDataProtectionKeychain: true,
            kSecAttrSynchronizable: false,
            kSecAttrAccessGroup: group,
            kSecAttrService: service,
            kSecUseAuthenticationContext: context,
        ]
        switch request {
        case .probe(let account):
            // Metadata only. A different accessibility class must not hide
            // an orphan on first use or masquerade as a successful removal.
            if let account { attributes[kSecAttrAccount] = account }
            attributes[kSecMatchLimit] = kSecMatchLimitOne
            return attributes as CFDictionary
        case .add(let account, let data):
            attributes[kSecAttrAccount] = account
            attributes[kSecValueData] = data
        case .read(let account):
            attributes[kSecAttrAccount] = account
            attributes[kSecMatchLimit] = kSecMatchLimitOne
            attributes[kSecReturnAttributes] = true
            attributes[kSecReturnData] = true
        case .delete(let account):
            attributes[kSecAttrAccount] = account
        }
        attributes[kSecAttrAccessible] = kSecAttrAccessibleWhenUnlockedThisDeviceOnly
        return attributes as CFDictionary
    }

    func add(_ account: String, _ bytes: UnsafeBufferPointer<UInt8>) -> OSStatus {
        guard bytes.count == (service == "Collective" ? 32 : 33),
            let data = CFDataCreateWithBytesNoCopy(
                nil, bytes.baseAddress, bytes.count, kCFAllocatorNull)
        else { return errSecParam }
        return submit(.add(account, data)) { SecItemAdd($0, nil) }
    }

    func read(_ account: String, _ destination: UnsafeMutableBufferPointer<UInt8>) -> OSStatus {
        var result: CFTypeRef?
        let status = submit(.read(account)) { SecItemCopyMatching($0, &result) }
        guard status == errSecSuccess else { return status }
        guard let item = result as? NSDictionary else { return errSecDecode }
        return unpack(item, account, destination)
    }

    func unpack(
        _ item: NSDictionary, _ account: String,
        _ destination: UnsafeMutableBufferPointer<UInt8>
    ) -> OSStatus {
        // Security's CFData is immutable even if it bridges as NSMutableData.
        // Borrow it in this call's pool and copy only to Rust's locked buffer.
        guard let data = item[kSecValueData] as? NSData,
            data.length == (service == "Collective" ? 32 : 33), destination.count == data.length,
            let start = destination.baseAddress,
            item[kSecAttrAccount] as? String == account,
            item[kSecAttrService] as? String == service,
            item[kSecAttrAccessGroup] as? String == group,
            item[kSecAttrAccessible] as? String == kSecAttrAccessibleWhenUnlockedThisDeviceOnly
                as String,
            item[kSecAttrSynchronizable] == nil || item[kSecAttrSynchronizable] as? Bool == false
        else { return errSecDecode }
        data.getBytes(start, length: data.length)
        return errSecSuccess
    }
}
