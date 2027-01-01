import Foundation
import LocalAuthentication
import Security

private final class TestContext: LAContext {
    var available = true
    private var disabled = false
    override var interactionNotAllowed: Bool {
        get { available && disabled }
        set { disabled = newValue }
    }
}

// Exercise the actual Security dictionaries without touching a user's Keychain.
@main
struct KeychainTests {
    static func main() {
        precondition(
            Login(
                user: 501, effective: 501, session: 7, attributes: [.sessionIsRoot, .sessionHasTTY])
                == nil)
        precondition(Login(user: 0, effective: 0, session: 7, attributes: .sessionHasTTY) == nil)
        precondition(
            Login(user: 501, effective: 502, session: 7, attributes: .sessionHasTTY) == nil)
        precondition(Login(user: 501, effective: 501, session: 7, attributes: []) == nil)
        precondition(
            Login(user: 501, effective: 501, session: 7, attributes: .sessionHasGraphicAccess)
                != nil)

        let app = "TEAMID1234.org.example.collective"
        let group = "\(app).storage"
        func signed(_ groups: [String]?) -> Keychain? {
            Keychain.fromEntitlements(
                identifier: "org.example.collective", team: "TEAMID1234",
                app: app, groups: groups)
        }
        precondition(signed(nil) == nil && signed(["TEAMID1234.*"]) == nil)
        precondition(signed(["other", group]) == nil && signed([app]) == nil)
        guard let keychain = signed([group]) else { preconditionFailure("private group rejected") }

        let account = "opaque-store.opaque-generation"
        let data = Data(repeating: 42, count: 32)
        let requests: [Keychain.Request] = [
            .add(account, data as CFData), .read(account), .delete(account),
            .probe(nil), .probe(account),
        ]
        for request in requests {
            let context = TestContext()
            context.available = false
            precondition(keychain.query(request, context: context) == nil)
            guard let query = keychain.query(request, context: TestContext()) as NSDictionary?
            else {
                preconditionFailure("noninteractive request rejected")
            }
            precondition(query[kSecClass] as? String == kSecClassGenericPassword as String)
            precondition(query[kSecUseDataProtectionKeychain] as? Bool == true)
            precondition(query[kSecAttrSynchronizable] as? Bool == false)
            precondition(query[kSecAttrService] as? String == "Collective")
            precondition(query[kSecAttrAccessGroup] as? String == group)
            precondition(
                (query[kSecUseAuthenticationContext] as? LAContext)?.interactionNotAllowed == true)
            if case .probe(let name) = request {
                precondition(query[kSecAttrAccount] as? String == name)
                precondition(query[kSecValueData] == nil && query[kSecReturnData] == nil)
                continue
            }
            precondition(query[kSecAttrAccount] as? String == account)
            precondition(
                query[kSecAttrAccessible] as? String == kSecAttrAccessibleWhenUnlockedThisDeviceOnly
                    as String)
            if case .add = request {
                precondition(query[kSecValueData] as? Data == data && query.count == 9)
            } else {
                precondition(query[kSecValueData] == nil)
                if case .read = request {
                    precondition(
                        query[kSecReturnAttributes] as? Bool == true
                            && query[kSecReturnData] as? Bool == true)
                    precondition(query[kSecMatchLimit] as? String == kSecMatchLimitOne as String)
                } else {
                    precondition(query.count == 8)
                }
            }
        }

        func read(_ changes: [CFString: Any], length: Int = 32, valid: Bool = false) {
            let source = Data(repeating: 42, count: length) as CFData
            var item: [CFString: Any] = [
                kSecAttrAccount: account, kSecAttrService: "Collective", kSecAttrAccessGroup: group,
                kSecAttrAccessible: kSecAttrAccessibleWhenUnlockedThisDeviceOnly,
                kSecAttrSynchronizable: false, kSecValueData: source,
            ]
            item.merge(changes) { _, new in new }
            var destination = [UInt8](repeating: 0, count: 32)
            let status = destination.withUnsafeMutableBufferPointer {
                keychain.unpack(item as NSDictionary, account, $0)
            }
            precondition(status == (valid ? errSecSuccess : errSecDecode))
            precondition(destination.allSatisfy { $0 == (valid ? 42 : 0) })
        }
        read([:], valid: true)
        read([:], length: 31)
        read([kSecAttrAccessGroup: "other"])
        read([kSecAttrAccount: "other"])
        read([kSecAttrService: "other"])
        read([kSecAttrSynchronizable: true])
        read([kSecAttrAccessible: kSecAttrAccessibleAfterFirstUnlockThisDeviceOnly])

        let lookup = String(repeating: "a", count: 64)
        precondition(keychain.item("Collective", daily: true, count: 33) == nil)
        precondition(keychain.item(lookup, daily: true, count: 32) == nil)
        precondition(keychain.item(account, daily: false, count: 33) == nil)
        guard let (daily, name) = keychain.item(lookup, daily: true, count: 33)
        else { preconditionFailure("opaque item rejected") }
        let add = Keychain.Request.add(name, Data(repeating: 42, count: 33) as CFData)
        for request in [add, .read(name)] {
            let query = daily.query(request, context: TestContext())! as NSDictionary
            precondition(query[kSecAttrService] as? String == lookup)
            precondition(query[kSecAttrAccount] as? String == "Collective")
            precondition(query[kSecAttrAccessGroup] as? String == group)
            precondition(query[kSecAttrSynchronizable] as? Bool == false)
            precondition(query[kSecUseDataProtectionKeychain] as? Bool == true)
        }
    }
}
