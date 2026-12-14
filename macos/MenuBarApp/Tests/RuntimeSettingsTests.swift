import XCTest
@testable import NornicDB

final class RuntimeSettingsTests: XCTestCase {
    private final class TestKeychain: ConfigurationKeychain {
        var isJWTAccessDenied = false
        var isEncryptionAccessDenied = false
        var password: String?
        var reads = 0
        var deletes = 0
        func resetAllAccessDenied() {}
        func getJWTSecret() -> String? { nil }
        func saveJWTSecret(_ secret: String) -> Bool { true }
        func getEncryptionPassword() -> String? { reads += 1; return password }
        func saveEncryptionPassword(_ value: String) -> Bool { password = value; return true }
        func deleteEncryptionPassword() -> Bool { deletes += 1; password = nil; return true }
    }

    private func storeSettings(_ secrets: TestKeychain) throws -> (ConfigManager, URL) {
        let directory = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString)
        try FileManager.default.createDirectory(at: directory, withIntermediateDirectories: true)
        addTeardownBlock { try FileManager.default.removeItem(at: directory) }
        let path = directory.appendingPathComponent("config.yaml")
        let config = ConfigManager(configPath: path.path, dataPath: directory.path,
                                   launchAgentPath: directory.appendingPathComponent("server.plist").path,
                                   keychain: secrets)
        return (config, path)
    }

    func testNewStoreDefaultsToPlaintextAndStillRequiresExplicitEncryptionCredentials() throws {
        let secrets = TestKeychain()
        secrets.password = "unrelated-old-secret"
        let (config, path) = try storeSettings(secrets)
        XCTAssertFalse(config.encryptionEnabled)
        config.loadConfig()
        config.loadRuntimeSettings(["EnvironmentVariables": ["NORNICDB_ENCRYPTION_MODE": "auto"]])
        XCTAssertFalse(config.encryptionEnabled)
        XCTAssertTrue(config.saveConfig(), config.configurationError)
        config.loadConfig()
        XCTAssertEqual(launchAgentEnvironmentVariables(config: config, homeDir: "/fixture")["NORNICDB_ENCRYPTION"], "default")
        XCTAssertFalse(config.encryptionEnabled)
        XCTAssertEqual(secrets.reads, 0)
        XCTAssertEqual(secrets.deletes, 0)
        XCTAssertEqual(secrets.password, "unrelated-old-secret")
        XCTAssertNil(launchAgentEnvironmentVariables(config: config, homeDir: "/fixture")["NORNICDB_ENCRYPTION_PASSWORD"])

        secrets.password = nil // Simulate an explicit encrypted launch without credentials.
        let before = try Data(contentsOf: path)
        config.loadRuntimeSettings(["EnvironmentVariables": ["NORNICDB_ENCRYPTION_MODE": "encrypted"]])
        XCTAssertTrue(config.encryptionEnabled)
        XCTAssertEqual(launchAgentEnvironmentVariables(config: config, homeDir: "/fixture")["NORNICDB_ENCRYPTION"], "aes-256")
        XCTAssertFalse(config.saveConfig())
        XCTAssertTrue(config.configurationError.contains("external database password"))
        XCTAssertEqual(try Data(contentsOf: path), before)
        config.loadRuntimeSettings(["EnvironmentVariables": ["NORNICDB_ENCRYPTION_MODE": "plaintext"]])
        XCTAssertEqual(launchAgentEnvironmentVariables(config: config, homeDir: "/fixture")["NORNICDB_ENCRYPTION"], "default")
    }

    func testAutoUsesOnlyLiveStoreEncryptionSettings() throws {
        for (setting, enabled) in [
            ("encryption_enabled: true", true),
            ("encryption_suite: aes-256", true),
            ("recovery_snapshot_encryption_suite: aes-256", true),
            ("encryption_provider: password", false),
            ("backup_encryption_password: backup-only", false),
            ("encryption_password: ''", false)
        ] {
            let secrets = TestKeychain()
            let (config, path) = try storeSettings(secrets)
            try "database:\n  encryption_mode: auto\n  \(setting)\n".write(to: path, atomically: true, encoding: .utf8)
            config.loadConfig()
            XCTAssertEqual(config.encryptionEnabled, enabled, setting)
            XCTAssertEqual(secrets.reads, enabled ? 1 : 0, setting)
        }
    }

    func testAutoRecognizesExternalSecretsAndRetainsKMSSettings() throws {
        let secrets = TestKeychain()
        let (config, path) = try storeSettings(secrets)
        try "database:\n  encryption_mode: auto\n  encryption_provider: aws-kms\n  encryption_aws_kms_key_id: fixture-key\n"
            .write(to: path, atomically: true, encoding: .utf8)
        config.loadConfig()
        XCTAssertTrue(config.encryptionEnabled)
        XCTAssertTrue(config.saveConfig(), config.configurationError)
        XCTAssertTrue(try String(contentsOf: path).contains("fixture-key"))
        XCTAssertEqual(secrets.reads, 0)

        let (passwordConfig, _) = try storeSettings(secrets)
        passwordConfig.loadRuntimeSettings(["EnvironmentVariables": ["NORNICDB_ENCRYPTION_PASSWORD": "external-test-secret"]])
        XCTAssertTrue(passwordConfig.encryptionEnabled)
        XCTAssertTrue(passwordConfig.saveConfig(), passwordConfig.configurationError)
        passwordConfig.loadConfig()
        XCTAssertTrue(passwordConfig.encryptionEnabled)
        XCTAssertEqual(launchAgentEnvironmentVariables(config: passwordConfig, homeDir: "/fixture")["NORNICDB_ENCRYPTION_PASSWORD"], "external-test-secret")
    }

    func testEncryptedStoreMarkersRetainKeyRequirement() throws {
        for marker in ["db.salt", "db.kms_dek.json", "db.cipher"] {
            let secrets = TestKeychain()
            secrets.isEncryptionAccessDenied = true
            let (config, path) = try storeSettings(secrets)
            try Data().write(to: path.deletingLastPathComponent().appendingPathComponent(marker))
            config.loadConfig()
            XCTAssertTrue(config.encryptionEnabled, marker)
            XCTAssertTrue(config.encryptionKeychainAccessDenied, marker)
            XCTAssertFalse(config.saveConfig())
            config.loadRuntimeSettings(["EnvironmentVariables": ["NORNICDB_ENCRYPTION_MODE": "plaintext"]])
            XCTAssertFalse(config.saveConfig())
            XCTAssertEqual(secrets.deletes, 0)
            XCTAssertFalse(FileManager.default.fileExists(atPath: path.path))
        }
    }

    func testSingleSelectorMigratesLegacySourcesWithoutChangingCipher() throws {
        for (yaml, environment, expected) in [
            ("encryption_suite: xchacha20-poly1305", ["NORNICDB_ENCRYPTION_MODE": "encrypted"], "xchacha20-poly1305"),
            ("encryption_enabled: true", [:], "aes-256"),
            ("encryption: aes-256", ["NORNICDB_ENCRYPTION": "xchacha20-poly1305"], "xchacha20-poly1305"),
            ("encryption_mode: auto", ["NORNICDB_ENCRYPTION_SUITE": "aes-256"], "aes-256"),
            ("encryption: xchacha20-poly1305", [:], "xchacha20-poly1305")
        ] {
            let secrets = TestKeychain()
            secrets.password = "fixture-only-password"
            let (config, path) = try storeSettings(secrets)
            try "database:\n  \(yaml)\n".write(to: path, atomically: true, encoding: .utf8)
            let plist = path.deletingLastPathComponent().appendingPathComponent("server.plist")
            try PropertyListSerialization.data(fromPropertyList: ["EnvironmentVariables": environment], format: .xml, options: 0).write(to: plist)
            config.loadConfig()
            XCTAssertTrue(config.encryptionEnabled, yaml)
            XCTAssertTrue(config.saveConfig(), config.configurationError)
            let saved = try String(contentsOf: path)
            XCTAssertTrue(saved.contains("encryption: " + expected), yaml)
            let env = launchAgentEnvironmentVariables(config: config, homeDir: "/fixture")
            XCTAssertEqual(env["NORNICDB_ENCRYPTION"], expected)
            for name in ["encryption_enabled", "encryption_mode", "encryption_suite"] {
                XCTAssertFalse(saved.contains(name + ":"))
                XCTAssertNil(env["NORNICDB_" + name.uppercased()])
            }
            try writeLaunchAgentPlist(config: config, to: plist.path)
            config.loadConfig()
            XCTAssertEqual(launchAgentEnvironmentVariables(config: config, homeDir: "/fixture")["NORNICDB_ENCRYPTION"], expected)
        }
    }

    func testInvalidOrConflictingEncryptionNeverRewritesConfigOrPlist() throws {
        for yaml in ["encryption: invalid", "encryption: aes-256\n  encryption_enabled: true",
                     "encryption_mode: plaintext\n  encryption_suite: aes-256", "encryption_enabled: 3",
                     "encryption_mode: maybe", "encryption_suite: invalid", "encryption: [aes-256]"] {
            let secrets = TestKeychain()
            let (config, path) = try storeSettings(secrets)
            let text = "database:\n  \(yaml)\n"
            try text.write(to: path, atomically: true, encoding: .utf8)
            config.loadConfig()
            XCTAssertFalse(config.saveConfig(), yaml)
            XCTAssertFalse(config.configurationError.isEmpty, yaml)
            XCTAssertEqual(try String(contentsOf: path), text)
            let plist = path.deletingLastPathComponent().appendingPathComponent("server.plist")
            XCTAssertThrowsError(try writeLaunchAgentPlist(config: config, to: plist.path))
            XCTAssertFalse(FileManager.default.fileExists(atPath: plist.path))
            XCTAssertEqual(secrets.reads, 0)
        }
    }

    func testExplicitCipherRequiresKeyAndRejectsMixedRuntimeFlags() throws {
        for choice in ["aes-256", "xchacha20-poly1305"] {
            let secrets = TestKeychain()
            let (config, path) = try storeSettings(secrets)
            let plist = path.deletingLastPathComponent().appendingPathComponent("server.plist")
            config.loadRuntimeSettings(["EnvironmentVariables": ["NORNICDB_ENCRYPTION": choice]])
            XCTAssertTrue(config.encryptionEnabled)
            XCTAssertFalse(config.saveConfig())
            XCTAssertThrowsError(try writeLaunchAgentPlist(config: config, to: plist.path))
            config.encryptionPassword = "a-valid-test-password"
            XCTAssertTrue(config.saveConfig(), config.configurationError)
            XCTAssertEqual(launchAgentEnvironmentVariables(config: config, homeDir: "/fixture")["NORNICDB_ENCRYPTION"], choice)

            let original = try Data(contentsOf: path)
            for env in [["NORNICDB_ENCRYPTION": "invalid"],
                        ["NORNICDB_ENCRYPTION": choice, "NORNICDB_ENCRYPTION_MODE": "auto"],
                        ["NORNICDB_ENCRYPTION_ENABLED": "false", "NORNICDB_ENCRYPTION_SUITE": choice]] {
                config.loadRuntimeSettings(["EnvironmentVariables": env])
                XCTAssertFalse(config.saveConfig())
                XCTAssertEqual(try Data(contentsOf: path), original)
                XCTAssertThrowsError(try writeLaunchAgentPlist(config: config, to: plist.path))
            }
        }
    }

    func testCursorLimitLoadsIntoFeatureControlAndEditsReachStartup() {
        let config = ConfigManager()
        XCTAssertEqual(config.searchCursorMax, 0)
        config.loadRuntimeSettings(["EnvironmentVariables": ["NORNICDB_SEARCH_CURSOR_MAX": "128"]])
        XCTAssertEqual(config.searchCursorMax, 128)
        XCTAssertNil(config.runtimeEnvironment["NORNICDB_SEARCH_CURSOR_MAX"])
        config.searchCursorMax = 256
        XCTAssertEqual(launchAgentEnvironmentVariables(config: config, homeDir: "/fixture")["NORNICDB_SEARCH_CURSOR_MAX"], "256")
        config.searchCursorMax = 0
        XCTAssertEqual(launchAgentEnvironmentVariables(config: config, homeDir: "/fixture")["NORNICDB_SEARCH_CURSOR_MAX"], "0")
        config.searchCursorMax = -1
        XCTAssertFalse(config.saveConfig())
        XCTAssertTrue(config.configurationError.contains("search cursors"))
    }

    func testSavedAIFeaturesLoadAndEditsReachServerEnvironment() {
        let config = ConfigManager()
        config.loadRuntimeSettings(["EnvironmentVariables": [
            "NORNICDB_KMEANS_CLUSTERING_ENABLED": "true",
            "NORNICDB_MEMORY_DECAY_ENABLED": "false",
            "NORNICDB_AUTO_TLP_ENABLED": "true"]])
        XCTAssertTrue(config.kmeansEnabled)
        XCTAssertFalse(config.memoryDecayEnabled)
        XCTAssertTrue(config.autoTLPEnabled)
        XCTAssertTrue(config.runtimeEnvironment.isEmpty)
        config.kmeansEnabled = false
        config.memoryDecayEnabled = true
        config.autoTLPEnabled = false
        let environment = launchAgentEnvironmentVariables(config: config, homeDir: "/fixture")
        XCTAssertEqual(environment["NORNICDB_KMEANS_CLUSTERING_ENABLED"], "false")
        XCTAssertEqual(environment["NORNICDB_MEMORY_DECAY_ENABLED"], "true")
        XCTAssertEqual(environment["NORNICDB_AUTO_TLP_ENABLED"], "false")
    }

    func testExistingLaunchSettingsLoadIntoTheirEditableOwners() {
        let config = ConfigManager()
        config.loadProviderSettings(["embedding": ["provider": "local", "model": "bge-m3.gguf"]])
        config.loadRuntimeSettings([
            "ProgramArguments": ["/usr/local/bin/nornicdb", "serve", "--config", "/path with spaces/config.yaml", "$(touch /never-execute)"],
            "RunAtLoad": false,
            "EnvironmentVariables": ["NORNICDB_EMBEDDING_PROVIDER": "openai", "NORNICDB_EMBEDDING_MODEL": "text-embedding-3-small",
                "NORNICDB_EMBEDDING_DIMENSIONS": "1536", "NORNICDB_EMBED_WORKER_NUM_WORKERS": "10",
                "NORNICDB_EMBED_CHUNK_OVERLAP": "40", "NORNICDB_EMBEDDING_API_KEY": "fixture-key", "CUSTOM_SETTING": "value with spaces",
                "NORNICDB_UPGRADE_STORAGE": "true"]])
        XCTAssertEqual(config.embeddingProvider, "openai")
        XCTAssertEqual(config.embeddingModel, "text-embedding-3-small")
        XCTAssertEqual(config.embeddingAPIKey, "fixture-key")
        XCTAssertEqual(config.embeddingDimensions, 1536)
        XCTAssertEqual(config.embeddingWorkers, 10)
        XCTAssertEqual(config.embeddingChunkOverlap, 40)
        XCTAssertEqual(config.runtimeEnvironment, ["CUSTOM_SETTING": "value with spaces"])
        XCTAssertEqual(config.runtimeArguments, ["serve", "--config", "/path with spaces/config.yaml", "$(touch /never-execute)"])
        XCTAssertFalse(config.autoStartEnabled)
        config.embeddingModel = "new-model"
        config.embeddingChunkOverlap = 60
        let plist = launchAgentPropertyList(config: config, homeDir: "/fixture")
        let env = plist["EnvironmentVariables"] as? [String: String]
        XCTAssertEqual(env?["NORNICDB_EMBEDDING_MODEL"], "new-model")
        XCTAssertEqual(env?["NORNICDB_EMBED_CHUNK_OVERLAP"], "60")
        XCTAssertEqual(env?["NORNICDB_EMBED_WORKER_NUM_WORKERS"], "10")
        XCTAssertEqual(env?["CUSTOM_SETTING"], "value with spaces")
        XCTAssertNil(env?["NORNICDB_UPGRADE_STORAGE"])
        XCTAssertEqual(plist["ProgramArguments"] as? [String], ["/usr/local/bin/nornicdb"] + config.runtimeArguments)
        XCTAssertEqual(plist["RunAtLoad"] as? Bool, false)
        XCTAssertEqual(plist["KeepAlive"] as? Bool, false)
    }

    func testExternalServicesAndExplicitAdvancedOverridesReachStartup() {
        let config = ConfigManager()
        config.loadProviderSettings([
            "embedding": ["enabled": true, "provider": "voyage", "model": "voyage-code-3", "dimensions": 1024],
            "search_rerank": ["enabled": true, "provider": "http", "model": "remote-rerank", "api_url": "https://example.test/rerank", "api_key": "rerank-fixture"],
            "heimdall": ["enabled": false, "provider": "litellm", "model": "remote-chat", "api_url": "https://example.test/chat", "api_key": "chat-fixture"]])
        config.runtimeEnvironment = ["NORNICDB_EMBEDDING_MODEL": "explicit-override"]
        var env = launchAgentEnvironmentVariables(config: config, homeDir: "/fixture")
        XCTAssertEqual(env["NORNICDB_EMBEDDING_PROVIDER"], "voyage")
        XCTAssertEqual(env["NORNICDB_EMBEDDING_MODEL"], "explicit-override")
        XCTAssertEqual(env["NORNICDB_SEARCH_RERANK_PROVIDER"], "http")
        XCTAssertEqual(env["NORNICDB_SEARCH_RERANK_API_URL"], "https://example.test/rerank")
        XCTAssertEqual(env["NORNICDB_SEARCH_RERANK_API_KEY"], "rerank-fixture")
        XCTAssertEqual(env["NORNICDB_HEIMDALL_ENABLED"], "false")
        XCTAssertEqual(env["NORNICDB_HEIMDALL_PROVIDER"], "litellm")
        XCTAssertEqual(env["NORNICDB_HEIMDALL_MODEL"], "remote-chat")
        XCTAssertEqual(env["NORNICDB_HEIMDALL_API_KEY"], "chat-fixture")
        XCTAssertNil(env["NORNICDB_SEARCH_MIN_SIMILARITY"])
        config.upgradeStorageOnNextStart = true
        env = launchAgentEnvironmentVariables(config: config, homeDir: "/fixture")
        XCTAssertEqual(env["NORNICDB_UPGRADE_STORAGE"], "true")
    }

    func testMalformedConfigurationCannotBeOverwritten() throws {
        let directory = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString)
        try FileManager.default.createDirectory(at: directory, withIntermediateDirectories: true)
        defer { try? FileManager.default.removeItem(at: directory) }
        let path = directory.appendingPathComponent("config.yaml")
        for text in ["embedding: [broken", "- not-a-config-mapping"] {
            try text.write(to: path, atomically: true, encoding: .utf8)
            let config = ConfigManager(configPath: path.path)
            XCTAssertFalse(config.saveConfig())
            XCTAssertFalse(config.configurationError.isEmpty)
            XCTAssertEqual(try String(contentsOf: path), text)
        }
    }

    func testInvalidWorkersAndDimensionsAreRejectedBeforeWriting() {
        let config = ConfigManager(configPath: "/does/not/exist/config.yaml")
        config.embeddingWorkers = -1
        XCTAssertFalse(config.saveConfig())
        config.embeddingWorkers = 0
        config.embeddingDimensions = 0
        XCTAssertFalse(config.saveConfig())
    }
    func testReloadReadsNewPlistAndStopsAfterFailures() {
        var calls: [[String]] = []
        XCTAssertTrue(reloadServerLaunchAgent(path: "/fixture.plist") { arguments in
            calls.append(arguments)
            return arguments[0] == "unload" ? 1 : 0
        })
        XCTAssertEqual(calls, [["unload", "/fixture.plist"], ["load", "/fixture.plist"], ["start", "com.nornicdb.server"]])
        calls = []
        XCTAssertFalse(reloadServerLaunchAgent(path: "/fixture.plist") { arguments in
            calls.append(arguments)
            return nil
        })
        XCTAssertEqual(calls, [["unload", "/fixture.plist"], ["load", "/fixture.plist"]])
        XCTAssertFalse(reloadServerLaunchAgent(path: "/fixture.plist") { $0[0] == "start" ? 1 : 0 })
    }

    func testWrittenLaunchAgentPreservesArgumentsAndProtectsCredentials() throws {
        let directory = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString)
        try FileManager.default.createDirectory(at: directory, withIntermediateDirectories: true)
        defer { try? FileManager.default.removeItem(at: directory) }
        let path = directory.appendingPathComponent("server.plist")
        let config = ConfigManager()
        config.embeddingProvider = "openai"
        config.embeddingAPIKey = "fixture-key"
        config.runtimeEnvironment = ["CUSTOM": "a value with spaces"]
        config.runtimeArguments = ["serve", "--config", "/config path/file.yaml"]
        try writeLaunchAgentPlist(config: config, to: path.path)
        let saved = try XCTUnwrap(PropertyListSerialization.propertyList(from: Data(contentsOf: path), format: nil) as? [String: Any])
        let restored = ConfigManager()
        restored.loadRuntimeSettings(saved)
        XCTAssertEqual(restored.embeddingProvider, "openai")
        XCTAssertEqual(restored.embeddingAPIKey, "fixture-key")
        XCTAssertEqual(restored.runtimeArguments, config.runtimeArguments)
        XCTAssertEqual(restored.runtimeEnvironment["CUSTOM"], "a value with spaces")
        let attributes = try FileManager.default.attributesOfItem(atPath: path.path)
        XCTAssertEqual((attributes[.posixPermissions] as? NSNumber)?.intValue, 0o600)
    }

    func testArgumentsBeforeServeRetainTheirOrderOnRewrite() {
        let arguments = ["/usr/local/bin/nornicdb", "--config", "/configuration path/custom.yaml", "serve", "--no-auth"]
        let config = ConfigManager()
        config.loadRuntimeSettings(["ProgramArguments": arguments])
        XCTAssertEqual(launchAgentPropertyList(config: config, homeDir: "/fixture")["ProgramArguments"] as? [String], arguments)
    }

}
