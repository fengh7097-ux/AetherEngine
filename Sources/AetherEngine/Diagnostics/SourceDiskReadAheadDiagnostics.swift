import Foundation

/// Bounded, secret-free evidence for one host-owned playback attempt.
public final class SourceDiskReadAheadDiagnostics: @unchecked Sendable {
    private static let historyLimit = 64
    private let lock = NSLock()
    private let start = DispatchTime.now()
    private var history: [String] = []
    private var latestState: String?
    private var latestReason: String?
    private var latestTransport: String?

    public init() {}

    /// Snapshot for a user-initiated export. Entries contain no URL path, query, headers or body.
    public func report() -> String {
        lock.withLock {
            let exportTime = "range_export t_ms=\(Self.elapsedMilliseconds(since: start))"
            return ([exportTime, latestState ?? "range_scheduler state=opening"]
                + [latestTransport].compactMap { $0 } + history).joined(separator: "\n")
        }
    }

    func recordTransportDecision(_ evidence: String) {
        lock.withLock {
            latestTransport = "t_ms=\(Self.elapsedMilliseconds(since: start)) range_transport_decision \(evidence)"
        }
    }

    func record(_ line: String) {
        lock.withLock { appendLocked(line) }
    }

    func recordState(_ reason: String, detail: String = "") {
        lock.withLock {
            let evidence = detail.isEmpty ? "state=\(reason)" : "state=\(reason) \(detail)"
            let line = "t_ms=\(Self.elapsedMilliseconds(since: start)) range_scheduler \(evidence)"
            latestState = line
            if reason != latestReason { appendLocked("range_scheduler \(evidence)") }
            latestReason = reason
        }
    }

    private func appendLocked(_ line: String) {
        if history.count == Self.historyLimit { history.removeFirst() }
        history.append("t_ms=\(Self.elapsedMilliseconds(since: start)) \(line)")
    }

    static func elapsedMilliseconds(since beginning: DispatchTime, to end: DispatchTime = .now()) -> Int64 {
        let first = beginning.uptimeNanoseconds
        return Int64((max(first, end.uptimeNanoseconds) - first) / 1_000_000)
    }

    static func host(_ url: URL?) -> String {
        guard let host = url?.host, !host.isEmpty, host.utf8.count <= 253,
              host.utf8.allSatisfy({ asciiAlphanumeric($0) || ".-:[]".utf8.contains($0) })
        else { return "unknown" }
        return host
    }

    static func networkProtocol(_ value: String?) -> String {
        guard let value, !value.isEmpty, value.utf8.count <= 32,
              value.utf8.allSatisfy({ asciiAlphanumeric($0) || "/.-+".utf8.contains($0) })
        else { return "unknown" }
        return value
    }

    private static func asciiAlphanumeric(_ byte: UInt8) -> Bool {
        (48...57).contains(byte) || (65...90).contains(byte) || (97...122).contains(byte)
    }
}
