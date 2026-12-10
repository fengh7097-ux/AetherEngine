/// Compares per-range service times under the same four-slot workload.
/// Only the disk scheduler feeds it samples taken with a full set of transfers.
struct SourceDiskRangeTransportPolicy: Sendable {
    enum Route: String, Sendable { case urlSession, http1 }
    enum Reason: String, Sendable { case slowHTTP2, faster, noGain, insufficientSamples, transferFailed }

    struct Decision: Equatable, Sendable {
        let reason: Reason
        let nativeBytesPerSecond: Int64?
        let http1BytesPerSecond: Int64?
    }

    private(set) var route: Route = .urlSession
    private(set) var decision: Decision?
    private var settled: Bool
    private var nativeBytesPerSecond: Int64?
    private var bytes: Int64 = 0
    private var milliseconds: Int64 = 0
    private var count = 0
    private var trialStartMilliseconds: UInt64?
    private var trialRequests = 0

    init(adaptive: Bool) { settled = !adaptive }

    var measuresTransfers: Bool { !settled }

    mutating func beginHTTP1(at now: UInt64) -> Bool {
        expireTrial(at: now)
        guard route == .http1 else { return false }
        guard !settled else { return true }
        guard trialRequests < 16 else {
            restoreURLSession(reason: .insufficientSamples)
            return false
        }
        if trialStartMilliseconds == nil { trialStartMilliseconds = now }
        trialRequests += 1
        return true
    }

    mutating func expireTrial(at now: UInt64) {
        guard !settled, let started = trialStartMilliseconds, now >= started,
              now - started >= 40_000 else { return }
        restoreURLSession(reason: .insufficientSamples)
    }

    mutating func completed(route: Route, bytes: Int64, milliseconds: Int64, canTryHTTP1: Bool) {
        guard !settled, route == self.route, milliseconds > 0 else { return }
        self.bytes += bytes
        self.milliseconds += milliseconds
        count += 1
        guard count == 8 else { return }
        let rate = 4_000 * self.bytes / self.milliseconds
        resetSamples()
        switch route {
        case .urlSession:
            guard rate < 8_500_000, canTryHTTP1 else { return }
            nativeBytesPerSecond = rate
            decision = Decision(reason: .slowHTTP2, nativeBytesPerSecond: rate, http1BytesPerSecond: nil)
            self.route = .http1
        case .http1:
            let baseline = nativeBytesPerSecond ?? rate
            let improved = rate >= baseline + max(750_000, baseline * 15 / 100)
            decision = Decision(reason: improved ? .faster : .noGain,
                                nativeBytesPerSecond: baseline, http1BytesPerSecond: rate)
            if !improved { self.route = .urlSession }
            settled = true
        }
    }

    mutating func resetSamples() {
        count = 0
        bytes = 0
        milliseconds = 0
    }

    mutating func failHTTP1() {
        guard route == .http1 else { return }
        restoreURLSession(reason: .transferFailed)
    }

    private mutating func restoreURLSession(reason: Reason) {
        route = .urlSession
        settled = true
        decision = Decision(reason: reason, nativeBytesPerSecond: nativeBytesPerSecond, http1BytesPerSecond: nil)
        resetSamples()
    }
}
