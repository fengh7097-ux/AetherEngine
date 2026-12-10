import CryptoKit
import Darwin
import Foundation

/// The original HTTP representation's temporary on-disk window, measured from the byte reader.
public struct SourceDiskReadAheadStatus: Sendable, Equatable {
    public let residentBytes: Int64
    public let effectiveBudgetBytes: Int64
    public let aheadBytes: Int64
    /// HTTP range transfers waiting for their completion callback.
    public let activeRequests: Int
    /// Current origin concurrency ceiling and requests which delivered payload in the past second.
    public let requestLimit: Int?
    public let receivingRequests: Int?
    /// Sorted, merged intervals whose original file bytes are on disk.
    public let cachedByteRanges: [Range<Int64>]
    /// The committed interval containing the current source read position.
    public let contiguousByteRange: Range<Int64>?
    /// Payload received over the network, including transfer overlap and retransmissions.
    public let receivedBytes: Int64
    /// Original bytes already written by active transfers and awaiting verification/publication.
    public let stagedBytes: Int64
    public let isRecovering: Bool

    public init(residentBytes: Int64, effectiveBudgetBytes: Int64, aheadBytes: Int64,
                activeRequests: Int = 0, cachedByteRanges: [Range<Int64>] = [],
                contiguousByteRange: Range<Int64>? = nil, receivedBytes: Int64 = 0,
                isRecovering: Bool = false, requestLimit: Int? = nil, receivingRequests: Int? = nil,
                stagedBytes: Int64 = 0) {
        self.residentBytes = residentBytes
        self.effectiveBudgetBytes = effectiveBudgetBytes
        self.aheadBytes = aheadBytes
        self.activeRequests = activeRequests
        self.requestLimit = requestLimit
        self.receivingRequests = receivingRequests
        self.cachedByteRanges = cachedByteRanges
        self.contiguousByteRange = contiguousByteRange
        self.receivedBytes = receivedBytes
        self.stagedBytes = stagedBytes
        self.isRecovering = isRecovering
    }
}

/// Bounded parallel Range transfers for one seekable HTTP representation. The coordinator keeps
/// filling the forward disk window even when the reader is idle.
final class SourceDiskReadAhead: @unchecked Sendable {
    struct Representation: Equatable, Sendable {
        let url: URL
        let etag: String
        let size: Int64

        init?(response: HTTPURLResponse, start: Int64, end: Int64?) {
            guard response.statusCode == 206, let url = response.url,
                  let etag = Self.strongETag(in: response),
                  let header = response.value(forHTTPHeaderField: "Content-Range"),
                  let range = ContentRange(header), let total = range.total,
                  start == range.start, end.map({ min($0, total - 1) == range.end }) ?? true,
                  (response.value(forHTTPHeaderField: "Content-Encoding")?
                    .trimmingCharacters(in: .whitespacesAndNewlines).lowercased() ?? "identity") == "identity"
            else { return nil }
            self.url = url
            self.etag = etag
            size = total
        }

        static func strongETag(in response: HTTPURLResponse) -> String? {
            guard let etag = response.value(forHTTPHeaderField: "ETag"),
                  etag.utf8.count >= 2, etag.first == "\"", etag.last == "\"",
                  etag.utf8.dropFirst().dropLast().allSatisfy({ $0 == 0x21 || (0x23...0x7e).contains($0) || $0 >= 0x80 })
            else { return nil }
            return etag
        }

        static func == (lhs: Self, rhs: Self) -> Bool {
            lhs.size == rhs.size && lhs.etag.utf8.elementsEqual(rhs.etag.utf8)
                && lhs.url.absoluteString.utf8.elementsEqual(rhs.url.absoluteString.utf8)
        }

        func applyConditions(to request: inout URLRequest) {
            // Strong validators apply to the selected resource's URI. Let a stable resolver
            // redirect again, without asking the resolver itself to honor the CDN's ETag.
            request.setValue(request.url == url ? etag : nil, forHTTPHeaderField: "If-Match")
            request.setValue("identity", forHTTPHeaderField: "Accept-Encoding")
        }
    }

    enum ReadResult {
        case bytes(Int32)
        case interrupted
        case gapUnavailable
        case fallback
        case representationChanged
    }

    private struct Chunk: Sendable {
        let range: Range<Int64>
        let url: URL
        let leadingOverlap: [UInt8]
        let trailingBytes: [UInt8]

        func joins(_ next: Chunk) -> Bool {
            let count = min(trailingBytes.count, next.leadingOverlap.count)
            return trailingBytes.suffix(count).elementsEqual(next.leadingOverlap.suffix(count))
        }
    }

    private struct TransferFailure: Sendable {
        let status: Int?
        let networkCode: Int?
        let retryAfter: TimeInterval?
        let resolveAgain: Bool
        let sourceRefusedCredentials: Bool
        let isTransient: Bool
        let identityUnverified: Bool
    }

    private struct TransferEnd: Sendable {
        let chunk: Chunk?
        let failure: TransferFailure?
        let directHTTP2: Bool
    }

    private enum FetchResult: Sendable {
        case finished(TransferEnd)
        case representationChanged
        case diskFailed
    }

    private struct Retry {
        var range: Range<Int64>
        var failures: Int
        var notBefore: Date?
        var resolveAgain: Bool
        var identityUnverified: Bool
        var demandRetryUsed: Bool = false
    }

    private struct Download {
        let range: Range<Int64>
        let overlap: Int
        let resolveAgain: Bool
        var transfer: Transfer?
        var measuredWithFullSlots = false
        var superseded = false
        var lastPayload: DispatchTime?
        var stagedBytes: Int64 = 0
    }

    private enum Transfer {
        case urlSession(URLSessionDataTask)
        case http1(lane: Int, task: Task<Void, Never>)

        var route: SourceDiskRangeTransportPolicy.Route {
            switch self {
            case .urlSession: .urlSession
            case .http1: .http1
            }
        }

        var http1Lane: Int? {
            if case .http1(let lane, _) = self { return lane }
            return nil
        }

        func cancel() {
            switch self {
            case .urlSession(let task): task.cancel()
            case .http1(_, let task): task.cancel()
            }
        }

        func prioritize() {
            if case .urlSession(let task) = self, task.priority < URLSessionTask.highPriority {
                task.priority = URLSessionTask.highPriority
            }
        }
    }

    private enum Work {
        case fetch(UUID, Download)
        case evict(Chunk)
    }

    private enum WaitReason: String {
        case networkSlots, originSlots, originPacing, invalidOrigin
        case gapBackoff, gapAwaitingDemand, storage, windowCovered, fileEnd, retainedBootstrap
    }

    private struct OriginWait {
        let reason: WaitReason
        let until: Date
    }

    /// All owners refer to the same immutable files and the same volume reservation. The last
    /// owner removes the directory, including on expiry, failed validation, or a normal close.
    private final class DiskLease: Sendable {
        let directory: URL
        let fd: Int32
        let claim: RetentionClaims.Claim

        init?(parent: URL, requestedBytes: Int) {
            guard let free = SourceDiskReadAhead.availableBytes(on: parent) else { return nil }
            let claim = RetentionClaims.shared.claim(volumeAvailableBytes: max(0, free - SourceDiskReadAhead.freeReserve)) { remaining in
                max(0, min(requestedBytes, SourceDiskReadAhead.maxBudget, Int(remaining ?? 0)))
            }
            guard claim.bytes > 0 else { return nil }
            directory = parent.appendingPathComponent(SourceDiskReadAhead.directoryPrefix + UUID().uuidString, isDirectory: true)
            guard mkdir(directory.path, 0o700) == 0 else { return nil }
            guard let fd = try? SessionDirectoryLiveness.acquireExclusive(sessionDir: directory) else {
                try? FileManager.default.removeItem(at: directory)
                return nil
            }
            self.fd = fd
            self.claim = claim
        }

        deinit {
            do { try FileManager.default.removeItem(at: directory) }
            catch { EngineLog.emit("[SourceDiskReadAhead] temporary directory cleanup failed", category: .demux) }
            Darwin.close(fd)
            claim.release()
        }
    }

    /// Hash URI strings so credentials embedded in a signed URL do not enter the parked slot.
    private struct RetentionKey: Equatable {
        let accountFile: String
        let sourceURI: SHA256.Digest
        let finalURI: SHA256.Digest
        let etag: Data
        let size: Int64

        init?(_ id: String?, sourceURL: URL, representation: Representation) {
            guard let id, !id.isEmpty else { return nil }
            accountFile = id
            sourceURI = SHA256.hash(data: Data(sourceURL.absoluteString.utf8))
            finalURI = SHA256.hash(data: Data(representation.url.absoluteString.utf8))
            etag = Data(representation.etag.utf8)
            size = representation.size
        }
    }

    private struct ParkedWindow {
        let key: RetentionKey
        let lease: DiskLease
        let chunks: [Chunk]
        let workerDone: DispatchGroup
        let cursor: Int64
        let token = UUID()
        let expires = DispatchTime.now() + .seconds(120)
    }

    private final class RetentionSlot: @unchecked Sendable {
        static let shared = RetentionSlot()
        private let lock = NSLock()
        private var window: ParkedWindow?

        func put(_ entry: ParkedWindow) {
            lock.withLock { window = entry }
            let token = entry.token
            DispatchQueue.global(qos: .utility).asyncAfter(deadline: entry.expires) { [self] in
                lock.withLock { if window?.token == token { window = nil } }
            }
        }

        func take(_ key: RetentionKey, budget: Int) -> ParkedWindow? {
            lock.withLock {
                defer { window = nil }
                guard let window, window.key == key, window.expires > .now(),
                      window.lease.claim.bytes <= budget else { return nil }
                return window
            }
        }
    }

    private static let directoryPrefix = "aether-source-bytes-"
    private static let maxBudget = 5_000_000_000
    private static let freeReserve: Int64 = 128 << 20
    private static let rangeBytes: Int64 = 8 << 20
    private static let grownRangeBytes: Int64 = 16 << 20
    private static let urgentRangeBytes: Int64 = 1 << 20
    private static let overlapBytes = 256
    private static let maxConcurrentRequests = 4
    private static let resourceTimeout = 25
    private static let maximumGapWait = 120
    private static let retryDelays: [TimeInterval] = [0.25, 0.75, 2]

    let representation: Representation
    private let sourceURL: URL
    private let directory: URL
    private var diskLease: DiskLease?
    private let retentionKey: RetentionKey?
    private let workerDone = DispatchGroup()
    private let transfersDone = DispatchGroup()
    private var resumeProtectionDeadline: DispatchTime?
    private let resumeAnchor: Int64?
    let resumedFromDisk: Bool
    private let headers: [String: String]
    private let requestHeaders: RequestHeaderStore?
    private let diagnosticContext: SourceNetworkDiagnostics.Context?
    private var diagnostics: SourceDiskReadAheadDiagnostics? { diagnosticContext?.diskReadAheadDiagnostics }
    private let onReceive: @Sendable (Int) -> Void
    private let http1Lanes: [PersistentHTTP1Transport]
    private let condition = NSCondition()
    private let initialBudget: Int64
    private var effectiveBudget: Int64
    private var chunks: [Chunk] = []
    private var resident: Int64 = 0
    private var receivedBytes: Int64 = 0
    private var cursor: Int64 = 0
    private var cursorRevision: UInt64 = 0
    private var schedulerLimit = SourceDiskReadAhead.maxConcurrentRequests
    private var urgentRangePending = true
    private var hasFastBulkRange = false
    private var started = false
    private var closed = false
    private var failure: ReadResult?
    private var reading: [URL: Int] = [:]
    /// Each unfinished download owns its full logical range until it is committed or discarded.
    private var downloads: [UUID: Download] = [:]
    private var reserved: Int64 = 0
    private var originWait: OriginWait?
    private var retries: [Int64: Retry] = [:]
    private var transportPolicy: SourceDiskRangeTransportPolicy

    init?(representation: Representation, requestedBytes: Int, sourceURL: URL? = nil,
          retentionID: String? = nil, headers: [String: String], requestHeaders: RequestHeaderStore? = nil,
          transportPolicy: SourceDiskRangeTransportPolicy = .init(adaptive: false),
          diagnosticContext: SourceNetworkDiagnostics.Context?,
          onReceive: @escaping @Sendable (Int) -> Void) {
        let sourceURL = sourceURL ?? representation.url
        self.transportPolicy = transportPolicy
        let mayUseHTTP1 = transportPolicy.measuresTransfers || transportPolicy.route == .http1
        http1Lanes = mayUseHTTP1 ? (0..<Self.maxConcurrentRequests).map {
            PersistentHTTP1Transport(label: "disk-range-\($0 + 1)", readTimeout: 15, pinnedRange: true)
        } : []
        let key = RetentionKey(retentionID, sourceURL: sourceURL, representation: representation)
        retentionKey = key
        let parked = key.flatMap { RetentionSlot.shared.take($0, budget: requestedBytes) }
        let lease: DiskLease
        // close() does not wait on the UI thread. A consumer waits for the previous worker's
        // last uncommitted write/unlink and any pread to finish before using the same lease.
        if let parked, parked.workerDone.wait(timeout: .now() + .seconds(2)) == .success {
            lease = parked.lease
            chunks = parked.chunks
            resident = parked.chunks.reduce(0) { $0 + Int64($1.range.count) }
            resumeAnchor = parked.cursor
            resumedFromDisk = true
            resumeProtectionDeadline = .now() + .seconds(30)
        } else {
            guard let fresh = DiskLease(parent: FileManager.default.temporaryDirectory,
                                        requestedBytes: requestedBytes) else { return nil }
            lease = fresh
            resumeAnchor = nil
            resumedFromDisk = false
        }
        diskLease = lease
        self.directory = lease.directory
        self.representation = representation
        self.sourceURL = sourceURL
        self.headers = headers
        self.requestHeaders = requestHeaders
        self.diagnosticContext = diagnosticContext
        self.onReceive = onReceive
        initialBudget = Int64(lease.claim.bytes)
        effectiveBudget = initialBudget
        lease.claim.track { [weak self] in
            guard let self else { return 0 }
            condition.lock()
            defer { condition.unlock() }
            return Int(resident)
        }
    }

    private static func availableBytes(on url: URL) -> Int64? {
        (try? url.resourceValues(forKeys: [.volumeAvailableCapacityKey]))?.volumeAvailableCapacity.map(Int64.init)
    }

    func start(offset: Int64, seed: Data) {
        let offset = min(representation.size, max(0, offset))
        condition.lock()
        guard !started else {
            condition.unlock()
            return
        }
        started = true
        workerDone.enter()
        if cursorRevision == 0 { cursor = offset }
        receivedBytes = Int64(seed.count)
        diagnostics?.record("range_cache_open host=\(SourceDiskReadAheadDiagnostics.host(representation.url))"
            + " size_bytes=\(representation.size) retained=\(resumedFromDisk)")
        condition.unlock()
        let worker = Thread { [self] in
            defer { workerDone.leave() }
            autoreleasepool {
                _ = SessionDirectoryLiveness.sweepStale(
                    base: directory.deletingLastPathComponent(), currentSession: directory.lastPathComponent,
                    maxEntries: 64, maxRemovals: 8,
                    isCandidate: { name in
                        name.hasPrefix(Self.directoryPrefix)
                            && UUID(uuidString: String(name.dropFirst(Self.directoryPrefix.count))) != nil
                    }, logPrefix: "[SourceDiskReadAhead]")
                let count = Int64(seed.count)
                if !resumedFromDisk, count > 0, count <= initialBudget, count <= representation.size - offset, !isClosed {
                    storeSeed(seed, offset: offset)
                }
            }
            run()
        }
        worker.name = "AetherEngine.SourceDiskReadAhead"
        worker.qualityOfService = .userInitiated
        worker.start()
    }

    var status: SourceDiskReadAheadStatus? {
        let requestLimit = min(Self.maxConcurrentRequests,
                               OriginRequestBudget.shared.limit(for: representation.url) ?? Self.maxConcurrentRequests)
        condition.lock()
        defer { condition.unlock() }
        guard !closed, failure == nil else { return nil }
        var ranges: [Range<Int64>] = []
        for chunk in chunks {
            if let last = ranges.last, last.upperBound == chunk.range.lowerBound {
                ranges[ranges.count - 1] = last.lowerBound..<chunk.range.upperBound
            } else {
                ranges.append(chunk.range)
            }
        }
        let active = downloads.values.filter { $0.transfer != nil }
        let now = DispatchTime.now()
        let receiving = active.filter { $0.lastPayload.map { $0 + .seconds(1) > now } ?? false }
        return SourceDiskReadAheadStatus(
            residentBytes: resident, effectiveBudgetBytes: effectiveBudget,
            aheadBytes: frontierLocked() - cursor,
            activeRequests: active.count,
            cachedByteRanges: ranges, contiguousByteRange: ranges.first { $0.contains(cursor) },
            receivedBytes: receivedBytes,
            isRecovering: retries.values.contains {
                $0.range.upperBound > cursor && $0.range.lowerBound < windowEndLocked()
            }, requestLimit: requestLimit, receivingRequests: receiving.count,
            stagedBytes: active.reduce(0) { $0 + $1.stagedBytes })
    }

    enum ReadAdmission { case disk, bootstrap, resume }

    /// Container setup can read from the head or tail before seeking to the saved time. Keep
    /// its pinned network reads from evicting the previous disk window during that interval.
    func admitRead(at offset: Int64) -> ReadAdmission {
        condition.lock()
        defer { condition.unlock() }
        guard let deadline = resumeProtectionDeadline else { return .disk }
        if deadline > .now() {
            guard chunks.contains(where: { $0.range.contains(offset) }) else { return .bootstrap }
            // An old head/index may be resident too. Serve it without unprotecting the
            // rest until the caller reads near the former playback cursor.
            if let resumeAnchor, abs(offset - resumeAnchor) > Self.rangeBytes { return .disk }
        }
        resumeProtectionDeadline = nil
        _ = moveLocked(to: offset)
        condition.broadcast()
        return .resume
    }

    func move(to offset: Int64) {
        condition.lock()
        let obsolete = moveLocked(to: min(representation.size, max(0, offset)))
        condition.unlock()
        for task in obsolete { task.cancel() }
    }

    func read(into buffer: UnsafeMutablePointer<UInt8>, size: Int32, offset: Int64,
              interrupted: () -> Bool) -> ReadResult {
        guard offset >= 0, size > 0 else { return .interrupted }
        guard offset < representation.size else { return .bytes(0) }
        condition.lock()
        defer { condition.unlock() }
        guard !closed, !interrupted() else { return .interrupted }
        let obsolete = moveLocked(to: offset)
        let revision = cursorRevision
        if !obsolete.isEmpty {
            condition.unlock()
            for task in obsolete { task.cancel() }
            condition.lock()
        }
        let maximumWait = DispatchTime.now() + .seconds(Self.maximumGapWait)
        var admissionDeadline = DispatchTime.now() + .seconds(Self.resourceTimeout)
        while !closed, cursorRevision == revision, !interrupted() {
            if let failure { return failure }
            if let chunk = chunks.first(where: { $0.range.contains(offset) }) {
                reading[chunk.url, default: 0] += 1
                condition.unlock()
                let fd = Darwin.open(chunk.url.path, O_RDONLY | O_CLOEXEC)
                let wanted = Int(min(Int64(size), chunk.range.upperBound - offset))
                let count = fd >= 0 ? pread(fd, buffer, wanted, offset - chunk.range.lowerBound) : -1
                if fd >= 0 { Darwin.close(fd) }
                condition.lock()
                if let readers = reading[chunk.url], readers > 1 {
                    reading[chunk.url] = readers - 1
                } else {
                    reading.removeValue(forKey: chunk.url)
                }
                guard !closed, cursorRevision == revision, !interrupted() else {
                    condition.broadcast()
                    return .interrupted
                }
                if let failure {
                    condition.broadcast()
                    return failure
                }
                if count > 0 {
                    cursor = max(cursor, offset + Int64(count))
                    if cursor >= chunk.range.upperBound { condition.broadcast() }
                    return .bytes(Int32(count))
                }
                failure = .fallback
                condition.broadcast()
                return .fallback
            }
            if retryLocked(at: offset)?.identityUnverified == true { return .representationChanged }
            if !allowDemandRetryLocked(at: offset) { return .gapUnavailable }
            let now = DispatchTime.now()
            if let request = downloads.values.first(where: { !$0.superseded && $0.range.contains(offset) }),
               let transfer = request.transfer {
                // Each admitted request has its own resource deadline. A delayed
                // replacement must get a chance to finish before the reader gives up.
                admissionDeadline = now + .seconds(Self.resourceTimeout)
                transfer.prioritize()
            }
            if now >= min(admissionDeadline, maximumWait) {
                return .gapUnavailable
            }
            _ = condition.wait(until: Date(timeIntervalSinceNow: 0.05))
        }
        return .interrupted
    }

    func close(retainForReopen: Bool = false) {
        condition.lock()
        guard !closed else { condition.unlock(); return }
        let parked: ParkedWindow?
        if retainForReopen, let retentionKey, let diskLease, started, failure == nil,
           !chunks.isEmpty, !retries.values.contains(where: { $0.identityUnverified }) {
            let anchor = resumeProtectionDeadline == nil ? cursor : (resumeAnchor ?? cursor)
            parked = ParkedWindow(key: retentionKey, lease: diskLease, chunks: chunks,
                                  workerDone: workerDone, cursor: anchor)
        } else {
            parked = nil
        }
        closed = true
        recordTerminalStateLocked(retained: parked != nil)
        let tasks = downloads.values.compactMap(\.transfer)
        condition.broadcast()
        condition.unlock()
        for task in tasks { task.cancel() }
        if let parked {
            let used = parked.chunks.reduce(0) { $0 + $1.range.count }
            parked.lease.claim.track { used }
            RetentionSlot.shared.put(parked)
        }
    }

    /// The small immutable extent list is sorted under the condition, with non-overlapping ranges.
    private func frontierLocked() -> Int64 {
        var end = cursor
        for chunk in chunks where chunk.range.upperBound > end {
            if chunk.range.lowerBound > end { break }
            end = chunk.range.upperBound
        }
        return end
    }

    private func windowEndLocked() -> Int64 {
        cursor + min(effectiveBudget, representation.size - cursor)
    }

    private func moveLocked(to offset: Int64) -> [Transfer] {
        guard !closed, failure == nil, cursor != offset else { return [] }
        cursor = offset
        cursorRevision &+= 1
        let frontier = frontierLocked()
        let window = offset..<windowEndLocked()
        retries = retries.filter { $0.value.range.overlaps(window) }
        let hasFrontier = downloads.values.contains { !$0.superseded && $0.range.contains(frontier) }
        urgentRangePending = !hasFrontier && frontier - offset < Self.urgentRangeBytes
        var obsolete: [Transfer] = []
        // Leave useful in-window transfers alone while a failed frontier backs off. A real
        // seek to a new hole only needs one available slot and some room for its first range.
        let pending = downloads.filter { !$0.value.superseded }
        let outgoing = pending.filter { !$0.value.range.overlaps(window) }
        let needsSlot = pending.count >= schedulerLimit || resident + reserved >= effectiveBudget
        let preemptID: UUID?
        if outgoing.isEmpty, needsSlot, frontier == offset, !hasFrontier, retryLocked(at: frontier) == nil {
            preemptID = pending.filter { $0.value.range.lowerBound > frontier }
                .max { $0.value.range.lowerBound < $1.value.range.lowerBound }?.key
        } else {
            preemptID = nil
        }
        for (id, download) in pending {
            if !download.range.overlaps(window) || id == preemptID {
                downloads[id]?.superseded = true
                if let transfer = download.transfer { obsolete.append(transfer) }
            } else if download.range.contains(frontier) {
                download.transfer?.prioritize()
            }
        }
        if !obsolete.isEmpty { transportPolicy.resetSamples() }
        if originWait?.reason == .originSlots { originWait = nil }
        condition.broadcast()
        return obsolete
    }

    private var isClosed: Bool {
        condition.lock()
        defer { condition.unlock() }
        return closed
    }

    private func run() {
        let configuration = AVIOReader.makeSessionConfig(longLived: true)
        configuration.timeoutIntervalForResource = TimeInterval(Self.resourceTimeout)
        let session = URLSession(configuration: configuration, delegate: EngineTLS.sessionDelegate,
                                 delegateQueue: AVIOReader.makePlaybackDelegateQueue())
        defer {
            session.invalidateAndCancel()
            for lane in http1Lanes { lane.close() }
            // Reopen can reuse this directory. A superseded task must close and remove
            // its private file before the old worker signals that the lease is idle.
            transfersDone.wait()
            condition.lock()
            downloads.removeAll()
            reserved = 0
            while !reading.isEmpty { condition.wait() }
            // Drop outside the condition. Releasing a lease interacts with the volume
            // ledger, whose usage callback may itself need this condition.
            let finishedLease = diskLease
            diskLease = nil
            condition.unlock()
            withExtendedLifetime(finishedLease) {}
        }
        while let work = nextWork() {
            autoreleasepool {
                switch work {
                case .fetch(let id, let download):
                    fetch(id, download: download, using: session)
                case .evict(let chunk):
                    evict(chunk)
                }
            }
        }
    }

    /// The coordinator admits the closest missing range and publishes only verified extents.
    private func nextWork() -> Work? {
        while true {
            let available = Self.availableBytes(on: directory).map { max(0, $0 - Self.freeReserve) } ?? 0
            let originLimit = OriginRequestBudget.shared.limit(for: representation.url) ?? Self.maxConcurrentRequests
            condition.lock()
            guard !closed, failure == nil else {
                if !closed { recordTerminalStateLocked(retained: false) }
                condition.unlock()
                return nil
            }
            schedulerLimit = min(Self.maxConcurrentRequests, originLimit)
            if resumeProtectionDeadline != nil {
                recordWaitLocked(.retainedBootstrap)
                condition.wait()
                condition.unlock()
                continue
            }
            effectiveBudget = resident + min(initialBudget - resident, max(available, reserved))
            if cursor < representation.size, effectiveBudget == 0 {
                failure = .fallback
                recordTerminalStateLocked(retained: false)
                condition.broadcast()
                condition.unlock()
                return nil
            }
            let now = Date()
            if let originWait, originWait.until <= now { self.originWait = nil }
            var wakeAt = originWait?.until
            var reason = originWait?.reason ?? .networkSlots
            if wakeAt == nil, downloads.count < schedulerLimit,
               let work = planWorkLocked(now: now, wakeAt: &wakeAt, reason: &reason) {
                condition.unlock()
                return work
            }
            recordWaitLocked(reason, until: wakeAt)
            if let wakeAt {
                _ = condition.wait(until: wakeAt)
            } else {
                condition.wait()
            }
            condition.unlock()
        }
    }

    private func planWorkLocked(now: Date, wakeAt: inout Date?, reason: inout WaitReason) -> Work? {
        let end = windowEndLocked()
        reason = cursor >= representation.size ? .fileEnd : .windowCovered
        guard cursor < end else { return nil }
        let occupied = (chunks.map(\.range) + downloads.values.compactMap { $0.superseded ? nil : $0.range })
            .sorted { $0.lowerBound < $1.lowerBound }
        var start = cursor
        var limit = end
        for range in occupied where range.upperBound > start {
            if range.lowerBound > start {
                limit = min(end, range.lowerBound)
                break
            }
            start = range.upperBound
            if start >= end { return nil }
        }
        // A failed hole owns its retry schedule. Later, already active ranges can
        // finish, but new speculative holes do not take its place.
        let retry = retryLocked(at: start)
        if let retry {
            guard let deadline = retry.notBefore else {
                reason = .gapAwaitingDemand
                return nil
            }
            if deadline > now {
                reason = .gapBackoff
                wakeAt = deadline
                return nil
            }
            limit = min(limit, retry.range.upperBound)
        }
        if let nextRetry = retries.keys.lazy.filter({ $0 > start }).min() {
            limit = min(limit, nextRetry)
        }
        // A first read can become usable promptly while the other slots fetch full extents.
        let frontier = frontierLocked()
        let steadyRange = hasFastBulkRange && frontier - cursor >= 4 * Self.rangeBytes
            ? Self.grownRangeBytes : Self.rangeBytes
        let maximum = urgentRangePending && start == frontier ? Self.urgentRangeBytes : steadyRange
        let desired = min(maximum, limit - start)
        let count = min(desired, effectiveBudget - resident - reserved)
        if count < desired, let index = evictionIndexLocked(windowEnd: end, gapStart: start,
                                                           gapEnd: limit, hasRoom: count > 0) {
            return .evict(chunks.remove(at: index))
        }
        guard count > 0 else {
            reason = .storage
            return nil
        }

        // Repeat the predecessor's last bytes on the wire, even if it is still downloading.
        // Only the new logical interval is reserved and written.
        let previous = occupied.last { $0.upperBound == start }
        let overlap = min(Self.overlapBytes, previous?.count ?? 0)
        let download = Download(range: start..<(start + count), overlap: overlap,
                                resolveAgain: retry?.resolveAgain == true)
        let id = UUID()
        downloads[id] = download
        reserved += count
        return .fetch(id, download)
    }

    private func evictionIndexLocked(windowEnd: Int64, gapStart: Int64, gapEnd: Int64,
                                     hasRoom: Bool) -> Int? {
        if let index = chunks.firstIndex(where: { $0.range.upperBound <= cursor && reading[$0.url] == nil }) {
            return index
        }
        if let index = chunks.lastIndex(where: { $0.range.lowerBound >= windowEnd && reading[$0.url] == nil }) {
            return index
        }
        // A cold seek may land immediately before an already cached interval. Keep earlier
        // coverage and, if necessary, trade the farthest extent for the urgent hole.
        guard !hasRoom, gapStart == frontierLocked() else { return nil }
        return chunks.lastIndex { $0.range.lowerBound >= gapEnd && reading[$0.url] == nil }
    }

    private func evict(_ chunk: Chunk) {
        do {
            try FileManager.default.removeItem(at: chunk.url)
            condition.lock()
            resident -= Int64(chunk.range.count)
        } catch {
            condition.lock()
            if !closed, failure == nil { failure = .fallback }
        }
        condition.broadcast()
        condition.unlock()
    }

    private func fetch(_ id: UUID, download: Download, using session: URLSession) {
        let origin = download.resolveAgain ? sourceURL : representation.url
        let budget = OriginRequestBudget.shared
        // Admit the first hole first. A full or paced origin cannot park later holes ahead of
        // a new seek, and ownership stays with the ticket until the actual task completes.
        let ticket: OriginRequestBudget.Ticket
        switch budget.immediateAdmission(for: origin, label: "source disk read-ahead") {
        case .granted(let admitted):
            ticket = admitted
        case .concurrencyLimited:
            return deferAdmission(id, reason: .originSlots, wait: 0.1)
        case .paced(let wait):
            return deferAdmission(id, reason: .originPacing, wait: wait)
        case .invalidOrigin:
            return deferAdmission(id, reason: .invalidOrigin, wait: 30)
        }
        let lease = OriginRequestBudget.Lease(ticket, budget: budget)
        let range = download.range
        let wireRange = (range.lowerBound - Int64(download.overlap))..<range.upperBound
        var request = URLRequest(engineURL: origin)
        request.timeoutInterval = 15
        let credentials = requestHeaders?.snapshot()
        let transportHeaders = (credentials?.headers ?? headers)
            .filter { !["if-match", "range", "accept-encoding"].contains($0.key.lowercased()) }
        for (key, value) in RedirectHeaderPolicy.scoped(transportHeaders, grantedFor: sourceURL, sentTo: origin) {
            request.setValue(value, forHTTPHeaderField: key)
        }
        request.setValue("bytes=\(wireRange.lowerBound)-\(wireRange.upperBound - 1)", forHTTPHeaderField: "Range")
        representation.applyConditions(to: &request)
        condition.lock()
        guard !closed, failure == nil, downloads[id]?.superseded == false else {
            releaseReservationLocked(id)
            condition.unlock()
            lease.release()
            return
        }
        let startedAt = DispatchTime.now()
        let transfers = transfersDone
        let previousDecision = transportPolicy.decision
        let lane: Int?
        if !download.resolveAgain, transportPolicy.beginHTTP1(at: startedAt.uptimeNanoseconds / 1_000_000) {
            let occupied = Set(downloads.values.compactMap { $0.transfer?.http1Lane })
            lane = http1Lanes.indices.first { !occupied.contains($0) }
        } else {
            lane = nil
        }
        recordTransportDecision(since: previousDecision)
        let route: SourceDiskRangeTransportPolicy.Route = lane == nil ? .urlSession : .http1
        let alreadyOnRoute = downloads.values.filter {
            !$0.superseded && $0.transfer?.route == route && Int64($0.range.count) >= Self.rangeBytes
        }.count
        downloads[id]?.measuredWithFullSlots = schedulerLimit == Self.maxConcurrentRequests
            && alreadyOnRoute == Self.maxConcurrentRequests - 1 && Int64(download.range.count) >= Self.rangeBytes
        transfers.enter()
        let receiver = BodyReceiver(representation: representation, range: wireRange, overlap: download.overlap,
                                     file: directory.appendingPathComponent(id.uuidString),
                                     credentialOrigin: sourceURL,
                                     resolverHeaders: download.resolveAgain ? transportHeaders : nil,
                                     context: diagnosticContext, startedAt: startedAt, onReceive: { [weak self] count, staged, arrival in
            self?.recordReceived(count, staged: staged, arrival: arrival, for: id)
        }) { [weak self] result in
            defer { transfers.leave() }
            if case .finished(let end) = result, let failure = end.failure,
               let status = failure.status, AVIOReader.isRateLimitStatus(status) {
                budget.noteRefusal(for: origin, status: status, retryAfter: failure.retryAfter)
            }
            lease.release()
            if self?.finishFetch(id, result: result, headerRevision: credentials?.revision,
                                 startedAt: startedAt) == true,
               budget.noteSuccessfulDiskRange(for: origin, maximumConcurrent: Self.maxConcurrentRequests) {
                self?.wakeCoordinatorAfterLimitChange()
            }
        }
        let transfer: Transfer
        if let lane {
            let transport = http1Lanes[lane]
            let requestFields = request.allHTTPHeaderFields ?? [:]
            let task = Task(priority: .userInitiated) {
                await Self.receiveHTTP1(transport, url: origin, headers: requestFields, limit: wireRange.count,
                                        receiver: receiver)
            }
            transfer = .http1(lane: lane, task: task)
        } else {
            let task = session.dataTask(with: request)
            task.delegate = receiver
            transfer = .urlSession(task)
        }
        if range.contains(frontierLocked()) {
            transfer.prioritize()
            urgentRangePending = false
        }
        downloads[id]?.transfer = transfer
        diagnostics?.record("range_started id=\(id.uuidString.prefix(8))"
            + " range=\(wireRange.lowerBound)..<\(wireRange.upperBound)"
            + " host=\(SourceDiskReadAheadDiagnostics.host(origin))"
            + " in_flight=\(downloads.values.filter { $0.transfer != nil }.count) transport=\(route.rawValue)")
        if case .urlSession(let task) = transfer { task.resume() }
        condition.unlock()
    }

    private static func receiveHTTP1(
        _ transport: PersistentHTTP1Transport, url: URL, headers: [String: String], limit: Int, receiver: BodyReceiver
    ) async {
        do {
            try await withThrowingTaskGroup(of: Void.self) { workers in
                workers.addTask {
                    let body = try await transport.open(url, headers: headers, limit: limit, role: .chunkFetch)
                    defer { body.abandon() }
                    receiver.recordHTTP1Transport(at: body.response.url)
                    guard receiver.begin(response: body.response) else { return }
                    while let piece = try await body.next() {
                        guard receiver.receive(piece) else { return }
                    }
                }
                workers.addTask {
                    try await Task.sleep(for: .seconds(Self.resourceTimeout))
                    throw URLError(.timedOut)
                }
                defer { workers.cancelAll() }
                _ = try await workers.next()
            }
            try Task.checkCancellation()
            receiver.finish(error: nil, requestURL: url)
        } catch {
            receiver.finish(error: Task.isCancelled ? URLError(.cancelled) : error, requestURL: url)
        }
    }

    private func deferAdmission(_ id: UUID, reason: WaitReason, wait: TimeInterval) {
        condition.lock()
        if downloads[id]?.superseded == false {
            originWait = OriginWait(reason: reason, until: Date(timeIntervalSinceNow: max(0.001, wait)))
        }
        releaseReservationLocked(id)
        condition.unlock()
    }

    private func wakeCoordinatorAfterLimitChange() {
        condition.lock()
        if originWait?.reason == .originSlots { originWait = nil }
        condition.broadcast()
        condition.unlock()
    }

    private func recordReceived(_ count: Int, staged: Int64, arrival: DispatchTime, for id: UUID) {
        condition.lock()
        receivedBytes += Int64(count)
        if var download = downloads[id] {
            download.stagedBytes = staged
            if count > 0 { download.lastPayload = arrival }
            downloads[id] = download
        }
        condition.unlock()
        onReceive(count)
    }

    /// Communicate completion, publish the already-written extent, and release the network
    /// slot in one condition update. A new request needs no disk copy or publication worker.
    private func finishFetch(_ id: UUID, result: FetchResult, headerRevision: UInt64?,
                             startedAt: DispatchTime) -> Bool {
        condition.lock()
        var message: String?
        var credentialRefusal: Int?
        var discard: Chunk?
        let previousDecision = transportPolicy.decision
        if case .finished(let end) = result { discard = end.chunk }
        defer {
            if let discard {
                condition.unlock()
                let removed = Self.discardFile(discard.url)
                condition.lock()
                if !removed, !closed, failure == nil { failure = .fallback }
            }
            if originWait?.reason == .originSlots { originWait = nil }
            recordTransportDecision(since: previousDecision)
            releaseReservationLocked(id)
            condition.unlock()
            if let credentialRefusal, let headerRevision {
                requestHeaders?.noteCredentialRefusal(status: credentialRefusal, revision: headerRevision)
            }
            if let message { EngineLog.emit(message, category: .demux) }
        }
        guard !closed, failure == nil, let download = downloads[id], !download.superseded else { return false }
        transportPolicy.expireTrial(at: DispatchTime.now().uptimeNanoseconds / 1_000_000)
        let usingHTTP1 = download.transfer?.route == .http1
        switch result {
        case .finished(let end):
            if let failure = end.failure, failure.sourceRefusedCredentials {
                credentialRefusal = failure.status
            }
            if let chunk = end.chunk {
                guard insertLocked(chunk) else { return false }
                discard = nil
            }
            if let failure = end.failure {
                if usingHTTP1 { transportPolicy.failHTTP1() }
                else { transportPolicy.resetSamples() }
                hasFastBulkRange = false
                // The discarded part behind a new seek does not own this retry.
                let start = max(cursor, end.chunk?.range.upperBound ?? download.range.lowerBound)
                if start < download.range.upperBound {
                    message = recordRetryLocked(for: start..<download.range.upperBound, failure: failure)
                }
                return false
            }
            if Int64(download.range.count) >= Self.rangeBytes {
                let elapsed = SourceDiskReadAheadDiagnostics.elapsedMilliseconds(since: startedAt)
                hasFastBulkRange = Int64(download.range.count) * 1_000 >= elapsed * (2 << 20)
                if transportPolicy.measuresTransfers, download.measuredWithFullSlots, usingHTTP1 || end.directHTTP2 {
                    transportPolicy.completed(
                        route: usingHTTP1 ? .http1 : .urlSession, bytes: Int64(download.range.count),
                        milliseconds: elapsed, canTryHTTP1: retries.isEmpty && schedulerLimit == Self.maxConcurrentRequests
                            && frontierLocked() - cursor >= 2 * Self.rangeBytes
                            && windowEndLocked() - frontierLocked() >= 4 * Self.rangeBytes
                    )
                }
            }
            return true
        case .representationChanged:
            if usingHTTP1 {
                // Verify an incompatible alternate response on the original path before
                // invalidating the representation already admitted by URLSession.
                transportPolicy.failHTTP1()
            } else {
                failure = .representationChanged
            }
        case .diskFailed:
            failure = .fallback
        }
        return false
    }

    private func recordTransportDecision(since previous: SourceDiskRangeTransportPolicy.Decision?) {
        guard let decision = transportPolicy.decision, decision != previous else { return }
        diagnostics?.recordTransportDecision(
            "route=\(transportPolicy.route.rawValue) reason=\(decision.reason.rawValue)"
                + " urlsession_bytes_per_s=\(decision.nativeBytesPerSecond.map(String.init) ?? "unknown")"
                + " http1_bytes_per_s=\(decision.http1BytesPerSecond.map(String.init) ?? "unknown")"
        )
    }

    private func recordWaitLocked(_ reason: WaitReason, until: Date? = nil) {
        guard let diagnostics else { return }
        let remaining = until.map { Int(max(0, $0.timeIntervalSinceNow) * 1_000) }
        diagnostics.recordState(reason.rawValue,
                                detail: "in_flight=\(downloads.values.filter { $0.transfer != nil }.count)"
                                    + " request_limit=\(schedulerLimit) contiguous_ahead_bytes=\(frontierLocked() - cursor)"
                                    + " resident_bytes=\(resident) reserved_bytes=\(reserved)"
                                    + " transport=\(transportPolicy.route.rawValue)"
                                    + " retry_in_ms=\(remaining.map(String.init) ?? "unknown")")
    }

    private func recordTerminalStateLocked(retained: Bool) {
        guard let diagnostics else { return }
        let reason: String
        switch failure {
        case .representationChanged: reason = "representationChanged"
        case .fallback: reason = "diskFallback"
        default: reason = "closed"
        }
        diagnostics.recordState(reason, detail: "contiguous_ahead_bytes=\(frontierLocked() - cursor)"
            + " resident_bytes=\(resident) retained=\(retained)")
    }

    private func retryLocked(at offset: Int64) -> Retry? {
        retries.values.first { $0.range.contains(offset) }
    }

    /// Retain committed bytes. Give a sick origin a quiet interval after the initial
    /// burst so a paused session still picks up a recovered transient connection.
    private func recordRetryLocked(for range: Range<Int64>, failure: TransferFailure) -> String? {
        let previous = retryLocked(at: range.lowerBound)
        if let previous { retries.removeValue(forKey: previous.range.lowerBound) }
        let end = max(range.upperBound, previous?.range.upperBound ?? range.upperBound)
        let failures = min((previous?.failures ?? 0) + 1, Self.retryDelays.count + 3)
        let delay: TimeInterval?
        if failure.identityUnverified {
            delay = nil
        } else if failures <= Self.retryDelays.count {
            delay = Self.retryDelays[failures - 1]
        } else if failure.isTransient {
            delay = min(30, 8 * pow(2, Double(failures - Self.retryDelays.count - 1)))
        } else {
            delay = nil
        }
        let notBefore = delay.map { Date(timeIntervalSinceNow: max($0, failure.retryAfter ?? 0)) }
        retries[range.lowerBound] = Retry(
            range: range.lowerBound..<end, failures: failures, notBefore: notBefore,
            resolveAgain: previous?.resolveAgain == true || (failure.resolveAgain && sourceURL != representation.url),
            identityUnverified: failure.identityUnverified,
            demandRetryUsed: previous?.demandRetryUsed == true
        )
        if failure.identityUnverified {
            return "[SourceDiskReadAhead] refreshed URL cannot be verified against the current representation; "
                + "retainedBytes=\(resident)"
        }
        let reachedCooldown = failures == Self.retryDelays.count + 1
        let parked = notBefore == nil && previous?.notBefore != nil
        guard failures == 1 || reachedCooldown || parked else { return nil }
        return "[SourceDiskReadAhead] range \(range.lowerBound)..<\(range.upperBound) "
            + "\(notBefore == nil ? "waiting for demand" : "retrying") "
            + "http=\(failure.status.map(String.init) ?? "-") urlError=\(failure.networkCode.map(String.init) ?? "-")"
            + " retainedBytes=\(resident)"
    }

    private func allowDemandRetryLocked(at offset: Int64) -> Bool {
        guard var retry = retryLocked(at: offset), retry.notBefore == nil else { return true }
        guard !retry.demandRetryUsed else { return false }
        retry.demandRetryUsed = true
        retry.notBefore = Date()
        retries[retry.range.lowerBound] = retry
        condition.broadcast()
        return true
    }

    private func releaseReservationLocked(_ id: UUID?) {
        if let id, let download = downloads.removeValue(forKey: id) {
            reserved -= Int64(download.range.count)
        }
        condition.broadcast()
    }

    private func removeCommittedBytesFromRetriesLocked(_ range: Range<Int64>) {
        for (key, retry) in retries where retry.range.overlaps(range) {
            retries.removeValue(forKey: key)
            if retry.range.lowerBound < range.lowerBound {
                var prefix = retry
                prefix.range = retry.range.lowerBound..<range.lowerBound
                retries[prefix.range.lowerBound] = prefix
            }
            if retry.range.upperBound > range.upperBound {
                var suffix = retry
                suffix.range = range.upperBound..<retry.range.upperBound
                retries[suffix.range.lowerBound] = suffix
            }
        }
    }

    private func storeSeed(_ data: Data, offset: Int64) {
        let url = directory.appendingPathComponent(UUID().uuidString)
        do {
            try data.write(to: url, options: .withoutOverwriting)
        } catch {
            _ = Self.discardFile(url)
            condition.lock()
            if !closed, failure == nil { failure = .fallback }
            condition.broadcast()
            condition.unlock()
            return
        }
        let chunk = Chunk(range: offset..<(offset + Int64(data.count)), url: url,
                          leadingOverlap: [], trailingBytes: Array(data.suffix(Self.overlapBytes)))
        condition.lock()
        let inserted = !closed && failure == nil && insertLocked(chunk)
        condition.broadcast()
        condition.unlock()
        if !inserted { _ = Self.discardFile(url) }
    }

    private static func discardFile(_ url: URL) -> Bool {
        Darwin.unlink(url.path) == 0 || errno == ENOENT
    }

    private func insertLocked(_ chunk: Chunk) -> Bool {
        let range = chunk.range
        let index = chunks.firstIndex { $0.range.lowerBound > range.lowerBound } ?? chunks.endIndex
        let previous = index > chunks.startIndex ? chunks[index - 1] : nil
        let next = index < chunks.endIndex ? chunks[index] : nil
        // Check both joins: the right extent may have arrived before the left one.
        if let previous, previous.range.upperBound == range.lowerBound, !previous.joins(chunk) {
            failure = .representationChanged
        }
        if let next, next.range.lowerBound == range.upperBound, !chunk.joins(next) {
            failure = .representationChanged
        }
        guard failure == nil else { return false }
        chunks.insert(chunk, at: index)
        resident += Int64(range.count)
        removeCommittedBytesFromRetriesLocked(range)
        return true
    }

    static func retryAfter(in response: HTTPURLResponse, now: Date = Date()) -> TimeInterval? {
        guard let value = response.value(forHTTPHeaderField: "Retry-After")?
            .trimmingCharacters(in: .whitespacesAndNewlines), !value.isEmpty, value.utf8.count <= 128
        else { return nil }
        if value.utf8.allSatisfy({ (48...57).contains($0) }), let seconds = Double(value) {
            // Keep even a saturated server delta representable as a monotonic deadline.
            return min(seconds, 2_147_483_647)
        }
        let formatter = DateFormatter()
        formatter.locale = Locale(identifier: "en_US_POSIX")
        formatter.timeZone = TimeZone(secondsFromGMT: 0)
        for format in ["EEE, dd MMM yyyy HH:mm:ss z", "EEEE, dd-MMM-yy HH:mm:ss z", "EEE MMM d HH:mm:ss yyyy"] {
            formatter.dateFormat = format
            if let date = formatter.date(from: value) { return min(2_147_483_647, max(0, date.timeIntervalSince(now))) }
        }
        return nil
    }

    /// Admit headers before accepting data. On a dropped connection, the exact
    /// verified prefix already transferred can be committed at its original offset.
    private final class BodyReceiver: NSObject, URLSessionDataDelegate, @unchecked Sendable {
        let representation: Representation
        let range: Range<Int64>
        let overlap: Int
        let file: URL
        let startedAt: DispatchTime
        let credentialOrigin: URL
        let resolverHeaders: [String: String]?
        let trace: SourceNetworkDiagnostics.Trace
        let diagnostics: SourceDiskReadAheadDiagnostics?
        let onReceive: @Sendable (Int, Int64, DispatchTime) -> Void
        let onComplete: @Sendable (FetchResult) -> Void
        private var status: Int?
        private var retryAfter: TimeInterval?
        private var responseHost: String?
        private var headersAt: DispatchTime?
        private var payloadAt: DispatchTime?
        private var sourceRefusedCredentials = false
        private var changed = false
        private var identityUnverified = false
        private var admitted = false
        private var handle: FileHandle?
        private var diskFailed = false
        private var receivedBytes = 0
        private var wireBytes = 0
        private var writeNanoseconds: UInt64 = 0
        private var directHTTP2 = false
        private var leadingOverlap: [UInt8] = []
        private var trailingBytes: [UInt8] = []

        init(representation: Representation, range: Range<Int64>, overlap: Int, file: URL,
             credentialOrigin: URL,
             resolverHeaders: [String: String]?,
             context: SourceNetworkDiagnostics.Context?, startedAt: DispatchTime,
             onReceive: @escaping @Sendable (Int, Int64, DispatchTime) -> Void,
             onComplete: @escaping @Sendable (FetchResult) -> Void) {
            self.representation = representation
            self.range = range
            self.overlap = overlap
            self.file = file
            self.startedAt = startedAt
            self.credentialOrigin = credentialOrigin
            self.resolverHeaders = resolverHeaders
            trace = .init(role: .chunkFetch, context: context)
            diagnostics = context?.diskReadAheadDiagnostics
            self.onReceive = onReceive
            self.onComplete = onComplete
        }

        func urlSession(_ session: URLSession, task: URLSessionTask,
                        willPerformHTTPRedirection response: HTTPURLResponse, newRequest request: URLRequest,
                        completionHandler: @escaping (URLRequest?) -> Void) {
            trace.redirect(task: task, response: response, request: request)
            diagnostics?.record("range_redirect \(rangeLabel) status=\(response.statusCode)"
                + " host=\(SourceDiskReadAheadDiagnostics.host(response.url))"
                + " next_host=\(SourceDiskReadAheadDiagnostics.host(request.url))")
            guard let resolverHeaders else {
                status = response.statusCode
                completionHandler(nil)
                return
            }
            var next = redirectPreservingHeaders(task: task, newRequest: request, extraHeaders: resolverHeaders)
            representation.applyConditions(to: &next)
            completionHandler(next)
        }

        func urlSession(_ session: URLSession, dataTask: URLSessionDataTask, didReceive response: URLResponse,
                        completionHandler: @escaping (URLSession.ResponseDisposition) -> Void) {
            trace.response(task: dataTask, response: response)
            completionHandler(begin(response: response) ? .allow : .cancel)
        }

        func begin(response: URLResponse) -> Bool {
            if let http = response as? HTTPURLResponse {
                headersAt = .now()
                responseHost = SourceDiskReadAheadDiagnostics.host(http.url)
                status = http.statusCode
                sourceRefusedCredentials = AVIOReader.isCredentialRefusalStatus(http.statusCode)
                    && RedirectHeaderPolicy.credentialsAllowed(from: credentialOrigin, to: http.url)
                retryAfter = SourceDiskReadAhead.retryAfter(in: http)
                let received = Representation(response: http, start: range.lowerBound, end: range.upperBound - 1)
                identityUnverified = resolverHeaders != nil && received.map { $0.url != representation.url } == true
                if http.url == representation.url {
                    let differentTag = Representation.strongETag(in: http).map {
                        !$0.utf8.elementsEqual(representation.etag.utf8)
                    } == true
                    changed = http.statusCode == 412
                        || (http.statusCode == 206 && differentTag)
                        || (received.map { $0.size != representation.size } == true)
                }
                admitted = received == representation
                    && (response.expectedContentLength < 0 || response.expectedContentLength == Int64(range.count))
                diagnostics?.record("range_response \(rangeLabel) host=\(responseHost ?? "unknown")"
                    + " status=\(http.statusCode) admitted=\(admitted)"
                    + " headers_ms=\(SourceDiskReadAheadDiagnostics.elapsedMilliseconds(since: startedAt))"
                    + " retry_after_s=\(retryAfter.map { String(format: "%.3f", $0) } ?? "unknown")")
            }
            if admitted {
                let fd = Darwin.open(file.path, O_CREAT | O_EXCL | O_WRONLY | O_CLOEXEC, mode_t(0o600))
                if fd >= 0 { handle = FileHandle(fileDescriptor: fd, closeOnDealloc: true) }
                else { diskFailed = true }
            }
            return admitted && !diskFailed
        }

        func recordHTTP1Transport(at url: URL?) {
            diagnostics?.record("range_transport \(rangeLabel)"
                + " host=\(SourceDiskReadAheadDiagnostics.host(url)) protocol=http/1.1 proxy=false")
        }

        func urlSession(_ session: URLSession, dataTask: URLSessionDataTask, didReceive data: Data) {
            if !receive(data) { dataTask.cancel() }
        }

        func receive(_ data: Data) -> Bool {
            let arrival = DispatchTime.now()
            if payloadAt == nil, !data.isEmpty { payloadAt = arrival }
            wireBytes += data.count
            defer { onReceive(data.count, Int64(max(0, receivedBytes - overlap)), arrival) }
            guard admitted, !diskFailed, let handle, data.count <= range.count - receivedBytes else {
                admitted = false
                return false
            }
            let skip = min(overlap - leadingOverlap.count, data.count)
            leadingOverlap.append(contentsOf: data.prefix(skip))
            let payload = data.dropFirst(skip)
            do {
                // Keep only the join witnesses after each write.
                if !payload.isEmpty {
                    let started = DispatchTime.now().uptimeNanoseconds
                    try handle.write(contentsOf: payload)
                    writeNanoseconds += DispatchTime.now().uptimeNanoseconds - started
                }
            } catch {
                diskFailed = true
                return false
            }
            receivedBytes += data.count
            let witnessSize = SourceDiskReadAhead.overlapBytes
            if payload.count >= witnessSize {
                trailingBytes = Array(payload.suffix(witnessSize))
            } else {
                trailingBytes.append(contentsOf: payload)
                if trailingBytes.count > witnessSize { trailingBytes.removeFirst(trailingBytes.count - witnessSize) }
            }
            return true
        }

        func urlSession(_ session: URLSession, task: URLSessionTask, didCompleteWithError error: Error?) {
            trace.completed(task: task, error: error)
            finish(error: error, requestURL: task.currentRequest?.url)
        }

        func finish(error: Error?, requestURL: URL?) {
            let createdFile = handle != nil
            if let handle {
                do { try handle.close() }
                catch { diskFailed = true }
                self.handle = nil
            }
            let networkCode = SourceNetworkDiagnostics.urlErrorCode(error)
            let chunk: Chunk?
            if admitted, !diskFailed, receivedBytes > overlap {
                chunk = Chunk(range: (range.lowerBound + Int64(overlap))..<(range.lowerBound + Int64(receivedBytes)),
                              url: file, leadingOverlap: leadingOverlap, trailingBytes: trailingBytes)
            } else {
                chunk = nil
                if createdFile, !SourceDiskReadAhead.discardFile(file) { diskFailed = true }
            }
            let result: FetchResult
            let outcome: String
            if changed {
                result = .representationChanged
                outcome = "representationChanged"
            } else if diskFailed {
                result = .diskFailed
                outcome = "diskFailed"
            } else if let chunk, receivedBytes == range.count {
                result = .finished(TransferEnd(chunk: chunk, failure: nil, directHTTP2: directHTTP2))
                outcome = "complete"
            } else {
                let resolveAgain = status.map { AVIOReader.isResolvedExpiryStatus($0) || (300..<400).contains($0) } ?? false
                let transientStatus = status.map { $0 == 408 || $0 == 429 || (500...599).contains($0) } == true
                let transientNetworkError = status == nil && networkCode != nil && networkCode != URLError.cancelled.rawValue
                result = .finished(TransferEnd(
                    chunk: chunk,
                    failure: TransferFailure(status: status, networkCode: networkCode,
                                             retryAfter: retryAfter, resolveAgain: resolveAgain,
                                             sourceRefusedCredentials: sourceRefusedCredentials,
                                             isTransient: admitted || transientStatus || transientNetworkError,
                                             identityUnverified: identityUnverified),
                    directHTTP2: directHTTP2
                ))
                outcome = chunk == nil ? "unusable" : "shortPrefix"
            }
            if let diagnostics {
                let headerMs = headersAt.map { SourceDiskReadAheadDiagnostics.elapsedMilliseconds(since: startedAt, to: $0) }
                let firstByteMs = payloadAt.map { SourceDiskReadAheadDiagnostics.elapsedMilliseconds(since: startedAt, to: $0) }
                diagnostics.record("range_finished \(rangeLabel) host=\(responseHost ?? SourceDiskReadAheadDiagnostics.host(requestURL))"
                    + " outcome=\(outcome) status=\(status.map(String.init) ?? "unknown")"
                    + " headers_ms=\(headerMs.map(String.init) ?? "unknown") first_byte_ms=\(firstByteMs.map(String.init) ?? "unknown")"
                    + " elapsed_ms=\(SourceDiskReadAheadDiagnostics.elapsedMilliseconds(since: startedAt))"
                    + " write_us=\(writeNanoseconds / 1000)"
                    + " wire_bytes=\(wireBytes) retry_after_s=\(retryAfter.map { String(format: "%.3f", $0) } ?? "unknown")"
                    + " url_error=\(networkCode.map(String.init) ?? "unknown")")
            }
            onComplete(result)
        }

        func urlSession(_ session: URLSession, task: URLSessionTask, didFinishCollecting metrics: URLSessionTaskMetrics) {
            trace.metrics(task: task, metrics: metrics)
            if let final = metrics.transactionMetrics.last {
                directHTTP2 = final.resourceFetchType == .networkLoad && final.networkProtocolName == "h2"
                    && !final.isProxyConnection && !final.isConstrained
            }
            guard let diagnostics else { return }
            for transaction in metrics.transactionMetrics {
                diagnostics.record("range_transport \(rangeLabel)"
                    + " host=\(SourceDiskReadAheadDiagnostics.host(transaction.request.url))"
                    + " protocol=\(SourceDiskReadAheadDiagnostics.networkProtocol(transaction.networkProtocolName))"
                    + " proxy=\(transaction.isProxyConnection) reused=\(transaction.isReusedConnection)"
                    + " cellular=\(transaction.isCellular) constrained=\(transaction.isConstrained)"
                    + " network_first_byte_ms=\(time(from: transaction.requestEndDate, to: transaction.responseStartDate))"
                    + " network_body_ms=\(time(from: transaction.responseStartDate, to: transaction.responseEndDate))")
            }
        }

        private func time(from start: Date?, to end: Date?) -> String {
            guard let start, let end, end >= start else { return "unknown" }
            return String(Int64((end.timeIntervalSince(start) * 1000).rounded()))
        }

        private var rangeLabel: String {
            "id=\(file.lastPathComponent.prefix(8)) range=\(range.lowerBound)..<\(range.upperBound)"
        }
    }
}
