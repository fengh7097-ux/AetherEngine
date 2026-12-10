import Darwin
import Foundation

/// The original HTTP representation's temporary on-disk window, measured from the byte reader.
public struct SourceDiskReadAheadStatus: Sendable, Equatable {
    public let residentBytes: Int64
    public let effectiveBudgetBytes: Int64
    public let aheadBytes: Int64
    /// HTTP range transfers waiting for their completion callback.
    public let activeRequests: Int
    /// Sorted, merged intervals whose original file bytes are on disk.
    public let cachedByteRanges: [Range<Int64>]
    /// The committed interval containing the current source read position.
    public let contiguousByteRange: Range<Int64>?
    /// Payload received over the network, including transfer overlap and retransmissions.
    public let receivedBytes: Int64
    public let isRecovering: Bool

    public init(residentBytes: Int64, effectiveBudgetBytes: Int64, aheadBytes: Int64,
                activeRequests: Int = 0, cachedByteRanges: [Range<Int64>] = [],
                contiguousByteRange: Range<Int64>? = nil, receivedBytes: Int64 = 0,
                isRecovering: Bool = false) {
        self.residentBytes = residentBytes
        self.effectiveBudgetBytes = effectiveBudgetBytes
        self.aheadBytes = aheadBytes
        self.activeRequests = activeRequests
        self.cachedByteRanges = cachedByteRanges
        self.contiguousByteRange = contiguousByteRange
        self.receivedBytes = receivedBytes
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
                  etag.utf8.count >= 2, etag.first == "\"", etag.last == "\"" else { return nil }
            return etag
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

    private struct Chunk {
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
        let data: Data
        let failure: TransferFailure?
    }

    private enum FetchResult: Sendable {
        case finished(TransferEnd)
        case representationChanged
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
        var task: URLSessionDataTask?
        var completed: TransferEnd?
        var superseded = false
    }

    private enum Work {
        case fetch(UUID, Download)
        case store(UUID, Download, TransferEnd)
        case evict(Chunk)
    }

    private static let directoryPrefix = "aether-source-bytes-"
    private static let maxBudget = 5_000_000_000
    private static let freeReserve: Int64 = 128 << 20
    private static let rangeBytes: Int64 = 8 << 20
    private static let urgentRangeBytes: Int64 = 1 << 20
    private static let overlapBytes = 256
    private static let maxConcurrentRequests = 4
    private static let resourceTimeout = 25
    private static let maximumGapWait = 120
    private static let retryDelays: [TimeInterval] = [0.25, 0.75, 2]

    let representation: Representation
    private let sourceURL: URL
    private let directory: URL
    private let leaseFD: Int32
    private let headers: [String: String]
    private let requestHeaders: RequestHeaderStore?
    private let diagnosticContext: SourceNetworkDiagnostics.Context?
    private let onReceive: @Sendable (Int) -> Void
    private let condition = NSCondition()
    private let initialBudget: Int64
    private let claim: RetentionClaims.Claim
    private var effectiveBudget: Int64
    private var chunks: [Chunk] = []
    private var resident: Int64 = 0
    private var receivedBytes: Int64 = 0
    private var cursor: Int64 = 0
    private var cursorRevision: UInt64 = 0
    private var urgentRangePending = true
    private var started = false
    private var closed = false
    private var failure: ReadResult?
    private var reading: [URL: Int] = [:]
    /// Each unfinished download owns its full logical range until it is committed or discarded.
    private var downloads: [UUID: Download] = [:]
    private var reserved: Int64 = 0
    private var originRetryAt: Date?
    private var retries: [Int64: Retry] = [:]

    init?(representation: Representation, requestedBytes: Int, sourceURL: URL? = nil,
          headers: [String: String], requestHeaders: RequestHeaderStore? = nil,
          diagnosticContext: SourceNetworkDiagnostics.Context?, onReceive: @escaping @Sendable (Int) -> Void) {
        let parent = FileManager.default.temporaryDirectory
        guard let free = Self.availableBytes(on: parent) else { return nil }
        let safeFree = max(0, free - Self.freeReserve)
        let claim = RetentionClaims.shared.claim(volumeAvailableBytes: safeFree) { remaining in
            max(0, min(requestedBytes, Self.maxBudget, Int(remaining ?? 0)))
        }
        guard claim.bytes > 0 else { return nil }
        let directory = parent.appendingPathComponent(Self.directoryPrefix + UUID().uuidString, isDirectory: true)
        guard mkdir(directory.path, 0o700) == 0 else { return nil }
        guard let fd = try? SessionDirectoryLiveness.acquireExclusive(sessionDir: directory) else {
            try? FileManager.default.removeItem(at: directory)
            return nil
        }
        leaseFD = fd
        self.representation = representation
        self.sourceURL = sourceURL ?? representation.url
        self.directory = directory
        self.headers = headers
        self.requestHeaders = requestHeaders
        self.diagnosticContext = diagnosticContext
        self.onReceive = onReceive
        self.claim = claim
        initialBudget = Int64(claim.bytes)
        effectiveBudget = Int64(claim.bytes)
        claim.track { [weak self] in
            guard let self else { return 0 }
            condition.lock()
            defer { condition.unlock() }
            return Int(resident)
        }
    }

    deinit {
        if !started { removeDirectory() }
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
        if cursorRevision == 0 { cursor = offset }
        receivedBytes = Int64(seed.count)
        condition.unlock()
        let worker = Thread { [self] in
            autoreleasepool {
                _ = SessionDirectoryLiveness.sweepStale(
                    base: directory.deletingLastPathComponent(), currentSession: directory.lastPathComponent,
                    maxEntries: 64, maxRemovals: 8,
                    isCandidate: { name in
                        name.hasPrefix(Self.directoryPrefix)
                            && UUID(uuidString: String(name.dropFirst(Self.directoryPrefix.count))) != nil
                    }, logPrefix: "[SourceDiskReadAhead]")
                let count = Int64(seed.count)
                if count > 0, count <= initialBudget, count <= representation.size - offset, !isClosed {
                    store(seed, range: offset..<(offset + count), overlap: 0, downloadID: nil)
                }
            }
            run()
        }
        worker.name = "AetherEngine.SourceDiskReadAhead"
        worker.qualityOfService = .userInitiated
        worker.start()
    }

    var status: SourceDiskReadAheadStatus? {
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
        return SourceDiskReadAheadStatus(
            residentBytes: resident, effectiveBudgetBytes: effectiveBudget,
            aheadBytes: frontierLocked() - cursor,
            activeRequests: downloads.values.filter { $0.task != nil && !$0.superseded }.count,
            cachedByteRanges: ranges, contiguousByteRange: ranges.first { $0.contains(cursor) },
            receivedBytes: receivedBytes,
            isRecovering: retries.values.contains {
                $0.range.upperBound > cursor && $0.range.lowerBound < windowEndLocked()
            })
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
               request.task != nil || request.completed != nil {
                // Each admitted request has its own resource deadline. A delayed
                // replacement must get a chance to finish before the reader gives up.
                admissionDeadline = now + .seconds(Self.resourceTimeout)
                if let task = request.task, task.priority < URLSessionTask.highPriority {
                    task.priority = URLSessionTask.highPriority
                }
            }
            if now >= min(admissionDeadline, maximumWait) {
                return .gapUnavailable
            }
            _ = condition.wait(until: Date(timeIntervalSinceNow: 0.05))
        }
        return .interrupted
    }

    func close() {
        condition.lock()
        closed = true
        let tasks = downloads.values.compactMap(\.task)
        condition.broadcast()
        condition.unlock()
        for task in tasks { task.cancel() }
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

    private func moveLocked(to offset: Int64) -> [URLSessionDataTask] {
        guard !closed, failure == nil, cursor != offset else { return [] }
        cursor = offset
        cursorRevision &+= 1
        let frontier = frontierLocked()
        let window = offset..<windowEndLocked()
        retries = retries.filter { $0.value.range.overlaps(window) }
        let hasFrontier = downloads.values.contains { !$0.superseded && $0.range.contains(frontier) }
        urgentRangePending = !hasFrontier && frontier - offset < Self.urgentRangeBytes
        var obsolete: [URLSessionDataTask] = []
        for (id, download) in downloads where !download.superseded {
            if !download.range.overlaps(window) || (!hasFrontier && download.range.lowerBound > frontier) {
                downloads[id]?.superseded = true
                if let task = download.task { obsolete.append(task) }
            } else if download.range.contains(frontier) {
                download.task?.priority = URLSessionTask.highPriority
            }
        }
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
            condition.lock()
            downloads.removeAll()
            reserved = 0
            while !reading.isEmpty { condition.wait() }
            condition.unlock()
            removeDirectory()
        }
        while let work = nextWork() {
            autoreleasepool {
                switch work {
                case .fetch(let id, let download):
                    fetch(id, download: download, using: session)
                case .store(let id, let download, let result):
                    store(result.data, range: download.range, overlap: download.overlap,
                          downloadID: id, transferFailure: result.failure)
                case .evict(let chunk):
                    evict(chunk)
                }
            }
        }
    }

    private func removeDirectory() {
        do {
            try FileManager.default.removeItem(at: directory)
        } catch {
            EngineLog.emit("[SourceDiskReadAhead] temporary directory cleanup failed", category: .demux)
        }
        Darwin.close(leaseFD)
        claim.release()
    }

    /// Only the coordinator reserves ranges, writes files, and evicts them. Network callbacks
    /// leave completed bodies attached to their reservations until the coordinator handles them.
    private func nextWork() -> Work? {
        while true {
            let available = Self.availableBytes(on: directory).map { max(0, $0 - Self.freeReserve) } ?? 0
            let originLimit = OriginRequestBudget.shared.limit(for: representation.url) ?? Self.maxConcurrentRequests
            condition.lock()
            guard !closed, failure == nil else {
                condition.unlock()
                return nil
            }
            effectiveBudget = resident + min(initialBudget - resident, max(available, reserved))
            if let (id, download) = downloads.first(where: { $0.value.completed != nil }),
               let result = download.completed {
                condition.unlock()
                return .store(id, download, result)
            }
            if cursor < representation.size, effectiveBudget == 0 {
                failure = .fallback
                condition.broadcast()
                condition.unlock()
                return nil
            }
            let now = Date()
            if let originRetryAt, originRetryAt <= now { self.originRetryAt = nil }
            var wakeAt = originRetryAt
            if wakeAt == nil, downloads.count < min(Self.maxConcurrentRequests, originLimit),
               let work = planWorkLocked(now: now, wakeAt: &wakeAt) {
                condition.unlock()
                return work
            }
            if let wakeAt {
                _ = condition.wait(until: wakeAt)
            } else {
                condition.wait()
            }
            condition.unlock()
        }
    }

    private func planWorkLocked(now: Date, wakeAt: inout Date?) -> Work? {
        let end = windowEndLocked()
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
            guard let deadline = retry.notBefore else { return nil }
            if deadline > now {
                wakeAt = deadline
                return nil
            }
            limit = min(limit, retry.range.upperBound)
        }
        if let nextRetry = retries.keys.lazy.filter({ $0 > start }).min() {
            limit = min(limit, nextRetry)
        }
        // A first read can become usable promptly while the other slots fetch full extents.
        let maximum = urgentRangePending && start == frontierLocked() ? Self.urgentRangeBytes : Self.rangeBytes
        let desired = min(maximum, limit - start)
        let count = min(desired, effectiveBudget - resident - reserved)
        if count < desired, let index = evictionIndexLocked(windowEnd: end, gapStart: start,
                                                           gapEnd: limit, hasRoom: count > 0) {
            return .evict(chunks.remove(at: index))
        }
        guard count > 0 else { return nil }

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
        guard let ticket = budget.tryAcquire(for: origin, label: "source disk read-ahead") else {
            condition.lock()
            if downloads[id]?.superseded == false { originRetryAt = Date(timeIntervalSinceNow: 0.1) }
            releaseReservationLocked(id)
            condition.unlock()
            return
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
        let task = session.dataTask(with: request)
        task.delegate = BodyReceiver(representation: representation, range: wireRange,
                                     credentialOrigin: sourceURL,
                                     resolverHeaders: download.resolveAgain ? transportHeaders : nil,
                                     context: diagnosticContext, onReceive: { [weak self] count in
            self?.recordReceived(count)
        }) { [weak self] result in
            if case .finished(let end) = result, let failure = end.failure,
               let status = failure.status, AVIOReader.isRateLimitStatus(status) {
                budget.noteRefusal(for: origin, status: status, retryAfter: failure.retryAfter)
            }
            lease.release()
            self?.finishFetch(id, result: result, headerRevision: credentials?.revision)
        }
        if range.contains(frontierLocked()) {
            task.priority = URLSessionTask.highPriority
            urgentRangePending = false
        }
        downloads[id]?.task = task
        task.resume()
        condition.unlock()
    }

    private func recordReceived(_ count: Int) {
        condition.lock()
        receivedBytes += Int64(count)
        condition.unlock()
        onReceive(count)
    }

    private func finishFetch(_ id: UUID, result: FetchResult, headerRevision: UInt64?) {
        condition.lock()
        var message: String?
        var credentialRefusal: Int?
        defer {
            condition.broadcast()
            condition.unlock()
            if let credentialRefusal, let headerRevision {
                requestHeaders?.noteCredentialRefusal(status: credentialRefusal, revision: headerRevision)
            }
            if let message { EngineLog.emit(message, category: .demux) }
        }
        guard !closed, failure == nil, let download = downloads[id] else { return }
        guard !download.superseded else {
            releaseReservationLocked(id)
            return
        }
        switch result {
        case .finished(let end):
            if let failure = end.failure, failure.sourceRefusedCredentials {
                credentialRefusal = failure.status
            }
            if end.data.count > download.overlap {
                downloads[id]?.task = nil
                downloads[id]?.completed = end
            } else if let failure = end.failure {
                // A seek can land inside a request that was already repairing this gap.
                // The part behind the new cursor no longer owns the retry.
                let start = max(cursor, download.range.lowerBound)
                if start < download.range.upperBound {
                    message = recordRetryLocked(for: start..<download.range.upperBound, failure: failure)
                }
                releaseReservationLocked(id)
            }
        case .representationChanged:
            failure = .representationChanged
            releaseReservationLocked(id)
        }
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

    private func canStoreLocked(_ id: UUID?) -> Bool {
        !closed && failure == nil && (id.map { downloads[$0]?.superseded == false } ?? true)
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

    private func store(_ data: Data, range requestedRange: Range<Int64>, overlap: Int,
                       downloadID: UUID?, transferFailure: TransferFailure? = nil) {
        let payload = data.dropFirst(overlap)
        let range = requestedRange.lowerBound..<(requestedRange.lowerBound + Int64(payload.count))
        let url = directory.appendingPathComponent(UUID().uuidString)
        let chunk = Chunk(range: range, url: url, leadingOverlap: Array(data.prefix(overlap)),
                          trailingBytes: Array(payload.suffix(Self.overlapBytes)))
        condition.lock()
        guard canStoreLocked(downloadID) else {
            releaseReservationLocked(downloadID)
            condition.unlock()
            return
        }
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
        guard canStoreLocked(downloadID) else {
            releaseReservationLocked(downloadID)
            condition.unlock()
            return
        }
        condition.unlock()

        do {
            try payload.write(to: url, options: .withoutOverwriting)
        } catch {
            try? FileManager.default.removeItem(at: url)
            condition.lock()
            if !closed, failure == nil { failure = .fallback }
            releaseReservationLocked(downloadID)
            condition.unlock()
            return
        }

        condition.lock()
        if canStoreLocked(downloadID) {
            chunks.insert(chunk, at: index)
            resident += Int64(range.count)
            removeCommittedBytesFromRetriesLocked(range)
            var message: String?
            let unwritten = max(cursor, range.upperBound)
            if let transferFailure, unwritten < requestedRange.upperBound {
                message = recordRetryLocked(for: unwritten..<requestedRange.upperBound, failure: transferFailure)
            }
            releaseReservationLocked(downloadID)
            condition.unlock()
            if let message { EngineLog.emit(message, category: .demux) }
        } else {
            condition.unlock()
            // A seek can supersede a completed body during its write. Keep the reservation
            // until its file is gone so a replacement never exceeds the budget.
            let removed = (try? FileManager.default.removeItem(at: url)) != nil
            condition.lock()
            if !removed, !closed, failure == nil { failure = .fallback }
            releaseReservationLocked(downloadID)
            condition.unlock()
        }
    }

    /// Admit headers before accepting data. On a dropped connection, the exact
    /// verified prefix already transferred can be committed at its original offset.
    private final class BodyReceiver: NSObject, URLSessionDataDelegate, @unchecked Sendable {
        let representation: Representation
        let range: Range<Int64>
        let credentialOrigin: URL
        let resolverHeaders: [String: String]?
        let trace: SourceNetworkDiagnostics.Trace
        let onReceive: @Sendable (Int) -> Void
        let onComplete: @Sendable (FetchResult) -> Void
        private var status: Int?
        private var retryAfter: TimeInterval?
        private var sourceRefusedCredentials = false
        private var changed = false
        private var identityUnverified = false
        private var body = Data()
        private var admitted = false

        init(representation: Representation, range: Range<Int64>,
             credentialOrigin: URL,
             resolverHeaders: [String: String]?,
             context: SourceNetworkDiagnostics.Context?, onReceive: @escaping @Sendable (Int) -> Void,
             onComplete: @escaping @Sendable (FetchResult) -> Void) {
            self.representation = representation
            self.range = range
            self.credentialOrigin = credentialOrigin
            self.resolverHeaders = resolverHeaders
            trace = .init(role: .chunkFetch, context: context)
            self.onReceive = onReceive
            self.onComplete = onComplete
        }

        func urlSession(_ session: URLSession, task: URLSessionTask,
                        willPerformHTTPRedirection response: HTTPURLResponse, newRequest request: URLRequest,
                        completionHandler: @escaping (URLRequest?) -> Void) {
            trace.redirect(task: task, response: response, request: request)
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
            if let http = response as? HTTPURLResponse {
                status = http.statusCode
                sourceRefusedCredentials = AVIOReader.isCredentialRefusalStatus(http.statusCode)
                    && RedirectHeaderPolicy.credentialsAllowed(from: credentialOrigin, to: http.url)
                let delay = AVIOReader.parseRetryAfter(http)
                retryAfter = delay > 0 ? delay : nil
                let received = Representation(response: http, start: range.lowerBound, end: range.upperBound - 1)
                identityUnverified = resolverHeaders != nil && received.map { $0.url != representation.url } == true
                if http.url == representation.url {
                    let differentTag = Representation.strongETag(in: http).map { $0 != representation.etag } == true
                    changed = http.statusCode == 412
                        || (http.statusCode == 206 && differentTag)
                        || (received.map { $0.size != representation.size } == true)
                }
                admitted = received == representation
                    && (response.expectedContentLength < 0 || response.expectedContentLength == Int64(range.count))
            }
            completionHandler(admitted ? .allow : .cancel)
        }

        func urlSession(_ session: URLSession, dataTask: URLSessionDataTask, didReceive data: Data) {
            onReceive(data.count)
            guard admitted, data.count <= range.count - body.count else {
                admitted = false
                dataTask.cancel()
                return
            }
            body.append(data)
        }

        func urlSession(_ session: URLSession, task: URLSessionTask, didCompleteWithError error: Error?) {
            trace.completed(task: task, error: error)
            let result: FetchResult
            if changed {
                result = .representationChanged
            } else if admitted, body.count == range.count {
                result = .finished(TransferEnd(data: body, failure: nil))
            } else {
                let resolveAgain = status.map { AVIOReader.isResolvedExpiryStatus($0) || (300..<400).contains($0) } ?? false
                let networkCode = SourceNetworkDiagnostics.urlErrorCode(error)
                let transientStatus = status.map { $0 == 408 || $0 == 429 || (500...599).contains($0) } == true
                let transientNetworkError = status == nil && networkCode != nil && networkCode != URLError.cancelled.rawValue
                result = .finished(TransferEnd(
                    data: admitted ? body : Data(),
                    failure: TransferFailure(status: status, networkCode: networkCode,
                                             retryAfter: retryAfter, resolveAgain: resolveAgain,
                                             sourceRefusedCredentials: sourceRefusedCredentials,
                                             isTransient: admitted || transientStatus || transientNetworkError,
                                             identityUnverified: identityUnverified)
                ))
            }
            body = Data()
            onComplete(result)
        }

        func urlSession(_ session: URLSession, task: URLSessionTask, didFinishCollecting metrics: URLSessionTaskMetrics) {
            trace.metrics(task: task, metrics: metrics)
        }
    }
}
