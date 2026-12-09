import Darwin
import Foundation

/// The original HTTP representation's temporary on-disk window, measured from the byte reader.
public struct SourceDiskReadAheadStatus: Sendable, Equatable {
    public let residentBytes: Int64
    public let effectiveBudgetBytes: Int64
    public let aheadBytes: Int64
}

/// One bounded Range worker for the active seekable representation. It never runs disk I/O on
/// the caller's actor or waits for another demux read while there is space in its forward window.
final class SourceDiskReadAhead: @unchecked Sendable {
    struct Representation: Equatable, Sendable {
        let url: URL
        let etag: String
        let size: Int64

        init?(response: HTTPURLResponse, start: Int64, end: Int64?) {
            guard response.statusCode == 206, let url = response.url,
                  let etag = response.value(forHTTPHeaderField: "ETag"),
                  etag.utf8.count >= 2, etag.first == "\"", etag.last == "\"",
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
        case fallback
        case representationChanged
    }

    private struct Chunk {
        let range: Range<Int64>
        let url: URL
    }

    private static let directoryPrefix = "aether-source-bytes-"
    private static let maxBudget = 5_000_000_000
    private static let freeReserve: Int64 = 128 << 20
    private static let rangeBytes: Int64 = 8 << 20
    private static let firstRangeBytes: Int64 = 256 << 10

    let representation: Representation
    private let directory: URL
    private let leaseFD: Int32
    private let headers: [String: String]
    private let diagnosticContext: SourceNetworkDiagnostics.Context?
    private let onReceive: @Sendable (Int) -> Void
    private let condition = NSCondition()
    private let initialBudget: Int64
    private let claim: RetentionClaims.Claim
    private var effectiveBudget: Int64
    private var chunks: [Chunk] = []
    private var resident: Int64 = 0
    private var cursor: Int64 = 0
    private var waitingForOffset: Int64?
    private var closed = false
    private var failure: ReadResult?
    private var reading: Set<URL> = []
    private var activeRange: Range<Int64>?
    /// A seek can supersede a range while it acquires a slot, or before its task completes.
    private var activeRangeWasSuperseded = false
    private var activeRequest: URLSessionDataTask?

    init?(representation: Representation, requestedBytes: Int, headers: [String: String],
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
        self.directory = directory
        self.headers = headers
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

    private static func availableBytes(on url: URL) -> Int64? {
        (try? url.resourceValues(forKeys: [.volumeAvailableCapacityKey]))?.volumeAvailableCapacity.map(Int64.init)
    }

    func start(offset: Int64, seed: Data) {
        condition.lock()
        cursor = offset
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
                if !seed.isEmpty, Int64(seed.count) <= initialBudget, !isClosed {
                    commit(seed, at: offset)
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
        return SourceDiskReadAheadStatus(
            residentBytes: resident, effectiveBudgetBytes: effectiveBudget,
            aheadBytes: frontierLocked(from: cursor) - cursor)
    }

    func move(to offset: Int64) {
        condition.lock()
        cursor = offset
        let request: URLSessionDataTask?
        if let range = activeRange, !range.contains(frontierLocked(from: offset)) {
            activeRangeWasSuperseded = true
            request = activeRequest
        } else {
            request = nil
        }
        condition.broadcast()
        condition.unlock()
        request?.cancel()
    }

    func read(into buffer: UnsafeMutablePointer<UInt8>, size: Int32, offset: Int64,
              interrupted: () -> Bool) -> ReadResult {
        guard offset >= 0, size > 0 else { return .interrupted }
        guard offset < representation.size else { return .bytes(0) }
        condition.lock()
        defer {
            waitingForOffset = nil
            condition.unlock()
        }
        let deadline = DispatchTime.now() + .seconds(8)
        while !closed, !interrupted() {
            if let failure { return failure }
            if let chunk = chunks.first(where: { $0.range.contains(offset) }) {
                reading.insert(chunk.url)
                condition.unlock()
                let fd = Darwin.open(chunk.url.path, O_RDONLY | O_CLOEXEC)
                let wanted = Int(min(Int64(size), chunk.range.upperBound - offset))
                let count = fd >= 0 ? pread(fd, buffer, wanted, offset - chunk.range.lowerBound) : -1
                if fd >= 0 { Darwin.close(fd) }
                condition.lock()
                reading.remove(chunk.url)
                condition.broadcast()
                guard !closed, !interrupted() else { return .interrupted }
                if count > 0 {
                    cursor = offset + Int64(count)
                    return .bytes(Int32(count))
                }
                failure = .fallback
                activeRequest?.cancel()
                return .fallback
            }
            waitingForOffset = offset
            if DispatchTime.now() >= deadline {
                failure = .fallback
                activeRequest?.cancel()
                condition.broadcast()
                return .fallback
            }
            if cursor != offset {
                cursor = offset
                condition.broadcast()
            }
            _ = condition.wait(until: Date(timeIntervalSinceNow: 0.05))
        }
        return .interrupted
    }

    func close() {
        condition.lock()
        closed = true
        let request = activeRequest
        condition.broadcast()
        condition.unlock()
        request?.cancel()
    }

    /// The small immutable extent list is sorted under the condition, with non-overlapping ranges.
    private func frontierLocked(from start: Int64) -> Int64 {
        var end = start
        for chunk in chunks where chunk.range.upperBound > end {
            if chunk.range.lowerBound > end { break }
            end = chunk.range.upperBound
        }
        return end
    }

    private var isClosed: Bool {
        condition.lock()
        defer { condition.unlock() }
        return closed
    }

    private func commit(_ data: Data, at offset: Int64) {
        let url = directory.appendingPathComponent(UUID().uuidString)
        do {
            try data.write(to: url, options: .withoutOverwriting)
        } catch {
            try? FileManager.default.removeItem(at: url)
            recordFailure(.fallback)
            return
        }
        condition.lock()
        chunks.append(Chunk(range: offset..<(offset + Int64(data.count)), url: url))
        chunks.sort { $0.range.lowerBound < $1.range.lowerBound }
        resident += Int64(data.count)
        condition.broadcast()
        condition.unlock()
    }

    private func recordFailure(_ error: ReadResult) {
        condition.lock()
        if !closed && failure == nil { failure = error }
        condition.broadcast()
        condition.unlock()
    }

    private func run() {
        let session = URLSession(configuration: AVIOReader.makeSessionConfig(longLived: true),
                                 delegate: EngineTLS.sessionDelegate, delegateQueue: nil)
        defer {
            session.invalidateAndCancel()
            condition.lock()
            while !reading.isEmpty { condition.wait() }
            condition.unlock()
            do {
                try FileManager.default.removeItem(at: directory)
            } catch {
                EngineLog.emit("[SourceDiskReadAhead] temporary directory cleanup failed", category: .demux)
            }
            Darwin.close(leaseFD)
            claim.release()
        }
        while let range = nextRange() {
            autoreleasepool { fetch(range, using: session) }
        }
    }

    /// Plan a single in-flight write. History is evicted before reservation, and the
    /// range is bounded by the remaining room. Only this worker creates or evicts files.
    private func nextRange() -> Range<Int64>? {
        let available = Self.availableBytes(on: directory).map { max(0, $0 - Self.freeReserve) } ?? 0
        condition.lock()
        effectiveBudget = min(initialBudget, resident + available)
        while !closed, failure == nil {
            let start = frontierLocked(from: cursor)
            let next = chunks.first(where: { $0.range.lowerBound > start })?.range.lowerBound ?? representation.size
            // Cold seeks need their first verified block promptly. Once a lead has built,
            // wider ranges amortize request latency without increasing working memory past 8 MiB.
            let runway = start - cursor
            let limit = max(Self.firstRangeBytes, min(Self.rangeBytes, min(runway, Self.rangeBytes) * 2))
            let desired = min(limit, max(0, min(next, representation.size) - start),
                              max(0, effectiveBudget - (start - cursor)))
            if desired > 0 {
                let outside = { (chunk: Chunk) in
                    chunk.range.upperBound <= self.cursor || chunk.range.lowerBound >= start
                }
                if resident + desired > effectiveBudget, let index = chunks.firstIndex(where: {
                    outside($0) && !reading.contains($0.url)
                }) {
                    let old = chunks.remove(at: index)
                    condition.unlock()
                    do {
                        try FileManager.default.removeItem(at: old.url)
                    } catch {
                        recordFailure(.fallback)
                        return nil
                    }
                    condition.lock()
                    resident -= old.range.upperBound - old.range.lowerBound
                    continue
                }
                let count = min(desired, max(0, effectiveBudget - resident))
                if count > 0 {
                    let result = start..<(start + count)
                    activeRange = result
                    activeRangeWasSuperseded = false
                    condition.unlock()
                    return result
                }
                if runway == 0 && reading.isEmpty {
                    failure = .fallback
                    condition.broadcast()
                    condition.unlock()
                    return nil
                }
            } else if cursor < representation.size, start == cursor, effectiveBudget == 0 {
                failure = .fallback
                condition.broadcast()
                condition.unlock()
                return nil
            }
            condition.wait()
        }
        condition.unlock()
        return nil
    }

    private func fetch(_ range: Range<Int64>, using session: URLSession) {
        defer {
            condition.lock()
            activeRange = nil
            activeRequest = nil
            condition.broadcast()
            condition.unlock()
        }
        let origin = representation.url
        let budget = OriginRequestBudget.shared
        guard let ticket = budget.acquire(for: origin, label: "source disk read-ahead", timeout: 2,
                                          allowOvercommit: false, shouldAbort: { [self] in
                                              condition.lock()
                                              defer { condition.unlock() }
                                              return closed || failure != nil || activeRangeWasSuperseded
                                                  || !range.contains(frontierLocked(from: cursor))
                                          }) else {
            condition.lock()
            if !activeRangeWasSuperseded, let demand = waitingForOffset, range.contains(demand),
               !closed, failure == nil {
                failure = .fallback
                condition.broadcast()
            }
            condition.unlock()
            return
        }
        defer { budget.release(ticket) }
        // Avoid trusting a fabricated 206 at sequential joins. The overlap is fetched but
        // never written or charged twice, and tests the first bytes against the committed file.
        let overlap = precedingBytes(endingAt: range.lowerBound)
        let wireRange = (range.lowerBound - Int64(overlap.count))..<range.upperBound
        var request = URLRequest(engineURL: origin)
        request.timeoutInterval = 15
        for (key, value) in headers where key.caseInsensitiveCompare("If-Match") != .orderedSame {
            request.setValue(value, forHTTPHeaderField: key)
        }
        request.setValue("bytes=\(wireRange.lowerBound)-\(wireRange.upperBound - 1)", forHTTPHeaderField: "Range")
        representation.applyConditions(to: &request)
        let receiver = BodyReceiver(representation: representation, range: wireRange,
                                    context: diagnosticContext, onReceive: onReceive)
        let task = session.dataTask(with: request)
        task.delegate = receiver
        condition.lock()
        guard !closed, failure == nil, !activeRangeWasSuperseded,
              range.contains(frontierLocked(from: cursor)) else {
            condition.unlock()
            task.cancel()
            return
        }
        activeRequest = task
        condition.unlock()
        task.resume()
        let deadline = DispatchTime.now() + .seconds(25)
        while receiver.finished.wait(timeout: min(deadline, .now() + .milliseconds(100))) != .success {
            if isClosed { return }
            if DispatchTime.now() >= deadline {
                task.cancel()
                completeFetch(range, data: nil, representationChanged: false)
                return
            }
        }

        if let status = receiver.status, AVIOReader.isRateLimitStatus(status) {
            budget.noteRefusal(for: origin, status: status)
        }
        let overlapDisagreed = receiver.completeBody.map { !$0.starts(with: overlap) } ?? false
        let data = receiver.completeBody.map { overlap.isEmpty ? $0 : $0.dropFirst(overlap.count) }
        completeFetch(range, data: data, representationChanged: receiver.changed || overlapDisagreed)
    }

    private func completeFetch(_ range: Range<Int64>, data: Data?, representationChanged: Bool) {
        // Keep the disposition and the seek's cancellation decision under one lock.
        condition.lock()
        guard !closed, failure == nil, !activeRangeWasSuperseded else {
            condition.unlock()
            return
        }
        if representationChanged {
            failure = .representationChanged
        } else if range.contains(frontierLocked(from: cursor)) {
            if let data {
                condition.unlock()
                commit(data, at: range.lowerBound)
                return
            }
            failure = .fallback
        }
        condition.broadcast()
        condition.unlock()
    }

    private func precedingBytes(endingAt offset: Int64) -> Data {
        condition.lock()
        let previous = chunks.first { $0.range.upperBound == offset }
        condition.unlock()
        guard let previous, let reader = try? FileHandle(forReadingFrom: previous.url) else { return Data() }
        defer { try? reader.close() }
        let available = previous.range.upperBound - previous.range.lowerBound
        let count = min(available, 256)
        do {
            try reader.seek(toOffset: UInt64(available - count))
            return try reader.read(upToCount: Int(count)) ?? Data()
        } catch {
            return Data()
        }
    }

    /// The delegate admits a header before keeping the body and stops oversized arrivals.
    /// A complete body is the only thing the worker may commit.
    private final class BodyReceiver: NSObject, URLSessionDataDelegate, @unchecked Sendable {
        let finished = DispatchSemaphore(value: 0)
        let representation: Representation
        let range: Range<Int64>
        let trace: SourceNetworkDiagnostics.Trace
        let onReceive: @Sendable (Int) -> Void
        var status: Int?
        var changed = false
        var completeBody: Data?
        private var body = Data()
        private var admitted = false

        init(representation: Representation, range: Range<Int64>,
             context: SourceNetworkDiagnostics.Context?, onReceive: @escaping @Sendable (Int) -> Void) {
            self.representation = representation
            self.range = range
            trace = .init(role: .chunkFetch, context: context)
            self.onReceive = onReceive
        }

        func urlSession(_ session: URLSession, task: URLSessionTask,
                        willPerformHTTPRedirection response: HTTPURLResponse, newRequest request: URLRequest,
                        completionHandler: @escaping (URLRequest?) -> Void) {
            trace.redirect(task: task, response: response, request: request)
            completionHandler(nil)
        }

        func urlSession(_ session: URLSession, dataTask: URLSessionDataTask, didReceive response: URLResponse,
                        completionHandler: @escaping (URLSession.ResponseDisposition) -> Void) {
            trace.response(task: dataTask, response: response)
            if let http = response as? HTTPURLResponse {
                status = http.statusCode
                changed = http.statusCode == 412 || (http.statusCode == 206
                    && http.value(forHTTPHeaderField: "ETag") != representation.etag)
                let received = Representation(response: http, start: range.lowerBound, end: range.upperBound - 1)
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
            if admitted, error == nil, body.count == range.count { completeBody = body }
            finished.signal()
        }

        func urlSession(_ session: URLSession, task: URLSessionTask, didFinishCollecting metrics: URLSessionTaskMetrics) {
            trace.metrics(task: task, metrics: metrics)
        }
    }
}
