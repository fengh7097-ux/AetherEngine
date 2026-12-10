import Foundation
import Testing
@testable import AetherEngine

@Suite("Raw HTTP disk read-ahead", .offCooperativePool, .timeLimit(.minutes(3)))
struct SourceDiskReadAheadTests {
    @Test("A partial response stages to disk without exposing it as verified coverage")
    func stagesPartialResponseBeforePublishingCoverage() async throws {
        let bytes = Data(repeating: 0x67, count: 1 << 20)
        let origin = try ProbeHTTPTestOrigin(data: bytes, pauseCustomResponseAfterBytes: 512 << 10) { request, _ in
            Self.pinnedResponse(to: request, bytes: bytes)
        }
        defer { origin.stop() }
        let cache = try Self.makeCache(origin, size: bytes.count, budget: bytes.count)
        defer { cache.close() }
        cache.start(offset: 0, seed: Data())

        try await waitFor { origin.blocked.entered && (cache.status?.stagedBytes ?? 0) > 0 }
        let waiting = try #require(cache.status)
        #expect(waiting.activeRequests == 1)
        #expect(waiting.residentBytes == 0)
        #expect(waiting.aheadBytes == 0)
        #expect(waiting.stagedBytes < Int64(bytes.count))

        origin.blocked.open()
        try await waitFor { cache.status?.aheadBytes == Int64(bytes.count) }
        let completed = try #require(cache.status)
        #expect(completed.stagedBytes == 0)
        #expect(completed.activeRequests == 0)
        #expect(completed.cachedByteRanges == [0..<Int64(bytes.count)])
    }

    @Test("A completed range frees its slot while earlier requests still wait for a response")
    func refillsAnIndividualSlotWhileOtherRequestsWait() async throws {
        let block = 8 << 20
        let firstBlock = 1 << 20
        let bytes = Data(repeating: 0x39, count: firstBlock + 4 * block)
        let second = ProbeTestGate()
        let other = ProbeTestGate()
        let origin = try ProbeHTTPTestOrigin(data: bytes, response: { request, _ in
            if request.range?.hasPrefix("bytes=\(firstBlock - 256)-") == true { second.wait() }
            else { other.wait() }
            return Self.pinnedResponse(to: request, bytes: bytes)
        })
        defer { second.open(); other.open(); origin.stop() }
        let cache = try Self.makeCache(origin, size: bytes.count, budget: bytes.count)
        defer { cache.close() }
        cache.start(offset: 0, seed: Data())

        try await waitFor { second.entered && origin.requests.count == 4 }
        second.open()
        try await waitFor { origin.requests.count == 5 }
        let refilled = try #require(cache.status)
        #expect(refilled.activeRequests == 4)
        #expect(refilled.aheadBytes == 0)
        #expect(refilled.cachedByteRanges == [Int64(firstBlock)..<Int64(firstBlock + block)])
        #expect(Set(origin.requests.compactMap(\.range)).count == 5)

        other.open()
        try await waitFor { cache.status?.aheadBytes == Int64(bytes.count) }
    }

    @Test("Disk ranges honor server Retry-After beyond the legacy reconnect ceiling",
          arguments: ["33", "Thu, 01 Jan 1970 00:00:33 GMT"])
    func decodesFullRetryAfter(value: String) throws {
        let url = try #require(URL(string: "http://127.0.0.1/movie"))
        let response = try #require(HTTPURLResponse(url: url, statusCode: 429, httpVersion: "HTTP/1.1",
                                                   headerFields: ["Retry-After": value]))
        #expect(SourceDiskReadAhead.retryAfter(in: response, now: Date(timeIntervalSince1970: 0)) == 33)
    }

    @Test("Each Range transport honors Retry-After and reports status without credentials",
          arguments: [502, 429], [false, true])
    func reportsRefusedRangeWithoutSourceSecrets(status: Int, http1: Bool) async throws {
        let firstBlock = 1 << 20
        let bytes = Data(repeating: 0x65, count: 2 * firstBlock)
        let origin = try ProbeHTTPTestOrigin(data: bytes, response: { request, _ in
            if request.range?.hasPrefix("bytes=0-") == true {
                return Self.pinnedResponse(to: request, bytes: bytes)
            }
            return Data("HTTP/1.1 \(status) Refused\r\nRetry-After: 600\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".utf8)
        })
        defer { origin.stop() }
        let diagnostics = SourceDiskReadAheadDiagnostics()
        let cache = try Self.makeCache(
            origin, size: bytes.count, budget: bytes.count,
            path: "/private-file-name?signature=synthetic-signature",
            headers: ["Authorization": "Bearer synthetic-authorization"],
            context: .init(playbackID: UUID(), attemptID: UUID(), diskReadAheadDiagnostics: diagnostics), http1: http1
        )
        defer { cache.close() }
        cache.start(offset: 0, seed: Data())

        try await waitFor {
            let report = diagnostics.report()
            return (report.contains("state=gapBackoff") || report.contains("state=originPacing"))
                && report.contains("status=\(status)")
                && report.contains("contiguous_ahead_bytes=\(firstBlock)")
        }
        let report = diagnostics.report()
        #expect(report.contains("retry_after_s=600.000"))
        #expect(report.contains("host=127.0.0.1"))
        #expect(report.contains("contiguous_ahead_bytes=\(firstBlock)"))
        #expect(!report.contains("private-file-name"))
        #expect(!report.contains("synthetic-signature"))
        #expect(!report.contains("synthetic-authorization"))
        #expect(!report.contains("\"pinned\""))
        #expect(origin.requests.count == 2)
    }

    @Test("Four ranges overlap, and out-of-order disk coverage leaves the first gap visible",
          arguments: [false, true])
    func parallelRangesLeaveGapUntilEarlierBytesArrive(http1: Bool) async throws {
        let block = 8 << 20
        let firstBlock = 1 << 20
        let budget = firstBlock + 3 * block
        let bytes = Data(repeating: 0x39, count: budget + block)
        let first = ProbeTestGate()
        let rest = ProbeTestGate()
        let origin = try ProbeHTTPTestOrigin(data: bytes, response: { request, _ in
            if request.range?.hasPrefix("bytes=0-") == true { first.wait() }
            else { rest.wait() }
            return Self.pinnedResponse(to: request, bytes: bytes)
        })
        defer { first.open(); rest.open(); origin.stop() }
        let cache = try Self.makeCache(origin, size: bytes.count, budget: budget, http1: http1)
        defer { cache.close() }
        cache.start(offset: 0, seed: Data())

        try await waitFor { (first.entered && origin.requests.count >= 4) || cache.status == nil }
        let downloading = try #require(cache.status)
        #expect(first.entered)
        #expect(downloading.activeRequests == 4)
        #expect(downloading.residentBytes == 0)
        #expect(downloading.cachedByteRanges.isEmpty)

        rest.open()
        try await waitFor { cache.status?.residentBytes == Int64(3 * block) || cache.status == nil }
        let withGap = try #require(cache.status)
        #expect(withGap.activeRequests == 1)
        #expect(withGap.aheadBytes == 0)
        #expect(withGap.cachedByteRanges == [Int64(firstBlock)..<Int64(budget)])

        first.open()
        try await waitFor { cache.status?.aheadBytes == Int64(budget) || cache.status == nil }
        let filled = try #require(cache.status)
        #expect(filled.activeRequests == 0)
        #expect(filled.residentBytes == Int64(budget))
        #expect(filled.cachedByteRanges == [0..<Int64(budget)])
        #expect(origin.requests.count == 4)
    }

    @Test("A cold seek cancels the old request and honors the shared one-request limit",
          arguments: [false, true])
    func coldSeekPreemptsWorkerWithoutExceedingOriginLimit(http1: Bool) async throws {
        let budget = 32 << 20
        let destination = 40 << 20
        var media = Data(repeating: 0x39, count: 48 << 20)
        media[destination] = 0x62
        let bytes = media
        let stale = ProbeTestGate()
        let origin = try ProbeHTTPTestOrigin(data: bytes, response: { request, _ in
            if request.range?.hasPrefix("bytes=0-") == true { stale.wait() }
            return Self.pinnedResponse(to: request, bytes: bytes)
        })
        defer { stale.open(); origin.stop() }
        let url = try #require(URL(string: "http://127.0.0.1:\(origin.port)/movie"))
        let limiter = OriginRequestBudget.shared
        limiter.setHostLimit(1, for: url)
        defer { limiter.setHostLimit(nil, for: url) }
        let cache = try Self.makeCache(origin, size: bytes.count, budget: budget, http1: http1)
        defer { cache.close() }
        cache.start(offset: 0, seed: Data())
        try await waitFor { stale.entered || cache.status == nil }
        #expect(cache.status?.activeRequests == 1)

        cache.move(to: Int64(destination))
        try await waitFor { cache.status?.aheadBytes == Int64(bytes.count - destination) || cache.status == nil }
        let snapshot = try #require(cache.status)
        #expect(snapshot.cachedByteRanges == [Int64(destination)..<Int64(bytes.count)])
        var byte: UInt8 = 0
        guard case .bytes(1) = cache.read(into: &byte, size: 1, offset: Int64(destination), interrupted: { false }) else {
            Issue.record("The prioritized seek could not read its first byte")
            return
        }
        #expect(byte == 0x62)
        #expect(limiter.snapshot(for: url)?.peakInflight == 1)
        #expect(!stale.isOpen)
    }

    @Test("A failed next range leaves the current window readable until the missing bytes are refilled",
          arguments: [0, 1, 2], [false, true])
    func failedNextRangeKeepsResidentBytes(seeksDuringRepair: Int, http1: Bool) async throws {
        let first = 1 << 20
        let budget = first + (8 << 20)
        let bytes = Data(repeating: 0x58, count: budget)
        let fail = ProbeTestGate()
        let repair = ProbeTestGate()
        let attempts = ProbeTestBox(0)
        let origin = try ProbeHTTPTestOrigin(data: bytes, response: { request, _ in
            if request.range?.hasPrefix("bytes=0-") == true {
                return Self.pinnedResponse(to: request, bytes: bytes)
            }
            var attempt = 0
            attempts.update { $0 += 1; attempt = $0 }
            if attempt == 1 {
                fail.wait()
                return Data("HTTP/1.1 502 Bad Gateway\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".utf8)
            }
            repair.wait()
            return Self.pinnedResponse(to: request, bytes: bytes)
        })
        defer { fail.open(); repair.open(); origin.stop() }
        let diagnostics = SourceDiskReadAheadDiagnostics()
        let cache = try Self.makeCache(
            origin, size: bytes.count, budget: budget,
            context: .init(playbackID: UUID(), attemptID: UUID(), diskReadAheadDiagnostics: diagnostics), http1: http1
        )
        defer { cache.close() }
        cache.start(offset: 0, seed: Data())

        try await waitFor { fail.entered && cache.status?.aheadBytes == Int64(first) }
        fail.open()
        try await waitFor { repair.entered || cache.status == nil }
        let duringRetry = try #require(cache.status, "A single failed Range must not close the original-byte store")
        #expect(duringRetry.aheadBytes == Int64(first))
        #expect(duringRetry.cachedByteRanges == [0..<Int64(first)])
        if http1 {
            #expect(diagnostics.report().contains("route=urlSession reason=transferFailed"))
        }
        var byte: UInt8 = 0
        guard case .bytes(1) = cache.read(into: &byte, size: 1, offset: 0, interrupted: { false }) else {
            Issue.record("Verified bytes became unreadable while a later gap was being retried")
            return
        }
        #expect(byte == 0x58)

        var endCursor: Int64 = 1
        if seeksDuringRepair > 0 {
            endCursor = Int64(2 * first)
            cache.move(to: endCursor)
        }
        if seeksDuringRepair == 2 {
            endCursor = 1
            cache.move(to: endCursor)
        }
        repair.open()
        try await waitFor { cache.status?.aheadBytes == Int64(budget) - endCursor || cache.status == nil }
        #expect(cache.status?.isRecovering == false)
        #expect(cache.status?.cachedByteRanges == [0..<Int64(budget)])
        let starts = origin.requests.compactMap(\.range)
        #expect(starts.filter { $0.hasPrefix("bytes=0-") }.count == 1)
    }

    @Test("Reading a cached prefix during a frontier retry preserves healthy parallel ranges")
    func readDuringRetryKeepsLaterTransfers() async throws {
        let block = 1 << 20
        let size = 18 * block
        let seed = Data(repeating: 0x61, count: block)
        let bytes = Data(repeating: 0x61, count: size)
        let first = ProbeTestGate()
        let later = ProbeTestGate()
        let origin = try ProbeHTTPTestOrigin(data: bytes, response: { request, _ in
            if request.range?.hasPrefix("bytes=\(block - 256)-") == true {
                first.wait()
                return Data("HTTP/1.1 502 Bad Gateway\r\nRetry-After: 20\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".utf8)
            }
            later.wait()
            return Self.pinnedResponse(to: request, bytes: bytes)
        })
        defer { first.open(); later.open(); origin.stop() }
        let cache = try Self.makeCache(origin, size: size, budget: size)
        defer { cache.close() }
        cache.start(offset: 0, seed: seed)
        try await waitFor { first.entered && origin.requests.count == 3 }
        first.open()
        try await waitFor { cache.status?.isRecovering == true && cache.status?.activeRequests == 2 }

        var byte: UInt8 = 0
        guard case .bytes(1) = cache.read(into: &byte, size: 1, offset: 1, interrupted: { false }) else {
            Issue.record("The committed prefix could not be read while the frontier retried")
            return
        }
        #expect(byte == 0x61)
        #expect(cache.status?.requestLimit == 4)
        #expect(cache.status?.receivingRequests == 0)
        #expect(cache.status?.activeRequests == 2)
        later.open()
        try await waitFor { cache.status?.cachedByteRanges.contains(Int64(2 * block)..<Int64(size)) == true }
        #expect(origin.requests.count == 3)
    }

    @Test("A paused cache resumes filling after its initial retry burst")
    func resumesAfterTransientOriginCooldown() async throws {
        let block = 1 << 20
        let bytes = Data(repeating: 0x34, count: 2 * block)
        let attempts = ProbeTestBox(0)
        let origin = try ProbeHTTPTestOrigin(data: bytes, response: { request, _ in
            if request.range?.hasPrefix("bytes=0-") == false {
                var attempt = 0
                attempts.update { $0 += 1; attempt = $0 }
                if attempt <= 4 {
                    return Data("HTTP/1.1 502 Bad Gateway\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".utf8)
                }
            }
            return Self.pinnedResponse(to: request, bytes: bytes)
        })
        defer { origin.stop() }
        let cache = try Self.makeCache(origin, size: bytes.count, budget: bytes.count)
        defer { cache.close() }
        cache.start(offset: 0, seed: Data())
        try await waitFor { attempts.value >= 4 || cache.status == nil }
        #expect(cache.status?.aheadBytes == Int64(block))
        try await waitFor { cache.status?.aheadBytes == Int64(bytes.count) || cache.status == nil }
        #expect(cache.status?.isRecovering == false)
        #expect(attempts.value == 5)
    }

    @Test("A short 206 keeps its validated prefix and resumes from the first missing byte")
    func truncatedResponseKeepsPrefix() async throws {
        let block = 1 << 20
        let budget = block + (8 << 20)
        let bytes = Data(repeating: 0x67, count: budget + block)
        let truncate = ProbeTestGate()
        let repair = ProbeTestGate()
        let origin = try ProbeHTTPTestOrigin(data: bytes, response: { request, _ in
            if request.range?.hasPrefix("bytes=\(block - 256)-") == true {
                truncate.wait()
                guard let response = Self.pinnedResponse(to: request, bytes: bytes) else { return nil }
                // Keep the original Content-Length, then close after one logical block.
                return Data(response.dropLast((8 << 20) - block))
            }
            if request.range?.hasPrefix("bytes=0-") == false { repair.wait() }
            return Self.pinnedResponse(to: request, bytes: bytes)
        })
        defer { truncate.open(); repair.open(); origin.stop() }
        let cache = try Self.makeCache(origin, size: bytes.count, budget: budget)
        defer { cache.close() }
        cache.start(offset: 0, seed: Data())
        try await waitFor { truncate.entered && cache.status?.aheadBytes == Int64(block) }
        truncate.open()
        try await waitFor { repair.entered || cache.status == nil }

        let repairing = try #require(cache.status)
        #expect(repairing.isRecovering)
        #expect(repairing.aheadBytes == Int64(2 * block))
        #expect(repairing.contiguousByteRange == 0..<Int64(2 * block))
        #expect(origin.requests.contains { $0.range?.hasPrefix("bytes=\(2 * block - 256)-") == true })
        repair.open()
        try await waitFor { cache.status?.aheadBytes == Int64(budget) || cache.status == nil }
        #expect(cache.status?.isRecovering == false)
        #expect(cache.status?.cachedByteRanges == [0..<Int64(budget)])
    }

    @Test("The disk budget rolls across sequential playback and refills while consumption is paused")
    func rollingWindowReusesConsumedSpace() async throws {
        let megabyte = 1 << 20
        let budget = 2 * megabyte
        var fixture = Data()
        for number in 0..<12 { fixture.append(Data(repeating: UInt8(number), count: megabyte)) }
        let bytes = fixture
        let origin = try ProbeHTTPTestOrigin(data: bytes, response: { request, _ in
            Self.pinnedResponse(to: request, bytes: bytes)
        })
        defer { origin.stop() }
        let cache = try Self.makeCache(origin, size: bytes.count, budget: budget)
        defer { cache.close() }
        cache.start(offset: 0, seed: Data())
        try await waitFor { cache.status?.aheadBytes == Int64(budget) || cache.status == nil }

        var position = 0
        var buffer = Data(count: megabyte)
        while position < 8 * megabyte {
            let result = buffer.withUnsafeMutableBytes { storage in
                cache.read(into: storage.bindMemory(to: UInt8.self).baseAddress!, size: Int32(megabyte),
                           offset: Int64(position), interrupted: { false })
            }
            guard case .bytes(let count) = result, count > 0 else {
                Issue.record("The rolling cache went away during sequential reads")
                return
            }
            #expect(buffer[0] == UInt8(position / megabyte))
            position += Int(count)
            if position.isMultiple(of: budget) {
                // No further demux reads while waiting for the new forward window to fill.
                try await waitFor { cache.status?.aheadBytes == Int64(budget) || cache.status == nil }
                let snapshot = try #require(cache.status)
                #expect(snapshot.residentBytes <= Int64(budget))
                #expect(snapshot.cachedByteRanges == [Int64(position)..<Int64(position + budget)])
            }
        }
        #expect((cache.status?.receivedBytes ?? 0) > Int64(budget))
    }

    @Test("A matching ETag does not hide a mismatched out-of-order range boundary")
    func rejectsMismatchedParallelOverlap() async throws {
        let firstBlock = 1 << 20
        let secondBlock = 8 << 20
        let size = firstBlock + secondBlock
        let bytes = Data(repeating: 0x39, count: size)
        var changed = bytes
        changed[firstBlock - 1] = 0x62
        let changedBoundary = changed
        let first = ProbeTestGate()
        let origin = try ProbeHTTPTestOrigin(data: bytes, response: { request, _ in
            if request.range?.hasPrefix("bytes=0-") == true {
                first.wait()
                return Self.pinnedResponse(to: request, bytes: bytes)
            }
            return Self.pinnedResponse(to: request, bytes: changedBoundary)
        })
        defer { first.open(); origin.stop() }
        let cache = try Self.makeCache(origin, size: size, budget: size)
        defer { cache.close() }
        cache.start(offset: 0, seed: Data())
        try await waitFor { (first.entered && cache.status?.residentBytes == Int64(secondBlock)) || cache.status == nil }
        #expect(cache.status?.cachedByteRanges == [Int64(firstBlock)..<Int64(size)])
        first.open()
        try await waitFor { cache.status == nil || cache.status?.aheadBytes == Int64(size) }
        var byte: UInt8 = 0
        guard case .representationChanged = cache.read(into: &byte, size: 1, offset: 0, interrupted: { false }) else {
            Issue.record("A mismatched join must reject the pinned representation")
            return
        }
    }

    private static func makeCache(
        _ origin: ProbeHTTPTestOrigin, size: Int, budget: Int, path: String = "/movie",
        headers: [String: String] = [:], context: SourceNetworkDiagnostics.Context? = nil, http1: Bool = false
    ) throws -> SourceDiskReadAhead {
        let url = try #require(URL(string: "http://127.0.0.1:\(origin.port)\(path)"))
        let response = try #require(HTTPURLResponse(url: url, statusCode: 206, httpVersion: "HTTP/1.1", headerFields: [
            "Content-Range": "bytes 0-0/\(size)", "ETag": "\"pinned\"",
        ]))
        let representation = try #require(SourceDiskReadAhead.Representation(response: response, start: 0, end: 0))
        var transport = SourceDiskRangeTransportPolicy(adaptive: http1)
        if http1 {
            for _ in 0..<8 {
                transport.completed(route: .urlSession, bytes: 8 << 20, milliseconds: 6_000, canTryHTTP1: true)
            }
            #expect(transport.route == .http1)
        }
        let cache = SourceDiskReadAhead(representation: representation, requestedBytes: budget, headers: headers,
                                        transportPolicy: transport, diagnosticContext: context, onReceive: { _ in })
        return try #require(cache)
    }

    private static func pinnedResponse(to request: ProbeHTTPTestOrigin.Request, bytes: Data) -> Data? {
        guard let range = request.range, range.hasPrefix("bytes="),
              let span = ContentRange("bytes \(range.dropFirst(6))/\(bytes.count)") else { return nil }
        let headers = "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes \(span.start)-\(span.end)/\(bytes.count)\r\n"
            + "Content-Length: \(span.length)\r\nETag: \"pinned\"\r\nConnection: close\r\n\r\n"
        var response = Data(headers.utf8)
        response.append(bytes[Int(span.start)..<Int(span.end + 1)])
        return response
    }

    @Test("The disk window fills without demux reads and refills at a cold seek")
    func fillsWhileIdleAndSeeks() async throws {
        let origin = try #require(RangeFilesOrigin())
        defer { origin.stop() }
        let mebibyte = 1 << 20
        let budget = 2 * mebibyte
        let destination = 20 * mebibyte
        var body = Data(repeating: 0x39, count: 24 * mebibyte)
        body[destination] = 0x84
        origin.serve("/movie", body, etag: "\"original\"")
        let url = try #require(URL(string: origin.baseURL + "/movie"))
        let reader = AVIOReader(url: url, extraHeaders: ["X-Playback-Ticket": "fixture"],
                                sourceDiskReadAheadBytes: budget)
        defer { reader.markClosed(); reader.close() }
        try reader.open()
        try await waitFor { reader.sourceDiskReadAheadStatus?.aheadBytes == Int64(budget) }
        #expect(reader.sourceDiskReadAheadStatus?.residentBytes == Int64(budget))
        #expect(reader.sourceDiskReadAheadStatus?.effectiveBudgetBytes == Int64(budget))
        #expect(reader.seek(offset: Int64(destination), whence: 0) == Int64(destination))
        var byte: UInt8 = 0
        #expect(reader.read(into: &byte, size: 1) == 1)
        #expect(byte == 0x84)
        #expect(origin.requests.contains {
            $0.headers["if-match"] == "\"original\"" && $0.headers["x-playback-ticket"] == "fixture"
        })
        #expect((reader.sourceDiskReadAheadStatus?.residentBytes ?? 0) <= Int64(budget))
    }

    @Test("Reopen validates the current HTTP representation and keeps the resume window across an index read")
    func reattachValidatedDiskWindow() async throws {
        let budget = 1 << 20
        let destination = 6 << 20
        let size = destination + budget
        let origin = try #require(RangeFilesOrigin())
        defer { origin.stop() }
        let resolver = try #require(CannedHTTPOrigin())
        defer { resolver.stop() }
        let url = try #require(URL(string: resolver.baseURL + "/resolve"))
        for change in ["none", "account", "source", "signedTarget", "etag", "size", "budget", "optOut"] {
            resolver.route("/resolve", .redirect(to: origin.baseURL + "/retention?signature=first"))
            let accountFile = UUID().uuidString
            let original = Data(repeating: 0x71, count: size)
            origin.serve("/retention", original, etag: "\"v1\"")
            let first = AVIOReader(url: url, boundedInitialFetch: 256 << 10,
                                   sourceDiskReadAheadBytes: budget, sourceDiskReadAheadRetentionID: accountFile)
            try first.open()
            #expect(first.seek(offset: Int64(destination), whence: 0) == Int64(destination))
            try await waitFor { first.sourceDiskReadAheadStatus?.aheadBytes == Int64(budget) }
            first.markClosed()
            first.close()

            let path = change == "source" ? "/another" : "/resolve"
            let expected: UInt8 = change == "none" ? 0x71 : 0x52
            let current = Data(repeating: expected, count: change == "size" ? size + 1 : size)
            origin.serve("/retention", current, etag: change == "etag" ? "\"v2\"" : "\"v1\"")
            let signature = change == "signedTarget" ? "second" : "first"
            resolver.route(path, .redirect(to: origin.baseURL + "/retention?signature=\(signature)"))
            let nextURL = try #require(URL(string: resolver.baseURL + path))
            let nextBudget = change == "budget" ? budget / 2 : budget
            let reopened = AVIOReader(url: nextURL, boundedInitialFetch: 256 << 10,
                                      sourceDiskReadAheadBytes: nextBudget,
                                      sourceDiskReadAheadRetentionID: change == "optOut" ? nil : (change == "account" ? "another" : accountFile))
            defer { reopened.markClosed(); reopened.close() }
            let openRequest = origin.requests.count
            try reopened.open()
            #expect(origin.requests.dropFirst(openRequest).contains { $0.range?.hasPrefix("bytes=0-") == true })
            var byte: UInt8 = 0
            #expect(reopened.read(into: &byte, size: 1) == 1)
            #expect(reopened.seek(offset: Int64(destination), whence: 0) == Int64(destination))
            #expect(reopened.read(into: &byte, size: 1) == 1)
            #expect(byte == expected)
            let fetchedAgain = origin.requests.dropFirst(openRequest).contains {
                $0.range?.hasPrefix("bytes=\(destination)-") == true
            }
            #expect(fetchedAgain == (change != "none"))
            #expect((reopened.sourceDiskReadAheadStatus?.residentBytes ?? 0) <= Int64(nextBudget))
        }
    }

    @Test("An origin without a strong validator falls back to the ordinary seekable reader")
    func noValidator() throws {
        let origin = try #require(RangeFilesOrigin())
        defer { origin.stop() }
        origin.serve("/movie", Data(repeating: 0x42, count: 1 << 20))
        let url = try #require(URL(string: origin.baseURL + "/movie"))
        let reader = AVIOReader(url: url, sourceDiskReadAheadBytes: 2 << 20)
        defer { reader.markClosed(); reader.close() }
        try reader.open()
        #expect(reader.sourceDiskReadAheadStatus == nil)
        #expect(reader.seek(offset: 42, whence: 0) == 42)
        var byte: UInt8 = 0
        #expect(reader.read(into: &byte, size: 1) == 1)
        #expect(byte == 0x42)
    }

    @Test("A changed ETag cannot be spliced into already consumed bytes")
    func rejectsReplacement() async throws {
        let origin = try #require(RangeFilesOrigin())
        defer { origin.stop() }
        origin.serve("/movie", Data(repeating: 0x12, count: 8 << 20), etag: "\"original\"")
        let url = try #require(URL(string: origin.baseURL + "/movie"))
        let reader = AVIOReader(url: url, sourceDiskReadAheadBytes: 1 << 20)
        defer { reader.markClosed(); reader.close() }
        try reader.open()
        try await waitFor { reader.sourceDiskReadAheadStatus?.aheadBytes == (1 << 20) }
        var byte: UInt8 = 0
        #expect(reader.read(into: &byte, size: 1) == 1)
        #expect(byte == 0x12)
        origin.serve("/movie", Data(repeating: 0x39, count: 8 << 20), etag: "\"replacement\"")
        #expect(reader.seek(offset: 4 << 20, whence: 0) == 4 << 20)
        #expect(reader.read(into: &byte, size: 1) < 0)
    }

    @Test("An expired CDN target re-resolves through the original URL")
    func expiredRedirectTarget() async throws {
        let source = try #require(CannedHTTPOrigin())
        let cdn = try #require(RangeFilesOrigin())
        defer { source.stop(); cdn.stop() }
        let destination = 4 << 20
        var body = Data(repeating: 0x52, count: 8 << 20)
        body[destination] = 0x67
        cdn.serve("/movie", body, etag: "\"pinned\"")
        source.route("/resolve", .redirect(to: cdn.baseURL + "/movie"))
        let url = try #require(URL(string: source.baseURL + "/resolve"))
        let reader = AVIOReader(url: url, sourceDiskReadAheadBytes: 1 << 20)
        defer { reader.markClosed(); reader.close() }
        try reader.open()
        try await waitFor { reader.sourceDiskReadAheadStatus?.aheadBytes == (1 << 20) }
        let resolves = source.requests(to: "/resolve").count
        let cdnRequests = cdn.requests.count
        // The speculative retry re-enters through the resolver, with the same pinned
        // representation applied only to the CDN hop.
        cdn.replyNext("/movie", statuses: [403, 403])
        #expect(reader.seek(offset: Int64(destination), whence: 0) == Int64(destination))
        var byte: UInt8 = 0
        #expect(reader.read(into: &byte, size: 1) == 1)
        #expect(byte == 0x67)
        #expect(source.requests(to: "/resolve").count > resolves)
        #expect(source.requests(to: "/resolve").dropFirst(resolves).allSatisfy { $0.headers["if-match"] == nil })
        #expect(cdn.requests.dropFirst(cdnRequests).allSatisfy { $0.headers["if-match"] == "\"pinned\"" })
        #expect(reader.sourceDiskReadAheadStatus != nil)
    }

    @Test("A source credential refusal rotates request headers without tearing down disk reads")
    func rotatesSourceHeaderRevision() async throws {
        let origin = try #require(RangeFilesOrigin())
        defer { origin.stop() }
        origin.serve("/file", Data(repeating: 0x42, count: 6 << 20), etag: "\"pinned\"")
        let url = try #require(URL(string: origin.baseURL + "/file"))
        let headerStore = RequestHeaderStore(["Authorization": "Bearer old-fixture"])
        let refusals = ProbeTestBox<[Int]>([])
        headerStore.onCredentialRefusal = { [weak headerStore] status in
            refusals.update { $0.append(status) }
            headerStore?.replace(["Authorization": "Bearer new-fixture"])
        }
        let reader = AVIOReader(url: url, requestHeaderStore: headerStore, sourceDiskReadAheadBytes: 1 << 20)
        defer { reader.markClosed(); reader.close() }
        try reader.open()
        try await waitFor { reader.sourceDiskReadAheadStatus?.aheadBytes == (1 << 20) }

        origin.replyNext("/file", statuses: [401])
        #expect(reader.seek(offset: 4 << 20, whence: 0) == 4 << 20)
        var byte: UInt8 = 0
        #expect(reader.read(into: &byte, size: 1) == 1)
        #expect(byte == 0x42)
        #expect(refusals.value == [401])
        #expect(origin.requests.contains { $0.headers["authorization"] == "Bearer new-fixture" })
        #expect(reader.sourceDiskReadAheadStatus != nil)
    }

    @Test("A refreshed URL with an unverified resource identity is never spliced into the old cache")
    func rejectsDifferentResolvedURL() async throws {
        let source = try #require(CannedHTTPOrigin())
        let first = try #require(RangeFilesOrigin())
        let second = try #require(RangeFilesOrigin())
        defer { source.stop(); first.stop(); second.stop() }
        first.serve("/movie", Data(repeating: 0x42, count: 6 << 20), etag: "\"duplicated-tag\"")
        second.serve("/movie", Data(repeating: 0x34, count: 6 << 20), etag: "\"duplicated-tag\"")
        source.route("/resolve", .redirect(to: first.baseURL + "/movie"))
        let url = try #require(URL(string: source.baseURL + "/resolve"))
        let reader = AVIOReader(url: url, sourceDiskReadAheadBytes: 1 << 20)
        defer { reader.markClosed(); reader.close() }
        try reader.open()
        try await waitFor { reader.sourceDiskReadAheadStatus?.aheadBytes == (1 << 20) }

        source.route("/resolve", .redirect(to: second.baseURL + "/movie"))
        first.replyNext("/movie", statuses: [403])
        #expect(reader.seek(offset: 4 << 20, whence: 0) == 4 << 20)
        var byte: UInt8 = 0
        #expect(reader.read(into: &byte, size: 1) < 0)
        #expect(reader.sourceRepresentationNeedsReload)
        #expect(!second.requests.isEmpty)
        #expect(second.requests.allSatisfy { $0.headers["if-match"] == nil })
    }

    @Test("Returning to an offset whose request was cancelled leaves disk prefetch active")
    func returnedSeekRetriesCancelledRange() async throws {
        let origin = try #require(RangeFilesOrigin())
        defer { origin.stop() }
        let targetA = 4 << 20
        let targetB = 6 << 20
        var body = Data(repeating: 0x49, count: 8 << 20)
        body[targetA] = 0x79
        origin.serve("/movie", body, etag: "\"pinned\"")
        let url = try #require(URL(string: origin.baseURL + "/movie"))
        let reader = AVIOReader(url: url, sourceDiskReadAheadBytes: 1 << 20)
        defer { reader.markClosed(); reader.close() }
        try reader.open()
        try await waitFor { reader.sourceDiskReadAheadStatus?.aheadBytes == (1 << 20) }
        origin.stallNext("/movie")
        #expect(reader.seek(offset: Int64(targetA), whence: 0) == Int64(targetA))
        try await waitFor { origin.requests.contains { $0.range?.hasPrefix("bytes=\(targetA)-") == true } }
        #expect(reader.seek(offset: Int64(targetB), whence: 0) == Int64(targetB))
        #expect(reader.seek(offset: Int64(targetA), whence: 0) == Int64(targetA))
        var byte: UInt8 = 0
        #expect(reader.read(into: &byte, size: 1) == 1)
        #expect(byte == 0x79)
        #expect(reader.sourceDiskReadAheadStatus != nil)
    }
}
