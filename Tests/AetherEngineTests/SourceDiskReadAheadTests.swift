import Foundation
import Testing
@testable import AetherEngine

@Suite("Raw HTTP disk read-ahead", .offCooperativePool, .timeLimit(.minutes(2)))
struct SourceDiskReadAheadTests {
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
        // One refusal ends speculative disk prefetch, the next makes AVIO discard the CDN pin.
        cdn.replyNext("/movie", statuses: [403, 403])
        #expect(reader.seek(offset: Int64(destination), whence: 0) == Int64(destination))
        var byte: UInt8 = 0
        #expect(reader.read(into: &byte, size: 1) == 1)
        #expect(byte == 0x67)
        #expect(source.requests(to: "/resolve").count > resolves)
        #expect(source.requests(to: "/resolve").dropFirst(resolves).allSatisfy { $0.headers["if-match"] == nil })
        #expect(cdn.requests.dropFirst(cdnRequests).allSatisfy { $0.headers["if-match"] == "\"pinned\"" })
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
