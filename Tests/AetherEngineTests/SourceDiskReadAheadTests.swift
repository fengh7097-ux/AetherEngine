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
}
