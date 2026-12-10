import AVFoundation
import Foundation
import Testing
@testable import AetherEngine

@Suite("Native progressive HTTP playback", .timeLimit(.minutes(2)))
@MainActor
struct NativeHTTPPlaybackAssetTests {
    @Test("The original-byte window fills before AVFoundation asks to demux the MP4")
    func preloadsAndServesAVFoundation() async throws {
        let origin = try #require(RangeFilesOrigin())
        defer { origin.stop() }
        var mp4 = try #require(Data(base64Encoded: AtmosDetectionProbeIntegrationTests.videoOnlyBase64,
                                    options: .ignoreUnknownCharacters))
        let budget = 1 << 20
        let padding = 3 * budget
        var freeBoxSize = UInt32(padding).bigEndian
        withUnsafeBytes(of: &freeBoxSize) { mp4.append(contentsOf: $0) }
        mp4.append(contentsOf: "free".utf8)
        mp4.append(Data(count: padding - 8))
        origin.serve("/clip", mp4, contentType: "video/mp4", etag: "\"fixture\"")
        let url = try #require(URL(string: origin.baseURL + "/clip?grant=fixture"))

        let playback = try #require(await NativeHTTPPlaybackAsset.open(
            url: url, headers: ["X-Playback-Ticket": "fixture"], diskReadAheadBytes: budget
        ))
        defer { playback.close() }
        #expect(playback.asset.url.query == nil)
        #expect(playback.asset.url.host != url.host)
        try await waitFor { playback.diskReadAheadStatus?.residentBytes == Int64(budget) }
        #expect(origin.requests.contains {
            $0.headers["if-match"] == "\"fixture\"" && $0.headers["x-playback-ticket"] == "fixture"
        })
        #expect(try await playback.asset.loadTracks(withMediaType: .video).count == 1)
        playback.close()
        #expect(playback.diskReadAheadStatus == nil)
    }

    @Test("A header-authenticated file without a strong validator still opens through AVFoundation")
    func authenticatedOrdinaryReader() async throws {
        let origin = try #require(RangeFilesOrigin())
        defer { origin.stop() }
        let mp4 = try #require(Data(base64Encoded: AtmosDetectionProbeIntegrationTests.videoOnlyBase64,
                                    options: .ignoreUnknownCharacters))
        origin.serve("/clip.mp4", mp4, contentType: "video/mp4")
        let url = try #require(URL(string: origin.baseURL + "/clip.mp4"))

        let playback = try #require(await NativeHTTPPlaybackAsset.open(
            url: url, headers: ["X-Playback-Ticket": "fixture"], diskReadAheadBytes: 1 << 20
        ))
        defer { playback.close() }
        #expect(playback.diskReadAheadStatus == nil)
        #expect(try await playback.asset.loadTracks(withMediaType: .video).count == 1)
        #expect(!origin.requests.isEmpty)
        #expect(origin.requests.allSatisfy { $0.headers["x-playback-ticket"] == "fixture" })
        let ordinaryAsset = await NativeHTTPPlaybackAsset.open(url: url, diskReadAheadBytes: 1 << 20)
        #expect(ordinaryAsset == nil)
    }
}
