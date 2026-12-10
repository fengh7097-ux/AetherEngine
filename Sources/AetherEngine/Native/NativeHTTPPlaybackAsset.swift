import AVFoundation
import Darwin
import Foundation
import UniformTypeIdentifiers

/// Feeds a seekable original HTTP file to a host-owned AVPlayer using Aether's byte reader.
/// The host must retain this delegate for the lifetime of the asset and close it on replacement.
@MainActor
public final class NativeHTTPPlaybackAsset: NSObject, AVAssetResourceLoaderDelegate {
    public let asset: AVURLAsset
    public var diskReadAheadStatus: SourceDiskReadAheadStatus? { source.reader.sourceDiskReadAheadStatus }
    public var sourceBytesReceived: Int64 { source.reader.cumulativeBytesFetched }

    private let source: NativeHTTPByteSource
    private let contentType: String
    private var loads: [ObjectIdentifier: Task<Void, Never>] = [:]
    private var isClosed = false

    /// Returns nil when the host should use its existing asset path. Header-authenticated
    /// files can still use the ordinary seekable reader if disk read-ahead is unavailable.
    public static func open(
        url: URL, headers: [String: String] = [:], diskReadAheadBytes: Int,
        sourceDiskReadAheadRetentionID: String? = nil, filenameExtensionHint: String? = nil, mimeTypeHint: String? = nil,
        sourceDiagnosticsContext: SourceNetworkDiagnostics.Context? = nil
    ) async -> NativeHTTPPlaybackAsset? {
        guard diskReadAheadBytes > 0 || !headers.isEmpty,
              ["http", "https"].contains(url.scheme?.lowercased() ?? ""),
              url.host != nil, url.user == nil, url.password == nil,
              !["m3u", "m3u8", "mpd"].contains(url.pathExtension.lowercased()),
              !Task.isCancelled else { return nil }
        guard let source = await NativeHTTPByteSource.open(
            url: url, headers: headers, diskReadAheadBytes: diskReadAheadBytes, retentionID: sourceDiskReadAheadRetentionID,
            diagnosticContext: sourceDiagnosticsContext
        ) else { return nil }

        let mimeTypes = [source.reader.openResponseContentType, mimeTypeHint].compactMap { $0 }
        let extensions = [url.pathExtension, filenameExtensionHint ?? ""].filter { !$0.isEmpty }
        let types = mimeTypes.compactMap { mime in
            let value = mime.split(separator: ";", maxSplits: 1).first ?? ""
            return UTType(mimeType: value.trimmingCharacters(in: .whitespacesAndNewlines).lowercased())
        } + extensions.compactMap { UTType(filenameExtension: $0.lowercased()) }
        guard !Task.isCancelled, let type = types.first(where: { type in
            type.isDeclared && !type.conforms(to: .playlist)
                && (type.conforms(to: .movie) || type.conforms(to: .audio) || type.conforms(to: .video))
        }), let assetURL = URL(string: "aether-native-http://asset/\(UUID().uuidString)") else {
            source.close()
            return nil
        }
        let resourceURL = type.preferredFilenameExtension.map { assetURL.appendingPathExtension($0) } ?? assetURL
        return NativeHTTPPlaybackAsset(source: source, url: resourceURL, contentType: type.identifier)
    }

    private init(source: NativeHTTPByteSource, url: URL, contentType: String) {
        self.source = source
        self.contentType = contentType
        asset = AVURLAsset(url: url)
        super.init()
        asset.resourceLoader.setDelegate(self, queue: .main)
    }

    public func close() {
        guard !isClosed else { return }
        isClosed = true
        for work in loads.values { work.cancel() }
        loads.removeAll()
        source.close()
        asset.cancelLoading()
    }

    public nonisolated func resourceLoader(
        _ resourceLoader: AVAssetResourceLoader,
        shouldWaitForLoadingOfRequestedResource request: AVAssetResourceLoadingRequest
    ) -> Bool {
        // The asset installs this delegate on the main queue. Only the byte source works off-main.
        MainActor.assumeIsolated {
            guard !isClosed, request.request.url == asset.url else { return false }
            let key = ObjectIdentifier(request)
            if loads[key] == nil {
                loads[key] = Task { [weak self] in
                    guard let self else { return }
                    await fulfill(request, key: key)
                }
            }
            return true
        }
    }

    public nonisolated func resourceLoader(
        _ resourceLoader: AVAssetResourceLoader, didCancel request: AVAssetResourceLoadingRequest
    ) {
        MainActor.assumeIsolated {
            loads[ObjectIdentifier(request)]?.cancel()
        }
    }

    private func fulfill(_ request: AVAssetResourceLoadingRequest, key: ObjectIdentifier) async {
        defer { loads.removeValue(forKey: key) }
        guard !request.isCancelled, !Task.isCancelled else { return }
        if let information = request.contentInformationRequest {
            if information.allowedContentTypes?.contains(contentType) != false {
                information.contentType = contentType
            }
            information.contentLength = source.contentLength
            information.isByteRangeAccessSupported = true
        }
        do {
            if let data = request.dataRequest {
                try await fulfill(data, for: request)
            }
            if !request.isCancelled, !Task.isCancelled { request.finishLoading() }
        } catch {
            if !request.isCancelled, !Task.isCancelled { request.finishLoading(with: error) }
        }
    }

    private func fulfill(_ data: AVAssetResourceLoadingDataRequest, for request: AVAssetResourceLoadingRequest) async throws {
        let start = data.requestedOffset
        let readsToEnd = data.requestsAllDataToEndOfResource
        guard start >= 0, readsToEnd || data.requestedLength >= 0 else { throw URLError(.badServerResponse) }
        let available = max(0, source.contentLength - start)
        let length = readsToEnd ? available : min(available, Int64(data.requestedLength))
        let end = start + length
        var offset = max(start, data.currentOffset)
        guard offset <= end else { throw URLError(.badServerResponse) }
        while offset < end, !request.isCancelled {
            let count = Int(min(end - offset, 256 << 10))
            let bytes = try await source.read(at: offset, count: count)
            try Task.checkCancellation()
            guard !request.isCancelled else { return }
            data.respond(with: bytes)
            offset += Int64(bytes.count)
        }
    }
}

/// AVIOReader owns a mutable stream cursor. Seek/read/close are serialized even when AVFoundation
/// requests several offsets in parallel (for example the MP4 index near the end and media at the start).
private final class NativeHTTPByteSource: Sendable {
    let reader: AVIOReader
    let contentLength: Int64
    private let queue: DispatchQueue

    private init(reader: AVIOReader, contentLength: Int64, queue: DispatchQueue) {
        self.reader = reader
        self.contentLength = contentLength
        self.queue = queue
    }

    deinit { close() }

    static func open(url: URL, headers: [String: String], diskReadAheadBytes: Int, retentionID: String?,
                     diagnosticContext: SourceNetworkDiagnostics.Context?) async -> NativeHTTPByteSource? {
        let queue = DispatchQueue(label: "aether.native-http-byte-source", qos: .userInitiated)
        let timeout: TimeInterval = headers.isEmpty ? 3 : 8
        let reader = AVIOReader(url: url, extraHeaders: headers, label: "native HTTP",
                                boundedInitialFetch: 256 << 10,
                                sourceOpenPolicy: .init(firstByteTimeout: timeout, sizeProbeTimeout: timeout),
                                diagnosticContext: diagnosticContext,
                                sourceDiskReadAheadBytes: diskReadAheadBytes, sourceDiskReadAheadRetentionID: retentionID)
        let source: NativeHTTPByteSource? = await withTaskCancellationHandler {
            await withCheckedContinuation { continuation in
                queue.async {
                    do {
                        try reader.open()
                        if !reader.isClosed, reader.isSeekable, let length = reader.resolvedByteSize,
                           !headers.isEmpty || reader.sourceDiskReadAheadStatus != nil {
                            continuation.resume(returning: NativeHTTPByteSource(reader: reader, contentLength: length, queue: queue))
                            return
                        }
                    } catch {
                        // The caller can open its normal AVPlayer URL when this optional path declines.
                    }
                    reader.markClosed()
                    reader.close()
                    continuation.resume(returning: nil)
                }
            }
        } onCancel: {
            reader.markClosed()
        }
        if Task.isCancelled {
            source?.close()
            return nil
        }
        return source
    }

    func read(at offset: Int64, count: Int) async throws -> Data {
        let cancellation = NativeHTTPReadCancellation()
        return try await withTaskCancellationHandler {
            try await withCheckedThrowingContinuation { continuation in
                queue.async { [self] in
                    continuation.resume(with: Result { try read(at: offset, count: count, cancellation: cancellation) })
                }
            }
        } onCancel: { [reader] in
            cancellation.cancel()
            reader.signalReadWaiters()
        }
    }

    private func read(at offset: Int64, count: Int, cancellation: NativeHTTPReadCancellation) throws -> Data {
        guard !reader.isClosed, !cancellation.isCancelled else { throw CancellationError() }
        reader.beginReadDeadline(secondsFromNow: 15, shouldAbort: { cancellation.isCancelled })
        defer { reader.endReadDeadline() }
        guard reader.seek(offset: offset, whence: SEEK_SET) == offset else { throw URLError(.cannotDecodeRawData) }
        var data = Data(count: count)
        let received = data.withUnsafeMutableBytes { storage in
            guard let buffer = storage.bindMemory(to: UInt8.self).baseAddress else { return Int32(0) }
            return reader.read(into: buffer, size: Int32(count))
        }
        guard !reader.isClosed, !cancellation.isCancelled else { throw CancellationError() }
        guard received > 0 else { throw URLError(.cannotDecodeRawData) }
        data.count = Int(received)
        return data
    }

    func close() {
        reader.markClosed()
        queue.async { [reader] in reader.close() }
    }
}

private final class NativeHTTPReadCancellation: @unchecked Sendable {
    private let lock = NSLock()
    private var cancelled = false

    var isCancelled: Bool { lock.withLock { cancelled } }
    func cancel() { lock.withLock { cancelled = true } }
}
