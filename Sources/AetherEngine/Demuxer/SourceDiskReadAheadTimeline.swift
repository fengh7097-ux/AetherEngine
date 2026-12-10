import Foundation

/// A container's indexed correspondence between original file offsets and playback time.
/// Coverage is reported only between two index points inside one committed byte span.
public struct SourceDiskReadAheadTimeline: Sendable {
    private struct Point: Sendable {
        let byte: Int64
        let time: Double
    }

    private let points: [Point]

    init?(entries: [(pts: Int64, pos: Int64)], secondsPerTick: Double, origin: Double) {
        guard secondsPerTick.isFinite, secondsPerTick > 0, origin.isFinite else { return nil }
        var points: [Point] = []
        points.reserveCapacity(entries.count)
        for (pts, pos) in entries where pos >= 0 {
            let time = Double(pts) * secondsPerTick - origin
            guard time.isFinite else { continue }
            if let last = points.last {
                // Matroska can index several keyframes at the same cluster byte offset.
                // The first time for that offset is the conservative interval boundary.
                if pos == last.byte { continue }
                // An index for a nonmonotonic file layout cannot certify ranges this way.
                guard pos > last.byte, time > last.time else { return nil }
            }
            points.append(Point(byte: pos, time: time))
        }
        guard points.count >= 2 else { return nil }
        self.points = points
    }

    public func timeRanges(coveredBy byteRanges: [Range<Int64>]) -> [ClosedRange<Double>] {
        byteRanges.compactMap { span in
            let start = partition { $0.byte < span.lowerBound }
            // The end index names the first byte after the interval, which need not itself
            // be present to certify the preceding interval.
            let end = partition { $0.byte <= span.upperBound } - 1
            guard start < end else { return nil }
            let lower = max(0, points[start].time)
            let upper = points[end].time
            return upper > lower ? lower...upper : nil
        }
    }

    private func partition(beforeBoundary: (Point) -> Bool) -> Int {
        var lower = 0
        var upper = points.count
        while lower < upper {
            let middle = lower + (upper - lower) / 2
            if beforeBoundary(points[middle]) {
                lower = middle + 1
            } else {
                upper = middle
            }
        }
        return lower
    }
}
