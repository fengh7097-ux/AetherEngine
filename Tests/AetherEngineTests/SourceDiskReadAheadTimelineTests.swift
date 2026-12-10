import Testing
@testable import AetherEngine

struct SourceDiskReadAheadTimelineTests {
    @Test("Projects only complete indexed intervals and keeps gaps between disk ranges")
    func projectsOriginalByteCoverage() throws {
        let timeline = try #require(SourceDiskReadAheadTimeline(
            entries: [(20, 50), (30, 100), (40, 160), (50, 250), (60, 310)],
            secondsPerTick: 0.1, origin: 2
        ))
        #expect(timeline.timeRanges(coveredBy: [0..<99]).isEmpty)
        #expect(timeline.timeRanges(coveredBy: [0..<100]) == [0.0...1.0])
        #expect(timeline.timeRanges(coveredBy: [0..<100, 200..<400]) == [0.0...1.0, 3.0...4.0])
        #expect(timeline.timeRanges(coveredBy: [52..<250]) == [1.0...3.0])
        #expect(timeline.timeRanges(coveredBy: [311..<500]).isEmpty)
    }

    @Test("Multiple Matroska keyframes in one cluster share its earliest boundary")
    func repeatedClusterOffsets() throws {
        let timeline = try #require(SourceDiskReadAheadTimeline(
            entries: [(0, 50), (1, 50), (2, 100), (3, 160)],
            secondsPerTick: 1, origin: 0
        ))
        #expect(timeline.timeRanges(coveredBy: [50..<100]) == [0.0...2.0])
    }

    @Test("Declines a sparse or nonmonotonic file index")
    func unprojectableIndex() {
        #expect(SourceDiskReadAheadTimeline(entries: [(1, 10)], secondsPerTick: 1, origin: 0) == nil)
        #expect(SourceDiskReadAheadTimeline(
            entries: [(1, 15), (2, 10), (3, 20)], secondsPerTick: 1, origin: 0
        ) == nil)
    }
}
