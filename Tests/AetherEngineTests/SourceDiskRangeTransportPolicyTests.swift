import Testing
@testable import AetherEngine

@Suite("Parallel disk Range transport selection")
struct SourceDiskRangeTransportPolicyTests {
    @Test("A sustained slow four-Range baseline may try HTTP/1.1 once")
    func slowBaselineCanKeepFasterTransport() {
        var policy = SourceDiskRangeTransportPolicy(adaptive: true)
        feed(&policy, route: .urlSession, milliseconds: 6_000)
        #expect(policy.route == .http1)
        feed(&policy, route: .http1, milliseconds: 3_100)
        #expect(policy.route == .http1)
        #expect(policy.decision?.reason == .faster)
    }

    @Test("Healthy downloads can still detect a later slowdown")
    func fastStartupDoesNotMaskSlowSteadyState() {
        var policy = SourceDiskRangeTransportPolicy(adaptive: true)
        feed(&policy, route: .urlSession, milliseconds: 3_000)
        #expect(policy.route == .urlSession)
        feed(&policy, route: .urlSession, milliseconds: 6_000)
        #expect(policy.route == .http1)
    }

    @Test("A trial taking longer returns to URLSession without oscillating")
    func slowerTrialRestoresSystemTransport() {
        var policy = SourceDiskRangeTransportPolicy(adaptive: true)
        feed(&policy, route: .urlSession, milliseconds: 6_000)
        feed(&policy, route: .http1, milliseconds: 6_500)
        #expect(policy.route == .urlSession)
        #expect(policy.decision?.reason == .noGain)
        feed(&policy, route: .urlSession, milliseconds: 8_000)
        #expect(policy.route == .urlSession)
    }

    @Test("Samples from another transport or with no room for a trial cannot trigger a switch")
    func bypassRequiresEligibleBaseline() {
        var policy = SourceDiskRangeTransportPolicy(adaptive: true)
        feed(&policy, route: .http1, milliseconds: 6_000)
        feed(&policy, route: .urlSession, milliseconds: 6_000, canTryHTTP1: false)
        #expect(policy.route == .urlSession)
        #expect(policy.decision == nil)
    }

    @Test("A failed alternate transfer returns future ranges to URLSession")
    func selectedTransportFailureRemainsBounded() {
        var policy = SourceDiskRangeTransportPolicy(adaptive: true)
        feed(&policy, route: .urlSession, milliseconds: 6_000)
        feed(&policy, route: .http1, milliseconds: 3_100)
        policy.failHTTP1()
        #expect(policy.route == .urlSession)
        #expect(policy.decision?.reason == .transferFailed)
        feed(&policy, route: .urlSession, milliseconds: 6_000)
        #expect(policy.route == .urlSession)
    }

    @Test("Sparse refills stop using an unproven transport after the trial time limit")
    func unsaturatedTrialExpires() {
        var policy = SourceDiskRangeTransportPolicy(adaptive: true)
        feed(&policy, route: .urlSession, milliseconds: 6_000)
        let first = policy.beginHTTP1(at: 100)
        let afterDeadline = policy.beginHTTP1(at: 40_100)
        #expect(first)
        #expect(!afterDeadline)
        #expect(policy.route == .urlSession)
        #expect(policy.decision?.reason == .insufficientSamples)
    }

    @Test("An inconclusive trial uses a bounded number of Range requests")
    func trialStopsAtRequestLimit() {
        var policy = SourceDiskRangeTransportPolicy(adaptive: true)
        feed(&policy, route: .urlSession, milliseconds: 6_000)
        for _ in 0..<16 {
            let admitted = policy.beginHTTP1(at: 100)
            #expect(admitted)
        }
        let beyondLimit = policy.beginHTTP1(at: 100)
        #expect(!beyondLimit)
        #expect(policy.route == .urlSession)
    }

    private func feed(
        _ policy: inout SourceDiskRangeTransportPolicy, route: SourceDiskRangeTransportPolicy.Route,
        milliseconds: Int64, canTryHTTP1: Bool = true
    ) {
        for _ in 0..<8 {
            policy.completed(route: route, bytes: 8 << 20, milliseconds: milliseconds,
                             canTryHTTP1: canTryHTTP1)
        }
    }
}
